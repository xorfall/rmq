package rmq

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/rabbitmq/amqp091-go"
)

// PublishOptions contains options for publishing a message to RabbitMQ.
type PublishOptions struct {
	Exchange    string
	RoutingKey  string
	ContentType string
	MessageID   string
	Headers     map[string]interface{}
	Persistent  bool
	Mandatory   bool
}

// Producer handles message publishing with channel pooling and optional publisher confirms.
// It maintains a pool of channels for efficient concurrent publishing and automatically
// handles channel lifecycle and recovery.
type Producer struct {
	client *Client
	logger *slog.Logger

	// Channel pool
	poolMu   sync.Mutex
	channels chan *amqp091.Channel
	poolSize int

	// Confirms
	useConfirms bool
}

// ProducerConfig holds producer configuration options.
type ProducerConfig struct {
	// PoolSize is the number of channels to maintain in the pool.
	// Default: 5.
	PoolSize int

	// UseConfirms enables publisher confirms for reliable delivery.
	// When enabled, Publish() will wait for broker acknowledgment.
	// Default: false.
	UseConfirms bool
}

func (c *ProducerConfig) setDefaults() {
	if c.PoolSize == 0 {
		c.PoolSize = 5
	}
}

func (c *ProducerConfig) validate() error {
	if c.PoolSize <= 0 {
		return fmt.Errorf("PoolSize must be positive")
	}
	return nil
}

// NewProducer creates a new Producer instance with channel pooling.
// The producer will use the provided client's connection and automatically handle
// channel lifecycle. If logger is nil, the default slog logger will be used.
func NewProducer(client *Client, cfg ProducerConfig, logger *slog.Logger) *Producer {
	cfg.setDefaults()

	if err := cfg.validate(); err != nil {
		panic(fmt.Sprintf("invalid producer config: %v", err))
	}

	if logger == nil {
		logger = slog.Default()
	}

	return &Producer{
		client:      client,
		logger:      logger.With("component", "producer"),
		channels:    make(chan *amqp091.Channel, cfg.PoolSize),
		poolSize:    cfg.PoolSize,
		useConfirms: cfg.UseConfirms,
	}
}

// Publish sends a message to RabbitMQ using the specified options.
// If UseConfirms is enabled, this method blocks until the broker acknowledges the message.
// The context can be used to set a deadline or cancel the publish operation.
//
// Returns an error if publishing fails or if publisher confirms are enabled and the
// message is not acknowledged by the broker.
func (p *Producer) Publish(ctx context.Context, body []byte, opts PublishOptions) error {
	if !p.client.IsReady() {
		if err := p.client.WaitUntilReady(); err != nil {
			return fmt.Errorf("waiting for connection: %w", err)
		}
	}

	ch, err := p.getChannel()
	if err != nil {
		return fmt.Errorf("getting channel: %w", err)
	}

	// Build publishing
	deliveryMode := amqp091.Transient
	if opts.Persistent {
		deliveryMode = amqp091.Persistent
	}

	if opts.ContentType == "" {
		opts.ContentType = "application/json"
	}

	publishing := amqp091.Publishing{
		Headers:      opts.Headers,
		ContentType:  opts.ContentType,
		DeliveryMode: deliveryMode,
		MessageId:    opts.MessageID,
		Timestamp:    time.Now(),
		Body:         body,
	}

	// Set up confirm notification BEFORE publishing
	var confirmCh chan amqp091.Confirmation
	if p.useConfirms {
		confirmCh = make(chan amqp091.Confirmation, 1)
		ch.NotifyPublish(confirmCh)
	}

	// Publish
	err = ch.PublishWithContext(
		ctx,
		opts.Exchange,
		opts.RoutingKey,
		opts.Mandatory,
		false, // immediate (deprecated)
		publishing,
	)

	if err != nil {
		// Channel might be broken, don't return to pool
		ch.Close()
		return fmt.Errorf("publishing: %w", err)
	}

	// Wait for confirm if enabled
	if p.useConfirms {
		select {
		case confirm, ok := <-confirmCh:
			if !ok || !confirm.Ack {
				ch.Close()
				return fmt.Errorf("publish not confirmed")
			}
		case <-ctx.Done():
			ch.Close()
			return fmt.Errorf("publish confirmation timeout: %w", ctx.Err())
		}
	}

	// Return channel to pool
	p.returnChannel(ch)

	return nil
}

// PublishBatch sends multiple messages efficiently using a single channel.
// This is more efficient than calling Publish multiple times when you need to
// send many messages at once. Publisher confirms are not currently supported for batch operations.
//
// Returns an error on the first failed publish, leaving subsequent messages unpublished.
func (p *Producer) PublishBatch(ctx context.Context, messages []struct {
	Body    []byte
	Options PublishOptions
}) error {
	if len(messages) == 0 {
		return nil
	}

	if !p.client.IsReady() {
		if err := p.client.WaitUntilReady(); err != nil {
			return fmt.Errorf("waiting for connection: %w", err)
		}
	}

	ch, err := p.getChannel()
	if err != nil {
		return fmt.Errorf("getting channel: %w", err)
	}

	for i, msg := range messages {
		deliveryMode := amqp091.Transient
		if msg.Options.Persistent {
			deliveryMode = amqp091.Persistent
		}

		contentType := msg.Options.ContentType
		if contentType == "" {
			contentType = "application/json"
		}

		publishing := amqp091.Publishing{
			Headers:      msg.Options.Headers,
			ContentType:  contentType,
			DeliveryMode: deliveryMode,
			MessageId:    msg.Options.MessageID,
			Timestamp:    time.Now(),
			Body:         msg.Body,
		}

		err = ch.PublishWithContext(
			ctx,
			msg.Options.Exchange,
			msg.Options.RoutingKey,
			msg.Options.Mandatory,
			false,
			publishing,
		)

		if err != nil {
			ch.Close()
			return fmt.Errorf("publishing message %d: %w", i, err)
		}
	}

	p.returnChannel(ch)
	return nil
}

// Close closes all pooled channels and releases resources.
// After calling Close, the Producer should not be used.
func (p *Producer) Close() {
	p.poolMu.Lock()
	defer p.poolMu.Unlock()

	close(p.channels)
	for ch := range p.channels {
		if ch != nil && !ch.IsClosed() {
			ch.Close()
		}
	}
}

// getChannel retrieves a channel from the pool or creates a new one
func (p *Producer) getChannel() (*amqp091.Channel, error) {
	// Try to get from pool (non-blocking)
	select {
	case ch := <-p.channels:
		if ch != nil && !ch.IsClosed() {
			return ch, nil
		}
		// Channel was closed, fall through to create new one
	default:
		// Pool empty, create new
	}

	return p.createChannel()
}

// createChannel creates a new channel
func (p *Producer) createChannel() (*amqp091.Channel, error) {
	conn := p.client.Connection()
	if conn == nil {
		return nil, ErrNotConnected
	}

	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}

	// Enable confirms if configured
	if p.useConfirms {
		if err := ch.Confirm(false); err != nil {
			ch.Close()
			return nil, fmt.Errorf("enabling confirms: %w", err)
		}
	}

	return ch, nil
}

// returnChannel returns a channel to the pool
func (p *Producer) returnChannel(ch *amqp091.Channel) {
	if ch == nil || ch.IsClosed() {
		return
	}

	select {
	case p.channels <- ch:
		// Returned to pool
	default:
		// Pool full, close channel
		ch.Close()
	}
}
