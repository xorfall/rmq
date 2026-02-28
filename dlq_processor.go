package rmq

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/rabbitmq/amqp091-go"
)

// DLQAction represents the action to take for a dead-lettered message.
type DLQAction int

const (
	// DLQActionDiscard permanently removes the message from the DLQ.
	// Use this for invalid messages that cannot be fixed.
	DLQActionDiscard DLQAction = iota

	// DLQActionRetry requeues the message to the original queue with retry count reset.
	// Use this after fixing the underlying issue that caused the message to fail.
	// The message will get a fresh start with retry count = 0.
	DLQActionRetry

	// DLQActionKeep leaves the message in the DLQ for later processing or manual inspection.
	// The message is nacked without requeue and remains in the DLQ.
	DLQActionKeep
)

// DLQHandler processes dead-lettered messages and decides their fate.
// Inspect the message and its error metadata (available in msg.Headers) to determine
// whether to retry, discard, or keep the message in the DLQ.
//
// Return one of DLQActionRetry, DLQActionDiscard, or DLQActionKeep.
// Returning an error will keep the message in the DLQ (equivalent to DLQActionKeep).
type DLQHandler func(ctx context.Context, msg *Message) (DLQAction, error)

// DLQProcessor handles processing of messages in the dead letter queue.
// It consumes messages from the DLQ and invokes a handler to decide whether to
// retry, discard, or keep each message.
type DLQProcessor struct {
	client *Client
	cfg    DLQProcessorConfig
	logger *slog.Logger

	handler DLQHandler

	chMu    sync.Mutex
	channel *amqp091.Channel

	wg sync.WaitGroup
}

// DLQProcessorConfig holds configuration for the DLQ processor.
type DLQProcessorConfig struct {
	// Queue is the name of the dead letter queue to consume from.
	// Example: "my-queue.dlq"
	Queue string

	// RetryQueue is the name of the original queue to send messages to when retrying.
	// Example: "my-queue"
	RetryQueue string

	// PrefetchCount is the number of messages to prefetch from the DLQ.
	// Default: 5.
	PrefetchCount int

	// ProcessTimeout is the timeout for processing a single DLQ message.
	// Default: 30 seconds.
	ProcessTimeout time.Duration
}

func (c *DLQProcessorConfig) setDefaults() {
	if c.PrefetchCount == 0 {
		c.PrefetchCount = 5
	}
	if c.ProcessTimeout == 0 {
		c.ProcessTimeout = 30 * time.Second
	}
}

func (c *DLQProcessorConfig) validate() error {
	if c.Queue == "" {
		return fmt.Errorf("Queue is required")
	}
	if c.PrefetchCount <= 0 {
		return fmt.Errorf("PrefetchCount must be positive")
	}
	if c.ProcessTimeout <= 0 {
		return fmt.Errorf("ProcessTimeout must be positive")
	}
	return nil
}

// NewDLQProcessor creates a new DLQ processor instance.
// If logger is nil, the default slog logger will be used.
func NewDLQProcessor(client *Client, cfg DLQProcessorConfig, logger *slog.Logger) *DLQProcessor {
	cfg.setDefaults()

	if err := cfg.validate(); err != nil {
		panic(fmt.Sprintf("invalid DLQ processor config: %v", err))
	}

	if logger == nil {
		logger = slog.Default()
	}

	return &DLQProcessor{
		client: client,
		cfg:    cfg,
		logger: logger.With("component", "dlq-processor", "queue", cfg.Queue),
	}
}

// Start begins processing messages from the DLQ.
// If handler is nil, a default handler that keeps all messages will be used.
// This is non-blocking and returns immediately after starting the background processor.
func (p *DLQProcessor) Start(handler DLQHandler) error {
	if handler == nil {
		handler = defaultDLQHandler
	}
	p.handler = handler

	if err := p.client.WaitUntilReady(); err != nil {
		return err
	}

	p.wg.Add(1)
	go p.processLoop()

	return nil
}

// Stop gracefully stops the DLQ processor and waits for it to finish.
// This blocks until the processor has fully stopped.
func (p *DLQProcessor) Stop() {
	p.wg.Wait()

	p.chMu.Lock()
	if p.channel != nil && !p.channel.IsClosed() {
		p.channel.Close()
	}
	p.chMu.Unlock()
}

func (p *DLQProcessor) processLoop() {
	defer p.wg.Done()

	for {
		select {
		case <-p.client.Context().Done():
			p.logger.Info("DLQ processor exiting")
			return
		default:
		}

		if err := p.client.WaitUntilReady(); err != nil {
			return
		}

		ch, err := p.getChannel()
		if err != nil {
			p.logger.Error("failed to get channel", "error", err)
			time.Sleep(time.Second)
			continue
		}

		if err := ch.Qos(p.cfg.PrefetchCount, 0, false); err != nil {
			p.logger.Error("failed to set QoS", "error", err)
			p.closeChannel()
			continue
		}

		deliveries, err := ch.Consume(
			p.cfg.Queue,
			"",
			false,
			false,
			false,
			false,
			nil,
		)
		if err != nil {
			p.logger.Error("failed to consume", "error", err)
			p.closeChannel()
			continue
		}

		p.logger.Info("started processing DLQ")
		p.consumeMessages(ch, deliveries)
		p.closeChannel()
	}
}

func (p *DLQProcessor) consumeMessages(ch *amqp091.Channel, deliveries <-chan amqp091.Delivery) {
	chClose := ch.NotifyClose(make(chan *amqp091.Error, 1))

	for {
		select {
		case <-p.client.Context().Done():
			return

		case err := <-chClose:
			if err != nil {
				p.logger.Warn("channel closed", "error", err)
			}
			return

		case d, ok := <-deliveries:
			if !ok {
				return
			}
			p.processMessage(d)
		}
	}
}

func (p *DLQProcessor) processMessage(d amqp091.Delivery) {
	msg := p.buildMessage(d)

	logger := p.logger.With(
		"message_id", msg.MessageID,
		"retry_count", msg.RetryCount,
	)

	ctx, cancel := context.WithTimeout(p.client.Context(), p.cfg.ProcessTimeout)
	defer cancel()

	action, err := p.handler(ctx, msg)
	if err != nil {
		logger.Error("DLQ handler failed", "error", err)
		d.Nack(false, false) // Keep in DLQ
		return
	}

	switch action {
	case DLQActionDiscard:
		d.Ack(false)
		logger.Info("message discarded from DLQ")

	case DLQActionRetry:
		if err := p.retryMessage(d, msg); err != nil {
			logger.Error("failed to retry message", "error", err)
			d.Nack(false, false)
			return
		}
		d.Ack(false)
		logger.Info("message requeued for retry", "target_queue", p.cfg.RetryQueue)

	case DLQActionKeep:
		d.Nack(false, false)
		logger.Debug("message kept in DLQ")
	}
}

func (p *DLQProcessor) retryMessage(d amqp091.Delivery, msg *Message) error {
	if p.cfg.RetryQueue == "" {
		return nil
	}

	conn := p.client.Connection()
	if conn == nil {
		return ErrNotConnected
	}

	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	// Reset retry count for fresh start
	headers := copyHeaders(d.Headers)
	delete(headers, HeaderRetryCount)
	delete(headers, HeaderFirstError)
	delete(headers, HeaderLastError)
	delete(headers, HeaderErrorMsg)
	headers["x-dlq-reprocessed"] = true
	headers["x-dlq-reprocessed-at"] = time.Now().Unix()

	publishing := amqp091.Publishing{
		Headers:      headers,
		ContentType:  d.ContentType,
		Body:         d.Body,
		DeliveryMode: amqp091.Persistent,
		MessageId:    d.MessageId,
		Timestamp:    time.Now(),
	}

	return ch.PublishWithContext(
		p.client.Context(),
		"",
		p.cfg.RetryQueue,
		false,
		false,
		publishing,
	)
}

func (p *DLQProcessor) buildMessage(d amqp091.Delivery) *Message {
	msg := &Message{
		Body:        d.Body,
		Queue:       p.cfg.Queue,
		RoutingKey:  d.RoutingKey,
		ContentType: d.ContentType,
		MessageID:   d.MessageId,
		Timestamp:   d.Timestamp,
		Headers:     d.Headers,
	}

	if d.Headers != nil {
		if count, ok := d.Headers[HeaderRetryCount].(int32); ok {
			msg.RetryCount = int(count)
		}
		if ts, ok := d.Headers[HeaderFirstError].(int64); ok {
			msg.FirstError = time.Unix(ts, 0)
		}
	}

	return msg
}

func (p *DLQProcessor) getChannel() (*amqp091.Channel, error) {
	p.chMu.Lock()
	defer p.chMu.Unlock()

	if p.channel != nil && !p.channel.IsClosed() {
		return p.channel, nil
	}

	conn := p.client.Connection()
	if conn == nil {
		return nil, ErrNotConnected
	}

	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}

	p.channel = ch
	return ch, nil
}

func (p *DLQProcessor) closeChannel() {
	p.chMu.Lock()
	defer p.chMu.Unlock()

	if p.channel != nil && !p.channel.IsClosed() {
		p.channel.Close()
	}
	p.channel = nil
}

// defaultDLQHandler keeps messages in DLQ for manual inspection
func defaultDLQHandler(ctx context.Context, msg *Message) (DLQAction, error) {
	return DLQActionKeep, nil
}
