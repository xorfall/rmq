package rmq

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/rabbitmq/amqp091-go"
)

// Consumer handles message consumption with automatic retry, DLQ support, and worker pools.
// It manages the queue topology (exchanges, queues, bindings), implements retry logic
// with configurable backoff, and automatically sends failed messages to the dead letter queue.
type Consumer struct {
	client *Client
	cfg    ConsumerConfig
	logger *slog.Logger

	handler      Handler
	errorHandler ErrorHandler

	// Channel management
	chMu    sync.Mutex
	channel *amqp091.Channel

	// Lifecycle
	wg sync.WaitGroup
}

// NewConsumer creates a new Consumer instance.
// The consumer will automatically set up the required topology (exchanges, queues, and DLQ)
// when Start() is called. If logger is nil, the default slog logger will be used.
func NewConsumer(client *Client, cfg ConsumerConfig, logger *slog.Logger) *Consumer {
	cfg.setDefaults()

	if err := cfg.validate(); err != nil {
		panic(fmt.Sprintf("invalid consumer config: %v", err))
	}

	if logger == nil {
		logger = slog.Default()
	}

	return &Consumer{
		client: client,
		cfg:    cfg,
		logger: logger.With(
			"component", "consumer",
			"queue", cfg.Queue,
		),
	}
}

// Start begins consuming messages from the configured queue.
// It sets up the queue topology (exchange, queue, DLQ, bindings), starts worker goroutines,
// and begins processing messages.
//
// The handler function is called for each message. Return nil for success, or an error to
// trigger retry logic. The errorHandler (optional) is called when a message fails permanently
// after exhausting all retries, just before being sent to the DLQ.
//
// Start is non-blocking and returns immediately after launching background workers.
// Use Stop() to gracefully shut down the consumer.
func (c *Consumer) Start(handler Handler, errorHandler ErrorHandler) error {
	if handler == nil {
		return fmt.Errorf("handler cannot be nil")
	}

	c.handler = handler
	c.errorHandler = errorHandler

	// Wait for connection
	if err := c.client.WaitUntilReady(); err != nil {
		return fmt.Errorf("waiting for connection: %w", err)
	}

	// Setup topology
	if err := c.setupTopology(); err != nil {
		return fmt.Errorf("setting up topology: %w", err)
	}

	// Start consumer loop
	c.wg.Add(1)
	go c.consumeLoop()

	return nil
}

// Stop gracefully stops the consumer, waiting for all worker goroutines to finish
// processing their current messages. This blocks until all workers have exited.
// In-flight messages will be nacked and requeued if not processed before shutdown.
func (c *Consumer) Stop() {
	c.wg.Wait()

	c.chMu.Lock()
	if c.channel != nil && !c.channel.IsClosed() {
		c.channel.Close()
	}
	c.chMu.Unlock()
}

// setupTopology declares exchanges, queues, and bindings
func (c *Consumer) setupTopology() error {
	conn := c.client.Connection()
	if conn == nil {
		return ErrNotConnected
	}

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("opening channel: %w", err)
	}
	defer ch.Close()

	// 1. Declare Dead Letter Exchange
	if err := ch.ExchangeDeclare(
		c.cfg.DeadLetterExchange,
		"direct",
		true,  // durable
		false, // auto-delete
		false, // internal
		false, // no-wait
		nil,
	); err != nil {
		return fmt.Errorf("declaring DLX: %w", err)
	}

	// 2. Declare Dead Letter Queue
	dlqName := c.cfg.Queue + ".dlq"
	if _, err := ch.QueueDeclare(
		dlqName,
		true,  // durable
		false, // auto-delete
		false, // exclusive
		false, // no-wait
		nil,
	); err != nil {
		return fmt.Errorf("declaring DLQ: %w", err)
	}

	// 3. Bind DLQ to DLX
	if err := ch.QueueBind(
		dlqName,
		c.cfg.DeadLetterRoutingKey,
		c.cfg.DeadLetterExchange,
		false,
		nil,
	); err != nil {
		return fmt.Errorf("binding DLQ: %w", err)
	}

	// 4. Declare main exchange (if specified)
	if c.cfg.Exchange != "" {
		if err := ch.ExchangeDeclare(
			c.cfg.Exchange,
			c.cfg.ExchangeType,
			true,
			false,
			false,
			false,
			nil,
		); err != nil {
			return fmt.Errorf("declaring exchange: %w", err)
		}
	}

	// 5. Declare main queue with DLX arguments
	args := amqp091.Table{
		"x-dead-letter-exchange":    c.cfg.DeadLetterExchange,
		"x-dead-letter-routing-key": c.cfg.DeadLetterRoutingKey,
	}

	if _, err := ch.QueueDeclare(
		c.cfg.Queue,
		true,  // durable
		false, // auto-delete
		false, // exclusive
		false, // no-wait
		args,
	); err != nil {
		return fmt.Errorf("declaring queue: %w", err)
	}

	// 6. Bind main queue to exchange
	if c.cfg.Exchange != "" && c.cfg.RoutingKey != "" {
		if err := ch.QueueBind(
			c.cfg.Queue,
			c.cfg.RoutingKey,
			c.cfg.Exchange,
			false,
			nil,
		); err != nil {
			return fmt.Errorf("binding queue: %w", err)
		}
	}

	c.logger.Info("topology setup complete",
		"dlx", c.cfg.DeadLetterExchange,
		"dlq", dlqName,
	)

	return nil
}

// consumeLoop handles reconnection and message consumption
func (c *Consumer) consumeLoop() {
	defer c.wg.Done()

	for {
		select {
		case <-c.client.Context().Done():
			c.logger.Info("consumer loop exiting")
			return
		default:
		}

		// Wait for connection
		if err := c.client.WaitUntilReady(); err != nil {
			return
		}

		// Get channel
		ch, err := c.getChannel()
		if err != nil {
			c.logger.Error("failed to get channel", "error", err)
			time.Sleep(time.Second)
			continue
		}

		// Set QoS
		if err := ch.Qos(c.cfg.PrefetchCount, 0, false); err != nil {
			c.logger.Error("failed to set QoS", "error", err)
			c.closeChannel()
			continue
		}

		// Start consuming
		deliveries, err := ch.Consume(
			c.cfg.Queue,
			"",    // consumer tag (auto-generated)
			false, // auto-ack
			false, // exclusive
			false, // no-local
			false, // no-wait
			nil,
		)
		if err != nil {
			c.logger.Error("failed to start consuming", "error", err)
			c.closeChannel()
			continue
		}

		c.logger.Info("started consuming", "workers", c.cfg.Workers)

		// Process messages with worker pool
		c.processWithWorkers(ch, deliveries)

		c.closeChannel()
		c.logger.Warn("consume loop restarting")
	}
}

// processWithWorkers distributes messages to worker goroutines
func (c *Consumer) processWithWorkers(ch *amqp091.Channel, deliveries <-chan amqp091.Delivery) {
	var workerWg sync.WaitGroup

	// Channel close notification
	chClose := ch.NotifyClose(make(chan *amqp091.Error, 1))

	// Message distribution channel
	msgCh := make(chan amqp091.Delivery, c.cfg.Workers)

	// Start workers
	for i := 0; i < c.cfg.Workers; i++ {
		workerWg.Add(1)
		go func(workerID int) {
			defer workerWg.Done()
			c.worker(workerID, msgCh)
		}(i)
	}

	// Distribute messages
loop:
	for {
		select {
		case <-c.client.Context().Done():
			break loop

		case err := <-chClose:
			if err != nil {
				c.logger.Warn("channel closed", "error", err)
			}
			break loop

		case d, ok := <-deliveries:
			if !ok {
				break loop
			}
			select {
			case msgCh <- d:
			case <-c.client.Context().Done():
				break loop
			}
		}
	}

	// Signal workers to stop and wait
	close(msgCh)
	workerWg.Wait()
}

// worker processes messages from the channel
func (c *Consumer) worker(id int, msgCh <-chan amqp091.Delivery) {
	logger := c.logger.With("worker", id)
	logger.Debug("worker started")

	for d := range msgCh {
		c.processMessage(logger, d)
	}

	logger.Debug("worker stopped")
}

// processMessage handles a single message with retry logic
func (c *Consumer) processMessage(logger *slog.Logger, d amqp091.Delivery) {
	msg := c.buildMessage(d)

	logger = logger.With(
		"message_id", msg.MessageID,
		"routing_key", msg.RoutingKey,
		"retry_count", msg.RetryCount,
	)

	// Create context with timeout
	ctx, cancel := context.WithTimeout(c.client.Context(), c.cfg.ProcessTimeout)
	defer cancel()

	// Process message
	err := c.handler(ctx, msg)

	if err == nil {
		// Success - acknowledge
		if ackErr := d.Ack(false); ackErr != nil {
			logger.Error("failed to ack message", "error", ackErr)
		} else {
			logger.Debug("message processed successfully")
		}
		return
	}

	// Handle failure
	logger.Warn("message processing failed", "error", err)

	if msg.RetryCount >= c.cfg.MaxRetries {
		// Max retries reached - send to DLQ
		c.sendToDLQ(logger, d, msg, err)
		return
	}

	// Retry with backoff
	c.retryWithBackoff(logger, d, msg, err)
}

// buildMessage creates a Message from an amqp delivery
func (c *Consumer) buildMessage(d amqp091.Delivery) *Message {
	msg := &Message{
		Body:        d.Body,
		Queue:       c.cfg.Queue,
		RoutingKey:  d.RoutingKey,
		ContentType: d.ContentType,
		MessageID:   d.MessageId,
		Timestamp:   d.Timestamp,
		Headers:     d.Headers,
	}

	// Extract retry count from headers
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

// retryWithBackoff republishes the message with incremented retry count
func (c *Consumer) retryWithBackoff(logger *slog.Logger, d amqp091.Delivery, msg *Message, err error) {
	retryCount := msg.RetryCount + 1

	backoff := computeBackoff(retryCount, c.cfg.RetryInitialDelay, c.cfg.RetryMaxDelay)

	// Update headers
	headers := copyHeaders(d.Headers)
	headers[HeaderRetryCount] = int32(retryCount)
	headers[HeaderLastError] = time.Now().Unix()
	headers[HeaderErrorMsg] = err.Error()

	if msg.FirstError.IsZero() {
		headers[HeaderFirstError] = time.Now().Unix()
	}

	// Wait for backoff
	timer := time.NewTimer(backoff)
	select {
	case <-timer.C:
	case <-c.client.Context().Done():
		timer.Stop()
		d.Nack(false, true) // Requeue on shutdown
		return
	}

	// Republish to same queue
	conn := c.client.Connection()
	if conn == nil {
		d.Nack(false, true) // Requeue if no connection
		return
	}

	ch, err := conn.Channel()
	if err != nil {
		logger.Error("failed to open channel for retry", "error", err)
		d.Nack(false, true)
		return
	}
	defer ch.Close()

	publishing := amqp091.Publishing{
		Headers:      headers,
		ContentType:  d.ContentType,
		Body:         d.Body,
		DeliveryMode: amqp091.Persistent,
		MessageId:    d.MessageId,
		Timestamp:    d.Timestamp,
	}

	// Publish directly to queue (default exchange)
	if pubErr := ch.PublishWithContext(
		c.client.Context(),
		"",           // default exchange
		c.cfg.Queue,  // routing key = queue name
		false,        // mandatory
		false,        // immediate
		publishing,
	); pubErr != nil {
		logger.Error("failed to republish for retry", "error", pubErr)
		d.Nack(false, true)
		return
	}

	// Acknowledge original message
	d.Ack(false)

	logger.Info("message scheduled for retry",
		"retry_count", retryCount,
		"backoff", backoff,
	)
}

// sendToDLQ moves the message to dead letter queue
func (c *Consumer) sendToDLQ(logger *slog.Logger, d amqp091.Delivery, msg *Message, err error) {
	// Call error handler if set
	if c.errorHandler != nil {
		ctx, cancel := context.WithTimeout(c.client.Context(), 5*time.Second)
		c.errorHandler(ctx, msg, err)
		cancel()
	}

	// Update headers with final error info
	headers := copyHeaders(d.Headers)
	headers[HeaderLastError] = time.Now().Unix()
	headers[HeaderErrorMsg] = err.Error()

	// Get channel for publishing
	conn := c.client.Connection()
	if conn == nil {
		// Can't publish to DLQ, reject to trigger automatic DLQ via broker
		d.Reject(false)
		return
	}

	ch, chErr := conn.Channel()
	if chErr != nil {
		logger.Error("failed to open channel for DLQ", "error", chErr)
		d.Reject(false)
		return
	}
	defer ch.Close()

	publishing := amqp091.Publishing{
		Headers:      headers,
		ContentType:  d.ContentType,
		Body:         d.Body,
		DeliveryMode: amqp091.Persistent,
		MessageId:    d.MessageId,
		Timestamp:    d.Timestamp,
	}

	// Publish to DLX
	if pubErr := ch.PublishWithContext(
		c.client.Context(),
		c.cfg.DeadLetterExchange,
		c.cfg.DeadLetterRoutingKey,
		false,
		false,
		publishing,
	); pubErr != nil {
		logger.Error("failed to publish to DLQ", "error", pubErr)
		d.Reject(false) // Broker will handle DLQ via x-dead-letter-exchange
		return
	}

	// Acknowledge original
	d.Ack(false)

	logger.Warn("message sent to DLQ",
		"dlx", c.cfg.DeadLetterExchange,
		"routing_key", c.cfg.DeadLetterRoutingKey,
		"total_retries", msg.RetryCount,
	)
}

// getChannel returns the current channel or creates a new one
func (c *Consumer) getChannel() (*amqp091.Channel, error) {
	c.chMu.Lock()
	defer c.chMu.Unlock()

	if c.channel != nil && !c.channel.IsClosed() {
		return c.channel, nil
	}

	conn := c.client.Connection()
	if conn == nil {
		return nil, ErrNotConnected
	}

	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}

	c.channel = ch
	return ch, nil
}

// closeChannel closes the current channel
func (c *Consumer) closeChannel() {
	c.chMu.Lock()
	defer c.chMu.Unlock()

	if c.channel != nil && !c.channel.IsClosed() {
		c.channel.Close()
	}
	c.channel = nil
}

// copyHeaders creates a copy of headers map
func copyHeaders(src amqp091.Table) amqp091.Table {
	if src == nil {
		return make(amqp091.Table)
	}

	dst := make(amqp091.Table, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}
