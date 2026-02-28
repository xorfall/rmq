// Package rmq provides a production-ready RabbitMQ client library for Go
// with built-in reconnection, retry logic, dead letter queue support, and worker pools.
//
// # Features
//
//   - Automatic reconnection with exponential backoff
//   - Message retry with exponential backoff and jitter (configurable range)
//   - Dead Letter Queue (DLQ) support with automated setup
//   - Worker pool for concurrent message processing
//   - Publisher confirms for reliable message delivery
//   - Channel pooling for efficient publishing
//   - Graceful shutdown handling
//   - Structured logging with log/slog
//   - Support for all RabbitMQ exchange types (direct, fanout, topic, headers)
//
// # Quick Start
//
// Create a client and connect to RabbitMQ:
//
//	client := rmq.NewClient(ctx, rmq.Config{
//	    URL:              "amqp://guest:guest@localhost:5672/",
//	    ReconnectWait:    time.Second,
//	    MaxReconnectWait: 30 * time.Second,
//	}, logger)
//	defer client.Close()
//
//	if err := client.WaitUntilReady(); err != nil {
//	    log.Fatal(err)
//	}
//
// Publish messages:
//
//	producer := rmq.NewProducer(client, rmq.ProducerConfig{
//	    PoolSize:    5,
//	    UseConfirms: true,
//	}, logger)
//	defer producer.Close()
//
//	err := producer.Publish(ctx, []byte("Hello"), rmq.PublishOptions{
//	    Exchange:   "my-exchange",
//	    RoutingKey: "my-key",
//	    Persistent: true,
//	})
//
// Consume messages:
//
//	consumer := rmq.NewConsumer(client, rmq.ConsumerConfig{
//	    Queue:         "my-queue",
//	    Exchange:      "my-exchange",
//	    RoutingKey:    "my-key",
//	    MaxRetries:    3,
//	    Workers:       5,
//	}, logger)
//
//	handler := func(ctx context.Context, msg *rmq.Message) error {
//	    // Process message
//	    return nil
//	}
//
//	if err := consumer.Start(handler, nil); err != nil {
//	    log.Fatal(err)
//	}
//	defer consumer.Stop()
//
// # Retry Mechanism
//
// When a message fails to process, the library automatically retries it
// with exponential backoff (multiplier=2.0, ±25% jitter). Configure the
// delay range:
//
//	RetryInitialDelay: 500 * time.Millisecond, // first retry delay
//	RetryMaxDelay:     30 * time.Second,        // upper bound
//
// # Dead Letter Queue
//
// The library automatically sets up DLQ infrastructure. Process failed messages:
//
//	dlqProcessor := rmq.NewDLQProcessor(client, rmq.DLQProcessorConfig{
//	    Queue:      "my-queue.dlq",
//	    RetryQueue: "my-queue",
//	}, logger)
//
//	dlqHandler := func(ctx context.Context, msg *rmq.Message) (rmq.DLQAction, error) {
//	    // Inspect and decide: Retry, Discard, or Keep
//	    return rmq.DLQActionRetry, nil
//	}
//
//	dlqProcessor.Start(dlqHandler)
//	defer dlqProcessor.Stop()
//
// # Connection Management
//
// The client automatically handles connection failures with exponential backoff
// and reconnects transparently. Consumers and producers resume operation after
// reconnection without manual intervention.
//
// For more details and examples, see: https://github.com/xorfall/rmq
package rmq
