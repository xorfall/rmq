package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/xorfall/rmq"
)

// PaymentEvent represents a payment to process
type PaymentEvent struct {
	PaymentID string  `json:"payment_id"`
	UserID    string  `json:"user_id"`
	Amount    float64 `json:"amount"`
	Status    string  `json:"status"` // "pending", "invalid", "fraud"
}

func main() {
	// Setup structured logging
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	// Graceful shutdown context
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Create RabbitMQ client
	client := rmq.NewClient(ctx, rmq.Config{
		URL:              getEnv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/"),
		ReconnectWait:    time.Second,
		MaxReconnectWait: 30 * time.Second,
		DialTimeout:      5 * time.Second,
	}, logger)
	defer client.Close()

	// Wait for initial connection
	logger.Info("waiting for RabbitMQ connection...")
	if err := client.WaitUntilReady(); err != nil {
		logger.Error("failed to connect to RabbitMQ", "error", err)
		os.Exit(1)
	}
	logger.Info("connected to RabbitMQ")

	// Create producer
	producer := rmq.NewProducer(client, rmq.ProducerConfig{
		PoolSize:    5,
		UseConfirms: true,
	}, logger)
	defer producer.Close()

	// Create consumer for payments
	consumer := rmq.NewConsumer(client, rmq.ConsumerConfig{
		Queue:         "payments.process",
		Exchange:      "payments",
		RoutingKey:    "payment.created",
		PrefetchCount: 5,
		MaxRetries:        2, // Only 2 retries to see DLQ faster
		RetryInitialDelay: 500 * time.Millisecond,
		RetryMaxDelay:     2 * time.Second,
		ProcessTimeout:    10 * time.Second,
		Workers:        2,
	}, logger)

	// Start consumer
	logger.Info("starting payment consumer...")
	if err := consumer.Start(handlePayment, handlePaymentError); err != nil {
		logger.Error("failed to start consumer", "error", err)
		os.Exit(1)
	}
	defer consumer.Stop()

	// Create DLQ processor
	dlqProcessor := rmq.NewDLQProcessor(client, rmq.DLQProcessorConfig{
		Queue:          "payments.process.dlq",
		RetryQueue:     "payments.process",
		PrefetchCount:  5,
		ProcessTimeout: 30 * time.Second,
	}, logger)

	// Start DLQ processor
	logger.Info("starting DLQ processor...")
	if err := dlqProcessor.Start(handleDLQMessage); err != nil {
		logger.Error("failed to start DLQ processor", "error", err)
		os.Exit(1)
	}
	defer dlqProcessor.Stop()

	// Publish test messages
	go publishTestMessages(ctx, producer, logger)

	// Wait for shutdown signal
	<-ctx.Done()
	logger.Info("shutdown signal received, gracefully stopping...")

	// Give some time for graceful shutdown
	time.Sleep(2 * time.Second)
	logger.Info("shutdown complete")
}

// handlePayment processes payment events
// This simulates different failure scenarios
func handlePayment(ctx context.Context, msg *rmq.Message) error {
	logger := slog.Default().With(
		"message_id", msg.MessageID,
		"retry_count", msg.RetryCount,
	)

	// Parse payment
	var payment PaymentEvent
	if err := json.Unmarshal(msg.Body, &payment); err != nil {
		// Invalid JSON - permanent failure, will go to DLQ
		logger.Error("invalid JSON format")
		return fmt.Errorf("invalid message format: %w", err)
	}

	logger = logger.With("payment_id", payment.PaymentID, "status", payment.Status)
	logger.Info("processing payment", "amount", payment.Amount)

	// Simulate different scenarios
	switch payment.Status {
	case "invalid":
		// Permanent failure - should go to DLQ after retries
		logger.Warn("payment has invalid status - will retry then DLQ")
		return fmt.Errorf("invalid payment status")

	case "fraud":
		// Fraud detection - permanent failure
		logger.Error("fraud detected - immediate failure")
		return fmt.Errorf("fraud detected")

	case "pending":
		// Simulate temporary failure that might succeed on retry
		if msg.RetryCount == 0 {
			logger.Info("simulating temporary failure - will succeed on retry")
			return fmt.Errorf("temporary processing error")
		}
		// Succeeds on retry
		logger.Info("payment processed successfully after retry")
		return nil

	default:
		// Normal processing
		logger.Info("payment processed successfully")
		return nil
	}
}

// handlePaymentError is called when a payment fails after all retries
func handlePaymentError(ctx context.Context, msg *rmq.Message, err error) {
	logger := slog.Default().With(
		"message_id", msg.MessageID,
		"retry_count", msg.RetryCount,
		"error", err,
	)

	var payment PaymentEvent
	if jsonErr := json.Unmarshal(msg.Body, &payment); jsonErr == nil {
		logger = logger.With("payment_id", payment.PaymentID, "status", payment.Status)
	}

	logger.Error("payment processing failed permanently - sending to DLQ")
}

// handleDLQMessage processes messages in the Dead Letter Queue
// This is where you decide what to do with permanently failed messages
func handleDLQMessage(ctx context.Context, msg *rmq.Message) (rmq.DLQAction, error) {
	logger := slog.Default().With(
		"message_id", msg.MessageID,
		"retry_count", msg.RetryCount,
	)

	// Parse payment to inspect
	var payment PaymentEvent
	if err := json.Unmarshal(msg.Body, &payment); err != nil {
		logger.Error("DLQ: invalid JSON - discarding", "error", err)
		return rmq.DLQActionDiscard, nil
	}

	logger = logger.With("payment_id", payment.PaymentID, "status", payment.Status)
	logger.Info("DLQ: processing dead-lettered payment", "amount", payment.Amount)

	// Get error message from headers
	var errorMsg string
	if msg.Headers != nil {
		if errMsg, ok := msg.Headers[rmq.HeaderErrorMsg].(string); ok {
			errorMsg = errMsg
		}
	}

	logger = logger.With("last_error", errorMsg)

	// Decide what to do based on the failure reason
	switch payment.Status {
	case "invalid":
		// Invalid payments - check if it's been long enough to retry
		if msg.RetryCount >= 3 {
			logger.Info("DLQ: invalid payment attempted too many times - discarding")
			return rmq.DLQActionDiscard, nil
		}
		// Maybe the validation rules changed, try again
		logger.Info("DLQ: retrying invalid payment after manual review")
		return rmq.DLQActionRetry, nil

	case "fraud":
		// Fraud cases - keep for investigation
		logger.Warn("DLQ: fraud case - keeping in DLQ for investigation")
		return rmq.DLQActionKeep, nil

	default:
		// Other failures - check error message
		if strings.Contains(errorMsg, "temporary") {
			// Temporary errors might succeed now
			logger.Info("DLQ: retrying payment with temporary error")
			return rmq.DLQActionRetry, nil
		}

		// Unknown permanent failure - discard after logging
		logger.Error("DLQ: unknown error - discarding after logging")
		return rmq.DLQActionDiscard, nil
	}
}

// publishTestMessages sends various test messages to demonstrate DLQ
func publishTestMessages(ctx context.Context, producer *rmq.Producer, logger *slog.Logger) {
	time.Sleep(2 * time.Second) // Wait for consumer to be ready

	testPayments := []PaymentEvent{
		{PaymentID: "PAY-001", UserID: "USR-1", Amount: 100.00, Status: "success"},
		{PaymentID: "PAY-002", UserID: "USR-2", Amount: 200.00, Status: "pending"}, // Will retry once then succeed
		{PaymentID: "PAY-003", UserID: "USR-3", Amount: 300.00, Status: "invalid"}, // Will go to DLQ, then retry from DLQ
		{PaymentID: "PAY-004", UserID: "USR-4", Amount: 500.00, Status: "fraud"},   // Will go to DLQ and stay there
		{PaymentID: "PAY-005", UserID: "USR-5", Amount: 150.00, Status: "success"},
	}

	logger.Info("publishing test payments...")

	for _, payment := range testPayments {
		body, _ := json.Marshal(payment)

		err := producer.Publish(ctx, body, rmq.PublishOptions{
			Exchange:   "payments",
			RoutingKey: "payment.created",
			Persistent: true,
			MessageID:  payment.PaymentID,
		})

		if err != nil {
			logger.Error("failed to publish payment", "error", err, "payment_id", payment.PaymentID)
		} else {
			logger.Info("published payment", "payment_id", payment.PaymentID, "status", payment.Status)
		}

		time.Sleep(300 * time.Millisecond)
	}

	logger.Info("all test payments published")
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
