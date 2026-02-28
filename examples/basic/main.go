package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/xorfall/rmq"
)

// Example domain types
type OrderEvent struct {
	OrderID   string    `json:"order_id"`
	UserID    string    `json:"user_id"`
	Amount    float64   `json:"amount"`
	CreatedAt time.Time `json:"created_at"`
}

func main() {
	// Setup structured logging
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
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

	// Create consumer
	consumer := rmq.NewConsumer(client, rmq.ConsumerConfig{
		Queue:         "orders.process",
		Exchange:      "orders",
		RoutingKey:    "order.created",
		PrefetchCount:     10,
		MaxRetries:        5,
		RetryInitialDelay: 500 * time.Millisecond,
		RetryMaxDelay:     30 * time.Second,
		ProcessTimeout:    30 * time.Second,
		Workers:        3,
	}, logger)

	// Start consumer
	if err := consumer.Start(handleOrder, handleOrderError); err != nil {
		logger.Error("failed to start consumer", "error", err)
		os.Exit(1)
	}
	defer consumer.Stop()

	// Example: Publish some test messages
	go func() {
		time.Sleep(2 * time.Second) // Wait for consumer to be ready

		for i := 0; i < 5; i++ {
			order := OrderEvent{
				OrderID:   fmt.Sprintf("ORD-%d", i+1),
				UserID:    fmt.Sprintf("USR-%d", (i%3)+1),
				Amount:    float64((i + 1) * 100),
				CreatedAt: time.Now(),
			}

			body, _ := json.Marshal(order)

			err := producer.Publish(ctx, body, rmq.PublishOptions{
				Exchange:   "orders",
				RoutingKey: "order.created",
				Persistent: true,
				MessageID:  order.OrderID,
			})

			if err != nil {
				logger.Error("failed to publish order", "error", err, "order_id", order.OrderID)
			} else {
				logger.Info("published order", "order_id", order.OrderID)
			}

			time.Sleep(500 * time.Millisecond)
		}
	}()

	// Wait for shutdown signal
	<-ctx.Done()
	logger.Info("shutdown signal received, gracefully stopping...")

	// Give some time for graceful shutdown
	time.Sleep(2 * time.Second)
	logger.Info("shutdown complete")
}

// handleOrder processes order events
func handleOrder(ctx context.Context, msg *rmq.Message) error {
	logger := slog.Default().With(
		"message_id", msg.MessageID,
		"retry_count", msg.RetryCount,
	)

	// Parse order
	var order OrderEvent
	if err := json.Unmarshal(msg.Body, &order); err != nil {
		// Bad message format - don't retry, send to DLQ immediately
		return fmt.Errorf("invalid message format: %w", err)
	}

	logger = logger.With("order_id", order.OrderID, "user_id", order.UserID)
	logger.Info("processing order")

	// Simulate processing
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(100 * time.Millisecond):
	}

	// Simulate occasional failures for demonstration
	if order.Amount > 400 && msg.RetryCount < 2 {
		return errors.New("simulated processing error for high-value order")
	}

	logger.Info("order processed successfully", "amount", order.Amount)
	return nil
}

// handleOrderError is called when an order fails after all retries
func handleOrderError(ctx context.Context, msg *rmq.Message, err error) {
	logger := slog.Default().With(
		"message_id", msg.MessageID,
		"retry_count", msg.RetryCount,
		"error", err,
	)

	// Parse order for logging
	var order OrderEvent
	if jsonErr := json.Unmarshal(msg.Body, &order); jsonErr == nil {
		logger = logger.With("order_id", order.OrderID, "user_id", order.UserID)
	}

	logger.Error("order processing failed permanently - sent to DLQ")
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
