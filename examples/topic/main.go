package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/xorfall/rmq"
)

type LogEvent struct {
	Level     string    `json:"level"`
	Service   string    `json:"service"`
	Message   string    `json:"message"`
	Timestamp time.Time `json:"timestamp"`
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	// Connect
	ctx := context.Background()
	client := rmq.NewClient(ctx, rmq.Config{
		URL: "amqp://guest:guest@localhost:5672/",
	}, logger)
	defer client.Close()

	// Start producer
	producer := rmq.NewProducer(client, rmq.ProducerConfig{}, logger)
	defer producer.Close()

	// Start consumers for different routing patterns
	// Consumer 1: All error logs from any service (*.error)
	consumer1 := rmq.NewConsumer(client, rmq.ConsumerConfig{
		Queue:        "logs.errors",
		Exchange:     "logs",
		ExchangeType: "topic",
		RoutingKey:   "*.error",
		Workers:      2,
	}, logger)

	if err := consumer1.Start(handleErrorLogs, nil); err != nil {
		log.Fatal(err)
	}
	defer consumer1.Stop()

	// Consumer 2: All logs from auth service (auth.*)
	consumer2 := rmq.NewConsumer(client, rmq.ConsumerConfig{
		Queue:        "logs.auth",
		Exchange:     "logs",
		ExchangeType: "topic",
		RoutingKey:   "auth.*",
		Workers:      1,
	}, logger)

	if err := consumer2.Start(handleAuthLogs, nil); err != nil {
		log.Fatal(err)
	}
	defer consumer2.Stop()

	// Consumer 3: All logs from all services (#)
	consumer3 := rmq.NewConsumer(client, rmq.ConsumerConfig{
		Queue:        "logs.all",
		Exchange:     "logs",
		ExchangeType: "topic",
		RoutingKey:   "#",
		Workers:      1,
	}, logger)

	if err := consumer3.Start(handleAllLogs, nil); err != nil {
		log.Fatal(err)
	}
	defer consumer3.Stop()

	// Publish logs with different routing keys
	logEvents := []struct {
		routingKey string
		event      LogEvent
	}{
		{"auth.info", LogEvent{Level: "info", Service: "auth", Message: "User logged in", Timestamp: time.Now()}},
		{"auth.error", LogEvent{Level: "error", Service: "auth", Message: "Invalid credentials", Timestamp: time.Now()}},
		{"payment.info", LogEvent{Level: "info", Service: "payment", Message: "Payment processed", Timestamp: time.Now()}},
		{"payment.error", LogEvent{Level: "error", Service: "payment", Message: "Payment failed", Timestamp: time.Now()}},
		{"api.warning", LogEvent{Level: "warning", Service: "api", Message: "Rate limit exceeded", Timestamp: time.Now()}},
	}

	for _, item := range logEvents {
		data, _ := json.Marshal(item.event)
		err := producer.Publish(context.Background(), data, rmq.PublishOptions{
			Exchange:   "logs",
			RoutingKey: item.routingKey,
			Persistent: true,
		})
		if err != nil {
			logger.Error("failed to publish", "error", err)
		} else {
			logger.Info("published log", "routing_key", item.routingKey, "level", item.event.Level)
		}
		time.Sleep(500 * time.Millisecond)
	}

	// Wait for shutdown
	logger.Info("waiting for messages... (press Ctrl+C to exit)")
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh

	logger.Info("shutting down...")
}

func handleErrorLogs(ctx context.Context, msg *rmq.Message) error {
	var event LogEvent
	if err := json.Unmarshal(msg.Body, &event); err != nil {
		return err
	}
	fmt.Printf("[ERROR HANDLER] %s - %s: %s\n", event.Service, event.Level, event.Message)
	return nil
}

func handleAuthLogs(ctx context.Context, msg *rmq.Message) error {
	var event LogEvent
	if err := json.Unmarshal(msg.Body, &event); err != nil {
		return err
	}
	fmt.Printf("[AUTH HANDLER] %s - %s: %s\n", event.Service, event.Level, event.Message)
	return nil
}

func handleAllLogs(ctx context.Context, msg *rmq.Message) error {
	var event LogEvent
	if err := json.Unmarshal(msg.Body, &event); err != nil {
		return err
	}
	fmt.Printf("[ALL LOGS] %s - %s: %s\n", event.Service, event.Level, event.Message)
	return nil
}
