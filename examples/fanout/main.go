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

type Notification struct {
	Type      string    `json:"type"`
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

	// Start multiple consumers - all will receive the same message
	// Consumer 1: Email service
	consumer1 := rmq.NewConsumer(client, rmq.ConsumerConfig{
		Queue:        "notifications.email",
		Exchange:     "notifications",
		ExchangeType: "fanout",
		Workers:      1,
	}, logger)

	if err := consumer1.Start(handleEmailNotification, nil); err != nil {
		log.Fatal(err)
	}
	defer consumer1.Stop()

	// Consumer 2: SMS service
	consumer2 := rmq.NewConsumer(client, rmq.ConsumerConfig{
		Queue:        "notifications.sms",
		Exchange:     "notifications",
		ExchangeType: "fanout",
		Workers:      1,
	}, logger)

	if err := consumer2.Start(handleSMSNotification, nil); err != nil {
		log.Fatal(err)
	}
	defer consumer2.Stop()

	// Consumer 3: Push notification service
	consumer3 := rmq.NewConsumer(client, rmq.ConsumerConfig{
		Queue:        "notifications.push",
		Exchange:     "notifications",
		ExchangeType: "fanout",
		Workers:      1,
	}, logger)

	if err := consumer3.Start(handlePushNotification, nil); err != nil {
		log.Fatal(err)
	}
	defer consumer3.Stop()

	// Publish notification - will be received by all consumers
	notifications := []Notification{
		{Type: "order_confirmed", Message: "Your order #12345 has been confirmed", Timestamp: time.Now()},
		{Type: "payment_received", Message: "Payment of $99.99 received", Timestamp: time.Now()},
		{Type: "shipping_update", Message: "Your package is out for delivery", Timestamp: time.Now()},
	}

	for _, notif := range notifications {
		data, _ := json.Marshal(notif)
		err := producer.Publish(context.Background(), data, rmq.PublishOptions{
			Exchange:   "notifications",
			RoutingKey: "", // Ignored for fanout exchange
			Persistent: true,
		})
		if err != nil {
			logger.Error("failed to publish", "error", err)
		} else {
			logger.Info("published notification", "type", notif.Type)
		}
		time.Sleep(2 * time.Second)
	}

	// Wait for shutdown
	logger.Info("waiting for messages... (press Ctrl+C to exit)")
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh

	logger.Info("shutting down...")
}

func handleEmailNotification(ctx context.Context, msg *rmq.Message) error {
	var notif Notification
	if err := json.Unmarshal(msg.Body, &notif); err != nil {
		return err
	}
	fmt.Printf("[EMAIL] Sending email: %s - %s\n", notif.Type, notif.Message)
	time.Sleep(100 * time.Millisecond) // Simulate work
	return nil
}

func handleSMSNotification(ctx context.Context, msg *rmq.Message) error {
	var notif Notification
	if err := json.Unmarshal(msg.Body, &notif); err != nil {
		return err
	}
	fmt.Printf("[SMS] Sending SMS: %s - %s\n", notif.Type, notif.Message)
	time.Sleep(100 * time.Millisecond) // Simulate work
	return nil
}

func handlePushNotification(ctx context.Context, msg *rmq.Message) error {
	var notif Notification
	if err := json.Unmarshal(msg.Body, &notif); err != nil {
		return err
	}
	fmt.Printf("[PUSH] Sending push notification: %s - %s\n", notif.Type, notif.Message)
	time.Sleep(100 * time.Millisecond) // Simulate work
	return nil
}
