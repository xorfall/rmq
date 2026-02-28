package rmq

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"time"
)

// Message represents a consumed RabbitMQ message with metadata and helper fields.
// It provides access to the message body, headers, routing information, and retry tracking.
type Message struct {
	// Raw body
	Body []byte

	// Queue info
	Queue       string
	RoutingKey  string
	ContentType string
	MessageID   string
	Timestamp   time.Time

	// Headers
	Headers map[string]interface{}

	// Retry info (extracted from headers)
	RetryCount int
	FirstError time.Time
}

// Handler is the function signature for processing consumed messages.
// Return nil for successful processing, or an error to trigger retry logic.
// The context may be canceled if the consumer is shutting down or the process timeout is reached.
type Handler func(ctx context.Context, msg *Message) error

// ErrorHandler is called when message processing fails permanently after exhausting all retries.
// This callback is invoked just before the message is sent to the dead letter queue.
// Use this for logging, alerting, or performing cleanup actions for permanently failed messages.
type ErrorHandler func(ctx context.Context, msg *Message, err error)

// ConsumerConfig holds configuration options for a Consumer.
// Use setDefaults() to populate zero values with sensible defaults.
type ConsumerConfig struct {
	// Queue settings
	Queue      string
	Exchange   string
	RoutingKey string

	// Exchange type: direct, fanout, topic, headers
	// Default: direct
	ExchangeType string

	// Prefetch (QoS)
	PrefetchCount int

	// Retry settings
	MaxRetries        int
	RetryInitialDelay time.Duration // First retry delay (default: 1s)
	RetryMaxDelay     time.Duration // Maximum retry delay (default: 30s)

	// Dead letter settings
	DeadLetterExchange   string
	DeadLetterRoutingKey string

	// Timeouts
	ProcessTimeout time.Duration

	// Concurrency
	Workers int
}

func (c *ConsumerConfig) setDefaults() {
	if c.PrefetchCount == 0 {
		c.PrefetchCount = 10
	}
	if c.MaxRetries == 0 {
		c.MaxRetries = 3
	}
	if c.RetryInitialDelay == 0 {
		c.RetryInitialDelay = 1 * time.Second
	}
	if c.RetryMaxDelay == 0 {
		c.RetryMaxDelay = 30 * time.Second
	}
	if c.ProcessTimeout == 0 {
		c.ProcessTimeout = 30 * time.Second
	}
	if c.Workers == 0 {
		c.Workers = 1
	}
	if c.ExchangeType == "" {
		c.ExchangeType = "direct"
	}
	if c.DeadLetterExchange == "" {
		c.DeadLetterExchange = c.Exchange + ".dlx"
	}
	if c.DeadLetterRoutingKey == "" {
		c.DeadLetterRoutingKey = c.Queue + ".dead"
	}
}

func (c *ConsumerConfig) validate() error {
	if c.Queue == "" {
		return fmt.Errorf("Queue is required")
	}
	if c.PrefetchCount <= 0 {
		return fmt.Errorf("PrefetchCount must be positive")
	}
	if c.MaxRetries < 0 {
		return fmt.Errorf("MaxRetries cannot be negative")
	}
	if c.ProcessTimeout <= 0 {
		return fmt.Errorf("ProcessTimeout must be positive")
	}
	if c.Workers <= 0 {
		return fmt.Errorf("Workers must be positive")
	}
	validTypes := map[string]bool{"direct": true, "fanout": true, "topic": true, "headers": true}
	if !validTypes[c.ExchangeType] {
		return fmt.Errorf("ExchangeType must be one of: direct, fanout, topic, headers")
	}
	return nil
}

// Header keys for retry tracking
const (
	HeaderRetryCount = "x-retry-count"
	HeaderFirstError = "x-first-error"
	HeaderLastError  = "x-last-error"
	HeaderErrorMsg   = "x-error-message"
)

// computeBackoff calculates the exponential backoff delay for a given retry attempt.
// Uses a fixed multiplier of 2.0 and 25% jitter to prevent thundering herd.
// retryNum is 1-based (first retry = 1).
func computeBackoff(retryNum int, initial, max time.Duration) time.Duration {
	delay := float64(initial) * math.Pow(2.0, float64(retryNum-1))
	if delay > float64(max) {
		delay = float64(max)
	}
	// Apply ±25% jitter: range [0.75, 1.25]
	jitter := 0.75 + 0.5*rand.Float64()
	return time.Duration(delay * jitter)
}
