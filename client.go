package rmq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/rabbitmq/amqp091-go"
)

// Common errors returned by the client.
var (
	// ErrClientClosed is returned when operations are attempted on a closed client.
	ErrClientClosed = errors.New("rabbitmq client is closed")

	// ErrNotConnected is returned when operations require an active connection but none exists.
	ErrNotConnected = errors.New("not connected to rabbitmq")
)

// Config holds RabbitMQ client configuration.
type Config struct {
	// URL is the AMQP connection string (e.g., "amqp://user:pass@host:port/vhost").
	URL string

	// ReconnectWait is the initial wait time before attempting reconnection.
	// Default: 1 second.
	ReconnectWait time.Duration

	// MaxReconnectWait is the maximum wait time between reconnection attempts.
	// The backoff will not exceed this value. Default: 60 seconds.
	MaxReconnectWait time.Duration

	// DialTimeout is the timeout for establishing a new connection.
	// Default: 5 seconds.
	DialTimeout time.Duration
}

func (c *Config) setDefaults() {
	if c.ReconnectWait == 0 {
		c.ReconnectWait = time.Second
	}
	if c.MaxReconnectWait == 0 {
		c.MaxReconnectWait = 60 * time.Second
	}
	if c.DialTimeout == 0 {
		c.DialTimeout = 5 * time.Second
	}
}

func (c *Config) validate() error {
	if c.URL == "" {
		return fmt.Errorf("URL is required")
	}
	if c.ReconnectWait <= 0 {
		return fmt.Errorf("ReconnectWait must be positive")
	}
	if c.MaxReconnectWait <= 0 {
		return fmt.Errorf("MaxReconnectWait must be positive")
	}
	if c.DialTimeout <= 0 {
		return fmt.Errorf("DialTimeout must be positive")
	}
	if c.ReconnectWait > c.MaxReconnectWait {
		return fmt.Errorf("ReconnectWait cannot exceed MaxReconnectWait")
	}
	return nil
}

// Client manages a persistent connection to RabbitMQ with automatic reconnection.
// It handles connection lifecycle, exponential backoff on failures, and provides
// thread-safe access to the underlying connection for producers and consumers.
type Client struct {
	cfg    Config
	logger *slog.Logger

	// Connection state
	mu   sync.RWMutex
	conn *amqp091.Connection

	// Lifecycle
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// Ready signaling
	readyMu sync.RWMutex
	ready   bool
	readyCh chan struct{}
}

// NewClient creates a new RabbitMQ client and starts the connection loop in the background.
// The client will automatically attempt to connect and reconnect with exponential backoff.
// Use WaitUntilReady() to block until the first successful connection is established.
//
// The provided context controls the client's lifecycle. Canceling it will trigger graceful shutdown.
// If logger is nil, the default slog logger will be used.
func NewClient(ctx context.Context, cfg Config, logger *slog.Logger) *Client {
	cfg.setDefaults()

	if err := cfg.validate(); err != nil {
		panic(fmt.Sprintf("invalid config: %v", err))
	}

	if logger == nil {
		logger = slog.Default()
	}

	ctx, cancel := context.WithCancel(ctx)

	c := &Client{
		cfg:     cfg,
		logger:  logger.With("component", "rabbitmq"),
		ctx:     ctx,
		cancel:  cancel,
		readyCh: make(chan struct{}),
	}

	c.wg.Add(1)
	go c.connectionLoop()

	return c
}

// Close gracefully shuts down the client, stopping the connection loop and closing
// the active connection. It blocks until all background goroutines have exited.
// Consumers and producers using this client should be stopped before calling Close.
func (c *Client) Close() error {
	c.cancel()
	c.wg.Wait()
	return nil
}

// WaitUntilReady blocks until the client has successfully connected to RabbitMQ
// or until the client is closed. Returns ErrClientClosed if the client shuts down
// before establishing a connection.
//
// This method is safe to call concurrently from multiple goroutines.
func (c *Client) WaitUntilReady() error {
	for {
		c.readyMu.RLock()
		ready := c.ready
		ch := c.readyCh
		c.readyMu.RUnlock()

		if ready {
			return nil
		}

		select {
		case <-ch:
			continue
		case <-c.ctx.Done():
			return ErrClientClosed
		}
	}
}

// Connection returns the current active connection, or nil if not connected.
// This method is thread-safe and primarily used internally by Producer and Consumer.
func (c *Client) Connection() *amqp091.Connection {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.conn
}

// IsReady returns true if the client is currently connected to RabbitMQ.
// This is a non-blocking check of the connection state.
func (c *Client) IsReady() bool {
	c.readyMu.RLock()
	defer c.readyMu.RUnlock()
	return c.ready
}

// Context returns the client's context, which is canceled when Close() is called.
// Consumers and producers use this context to detect shutdown.
func (c *Client) Context() context.Context {
	return c.ctx
}

// connectionLoop manages the connection lifecycle
func (c *Client) connectionLoop() {
	defer c.wg.Done()
	defer c.cleanup()

	for {
		if c.ctx.Err() != nil {
			c.logger.Info("connection loop exiting")
			return
		}

		conn, err := c.connectWithBackoff()
		if err != nil {
			if c.ctx.Err() != nil {
				return
			}
			c.logger.Error("connection failed", "error", err)
			continue
		}

		c.setConnected(conn)
		c.logger.Info("connected to rabbitmq")

		c.waitForDisconnect(conn)

		c.setDisconnected()
		c.logger.Warn("disconnected from rabbitmq")
	}
}

func (c *Client) cleanup() {
	c.mu.Lock()
	conn := c.conn
	c.conn = nil
	c.mu.Unlock()

	if conn != nil && !conn.IsClosed() {
		conn.Close()
	}

	c.readyMu.Lock()
	c.ready = false
	c.readyMu.Unlock()
}

func (c *Client) setConnected(conn *amqp091.Connection) {
	c.mu.Lock()
	c.conn = conn
	c.mu.Unlock()

	c.readyMu.Lock()
	c.ready = true
	close(c.readyCh)
	c.readyMu.Unlock()
}

func (c *Client) setDisconnected() {
	c.mu.Lock()
	c.conn = nil
	c.mu.Unlock()

	c.readyMu.Lock()
	c.ready = false
	c.readyCh = make(chan struct{})
	c.readyMu.Unlock()
}

func (c *Client) waitForDisconnect(conn *amqp091.Connection) {
	notifyClose := conn.NotifyClose(make(chan *amqp091.Error, 1))

	select {
	case err := <-notifyClose:
		if err != nil {
			c.logger.Warn("connection lost", "reason", err)
		}
	case <-c.ctx.Done():
	}
}

func (c *Client) connectWithBackoff() (*amqp091.Connection, error) {
	var attempt int

	for {
		if c.ctx.Err() != nil {
			return nil, c.ctx.Err()
		}

		conn, err := c.dial()
		if err == nil {
			return conn, nil
		}

		c.logger.Warn("dial failed", "attempt", attempt, "error", err)

		backoff := c.calculateBackoff(attempt)
		attempt++

		c.logger.Debug("waiting before retry", "duration", backoff)

		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
			continue
		case <-c.ctx.Done():
			timer.Stop()
			return nil, c.ctx.Err()
		}
	}
}

func (c *Client) calculateBackoff(attempt int) time.Duration {
	backoff := float64(c.cfg.ReconnectWait) * math.Pow(2, float64(attempt))
	if backoff > float64(c.cfg.MaxReconnectWait) {
		backoff = float64(c.cfg.MaxReconnectWait)
	}
	jitter := backoff * (0.8 + 0.4*rand.Float64())
	return time.Duration(jitter)
}

func (c *Client) dial() (*amqp091.Connection, error) {
	type result struct {
		conn *amqp091.Connection
		err  error
	}

	ch := make(chan result, 1)

	go func() {
		conn, err := amqp091.Dial(c.cfg.URL)
		ch <- result{conn, err}
	}()

	select {
	case res := <-ch:
		return res.conn, res.err

	case <-time.After(c.cfg.DialTimeout):
		go func() {
			res := <-ch
			if res.conn != nil {
				res.conn.Close()
			}
		}()
		return nil, fmt.Errorf("dial timeout after %v", c.cfg.DialTimeout)

	case <-c.ctx.Done():
		go func() {
			res := <-ch
			if res.conn != nil {
				res.conn.Close()
			}
		}()
		return nil, c.ctx.Err()
	}
}
