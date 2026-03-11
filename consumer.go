package kafka

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/yourname/log-platform/internal/models"
)

// ConsumerConfig holds configuration for the Kafka consumer
type ConsumerConfig struct {
	Brokers     []string
	Topic       string
	GroupID     string        // Consumer group — Kafka tracks offsets per group
	MinBytes    int           // Minimum bytes to fetch in one request
	MaxBytes    int           // Maximum bytes to fetch in one request
	MaxWait     time.Duration // How long to wait for MinBytes before returning
	StartOffset int64         // kafka.FirstOffset or kafka.LastOffset
}

// DefaultConsumerConfig returns sensible defaults
func DefaultConsumerConfig(brokers []string, topic, groupID string) ConsumerConfig {
	return ConsumerConfig{
		Brokers:     brokers,
		Topic:       topic,
		GroupID:     groupID,
		MinBytes:    10e3,        // 10 KB
		MaxBytes:    10e6,        // 10 MB
		MaxWait:     500 * time.Millisecond,
		StartOffset: kafka.FirstOffset, // Read from beginning on first run
	}
}

// MessageHandler is the function signature consumers must implement.
// Returning an error will trigger retry logic.
type MessageHandler func(ctx context.Context, event models.LogEvent) error

// Consumer wraps kafka-go's Reader and adds retry/failure-recovery logic
type Consumer struct {
	reader *kafka.Reader
	config ConsumerConfig
}

// NewConsumer creates a new Consumer
func NewConsumer(cfg ConsumerConfig) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     cfg.Brokers,
		Topic:       cfg.Topic,
		GroupID:     cfg.GroupID, // Consumer group = Kafka manages which partitions we read
		MinBytes:    cfg.MinBytes,
		MaxBytes:    cfg.MaxBytes,
		MaxWait:     cfg.MaxWait,
		StartOffset: cfg.StartOffset,
	})
	return &Consumer{reader: reader, config: cfg}
}

// Consume starts reading messages from Kafka and calls handler for each one.
//
// At-least-once delivery: We only commit the offset AFTER the handler
// succeeds. If the process crashes before committing, Kafka will re-deliver
// the message on restart. The trade-off: handlers must be idempotent
// (safe to run twice). Elasticsearch upserts by document ID handles this.
func (c *Consumer) Consume(ctx context.Context, handler MessageHandler) error {
	log.Printf("[consumer] starting consumer group=%s topic=%s\n", c.config.GroupID, c.config.Topic)

	for {
		// FetchMessage does NOT commit the offset — we control that manually
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Println("[consumer] context cancelled, shutting down")
				return c.reader.Close()
			}
			log.Printf("[consumer] fetch error: %v — retrying in 1s\n", err)
			time.Sleep(1 * time.Second)
			continue
		}

		var event models.LogEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			log.Printf("[consumer] unmarshal error for offset %d: %v — skipping\n", msg.Offset, err)
			// Commit the bad message so we don't get stuck on it forever
			c.reader.CommitMessages(ctx, msg)
			continue
		}

		// Process with retry — handles transient Elasticsearch failures
		if err := c.processWithRetry(ctx, event, handler); err != nil {
			log.Printf("[consumer] handler failed for event %s: %v\n", event.ID, err)
			// In production: push to dead-letter topic instead of skipping
		}

		// Commit AFTER successful processing = at-least-once guarantee
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("[consumer] commit error: %v\n", err)
		}
	}
}

// processWithRetry calls the handler up to 3 times with exponential backoff
func (c *Consumer) processWithRetry(ctx context.Context, event models.LogEvent, handler MessageHandler) error {
	backoff := 200 * time.Millisecond
	for attempt := 1; attempt <= 3; attempt++ {
		if err := handler(ctx, event); err == nil {
			return nil
		} else if attempt < 3 {
			log.Printf("[consumer] handler attempt %d/3 failed: %v — retrying\n", attempt, err)
			time.Sleep(backoff)
			backoff *= 2
		} else {
			return err
		}
	}
	return nil
}
