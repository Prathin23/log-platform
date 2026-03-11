package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/yourname/log-platform/internal/models"
)

// ProducerConfig holds all tunable knobs for the Kafka producer
type ProducerConfig struct {
	Brokers      []string
	Topic        string
	BatchSize    int           // How many messages to batch before flushing
	BatchTimeout time.Duration // Max time to wait before flushing an incomplete batch
	MaxRetries   int           // How many times to retry a failed write
	QueueBuffer  int           // Size of the in-memory channel used for backpressure
}

// DefaultProducerConfig returns sensible defaults tuned for 1M+ events/day
func DefaultProducerConfig(brokers []string, topic string) ProducerConfig {
	return ProducerConfig{
		Brokers:      brokers,
		Topic:        topic,
		BatchSize:    500,
		BatchTimeout: 10 * time.Millisecond,
		MaxRetries:   5,
		QueueBuffer:  10_000, // Buffer up to 10k events in memory
	}
}

// Producer wraps kafka-go's Writer and adds a buffered channel for backpressure.
//
// Backpressure: Instead of writing to Kafka directly from the HTTP handler,
// we push events into a buffered channel. A background goroutine drains it.
// If the channel is full, we reject the request (HTTP 429) rather than blocking —
// this prevents the ingester from slowing down under load.
type Producer struct {
	writer *kafka.Writer
	queue  chan models.LogEvent // Buffered channel = our backpressure valve
	config ProducerConfig
}

// NewProducer creates and starts a Producer.
// The background drain loop runs until ctx is cancelled.
func NewProducer(ctx context.Context, cfg ProducerConfig) *Producer {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		Topic:        cfg.Topic,
		Balancer:     &kafka.Hash{}, // Routes same service logs to same partition
		BatchSize:    cfg.BatchSize,
		BatchTimeout: cfg.BatchTimeout,
		MaxAttempts:  cfg.MaxRetries,
		// RequiredAcks = WriterConfig.RequireAll ensures at-least-once delivery:
		// Kafka won't confirm the write until ALL in-sync replicas have it.
		RequiredAcks: kafka.RequireAll,
		Async:        false, // Synchronous so we know when a batch is confirmed
	}

	p := &Producer{
		writer: writer,
		queue:  make(chan models.LogEvent, cfg.QueueBuffer),
		config: cfg,
	}

	go p.drainLoop(ctx)
	return p
}

// Enqueue adds a log event to the in-memory buffer.
// Returns an error if the buffer is full (backpressure signal).
func (p *Producer) Enqueue(event models.LogEvent) error {
	select {
	case p.queue <- event:
		return nil
	default:
		// Channel is full — signal backpressure to the caller
		return fmt.Errorf("ingestion buffer full: shedding load")
	}
}

// drainLoop continuously reads from the channel and writes to Kafka.
// It runs as a background goroutine for the lifetime of the service.
func (p *Producer) drainLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			log.Println("[producer] context cancelled, shutting down drain loop")
			p.writer.Close()
			return

		case event := <-p.queue:
			if err := p.writeWithRetry(ctx, event); err != nil {
				// At this point retries are exhausted — log and move on.
				// In production you'd push to a dead-letter topic instead.
				log.Printf("[producer] FAILED to write event %s after retries: %v\n", event.ID, err)
			}
		}
	}
}

// writeWithRetry serialises an event to JSON and writes it to Kafka.
// Uses exponential backoff between retries.
func (p *Producer) writeWithRetry(ctx context.Context, event models.LogEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal error: %w", err)
	}

	msg := kafka.Message{
		// Partition key = service name, so all logs from the same service
		// land on the same partition → preserving order per-service.
		Key:   []byte(event.Service),
		Value: data,
	}

	backoff := 100 * time.Millisecond
	for attempt := 1; attempt <= p.config.MaxRetries; attempt++ {
		err = p.writer.WriteMessages(ctx, msg)
		if err == nil {
			return nil // Success
		}
		log.Printf("[producer] write attempt %d/%d failed: %v\n", attempt, p.config.MaxRetries, err)
		time.Sleep(backoff)
		backoff *= 2 // Exponential backoff
	}
	return err
}

// QueueDepth returns the current number of events waiting in the buffer.
// Useful for exposing as a health/metrics endpoint.
func (p *Producer) QueueDepth() int {
	return len(p.queue)
}
