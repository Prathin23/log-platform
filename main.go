package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/yourname/log-platform/internal/kafka"
	"github.com/yourname/log-platform/internal/models"
)

func main() {
	// --- Configuration from environment variables ---
	brokers := strings.Split(getEnv("KAFKA_BROKERS", "localhost:9092"), ",")
	topic := getEnv("KAFKA_TOPIC", "logs")
	port := getEnv("PORT", "8080")

	// --- Setup context for graceful shutdown ---
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// --- Create Kafka producer ---
	producerCfg := kafka.DefaultProducerConfig(brokers, topic)
	producer := kafka.NewProducer(ctx, producerCfg)
	log.Printf("[ingester] connected to Kafka brokers: %v\n", brokers)

	// --- HTTP routes ---
	mux := http.NewServeMux()

	// POST /logs — accepts a single log event
	mux.HandleFunc("POST /logs", func(w http.ResponseWriter, r *http.Request) {
		var event models.LogEvent
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}

		// Stamp server-side fields
		event.ID = uuid.New().String()
		event.ReceivedAt = time.Now().UTC()
		if event.Timestamp.IsZero() {
			event.Timestamp = event.ReceivedAt
		}

		// Enqueue — non-blocking, returns 429 if buffer is full (backpressure)
		if err := producer.Enqueue(event); err != nil {
			http.Error(w, "server busy, retry later", http.StatusTooManyRequests)
			return
		}

		w.WriteHeader(http.StatusAccepted) // 202 = received, not yet processed
		json.NewEncoder(w).Encode(map[string]string{"id": event.ID})
	})

	// POST /logs/batch — accepts up to 1000 log events at once
	mux.HandleFunc("POST /logs/batch", func(w http.ResponseWriter, r *http.Request) {
		var events []models.LogEvent
		if err := json.NewDecoder(r.Body).Decode(&events); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}
		if len(events) > 1000 {
			http.Error(w, "batch size exceeds 1000", http.StatusBadRequest)
			return
		}

		accepted := 0
		for i := range events {
			events[i].ID = uuid.New().String()
			events[i].ReceivedAt = time.Now().UTC()
			if events[i].Timestamp.IsZero() {
				events[i].Timestamp = events[i].ReceivedAt
			}
			if err := producer.Enqueue(events[i]); err == nil {
				accepted++
			}
		}

		w.WriteHeader(http.StatusAccepted)
		json.NewEncoder(w).Encode(map[string]int{
			"accepted": accepted,
			"rejected": len(events) - accepted,
		})
	})

	// GET /health — used by Docker and load balancers to check if we're alive
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{
			"status":      "ok",
			"queue_depth": producer.QueueDepth(),
		})
	})

	// --- Start HTTP server ---
	server := &http.Server{
		Addr:         ":" + port,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	// Graceful shutdown: wait for SIGTERM/SIGINT then drain in-flight requests
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
		<-sigCh
		log.Println("[ingester] shutdown signal received")
		cancel() // Stop the Kafka producer drain loop

		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer shutdownCancel()
		server.Shutdown(shutdownCtx)
	}()

	log.Printf("[ingester] listening on :%s\n", port)
	if err := server.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatalf("[ingester] server error: %v\n", err)
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
