package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	kafkapkg "github.com/yourname/log-platform/internal/kafka"
	"github.com/yourname/log-platform/internal/elastic"
	"github.com/yourname/log-platform/internal/models"
)

func main() {
	// --- Configuration ---
	brokers := strings.Split(getEnv("KAFKA_BROKERS", "localhost:9092"), ",")
	topic := getEnv("KAFKA_TOPIC", "logs")
	groupID := getEnv("KAFKA_GROUP_ID", "log-consumer-group")
	esAddresses := strings.Split(getEnv("ES_ADDRESSES", "http://localhost:9200"), ",")

	// --- Context for graceful shutdown ---
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// --- Elasticsearch client ---
	esClient, err := elastic.NewClient(esAddresses)
	if err != nil {
		log.Fatalf("[consumer] failed to create ES client: %v\n", err)
	}

	// Wait for Elasticsearch to be ready (it takes a few seconds on startup)
	waitForES(ctx, esClient)

	// Ensure our index exists with the right mapping
	if err := esClient.EnsureIndex(ctx); err != nil {
		log.Fatalf("[consumer] failed to ensure index: %v\n", err)
	}

	// --- Kafka consumer ---
	consumerCfg := kafkapkg.DefaultConsumerConfig(brokers, topic, groupID)
	consumer := kafkapkg.NewConsumer(consumerCfg)

	// --- Graceful shutdown ---
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
		<-sigCh
		log.Println("[consumer] shutdown signal received")
		cancel()
	}()

	// --- Start consuming ---
	// The handler is called for every log event consumed from Kafka.
	// It indexes the event into Elasticsearch.
	log.Println("[consumer] starting consumer loop")
	err = consumer.Consume(ctx, func(ctx context.Context, event models.LogEvent) error {
		return esClient.Index(ctx, event)
	})

	if err != nil {
		log.Printf("[consumer] consumer stopped: %v\n", err)
	}
}

// waitForES retries connecting to Elasticsearch until it's ready.
// This is necessary because ES takes ~10-20s to start in Docker.
func waitForES(ctx context.Context, client *elastic.Client) {
	log.Println("[consumer] waiting for Elasticsearch...")
	for {
		if ctx.Err() != nil {
			return
		}
		checkCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := client.EnsureIndex(checkCtx)
		cancel()
		if err == nil {
			log.Println("[consumer] Elasticsearch is ready")
			return
		}
		log.Printf("[consumer] ES not ready yet: %v — retrying in 3s\n", err)
		time.Sleep(3 * time.Second)
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
