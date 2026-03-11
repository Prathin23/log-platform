package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/yourname/log-platform/internal/elastic"
	"github.com/yourname/log-platform/internal/models"
)

func main() {
	esAddresses := strings.Split(getEnv("ES_ADDRESSES", "http://localhost:9200"), ",")
	port := getEnv("PORT", "8081")

	esClient, err := elastic.NewClient(esAddresses)
	if err != nil {
		log.Fatalf("[api] failed to create ES client: %v\n", err)
	}

	mux := http.NewServeMux()

	// POST /query — flexible log search
	mux.HandleFunc("POST /query", func(w http.ResponseWriter, r *http.Request) {
		var req models.QueryRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}
		if req.Limit > 1000 {
			req.Limit = 1000
		}
		// 140ms timeout leaves 10ms headroom to stay within 150ms SLA
		queryCtx, cancel := context.WithTimeout(r.Context(), 140*time.Millisecond)
		defer cancel()

		result, err := esClient.Query(queryCtx, req)
		if err != nil {
			log.Printf("[api] query error: %v\n", err)
			http.Error(w, "query failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Query-Took-Ms", fmt.Sprintf("%d", result.Took))
		json.NewEncoder(w).Encode(result)
	})

	// GET /query?service=X&level=Y&q=text
	mux.HandleFunc("GET /query", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		req := models.QueryRequest{
			Service: q.Get("service"),
			Level:   models.LogLevel(q.Get("level")),
			Query:   q.Get("q"),
			Limit:   100,
		}
		queryCtx, cancel := context.WithTimeout(r.Context(), 140*time.Millisecond)
		defer cancel()

		result, err := esClient.Query(queryCtx, req)
		if err != nil {
			http.Error(w, "query failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(result)
	})

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})

	server := &http.Server{
		Addr:         ":" + port,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 15 * time.Second,
	}
	log.Printf("[api] listening on :%s\n", port)
	if err := server.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatalf("[api] server error: %v\n", err)
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
