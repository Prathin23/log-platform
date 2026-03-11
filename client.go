package elastic

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/yourname/log-platform/internal/models"
)

const indexName = "logs"

// Client wraps the Elasticsearch client with our domain operations
type Client struct {
	es *elasticsearch.Client
}

// NewClient creates a new Elasticsearch client
func NewClient(addresses []string) (*Client, error) {
	cfg := elasticsearch.Config{Addresses: addresses}
	es, err := elasticsearch.NewClient(cfg)
	if err != nil {
		return nil, fmt.Errorf("creating es client: %w", err)
	}
	return &Client{es: es}, nil
}

// EnsureIndex creates the logs index with the correct mapping if it doesn't exist.
// The mapping tells Elasticsearch how to treat each field (keyword vs text etc.)
func (c *Client) EnsureIndex(ctx context.Context) error {
	mapping := `{
		"mappings": {
			"properties": {
				"id":          { "type": "keyword" },
				"timestamp":   { "type": "date" },
				"received_at": { "type": "date" },
				"service":     { "type": "keyword" },
				"level":       { "type": "keyword" },
				"message":     { "type": "text", "analyzer": "standard" },
				"trace_id":    { "type": "keyword" },
				"meta":        { "type": "object" }
			}
		},
		"settings": {
			"number_of_shards":   3,
			"number_of_replicas": 1,
			"refresh_interval":   "1s"
		}
	}`

	res, err := c.es.Indices.Create(indexName,
		c.es.Indices.Create.WithBody(strings.NewReader(mapping)),
		c.es.Indices.Create.WithContext(ctx),
	)
	if err != nil {
		return err
	}
	defer res.Body.Close()

	// 400 means index already exists — that's fine
	if res.IsError() && res.StatusCode != 400 {
		return fmt.Errorf("create index error: %s", res.String())
	}
	log.Println("[elastic] index ready")
	return nil
}

// Index stores a single log event in Elasticsearch.
// We use the event's UUID as the document ID — this makes the write idempotent:
// indexing the same event twice just overwrites with identical data.
func (c *Client) Index(ctx context.Context, event models.LogEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}

	res, err := c.es.Index(
		indexName,
		bytes.NewReader(data),
		c.es.Index.WithDocumentID(event.ID),
		c.es.Index.WithContext(ctx),
	)
	if err != nil {
		return fmt.Errorf("index request: %w", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		return fmt.Errorf("index response error: %s", res.String())
	}
	return nil
}

// Query searches Elasticsearch and returns matching log events.
// Designed to stay under 150ms by using efficient filters (not queries) where possible.
//
// Filters are cached by Elasticsearch and don't affect relevance scoring —
// they're much faster than full-text queries for exact matches like service/level.
func (c *Client) Query(ctx context.Context, req models.QueryRequest) (*models.QueryResponse, error) {
	start := time.Now()

	if req.Limit == 0 {
		req.Limit = 100
	}

	// Build the Elasticsearch query as a Go map (easier than string manipulation)
	must := []map[string]any{}
	filter := []map[string]any{}

	// Exact match filters — go into "filter" context for caching + speed
	if req.Service != "" {
		filter = append(filter, map[string]any{
			"term": map[string]any{"service": req.Service},
		})
	}
	if req.Level != "" {
		filter = append(filter, map[string]any{
			"term": map[string]any{"level": string(req.Level)},
		})
	}

	// Time range filter
	if !req.StartTime.IsZero() || !req.EndTime.IsZero() {
		timeRange := map[string]any{}
		if !req.StartTime.IsZero() {
			timeRange["gte"] = req.StartTime.Format(time.RFC3339)
		}
		if !req.EndTime.IsZero() {
			timeRange["lte"] = req.EndTime.Format(time.RFC3339)
		}
		filter = append(filter, map[string]any{
			"range": map[string]any{"timestamp": timeRange},
		})
	}

	// Full-text search on message field — goes into "must" for relevance scoring
	if req.Query != "" {
		must = append(must, map[string]any{
			"match": map[string]any{"message": req.Query},
		})
	}

	query := map[string]any{
		"query": map[string]any{
			"bool": map[string]any{
				"must":   must,
				"filter": filter,
			},
		},
		"size": req.Limit,
		"sort": []map[string]any{
			{"timestamp": map[string]any{"order": "desc"}},
		},
	}

	body, _ := json.Marshal(query)

	res, err := c.es.Search(
		c.es.Search.WithIndex(indexName),
		c.es.Search.WithBody(bytes.NewReader(body)),
		c.es.Search.WithContext(ctx),
	)
	if err != nil {
		return nil, fmt.Errorf("search request: %w", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		return nil, fmt.Errorf("search error: %s", res.String())
	}

	// Parse the Elasticsearch response envelope
	var esResp struct {
		Hits struct {
			Total struct {
				Value int `json:"value"`
			} `json:"total"`
			Hits []struct {
				Source models.LogEvent `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}

	if err := json.NewDecoder(res.Body).Decode(&esResp); err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}

	logs := make([]models.LogEvent, 0, len(esResp.Hits.Hits))
	for _, hit := range esResp.Hits.Hits {
		logs = append(logs, hit.Source)
	}

	return &models.QueryResponse{
		Total:  esResp.Hits.Total.Value,
		Logs:   logs,
		Took:   time.Since(start).Milliseconds(),
	}, nil
}
