package models

import "time"

// LogLevel represents the severity of a log event
type LogLevel string

const (
	DEBUG LogLevel = "DEBUG"
	INFO  LogLevel = "INFO"
	WARN  LogLevel = "WARN"
	ERROR LogLevel = "ERROR"
	FATAL LogLevel = "FATAL"
)

// LogEvent is the core data structure that flows through the entire pipeline.
// Every log ingested, queued in Kafka, and indexed in Elasticsearch uses this shape.
type LogEvent struct {
	ID        string            `json:"id"`                  // UUID assigned at ingestion time
	Timestamp time.Time         `json:"timestamp"`           // When the log was created (client time)
	ReceivedAt time.Time        `json:"received_at"`         // When our ingester received it
	Service   string            `json:"service"`             // Which service emitted this log
	Level     LogLevel          `json:"level"`               // Severity level
	Message   string            `json:"message"`             // The log message body
	TraceID   string            `json:"trace_id,omitempty"` // Optional distributed trace ID
	Meta      map[string]string `json:"meta,omitempty"`     // Arbitrary key-value metadata
}

// QueryRequest defines the filters a client can pass to the query API
type QueryRequest struct {
	Service   string    `json:"service,omitempty"`
	Level     LogLevel  `json:"level,omitempty"`
	StartTime time.Time `json:"start_time,omitempty"`
	EndTime   time.Time `json:"end_time,omitempty"`
	Query     string    `json:"query,omitempty"` // Full-text search on the message field
	Limit     int       `json:"limit,omitempty"` // Max results, defaults to 100
}

// QueryResponse wraps the results returned by the query API
type QueryResponse struct {
	Total  int         `json:"total"`
	Logs   []LogEvent  `json:"logs"`
	Took   int64       `json:"took_ms"` // Query latency in ms
}
