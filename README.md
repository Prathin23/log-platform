# Payment processing and incident investigation

[![Payment ledger](https://github.com/Prathin23/log-platform/actions/workflows/payments.yml/badge.svg)](https://github.com/Prathin23/log-platform/actions/workflows/payments.yml)
[![Incident investigator](https://github.com/Prathin23/log-platform/actions/workflows/investigator.yml/badge.svg)](https://github.com/Prathin23/log-platform/actions/workflows/investigator.yml)
[![Cross-service demo](https://github.com/Prathin23/log-platform/actions/workflows/combined.yml/badge.svg)](https://github.com/Prathin23/log-platform/actions/workflows/combined.yml)

Follow a payment from a double-entry journal to an incident report. Both applications run independently. A shared demo connects them using real events from the simulator.

| Project | What to try | Implementation |
| --- | --- | --- |
| [Distributed payment processing and reconciliation](payments/) | Replay a request, issue a partial refund, then compare the ledger with a short settlement. | Java 21, Spring Boot, PostgreSQL, Kafka, Redis, React, Prometheus, Grafana, Testcontainers, k6 |
| [AI production incident investigator](investigator/) | Inject a fault, inspect a correlated deployment and export an evidence-backed report. | Python, FastAPI, LangGraph, MCP, OpenTelemetry, Kafka, Elasticsearch, pgvector, scikit-learn, Prometheus, React |

| [Settlement desk](payments/) | [Investigation workspace](investigator/) |
| --- | --- |
| [![A short settlement](docs/payments.png)](payments/) | [![Deployment and incident timeline](docs/investigator.png)](investigator/) |

## Run the connected demo

Install Docker Compose v2 and Python 3.11 or newer. From the repository root, run the following commands on an idle stack. No model download, card data or API key is needed.

```sh
docker compose -f payments/compose.yaml up -d --build --wait
docker compose -f investigator/compose.yaml up -d --build --wait
python demo.py
```

The script creates five simulated $1 payments. Each processor statement comes back one cent short. The script forwards those five discrepancies and their transaction IDs to the investigator. It checks that the resulting hypothesis cites one of the actual payments.

Open [Clearing](http://localhost:8090) to inspect the two sides of a posting. Open [Casebook](http://localhost:8091) and select the `clearing-` service to inspect the cited evidence. The payment service and investigator each own a separate Kafka broker and database.

```sh
docker compose -f investigator/compose.yaml down
docker compose -f payments/compose.yaml down
```

## Reproducible checks

| Check | Observed outcome |
| --- | --- |
| [Payment replay load test](https://github.com/Prathin23/log-platform/actions/runs/49027843567) | 1,497 matching receipt pairs in 20 seconds with eight virtual users. Zero failed HTTP requests out of 2,994. |
| [Investigation evaluation](https://github.com/Prathin23/log-platform/actions/runs/49028108948) | All four injected faults identified, with correct abstention on an unknown signal and a quiet service. |

These are local Docker workloads on GitHub-hosted runners. The synthetic evaluation measures only the included cases.

## Original Go log platform

The original Go files and Compose configuration remain in the root. The investigator accepts the same JSON log fields. The earlier design notes below describe the intended Go package layout. Use the two project directories above for the tested applications.

<details>
<summary>Original architecture and setup notes</summary>

# Distributed Log Aggregation & Query Platform

A fault-tolerant, distributed log ingestion and query system built in Go.

**Capabilities:**
- Ingests **1M+ log events/day** via HTTP
- Buffers events through **Apache Kafka** for durability
- Stores and indexes all logs in **Elasticsearch**
- Queries logs with **<150ms latency**
- Runs entirely in **Docker**

---

## Architecture

```
                    ┌─────────────┐
HTTP Clients  ──►   │  Ingester   │  :8080
(your services)     │  (Go HTTP)  │
                    └──────┬──────┘
                           │  Kafka Producer
                           │  (buffered channel = backpressure)
                           ▼
                    ┌─────────────┐
                    │    Kafka    │  topic: logs
                    │ 3 partitions│  partition key: service name
                    └──────┬──────┘
                           │  Kafka Consumer Group
                           │  (at-least-once delivery)
                           ▼
                    ┌─────────────┐
                    │  Consumer   │
                    │  (Go)       │
                    └──────┬──────┘
                           │  Index by UUID (idempotent)
                           ▼
                    ┌─────────────┐
                    │Elasticsearch│  index: logs
                    │  3 shards   │
                    └──────┬──────┘
                           │
                    ┌──────┴──────┐
                    │  Query API  │  :8081
                    │  (Go HTTP)  │  140ms timeout
                    └─────────────┘
```

---

## Project Structure

```
log-platform/
├── cmd/
│   ├── ingester/main.go   # HTTP server — accepts logs, queues to Kafka
│   ├── consumer/main.go   # Reads Kafka, writes to Elasticsearch
│   └── api/main.go        # Query API backed by Elasticsearch
├── internal/
│   ├── models/log.go      # Shared data structures
│   ├── kafka/
│   │   ├── producer.go    # Kafka producer + backpressure buffer
│   │   └── consumer.go    # Kafka consumer + at-least-once delivery
│   └── elastic/
│       └── client.go      # Elasticsearch indexing + querying
├── docker/
│   ├── docker-compose.yml
│   ├── Dockerfile.ingester
│   ├── Dockerfile.consumer
│   └── Dockerfile.api
└── scripts/
    └── send_test_logs.sh  # Test script
```

---

## Quick Start

### Prerequisites
- Docker & Docker Compose
- Go 1.21+ (for local development)
- `jq` (for pretty JSON in test script)

### Run the full platform

```bash
# Clone the repo
git clone https://github.com/yourname/log-platform
cd log-platform

# Start everything (Zookeeper, Kafka, Elasticsearch, Kibana, all 3 services)
docker compose -f docker/docker-compose.yml up --build

# Wait ~30 seconds for all services to become healthy, then:
chmod +x scripts/send_test_logs.sh
./scripts/send_test_logs.sh
```

---

## API Reference

### Ingester (`localhost:8080`)

#### `POST /logs` — Ingest a single log

```bash
curl -X POST http://localhost:8080/logs \
  -H "Content-Type: application/json" \
  -d '{
    "service":  "auth-service",
    "level":    "ERROR",
    "message":  "database connection refused",
    "trace_id": "trace-abc-123",
    "meta":     {"host": "web-01"}
  }'
```

Response:
```json
{ "id": "550e8400-e29b-41d4-a716-446655440000" }
```

Returns `429 Too Many Requests` if the backpressure buffer is full.

#### `POST /logs/batch` — Ingest up to 1000 logs at once

```bash
curl -X POST http://localhost:8080/logs/batch \
  -H "Content-Type: application/json" \
  -d '[
    {"service": "api-gateway", "level": "INFO", "message": "request received"},
    {"service": "api-gateway", "level": "WARN", "message": "slow response >500ms"}
  ]'
```

#### `GET /health`

```json
{ "status": "ok", "queue_depth": 42 }
```

---

### Query API (`localhost:8081`)

#### `POST /query` — Full search with filters

```bash
curl -X POST http://localhost:8081/query \
  -H "Content-Type: application/json" \
  -d '{
    "service":    "auth-service",
    "level":      "ERROR",
    "start_time": "2024-01-01T00:00:00Z",
    "end_time":   "2024-01-02T00:00:00Z",
    "query":      "connection refused",
    "limit":      50
  }'
```

Response:
```json
{
  "total": 3,
  "took_ms": 12,
  "logs": [
    {
      "id": "550e8400-...",
      "timestamp": "2024-01-01T14:23:01Z",
      "service": "auth-service",
      "level": "ERROR",
      "message": "database connection refused",
      "trace_id": "trace-abc-123"
    }
  ]
}
```

#### `GET /query` — Quick search via URL params

```bash
# Filter by service
curl "http://localhost:8081/query?service=auth-service"

# Filter by level
curl "http://localhost:8081/query?level=ERROR"

# Full-text search
curl "http://localhost:8081/query?q=connection+refused"

# Combined
curl "http://localhost:8081/query?service=auth-service&level=ERROR&q=database"
```

---

## Key Design Decisions (for interviews / GitHub README)

### 1. Backpressure with a buffered channel
The ingester never writes directly to Kafka from the HTTP handler. Instead:
- Events go into a **buffered in-memory channel** (10,000 slots)
- A **background goroutine** drains the channel and writes to Kafka
- If the channel is full, the HTTP handler returns **429** instead of blocking

This keeps the ingester's HTTP response time fast (<5ms) even when Kafka is slow.

### 2. Kafka partitioning by service name
Using `service` as the partition key means:
- All logs from `auth-service` go to the same partition
- **Order is preserved** per service
- Consumer instances can be scaled horizontally (one per partition)

### 3. At-least-once delivery
- Kafka offsets are only committed **after** a message is successfully written to Elasticsearch
- If the consumer crashes mid-processing, Kafka re-delivers the message on restart
- Elasticsearch writes are **idempotent** (we use the event UUID as the document ID), so duplicate deliveries are safe

### 4. <150ms query latency
Three techniques keep queries fast:
- **Filter context** for exact matches (service, level) — Elasticsearch caches filter results
- **Range query** on indexed `timestamp` field
- **140ms timeout** on the query API context — fails fast instead of hanging

### 5. Failure recovery
- Kafka producer: exponential backoff, up to 5 retries per message
- Kafka consumer: retries handler 3 times before skipping to dead-letter
- Consumer startup: waits for Elasticsearch with polling before starting

---

## Scaling to Production

| Concern | Current (dev) | Production approach |
|---------|--------------|---------------------|
| Kafka | 1 broker, 3 partitions | 3+ brokers, replication factor 3 |
| Elasticsearch | Single node | 3+ node cluster, dedicated master nodes |
| Consumers | 1 instance | Scale to match partition count: `--scale consumer=3` |
| Ingester | 1 instance | Multiple instances behind a load balancer |
| Log retention | 7 days in Kafka | ILM policy in ES: hot/warm/cold/delete tiers |

---

## Pushing to GitHub

```bash
git init
git add .
git commit -m "feat: distributed log aggregation platform"
git remote add origin https://github.com/yourname/log-platform.git
git push -u origin main
```

</details>
