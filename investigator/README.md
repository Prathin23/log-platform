# Casebook · AI production incident investigator

A read-only diagnostic assistant for a local incident lab. Inject a controlled fault, follow the spike to a deployment and compare a ranked hypothesis with the exact log and gauge samples behind it. The default path runs on CPU and needs no API key.

![Connection pool hypothesis with error timeline and linked evidence](../docs/investigator.png)

## Run a case

From this directory, run `docker compose up --build -d --wait` with Docker Compose v2. Open [Casebook](http://localhost:8091), choose **Connection pool**, then **Inject & investigate**.

The simulator publishes a deployment, a baseline, a high pool utilization gauge and 16 recent errors. Inspect **Evidence**, **Runbooks** and **Draft report**. Export the draft as text. Select **Unknown signal** to see the assistant abstain, or **Quiet control** to check that two recent errors do not trigger a spike.

[FastAPI docs](http://localhost:8091/docs) and [Prometheus](http://localhost:9091) are available locally. Try `rate(signals_total[1m])`, `signals_invalid_total` and `signal_worker_ready`. Stop with `docker compose down`. Adding `-v` erases the demo data.

## Investigation path

```mermaid
flowchart TD
  A[JSON or OTLP] --> B[Kafka logs topic]
  B --> C[PostgreSQL events]
  D[React case view] --> E[FastAPI and LangGraph]
  E --> F[Read-only MCP tools]
  F --> C
  F --> G[Elasticsearch BM25]
  F --> H[pgvector cosine]
  G --> I[Reciprocal rank fusion]
  H --> I
  I --> J[Hypothesis and cited report]
  C --> J
```

- **Ingest.** FastAPI acknowledges a batch after Kafka accepts it. The consumer commits offsets after the PostgreSQL write, deduplicating event IDs on replay. Malformed messages increment a counter. Service counts update every five seconds in the dashboard. Click a service to refresh its investigation.
- **Detect.** Compare errors over five minutes with the average of the six preceding five-minute windows. Flag a spike at five or more errors and at least three times baseline. Correlate the most recent deployment in the last 30 minutes only if it precedes the first error in the current window. Correlation is explicitly qualified in the report.
- **Retrieve.** A TF-IDF logistic model trained on 20 short phrases maps each query and manual to four class affinities. pgvector ranks those vectors by cosine distance. Elasticsearch performs BM25 search over the manual text. Reciprocal rank fusion combines the two lists with a constant of 60. This is a small, domain-specific embedding space.
- **Reason.** A LangGraph workflow uses an MCP stdio session for two fixed operations, `recent_signals` and `find_runbooks`. It averages predictions over up to 12 recent errors and adds 0.28 for a corroborating metric over its threshold. Scores are ranking values. The workflow abstains if the leader scores below 0.4, leads by less than 0.09 or lacks a retrieved runbook. Logs cannot invoke tools.
- **Explain.** The report cites event IDs, the relevant manual and a concrete next check. It does not execute remediation. Review any draft before acting.

### Optional language model

With a local Ollama server reachable from Docker and a downloaded model, set `OLLAMA_URL=http://host.docker.internal:11434` and `OLLAMA_MODEL=qwen2.5:3b` in your shell before starting Compose. This sends the draft to the configured server for an additional two-sentence summary. The assistant keeps the deterministic report and displays a separate model draft only if the cited evidence IDs are present. Check any generated prose independently. Use only simulated telemetry.

## Send signals

The JSON log shape accepts the existing Go platform's service, timestamp, message, level, trace ID and event ID fields. Events without IDs get a UUID. For retry-safe delivery, supply a stable, globally unique ID. Timestamps use UTC by default.

```sh
curl -X POST http://localhost:8091/api/events -H 'Content-Type: application/json' -d '[
  {"service":"checkout","kind":"deploy","message":"build-42"},
  {"service":"checkout","kind":"metric","metric":"memory_pct","value":96},
  {"service":"checkout","level":"ERROR","message":"Worker killed after heap allocation failed"}
]'
```

Use `POST /v1/logs` or `POST /v1/metrics` for uncompressed OpenTelemetry HTTP protobuf with `service.name`. The adapter accepts log records and numeric gauges. The recognized gauge names are `memory_pct`, `pool_used_pct`, `upstream_ms` and `exception_count`. The simulator has an isolated Kafka broker. Run `python bridge.py` with both projects running to import the payments desk's first 100 open exceptions. Repeated imports deduplicate the same transaction and outcome.

## Evaluate

Run `python smoke.py` against the stack. Each of the six fixtures gets a fresh service name. The check compares predicted labels to expected ones after Kafka ingestion and MCP retrieval and verifies citations. The four fault messages are held out of the training phrases. Unknown and quiet controls test abstention. These synthetic scenarios exercise the workflow and do not estimate real-world diagnostic accuracy.

Run `pip install -r requirements.txt` and `python -m unittest -v` with Python 3.12 for offline tests. The browser test uses Playwright with Chrome. CI also uploads a live screenshot. The stack is a single-node sandbox with no authentication, redaction pipeline or retention policy. Keep it on localhost.

The [recorded evaluation](https://github.com/Prathin23/log-platform/actions/runs/49028108948) passed seven unit tests and classified all six synthetic scenarios as expected. The optional Ollama summary was disabled.
