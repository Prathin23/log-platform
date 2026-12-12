# Distributed payment processing & reconciliation

A Java 21 and Spring Boot sandbox for answering a deceptively hard question. If the network drops after a payment, did the customer pay twice?

![A $42.50 payment with a $42.49 settlement highlighted for review](../docs/payments.png)

## Run it

From this directory with Docker Compose v2, run `docker compose up --build -d --wait`. Open the [settlement desk](http://localhost:8090) and the provisioned [Grafana dashboard](http://localhost:3090). All balances are simulated USD. Only the web ports bind to localhost.

1. Send $42.50 with **One cent short**. Open the reference to see the debit and credit. Kafka delivers the instruction to the simulated processor. The statement reports $42.49.
2. Open **Exceptions** and select **Correct report**. Only the statement changes. The ledger stays intact.
3. Try two partial refunds. Then select **Timeout & retry** for a new payment. It remains in RETRY for five seconds before the worker posts it. A missing settlement becomes an exception ten seconds after publication.

## How a payment moves

```mermaid
flowchart TD
  A[Request and idempotency key] --> B[PostgreSQL transaction]
  B --> C[Accounts and journal]
  B --> D[Outbox]
  D --> E[Kafka posted topic]
  E --> F[Simulated settlement worker]
  F --> G[Signed statement]
  G --> H[Reconciliation view]
  C --> H
```

A transaction-scoped advisory lock serializes identical request keys. Reusing a key with a changed body returns 409. Balances move in integer cents under ordered account locks. One journal row encodes both sides and the entries view expands it into two signed postings. Refunds lock the same accounts and check the remaining payment value. A declined instruction creates no journal row.

The publisher locks unsent rows with SKIP LOCKED, waits for Kafka acknowledgments and marks them sent. A process crash can replay a message. The statement key deduplicates deliveries. An independent PUT can submit a signed statement even for an unknown ID. The full outer join classifies unmatched and inconsistent records whenever queried. Redis caches immutable journal lookups for 15 minutes. PostgreSQL remains authoritative.

## API

```sh
curl -X POST http://localhost:8090/api/transfers -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-17' -d '{"cents":4250,"scenario":"NORMAL"}'
```

Repeat the command for the same ID. Use a fresh key and supply `original` with the payment UUID to refund. Scenarios are NORMAL, MISSING, TIMEOUT and SHORT. GET `/api/history?offset=0`, `/api/summary` or `/api/entries/{id}`. PUT a JSON integer to `/api/settlements/{id}` to simulate a corrected processor statement. Refund statements use negative cents.

## Verification

- `mvn verify` runs PostgreSQL Testcontainers tests with 24 competing requests per race. Requires JDK 21, Maven and Docker.
- `python smoke.py` exercises a running stack including exception correction. Run it before the load test on an idle instance.
- `docker compose run --rm load` runs k6 for 20 seconds with eight clients. Every payment is replayed and both receipts must match. Inspect Grafana while it runs.
- For a broker outage, run `docker compose stop broker`, post a payment, then `docker compose start broker`. Watch the backlog drain.
- `docker compose down` stops the stack. Add `-v` only to erase local demo history.

This is a local training system with two shared accounts, one broker and a simulated processor. The accounts deliberately serialize postings. The retry model covers a transient pre-post timeout. A real processor with an ambiguous external outcome would require a status inquiry before retry. There is no authentication, real card processing or bank connectivity.

### Recorded sandbox run

The [GitHub Actions run](https://github.com/Prathin23/log-platform/actions/runs/49027843567) passed all four Testcontainers tests and the full settlement smoke test. On the same runner, k6 sent 2,994 requests in 1,497 pairs with eight virtual users and a 100 ms pause between pairs. All paired IDs matched. The 95th percentile HTTP duration was 8.12 ms. This includes fast idempotent replays and measures the API response before asynchronous settlement. It is a regression workload on one host.
