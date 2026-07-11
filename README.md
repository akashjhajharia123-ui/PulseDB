# PulseDB

PulseDB is a production-style real-time event ingestion, durable processing, replay, aggregation, failure-recovery, observability, and live analytics platform. It is deliberately a modular monolith around PostgreSQL and a Kafka-compatible Redpanda stream: enough real infrastructure to demonstrate distributed-systems boundaries without resume-driven microservices.

```mermaid
flowchart LR
 P[Producers / Python SDK] --> A[FastAPI ingestion]
 A --> D[(PostgreSQL acceptance log)]
 A --> K[(Redpanda / Kafka)]
 K --> W[Bounded worker]
 W --> D
 W --> R[Retry]
 W --> Q[DLQ]
 Q --> X[Replay]
 W --> G[Window aggregates]
 G --> D
 A --> L[WebSocket hub]
 L --> U[React dashboard]
```

## Core guarantees

- Acceptance and processing are separate states.
- `event_id` is unique in the persisted ingestion scope; a database unique constraint closes concurrent API races.
- Transport/processing target is at-least-once. Consumer effects are protected independently by `processed_events(event_id)` and unique projection keys.
- Ordering is only within a broker partition under a fixed partition count. `partition_key` is the Kafka message key.
- Retries are bounded, exponential and jittered. Terminal or exhausted events become durable DLQ evidence.
- Replay is bounded, auditable and duplicate-safe by default: already processed IDs are skipped.
- Aggregates use UTC event-time buckets (1m, 5m, 1h) with a 10-minute lateness bound.
- Live updates come from backend activity; production UI has no timer-generated metrics.

## What PulseDB Does Not Claim

- No global ordering.
- No magical exactly-once delivery.
- No infinite retention.
- No multi-region consensus.
- No complete Confluent-level schema compatibility; only a documented subset is checked.

## Event lifecycle

`validate -> authenticate/rate-limit -> durable acceptance record -> publish -> worker -> idempotency check -> handler -> projection + aggregate + processed marker transaction -> commit offset`. A crash after DB commit and before offset commit causes redelivery; the processed marker makes the repeated business effect a no-op.

## Quickstart

```bash
cp .env.example .env
docker compose up --build
# UI: http://localhost:5173  API docs: http://localhost:8000/docs
python scripts/run_demo.py
```

Without Docker, the backend defaults to SQLite for local development:

```bash
cd backend
python -m venv .venv && source .venv/bin/activate
pip install -e '.[dev]'
uvicorn app.main:app --reload
```

## API example

```bash
curl -X POST http://localhost:8000/api/v1/events \
  -H 'content-type: application/json' -H 'x-api-key: demo-key' \
  -d '{"event_id":"evt_demo123","event_type":"order.created","schema_version":1,"producer_id":"checkout","partition_key":"customer_123","occurred_at":"2026-07-10T10:00:00Z","payload":{"order_id":"ord_123","amount":2499,"currency":"INR"}}'
```

## SDK

```python
from pulsedb import PulseDBClient
with PulseDBClient() as client:
    client.send_event("order.created", "customer_123", {"order_id": "ord_123", "amount": 2499})
```

## Testing and evals

```bash
make test
make lint
make typecheck
python scripts/run_evals.py
cd frontend && npm ci && npm run lint && npm run typecheck && npm run build
```

The deterministic eval harness writes JSON, CSV and Markdown evidence under `evals/reports/`. It does not substitute for real broker integration tests.

## Benchmarking

See `benchmarks/README.md`. The harness records actual Locust results only; this repository makes no throughput claim from an unexecuted benchmark.

## Security

See `SECURITY.md`. API keys are development-friendly producer identification, not an enterprise identity system. Configure secrets through environment variables.

## Project structure

- `backend/app`: API, DB models, streaming adapters, worker, aggregation, replay-facing APIs, observability
- `backend/tests`: behavioral unit/integration/security tests
- `frontend`: React/TypeScript dashboard
- `sdk/python`: producer SDK
- `evals`: invariant-oriented evaluation harness
- `benchmarks`: Locust scenarios and evidence policy
- `docs`: semantics, invariants, backpressure, ADRs and runbooks
- `docker`: non-root backend and frontend images

## Limitations

The build environment used for this archive had no Docker binary, so Redpanda/PostgreSQL compose runtime checks were not executed there. The local fallback rate limiter is process-local; distributed deployments should use a Redis-backed token bucket. Replay cancellation and projection-generation rebuilds are not implemented. The dashboard has complete navigation and real API wiring, but several operational pages intentionally render honest empty states rather than fabricated data.

## Roadmap

1. Transactional outbox between acceptance DB commit and broker publication.
2. Redis-backed distributed rate limiting and pressure signals.
3. Staged retry topics with explicit delay tiers.
4. Projection generations for destructive rebuild replay.
5. Testcontainers real-infrastructure suite and measured benchmark reports.
