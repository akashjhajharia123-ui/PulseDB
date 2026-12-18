# PulseDB

An event pipeline that **never loses an event and never counts one twice, even when its
processes are killed mid-batch.** FastAPI ingestion, a transactional outbox, Kafka (or
Redpanda), idempotent workers on PostgreSQL, retries with backoff, a dead-letter queue with
replay, and a live dashboard.

```
producer → API → Postgres outbox → relay → Kafka → workers → Postgres (effects, counters)
                                                      └→ retries → dead-letter queue → replay
```

## Proof: the chaos test

`evals/chaos.py` starts the API, 1 relay and 3 workers as separate processes on real Postgres
and Kafka, sends 5,000 events (re-sending 10% of them, as producer retries do, and mixing in
events that fail), and **`kill -9`s workers and the relay while they work**. Then it checks the
database:

| Check | Result |
|---|---|
| every accepted event stored exactly once (5,000 of 5,482 sends) | PASS |
| no event lost: all processed or dead-lettered | PASS (0 lost) |
| each processable event has exactly one effect | PASS (4,987 / 4,987) |
| per-minute counters counted each event exactly once | PASS (4,987) |
| only poison events stay in the DLQ after replay | PASS (13) |
| crashes really caused redeliveries | PASS (178 redeliveries, all skipped) |

11 worker SIGKILLs, 1 relay SIGKILL, 38 DLQ replays. Full numbers:
[`evals/reports/chaos-report.md`](evals/reports/chaos-report.md). CI runs a 2,000-event
version of this test on every push.

## How it works

**1. The API only writes to Postgres (transactional outbox).** `POST /api/v1/events` validates
the event and inserts it into `events` with `published_at = NULL`, then returns `202`. A
unique index on `event_id` turns producer retries into `"duplicate"` instead of a second event.
The API never talks to Kafka, so there is no "saved but never published" crash window.

**2. The relay moves the outbox into Kafka.** It locks a batch of unpublished rows
(`FOR UPDATE SKIP LOCKED`, so several relays can run), publishes each with the
`partition_key` as the Kafka key (per-key ordering), waits for the broker ack (`acks=all`,
idempotent producer), and only then sets `published_at`. If it dies after the ack but before
saving, the event is published twice. That is allowed: step 3 absorbs it.

**3. Workers apply each event's effects exactly once.** For each message, a single
database transaction:
1. claims the event: `INSERT INTO processed_events (event_id) ... ON CONFLICT DO NOTHING`.
   If nothing was inserted, the event was already processed, so the worker skips it;
2. stores the business effect (projection);
3. updates the 1m / 5m / 1h counters with an atomic upsert (`value = value + 1`), so
   concurrent workers never overwrite each other;
4. marks the event `processed`.

The Kafka offset is committed **after** that transaction. A worker killed in between causes
a redelivery, and step 1 turns it into a no-op. This is at-least-once delivery with
exactly-once effects.

**4. Failures.** Transient errors (timeouts, lost connections) are retried with exponential
backoff and jitter (3 attempts). Each attempt is its own transaction, so a failed attempt
leaves nothing behind. Exhausted or terminal errors (bad data, unknown type) go to
`dead_letters` and a DLQ topic. Replay puts the event back in the outbox; replaying an
already-processed event is skipped by the claim, so replays are always safe.

More detail: [delivery semantics, crash by crash](docs/DELIVERY_SEMANTICS.md) ·
[invariants](docs/INVARIANTS.md) · [architecture](ARCHITECTURE.md) ·
[decisions](docs/decisions) · [runbook](docs/RUNBOOK.md)

## Run it

```bash
cp .env.example .env
docker compose up --build --scale worker=3
# Dashboard: http://localhost:5173   API docs: http://localhost:8000/docs
python scripts/run_demo.py            # sends 200 demo events
```

Without Docker: run Postgres and Kafka locally, then in `backend/`:
```bash
pip install -e '.[dev]'
uvicorn app.main:app --reload          # API
python -m app.workers.relay            # outbox relay
python -m app.workers.runner           # worker (start several)
```

## Tests

```bash
cd backend
pytest                                 # SQLite + in-memory broker (19 tests)
PULSEDB_DATABASE_URL=postgresql+asyncpg://pulsedb:pulsedb@localhost:5432/pulsedb \
PULSEDB_TEST_KAFKA=localhost:9092 pytest   # + Postgres concurrency and real-Kafka tests (22)
cd .. && python evals/chaos.py --events 5000   # the chaos test (needs Postgres + Kafka)
```

Tests cover: duplicate ingestion, relay publishing once, worker crash before offset commit,
relay crash after publish, transient retry, DLQ then replay, terminal failures, duplicate-safe
range replay, 8 workers racing on one event, and 200 concurrent counter updates.

## API

| Method | Path | Purpose |
|---|---|---|
| POST | `/api/v1/events`, `/api/v1/events/batch` | Ingest (needs `x-api-key`) |
| GET | `/api/v1/events`, `/api/v1/events/{id}` | Browse events and their processing attempts |
| POST/GET | `/api/v1/schemas/{type}/versions` | JSON Schema registry with compatibility checks |
| GET | `/api/v1/dlq` · POST `/api/v1/dlq/{id}/replay` | Dead-letter queue and replay |
| POST | `/api/v1/replay/jobs` | Range replay (dry run by default) |
| GET | `/api/v1/analytics/overview`, `/analytics/timeseries` | Pipeline counts and per-window throughput |
| GET | `/api/v1/workers` | Worker liveness and lag (heartbeats) |
| WS | `/api/v1/live` | Overview snapshot every second |
| GET | `/metrics`, `/health`, `/ready` | Prometheus metrics and probes |

## Limits (on purpose)

- Ordering is per `partition_key`, not global.
- "Exactly once" covers effects stored in Postgres. A handler that called an external API
  (e.g. sent an email) could still do that twice.
- The rate limiter is per API process; several API replicas would need Redis.
- Workers handle one message at a time per process; scale by adding workers, up to the
  topic's partition count.

## Stack

Python 3.12 · FastAPI · SQLAlchemy 2 (async) · PostgreSQL 16 · Kafka / Redpanda (aiokafka) ·
Prometheus · React + TypeScript + Recharts · pytest · GitHub Actions
