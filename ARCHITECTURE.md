# Architecture

```
producer ──POST──▶ API ──INSERT──▶ Postgres `events` (outbox)
                                        │
                              outbox relay (FOR UPDATE SKIP LOCKED)
                                        │  publish, wait for ack, set published_at
                                        ▼
                               Kafka topic (6 partitions, key = partition_key)
                                        │  consumer group, manual offset commits
                                        ▼
            worker: one DB transaction = claim + projection + counters + status
                    │ transient error → retry with backoff (3 attempts)
                    │ exhausted / terminal → dead_letters table + DLQ topic
                    ▼
             commit Kafka offset (only after the DB commit)
```

A modular monolith: one codebase, three process types (`api`, `relay`, `worker`), each
scalable on its own. Postgres is the source of truth; Kafka is transport.

| Module | Responsibility |
|---|---|
| `app/api/routes.py` | Validation, auth, rate limit, ingestion, DLQ/replay endpoints, analytics, WebSocket |
| `app/services/ingestion.py` | Schema check and outbox insert |
| `app/workers/relay.py` | Outbox → Kafka |
| `app/workers/runner.py` | Kafka consumer loop, offset commits, heartbeats |
| `app/workers/processor.py` | Exactly-once effects, retries, dead-lettering |
| `app/replay/service.py` | DLQ and range replay (back through the outbox) |
| `app/streaming/` | Kafka adapter and an in-memory broker for tests |
