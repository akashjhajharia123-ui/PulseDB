# Delivery Semantics
Target: at-least-once transport/processing with idempotent consumer effects, yielding effectively-once projections only inside the PostgreSQL transaction boundary.

- Crash before DB commit: no processed marker or projection; redelivery retries work.
- Crash after DB commit before offset commit: broker redelivers; `processed_events(event_id)` causes a no-op.
- Broker redelivery: same behavior; side effects are keyed by event ID.
- Worker restart: uncommitted messages are eligible for redelivery.
- Replay after success: default processor skips an existing processed marker.

Non-guarantees: no global ordering, no exactly-once transport, and no atomic acceptance-DB-to-broker transaction. The latter requires an outbox/CDC step not claimed here.
