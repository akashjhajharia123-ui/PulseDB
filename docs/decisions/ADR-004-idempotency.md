# ADR-004: Idempotency
Accepted. Three database guarantees: a unique `events.event_id` (ingestion), a primary key on
`processed_events.event_id` claimed with `INSERT ... ON CONFLICT DO NOTHING` inside the same
transaction as the effects (processing), and aggregate counters updated with an atomic upsert
(`value = value + 1`) instead of read-modify-write, so concurrent workers never lose an update.
v0.1 checked the marker with a SELECT first, which let two concurrent workers race; the loser
hit a primary-key error and was wrongly sent to the DLQ. Fixed in v0.2 with a Postgres test.
