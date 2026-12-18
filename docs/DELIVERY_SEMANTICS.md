# Delivery semantics

**At-least-once delivery, exactly-once effects.** Kafka may deliver an event more than once;
the database makes sure its effects (projection, counters, status) are applied once.

| Crash point | What happens | Why it is safe |
|---|---|---|
| API dies before the DB commit | Producer gets an error and retries with the same `event_id` | Nothing was stored |
| API dies after the DB commit | Event is in the outbox | The relay publishes it later |
| Relay dies before Kafka acks | Row still has `published_at IS NULL` | Published on the next run |
| Relay dies after the ack, before saving `published_at` | Event is published again, so Kafka holds it twice | The worker's claim skips the second copy |
| Worker dies mid-transaction | Postgres rolls the whole transaction back | No partial effects; Kafka redelivers |
| Worker dies after the DB commit, before the offset commit | Kafka redelivers | `processed_events` claim exists, so it is a no-op (`duplicate_skipped`) |
| Two workers get the same event at once | Both try to claim it | The primary key lets exactly one win; the other waits, then skips |

Measured: `evals/chaos.py` with 5,000 events, 11 worker and 1 relay SIGKILLs found 0 lost
events, 0 double-counted events and 178 redeliveries correctly skipped
(`evals/reports/chaos-report.md`).

Not guaranteed: global ordering (only per partition key), exactly-once *delivery* inside
Kafka, or effects outside Postgres (an email sent by a handler could be sent twice).
