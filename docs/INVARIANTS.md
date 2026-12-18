# Invariants (checked by tests and by evals/chaos.py)

1. An `event_id` is stored once: `events.event_id` is unique, and a re-send returns `duplicate`.
2. Every accepted event ends up `processed` or `dlq`; none stays in the outbox or Kafka.
3. Each processed event has exactly one `processed_events` row and one projection.
4. The 1-minute window counts sum to the number of processed events (within the lateness bound).
5. A failed attempt leaves no partial effects (one transaction per attempt).
6. A dead-lettered event has one `dead_letters` row; replays update it, never duplicate it.
7. Replaying already-processed events changes no counts.
8. The API never reports "processed"; it reports "accepted" (stored), and processing is async.
