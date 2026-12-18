# ADR-010: Transactional outbox
Accepted. The API writes the event row and returns 202; a separate relay publishes unpublished
rows to Kafka and only then sets `published_at`. This closes the v0.1 crash window where an
event could be stored but never published. Cost: one extra hop of latency (relay poll interval,
200 ms by default) and possible duplicate publishes, which the worker's claim absorbs.
Several relays can run at once because rows are locked with `FOR UPDATE SKIP LOCKED`.
