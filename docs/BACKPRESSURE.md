# Backpressure
- API: per-producer token bucket (`PULSEDB_RATE_PER_SEC`, `PULSEDB_RATE_BURST`) returns 429 with
  `Retry-After`. Batches are capped at 100 events and payloads at 64 KiB.
- Outbox: if Kafka is slow or down, events wait in Postgres; the API keeps accepting.
- Workers: each worker handles one message at a time and commits after each; add workers
  (up to the partition count) to scale. Lag is reported per worker via heartbeats.
- Dashboard: the WebSocket sends one snapshot per second, independent of event volume.
The rate limiter is per API process; with several API replicas it should move to Redis.
