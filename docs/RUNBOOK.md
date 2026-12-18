# Runbook

Every check below uses the API (`/api/v1/...`), `/metrics` (Prometheus) or a SQL query.

## Events pile up in the outbox (`waiting_in_outbox` keeps growing)
The relay cannot reach Kafka, or it is not running.
1. Is the relay process up? Its log prints a stack trace for every failed batch.
2. Is Kafka reachable from the relay host (`PULSEDB_BROKER_BOOTSTRAP`)?
3. Nothing is lost while you fix it: rows stay in `events` with `published_at IS NULL` and
   are published, in order, once the relay reconnects (it backs off up to 10 s between tries).

## Consumer lag grows (`in_kafka` grows, `consumer_lag` metric rises)
Workers are slower than producers, or they keep crashing.
1. `GET /api/v1/workers`: are all workers `alive`? A worker silent for 10 s is shown as down.
2. Add workers. Throughput scales up to the topic's partition count (6 by default).
3. Crash-looping workers are safe for data (see DELIVERY_SEMANTICS.md) but stall their partitions.

## The DLQ grows (`dlq_events_total` rises)
1. `GET /api/v1/dlq` shows `failure_category` and the last error.
2. `transient` = retries ran out (a dependency was down). Fix the dependency, then
   `POST /api/v1/dlq/{id}/replay`.
3. `terminal` = bad data or an unknown event type. Fix the producer or add a handler first;
   replaying unchanged poison only sends it back to the DLQ.

## Replay safely
1. Dry run: `POST /api/v1/replay/jobs` with `"dry_run": true` returns how many events match
   and how many are already processed.
2. Real run: same body with `"dry_run": false`. Already-processed events are re-published but
   skipped by the worker, so a replay can never double-count.

## Check data integrity
```sql
-- Every event is either processed or dead-lettered once the pipeline is idle:
SELECT status, count(*) FROM events GROUP BY status;
-- Effects equal markers (no double effects):
SELECT (SELECT count(*) FROM processed_events) AS markers, (SELECT count(*) FROM projections) AS effects;
-- Window counts equal processed events (within the 10-minute lateness bound):
SELECT sum(value) FROM aggregate_buckets WHERE "window" = '1m' AND dimension = 'all';
```
`python evals/chaos.py` runs all of these checks automatically while killing processes.
