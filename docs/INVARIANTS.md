# Invariants
1. One `event_id` cannot create duplicate logical projection effects within retained DB state.
2. A terminal event creates at most one DLQ row because `dead_letters.event_id` is unique.
3. Replay evidence retains source criteria/job identity; DLQ replay never deletes the DLQ row.
4. Same partition key maps consistently under a fixed partition count.
5. API acceptance never reports processing success.
6. Envelope/schema validation failures do not enter normal processing.
7. Live fan-out cannot create unbounded per-client queues.
8. Aggregate increments occur only in the same first-success transaction guarded by the processed marker.
