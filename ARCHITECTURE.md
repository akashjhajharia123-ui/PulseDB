# Architecture
PulseDB uses a modular monolith because correctness boundaries are clearer than a set of empty services. FastAPI owns validation and acceptance; PostgreSQL is the audit/idempotency store; Redpanda supplies durable partitioned transport; workers execute typed handlers; projection and processed-marker writes share one DB transaction; WebSocket fan-out is bounded per client.

The production adapter uses Kafka keys for partition-aware routing and manual commits. The in-memory adapter is explicitly test/development-only and non-durable. A fixed BLAKE2 partition helper is used where deterministic local partition metadata is needed; changing partition count can remap keys.

A known crash window exists between DB acceptance and broker publish in the current compact implementation. A transactional outbox is the highest-priority improvement. This limitation is stated rather than hidden.
