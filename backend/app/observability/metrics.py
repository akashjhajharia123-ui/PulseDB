from prometheus_client import Counter, Gauge, Histogram

events_ingested = Counter("events_ingested_total", "Events accepted by the API")
duplicates = Counter("events_duplicate_total", "Duplicate event_ids rejected at ingestion")
published = Counter("events_published_total", "Events published to Kafka by the outbox relay")
processed = Counter("events_processed_total", "Events whose effects were committed")
redeliveries = Counter("events_redelivered_total", "Already-processed events delivered again")
failures = Counter("processing_failures_total", "Failed processing attempts", ["category"])
retries = Counter("retries_total", "Retries of transient failures")
dlq_total = Counter("dlq_events_total", "Events moved to the dead-letter queue")
replayed = Counter("replay_events_total", "Events re-queued by replay")
processing_latency = Histogram("processing_latency_seconds", "Time to process one event")
consumer_lag = Gauge("consumer_lag", "Messages behind the end of the topic", ["worker"])
