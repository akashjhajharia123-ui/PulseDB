"""Worker process: read from Kafka, process, then commit the offset.

The offset is committed only AFTER the event's effects are committed in Postgres. If the
worker dies in between, Kafka re-delivers the message to another worker, and the
processed_events claim turns the second delivery into a no-op (at-least-once delivery,
exactly-once effects).
"""

import asyncio
import logging
import signal
import time
from datetime import UTC, datetime

from pydantic import ValidationError

from app.core.config import settings
from app.db.session import Session, engine, upsert
from app.models.base import Base
from app.models.entities import WorkerHeartbeat
from app.observability import metrics
from app.schemas.events import EventEnvelope
from app.streaming.base import Consumer
from app.workers.processor import Processor

log = logging.getLogger("pulsedb.worker")


async def run(consumer: Consumer, processor: Processor, stop: asyncio.Event) -> None:
    handled = 0
    last_beat = 0.0
    while not stop.is_set():
        for msg in await consumer.poll(timeout_ms=500, max_records=100):
            try:
                event = EventEnvelope.model_validate(msg.value)
            except ValidationError:
                # A malformed message can never succeed; skip it instead of blocking the partition.
                log.error("skipping malformed message at %s/%s", msg.partition, msg.offset)
                await consumer.commit(msg)
                continue
            await processor.process(event, source=msg)
            if settings.commit_delay_ms:  # chaos testing: widen the crash window on purpose
                await asyncio.sleep(settings.commit_delay_ms / 1000)
            await consumer.commit(msg)
            handled += 1
            if stop.is_set():
                break
        if time.monotonic() - last_beat > 2:
            last_beat = time.monotonic()
            await heartbeat(processor.worker_id, handled, await consumer.lag())


async def heartbeat(worker_id: str, handled: int, lag: int) -> None:
    metrics.consumer_lag.labels(worker_id).set(lag)
    async with Session() as s, s.begin():
        values = {
            "worker_id": worker_id,
            "seen_at": datetime.now(UTC),
            "processed": handled,
            "lag": lag,
        }
        stmt = upsert(s, WorkerHeartbeat.__table__).values(**values)
        await s.execute(stmt.on_conflict_do_update(index_elements=["worker_id"], set_=values))


async def main() -> None:
    from app.streaming.kafka import KafkaConsumer, KafkaPublisher

    logging.basicConfig(level=logging.INFO, format="%(asctime)s worker %(message)s")
    async with engine.begin() as c:
        await c.run_sync(Base.metadata.create_all)
    consumer, dlq_publisher = KafkaConsumer(), KafkaPublisher()
    await consumer.start()
    await dlq_publisher.start()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)  # graceful: finish the current message first
    processor = Processor(dlq_publisher=dlq_publisher)
    log.info("started %s", processor.worker_id)
    try:
        await run(consumer, processor, stop)
    finally:
        await consumer.stop()
        await dlq_publisher.stop()


if __name__ == "__main__":
    asyncio.run(main())
