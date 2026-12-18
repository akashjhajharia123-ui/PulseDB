"""Outbox relay: publish events that are in Postgres but not yet in Kafka.

Order of operations for each row: publish to Kafka, wait for the ack, then set published_at.
A crash between the two means the row is published again on restart. Kafka may then hold a
copy twice, which is fine because the worker's processed_events claim ignores the second one.
Nothing accepted by the API can be lost: it stays in the outbox until Kafka confirms it.
"""

import asyncio
import logging
import signal
from datetime import UTC, datetime

from sqlalchemy import select

from app.core.config import settings
from app.db.session import Session, engine
from app.models.base import Base
from app.models.entities import EventRecord
from app.observability import metrics
from app.services.ingestion import to_envelope
from app.services.retry import backoff
from app.streaming.base import Publisher

log = logging.getLogger("pulsedb.relay")


class OutboxRelay:
    def __init__(self, publisher: Publisher, batch_size: int | None = None) -> None:
        self.publisher = publisher
        self.batch_size = batch_size or settings.relay_batch_size

    async def run_once(self) -> int:
        """Publish one batch. Returns how many events were published."""
        async with Session() as s, s.begin():
            q = (
                select(EventRecord)
                .where(EventRecord.published_at.is_(None))
                .order_by(EventRecord.id)
                .limit(self.batch_size)
            )
            if engine.dialect.name == "postgresql":
                # Several relays can run at once; each locks different rows.
                q = q.with_for_update(skip_locked=True)
            rows = (await s.execute(q)).scalars().all()
            for row in rows:
                value = to_envelope(row).model_dump(mode="json")
                partition, offset = await self.publisher.publish(
                    settings.broker_topic, row.partition_key, value
                )
                row.published_at = datetime.now(UTC)
                row.publish_count += 1
                row.partition, row.offset = partition, offset
                if row.status in ("accepted", "requeued"):
                    row.status = "published"
        metrics.published.inc(len(rows))
        return len(rows)

    async def run_forever(self, stop: asyncio.Event) -> None:
        failures = 0
        while not stop.is_set():
            try:
                published = await self.run_once()
                failures = 0
            except Exception:  # broker or DB down: back off and try again, rows stay queued
                failures += 1
                log.exception("relay batch failed (attempt %s)", failures)
                published = 0
                await asyncio.sleep(backoff(failures, 0.5, 10))
            if published == 0:
                try:
                    await asyncio.wait_for(stop.wait(), settings.relay_poll_seconds)
                except TimeoutError:
                    pass


async def main() -> None:
    from app.streaming.kafka import KafkaPublisher

    logging.basicConfig(level=logging.INFO, format="%(asctime)s relay %(message)s")
    async with engine.begin() as c:
        await c.run_sync(Base.metadata.create_all)
    publisher = KafkaPublisher()
    await publisher.start()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    try:
        await OutboxRelay(publisher).run_forever(stop)
    finally:
        await publisher.stop()


if __name__ == "__main__":
    asyncio.run(main())
