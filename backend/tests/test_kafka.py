"""Same guarantees, checked against a real Kafka broker.

Run with:  PULSEDB_TEST_KAFKA=localhost:9092 pytest -m kafka
"""

import os
import uuid

import pytest

from app.core.config import settings
from app.schemas.events import EventEnvelope
from app.streaming.kafka import KafkaConsumer, KafkaPublisher
from app.workers.processor import Processor
from app.workers.relay import OutboxRelay
from tests.conftest import event_json
from tests.test_pipeline import counts

KAFKA = os.environ.get("PULSEDB_TEST_KAFKA")
pytestmark = [pytest.mark.kafka, pytest.mark.skipif(not KAFKA, reason="set PULSEDB_TEST_KAFKA")]


@pytest.fixture
async def kafka(monkeypatch):
    monkeypatch.setattr(settings, "broker_bootstrap", KAFKA)
    monkeypatch.setattr(settings, "broker_topic", f"pulsedb.test.{uuid.uuid4().hex[:8]}")
    publisher = KafkaPublisher()
    await publisher.start()
    yield publisher
    await publisher.stop()


async def consume(group: str, n: int, commit: bool) -> list[str]:
    consumer = KafkaConsumer(group=group)
    await consumer.start()
    outcomes: list[str] = []
    try:
        for _ in range(40):
            for m in await consumer.poll(timeout_ms=500):
                outcomes.append(await Processor().process(EventEnvelope.model_validate(m.value), m))
                if commit:
                    await consumer.commit(m)
            if len(outcomes) >= n:
                break
    finally:
        await consumer.stop()  # stopping without committing == a crashed worker
    return outcomes


async def test_kafka_redelivery_after_crash_counts_once(client, kafka):
    for i in range(30):
        await client.post("/api/v1/events", json=event_json(i))
    assert await OutboxRelay(kafka).run_once() == 30
    group = f"g-{uuid.uuid4().hex[:8]}"

    first = await consume(group, 30, commit=False)  # effects saved, offsets never committed
    assert first.count("processed") == 30

    second = await consume(group, 30, commit=True)  # Kafka re-delivers everything
    assert second.count("duplicate") == 30
    assert await counts() == {
        "processed_markers": 30,
        "projections": 30,
        "aggregate_total": 30,
        "dlq": 0,
    }

    third = await consume(group, 0, commit=True)  # offsets are now committed: nothing left
    assert third == []
