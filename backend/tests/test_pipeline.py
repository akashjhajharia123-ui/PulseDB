"""End-to-end pipeline tests: API -> outbox -> broker -> worker -> Postgres.

These use the in-memory broker so they run anywhere; tests/test_kafka.py repeats the key
scenarios against a real Kafka broker.
"""

import asyncio

from sqlalchemy import func, select

from app.core.config import settings
from app.db.session import Session
from app.models.entities import (
    AggregateBucket,
    DeadLetterEvent,
    EventRecord,
    ProcessedEvent,
    ProcessingAttempt,
    Projection,
)
from app.schemas.events import EventEnvelope
from app.streaming.memory import InMemoryBroker
from app.workers.processor import Processor
from app.workers.relay import OutboxRelay
from tests.conftest import envelope, event_json, postgres_only


async def scalar(q):
    async with Session() as s:
        return (await s.execute(q)).scalar_one()


async def counts() -> dict[str, int]:
    """The numbers that must never be wrong: effects, markers, and the windowed total."""
    return {
        "processed_markers": await scalar(select(func.count()).select_from(ProcessedEvent)),
        "projections": await scalar(select(func.count()).select_from(Projection)),
        "aggregate_total": int(
            await scalar(
                select(func.coalesce(func.sum(AggregateBucket.value), 0)).where(
                    AggregateBucket.window == "1m", AggregateBucket.dimension == "all"
                )
            )
        ),
        "dlq": await scalar(select(func.count()).select_from(DeadLetterEvent)),
    }


async def drain(consumer, processor, commit: bool = True) -> list[str]:
    outcomes = []
    while msgs := await consumer.poll(timeout_ms=0):
        for m in msgs:
            outcomes.append(await processor.process(EventEnvelope.model_validate(m.value), m))
            if commit:
                await consumer.commit(m)
    return outcomes


async def test_api_accepts_once_and_does_not_process_inline(client):
    first = await client.post("/api/v1/events", json=event_json(1))
    again = await client.post("/api/v1/events", json=event_json(1))
    assert first.status_code == 202 and first.json()["status"] == "accepted"
    assert again.json()["status"] == "duplicate"
    row = (await client.get("/api/v1/events/evt_test_1")).json()
    assert row["status"] == "accepted" and row["published_at"] is None  # waiting in the outbox


async def test_api_requires_key_and_validates_schema(client):
    assert (
        await client.post("/api/v1/events", json=event_json(1), headers={"x-api-key": "nope"})
    ).status_code == 401
    schema = {
        "type": "object",
        "properties": {"order_id": {"type": "string"}},
        "required": ["order_id"],
    }
    assert (
        await client.post(
            "/api/v1/schemas/order.created/versions", json={"version": 1, "schema": schema}
        )
    ).status_code == 200
    bad = event_json(2)
    bad["payload"] = {"amount": 5}
    assert (await client.post("/api/v1/events", json=bad)).status_code == 422
    breaking = {
        "version": 2,
        "schema": {"type": "object", "properties": {"order_id": {"type": "integer"}}},
    }
    assert (
        await client.post("/api/v1/schemas/order.created/versions", json=breaking)
    ).status_code == 409


async def test_relay_publishes_each_event_once(client):
    for i in range(10):
        await client.post("/api/v1/events", json=event_json(i))
    broker = InMemoryBroker()
    relay = OutboxRelay(broker)
    assert await relay.run_once() == 10
    assert await relay.run_once() == 0
    assert len(broker.messages(settings.broker_topic)) == 10


async def test_end_to_end_every_event_counted_once(client):
    for i in range(25):
        await client.post("/api/v1/events", json=event_json(i))
    broker = InMemoryBroker()
    await OutboxRelay(broker).run_once()
    outcomes = await drain(broker.consumer(settings.broker_topic), Processor())
    assert outcomes.count("processed") == 25
    assert await counts() == {
        "processed_markers": 25,
        "projections": 25,
        "aggregate_total": 25,
        "dlq": 0,
    }
    overview = (await client.get("/api/v1/analytics/overview")).json()
    assert overview["processed"] == 25 and overview["waiting_in_outbox"] == 0


async def test_worker_crash_before_offset_commit_causes_no_double_count(client):
    for i in range(20):
        await client.post("/api/v1/events", json=event_json(i))
    broker = InMemoryBroker()
    await OutboxRelay(broker).run_once()
    consumer = broker.consumer(settings.broker_topic)
    # Effects committed to Postgres, but the worker "dies" before committing Kafka offsets...
    await drain(consumer, Processor(), commit=False)
    consumer.crash()
    # ...so a new worker receives all 20 messages again.
    second = await drain(consumer, Processor())
    assert second.count("duplicate") == 20
    assert await counts() == {
        "processed_markers": 20,
        "projections": 20,
        "aggregate_total": 20,
        "dlq": 0,
    }
    skipped = await scalar(
        select(func.count()).where(ProcessingAttempt.status == "duplicate_skipped")
    )
    assert skipped == 20


async def test_relay_crash_after_publish_duplicates_in_kafka_but_not_in_effects(client):
    for i in range(5):
        await client.post("/api/v1/events", json=event_json(i))
    broker = InMemoryBroker()
    await OutboxRelay(broker).run_once()
    # Simulate the relay dying after Kafka acked but before published_at was saved.
    async with Session() as s, s.begin():
        for row in (await s.execute(select(EventRecord))).scalars():
            row.published_at = None
    await OutboxRelay(broker).run_once()
    assert len(broker.messages(settings.broker_topic)) == 10  # every event is in Kafka twice
    outcomes = await drain(broker.consumer(settings.broker_topic), Processor())
    assert outcomes.count("processed") == 5 and outcomes.count("duplicate") == 5
    assert (await counts())["aggregate_total"] == 5


async def test_transient_failure_is_retried_then_succeeds(monkeypatch):
    monkeypatch.setattr(settings, "failure_injection", True)
    event = envelope(1, _simulate="transient:2")
    assert await Processor(max_attempts=3).process(event) == "processed"
    failed = await scalar(select(func.count()).where(ProcessingAttempt.status == "failed"))
    assert failed == 2
    assert (await counts())["aggregate_total"] == 1  # failed attempts left no partial effects


async def test_exhausted_retries_go_to_dlq_and_replay_recovers(client, monkeypatch):
    monkeypatch.setattr(settings, "failure_injection", True)
    await client.post("/api/v1/events", json=event_json(1, _simulate="transient:4"))
    broker = InMemoryBroker()
    consumer = broker.consumer(settings.broker_topic)
    await OutboxRelay(broker).run_once()
    assert await drain(consumer, Processor(max_attempts=3)) == ["dlq"]
    dlq = (await client.get("/api/v1/dlq")).json()
    assert dlq[0]["attempts"] == 3 and dlq[0]["failure_category"] == "transient"
    assert (await counts())["processed_markers"] == 0

    r = await client.post(f"/api/v1/dlq/{dlq[0]['id']}/replay")
    assert r.status_code == 202
    await OutboxRelay(broker).run_once()  # re-published through the outbox
    assert await drain(consumer, Processor(max_attempts=3)) == ["processed"]
    assert (await client.get("/api/v1/dlq")).json()[0]["replay_status"] == "replayed"
    assert (await counts())["aggregate_total"] == 1


async def test_terminal_failure_skips_retries(monkeypatch):
    monkeypatch.setattr(settings, "failure_injection", True)
    assert await Processor(max_attempts=5).process(envelope(1, _simulate="terminal")) == "dlq"
    failed = await scalar(select(func.count()).where(ProcessingAttempt.status == "failed"))
    assert failed == 1
    unknown = envelope(2).model_copy(update={"event_type": "unknown.type"})
    assert await Processor().process(unknown) == "dlq"


async def test_replaying_processed_events_is_a_no_op(client):
    for i in range(8):
        await client.post("/api/v1/events", json=event_json(i))
    broker = InMemoryBroker()
    consumer = broker.consumer(settings.broker_topic)
    await OutboxRelay(broker).run_once()
    await drain(consumer, Processor())
    dry = (await client.post("/api/v1/replay/jobs", json={"event_type": "order.created"})).json()
    assert dry["event_count"] == 8 and dry["already_processed"] == 8 and dry["requeued"] == 0
    real = (
        await client.post(
            "/api/v1/replay/jobs", json={"event_type": "order.created", "dry_run": False}
        )
    ).json()
    assert real["requeued"] == 8
    await OutboxRelay(broker).run_once()
    assert (await drain(consumer, Processor())).count("duplicate") == 8
    assert (await counts())["aggregate_total"] == 8


@postgres_only
async def test_same_event_processed_concurrently_counts_once():
    event = envelope(1)
    outcomes = await asyncio.gather(*(Processor().process(event) for _ in range(8)))
    assert outcomes.count("processed") == 1 and outcomes.count("duplicate") == 7
    assert await counts() == {
        "processed_markers": 1,
        "projections": 1,
        "aggregate_total": 1,
        "dlq": 0,
    }


@postgres_only
async def test_concurrent_workers_never_lose_aggregate_updates():
    events = [envelope(i) for i in range(200)]
    workers = [Processor() for _ in range(8)]
    await asyncio.gather(*(workers[i % 8].process(e) for i, e in enumerate(events)))
    assert (await counts())["aggregate_total"] == 200
