"""Process one event so that its effects happen exactly once, even if Kafka delivers it twice.

Everything an event changes is written in ONE database transaction:
  1. claim the event: INSERT INTO processed_events ... ON CONFLICT DO NOTHING
  2. store the projection (business effect)
  3. add +1 to the time-window counters with an atomic upsert
  4. mark the event processed
If any step fails, the whole transaction rolls back, including the claim, so a retry starts
clean. If the claim finds an existing row, the event was already processed (a redelivery
after a crash) and nothing is changed.
"""

import asyncio
import time
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select, update

from app.aggregation.engine import WINDOWS, bucket_start, is_too_late
from app.core.config import settings
from app.db.session import Session, upsert
from app.models.entities import (
    AggregateBucket,
    DeadLetterEvent,
    EventRecord,
    ProcessedEvent,
    ProcessingAttempt,
    Projection,
)
from app.observability import metrics
from app.schemas.events import EventEnvelope
from app.services.retry import TerminalError, TransientError, backoff, classify
from app.streaming.base import Message, Publisher
from app.workers.handlers import registry

PROCESSED, DUPLICATE, DLQ = "processed", "duplicate", "dlq"


class Processor:
    def __init__(
        self,
        worker_id: str | None = None,
        max_attempts: int | None = None,
        dlq_publisher: Publisher | None = None,
    ) -> None:
        self.worker_id = worker_id or f"worker-{uuid.uuid4().hex[:8]}"
        self.max_attempts = max_attempts or settings.worker_max_attempts
        self.dlq_publisher = dlq_publisher

    async def process(self, event: EventEnvelope, source: Message | None = None) -> str:
        previous_failures = await self._failure_count(event.event_id)
        for attempt in range(1, self.max_attempts + 1):
            started = time.perf_counter()
            try:
                outcome = await self._apply(event, previous_failures + attempt - 1)
                metrics.processing_latency.observe(time.perf_counter() - started)
                return outcome
            except Exception as error:  # noqa: BLE001 - every failure is classified below
                category = classify(error)
                metrics.failures.labels(category).inc()
                await self._record_failure(event.event_id, attempt, category, error, started)
                if category == "transient" and attempt < self.max_attempts:
                    metrics.retries.inc()
                    await asyncio.sleep(
                        backoff(attempt, settings.retry_base_seconds, settings.retry_cap_seconds)
                    )
                    continue
                await self._dead_letter(event, category, error, previous_failures + attempt, source)
                return DLQ
        raise AssertionError("unreachable")

    async def _apply(self, event: EventEnvelope, failures_so_far: int) -> str:
        async with Session() as s, s.begin():
            claim = (
                upsert(s, ProcessedEvent.__table__)
                .values(event_id=event.event_id, worker_id=self.worker_id)
                .on_conflict_do_nothing(index_elements=["event_id"])
                .returning(ProcessedEvent.__table__.c.event_id)
            )
            if (await s.execute(claim)).first() is None:
                s.add(self._attempt(event.event_id, 0, "duplicate_skipped"))
                metrics.redeliveries.inc()
                return DUPLICATE

            self._maybe_inject_failure(event, failures_so_far)
            result = await registry.handle(event)

            await s.execute(
                upsert(s, Projection.__table__)
                .values(event_id=event.event_id, kind=result["kind"], data=result)
                .on_conflict_do_nothing(index_elements=["event_id", "kind"])
            )
            await self._count(s, event)
            await s.execute(
                update(EventRecord)
                .where(EventRecord.event_id == event.event_id)
                .values(status=PROCESSED)
            )
            await s.execute(
                update(DeadLetterEvent)
                .where(DeadLetterEvent.event_id == event.event_id)
                .values(replay_status="replayed")
            )
            s.add(self._attempt(event.event_id, failures_so_far + 1, "success"))
        metrics.processed.inc()
        return PROCESSED

    async def _count(self, s, event: EventEnvelope) -> None:
        """value = value + 1 in the database itself, so concurrent workers never lose an update."""
        now = datetime.now(UTC)
        if is_too_late(event.occurred_at, now, timedelta(minutes=settings.max_lateness_minutes)):
            return
        table = AggregateBucket.__table__
        for window in WINDOWS:
            for dimension in ("all", event.event_type):
                stmt = upsert(s, table).values(
                    window=window,
                    bucket_start=bucket_start(event.occurred_at, window),
                    metric="event_count",
                    dimension=dimension,
                    value=1,
                    count=1,
                )
                stmt = stmt.on_conflict_do_update(
                    index_elements=["window", "bucket_start", "metric", "dimension"],
                    set_={"value": table.c.value + 1, "count": table.c.count + 1},
                )
                await s.execute(stmt)

    def _maybe_inject_failure(self, event: EventEnvelope, failures_so_far: int) -> None:
        """Chaos testing only: payload {"_simulate": "transient:N"} fails the first N attempts,
        {"_simulate": "terminal"} always fails. Ignored unless PULSEDB_FAILURE_INJECTION=true."""
        if not settings.failure_injection:
            return
        rule = str(event.payload.get("_simulate", ""))
        if rule == "terminal":
            raise TerminalError("simulated terminal failure")
        if rule.startswith("transient:") and failures_so_far < int(rule.split(":")[1]):
            raise TransientError("simulated transient failure")

    async def _failure_count(self, event_id: str) -> int:
        async with Session() as s:
            q = select(func.count()).where(
                ProcessingAttempt.event_id == event_id, ProcessingAttempt.status == "failed"
            )
            return int((await s.execute(q)).scalar_one())

    def _attempt(self, event_id: str, attempt: int, status: str, **kw) -> ProcessingAttempt:
        return ProcessingAttempt(
            event_id=event_id, attempt=attempt, status=status, worker_id=self.worker_id, **kw
        )

    async def _record_failure(self, event_id, attempt, category, error, started) -> None:
        async with Session() as s, s.begin():
            s.add(
                self._attempt(
                    event_id,
                    attempt,
                    "failed",
                    error_category=category,
                    error_message=str(error)[:500],
                    duration_ms=(time.perf_counter() - started) * 1000,
                )
            )

    async def _dead_letter(self, event, category, error, attempts, source) -> None:
        values = {
            "event_id": event.event_id,
            "original_event": event.model_dump(mode="json"),
            "failure_category": category,
            "error_message": str(error)[:500],
            "attempts": attempts,
            "failed_at": datetime.now(UTC),
            "source_partition": source.partition if source else None,
            "source_offset": source.offset if source else None,
            "worker_id": self.worker_id,
            "replay_status": "not_replayed",
        }
        async with Session() as s, s.begin():
            stmt = upsert(s, DeadLetterEvent.__table__).values(**values)
            stmt = stmt.on_conflict_do_update(
                index_elements=["event_id"],
                set_={k: v for k, v in values.items() if k != "event_id"},
            )
            await s.execute(stmt)
            await s.execute(
                update(EventRecord).where(EventRecord.event_id == event.event_id).values(status=DLQ)
            )
        metrics.dlq_total.inc()
        if self.dlq_publisher is not None:
            # Also copy it to a DLQ topic so other systems can subscribe to failures.
            await self.dlq_publisher.publish(
                settings.dlq_topic,
                event.partition_key,
                values | {"failed_at": values["failed_at"].isoformat()},
            )
