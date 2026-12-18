"""Database tables.

`events` is both the acceptance log and the transactional outbox: a row is written when the
API accepts an event (published_at IS NULL) and the outbox relay publishes it to Kafka later.
"""

from datetime import UTC, datetime

from sqlalchemy import JSON, DateTime, Float, Index, Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


def now() -> datetime:
    return datetime.now(UTC)


class EventRecord(Base):
    __tablename__ = "events"
    __table_args__ = (Index("ix_events_unpublished", "published_at", "id"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    event_id: Mapped[str] = mapped_column(String(128), unique=True, index=True)
    event_type: Mapped[str] = mapped_column(String(128), index=True)
    schema_version: Mapped[int]
    producer_id: Mapped[str] = mapped_column(String(128), index=True)
    partition_key: Mapped[str] = mapped_column(String(256))
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    ingested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)
    payload: Mapped[dict] = mapped_column(JSON)
    metadata_json: Mapped[dict] = mapped_column(JSON, default=dict)
    trace_id: Mapped[str | None] = mapped_column(String(128))
    # accepted -> published -> processed | dlq
    status: Mapped[str] = mapped_column(String(32), default="accepted", index=True)
    # Outbox columns: filled in by the relay once Kafka acknowledges the write.
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    publish_count: Mapped[int] = mapped_column(Integer, default=0)
    partition: Mapped[int | None]
    offset: Mapped[int | None]


class EventSchema(Base):
    __tablename__ = "event_schemas"
    __table_args__ = (UniqueConstraint("event_type", "version"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    event_type: Mapped[str] = mapped_column(String(128), index=True)
    version: Mapped[int]
    schema_json: Mapped[dict] = mapped_column(JSON)
    status: Mapped[str] = mapped_column(String(32), default="active")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)


class ProcessedEvent(Base):
    """Idempotency marker. The primary key makes "process this event once" a DB guarantee."""

    __tablename__ = "processed_events"

    event_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    processed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)
    worker_id: Mapped[str] = mapped_column(String(128))


class ProcessingAttempt(Base):
    __tablename__ = "processing_attempts"

    id: Mapped[int] = mapped_column(primary_key=True)
    event_id: Mapped[str] = mapped_column(String(128), index=True)
    attempt: Mapped[int]
    # success | failed | duplicate_skipped
    status: Mapped[str] = mapped_column(String(32), index=True)
    error_category: Mapped[str | None] = mapped_column(String(64))
    error_message: Mapped[str | None] = mapped_column(Text)
    worker_id: Mapped[str] = mapped_column(String(128))
    duration_ms: Mapped[float] = mapped_column(Float, default=0)
    attempted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)


class DeadLetterEvent(Base):
    __tablename__ = "dead_letters"

    id: Mapped[int] = mapped_column(primary_key=True)
    event_id: Mapped[str] = mapped_column(String(128), unique=True, index=True)
    original_event: Mapped[dict] = mapped_column(JSON)
    failure_category: Mapped[str] = mapped_column(String(64))
    error_message: Mapped[str] = mapped_column(Text)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    failed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)
    source_partition: Mapped[int | None]
    source_offset: Mapped[int | None]
    worker_id: Mapped[str | None] = mapped_column(String(128))
    # not_replayed | replay_requested | replayed
    replay_status: Mapped[str] = mapped_column(String(32), default="not_replayed")
    replay_count: Mapped[int] = mapped_column(Integer, default=0)


class ReplayJob(Base):
    __tablename__ = "replay_jobs"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    requested_by: Mapped[str] = mapped_column(String(128))
    criteria: Mapped[dict] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)
    dry_run: Mapped[bool] = mapped_column(default=True)
    event_count: Mapped[int] = mapped_column(Integer, default=0)
    already_processed: Mapped[int] = mapped_column(Integer, default=0)
    requeued: Mapped[int] = mapped_column(Integer, default=0)


class AggregateBucket(Base):
    __tablename__ = "aggregate_buckets"
    __table_args__ = (UniqueConstraint("window", "bucket_start", "metric", "dimension"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    window: Mapped[str] = mapped_column(String(8))
    bucket_start: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    metric: Mapped[str] = mapped_column(String(64))
    dimension: Mapped[str] = mapped_column(String(128), default="all")
    value: Mapped[float] = mapped_column(Float, default=0)
    count: Mapped[int] = mapped_column(Integer, default=0)


class Projection(Base):
    """The business effect of an event (e.g. an order row). One per event, enforced by the DB."""

    __tablename__ = "projections"
    __table_args__ = (UniqueConstraint("event_id", "kind"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    event_id: Mapped[str] = mapped_column(String(128))
    kind: Mapped[str] = mapped_column(String(64))
    data: Mapped[dict] = mapped_column(JSON)


class WorkerHeartbeat(Base):
    __tablename__ = "worker_heartbeats"

    worker_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)
    processed: Mapped[int] = mapped_column(Integer, default=0)
    lag: Mapped[int] = mapped_column(Integer, default=0)
