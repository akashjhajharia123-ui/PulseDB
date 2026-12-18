"""Accept an event: validate against its registered schema and write it to the outbox.

The API never talks to Kafka directly. Writing to Postgres is the only thing that has to
succeed for a 202; the outbox relay publishes the row afterwards. That removes the
"saved in the DB but never published" crash window.
"""

from datetime import timezone

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.db.session import Session
from app.models.entities import EventRecord, EventSchema
from app.observability.metrics import duplicates, events_ingested
from app.schemas.events import EventEnvelope
from app.services.schema_registry import validate_payload


async def accept(event: EventEnvelope) -> tuple[str, EventRecord]:
    async with Session() as s:
        schema = (
            await s.execute(
                select(EventSchema).where(
                    EventSchema.event_type == event.event_type,
                    EventSchema.version == event.schema_version,
                    EventSchema.status == "active",
                )
            )
        ).scalar_one_or_none()
        if schema:
            validate_payload(schema.schema_json, event.payload)  # raises -> 422

        record = EventRecord(
            event_id=event.event_id,
            event_type=event.event_type,
            schema_version=event.schema_version,
            producer_id=event.producer_id,
            partition_key=event.partition_key,
            occurred_at=event.occurred_at,
            payload=event.payload,
            metadata_json=event.metadata,
            trace_id=event.trace_id,
        )
        s.add(record)
        try:
            await s.commit()
        except IntegrityError:
            # Same event_id sent twice (e.g. a producer retry): the unique index rejects it.
            await s.rollback()
            duplicates.inc()
            existing = (
                await s.execute(select(EventRecord).where(EventRecord.event_id == event.event_id))
            ).scalar_one()
            return "duplicate", existing
        events_ingested.inc()
        return "accepted", record


def to_envelope(record: EventRecord) -> EventEnvelope:
    occurred = record.occurred_at
    if occurred.tzinfo is None:  # SQLite drops the timezone; values are always stored in UTC
        occurred = occurred.replace(tzinfo=timezone.utc)
    return EventEnvelope(
        event_id=record.event_id,
        event_type=record.event_type,
        schema_version=record.schema_version,
        producer_id=record.producer_id,
        partition_key=record.partition_key,
        occurred_at=occurred,
        payload=record.payload,
        metadata=record.metadata_json or {},
        trace_id=record.trace_id,
    )
