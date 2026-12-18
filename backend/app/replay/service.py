"""Replay = put events back in the outbox so the relay publishes them again.

Replay is safe by construction: an event that was already processed is skipped by the
worker's processed_events claim, so replaying a range can never double-count.
"""

import uuid

from sqlalchemy import select, update

from app.models.entities import DeadLetterEvent, EventRecord, ProcessedEvent, ReplayJob
from app.observability import metrics
from app.schemas.events import ReplayRequest


async def requeue(s, event_ids: list[str]) -> None:
    if not event_ids:
        return
    await s.execute(
        update(EventRecord)
        .where(EventRecord.event_id.in_(event_ids))
        .values(published_at=None, status="requeued")
    )
    metrics.replayed.inc(len(event_ids))


async def replay_dead_letter(s, dlq_id: int) -> DeadLetterEvent | None:
    row = await s.get(DeadLetterEvent, dlq_id)
    if row is None:
        return None
    row.replay_status = "replay_requested"
    row.replay_count += 1
    await requeue(s, [row.event_id])
    return row


async def create_replay_job(s, req: ReplayRequest, requested_by: str, limit: int) -> ReplayJob:
    q = select(EventRecord.event_id)
    if req.event_ids:
        q = q.where(EventRecord.event_id.in_(req.event_ids))
    if req.event_type:
        q = q.where(EventRecord.event_type == req.event_type)
    if req.start:
        q = q.where(EventRecord.occurred_at >= req.start)
    if req.end:
        q = q.where(EventRecord.occurred_at <= req.end)
    ids = list((await s.execute(q.limit(limit + 1))).scalars())
    if len(ids) > limit:
        raise ValueError("replay selection too large")
    done = (
        set(
            (
                await s.execute(
                    select(ProcessedEvent.event_id).where(ProcessedEvent.event_id.in_(ids))
                )
            ).scalars()
        )
        if ids
        else set()
    )
    job = ReplayJob(
        id="rpl_" + uuid.uuid4().hex,
        requested_by=requested_by,
        criteria=req.model_dump(mode="json"),
        dry_run=req.dry_run,
        event_count=len(ids),
        already_processed=len(done),
        requeued=0 if req.dry_run else len(ids),
    )
    s.add(job)
    if not req.dry_run:
        await requeue(s, ids)
    return job
