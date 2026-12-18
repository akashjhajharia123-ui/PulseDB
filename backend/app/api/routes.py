"""HTTP API. Writes only to Postgres; Kafka is reached through the outbox relay."""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException, Query, WebSocket, WebSocketDisconnect
from sqlalchemy import func, select

from app.core.config import api_key_list, settings
from app.db.session import Session
from app.models.entities import (
    AggregateBucket,
    DeadLetterEvent,
    EventRecord,
    EventSchema,
    ProcessingAttempt,
    ReplayJob,
    WorkerHeartbeat,
)
from app.replay.service import create_replay_job, replay_dead_letter
from app.schemas.events import BatchRequest, EventEnvelope, ReplayRequest
from app.services import ingestion
from app.services.rate_limit import TokenBucketLimiter
from app.services.schema_registry import compatibility

router = APIRouter(prefix="/api/v1")
limiter = TokenBucketLimiter(settings.rate_per_sec, settings.rate_burst)


def as_dict(row: Any) -> dict[str, Any]:
    return {c.name: getattr(row, c.name) for c in row.__table__.columns}


async def producer(x_api_key: str = Header(default="")) -> str:
    if x_api_key not in api_key_list():
        raise HTTPException(401, "invalid producer API key")
    return x_api_key


async def rate_limited(key: str = Depends(producer)) -> str:
    ok, wait = await limiter.allow(key)
    if not ok:
        raise HTTPException(
            429, "rate limited", headers={"Retry-After": str(max(1, int(wait + 1)))}
        )
    return key


# ---------- ingestion ----------


@router.post("/events", status_code=202)
async def post_event(event: EventEnvelope, _: str = Depends(rate_limited)) -> dict[str, Any]:
    status, record = await ingestion.accept(event)
    return {"status": status, "event_id": event.event_id, "processing_status": record.status}


@router.post("/events/batch", status_code=202)
async def post_batch(batch: BatchRequest, _: str = Depends(rate_limited)) -> dict[str, Any]:
    if len(batch.events) > settings.max_batch_size:
        raise HTTPException(413, "batch too large")
    results = []
    for event in batch.events:
        outcome, _record = await ingestion.accept(event)
        results.append({"status": outcome, "event_id": event.event_id})
    return {"results": results}


@router.get("/events/{event_id}")
async def get_event(event_id: str) -> dict[str, Any]:
    async with Session() as s:
        row = (
            await s.execute(select(EventRecord).where(EventRecord.event_id == event_id))
        ).scalar_one_or_none()
        if row is None:
            raise HTTPException(404, "not found")
        attempts = (
            await s.execute(
                select(ProcessingAttempt)
                .where(ProcessingAttempt.event_id == event_id)
                .order_by(ProcessingAttempt.id)
            )
        ).scalars()
        return as_dict(row) | {"attempts": [as_dict(a) for a in attempts]}


@router.get("/events")
async def list_events(
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    event_type: str | None = None,
    status: str | None = None,
) -> list[dict[str, Any]]:
    q = select(EventRecord).order_by(EventRecord.id.desc()).limit(limit).offset(offset)
    if event_type:
        q = q.where(EventRecord.event_type == event_type)
    if status:
        q = q.where(EventRecord.status == status)
    async with Session() as s:
        return [as_dict(x) for x in (await s.execute(q)).scalars()]


# ---------- schema registry ----------


@router.post("/schemas/{event_type}/versions")
async def register_schema(
    event_type: str, body: dict, _: str = Depends(producer)
) -> dict[str, Any]:
    version = int(body.get("version", 1))
    schema = body.get("schema", body)
    async with Session() as s:
        prev = (
            (
                await s.execute(
                    select(EventSchema)
                    .where(EventSchema.event_type == event_type)
                    .order_by(EventSchema.version.desc())
                )
            )
            .scalars()
            .first()
        )
        ok, issues = (True, []) if prev is None else compatibility(prev.schema_json, schema)
        if not ok and not body.get("allow_breaking", False):
            raise HTTPException(409, {"compatible": False, "issues": issues})
        s.add(
            EventSchema(
                event_type=event_type,
                version=version,
                schema_json=schema,
                status=body.get("status", "active"),
            )
        )
        await s.commit()
    return {"event_type": event_type, "version": version, "compatible": ok, "issues": issues}


@router.get("/schemas/{event_type}")
async def list_schemas(event_type: str) -> list[dict[str, Any]]:
    async with Session() as s:
        q = (
            select(EventSchema)
            .where(EventSchema.event_type == event_type)
            .order_by(EventSchema.version)
        )
        return [
            {"version": x.version, "status": x.status, "schema": x.schema_json}
            for x in (await s.execute(q)).scalars()
        ]


# ---------- dead-letter queue and replay ----------


@router.get("/dlq")
async def list_dlq(
    limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0)
) -> list[dict[str, Any]]:
    async with Session() as s:
        q = select(DeadLetterEvent).order_by(DeadLetterEvent.id.desc()).limit(limit).offset(offset)
        return [as_dict(x) for x in (await s.execute(q)).scalars()]


@router.post("/dlq/{dlq_id}/replay", status_code=202)
async def replay_dlq(dlq_id: int, _: str = Depends(producer)) -> dict[str, Any]:
    async with Session() as s, s.begin():
        row = await replay_dead_letter(s, dlq_id)
        if row is None:
            raise HTTPException(404, "not found")
        return {"status": "requeued", "event_id": row.event_id, "replay_count": row.replay_count}


@router.post("/replay/jobs", status_code=202)
async def replay_job(req: ReplayRequest, key: str = Depends(producer)) -> dict[str, Any]:
    async with Session() as s, s.begin():
        try:
            job = await create_replay_job(s, req, key, settings.max_replay_size)
        except ValueError as e:
            raise HTTPException(413, str(e)) from e
        return as_dict(job)


@router.get("/replay/jobs")
async def list_replay_jobs() -> list[dict[str, Any]]:
    async with Session() as s:
        return [
            as_dict(x)
            for x in (
                await s.execute(select(ReplayJob).order_by(ReplayJob.created_at.desc()))
            ).scalars()
        ]


# ---------- analytics and health ----------


async def overview_snapshot() -> dict[str, Any]:
    async with Session() as s:
        counts = dict(
            (
                await s.execute(
                    select(EventRecord.status, func.count()).group_by(EventRecord.status)
                )
            ).all()
        )
        redelivered = (
            await s.execute(
                select(func.count()).where(ProcessingAttempt.status == "duplicate_skipped")
            )
        ).scalar_one()
        dlq_waiting = (
            await s.execute(select(func.count()).where(DeadLetterEvent.replay_status != "replayed"))
        ).scalar_one()
        since = datetime.now(UTC) - timedelta(minutes=1)
        last_minute = (
            await s.execute(
                select(func.count()).where(
                    ProcessingAttempt.status == "success", ProcessingAttempt.attempted_at >= since
                )
            )
        ).scalar_one()
    total = sum(counts.values())
    return {
        "accepted": total,
        "waiting_in_outbox": counts.get("accepted", 0) + counts.get("requeued", 0),
        "in_kafka": counts.get("published", 0),
        "processed": counts.get("processed", 0),
        "dead_lettered": dlq_waiting,
        "redeliveries_skipped": redelivered,
        "processed_last_minute": last_minute,
    }


@router.get("/analytics/overview")
async def overview() -> dict[str, Any]:
    return await overview_snapshot()


@router.get("/analytics/timeseries")
async def timeseries(
    window: str = "1m", dimension: str = "all", limit: int = Query(60, ge=1, le=500)
) -> list[dict[str, Any]]:
    if window not in {"1m", "5m", "1h"}:
        raise HTTPException(422, "window must be 1m, 5m or 1h")
    q = (
        select(AggregateBucket)
        .where(AggregateBucket.window == window, AggregateBucket.dimension == dimension)
        .order_by(AggregateBucket.bucket_start.desc())
        .limit(limit)
    )
    async with Session() as s:
        rows = (await s.execute(q)).scalars().all()
    return [{"bucket_start": x.bucket_start, "value": x.value} for x in reversed(rows)]


@router.get("/workers")
async def workers() -> list[dict[str, Any]]:
    """Workers send a heartbeat every 2 s; one silent for 10 s is reported as down."""
    cutoff = datetime.now(UTC) - timedelta(seconds=10)
    async with Session() as s:
        q = select(WorkerHeartbeat).order_by(WorkerHeartbeat.seen_at.desc()).limit(20)
        rows = (await s.execute(q)).scalars().all()
    return [as_dict(w) | {"alive": w.seen_at >= cutoff} for w in rows]


@router.websocket("/live")
async def live(ws: WebSocket) -> None:
    """Push a fresh snapshot every second. Workers run in other processes, so the API reads
    the shared database rather than an in-process event bus."""
    await ws.accept()
    try:
        while True:
            await ws.send_json(
                {
                    "type": "overview",
                    "at": datetime.now(UTC).isoformat(),
                    "data": await overview_snapshot(),
                }
            )
            await asyncio.sleep(1)
    except (WebSocketDisconnect, RuntimeError):
        return
