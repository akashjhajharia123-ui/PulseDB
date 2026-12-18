"""Tests run on SQLite by default. Set PULSEDB_DATABASE_URL to a Postgres URL to run the same
suite (plus the Postgres-only concurrency tests) against a real database, as CI does."""

import os

os.environ.setdefault("PULSEDB_DATABASE_URL", "sqlite+aiosqlite:///./test.db")
os.environ.setdefault("PULSEDB_API_KEYS", "demo-key")

from datetime import datetime, timezone  # noqa: E402

import pytest  # noqa: E402
from httpx import ASGITransport, AsyncClient  # noqa: E402

from app.core.config import settings  # noqa: E402
from app.db.session import engine  # noqa: E402
from app.main import app  # noqa: E402
from app.models.base import Base  # noqa: E402
from app.schemas.events import EventEnvelope  # noqa: E402

IS_POSTGRES = engine.dialect.name == "postgresql"
postgres_only = pytest.mark.skipif(not IS_POSTGRES, reason="needs real Postgres concurrency")


@pytest.fixture(autouse=True)
async def fresh_db(monkeypatch):
    monkeypatch.setattr(settings, "retry_base_seconds", 0.001)
    monkeypatch.setattr(settings, "failure_injection", False)
    async with engine.begin() as c:
        await c.run_sync(Base.metadata.drop_all)
        await c.run_sync(Base.metadata.create_all)
    yield
    # Each test has its own event loop; pooled connections must not outlive it.
    await engine.dispose()


@pytest.fixture
async def client():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        c.headers["x-api-key"] = "demo-key"
        yield c


def event_json(i: int | str = 1, event_type: str = "order.created", **payload) -> dict:
    return {
        "event_id": f"evt_test_{i}",
        "event_type": event_type,
        "schema_version": 1,
        "producer_id": "tests",
        "partition_key": f"customer_{i}",
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "payload": {"order_id": f"ord_{i}", "amount": 100} | payload,
    }


def envelope(i: int | str = 1, **payload) -> EventEnvelope:
    return EventEnvelope.model_validate(event_json(i, **payload))
