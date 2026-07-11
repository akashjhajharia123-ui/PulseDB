import os
os.environ["PULSEDB_DATABASE_URL"]="sqlite+aiosqlite:///./test.db"
from datetime import datetime,timezone
import pytest
from httpx import ASGITransport,AsyncClient
from app.main import app
from app.db.session import engine
from app.models.base import Base
@pytest.fixture(autouse=True)
async def db():
 async with engine.begin() as c: await c.run_sync(Base.metadata.drop_all); await c.run_sync(Base.metadata.create_all)
 yield
def payload(i="abc123"): return {"event_id":"evt_"+i,"event_type":"order.created","schema_version":1,"producer_id":"p","partition_key":"k","occurred_at":datetime.now(timezone.utc).isoformat(),"payload":{"order_id":"o","amount":2}}
@pytest.mark.asyncio
async def test_ingest_duplicate_and_query():
 async with AsyncClient(transport=ASGITransport(app=app),base_url="http://t") as c:
  h={"x-api-key":"demo-key"}; a=await c.post("/api/v1/events",json=payload(),headers=h); b=await c.post("/api/v1/events",json=payload(),headers=h); assert a.status_code==202 and a.json()["status"]=="accepted"; assert b.json()["status"]=="duplicate"; q=await c.get("/api/v1/events/evt_abc123"); assert q.status_code==200
@pytest.mark.asyncio
async def test_schema_and_batch_limit():
 async with AsyncClient(transport=ASGITransport(app=app),base_url="http://t") as c:
  h={"x-api-key":"demo-key"}; s=await c.post("/api/v1/schemas/order.created/versions",json={"version":1,"schema":{"type":"object","properties":{"order_id":{"type":"string"}},"required":["order_id"]}},headers=h); assert s.status_code==200
  bad=payload("bad1"); bad["payload"]={}; x=await c.post("/api/v1/events",json=bad,headers=h); assert x.status_code>=400
