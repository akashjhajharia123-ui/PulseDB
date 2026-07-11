from datetime import datetime,timezone,timedelta
import pytest
from pydantic import ValidationError
from app.schemas.events import EventEnvelope
from app.services.partitioning import partition_for
from app.services.retry import backoff,TransientError,classify
from app.services.schema_registry import compatibility
from app.aggregation.engine import bucket_start,is_too_late
from app.services.rate_limit import TokenBucketLimiter
def ev(**kw):
 d=dict(event_id="evt_abc123",event_type="order.created",schema_version=1,producer_id="p",partition_key="k",occurred_at=datetime.now(timezone.utc),payload={"order_id":"o"}); d.update(kw); return EventEnvelope(**d)
def test_event_valid(): assert ev().event_type=="order.created"
@pytest.mark.parametrize("field,value",[("event_id","bad"),("event_type","BAD"),("occurred_at",datetime.now())])
def test_invalid(field,value):
 with pytest.raises(ValidationError): ev(**{field:value})
def test_oversize():
 with pytest.raises(ValidationError): ev(payload={"x":"z"*70000})
def test_partition_stable_and_range(): assert partition_for("x",12)==partition_for("x",12) and 0<=partition_for("y",12)<12
def test_compatibility():
 old={"type":"object","properties":{"a":{"type":"string"}},"required":["a"]}; ok,_=compatibility(old,{"type":"object","properties":{"a":{"type":"string"},"b":{"type":"number"}},"required":["a"]}); assert ok
 bad,issues=compatibility(old,{"type":"object","properties":{"a":{"type":"number"},"b":{"type":"string"}},"required":["a","b"]}); assert not bad and len(issues)==2
def test_retry(): assert classify(TransientError())=="transient" and .8<=backoff(1,base=1,jitter=.2,rng=lambda:.5)<=1.2
def test_buckets_and_late():
 t=datetime(2026,1,1,0,4,59,tzinfo=timezone.utc); assert bucket_start(t,"5m").minute==0; assert is_too_late(t,t+timedelta(minutes=11))
@pytest.mark.asyncio
async def test_rate_limit_isolation():
 l=TokenBucketLimiter(rate=.1,burst=1); assert (await l.allow("a"))[0]; assert not (await l.allow("a"))[0]; assert (await l.allow("b"))[0]
