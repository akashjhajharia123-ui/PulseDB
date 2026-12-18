from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from app.aggregation.engine import bucket_start, is_too_late
from app.services.partitioning import partition_for
from app.services.rate_limit import TokenBucketLimiter
from app.services.retry import TerminalError, TransientError, backoff, classify
from app.services.schema_registry import compatibility
from tests.conftest import envelope


@pytest.mark.parametrize(
    "field,value",
    [("event_id", "bad"), ("event_type", "BAD"), ("occurred_at", "2026-01-01T00:00:00")],
)
def test_invalid_envelopes_are_rejected(field, value):
    data = envelope().model_dump(mode="json") | {field: value}
    with pytest.raises(ValidationError):
        type(envelope()).model_validate(data)


def test_oversized_payload_is_rejected():
    with pytest.raises(ValidationError):
        envelope(blob="z" * 70000)


def test_partitioning_is_stable_and_in_range():
    assert partition_for("customer_1", 12) == partition_for("customer_1", 12)
    assert all(0 <= partition_for(f"k{i}", 12) < 12 for i in range(200))


def test_schema_compatibility():
    old = {"properties": {"a": {"type": "string"}}, "required": ["a"]}
    ok, _ = compatibility(
        old, {"properties": {"a": {"type": "string"}, "b": {"type": "number"}}, "required": ["a"]}
    )
    assert ok
    bad, issues = compatibility(
        old,
        {"properties": {"a": {"type": "number"}, "b": {"type": "string"}}, "required": ["a", "b"]},
    )
    assert not bad and len(issues) == 2


def test_retry_classification_and_backoff():
    assert classify(TransientError()) == "transient"
    assert classify(TimeoutError()) == "transient"
    assert classify(TerminalError()) == "terminal"
    assert classify(KeyError()) == "terminal"
    assert backoff(1, base=1, rng=lambda: 0.5) == 1
    assert backoff(4, base=1, cap=30, rng=lambda: 0.5) == 8
    assert backoff(50, base=1, cap=5, rng=lambda: 0.5) == 5
    assert 0.8 <= backoff(1, base=1, rng=lambda: 0.0) <= 1.2


def test_event_time_buckets_and_lateness():
    t = datetime(2026, 1, 1, 0, 4, 59, tzinfo=timezone.utc)
    assert bucket_start(t, "1m").minute == 4 and bucket_start(t, "5m").minute == 0
    assert is_too_late(t, t + timedelta(minutes=11), timedelta(minutes=10))
    assert not is_too_late(t, t + timedelta(minutes=9), timedelta(minutes=10))


async def test_rate_limit_is_per_key():
    limiter = TokenBucketLimiter(rate=0.1, burst=1)
    assert (await limiter.allow("a"))[0]
    assert not (await limiter.allow("a"))[0]
    assert (await limiter.allow("b"))[0]
