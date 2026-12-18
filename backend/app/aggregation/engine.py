from datetime import UTC, datetime, timedelta

WINDOWS = {"1m": 60, "5m": 300, "1h": 3600}


def bucket_start(ts: datetime, window: str) -> datetime:
    """Floor a timestamp to the start of its UTC window (event time, not processing time)."""
    seconds = WINDOWS[window]
    epoch = int(ts.astimezone(UTC).timestamp())
    return datetime.fromtimestamp(epoch - epoch % seconds, tz=UTC)


def is_too_late(occurred: datetime, now: datetime, max_lateness: timedelta) -> bool:
    return occurred < now - max_lateness
