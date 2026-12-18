"""Tiny Python producer SDK. Retries network errors with the SAME event_id, so a retry can
never create a second event: the API answers "duplicate" instead."""

import time
import uuid
from datetime import UTC, datetime
from typing import Any

import httpx


class PulseDBError(Exception):
    pass


class PulseDBClient:
    def __init__(
        self,
        base_url: str = "http://localhost:8000",
        api_key: str = "demo-key",
        timeout: float = 5,
        retries: int = 2,
    ) -> None:
        self.http = httpx.Client(base_url=base_url, headers={"x-api-key": api_key}, timeout=timeout)
        self.retries = retries

    def __enter__(self) -> "PulseDBClient":
        return self

    def __exit__(self, *exc: object) -> None:
        self.http.close()

    def send_event(
        self,
        event_type: str,
        partition_key: str,
        payload: dict[str, Any],
        producer_id: str = "python-sdk",
        event_id: str | None = None,
        schema_version: int = 1,
    ) -> dict[str, Any]:
        event = {
            "event_id": event_id or "evt_" + uuid.uuid4().hex,
            "event_type": event_type,
            "schema_version": schema_version,
            "producer_id": producer_id,
            "partition_key": partition_key,
            "occurred_at": datetime.now(UTC).isoformat(),
            "payload": payload,
        }
        for attempt in range(self.retries + 1):
            try:
                r = self.http.post("/api/v1/events", json=event)
                r.raise_for_status()
                return r.json()
            except (httpx.TimeoutException, httpx.NetworkError) as e:
                if attempt == self.retries:
                    raise PulseDBError(str(e)) from e
                time.sleep(0.1 * 2**attempt)
        raise AssertionError("unreachable")
