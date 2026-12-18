"""Request/response models. Validation here is the first line of defence for the API."""

import json
import re
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.core.config import settings

EVENT_ID = re.compile(r"^evt_[A-Za-z0-9_-]{3,120}$")
EVENT_TYPE = re.compile(r"^[a-z][a-z0-9_.-]{2,127}$")
MAX_METADATA_BYTES = 8192


def _json_size(value: Any) -> int:
    return len(json.dumps(value, separators=(",", ":"), default=str).encode())


class EventEnvelope(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: str
    event_type: str
    schema_version: int = Field(ge=1)
    producer_id: str = Field(min_length=1, max_length=128)
    partition_key: str = Field(min_length=1, max_length=256)
    occurred_at: datetime
    payload: dict[str, Any]
    trace_id: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("event_id")
    @classmethod
    def check_event_id(cls, v: str) -> str:
        if not EVENT_ID.fullmatch(v):
            raise ValueError("event_id must look like evt_<3-120 letters, digits, _ or ->")
        return v

    @field_validator("event_type")
    @classmethod
    def check_event_type(cls, v: str) -> str:
        if not EVENT_TYPE.fullmatch(v):
            raise ValueError("event_type must be lowercase, e.g. order.created")
        return v

    @field_validator("occurred_at")
    @classmethod
    def check_timezone(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("occurred_at must include a timezone")
        return v.astimezone(UTC)

    @field_validator("payload")
    @classmethod
    def check_payload_size(cls, v: dict[str, Any]) -> dict[str, Any]:
        if _json_size(v) > settings.max_payload_bytes:
            raise ValueError("payload too large")
        return v

    @field_validator("metadata")
    @classmethod
    def check_metadata_size(cls, v: dict[str, Any]) -> dict[str, Any]:
        if _json_size(v) > MAX_METADATA_BYTES:
            raise ValueError("metadata too large")
        return v


class BatchRequest(BaseModel):
    events: list[EventEnvelope]


class ReplayRequest(BaseModel):
    event_ids: list[str] = Field(default_factory=list, max_length=1000)
    event_type: str | None = None
    start: datetime | None = None
    end: datetime | None = None
    dry_run: bool = True
