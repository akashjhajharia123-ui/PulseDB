import json
import re
from datetime import datetime,timezone
from typing import Any
from pydantic import BaseModel,Field,ConfigDict,field_validator
from app.core.config import settings
ID=re.compile(r"^evt_[A-Za-z0-9_-]{3,120}$"); TYPE=re.compile(r"^[a-z][a-z0-9_.-]{2,127}$")
class EventEnvelope(BaseModel):
    model_config=ConfigDict(extra="forbid")
    event_id:str; event_type:str; schema_version:int=Field(ge=1); producer_id:str=Field(min_length=1,max_length=128); partition_key:str=Field(min_length=1,max_length=256); occurred_at:datetime; payload:dict[str,Any]; trace_id:str|None=None; correlation_id:str|None=None; causation_id:str|None=None; metadata:dict[str,Any]=Field(default_factory=dict)
    @field_validator("event_id")
    @classmethod
    def vid(cls,v):
        if not ID.fullmatch(v): raise ValueError("invalid event_id")
        return v
    @field_validator("event_type")
    @classmethod
    def vtype(cls,v):
        if not TYPE.fullmatch(v): raise ValueError("invalid event_type")
        return v
    @field_validator("occurred_at")
    @classmethod
    def utc(cls,v):
        if v.tzinfo is None: raise ValueError("occurred_at must be timezone-aware")
        return v.astimezone(timezone.utc)
    @field_validator("payload")
    @classmethod
    def size(cls,v):
        if len(json.dumps(v,separators=(",",":"),default=str).encode())>settings.max_payload_bytes: raise ValueError("payload too large")
        return v
    @field_validator("metadata")
    @classmethod
    def msize(cls,v):
        if len(json.dumps(v,separators=(",",":"),default=str).encode())>8192: raise ValueError("metadata too large")
        return v
class BatchRequest(BaseModel): events:list[EventEnvelope]
class ReplayRequest(BaseModel): event_ids:list[str]=Field(default_factory=list,max_length=1000); event_type:str|None=None; start:datetime|None=None; end:datetime|None=None; dry_run:bool=True; force:bool=False
