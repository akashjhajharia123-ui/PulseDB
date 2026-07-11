from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from app.db.session import Session
from app.models.entities import EventRecord,EventSchema
from app.services.partitioning import partition_for
from app.services.schema_registry import validate_payload
from app.core.config import settings
from app.observability.metrics import events_ingested,duplicates
class IngestionService:
 async def accept(self,e):
  async with Session() as s:
   sch=(await s.execute(select(EventSchema).where(EventSchema.event_type==e.event_type,EventSchema.version==e.schema_version,EventSchema.status=="active"))).scalar_one_or_none()
   if sch: validate_payload(sch.schema_json,e.payload)
   rec=EventRecord(event_id=e.event_id,event_type=e.event_type,schema_version=e.schema_version,producer_id=e.producer_id,partition_key=e.partition_key,occurred_at=e.occurred_at,payload=e.payload,metadata_json=e.metadata,trace_id=e.trace_id,partition=partition_for(e.partition_key,settings.partition_count),offset=None)
   s.add(rec)
   try: await s.commit(); events_ingested.inc(); return "accepted",rec
   except IntegrityError:
    await s.rollback(); duplicates.inc(); rec=(await s.execute(select(EventRecord).where(EventRecord.event_id==e.event_id))).scalar_one(); return "duplicate",rec
