import asyncio
import time
import uuid
from datetime import datetime,timezone
from sqlalchemy import select
from app.db.session import Session
from app.models.entities import ProcessedEvent,ProcessingAttempt,DeadLetterEvent,Projection,AggregateBucket,EventRecord
from app.schemas.events import EventEnvelope
from app.workers.handlers import registry
from app.services.retry import classify,backoff
from app.aggregation.engine import bucket_start,is_too_late
from app.observability.metrics import processed,failures,retries,dlq_total
class Processor:
 def __init__(self,max_attempts=3,worker_id=None): self.max_attempts=max_attempts; self.worker_id=worker_id or f"w-{uuid.uuid4().hex[:8]}"
 async def process(self,event:EventEnvelope):
  for attempt in range(1,self.max_attempts+1):
   t=time.perf_counter()
   try:
    async with Session() as s:
     if await s.get(ProcessedEvent,event.event_id): return "duplicate"
     result=await registry.handle(event)
     s.add(ProcessedEvent(event_id=event.event_id)); s.add(Projection(event_id=event.event_id,kind=result["kind"],data=result))
     now=datetime.now(timezone.utc)
     if not is_too_late(event.occurred_at,now):
      for w in ("1m","5m","1h"):
       b=bucket_start(event.occurred_at,w); q=select(AggregateBucket).where(AggregateBucket.window==w,AggregateBucket.bucket_start==b,AggregateBucket.metric=="event_count",AggregateBucket.dimension==event.event_type); row=(await s.execute(q)).scalar_one_or_none()
       if row: row.value+=1; row.count+=1
       else: s.add(AggregateBucket(window=w,bucket_start=b,metric="event_count",dimension=event.event_type,value=1,count=1))
     s.add(ProcessingAttempt(event_id=event.event_id,attempt=attempt,status="success",error_category=None,error_message=None,worker_id=self.worker_id,duration_ms=(time.perf_counter()-t)*1000)); rec=(await s.execute(select(EventRecord).where(EventRecord.event_id==event.event_id))).scalar_one_or_none()
     if rec: rec.status="processed"
     await s.commit(); processed.inc(); return "processed"
   except Exception as e:
    cat=classify(e); failures.inc()
    async with Session() as s: s.add(ProcessingAttempt(event_id=event.event_id,attempt=attempt,status="failed",error_category=cat,error_message=str(e)[:500],worker_id=self.worker_id,duration_ms=(time.perf_counter()-t)*1000)); await s.commit()
    if cat=="transient" and attempt<self.max_attempts: retries.inc(); await asyncio.sleep(backoff(attempt,base=.01)); continue
    async with Session() as s:
     if not (await s.execute(select(DeadLetterEvent).where(DeadLetterEvent.event_id==event.event_id))).scalar_one_or_none(): s.add(DeadLetterEvent(event_id=event.event_id,original_event=event.model_dump(mode="json"),failure_category=cat,error_message=str(e)[:500],attempt_history=[{"attempt":attempt,"category":cat}],worker_metadata={"worker_id":self.worker_id})); await s.commit(); dlq_total.inc()
    return "dlq"
