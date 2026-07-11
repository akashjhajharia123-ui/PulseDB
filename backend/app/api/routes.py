import asyncio
import uuid
from datetime import datetime,timezone
from fastapi import APIRouter,Depends,Header,HTTPException,Query,WebSocket,WebSocketDisconnect
from sqlalchemy import select,func
from app.core.config import settings
from app.db.session import Session
from app.models.entities import EventRecord,EventSchema,DeadLetterEvent,ReplayJob,AggregateBucket
from app.schemas.events import EventEnvelope,BatchRequest,ReplayRequest
from app.services.ingestion import IngestionService
from app.services.rate_limit import TokenBucketLimiter
from app.services.schema_registry import compatibility
from app.services.live import hub
from app.workers.processor import Processor
r=APIRouter(); ingest=IngestionService(); limiter=TokenBucketLimiter(settings.rate_per_sec,settings.rate_burst)
async def producer(x_api_key:str=Header(default="")):
 if x_api_key not in settings.api_keys.split(","): raise HTTPException(401,"invalid producer API key")
 return x_api_key
async def limited(key=Depends(producer)):
 ok,retry=await limiter.allow(key)
 if not ok: raise HTTPException(429,"rate limited",headers={"Retry-After":str(max(1,int(retry+1)))})
 return key
@r.post("/api/v1/events",status_code=202)
async def post_event(e:EventEnvelope,_=Depends(limited)):
 status,rec=await ingest.accept(e)
 if status=="accepted": asyncio.create_task(Processor().process(e))
 await hub.publish({"type":"event.accepted","event_id":e.event_id,"status":status})
 return {"status":status,"event_id":e.event_id,"processing_status":rec.status,"partition":rec.partition}
@r.post("/api/v1/events/batch",status_code=202)
async def batch(b:BatchRequest,_=Depends(limited)):
 if len(b.events)>settings.max_batch_size: raise HTTPException(413,"batch too large")
 return {"results":[await post_event(e,_) for e in b.events]}
@r.get("/api/v1/events/{event_id}")
async def event(event_id:str):
 async with Session() as s:
  x=(await s.execute(select(EventRecord).where(EventRecord.event_id==event_id))).scalar_one_or_none()
  if not x: raise HTTPException(404,"not found")
  return {c.name:getattr(x,c.name) for c in x.__table__.columns}
@r.get("/api/v1/events")
async def events(limit:int=Query(50,ge=1,le=200),offset:int=Query(0,ge=0),event_type:str|None=None,producer_id:str|None=None):
 async with Session() as s:
  q=select(EventRecord).order_by(EventRecord.id.desc()).limit(limit).offset(offset)
  if event_type:q=q.where(EventRecord.event_type==event_type)
  if producer_id:q=q.where(EventRecord.producer_id==producer_id)
  xs=(await s.execute(q)).scalars().all(); return [{c.name:getattr(x,c.name) for c in x.__table__.columns} for x in xs]
@r.post("/api/v1/schemas/{event_type}/versions")
async def register_schema(event_type:str,body:dict,_=Depends(producer)):
 version=int(body.get("version",1)); schema=body.get("schema",body); status=body.get("status","active")
 async with Session() as s:
  prev=(await s.execute(select(EventSchema).where(EventSchema.event_type==event_type).order_by(EventSchema.version.desc()))).scalars().first(); comp=(True,[]) if not prev else compatibility(prev.schema_json,schema)
  if prev and not comp[0] and not body.get("allow_breaking",False): raise HTTPException(409,{"compatible":False,"issues":comp[1]})
  x=EventSchema(event_type=event_type,version=version,schema_json=schema,status=status); s.add(x); await s.commit(); return {"event_type":event_type,"version":version,"compatible":comp[0],"issues":comp[1]}
@r.get("/api/v1/schemas/{event_type}")
async def schemas(event_type:str):
 async with Session() as s: return [{"version":x.version,"status":x.status,"schema":x.schema_json} for x in (await s.execute(select(EventSchema).where(EventSchema.event_type==event_type).order_by(EventSchema.version))).scalars()]
@r.get("/api/v1/schemas/{event_type}/versions/{version}")
async def schema_version(event_type:str,version:int):
 async with Session() as s:
  x=(await s.execute(select(EventSchema).where(EventSchema.event_type==event_type,EventSchema.version==version))).scalar_one_or_none()
  if not x: raise HTTPException(404,"not found")
  return {"version":x.version,"status":x.status,"schema":x.schema_json}
@r.get("/api/v1/dlq")
async def dlq(limit:int=Query(50,ge=1,le=200),offset:int=Query(0,ge=0)):
 async with Session() as s: return [{c.name:getattr(x,c.name) for c in x.__table__.columns} for x in (await s.execute(select(DeadLetterEvent).order_by(DeadLetterEvent.id.desc()).limit(limit).offset(offset))).scalars()]
@r.get("/api/v1/dlq/{id}")
async def dlq_one(id:int):
 async with Session() as s:
  x=await s.get(DeadLetterEvent,id)
  if not x: raise HTTPException(404,"not found")
  return {c.name:getattr(x,c.name) for c in x.__table__.columns}
@r.post("/api/v1/dlq/{id}/replay")
async def replay_dlq(id:int,_=Depends(producer)):
 async with Session() as s:
  x=await s.get(DeadLetterEvent,id)
  if not x: raise HTTPException(404,"not found")
  x.replay_status="requested"; await s.commit(); e=EventEnvelope.model_validate(x.original_event)
 status=await Processor().process(e); return {"status":status,"lineage":{"dlq_id":id,"event_id":e.event_id}}
@r.post("/api/v1/replay/jobs")
async def replay(req:ReplayRequest,_=Depends(producer)):
 async with Session() as s:
  q=select(EventRecord)
  if req.event_ids:q=q.where(EventRecord.event_id.in_(req.event_ids))
  if req.event_type:q=q.where(EventRecord.event_type==req.event_type)
  if req.start:q=q.where(EventRecord.occurred_at>=req.start)
  if req.end:q=q.where(EventRecord.occurred_at<=req.end)
  xs=(await s.execute(q.limit(settings.max_replay_size+1))).scalars().all()
  if len(xs)>settings.max_replay_size: raise HTTPException(413,"replay selection too large")
  jid="rpl_"+uuid.uuid4().hex; job=ReplayJob(id=jid,requested_by=_,criteria=req.model_dump(mode="json"),event_count=len(xs),status="planned" if req.dry_run else "running"); s.add(job); await s.commit()
 if not req.dry_run:
  ok=skip=fail=0
  for x in xs:
   st=await Processor().process(EventEnvelope(event_id=x.event_id,event_type=x.event_type,schema_version=x.schema_version,producer_id=x.producer_id,partition_key=x.partition_key,occurred_at=x.occurred_at,payload=x.payload,metadata=x.metadata_json,trace_id=x.trace_id)); ok+=st=="processed"; skip+=st=="duplicate"; fail+=st=="dlq"
  async with Session() as s: j=await s.get(ReplayJob,jid); assert j is not None; j.status="completed"; j.progress=len(xs); j.success_count=ok; j.skipped_count=skip; j.failed_count=fail; await s.commit()
 return {"replay_job_id":jid,"dry_run":req.dry_run,"event_count":len(xs)}
@r.get("/api/v1/replay/jobs")
async def replay_jobs():
 async with Session() as s:return [{c.name:getattr(x,c.name) for c in x.__table__.columns} for x in (await s.execute(select(ReplayJob).order_by(ReplayJob.created_at.desc()))).scalars()]
@r.get("/api/v1/analytics/overview")
async def overview():
 async with Session() as s:
  total=(await s.execute(select(func.count()).select_from(EventRecord))).scalar(); done=(await s.execute(select(func.count()).select_from(EventRecord).where(EventRecord.status=="processed"))).scalar(); dq=(await s.execute(select(func.count()).select_from(DeadLetterEvent))).scalar(); return {"ingested":total,"processed":done,"dlq_depth":dq,"accepted_not_processed":total-done}
@r.get("/api/v1/analytics/timeseries")
async def timeseries(window:str="1m",limit:int=Query(100,ge=1,le=500)):
 if window not in {"1m","5m","1h"}: raise HTTPException(422,"invalid window")
 async with Session() as s:return [{"bucket_start":x.bucket_start,"metric":x.metric,"dimension":x.dimension,"value":x.value} for x in (await s.execute(select(AggregateBucket).where(AggregateBucket.window==window).order_by(AggregateBucket.bucket_start.desc()).limit(limit))).scalars()]
@r.websocket("/api/v1/live")
async def live(ws:WebSocket):
 await ws.accept(); q=hub.connect()
 try:
  while True:
   try: msg=await asyncio.wait_for(q.get(),15); await ws.send_json(msg)
   except asyncio.TimeoutError: await ws.send_json({"type":"heartbeat","at":datetime.now(timezone.utc).isoformat()})
 except WebSocketDisconnect: pass
 finally: hub.disconnect(q)
