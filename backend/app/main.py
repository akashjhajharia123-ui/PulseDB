import json
import logging
import time
import uuid
from fastapi import FastAPI,Request
from jsonschema import ValidationError as JSONSchemaValidationError
from fastapi.responses import JSONResponse
from fastapi.responses import Response
from prometheus_client import generate_latest,CONTENT_TYPE_LATEST
from app.api.routes import r
from app.db.session import engine
from app.models.base import Base
logging.basicConfig(level=logging.INFO,format='%(message)s')
app=FastAPI(title="PulseDB",version="0.1.0")
@app.exception_handler(JSONSchemaValidationError)
async def schema_error(req,exc): return JSONResponse(status_code=422,content={"detail":"invalid schema payload","message":exc.message})
@app.on_event("startup")
async def startup():
 async with engine.begin() as c: await c.run_sync(Base.metadata.create_all)
@app.middleware("http")
async def request_context(req:Request,call_next):
 rid=req.headers.get("x-request-id",str(uuid.uuid4())); t=time.perf_counter(); resp=await call_next(req); resp.headers["x-request-id"]=rid; logging.info(json.dumps({"timestamp":time.time(),"level":"info","service":"api","request_id":rid,"trace_id":req.headers.get("traceparent"),"message":"request","path":req.url.path,"status":resp.status_code,"duration_ms":(time.perf_counter()-t)*1000})); return resp
@app.get("/health")
async def health(): return {"status":"ok"}
@app.get("/ready")
async def ready(): return {"status":"ready"}
@app.get("/metrics")
async def metrics(): return Response(generate_latest(),media_type=CONTENT_TYPE_LATEST)
app.include_router(r)
