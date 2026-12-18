import json
import logging
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from jsonschema import ValidationError as JSONSchemaValidationError
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import text

from app.api.routes import router
from app.db.session import engine
from app.models.base import Base

logging.basicConfig(level=logging.INFO, format="%(message)s")
log = logging.getLogger("pulsedb.api")


@asynccontextmanager
async def lifespan(_: FastAPI):
    async with engine.begin() as c:
        await c.run_sync(Base.metadata.create_all)
    yield
    await engine.dispose()


app = FastAPI(title="PulseDB", version="0.2.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173", "http://127.0.0.1:5173"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(JSONSchemaValidationError)
async def schema_error(_: Request, exc: JSONSchemaValidationError) -> JSONResponse:
    return JSONResponse(
        status_code=422, content={"detail": "payload does not match schema", "message": exc.message}
    )


@app.middleware("http")
async def request_log(req: Request, call_next):
    request_id = req.headers.get("x-request-id", str(uuid.uuid4()))
    started = time.perf_counter()
    resp = await call_next(req)
    resp.headers["x-request-id"] = request_id
    log.info(
        json.dumps(
            {
                "service": "api",
                "request_id": request_id,
                "path": req.url.path,
                "status": resp.status_code,
                "duration_ms": round((time.perf_counter() - started) * 1000, 2),
            }
        )
    )
    return resp


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/ready")
async def ready() -> JSONResponse:
    try:
        async with engine.connect() as c:
            await c.execute(text("SELECT 1"))
    except Exception:  # noqa: BLE001 - any DB error means not ready
        return JSONResponse(status_code=503, content={"status": "database unavailable"})
    return JSONResponse({"status": "ready"})


@app.get("/metrics")
async def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


app.include_router(router)
