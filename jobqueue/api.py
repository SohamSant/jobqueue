"""HTTP API.  uvicorn jobqueue.api:app"""

import asyncio
import contextlib
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from typing import Any

import asyncpg
from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field, field_validator

from . import metrics, store
from .batcher import Batcher
from .wake import Waker

log = logging.getLogger(__name__)
MAX_PAYLOAD_BYTES = 256 * 1024
NAME = r"^[A-Za-z0-9_.:-]{1,100}$"


class JobIn(BaseModel):
    queue: str = Field("default", pattern=NAME)
    type: str = Field(pattern=NAME)
    payload: Any = Field(default_factory=dict)
    priority: int = Field(0, ge=-100, le=100, description="Higher runs first")
    delay_s: float = Field(0, ge=0, le=365 * 86400)
    max_attempts: int = Field(5, ge=1, le=100)
    backoff_s: float = Field(2, ge=0, le=3600, description="Delay before the first retry")
    timeout_s: float = Field(300, gt=0, le=86400)
    idempotency_key: str | None = Field(None, min_length=1, max_length=200)

    @field_validator("payload")
    @classmethod
    def check_payload(cls, v: Any) -> Any:
        text = json.dumps(v)
        if len(text) > MAX_PAYLOAD_BYTES:
            raise ValueError("payload is larger than 256 KB")
        if "\\u0000" in text:
            raise ValueError("payload contains a NUL character, which PostgreSQL cannot store")
        return v

    def to_new(self) -> store.NewJob:
        return store.NewJob(**dict(self))


class BatchIn(BaseModel):
    jobs: list[JobIn] = Field(min_length=1, max_length=1000)


class ReplayIn(BaseModel):
    ids: list[int] | None = Field(None, description="Leave out to replay every dead job")


async def _watch_depth(pool: asyncpg.Pool) -> None:
    while True:
        try:
            rows = await store.stats(pool)
            metrics.DEPTH.clear()
            metrics.OLDEST.clear()
            for r in rows:
                metrics.DEPTH.labels(r["queue"], r["state"]).set(r["n"])
                if r["oldest_s"] is not None:
                    metrics.OLDEST.labels(r["queue"]).set(max(0, r["oldest_s"]))
        except store.DB_ERRORS as e:
            log.warning("queue depth unavailable: %s", e)
        await asyncio.sleep(5)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await store.connect(os.environ["DATABASE_URL"], min_size=4, max_size=16)
    app.state.waker = Waker(os.environ.get("REDIS_URL", "redis://localhost:6379/0"))
    app.state.batcher = Batcher(app.state.pool)
    watcher = asyncio.create_task(_watch_depth(app.state.pool))
    yield
    watcher.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await watcher
    await app.state.batcher.close()
    await app.state.waker.close()
    await app.state.pool.close()


app = FastAPI(title="jobqueue", lifespan=lifespan)


async def _db_down(_: Request, e: Exception) -> JSONResponse:
    log.error("database error: %s", e)
    return JSONResponse({"detail": "database unavailable, retry"}, 503, {"Retry-After": "1"})


for _err in (
    asyncpg.PostgresConnectionError,
    asyncpg.CannotConnectNowError,
    asyncpg.AdminShutdownError,
    asyncpg.CrashShutdownError,
    asyncpg.InterfaceError,
    asyncpg.InternalClientError,
    OSError,
    TimeoutError,
):
    app.add_exception_handler(_err, _db_down)


@app.exception_handler(asyncpg.DataError)
async def _bad_data(_: Request, e: asyncpg.DataError) -> JSONResponse:
    return JSONResponse({"detail": f"cannot be stored: {e}"}, 422)


@app.post("/jobs", status_code=201)
async def enqueue(job: JobIn, request: Request, response: Response) -> dict:
    """201 for a new job, 200 if the idempotency key matched an existing one.
    Either way the job is committed to PostgreSQL before this returns."""
    start = time.perf_counter()
    if job.idempotency_key is None:
        job_id, created = await request.app.state.batcher.enqueue(job.to_new()), True
    else:
        job_id, created = await store.enqueue(request.app.state.pool, job.to_new())
    metrics.ENQUEUE_SECONDS.observe(time.perf_counter() - start)
    if created:
        metrics.ENQUEUED.labels(job.queue).inc()
        if job.delay_s == 0:
            request.app.state.waker.poke(job.queue)
    else:
        response.status_code = 200
    return {"id": job_id, "created": created}


@app.post("/jobs/batch", status_code=201)
async def enqueue_batch(batch: BatchIn, request: Request) -> dict:
    """All or nothing. Jobs whose idempotency key is taken are skipped."""
    start = time.perf_counter()
    ids = await store.enqueue_many(request.app.state.pool, [j.to_new() for j in batch.jobs])
    metrics.ENQUEUE_SECONDS.observe(time.perf_counter() - start)
    if len(ids) == len(batch.jobs):
        for j in batch.jobs:
            metrics.ENQUEUED.labels(j.queue).inc()
    elif ids:
        metrics.ENQUEUED.labels(batch.jobs[0].queue).inc(len(ids))
    for queue in {j.queue for j in batch.jobs}:
        request.app.state.waker.poke(queue, len(ids))
    return {"ids": ids, "skipped": len(batch.jobs) - len(ids)}


@app.get("/jobs/{job_id}")
async def get_job(job_id: int, request: Request) -> dict:
    row = await store.get(request.app.state.pool, job_id) if 0 < job_id < 2**63 else None
    if row is None:
        raise HTTPException(404, "no such job")
    return dict(row)


@app.get("/queues")
async def queues(request: Request) -> dict:
    out: dict[str, dict[str, int]] = {}
    for r in await store.stats(request.app.state.pool):
        out.setdefault(r["queue"], {})[r["state"]] = r["n"]
    return out


@app.get("/queues/{queue}/dead")
async def dead(
    queue: str, request: Request, after: int = 0, limit: int = Query(100, ge=1, le=1000)
) -> list[dict]:
    return [dict(r) for r in await store.list_dead(request.app.state.pool, queue, after, limit)]


@app.post("/queues/{queue}/dead/replay")
async def replay(queue: str, body: ReplayIn, request: Request) -> dict:
    n = await store.replay_dead(request.app.state.pool, queue, body.ids)
    if n:
        request.app.state.waker.poke(queue, n)
    return {"replayed": n}


@app.get("/healthz")
async def healthz(request: Request) -> dict:
    await request.app.state.pool.fetchval("SELECT 1")
    return {"ok": True}


@app.get("/metrics")
async def prometheus() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
