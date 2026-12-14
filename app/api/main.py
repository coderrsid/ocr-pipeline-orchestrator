from contextlib import asynccontextmanager

import time

from fastapi.responses import JSONResponse, Response
from fastapi import FastAPI, HTTPException, Request
from redis.exceptions import ConnectionError as RedisConnectionError, ResponseError, TimeoutError as RedisTimeoutError

from app.api import evaluate, result, sse
from app.api.ingest import ingest
from app.api.pagecount import CounterPool
from app.core import keys, metrics, redisx
from app.core.scripts import Scripts
from app.core.settings import settings


async def setup_groups(r):
    """Create the consumer groups up front so XADDs before any worker exists stay consumable."""
    for q in (keys.Q_LAYOUT_HI, keys.Q_LAYOUT):
        try:
            await r.xgroup_create(q, keys.GROUP, id="0", mkstream=True)
        except ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise


@asynccontextmanager
async def lifespan(app):
    app.state.r = await redisx.connect(settings.redis_url, pool_size=128, warm=64)
    # one socket per live stream; pre-opened so a burst of new streams doesn't pay the connects
    sse.blocking = await redisx.connect(settings.redis_url, pool_size=settings.sse_max_streams, warm=64, wait_s=1)
    app.state.scripts = Scripts(app.state.r)
    await setup_groups(app.state.r)
    app.state.counter = CounterPool(settings.pagecount_children)
    await app.state.counter.start()
    yield
    await app.state.counter.stop()
    evaluate.shutdown_pool()
    await app.state.r.aclose()
    await sse.blocking.aclose()


app = FastAPI(lifespan=lifespan)


@app.exception_handler(RedisConnectionError)  # BusyLoadingError (AOF replay after a restart) is a subclass
@app.exception_handler(RedisTimeoutError)
async def redis_unavailable(request, exc):
    return JSONResponse({"detail": "store unavailable"}, 503, headers={"Retry-After": "1"})

app.include_router(sse.router)
app.include_router(result.router)
app.include_router(evaluate.router)


@app.get("/healthz")
async def healthz():
    return {"ok": True}


@app.get("/metrics")
async def prom():
    body, ctype = metrics.render()
    return Response(body, media_type=ctype)


@app.post("/jobs", status_code=202)
async def create_job(request: Request):
    t0 = time.perf_counter()
    job = await ingest(request)
    if "text/event-stream" in request.headers.get("accept", ""):
        resp = sse.open_stream(job.id, 0, job.accepted_event)
        if resp is None:  # job exists; client attaches later via GET /events
            return JSONResponse({"job_id": job.id}, 202, headers={"Retry-After": "1"})
        metrics.TTFP.observe(time.perf_counter() - t0)  # job.accepted is the stream's first chunk, no Redis read
        return resp
    return {"job_id": job.id}
