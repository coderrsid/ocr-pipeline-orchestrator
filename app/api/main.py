from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from redis.exceptions import ResponseError

from app.api.ingest import ingest
from app.api.pagecount import PageCounter
from app.core import keys, redisx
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
    app.state.scripts = Scripts(app.state.r)
    await setup_groups(app.state.r)
    app.state.counter = PageCounter()
    await app.state.counter.start()
    yield
    await app.state.counter.stop()
    await app.state.r.aclose()


app = FastAPI(lifespan=lifespan)


@app.get("/healthz")
async def healthz():
    return {"ok": True}


@app.post("/jobs", status_code=202)
async def create_job(request: Request):
    job = await ingest(request)
    return {"job_id": job.id}
