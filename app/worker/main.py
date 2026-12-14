import asyncio

from prometheus_client import start_http_server

from app.core import keys, log, metrics
from app.core.redisx import connect
from app.core.scripts import Scripts
from app.core.settings import settings
from app.worker.limiter import ByteBudget, GradientLimiter
from app.worker.loops import ConsumerLoop, mover
from app.worker.recovery import janitor, supervise


async def build(redis_url: str = settings.redis_url):
    """The three loops of one worker (§9.2: page 1's lane has its own loop, slots and token reserve)."""
    r = await connect(redis_url, pool_size=128, warm=32, wait_s=5)  # shared by up to 128 page tasks (32+64+32) + mover/sampler/janitors
    s = Scripts(r)
    lim = lambda t: GradientLimiter(*t[:3], tolerance=t[3])
    budget = ByteBudget(settings.worker_inflight_bytes, settings.max_slot_s)
    kw = dict(r=r, scripts=s, redis_url=redis_url, budget=budget)
    return [ConsumerLoop("hi", "layout", [keys.Q_LAYOUT_HI], lim(settings.hi_limit), True, **kw),
            ConsumerLoop("layout", "layout", [keys.Q_LAYOUT], lim(settings.layout_limit), False, **kw),
            ConsumerLoop("vlm", "vlm", [keys.Q_VLM], lim(settings.vlm_limit), False, **kw)], r


async def main():
    log.bind(worker=settings.worker)
    loops, r = await build()
    start_http_server(9100)  # this worker's /metrics (one process, no multiprocess mode)
    log.get().info("worker_ready")
    tasks = [supervise("mover", lambda: mover(loops[0].scripts)),
             supervise("metrics", lambda: metrics.sampler(r, loops[0].scripts))]
    for i, l in enumerate(loops):  # one janitor per loop (its streams, its slots); one spool sweep per worker
        tasks += [supervise(l.name, l.run), supervise(f"janitor-{l.name}", lambda l=l, i=i: janitor(l, spool=i == 0))]
    await asyncio.gather(*tasks)


if __name__ == "__main__":
    import uvloop
    uvloop.run(main())
