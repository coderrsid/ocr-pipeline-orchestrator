"""Prometheus metrics (§16). API runs 2 uvicorn processes: set PROMETHEUS_MULTIPROC_DIR (cleared at container
start) and render /metrics through render(); workers are one process each and serve start_http_server(9100)."""
import asyncio
import os
import time
import weakref

from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, CollectorRegistry, Counter, Gauge, Histogram, generate_latest
from prometheus_client.multiprocess import MultiProcessCollector

from app.core import keys, log

_LAT = (.01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60)
_G = dict(multiprocess_mode="livemostrecent")  # only matters when PROMETHEUS_MULTIPROC_DIR is set

QUEUE_DEPTH = Gauge("queue_depth", "XLEN of a stream (ZCARD for q:delay)", ["stream"], **_G)
QUEUE_PENDING = Gauge("queue_pending", "Delivered-but-unacked entries of a stream's consumer group", ["stream"], **_G)
BUCKET_RATE = Gauge("bucket_rate", "Current token-bucket refill rate (rps)", ["endpoint"], **_G)
INFLIGHT = Gauge("inflight", "Model calls in flight (all loops of the worker)", ["endpoint"], **_G)
INFLIGHT_LIMIT = Gauge("inflight_limit", "Adaptive in-flight limit (all loops of the worker)", ["endpoint"], **_G)
BREAKER_STATE = Gauge("breaker_state", "0 closed, 1 half-open, 2 open (worst loop)", ["endpoint"], **_G)
WORKER_LAG = Histogram("worker_lag_seconds", "now - enqueue time, when a worker picks an entry up", buckets=_LAT)
RATELIMIT_429 = Counter("ratelimit_429_total", "429s received from the model", ["endpoint"])
RETRIES = Counter("retries_total", "Pages parked in q:delay for another attempt", ["endpoint", "reason"])
FALLBACK = Counter("fallback_total", "VLM pages finalised with the layout result")
PAGE_LATENCY = Histogram("page_latency_seconds", "Enqueue of the stage's entry to its commit", ["stage"], buckets=_LAT)
TTFP = Histogram("ttfp_seconds", "API side of time-to-first-page: request start to the job.accepted chunk",
                 buckets=(.01, .025, .05, .1, .2, .5, 1, 2, 5))

_loops: dict[str, "weakref.WeakSet"] = {}
_STATE = {"closed": 0, "half_open": 1, "open": 2}


def track(loop):
    """Register a ConsumerLoop; the per-endpoint gauges read live from every loop of that endpoint."""
    first = loop.ep not in _loops
    ls = _loops.setdefault(loop.ep, weakref.WeakSet())
    ls.add(loop)
    if first:
        INFLIGHT.labels(loop.ep).set_function(lambda: sum(len(l.inflight) for l in ls))
        INFLIGHT_LIMIT.labels(loop.ep).set_function(lambda: sum(l.limiter.limit for l in ls))
        BREAKER_STATE.labels(loop.ep).set_function(lambda: max((_STATE[l.breaker.state] for l in ls), default=0))


def lag_s(mid: str, now: float | None = None) -> float:
    """Seconds since the stream entry was enqueued: the ms part of its id is Redis's clock at XADD."""
    return max(0.0, (time.time() if now is None else now) - int(mid.split("-")[0]) / 1000)


def render() -> tuple[bytes, str]:
    if os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
        reg = CollectorRegistry()
        MultiProcessCollector(reg)
        return generate_latest(reg), CONTENT_TYPE_LATEST
    return generate_latest(REGISTRY), CONTENT_TYPE_LATEST


STREAMS = (keys.Q_LAYOUT_HI, keys.Q_LAYOUT, keys.Q_VLM)


async def sample_queues(r, scripts):
    """One snapshot of the queue-wide gauges. Every worker samples the same values; fine."""
    for s in STREAMS + (keys.Q_DEAD,):
        QUEUE_DEPTH.labels(s).set(await r.xlen(s))
    QUEUE_DEPTH.labels(keys.Q_DELAY).set(await r.zcard(keys.Q_DELAY))
    for s in STREAMS:
        try:
            QUEUE_PENDING.labels(s).set((await r.xpending(s, keys.GROUP))["pending"])
        except Exception:  # NOGROUP before the first consumer exists
            QUEUE_PENDING.labels(s).set(0)
    for ep in ("layout", "vlm"):
        BUCKET_RATE.labels(ep).set(await scripts.rate(ep))


async def sampler(r, scripts, interval_s: float = 2.0):
    while True:
        try:
            await sample_queues(r, scripts)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.get().warning("metrics_sample_failed")
        await asyncio.sleep(interval_s)
