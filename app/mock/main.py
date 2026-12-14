"""Mock models: per-endpoint token bucket (429), latency, seeded failures, idempotent detached compute, chaos, stats, truth.
Single process only: buckets and cache are in-process."""
import asyncio, os, random, time
from collections import OrderedDict, Counter
from typing import Literal
from fastapi import FastAPI, HTTPException, Query, Request, Response
from app.core import log
from app.mock.content import layout_for, vlm_for, truth_for

app = FastAPI()
FAST = os.environ.get("MOCK_FAST") == "1"
CFG = {"layout": dict(rate=100, cap=100, lat=(0.005, 0.005) if FAST else (0.05, 0.05), fail=0.02, out=layout_for),
       "vlm": dict(rate=10, cap=10, lat=(0.02, 0.02) if FAST else (1.5, 3.0), fail=0.05, out=vlm_for)}
DEFAULT_FAIL = {k: v["fail"] for k, v in CFG.items()}
CACHE_MAX = 20000
buckets = {k: [v["cap"], time.monotonic()] for k, v in CFG.items()}
cache: "OrderedDict[str, asyncio.Future]" = OrderedDict()  # success-only once settled; in-flight futures included
computed, calls, served429, starts = Counter(), Counter(), Counter(), Counter()
chaos = {}  # endpoint -> (mode, until, factor)


def fails(key, attempt, p):
    return random.Random(f"{key}:{attempt}").random() < p


def take(ep):
    c = CFG[ep]; b = buckets[ep]; now = time.monotonic()
    b[0] = min(c["cap"], b[0] + (now - b[1]) * c["rate"]); b[1] = now
    if b[0] >= 1:
        b[0] -= 1
        return True
    return False


async def compute(ep, key, attempt):
    starts[key] += 1
    c = CFG[ep]; lo, hi = c["lat"]; lat = random.uniform(lo, hi)
    m = chaos.get(ep)
    if m and m[0] == "latency_spike" and time.monotonic() < m[1]:
        lat *= m[2]
    await asyncio.sleep(lat)
    if fails(key, attempt, c["fail"]):
        raise RuntimeError("model failure")
    computed[key] += 1
    return c["out"](key)


class Reset(Response):
    """Headers promise 100 bytes, a few are sent, then the app dies: the server drops the connection."""
    async def __call__(self, scope, receive, send):
        await send({"type": "http.response.start", "status": 200, "headers": [(b"content-length", b"100")]})
        await send({"type": "http.response.body", "body": b'{"par', "more_body": True})
        raise ConnectionResetError("chaos reset")


async def handle(ep, req: Request):
    key = req.headers.get("idempotency-key", ""); attempt = req.headers.get("x-attempt", "0")
    calls[key] += 1
    tp = req.headers.get("traceparent", "")
    log.get().info("mock_call", ep=ep, key=key, attempt=attempt, trace_id=tp.split("-")[1] if tp.count("-") == 3 else "")
    m = chaos.get(ep)
    mode = m[0] if m and time.monotonic() < m[1] else None
    if mode in ("down", "vlm_down"):
        return Response(status_code=500)
    if mode == "bad_body":
        return Response(b'{"oops"', media_type="application/json")
    if mode == "reset":
        return Reset()
    if mode == "429_storm" or not take(ep):
        served429[ep] += 1
        return Response(status_code=429, headers={"Retry-After": "1"})
    ck = f"{ep}|{key}"
    fut = cache.get(ck)
    if fut is None or (fut.done() and (fut.cancelled() or fut.exception())):
        # detached task: survives the caller disconnecting (SIGKILLed worker)
        fut = asyncio.ensure_future(compute(ep, key, attempt)); cache[ck] = fut
        fut.add_done_callback(lambda f: f.cancelled() or f.exception())  # mark retrieved, no "never retrieved" noise
        while len(cache) > CACHE_MAX:
            cache.popitem(last=False)
    else:
        cache.move_to_end(ck)
    try:
        return await asyncio.shield(fut)
    except RuntimeError:
        return Response(status_code=500)


@app.get("/healthz")
async def healthz():
    return {"ok": True}


@app.post("/v1/predict/layout")
async def layout(req: Request):
    return await handle("layout", req)


@app.post("/v1/predict/vlm")
async def vlm(req: Request):
    return await handle("vlm", req)


@app.post("/chaos")
async def set_chaos(ep: Literal["layout", "vlm"],
                    mode: Literal["429_storm", "latency_spike", "down", "vlm_down", "bad_body", "reset"],
                    seconds: float, factor: float = 3.0):
    """down = every call 500s (vlm_down: the same, VLM only); bad_body = 200 + invalid JSON; reset = drop mid-body."""
    if mode == "vlm_down" and ep != "vlm":
        raise HTTPException(422, "vlm_down applies to ep=vlm only")
    chaos[ep] = (mode, time.monotonic() + seconds, factor)
    return {"ok": True}


@app.post("/failrate")
async def set_failrate(ep: Literal["layout", "vlm"], p: float = Query(ge=0, le=1)):
    """Test hook: the seeded random-failure probability for ep (default 0.02 / 0.05); /reset restores it."""
    CFG[ep]["fail"] = p
    return {"ok": True}


@app.get("/stats")
async def stats():
    return {"computed": dict(computed), "computed_total": sum(computed.values()),
            "max_computed_per_key": max(computed.values(), default=0),
            "dup_keys": sum(1 for v in computed.values() if v > 1), "calls_total": sum(calls.values()),
            "served429": dict(served429)}


@app.post("/reset")
async def reset():
    for k, v in DEFAULT_FAIL.items():
        CFG[k]["fail"] = v
    cache.clear(); computed.clear(); calls.clear(); starts.clear(); served429.clear(); chaos.clear()
    for k, v in CFG.items():
        buckets[k] = [v["cap"], time.monotonic()]
    return {"ok": True}


@app.get("/truth/{key:path}")
async def truth(key: str):
    return truth_for(key)
