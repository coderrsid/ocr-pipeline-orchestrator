"""Mock models: per-endpoint token bucket (429), latency, failures, idempotency with detached compute, chaos, stats."""
import asyncio, random, time, hashlib
from collections import OrderedDict, Counter
from fastapi import FastAPI, Request, Response

app = FastAPI()
CFG = {"layout": dict(rate=100, cap=100, lat=(0.05, 0.05), fail=0.02),
       "vlm": dict(rate=10, cap=10, lat=(1.5, 3.0), fail=0.05)}
buckets = {k: [v["cap"], time.monotonic()] for k, v in CFG.items()}
cache: "OrderedDict[str, asyncio.Future]" = OrderedDict()   # bounded
computed, calls, served429 = Counter(), Counter(), Counter()
chaos = {}  # endpoint -> (mode, until, factor)

def take(ep):
    c = CFG[ep]; b = buckets[ep]; now = time.monotonic()
    b[0] = min(c["cap"], b[0] + (now - b[1]) * c["rate"]); b[1] = now
    if b[0] >= 1: b[0] -= 1; return True
    return False

async def compute(ep, key, attempt):
    c = CFG[ep]; lo, hi = c["lat"]; lat = random.uniform(lo, hi)
    m = chaos.get(ep)
    if m and m[0] == "latency_spike" and time.monotonic() < m[1]: lat *= m[2]
    await asyncio.sleep(lat)
    if random.Random(f"{key}:{attempt}").random() < c["fail"]:
        raise RuntimeError("model failure")
    computed[key] += 1
    seed = int(hashlib.sha1(key.encode()).hexdigest()[:8], 16)
    return {"key": key, "seed": seed, "blocks": [{"type": "paragraph", "bbox": [10, 10 + i * 40, 500, 30]} for i in range(5)]}

async def handle(ep, req: Request):
    key = req.headers.get("idempotency-key", ""); attempt = req.headers.get("x-attempt", "0")
    calls[key] += 1
    m = chaos.get(ep)
    if (m and m[0] == "429_storm" and time.monotonic() < m[1]) or not take(ep):
        served429[ep] += 1
        return Response(status_code=429, headers={"Retry-After": "1"})
    fut = cache.get(key)
    if fut is None or (fut.done() and fut.exception()):
        # detached task: survives the caller disconnecting (SIGKILLed worker)
        fut = asyncio.ensure_future(compute(ep, key, attempt)); cache[key] = fut
        while len(cache) > 20000: cache.popitem(last=False)
    try:
        return await asyncio.shield(fut)
    except RuntimeError:
        return Response(status_code=500)

@app.post("/v1/predict/layout")
async def layout(req: Request): return await handle("layout", req)

@app.post("/v1/predict/vlm")
async def vlm(req: Request): return await handle("vlm", req)

@app.post("/chaos")
async def set_chaos(ep: str, mode: str, seconds: float, factor: float = 3.0):
    chaos[ep] = (mode, time.monotonic() + seconds, factor); return {"ok": True}

@app.get("/stats")
async def stats():
    return {"computed_total": sum(computed.values()), "max_computed_per_key": max(computed.values(), default=0),
            "dup_keys": sum(1 for v in computed.values() if v > 1), "calls_total": sum(calls.values()),
            "served429": dict(served429)}

@app.post("/reset")
async def reset():
    cache.clear(); computed.clear(); calls.clear(); served429.clear(); chaos.clear(); return {"ok": True}
