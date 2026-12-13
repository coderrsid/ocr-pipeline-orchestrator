"""Spike worker: layout + vlm loops, shared Lua bucket (AIMD), bounded reads, retries, fallback, atomic commit."""
import asyncio, json, os, io, random, time
from collections import OrderedDict
import httpx, pikepdf
from common import r, BUCKET, COMMIT, MOCK_URL

NAME = os.getenv("WORKER", "w1")
LIMITS = {"hi": 32, "layout": int(os.getenv("LAYOUT_INFLIGHT", 64)), "vlm": int(os.getenv("VLM_INFLIGHT", 16))}
RESERVE = {"hi": 0, "layout": 50, "vlm": 0}  # normal layout pages can't touch the last 50 tokens
RATES = {"layout": (95, 100), "vlm": (9.5, 10)}
TIMEOUT = {"layout": 1.0, "vlm": 6.0}
R = r()
stats = {"429": 0, "5xx": 0, "timeout": 0, "fallback": 0, "bucket_wait_ms": 0}
pdfs: "OrderedDict[str, pikepdf.Pdf]" = OrderedDict()

def page_bytes(path, n):
    pdf = pdfs.get(path)
    if pdf is None:
        pdf = pikepdf.open(path); pdfs[path] = pdf
        while len(pdfs) > 8: pdfs.popitem(last=False)[1].close()
    pdfs.move_to_end(path)
    out = pikepdf.new(); out.pages.append(pdf.pages[n - 1]); b = io.BytesIO(); out.save(b); return b.getvalue()

async def take(ep, bucket, commit, cls):
    mr, cap = RATES[ep]
    while True:
        wait = await bucket(keys=[f"rl:{ep}"], args=[mr, cap, "take", RESERVE[cls]])
        if wait == 0: return
        stats["bucket_wait_ms"] += wait
        await asyncio.sleep(wait / 1000 + random.random() * 0.01)

async def process(ep, stream, mid, msg, client, bucket, commit, cls):
    job, page, total = msg["job"], msg["page"], msg["total"]
    path = await R.hget(f"job:{job}", "path")
    body = page_bytes(path, page)  # ~ms inline; to_thread convoys under GIL contention
    result, attempt = None, 0
    while result is None:
        await take(ep, bucket, commit, cls)
        try:
            resp = await client.post(f"{MOCK_URL}/v1/predict/{ep}", content=body, timeout=TIMEOUT[ep],
                                     headers={"Idempotency-Key": f"{job}:{page}:{ep}", "X-Attempt": str(attempt)})
            if resp.status_code == 429:
                stats["429"] += 1; await bucket(keys=[f"rl:{ep}"], args=[*RATES[ep], "429"]); continue  # no retry budget burned
            if resp.status_code >= 500: raise httpx.HTTPStatusError("5xx", request=resp.request, response=resp)
            await bucket(keys=[f"rl:{ep}"], args=[*RATES[ep], "ok"])
            result = resp.json()
        except (httpx.TimeoutException, httpx.HTTPStatusError) as e:
            stats["timeout" if isinstance(e, httpx.TimeoutException) else "5xx"] += 1
            attempt += 1
            if ep == "vlm" and attempt >= 3:
                stats["fallback"] += 1; result = {"fallback": True, "confidence": "low"}; break
            await asyncio.sleep(min(2.0, 0.2 * 2 ** attempt) * random.random())
    nxt = json.dumps(msg) if ep == "layout" else ""
    await commit(keys=[f"page:{job}:{page}", f"job:{job}", f"seq:{job}", f"ev:{job}", stream, "q:vlm"],
                 args=[ep, mid, json.dumps(result), nxt, page, total])

async def loop(ep, streams, cls):
    client = httpx.AsyncClient(limits=httpx.Limits(max_connections=LIMITS[cls] * 2))
    bucket, commit = R.register_script(__import__("common").BUCKET), R.register_script(COMMIT)
    rr = r()  # dedicated connection for blocking reads
    for s in streams:
        try: await R.xgroup_create(s, "workers", id="0", mkstream=True)
        except Exception: pass
    inflight = set()
    def spawn(s, mid, f):
        t = asyncio.create_task(process(ep, s, mid, json.loads(f["m"]), client, bucket, commit, cls))
        inflight.add(t); t.add_done_callback(inflight.discard)
    # 1) resume exactly where this consumer died: its own pending entries first
    for s in streams:
        res = await R.xreadgroup("workers", f"{NAME}-{cls}", {s: "0"}, count=10000)
        for _, entries in res or []:
            for mid, f in entries:
                if f: spawn(s, mid, f); stats["recovered"] = stats.get("recovered", 0) + 1
    # 2) janitor: reclaim entries idle on consumers that never came back
    async def janitor():
        while True:
            await asyncio.sleep(10)
            for s in streams:
                _, claimed, *_ = await R.xautoclaim(s, "workers", f"{NAME}-{cls}", min_idle_time=30000, count=100)
                for mid, f in claimed:
                    if f: spawn(s, mid, f); stats["claimed"] = stats.get("claimed", 0) + 1
    asyncio.create_task(janitor())
    while True:
        free = LIMITS[cls] - len(inflight)
        if free <= 0:
            await asyncio.wait(inflight, return_when=asyncio.FIRST_COMPLETED); continue
        res = await rr.xreadgroup("workers", f"{NAME}-{cls}", {s: ">" for s in streams}, count=free, block=2000)
        # priority: entries from the first (hi) stream first
        for s, entries in sorted(res or [], key=lambda x: streams.index(x[0])):
            for mid, f in entries:
                spawn(s, mid, f)

async def report():
    while True:
        await asyncio.sleep(5); print(json.dumps({"worker": NAME, **stats}), flush=True)

async def main():
    while True:  # wait for Redis to finish loading AOF instead of crashing
        try: await R.ping(); break
        except Exception: await asyncio.sleep(0.5)
    await asyncio.gather(loop("layout", ["q:layout:hi"], "hi"), loop("layout", ["q:layout"], "layout"), loop("vlm", ["q:vlm"], "vlm"), report())

if __name__ == "__main__":
    import uvloop; uvloop.run(main())
