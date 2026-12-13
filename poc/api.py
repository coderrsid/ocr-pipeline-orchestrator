"""Spike API: streamed upload to disk, lazy page count, atomic enqueue + job.accepted, SSE from Redis stream."""
import os, json, uuid, time, asyncio
import pikepdf
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import StreamingResponse
from common import r

from contextlib import asynccontextmanager
R = r()

@asynccontextmanager
async def lifespan(app):
    # pre-open connections so a burst of 50 ingests doesn't pay 50 TCP connects to Redis
    await asyncio.gather(*[R.ping() for _ in range(64)])
    yield

app = FastAPI(lifespan=lifespan)
DATA = "/data"

def count_pages(path):
    with open(path, "rb") as fh:  # drop written pages from page cache so they don't count as container memory
        os.posix_fadvise(fh.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
    with pikepdf.open(path) as pdf: return len(pdf.pages)

@app.post("/jobs")
async def create_job(req: Request):
    t0 = time.perf_counter(); t_in = time.time()
    jid = uuid.uuid4().hex[:12]; path = f"{DATA}/{jid}.pdf"; n = 0
    f = open(path, "wb")
    try:
        async for chunk in req.stream():
            n += len(chunk)
            if n > 200 * 1024 * 1024: raise HTTPException(413)
            f.write(chunk)  # buffered write to page cache: microseconds; a thread hop costs more (GIL convoy)
    finally:
        f.close()
    t1 = time.perf_counter()
    total = count_pages(path)  # ~0.15 ms inline vs ~120 ms p50 via to_thread under 50-way contention
    t2 = time.perf_counter()
    if total > 100: raise HTTPException(422)
    p = R.pipeline(transaction=True)
    p.hset(f"job:{jid}", mapping={"id": jid, "total": total, "path": path, "lw": 0, "final": 0})
    for i in range(1, total + 1):
        p.hset(f"page:{jid}:{i}", mapping={"state": "PENDING"})
        p.xadd("q:layout:hi" if i == 1 else "q:layout", {"m": json.dumps({"job": jid, "page": i, "total": total})})
    accepted = json.dumps({"event": "job.accepted", "seq": 0, "total_pages": total, "low_watermark": 0,
                                         "t_in": t_in, "t_ev": time.time(), "ingest_ms": round((time.perf_counter() - t0) * 1000, 1), "body_ms": round((t1 - t0) * 1000, 1), "count_ms": round((t2 - t1) * 1000, 1)})
    p.xadd(f"ev:{jid}", {"e": accepted}, id="0-1")
    t3 = time.perf_counter(); await p.execute()
    print(json.dumps({'enqueue_ms': round((time.perf_counter() - t3) * 1000, 1)}), flush=True)
    return StreamingResponse(events(jid, "0-1", first=accepted), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no", "X-Job-Id": jid})

@app.get("/jobs/{jid}/events")
async def job_events(jid: str, req: Request):
    last = req.headers.get("last-event-id")
    return StreamingResponse(events(jid, f"{last}-1" if last else "0-0"), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

RB = r()  # shared pool for blocking XREADs: one connection per active stream, no per-request connect

async def events(jid, last, first=None):
    if first:  # already in hand: no Redis round trip for the first chunk
        yield f"id: 0\nevent: job.accepted\ndata: {first}\n\n"
    R2 = RB
    try:
        while True:
            res = await R2.xread({f"ev:{jid}": last}, count=100, block=10000)
            if not res: yield ": hb\n\n"; continue
            for _, entries in res:
                for eid, f in entries:
                    last = eid; ev = json.loads(f["e"])
                    yield f"id: {ev['seq']}\nevent: {ev['event']}\ndata: {f['e']}\n\n"
                    if ev["event"] == "job.completed": return
    finally:
        pass
