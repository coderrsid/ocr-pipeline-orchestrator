"""SSE stream (§13): replayable from the ev:{id} Redis stream; first chunk needs no Redis read."""
import json

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import StreamingResponse

from app.core import keys
from app.core.settings import settings as cfg  # tests swap this module attribute

router = APIRouter()
HEADERS = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
active = 0  # live streams in this process
blocking = None  # dedicated client for blocking XREADs (one connection per live stream); set by the lifespan


def frame(seq, event, data):
    return f"id: {seq}\nevent: {event}\ndata: {data}\n\n"


async def event_stream(job_id: str, after_seq: int, first: dict | None = None):
    global active
    active += 1
    try:
        if first:
            yield frame(first["seq"], first["event"], json.dumps(first, separators=(",", ":")))
        last = f"{after_seq}-1"  # XREAD is exclusive, so replay starts at after_seq + 1
        # a client already at/past the end of a finished (or expired) job would otherwise heartbeat forever
        status = await blocking.hget(keys.job(job_id), "status")
        if not status or status.startswith("COMPLETED"):
            res = await blocking.xread({keys.ev(job_id): last}, count=100)
            if not res:
                return
        while True:
            res = await blocking.xread({keys.ev(job_id): last}, count=100, block=10000)
            if not res:
                yield ": hb\n\n"
                continue
            for _, entries in res:
                for eid, f in entries:
                    last = eid
                    e = json.loads(f["e"])
                    yield frame(e["seq"], e["event"], f["e"])
                    if e["event"] == "job.completed":
                        return
    finally:
        active -= 1


def sse_response(gen):
    return StreamingResponse(gen, media_type="text/event-stream", headers=HEADERS)


@router.get("/jobs/{job_id}/events")
async def events(job_id: str, request: Request):
    if active >= cfg.sse_max_streams:
        raise HTTPException(503, "too many streams", headers={"Retry-After": "1"})
    r = request.app.state.r
    if not (await r.exists(keys.job(job_id)) or await r.exists(keys.ev(job_id))):
        raise HTTPException(404, "unknown job")
    lid = request.headers.get("last-event-id", "")
    return sse_response(event_stream(job_id, int(lid) if lid.isdigit() else 0))
