"""SSE stream (§13): replayable from the ev:{id} Redis stream; first chunk needs no Redis read."""
import json
import weakref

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
    if first:
        yield frame(first["seq"], first["event"], json.dumps(first, separators=(",", ":")))
    last = f"{after_seq}-1" if after_seq >= 0 else "0-0"  # -1 = fresh client, wants seq 0 too; XREAD is exclusive, so replay starts at after_seq + 1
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


class Slot:
    """One unit of the per-process stream cap; release() is idempotent so every exit path can call it."""
    done = False

    def release(self):
        global active
        if not self.done:
            self.done, active = True, active - 1


async def _held(gen, slot):
    try:
        async for x in gen:
            yield x
    finally:
        slot.release()


def open_stream(job_id, after_seq, first=None):
    """Reserve a slot and build the response with no await in between; None when over the cap."""
    global active
    if active >= cfg.sse_max_streams:
        return None
    active += 1
    slot = Slot()
    held = _held(event_stream(job_id, after_seq, first), slot)
    weakref.finalize(held, slot.release)  # response never started (client gone): GC returns the slot
    return StreamingResponse(held, media_type="text/event-stream", headers=HEADERS)


@router.get("/jobs/{job_id}/events")
async def events(job_id: str, request: Request):
    r = request.app.state.r
    if not (await r.exists(keys.job(job_id)) or await r.exists(keys.ev(job_id))):
        raise HTTPException(404, "unknown job")
    lid = request.headers.get("last-event-id", "")
    resp = open_stream(job_id, int(lid) if lid.isdigit() else -1)
    if resp is None:
        raise HTTPException(503, "too many streams", headers={"Retry-After": "1"})
    return resp
