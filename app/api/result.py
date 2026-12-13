"""GET /jobs/{id}/result (§20a G1): 200 streamed document / 409 while running / 404 once expired."""
import json

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse

from app.core import keys

router = APIRouter()


async def _doc(r, jid, status, total):
    yield f'{{"job_id":{json.dumps(jid)},"status":{json.dumps(status)},"pages":['
    for n in range(1, total + 1):
        p = await r.hgetall(keys.page(jid, n))
        if not p:  # key expired mid-stream: close the document, flagged
            yield '],"truncated":true}'
            return
        vlm = p.get("vlm")
        fb = vlm == '{"fallback":true}'
        conf = "high" if p.get("state") == "FINAL" and not fb else "low"
        # stored layout/vlm/error are JSON already: spliced verbatim
        yield (("," if n > 1 else "") + f'{{"page":{n},"state":{json.dumps(p.get("state"))},"confidence":"{conf}",'
               f'"fallback":{"true" if fb else "false"},"layout":{p.get("layout") or "null"},'
               f'"vlm":{"null" if fb else p.get("vlm") or "null"},"error":{p.get("error") or "null"}}}')
    yield "]}"


@router.get("/jobs/{job_id}/result")
async def result(job_id: str, request: Request):
    r = request.app.state.r
    j = await r.hgetall(keys.job(job_id))
    if not j:
        raise HTTPException(404, "unknown or expired job")
    if not j.get("status", "").startswith("COMPLETED"):
        return JSONResponse({"pages_final": int(j["pages_final"]), "total_pages": int(j["total_pages"])}, 409)
    return StreamingResponse(_doc(r, job_id, j["status"], int(j["total_pages"])), media_type="application/json")
