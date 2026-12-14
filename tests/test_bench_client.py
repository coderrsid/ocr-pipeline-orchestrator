import json

import httpx
import pytest

from bench.client import MAX_RETRIES, Assembler, run_job


def ev(event, page, lw, window):
    return {"event": event, "page": page, "low_watermark": lw, "window": window}


def pages(out):
    return [e["page"] for e in out]


def test_assembler_orders_out_of_order_stream():
    a = Assembler(3)
    assert a.feed({"event": "job.accepted", "seq": 0, "total_pages": 3}) == []
    assert a.feed(ev("page.layout", 1, 0, [1, 1])) == []  # layout is not terminal
    assert pages(a.feed(ev("page.final", 3, 0, [1, 3]))) == []
    assert pages(a.feed(ev("page.final", 1, 1, [2, 3]))) == [1]
    assert pages(a.feed(ev("page.failed", 2, 3, [4, 3]))) == [2, 3]
    assert a.feed({"event": "job.completed", "low_watermark": 3, "window": [4, 3]}) == []
    assert a.max_buffered == 1 and a.done


def test_assembler_rejects_buffer_outside_window():
    a = Assembler(5)
    with pytest.raises(AssertionError):
        a.feed(ev("page.final", 4, 0, [1, 3]))  # page 4 cannot be buffered when the server says seen = 3


def test_assembler_rejects_watermark_past_missing_page():
    a = Assembler(3)
    with pytest.raises(AssertionError):
        a.feed(ev("page.final", 2, 2, [3, 2]))  # watermark claims page 1 final, but it never arrived


def sse(*events):
    return "".join(f"id: {e['seq']}\nevent: {e['event']}\ndata: {json.dumps(e)}\n\n" for e in events).encode()


async def test_run_job_retry_cap_is_exactly_max_retries():
    seen = []

    def handler(req):
        seen.append(req)
        return httpx.Response(429, headers={"Retry-After": "0"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
        rec = await run_job(c, "http://api", b"%PDF")
    assert len(seen) == 1 + MAX_RETRIES and rec["retry_after_waits"] == MAX_RETRIES + 1
    assert rec["error"] == "retries exhausted" and not rec["completed"]


async def test_run_job_reattaches_with_last_event_id():
    acc = {"event": "job.accepted", "seq": 0, "job_id": "j", "total_pages": 1}
    final = {"event": "page.final", "seq": 1, "page": 1, "low_watermark": 1, "window": [2, 1]}
    done = {"event": "job.completed", "seq": 2, "low_watermark": 1, "window": [2, 1], "pages_failed": 0,
            "pages_low_conf": 0}
    reqs = []

    def handler(req):
        reqs.append(req)
        if req.method == "POST":  # stream ends early, after page 1
            return httpx.Response(200, content=sse(acc, final), headers={"content-type": "text/event-stream"})
        return httpx.Response(200, content=sse(done), headers={"content-type": "text/event-stream"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
        rec = await run_job(c, "http://api", b"%PDF")
    assert rec["completed"] and rec["reattaches"] == 1 and rec["retry_after_waits"] == 0
    assert reqs[1].url.path == "/jobs/j/events" and reqs[1].headers["last-event-id"] == "1"
