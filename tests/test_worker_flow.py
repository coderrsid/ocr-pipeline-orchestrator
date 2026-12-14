"""Worker happy path against the compose mock (run it with MOCK_FAST=1 for 5 ms / 20 ms latencies)."""
import asyncio
import io
import json
import math
import os
import socket
import time
import zlib
from dataclasses import replace

import httpx
import pikepdf
import pytest
import pytest_asyncio
import structlog
import uvicorn
from PIL import Image

from app.api import ingest, sse
from app.api.main import app, setup_groups
from app.core import keys
from app.core.messages import PageMsg
from app.core.scripts import Scripts
from app.core.settings import settings
from app.worker import client as wc, loops as loop_mod, main as wmain, pages
from test_commit import deliver, make_job
from test_ingest import big_png, img_bytes, pdf_bytes

DB1 = settings.redis_url.rsplit("/", 1)[0] + "/1"


@pytest_asyncio.fixture
async def stack(r, tmp_path, monkeypatch, counter):
    """Real uvicorn API (db 1, tmp spool dir, no lifespan) + in-process worker loops the test owns."""
    monkeypatch.setattr(ingest, "cfg", replace(settings, data_dir=str(tmp_path)))
    monkeypatch.setattr(sse, "blocking", r)
    app.state.r, app.state.scripts, app.state.counter = r, Scripts(r), counter
    await setup_groups(r)
    async with httpx.AsyncClient(base_url=settings.mock_url) as m:  # no unplanned seeded 5xx: tests count attempts
        for ep in ("layout", "vlm"):
            (await m.post("/failrate", params={"ep": ep, "p": 0})).raise_for_status()
    loops, wr = await wmain.build(DB1)
    tasks = [asyncio.create_task(l.run()) for l in loops] + [asyncio.create_task(loop_mod.mover(loops[0].scripts))]
    sock = socket.socket(); sock.bind(("127.0.0.1", 0)); port = sock.getsockname()[1]; sock.close()
    srv = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning", lifespan="off"))
    tasks.append(asyncio.create_task(srv.serve()))
    while not srv.started:
        await asyncio.sleep(0.02)
    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=60) as c:
        c.tmp, c.loops = tmp_path, loops
        yield c
    srv.should_exit = True
    await tasks.pop()
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await wr.aclose()
    async with httpx.AsyncClient(base_url=settings.mock_url) as m:
        await m.post("/reset")


async def sse_post(stack, content):
    evs = []  # (seconds since POST, event)
    t0 = time.perf_counter()
    async with stack.stream("POST", "/jobs", content=content, headers={
            "content-type": "application/pdf", "accept": "text/event-stream"}) as resp:
        assert resp.status_code == 200  # SSE response (plain POST is 202)
        async for line in resp.aiter_lines():
            if line.startswith("data: "):
                evs.append((time.perf_counter() - t0, json.loads(line[6:])))
    return evs


async def test_job_completes_end_to_end(stack, r):
    evs = await sse_post(stack, pdf_bytes(5))
    names = [e["event"] for _, e in evs]
    assert names[0] == "job.accepted" and names[-1] == "job.completed"
    lay = [(t, e) for t, e in evs if e["event"] == "page.layout"]
    fin = [e for _, e in evs if e["event"] == "page.final"]
    assert sorted(e["page"] for _, e in lay) == [1, 2, 3, 4, 5]
    assert sorted(e["page"] for e in fin) == [1, 2, 3, 4, 5]
    assert all(e["result"] for _, e in lay) and all(e["result"] for e in fin)
    # Q4: page 1's first result lands < 200 ms after job.accepted (MOCK_FAST). Its rank among this job's
    # pages is a race when nothing is contended; test_page1_jumps_contended_bucket covers the priority lane.
    t1 = next(t for t, e in lay if e["page"] == 1)
    assert t1 - evs[0][0] < 0.2, t1 - evs[0][0]
    jid = evs[0][1]["job_id"]
    assert await r.hget(f"job:{jid}", "status") == "COMPLETED"
    assert not os.path.exists(stack.tmp / f"{jid}.bin")  # spool removed once the job finished
    assert int(await r.get("ingest:reserved_pages") or 0) == 0


async def test_page1_jumps_contended_bucket(stack, r):
    """§9.2 under burst: with the shared layout bucket drained, ordinary pages must wait for the 50-token
    reserve to refill (~0.5 s) while page 1 (priority, no reserve) needs one token (~10 ms)."""
    sec, us = await r.time()
    await r.hset("rl:layout", mapping={"tokens": 0, "ts": sec + us / 1e6, "rate": 95, "dec_ts": 0,
                                       "inc_ts": sec + us / 1e6})
    evs = await sse_post(stack, pdf_bytes(5))
    lay = [(t, e) for t, e in evs if e["event"] == "page.layout"]
    assert lay[0][1]["page"] == 1 and lay[0][0] - evs[0][0] < 0.2
    assert lay[1][0] - lay[0][0] > 0.2  # the ordinary pages really were held back by the reserve


async def one_page(r, tmp_path, content=None):
    """A 1-page job with a spooled file and its layout message delivered (pending) to the hi stream."""
    await make_job(r, "j", 1)
    path = tmp_path / "j.bin"
    path.write_bytes(content or pdf_bytes(1))
    await r.hset(keys.job("j"), "path", str(path))
    for q in (keys.Q_LAYOUT_HI,):
        await r.xgroup_create(q, keys.GROUP, id="0", mkstream=True)
    msg = PageMsg("j", 1, 1, "layout", 0, "")
    return msg, await deliver(r, keys.Q_LAYOUT_HI, msg)


@pytest_asyncio.fixture
async def hi_loop(monkeypatch):
    loops, wr = await wmain.build(DB1)
    lp = loops[0]

    async def ok(ep, msg, body):
        return wc.Ok({"boxes": []})
    monkeypatch.setattr(lp.client, "call", ok)
    yield lp, wr
    await lp.client.aclose()
    await wr.aclose()


async def pending(r):
    return (await r.xpending(keys.Q_LAYOUT_HI, keys.GROUP))["pending"]


async def test_commit_error_leaves_entry_pending(r, tmp_path, hi_loop, monkeypatch):
    lp, _ = hi_loop
    msg, mid = await one_page(r, tmp_path)

    async def boom(*a, **k):
        raise ConnectionError("redis blip")
    monkeypatch.setattr(lp.scripts, "commit", boom)
    await lp.handle(keys.Q_LAYOUT_HI, mid, msg.dumps())
    assert await pending(r) == 1 and await r.hget(keys.page("j", 1), "state") == "PENDING"


async def test_transient_hget_error_leaves_entry_pending(r, tmp_path, hi_loop, monkeypatch):
    lp, wr = hi_loop
    msg, mid = await one_page(r, tmp_path)

    async def boom(*a, **k):
        raise TimeoutError("pool wait")
    monkeypatch.setattr(wr, "hget", boom)
    await lp.handle(keys.Q_LAYOUT_HI, mid, msg.dumps())
    assert await pending(r) == 1 and await r.hget(keys.page("j", 1), "state") == "PENDING"


async def test_unreadable_page_commits_failed(r, tmp_path, hi_loop):
    lp, _ = hi_loop
    msg, mid = await one_page(r, tmp_path, b"%PDF-1.4 broken xref")
    await lp.handle(keys.Q_LAYOUT_HI, mid, msg.dumps())
    assert await pending(r) == 0 and await r.hget(keys.page("j", 1), "state") == "FAILED"
    # it was the job's last page: the job is terminal and its spool is gone
    assert await r.hget(keys.job("j"), "status") == "COMPLETED_DEGRADED"
    assert not (tmp_path / "j.bin").exists()


async def test_unreadable_vlm_page_falls_back(r, tmp_path, hi_loop):
    lp, _ = hi_loop
    await make_job(r, "j", 1)
    (tmp_path / "j.bin").write_bytes(b"%PDF-1.4 broken xref")
    await r.hset(keys.job("j"), "path", str(tmp_path / "j.bin"))
    await r.hset(keys.page("j", 1), mapping={"state": "LAYOUT_DONE", "layout": '{"boxes":[1]}'})
    msg = PageMsg("j", 1, 1, "vlm", 0, "")
    mid = await deliver(r, keys.Q_VLM, msg)
    await lp.handle(keys.Q_VLM, mid, msg.dumps())
    assert await r.hget(keys.page("j", 1), "state") == "FINAL"
    assert await r.hget(keys.job("j"), "pages_low_conf") == "1" and await r.hget(keys.job("j"), "pages_failed") == "0"
    assert not (tmp_path / "j.bin").exists()


@pytest.mark.parametrize("exc", [zlib.error("bad"), SyntaxError("bad tiff"), ValueError("bad"),
                                 FileNotFoundError("gone"), IndexError("page")])
def test_decode_errors_are_unreadable(exc, monkeypatch):
    def boom(path, page):
        raise exc
    monkeypatch.setattr(pages, "_extract", boom)
    with pytest.raises(pages.Unreadable):
        pages.extract("/x", 1)


def test_transient_oserror_and_missing_path(monkeypatch):
    def eio(path, page):
        raise OSError(5, "EIO")
    monkeypatch.setattr(pages, "_extract", eio)
    with pytest.raises(OSError) as ei:
        pages.extract("/x", 1)
    assert not isinstance(ei.value, pages.Unreadable)  # left pending by the loop, not failed
    with pytest.raises(pages.Unreadable, match="no spool path"):
        pages.extract(None, 1)


async def test_extract_rejects_pixel_bomb(tmp_path):
    src = tmp_path / "bomb.bin"
    src.write_bytes(big_png())
    with pytest.raises(pages.Unreadable):
        pages.extract(str(src), 1)


async def test_extract_rejects_over_decode_budget(tmp_path, monkeypatch):
    monkeypatch.setattr(pages, "DECODE_BUDGET", 8 * 8 * 3 - 1)
    src = tmp_path / "rgb.bin"
    src.write_bytes(img_bytes("PNG"))  # 8x8 RGB = 192 bytes decoded
    with pytest.raises(pages.Unreadable, match="pixel budget"):
        pages.extract(str(src), 1)


async def test_extract_pdf_page_bytes_valid(tmp_path):
    src = tmp_path / "a.bin"
    src.write_bytes(pdf_bytes(3))
    for n in (1, 3):
        out = pikepdf.open(io.BytesIO(pages.extract(str(src), n)))
        assert len(out.pages) == 1
    pages.forget(str(src))


async def test_extract_tiff_frame_as_png(tmp_path):
    src = tmp_path / "t.bin"
    src.write_bytes(img_bytes("TIFF", frames=3))
    im = Image.open(io.BytesIO(pages.extract(str(src), 2)))
    assert im.format == "PNG" and im.getpixel((0, 0))[0] == 40
    pages.forget(str(src))


async def test_lru_closes_evicted_handles(tmp_path):
    paths = []
    for i in range(10):
        p = tmp_path / f"{i}.bin"
        p.write_bytes(pdf_bytes(1))
        paths.append(str(p))
        pages.extract(str(p), 1)
    assert len(pages._open) <= 8 and paths[0] not in pages._open
    for p in paths:
        pages.forget(p)


async def test_lru_bounded_in_bytes(tmp_path, monkeypatch):
    monkeypatch.setattr(pages, "CACHE_BYTES", 1)  # every handle has read more than this: none stays cached
    p = tmp_path / "a.bin"
    p.write_bytes(pdf_bytes(2))
    assert pikepdf.open(io.BytesIO(pages.extract(str(p), 2))).pages
    assert str(p) not in pages._open and str(p) not in pages._held


def mock_client(handler):
    c = wc.ModelClient("http://m", 4)
    c.http = httpx.AsyncClient(transport=httpx.MockTransport(handler), base_url="http://m")
    return c


MSG = PageMsg("j", 2, 3, "vlm", 1, "")


async def test_client_outcomes():
    seen = {}

    def ok(req):
        seen.update(req.headers)
        return httpx.Response(200, json={"text": "x"})
    assert await mock_client(ok).call("vlm", MSG, b"b") == wc.Ok({"text": "x"})
    assert seen["idempotency-key"] == "j:2:vlm" and seen["x-attempt"] == "1"
    assert await mock_client(lambda q: httpx.Response(429, headers={"Retry-After": "1.5"})).call(
        "vlm", MSG, b"") == wc.RateLimited(1.5)
    assert await mock_client(lambda q: httpx.Response(503)).call("vlm", MSG, b"") == wc.Failed("5xx")
    for body in (b'{"oops"', b"[1]", b'{"a": NaN}'):
        assert await mock_client(lambda q, b=body: httpx.Response(200, content=b)).call(
            "vlm", MSG, b"") == wc.Failed("bad_body")

    def reset(req):
        raise httpx.RemoteProtocolError("peer closed")
    assert await mock_client(reset).call("vlm", MSG, b"") == wc.Failed("conn")

    def slow(req):
        raise httpx.ReadTimeout("t")
    assert await mock_client(slow).call("vlm", MSG, b"") == wc.Failed("timeout")


async def test_scripts_commit_rejects_nan(r):
    with pytest.raises(ValueError):
        await Scripts(r).commit(PageMsg("j", 1, 1, "layout", 0, ""), "q:layout", "0-1", {"x": math.nan})


# ---- hi-lane in-slot retry (spec Q1) ----

def counting(responses):
    """MockTransport handler returning responses[i] for the i-th call; records each call's X-Attempt."""
    seen = []

    def handler(req):
        seen.append(int(req.headers["x-attempt"]))
        r = responses[len(seen) - 1]
        if isinstance(r, Exception):
            raise r
        return httpx.Response(r, json={"boxes": []})
    return handler, seen


async def delayed(r):
    return [PageMsg.loads(json.loads(m)["msg"]) for m in await r.zrange(keys.Q_DELAY, 0, -1)]


async def test_hi_5xx_then_ok_commits_in_slot(r, tmp_path, hi_loop):
    lp, _ = hi_loop
    handler, seen = counting([500, 200])
    lp.client = mock_client(handler)
    msg, mid = await one_page(r, tmp_path)
    await lp.handle(keys.Q_LAYOUT_HI, mid, msg.dumps())
    assert seen == [0, 1]  # second attempt in the same slot, no wait
    assert structlog.contextvars.get_contextvars()["attempt"] == 1  # later log lines carry the new attempt
    assert await r.hget(keys.page("j", 1), "state") == "LAYOUT_DONE"
    assert await delayed(r) == [] and await pending(r) == 0


async def test_hi_two_5xx_parks_with_attempts_counted(r, tmp_path, hi_loop):
    lp, _ = hi_loop
    handler, seen = counting([500, 500])
    lp.client = mock_client(handler)
    msg, mid = await one_page(r, tmp_path)
    await lp.handle(keys.Q_LAYOUT_HI, mid, msg.dumps())
    assert seen == [0, 1]
    [parked] = await delayed(r)
    assert parked.attempt == 2 and await r.hget(keys.page("j", 1), "attempts_layout") == "2"


async def test_hi_timeout_parks_without_second_call(r, tmp_path, hi_loop):
    lp, _ = hi_loop
    handler, seen = counting([httpx.ReadTimeout("slow")])
    lp.client = mock_client(handler)
    msg, mid = await one_page(r, tmp_path)
    await lp.handle(keys.Q_LAYOUT_HI, mid, msg.dumps())
    assert seen == [0]  # a timeout already spent the budget: no in-slot retry
    [parked] = await delayed(r)
    assert parked.attempt == 1


async def test_bulk_lane_never_retries_in_slot(r, tmp_path):
    loops_, wr = await wmain.build(DB1)
    lp = loops_[1]  # ordinary layout lane
    handler, seen = counting([500, 200])
    lp.client = mock_client(handler)
    try:
        await make_job(r, "j", 1)
        (tmp_path / "j.bin").write_bytes(pdf_bytes(1))
        await r.hset(keys.job("j"), "path", str(tmp_path / "j.bin"))
        msg = PageMsg("j", 1, 1, "layout", 0, "")
        mid = await deliver(r, keys.Q_LAYOUT, msg)
        await lp.handle(keys.Q_LAYOUT, mid, msg.dumps())
        assert seen == [0]
        [parked] = await delayed(r)
        assert parked.attempt == 1
    finally:
        await lp.client.aclose()
        await wr.aclose()
