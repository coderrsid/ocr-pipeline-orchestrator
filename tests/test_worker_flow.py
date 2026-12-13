"""Worker happy path against the compose mock (run it with MOCK_FAST=1 for 5 ms / 20 ms latencies)."""
import asyncio
import io
import json
import math
import os
from dataclasses import replace

import httpx
import pikepdf
import pytest
import pytest_asyncio
from PIL import Image

from app.api import ingest, sse
from app.api.main import app, setup_groups
from app.core.messages import PageMsg
from app.core.scripts import Scripts
from app.core.settings import settings
from app.worker import client as wc, main as wmain, pages
from test_ingest import img_bytes, pdf_bytes

DB1 = settings.redis_url.rsplit("/", 1)[0] + "/1"


@pytest_asyncio.fixture
async def stack(r, tmp_path, monkeypatch, counter):
    """In-process API (db 1, tmp spool dir) + in-process worker loops whose lifetime the test owns."""
    monkeypatch.setattr(ingest, "cfg", replace(settings, data_dir=str(tmp_path)))
    monkeypatch.setattr(sse, "blocking", r)
    app.state.r, app.state.scripts, app.state.counter = r, Scripts(r), counter
    await setup_groups(r)
    loops, wr = await wmain.build(DB1)
    tasks = [asyncio.create_task(l.run()) for l in loops]
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t", timeout=60) as c:
        c.tmp, c.loops = tmp_path, loops
        yield c
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await wr.aclose()


def parse(body):
    out = []
    for block in body.strip().split("\n\n"):
        f = dict(l.split(": ", 1) for l in block.splitlines() if not l.startswith(":"))
        if "data" in f:
            out.append(json.loads(f["data"]))
    return out


async def test_job_completes_end_to_end(stack, r):
    resp = await asyncio.wait_for(stack.post(
        "/jobs", content=pdf_bytes(5),
        headers={"content-type": "application/pdf", "accept": "text/event-stream"}), 60)
    assert resp.status_code == 200  # SSE response (plain POST is 202)
    evs = parse(resp.text)
    names = [e["event"] for e in evs]
    assert names[0] == "job.accepted" and names[-1] == "job.completed"
    lay = [e for e in evs if e["event"] == "page.layout"]
    fin = [e for e in evs if e["event"] == "page.final"]
    assert sorted(e["page"] for e in lay) == [1, 2, 3, 4, 5]
    assert sorted(e["page"] for e in fin) == [1, 2, 3, 4, 5]
    assert lay[0]["page"] == 1  # the priority lane puts page 1's layout ahead of every other page
    assert all(e["result"] for e in lay + fin)
    jid = evs[0]["job_id"]
    assert await r.hget(f"job:{jid}", "status") == "COMPLETED"
    assert not os.path.exists(stack.tmp / f"{jid}.bin")  # spool removed once the job finished
    assert int(await r.get("ingest:reserved_pages") or 0) == 0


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
