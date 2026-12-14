import asyncio
import json

import httpx
import pytest
import pytest_asyncio

from app.api import sse
from app.api.main import app
from app.core import keys
from app.core.scripts import Scripts
from test_commit import layout, make_job, vlm


@pytest_asyncio.fixture
async def client(r, monkeypatch):
    monkeypatch.setattr(sse, "blocking", r)
    app.state.r, app.state.scripts = r, Scripts(r)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        yield c


async def finish(r, jid="j", total=2):
    s = Scripts(r)
    await make_job(r, jid, total)
    await r.delete(keys.ev(jid))
    await r.xadd(keys.ev(jid), {"e": json.dumps({"event": "job.accepted", "seq": 0})}, id="0-1")
    for n in range(1, total + 1):
        await layout(r, s, jid, n, total)
        await vlm(r, s, jid, n, total)


def seqs(body):
    return [int(l[4:]) for l in body.splitlines() if l.startswith("id: ")]


async def test_first_chunk_is_accepted_without_redis_read(monkeypatch):
    class Boom:
        async def xread(self, *a, **k):
            raise RuntimeError("no redis")
    monkeypatch.setattr(sse, "blocking", Boom())
    first = {"event": "job.accepted", "seq": 0, "job_id": "x"}
    chunk = await sse.event_stream("x", 0, first).__anext__()
    assert chunk.startswith("id: 0\nevent: job.accepted\ndata: ") and chunk.endswith("\n\n")


async def test_replay_from_last_event_id(client, r):
    await finish(r)
    resp = await client.get("/jobs/j/events", headers={"Last-Event-ID": "2"})
    assert resp.headers["cache-control"] == "no-cache" and resp.headers["x-accel-buffering"] == "no"
    assert seqs(resp.text) == [3, 4, 5]


async def test_stream_ends_on_job_completed(client, r):
    await finish(r)
    resp = await client.get("/jobs/j/events")
    assert seqs(resp.text) == [0, 1, 2, 3, 4, 5] and resp.text.rstrip().endswith("}")
    assert "event: job.completed" in resp.text
    assert resp.text.startswith("id: 0\nevent: job.accepted")  # a fresh GET gets seq 0 first


async def test_unknown_job_404(client):
    assert (await client.get("/jobs/nope/events")).status_code == 404
    assert (await client.get("/jobs/nope/result")).status_code == 404


async def test_last_event_id_past_end_waits(r, monkeypatch):
    monkeypatch.setattr(sse, "blocking", r)
    s = Scripts(r)
    await make_job(r, "j", 1)
    await layout(r, s, "j", 1, 1)  # seq 1
    gen = sse.event_stream("j", 99)
    t = asyncio.create_task(gen.__anext__())
    await asyncio.sleep(0.3)
    assert not t.done()  # no error, no replay from 0
    await r.xadd(keys.ev("j"), {"e": json.dumps({"event": "page.final", "seq": 100})}, id="100-1")
    assert "id: 100\n" in await asyncio.wait_for(t, 2)


async def test_result_409_then_200_then_404(client, r):
    s = Scripts(r)
    await make_job(r, "j", 2)
    await layout(r, s, "j", 1, 2); await vlm(r, s, "j", 1, 2)
    resp = await client.get("/jobs/j/result")
    assert resp.status_code == 409 and resp.json() == {"pages_final": 1, "total_pages": 2}
    await layout(r, s, "j", 2, 2); await vlm(r, s, "j", 2, 2, fallback=True)
    resp = await client.get("/jobs/j/result")
    d = resp.json()
    assert resp.status_code == 200 and d["status"] == "COMPLETED_DEGRADED"
    assert [p["page"] for p in d["pages"]] == [1, 2]
    assert d["pages"][0]["vlm"] == {"text": "p1"} and d["pages"][0]["confidence"] == "high"
    assert d["pages"][1]["fallback"] is True and d["pages"][1]["confidence"] == "low"
    await r.delete(keys.job("j"))
    assert (await client.get("/jobs/j/result")).status_code == 404


async def test_reconnect_past_end_of_completed_job_closes(client, r):
    await finish(r)
    resp = await asyncio.wait_for(client.get("/jobs/j/events", headers={"Last-Event-ID": "5"}), 2)
    assert resp.status_code == 200 and seqs(resp.text) == []
    resp = await asyncio.wait_for(client.get("/jobs/j/events", headers={"Last-Event-ID": "4"}), 2)
    assert seqs(resp.text) == [5]  # the stored job.completed is replayed


async def test_post_jobs_sse_first_frame_real_server(r, tmp_path, monkeypatch):
    """Real uvicorn: first frame is job.accepted (id 0) with no worker running."""
    import socket
    import time

    import uvicorn
    from dataclasses import replace

    from app.api import ingest, main
    from app.core.settings import settings
    from test_ingest import pdf_bytes
    monkeypatch.setattr(ingest, "cfg", replace(settings, data_dir=str(tmp_path)))
    # the real lifespan runs: point it at the test DB, and put back the module state it replaces
    monkeypatch.setattr(main, "settings", replace(settings, redis_url=settings.redis_url.rsplit("/", 1)[0] + "/1"))
    monkeypatch.setattr(sse, "blocking", sse.blocking)
    for k in ("r", "scripts", "counter"):
        monkeypatch.setattr(app.state, k, getattr(app.state, k, None), raising=False)

    s = socket.socket(); s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]; s.close()
    srv = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    task = asyncio.create_task(srv.serve())
    try:
        while not srv.started:
            await asyncio.sleep(0.05)
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as c:
            t0 = time.perf_counter()
            async with c.stream("POST", "/jobs", content=pdf_bytes(2), headers={
                    "content-type": "application/pdf", "accept": "text/event-stream"}) as resp:
                assert resp.headers["content-type"].startswith("text/event-stream")
                frame = ""
                async for line in resp.aiter_lines():
                    if line == "" and frame:
                        break
                    frame += line + "\n"
            assert time.perf_counter() - t0 < 0.5
            assert frame.startswith("id: 0\nevent: job.accepted\ndata: ") and '"total_pages":2' in frame
    finally:
        srv.should_exit = True
        await task


async def test_stream_cap_503_and_counter_returns_to_zero(client, r, monkeypatch):
    from dataclasses import replace

    from app.core.settings import settings
    assert sse.active == 0
    await finish(r)
    monkeypatch.setattr(sse, "cfg", replace(settings, sse_max_streams=0))
    resp = await client.get("/jobs/j/events")
    assert resp.status_code == 503 and resp.headers["retry-after"] == "1"
    monkeypatch.setattr(sse, "cfg", settings)
    ok = await client.get("/jobs/j/events")
    assert ok.status_code == 200 and sse.active == 0
    # client disconnect = generator close
    await r.hset(keys.job("k"), mapping={"status": "PROCESSING"})
    resp = sse.open_stream("k", 0, {"event": "job.accepted", "seq": 0})
    assert sse.active == 1
    gen = resp.body_iterator
    await gen.__anext__()
    await gen.aclose()
    assert sse.active == 0
    # response built but never started (client gone): GC returns the slot
    resp = sse.open_stream("k", 0)
    assert sse.active == 1
    del resp, gen
    import gc; gc.collect()
    assert sse.active == 0


async def test_concurrent_requests_over_cap_admit_exactly_cap(client, r, monkeypatch):
    from dataclasses import replace

    from app.core.settings import settings
    monkeypatch.setattr(sse, "cfg", replace(settings, sse_max_streams=3))
    await r.hset(keys.job("k"), mapping={"status": "PROCESSING"})
    tasks = [asyncio.create_task(client.get("/jobs/k/events")) for _ in range(8)]
    await asyncio.sleep(0.5)
    done = [t for t in tasks if t.done()]
    assert len(done) == 5 and all(t.result().status_code == 503 for t in done)
    assert sse.active == 3
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def test_result_truncated_when_page_key_expires(client, r):
    await finish(r)
    await r.delete(keys.page("j", 2))
    d = (await client.get("/jobs/j/result")).json()
    assert d["truncated"] is True and [p["page"] for p in d["pages"]] == [1]


@pytest.mark.parametrize("exc", ["unreachable", "loading", "timeout"])
async def test_redis_outage_is_503_retry_after_on_every_route(exc, monkeypatch):
    """A Redis restart (refused connects, then AOF replay = BusyLoadingError) must read as 503 + Retry-After,
    which clients retry, never as a 500 they treat as fatal."""
    from redis.asyncio import Redis
    from redis.exceptions import BusyLoadingError, TimeoutError as RedisTimeoutError
    bad = Redis(host="127.0.0.1", port=1, socket_connect_timeout=0.2)  # nothing listens on port 1
    if exc != "unreachable":
        err = BusyLoadingError("loading") if exc == "loading" else RedisTimeoutError("t")

        async def boom(*a, **k):
            raise err
        monkeypatch.setattr(bad, "execute_command", boom)
    app.state.r, app.state.scripts = bad, Scripts(bad)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
            for resp in (await c.get("/jobs/j/events"), await c.get("/jobs/j/result"),
                         await c.post("/jobs", content=b"%PDF-1.4")):
                assert resp.status_code == 503 and resp.headers["retry-after"] == "1"
                assert resp.json() == {"detail": "store unavailable"}
    finally:
        await bad.aclose()
