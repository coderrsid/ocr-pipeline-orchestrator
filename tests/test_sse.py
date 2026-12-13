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
    assert seqs(resp.text) == [1, 2, 3, 4, 5] and resp.text.rstrip().endswith("}")
    assert "event: job.completed" in resp.text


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
