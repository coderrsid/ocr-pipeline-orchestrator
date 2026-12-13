import asyncio
import json

from app.core import keys
from app.core.messages import PageMsg
from app.core.redisx import connect
from app.core.scripts import Scripts
from app.core.settings import settings


async def make_job(r, jid, total, nbytes=1000):
    """Mirror what ingestion writes (Task 4), plus the q:vlm group workers create."""
    await r.hset(keys.job(jid), mapping={
        "id": jid, "path": f"/data/{jid}.bin", "mime": "pdf", "status": "ACCEPTED", "created_ms": 0,
        "trace_id": "", "total_pages": total, "low_watermark": 0, "pages_final": 0, "pages_failed": 0,
        "pages_low_conf": 0, "max_page_seen": 0, "reserved_bytes": nbytes})
    for i in range(1, total + 1):
        await r.hset(keys.page(jid, i), mapping={"state": "PENDING"})
    await r.xadd(keys.ev(jid), {"e": "{}"}, id="0-1")
    for q in (keys.Q_LAYOUT, keys.Q_VLM):
        try:
            await r.xgroup_create(q, keys.GROUP, id="0", mkstream=True)
        except Exception:
            pass


async def deliver(r, stream, msg: PageMsg):
    """Enqueue and read one message into the group's pending list; return its id."""
    await r.xadd(stream, {"m": msg.dumps()})
    got = await r.xreadgroup(keys.GROUP, "t", {stream: ">"}, count=1)
    return got[0][1][0][0]


async def layout(r, s, jid, n, total, result=None):
    m = PageMsg(jid, n, total, "layout", 0, "tr")
    return await s.commit(m, keys.Q_LAYOUT, await deliver(r, keys.Q_LAYOUT, m), result or {"boxes": [n]})


async def vlm(r, s, jid, n, total, result=None, **kw):
    m = PageMsg(jid, n, total, "vlm", 0, "tr")
    return await s.commit(m, keys.Q_VLM, await deliver(r, keys.Q_VLM, m), result or {"text": f"p{n}"}, **kw)


async def events(r, jid):
    return [json.loads(f["e"]) for _, f in await r.xrange(keys.ev(jid), min="1-1")]


async def test_layout_then_vlm_states(r):
    s = Scripts(r)
    await make_job(r, "j", 2)
    assert await layout(r, s, "j", 1, 2) == 1
    assert await r.hget(keys.page("j", 1), "state") == "LAYOUT_DONE"
    assert json.loads(await r.hget(keys.page("j", 1), "layout")) == {"boxes": [1]}
    nxt = await r.xrange(keys.Q_VLM)
    assert [PageMsg.loads(f["m"]) for _, f in nxt] == [PageMsg("j", 1, 2, "vlm", 0, "tr")]
    assert await r.xlen(keys.Q_LAYOUT) == 0  # XACKDEL deleted the entry too
    assert await r.hget(keys.job("j"), "status") == "PROCESSING"
    await r.xtrim(keys.Q_VLM, maxlen=0)

    assert await vlm(r, s, "j", 1, 2) == 2
    assert await r.hget(keys.page("j", 1), "state") == "FINAL"
    assert json.loads(await r.hget(keys.page("j", 1), "vlm")) == {"text": "p1"}
    assert await r.xlen(keys.Q_VLM) == 0  # nothing after the final stage
    e1, e2 = await events(r, "j")
    assert e1 == {"event": "page.layout", "job_id": "j", "seq": 1, "page": 1, "total_pages": 2,
                  "low_watermark": 0, "window": [1, 1], "pages_final": 0, "confidence": "high",
                  "fallback": False, "result": {"boxes": [1]}, "trace_id": "tr"}
    assert (e2["event"], e2["low_watermark"], e2["window"], e2["pages_final"]) == ("page.final", 1, [2, 1], 1)
    assert [i for i, _ in await r.xrange(keys.ev("j"))] == ["0-1", "1-1", "2-1"]


async def test_duplicate_commit_is_noop_and_acks(r):
    s = Scripts(r)
    await make_job(r, "j", 1)
    assert await layout(r, s, "j", 1, 1) == 1
    assert await layout(r, s, "j", 1, 1, {"boxes": ["dup"]}) == -1
    assert (await r.xpending(keys.Q_LAYOUT, keys.GROUP))["pending"] == 0
    assert await r.get(keys.seq("j")) == "1"
    assert json.loads(await r.hget(keys.page("j", 1), "layout")) == {"boxes": [1]}
    assert await r.xlen(keys.Q_VLM) == 1  # no second VLM message


async def test_watermark_out_of_order(r):
    s = Scripts(r)
    await make_job(r, "j", 3)
    for n in (1, 2, 3):
        await layout(r, s, "j", n, 3)
    for n in (3, 1, 2):
        await vlm(r, s, "j", n, 3)
    finals = [e for e in await events(r, "j") if e["event"] == "page.final"]
    assert [e["page"] for e in finals] == [3, 1, 2]
    assert [e["low_watermark"] for e in finals] == [0, 1, 3]
    assert [e["window"] for e in finals] == [[1, 3], [2, 3], [4, 3]]
    assert await r.hget(keys.job("j"), "low_watermark") == "3"


async def test_window_tracks_max_page_seen(r):
    s = Scripts(r)
    await make_job(r, "j", 5)
    await layout(r, s, "j", 2, 5)
    await layout(r, s, "j", 4, 5)
    e = (await events(r, "j"))[-1]
    assert (e["low_watermark"], e["window"]) == (0, [1, 4])
    assert await r.hget(keys.job("j"), "max_page_seen") == "4"


async def test_fallback_sets_low_confidence(r):
    s = Scripts(r)
    await make_job(r, "j", 1)
    await layout(r, s, "j", 1, 1)
    await vlm(r, s, "j", 1, 1, {"ignored": 1}, fallback=True)
    assert await r.hget(keys.page("j", 1), "state") == "FINAL"
    assert json.loads(await r.hget(keys.page("j", 1), "vlm")) == {"fallback": True}
    ev = await events(r, "j")
    fin, done = ev[-2], ev[-1]
    assert (fin["event"], fin["confidence"], fin["fallback"]) == ("page.final", "low", True)
    assert fin["result"] == {"boxes": [1]}  # the layout result already in hand is the page's output
    assert (done["event"], done["pages_low_conf"]) == ("job.completed", 1)
    assert await r.hget(keys.job("j"), "status") == "COMPLETED_DEGRADED"


async def test_failed_page_counts_as_terminal(r):
    s = Scripts(r)
    await make_job(r, "j", 2)
    await layout(r, s, "j", 2, 2)
    await vlm(r, s, "j", 2, 2)  # page 2 final, but page 1 is not terminal yet
    assert await r.hget(keys.job("j"), "low_watermark") == "0"
    m = PageMsg("j", 1, 2, "layout", 3, "tr")
    seq = await s.commit(m, keys.Q_LAYOUT, await deliver(r, keys.Q_LAYOUT, m), {"error": "deadline"}, failed=True)
    assert await r.hget(keys.page("j", 1), "state") == "FAILED"
    assert json.loads(await r.hget(keys.page("j", 1), "error")) == {"error": "deadline"}
    assert await r.xlen(keys.Q_VLM) == 1  # only page 2's; a failed layout enqueues nothing
    *_, failed, done = await events(r, "j")
    assert (failed["event"], failed["seq"], failed["low_watermark"], failed["confidence"]) == ("page.failed", seq, 2, "low")
    assert done == {"event": "job.completed", "job_id": "j", "seq": seq + 1, "total_pages": 2, "low_watermark": 2,
                    "window": [3, 2], "pages_final": 1, "pages_failed": 1, "pages_low_conf": 0, "trace_id": "tr"}
    assert await r.hget(keys.job("j"), "status") == "COMPLETED_DEGRADED"


async def test_completion_releases_admission_and_sets_ttl(r):
    s = Scripts(r)
    await r.set(keys.RESERVED_PAGES, 10)
    await r.set(keys.RESERVED_BYTES, 500)
    await make_job(r, "j", 2, nbytes=1000)  # more bytes than reserved: release clamps at 0
    for n in (1, 2):
        await layout(r, s, "j", n, 2)
    assert await r.ttl(keys.job("j")) == -1  # live job keys never expire
    for n in (1, 2):
        await vlm(r, s, "j", n, 2)
    assert await r.hget(keys.job("j"), "status") == "COMPLETED"
    assert await r.get(keys.RESERVED_PAGES) == "8"
    assert await r.get(keys.RESERVED_BYTES) == "0"
    for k in (keys.job("j"), keys.seq("j"), keys.ev("j"), keys.page("j", 1), keys.page("j", 2)):
        assert 3500 < await r.ttl(k) <= 3600, k
    assert [e["event"] for e in await events(r, "j")][-1] == "job.completed"


async def test_seq_strictly_increasing_under_concurrency(r):
    await make_job(r, "j", 50)
    r50 = await connect(settings.redis_url.rsplit("/", 1)[0] + "/1", pool_size=50)  # 50 truly concurrent calls
    s = Scripts(r50)
    msgs = [PageMsg("j", n, 50, "layout", 0, "tr") for n in range(1, 51)]
    ids = [await deliver(r, keys.Q_LAYOUT, m) for m in msgs]
    try:
        seqs = await asyncio.gather(*(s.commit(m, keys.Q_LAYOUT, i, {"n": m.page}) for m, i in zip(msgs, ids)))
    finally:
        await r50.aclose()
    assert sorted(seqs) == list(range(1, 51))
    evs = await events(r, "j")
    assert [e["seq"] for e in evs] == list(range(1, 51))
    assert [i for i, _ in await r.xrange(keys.ev("j"), min="1-1")] == [f"{n}-1" for n in range(1, 51)]
    assert (await r.xpending(keys.Q_LAYOUT, keys.GROUP))["pending"] == 0
