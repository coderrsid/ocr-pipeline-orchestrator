"""Crash recovery (§12.3): own-PEL drain, janitor reclaim, dead-letter, supervised loops, spool sweep.
In-process against the compose Redis (db 1). The SIGKILL proofs are in test_chaos.py (host, -m chaos)."""
import asyncio
import os
import time

import pytest

from app.core import keys
from app.core.messages import PageMsg
from app.worker import client as wc, recovery
from test_commit import deliver, events, make_job
from test_ingest import pdf_bytes
from test_worker_flow import hi_loop, one_page, pending  # noqa: F401  (fixture)


async def settle(lp):
    while lp.inflight:
        await asyncio.gather(*list(lp.inflight))


async def own(r, lp, mid, retrycount=None):
    """Move a pending entry into this loop's own PEL, as if it had read it before a crash."""
    kw = {} if retrycount is None else {"retrycount": retrycount}
    await r.xclaim(keys.Q_LAYOUT_HI, keys.GROUP, lp.consumer, 0, [mid], **kw)


async def dead(r):
    return [f for _, f in await r.xrange(keys.Q_DEAD)]


# ---- own-PEL drain ----

async def test_drain_own_pending_resumes_exact_page(r, tmp_path, hi_loop):
    lp, _ = hi_loop
    msg, mid = await one_page(r, tmp_path)
    await own(r, lp, mid)
    # an entry deleted elsewhere (XACKDEL/XDEL) but still in our PEL comes back with nil fields
    gone = await r.xadd(keys.Q_LAYOUT_HI, {"m": msg.dumps()})
    await r.xreadgroup(keys.GROUP, lp.consumer, {keys.Q_LAYOUT_HI: ">"}, count=1)
    await r.xdel(keys.Q_LAYOUT_HI, gone)
    assert await recovery.drain_own_pending(lp) == 1
    await settle(lp)
    assert await pending(r) == 0 and await r.hget(keys.page("j", 1), "state") == "LAYOUT_DONE"
    assert await r.xlen(keys.Q_VLM) == 1  # next stage enqueued once


async def test_drain_respects_free_slots(r, tmp_path, hi_loop, monkeypatch):
    lp, _ = hi_loop
    await make_job(r, "j", 6)
    await r.xgroup_create(keys.Q_LAYOUT_HI, keys.GROUP, id="0", mkstream=True)
    for i in range(1, 7):
        await deliver(r, keys.Q_LAYOUT_HI, PageMsg("j", i, 6, "layout", 0, ""))
    for _, e in enumerate(await r.xpending_range(keys.Q_LAYOUT_HI, keys.GROUP, "-", "+", 10)):
        await own(r, lp, e["message_id"])
    lp.limiter._limit = 2
    live, peak = 0, 0

    async def slow(stream, mid, raw, read_at=None):
        nonlocal live, peak
        live += 1
        peak = max(peak, live)
        await asyncio.sleep(0.05)
        live -= 1
        await r.xack(stream, keys.GROUP, mid)
    monkeypatch.setattr(lp, "handle", slow)
    assert await recovery.drain_own_pending(lp) == 6
    await settle(lp)
    assert peak <= 2 and await pending(r) == 0


# ---- janitor ----

async def test_janitor_claims_from_dead_consumer(r, tmp_path, hi_loop):
    lp, _ = hi_loop
    await one_page(r, tmp_path)  # pending under consumer "t", which never comes back
    assert await recovery.reclaim(lp, idle_ms=60_000) == 0  # not idle long enough yet
    assert await recovery.reclaim(lp, idle_ms=0) == 1
    await settle(lp)
    assert await pending(r) == 0 and await r.hget(keys.page("j", 1), "state") == "LAYOUT_DONE"


async def poison(lp, monkeypatch):
    calls = []

    async def boom(msg, body, deadline):
        calls.append(msg)
        raise RuntimeError("poison")
    monkeypatch.setattr(lp, "call", boom)
    return calls


async def reclaim_until_dead(r, lp, limit=10):
    for n in range(1, limit + 1):
        await recovery.reclaim(lp, idle_ms=0)
        await settle(lp)
        if await dead(r):
            return n
    return None


async def test_poison_dead_lettered_after_5_reclaims(r, tmp_path, hi_loop, monkeypatch):
    lp, _ = hi_loop
    msg, mid = await one_page(r, tmp_path)
    calls = await poison(lp, monkeypatch)
    assert await reclaim_until_dead(r, lp) == 5  # delivery count 6 > 5
    assert len(calls) == 4  # reclaims 1-4 were processed (and crashed), the 5th was dead-lettered
    [f] = await dead(r)
    assert f == {"stream": keys.Q_LAYOUT_HI, "msg": msg.dumps(), "reason": "poison: delivered 6 times",
                 "msg_id": mid}
    assert await pending(r) == 0 and await r.hget(keys.page("j", 1), "state") == "FAILED"
    assert await r.hget(keys.job("j"), "status") == "COMPLETED_DEGRADED"
    assert not (tmp_path / "j.bin").exists()  # terminal job: spool cleaned like any other completion
    assert [e["event"] for e in await events(r, "j")] == ["page.failed", "job.completed"]


async def test_poison_vlm_falls_back(r, tmp_path, hi_loop, monkeypatch):
    lp, _ = hi_loop
    await make_job(r, "j", 1)
    (tmp_path / "j.bin").write_bytes(pdf_bytes(1))
    await r.hset(keys.job("j"), "path", str(tmp_path / "j.bin"))
    await r.hset(keys.page("j", 1), mapping={"state": "LAYOUT_DONE", "layout": '{"boxes":[]}'})
    await r.xgroup_create(keys.Q_LAYOUT_HI, keys.GROUP, id="0", mkstream=True)
    # the hi loop reads only q:layout:hi; a vlm-stage message there exercises the stage rule
    await deliver(r, keys.Q_LAYOUT_HI, PageMsg("j", 1, 1, "vlm", 0, ""))
    await poison(lp, monkeypatch)
    assert await reclaim_until_dead(r, lp) == 5
    p = await r.hgetall(keys.page("j", 1))
    assert p["state"] == "FINAL" and p["vlm"] == '{"fallback":true}'
    assert await r.hget(keys.job("j"), "pages_low_conf") == "1"


@pytest.mark.parametrize("fields", [{"m": "not json"}, {"x": "no m field"}])
async def test_malformed_message_dead_lettered(r, hi_loop, fields):
    lp, _ = hi_loop
    await r.xgroup_create(keys.Q_LAYOUT_HI, keys.GROUP, id="0", mkstream=True)
    mid = await r.xadd(keys.Q_LAYOUT_HI, fields)
    await r.xreadgroup(keys.GROUP, "t", {keys.Q_LAYOUT_HI: ">"}, count=1)
    assert await reclaim_until_dead(r, lp) == 5
    [f] = await dead(r)
    assert f == {"stream": keys.Q_LAYOUT_HI, "msg": fields.get("m", ""), "reason": "poison: delivered 6 times",
                 "msg_id": mid}
    assert await pending(r) == 0 and await r.xlen(keys.Q_LAYOUT_HI) == 0


async def test_drain_dead_letters_over_reclaimed_entry(r, tmp_path, hi_loop, monkeypatch):
    """A message that kills the whole process is re-read by every restart's drain: the drain counts too."""
    lp, _ = hi_loop
    msg, mid = await one_page(r, tmp_path)
    await own(r, lp, mid, retrycount=5)
    calls = await poison(lp, monkeypatch)
    assert await recovery.drain_own_pending(lp) == 0
    await settle(lp)
    assert not calls and len(await dead(r)) == 1 and await r.hget(keys.page("j", 1), "state") == "FAILED"


async def test_move_due_dead_letter_fields_normalised(r):
    from app.core.scripts import Scripts
    import json
    s = Scripts(r)
    await r.set("not-a-stream", "x")
    member = json.dumps({"stream": "not-a-stream", "msg": "{}"})
    await r.zadd(keys.Q_DELAY, {member: 0, "{oops": 0})
    assert await s.move_due() == 2
    got = sorted(await dead(r), key=lambda f: f["msg"])
    assert got == [{"stream": "", "msg": "{oops", "reason": "bad delay member", "msg_id": ""},
                   {"stream": "not-a-stream", "msg": "{}", "reason": "bad delay member", "msg_id": ""}]


# ---- stale delivery (idempotency) ----

async def test_stale_message_for_completed_job_is_noop(r, tmp_path, hi_loop, monkeypatch):
    lp, _ = hi_loop
    s = lp.scripts
    msg, mid = await one_page(r, tmp_path)
    assert await s.commit(msg, keys.Q_LAYOUT_HI, mid, {"boxes": []}) >= 0
    vmid = (await r.xreadgroup(keys.GROUP, "t", {keys.Q_VLM: ">"}, count=1))[0][1][0][0]
    vmsg = PageMsg("j", 1, 1, "vlm", 0, "")
    assert await s.commit(vmsg, keys.Q_VLM, vmid, {"text": "x"}) >= 0
    assert await r.hget(keys.job("j"), "status") == "COMPLETED"
    before = (await r.hgetall(keys.page("j", 1)), await r.hgetall(keys.job("j")), await events(r, "j"),
              await r.get(keys.seq("j")), await r.xlen(keys.Q_VLM))
    got = []
    real = s.commit

    async def spy(*a, **k):
        got.append(await real(*a, **k))
        return got[-1]
    monkeypatch.setattr(s, "commit", spy)
    stale = await deliver(r, keys.Q_LAYOUT_HI, msg)  # a redelivered copy of the already-done layout
    await lp.handle(keys.Q_LAYOUT_HI, stale, msg.dumps())
    assert got == [-1] and await pending(r) == 0
    after = (await r.hgetall(keys.page("j", 1)), await r.hgetall(keys.job("j")), await events(r, "j"),
             await r.get(keys.seq("j")), await r.xlen(keys.Q_VLM))
    assert after == before
    assert (tmp_path / "j.bin").exists()  # a stale no-op never touches the spool


# ---- spool sweep ----

async def test_sweep_spool_removes_orphaned_and_finished(r, tmp_path):
    old = time.time() - 120
    files = {}
    for name, status in [("done", "COMPLETED"), ("deg", "COMPLETED_DEGRADED"), ("live", "PROCESSING"),
                         ("orphan", None), ("fresh", None)]:
        p = tmp_path / f"{name}.bin"
        p.write_bytes(b"x")
        if name != "fresh":
            os.utime(p, (old, old))
        if status:
            await r.hset(keys.job(name), "status", status)
        files[name] = p
    (tmp_path / "other.txt").write_bytes(b"x")
    os.utime(tmp_path / "other.txt", (old, old))
    assert await recovery.sweep_spool(r, str(tmp_path)) == 3
    assert sorted(p.name for p in tmp_path.iterdir()) == ["fresh.bin", "live.bin", "other.txt"]


async def test_sweep_spool_is_bounded(r, tmp_path):
    old = time.time() - 120
    for i in range(5):
        (tmp_path / f"o{i}.bin").write_bytes(b"x")
        os.utime(tmp_path / f"o{i}.bin", (old, old))
    assert await recovery.sweep_spool(r, str(tmp_path), limit=2) == 2
    assert len(list(tmp_path.iterdir())) == 3


# ---- supervision ----

async def test_supervise_restarts_with_backoff_and_propagates_cancel():
    runs = []

    async def flaky():
        runs.append(time.monotonic())
        if len(runs) < 3:
            raise RuntimeError("crash")
        await asyncio.sleep(3600)
    t = asyncio.create_task(recovery.supervise("flaky", flaky, backoff_s=0.05))
    while len(runs) < 3:
        await asyncio.sleep(0.01)
    assert runs[1] - runs[0] >= 0.05 and runs[2] - runs[1] >= 0.05
    t.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t


async def test_loop_restarts_after_exception(r, tmp_path, hi_loop, monkeypatch):
    """A crashed run() is restarted by supervise, keeps its model client, and resumes from its own PEL."""
    lp, _ = hi_loop
    msg, mid = await one_page(r, tmp_path)
    await own(r, lp, mid)
    real, crashes = lp.free_slots, []

    async def once():
        if not crashes:
            crashes.append(1)
            raise ConnectionError("redis blip")
        return await real()
    monkeypatch.setattr(lp, "free_slots", once)
    t = asyncio.create_task(recovery.supervise(lp.name, lp.run, backoff_s=0.05))
    try:
        for _ in range(100):
            if await r.hget(keys.page("j", 1), "state") == "LAYOUT_DONE":
                break
            await asyncio.sleep(0.05)
        assert not lp.client.http.is_closed  # the crash did not close the shared model client
    finally:
        t.cancel()
        await asyncio.gather(t, return_exceptions=True)
    assert crashes and await r.hget(keys.page("j", 1), "state") == "LAYOUT_DONE"
    assert await pending(r) == 0
