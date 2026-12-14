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

    async def boom(msg, body, deadline, timing=None):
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


async def test_stale_dead_letter_leaves_no_record(r, tmp_path, hi_loop):
    """Dead-lettering a message whose page is already past that stage acks it but records nothing."""
    lp, _ = hi_loop
    msg, mid = await one_page(r, tmp_path)
    await r.hset(keys.page("j", 1), "state", "FINAL")
    assert await lp.give_up(msg, keys.Q_LAYOUT_HI, mid, "poison", dead=True) == -1
    assert await dead(r) == [] and await pending(r) == 0


# ---- no duplicate dispatch inside one process ----

async def test_entry_in_drain_and_janitor_dispatched_once(r, tmp_path, hi_loop, monkeypatch):
    lp, _ = hi_loop
    msg, mid = await one_page(r, tmp_path)
    await own(r, lp, mid)
    calls = []

    async def slow(ep, m, body):
        calls.append(m)
        await asyncio.sleep(0.3)
        return wc.Ok({"boxes": []})
    monkeypatch.setattr(lp.client, "call", slow)
    assert await recovery.drain_own_pending(lp) == 1
    assert await recovery.reclaim(lp, idle_ms=0) == 1  # XAUTOCLAIM hands back our own in-flight entry...
    await r.xclaim(keys.Q_LAYOUT_HI, keys.GROUP, lp.consumer, 0, [mid])
    assert await recovery.drain_own_pending(lp) == 0  # ...and so does a second drain read
    assert len(lp.inflight) == 1
    await settle(lp)
    assert len(calls) == 1 and await r.hget(keys.page("j", 1), "state") == "LAYOUT_DONE"
    assert not lp.inflight_ids


async def test_janitor_waits_for_drain(hi_loop, monkeypatch):
    lp, _ = hi_loop
    passes = []

    async def spy(loop, idle_ms):
        passes.append(idle_ms)
        return 0
    monkeypatch.setattr(recovery, "reclaim", spy)
    t = asyncio.create_task(recovery.janitor(lp, idle_ms=0, every_s=0.01))
    try:
        await asyncio.sleep(0.1)
        assert passes == []
        lp.drained.set()
        await asyncio.sleep(0.1)
        assert passes
    finally:
        t.cancel()
        await asyncio.gather(t, return_exceptions=True)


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
    now = time.time()
    for name, status, age in [("done", "COMPLETED", 120), ("deg", "COMPLETED_DEGRADED", 120),
                              ("live", "PROCESSING", 2000), ("orphan", None, 1000),
                              ("stalled", None, 120), ("fresh", None, 0), ("donefresh", "COMPLETED", 10)]:
        p = tmp_path / f"{name}.bin"
        p.write_bytes(b"x")
        os.utime(p, (now - age, now - age))
        if status:
            await r.hset(keys.job(name), "status", status)
    (tmp_path / "other.txt").write_bytes(b"x")
    os.utime(tmp_path / "other.txt", (now - 2000, now - 2000))
    assert await recovery.sweep_spool(r, str(tmp_path)) == 3
    # a job-less upload is kept for spool_orphan_age_s (900 s), so a stalled upload survives
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        "donefresh.bin", "fresh.bin", "live.bin", "other.txt", "stalled.bin"]


async def test_sweep_spool_is_bounded_before_lookup(r, tmp_path, monkeypatch):
    old = time.time() - 1000
    for i in range(5):
        (tmp_path / f"o{i}.bin").write_bytes(b"x")
        os.utime(tmp_path / f"o{i}.bin", (old, old))
    looked = []
    real = r.pipeline

    def spy(*a, **k):
        p = real(*a, **k)
        h = p.hget
        p.hget = lambda *x: (looked.append(x), h(*x))[1]
        return p
    monkeypatch.setattr(r, "pipeline", spy)
    assert await recovery.sweep_spool(r, str(tmp_path), limit=2) == 2
    assert len(looked) == 2 and len(list(tmp_path.iterdir())) == 3


async def test_sweep_spool_survives_concurrent_delete(r, tmp_path, monkeypatch):
    old = time.time() - 1000
    for n in ("a", "b"):
        (tmp_path / f"{n}.bin").write_bytes(b"x")
        os.utime(tmp_path / f"{n}.bin", (old, old))
    real = os.scandir

    class Gone:
        name, path = "gone.bin", str(tmp_path / "gone.bin")
        def is_file(self): return True
        def stat(self): raise FileNotFoundError(self.path)

    class Scan:
        def __init__(self, d): self.it = real(d)
        def __enter__(self): return [Gone(), *self.it]
        def __exit__(self, *a): self.it.close()
    monkeypatch.setattr(recovery.os, "scandir", Scan)
    assert await recovery.sweep_spool(r, str(tmp_path)) == 2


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


async def test_supervise_rate_limits_tracebacks(monkeypatch):
    lines = []

    class Log:
        def exception(self, ev, **kw): lines.append(kw)
        def error(self, ev, **kw): pass
    monkeypatch.setattr(recovery.log, "get", lambda *a: Log())
    runs = []

    async def flaky():
        runs.append(1)
        if len(runs) < 6:
            raise RuntimeError("crash")
        await asyncio.sleep(3600)
    t = asyncio.create_task(recovery.supervise("flaky", flaky, backoff_s=0.01))
    while len(runs) < 6:
        await asyncio.sleep(0.01)
    t.cancel()
    await asyncio.gather(t, return_exceptions=True)
    assert lines == [{"task": "flaky", "suppressed": 0}]  # 5 crashes, one traceback


async def test_read_errors_retried_without_cancelling_inflight(r, tmp_path, hi_loop, monkeypatch):
    from redis.exceptions import ConnectionError as RedisConnectionError
    from app.worker import loops as loop_mod
    lp, _ = hi_loop
    msg, mid = await one_page(r, tmp_path)
    await own(r, lp, mid)  # drained first, then in flight while the reads fail
    fails, cancelled = [], []
    real_connect = loop_mod.connect

    async def connect(*a, **k):
        c = await real_connect(*a, **k)
        real = c.xreadgroup

        async def flaky(*x, **y):
            if len(fails) < 2:
                fails.append(1)
                raise RedisConnectionError("blip")
            return await real(*x, **y)
        c.xreadgroup = flaky
        return c

    async def slow(ep, m, body):
        try:
            await asyncio.sleep(0.4)
        except asyncio.CancelledError:
            cancelled.append(1)
            raise
        return wc.Ok({"boxes": []})
    monkeypatch.setattr(loop_mod, "connect", connect)
    monkeypatch.setattr(loop_mod, "READ_RETRY_S", 0.05)
    monkeypatch.setattr(lp.client, "call", slow)
    t = asyncio.create_task(lp.run())
    try:
        for _ in range(40):
            if await r.hget(keys.page("j", 1), "state") == "LAYOUT_DONE":
                break
            await asyncio.sleep(0.05)
        assert not t.done()  # the loop survived both errors
    finally:
        t.cancel()
        await asyncio.gather(t, return_exceptions=True)
    assert len(fails) == 2 and not cancelled
    assert await r.hget(keys.page("j", 1), "state") == "LAYOUT_DONE"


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


async def test_pending_resumed_right_after_read_recovers(r, tmp_path, hi_loop, monkeypatch):
    """A page left pending in our PEL during an outage (its task's commit failed) restarts on the first good
    read after the outage, not after janitor_idle_s (no janitor runs here)."""
    from redis.exceptions import ConnectionError as RedisConnectionError
    from app.worker import loops as loop_mod
    lp, _ = hi_loop
    msg, mid = await one_page(r, tmp_path)  # pending on another consumer for now
    outage, fails = asyncio.Event(), []
    real_connect = loop_mod.connect

    async def connect(*a, **k):
        c = await real_connect(*a, **k)
        real = c.xreadgroup

        async def flaky(*x, **y):
            if not outage.is_set():
                fails.append(1)
                raise RedisConnectionError("restarting")
            return await real(*x, **y)
        c.xreadgroup = flaky
        return c
    monkeypatch.setattr(loop_mod, "connect", connect)
    monkeypatch.setattr(loop_mod, "READ_RETRY_S", 0.05)
    monkeypatch.setattr(loop_mod, "BLOCK_MS", 100)  # the first good read returns empty after BLOCK_MS
    t = asyncio.create_task(lp.run())
    try:
        while not fails:
            await asyncio.sleep(0.01)
        await own(r, lp, mid)  # in our PEL with no task: what a failed commit during the outage leaves
        outage.set()
        for _ in range(40):
            if await r.hget(keys.page("j", 1), "state") == "LAYOUT_DONE":
                break
            await asyncio.sleep(0.05)
    finally:
        t.cancel()
        await asyncio.gather(t, return_exceptions=True)
    assert await r.hget(keys.page("j", 1), "state") == "LAYOUT_DONE" and await pending(r) == 0


async def test_task_redis_error_resumed_without_read_error(r, tmp_path, hi_loop, monkeypatch):
    """The G4 rerun case: a loop whose blocked read never saw the restart, but whose page task's commit hit
    it. The entry is re-run after the next good read (~BLOCK_MS), not after janitor_idle_s."""
    from redis.exceptions import ConnectionError as RedisConnectionError
    from app.worker import loops as loop_mod
    lp, _ = hi_loop
    msg, mid = await one_page(r, tmp_path)
    await own(r, lp, mid)  # picked up by run()'s start-up drain
    real, commits = lp.scripts.commit, []

    async def once(*a, **k):
        commits.append(1)
        if len(commits) == 1:
            raise RedisConnectionError("restarting")
        return await real(*a, **k)
    monkeypatch.setattr(lp.scripts, "commit", once)
    monkeypatch.setattr(loop_mod, "BLOCK_MS", 100)
    t = asyncio.create_task(lp.run())
    try:
        for _ in range(40):
            if await r.hget(keys.page("j", 1), "state") == "LAYOUT_DONE":
                break
            await asyncio.sleep(0.05)
    finally:
        t.cancel()
        await asyncio.gather(t, return_exceptions=True)
    assert len(commits) == 2 and await r.hget(keys.page("j", 1), "state") == "LAYOUT_DONE"
    assert await pending(r) == 0
