"""Retries via q:delay, circuit breaker, low-confidence fallback (§10.2, §11). Integration tests use the
compose mock (MOCK_FAST=1) and its /chaos modes; deadlines/backoff are shrunk through settings."""
import asyncio
import json
import time
from dataclasses import replace

import httpx
import pytest
import pytest_asyncio

from app.core import keys
from app.core.messages import PageMsg
from app.core.scripts import Scripts
from app.core.settings import settings
from app.worker import client as wc, loops, main as wmain
from app.worker.breaker import Breaker
from test_commit import deliver, make_job
from test_ingest import pdf_bytes
from test_worker_flow import DB1, hi_loop, one_page, sse_post, stack  # noqa: F401  (fixtures)


@pytest_asyncio.fixture(autouse=True)
async def mock():
    async with httpx.AsyncClient(base_url=settings.mock_url) as c:
        await c.post("/reset")
        yield c
        await c.post("/reset")


def cfg(monkeypatch, **kw):
    monkeypatch.setattr(loops, "settings", replace(loops.settings, **kw))


async def chaos(mock, ep, mode, seconds):
    r = await mock.post("/chaos", params={"ep": ep, "mode": mode, "seconds": seconds})
    assert r.status_code == 200, r.text


def by(evs, name):
    return [(t, e) for t, e in evs if e["event"] == name]


# ---- breaker (unit, fake clock) ----

class Clock:
    t = 0.0

    def __call__(self):
        return self.t


def test_breaker_opens_at_threshold():
    b = Breaker(window=20, threshold=0.5, open_s=5, clock=Clock())
    for i in range(20):
        b.record(i % 2 == 0)  # 10 of 20 failed = 50%
    assert b.state == "open" and not b.allow()


def test_breaker_stays_closed_below_threshold_and_partial_window():
    b = Breaker(window=20, threshold=0.5, open_s=5, clock=Clock())
    for _ in range(19):
        b.record(False)  # 19 of 19 failed, but the window is not full yet
    assert b.state == "closed"
    b = Breaker(window=20, threshold=0.5, open_s=5, clock=Clock())
    for i in range(20):
        b.record(i < 11)  # 9 of 20 failed
    assert b.state == "closed" and b.allow()


def test_breaker_half_open_single_probe():
    c = Clock()
    b = Breaker(window=20, threshold=0.5, open_s=5, clock=c)
    for _ in range(20):
        b.record(False)
    c.t = 4.9
    assert b.state == "open" and not b.allow()
    c.t = 5.0
    assert b.state == "half_open"
    assert b.allow() and not b.allow() and not b.allow()  # exactly one probe
    b.record(True)  # a straggler from before the trip: ignored
    assert b.state == "half_open"
    b.record(False, probe=True)  # probe failed: open again for another 5 s
    assert b.state == "open" and not b.allow()
    b.record(True, probe=True)  # a late second probe report while open: ignored
    assert b.state == "open"
    c.t = 10.0
    assert b.allow() and not b.allow()
    b.record(True, probe=True)  # probe succeeded: closed with a fresh window
    assert b.state == "closed" and all(b.allow() for _ in range(5))
    for _ in range(19):
        b.record(False)
    assert b.state == "closed"


def test_breaker_lost_probe_is_replaced():
    """A probe that never reports (cancelled, or bounced off 429s) must not wedge half-open forever."""
    c = Clock()
    b = Breaker(window=20, threshold=0.5, open_s=5, clock=c)
    for _ in range(20):
        b.record(False)
    c.t = 5.0
    assert b.allow() and not b.allow()
    c.t = 10.1
    assert b.allow()


# ---- Lua: delay + move_due ----

async def test_delay_moves_message_out_of_stream_and_back(r):
    s = Scripts(r)
    await make_job(r, "j", 1)
    msg = PageMsg("j", 1, 1, "vlm", 2, "tr")
    mid = await deliver(r, keys.Q_VLM, msg)
    sec, us = await r.time()
    now = sec * 1000 + us // 1000
    await s.delay(msg, keys.Q_VLM, mid, now + 300)
    assert (await r.xpending(keys.Q_VLM, keys.GROUP))["pending"] == 0 and await r.xlen(keys.Q_VLM) == 0
    assert await r.zcard(keys.Q_DELAY) == 1
    assert await r.hget(keys.page("j", 1), "attempts_vlm") == "2"
    first = int(await r.hget(keys.page("j", 1), "first_attempt_ms_vlm"))
    assert abs(first - now) < 1000
    assert await s.move_due() == 0  # not due yet
    await asyncio.sleep(0.35)
    assert await s.move_due() == 1 and await r.zcard(keys.Q_DELAY) == 0
    [(_, f)] = await r.xrange(keys.Q_VLM)
    assert PageMsg.loads(f["m"]) == msg
    # a second delay keeps the first-attempt time (HSETNX), updates the attempt
    got = await r.xreadgroup(keys.GROUP, "t", {keys.Q_VLM: ">"}, count=1)
    await s.delay(replace(msg, attempt=3), keys.Q_VLM, got[0][1][0][0], 0)
    assert int(await r.hget(keys.page("j", 1), "first_attempt_ms_vlm")) == first
    assert await r.hget(keys.page("j", 1), "attempts_vlm") == "3"


async def test_delay_of_already_acked_entry_is_noop(r):
    """Two holders of one entry (janitor race): only the one whose XACKDEL removed it may park it."""
    s = Scripts(r)
    await make_job(r, "j", 1)
    msg = PageMsg("j", 1, 1, "vlm", 0, "tr")
    mid = await deliver(r, keys.Q_VLM, msg)
    await s.delay(msg, keys.Q_VLM, mid, 0)
    await s.delay(replace(msg, attempt=1), keys.Q_VLM, mid, 0)  # the late holder's copy differs
    assert await r.zcard(keys.Q_DELAY) == 1 and await r.hget(keys.page("j", 1), "attempts_vlm") == "0"
    assert await s.move_due() == 1 and await s.move_due() == 0 and await r.xlen(keys.Q_VLM) == 1


async def test_move_due_respects_limit(r):
    s = Scripts(r)
    await make_job(r, "j", 5)
    for n in range(1, 6):
        m = PageMsg("j", n, 5, "vlm", 0, "")
        await s.delay(m, keys.Q_VLM, await deliver(r, keys.Q_VLM, m), 0)
    assert await s.move_due(limit=2) == 2 and await r.zcard(keys.Q_DELAY) == 3
    assert await s.move_due() == 3 and await r.xlen(keys.Q_VLM) == 5


async def test_move_due_dead_letters_bad_members(r):
    """A member that can't be decoded or re-added must not block the batch or vanish."""
    s = Scripts(r)
    await r.set("not-a-stream", "x")  # XADD to it fails WRONGTYPE
    good = json.dumps({"stream": keys.Q_VLM, "msg": PageMsg("j", 1, 1, "vlm", 0, "").dumps()})
    bad = ['{"oops"', json.dumps({"stream": "not-a-stream", "msg": "{}"}), json.dumps([1])]
    await r.zadd(keys.Q_DELAY, {m: 0 for m in [*bad, good]})
    assert await s.move_due() == 4 and await r.zcard(keys.Q_DELAY) == 0
    assert await r.xlen(keys.Q_VLM) == 1
    dead = await r.xrange(keys.Q_DEAD)
    assert sorted(f["msg"] for _, f in dead) == sorted(['{"oops"', "{}", "[1]"])
    assert all(f["reason"] == "bad delay member" and f["msg_id"] == "" for _, f in dead)


# ---- 429 handling (loop unit) ----

async def test_429_streak_moves_to_delay_without_attempt(r, tmp_path, hi_loop, monkeypatch):
    lp, _ = hi_loop
    cfg(monkeypatch, max_429_wait_s=0.01)
    msg, mid = await one_page(r, tmp_path)
    n = 0

    async def limited(ep, m, body):
        nonlocal n
        n += 1
        return wc.RateLimited(5.0)
    monkeypatch.setattr(lp.client, "call", limited)
    await lp.handle(keys.Q_LAYOUT_HI, mid, msg.dumps())
    assert n == 5  # max_429_streak
    assert (await r.xpending(keys.Q_LAYOUT_HI, keys.GROUP))["pending"] == 0
    [member] = await r.zrange(keys.Q_DELAY, 0, -1)
    m = json.loads(member)
    assert m["stream"] == keys.Q_LAYOUT_HI and PageMsg.loads(m["msg"]).attempt == 0
    assert lp.breaker.state == "closed" and len(lp.breaker.results) == 0  # 429s are not failures
    assert lp.limiter.inflight == 0  # slot freed


async def test_breaker_open_defers_without_call(r, tmp_path, hi_loop, monkeypatch):
    lp, _ = hi_loop
    msg, mid = await one_page(r, tmp_path)
    for _ in range(20):
        lp.breaker.record(False)

    async def never(*a):
        raise AssertionError("called while open")
    monkeypatch.setattr(lp.client, "call", never)
    await lp.handle(keys.Q_LAYOUT_HI, mid, msg.dumps())
    [member] = await r.zrange(keys.Q_DELAY, 0, -1)
    assert PageMsg.loads(json.loads(member)["msg"]).attempt == 0
    assert await r.hget(keys.page("j", 1), "state") == "PENDING"


# ---- integration against the compose mock ----

async def test_5xx_retried_then_succeeds(stack, r, monkeypatch):
    vl = stack.loops[2]
    real = vl.client.call
    seen = []

    async def flaky(ep, msg, body):
        seen.append(msg.attempt)
        return wc.Failed("5xx") if msg.attempt == 0 else await real(ep, msg, body)
    monkeypatch.setattr(vl.client, "call", flaky)
    evs = await sse_post(stack, pdf_bytes(2))
    fin = [e for _, e in by(evs, "page.final")]
    assert len(fin) == 2 and all(not e["fallback"] and e["confidence"] == "high" for e in fin)
    assert sorted(seen) == [0, 0, 1, 1]
    jid = evs[0][1]["job_id"]
    assert await r.hget(keys.job(jid), "status") == "COMPLETED"
    assert await r.hget(keys.page(jid, 1), "attempts_vlm") == "1"


async def test_vlm_exhausted_falls_back_low(stack, r, mock):
    await chaos(mock, "vlm", "vlm_down", 60)
    evs = await sse_post(stack, pdf_bytes(2))
    fin = [e for _, e in by(evs, "page.final")]
    lay = {e["page"]: e["result"] for _, e in by(evs, "page.layout")}
    assert len(fin) == 2 and all(e["fallback"] and e["confidence"] == "low" for e in fin)
    assert all(e["result"] == lay[e["page"]] for e in fin)  # the stored layout result is the output
    assert evs[-1][1]["event"] == "job.completed" and evs[-1][1]["pages_low_conf"] == 2
    jid = evs[0][1]["job_id"]
    assert await r.hget(keys.job(jid), "status") == "COMPLETED_DEGRADED"
    assert await r.hget(keys.page(jid, 1), "attempts_vlm") == "2"  # attempts 0,1,2 → third failure falls back


async def test_429_spends_no_attempts(stack, r, mock):
    await chaos(mock, "vlm", "429_storm", 3)
    t0 = time.monotonic()
    evs = await sse_post(stack, pdf_bytes(1))
    assert time.monotonic() - t0 > 2.5  # it really waited the storm out
    [(_, fin)] = by(evs, "page.final")
    assert not fin["fallback"] and fin["confidence"] == "high"
    jid = evs[0][1]["job_id"]
    assert await r.hget(keys.page(jid, 1), "attempts_vlm") in (None, "0")
    assert (await mock.get("/stats")).json()["served429"].get("vlm", 0) >= 2


async def test_breaker_open_defers_then_deadline_fallback(stack, r, mock, monkeypatch):
    cfg(monkeypatch, breaker_deadline_s=3.0)  # 30 s in production
    await chaos(mock, "vlm", "vlm_down", 40)
    br = stack.loops[2].breaker
    br.open_s = 1.0  # < deadline: half-open probes really fire and fail during the wait
    for _ in range(20):
        br.record(False)
    evs = await sse_post(stack, pdf_bytes(1))
    [(t_lay, _)] = by(evs, "page.layout")
    [(t_fin, fin)] = by(evs, "page.final")
    assert fin["fallback"] and fin["confidence"] == "low"
    assert 3.0 <= t_fin - t_lay < 4.5, t_fin - t_lay  # at the deadline, not before
    jid = evs[0][1]["job_id"]
    assert await r.hget(keys.page(jid, 1), "attempts_vlm") in (None, "0")  # deferrals and probes spend none
    assert (await mock.get("/stats")).json()["calls_total"] >= 2  # the layout call + at least one VLM probe


async def test_waiting_messages_not_pending(stack, r, monkeypatch):
    cfg(monkeypatch, retry_backoff_base_s=2.0)
    monkeypatch.setattr(loops.random, "uniform", lambda a, b: b)  # full backoff: min(2, 2·2^1) = 2 s
    vl = stack.loops[2]
    real = vl.client.call

    async def flaky(ep, msg, body):
        return wc.Failed("timeout") if msg.attempt == 0 else await real(ep, msg, body)
    monkeypatch.setattr(vl.client, "call", flaky)
    task = asyncio.create_task(sse_post(stack, pdf_bytes(3)))
    deadline = time.monotonic() + 5
    while await r.zcard(keys.Q_DELAY) < 3:
        assert time.monotonic() < deadline
        await asyncio.sleep(0.05)
    await asyncio.sleep(0.5)
    assert (await r.xpending(keys.Q_VLM, keys.GROUP))["pending"] == 0
    assert await r.zcard(keys.Q_DELAY) == 3 and vl.limiter.inflight == 0 and not vl.inflight
    evs = await task
    assert len(by(evs, "page.final")) == 3


@pytest.mark.parametrize("mode", ["bad_body", "reset"])
async def test_malformed_200_and_conn_reset_are_failures(stack, r, mock, monkeypatch, mode):
    vl = stack.loops[2]
    reasons = []
    real = vl.client.call

    async def spy(ep, msg, body):
        out = await real(ep, msg, body)
        reasons.append(out)
        return out
    monkeypatch.setattr(vl.client, "call", spy)
    await chaos(mock, "vlm", mode, 60)
    evs = await sse_post(stack, pdf_bytes(1))
    want = wc.Failed("bad_body" if mode == "bad_body" else "conn")
    assert reasons == [want] * 3  # every attempt was a counted failure and was retried
    [(_, fin)] = by(evs, "page.final")
    assert fin["fallback"]
    run_tasks = [t for t in asyncio.all_tasks() if t.get_coro().__qualname__ == "ConsumerLoop.run"]
    assert len(run_tasks) == 3 and not any(t.done() for t in run_tasks)  # loops survived
    await mock.post("/reset")
    for ep in ("layout", "vlm"):  # /reset restored the real failure rates
        await mock.post("/failrate", params={"ep": ep, "p": 0})
    evs = await sse_post(stack, pdf_bytes(1))  # and still work
    assert not by(evs, "page.final")[0][1]["fallback"]


async def test_layout_deadline_marks_failed(stack, r, mock, monkeypatch):
    cfg(monkeypatch, layout_deadline_s=1.5)  # 60 s in production
    await chaos(mock, "layout", "down", 60)
    evs = await sse_post(stack, pdf_bytes(2))
    failed = by(evs, "page.failed")
    assert sorted(e["page"] for _, e in failed) == [1, 2]
    assert all(t >= 1.5 for t, _ in failed)  # retried until the deadline, not given up early
    done = evs[-1][1]
    assert done["event"] == "job.completed" and done["pages_failed"] == 2
    jid = evs[0][1]["job_id"]
    assert await r.hget(keys.job(jid), "status") == "COMPLETED_DEGRADED"
    assert int(await r.hget(keys.page(jid, 1), "attempts_layout")) >= 2


async def test_slot_budget_bounds_pending_time(r, tmp_path, monkeypatch):
    """Floored VLM bucket (1 rps, empty) with 8 slot holders: without a budget the last holder waits ~8 s
    pending. Every entry must be acked or parked within max_slot_s of its read (§12.3)."""
    budget = 2.0
    cfg(monkeypatch, max_slot_s=budget, vlm_timeout_s=0.3)
    loops_, wr = await wmain.build(DB1)
    vl = loops_[2]
    s = vl.scripts
    monkeypatch.setattr(s, "on_ok", lambda ep: asyncio.sleep(0))  # keep the bucket floored

    async def ok(ep, msg, body):
        return wc.Ok({"text": "x"})
    monkeypatch.setattr(vl.client, "call", ok)
    n = 8
    await make_job(r, "j", n)
    (tmp_path / "j.bin").write_bytes(pdf_bytes(n))
    await r.hset(keys.job("j"), "path", str(tmp_path / "j.bin"))
    for i in range(1, n + 1):
        await r.hset(keys.page("j", i), mapping={"state": "LAYOUT_DONE", "layout": "{}"})
    sec, us = await r.time()
    now = sec + us / 1e6
    await r.hset("rl:vlm", mapping={"tokens": 0, "ts": now, "rate": 1, "dec_ts": now, "inc_ts": now})
    for i in range(1, n + 1):
        await r.xadd(keys.Q_VLM, {"m": PageMsg("j", i, n, "vlm", 0, "").dumps()})
    task = asyncio.create_task(vl.run())  # no mover: parked entries stay in q:delay
    worst = 0
    t_end = time.monotonic() + budget + 2
    try:
        while time.monotonic() < t_end:
            for e in await r.xpending_range(keys.Q_VLM, keys.GROUP, min="-", max="+", count=100):
                worst = max(worst, e["time_since_delivered"])
            await asyncio.sleep(0.05)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await wr.aclose()
    assert worst <= (budget + 0.3) * 1000, worst
    assert (await r.xpending(keys.Q_VLM, keys.GROUP))["pending"] == 0
    finals = int(await r.hget(keys.job("j"), "pages_final"))
    parked = [PageMsg.loads(json.loads(m)["msg"]) for m in await r.zrange(keys.Q_DELAY, 0, -1)]
    assert finals >= 1 and len(parked) >= 1 and finals + len(parked) == n
    assert all(m.attempt == 0 for m in parked)  # parking spends no attempt


async def test_failrate_hook_is_reset_by_reset():
    """In-process (ASGI) check of the mock's test hook: real rates stay the default, /reset restores them."""
    from app.mock import main as mm
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=mm.app), base_url="http://m") as c:
        assert (mm.CFG["layout"]["fail"], mm.CFG["vlm"]["fail"]) == (0.02, 0.05)
        assert (await c.post("/failrate", params={"ep": "vlm", "p": 0})).status_code == 200
        assert mm.CFG["vlm"]["fail"] == 0
        assert (await c.post("/failrate", params={"ep": "vlm", "p": 2})).status_code == 422
        await c.post("/reset")
        assert (mm.CFG["layout"]["fail"], mm.CFG["vlm"]["fail"]) == (0.02, 0.05)
