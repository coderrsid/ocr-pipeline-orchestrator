"""Consumer loops (§9, §10): the XREADGROUP COUNT is the backpressure — never read more than free slots."""
import asyncio
import os
import random
import time
from dataclasses import replace

from redis.exceptions import ConnectionError as RedisConnectionError, ResponseError, TimeoutError as RedisTimeoutError

from app.core import keys, log, metrics
from app.core.messages import PageMsg
from app.core.redisx import connect
from app.core.scripts import Scripts
from app.core.settings import settings
from app.worker import pages, recovery
from app.worker.limiter import ByteBudget, GradientLimiter
from app.worker.breaker import Breaker
from app.worker.client import Failed, ModelClient, Ok, Outcome, RateLimited

BLOCK_MS = 2000  # < socket timeout, so a blocked read never looks dead (§12.3)
TIMEOUT = Failed("timeout")


class BreakerOpen:
    pass


BREAKER_OPEN = BreakerOpen()
OVER_BUDGET = RateLimited(0.0)  # the slot budget ran out: park like a 429 streak, no attempt spent
MOVE_BATCH = 100
READ_RETRY_S = 1.0  # backoff after a failed XREADGROUP; in-flight pages keep running


async def mover(scripts: Scripts):
    """One per worker process: due q:delay entries back onto their streams (§11). Atomic, so movers in
    several workers never double-move."""
    last_err = 0.0
    while True:
        try:
            while await scripts.move_due(MOVE_BATCH) == MOVE_BATCH:  # a full batch: more may be due
                pass
        except asyncio.CancelledError:
            raise
        except Exception:  # a Redis blip must not stop retries for the whole worker
            if time.monotonic() - last_err >= 1:  # at most one log line per second during an outage
                last_err = time.monotonic()
                log.get().exception("mover_error")
        await asyncio.sleep(settings.mover_interval_s)


class ConsumerLoop:
    def __init__(self, name: str, ep: str, streams: list[str], limiter: GradientLimiter, priority: bool, *,
                 r, scripts: Scripts, redis_url: str = settings.redis_url, client: ModelClient | None = None,
                 budget: ByteBudget | None = None):
        # main.build shares one per worker
        self.budget = budget or ByteBudget(settings.worker_inflight_bytes, settings.max_slot_s)
        self.name, self.ep, self.streams, self.limiter, self.priority = name, ep, streams, limiter, priority
        self.r, self.scripts, self.redis_url = r, scripts, redis_url
        self.client = client or ModelClient(settings.mock_url, limiter.max)
        self.consumer = f"{settings.worker}-{name}"
        self.inflight: set[asyncio.Task] = set()
        self.inflight_ids: set[tuple[str, str]] = set()  # (stream, id): never two tasks for one message
        self.redrain = False  # set on a Redis error (read or page task); run() re-drains its PEL after a good read
        self.drained = asyncio.Event()  # set once run() has drained its own PEL; the janitor waits for it
        self.breaker = Breaker(settings.breaker_window, settings.breaker_fail_ratio, settings.breaker_open_s)
        metrics.track(self)

    async def run(self):
        rr = await connect(self.redis_url, pool_size=1)  # dedicated socket: a blocked read holds it for 2 s
        self.drained.clear()
        last_err = 0.0
        try:
            for s in self.streams:
                try:
                    await self.r.xgroup_create(s, keys.GROUP, id="0", mkstream=True)
                except ResponseError as e:
                    if "BUSYGROUP" not in str(e):
                        raise
            await recovery.drain_own_pending(self)  # resume what this consumer held before a crash (§12.3)
            while True:
                free = await self.free_slots()
                try:
                    res = await rr.xreadgroup(keys.GROUP, self.consumer, {s: ">" for s in self.streams},
                                              count=free, block=BLOCK_MS)
                except (RedisConnectionError, RedisTimeoutError, OSError):
                    # a blip must not crash the loop: that would cancel live calls and inflate delivery counts
                    if time.monotonic() - last_err >= 10:
                        last_err = time.monotonic()
                        log.get().exception("read_error", loop=self.name)
                    self.redrain = True
                    await asyncio.sleep(READ_RETRY_S)
                    continue
                read_at = time.monotonic()
                for stream, entries in res or []:
                    for mid, f in entries:
                        self.spawn(stream, mid, f.get("m", ""), read_at)
                if self.redrain:  # Redis is back: resume pages whose tasks failed in the outage (or whose
                    # XREADGROUP reply was lost) now, not after janitor_idle_s. inflight_ids skips live ones.
                    self.redrain = False  # cleared first: a task failing during the drain sets it again
                    try:
                        await recovery.drain_own_pending(self)
                    except (RedisConnectionError, RedisTimeoutError, OSError):
                        self.redrain = True  # still flapping: try again after the next good read
                        await asyncio.sleep(READ_RETRY_S)
        finally:
            for t in self.inflight:  # their entries stay in our PEL: the restarted run drains them
                t.cancel()
            await asyncio.gather(*self.inflight, return_exceptions=True)  # let them unwind before sockets close
            await rr.aclose()
            if asyncio.current_task().cancelling():  # shutdown; a crash keeps the client for the restart
                await self.client.aclose()

    async def free_slots(self) -> int:
        """Slots free for new page tasks; waits while there are none. A shrunk limit just stops reads."""
        while (free := self.limiter.limit - len(self.inflight)) <= 0:
            await asyncio.wait(self.inflight, return_when=asyncio.FIRST_COMPLETED)
        return free

    def spawn(self, stream: str, mid: str, raw: str, read_at: float) -> bool:
        """Start a page task, unless one is already running for this message (an own-PEL reclaim)."""
        key = (stream, mid)
        if key in self.inflight_ids:
            return False
        t = asyncio.create_task(self.handle(stream, mid, raw, read_at))
        self.inflight.add(t)
        self.inflight_ids.add(key)
        t.add_done_callback(lambda t: (self.inflight.discard(t), self.inflight_ids.discard(key)))
        return True

    async def handle(self, stream: str, mid: str, raw: str, read_at: float | None = None):
        """One page task; it never raises into the loop. Only model outcomes and a deterministic
        extraction failure give a page up. Anything else (Redis blip, pool wait, commit error) leaves the
        entry PENDING for the janitor to reclaim and, after 5 reclaims, dead-letter (§12.3)."""
        deadline = (read_at or time.monotonic()) + settings.max_slot_s
        try:
            msg = PageMsg.loads(raw)
            log.bind(trace_id=msg.trace, job_id=msg.job, page=msg.page, stage=msg.stage, attempt=msg.attempt,
                     worker=settings.worker)
            lag = metrics.lag_s(mid)
            metrics.WORKER_LAG.observe(lag)
            # hi lane (page 1, spec Q1): where the first-page time goes, one log line per job
            timing = {"read_lag_ms": round(lag * 1000, 1)} if self.priority else None
            path = await self.r.hget(keys.job(msg.job), "path")
            try:
                t0 = time.monotonic()
                # ~ms, inline (§6); page 1 skips the bulk queue at this gate too (§9.2)
                body = await self.budget.take(lambda: pages.extract(path, msg.page), self.priority)
                if timing is not None:
                    timing["extract_ms"] = round((time.monotonic() - t0) * 1000, 1)
            except pages.Unreadable as e:
                log.get().warning("page_unreadable", reason=str(e))
                seq = await self.give_up(msg, stream, mid, f"unreadable: {e}")
            else:
                try:
                    out = await self.call(msg, body, deadline, timing)
                    if self.priority and isinstance(out, Failed) and out != TIMEOUT:
                        # page 1 carries the first-page latency (spec Q1): a fast failure gets one immediate
                        # retry in its slot (a new attempt, no wait) instead of backoff + a q:delay round trip
                        msg = replace(msg, attempt=msg.attempt + 1)
                        log.bind(attempt=msg.attempt)
                        if timing is not None:
                            timing["retried_in_slot"] = True  # the timings below are the second attempt's
                        out = await self.call(msg, body, deadline, timing)
                finally:
                    self.budget.release(len(body))
                    body = None
                if isinstance(out, Ok):
                    t0 = time.monotonic()
                    seq = await self.scripts.commit(msg, stream, mid, out.result)
                    if timing is not None:
                        timing["commit_ms"] = round((time.monotonic() - t0) * 1000, 1)
                        log.get().info("hi_lane_timing", committed_at=round(time.time(), 4), **timing)
                    if seq >= 0:
                        lat = metrics.lag_s(mid)
                        metrics.PAGE_LATENCY.labels(msg.stage).observe(lat)
                        log.get().info("page_done", latency_s=round(lat, 4))
                else:
                    seq = await self.retry(msg, stream, mid, out)
            if seq >= 0:
                await self.cleanup_if_done(msg.job, path)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if isinstance(e, (RedisConnectionError, RedisTimeoutError)):
                self.redrain = True  # resumed by run() after its next good read, not after janitor_idle_s
            log.get().exception("page_task_error_left_pending", stream=stream, msg_id=mid, raw=raw[:512])

    async def take(self, deadline: float, call_s: float) -> bool:
        """Wait for a bucket token; False if the wait would leave no room for the call in the slot budget."""
        while wait_ms := await self.scripts.take(self.ep, priority=self.priority):
            wait = wait_ms / 1000 + random.random() * 0.01  # jitter: no thundering herd
            if time.monotonic() + wait + call_s > deadline:
                return False
            await asyncio.sleep(wait)
        return True

    async def call(self, msg: PageMsg, body: bytes, deadline: float,
                   timing: dict | None = None) -> Outcome | BreakerOpen:
        """One attempt, held in its slot for at most `max_slot_s` from the read, so a live entry never looks
        idle to the janitor (§12.3). A 429 keeps the slot and waits min(Retry-After, 2 s) without spending
        the attempt (§10.2); a streak of max_429_streak, or an exhausted budget, returns RateLimited to be
        parked in q:delay. A failed half-open probe returns BREAKER_OPEN: deferred, no attempt spent."""
        probe = self.breaker.state == "half_open"
        if not self.breaker.allow():
            return BREAKER_OPEN
        call_s = getattr(settings, f"{self.ep}_timeout_s")
        left = deadline - time.monotonic() - call_s
        if left <= 0:
            return OVER_BUDGET
        t0 = time.monotonic()
        try:
            async with asyncio.timeout(left):
                await self.limiter.acquire()  # slot before token: a shrunk limit never strands taken tokens
        except TimeoutError:
            return OVER_BUDGET
        t1 = time.monotonic()
        out = rtt = None
        try:
            for n in range(1, settings.max_429_streak + 1):
                if not await self.take(deadline, call_s):
                    out = OVER_BUDGET
                    break
                t2 = time.monotonic()
                out = await self.client.call(self.ep, msg, body)
                if not isinstance(out, RateLimited):
                    rtt = time.monotonic() - t2
                    if timing is not None:
                        timing.update(slot_ms=round((t1 - t0) * 1000, 1), token_ms=round((t2 - t1) * 1000, 1),
                                      call_ms=round(rtt * 1000, 1), calls_429=n - 1)
                    break
                metrics.RATELIMIT_429.labels(self.ep).inc()
                await self.scripts.on_429(self.ep)
                wait = min(out.retry_after_s, settings.max_429_wait_s)
                if n == settings.max_429_streak or time.monotonic() + wait + call_s > deadline:
                    break  # park instead of waiting
                await asyncio.sleep(wait)
        finally:  # RTT = model call only; 429s, fast errors and cancels free the slot without a sample
            if out == TIMEOUT:
                self.limiter.release(rtt, True)
            elif isinstance(out, Ok) and msg.attempt == 0:
                self.limiter.release(rtt)
            else:  # a retry may join a computation an earlier attempt started: its RTT says nothing about load
                self.limiter.release(None)
        if isinstance(out, Ok):
            self.breaker.record(True, probe)
            await self.scripts.on_ok(self.ep)
        elif isinstance(out, Failed):
            self.breaker.record(False, probe)
            if probe:
                return BREAKER_OPEN
        return out

    async def retry(self, msg: PageMsg, stream: str, mid: str, out: RateLimited | Failed | BreakerOpen) -> int:
        """Every wait goes through q:delay (§11). Returns the commit seq when the page gives up, else -1."""
        cfg = settings
        if isinstance(out, RateLimited):
            sec, us = await self.r.time()
            metrics.RETRIES.labels(self.ep, "429_park").inc()
            await self.scripts.delay(msg, stream, mid, sec * 1000 + us // 1000 + int(cfg.defer_s * 1000))
            return -1
        async with self.r.pipeline(transaction=False) as p:
            p.time()
            p.hmget(keys.page(msg.job, msg.page), f"attempts_{msg.stage}", f"first_attempt_ms_{msg.stage}")
            (sec, us), (stored, first) = await p.execute()
        now = sec * 1000 + us // 1000
        if out is BREAKER_OPEN:
            attempt, wait_s = msg.attempt, cfg.defer_s  # deferral spends no attempt
            if msg.stage == "vlm":
                msg = replace(msg, first_deferred_ms=msg.first_deferred_ms or now)
                if now - msg.first_deferred_ms >= cfg.breaker_deadline_s * 1000:
                    log.get().warning("breaker_deadline_fallback")
                    return await self.give_up(msg, stream, mid, "breaker_deadline")
        else:
            attempt = max(msg.attempt, int(stored or 0)) + 1
            wait_s = random.uniform(0, min(cfg.retry_backoff_cap_s, cfg.retry_backoff_base_s * 2 ** attempt))
            log.get().warning("model_call_failed", reason=out.reason, attempt=attempt)
            if msg.stage == "vlm" and attempt >= cfg.max_attempts:
                return await self.give_up(msg, stream, mid, out.reason)
        if msg.stage == "layout" and now - int(first or now) >= cfg.layout_deadline_s * 1000:
            return await self.give_up(msg, stream, mid, "layout_deadline")
        metrics.RETRIES.labels(self.ep, "breaker_open" if out is BREAKER_OPEN else out.reason).inc()
        await self.scripts.delay(replace(msg, attempt=attempt), stream, mid, now + int(wait_s * 1000))
        return -1

    async def give_up(self, msg: PageMsg, stream: str, mid: str, reason: str, dead: bool = False) -> int:
        # layout → FAILED, VLM → low-confidence fallback on the stored layout result (§11)
        d = reason if dead else ""  # also record it in q:dead, atomically with the commit
        if msg.stage == "vlm":
            seq = await self.scripts.commit(msg, stream, mid, {}, fallback=True, dead=d)
            if seq >= 0:
                metrics.FALLBACK.inc()
            return seq
        return await self.scripts.commit(msg, stream, mid, {"reason": reason}, failed=True, dead=d)

    async def cleanup_if_done(self, job: str, path: str | None):
        """Delete the spool once the job is terminal. Admission was already released by the commit script."""
        if path and (await self.r.hget(keys.job(job), "status") or "").startswith("COMPLETED"):
            pages.forget(path)
            try:
                os.remove(path)
            except FileNotFoundError:
                pass
