"""Consumer loops (§9, §10): the XREADGROUP COUNT is the backpressure — never read more than free slots."""
import asyncio
import os
import random
import time
from dataclasses import replace

from redis.exceptions import ResponseError

from app.core import keys, log
from app.core.messages import PageMsg
from app.core.redisx import connect
from app.core.scripts import Scripts
from app.core.settings import settings
from app.worker import pages
from app.worker.limiter import GradientLimiter
from app.worker.breaker import Breaker
from app.worker.client import Failed, ModelClient, Ok, Outcome, RateLimited

BLOCK_MS = 2000  # < socket timeout, so a blocked read never looks dead (§12.3)
TIMEOUT = Failed("timeout")


class BreakerOpen:
    pass


BREAKER_OPEN = BreakerOpen()


async def mover(scripts: Scripts):
    """One per worker process: due q:delay entries back onto their streams (§11). Atomic, so movers in
    several workers never double-move."""
    while True:
        try:
            while await scripts.move_due() == 100:  # a full batch: more may be due
                pass
        except asyncio.CancelledError:
            raise
        except Exception:  # a Redis blip must not stop retries for the whole worker
            log.get().exception("mover_error")
        await asyncio.sleep(settings.mover_interval_s)


class ConsumerLoop:
    def __init__(self, name: str, ep: str, streams: list[str], limiter: GradientLimiter, priority: bool, *,
                 r, scripts: Scripts, redis_url: str = settings.redis_url, client: ModelClient | None = None):
        self.name, self.ep, self.streams, self.limiter, self.priority = name, ep, streams, limiter, priority
        self.r, self.scripts, self.redis_url = r, scripts, redis_url
        self.client = client or ModelClient(settings.mock_url, limiter.max)
        self.consumer = f"{settings.worker}-{name}"
        self.inflight: set[asyncio.Task] = set()
        self.breaker = Breaker(settings.breaker_window, settings.breaker_fail_ratio, settings.breaker_open_s)

    async def run(self):
        rr = await connect(self.redis_url, pool_size=1)  # dedicated socket: a blocked read holds it for 2 s
        try:
            for s in self.streams:
                try:
                    await self.r.xgroup_create(s, keys.GROUP, id="0", mkstream=True)
                except ResponseError as e:
                    if "BUSYGROUP" not in str(e):
                        raise
            while True:
                free = self.limiter.limit - len(self.inflight)  # a shrunk limit just stops reads until tasks drain
                if free <= 0:
                    await asyncio.wait(self.inflight, return_when=asyncio.FIRST_COMPLETED)
                    continue
                res = await rr.xreadgroup(keys.GROUP, self.consumer, {s: ">" for s in self.streams},
                                          count=free, block=BLOCK_MS)
                for stream, entries in res or []:
                    for mid, f in entries:
                        t = asyncio.create_task(self.handle(stream, mid, f.get("m", "")))
                        self.inflight.add(t)
                        t.add_done_callback(self.inflight.discard)
        finally:
            for t in self.inflight:
                t.cancel()
            await asyncio.gather(*self.inflight, return_exceptions=True)  # let them unwind before sockets close
            await rr.aclose()
            await self.client.aclose()

    async def handle(self, stream: str, mid: str, raw: str):
        """One page task; it never raises into the loop. Only model outcomes and a deterministic
        extraction failure give a page up. Anything else (Redis blip, pool wait, commit error) leaves the
        entry PENDING for the janitor to reclaim and, after 5 reclaims, dead-letter (§12.3)."""
        try:
            msg = PageMsg.loads(raw)
            log.bind(job_id=msg.job, page=msg.page, stage=msg.stage, attempt=msg.attempt, worker=settings.worker)
            path = await self.r.hget(keys.job(msg.job), "path")
            try:
                body = pages.extract(path, msg.page)  # ~ms, inline (§6)
            except pages.Unreadable as e:
                log.get().warning("page_unreadable", reason=str(e))
                seq = await self.give_up(msg, stream, mid, f"unreadable: {e}")
            else:
                out = await self.call(msg, body)
                if isinstance(out, Ok):
                    seq = await self.scripts.commit(msg, stream, mid, out.result)
                else:
                    seq = await self.retry(msg, stream, mid, out)
            if seq >= 0:
                await self.cleanup_if_done(msg.job, path)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.get().exception("page_task_error_left_pending", stream=stream, msg_id=mid, raw=raw[:512])

    async def take(self):
        while wait_ms := await self.scripts.take(self.ep, priority=self.priority):
            await asyncio.sleep(wait_ms / 1000 + random.random() * 0.01)  # jitter: no thundering herd

    async def call(self, msg: PageMsg, body: bytes) -> Outcome | BreakerOpen:
        """One attempt. A 429 keeps the slot and waits min(Retry-After, 2 s) without spending the attempt
        (§10.2); after max_429_streak of them in a row the RateLimited goes back to be parked in q:delay."""
        if not self.breaker.allow():
            return BREAKER_OPEN
        await self.limiter.acquire()  # slot before token: a shrunk limit never leaves taken tokens unused
        out = rtt = None
        try:
            for n in range(1, settings.max_429_streak + 1):
                await self.take()
                t0 = time.monotonic()
                out = await self.client.call(self.ep, msg, body)
                if not isinstance(out, RateLimited):
                    rtt = time.monotonic() - t0
                    break
                await self.scripts.on_429(self.ep)
                if n < settings.max_429_streak:  # the last one is parked instead of waited on
                    await asyncio.sleep(min(out.retry_after_s, settings.max_429_wait_s))
        finally:  # RTT = model call only; 429s, fast errors and cancels free the slot without a sample
            if isinstance(out, Ok) or out == TIMEOUT:
                self.limiter.release(rtt, out == TIMEOUT)
            else:
                self.limiter.release(None)
        if isinstance(out, Ok):
            self.breaker.record(True)
            await self.scripts.on_ok(self.ep)
        elif isinstance(out, Failed):
            self.breaker.record(False)
        return out

    async def retry(self, msg: PageMsg, stream: str, mid: str, out: RateLimited | Failed | BreakerOpen) -> int:
        """Every wait goes through q:delay (§11). Returns the commit seq when the page gives up, else -1."""
        cfg = settings
        if isinstance(out, RateLimited):
            sec, us = await self.r.time()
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
        await self.scripts.delay(replace(msg, attempt=attempt), stream, mid, now + int(wait_s * 1000))
        return -1

    async def give_up(self, msg: PageMsg, stream: str, mid: str, reason: str) -> int:
        # layout → FAILED, VLM → low-confidence fallback on the stored layout result (§11)
        if msg.stage == "vlm":
            return await self.scripts.commit(msg, stream, mid, {}, fallback=True)
        return await self.scripts.commit(msg, stream, mid, {"reason": reason}, failed=True)

    async def cleanup_if_done(self, job: str, path: str | None):
        """Delete the spool once the job is terminal. Admission was already released by the commit script."""
        if path and (await self.r.hget(keys.job(job), "status") or "").startswith("COMPLETED"):
            pages.forget(path)
            try:
                os.remove(path)
            except FileNotFoundError:
                pass
