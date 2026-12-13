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
from app.worker.client import Failed, ModelClient, Ok, RateLimited

BLOCK_MS = 2000  # < socket timeout, so a blocked read never looks dead (§12.3)
MAX_429_WAIT_S = 2.0


class ConsumerLoop:
    def __init__(self, name: str, ep: str, streams: list[str], limiter: GradientLimiter, priority: bool, *,
                 r, scripts: Scripts, redis_url: str = settings.redis_url, client: ModelClient | None = None):
        self.name, self.ep, self.streams, self.limiter, self.priority = name, ep, streams, limiter, priority
        self.r, self.scripts, self.redis_url = r, scripts, redis_url
        self.client = client or ModelClient(settings.mock_url, limiter.max)
        self.consumer = f"{settings.worker}-{name}"
        self.inflight: set[asyncio.Task] = set()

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
                    seq = await self.give_up(msg, stream, mid, out.reason)
            if seq >= 0:
                await self.cleanup_if_done(msg.job, path)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.get().exception("page_task_error_left_pending", stream=stream, msg_id=mid, raw=raw[:512])

    async def take(self):
        while wait_ms := await self.scripts.take(self.ep, priority=self.priority):
            await asyncio.sleep(wait_ms / 1000 + random.random() * 0.01)  # jitter: no thundering herd

    async def call(self, msg: PageMsg, body: bytes):
        attempt = msg.attempt
        while True:
            await self.take()
            await self.limiter.acquire()
            t0 = time.monotonic()
            out = None
            try:
                out = await self.client.call(self.ep, replace(msg, attempt=attempt), body)
            finally:  # RTT = model call only; 429s, fast errors and cancels free the slot without a sample
                if isinstance(out, Ok) or (isinstance(out, Failed) and out.reason == "timeout"):
                    self.limiter.release(time.monotonic() - t0, isinstance(out, Failed))
                else:
                    self.limiter.release(None)
            if isinstance(out, Ok):
                await self.scripts.on_ok(self.ep)
                return out
            if isinstance(out, RateLimited):  # §10.2: keep the slot, no retry budget spent
                await self.scripts.on_429(self.ep)
                await asyncio.sleep(min(out.retry_after_s, MAX_429_WAIT_S))
                continue
            # TASK 9 REPLACES: in-process retry; real policy moves the page to q:delay + breaker + deadlines
            attempt += 1
            log.get().warning("model_call_failed", reason=out.reason, attempt=attempt)
            if attempt >= settings.max_attempts:
                return out
            await asyncio.sleep(random.uniform(0, min(2.0, 0.2 * 2 ** attempt)))

    async def give_up(self, msg: PageMsg, stream: str, mid: str, reason: str) -> int:
        # layout → FAILED, VLM → low-confidence fallback on the stored layout (§11). TASK 9 wraps the retries.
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
