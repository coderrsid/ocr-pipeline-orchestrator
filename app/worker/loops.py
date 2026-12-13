"""Consumer loops (§9, §10): the XREADGROUP COUNT is the backpressure — never read more than free slots."""
import asyncio
import contextlib
import os
import random
from dataclasses import replace

from redis.exceptions import ResponseError

from app.core import keys, log
from app.core.messages import PageMsg
from app.core.redisx import connect
from app.core.scripts import Scripts
from app.core.settings import settings
from app.worker import pages
from app.worker.client import Failed, ModelClient, Ok, RateLimited

BLOCK_MS = 2000  # < socket timeout, so a blocked read never looks dead (§12.3)
MAX_429_WAIT_S = 2.0


class HiGate:
    """§9.2 at the last in-process gate: while a page-1 layout call is in flight in this worker, ordinary
    layout pages wait (bounded, so a stuck page 1 can't stall them) before taking a token."""

    def __init__(self, max_wait_s: float = 0.1):
        self.n, self.max_wait_s, self.idle = 0, max_wait_s, asyncio.Event()
        self.idle.set()

    def enter(self):
        self.n += 1
        self.idle.clear()

    def leave(self):
        self.n -= 1
        if not self.n:
            self.idle.set()

    async def wait(self):
        if not self.idle.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.idle.wait(), self.max_wait_s)


class ConsumerLoop:
    def __init__(self, name: str, ep: str, streams: list[str], slots: int, priority: bool, *,
                 r, scripts: Scripts, redis_url: str = settings.redis_url, client: ModelClient | None = None,
                 gate: HiGate | None = None):
        self.gate = gate
        self.name, self.ep, self.streams, self.slots, self.priority = name, ep, streams, slots, priority
        self.r, self.scripts, self.redis_url = r, scripts, redis_url
        self.client = client or ModelClient(settings.mock_url, slots)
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
                free = self.slots - len(self.inflight)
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
            await rr.aclose()
            await self.client.aclose()

    async def handle(self, stream: str, mid: str, raw: str):
        """One page task. Any exception becomes a page-level failure; the loop never sees it."""
        msg, gated = None, self.priority and self.gate is not None
        if gated:
            self.gate.enter()  # before any await, so ordinary tasks woken by the same enqueue see it
        try:
            msg = PageMsg.loads(raw)
            log.bind(job_id=msg.job, page=msg.page, stage=msg.stage, attempt=msg.attempt, worker=settings.worker)
            path = await self.r.hget(keys.job(msg.job), "path")
            body = pages.extract(path, msg.page)  # ~ms, inline (§6)
            try:
                out = await self.call(msg, body)
            finally:
                if gated:
                    gated = False
                    self.gate.leave()
            if isinstance(out, Ok):
                seq = await self.scripts.commit(msg, stream, mid, out.result)
            else:
                seq = await self.give_up(msg, stream, mid, out.reason)
            if seq >= 0:
                await self.cleanup_if_done(msg.job, path)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.get().exception("page_task_error", stream=stream, msg_id=mid)
            if msg is not None:
                try:
                    await self.give_up(msg, stream, mid, "exception")
                except Exception:  # Redis unreachable: the entry stays pending for recovery (Task 10)
                    log.get().exception("page_fail_commit_error", stream=stream, msg_id=mid)
        finally:
            if gated:
                self.gate.leave()

    async def take(self):
        if self.gate is not None and not self.priority:
            await self.gate.wait()
        while wait_ms := await self.scripts.take(self.ep, priority=self.priority):
            await asyncio.sleep(wait_ms / 1000 + random.random() * 0.01)  # jitter: no thundering herd

    async def call(self, msg: PageMsg, body: bytes):
        attempt = msg.attempt
        while True:
            await self.take()
            out = await self.client.call(self.ep, replace(msg, attempt=attempt), body)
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
        # TASK 9 REPLACES: layout → FAILED, VLM → low-confidence fallback on the layout result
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
