"""Adaptive in-flight limit (§10.3): Vegas/Netflix-style latency gradient. Single event loop, no await in a
read-modify-write (§10.5). Shrinks without a Semaphore: a counter + Condition, so the limit can drop below inflight."""
import asyncio
import math
import time
from collections import deque


class GradientLimiter:
    def __init__(self, min_limit: int, max_limit: int, initial: int, tolerance: float,
                 window_s: float = 10, *, clock=time.monotonic):
        self.min, self.max, self.tolerance, self.window_s, self.clock = min_limit, max_limit, tolerance, window_s, clock
        self._limit = float(initial)
        self._inflight = 0
        self._smooth: float | None = None
        self._samples: deque[tuple[float, float]] = deque()  # (t, rtt) within window_s
        self._cond = asyncio.Condition()
        self._wakers: set[asyncio.Task] = set()

    @property
    def limit(self) -> int:
        return int(self._limit)

    @property
    def inflight(self) -> int:
        return self._inflight

    async def acquire(self):
        async with self._cond:
            await self._cond.wait_for(lambda: self._inflight < self.limit)
            self._inflight += 1

    def release(self, rtt_s: float | None, dropped: bool = False):
        """rtt_s None = free the slot without a latency sample (e.g. a 429)."""
        self._inflight -= 1
        if dropped:
            self._limit = max(self.min, self._limit * 0.9)
        elif rtt_s is not None:
            now = self.clock()
            self._samples.append((now, rtt_s))
            while self._samples[0][0] < now - self.window_s:
                self._samples.popleft()
            self._smooth = rtt_s if self._smooth is None else 0.8 * self._smooth + 0.2 * rtt_s
            # windowed 10th percentile, not the min: a retry that joins a computation the model already finished
            # (the earlier attempt timed out) returns in ms, and one such sample as "no-load RTT" would hold the
            # limit at its floor for a whole window (seen after the chaos latency spike, spec Q2)
            rtts = sorted(r for _, r in self._samples)
            noload = rtts[len(rtts) // 10]
            g = max(0.5, min(1.0, self.tolerance * noload / self._smooth))
            self._limit = max(self.min, min(self.max, self._limit * g + math.sqrt(self._limit)))
        if self._inflight >= self.limit:
            return  # no waiter could proceed yet: don't wake anyone
        try:
            t = asyncio.get_running_loop().create_task(self._wake())
        except RuntimeError:  # no loop (sync unit tests): nobody can be waiting
            return
        self._wakers.add(t)  # keep a reference so the wake task can't be garbage-collected mid-flight
        t.add_done_callback(self._wakers.discard)

    async def _wake(self):
        async with self._cond:
            self._cond.notify_all()


class ByteBudget:
    """Bytes of extracted page bodies one worker holds at once (§17), shared by its loops. A body's size is known
    only after extraction, so a page is let in while used < limit and charged with no await in between: the
    total stays under 2 x limit. A page bigger than the whole limit is held alone: it waits for an empty
    budget (new pages wait behind it, so it can't starve) and is extracted again.
    Priority (page 1, §9.2) skips the bulk queue: it is admitted whenever its body fits under the hard cap of
    2 x limit, and may pass a waiting oversized page for `grace_s` (the slot budget). After that, new priority
    takes queue behind it too, so steady page-1 traffic can't keep the budget from ever draining."""

    def __init__(self, limit: int, grace_s: float = 15.0, *, clock=time.monotonic):
        self.limit, self.used, self.grace_s, self.clock = limit, 0, grace_s, clock
        self._waiting: list[float] = []  # start times of takes waiting for room (they hold back bulk)
        self._changed = asyncio.Event()

    async def _until(self, pred):
        while not pred():
            await self._changed.wait()

    def _open_to(self, priority: bool) -> bool:
        if priority:
            return self.used < 2 * self.limit and (
                not self._waiting or self.clock() - min(self._waiting) < self.grace_s)
        return self.used < self.limit and not self._waiting

    async def take(self, produce, priority: bool = False) -> bytes:
        """produce() is synchronous (inline extraction, §6). Pair every take with release(len(body))."""
        cap = 2 * self.limit
        fits = (lambda n: self.used + n <= cap) if priority else (lambda n: n <= self.limit)
        await self._until(lambda: self._open_to(priority))
        body = produce()
        while self.used and not fits(len(body)):
            n = len(body)
            del body
            since = self.clock()
            self._waiting.append(since)  # bulk (and, after grace_s, priority) pages wait behind this one
            try:
                await self._until(lambda: self.used == 0 or fits(n))
            finally:
                self._waiting.remove(since)
                self._notify()  # waiters re-check the lifted gate
            body = produce()
        self.used += len(body)
        return body

    def release(self, n: int):
        self.used -= n
        self._notify()

    def _notify(self):
        self._changed.set()  # wake every waiter to re-check; they wait on the fresh Event next time
        self._changed = asyncio.Event()
