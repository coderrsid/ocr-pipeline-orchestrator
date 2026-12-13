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
            noload = min(r for _, r in self._samples)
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
