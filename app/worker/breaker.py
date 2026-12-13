"""Per-worker, per-endpoint circuit breaker (§11). Event-loop only, no awaits (§10.5).
Counts 5xx/timeout/conn/bad_body outcomes; the caller never records 429s."""
import time
from collections import deque
from typing import Literal


class Breaker:
    def __init__(self, window: int = 20, threshold: float = 0.5, open_s: float = 5, *, clock=time.monotonic):
        self.threshold, self.open_s, self.clock = threshold, open_s, clock
        self.results: deque[bool] = deque(maxlen=window)
        self.opened_at: float | None = None
        self.probe_at: float | None = None

    @property
    def state(self) -> Literal["closed", "open", "half_open"]:
        if self.opened_at is None:
            return "closed"
        return "open" if self.clock() - self.opened_at < self.open_s else "half_open"

    def allow(self) -> bool:
        s = self.state
        if s == "closed":
            return True
        # half-open admits one probe; a probe lost without a record (cancel, 429 park) is replaced after open_s
        if s == "half_open" and (self.probe_at is None or self.clock() - self.probe_at >= self.open_s):
            self.probe_at = self.clock()
            return True
        return False

    def record(self, ok: bool, probe: bool = False):
        """`probe` = this call was admitted in half-open. Only a probe's outcome decides half-open; other
        outcomes that land while open or half-open come from calls started before the trip and are ignored."""
        s = self.state
        if s != "closed":
            if probe and s == "half_open":
                self.probe_at = None
                self.opened_at = None if ok else self.clock()
                self.results.clear()
            return
        self.results.append(ok)
        if len(self.results) == self.results.maxlen and self.results.count(False) >= self.threshold * len(self.results):
            self.opened_at = self.clock()
            self.results.clear()
