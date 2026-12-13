"""The only Python that knows Lua: every app/core/lua/*.lua is registered once per process."""
import json
from dataclasses import replace
from pathlib import Path

from app.core import keys
from app.core.messages import PageMsg
from app.core.settings import settings as default_settings

_LUA = Path(__file__).parent / "lua"


class Scripts:
    def __init__(self, r, cfg=default_settings):
        self.r, self.cfg = r, cfg
        self.s = {p.stem: r.register_script(p.read_text()) for p in _LUA.glob("*.lua")}

    def _bucket(self, ep, op, priority=False):
        c = self.cfg
        reserve = 0 if priority else getattr(c, f"{ep}_reserve", 0)
        return self.s["bucket"](keys=[keys.bucket(ep)], args=[
            op, getattr(c, f"{ep}_max_rps"), getattr(c, f"{ep}_cap"), reserve, c.bucket_recover_s])

    async def take(self, ep: str, *, priority: bool = False) -> int:
        return int(await self._bucket(ep, "take", priority))

    async def on_429(self, ep: str) -> None:
        await self._bucket(ep, "429")

    async def on_ok(self, ep: str) -> None:
        await self._bucket(ep, "ok")

    async def rate(self, ep: str) -> float:
        return float(await self._bucket(ep, "rate"))

    def _admit(self, op, pages, nbytes):
        c = self.cfg
        return self.s["admit"](keys=[keys.RESERVED_PAGES, keys.RESERVED_BYTES],
                               args=[op, pages, nbytes, c.max_active_pages, c.max_spool_bytes])

    async def admit(self, pages: int, nbytes: int) -> bool:
        return bool(await self._admit("admit", pages, nbytes))

    async def release(self, pages: int, nbytes: int) -> None:
        if pages or nbytes:
            await self._admit("release", pages, nbytes)

    async def commit(self, msg: PageMsg, stream: str, msg_id: str, result: dict, *,
                     fallback: bool = False, failed: bool = False, dead: str = "") -> int:
        """Atomic stage commit (lua/commit.lua). Returns the page event's seq, or -1 if stale (still acked).
        `dead` = a reason: also record the message in q:dead (if this call is the one that acked it)."""
        if fallback and msg.stage != "vlm":
            raise ValueError("fallback only finalises a VLM stage")
        nxt = replace(msg, stage="vlm", attempt=0, first_deferred_ms=None).dumps() if msg.stage == "layout" else ""
        mode = "failed" if failed else "fallback" if fallback else "ok"
        return int(await self.s["commit"](
            keys=[keys.page(msg.job, msg.page), keys.job(msg.job), keys.seq(msg.job), keys.ev(msg.job),
                  stream, keys.Q_VLM, keys.RESERVED_PAGES, keys.RESERVED_BYTES, keys.Q_DEAD],
            args=[msg.stage, msg_id, json.dumps(result, separators=(",", ":"), allow_nan=False), nxt, msg.page, msg.total,
                  mode, self.cfg.retention_s, msg.job, msg.trace, dead, msg.dumps() if dead else ""]))

    async def dead(self, stream: str, msg_id: str, raw: str, reason: str) -> bool:
        """Dead-letter an entry that isn't a valid PageMsg (lua/dead.lua): ack+delete it and record it."""
        return bool(await self.s["dead"](keys=[stream, keys.Q_DEAD], args=[msg_id, raw, reason]))

    async def delay(self, msg: PageMsg, stream: str, msg_id: str, due_ms: int) -> None:
        """Atomic park (lua/delay.lua): XACKDEL + ZADD q:delay at `due_ms` (Redis TIME ms) + persist attempt."""
        member = json.dumps({"stream": stream, "msg": msg.dumps()}, separators=(",", ":"))
        await self.s["delay"](keys=[stream, keys.Q_DELAY, keys.page(msg.job, msg.page)],
                              args=[msg_id, member, due_ms, msg.stage, msg.attempt])

    async def move_due(self, limit: int = 100) -> int:
        return int(await self.s["move_due"](keys=[keys.Q_DELAY, keys.Q_DEAD], args=[limit]))
