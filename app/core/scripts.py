"""The only Python that knows Lua: every app/core/lua/*.lua is registered once per process."""
from pathlib import Path

from app.core import keys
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
