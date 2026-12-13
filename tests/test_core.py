import pytest
from redis.exceptions import BusyLoadingError

from app.core import keys, redisx
from app.core.messages import PageMsg
from app.core.settings import Settings, settings


def test_settings_defaults():
    s = Settings()
    assert (s.layout_max_rps, s.layout_cap, s.layout_reserve) == (95.0, 100, 50)
    assert (s.vlm_max_rps, s.vlm_cap) == (9.5, 10)
    assert (s.layout_timeout_s, s.vlm_timeout_s, s.max_attempts) == (1.0, 6.0, 3)
    assert (s.breaker_window, s.breaker_fail_ratio, s.breaker_open_s) == (20, 0.5, 5.0)
    assert (s.breaker_deadline_s, s.layout_deadline_s) == (30.0, 60.0)
    assert (s.janitor_idle_s, s.dead_letter_reclaims) == (30.0, 5)
    assert (s.max_active_pages, s.max_spool_bytes) == (5000, 10 * 1024**3)
    assert (s.max_upload_bytes, s.max_pages) == (200 * 1024**2, 100)
    assert settings.vlm_max_rps == 9.5
    with pytest.raises(Exception):
        s.max_pages = 1


def test_settings_env_override(monkeypatch):
    from app.core.settings import load
    monkeypatch.setenv("MAX_PAGES", "7")
    assert load().max_pages == 7


def test_pagemsg_roundtrip():
    m = PageMsg("j1", 3, 10, "vlm", 2, "t-1", 120)
    assert PageMsg.loads(m.dumps()) == m
    n = PageMsg("j1", 0, 1, "layout", 1, "t", None)
    assert PageMsg.loads(n.dumps()).first_deferred_ms is None


def test_keys_spelling():
    assert keys.page("j1", 3) == "page:j1:3"
    assert (keys.job("j"), keys.seq("j"), keys.ev("j")) == ("job:j", "seq:j", "ev:j")
    assert (keys.Q_LAYOUT_HI, keys.Q_LAYOUT, keys.Q_VLM, keys.Q_DELAY, keys.Q_DEAD, keys.GROUP) == (
        "q:layout:hi", "q:layout", "q:vlm", "q:delay", "q:dead", "workers")


async def test_connect_waits_for_busy_loading(monkeypatch):
    calls = {"n": 0}

    class Fake:
        async def ping(self):
            calls["n"] += 1
            if calls["n"] <= 2:
                raise BusyLoadingError("loading")
            return True

    monkeypatch.setattr(redisx.aioredis, "from_url", lambda *a, **k: Fake())
    assert isinstance(await redisx.connect("redis://x", 4), Fake)
    assert calls["n"] == 3


async def test_connect_real_redis(r):
    assert await r.ping()
