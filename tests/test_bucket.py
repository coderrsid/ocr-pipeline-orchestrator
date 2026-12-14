import asyncio

from app.core import keys
from app.core.redisx import connect
from app.core.scripts import Scripts
from app.core.settings import settings


async def test_burst_then_wait(r):
    s = Scripts(r)
    assert [await s.take("vlm") for _ in range(10)] == [0] * 10
    assert 90 <= await s.take("vlm") <= 110


async def test_reserve_blocks_ordinary_not_priority(r):
    s = Scripts(r)
    await s.take("layout")  # create the bucket
    sec, us = await r.time()
    await r.hset(keys.bucket("layout"), mapping={"tokens": 50, "ts": sec + us / 1e6})
    assert await s.take("layout") > 0
    assert await s.take("layout", priority=True) == 0


async def test_429_halves_once_per_second(r):
    s = Scripts(r)
    for _ in range(3):
        await s.on_429("vlm")
        await asyncio.sleep(0.05)
    assert await s.rate("vlm") == 4.75


async def test_recovers_to_max_in_about_5s(r):
    s = Scripts(r)
    await s.on_429("vlm")
    assert await s.rate("vlm") == 4.75
    for i in range(26):
        await asyncio.sleep(0.2)
        await s.on_ok("vlm")
        if i == 4:  # ~1 s in: climbing linearly, not yet at max (an inc_ts that isn't reset would overshoot)
            assert 4.75 < await s.rate("vlm") < settings.vlm_max_rps
    assert await s.rate("vlm") == settings.vlm_max_rps


async def test_two_clients_share_bucket(r):
    r2 = await connect(settings.redis_url.rsplit("/", 1)[0] + "/1", pool_size=4)
    try:
        a, b = Scripts(r), Scripts(r2)
        grants = 0
        for i in range(24):
            grants += await (a if i % 2 else b).take("vlm", priority=True) == 0
        assert grants == settings.vlm_cap
    finally:
        await r2.aclose()
