import asyncio
import time

from app.worker.limiter import ByteBudget, GradientLimiter


class Clock:
    t = 0.0

    def __call__(self):
        return self.t


def feed(lim, clock, rtt, n):
    for _ in range(n):
        clock.t += 0.01  # synthetic RTTs: the 10 s window never expires mid-test
        lim.release(rtt, False)


def mk():
    c = Clock()
    return GradientLimiter(2, 32, 16, tolerance=2.0, clock=c), c


def test_limit_shrinks_on_latency_spike():
    lim, c = mk()
    feed(lim, c, 2.0, 50)
    feed(lim, c, 6.0, 50)
    assert lim.limit < 16


def test_limit_recovers():
    lim, c = mk()
    feed(lim, c, 2.0, 50)
    feed(lim, c, 6.0, 50)
    low = lim.limit
    feed(lim, c, 2.0, 100)
    assert lim.limit > low and lim.limit >= 14


def test_single_spike_tolerated():
    lim, c = mk()
    feed(lim, c, 2.0, 50)
    before = lim.limit
    feed(lim, c, 6.0, 1)
    assert abs(lim.limit - before) <= 0.2 * before


def test_one_instant_sample_does_not_collapse_limit():
    lim, c = mk()
    feed(lim, c, 2.0, 50)
    before = lim.limit
    feed(lim, c, 0.01, 1)  # a retry joining an already-finished computation
    feed(lim, c, 2.0, 30)
    assert lim.limit >= before


def test_dropped_shrinks_and_none_rtt_is_not_a_sample():
    lim, c = mk()
    lim.release(None, False)
    assert lim.limit == 16
    lim.release(1.0, True)
    assert lim.limit == int(16 * 0.9)


async def test_never_exceeds_limit_under_concurrency():
    lim, c = mk()
    seen = []

    async def task(i):
        await lim.acquire()
        seen.append((lim.inflight, lim.limit))
        await asyncio.sleep(0)
        # first 50 completions report a spike so the limit shrinks while others wait
        c.t += 0.01
        lim.release(2.0 if i < 10 else 8.0, False)

    await asyncio.gather(*(task(i) for i in range(100)))
    assert len(seen) == 100 and lim.inflight == 0
    assert all(n <= int(l) for n, l in seen)


async def test_release_wakes_only_when_a_slot_opened():
    lim, c = mk()  # limit 16
    lim._inflight = 20  # shrunk below inflight
    lim.release(None)
    assert lim.inflight == 19 and not lim._wakers  # nobody could proceed: no wake task
    lim._inflight = 16
    lim.release(None)
    assert len(lim._wakers) == 1  # referenced until done
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert not lim._wakers


async def test_byte_budget_bounds_bytes_and_holds_oversized_page_alone():
    b = ByteBudget(100)
    small = await b.take(lambda: b"x" * 60)
    second = await b.take(lambda: b"x" * 60)  # let in under the limit; total stays < 2 x limit
    assert b.used == 120
    third = asyncio.create_task(b.take(lambda: b"x" * 10))
    big_calls = []
    big = asyncio.create_task(b.take(lambda: big_calls.append(1) or b"x" * 150))
    await asyncio.sleep(0.01)
    assert not third.done() and not big.done()  # over the limit: both wait
    b.release(len(second))
    await asyncio.sleep(0.01)
    assert third.done() and not big.done()  # 70 < 100 admits the small page; the big one extracted, saw others, waits
    late = asyncio.create_task(b.take(lambda: b"x" * 1))
    b.release(len(small)); b.release(len(third.result()))
    await asyncio.sleep(0.01)
    assert big.done() and b.used == 150 and len(big_calls) == 2  # alone, re-extracted
    assert not late.done()  # nothing joins an oversized page
    b.release(150)
    await asyncio.sleep(0.01)
    assert late.done() and b.used == 1


async def test_byte_budget_priority_skips_oversized_hold_under_hard_cap():
    b = ByteBudget(100)
    big = await b.take(lambda: b"x" * 150)  # oversized, held alone (budget was empty)
    bulk = asyncio.create_task(b.take(lambda: b"x" * 10))
    hi = asyncio.create_task(b.take(lambda: b"x" * 40, priority=True))
    await asyncio.sleep(0.01)
    assert hi.done() and b.used == 190  # page 1 admitted at once, still under 2 x limit
    assert not bulk.done()  # bulk waits for used < limit
    late_hi = asyncio.create_task(b.take(lambda: b"x" * 40, priority=True))
    await asyncio.sleep(0.01)
    assert not late_hi.done()  # 190 + 40 > 200: the hard cap holds for priority too
    b.release(len(big))
    await asyncio.sleep(0.01)
    assert late_hi.done() and bulk.done() and b.used == 90


async def test_byte_budget_oversized_page_not_starved_by_priority():
    b = ByteBudget(100, grace_s=0.1)
    first = await b.take(lambda: b"x" * 10)
    t0 = time.monotonic()
    big = asyncio.create_task(b.take(lambda: b"x" * 150))  # oversized, waits for an empty budget
    await asyncio.sleep(0)
    assert not big.done()

    async def page1():  # steady page-1 traffic: each holds 5 bytes for 30 ms
        body = await b.take(lambda: b"x" * 5, priority=True)
        await asyncio.sleep(0.03)
        b.release(len(body))
    feeders = [asyncio.create_task(page1())]
    await asyncio.sleep(0.01)
    b.release(len(first))  # from here on only page-1 holders keep used > 0
    while not big.done() and time.monotonic() - t0 < 1.0:
        feeders.append(asyncio.create_task(page1()))
        await asyncio.sleep(0.01)  # always one in flight: used never reaches 0 while they pass
    assert big.done(), "oversized page starved by priority takes"
    assert time.monotonic() - t0 < 0.1 + 0.03 + 0.1  # grace + drain of in-flight holders + slack
    b.release(150)
    await asyncio.gather(*feeders)
    assert b.used == 0
