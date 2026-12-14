import asyncio
import io
import os
import statistics
import sys
import time

import pikepdf
import pytest
import pytest_asyncio
from PIL import Image

from app.api.pagecount import CounterPool, PageCountBusy, PageCounter, PageCountError, _parse

# child whose count_pages stalls on a "slow" path and dies on a "crash" path; starts 1 s late while SLOWSTART exists
RIGGED = [sys.executable, "-c", """
import os, sys, time
if os.path.exists(sys.argv[1]):
    time.sleep(1)
import app.api.pagecount as pc
real = pc.count_pages
def rigged(path, kind, limit):
    if path.endswith("slow"):
        time.sleep(30)
    if path.endswith("crash"):
        os._exit(3)
    return real(path, kind, limit)
pc.count_pages = rigged
pc.serve()
"""]


def pdf(tmp, name, n):
    p = pikepdf.new()
    for _ in range(n):
        p.add_blank_page()
    p.save(tmp / name)
    return str(tmp / name)


def img(tmp, name, fmt, frames=1):
    ims = [Image.new("RGB", (8, 8), (i * 40, 0, 0)) for i in range(frames)]
    ims[0].save(tmp / name, fmt, **({"save_all": True, "append_images": ims[1:]} if frames > 1 else {}))
    return str(tmp / name)


@pytest_asyncio.fixture
async def rigged(tmp_path):
    c = PageCounter(RIGGED + [str(tmp_path / "slowstart")])
    await c.start()
    yield c
    await c.stop()


async def test_counts_pdf_tiff_png(counter, tmp_path):
    assert await counter.count(pdf(tmp_path, "a", 7), "pdf", 100) == 7
    assert await counter.count(img(tmp_path, "b", "TIFF", 3), "tiff", 100) == 3
    assert await counter.count(img(tmp_path, "c", "TIFF", 120), "tiff", 100) == 101  # early stop
    assert await counter.count(img(tmp_path, "d", "PNG"), "png", 100) == 1
    assert await counter.count(img(tmp_path, "e", "JPEG"), "jpeg", 100) == 1


async def test_corrupt_file_is_child_error(counter, tmp_path):
    (tmp_path / "bad").write_bytes(b"%PDF-1.4\n" + b"\0" * 100)
    with pytest.raises(PageCountError, match="unreadable pdf: PdfError"):
        await counter.count(str(tmp_path / "bad"), "pdf", 100)
    assert await counter.count(pdf(tmp_path, "ok", 2), "pdf", 100) == 2


async def test_timeout_kills_and_respawns(rigged, tmp_path):
    pid = rigged.pid
    (tmp_path / "x.slow").write_bytes(b"")
    t = time.monotonic()
    with pytest.raises(PageCountError, match="^timeout$"):
        await rigged.count(str(tmp_path / "x.slow"), "pdf", 100, timeout=1.0)
    assert time.monotonic() - t < 2.0
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)  # old child is gone (reaped) before count() raised
    assert rigged.pid != pid
    assert await rigged.count(pdf(tmp_path, "ok", 4), "pdf", 100) == 4


async def test_child_crash_respawns(rigged, tmp_path):
    pid = rigged.pid
    (tmp_path / "x.crash").write_bytes(b"")
    with pytest.raises(PageCountError, match="^crashed$"):
        await rigged.count(str(tmp_path / "x.crash"), "pdf", 100)
    assert rigged.pid != pid
    assert await rigged.count(pdf(tmp_path, "ok", 4), "pdf", 100) == 4


async def test_dead_idle_child_respawned_before_request(counter, tmp_path):
    os.kill(counter.pid, 9)
    await asyncio.sleep(0.2)
    assert await counter.count(pdf(tmp_path, "ok", 2), "pdf", 100) == 2


async def test_cancelled_caller_does_not_leak_stale_reply(rigged, tmp_path):
    (tmp_path / "x.slow").write_bytes(b"")
    t = asyncio.create_task(rigged.count(str(tmp_path / "x.slow"), "pdf", 100))
    await asyncio.sleep(0.2)
    t.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t
    assert await rigged.count(pdf(tmp_path, "ok", 5), "pdf", 100) == 5


async def test_concurrent_counts_serialised_and_correct(counter, tmp_path):
    paths = [pdf(tmp_path, f"p{i}", i + 1) for i in range(20)]
    got = await asyncio.gather(*(counter.count(p, "pdf", 100) for p in paths))
    assert got == list(range(1, 21))


async def test_burst_of_50_all_served(counter, tmp_path):
    p = pdf(tmp_path, "small", 2)
    got = await asyncio.gather(*(counter.count(p, "pdf", 100) for _ in range(50)), return_exceptions=True)
    assert got == [2] * 50  # a PageCountBusy anywhere would show up here


async def test_cancel_during_respawn_does_not_desync(rigged, tmp_path):
    (tmp_path / "x.slow").write_bytes(b"")
    (tmp_path / "slowstart").write_bytes(b"")
    t = asyncio.create_task(rigged.count(str(tmp_path / "x.slow"), "pdf", 100, timeout=0.3))
    await asyncio.sleep(0.6)  # timed out at 0.3 s; now inside start(), waiting for the slow child's "ready"
    t.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t
    (tmp_path / "slowstart").unlink()
    a, b = pdf(tmp_path, "a", 3), pdf(tmp_path, "b", 5)
    assert await rigged.count(a, "pdf", 100) == 3
    assert await rigged.count(b, "pdf", 100) == 5


async def test_waiter_over_cap_busy_at_once(rigged, tmp_path):
    assert rigged.max_waiters == 64
    paths = [pdf(tmp_path, f"w{i}", i % 9 + 1) for i in range(64)]
    (tmp_path / "x.slow").write_bytes(b"")
    slow = asyncio.create_task(rigged.count(str(tmp_path / "x.slow"), "pdf", 100, timeout=1.0))
    await asyncio.sleep(0.05)
    waiters = [asyncio.create_task(rigged.count(p, "pdf", 100)) for p in paths]
    await asyncio.sleep(0.05)
    t = time.monotonic()
    with pytest.raises(PageCountBusy):
        await rigged.count(paths[0], "pdf", 100)
    assert time.monotonic() - t < 0.05
    with pytest.raises(PageCountError, match="^timeout$"):
        await slow
    assert await asyncio.gather(*waiters) == [i % 9 + 1 for i in range(64)]  # all 64 queued ones got served


async def test_waiter_over_lock_wait_busy(rigged, tmp_path):
    (tmp_path / "x.slow").write_bytes(b"")
    slow = asyncio.create_task(rigged.count(str(tmp_path / "x.slow"), "pdf", 100, timeout=3.0))
    await asyncio.sleep(0.05)
    t = time.monotonic()
    with pytest.raises(PageCountBusy):
        await rigged.count(pdf(tmp_path, "ok", 2), "pdf", 100)
    assert 1.9 < time.monotonic() - t < 2.5
    with pytest.raises(PageCountError):
        await slow
    assert rigged.waiting == 0


async def test_rlimit_too_low_fails_at_start():
    c = PageCounter([sys.executable, "-c", "import app.api.pagecount as pc; pc.AS_BYTES = 1024**2; pc.serve()"])
    with pytest.raises(RuntimeError, match="failed to start"):
        await c.start()
    assert c.proc.returncode is not None and not c.ready


async def test_queue_time_not_charged_to_timeout(rigged, tmp_path):
    (tmp_path / "x.slow").write_bytes(b"")
    slow = asyncio.create_task(rigged.count(str(tmp_path / "x.slow"), "pdf", 100, timeout=0.6))
    await asyncio.sleep(0.05)
    # waits ~0.6 s for the lock (> its own 0.3 s timeout), then counts fine
    ok = asyncio.create_task(rigged.count(pdf(tmp_path, "ok", 3), "pdf", 100, timeout=0.3))
    with pytest.raises(PageCountError):
        await slow
    assert await ok == 3


async def test_event_loop_not_blocked(rigged, tmp_path):
    (tmp_path / "x.slow").write_bytes(b"")
    gaps, stop = [], False

    async def ticker():
        last = time.monotonic()
        while not stop:
            await asyncio.sleep(0.01)
            now = time.monotonic()
            gaps.append(now - last)
            last = now

    tk = asyncio.create_task(ticker())
    with pytest.raises(PageCountError):
        await rigged.count(str(tmp_path / "x.slow"), "pdf", 100, timeout=1.0)
    stop = True
    await tk
    assert len(gaps) > 50 and max(gaps) < 0.05


def huge_pdf(path, lie=False):
    p = pikepdf.new()
    p.add_blank_page()
    p.Root.Junk = pikepdf.Array([p.make_indirect(pikepdf.Array([i])) for i in range(200_001)])
    b = io.BytesIO()
    p.save(b, object_stream_mode=pikepdf.ObjectStreamMode.generate)
    d = b.getvalue()
    if lie:  # trailer claims few objects; qpdf still loads the real xref
        import re
        m = re.search(rb"/Size (\d+)", d)
        d = d.replace(m.group(0), b"/Size 9".ljust(len(m.group(0))))
    with open(path, "wb") as f:
        f.write(d)


@pytest.mark.parametrize("lie", [False, True])
async def test_huge_object_count_pdf_rejected(counter, tmp_path, lie):
    huge_pdf(tmp_path / "h.pdf", lie)
    with pytest.raises(PageCountError, match="too many objects"):
        await counter.count(str(tmp_path / "h.pdf"), "pdf", 100)


async def test_latency_and_rss(counter, tmp_path):
    p = pdf(tmp_path, "twenty", 20)
    ts = []
    for _ in range(200):
        t = time.perf_counter()
        assert await counter.count(p, "pdf", 100) == 20
        ts.append(time.perf_counter() - t)
    med = statistics.median(ts) * 1000
    rss = next(int(ln.split()[1]) for ln in open(f"/proc/{counter.pid}/status") if ln.startswith("VmRSS:"))
    print(f"\nPAGECOUNT median={med:.3f}ms p99={sorted(ts)[197]*1000:.3f}ms child_rss={rss / 1024:.1f}MiB")
    assert med < 3.0


@pytest.mark.parametrize("line,want", [
    (b"[true, 3]\n", [True, 3]), (b'[false, "unreadable pdf: X"]\n', [False, "unreadable pdf: X"]),
    (b"", None), (b"ready\n", None), (b"[true]\n", None), (b'[true, "3"]\n', None), (b"[true, true]\n", None),
    (b"[false, 1]\n", None), (b'{"a": 1}\n', None)])
def test_reply_parse_rejects_anything_but_a_reply(line, want):
    assert _parse(line) == want  # None => count() treats the stream as desynced: respawn + "crashed"


async def test_pool_spreads_counts_over_children(tmp_path):
    pool = CounterPool(2)
    a, b = pool.counters
    a.cmd = b.cmd = RIGGED + [str(tmp_path / "nostart")]
    await pool.start()
    try:
        slow = asyncio.create_task(pool.count(pdf(tmp_path, "x.slow", 1), "pdf", 100, timeout=5))
        await asyncio.sleep(0.05)  # one child is now busy with the stalled count
        t = time.perf_counter()
        assert await pool.count(pdf(tmp_path, "ok.pdf", 3), "pdf", 100) == 3
        assert time.perf_counter() - t < 1  # served by the idle child, not queued behind the stall
        slow.cancel()
        await asyncio.gather(slow, return_exceptions=True)
    finally:
        await pool.stop()
