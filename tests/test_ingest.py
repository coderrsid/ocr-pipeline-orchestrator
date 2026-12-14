import asyncio
import io
import json
import os
import resource
import sys
from dataclasses import replace

import httpx
import pikepdf
import pytest
import pytest_asyncio
from PIL import Image

from app.api import ingest, pagecount
from app.api.main import app, setup_groups
from app.core import keys
from app.core.scripts import Scripts
from app.core.settings import settings


def pdf_bytes(n):
    p = pikepdf.new()
    for _ in range(n):
        p.add_blank_page()
    b = io.BytesIO()
    p.save(b)
    return b.getvalue()


def img_bytes(fmt, frames=1):
    b = io.BytesIO()
    ims = [Image.new("RGB", (8, 8), (i * 40, 0, 0)) for i in range(frames)]
    ims[0].save(b, fmt, save_all=True, append_images=ims[1:])
    return b.getvalue()


@pytest_asyncio.fixture
async def client(r, tmp_path, monkeypatch, counter):
    monkeypatch.setattr(ingest, "cfg", replace(settings, data_dir=str(tmp_path)))
    app.state.r, app.state.scripts, app.state.counter = r, Scripts(r), counter
    await setup_groups(r)
    t = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=t, base_url="http://t") as c:
        c.tmp = tmp_path
        yield c


async def reserved(r):
    return int(await r.get(keys.RESERVED_PAGES) or 0)


async def test_raw_pdf_enqueues_pages(client, r):
    resp = await client.post("/jobs", content=pdf_bytes(20), headers={"content-type": "application/pdf"})
    assert resp.status_code == 202
    jid = resp.json()["job_id"]
    assert await r.xlen(keys.Q_LAYOUT_HI) == 1 and await r.xlen(keys.Q_LAYOUT) == 19
    (eid, f), = await r.xrange(keys.ev(jid))
    e = json.loads(f["e"])
    assert eid == "0-1" and e["event"] == "job.accepted" and e["total_pages"] == 20 and e["window"] == [1, 0]
    assert await r.hget(keys.page(jid, 7), "state") == "PENDING"
    assert (await r.hgetall(keys.job(jid)))["status"] == "ACCEPTED"
    assert await reserved(r) == 20  # the job keeps its pages + bytes until completion
    assert await r.get(keys.RESERVED_BYTES) == (await r.hgetall(keys.job(jid)))["reserved_bytes"]


async def test_multipart_pdf(client, r):
    data = pdf_bytes(5)
    resp = await client.post("/jobs", data={"note": "x"}, files={"file": ("a.pdf", data, "application/pdf")})
    assert resp.status_code == 202
    jid = resp.json()["job_id"]
    assert (await r.hgetall(keys.job(jid)))["total_pages"] == "5"
    assert (client.tmp / f"{jid}.bin").read_bytes() == data


async def test_tiff_three_frames(client, r):
    resp = await client.post("/jobs", content=img_bytes("TIFF", 3))
    assert resp.status_code == 202
    assert (await r.hgetall(keys.job(resp.json()["job_id"])))["total_pages"] == "3"


async def test_png_single_page(client, r):
    resp = await client.post("/jobs", content=img_bytes("PNG"))
    assert (await r.hgetall(keys.job(resp.json()["job_id"])))["total_pages"] == "1"


async def test_over_100_pages_422(client, r):
    resp = await client.post("/jobs", content=pdf_bytes(101))
    assert resp.status_code == 422
    assert await reserved(r) == 0 and not list(client.tmp.iterdir())


async def test_unsupported_415(client, r):
    resp = await client.post("/jobs", content=b"GIF89a" + b"0" * 100)
    assert resp.status_code == 415
    assert await reserved(r) == 0 and not list(client.tmp.iterdir())


good = pdf_bytes(3)


@pytest.mark.parametrize("body", [b"", good[: len(good) // 2], b"%PDF-1.4\n" + os.urandom(300),
                                  good.replace(b"startxref", b"startxrex")])
async def test_corrupt_pdf_422_releases_reservation(client, r, body):
    resp = await client.post("/jobs", content=body, headers={"content-type": "application/pdf"})
    assert resp.status_code == 422 and resp.json()["detail"]
    assert await reserved(r) == 0 and int(await r.get(keys.RESERVED_BYTES) or 0) == 0
    assert not list(client.tmp.iterdir())


async def test_same_idempotency_key_concurrent_one_job(client, r):
    body = pdf_bytes(4)
    rs = await asyncio.gather(*(client.post("/jobs", content=body, headers={"idempotency-key": "k1"})
                                for _ in range(2)))
    assert [x.status_code for x in rs] == [202, 202]
    assert rs[0].json() == rs[1].json()
    assert len([k async for k in r.scan_iter("job:*")]) == 1
    assert await r.xlen(keys.Q_LAYOUT_HI) == 1 and len(list(client.tmp.iterdir())) == 1
    assert (await client.post("/jobs", content=body, headers={"idempotency-key": "k1"})).json() == rs[0].json()


async def test_admission_full_429(client, r):
    await r.set(keys.RESERVED_PAGES, 4950)
    read = 0

    async def body():
        nonlocal read
        read += 1
        yield b"%PDF"

    resp = await client.post("/jobs", content=body())
    assert resp.status_code == 429 and "retry-after" in resp.headers
    assert read == 0 and int(await r.get(keys.RESERVED_PAGES)) == 4950


def rss():
    """Current (not peak) RSS in bytes."""
    try:
        for ln in open("/proc/self/status"):
            if ln.startswith("VmRSS:"):
                return int(ln.split()[1]) * 1024
    except OSError:
        pass
    m = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss  # darwin: bytes (peak)
    return m if sys.platform == "darwin" else m * 1024


async def test_over_200mb_413(client, r):
    chunk = b"\0" * (1 << 20)

    async def body():
        yield b"%PDF-1.4\n"
        for _ in range(201):
            yield chunk

    before = rss()
    resp = await client.post("/jobs", content=body())
    assert resp.status_code == 413
    assert rss() - before < 20 * 1024 * 1024
    assert await reserved(r) == 0 and not list(client.tmp.iterdir())


def mp(parts, boundary="BB"):
    return b"".join(b"--" + boundary.encode() + b"\r\n" + h + b"\r\n\r\n" + d + b"\r\n" for h, d in parts) \
        + b"--" + boundary.encode() + b"--\r\n"


MPH = {"content-type": "multipart/form-data; boundary=BB"}
FILEH = b'Content-Disposition: form-data; name="file"; filename="a.bin"'


async def test_multipart_total_bytes_capped_413(client, r):
    chunk = b"x" * (1 << 20)

    async def body():  # a non-file part that never ends: framing/other parts count against the cap too
        yield b'--BB\r\nContent-Disposition: form-data; name="junk"\r\n\r\n'
        for _ in range(201):
            yield chunk

    resp = await client.post("/jobs", content=body(), headers=MPH)
    assert resp.status_code == 413
    assert await reserved(r) == 0 and not list(client.tmp.iterdir())


async def test_multipart_big_file_413(client, r):
    chunk = b"\0" * (1 << 20)

    async def body():
        yield b"--BB\r\n" + FILEH + b"\r\n\r\n%PDF-1.4\n"
        for _ in range(201):
            yield chunk

    assert (await client.post("/jobs", content=body(), headers=MPH)).status_code == 413
    assert await reserved(r) == 0 and not list(client.tmp.iterdir())


async def test_multipart_415_and_corrupt_422_and_header_400(client, r):
    assert (await client.post("/jobs", content=mp([(FILEH, b"GIF89a" + b"0" * 50)]), headers=MPH)).status_code == 415
    assert (await client.post("/jobs", content=mp([(FILEH, good[:60])]), headers=MPH)).status_code == 422
    big = FILEH + b"\r\nX-Big: " + b"a" * 10000
    assert (await client.post("/jobs", content=mp([(big, good)]), headers=MPH)).status_code == 400
    many = FILEH + b"".join(b"\r\nX-%d: 1" % i for i in range(20))
    assert (await client.post("/jobs", content=mp([(many, good)]), headers=MPH)).status_code == 400
    nob = {"content-type": "multipart/form-data"}
    assert (await client.post("/jobs", content=b"zzz", headers=nob)).status_code == 400
    assert await reserved(r) == 0 and not list(client.tmp.iterdir())


async def test_tiff_frame_bomb_422_and_count_stops_early(client, r):
    assert (await client.post("/jobs", content=img_bytes("TIFF", 120))).status_code == 422

    class Im:
        seeks = 0

        size, getbands = (8, 8), lambda self: ("L",)

        def seek(self, n):
            Im.seeks += 1

    assert pagecount.tiff_frames(Im(), 100) == 101 and Im.seeks == 100


async def test_huge_object_count_pdf_422(client, r):
    from tests.test_pagecount import huge_pdf
    huge_pdf(client.tmp / "h")
    body = (client.tmp / "h").read_bytes()
    (client.tmp / "h").unlink()
    resp = await client.post("/jobs", content=body)
    assert resp.status_code == 422 and resp.json()["detail"] == "unreadable pdf: too many objects"
    assert await reserved(r) == 0 and not list(client.tmp.iterdir())


async def test_count_timeout_422_releases_after_child_dead(client, r, monkeypatch, tmp_path_factory):
    c = app.state.counter
    pid, seen = c.pid, {}
    fifo = str(tmp_path_factory.mktemp("fifo") / "f")
    os.mkfifo(fifo)  # opening it for read blocks forever in the real child: a genuine stall

    async def stall(path, kind, max_pages, timeout=10.0):
        return await type(c).count(c, fifo, "tiff", max_pages, timeout=0.5)

    orig_release = app.state.scripts.release

    async def release(pages, nbytes):
        try:
            os.kill(pid, 0)
            seen["alive"] = True
        except ProcessLookupError:
            seen["alive"] = False
        return await orig_release(pages, nbytes)

    monkeypatch.setattr(c, "count", stall)
    monkeypatch.setattr(app.state.scripts, "release", release)
    resp = await client.post("/jobs", content=pdf_bytes(3))
    assert resp.status_code == 422 and resp.json()["detail"] == "page count timed out"
    assert seen == {"alive": False} and c.pid != pid
    assert await reserved(r) == 0 and not list(client.tmp.iterdir())


async def test_counter_busy_503_releases(client, r):
    c = app.state.counter
    await c.lock.acquire()  # a count is running and the queue wait (2 s) runs out
    try:
        resp = await client.post("/jobs", content=pdf_bytes(3))
    finally:
        c.lock.release()
    assert resp.status_code == 503 and resp.headers["retry-after"] == "1"
    assert await reserved(r) == 0 and int(await r.get(keys.RESERVED_BYTES) or 0) == 0
    assert not list(client.tmp.iterdir())


async def test_winner_commit_fails_then_retry_works(client, r, monkeypatch):
    from redis.asyncio.client import Pipeline
    orig, calls = Pipeline.execute, []

    async def boom(self, *a, **k):
        calls.append(1)
        if len(calls) == 1:
            raise ConnectionError("boom")
        return await orig(self, *a, **k)

    monkeypatch.setattr(Pipeline, "execute", boom)
    with pytest.raises(ConnectionError):
        await client.post("/jobs", content=pdf_bytes(2), headers={"idempotency-key": "kf"})
    assert await r.get(keys.idem("kf")) is None and await reserved(r) == 0 and not list(client.tmp.iterdir())
    resp = await client.post("/jobs", content=pdf_bytes(2), headers={"idempotency-key": "kf"})
    assert resp.status_code == 202 and await r.get(keys.idem("kf")) == resp.json()["job_id"]


async def test_loser_arrives_mid_commit(client, r, monkeypatch):
    from redis.asyncio.client import Pipeline
    orig, calls = Pipeline.execute, []

    async def slow_first(self, *a, **k):
        calls.append(1)
        if len(calls) == 1:
            await asyncio.sleep(0.4)  # first request is paused right before EXEC
        return await orig(self, *a, **k)

    monkeypatch.setattr(Pipeline, "execute", slow_first)
    h = {"idempotency-key": "km"}
    t1 = asyncio.create_task(client.post("/jobs", content=pdf_bytes(3), headers=h))
    await asyncio.sleep(0.15)
    r2 = await client.post("/jobs", content=pdf_bytes(3), headers=h)
    r1 = await t1
    assert r1.status_code == r2.status_code == 202 and r1.json() == r2.json() and r1.json()["job_id"]
    jid = r1.json()["job_id"]
    assert [k async for k in r.scan_iter("job:*")] == [keys.job(jid)]
    assert await r.xlen(keys.Q_LAYOUT_HI) == 1
    assert [p.name for p in client.tmp.iterdir()] == [f"{jid}.bin"] and await reserved(r) == 3


def big_png(w=8000, h=7000):
    b = io.BytesIO()
    Image.new("L", (w, h)).save(b, "PNG")  # 56 MP of zeros: compresses to ~50 KB
    return b.getvalue()


async def test_pixel_bomb_png_422(client, r):
    resp = await client.post("/jobs", content=big_png())
    assert resp.status_code == 422 and resp.json()["detail"].startswith("unreadable png")
    assert await reserved(r) == 0


async def test_counter_start_failure_503_releases(client, r, monkeypatch):
    c = app.state.counter
    await c.stop()  # the next count must respawn the child...

    async def no_start():
        raise RuntimeError("page counter child failed to start")  # ...and the respawn fails (pagecount.py)
    monkeypatch.setattr(c, "start", no_start)
    resp = await client.post("/jobs", content=pdf_bytes(2))
    assert resp.status_code == 503 and resp.headers["retry-after"] == "1"
    assert resp.json()["detail"] == "page counter unavailable"
    assert await reserved(r) == 0 and not list(client.tmp.iterdir())


async def test_release_retried_across_a_redis_blip(client, r, monkeypatch):
    """The error-path release rides out a short outage instead of leaking 100 pages of admission."""
    from redis.exceptions import ConnectionError as RedisConnectionError
    s = app.state.scripts
    real, calls = s.release, []

    async def flaky(*a):
        calls.append(a)
        if len(calls) <= 3:
            raise RedisConnectionError("restarting")
        return await real(*a)
    monkeypatch.setattr(s, "release", flaky)
    monkeypatch.setattr(ingest, "RELEASE_GAP_S", 0.01)
    resp = await client.post("/jobs", content=b"%PDF-1.4 not a pdf")
    assert resp.status_code == 422
    assert len(calls) == 4 and await reserved(r) == 0 and int(await r.get(keys.RESERVED_BYTES) or 0) == 0


async def test_release_gives_up_after_bounded_retries(client, r, monkeypatch):
    from redis.exceptions import ConnectionError as RedisConnectionError
    calls = []

    async def down(*a):
        calls.append(a)
        raise RedisConnectionError("down")
    monkeypatch.setattr(app.state.scripts, "release", down)
    monkeypatch.setattr(ingest, "RELEASE_GAP_S", 0.001)
    resp = await client.post("/jobs", content=b"%PDF-1.4 not a pdf")
    assert resp.status_code == 503 and len(calls) == ingest.RELEASE_TRIES  # bounded, then surfaced as 503
    assert await reserved(r) == 100  # the leak ARCHITECTURE documents: the reservation stays held
