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

from app.api import ingest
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
async def client(r, tmp_path, monkeypatch):
    monkeypatch.setattr(ingest, "cfg", replace(settings, data_dir=str(tmp_path)))
    app.state.r, app.state.scripts = r, Scripts(r)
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
    assert (await r.hgetall(keys.job(jid)))["total"] == "5"
    assert (client.tmp / f"{jid}.bin").read_bytes() == data


async def test_tiff_three_frames(client, r):
    resp = await client.post("/jobs", content=img_bytes("TIFF", 3))
    assert resp.status_code == 202
    assert (await r.hgetall(keys.job(resp.json()["job_id"])))["total"] == "3"


async def test_png_single_page(client, r):
    resp = await client.post("/jobs", content=img_bytes("PNG"))
    assert (await r.hgetall(keys.job(resp.json()["job_id"])))["total"] == "1"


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


async def test_over_200mb_413(client, r):
    def rss():
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (1 if sys.platform == "darwin" else 1024)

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
