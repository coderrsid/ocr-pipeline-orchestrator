import asyncio, random, time
import httpx, pytest
from app.mock import main as m
from app.mock.content import layout_for, vlm_for, truth_for


@pytest.fixture
async def c(monkeypatch):
    for ep in m.CFG:
        monkeypatch.setitem(m.CFG[ep], "lat", (0, 0))
    await m.reset()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=m.app), base_url="http://t") as cl:
        yield cl


def H(key, attempt=0):
    return {"Idempotency-Key": key, "X-Attempt": str(attempt)}


def find_key(p, want_fail0=True):
    for i in range(10000):
        k = f"j:{i}:vlm"
        if (random.Random(f"{k}:0").random() < p) == want_fail0 and random.Random(f"{k}:1").random() >= p:
            return k


async def test_same_key_computed_once(c, monkeypatch):
    monkeypatch.setitem(m.CFG["vlm"], "lat", (0.05, 0.05))
    monkeypatch.setitem(m.CFG["vlm"], "fail", 0)
    rs = await asyncio.gather(*[c.post("/v1/predict/vlm", headers=H("k:1:vlm")) for _ in range(2)])
    assert [r.status_code for r in rs] == [200, 200]
    s = (await c.get("/stats")).json()
    assert s["max_computed_per_key"] == 1 and s["computed_total"] == 1


async def test_failure_not_cached(c):
    k = find_key(0.05)
    r0 = await c.post("/v1/predict/vlm", headers=H(k, 0))
    r1 = await c.post("/v1/predict/vlm", headers=H(k, 1))
    assert (r0.status_code, r1.status_code) == (500, 200)
    assert (await c.get("/stats")).json()["computed"] == {k: 1}


async def test_detached_compute_survives_cancel(c, monkeypatch):
    monkeypatch.setitem(m.CFG["vlm"], "lat", (0.1, 0.1))
    monkeypatch.setitem(m.CFG["vlm"], "fail", 0)
    t = asyncio.create_task(c.post("/v1/predict/vlm", headers=H("k:2:vlm")))
    await asyncio.sleep(0.02)
    t.cancel()
    await asyncio.sleep(0)
    t0 = time.monotonic()
    r = await c.post("/v1/predict/vlm", headers=H("k:2:vlm"))
    assert r.status_code == 200
    assert time.monotonic() - t0 < 0.095  # joined the running compute (started ~20ms in), did not restart
    assert m.starts["k:2:vlm"] == 1
    s = (await c.get("/stats")).json()
    assert s["computed_total"] == 1 and s["max_computed_per_key"] == 1


async def test_bucket_429(c, monkeypatch):
    monkeypatch.setitem(m.CFG["vlm"], "fail", 0)
    rs = await asyncio.gather(*[c.post("/v1/predict/vlm", headers=H(f"b:{i}:vlm")) for i in range(11)])
    codes = [r.status_code for r in rs]
    assert codes.count(429) == 1 and codes.count(200) == 10
    assert rs[codes.index(429)].headers["retry-after"] == "1"


async def test_chaos_429_storm(c):
    await c.post("/chaos", params={"ep": "layout", "mode": "429_storm", "seconds": 5})
    r = await c.post("/v1/predict/layout", headers=H("s:1:layout"))
    assert r.status_code == 429
    assert (await c.get("/stats")).json()["served429"] == {"layout": 1}


def test_outputs_deterministic():
    assert layout_for("a:1:layout") == layout_for("a:1:layout")
    assert vlm_for("a:1:vlm") == vlm_for("a:1:vlm")
    assert truth_for("a:1") == truth_for("a:1")


def test_truth_matches_outputs():
    key = "a:1:vlm"
    t = truth_for(key)
    ids = set()
    def walk(n):
        ids.add(n["id"]); [walk(x) for x in n["children"]]
    walk(t)
    assert {b["id"] for b in vlm_for(key)["blocks"]} <= ids
    assert [b["id"] for b in layout_for(key)["blocks"]] == [b["id"] for b in vlm_for(key)["blocks"]]
    assert [b["id"] for b in layout_for(key)["blocks"]] == [n["id"] for n in t["children"]]


async def test_truth_endpoint(c):
    r = await c.get("/truth/a:1")
    assert r.json() == truth_for("a:1")


def test_layout_and_vlm_share_truth():
    lay = [b["id"] for b in layout_for("j:1:layout")["blocks"]]
    assert lay == [b["id"] for b in vlm_for("j:1:vlm")["blocks"]]
    ids = set()
    def walk(n):
        ids.add(n["id"]); [walk(x) for x in n["children"]]
    walk(truth_for("j:1"))
    assert set(lay) <= ids
    assert truth_for("j:1:layout") == truth_for("j:1:vlm") == truth_for("j:1")


async def test_chaos_validates_params(c):
    for p in ({"ep": "nope", "mode": "down"}, {"ep": "vlm", "mode": "nope"}, {"ep": "layout", "mode": "vlm_down"}):
        r = await c.post("/chaos", params={**p, "seconds": 1})
        assert r.status_code == 422, p
    assert not m.chaos


async def test_chaos_down_and_bad_body(c):
    await c.post("/chaos", params={"ep": "vlm", "mode": "vlm_down", "seconds": 5})
    assert (await c.post("/v1/predict/vlm", headers=H("d:1:vlm"))).status_code == 500
    assert (await c.post("/v1/predict/layout", headers=H("d:1:layout"))).status_code == 200  # other ep unaffected
    await c.post("/chaos", params={"ep": "layout", "mode": "down", "seconds": 5})
    assert (await c.post("/v1/predict/layout", headers=H("d:2:layout"))).status_code == 500
    await c.post("/chaos", params={"ep": "vlm", "mode": "bad_body", "seconds": 5})
    r = await c.post("/v1/predict/vlm", headers=H("d:3:vlm"))
    assert r.status_code == 200 and r.content == b'{"oops"'
    await c.post("/chaos", params={"ep": "vlm", "mode": "bad_body", "seconds": 0})  # expired: normal again
    assert (await c.post("/v1/predict/vlm", headers=H("d:4:vlm"))).content != b'{"oops"'
