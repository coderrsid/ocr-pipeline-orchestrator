import copy
import json
from concurrent.futures import ThreadPoolExecutor

import httpx
import numpy as np
import pytest
import pytest_asyncio

from app.api import evaluate as ev
from app.api.main import app
from app.evalx import iou, text
from app.mock import content


def test_cer_wer_known_values():
    assert text.cer("helo", "hello") == 0.2
    assert text.wer("the cat", "the cat sat") == pytest.approx(1 / 3)


def test_iou_matrix_known():
    a = np.array([[0, 0, 10, 10]])
    g = np.array([[0, 0, 10, 10], [20, 20, 5, 5], [5, 0, 10, 10]])
    assert iou.matrix(a, g)[0].tolist() == pytest.approx([1.0, 0.0, 1 / 3])


def test_hungarian_beats_greedy():
    pred = np.array([[0, 0, 10, 1], [0, 0, 9, 1]], float)
    gt = np.array([[0, 0, 9.5, 1], [5, 0, 10, 1]], float)
    m = iou.matrix(pred, gt)
    greedy = m[0, 0] + m[1, 1]  # A takes its best (X, .95), leaving B with Y
    best = iou.match(pred, gt).mean_over_gt * 2
    assert best == pytest.approx(m[0, 1] + m[1, 0])
    assert best > greedy


def test_empty_inputs_no_division_errors():
    e, b = np.zeros((0, 4)), np.array([[0, 0, 1, 1]], float)
    assert tuple(iou.match(e, e)[:4]) == (1.0, 1.0, 1.0, 1.0)
    assert tuple(iou.match(e, b)[:4]) == (0.0,) * 4 and tuple(iou.match(b, e)[:4]) == (0.0,) * 4
    assert text.cer("", "") == 0 and text.wer("", "") == 0 and text.cer("a", "") == 1


def doc(*pages):
    return {"type": "document", "children": list(pages)}


def page(n, texts=("hello world",)):
    return {"type": "page", "page": n, "children": [
        {"type": "paragraph", "text": t, "bbox": [0, 20 * i, 100, 20], "children": []} for i, t in enumerate(texts)]}


@pytest_asyncio.fixture
async def client():
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        yield c


async def post(client, p, g):
    return await client.post("/evaluate", json={"predicted": p, "ground_truth": g})


async def test_empty_trees_via_api(client):
    r = await post(client, doc(), doc())
    assert r.status_code == 200
    j = r.json()
    assert j["iou"]["mean"] == 1.0 and j["cer"] == 0 and j["teds"] == 1.0 and j["per_page"] == []
    r = await post(client, page(1, ()), page(1, ("a b",)))
    assert r.status_code == 200 and r.json()["cer"] == 1.0 and r.json()["iou"]["mean"] == 0.0


async def test_evaluate_endpoint_shape_and_determinism(client):
    gt = doc(page(2, ("alpha beta", "gamma")), page(1))
    pr = doc(page(1), page(2, ("alpha beto", "gamma")), page(3))  # out of order, one extra page
    a, b = (await post(client, pr, gt)).json(), (await post(client, pr, gt)).json()
    a.pop("elapsed_ms"), b.pop("elapsed_ms")
    assert a == b
    assert set(a) == {"cer", "wer", "iou", "ted", "teds", "teds_s", "per_page"}
    assert set(a["iou"]) == {"mean", "p@0.5", "r@0.5", "f1"}
    assert [p["page"] for p in a["per_page"]] == [1, 2, 3]
    assert a["per_page"][0]["ted"] == 0 and a["per_page"][2]["ted"] == 2.0  # extra page: full size
    assert 0 < a["cer"] < 0.6 and a["teds"] < 1


async def test_large_goes_to_pool_small_inline(client, monkeypatch):
    calls = []
    pool = ThreadPoolExecutor(1)
    monkeypatch.setattr(ev, "get_pool", lambda: calls.append(1) or pool)
    gt = doc(page(1, tuple(f"w{i} x" for i in range(49))))  # 50 nodes
    assert (await post(client, gt, gt)).status_code == 200 and calls == []
    monkeypatch.setattr(ev, "INLINE_COST", 0)
    r = await post(client, gt, gt)
    assert r.status_code == 200 and calls == [1] and r.json()["teds"] == 1.0
    monkeypatch.setattr(ev, "_sem", __import__("asyncio").Semaphore(0))  # saturated
    r = await post(client, gt, gt)
    assert r.status_code == 503 and r.headers["retry-after"] == "1"


async def test_422_on_guard(client):
    zig = lambda n: {"type": "page", "children": [{"type": "x" if i % 2 else "y", "children": []} for i in range(n)]}
    # 1) schema errors / bad root / bad json
    assert (await post(client, {"type": "paragraph"}, page(1))).status_code == 422
    assert (await post(client, {"type": "page", "children": "no"}, page(1))).status_code == 422
    assert (await client.post("/evaluate", content=b"{nope")).status_code == 422
    assert (await client.post("/evaluate", json={"predicted": page(1)})).status_code == 422
    # 2) caps -> 413
    assert (await post(client, doc(*[page(i) for i in range(201)]), page(1))).status_code == 413
    big = await client.post("/evaluate", content=b"x", headers={"content-length": str(ev.MAX_BODY + 1)})
    assert big.status_code == 413
    # 3) TooExpensive -> 422 with cost (guard forced low)
    from app.evalx import ted
    orig = ted.BUDGET
    ted.distance.__kwdefaults__["budget"] = 1
    try:
        r = await post(client, page(1, ("a", "b")), page(1, ("a", "c")))
    finally:
        ted.distance.__kwdefaults__["budget"] = orig
    assert r.status_code == 422 and r.json()["cost"] > 1


async def test_truth_vs_perturbed_prediction(client):
    gt_page = content.truth_for("job1:1")
    gt = doc(gt_page)
    pr = copy.deepcopy(gt)
    texts = [n for n in _nodes(pr) if n.get("text")]
    texts[0]["text"] = texts[0]["text"][:-3] + "xyz"
    texts[1]["bbox"] = [b + 3 for b in texts[1]["bbox"]]
    pr["children"][0]["children"].pop()  # drop the last block
    j = (await post(client, pr, gt)).json()
    assert 0 < j["cer"] < 0.5 and 0 < j["wer"] < 0.5
    assert 0.5 < j["iou"]["mean"] < 1 and j["iou"]["p@0.5"] == 1.0 and j["iou"]["r@0.5"] < 1
    assert 0.5 < j["teds"] < 1 and j["teds_s"] >= j["teds"]
    same = (await post(client, gt, gt)).json()
    assert (same["cer"], same["iou"]["mean"], same["ted"], same["teds"]) == (0, 1.0, 0, 1.0)


def _nodes(d):
    out, st = [], [d]
    while st:
        n = st.pop()
        out.append(n)
        st.extend(reversed(n["children"]))
    return out


def big_page(chars, n=1):
    return {"type": "page", "page": 1, "children": [
        {"type": "paragraph", "text": ("ab cd " * 5000)[:chars], "children": []} for _ in range(n)]}


@pytest.fixture
def real_pool(monkeypatch):
    monkeypatch.setattr(ev, "_sem", None)
    yield
    ev.shutdown_pool()


async def test_estimate_counts_text_work_and_routes_to_pool(client, monkeypatch):
    from app.evalx import score
    from app.evalx.schema import parse_tree
    p = big_page(10_000, 7)  # 70k chars
    assert score.estimate(parse_tree(p), parse_tree(p)) > 2e6  # the old TED-only estimate was ~10
    calls, pool = [], ThreadPoolExecutor(1)
    monkeypatch.setattr(ev, "get_pool", lambda: calls.append(1) or pool)
    assert (await post(client, p, p)).status_code == 200 and calls == [1]


async def test_request_budget_422(client, monkeypatch):
    p = big_page(10_000, 15)  # 150k chars: ~3.5e8 work units
    r = await post(client, p, p)
    assert r.status_code == 422 and r.json()["cost"] > 2e8
    from app.evalx import score
    from app.evalx.schema import parse_tree
    with pytest.raises(Exception, match="work units"):  # evaluate() itself is bounded too (pool path)
        score.evaluate(parse_tree(p), parse_tree(p))


async def test_real_spawn_pool_roundtrip(client, monkeypatch, real_pool):
    monkeypatch.setattr(ev, "INLINE_COST", 0)
    gt, pr = doc(page(1, ("alpha beta", "gamma"))), doc(page(1, ("alpha beto", "gamma")))
    pooled = (await post(client, pr, gt)).json()
    monkeypatch.setattr(ev, "INLINE_COST", 2e5)
    inline = (await post(client, pr, gt)).json()
    pooled.pop("elapsed_ms"), inline.pop("elapsed_ms")
    assert pooled == inline and pooled["cer"] > 0


def slow_page(seed):
    import random
    r = random.Random(seed)
    return {"type": "page", "page": 1, "children": [
        {"type": "paragraph", "text": "".join(r.choice("abcdefghij") for _ in range(10_000)), "children": []}
        for _ in range(10)]}  # ~0.2 s of text Levenshtein, under the 2e8 budget


async def test_pool_timeout_kills_worker_and_503(client, monkeypatch, real_pool):
    from dataclasses import replace
    monkeypatch.setattr(ev, "INLINE_COST", 0)
    gt = doc(page(1))
    assert (await post(client, gt, gt)).status_code == 200  # warm: the timeout below is not spawn time
    proc = next(iter(ev._pool._processes.values()))
    monkeypatch.setattr(ev, "cfg", replace(ev.cfg, eval_timeout_s=0.05))
    r = await post(client, slow_page(1), slow_page(2))  # genuinely runs longer than the timeout
    assert r.status_code == 503 and r.headers["retry-after"] == "1" and ev._pool is None
    proc.join(5)
    assert not proc.is_alive()


async def test_busy_second_request_503_and_first_completes(client, monkeypatch, real_pool):
    import asyncio
    monkeypatch.setattr(ev, "INLINE_COST", 0)
    monkeypatch.setattr(ev, "ACQUIRE_S", 0.02)
    warm = doc(page(1))
    assert (await post(client, warm, warm)).status_code == 200
    pool = ev._pool
    first = asyncio.create_task(post(client, slow_page(1), slow_page(2)))
    while not ev.get_sem().locked():
        await asyncio.sleep(0.001)
    r2 = await post(client, warm, warm)
    assert r2.status_code == 503 and ev._pool is pool  # no kill under the running job
    r1 = await first
    assert r1.status_code == 200 and r1.json()["cer"] > 0.5


async def test_late_failure_does_not_kill_newer_pool(real_pool):
    old, new = ev.get_pool(), None
    ev.shutdown_pool()
    new = ev.get_pool()
    ev.shutdown_pool(only=old)  # stale handle: no-op
    assert ev._pool is new


async def test_broken_pool_503_then_recovers(client, monkeypatch, real_pool):
    import asyncio, os, signal
    monkeypatch.setattr(ev, "INLINE_COST", 0)
    gt = doc(page(1))
    assert (await post(client, gt, gt)).status_code == 200  # warm
    for p in ev._pool._processes.values():
        os.kill(p.pid, signal.SIGKILL)
    await asyncio.sleep(0.2)
    assert (await post(client, gt, gt)).status_code == 503
    assert (await post(client, gt, gt)).status_code == 200


async def test_big_body_parsed_in_pool(client, monkeypatch):
    seen = []
    pool = ThreadPoolExecutor(1)
    monkeypatch.setattr(ev, "get_pool", lambda: seen.append(1) or pool)
    monkeypatch.setattr(ev, "BIG_BODY", 50)
    gt = doc(page(1))
    assert (await post(client, gt, gt)).status_code == 200 and seen == [1]


async def test_hostile_bodies(client):
    assert (await client.post("/evaluate", content=b"[" * 200_000)).status_code == 422
    assert (await client.post("/evaluate", content=b"{}", headers={"content-length": "abc"})).status_code == 400
    nan = b'{"predicted":{"type":"page","bbox":[NaN,0,1,1]},"ground_truth":{"type":"page"}}'
    assert (await client.post("/evaluate", content=nan)).status_code == 422
    neg = {"type": "page", "bbox": [0, 0, -1, 1]}
    assert (await post(client, neg, page(1))).status_code == 422


def test_unnumbered_page_does_not_displace_numbered():
    from app.evalx import score
    from app.evalx.schema import parse_tree
    d = parse_tree(doc({"type": "page", "children": []}, page(1), page(2)))
    got = score.pages_of(d)
    assert got[1].page == 1 and got[2].page == 2 and got[3].page is None


async def test_global_buffer_bound_503_and_released(client, monkeypatch):
    """Bodies buffered by all /evaluate requests together are bounded (no unbounded buffer)."""
    small = doc(page(1))
    monkeypatch.setattr(ev, "BUFFER_CAP", 10)
    resp = await post(client, small, small)
    assert resp.status_code == 503 and resp.headers["retry-after"] == "1"
    assert ev._buffered == 0  # a refused request gives back what it had charged
    monkeypatch.setattr(ev, "BUFFER_CAP", 2 * ev.MAX_BODY)
    assert (await post(client, small, small)).status_code == 200 and ev._buffered == 0
