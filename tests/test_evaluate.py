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
