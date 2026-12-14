import random
import time

import pytest
from pydantic import ValidationError

from app.evalx import ted
from app.evalx.schema import Node
from app.mock.content import truth_for


def N(type_, *children, text=None):
    return Node(type=type_, text=text, children=list(children))


def size(t):
    return 1 + sum(size(c) for c in t.children)


def bushy(n, rnd):  # random wide-and-shallow tree, like a page of blocks/tables/rows/cells
    root = N("page")
    nodes = [root]
    while len(nodes) < n:
        c = N(rnd.choice(["paragraph", "table", "kv", "heading", "row", "cell"]))
        rnd.choice(nodes[: max(1, len(nodes) // 2)]).children.append(c)
        nodes.append(c)
    return root


def chain(n):
    t = N("leaf")
    for _ in range(n - 1):
        t = N("node", t)
    return t


def caterpillar(n):  # spine with a leaf hung on the left of every level: worst case for left paths
    t = N("leaf")
    while size(t) < n:
        t = N("node", N("leaf"), t)
    return t


def zigzag(n):  # leaf alternates sides, so both left and right decompositions are expensive
    t, flip = N("leaf"), False
    while size(t) < n:
        t = N("node", *([N("leaf"), t] if flip else [t, N("leaf")]))
        flip = not flip
    return t


def test_zhang_shasha_paper_example():
    f = N("f", N("d", N("a"), N("c", N("b"))), N("e"))
    g = N("f", N("c", N("d", N("a"), N("b"))), N("e"))
    assert ted.distance(f, g) == 2


def test_identity_zero():
    t = bushy(50, random.Random(3))
    assert ted.distance(t, t) == 0
    assert ted.teds(t, t, text=True) == 1.0


def test_one_relabel_one():
    a = N("a", N("b"), N("c", N("d")))
    assert ted.distance(a, N("a", N("b"), N("x", N("d")))) == 1
    assert ted.distance(a, N("a", N("b"), N("c", N("d"), N("e")))) == 1  # one insert


def test_mirror_invariant_200_random_pairs():
    r = random.Random(7)
    for _ in range(200):
        a, b = bushy(30, r), bushy(30, r)
        left = ted._zhang_shasha(a, b, text=True, right=False)
        assert left == ted._zhang_shasha(a, b, text=True, right=True)


def test_strategy_picks_cheaper_side():
    t = caterpillar(101)
    left = ted._side_cost(t, right=False) ** 2
    right = ted._side_cost(t, right=True) ** 2
    assert right < left and ted.cost(t, t) == right


def test_teds_cell_text_cost():
    a = N("table", N("row", N("cell", text="abcdefghij")))
    b = N("table", N("row", N("cell", text="abcdefghiX")))
    assert ted.distance(a, b) == pytest.approx(0.1)
    assert ted.distance(a, b, text=False) == 0
    assert ted.teds(a, b, text=True) == pytest.approx(1 - 0.1 / 3)
    assert ted.teds(a, b, text=False) == 1.0


def test_text_ignored_outside_cells():
    assert ted.distance(N("paragraph", text="abc"), N("paragraph", text="xyz")) == 0


def test_guard_rejects_zigzag_200():
    t = zigzag(200)
    assert ted.cost(t, t) > 2e7
    with pytest.raises(ted.TooExpensive) as e:
        ted.distance(t, t)
    assert e.value.cost == ted.cost(t, t)


def _p99_ms(fn, runs=50):
    fn()  # warm-up
    ts = []
    for _ in range(runs):
        s = time.perf_counter()
        fn()
        ts.append((time.perf_counter() - s) * 1000)
    ts.sort()
    return ts[int(0.99 * (runs - 1))]


@pytest.mark.parametrize("shape", ["bushy", "chain", "caterpillar", "zigzag"])
def test_latency_50_nodes(shape):
    r = random.Random(11)
    make = {"bushy": lambda: bushy(50, r), "chain": lambda: chain(50),
            "caterpillar": lambda: caterpillar(50), "zigzag": lambda: zigzag(50)}[shape]
    a, b = make(), make()
    assert 49 <= size(a) <= 51
    p99 = _p99_ms(lambda: ted.distance(a, b))
    print(f"\n{shape} 50: p99 {p99:.2f} ms, cost {ted.cost(a, b)}")
    assert p99 < 100


def test_caterpillar_500_under_1s():
    t = caterpillar(500)
    s = time.perf_counter()
    assert ted.distance(t, t) == 0
    ms = (time.perf_counter() - s) * 1000
    print(f"\ncaterpillar 500: {ms:.1f} ms, cost {ted.cost(t, t)}")
    assert ms < 1000


def test_schema_accepts_truth_and_ignores_extra_fields():
    page = Node.model_validate(truth_for("job:1"))
    assert page.type == "page" and page.page == 1 and page.children
    assert not hasattr(page, "template")
    doc = Node.model_validate({"type": "document", "children": [truth_for("a:1"), truth_for("a:2")]})
    assert ted.distance(doc, doc) == 0


def test_schema_limits():
    with pytest.raises(ValidationError, match="pages"):
        Node.model_validate({"type": "document", "children": [{"type": "page"}] * 201})
    flat = {"type": "page", "children": [{"type": "paragraph"}] * 500}  # 501 nodes incl. page
    with pytest.raises(ValidationError, match="nodes"):
        Node.model_validate(flat)
    Node.model_validate({"type": "page", "children": [{"type": "paragraph"}] * 499})
