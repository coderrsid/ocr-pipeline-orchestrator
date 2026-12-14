"""Ordered tree edit distance: Zhang-Shasha with a left/right path-strategy choice (a simplified APTED).

Costs: insert 1, delete 1, rename 0 for the same `type` else 1; two `cell` nodes rename at the normalised
Levenshtein distance of their texts when `text=True` (TEDS), or by type alone when `text=False` (TEDS-S).

Strategy. Zhang-Shasha always decomposes along leftmost paths. It fills one forest-distance table per pair
of keyroots, so its work is exactly cost_left(T1) * cost_left(T2), where cost_left(T) is the sum of the
subtree sizes of T's keyroots. A tree whose left paths are short (a "caterpillar": a leaf hung on the left
of every spine node) makes that quartic -- 306 s at 500 nodes in the spike. Ordered TED is unchanged when
both trees are mirrored, so mirroring is the right-path decomposition for free: we price both sides in O(n)
(`cost`) and run the cheaper one (caterpillar 500: 306 s -> under 0.1 s).

Guard. Before any table is allocated, `distance` raises TooExpensive when
  - the cheaper decomposition exceeds `budget` DP cells (default 2e7): shapes bad on both sides, e.g. a
    "zigzag" spine of 200 nodes, which bounds time;
  - n1 * n2 exceeds MAX_CELLS (1e6): the tables take <= 3 * 8 * n1 * n2 bytes <= 24 MB, which bounds memory.
    A page (<= 500 nodes) always fits; whole documents are compared page by page by the caller;
  - with text, the cell-text Levenshtein work (sum of cell chars T1 * T2 / 64, rapidfuzz is bit-parallel)
    exceeds `budget`. Schema caps (10k chars per node, 1M per tree) bound the inputs; this bounds the work.

Complexity: time O(n1 * n2 * min(d1, l1) * min(d2, l2)) for depth d and leaf count l; space O(n1 * n2)
(tree-distance, forest-distance and rename tables). Document trees are shallow and bushy, so this is close
to O(n1 * n2) in practice. Full APTED (optimal path choice per subtree) is the named upgrade.
"""
import numpy as np
from rapidfuzz.distance import Levenshtein
from rapidfuzz.process import cdist

from app.evalx.schema import Node

BUDGET = 2e7
MAX_CELLS = 1_000_000


class TooExpensive(ValueError):
    def __init__(self, cost: int, limit: float, what: str = "DP cells"):
        super().__init__(f"tree edit distance needs {cost} {what} > {limit:.0f}")
        self.cost = cost


def _postorder(root: Node, right: bool) -> tuple[list[Node], list[int], list[int]]:
    """Post-order nodes, the post-order index of each node's leftmost leaf (lmd), and the keyroots.

    right=True walks children right-to-left: the post-order of the mirrored tree, without copying it."""
    order, stack = [], [root]
    while stack:  # root-first walk visiting the last child first; reversed, it is the post-order
        n = stack.pop()
        order.append(n)
        stack.extend(reversed(n.children) if right else n.children)
    order.reverse()
    lmd, sizes = [], []  # a subtree is contiguous in post-order, so lmd = index - size + 1
    for i, n in enumerate(order):
        k = len(n.children)
        s = 1 + sum(sizes[-k:]) if k else 1
        del sizes[len(sizes) - k:]
        sizes.append(s)
        lmd.append(i - s + 1)
    keyroots = sorted({l: i for i, l in enumerate(lmd)}.values())  # highest node per leftmost leaf
    return order, lmd, keyroots


def _side_cost(t: Node, right: bool) -> int:
    _, lmd, kr = _postorder(t, right)
    return sum(i - lmd[i] + 1 for i in kr)


def _costs(t1: Node, t2: Node) -> tuple[int, int]:
    return _side_cost(t1, False) * _side_cost(t2, False), _side_cost(t1, True) * _side_cost(t2, True)


def cost(t1: Node, t2: Node) -> int:
    """DP cells the cheaper decomposition will fill. O(n); used for the guard and inline-vs-pool.

    Cell-text Levenshtein work is not included: it is guarded separately in `distance` and bounded by the
    schema caps (10k chars per node, 1M chars per tree)."""
    return min(_costs(t1, t2))


def _cell_chars(t: Node) -> int:
    n, stack = 0, [t]
    while stack:
        node = stack.pop()
        n += len(node.text or "") if node.type == "cell" else 0
        stack.extend(node.children)
    return n


def _rename(a: list[Node], b: list[Node], text: bool) -> np.ndarray:
    ta, tb = np.array([n.type for n in a]), np.array([n.type for n in b])
    ren = (ta[:, None] != tb[None, :]).astype(np.float64)
    if text:
        ca = [i for i, n in enumerate(a) if n.type == "cell"]
        cb = [j for j, n in enumerate(b) if n.type == "cell"]
        if ca and cb:
            ren[np.ix_(ca, cb)] = cdist([a[i].text or "" for i in ca], [b[j].text or "" for j in cb],
                                        scorer=Levenshtein.normalized_distance, dtype=np.float64)
    return ren


def _zhang_shasha(t1: Node, t2: Node, *, text: bool, right: bool) -> float:
    a, la, ka = _postorder(t1, right)
    b, lb, kb = _postorder(t2, right)
    # Tables live in numpy: one contiguous float64 block each, sized before the loop. The scalar DP goes
    # through per-row memoryviews, which yield plain Python floats instead of numpy scalars
    # (zigzag-50 p99 47 ms -> 30 ms, same memory).
    td_arr = np.zeros((len(a), len(b)))  # td[i][j]: distance between the subtrees rooted at i and j
    fd_arr = np.empty((len(a) + 1, len(b) + 1))  # forest distances, reused for every keyroot pair
    td = [memoryview(r) for r in td_arr]
    fd = [memoryview(r) for r in fd_arr]
    ren = [memoryview(r) for r in _rename(a, b, text)]
    for i in ka:
        li = la[i]
        for j in kb:
            lj = lb[j]
            rows, cols = i - li + 2, j - lj + 2  # forests a[li..i] x b[lj..j], plus the empty forest
            fd_arr[:rows, 0] = np.arange(rows)
            fd_arr[0, :cols] = np.arange(cols)
            for x in range(1, rows):
                ii = li + x - 1
                lii, fx, fp, tdi = la[ii], fd[x], fd[x - 1], td[ii]
                for y in range(1, cols):
                    jj = lj + y - 1
                    if lii == li and lb[jj] == lj:  # both forests are whole trees: also a tree distance
                        fx[y] = tdi[jj] = min(fp[y] + 1, fx[y - 1] + 1, fp[y - 1] + ren[ii][jj])
                    else:  # match the subtrees at ii and jj, reusing their tree distance
                        fx[y] = min(fp[y] + 1, fx[y - 1] + 1, fd[lii - li][lb[jj] - lj] + tdi[jj])
    return td[-1][-1]


def distance(t1: Node, t2: Node, *, text: bool = True, budget: float = BUDGET) -> float:
    cl, cr = _costs(t1, t2)
    if min(cl, cr) > budget:
        raise TooExpensive(min(cl, cr), budget)
    if (cells := t1.size() * t2.size()) > MAX_CELLS:
        raise TooExpensive(cells, MAX_CELLS, "table cells")
    if text and (work := _cell_chars(t1) * _cell_chars(t2) // 64) > budget:
        raise TooExpensive(work, budget, "text-distance steps")
    return _zhang_shasha(t1, t2, text=text, right=cr < cl)


def teds(t1: Node, t2: Node, *, text: bool) -> float:
    """Tree-edit-distance similarity (PubTabNet): 1 - TED / max(|T1|, |T2|)."""
    return max(0.0, 1 - distance(t1, t2, text=text) / max(t1.size(), t2.size()))
