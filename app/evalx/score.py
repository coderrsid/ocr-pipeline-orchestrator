"""evaluate(pred, gt): CER/WER, IoU and tree edit distance, per page and for the document (spec §14).

Pages are aligned by their `page` field (position when absent or repeated); a page present on one side only
costs its full size in TED and counts all its text/boxes as errors. Pure and deterministic.
"""
import time

import numpy as np
from rapidfuzz.distance import Levenshtein

from app.evalx import iou, ted
from app.evalx.schema import Node, parse_tree


def pages_of(root: Node) -> dict[int, Node]:
    pages: dict[int, Node] = {}
    for i, p in enumerate([root] if root.type == "page" else root.children):
        k = p.page if p.page is not None and p.page not in pages else i + 1
        while k in pages:
            k += 1
        pages[k] = p
    return pages


def align(pred: Node, gt: Node) -> list[tuple[int, Node | None, Node | None]]:
    a, b = pages_of(pred), pages_of(gt)
    return [(k, a.get(k), b.get(k)) for k in sorted(a.keys() | b.keys())]


def estimate(pred: Node, gt: Node) -> int:
    """O(n) DP-cell estimate for the whole request (inline vs pool)."""
    return sum(ted.cost(p, g) for _, p, g in align(pred, gt) if p and g)


def _walk(p: Node | None) -> list[Node]:
    out, stack = [], [p] if p else []
    while stack:  # pre-order = reading order
        n = stack.pop()
        out.append(n)
        stack.extend(reversed(n.children))
    return out


def _text(nodes: list[Node]) -> str:
    return " ".join(n.text for n in nodes if n.text)


def _boxes(nodes: list[Node]) -> np.ndarray:
    return np.array([n.bbox for n in nodes if n.bbox], dtype=float).reshape(-1, 4)


def _r(x: float) -> float:
    return round(float(x), 6)


def _ratio(d: float, size: int) -> float:
    return max(0.0, 1 - d / max(1, size))


def evaluate(pred: Node, gt: Node) -> dict:
    t0 = time.perf_counter()
    per_page = []
    dc = lc = dw = lw = 0
    ted_sum = teds_s_sum = 0.0
    size_p = size_g = 0
    ious = []
    for k, p, g in align(pred, gt):
        pn, gn = _walk(p), _walk(g)
        pt, gt_ = _text(pn), _text(gn)
        c = Levenshtein.distance(pt, gt_)
        w = Levenshtein.distance(pt.split(), gt_.split())
        dc, lc, dw, lw = dc + c, lc + len(gt_), dw + w, lw + len(gt_.split())
        m = iou.match(_boxes(pn), _boxes(gn))
        ious.append(m)
        if p and g:
            d, ds = ted.distance(p, g, text=True), ted.distance(p, g, text=False)
        else:  # missing/extra page: its full size
            d = ds = float(len(pn) + len(gn))
        ted_sum, teds_s_sum = ted_sum + d, teds_s_sum + ds
        size_p, size_g = size_p + len(pn), size_g + len(gn)
        per_page.append({"page": k, "cer": _r(c / max(1, len(gt_))), "wer": _r(w / max(1, len(gt_.split()))),
                         "iou": _r(m.mean_over_gt), "ted": _r(d), "teds": _r(_ratio(d, max(len(pn), len(gn))))})
    n_pred, n_gt = sum(m.n_pred for m in ious), sum(m.n_gt for m in ious)
    tp = sum(m.tp for m in ious)
    p_, r_, f1 = iou.prf(tp, n_pred, n_gt)
    mean = 1.0 if n_gt == n_pred == 0 else (0.0 if n_gt == 0 else sum(m.iou_sum for m in ious) / n_gt)
    size = max(size_p, size_g)
    return {"cer": _r(dc / max(1, lc)), "wer": _r(dw / max(1, lw)),
            "iou": {"mean": _r(mean), "p@0.5": _r(p_), "r@0.5": _r(r_), "f1": _r(f1)},
            "ted": _r(ted_sum), "teds": _r(_ratio(ted_sum, size)), "teds_s": _r(_ratio(teds_s_sum, size)),
            "per_page": per_page, "elapsed_ms": _r((time.perf_counter() - t0) * 1000)}


def evaluate_raw(pred: dict, gt: dict) -> tuple:
    """Pool entry point: raw dicts in, picklable tagged tuple out (TooExpensive does not survive pickling)."""
    try:
        return "ok", evaluate(parse_tree(pred), parse_tree(gt))
    except ted.TooExpensive as e:
        return "expensive", e.cost, str(e)
