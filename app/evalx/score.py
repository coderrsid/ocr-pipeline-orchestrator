"""evaluate(pred, gt): CER/WER, IoU and tree edit distance, per page and for the document (spec §14).

Pages are aligned by their `page` field (position when absent or repeated); a page present on one side only
costs its full size in TED and counts all its text/boxes as errors. Pure and deterministic.
"""
import json
import time

import numpy as np
from pydantic import ValidationError

from app.core.settings import settings
from app.evalx import iou, ted, text
from app.evalx.schema import Node, TreeTooLarge, parse_tree


def pages_of(root: Node) -> dict[int, Node]:
    """Explicit `page` numbers win (first occurrence); unnumbered or repeated pages fill the free slots."""
    pages: dict[int, Node] = {}
    rest = []
    for i, p in enumerate([root] if root.type == "page" else root.children):
        if p.page is not None and p.page not in pages:
            pages[p.page] = p
        else:
            rest.append((i + 1, p))
    for pos, p in rest:
        while pos in pages:
            pos += 1
        pages[pos] = p
    return pages


def align(pred: Node, gt: Node) -> list[tuple[int, Node | None, Node | None]]:
    a, b = pages_of(pred), pages_of(gt)
    return [(k, a.get(k), b.get(k)) for k in sorted(a.keys() | b.keys())]


def _walk(p: Node | None) -> list[Node]:
    out, stack = [], [p] if p else []
    while stack:  # pre-order = reading order
        n = stack.pop()
        out.append(n)
        stack.extend(reversed(n.children))
    return out


def estimate(pred: Node, gt: Node) -> int:
    """O(n) work estimate for the whole request: TED runs twice (teds, teds_s) plus the bit-parallel
    (64 chars per word) text Levenshtein over characters and tokens. Drives inline-vs-pool and the budget."""
    total = 0
    for _, p, g in align(pred, gt):
        if p and g:
            pt, gt_ = _text(_walk(p)), _text(_walk(g))
            pw, gw = len(pt.split()), len(gt_.split())
            total += 2 * ted.cost(p, g) + -(-len(pt) // 64) * len(gt_) + -(-pw // 64) * gw
    return total


def _text(nodes: list[Node]) -> str:
    return " ".join(n.text for n in nodes if n.text)


def _boxes(nodes: list[Node]) -> np.ndarray:
    return np.array([n.bbox for n in nodes if n.bbox], dtype=float).reshape(-1, 4)


def _r(x: float) -> float:
    return round(float(x), 6)


def _ratio(d: float, size: int) -> float:
    return max(0.0, 1 - d / max(1, size))


def evaluate(pred: Node, gt: Node, budget: float | None = None) -> dict:
    t0 = time.perf_counter()
    budget = settings.eval_budget if budget is None else budget
    if (work := estimate(pred, gt)) > budget:
        raise ted.TooExpensive(work, budget, "work units")
    per_page = []
    dc = lc = dw = lw = 0
    ted_sum = teds_s_sum = 0.0
    size_p = size_g = 0
    ious = []
    for k, p, g in align(pred, gt):
        pn, gn = _walk(p), _walk(g)
        pt, gt_ = _text(pn), _text(gn)
        (c, nc), (w, nw) = text.cer_parts(pt, gt_), text.wer_parts(pt, gt_)
        dc, lc, dw, lw = dc + c, lc + nc, dw + w, lw + nw
        m = iou.match(_boxes(pn), _boxes(gn))
        ious.append(m)
        if p and g:
            d, ds = ted.distance(p, g, text=True), ted.distance(p, g, text=False)
        else:  # missing/extra page: its full size
            d = ds = float(len(pn) + len(gn))
        ted_sum, teds_s_sum = ted_sum + d, teds_s_sum + ds
        size_p, size_g = size_p + len(pn), size_g + len(gn)
        per_page.append({"page": k, "cer": _r(c / max(1, nc)), "wer": _r(w / max(1, nw)),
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


def run_bytes(raw: bytes, inline_limit: float | None = None) -> tuple:
    """Whole request from raw JSON bytes -> picklable tagged tuple (TooExpensive does not survive pickling).

    Tags: ok(result) | pool (estimate >= inline_limit; nothing computed) | expensive(cost, msg) |
    toolarge(msg) | bad(detail). One parse; this is also the pool entry point, so big bodies never parse
    on the API event loop."""
    try:
        body = json.loads(raw)
        if not isinstance(body, dict) or "predicted" not in body or "ground_truth" not in body:
            raise ValueError("body must be an object with predicted and ground_truth")
        pred, gt = parse_tree(body["predicted"]), parse_tree(body["ground_truth"])
        work = estimate(pred, gt)
        if work > settings.eval_budget:
            raise ted.TooExpensive(work, settings.eval_budget, "work units")
        if inline_limit is not None and work >= inline_limit:
            return ("pool",)
        return "ok", evaluate(pred, gt)
    except TreeTooLarge as e:
        return "toolarge", str(e)
    except ted.TooExpensive as e:
        return "expensive", e.cost, str(e)
    except ValidationError as e:
        return "bad", [{"loc": list(x["loc"]), "msg": x["msg"]} for x in e.errors()]
    except (ValueError, RecursionError) as e:  # includes bad JSON
        return "bad", str(e) or "invalid JSON"
