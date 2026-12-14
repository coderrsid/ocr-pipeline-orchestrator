"""Eval fixtures (spec §20a G3): ground truth from the mock's /truth, predicted = seeded perturbations of it.

  python -m bench.gen_eval_fixtures [--mock http://localhost:8001]   -> fixtures/eval/<name>.json

Each fixture is {perturbation, predicted, ground_truth, expected_ranges}. The ranges are derived from the
perturbation actually applied (characters substituted, words touched, the moved block's size and text, the
jittered boxes' own IoU), using the metric definitions in app/evalx, without calling the scorer; see bounds().
History: the first version used hand-picked ranges that were widened after seeing scorer output; this
derivation replaced them. tests/test_eval_fixtures.py checks /evaluate lands inside them.
"""
import argparse
import copy
import json
import random
import string

import httpx

from bench.run import MOCK, ROOT

OUT = ROOT / "fixtures" / "eval"
PAGES = 3
SLACK = 0.9  # lower bounds: a substitution can occasionally be absorbed by a cheaper alignment
CASES = {  # name: (typo rate, max bbox jitter px, moved blocks per page)
    "identity": (0.0, 0, 0),
    "typos3_jitter5_move1": (0.03, 5, 1),
    "typos10_jitter2": (0.10, 2, 0),
}


def walk(node):
    """Pre-order, the scorer's reading order."""
    st = [node]
    while st:
        n = st.pop()
        yield n
        st.extend(reversed(n["children"]))


def text_of(node):
    return " ".join(n["text"] for n in walk(node) if n.get("text"))


def typo(text, rate, r):
    # substitutions only (never spaces): word count is kept, and each changed char costs exactly one edit
    return "".join(r.choice(string.ascii_lowercase.replace(c.lower(), "")) if c != " " and r.random() < rate else c
                   for c in text)


def perturb(page, rate, jitter, moves, r):
    p, moved = copy.deepcopy(page), []
    for n in walk(p):
        if n.get("text"):
            n["text"] = typo(n["text"], rate, r)
        if jitter and n.get("bbox"):
            n["bbox"] = [max(0, v + r.randint(-jitter, jitter)) for v in n["bbox"]]
    for _ in range(moves):  # one top-level block moves to another position in the reading order
        kids = p["children"]
        j = r.randrange(len(kids))
        moved.append(kids[j]["id"])
        kids.insert(r.choice([i for i in range(len(kids)) if i != j]), kids.pop(j))
    return p, moved


def box_iou(a, b):
    ix = max(0, min(a[0] + a[2], b[0] + b[2]) - max(a[0], b[0]))
    iy = max(0, min(a[1] + a[3], b[1] + b[3]) - max(a[1], b[1]))
    inter = ix * iy
    union = a[2] * a[3] + b[2] * b[3] - inter
    return inter / union if union > 0 else 0.0


def bounds(gt_pages, pred_pages, moved):
    """Expected [lo, hi] per metric from what was changed (ids are stable across the perturbation).

    CER = Levenshtein(pred text, gt text) / len(gt text), text = node texts joined in reading order.
      Substitutions S cost exactly S when nothing moved. A moved block of L chars (plus its separator) costs at
      most delete + insert = 2(L+1) on top, and may absorb the typos inside it, so
      lo = SLACK * (S - S_in_moved) / T and hi = (S + 2 * (L+1)) / T.
    WER is the same over whitespace tokens: W = words with >= 1 substitution, Wm = words in the moved block.
    IoU mean (Hungarian, maximised): moving a block does not move its box, so the identity assignment (each box
      with its own jittered copy) is feasible: lo = its mean IoU. Other pairings can only add a little where
      jittered neighbours overlap: hi = lo + 0.02. f1 lo = the share of own pairs with IoU >= 0.5.
    TEDS-S (structure): a moved block costs at most deleting and re-inserting its subtree, 2 * size, and can
      cost 0 when it jumps over blocks of the same shape; if the type-only tree did change, at least one edit is
      needed: [1 - 2 * size_moved / N, 1 - 1/N]. TEDS adds at most 1 per table cell whose text changed
      (normalised Levenshtein <= 1) and never exceeds TEDS-S.
    Remaining width, by design: the lower CER/WER bounds give the move no credit, because a block of words from
    the mock's 18-word vocabulary can re-align against neighbouring text far below 2(L+1), and no closed-form
    floor holds. The typo-only fixture (no move) is the tight CER/WER check: there its range is [0.9 S/T, S/T].
    """
    S = Sm = T = W = Wm_err = Wm = N = cells = 0
    move_cost = 0
    own, tp, nbox = [], 0, 0
    for g, p, mv in zip(gt_pages, pred_pages, moved):
        pn = {n["id"]: n for n in walk(p)}
        in_moved = {n["id"] for m in mv for n in walk(pn[m])}
        T += len(text_of(g))
        for n in walk(g):
            N += 1
            q = pn[n["id"]]
            if n.get("text"):
                s = sum(a != b for a, b in zip(n["text"], q["text"]))
                w = sum(a != b for a, b in zip(n["text"].split(), q["text"].split()))
                S, W = S + s, W + w
                if n["id"] in in_moved:
                    Sm, Wm_err, Wm = Sm + s, Wm_err + w, Wm + len(n["text"].split())
                cells += n["type"] == "cell" and s > 0
            if n.get("bbox"):
                v = box_iou(q["bbox"], n["bbox"])
                own.append(v)
                tp += v >= 0.5
                nbox += 1
        for m in mv:
            L = len(text_of(pn[m]))
            move_cost += 2 * (L + 1)
    moved_size = sum(1 for g, p, mv in zip(gt_pages, pred_pages, moved)
                     for m in mv for _ in walk({n["id"]: n for n in walk(p)}[m]))
    nwords = sum(len(text_of(g).split()) for g in gt_pages)
    iou_lo = sum(own) / max(1, nbox)
    teds_s_lo = 1 - 2 * moved_size / N
    shape = lambda n: [n["type"], [shape(c) for c in n["children"]]]  # noqa: E731
    teds_s_hi = 1 if all(shape(g) == shape(p) for g, p in zip(gt_pages, pred_pages)) else 1 - 1 / N
    r6 = lambda x: round(x, 6)  # noqa: E731
    return {
        "cer": [r6(SLACK * (S - Sm) / T), r6((S + move_cost) / T)],
        "wer": [r6(SLACK * (W - Wm_err) / nwords), r6((W + 2 * Wm) / nwords)],
        "iou.mean": [r6(iou_lo - 1e-6), r6(min(1.0, iou_lo + 0.02))],
        "iou.f1": [r6(tp / max(1, nbox)), 1],
        "teds_s": [r6(teds_s_lo), r6(teds_s_hi)],
        "teds": [r6(teds_s_lo - cells / N), r6(teds_s_hi)],
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mock", default=MOCK)
    a = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    gt_pages = []
    for i in range(1, PAGES + 1):
        page = httpx.get(f"{a.mock}/truth/evaldoc:{i}", timeout=5).raise_for_status().json()
        page["page"] = i
        gt_pages.append(page)
    gt = {"type": "document", "children": gt_pages}
    for seed, (name, (rate, jitter, moves)) in enumerate(CASES.items()):
        r = random.Random(seed)
        pred_pages, moved = zip(*(perturb(p, rate, jitter, moves, r) for p in gt_pages))
        pred = {"type": "document", "children": list(pred_pages)}
        params = {"typo_rate": rate, "bbox_jitter_px": jitter, "moved_nodes_per_page": moves, "seed": seed,
                  "moved_ids": list(moved)}
        (OUT / f"{name}.json").write_text(json.dumps({
            "perturbation": params, "predicted": pred, "ground_truth": gt,
            "expected_ranges": bounds(gt_pages, pred_pages, moved)}, indent=1) + "\n")
        print(f"wrote {OUT / name}.json")


if __name__ == "__main__":
    main()
