"""Eval fixtures (spec §20a G3): ground truth from the mock's /truth, predicted = seeded perturbations of it.

  python -m bench.gen_eval_fixtures [--mock http://localhost:8001]   -> fixtures/eval/<name>.json

Each fixture is {predicted, ground_truth, expected_ranges}; ranges are set from what each perturbation does
(e.g. 3% character substitutions -> CER ~0.03), not from running the scorer, and tests/test_eval_fixtures.py
checks /evaluate lands inside them.
"""
import argparse
import copy
import json
import random
import string
from pathlib import Path

import httpx

from bench.run import MOCK, ROOT

OUT = ROOT / "fixtures" / "eval"
PAGES = 3
# name: (typo rate, max bbox jitter px, moved nodes per page, expected ranges as [lo, hi]). Why these ranges:
# CER ~ typo rate, but CER/WER run over reading-order text, so a moved block costs up to ~2x its length;
# a word of ~6 letters carries >= 1 typo with p ~ 1-(1-rate)^6; TEDS reads text only in table cells (PubTabNet
# convention), so typos barely move it; one moved block costs about 2 x its subtree size out of ~25 nodes/page.
CASES = {
    "identity": (0.0, 0, 0, {"cer": [0, 0], "wer": [0, 0], "iou.mean": [1, 1], "iou.f1": [1, 1],
                             "teds": [1, 1], "teds_s": [1, 1]}),
    "typos3_jitter5_move1": (0.03, 5, 1, {"cer": [0.01, 0.35], "wer": [0.05, 0.5], "iou.mean": [0.6, 0.97],
                                          "iou.f1": [0.8, 1], "teds": [0.8, 0.995], "teds_s": [0.8, 0.995]}),
    "typos10_jitter2": (0.10, 2, 0, {"cer": [0.06, 0.15], "wer": [0.25, 0.7], "iou.mean": [0.8, 0.99],
                                     "iou.f1": [0.95, 1], "teds": [0.95, 0.999], "teds_s": [1, 1]}),
}


def walk(node):
    st = [node]
    while st:
        n = st.pop()
        yield n
        st.extend(n["children"])


def typo(text, rate, r):
    # substitutions only (never spaces), so word count is kept and CER ~ rate
    return "".join(r.choice(string.ascii_lowercase.replace(c.lower(), "")) if c != " " and r.random() < rate else c
                   for c in text)


def perturb(page, rate, jitter, moves, r):
    p = copy.deepcopy(page)
    for n in walk(p):
        if n.get("text"):
            n["text"] = typo(n["text"], rate, r)
        if jitter and n.get("bbox"):
            n["bbox"] = [max(0, v + r.randint(-jitter, jitter)) for v in n["bbox"]]
    for _ in range(moves):  # one block moves to another position in the reading order
        kids = p["children"]
        j = r.randrange(len(kids))
        kids.insert(r.choice([i for i in range(len(kids)) if i != j]), kids.pop(j))
    return p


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
    for seed, (name, (rate, jitter, moves, ranges)) in enumerate(CASES.items()):
        r = random.Random(seed)
        pred = {"type": "document", "children": [perturb(p, rate, jitter, moves, r) for p in gt_pages]}
        params = {"typo_rate": rate, "bbox_jitter_px": jitter, "moved_nodes_per_page": moves, "seed": seed}
        (OUT / f"{name}.json").write_text(json.dumps({"perturbation": params, "predicted": pred, "ground_truth": gt,
                                                      "expected_ranges": ranges}, indent=1) + "\n")
        print(f"wrote {OUT / name}.json")


if __name__ == "__main__":
    main()
