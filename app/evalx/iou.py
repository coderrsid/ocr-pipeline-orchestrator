"""Box IoU: vectorised matrix, optimal one-to-one (Hungarian) matching. Boxes are [x, y, w, h]."""
from typing import NamedTuple

import numpy as np
from scipy.optimize import linear_sum_assignment

THRESHOLD = 0.5


class IouResult(NamedTuple):
    mean_over_gt: float
    precision: float
    recall: float
    f1: float
    iou_sum: float = 0.0  # raw counts, so per-page results aggregate exactly
    tp: int = 0
    n_pred: int = 0
    n_gt: int = 0


def matrix(pred: np.ndarray, gt: np.ndarray) -> np.ndarray:
    p, g = np.asarray(pred, float).reshape(-1, 4), np.asarray(gt, float).reshape(-1, 4)
    p1, p2 = p[:, None, :2], (p[:, :2] + p[:, 2:])[:, None]
    g1, g2 = g[None, :, :2], (g[:, :2] + g[:, 2:])[None]
    wh = np.clip(np.minimum(p2, g2) - np.maximum(p1, g1), 0, None)
    inter = wh[..., 0] * wh[..., 1]
    union = (p[:, 2] * p[:, 3])[:, None] + (g[:, 2] * g[:, 3])[None] - inter
    return np.divide(inter, union, out=np.zeros_like(inter), where=union > 0)


def prf(tp: int, n_pred: int, n_gt: int) -> tuple[float, float, float]:
    if n_pred == n_gt == 0:
        return 1.0, 1.0, 1.0
    p, r = tp / max(1, n_pred), tp / max(1, n_gt)
    return p, r, (2 * p * r / (p + r) if p + r else 0.0)


def match(pred: np.ndarray, gt: np.ndarray) -> IouResult:
    n, m = len(pred), len(gt)
    if n == m == 0:
        return IouResult(1.0, 1.0, 1.0, 1.0)
    if n == 0 or m == 0:
        return IouResult(0.0, 0.0, 0.0, 0.0, 0.0, 0, n, m)
    mat = matrix(pred, gt)
    rows, cols = linear_sum_assignment(mat, maximize=True)
    vals = mat[rows, cols]
    tp = int((vals >= THRESHOLD).sum())
    p, r, f1 = prf(tp, n, m)
    return IouResult(float(vals.sum()) / m, p, r, f1, float(vals.sum()), tp, n, m)
