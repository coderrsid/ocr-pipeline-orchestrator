"""CER / WER: Levenshtein over characters / whitespace tokens, divided by max(1, len(gt))."""
from rapidfuzz.distance import Levenshtein


def cer(pred: str, gt: str) -> float:
    return Levenshtein.distance(pred, gt) / max(1, len(gt))


def wer(pred: str, gt: str) -> float:
    p, g = pred.split(), gt.split()
    return Levenshtein.distance(p, g) / max(1, len(g))
