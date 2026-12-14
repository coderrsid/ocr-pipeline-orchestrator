"""CER / WER: Levenshtein over characters / whitespace tokens, divided by max(1, len(gt))."""
from rapidfuzz.distance import Levenshtein


def cer_parts(pred: str, gt: str) -> tuple[int, int]:
    return Levenshtein.distance(pred, gt), len(gt)


def wer_parts(pred: str, gt: str) -> tuple[int, int]:
    p, g = pred.split(), gt.split()
    return Levenshtein.distance(p, g), len(g)


def _ratio(parts: tuple[int, int]) -> float:
    return parts[0] / max(1, parts[1])


def cer(pred: str, gt: str) -> float:
    return _ratio(cer_parts(pred, gt))


def wer(pred: str, gt: str) -> float:
    return _ratio(wer_parts(pred, gt))
