"""Claim-check page extraction (§6): one page out of the spooled file, inline on the event loop (~ms, no threads)."""
import io
from collections import OrderedDict

import pikepdf
from PIL import Image

MAX_OPEN = 8
_open: "OrderedDict[str, pikepdf.Pdf | Image.Image]" = OrderedDict()  # touched only from the event loop (§10.5)


def _handle(path):
    h = _open.get(path)
    if h is None:
        with open(path, "rb") as f:
            pdf = f.read(4) == b"%PDF"
        h = _open[path] = pikepdf.open(path) if pdf else Image.open(path)
        while len(_open) > MAX_OPEN:
            _open.popitem(last=False)[1].close()
    _open.move_to_end(path)
    return h


def extract(path: str, page: int) -> bytes:
    """Page `page` (1-based) as a single-page PDF, or the image frame re-encoded as PNG."""
    h, b = _handle(path), io.BytesIO()
    if isinstance(h, pikepdf.Pdf):
        out = pikepdf.new()
        out.pages.append(h.pages[page - 1])
        out.save(b)
    else:
        h.seek(page - 1)
        (h if h.mode in ("1", "L", "LA", "I", "P", "RGB", "RGBA") else h.convert("RGB")).save(b, "PNG")  # e.g. CMYK JPEG
    return b.getvalue()


def forget(path: str) -> None:
    """Close and drop the cached handle (job finished, its file is about to go)."""
    h = _open.pop(path, None)
    if h is not None:
        h.close()
