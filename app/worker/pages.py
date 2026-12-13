"""Claim-check page extraction (§6): one page out of the spooled file, inline on the event loop (~ms, no threads)."""
import io
import warnings
import zlib
from collections import OrderedDict

import pikepdf
from PIL import Image, UnidentifiedImageError

# Untrusted images: PIL warns at > MAX_IMAGE_PIXELS and only raises at 2x; make the warning an error too.
Image.MAX_IMAGE_PIXELS = 50_000_000
warnings.simplefilter("error", Image.DecompressionBombWarning)
DECODE_BUDGET = 150_000_000  # bytes a decoded frame may take (w * h * bands): a 50 MP RGB page
MAX_OPEN = 8


class Unreadable(Exception):
    """Deterministic: this file/page will never extract (bomb, over budget, corrupt, gone)."""


def check_image(im) -> None:
    """Reject a frame before it is decoded; ingest's page counter runs the same check."""
    w, h = im.size
    if w * h > Image.MAX_IMAGE_PIXELS or w * h * len(im.getbands()) > DECODE_BUDGET:
        raise Unreadable(f"image {w}x{h} {im.mode} over the pixel budget")
_open: "OrderedDict[str, pikepdf.Pdf | Image.Image]" = OrderedDict()  # touched only from the event loop (§10.5)


def _handle(path):
    h = _open.get(path)
    if h is None:
        with open(path, "rb") as f:
            pdf = f.read(4) == b"%PDF"
        h = _open[path] = pikepdf.open(path, attempt_recovery=False) if pdf else Image.open(path)
        while len(_open) > MAX_OPEN:
            _open.popitem(last=False)[1].close()
    _open.move_to_end(path)
    return h


def extract(path: str, page: int) -> bytes:
    """Page `page` (1-based) as a single-page PDF, or the image frame re-encoded as PNG.
    Raises Unreadable for deterministic failures; anything else (e.g. EIO) may be transient."""
    if path is None:
        raise Unreadable("no spool path")
    try:
        return _extract(path, page)
    except Unreadable:
        raise
    # decode errors are properties of the bytes: retrying can't help. A missing spool for a job that is
    # still live won't come back either. Other OSErrors (EIO, EMFILE) may be transient: left to the caller.
    except (FileNotFoundError, IndexError, EOFError, zlib.error, SyntaxError, ValueError, pikepdf.PdfError,
            UnidentifiedImageError, Image.DecompressionBombError, Image.DecompressionBombWarning) as e:
        raise Unreadable(f"{type(e).__name__}: {e}") from e


def _extract(path, page):
    h, b = _handle(path), io.BytesIO()
    if isinstance(h, pikepdf.Pdf):
        out = pikepdf.new()
        out.pages.append(h.pages[page - 1])
        out.save(b)
    else:
        h.seek(page - 1)
        check_image(h)
        (h if h.mode in ("1", "L", "LA", "I", "P", "RGB", "RGBA") else h.convert("RGB")).save(b, "PNG")  # e.g. CMYK JPEG
    return b.getvalue()


def forget(path: str) -> None:
    """Close and drop the cached handle (job finished, its file is about to go)."""
    h = _open.pop(path, None)
    if h is not None:
        h.close()
