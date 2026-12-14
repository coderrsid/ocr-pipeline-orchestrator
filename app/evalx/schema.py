"""Document tree shared by predictions and ground truth (spec §14).

Unknown fields (e.g. the mock's `id`, `template`) are ignored, so `/truth` output validates as is.
Untrusted input goes through `parse_tree`, which enforces the size caps on the raw JSON with an iterative
walk before pydantic (or anything else) recurses into it.
"""
from __future__ import annotations

import math

from pydantic import BaseModel, Field, field_validator

MAX_PAGES = 200
MAX_PAGE_NODES = 500  # a page and everything under it; a document's non-page child counts as a page
MAX_DEPTH = 64  # levels, root = 1
MAX_NODE_TEXT = 10_000
MAX_COORD = 1e9
MAX_TREE_TEXT = 1_000_000
ROOT_TYPES = ("document", "page")


class TreeTooLarge(ValueError):
    """Input exceeds a size cap (the API answers 413)."""


class Node(BaseModel):
    type: str
    text: str | None = Field(None, max_length=MAX_NODE_TEXT)
    bbox: tuple[float, float, float, float] | None = None  # x, y, w, h
    page: int | None = None
    children: list[Node] = []

    @field_validator("bbox")
    @classmethod
    def _sane_bbox(cls, b):
        if b is not None and not (all(math.isfinite(v) and abs(v) <= MAX_COORD for v in b) and b[2] >= 0 and b[3] >= 0):
            raise ValueError(f"bbox must be finite, |v| <= {MAX_COORD:g}, with w, h >= 0")
        return b

    def size(self) -> int:
        n, stack = 0, [self]
        while stack:
            n += 1
            stack.extend(stack.pop().children)
        return n


def _kids(node) -> list:
    kids = node.get("children") if isinstance(node, dict) else None
    return kids if isinstance(kids, list) else []  # wrong shapes are left for pydantic to reject


def parse_tree(data) -> Node:
    """Validate an untrusted tree: root type (ValueError), caps (TreeTooLarge), then the schema."""
    if not isinstance(data, dict) or data.get("type") not in ROOT_TYPES:
        raise ValueError(f"root must be one of {ROOT_TYPES}")
    is_doc = data["type"] == "document"
    pages = _kids(data) if is_doc else [data]
    if len(pages) > MAX_PAGES:
        raise TreeTooLarge(f"{len(pages)} pages > {MAX_PAGES}")
    chars = len(data["text"]) if is_doc and isinstance(data.get("text"), str) else 0
    for p in pages:
        n, stack = 0, [(p, 2 if is_doc else 1)]
        while stack:
            node, depth = stack.pop()
            n += 1
            if n > MAX_PAGE_NODES:
                raise TreeTooLarge(f"page has more than {MAX_PAGE_NODES} nodes")
            if depth > MAX_DEPTH:
                raise TreeTooLarge(f"tree deeper than {MAX_DEPTH} levels")
            if isinstance(node, dict) and isinstance(node.get("text"), str):
                chars += len(node["text"])
                if chars > MAX_TREE_TEXT:
                    raise TreeTooLarge(f"tree text exceeds {MAX_TREE_TEXT} characters")
            stack.extend((c, depth + 1) for c in _kids(node))
    return Node.model_validate(data)
