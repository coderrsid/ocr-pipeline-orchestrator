"""Document tree shared by predictions and ground truth (spec §14).

Unknown fields (e.g. the mock's `id`, `template`) are ignored, so `/truth` output validates as is."""
from __future__ import annotations

from pydantic import BaseModel, model_validator

MAX_PAGES = 200
MAX_PAGE_NODES = 500


class Node(BaseModel):
    type: str
    text: str | None = None
    bbox: tuple[float, float, float, float] | None = None  # x, y, w, h
    page: int | None = None
    children: list[Node] = []

    def size(self) -> int:
        n, stack = 0, [self]
        while stack:
            n += 1
            stack.extend(stack.pop().children)
        return n

    @model_validator(mode="after")
    def _limits(self) -> Node:
        if self.type == "document" and len(self.children) > MAX_PAGES:
            raise ValueError(f"{len(self.children)} pages > {MAX_PAGES}")
        if self.type == "page" and (n := self.size()) > MAX_PAGE_NODES:
            raise ValueError(f"page has {n} nodes > {MAX_PAGE_NODES}")
        return self
