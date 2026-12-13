import json
from dataclasses import asdict, dataclass
from typing import Literal


@dataclass(frozen=True)
class PageMsg:
    job: str
    page: int
    total: int
    stage: Literal["layout", "vlm"]
    attempt: int
    trace: str
    first_deferred_ms: int | None = None

    def dumps(self) -> str:
        return json.dumps(asdict(self), separators=(",", ":"))

    @classmethod
    def loads(cls, s: str) -> "PageMsg":
        return cls(**json.loads(s))
