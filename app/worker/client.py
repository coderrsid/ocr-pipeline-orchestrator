"""Model HTTP client: one call → one Outcome. Never raises for transport or body problems."""
import json
import secrets
from dataclasses import dataclass
from typing import Literal

import httpx

from app.core.messages import PageMsg
from app.core.settings import settings


@dataclass(frozen=True)
class Ok:
    result: dict


@dataclass(frozen=True)
class RateLimited:
    retry_after_s: float


@dataclass(frozen=True)
class Failed:
    reason: Literal["5xx", "timeout", "bad_body", "conn"]


Outcome = Ok | RateLimited | Failed


def _reject(c):
    raise ValueError(f"non-finite number {c}")  # NaN/Infinity can't be committed as strict JSON


class ModelClient:
    def __init__(self, base_url: str = settings.mock_url, max_connections: int = 64):
        # pool sized to the loop's slots: a free slot always finds a socket
        self.http = httpx.AsyncClient(base_url=base_url, limits=httpx.Limits(
            max_connections=max_connections, max_keepalive_connections=max_connections))

    async def call(self, ep: str, msg: PageMsg, body: bytes) -> Outcome:
        try:
            resp = await self.http.post(
                f"/v1/predict/{ep}", content=body, timeout=getattr(settings, f"{ep}_timeout_s"),
                headers={"Idempotency-Key": f"{msg.job}:{msg.page}:{msg.stage}", "X-Attempt": str(msg.attempt),
                         "traceparent": f"00-{msg.trace or secrets.token_hex(16)}-{secrets.token_hex(8)}-01"})
        except httpx.TimeoutException:
            return Failed("timeout")
        except httpx.TransportError:  # includes RemoteProtocolError (connection reset mid-response)
            return Failed("conn")
        # httpx's Response <-> BoundAsyncStream cycle keeps the request, and so the page body, alive until a
        # rare full gc: break it (the body is already read) so a large page is freed when its call ends (§17)
        resp.stream = None
        if resp.status_code == 429:
            try:
                return RateLimited(max(0.0, float(resp.headers.get("retry-after", "1"))))
            except ValueError:  # HTTP-date form: not worth parsing, the wait is capped at 2 s anyway
                return RateLimited(1.0)
        if resp.status_code >= 500:
            return Failed("5xx")
        try:
            result = json.loads(resp.text, parse_constant=_reject)
        except ValueError:
            return Failed("bad_body")
        # a non-200 non-5xx (e.g. 400) is an unusable answer, same as a malformed one
        return Ok(result) if resp.status_code == 200 and isinstance(result, dict) else Failed("bad_body")

    async def aclose(self):
        await self.http.aclose()
