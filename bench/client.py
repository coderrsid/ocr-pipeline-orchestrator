"""Benchmark client: one job = POST /jobs as SSE, honour Retry-After, reattach with Last-Event-ID, check ordering."""
import asyncio
import json
import time

import httpx

TERMINAL = ("page.final", "page.failed")
MAX_RETRIES = 20


class Assembler:
    """Client-side in-order assembly driven by the server's low_watermark.

    feed(event) returns the pages (their events) that became deliverable, in page order. It asserts the
    server's promises: every page <= low_watermark has arrived, and what is still buffered lies inside
    window = [low_watermark + 1, max_page_seen] (so the buffer never exceeds the window width)."""

    def __init__(self, total: int):
        self.total, self.next, self.buf, self.max_buffered, self.done = total, 1, {}, 0, False

    def feed(self, ev: dict) -> list:
        kind = ev.get("event")
        if kind not in TERMINAL and kind != "job.completed":
            return []
        if kind in TERMINAL:
            self.buf[ev["page"]] = ev
        lw, (lo, hi) = ev["low_watermark"], ev["window"]
        out = []
        while self.next <= lw:
            assert self.next in self.buf, f"watermark {lw} passed page {self.next}, which never arrived"
            out.append(self.buf.pop(self.next))
            self.next += 1
        assert all(lo <= p <= hi for p in self.buf), f"buffered {sorted(self.buf)} outside window {[lo, hi]}"
        assert len(self.buf) <= max(0, hi - lo + 1)
        self.max_buffered = max(self.max_buffered, len(self.buf))
        if kind == "job.completed":
            assert not self.buf and self.next == self.total + 1, "job.completed with pages missing"
            self.done = True
        return out


def _retry_after(resp) -> float:
    try:
        return float(resp.headers.get("retry-after", "1"))
    except ValueError:
        return 1.0


async def run_job(client: httpx.AsyncClient, api: str, body: bytes) -> dict:
    """Times are ms from the first request attempt (client-side clock), so retries count against TTFP."""
    rec = {"accepted": None, "first_layout": None, "done": None, "page_ms": [], "retries": 0, "fallbacks": 0,
           "degraded": False, "completed": False, "error": None, "max_buffered": 0, "reattach": 0}
    t0 = time.perf_counter()
    ms = lambda: (time.perf_counter() - t0) * 1000  # noqa: E731
    job_id, last, asm = None, None, None

    async def consume(resp):
        nonlocal job_id, last, asm
        async for line in resp.aiter_lines():
            if line.startswith("id: "):
                last = line[4:]
            if not line.startswith("data: "):
                continue
            ev = json.loads(line[6:])
            t, kind = ms(), ev["event"]
            if kind == "job.accepted":
                job_id, asm = ev["job_id"], Assembler(ev["total_pages"])
                rec["accepted"] = rec["accepted"] or t
                continue
            if kind == "page.layout" and rec["first_layout"] is None:
                rec["first_layout"] = t
            if kind in TERMINAL:
                rec["page_ms"].append(t)
                rec["fallbacks"] += bool(ev.get("fallback"))
            asm.feed(ev)
            if kind == "job.completed":
                rec["done"], rec["completed"] = t, True
                rec["degraded"] = ev["pages_failed"] + ev["pages_low_conf"] > 0
                return

    try:
        while not rec["completed"]:
            if rec["retries"] > MAX_RETRIES:
                rec["error"] = "retries exhausted"
                break
            if job_id is None:
                req = client.build_request("POST", f"{api}/jobs", content=body,
                                           headers={"Accept": "text/event-stream", "Content-Type": "application/pdf"})
            else:  # stream cap hit at create time, or the stream dropped: replay from the last seen id
                req = client.build_request("GET", f"{api}/jobs/{job_id}/events",
                                           headers={"Last-Event-ID": last} if last else {})
            try:
                resp = await client.send(req, stream=True)
            except httpx.TransportError as e:
                rec["retries"] += 1; rec["error"] = repr(e)
                await asyncio.sleep(1)
                continue
            try:
                ctype = resp.headers.get("content-type", "")
                if resp.status_code in (429, 503):
                    rec["retries"] += 1
                    await asyncio.sleep(_retry_after(resp))
                elif resp.status_code == 202 and "json" in ctype:  # job created, no stream slot: attach later
                    job_id = json.loads(await resp.aread())["job_id"]
                    rec["retries"] += 1
                    await asyncio.sleep(_retry_after(resp))
                elif resp.status_code >= 400:
                    rec["error"] = f"HTTP {resp.status_code}: {(await resp.aread())[:200]!r}"
                    break
                else:
                    await consume(resp)
                    if not rec["completed"]:
                        rec["reattach"] += 1; rec["retries"] += 1
            except httpx.TransportError as e:  # stream cut mid-way: reattach
                rec["reattach"] += 1; rec["retries"] += 1; rec["error"] = repr(e)
            finally:
                await resp.aclose()
    except AssertionError as e:
        rec["error"] = f"ordering: {e}"
    if rec["completed"]:
        rec["error"] = None
    rec["max_buffered"] = asm.max_buffered if asm else 0
    return rec
