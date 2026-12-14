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
    rec = {"accepted": None, "first_layout": None, "done": None, "page_ms": [], "fallbacks": 0,
           "degraded": False, "completed": False, "error": None, "max_buffered": 0,
           "retry_after_waits": 0,  # 429/503 (or 202 without a stream slot): slept Retry-After, tried again
           "reattaches": 0}  # connection failed or stream ended early: backoff, replay via Last-Event-ID
    t0 = time.perf_counter()
    ms = lambda: (time.perf_counter() - t0) * 1000  # noqa: E731
    job_id, last, asm = None, None, None

    async def backoff():  # 0.25 s doubling to 2 s, so a dead api/worker can't burn the budget instantly
        rec["reattaches"] += 1
        await asyncio.sleep(min(2.0, 0.25 * 2 ** (rec["reattaches"] - 1)))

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
                rec["job_id"] = job_id
                rec["accepted"] = rec["accepted"] or t
                continue
            if kind == "page.layout" and rec["first_layout"] is None:
                rec["first_layout"], rec["first_layout_page"] = t, ev.get("page")
                rec["first_layout_epoch"] = time.time()  # to line up with the worker's hi_lane_timing log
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
            # failed attempts so far; the first attempt plus exactly MAX_RETRIES retries are allowed
            if rec["retry_after_waits"] + rec["reattaches"] > MAX_RETRIES:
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
                rec["error"] = repr(e)
                await backoff()
                continue
            streamed = False
            try:
                ctype = resp.headers.get("content-type", "")
                if resp.status_code in (429, 503):
                    rec["retry_after_waits"] += 1
                    await asyncio.sleep(_retry_after(resp))
                elif resp.status_code == 202 and "json" in ctype:  # job created, no stream slot: attach later
                    job_id = json.loads(await resp.aread())["job_id"]
                    rec["retry_after_waits"] += 1
                    await asyncio.sleep(_retry_after(resp))
                elif resp.status_code >= 400:
                    rec["error"] = f"HTTP {resp.status_code}: {(await resp.aread())[:200]!r}"
                    break
                else:
                    streamed = True
                    await consume(resp)
            except httpx.TransportError as e:  # stream cut mid-way: reattach
                rec["error"] = repr(e)
            finally:
                await resp.aclose()
            if streamed and not rec["completed"]:
                await backoff()
    except AssertionError as e:
        rec["error"] = f"ordering: {e}"
    if rec["completed"]:
        rec["error"] = None
    rec["max_buffered"] = asm.max_buffered if asm else 0
    return rec
