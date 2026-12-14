"""Task 13: metrics and trace propagation. Runs the API, the worker loops and the mock in one process."""
import asyncio
import re
import socket
import time

import pytest
import pytest_asyncio
import structlog
import uvicorn
from prometheus_client import REGISTRY, generate_latest
from structlog.testing import LogCapture

from app.core import metrics
from app.mock import main as mock
from app.worker import client as wc
from test_ingest import pdf_bytes
from test_worker_flow import DB1, sse_post, stack  # noqa: F401  (stack is a fixture)


def sample(name, **labels):
    v = REGISTRY.get_sample_value(name, labels)
    return 0.0 if v is None else v


@pytest_asyncio.fixture
async def inproc_mock(stack):  # noqa: F811
    """The mock app in this process (so its logs are capturable), wired into the worker loops."""
    mock.FAST = True
    for ep, lat in (("layout", (0.005, 0.005)), ("vlm", (0.02, 0.02))):
        mock.CFG[ep]["lat"], mock.CFG[ep]["fail"] = lat, 0
    sock = socket.socket(); sock.bind(("127.0.0.1", 0)); port = sock.getsockname()[1]; sock.close()
    srv = uvicorn.Server(uvicorn.Config(mock.app, host="127.0.0.1", port=port, log_level="warning"))
    t = asyncio.create_task(srv.serve())
    while not srv.started:
        await asyncio.sleep(0.02)
    for l in stack.loops:
        await l.client.aclose()
        l.client = wc.ModelClient(f"http://127.0.0.1:{port}", l.limiter.max)
    yield stack
    srv.should_exit = True
    await t
    mock.CFG["layout"]["lat"], mock.CFG["vlm"]["lat"] = (0.05, 0.05), (1.5, 3.0)
    mock.CFG["layout"]["fail"], mock.CFG["vlm"]["fail"] = 0.02, 0.05


@pytest.fixture
def logs():
    cap, old = LogCapture(), structlog.get_config()["processors"]
    structlog.configure(processors=[structlog.contextvars.merge_contextvars, cap])
    yield cap.entries
    structlog.configure(processors=old)


async def test_trace_id_same_across_api_worker_mock_logs(inproc_mock, logs, r):
    tid = "0af7651916cd43dd8448eb211c80319c"
    async with inproc_mock.stream("POST", "/jobs", content=pdf_bytes(2), headers={
            "content-type": "application/pdf", "accept": "text/event-stream",
            "traceparent": f"00-{tid}-b7ad6b7169203331-01"}) as resp:
        evs = [l async for l in resp.aiter_lines() if l.startswith("data: ")]
    assert all(f'"trace_id":"{tid}"' in e for e in evs[1:])  # SSE page events carry it (commit.lua)
    jid = re.search(r'"job_id":"(\w+)"', evs[0]).group(1)
    assert await r.hget(f"job:{jid}", "trace_id") == tid
    mine = [e for e in logs if e.get("job_id") == jid or e.get("trace_id") == tid]
    for event in ("job_accepted", "page_done", "mock_call"):
        got = [e for e in mine if e["event"] == event]
        assert got, event
        assert {e["trace_id"] for e in got} == {tid}, event
    assert {e["page"] for e in mine if e["event"] == "page_done" and e["stage"] == "vlm"} == {1, 2}


async def test_trace_generated_when_no_or_bad_traceparent(inproc_mock, r):
    for hdr in ({}, {"traceparent": "garbage"}, {"traceparent": f"00-{'0' * 32}-{'1' * 16}-01"}):
        evs = await sse_post_with(inproc_mock, hdr)
        tid = evs[1]["trace_id"]
        assert re.fullmatch(r"[0-9a-f]{32}", tid) and tid != "0" * 32
        assert await r.hget(f"job:{evs[0]['job_id']}", "trace_id") == tid


async def sse_post_with(c, extra):
    import json
    async with c.stream("POST", "/jobs", content=pdf_bytes(1), headers={
            "content-type": "application/pdf", "accept": "text/event-stream", **extra}) as resp:
        return [json.loads(l[6:]) async for l in resp.aiter_lines() if l.startswith("data: ")]


async def test_metrics_exposed_and_move(inproc_mock, r):
    before = {k: sample("page_latency_seconds_count", stage=k) for k in ("layout", "vlm")}
    ttfp0 = sample("ttfp_seconds_count")
    await sse_post(inproc_mock, pdf_bytes(3))
    for k in ("layout", "vlm"):
        assert sample("page_latency_seconds_count", stage=k) - before[k] >= 3
    assert sample("ttfp_seconds_count") - ttfp0 == 1
    await metrics.sample_queues(r, inproc_mock.loops[0].scripts)
    text = generate_latest(REGISTRY).decode()
    for needle in ('queue_depth{stream="q:vlm"}', 'queue_pending{stream="q:layout"}', 'queue_depth{stream="q:delay"}',
                   'bucket_rate{endpoint="vlm"}', 'inflight_limit{endpoint="vlm"}', 'inflight{endpoint="layout"}',
                   'breaker_state{endpoint="vlm"}', "worker_lag_seconds_bucket", "fallback_total"):
        assert needle in text, needle


async def test_worker_lag_measured_from_enqueue_ts(inproc_mock):
    assert metrics.lag_s("1000000-0", now=1003.5) == pytest.approx(3.5)
    assert metrics.lag_s("2000000-0", now=1.0) == 0.0  # clock skew never goes negative
    n0 = sample("worker_lag_seconds_count")
    await sse_post(inproc_mock, pdf_bytes(2))
    assert sample("worker_lag_seconds_count") - n0 >= 4  # 2 layout + 2 vlm entries
    assert sample("worker_lag_seconds_sum") < 5  # measured from the stream id, not from job start
