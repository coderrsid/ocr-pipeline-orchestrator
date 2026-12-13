"""SIGKILL proofs (§12.5) against the running compose stack. Needs the docker CLI, so run from the host venv:
    MOCK_FAST=1 docker compose up -d && .venv/bin/pytest -m chaos -v
Deselected by default (pyproject addopts)."""
import io
import json
import re
import subprocess
import time
from pathlib import Path

import httpx
import pikepdf
import pytest

pytestmark = pytest.mark.chaos
ROOT = Path(__file__).resolve().parent.parent
API, MOCK = "http://localhost:8000", "http://localhost:8001"
STREAMS = {"hi": "q:layout:hi", "layout": "q:layout", "vlm": "q:vlm"}


def dc(*args) -> str:
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, capture_output=True,
                          text=True).stdout


def redis(*args) -> str:
    return dc("exec", "-T", "redis", "redis-cli", *args).strip()


def own_pending(worker: str) -> int:
    lua = "return #redis.call('XPENDING', KEYS[1], 'workers', '-', '+', 10000, ARGV[1])"
    return sum(int(redis("EVAL", lua, "1", s, f"{worker}-{n}")) for n, s in STREAMS.items())


def pdf(n: int) -> bytes:
    p = pikepdf.new()
    for _ in range(n):
        p.add_blank_page()
    b = io.BytesIO()
    p.save(b)
    return b.getvalue()


def kill(worker: str):
    cid = dc("ps", "-q", worker).strip()
    subprocess.run(["docker", "kill", "-s", "KILL", cid], check=True, capture_output=True)


def logs(worker: str, since: str) -> list[dict]:
    out = dc("logs", "--no-log-prefix", "--since", since, worker)
    return [json.loads(l) for l in out.splitlines() if l.startswith("{")]


@pytest.fixture
def stack():
    try:
        httpx.get(f"{API}/healthz", timeout=2).raise_for_status()
        httpx.post(f"{MOCK}/reset", timeout=2).raise_for_status()
    except httpx.HTTPError:
        pytest.skip("compose stack not running (MOCK_FAST=1 docker compose up -d)")
    dc("start", "worker-1", "worker-2")
    yield
    dc("start", "worker-1", "worker-2")


def submit(n_jobs: int, pages: int) -> list[str]:
    body = pdf(pages)
    return [httpx.post(f"{API}/jobs", content=body, headers={"content-type": "application/pdf"},
                       timeout=30).json()["job_id"] for _ in range(n_jobs)]


def kill_mid_run(worker: str, by_s: float = 3.0) -> int:
    """SIGKILL once the worker holds pending entries (at the latest `by_s` s in). Returns how many it held."""
    t_end = time.monotonic() + by_s
    held = 0
    while time.monotonic() < t_end and (held := own_pending(worker)) < 5:
        time.sleep(0.05)
    kill(worker)
    return held


def wait_done(jobs: list[str], timeout_s: float) -> dict[str, dict]:
    t_end, docs = time.monotonic() + timeout_s, {}
    while time.monotonic() < t_end and len(docs) < len(jobs):
        for j in jobs:
            if j not in docs and (r := httpx.get(f"{API}/jobs/{j}/result", timeout=10)).status_code == 200:
                docs[j] = r.json()
        time.sleep(0.2)
    return docs


def assert_effectively_once(jobs, docs, pages):
    assert len(docs) == len(jobs), f"only {len(docs)}/{len(jobs)} jobs completed"
    for d in docs.values():
        assert d["status"].startswith("COMPLETED") and len(d["pages"]) == pages
        assert all(p["state"] == "FINAL" for p in d["pages"]), [p for p in d["pages"] if p["state"] != "FINAL"]
    st = httpx.get(f"{MOCK}/stats").json()
    assert st["dup_keys"] == 0 and st["max_computed_per_key"] == 1, st  # no inference ran twice
    keys = {k for k in st["computed"] if k.split(":")[0] in jobs}
    # every page's layout computed once; vlm once unless that page fell back (low confidence)
    layouts = {k for k in keys if k.endswith(":layout")}
    assert len(layouts) == len(jobs) * pages
    return st


def test_sigkill_resumes_without_duplicate_inference(stack):
    jobs = submit(4, 20)  # 80 VLM calls at 9.5 rps: ~8 s of work, so the kill lands mid-run
    held = kill_mid_run("worker-1")
    assert held > 0, "worker-1 held nothing when killed: the test proved nothing"
    since = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 1))
    time.sleep(1)
    dc("start", "worker-1")
    docs = wait_done(jobs, 90)
    assert_effectively_once(jobs, docs, 20)
    drained = [e for e in logs("worker-1", since) if e.get("event") == "own_pel_drained"]
    assert sum(e["recovered"] for e in drained) > 0, drained
    print(f"\nworker-1 held {held} pending at SIGKILL; drained on restart: "
          f"{[(e['loop'], e['recovered']) for e in drained]}")


def test_janitor_claims_from_dead_consumer(stack):
    jobs = submit(2, 20)
    held = kill_mid_run("worker-1")
    assert held > 0
    t_kill = time.monotonic()
    since = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 1))
    docs = wait_done(jobs, 45)  # worker-1 stays dead: worker-2's janitor (idle 30 s, every 10 s) takes over
    took = time.monotonic() - t_kill
    assert_effectively_once(jobs, docs, 20)
    assert own_pending("worker-1") == 0
    claimed = [e for e in logs("worker-2", since) if e.get("event") == "janitor_claimed"]
    assert sum(e["claimed"] for e in claimed) > 0, claimed
    print(f"\nworker-1 held {held} at SIGKILL; worker-2 finished {took:.1f} s after the kill, "
          f"claims: {[(e['loop'], e['claimed']) for e in claimed]}")
