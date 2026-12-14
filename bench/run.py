"""Load benchmark (spec §16): N concurrent PDF jobs x P pages over SSE; throughput, TTFP, latency, outcomes, memory.

  python -m bench.run --jobs 50 --pages 20 [--chaos] [--kill-worker] [--out results.json]

Where it runs decides what it can measure:
  * inside the compose network (`docker compose run --rm bench python -m bench.run ...`): latency without the
    host port proxy (Docker Desktop/Colima add tens of ms); no docker CLI, so no memory or --kill-worker.
  * from the host (venv): samples every stack container's memory each 250 ms (summed VmRSS and cgroup
    memory.current) and can --kill-worker. By default the host does NOT generate the load itself: it launches
    the in-network run above as a subprocess and samples / kills around it, so one command yields in-network
    latency AND whole-stack peak memory for the same load (`--from-host` loads through localhost:8000 instead;
    its latencies then include the port proxy). --chaos is fired by whichever process generates the load.
JSON goes to stdout (and --out); docker CLI chatter is silenced so stdout stays parseable.
"""
import argparse
import asyncio
import contextlib
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

import httpx

from bench.client import run_job
from bench.gen_pdfs import pdf_bytes

ROOT = Path(__file__).resolve().parents[1]
IN_DOCKER = os.path.exists("/.dockerenv")
API = os.getenv("API_URL", "http://api:8000" if IN_DOCKER else "http://localhost:8000")
MOCK = os.getenv("MOCK_URL", "http://mock:8001" if IN_DOCKER else "http://localhost:8001")
SERVICES = ["api", "worker-1", "worker-2", "mock", "redis"]
SAMPLE_S = 0.25
# cgroup memory.current, then the summed VmRSS (kB) of every process; the sampler's own sh/awk (~1-2 MB) is
# included, so the numbers err high
MEM_CMD = "cat /sys/fs/cgroup/memory.current; cat /proc/[0-9]*/status 2>/dev/null | awk '/^VmRSS/{s+=$2} END{print s+0}'"


def log(*a):
    print(*a, file=sys.stderr, flush=True)


def docker(*args, **kw):
    return subprocess.run(["docker", *args], cwd=ROOT, capture_output=True, text=True, **kw)


def containers() -> dict:
    out = {}
    for s in SERVICES:
        cid = docker("compose", "ps", "-q", s).stdout.strip()
        if cid:
            out[s] = cid
    return out


class MemorySampler:
    """One thread per container so each is sampled every SAMPLE_S despite docker exec latency."""

    def __init__(self, ctrs: dict):
        self.ctrs, self.peak, self.stop = ctrs, {s: [0.0, 0.0, 0.0] for s in ctrs}, threading.Event()
        self.t0 = time.monotonic()
        self.threads = [threading.Thread(target=self._loop, args=(s,), daemon=True) for s in ctrs]

    def _loop(self, svc):
        while not self.stop.is_set():
            lines = docker("exec", self.ctrs[svc], "sh", "-c", MEM_CMD).stdout.split()
            if len(lines) == 2 and lines[0].isdigit() and lines[1].isdigit():  # absent while killed
                p = self.peak[svc]
                rss, cg = int(lines[1]) / 1024, int(lines[0]) / 2**20
                if cg > p[1]:
                    p[2] = time.monotonic() - self.t0
                p[0], p[1] = max(p[0], rss), max(p[1], cg)
            self.stop.wait(SAMPLE_S)

    def __enter__(self):
        for t in self.threads:
            t.start()
        return self

    def __exit__(self, *exc):
        self.stop.set()
        for t in self.threads:
            t.join()

    def result(self) -> dict:
        return {"peak_mb": {s: {"rss": round(v[0]), "cgroup": round(v[1]), "cgroup_peak_at_s": round(v[2], 1)} for s, v in self.peak.items()},
                "peak_total_mb": {"rss": round(sum(v[0] for v in self.peak.values())),
                                  "cgroup": round(sum(v[1] for v in self.peak.values()))}}


def pct(xs, p):
    xs = sorted(x for x in xs if x is not None)
    return round(xs[min(len(xs) - 1, int(len(xs) * p))], 1) if xs else None


def dist(xs, scale=1.0):
    xs = [x / scale for x in xs if x is not None]
    return {k: pct(xs, q) for k, q in (("p50", .5), ("p95", .95), ("p99", .99), ("max", 1))}


async def chaos(mock):
    async with httpx.AsyncClient(timeout=5) as c:
        await asyncio.sleep(15)
        await c.post(f"{mock}/chaos", params={"ep": "vlm", "mode": "429_storm", "seconds": 8})
        log("chaos: vlm 429_storm 8 s")
        await asyncio.sleep(10)
        await c.post(f"{mock}/chaos", params={"ep": "vlm", "mode": "latency_spike", "seconds": 8, "factor": 2.5})
        log("chaos: vlm latency_spike x2.5 8 s")


def kill_worker(ctr, at_s):
    def go():
        time.sleep(at_s)
        docker("kill", "-s", "KILL", ctr)
        log(f"kill: SIGKILL worker-1 at t+{at_s}s")
        time.sleep(3)
        docker("start", ctr)
        log("kill: worker-1 started")
    t = threading.Thread(target=go, daemon=True)
    t.start()
    return t


async def load(n, pages, with_chaos) -> dict:
    """Generate the load from this process; returns the latency/outcome part of the report."""
    httpx.post(f"{MOCK}/reset", timeout=5).raise_for_status()  # default failure rates, empty stats
    body = pdf_bytes(pages)
    limits = httpx.Limits(max_connections=n + 10, max_keepalive_connections=n + 10)
    async with httpx.AsyncClient(timeout=httpx.Timeout(10, read=60), limits=limits) as client:
        t0 = time.perf_counter()
        side = [asyncio.create_task(chaos(MOCK))] if with_chaos else []
        recs = await asyncio.gather(*(run_job(client, API, body) for _ in range(n)))
        wall = time.perf_counter() - t0
        for t in side:
            t.cancel()
    stats = httpx.get(f"{MOCK}/stats", timeout=10).json()
    vlm_done = sum(1 for k in stats["computed"] if k.endswith(":vlm"))
    done = [r for r in recs if r["completed"]]
    errors = sorted({r["error"] for r in recs if r["error"]})
    return {
        "load_from": "in-network" if IN_DOCKER else "host (latency includes the docker port proxy)",
        "jobs_submitted": n, "pages_total": n * pages, "wall_s": round(wall, 1),
        "pages_per_s": round(sum(len(r["page_ms"]) for r in recs) / wall, 2),
        "vlm_rps_achieved": round(vlm_done / wall, 2),
        "ttfp_accepted_ms": dist([r["accepted"] for r in recs]),
        "ttfp_first_page_ms": dist([r["first_layout"] for r in recs]),
        # job.accepted -> each page's terminal event (page.final / page.failed): queueing included
        "page_latency_ms": dist([t - r["accepted"] for r in recs for t in r["page_ms"]]),
        "job_latency_s": dist([r["done"] for r in done], 1000),
        "jobs": {"completed": sum(1 for r in done if not r["degraded"]),
                 "degraded": sum(1 for r in done if r["degraded"]),
                 "unhandled": n - len(done)},
        "retries": sum(r["retries"] for r in recs),  # client: 429/503 Retry-After + SSE reattaches
        "reattaches": sum(r["reattach"] for r in recs),
        "max_buffered": max((r["max_buffered"] for r in recs), default=0),
        "served429": stats["served429"],
        "fallbacks": sum(r["fallbacks"] for r in recs),
        "dup_keys": stats["dup_keys"],
        "max_computed_per_key": stats["max_computed_per_key"],
        "model_calls": {"total": stats["calls_total"], "computed": stats["computed_total"]},
        "errors": errors[:10],
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=50)
    ap.add_argument("--pages", type=int, default=20)
    ap.add_argument("--chaos", action="store_true", help="vlm 429 storm at t+15 s, latency spike x2.5 at t+25 s")
    ap.add_argument("--kill-worker", action="store_true", help="SIGKILL worker-1 mid-run, docker start it 3 s later")
    ap.add_argument("--from-host", action="store_true", help="host: generate load via localhost, not in-network")
    ap.add_argument("--out")
    a = ap.parse_args()

    has_docker = not IN_DOCKER and shutil.which("docker") is not None
    if a.kill_worker and not has_docker:
        sys.exit("--kill-worker needs the docker CLI: run from the host")
    ctrs = containers() if has_docker else {}
    sampler = MemorySampler(ctrs) if ctrs else None
    with sampler or contextlib.nullcontext():
        killer = kill_worker(ctrs["worker-1"], 30 if a.chaos else 20) if a.kill_worker else None
        if has_docker and not a.from_host:
            cmd = ["compose", "--profile", "tools", "run", "--rm", "-T", "bench", "python", "-m", "bench.run",
                   "--jobs", str(a.jobs), "--pages", str(a.pages)] + (["--chaos"] if a.chaos else [])
            p = docker(*cmd)
            if p.returncode:
                sys.exit(f"in-network run failed ({p.returncode}): {p.stderr[-2000:]}")
            out = json.loads(p.stdout[p.stdout.find("{\n"):])  # skip any image-build output before it
            for line in p.stderr.splitlines():
                if line.startswith("chaos:"):
                    log(line)
        else:
            out = asyncio.run(load(a.jobs, a.pages, a.chaos))
        if killer:
            killer.join()
    if sampler:
        out.update(sampler.result())
        out["memory_note"] = ("peaks sampled every 250 ms per container while the load ran; rss = summed VmRSS "
                              "(counts shared pages per process), cgroup = memory.current (includes page cache)")
    if a.kill_worker:
        out["kill_worker"] = f"worker-1 SIGKILLed at t+{30 if a.chaos else 20}s, restarted 3 s later"
    text = json.dumps(out, indent=1)
    print(text)
    if a.out:
        Path(a.out).write_text(text + "\n")


if __name__ == "__main__":
    main()
