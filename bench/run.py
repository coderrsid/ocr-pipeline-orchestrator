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
import math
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
    """Every SAMPLE_S tick reads all containers at once (parallel docker exec), so per-tick sums are simultaneous:
    peak_total_mb is the max over ticks of that sum; sum_of_peaks_mb adds per-container peaks taken at
    different times (an upper bound)."""

    def __init__(self, ctrs: dict):
        self.ctrs, self.stop, self.t0 = ctrs, threading.Event(), time.monotonic()
        self.peak = {s: {"rss": 0.0, "cgroup": 0.0, "cgroup_peak_at_s": 0.0} for s in ctrs}
        self.total = {"rss": 0.0, "cgroup": 0.0, "cgroup_peak_at_s": 0.0}
        self.ticks, self.max_span = 0, 0.0
        self.thread = threading.Thread(target=self._loop, daemon=True)

    def _loop(self):
        while not self.stop.is_set():
            start = time.monotonic()
            procs = {s: subprocess.Popen(["docker", "exec", c, "sh", "-c", MEM_CMD], stdout=subprocess.PIPE,
                                         stderr=subprocess.DEVNULL, text=True) for s, c in self.ctrs.items()}
            at, tick = start - self.t0, {"rss": 0.0, "cgroup": 0.0}
            for svc, pr in procs.items():
                try:
                    lines = pr.communicate(timeout=5)[0].split()
                except subprocess.TimeoutExpired:  # a hung exec must not stall the sampler for the whole run
                    pr.kill(); pr.communicate()
                    continue
                if not (len(lines) == 2 and lines[0].isdigit() and lines[1].isdigit()):
                    continue  # container down (killed): it holds no memory this tick
                rss, cg, pk = int(lines[1]) / 1024, int(lines[0]) / 2**20, self.peak[svc]
                if cg > pk["cgroup"]:
                    pk["cgroup_peak_at_s"] = at
                pk["rss"], pk["cgroup"] = max(pk["rss"], rss), max(pk["cgroup"], cg)
                tick["rss"] += rss; tick["cgroup"] += cg
            if tick["cgroup"] > self.total["cgroup"]:
                self.total["cgroup_peak_at_s"] = at
            self.total["rss"], self.total["cgroup"] = (max(self.total["rss"], tick["rss"]),
                                                       max(self.total["cgroup"], tick["cgroup"]))
            self.ticks += 1
            self.max_span = max(self.max_span, time.monotonic() - start)  # how long one "simultaneous" read took
            self.stop.wait(max(0.0, SAMPLE_S - (time.monotonic() - start)))

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.stop.set()
        self.thread.join()

    def result(self) -> dict:
        r = lambda d: {k: round(v, 1) if k.endswith("_s") else round(v) for k, v in d.items()}  # noqa: E731
        return {"peak_mb": {s: r(v) for s, v in self.peak.items()},
                "peak_total_mb": r(self.total),
                "sum_of_peaks_mb": {k: round(sum(v[k] for v in self.peak.values())) for k in ("rss", "cgroup")},
                "memory_samples": self.ticks, "max_tick_span_ms": round(self.max_span * 1000)}


def pct(xs, p):
    xs = sorted(x for x in xs if x is not None)
    return round(xs[max(0, math.ceil(len(xs) * p) - 1)], 1) if xs else None  # nearest rank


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


class Killer(threading.Thread):
    """SIGKILL worker-1 at t+at_s (t = construction), `docker start` it 3 s later; records what really happened."""

    def __init__(self, ctr, at_s):
        super().__init__(daemon=True)
        self.ctr, self.at_s, self.t0 = ctr, at_s, time.monotonic()
        self.info = {"kill_at_s": None, "restart_at_s": None, "running_after": False, "error": None}
        self.start()

    def run(self):
        time.sleep(self.at_s)
        k = docker("kill", "-s", "KILL", self.ctr)
        if k.returncode:
            self.info["error"] = f"docker kill failed: {k.stderr.strip()}"
            log(f"kill: FAILED {self.info['error']}")
            return
        self.info["kill_at_s"] = round(time.monotonic() - self.t0, 1)
        log(f"kill: SIGKILL worker-1 at t+{self.info['kill_at_s']}s")
        time.sleep(3)
        st = docker("start", self.ctr)
        if st.returncode:
            self.info["error"] = f"docker start failed: {st.stderr.strip()}"
            log(f"kill: FAILED {self.info['error']}")
            return
        self.info["restart_at_s"] = round(time.monotonic() - self.t0, 1)
        self.info["running_after"] = docker("inspect", "-f", "{{.State.Running}}", self.ctr).stdout.strip() == "true"
        log(f"kill: worker-1 started at t+{self.info['restart_at_s']}s, running={self.info['running_after']}")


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
        "retry_after_waits": sum(r["retry_after_waits"] for r in recs),  # 429/503 (+Retry-After) then retried
        "reattaches": sum(r["reattaches"] for r in recs),  # stream/connection lost, replayed via Last-Event-ID
        "max_buffered": max((r["max_buffered"] for r in recs), default=0),
        "served429": stats["served429"],
        "fallbacks": sum(r["fallbacks"] for r in recs),
        "dup_keys": stats["dup_keys"],
        "max_computed_per_key": stats["max_computed_per_key"],
        "model_calls": {"total": stats["calls_total"], "computed": stats["computed_total"]},
        "errors": errors[:10],
    }, [{k: r.get(k) for k in ("job_id", "accepted", "first_layout", "first_layout_page", "first_layout_epoch")}
        for r in recs]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=50)
    ap.add_argument("--pages", type=int, default=20)
    ap.add_argument("--chaos", action="store_true", help="vlm 429 storm at t+15 s, latency spike x2.5 at t+25 s")
    ap.add_argument("--kill-worker", action="store_true", help="SIGKILL worker-1 mid-run, docker start it 3 s later")
    ap.add_argument("--from-host", action="store_true", help="host: generate load via localhost, not in-network")
    ap.add_argument("--out")
    ap.add_argument("--jobs-out", help="per-job TTFP records (job_id, ms, epoch) as JSON, for tail analysis")
    a = ap.parse_args()

    has_docker = not IN_DOCKER and shutil.which("docker") is not None
    if a.kill_worker and not has_docker:
        sys.exit("--kill-worker needs the docker CLI: run from the host")
    ctrs = containers() if has_docker else {}
    sampler = MemorySampler(ctrs) if ctrs else None
    with sampler or contextlib.nullcontext():
        killer = Killer(ctrs["worker-1"], 30 if a.chaos else 20) if a.kill_worker else None
        if has_docker and not a.from_host:
            cmd = ["compose", "--profile", "tools", "run", "--rm", "-T", "bench", "python", "-m", "bench.run",
                   "--jobs", str(a.jobs), "--pages", str(a.pages)] + (["--chaos"] if a.chaos else []) + (
                   ["--jobs-out", a.jobs_out] if a.jobs_out else [])  # a path under the repo (mounted at /srv)
            p = docker(*cmd)
            if p.returncode:
                sys.exit(f"in-network run failed ({p.returncode}): {p.stderr[-2000:]}")
            out = json.loads(p.stdout[p.stdout.find("{\n"):])  # skip any image-build output before it
            for line in p.stderr.splitlines():
                if line.startswith("chaos:"):
                    log(line)
        else:
            out, per_job = asyncio.run(load(a.jobs, a.pages, a.chaos))
            if a.jobs_out:
                Path(a.jobs_out).write_text(json.dumps(per_job))
        if killer:
            killer.join()
    if sampler:
        out.update(sampler.result())
        out["memory_note"] = ("all containers sampled together every 250 ms while the load ran. peak_total_mb = max "
                              "over ticks of the simultaneous sum; sum_of_peaks_mb = sum of per-container peaks "
                              "taken at different times (upper bound). rss = summed VmRSS (counts shared pages "
                              "once per process), cgroup = memory.current (includes page cache)")
    if has_docker:  # host load average at the end of the run (1, 5, 15 min): context for latency variance
        out["host_load"] = [round(x, 2) for x in os.getloadavg()]
    if killer:
        k = killer.info
        # times are from before the load started (in-network: +container start), so kill_at_s < wall_s is
        # conservative: the kill landed while at least one job was still running
        k["effective"] = (k["error"] is None and k["kill_at_s"] is not None and k["kill_at_s"] < out["wall_s"]
                          and k["running_after"])
        out["kill_worker"] = k
        out["kill_effective"] = k["effective"]
    text = json.dumps(out, indent=1)
    print(text)
    if a.out:
        Path(a.out).write_text(text + "\n")
    if killer and not out["kill_effective"]:
        sys.exit(f"kill not effective: {killer.info}")


if __name__ == "__main__":
    main()
