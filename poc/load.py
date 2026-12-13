"""Spike load: N concurrent jobs x P pages, SSE TTFP/completion, optional chaos/kill, docker memory sampling."""
import asyncio, io, json, subprocess, sys, time, threading, statistics as st
import httpx, pikepdf

N, P = int(sys.argv[1]), int(sys.argv[2]); CHAOS = "--chaos" in sys.argv; KILL = "--kill" in sys.argv
import os
API, MOCK = os.getenv("API", "http://localhost:8000"), os.getenv("MOCK", "http://localhost:8001")
NOMEM = bool(os.getenv("NOMEM"))
CONTAINERS = ["poc-api-1", "poc-worker-1-1", "poc-worker-2-1", "poc-mock-1", "poc-redis-1"]

def pdf_bytes(pages):
    p = pikepdf.new()
    for i in range(pages):
        p.add_blank_page(page_size=(612, 792))
    b = io.BytesIO(); p.save(b); return b.getvalue()

def mem_of(c):  # (rss_mb summed over processes, cgroup memory.current mb)
    out = subprocess.run(["docker", "exec", c, "sh", "-c",
        "cat /sys/fs/cgroup/memory.current; for s in /proc/[0-9]*/status; do grep VmRSS $s; done 2>/dev/null"],
        capture_output=True, text=True).stdout.split("\n")
    cur = int(out[0]) / 2**20 if out and out[0].isdigit() else 0
    rss = sum(int(l.split()[1]) for l in out[1:] if l.startswith("VmRSS")) / 1024
    return rss, cur

peak = {c: [0, 0] for c in CONTAINERS}; stop = False
def sampler():
    while not stop:
        for c in CONTAINERS:
            rss, cur = mem_of(c); peak[c][0] = max(peak[c][0], rss); peak[c][1] = max(peak[c][1], cur)
        time.sleep(0.5)

async def job(client, body, out):
    t0 = time.perf_counter(); w0 = time.time(); rec = {"accepted": None, "first_layout": None, "done": None, "events": 0}
    async with client.stream("POST", f"{API}/jobs", content=body) as resp:
        async for line in resp.aiter_lines():
            if not line.startswith("data: "): continue
            ev = json.loads(line[6:]); t = (time.perf_counter() - t0) * 1000; rec["events"] += 1
            if ev["event"] == "job.accepted": rec["accepted"] = t; rec["c2s"] = (ev["t_in"] - w0) * 1000; rec["s2c"] = (time.time() - ev["t_ev"]) * 1000; rec["ingest_ms"] = ev.get("ingest_ms"); rec["body_ms"] = ev.get("body_ms"); rec["count_ms"] = ev.get("count_ms")
            elif ev["event"] == "page.layout" and rec["first_layout"] is None: rec["first_layout"] = t
            elif ev["event"] == "job.completed": rec["done"] = t
    out.append(rec)

def pct(xs, p): xs = sorted(x for x in xs if x is not None); return round(xs[min(len(xs) - 1, int(len(xs) * p))], 1) if xs else None

async def main():
    global stop
    httpx.post(f"{MOCK}/reset")
    if not NOMEM: threading.Thread(target=sampler, daemon=True).start()
    body = pdf_bytes(P); out = []
    async with httpx.AsyncClient(timeout=None, limits=httpx.Limits(max_connections=N + 10)) as client:
        t0 = time.perf_counter()
        tasks = [asyncio.create_task(job(client, body, out)) for _ in range(N)]
        if CHAOS:
            await asyncio.sleep(15); httpx.post(f"{MOCK}/chaos", params={"ep": "vlm", "mode": "429_storm", "seconds": 8})
            await asyncio.sleep(10); httpx.post(f"{MOCK}/chaos", params={"ep": "vlm", "mode": "latency_spike", "seconds": 8, "factor": 2.5})
        if KILL:
            await asyncio.sleep(30 if CHAOS else 20); subprocess.run(["docker", "kill", "-s", "KILL", "poc-worker-1-1"], capture_output=True)
            await asyncio.sleep(3); subprocess.run(["docker", "start", "poc-worker-1-1"], capture_output=True)
        await asyncio.gather(*tasks); wall = time.perf_counter() - t0
    stop = True; time.sleep(0.6)
    stats = httpx.get(f"{MOCK}/stats").json()
    print(json.dumps({
        "jobs": N, "pages": N * P, "completed": sum(1 for r in out if r["done"]), "wall_s": round(wall, 1),
        "pages_per_s": round(N * P / wall, 2),
        "ttfp_accepted_ms": {"p50": pct([r["accepted"] for r in out], .5), "p95": pct([r["accepted"] for r in out], .95), "max": pct([r["accepted"] for r in out], 1)},
        "ttfp_first_layout_ms": {"p50": pct([r["first_layout"] for r in out], .5), "p95": pct([r["first_layout"] for r in out], .95), "max": pct([r["first_layout"] for r in out], 1)},
        "ingest_ms": {"p50": pct([r.get("ingest_ms") for r in out], .5), "max": pct([r.get("ingest_ms") for r in out], 1)},
        "body_ms": {"p50": pct([r.get("body_ms") for r in out], .5), "max": pct([r.get("body_ms") for r in out], 1)},
        "count_ms": {"p50": pct([r.get("count_ms") for r in out], .5), "max": pct([r.get("count_ms") for r in out], 1)},
        "client_to_server_ms": {"p50": pct([r.get("c2s") for r in out], .5), "max": pct([r.get("c2s") for r in out], 1)},
        "server_to_client_ms": {"p50": pct([r.get("s2c") for r in out], .5), "max": pct([r.get("s2c") for r in out], 1)},
        "job_done_s": {"p50": round(pct([r["done"] for r in out], .5) / 1000, 1), "max": round(pct([r["done"] for r in out], 1) / 1000, 1)},
        "mock": stats,
        "peak_mb": {c: {"rss": round(v[0]), "cgroup": round(v[1])} for c, v in peak.items()},
        "peak_total_mb": {"rss": round(sum(v[0] for v in peak.values())), "cgroup": round(sum(v[1] for v in peak.values()))},
    }, indent=1))

asyncio.run(main())
