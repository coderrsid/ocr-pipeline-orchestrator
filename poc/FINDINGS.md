# POC findings (2026-12-14, throwaway spike)

Setup: docker compose (redis 8.4, api, 2 workers, mock) on Docker Desktop / macOS, 8 vCPU.
Load: 50 concurrent jobs x 20 pages = 1,000 pages. Latency runs from inside the docker network.

| Check | Result | Target |
|---|---|---|
| Throughput | 8.8–8.95 pages/s, 113 s for 1,000 pages (VLM-bound, ceiling 9.5) | — |
| TTFP `job.accepted` | p50 62 ms, p95 65 ms, max 74 ms | < 200 ms |
| TTFP first real page (`page.layout`) | p50 173 ms, p95 178 ms, max 332 ms | < 200 ms |
| 429 storm + latency spike + SIGKILL worker-1 | 50/50 jobs complete, 17 x 429 served, 0 unhandled | 0% unhandled |
| Duplicate inference after SIGKILL | 0 keys computed twice (2,000 / 2,000 exactly once); worker-1 recovered 8 pending pages on restart, janitor claimed 1 | 0 |
| Peak memory, whole stack (under chaos + kill) | 361 MB summed RSS / 224 MB cgroup (api with 2 uvicorn procs = 165 RSS) | < 500 MB |
| TED 50 nodes | bushy 1.8 ms, caterpillar 0.9 ms, zigzag 10.6 ms (after strategy fix) | < 100 ms |

## What changed in the design because of the spike
1. **No `asyncio.to_thread` for sub-ms work.** 50 concurrent page counts: 7 ms total inline vs 124 ms p50 via to_thread (GIL convoy, 5 ms switch interval). Inline for small work; threads/processes only for long work (real page rendering).
2. **Priority must hold at every gate, not just the queue.** Page-1 lane alone: first-page p50 860 ms. Fix: own consumer loop + own in-flight slots for the hi lane, and 50 layout tokens reserved for it in the shared bucket (`reserve` arg in Lua). Result: 173 ms p50.
3. **First SSE chunk is sent from the handler**, not read back from Redis; SSE readers share a pool. Redis pool pre-warmed at startup (64 connections). Together: 134 → 91 ms.
4. **API runs 2 uvicorn processes**: 91 → 62 ms accepted, 204 → 173 ms first page. Cost ~60 MB RSS.
5. **TED: Zhang-Shasha alone is a DoS risk.** 500-node caterpillar took 306 s. Fix: pick left or right path decomposition by computed cost (ordered TED is mirror-invariant; verified on 200 random pairs), plus a cost guard (reject above 2e7 cells). Caterpillar 500 → 88 ms; zigzag 200+ rejected.
6. **Workers crashed on `BusyLoadingError`** while Redis replayed AOF; nothing restarted them and the run hung. Fix: wait-for-ready loop + `restart: on-failure`. Supervision is required, not optional.
7. **Measure latency inside the docker network.** Docker Desktop's port proxy added tens of ms per request.
8. **Spool without fsync, with `posix_fadvise(DONTNEED)`.** Keeps upload page cache out of the container's memory figure.

## Still open / not exercised by the spike
- First-page max 332 ms (one outlier per run); p95 is under target but tail needs a look (likely bucket-reserve contention when hi tasks start before tokens refill).
- AIMD recovery is slow: chaos run took 149 s vs 113 s. Additive step (1% of max per success) is too timid; tune.
- Delay queue for waiting messages (reviewer item 1), circuit breaker, fallback path, admission control, `/evaluate` endpoint, adaptive in-flight limiter: designed, not spiked.
- Numbers are from macOS Docker Desktop; a Linux host should be faster, not slower.
