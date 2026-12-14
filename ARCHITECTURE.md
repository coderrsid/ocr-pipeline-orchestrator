# Architecture

Python 3.12 asyncio and FastAPI; Redis 8.4 holds queues, state, rate limiters and events. Results are from `bench/results/`; tuning deltas (a → b) and the quiet-host figure come from tuning experiments, not committed runs.

## 1. Queue and state machine

```
client ─POST /jobs (streamed)─▶ api ─spool─▶ /data/{job}.bin   (no fsync, fadvise DONTNEED)
  ▲                              │ admit.lua → page-count child (rlimited, killable) → MULTI:
  │ SSE id=seq                   │   hashes, XADD p1→q:layout:hi, p2..N→q:layout, ev 0-1 job.accepted
  └── XREAD ev:{job} ◀── redis ◀─┘
                          ▲  │ XREADGROUP COUNT = limit−inflight
             commit.lua ──┘  ▼
  worker-1/2: loops hi | layout | vlm ── bucket.lua · gradient limiter · breaker ──▶ mock
              mover (q:delay → stream, 100 ms) · janitor (XAUTOCLAIM idle 30 s) · dead.lua
```

- **Claim check.** Messages carry `{job, page, stage, attempt, trace}`, never bytes.
- **States.**
  - Job: `ACCEPTED → PROCESSING → COMPLETED | COMPLETED_DEGRADED`. There is no dropped state.
  - Page: `PENDING → LAYOUT_DONE → FINAL(vlm) | FINAL(fallback, low) | FAILED`.
- **`commit.lua`** makes every transition in one atomic call: `XACKDEL` then a CAS on the page state (a duplicate commit is an acked no-op), store the result, `XADD` the next stage, `INCR seq` + `XADD ev:{job} {seq}-1`, advance `low_watermark`; on the last page, `job.completed`, release admission, set TTLs.
- **Recovery.** Stable consumer names drain their own pending list on start, and again on the first good read after a Redis error. The janitor reclaims entries idle > 30 s; after 5 reclaims a page goes to `q:dead` (`MAXLEN ~10000`).
- **Model idempotency.** Each request carries `Idempotency-Key {job}:{page}:{stage}`, `X-Attempt` and `traceparent`. The mock caches successes and joins in-flight computations, so a re-send after SIGKILL computes nothing twice.
- **Streaming (B3).** SSE `id` = `seq`. Every event starts with `low_watermark` and `window`; `Last-Event-ID` replays exactly. `job.accepted` is yielded from the handler.

## 2. Backpressure and memory bounds

| Layer | Mechanism | Bound |
|---|---|---|
| Admission (`admit.lua`) | Reserves 100 pages and `Content-Length` (or 200 MB) before the body is read. The unused part is released after counting. | 5,000 pages / 10 GB, else 429 + `Retry-After` |
| Rate (`bucket.lua`) | One bucket per endpoint, shared by all workers, timed with Redis `TIME`. | Layout 95 rps, capacity 100, 50 reserved for page 1. VLM 9.5 rps, capacity 10. |
| AIMD | A 429 halves the rate, at most once per second. The rate climbs back to max over 3 s. A 429 never spends retry budget. | Floor 1 rps |
| In-flight, per loop | Gradient: `limit·clamp(tol·p10/ewma, .5, 1)+√limit`. Samples come from attempt-0 successes only. A timeout multiplies the limit by 0.9. | VLM 2–32, layout 4–64, hi 4–32 |
| Reads | `XREADGROUP COUNT = limit − inflight`. Unread work stays in Redis as refs. | No local backlog |
| Waits | Backoff and breaker deferrals go to the `q:delay` zset, and a mover re-queues them. | No waits held in memory |
| Bytes, per worker | `ByteBudget` 64 MiB over extracted bodies. An oversized page waits alone. | < 128 MiB |
| PDF handles | LRU bounded by count and bytes. | 8 handles / 32 MiB |
| Redis | `maxmemory 128mb noeviction`, delete-on-ack, TTLs. | 128 MB |

Peak memory, simultaneous whole-stack sum, from the `chaos_kill` 50 × 20 run (2 page-count children); the api row also gives the current 3-child build:

| Container | RSS / cgroup MB | Note |
|---|---|---|
| api: 1 uvicorn + page-count children | 133 / 77 with 2; 170 / 89 with 3 | numpy/scipy imported lazily, on the first `/evaluate` |
| worker × 2 | 65 / 40–41 each | |
| mock | 61 / 44 | 20k-key LRU |
| redis | 46 / 18 | |
| **Total, 16 runs** | **361–406 / 206–228** (3 children: 397–406 / 218–228) | target < 500 |

A 100 MB upload grows the api by 0.7 MB RSS / anon (`bigpdf.txt`).

## 3. TED complexity

Zhang-Shasha with path-strategy selection, a simplified APTED.

- **Complexity.** Time O(n₁·n₂·min(d₁,l₁)·min(d₂,l₂)). Space O(n₁·n₂), using numpy tables per page subtree.
- **Strategy choice.** It runs whichever decomposition is cheaper: left-path, or right-path (left-path on the mirrored trees). Ordered TED is mirror-invariant, which a test checks on 200 random pairs.
- **Guard, before allocation:** n₁·n₂ ≤ 10⁶ cells per page pair (`MAX_CELLS`, ≤ 24 MB of tables: this bounds space); decomposition cost ≤ 2 × 10⁷ and cell-text Levenshtein work ≤ budget (bounds time). Else 422.
- **Execution.** Small inputs inline; large ones in a one-worker process pool (30 s timeout).
- **Measured** (`pytest tests/test_ted.py -s`, p99 of 50 runs): 50 nodes: bushy 6.7 ms, chain 1.2 ms, caterpillar 4.9 ms, zigzag 32.3 ms. Caterpillar 500: 183 ms (one timing; plain Zhang-Shasha 306 s in the POC). Zigzag ≥ 200 nodes is refused.

## 4. Trade-offs

| Decision | Why | Cost / production path |
|---|---|---|
| The fallback reuses the page's layout output | It is already in hand, so there is no extra call. | A fresh layout call is a one-line switch. |
| Effectively-once | At-least-once delivery; callee idempotency keys plus the commit CAS. The kill run computed 0 of 2,000 keys twice. | A call in flight at SIGKILL is re-sent once. |
| Spool to disk, then count pages in a child process | The PDF xref is at the end. A killable, rlimited child stops a hostile file stalling the loop. | Streaming split for TIFF or linearized PDF is not built. |
| FIFO plus a page-1 lane | Minimises mean job completion; small reorder window. Page 1 has priority at every gate. | A 100-page job delays others by about 10 s. The fix is fair queueing (section 5). |
| **Tuned after measuring:** page 1 gets one in-slot retry after a fast non-timeout failure | A seeded 5xx hit page 1 in 64% of runs (370–520 ms tail). | The one retry that skips `q:delay`. |
| **Tuned after measuring:** no-load RTT is the windowed p10; retries are not sampled | Retries joining finished computations returned in ms and pinned the VLM limit to its floor. Chaos wall 157 → 125 s. | A spike longer than the 10 s window becomes the baseline. |
| **Tuned after measuring:** bucket recovery 3 s, not about 5 s | 5 s cost about 1 s per chaos run. | Risks a second 429. |
| **Tuned after measuring:** 1 uvicorn process with 3 page-count children, not 2 processes | A second process cost ~130 MB for no gain (accepted p95 55–81 vs 67 ms). The counter is the largest queue on the first-page path, so a third child was added: +37 MB (api 133 → 170 MB), no clear latency change (set 1 vs 2–4). | Scale with API replicas. |
| **Tuned after measuring:** 64 MiB byte budget; page 1 may pass an oversized hold only within a `max_slot_s` grace window | Bounds page bodies in flight without starving the oversized page. | The bound is twice the limit. |
| **Tuned after measuring:** byte-bounded pikepdf LRU, httpx response cycle broken, `MALLOC_MMAP_THRESHOLD_` set | Bodies free on refcount and go back to the OS (bigpdf worker 375 → 195 MB). | Relies on glibc and httpx internals. |
| `/evaluate` runs on request | Stateless; buffered bodies capped at 40 MB in total (503 over it). The first call imports numpy/scipy on the loop (0.2–0.9 s, once). | Stream per-page metrics when ground truth arrives with the job. |
| Redis is a single point of failure | AOF everysec loses ≤ ~1 s; lost commits are redone, idempotency keys block a second inference. Restart test: nothing lost or computed twice; api 503 + `Retry-After` while down; SSE streams break and reattach by `Last-Event-ID`; pending pages resume in 6–7 s, not 30 s. | Sentinel or Cluster with replicas. |
| Admission reservation can leak | The error-path release retries ~5 s across a Redis blip. An API SIGKILL between admit and commit still leaks ≤ 100 pages + the bytes; enough leaks mean 429 on every upload. The reverse case, an `EXEC` that applied but whose reply was lost, releases twice (error path, then `job.completed`) and deletes that job's spool, so it ends degraded and the counter under-counts. Recover: `DEL ingest:reserved_pages ingest:reserved_bytes` with no upload in flight. | Per-upload lease keys with a TTL, or recount from live job hashes at startup. |
| No job deadline | Admission bounds it: 5,000 pages ÷ 9.5 rps ≈ 9 min, plus page deadlines (layout 60 s, breaker 30 s). | Per-tenant SLA deadline. |
| The job id is the capability token | Auth is a non-goal. | Production adds auth and principal-scoped idempotency keys. |
| No Celery | `rate_limit` is per worker; prefetch defeats backpressure; no atomic multi-key commit. | |

**POC lessons:** `to_thread` for sub-ms work convoys on the GIL (7 vs 124 ms); a queue-only priority lane gave an 860 ms first page (173 ms with priority at every gate).

**Measured against the targets** (shared macOS host, Colima, 8 vCPU, load average 4.5–12.4; 16 committed runs, `bench/results/README.md`):

| Target | Result |
|---|---|
| Peak memory < 500 MB | **Met** in every run: 361–406 RSS / 206–228 cgroup |
| 0 % unhandled under a 429 storm | **Met**: 0 unhandled, 0 duplicate keys, the kill recovers |
| TED < 100 ms at 50 nodes | **Met**: 32 ms worst |
| TTFP < 200 ms, ingestion to first SSE chunk (brief's definition; `job.accepted`) | **Met**: p95 45.7–120.7 ms in all 16 runs |
| Disclosure, stricter view: first `page.layout` p95 | Not the brief's metric. < 200 ms in 7 of 13 plain runs, never 3 in a row (147–253 ms); 3-child set p95 245 / 147 / 188 / 202 ms, max 280 / 194 / 201 / 203 ms, at load 4.5–7.5. |
| Chaos wall ≤ 125 s: our own internal recovery goal, not a brief target (the brief grades 0 unhandled jobs during 429 spikes, met above) | Not reached: 125.9 and 128.2 s. Tuning analysis put the floor at ~122 s. |

The first-layout and wall misses track host contention: under load the mock call rose 59 → 94 ms, read lag 2 → 35 ms, token wait 1 → 50 ms. Every stage inflates together; no single gate dominates.

## 5. Scale-out path

- **Redis Cluster.** Hash-tag per-job keys on `{id}` so each commit touches one slot; split the commit into a per-job commit plus an **outbox** step that enqueues on per-shard streams.
- **Fairness.** Per-tenant weighted fair queueing (per-job streams on a ring, or a virtual-time ZSET with leases).
- **Fewer VLM calls.** Skip the VLM on pages with a text layer.
- **Real model servers.** vLLM and SGLang are concurrency-bound, so the gradient limiter carries over.
