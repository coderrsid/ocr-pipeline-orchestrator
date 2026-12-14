# Architecture

Python 3.12 asyncio and FastAPI; Redis 8.4 holds queues, state, rate limiters and events. § refers to the spec in `docs/superpowers/specs/`; results are from `bench/results/`; tuning deltas (a → b) and the quiet-host figure are Task 15 experiments, not committed runs.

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
- **`commit.lua`** makes every transition in one atomic call:
  - `XACKDEL`, then a CAS on the page state, so a duplicate commit is an acked no-op;
  - store the result;
  - `XADD` the next stage;
  - `INCR seq` and `XADD ev:{job} {seq}-1`;
  - advance `low_watermark`;
  - on the last page, emit `job.completed`, release admission and set TTLs.
- **Recovery.** Stable consumer names drain their own pending list first, resuming at the exact uncompleted page. The janitor reclaims entries idle > 30 s; after 5 reclaims a page goes to `q:dead`.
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

Peak memory, simultaneous whole-stack sum, from the `chaos_kill` 50 × 20 run:

| Container | RSS / cgroup MB | Note |
|---|---|---|
| api: 1 uvicorn + 2 page-count children | 133 / 77 | numpy/scipy imported lazily, on the first `/evaluate` |
| worker × 2 | 65 / 40–41 each | |
| mock | 61 / 44 | 20k-key LRU |
| redis | 46 / 18 | |
| **Total, 12 runs** | **361–375 / 206–220** | target < 500 |

A 100 MB upload grows the api by 0.7 MB RSS / anon (`bigpdf.txt`).

## 3. TED complexity

Zhang-Shasha with path-strategy selection, a simplified APTED.

- **Complexity.** Time O(n₁·n₂·min(d₁,l₁)·min(d₂,l₂)). Space O(n₁·n₂), using numpy tables per page subtree.
- **Strategy choice.** It runs whichever decomposition is cheaper: left-path, or right-path (left-path on the mirrored trees). Ordered TED is mirror-invariant, which a test checks on 200 random pairs.
- **Guard, before allocation:** n₁·n₂ ≤ 10⁶ cells per page pair (`MAX_CELLS`, ≤ 24 MB of tables: this bounds space); decomposition cost ≤ 2 × 10⁷ and cell-text Levenshtein work ≤ budget (bounds time). Else 422.
- **Execution.** Small inputs inline; large ones in a one-worker process pool (30 s timeout).
- **Measured** (`pytest tests/test_ted.py -s`; p99 of 50 runs, one timing at 500 nodes):
  - 50 nodes: bushy 6.7 ms, chain 1.2 ms, caterpillar 4.9 ms, zigzag 32.3 ms.
  - Caterpillar with 500 nodes: 183 ms, single timing. Plain Zhang-Shasha took 306 s on it in the POC.
  - Zigzag from 200 nodes is refused by the guard.

## 4. Trade-offs

| Decision | Why | Cost / production path |
|---|---|---|
| The fallback reuses the page's layout output | It is already in hand, so there is no extra call. | A fresh layout call is a one-line switch. |
| Effectively-once | At-least-once delivery; callee idempotency keys plus the commit CAS. The kill run computed 0 of 2,000 keys twice. | A call in flight at SIGKILL is re-sent once. |
| Spool to disk, then count pages in a child process | The PDF xref is at the end. A killable, rlimited child stops a hostile file stalling the loop. | Streaming split for TIFF or linearized PDF is not built. |
| FIFO plus a page-1 lane | Minimises mean job completion; small reorder window. Page 1 has priority at every gate. | A 100-page job delays others by about 10 s. The fix is fair queueing (§5). |
| **Deviation:** page 1 gets one in-slot retry after a fast non-timeout failure | A seeded 5xx hit page 1 in 64% of runs, giving a 370–520 ms tail. New attempt and token, no held wait. | Breaks §11's "every retry via `q:delay`". |
| **Deviation:** no-load RTT is the windowed p10, and retries are not sampled | Retries joining finished computations returned in ms and pinned the VLM limit to its floor. Chaos wall 157 → 125 s. | The 10 s window lets gradient2 ride out spikes up to about 10 s. A longer spike becomes the baseline. |
| **Deviation:** bucket recovery 3 s, not about 5 s | 5 s cost about 1 s per chaos run. | Risks a second 429. |
| **Deviation:** 1 uvicorn process with 2 page-count children, not 2 processes | A second process cost about 130 MB. Task 15 A/B: accepted p95 55–81 ms against 67 ms with 2 processes. | Scale with API replicas. |
| **Deviation:** 64 MiB byte budget; page 1 may pass an oversized hold only within a `max_slot_s` grace window | Bounds page bodies in flight without starving the oversized page. | The bound is twice the limit. |
| **Deviation:** byte-bounded pikepdf LRU, httpx response cycle broken, `MALLOC_MMAP_THRESHOLD_` set | Bodies free on refcount and go back to the OS. The bigpdf worker fell from 375 to 195 MB. | Relies on glibc and httpx internals. |
| `/evaluate` runs on request | Deterministic and stateless. | Next step: stream per-page metrics when ground truth arrives with the job. |
| Redis is a single point of failure (G4) | AOF everysec loses at most about 1 s. Lost commits are redone, and idempotency keys block a second inference. Restart test: no work lost or computed twice, but SSE returns HTTP 500 until Redis is back (known gap), and pending pages wait ~30 s for the janitor. | Sentinel or Cluster with replicas. |
| No job deadline (G5) | Admission bounds it: 5,000 pages ÷ 9.5 rps ≈ 9 min, plus page deadlines (layout 60 s, breaker 30 s). | Per-tenant SLA deadline. |
| The job id is the capability token | Auth is a non-goal. | Production adds auth and principal-scoped idempotency keys. |
| No Celery | `rate_limit` is per worker, not global; prefetch defeats backpressure; no asyncio, no atomic multi-key commit. | |

**POC lessons:** `to_thread` for sub-ms work convoys on the GIL (7 vs 124 ms); a queue-only priority lane gave an 860 ms first page (173 ms with priority at every gate); workers crashed on `BusyLoadingError` during AOF replay (now wait-for-`PING` plus restart).

**Measured against the targets** (shared macOS host, Colima, 8 vCPU, load average 5.5–12.4):

| Target | Result |
|---|---|
| Peak memory < 500 MB | **Met** in every run: 361–375 RSS / 206–220 cgroup |
| 0 % unhandled under a 429 storm | **Met**: 0 unhandled, 0 duplicate keys, the kill recovers |
| TED < 100 ms at 50 nodes | **Met**: 32 ms worst |
| TTFP to first SSE chunk (`job.accepted`) | **Met**: p95 49.7–120.7 ms across all 12 committed runs |
| TTFP to first `page.layout` (stricter) | **Missed**: p95 < 200 ms in only 5 of 9 plain runs, never 3 in a row (159–253 ms). Earlier quiet-host runs (Task 15) gave 141–174 ms. |
| Chaos wall ≤ 125 s | **Missed**: 125.9 and 128.2 s. Task 15 estimated the floor at ~122 s. |

The misses track host contention: under load the mock call rose 59 → 94 ms, read lag 2 → 35 ms, token wait 1 → 50 ms. Every stage inflates together; no single gate dominates.

## 5. Scale-out path

- **Redis Cluster.** Hash-tag every per-job key on `{id}` (`job:{id}`, `page:{id}:n`, `seq:{id}`, `ev:{id}`) so each commit touches one slot. Split the commit into a per-job commit plus an **outbox** step that enqueues the next stage on per-shard streams. Put each endpoint bucket on its own slot.
- **Fairness.** Per-tenant weighted fair queueing (per-job streams on a ring, or a virtual-time ZSET with leases).
- **Fewer VLM calls.** Skip the VLM on pages with a text layer; batch blocks from several pages per call.
- **Real model servers.** vLLM and SGLang are concurrency-bound, so the gradient limiter carries over.
- **Observability.** OpenTelemetry exporter; `traceparent` already propagates.
