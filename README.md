# OCR pipeline orchestrator

This service ingests multi-page PDFs and TIFFs and runs every page through a mocked fast layout model and a mocked slow VLM. It stays inside each model's rate limit, streams results out of order over SSE, survives a worker SIGKILL without running any inference twice, and scores output against ground truth with `POST /evaluate` (CER, WER, IoU and TED).

For the design, see [ARCHITECTURE.md](ARCHITECTURE.md). The full spec is `docs/superpowers/specs/2026-12-14-ocr-orchestrator-design.md`.

## Run

```
docker compose up -d --build
```

This starts `redis`, `api` (:8000), `worker-1`, `worker-2` and `mock` (:8001).

Submit a PDF and stream its events:

```
curl -N -H 'Accept: text/event-stream' -H 'Content-Type: application/pdf' --data-binary @doc.pdf localhost:8000/jobs
```

Without `Accept: text/event-stream`, the call returns `202 {job_id}`. Then use the endpoints below.

```
curl -N localhost:8000/jobs/<id>/events
```

This one is resumable with `Last-Event-ID`.

```
curl localhost:8000/jobs/<id>/result
```

This returns the assembled document. Metrics are at `/metrics` on the api (:8000) and on the workers (:9101 and :9102).

## Tests

```
docker compose run --rm tests pytest tests -v
```

These run against the compose Redis. The two chaos tests SIGKILL containers, so they run from the host:

```
python3.12 -m venv .venv && .venv/bin/pip install -e '.[dev]'
.venv/bin/pytest -m chaos -v
```

## Benchmark

Run these from the host venv. The load runs inside the docker network, and memory is sampled on the host.

```
.venv/bin/python -m bench.run --jobs 50 --pages 20 --out out.json
```

This is the 50 × 20 run: throughput, TTFP and the latency percentiles, job outcomes, and peak memory both as summed RSS and as cgroup.

```
.venv/bin/python -m bench.run --chaos
```

This adds a VLM 429 storm at t+15 s and a ×2.5 latency spike at t+25 s.

```
bench/chaos_kill.sh out.json
```

This SIGKILLs worker-1 mid-run, restarts it, and asserts 0 duplicate keys and 0 unhandled jobs.

```
.venv/bin/python -m bench.bigpdf
```

This uploads a ~100 MB PDF and asserts the api grows by less than 20 MB.

## `/evaluate` demo

The fixtures in `fixtures/eval/` hold ground truth taken from the mock's `/truth`, plus seeded perturbations of it. `python -m bench.gen_eval_fixtures` regenerates them.

```
jq '{predicted, ground_truth}' fixtures/eval/typos3_jitter5_move1.json \
  | curl -s -X POST localhost:8000/evaluate -H 'content-type: application/json' -d @-
```

This was observed on 2026-12-14, with `per_page` omitted:

```
{"cer":0.179775,"wer":0.298851,"iou":{"mean":0.759981,"p@0.5":0.95082,"r@0.5":0.95082,"f1":0.95082},
 "ted":2.222222,"teds":0.965278,"teds_s":0.96875,"elapsed_ms":4.4}
```

Every value falls inside the fixture's `expected_ranges`.

## Results (`bench/results/`)

Each row is a 50 jobs × 20 pages run. The plain runs are the current build, with 3 page-count children per API process; chaos and chaos_kill ran with 2 children, and chaos_kill also predates fix round 1, which changed only the hi-lane byte-budget gate. TTFP as the brief defines it (ingestion to first SSE chunk) is the Accepted column; First-layout is the stricter view. Latencies are in ms. The host is a shared macOS machine running Colima on 8 vCPU. Per-run detail and the host load average are in [bench/results/README.md](bench/results/README.md).

| Run | First-layout p95 | Accepted p95 (TTFP) | Wall (s) | Unhandled | Duplicate keys | Peak RSS / cgroup (MB) |
|---|---|---|---|---|---|---|
| plain_1 | **244.8** | 90.9 | 114.2 | 0 (1 degraded) | 0 | 397 / 218 |
| plain_2 | 147.4 | 45.7 | 113.6 | 0 | 0 | 402 / 224 |
| plain_3 | 187.5 | 47.2 | 112.3 | 0 | 0 | 406 / 228 |
| plain_4 | **202.3** | 56.6 | 115.1 | 0 (1 degraded) | 0 | 401 / 222 |
| chaos | 137.8 | 53.3 | **125.9** | 0 | 0 | 375 / 218 |
| chaos_kill | 143.0 | 55.2 | 113.4 | 0 | 0 | 368 / 218 |

**Honest summary:**

- Every run met all four scored targets:
  - memory under 500 MB, by both RSS and cgroup (361–406 MB RSS; the third page-count child costs about 37 MB);
  - 0 unhandled jobs and 0 duplicate inference, including through the SIGKILL;
  - TED under 100 ms at 50 nodes, with a worst shape of 32 ms;
  - TTFP under 200 ms by the brief's definition, ingestion to first SSE chunk (`job.accepted`): p95 45.7–120.7 ms across all 16 committed runs.
- **Stricter view, disclosed: time to the first `page.layout`.** Its p95 was under 200 ms in **7 of 13** plain runs, never 3 in a row (147–253 ms), at a host load average of 4.5–12.4. The 3-child set gave 244.8 / 147.4 / 187.5 / 202.3 ms (plain_4 was an extra run after the owner closed Chrome, which run 1 may have overlapped). Earlier quiet-host tuning runs (Task 15, not committed) gave 141–174 ms.
- **Our own internal recovery goal of a ≤ 125 s chaos wall, not a brief target, was not reached** (125.9 s and 128.2 s). The brief grades 0 unhandled jobs during 429 spikes, which both chaos runs met.
- The first-layout and wall misses track host contention, because every stage inflates together. ARCHITECTURE.md §4 has the analysis.

## Manual test: Redis restart mid-run (G4)

This test is not automated. Each run used:

```
.venv/bin/python -m bench.run --jobs 10 --pages 20 --out rr.json &
sleep 12; docker compose restart redis
```

**Run 1 (2026-12-14, commit a8517f3, before the fix).**
- Server side, no work was lost. 48 page tasks failed their commit and stayed pending. The janitor reclaimed them about 30 s later. The mock reported `dup_keys 0` and `max_computed_per_key 1`, and all 10 jobs completed 20/20.
- Client side, every open SSE stream dropped. The api answered **HTTP 500** to the reattaches, so the client gave up and counted all 10 jobs as unhandled.

**The fix.**
- The api maps every Redis `ConnectionError` (which includes `BusyLoadingError` during AOF replay) and `TimeoutError` to **503 + `Retry-After: 1`**. Clients already retry that.
- A worker loop re-drains its own pending list on the first good read after a Redis error, whether its read failed or a page task's commit did. Pending pages no longer wait for the 30 s janitor.

**Run 2 (2026-12-14, after the fix).** Two runs were made after the fix.
- An intermediate build triggered the re-drain only on a read error. It still completed 10/10, but worker-1's VLM loop never saw a read error, so its 25 pending pages waited for the janitor (20 claimed at +29 s, 4 at +39 s): wall 55.5 s.
- The final build gave these results:
  - **10/10 jobs completed, 0 degraded, 0 unhandled.**
  - **Wall time 26.3 s.**
  - **No duplicate work:** `dup_keys 0`, `max_computed_per_key 1`, 400 computed and 414 HTTP calls.
  - **Peak memory:** 342 MB RSS.
  - **Recovery timeline:**
    - Redis restarted at 06:02:01.
    - 46 VLM tasks failed their commit (24 on worker-1, 22 on worker-2) and stayed pending.
    - Both VLM loops re-drained them at 06:02:07.5–07.9, about 6–7 s later. The wait is the read-retry backoff, AOF replay, and a full slot set draining first.
    - The janitor claimed nothing.
  - **What the client saw:** all 10 open SSE streams broke mid-body. The api logs one `Exception in ASGI application` per stream, because headers were already sent, so no 503 is possible there. The client reattached all 10 with `Last-Event-ID` and got the full replay.
  - **The 503 path in this run:** Redis was back before any client reattached, so no reattach hit it (`retry_after_waits 0`).
  - **The 503 path checked directly:** with `docker compose stop redis`, `GET /jobs/x/events`, `GET /jobs/x/result` and `POST /jobs` each returned `503` with `retry-after: 1`. After `docker compose start redis`, the events route returned 404 again (the other two were not rechecked).
  - **Admission counters** were back at 0/0 afterwards.

**What remains.** A mid-stream break is still a dropped TCP stream plus a server traceback, not a clean SSE end; the client recovers by reattaching. Redis itself is still a single point of failure, and the production path is replicas (ARCHITECTURE §4).
