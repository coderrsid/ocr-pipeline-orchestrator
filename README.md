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

Each row is a 50 jobs × 20 pages run; chaos_kill is from set 2, before fix round 1, which changed only the hi-lane byte-budget gate. Latencies are in ms. The host is a shared macOS machine running Colima on 8 vCPU. Per-run detail and the host load average are in [bench/results/README.md](bench/results/README.md).

| Run | First-page p95 | Accepted p95 | Wall (s) | Unhandled | Duplicate keys | Peak RSS / cgroup (MB) |
|---|---|---|---|---|---|---|
| plain_1 | 172.8 | 65.1 | 113.8 | 0 | 0 | 361 / 206 |
| plain_2 | 159.2 | 49.7 | 116.5 | 0 | 0 | 366 / 211 |
| plain_3 | **253.0** | 120.7 | 113.4 | 0 | 0 | 369 / 214 |
| chaos | 137.8 | 53.3 | **125.9** | 0 | 0 | 375 / 218 |
| chaos_kill | 143.0 | 55.2 | 113.4 | 0 | 0 | 368 / 218 |

**Honest summary:**

- Every run met three targets:
  - memory under 500 MB, by both RSS and cgroup;
  - 0 unhandled jobs and 0 duplicate inference, including through the SIGKILL;
  - TED under 100 ms at 50 nodes, with a worst shape of 32 ms.
- Time to the first SSE chunk (`job.accepted`) was under 200 ms in every run: p95 49.7–120.7 ms across all 12 committed runs.
- **Time to the first `page.layout` missed.** Its p95 was under 200 ms in only **5 of 9** plain runs, never 3 in a row, at a host load average of 5.5–12.4. Earlier quiet-host tuning runs (Task 15, not committed) gave 141–174 ms.
- **The chaos run missed the ≤ 125 s wall** (125.9 s and 128.2 s).
- The misses track host contention, because every stage inflates together. ARCHITECTURE.md §4 has the analysis.

## Manual test: Redis restart mid-run (G4)

This test is not automated. It was run on 2026-12-14 against the stack at commit a8517f3:

```
.venv/bin/python -m bench.run --jobs 10 --pages 20 --out rr.json &
sleep 12; docker compose restart redis
```

**What happened:**

- **Server side, no work was lost.**
  - Redis came back healthy with AOF enabled (`aof_last_write_status:ok`).
  - In-flight commits failed with `ConnectionError`, and 48 page tasks were left pending (`page_task_error_left_pending`). The mover and the read loops logged errors, two loops restarted under supervision, and both worker containers stayed up.
  - About 30 s later, the janitor reclaimed all 48 entries (2 + 8 + 6 + 32) and re-sent them.
  - The mock answered from its idempotency cache. The final mock `/stats`: `computed_total 400` for 10 × 20 × 2 keys, `max_computed_per_key 1`, `dup_keys 0`, and 418 HTTP calls.
  - All 10 jobs reached `COMPLETED` with 20/20 pages final and 0 low-confidence pages.
  - Nothing visible fell inside the ≤ 1 s AOF loss window. Any commit lost there would be redone the same way.
- **Client side, the streams broke.**
  - Every open SSE stream dropped. The benchmark client reattached with `Last-Event-ID` (10 reattaches), but the api answered **HTTP 500** while Redis was restarting. The client gave up and counted the 10 jobs as unhandled after 10.9 s.
  - A client that retries the reattach with a backoff is expected to get the full replay, since `ev:{job}` is durable. This was not exercised.
  - **Known gap:** the api surfaces a Redis outage as 500 instead of 503 with `Retry-After`.
  - Recovery latency is bounded by the janitor's 30 s idle threshold.
