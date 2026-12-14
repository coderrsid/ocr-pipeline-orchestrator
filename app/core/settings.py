import os
from dataclasses import dataclass, fields


def _env(name, default):
    v = os.environ.get(name.upper())
    return default if v is None else type(default)(v)


@dataclass(frozen=True)
class Settings:
    redis_url: str = "redis://redis:6379/0"
    mock_url: str = "http://mock:8001"
    data_dir: str = "/data"
    worker: str = "worker-1"
    # token buckets (rate = long-run rps, cap = burst); reserve = tokens held back from ordinary pages
    layout_max_rps: float = 95.0
    layout_cap: int = 100
    layout_reserve: int = 50
    vlm_max_rps: float = 9.5
    vlm_cap: int = 10
    vlm_reserve: int = 0
    bucket_recover_s: float = 3.0  # time to climb from ~0 back to max_rps after a 429 (5 s cost ~1 s per chaos run, Task 15)
    # per-attempt timeouts (s) and attempts
    layout_timeout_s: float = 1.0
    vlm_timeout_s: float = 6.0
    max_attempts: int = 3
    # retries wait in q:delay, never in worker memory (§11): full-jitter backoff uniform(0, min(cap, base·2^n))
    retry_backoff_base_s: float = 0.2
    retry_backoff_cap_s: float = 2.0
    defer_s: float = 1.0  # breaker-open deferral, and the park after a 429 streak
    max_429_wait_s: float = 2.0  # §10.2: a 429 keeps the slot and waits min(Retry-After, this)
    max_429_streak: int = 5  # then the page is parked in q:delay so it never sits pending near janitor_idle_s
    mover_interval_s: float = 0.1
    max_slot_s: float = 15.0  # read → ack/park budget for one page task; well under janitor_idle_s (§12.3)
    # adaptive in-flight limits (min, max, initial, tolerance) per loop (§10.3)
    vlm_limit: tuple = (2, 32, 16, 2.0)
    hi_limit: tuple = (4, 32, 32, 1.5)
    layout_limit: tuple = (4, 64, 64, 1.5)
    worker_inflight_bytes: int = 64 * 1024**2  # extracted page bodies one worker holds at once (§17)
    # circuit breaker: open when >= fail_ratio of the last `window` calls failed
    breaker_window: int = 20
    breaker_fail_ratio: float = 0.5
    breaker_open_s: float = 5.0
    breaker_deadline_s: float = 30.0
    layout_deadline_s: float = 60.0
    # recovery
    janitor_idle_s: float = 30.0
    dead_letter_reclaims: int = 5
    spool_orphan_age_s: float = 900.0  # a spool with no job hash is swept only after this (stalled upload)
    retention_s: int = 3600  # job/page/seq/ev keys expire this long after job.completed (§12.3)
    # admission / limits
    max_active_pages: int = 5000
    max_spool_bytes: int = 10 * 1024**3
    max_upload_bytes: int = 200 * 1024**2
    max_pages: int = 100
    sse_max_streams: int = 512  # concurrent SSE streams per API process (one blocking Redis socket each)
    eval_budget: float = 2e8  # /evaluate: max estimated work (DP cells + text-Levenshtein steps) per request
    eval_timeout_s: float = 30.0  # /evaluate pool call; on timeout the pool is killed and the client gets 503
    pagecount_children: int = 3  # per API process; counts are serialised per child (§17: ~37 MB each)
    pagecount_max_waiters: int = 64  # per child (so 3 x 64 per API process); the 2 s lock wait is the head-of-line bound


def load() -> Settings:
    return Settings(**{f.name: _env(f.name, f.default) for f in fields(Settings)})


settings = load()
