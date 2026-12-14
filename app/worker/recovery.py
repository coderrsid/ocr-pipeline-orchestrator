"""Crash recovery (§12.3): own-PEL drain on start, janitor reclaim of idle entries, dead-letter after
`dead_letter_reclaims`, spool sweep, and supervision so one crashed loop never stops the worker."""
import asyncio
import os
import random
import time

from app.core import keys, log
from app.core.messages import PageMsg
from app.core.settings import settings
from app.worker import pages


async def _dispatch(loop, stream: str, entries: list) -> int:
    """Start page tasks for (id, fields) entries; dead-letter those delivered more than N times.
    Returns how many were started."""
    gone = [mid for mid, f in entries if not f]  # deleted elsewhere (XACKDEL) but still in our PEL
    if gone:
        await loop.r.xack(stream, keys.GROUP, *gone)
    live = [(mid, f) for mid, f in entries if f and (stream, mid) not in loop.inflight_ids]  # already running here
    if not live:
        return 0
    async with loop.r.pipeline(transaction=False) as p:
        for mid, _ in live:
            p.xpending_range(stream, keys.GROUP, mid, mid, 1)
        counts = [x[0]["times_delivered"] if x else 0 for x in await p.execute()]
    n = 0
    for (mid, f), c in zip(live, counts):
        if c > settings.dead_letter_reclaims:
            await dead_letter(loop, stream, mid, f.get("m", ""), f"poison: delivered {c} times")
        else:
            n += loop.spawn(stream, mid, f.get("m", ""), time.monotonic())
    return n


async def dead_letter(loop, stream: str, mid: str, raw: str, reason: str):
    """q:dead + the give-up rule (layout → FAILED, VLM → low-confidence fallback), in one script call."""
    try:
        msg = PageMsg.loads(raw)
    except (ValueError, TypeError):
        msg = None
    log.get().warning("dead_lettered", stream=stream, msg_id=mid, reason=reason, raw=raw[:512])
    if msg is None:
        await loop.scripts.dead(stream, mid, raw, reason)
    elif await loop.give_up(msg, stream, mid, reason, dead=True) >= 0:
        await loop.cleanup_if_done(msg.job, await loop.r.hget(keys.job(msg.job), "path"))


async def drain_own_pending(loop) -> int:
    """Resume from the exact uncompleted pages: re-read this consumer's own PEL (`XREADGROUP … 0`) before
    any new (`>`) read, in batches no larger than the free slots."""
    n = 0
    for s in loop.streams:
        last = "0"
        while True:
            res = await loop.r.xreadgroup(keys.GROUP, loop.consumer, {s: last}, count=await loop.free_slots())
            entries = res[0][1] if res else []
            if not entries:
                break
            last = entries[-1][0]
            n += await _dispatch(loop, s, entries)
    log.get().info("own_pel_drained", loop=loop.name, consumer=loop.consumer, recovered=n)
    loop.drained.set()
    return n


async def reclaim(loop, idle_ms: int) -> int:
    """One janitor pass: XAUTOCLAIM entries idle > idle_ms from any consumer (one that died and never
    came back, or a task that left its entry pending). Returns how many were claimed."""
    n = 0
    for s in loop.streams:
        start = "0-0"
        while True:
            start, claimed, _ = await loop.r.xautoclaim(s, keys.GROUP, loop.consumer, idle_ms, start,
                                                        count=await loop.free_slots())
            n += len(claimed)
            await _dispatch(loop, s, claimed)
            if start == "0-0":
                break
    if n:
        log.get().info("janitor_claimed", loop=loop.name, claimed=n)
    return n


async def sweep_spool(r, data_dir: str, max_age_s: float = 60, limit: int = 100,
                      orphan_age_s: float = settings.spool_orphan_age_s) -> int:
    """Best effort: delete spooled `<job>.bin` files whose job is finished (> max_age_s old) or has no job
    hash (> orphan_age_s old: long, so a stalled upload that has no hash yet is never touched)."""
    now, old = time.time(), []
    with os.scandir(data_dir) as it:
        for e in it:
            try:
                if e.name.endswith(".bin") and e.is_file() and (age := now - e.stat().st_mtime) > max_age_s:
                    old.append((e.path, age))
            except OSError:  # deleted under us
                pass
    if len(old) > limit:  # random, so long-running live jobs can't starve the rest
        old = random.sample(old, limit)
    async with r.pipeline(transaction=False) as p:
        for path, _ in old:
            p.hget(keys.job(os.path.basename(path)[:-4]), "status")
        statuses = await p.execute()
    n = 0
    for (path, age), st in zip(old, statuses):
        if (st or "").startswith("COMPLETED") or (st is None and age > orphan_age_s):
            pages.forget(path)
            try:
                os.remove(path)
                n += 1
            except FileNotFoundError:
                pass
    if n:
        log.get().info("spool_swept", removed=n)
    return n


async def janitor(loop, idle_ms: int = int(settings.janitor_idle_s * 1000), every_s: float = 10,
                  spool: bool = False):
    while True:
        await asyncio.sleep(every_s)
        await loop.drained.wait()  # run() creates the groups and drains our own PEL first
        await reclaim(loop, idle_ms)
        if spool:
            await sweep_spool(loop.r, settings.data_dir)


async def supervise(name: str, factory, backoff_s: float = 1.0, log_every_s: float = 10.0):
    """Run `factory()` forever: restart it after `backoff_s` on any exception or return. Tracebacks are
    logged at most once per `log_every_s`, with the count of crashes suppressed since."""
    last, suppressed = -log_every_s, 0
    while True:
        try:
            await factory()
            log.get().error("task_exited", task=name)
        except asyncio.CancelledError:
            raise
        except Exception:
            if time.monotonic() - last >= log_every_s:
                last = time.monotonic()
                log.get().exception("task_crashed", task=name, suppressed=suppressed)
                suppressed = 0
            else:
                suppressed += 1
        await asyncio.sleep(backoff_s)
