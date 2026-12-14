"""POST /evaluate {predicted, ground_truth} (spec §14): small requests inline, large ones in a 1-worker pool."""
import asyncio
import concurrent.futures
import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from app.core.settings import settings

router = APIRouter()

cfg = settings
MAX_BODY = 20 * 1024 * 1024
BIG_BODY = 1024 * 1024  # larger bodies are parsed in the pool, not on the event loop
INLINE_COST = 2e5
ACQUIRE_S = 0.1  # wait for the pool slot; busy -> 503
BUFFER_CAP = 2 * MAX_BODY  # body bytes held by all /evaluate requests at once; over it -> 503 (no unbounded buffer)
_buffered = 0
_pool: ProcessPoolExecutor | None = None
_sem: asyncio.Semaphore | None = None


def get_pool():
    global _pool
    if _pool is None:  # lazy: a cold spawn costs hundreds of ms and most requests never need it
        _pool = ProcessPoolExecutor(1, mp_context=multiprocessing.get_context("spawn"))
    return _pool


def shutdown_pool(only=None):
    """Drop the pool without waiting and kill its worker(s): a stuck evaluation must not outlive its request.
    `only`: act only if it is still the current pool (a late failure must not kill a newer healthy one)."""
    global _pool
    pool = _pool
    if only is not None and only is not pool:
        return
    _pool = None
    if pool is not None:
        procs = list(getattr(pool, "_processes", {}).values())
        pool.shutdown(wait=False, cancel_futures=True)
        for p in procs:
            p.kill()


def get_sem():
    global _sem
    if _sem is None:
        _sem = asyncio.Semaphore(1)  # = pool size, so wait_for below measures run time, never queue time
    return _sem


def _err(status, detail, **extra):
    return JSONResponse({"detail": detail, **extra}, status_code=status)


def _busy():
    return JSONResponse({"detail": "evaluator busy"}, 503, headers={"Retry-After": "1"})


class _Full(Exception):
    pass


async def _body(request: Request, held: list) -> bytes | None:
    """Reads the body, charging every byte to the global BUFFER_CAP; held[0] is what this request owes back."""
    global _buffered
    if int(request.headers.get("content-length") or 0) > MAX_BODY:
        return None
    buf = bytearray()
    async for chunk in request.stream():
        if _buffered + len(chunk) > BUFFER_CAP:
            raise _Full()
        _buffered += len(chunk)
        held[0] += len(chunk)
        buf += chunk
        if len(buf) > MAX_BODY:
            return None
    return bytes(buf)


def _reply(out: tuple):
    tag = out[0]
    if tag == "ok":
        return out[1]
    if tag == "expensive":
        return _err(422, out[2], cost=out[1])
    return _err(413 if tag == "toolarge" else 422, out[1])


async def _in_pool(raw: bytes):
    sem = get_sem()
    try:
        await asyncio.wait_for(sem.acquire(), ACQUIRE_S)
    except asyncio.TimeoutError:
        return _busy()
    pool = get_pool()
    from app.evalx import score  # lazy: numpy/scipy/rapidfuzz cost ~50 MB per API process (§17), only /evaluate needs them
    try:
        out = await asyncio.wait_for(
            asyncio.get_running_loop().run_in_executor(pool, score.run_bytes, raw), cfg.eval_timeout_s)
    except (asyncio.TimeoutError, BrokenProcessPool):
        shutdown_pool(pool)  # a fresh pool on the next request
        return _busy()
    except (asyncio.CancelledError, concurrent.futures.CancelledError):
        if asyncio.current_task().cancelling():
            raise  # the request itself was cancelled (client gone)
        return _busy()  # the future was cancelled by a pool shutdown
    finally:
        sem.release()
    return _reply(out)


@router.post("/evaluate")
async def evaluate(request: Request):
    global _buffered
    held = [0]
    try:
        return await _evaluate(request, held)
    finally:
        _buffered -= held[0]  # released only when the request is done with the body


async def _evaluate(request: Request, held: list):
    try:
        raw = await _body(request, held)
    except ValueError:
        return _err(400, "malformed Content-Length")
    except _Full:
        return _busy()
    if raw is None:
        return _err(413, f"body larger than {MAX_BODY} bytes")
    if len(raw) > BIG_BODY:
        return await _in_pool(raw)
    from app.evalx import score
    out = score.run_bytes(raw, INLINE_COST)
    return await _in_pool(raw) if out[0] == "pool" else _reply(out)
