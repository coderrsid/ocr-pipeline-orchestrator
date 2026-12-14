"""POST /evaluate {predicted, ground_truth} (spec §14): small requests inline, large ones in a 1-worker pool."""
import asyncio
import json
import multiprocessing
from concurrent.futures import ProcessPoolExecutor

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from app.evalx import score, ted
from app.evalx.schema import TreeTooLarge, parse_tree

router = APIRouter()

MAX_BODY = 20 * 1024 * 1024
INLINE_COST = 2e5
_pool: ProcessPoolExecutor | None = None
_sem: asyncio.Semaphore | None = None


def get_pool():
    global _pool
    if _pool is None:  # lazy: a cold spawn costs hundreds of ms and most requests never need it
        _pool = ProcessPoolExecutor(1, mp_context=multiprocessing.get_context("spawn"))
    return _pool


def get_sem():
    global _sem
    if _sem is None:
        _sem = asyncio.Semaphore(2)
    return _sem


def _err(status, detail, **extra):
    return JSONResponse({"detail": detail, **extra}, status_code=status)


async def _body(request: Request) -> bytes | None:
    if int(request.headers.get("content-length") or 0) > MAX_BODY:
        return None
    buf = bytearray()
    async for chunk in request.stream():
        buf += chunk
        if len(buf) > MAX_BODY:
            return None
    return bytes(buf)


@router.post("/evaluate")
async def evaluate(request: Request):
    raw = await _body(request)
    if raw is None:
        return _err(413, f"body larger than {MAX_BODY} bytes")
    try:
        body = json.loads(raw)
        if not isinstance(body, dict) or "predicted" not in body or "ground_truth" not in body:
            raise ValueError("body must be an object with predicted and ground_truth")
        pred, gt = parse_tree(body["predicted"]), parse_tree(body["ground_truth"])
    except TreeTooLarge as e:
        return _err(413, str(e))
    except ValidationError as e:
        return _err(422, [{"loc": x["loc"], "msg": x["msg"]} for x in e.errors()])
    except ValueError as e:  # includes bad JSON
        return _err(422, str(e))
    try:
        if score.estimate(pred, gt) < INLINE_COST:
            return score.evaluate(pred, gt)
        sem = get_sem()
        try:
            await asyncio.wait_for(sem.acquire(), 0.1)
        except asyncio.TimeoutError:
            return JSONResponse({"detail": "evaluator busy"}, 503, headers={"Retry-After": "1"})
        try:  # raw dicts cross the process boundary; the worker re-parses them
            out = await asyncio.get_running_loop().run_in_executor(
                get_pool(), score.evaluate_raw, body["predicted"], body["ground_truth"])
        finally:
            sem.release()
        if out[0] == "expensive":
            return _err(422, out[2], cost=out[1])
        return out[1]
    except ted.TooExpensive as e:
        return _err(422, str(e), cost=e.cost)
