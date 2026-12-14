"""POST /jobs ingestion (§8): admit, spool the upload to disk in bounded chunks, count pages, enqueue atomically."""
import asyncio
import json
import os
import time
import uuid
from dataclasses import dataclass

from fastapi import HTTPException, Request
from python_multipart.exceptions import MultipartParseError
from python_multipart.multipart import MultipartParser, parse_options_header
from redis.exceptions import ConnectionError as RedisConnectionError, TimeoutError as RedisTimeoutError, WatchError

from app.api.pagecount import PageCountBusy, PageCountError
from app.core import keys, log
from app.core.messages import PageMsg
from app.core.settings import settings as cfg  # tests swap this module attribute

SLACK = 64 * 1024  # multipart framing allowance over the file cap
MAX_HDR, MAX_HDRS = 8192, 16
MAGIC = ((b"%PDF", "pdf"), (b"II*\0", "tiff"), (b"MM\0*", "tiff"), (b"\x89PNG", "png"), (b"\xff\xd8\xff", "jpeg"))


@dataclass
class Job:
    id: str
    total: int
    path: str
    accepted_event: dict


def sniff(head: bytes):
    return next((k for m, k in MAGIC if head.startswith(m)), None)


class Sink:
    """Appends file bytes straight to disk (inline: a page-cache write is microseconds) and sniffs the type."""

    def __init__(self, path):
        self.f, self.n, self.head, self.kind = open(path, "wb"), 0, b"", None

    def write(self, data: bytes):
        self.n += len(data)
        if self.n > cfg.max_upload_bytes:
            raise HTTPException(413, "upload exceeds 200 MB")
        if self.kind is None:
            self.head += data[: 8 - len(self.head)]
            if len(self.head) >= 8:
                self.check()
        self.f.write(data)

    def check(self):
        self.kind = sniff(self.head)
        if self.kind is None:
            raise HTTPException(415, "unsupported file type")

    def finish(self):
        if not self.n:
            raise HTTPException(422, "empty upload")
        if self.kind is None:
            self.check()
        self.f.close()


async def _stream(request):
    """Every byte off the wire counts against the cap, whatever part it belongs to."""
    n = 0
    async for chunk in request.stream():
        n += len(chunk)
        if n > cfg.max_upload_bytes + SLACK:
            raise HTTPException(413, "upload exceeds 200 MB")
        yield chunk


async def _drain_raw(request, sink):
    async for chunk in _stream(request):
        sink.write(chunk)


async def _drain_multipart(request, sink_factory):
    _, opts = parse_options_header(request.headers["content-type"])
    if not opts.get(b"boundary"):
        raise HTTPException(400, "multipart boundary missing")
    st = {"sink": None, "name": b"", "hdr": {}, "val": b"", "skip": False}

    def on_hf(d, s, e):
        st["name"] += d[s:e]
        if len(st["name"]) > MAX_HDR:
            raise HTTPException(400, "multipart header too large")

    def on_hv(d, s, e):
        st["val"] += d[s:e]
        if len(st["val"]) > MAX_HDR:
            raise HTTPException(400, "multipart header too large")

    def on_he():
        if len(st["hdr"]) >= MAX_HDRS:
            raise HTTPException(400, "too many multipart headers")
        st["hdr"][st["name"].lower()] = st["val"]
        st["name"] = st["val"] = b""

    def on_hdone():
        _, o = parse_options_header(st["hdr"].get(b"content-disposition", b""))
        st["cur"] = st["sink"] is None and b"filename" in o  # only the first file part is kept
        if st["cur"]:
            st["sink"] = sink_factory()
        st["hdr"] = {}

    def on_data(d, s, e):
        if st["cur"]:
            st["sink"].write(d[s:e])

    def on_end(): st["cur"] = False

    p = MultipartParser(opts[b"boundary"], {"on_header_field": on_hf, "on_header_value": on_hv,
                                            "on_header_end": on_he, "on_headers_finished": on_hdone,
                                            "on_part_data": on_data, "on_part_end": on_end})
    try:
        async for chunk in _stream(request):
            p.write(chunk)
        p.finalize()
    except MultipartParseError as e:
        raise HTTPException(400, "malformed multipart body") from e
    return st["sink"]


async def _existing(r, jid) -> Job:
    total, path = await r.hmget(keys.job(jid), "total_pages", "path")
    ent = await r.xrange(keys.ev(jid), "0-1", "0-1")
    return Job(jid, int(total or 0), path or "", json.loads(ent[0][1]["e"]) if ent else {})


async def ingest(request: Request) -> Job:
    r, scripts = request.app.state.r, request.app.state.scripts
    ikey = request.headers.get("idempotency-key")
    if ikey and (won := await r.get(keys.idem(ikey))):
        return await _existing(r, won)
    cl = request.headers.get("content-length")
    nbytes = int(cl) if cl and cl.isdigit() else cfg.max_upload_bytes
    if nbytes > cfg.max_upload_bytes:
        raise HTTPException(413, "upload exceeds 200 MB")
    if not await scripts.admit(cfg.max_pages, nbytes):  # reserved before the body is read
        raise HTTPException(429, "ingest budget full", headers={"Retry-After": "2"})
    held_pages, held_bytes, committed = cfg.max_pages, nbytes, False
    jid = uuid.uuid4().hex
    trace = log.trace_id_from(request.headers.get("traceparent"))
    log.bind(trace_id=trace, job_id=jid)  # this request's task context only
    path = os.path.join(cfg.data_dir, f"{jid}.bin")
    sink = None
    try:
        t_in = time.time()
        t0 = time.perf_counter()
        if request.headers.get("content-type", "").startswith("multipart/form-data"):
            def mk():
                nonlocal sink
                sink = Sink(path)
                return sink
            await _drain_multipart(request, mk)
            if sink is None:
                raise HTTPException(422, "no file part")
        else:
            sink = Sink(path)
            await _drain_raw(request, sink)
        sink.finish()
        if hasattr(os, "posix_fadvise"):  # keep spooled pages out of the container's memory figure
            fd = os.open(path, os.O_RDONLY)
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            os.close(fd)
        t_spooled = time.perf_counter()
        try:  # returns or raises only once the child is done with the file (killed and reaped on timeout)
            total = await request.app.state.counter.count(path, sink.kind, cfg.max_pages)
        except PageCountError as e:
            raise HTTPException(422, "page count timed out" if e.args[0] == "timeout" else e.args[0]) from None
        except PageCountBusy:
            raise HTTPException(503, "page counter busy", headers={"Retry-After": "1"}) from None
        except (TimeoutError, RuntimeError):  # a fresh child failed to start (START_WAIT, or no handshake)
            raise HTTPException(503, "page counter unavailable", headers={"Retry-After": "1"}) from None
        if not 1 <= total <= cfg.max_pages:
            raise HTTPException(422, f"page count {total} outside 1..{cfg.max_pages}")
        t_counted = time.perf_counter()
        await scripts.release(cfg.max_pages - total, nbytes - sink.n)  # keep what the job really uses
        held_pages, held_bytes = total, sink.n

        event = {"event": "job.accepted", "seq": 0, "job_id": jid, "trace_id": trace, "total_pages": total,
                 "low_watermark": 0, "window": [1, 0]}
        now = int(time.time() * 1000)
        async with r.pipeline(transaction=True) as p:
            if ikey:  # claim the key inside the commit: WATCH + check + SET all ride the same EXEC
                await p.watch(keys.idem(ikey))
                if won := await p.get(keys.idem(ikey)):
                    return await _existing(r, won)
                p.multi()
                p.set(keys.idem(ikey), jid, ex=86400)
            p.hset(keys.job(jid), mapping={
                "id": jid, "path": path, "mime": sink.kind, "status": "ACCEPTED", "created_ms": now,
                "trace_id": trace, "total_pages": total, "low_watermark": 0, "pages_final": 0, "pages_failed": 0,
                "pages_low_conf": 0, "max_page_seen": 0, "reserved_bytes": sink.n})
            for i in range(1, total + 1):
                p.hset(keys.page(jid, i), mapping={"state": "PENDING"})
                msg = PageMsg(jid, i, total, "layout", 0, trace)
                p.xadd(keys.Q_LAYOUT_HI if i == 1 else keys.Q_LAYOUT, {"m": msg.dumps()})
            p.xadd(keys.ev(jid), {"e": json.dumps(event, separators=(",", ":"))}, id="0-1")
            try:
                await p.execute()
            except WatchError:  # another request committed this key first; its job is fully committed
                won = await r.get(keys.idem(ikey))
                if not won:
                    raise HTTPException(409, "idempotency key raced; retry") from None
                return await _existing(r, won)
        committed = True
        log.get().info("job_accepted", total_pages=total, spool_ms=round((t_spooled - t0) * 1000, 1),
                       count_ms=round((t_counted - t_spooled) * 1000, 1),
                       commit_ms=round((time.perf_counter() - t_counted) * 1000, 1))
        return Job(jid, total, path, event)
    finally:
        if not committed:
            if sink is not None:
                sink.f.close()
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
            await release_retrying(scripts, held_pages, held_bytes)


RELEASE_TRIES, RELEASE_GAP_S = 25, 0.2  # ~5 s: rides out a Redis restart (AOF replay) on the error path


async def release_retrying(scripts, pages: int, nbytes: int):
    """Give the reservation back even across a short Redis outage; otherwise it would leak until reset
    (ARCHITECTURE trade-offs: admission leak)."""
    for i in range(RELEASE_TRIES):
        try:
            return await scripts.release(pages, nbytes)
        except (RedisConnectionError, RedisTimeoutError):
            if i == RELEASE_TRIES - 1:
                log.get().error("admission_release_lost", pages=pages, bytes=nbytes)
                raise
            await asyncio.sleep(RELEASE_GAP_S)
