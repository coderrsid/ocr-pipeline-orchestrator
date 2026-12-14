"""Page counting in a killable, rlimited child process: one long-lived child per API process (§8).

A stuck or hostile parse can't stall the event loop or outlive its timeout: the parent SIGKILLs the child,
reaps it and starts a fresh one. Wire format: one JSON line per request on the child's stdin, one per reply on
its stdout. The child imports only pikepdf and Pillow (§17 memory budget).
"""
import asyncio
import io
import json
import os
import sys

MAX_OBJECTS = 200_000
CPU_SECONDS = 15
AS_BYTES = 512 * 1024**2
LOCK_WAIT = 2.0  # max queue wait behind a slow count: hostile files can't park legit uploads for minutes
START_WAIT = 10.0
HEADROOM = 64 * 1024**2
MMAP_MAX = 16 * 1024**2


class PageCountError(Exception):
    """args[0] is the reason: "timeout", "crashed", or the child's "unreadable <kind>: …" text."""


class PageCountBusy(Exception):
    """Too many requests already queued for this counter, or the queue wait ran out; retry shortly."""


class PageCounter:
    def __init__(self, cmd=None, max_waiters=None):
        from app.core.settings import settings
        self.max_waiters = settings.pagecount_max_waiters if max_waiters is None else max_waiters
        self.cmd = cmd or [sys.executable, "-m", "app.api.pagecount"]
        self.proc = None
        self.ready = False  # True only between a completed handshake and the next stop()
        self.lock = asyncio.Lock()
        self.waiting = 0

    @property
    def pid(self):
        return self.proc.pid

    async def start(self):
        self.proc = await asyncio.create_subprocess_exec(*self.cmd, stdin=asyncio.subprocess.PIPE,
                                                         stdout=asyncio.subprocess.PIPE)
        try:
            async with asyncio.timeout(START_WAIT):
                line = await self.proc.stdout.readline()
        except BaseException:  # cancelled or slow: never leave an unread "ready" behind for the next request
            self.proc.kill()
            raise
        if line != b"ready\n":
            await self.stop()
            raise RuntimeError("page counter child failed to start")
        self.ready = True

    async def stop(self):
        self.ready = False
        if self.proc is not None:
            if self.proc.returncode is None:
                self.proc.kill()
            await self.proc.wait()

    async def _respawn(self):
        await self.stop()  # SIGKILL + reap: the old child is dead before anyone releases its file
        await self.start()

    async def count(self, path: str, kind: str, max_pages: int, timeout: float = 10.0) -> int:
        if self.waiting >= self.max_waiters:
            raise PageCountBusy()
        self.waiting += 1
        try:
            async with asyncio.timeout(LOCK_WAIT):
                await self.lock.acquire()
        except TimeoutError:
            raise PageCountBusy() from None
        finally:
            self.waiting -= 1
        try:  # lock taken before the count clock starts: queue time is not parse time
            return await self._count(path, kind, max_pages, timeout)
        finally:
            self.lock.release()

    async def _count(self, path, kind, max_pages, timeout):
        # half-started (a cancelled respawn) or died while idle (e.g. OOM-killed): fresh child first
        if not self.ready or self.proc.returncode is not None:
            await self._respawn()
        try:
            async with asyncio.timeout(timeout):
                self.proc.stdin.write(json.dumps([path, kind, max_pages]).encode() + b"\n")
                await self.proc.stdin.drain()
                line = await self.proc.stdout.readline()
        except TimeoutError:
            await self._respawn()
            raise PageCountError("timeout") from None
        except (BrokenPipeError, ConnectionResetError):
            line = b""
        except BaseException:  # caller cancelled mid-request: its late reply must not reach the next caller
            await self._respawn()
            raise
        reply = _parse(line)
        if reply is None:  # EOF or garbage: the stream can't be trusted to line up any more
            await self._respawn()
            raise PageCountError("crashed")
        ok, val = reply
        if not ok:
            raise PageCountError(val)
        return val


class CounterPool:
    """n children per API process: a count waits only behind the counts queued on its own child."""

    def __init__(self, n: int):
        self.counters = [PageCounter() for _ in range(n)]

    async def start(self):
        await asyncio.gather(*(c.start() for c in self.counters))

    async def stop(self):
        await asyncio.gather(*(c.stop() for c in self.counters))

    async def count(self, *args, **kw) -> int:
        return await min(self.counters, key=lambda c: c.waiting + c.lock.locked()).count(*args, **kw)


def _parse(line: bytes):
    try:
        reply = json.loads(line)
    except ValueError:
        return None
    if isinstance(reply, list) and len(reply) == 2 and (reply[0] is True and type(reply[1]) is int
                                                       or reply[0] is False and isinstance(reply[1], str)):
        return reply
    return None


# ---- child side ----

class Rejected(Exception):
    pass


def check_image(im):
    from app.worker import pages  # pikepdf + Pillow only; sets the bomb-warning filter as a side effect
    try:
        pages.check_image(im)
    except pages.Unreadable as e:
        raise Rejected(str(e)) from None


def tiff_frames(im, limit: int) -> int:
    """Count frames by seek(), stopping at limit + 1 so a frame bomb is never walked in full."""
    n = 1
    while n <= limit:
        try:
            im.seek(n)
        except EOFError:
            break
        check_image(im)
        n += 1
    return n


def count_pages(path: str, kind: str, limit: int) -> int:
    import pikepdf
    from PIL import Image
    if kind == "pdf":
        # mmap opens a small file ~6x faster than pikepdf's default Python-stream reader (0.1 vs 0.66 ms for
        # 20 pages): the count is serialised per API process, so it sets the first-event tail under 50 uploads.
        # Large files keep the default reader so their mapping can't eat the child's RLIMIT_AS.
        mode = pikepdf.AccessMode.mmap if os.path.getsize(path) <= MMAP_MAX else pikepdf.AccessMode.default
        with pikepdf.open(path, attempt_recovery=False, access_mode=mode) as pdf:
            # /Size first (O(1)) for honest files; the real xref count catches a /Size that lies
            if int(pdf.trailer.get("/Size", 0)) > MAX_OBJECTS or len(pdf.objects) > MAX_OBJECTS:
                raise Rejected("too many objects")
            return len(pdf.pages)
    with Image.open(path) as im:
        check_image(im)  # same pixel budget the worker enforces: refuse a bomb at upload, not mid-job
        return tiff_frames(im, limit) if kind == "tiff" else 1


def serve():
    import resource

    import pikepdf  # noqa: F401  warm before "ready" so the first count isn't charged the import
    from PIL import Image  # noqa: F401
    from app.worker import pages  # noqa: F401  pixel cap + DecompressionBombWarning-as-error
    resource.setrlimit(resource.RLIMIT_AS, (AS_BYTES, AS_BYTES))
    tiny = io.BytesIO()  # self-test under the limits: an RLIMIT_AS too low fails here, at startup, not per upload
    with pikepdf.new() as p:
        p.add_blank_page()
        p.save(tiny)
    with pikepdf.open(tiny, attempt_recovery=False) as p:
        if len(p.pages) != 1:
            raise SystemExit("page counter self-test failed")
    del bytearray(HEADROOM)[:]  # and room left to parse a real file (calloc'd mmap: address space, not RSS)
    out = os.fdopen(os.dup(1), "wb", buffering=0)
    os.dup2(2, 1)  # stray library output goes to stderr, never into the reply pipe
    out.write(b"ready\n")
    hard = resource.getrlimit(resource.RLIMIT_CPU)[1]
    for line in sys.stdin.buffer:
        path, kind, limit = json.loads(line)
        ru = resource.getrusage(resource.RUSAGE_SELF)
        # RLIMIT_CPU is cumulative: re-arm per request so a long-lived child isn't killed by its own history
        resource.setrlimit(resource.RLIMIT_CPU, (int(ru.ru_utime + ru.ru_stime) + CPU_SECONDS, hard))
        try:
            reply = [True, count_pages(path, kind, limit)]
        except Exception as e:
            reply = [False, f"unreadable {kind}: {e if isinstance(e, Rejected) else type(e).__name__}"]
        out.write(json.dumps(reply).encode() + b"\n")


if __name__ == "__main__":
    serve()
