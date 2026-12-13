"""Page counting in a killable, rlimited child process: one long-lived child per API process (§8).

A stuck or hostile parse can't stall the event loop or outlive its timeout: the parent SIGKILLs the child,
reaps it and starts a fresh one. Wire format: one JSON line per request on the child's stdin, one per reply on
its stdout. The child imports only pikepdf and Pillow (§17 memory budget).
"""
import asyncio
import json
import os
import sys

MAX_OBJECTS = 200_000
CPU_SECONDS = 15
AS_BYTES = 512 * 1024**2


class PageCountError(Exception):
    """args[0] is the reason: "timeout", "crashed", or the child's "unreadable <kind>: …" text."""


class PageCounter:
    def __init__(self, cmd=None):
        self.cmd = cmd or [sys.executable, "-m", "app.api.pagecount"]
        self.proc = None
        self.lock = asyncio.Lock()

    @property
    def pid(self):
        return self.proc.pid

    async def start(self):
        self.proc = await asyncio.create_subprocess_exec(*self.cmd, stdin=asyncio.subprocess.PIPE,
                                                         stdout=asyncio.subprocess.PIPE)
        if await self.proc.stdout.readline() != b"ready\n":
            await self.stop()
            raise RuntimeError("page counter child failed to start")

    async def stop(self):
        if self.proc is not None:
            if self.proc.returncode is None:
                self.proc.kill()
            await self.proc.wait()

    async def _respawn(self):
        await self.stop()  # SIGKILL + reap: the old child is dead before anyone releases its file
        await self.start()

    async def count(self, path: str, kind: str, max_pages: int, timeout: float = 10.0) -> int:
        async with self.lock:  # taken before the clock starts: queue time is not parse time
            if self.proc.returncode is not None:  # died while idle (e.g. OOM-killed): don't fail this request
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
            if not line:
                await self._respawn()
                raise PageCountError("crashed")
            ok, val = json.loads(line)
            if not ok:
                raise PageCountError(val)
            return val


# ---- child side ----

class Rejected(Exception):
    pass


def tiff_frames(im, limit: int) -> int:
    """Count frames by seek(), stopping at limit + 1 so a frame bomb is never walked in full."""
    n = 1
    while n <= limit:
        try:
            im.seek(n)
        except EOFError:
            break
        n += 1
    return n


def count_pages(path: str, kind: str, limit: int) -> int:
    import pikepdf
    from PIL import Image
    if kind == "pdf":
        with pikepdf.open(path, attempt_recovery=False) as pdf:
            # /Size first (O(1)) for honest files; the real xref count catches a /Size that lies
            if int(pdf.trailer.get("/Size", 0)) > MAX_OBJECTS or len(pdf.objects) > MAX_OBJECTS:
                raise Rejected("too many objects")
            return len(pdf.pages)
    with Image.open(path) as im:
        return tiff_frames(im, limit) if kind == "tiff" else 1


def serve():
    import resource

    import pikepdf  # noqa: F401  warm before "ready" so the first count isn't charged the import
    from PIL import Image  # noqa: F401
    resource.setrlimit(resource.RLIMIT_AS, (AS_BYTES, AS_BYTES))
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
