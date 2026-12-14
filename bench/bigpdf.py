"""~100 MB image-heavy PDF upload (spec §16): the api container's memory must rise by < 20 MB.

Run from the host (needs the docker CLI): python -m bench.bigpdf [--mb 100]
Samples the api container every 100 ms while the upload streams (raw body, chunked from disk) and the page
count runs. Reports growth over the pre-upload baseline as summed RSS, cgroup memory.current and cgroup anon
(memory.stat). memory.current includes the page cache of the spool file the api writes (~ the upload size), so
the assertion uses RSS and cgroup anon; memory.current is reported for completeness.
"""
import argparse
import json
import os
import subprocess
import sys
import tempfile
import threading
import time

import httpx
import pikepdf

from bench.run import API, ROOT

CMD = ("cat /sys/fs/cgroup/memory.current; awk '/^anon /{print $2}' /sys/fs/cgroup/memory.stat; "
       "cat /proc/[0-9]*/status 2>/dev/null | awk '/^VmRSS/{s+=$2} END{print s+0}'")
LIMIT_MB = 20


def sample(ctr):
    out = subprocess.run(["docker", "exec", ctr, "sh", "-c", CMD], capture_output=True, text=True).stdout.split()
    cur, anon, rss_kb = (int(x) for x in out)
    return {"rss": rss_kb / 1024, "cgroup": cur / 2**20, "cgroup_anon": anon / 2**20}


def make_pdf(path, total_mb, pages=5):
    """Uncompressed RGB image XObjects of random bytes: valid PDF, incompressible, ~total_mb on disk."""
    side = int((total_mb * 2**20 / pages / 3) ** 0.5)
    pdf = pikepdf.new()
    for _ in range(pages):
        pdf.add_blank_page(page_size=(612, 792))
        img = pdf.make_stream(os.urandom(side * side * 3), Type=pikepdf.Name.XObject, Subtype=pikepdf.Name.Image,
                              Width=side, Height=side, ColorSpace=pikepdf.Name.DeviceRGB, BitsPerComponent=8)
        page = pdf.pages[-1]
        page.Resources = pikepdf.Dictionary(XObject=pikepdf.Dictionary(Im0=img))
        page.Contents = pdf.make_stream(b"q 612 0 0 792 0 0 cm /Im0 Do Q")
    pdf.save(path, compress_streams=False)


def chunks(path, pause_s, size=1 << 20):
    # paced so the 100 ms sampler sees the upload in flight (an unpaced local upload takes ~0.3 s)
    with open(path, "rb") as f:
        while b := f.read(size):
            yield b
            time.sleep(pause_s)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mb", type=int, default=100)
    ap.add_argument("--pause-ms", type=float, default=20, help="pause per 1 MB chunk")
    a = ap.parse_args()
    ctr = subprocess.run(["docker", "compose", "ps", "-q", "api"], cwd=ROOT, capture_output=True,
                         text=True).stdout.strip()
    if not ctr:
        sys.exit("api container not running")
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "big.pdf")
        make_pdf(path, a.mb)
        size_mb = os.path.getsize(path) / 2**20
        time.sleep(1)
        base = sample(ctr)
        peak, stop = dict(base), threading.Event()

        def loop():
            while not stop.is_set():
                try:
                    for k, v in sample(ctr).items():
                        peak[k] = max(peak[k], v)
                except ValueError:
                    pass
                stop.wait(0.1)

        t = threading.Thread(target=loop, daemon=True)
        t.start()
        t0 = time.perf_counter()
        r = httpx.post(f"{API}/jobs", content=chunks(path, a.pause_ms / 1000), headers={"Content-Type": "application/pdf"},
                       timeout=120)
        upload_s = time.perf_counter() - t0
        time.sleep(0.5)  # one more sample after the response
        stop.set()
        t.join()
    growth = {k: round(peak[k] - base[k], 1) for k in base}
    ok = r.status_code == 202 and growth["rss"] < LIMIT_MB and growth["cgroup_anon"] < LIMIT_MB
    print(json.dumps({"upload_mb": round(size_mb, 1), "status": r.status_code, "response": r.json(),
                      "upload_s": round(upload_s, 2),
                      "baseline_mb": {k: round(v, 1) for k, v in base.items()},
                      "peak_mb": {k: round(v, 1) for k, v in peak.items()}, "growth_mb": growth,
                      "limit_mb": LIMIT_MB, "pass": ok,
                      "note": "cgroup (memory.current) includes the spool file's page cache; asserted on rss and "
                              "cgroup_anon"}, indent=1))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
