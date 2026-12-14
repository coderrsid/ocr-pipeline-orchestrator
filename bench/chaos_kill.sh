#!/usr/bin/env bash
# Crash-recovery proof (spec §12.5): run the benchmark with worker-1 SIGKILLed mid-run and restarted, then
# assert the kill landed mid-run and the worker came back, every model key was computed exactly once, and every
# job reached job.completed.
# Usage: bench/chaos_kill.sh [out.json] [extra bench.run args, e.g. --chaos]   (host; needs the docker CLI)
set -euo pipefail
cd "$(dirname "$0")/.."
out="${1:-$(mktemp -t chaos_kill.XXXXXX)}"
shift || true
py="${PYTHON:-.venv/bin/python}"
rm -f "$out"
"$py" -m bench.run --kill-worker --out "$out" "$@" >/dev/null || true  # verdict comes from the JSON
"$py" - "$out" <<'EOF'
import json, sys
try:
    d = json.load(open(sys.argv[1]))
except (OSError, ValueError) as e:
    sys.exit(f"chaos_kill: FAIL, no benchmark result ({e})")
ok = d.get("kill_effective") is True and d["dup_keys"] == 0 and d["jobs"]["unhandled"] == 0
print(f"chaos_kill: dup_keys={d['dup_keys']} max_computed_per_key={d['max_computed_per_key']} "
      f"jobs={d['jobs']} kill={d.get('kill_worker')} -> {'PASS' if ok else 'FAIL'} ({sys.argv[1]})")
sys.exit(0 if ok else 1)
EOF
