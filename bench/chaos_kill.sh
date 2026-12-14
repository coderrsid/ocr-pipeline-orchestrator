#!/usr/bin/env bash
# Crash-recovery proof (spec §12.5): run the benchmark with worker-1 SIGKILLed mid-run and restarted, then
# assert every model key was computed exactly once and every job reached job.completed.
# Usage: bench/chaos_kill.sh [out.json] [extra bench.run args, e.g. --chaos]   (host; needs the docker CLI)
set -euo pipefail
cd "$(dirname "$0")/.."
out="${1:-$(mktemp -t chaos_kill.XXXXXX)}"
shift || true
py="${PYTHON:-.venv/bin/python}"
"$py" -m bench.run --kill-worker --out "$out" "$@" >/dev/null
"$py" - "$out" <<'EOF'
import json, sys
d = json.load(open(sys.argv[1]))
ok = d["dup_keys"] == 0 and d["jobs"]["unhandled"] == 0
print(f"chaos_kill: dup_keys={d['dup_keys']} max_computed_per_key={d['max_computed_per_key']} "
      f"jobs={d['jobs']} -> {'PASS' if ok else 'FAIL'} ({sys.argv[1]})")
sys.exit(0 if ok else 1)
EOF
