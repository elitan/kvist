#!/usr/bin/env bash
export KVIST_AUTO_ANALYZE=0
set -euo pipefail

WORK="$(mktemp -d)"
PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do
    kill "$p" 2>/dev/null || true
    wait "$p" 2>/dev/null || true
  done
  if [ -d "$WORK/pg_data" ] && command -v pg_ctl >/dev/null 2>&1; then
    pg_ctl -D "$WORK/pg_data" -m immediate stop >/dev/null 2>&1 || true
  fi
  rm -rf "$WORK"
}
trap cleanup EXIT

mkdir -p out "$WORK/pg_data" "$WORK/kv_data"

echo "=== Versions ==="
postgres --version
python3 --version
for name in mainnoauto unionl2 rjoin2; do
  echo "$name: $(cat "bin/$name/sha")"
done

python3 bench/bench.py "$WORK" out
