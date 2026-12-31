#!/bin/bash
export KVIST_AUTO_ANALYZE=0
set -euo pipefail
WORK=$(mktemp -d)
PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null || true; done
  if [ -d "$WORK/pgdata" ]; then pg_ctl -D "$WORK/pgdata" -m immediate stop 2>/dev/null || true; fi
  rm -rf "$WORK"
}
trap cleanup EXIT

wait_port() {
  local port="$1"
  for _ in $(seq 100); do
    python3 -c "import socket; s=socket.create_connection(('127.0.0.1', $port), 1); s.close()" 2>/dev/null && return 0
    sleep 0.2
  done
  echo "port $port did not open" >&2; return 1
}

start_kvist() {
  local bin="$1" dir="$2"
  KVIST_CACHE_MB=1024 "$bin" --data-dir "$dir" --listen 127.0.0.1:5433 --no-password > "$WORK/kv.log" 2>&1 &
  KV_PID=$!
  PIDS+=("$KV_PID")
  wait_port 5433
}

stop_kvist() {
  kill "$KV_PID" 2>/dev/null || true
  wait "$KV_PID" 2>/dev/null || true
}

# 1. PostgreSQL 18
echo "=== PostgreSQL 18 ==="
initdb -D "$WORK/pgdata" -U postgres --auth=trust --no-locale --encoding=UTF8 > /dev/null
pg_ctl -D "$WORK/pgdata" -o "-p 5434 -k /var/run/postgresql -c shared_buffers=1GB -c work_mem=64MB -c max_connections=50" -l "$WORK/pg.log" start > /dev/null
wait_port 5434
PYTHONPATH=bench python3 bench/spec.py setup 127.0.0.1 5434
PG_PID=$(head -1 "$WORK/pgdata/postmaster.pid")
PYTHONPATH=bench python3 bench/spec.py run 127.0.0.1 5434 "$PG_PID" out/pg18_r1.json
pg_ctl -D "$WORK/pgdata" -m fast stop > /dev/null

# 2. Load Kvist dataset once using base binary
echo "=== Loading Kvist dataset ==="
mkdir -p "$WORK/kvdata"
start_kvist "bin/main69/kvistdb" "$WORK/kvdata"
PYTHONPATH=bench python3 bench/spec.py setup 127.0.0.1 5433
stop_kvist

# 3. Alternate main69 and antijoin for 3 rounds (one server at a time)
for r in 1 2 3; do
  echo "=== Round $r: main69 ==="
  start_kvist "bin/main69/kvistdb" "$WORK/kvdata"
  PYTHONPATH=bench python3 bench/spec.py run 127.0.0.1 5433 "$KV_PID" "out/main69_r$r.json"
  stop_kvist

  echo "=== Round $r: antijoin2 ==="
  start_kvist "bin/antijoin2/kvistdb" "$WORK/kvdata"
  PYTHONPATH=bench python3 bench/spec.py run 127.0.0.1 5433 "$KV_PID" "out/antijoin2_r$r.json"
  stop_kvist
done

python3 bench/summarize.py "main69" "antijoin2"
