#!/usr/bin/env bash
set -euo pipefail
SUITE="${1:-all}"
case "$SUITE" in
  mem_bug_stats)
    python3 bench/suite_mem_bug_stats.py
    ;;
  speed_reads)
    python3 bench/suite_speed_reads.py
    ;;
  speed_pgbench)
    python3 bench/suite_speed_pgbench.py
    ;;
  large_writes)
    python3 bench/suite_large_writes.py
    ;;
  *)
    echo "Unknown suite: $SUITE" >&2
    exit 1
    ;;
esac
