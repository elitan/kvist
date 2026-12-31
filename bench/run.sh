#!/bin/bash
export KVIST_AUTO_ANALYZE=0
set -euo pipefail
python3 -c 'import psycopg2' 2>/dev/null || sudo apt-get install -qy python3-psycopg2 > /dev/null
python3 bench/bench_plpgsql.py
