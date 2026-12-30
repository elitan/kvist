#!/usr/bin/env bash
set -euo pipefail
mkdir -p out
python3 bench.py 2>&1 | tee out/log.txt
