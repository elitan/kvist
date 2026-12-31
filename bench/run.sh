#!/usr/bin/env bash
export KVIST_AUTO_ANALYZE=0
set -euo pipefail
mkdir -p out
python3 bench/bench.py bin/main69/kvistdb bin/delall2/kvistdb | tee out/summary.txt
