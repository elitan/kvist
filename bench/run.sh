#!/usr/bin/env bash
export KVIST_AUTO_ANALYZE=0
set -euo pipefail
python3 "$(dirname "$0")/bench.py"
