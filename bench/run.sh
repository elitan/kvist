#!/usr/bin/env bash
set -euo pipefail

sudo apt-get update -qq > /dev/null
sudo apt-get install -qy python3-psycopg2 > /dev/null

python3 bench/bench.py
