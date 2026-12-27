#!/bin/bash
# The tests of this change, before it is pushed.
set -u
git clone -q https://github.com/elitan/kvist src; git -C src checkout -q 04c84a5fa20b1eb6e179f4cad2c0d5d3441a005b
cd src; git log --oneline -1 | cat; git apply ../bench/change.patch || exit 1
cargo test -p kvist-sql --test '*' --no-fail-fast > ../out/all.txt 2>&1
grep -E "^test result|FAILED|failed|panicked|^error|outer_join" ../out/all.txt | tail -60
