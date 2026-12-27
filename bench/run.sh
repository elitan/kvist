#!/bin/bash
# The tests of this change, before it is pushed.
set -u
git clone -q https://github.com/elitan/kvist src; git -C src checkout -q 04c84a5fa20b1eb6e179f4cad2c0d5d3441a005b
cd src; git log --oneline -1 | cat; git apply ../bench/change.patch || exit 1
cargo clippy -q -p kvist-sql --all-targets -- -D warnings > ../out/clippy.txt 2>&1; echo "clippy: $?"; tail -40 ../out/clippy.txt
cargo test -p kvist-sql --lib --no-fail-fast > ../out/all.txt 2>&1
grep -E "^test result|FAILED|failed|panicked|^error|outer_join|thread_local" ../out/all.txt | tail -60
