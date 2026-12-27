#!/bin/bash
# The tests of this change, before it is pushed.
set -eu
git clone -q --depth 1 --branch t3/10wh-left-join-filter https://github.com/elitan/kvist src
cd src; git apply ../bench/change.patch
cargo clippy -p kvist-sql --all-targets -- -D warnings 2>&1 | tail -40 | tee ../out/clippy.txt || true
cargo test -p kvist-sql --lib -- outer_join subquery exists 2>&1 | tail -80 | tee ../out/test.txt
cargo test -p kvist-sql --test joins --test live_queries 2>&1 | tail -40 | tee ../out/test2.txt
