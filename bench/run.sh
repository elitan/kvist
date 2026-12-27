#!/bin/bash
# The tests of this change, before it is pushed.
set -u
git clone -q --depth 1 --branch main https://github.com/elitan/kvist src
cd src; git log --oneline -1 | cat; git apply ../bench/change.patch || exit 1
cargo test -p kvist-sql --lib -- --nocapture --test-threads 4 outer_join subquery exists 2>&1 | tail -120
cargo clippy -p kvist-sql --all-targets -- -D warnings 2>&1 | tail -40
