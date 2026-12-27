#!/bin/bash
# All tests of the crate, with a check that what is kept for a subquery is what a new look gives.
set -u
git clone -q --depth 1 --branch main https://github.com/elitan/kvist src
cd src; git log --oneline -1 | cat; git apply ../bench/change.patch || exit 1
cargo test -p kvist-sql --no-fail-fast > ../out/all.txt 2>&1; grep -E "^test result|FAILED|failed|panicked|^error" ../out/all.txt | tail -80
