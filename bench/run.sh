#!/bin/bash
# One test with and without the part that it is for.
set -u
git clone -q --depth 1 --branch main https://github.com/elitan/kvist src
cd src; git apply ../bench/change.patch || exit 1
t() { cargo test -p kvist-sql --lib -- --nocapture --test-threads 1 joins_of_subqueries 2>&1 | grep -v "Compiling" | grep -v Downloaded | tail -60; }
t; echo "== without the check of calls"
sed -i 's/ if calls == now => inner/ if calls <= now => inner/' crates/kvist-sql/src/executor/outer_joins.rs; git diff --stat | tail -1; grep -c "calls <= now" crates/kvist-sql/src/executor/outer_joins.rs; t
