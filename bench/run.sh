#!/bin/bash
# Joins that the change should not touch: main twice (a, b), the change with a closure (c), and without (n). Same machine for builds and times.
set -u
export PGUSER=postgres PGHOST=127.0.0.1 PGPASSWORD=postgres
sudo apt-get install -qy valgrind > /dev/null 2>&1
mkdir -p data q bin/a bin/c bin/n
git clone -q --depth 1 --branch main https://github.com/elitan/kvist src; cd src; git log --oneline -1 | cat
build() { cargo build --release -p kvist-server --bin kvistdb 2>&1 | tail -2; cp target/release/kvistdb ../bin/$1/; ls -l ../bin/$1/kvistdb; }
P=$(grep -rl 'name = "kvistdb"' --include=Cargo.toml . | head -1); echo "bin in $P"
build() { (cd "$(dirname $P)" && cargo build --release --bin kvistdb 2>&1 | tail -2); cp target/release/kvistdb ../bin/$1/ && ls -l ../bin/$1/kvistdb; }
build a; git apply ../bench/closure.patch && build c; git checkout -q . && git clean -fdq crates; git apply ../bench/change.patch && build n
cd ..; cp -r bin/a bin/b
while IFS='|' read -r n sql; do echo "$sql;" > q/$n.sql; done < bench/cases.txt
for x in a c n; do nm -S --demangle bin/$x/kvistdb 2>/dev/null | grep -E "Session>?::(exec_select|exec_set_expr|with_inner_joins|exec_inner_joins)" | awk -v x=$x '{print x, $2, $4, $5}'; done
start() { $PRE bin/$1/kvistdb --data-dir data/$2 --listen 127.0.0.1:7001 --no-password > out/server-$1.txt 2>&1 & pid=$!
  for _ in $(seq 600); do psql -X -qAt -p 7001 -d postgres -c "select 1" > /dev/null 2>&1 && return; sleep 0.1; done; echo "no start $1"; exit 1; }
stop() { kill $pid; wait $pid 2>/dev/null; }
PRE=; start a small; psql -X -q -p 7001 -d postgres -v ON_ERROR_STOP=1 -v rows=20000 -f bench/setup.sql || exit 1; stop
echo "instructions per query, millions, 20,000 orders"
ir() { cp -r data/small data/ir; PRE="valgrind --tool=callgrind --callgrind-out-file=out/cg.$1.$3 "; start $1 ir; for _ in $(seq $3); do psql -X -qAt -p 7001 -d postgres -f $2 > /dev/null; done; stop; PRE=; rm -rf data/ir; awk '/^(summary|totals):/{t=$2} END{print t}' out/cg.$1.$3; rm -f out/cg.$1.$3*; }
for q in q/15*.sql q/16*.sql q/23*.sql; do for x in a c n; do one=$(ir $x $q 2); more=$(ir $x $q 12); echo "$(basename $q .sql) $x $(python3 -c "print(round(($more-$one)/1e7,3))")"; done; done
start a a; psql -X -q -p 7001 -d postgres -v ON_ERROR_STOP=1 -v rows=1000000 -f bench/setup.sql || exit 1; stop
for x in b c n; do cp -r data/a data/$x; done
one() { pgbench -p 7001 -n -M extended -f $1 -t $2 -c 1 postgres 2>&1 | awk '/latency average/{l=$4} /ERROR|abort|error:/{l="ERR"} END{print l}'; }
o=("a c b n" "n b c a" "c a n b" "b n a c")
for r in $(seq 0 27); do for x in ${o[$((r%4))]}; do start $x $x; for q in q/*.sql; do one $q 1 > /dev/null; echo "$x $(basename $q .sql) $(one $q 2)" >> out/result.txt; done; stop; done; done
python3 - <<'P'
import statistics as s, collections
d=collections.defaultdict(list)
for l in open('out/result.txt'):
    x,q,t=l.split(); d[q,x].append(float(t) if t!='ERR' else float('nan'))
print('query a b c n (ms, median of 28) | b/a c/a n/a')
for q in sorted({k[0] for k in d}):
    m=[s.median(d[q,x]) for x in 'abcn']; print(q,*('%.1f'%v for v in m),'|',*('%.3f'%(v/m[0]) for v in m[1:]))
P
