#!/bin/bash
# Queries that the change should not touch. Main runs twice (a and b) next to it. All three have a copy of the same files.
set -u
export PGUSER=postgres PGHOST=127.0.0.1 PGPASSWORD=postgres
mkdir -p out data q; main=$(awk 'NR==1{print $2}' bench/builds); new=$(awk 'NR==2{print $2}' bench/builds)
while IFS='|' read -r n sql; do echo "$sql;" > q/$n.sql; done < bench/cases.txt
start() {
  b=$main; [ $1 = new ] && b=$new
  bin/$b/kvistdb --data-dir data/$1 --listen 127.0.0.1:7001 --no-password > out/server-$1.txt 2>&1 & pid=$!
  for _ in $(seq 200); do psql -X -qAt -p 7001 -d postgres -c "select 1" > /dev/null 2>&1 && return; sleep 0.1; done; echo "no start $1"; exit 1
}
stop() { kill $pid; wait $pid 2>/dev/null; }
start a; psql -X -q -p 7001 -d postgres -v ON_ERROR_STOP=1 -v rows=1000000 -f bench/setup.sql || exit 1; psql -X -q -p 7001 -d postgres -c checkpoint; stop
cp -r data/a data/b; cp -r data/a data/new
one() { pgbench -p 7001 -n -M extended -f $1 -t $2 -c 1 postgres 2>&1 | awk '/latency average/{l=$4} /ERROR|abort|error:/{l="ERR"} END{print l}'; }
o=("a new b" "new b a" "b a new" "a b new" "new a b" "b new a")
for r in $(seq 0 17); do for x in ${o[$((r%6))]}; do start $x
  for q in q/*.sql; do one $q 1 > /dev/null; n=2; case $q in *02_*|*22_*) n=6;; esac; echo "$x $(basename $q .sql) $(one $q $n)" >> out/result.txt; done; stop; done; done
python3 - <<'P'
import statistics as s, collections
d=collections.defaultdict(list)
for l in open('out/result.txt'):
    x,q,t=l.split(); d[q,x].append(float(t) if t!='ERR' else float('nan'))
print('query a new b | new/a b/a new/b | fastest a new b (ms, median of 18)')
for q in sorted({k[0] for k in d}):
    a,n,b=(s.median(d[q,x]) for x in ('a','new','b')); f=[min(d[q,x]) for x in ('a','new','b')]
    print(q,'%.2f %.2f %.2f | %.3f %.3f %.3f |'%(a,n,b,n/a,b/a,n/b),*('%.2f'%v for v in f))
P
