#!/bin/bash
# Joins that do not change: what does the search cost? A new server for each query. "again" is main a second time.
set -u
export PGUSER=postgres PGHOST=127.0.0.1 PGPASSWORD=postgres
mkdir -p out data q; main=$(awk 'NR==1{print $2}' bench/builds); new=$(awk 'NR==2{print $2}' bench/builds)
while IFS='|' read -r n sql; do echo "$sql;" > q/$n.sql; done < bench/cases.txt
# All read the same data, so that only the program differs.
start() { b=$1; [ $b = again ] && b=$main
  bin/$b/kvistdb --data-dir data/m --listen 127.0.0.1:7001 --no-password > out/server-$1.txt 2>&1 & pid=$!
  for _ in $(seq 300); do psql -X -qAt -p 7001 -d postgres -c "select 1" > /dev/null 2>&1 && return; sleep 0.1; done; echo "no start $1"; exit 1; }
stop() { kill $pid; wait $pid 2>/dev/null; }
one() { pgbench -p 7001 -n -M extended -f $1 -t $2 -c 1 postgres 2>&1 | awk '/latency average/{l=$4} /ERROR|abort|error:/{l="ERR"} END{print l}'; }
start $main; psql -X -q -p 7001 -d postgres -v ON_ERROR_STOP=1 -v rows=1000000 -f bench/setup.sql || exit 1; stop
o=("$main $new again" "$new again $main" "again $main $new")
for r in $(seq 0 23); do for q in q/*.sql; do for x in ${o[$((r%3))]}; do start $x; one $q 1 > /dev/null
  echo "$x $(basename $q .sql) $(one $q 4)" >> out/result.txt; stop; done; done; done
python3 - $main $new again <<'P'
import sys, statistics as s, collections
d=collections.defaultdict(list)
for l in open('out/result.txt'):
    x,q,t=l.split(); d[q,x].append(float(t) if t!='ERR' else float('nan'))
xs=sys.argv[1:]; print('query', *xs, 'new/main again/main (ms, median of 24)')
for q in sorted({k[0] for k in d}):
    m=[s.median(d[q,x]) for x in xs]; print(q, *('%.1f'%v for v in m), '%.3f %.3f'%(m[1]/m[0], m[2]/m[0]))
P
