#!/bin/bash
# Is a join faster after a query that needs much memory? main and the change, each on a new server and after a LEFT JOIN with a filter.
set -u
export PGUSER=postgres PGHOST=127.0.0.1 PGPASSWORD=postgres
mkdir -p data q; main=$(awk 'NR==1{print $2}' bench/builds); new=$(awk 'NR==2{print $2}' bench/builds)
while IFS='|' read -r n sql; do echo "$sql;" > q/$n.sql; done < bench/cases.txt
start() { bin/$1/kvistdb --data-dir data/$1 --listen 127.0.0.1:7001 --no-password > out/server-$1.txt 2>&1 & pid=$!
  for _ in $(seq 300); do psql -X -qAt -p 7001 -d postgres -c "select 1" > /dev/null 2>&1 && return; sleep 0.1; done; echo "no start $1"; exit 1; }
stop() { kill $pid; wait $pid 2>/dev/null; }
start $main; psql -X -q -p 7001 -d postgres -v ON_ERROR_STOP=1 -v rows=1000000 -f bench/setup.sql || exit 1; stop; cp -r data/$main data/$new
one() { pgbench -p 7001 -n -M extended -f $1 -t $2 -c 1 postgres 2>&1 | awk '/latency average/{l=$4} /ERROR|abort|error:/{l="ERR"} END{print l}'; }
faults() { awk '{print $10, $14, $15}' /proc/$pid/stat; }; rss() { awk '/VmRSS/{print int($2/1024)}' /proc/$pid/status; }
for r in $(seq 0 7); do for q in q/02*.sql q/15*.sql q/16*.sql q/23*.sql; do for how in new after; do for x in $main $new; do
  start $x; [ $how = after ] && one q/01_city_left.sql 2 > /dev/null; one $q 1 > /dev/null; a=($(faults)); t=$(one $q 3); b=($(faults))
  echo "$x $how $(basename $q .sql) $t $(((b[0]-a[0])/3)) $(((b[1]-a[1])*10/3)) $(((b[2]-a[2])*10/3)) $(rss)" >> out/result.txt; stop; done; done; done; done
python3 - $main $new <<'P'
import statistics as s, collections, sys
d=collections.defaultdict(list)
for l in open('out/result.txt'):
    x,h,q,*v=l.split(); d[q,h,x].append([float(i) if i!='ERR' else float('nan') for i in v])
print('query, server, build: ms, page faults per query, user ms, system ms, MB resident (median of 8)')
for k in sorted(d): print(*k, *('%.0f'%s.median(c) for c in zip(*d[k])))
P
