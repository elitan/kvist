#!/bin/bash
# main only: do joins on a new server and after a large LEFT JOIN still differ with another allocator?
set -u
export PGUSER=postgres PGHOST=127.0.0.1 PGPASSWORD=postgres
sudo apt-get install -qy libjemalloc2 libmimalloc2.0 > /dev/null 2>&1
L=/usr/lib/aarch64-linux-gnu; je=$(ls $L/libjemalloc.so* | head -1); mi=$(ls $L/libmimalloc.so* | head -1); echo "$je $mi"; [ -f "$je" ] && [ -f "$mi" ] || exit 1
mkdir -p data q; main=$(awk 'NR==1{print $2}' bench/builds); lib=
while IFS='|' read -r n sql; do echo "$sql;" > q/$n.sql; done < bench/cases.txt
start() { env LD_PRELOAD=$lib bin/$main/kvistdb --data-dir data/m --listen 127.0.0.1:7001 --no-password > out/server.txt 2>&1 & pid=$!
  for _ in $(seq 300); do psql -X -qAt -p 7001 -d postgres -c "select 1" > /dev/null 2>&1 && return; sleep 0.1; done; echo "no start $lib"; exit 1; }
stop() { kill $pid; wait $pid 2>/dev/null; }
start; psql -X -q -p 7001 -d postgres -v ON_ERROR_STOP=1 -v rows=1000000 -f bench/setup.sql || exit 1; stop
one() { pgbench -p 7001 -n -M extended -f $1 -t $2 -c 1 postgres 2>&1 | awk '/latency average/{l=$4} /ERROR|abort|error:/{l="ERR"} END{print l}'; }
faults() { awk '{print $10, $14, $15}' /proc/$pid/stat; }; rss() { awk '/VmRSS/{print int($2/1024)}' /proc/$pid/status; }
names=(glibc jemalloc mimalloc); libs=("" "$je" "$mi")
for k in 1 2; do lib=${libs[$k]}; start; grep -c "${names[$k]}" /proc/$pid/maps; stop; done
for r in $(seq 0 5); do for q in q/16*.sql q/23*.sql; do for how in new after; do for j in 0 1 2; do k=$(((j+r)%3)); lib=${libs[$k]}
  start; [ $how = after ] && one q/01_city_left.sql 2 > /dev/null; one $q 1 > /dev/null; a=($(faults)); t=$(one $q 3); b=($(faults)); m=$(rss); sleep 1.5
  echo "${names[$k]} $how $(basename $q .sql) $t $(((b[0]-a[0])/3)) $(((b[1]-a[1])*10/3)) $(((b[2]-a[2])*10/3)) $m $(rss)" >> out/result.txt; stop; done; done; done; done
python3 - <<'P'
import statistics as s, collections
d=collections.defaultdict(list)
for l in open('out/result.txt'):
    x,h,q,*v=l.split(); d[q,x,h].append([float(i) if i!='ERR' else float('nan') for i in v])
print('query, allocator, server: ms, page faults per query, user ms, system ms, MB resident at once, after 1.5 s (median of 6)')
for k in sorted(d): print(*k, *('%.0f'%s.median(c) for c in zip(*d[k])))
P
