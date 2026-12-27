#!/bin/bash
# main only: where the page faults of joins come from, and what the settings of the allocator of the system change. A new server each time.
set -u
export PGUSER=postgres PGHOST=127.0.0.1 PGPASSWORD=postgres
mkdir -p data q; main=$(awk 'NR==1{print $2}' bench/builds)
while IFS='|' read -r n sql; do echo "$sql;" > q/$n.sql; done < bench/cases.txt
start() { env ${1:-A=1} bin/$main/kvistdb --data-dir data/m --listen 127.0.0.1:7001 --no-password > out/server.txt 2>&1 & pid=$!
  for _ in $(seq 300); do psql -X -qAt -p 7001 -d postgres -c "select 1" > /dev/null 2>&1 && return; sleep 0.1; done; echo "no start"; exit 1; }
stop() { kill $pid; wait $pid 2>/dev/null; }
start; psql -X -q -p 7001 -d postgres -v ON_ERROR_STOP=1 -v rows=1000000 -f bench/setup.sql || exit 1; stop
one() { pgbench -p 7001 -n -M extended -f $1 -t $2 -c 1 postgres 2>&1 | awk '/latency average/{l=$4} /ERROR|abort|error:/{l="ERR"} END{print l}'; }
faults() { awk '{print $10, $14, $15}' /proc/$pid/stat; }; rss() { awk '/VmRSS/{print int($2/1024)}' /proc/$pid/status; }
G=4294967296; i=0
sets=("default" "MALLOC_TRIM_THRESHOLD_=$G" "MALLOC_MMAP_THRESHOLD_=33554432" "MALLOC_TRIM_THRESHOLD_=$G MALLOC_MMAP_THRESHOLD_=33554432")
for r in $(seq 0 5); do for q in q/*.sql; do for k in 0 1 2 3; do e=${sets[$(((k+r)%4))]}; [ "$e" = default ] && v="A=1" || v="$e"
  env() { command env $v "${@:2}"; }; start; one $q 1 > /dev/null; a=($(faults)); t=$(one $q 3); b=($(faults))
  echo "$(echo $e | tr ' ' '+') $(basename $q .sql) $t $(((b[0]-a[0])/3)) $(((b[1]-a[1])*10/3)) $(((b[2]-a[2])*10/3)) $(rss)" >> out/result.txt; stop; done; done; done
unset -f env
python3 - <<'P'
import statistics as s, collections
d=collections.defaultdict(list)
for l in open('out/result.txt'):
    h,q,*v=l.split(); d[q,h].append([float(i) if i!='ERR' else float('nan') for i in v])
print('query, setting: ms, page faults per query, user ms, system ms, MB resident (median of 6)')
for k in sorted(d): print(*k, *('%.0f'%s.median(c) for c in zip(*d[k])))
P
sudo apt-get install -qy linux-tools-common linux-tools-$(uname -r) linux-tools-azure > /dev/null 2>&1; P=$(ls /usr/lib/linux-tools*/*/perf /usr/lib/linux-tools-*/perf 2>/dev/null | head -1); echo "perf: $P"
if [ -n "$P" ]; then for q in q/16*.sql q/23*.sql; do start; one $q 1 > /dev/null
  sudo $P record -q -e page-faults -c 50 --call-graph dwarf,16384 -p $pid -o out/p.data -- sleep 4 > /dev/null 2>&1 & one $q 2 > /dev/null; wait %2 2>/dev/null; sleep 4
  echo "== $(basename $q) by function"; sudo $P report -i out/p.data --no-children -g none --stdio 2>/dev/null | grep -v "^#" | grep -v "^$" | head -12
  echo "== with callers"; sudo $P report -i out/p.data --children -g none --stdio 2>/dev/null | grep -v "^#" | grep "kvist" | head -25; sudo rm -f out/p.data; stop; done; fi
