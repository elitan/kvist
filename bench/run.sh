#!/bin/bash
# Two builds in turns, each round on a fresh server.
set -u
export PGUSER=postgres PGHOST=127.0.0.1 PGPASSWORD=postgres
mkdir -p data q out; a=$(awk 'NR==1{print $2}' bench/builds); b=$(awk 'NR==2{print $2}' bench/builds)
while IFS='|' read -r n sql; do echo "$sql;" > q/$n.sql; done < bench/cases.txt
start() { bin/$1/kvistdb --data-dir data/$1 --listen 127.0.0.1:7001 --no-password > out/server-$1.txt 2>&1 & pid=$!
  for _ in $(seq 300); do psql -X -qAt -p 7001 -d postgres -c "select 1" > /dev/null 2>&1 && return; sleep 0.1; done; echo "no start $1"; exit 1; }
stop() { kill $pid; wait $pid 2>/dev/null; }
start $a; psql -X -q -p 7001 -d postgres -v ON_ERROR_STOP=1 -f bench/setup.sql || exit 1; stop; cp -r data/$a data/$b
one() { pgbench -p 7001 -n -M prepared -f $1 -T $2 -c $3 -j $3 postgres 2>&1 | awk '/latency average/{l=$4} /ERROR|abort|error:/{l="ERR"} END{print l}'; }
for r in $(seq 0 9); do
  [ $((r % 2)) = 0 ] && order="$a $b" || order="$b $a"
  for x in $order; do start $x; for q in q/*.sql; do n=$(basename $q .sql); one $q 0.5 1 > /dev/null 2>&1; one $q 1 1 > /dev/null
    echo "$x $n 1c $(one $q 1 1)" >> out/result.txt; done
    echo "$x gb10_sum 4c $(one q/gb10_sum.sql 2 4)" >> out/result.txt; stop; done; done
python3 - $a $b <<'P' | tee out/table.txt
import statistics as s, collections, sys
a,b=sys.argv[1:]; d=collections.defaultdict(list)
for l in open('out/result.txt'):
    x,q,c,v=l.split(); d[q+' '+c,x].append(float(v) if v!='ERR' else float('nan'))
print('case | %s ms | %s ms | change of medians | median of pair changes'%(a,b))
for k in sorted({k for k,_ in d}):
    m,n=d[k,a],d[k,b]
    print(f"{k} | {s.median(m):.3f} | {s.median(n):.3f} | {100*(s.median(n)/s.median(m)-1):+.1f}% | {100*(s.median([y/x for x,y in zip(m,n)])-1):+.1f}%")
P
