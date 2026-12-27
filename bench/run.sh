#!/bin/bash
# Filters on the optional side of an outer join. One server at a time, in turns.
set -u
export PGUSER=postgres PGHOST=127.0.0.1 PGPASSWORD=postgres PGOPTIONS=
SIZES=${SIZES:-"1000 1000000"}; ROUNDS=${ROUNDS:-3}
builds=$(awk '{print $2}' bench/builds); mkdir -p out data q
while IFS='|' read -r n sql; do echo "$sql;" > q/$n.sql; done < bench/cases.txt
start() {
  if [ $1 = pg ]; then
    [ -d data/pg ] || initdb -D data/pg -U postgres --no-locale -E UTF8 > out/initdb.log
    pg_ctl -D data/pg -w -l out/pg.log -o "-p 7001 -c shared_buffers=2GB -c work_mem=64MB -c unix_socket_directories=" start > /dev/null
  else
    bin/$1/kvistdb --data-dir data/$1 --listen 127.0.0.1:7001 --no-password > out/server-$1.txt 2>&1 & pid=$!
    for _ in $(seq 200); do psql -X -qAt -p 7001 -d postgres -c "select 1" > /dev/null 2>&1 && return; sleep 0.1; done; echo "no start $1"; exit 1
  fi
}
stop() { if [ $1 = pg ]; then pg_ctl -D data/pg -m fast stop > /dev/null; else kill $pid; wait $pid 2>/dev/null; fi; }
one() { pgbench -p 7001 -n -M extended -f $1 $2 -c 1 postgres 2>&1 | awk '/latency average/{l=$4} /ERROR|abort|error:/{l="ERR"} END{print l}'; }
for rows in $SIZES; do
  rm -rf data/*
  for x in pg $builds; do start $x; psql -X -q -p 7001 -d postgres -v ON_ERROR_STOP=1 -v rows=$rows -f bench/setup.sql || exit 1
    [ $x = pg ] && psql -X -q -p 7001 -d postgres -c 'vacuum analyze'
    for q in q/*.sql; do echo "$rows $x $(basename $q .sql) $(psql -X -qAt -p 7001 -d postgres -c "$(sed 's/;$//' $q)" | sort | md5sum | cut -c1-8)"; done >> out/rows.txt
    stop $x; done
  for r in $(seq $ROUNDS); do for x in $(for b in pg $builds; do echo $b; done | { [ $((r%2)) = 0 ] && tac || cat; }); do
    start $x
    for q in q/*.sql; do
      w=$(one $q "-t 2")
      n="-t 5"; awk "BEGIN{exit !($w < 5)}" 2>/dev/null && n="-T 1"
      echo "$rows $x $(basename $q .sql) $(one $q "$n")" >> out/result.txt
    done; stop $x
  done; done
done
for x in $builds; do sed 's/^/'$x' /' out/server-$x.txt | tail -3; done
echo "-- different rows:"; awk '{k=$1" "$3; if(!(k in a))a[k]=$4; else if(a[k]!=$4)print k, $2}' out/rows.txt
python3 - $builds <<'P'
import sys, statistics as s, collections
d=collections.defaultdict(list)
for l in open('out/result.txt'):
    r,x,q,t=l.split(); d[int(r),q,x].append(float(t) if t!='ERR' else float('nan'))
xs=['pg']+sys.argv[1:]
print('rows query '+' '.join(xs)+' (ms, median)')
for r,q in sorted({k[:2] for k in d}): print(r,q,*('%.3f'%s.median(d[r,q,x]) for x in xs))
P
