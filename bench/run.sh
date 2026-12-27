#!/bin/bash
# Joins that the change should not touch. a and b: main. n: the change. m: main with a function that no query calls. A new server for each query.
set -u
export PGUSER=postgres PGHOST=127.0.0.1 PGPASSWORD=postgres
sudo apt-get install -qy valgrind > /dev/null 2>&1
mkdir -p data q bin/a bin/n bin/m
git clone -q https://github.com/elitan/kvist src; cd src; git checkout -q 9783f7f6dffe110889c05ab4e57770e01b965b91; git log --oneline -1 | cat
build() { cargo build --release -p kvist-db --bin kvistdb 2>&1 | tail -1; cp target/release/kvistdb ../bin/$1/; }
build a; git apply ../bench/change.patch && build n; git checkout -q . && git clean -fdq crates; python3 ../bench/other.py || exit 1; build m
cd ..; cp -r bin/a bin/b; md5sum bin/*/kvistdb
while IFS='|' read -r n sql; do echo "$sql;" > q/$n.sql; done < bench/cases.txt
for x in a n m; do nm -S --demangle bin/$x/kvistdb | grep -E "Session>?::(exec_select|exec_set_expr|only_moves_code) *$" | awk -v x=$x '{print x, $1, $2, $4, $5}'; done
start() { P=${3:-7001}; $PRE bin/$1/kvistdb --data-dir data/$2 --listen 127.0.0.1:$P --no-password > out/server-$1-$P.txt 2>&1 & pid=$!
  for _ in $(seq 900); do psql -X -qAt -p $P -d postgres -c "select 1" > /dev/null 2>&1 && return; sleep 0.1; done; echo "no start $1"; exit 1; }
stop() { kill $pid; wait $pid 2>/dev/null; }
PRE=; start a a; psql -X -q -p 7001 -d postgres -v ON_ERROR_STOP=1 -v rows=1000000 -f bench/setup.sql || exit 1; stop
for x in b n m; do cp -r data/a data/$x; done
echo "instructions per query, millions, 1,000,000 orders"
ir() { cp -r data/a data/ir$4; PRE="valgrind --tool=callgrind --callgrind-out-file=out/cg.$4 "; start $1 ir$4 $4; for _ in $(seq $3); do psql -X -qAt -p $4 -d postgres -f $2 > /dev/null; done; stop; rm -rf data/ir$4; awk '/^(summary|totals):/{t=$2} END{print t}' out/cg.$4 > out/ir.$4; rm -f out/cg.$4*; }
for q in q/16*.sql q/23*.sql; do ir a $q 1 7011 & ir a $q 2 7012 & ir n $q 1 7013 & ir n $q 2 7014 & wait
  python3 -c "
i=[int(open('out/ir.%d'%p).read()) for p in (7011,7012,7013,7014)]; print('$(basename $q .sql)', 'main', round((i[1]-i[0])/1e6), 'change', round((i[3]-i[2])/1e6))"; done
one() { pgbench -p 7001 -n -M extended -f $1 -t $2 -c 1 postgres 2>&1 | awk '/latency average/{l=$4} /ERROR|abort|error:/{l="ERR"} END{print l}'; }
faults() { awk '{print $10}' /proc/$pid/stat; }
PRE=; o=("a n m b" "b m n a" "n b a m" "m a b n")
for r in $(seq 0 19); do for q in q/*.sql; do for x in ${o[$((r%4))]}; do start $x $x; one $q 1 > /dev/null; f=$(faults); t=$(one $q 3); echo "$x $(basename $q .sql) $t $((($(faults)-f)/3))" >> out/result.txt; stop; done; done; done
python3 - <<'P'
import statistics as s, collections
d=collections.defaultdict(list); f=collections.defaultdict(list)
for l in open('out/result.txt'):
    x,q,t,n=l.split(); d[q,x].append(float(t) if t!='ERR' else float('nan')); f[q,x].append(int(n))
print('query a b n m (ms, median of 20) | b/a n/a m/a | fastest | page faults')
for q in sorted({k[0] for k in d}):
    m=[s.median(d[q,x]) for x in 'abnm']; print(q,*('%.1f'%v for v in m),'|',*('%.3f'%(v/m[0]) for v in m[1:]),'|',*('%.0f'%min(d[q,x]) for x in 'abnm'),'|',*(int(s.median(f[q,x])) for x in 'abnm'))
P
