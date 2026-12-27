set -e
uname -a; python3 --version; for b in main pr309; do bin/$b/kvistdb --version || bin/$b/kvistdb --help | head -5; done
initdb -D pgdata -U postgres > /dev/null && pg_ctl -D pgdata -o "-p 5499" -w start > /dev/null && psql -h 127.0.0.1 -p 5499 -U postgres -Atc 'select version()'; pg_ctl -D pgdata stop > /dev/null
