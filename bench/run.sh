for b in main pr291; do bin/$b/kvistdb --help | head -20; done
psql --version; initdb --version; python3 --version; df -h . | tail -1; uptime
