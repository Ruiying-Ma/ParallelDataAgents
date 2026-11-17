#!/bin/bash
# Worker side: run each workload config in order with a cold start per workload.
# DuckDB: PostgreSQL OFF + OS page cache dropped. PG: both clusters stopped, cache dropped,
# hdd cluster (port 5433) started; stopped again after the PG runs. Output: ~/bw/run.log
cd ~/bw || exit 1
PY=~/miniconda3/envs/paragent/bin/python
pg_stop(){ sudo pg_ctlcluster 16 main stop 2>/dev/null; sudo pg_ctlcluster 16 hdd stop 2>/dev/null; sudo systemctl stop postgresql 'postgresql@*' 2>/dev/null; true; }
drop(){ sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null; }
for c in "$@"; do
  eng=$($PY -c "import json;print(json.load(open('cfg/$c.json'))['engine'])")
  if [ "$eng" = duckdb ]; then pg_stop; drop
  else pg_stop; drop; sudo pg_ctlcluster 16 hdd start
    for _ in $(seq 1 30); do pg_isready -h localhost -p 5433 -q && break; sleep 2; done; fi
  echo "== $c ($eng) $(date -u +%T)"
  $PY run_jobs.py cfg/$c.json 2>&1 | tail -8
  echo "rc=${PIPESTATUS[0]}"
done
pg_stop
echo ALL DONE
