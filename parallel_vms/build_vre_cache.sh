#!/usr/bin/env bash
#
# Runs ON a worker VM. Builds + caches the view_reverse_engineering sf100 cache:
#   1) full DB  = base_sf100 + materialized sales_profile  (build_vre_full_db.py)
#   2) 5 pertable100k samples: db.sample.pertable100k.rep{0..4}.duckdb  (rows=100k)
#   3) 5 pertable1m  samples: db.sample.pertable1m.duckdb (rep0/primary) +
#                             db.sample.pertable1m.rep{1..4}.duckdb        (rows=1M)
# ALL tables sampled (no --skip). Each sample = independent reservoir draw.
# Idempotent: skips any artifact already present (never overwrites the cache).
# Writes the marker [VRE-CACHE DONE] on success (the control driver polls it).
set -uo pipefail

USER_NAME=ruiying021120
REPO=/home/$USER_NAME/ParallelAgents
PYBIN=/home/$USER_NAME/miniconda3/envs/paragent/bin/python3
TASK=view_reverse_engineering
SF=100
CACHE=$HOME/db_cache/$TASK/sf$SF
LOG=$HOME/vre_cache_build.log

{
  echo "==== VRE cache build start $(date -u +%FT%TZ) on $(hostname) ===="

  # 1) full DB
  "$PYBIN" "$REPO/parallel_vms/build_vre_full_db.py" || { echo "[abort] full-db build failed"; exit 1; }

  # 2/3) pertable samples
  build_one() {  # $1=rows  $2=out-filename
    if [ -f "$CACHE/$2" ]; then echo "[skip exists] $2"; return 0; fi
    echo "---- [build] $2 (rows=$1) start $(date -u +%FT%TZ) ----"
    ( cd "$REPO/test_cte_sampling" && \
      "$PYBIN" build_pertable_sample.py --task "$TASK" --sf "$SF" --rows "$1" --out "$2" ) \
      || { echo "[abort] build of $2 failed"; exit 1; }
    echo "---- [build] $2 done $(date -u +%FT%TZ) ----"
  }

  for r in 0 1 2 3 4; do build_one 100000  "db.sample.pertable100k.rep$r.duckdb"; done
  build_one 1000000 "db.sample.pertable1m.duckdb"
  for r in 1 2 3 4;   do build_one 1000000 "db.sample.pertable1m.rep$r.duckdb"; done

  echo "---- final cache listing ----"
  ls -la "$CACHE/"
  echo "[VRE-CACHE DONE] $(date -u +%FT%TZ)"
} > "$LOG" 2>&1
