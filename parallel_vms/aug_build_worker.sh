#!/usr/bin/env bash
# results_main_aug (2026-10-28): build one task's sf2/5/40 caches on its worker, then
# run the ground-truth-on-sample check. Run ON the worker, detached:
#   nohup bash aug_build_worker.sh <task> "<new sfs>" <small_n> <large_n> "<drop dbs>" &
# Log: ~/aug_build/<task>.log (pushed to gs://<bucket>/aug_build/ after every step).
# Steps: [drop listed PG databases] -> full DuckDB + PG full for sfs without a full DB
# (build_new_sf_worker.sh) -> seeded samples + PG tiers per sf (build_seeded_samples.sh)
# -> gt_sample_check.py for every new sf and sf10 (reference). The PG integrity
# baseline is re-snapshotted between steps (new databases); the final rebaseline +
# protect is pg_prepare_worker.sh (control side). Failures of the GT check never stop it.
set -uo pipefail
T="$1"; SFS="$2"; SN="$3"; LN="$4"; DROP="${5:-}"
R=$HOME/ParallelAgents; PY=$HOME/miniconda3/envs/paragent/bin/python3
D=$HOME/aug_build; mkdir -p $D; L=$D/$T.log
B=gs://ruiyingm-260511-parallel-exp/aug_build/$(hostname -s)_$T.log
log() { echo "[$(date -u +%FT%TZ)] $*" >> $L; gsutil -q cp $L $B 2>/dev/null || true; }
P="sudo -n -u postgres psql -p 5433 -XAtq -v ON_ERROR_STOP=1 -d postgres"
pg_up() { sudo pg_ctlcluster 16 main stop 2>/dev/null; sudo pg_ctlcluster 16 hdd start 2>/dev/null
          for _ in $(seq 1 30); do pg_isready -h localhost -p 5433 -q && return 0; sleep 2; done; return 1; }
pg_down() { sudo pg_ctlcluster 16 hdd stop 2>/dev/null || true; }
snap() { pg_up && python3 $R/parallel_vms/pg_integrity.py snapshot --force --port 5433 >> $L 2>&1; pg_down; }
log "===== aug build $T sfs [$SFS] small=$SN large=$LN drop=[$DROP]; disk free $(df -h / | awk 'NR==2{print $4}')"
if [ -n "$DROP" ]; then
  pg_up
  for db in $DROP; do log "drop PG database $db ($($P -c "SELECT pg_size_pretty(pg_database_size('$db'))" 2>&1))"
    $P -c "DROP DATABASE \"$db\"" >> $L 2>&1 || log "drop $db FAILED"; done
  pg_down; snap; log "after drop: disk free $(df -h / | awk 'NR==2{print $4}')"
fi
need=""; for sf in $SFS; do [ -f $HOME/db_cache/$T/sf$sf/db.duckdb ] && \
  [ "$(pg_up; $P -c "SELECT count(*) FROM pg_database WHERE datname='${T}_sf${sf}_full'"; pg_down)" = 1 ] || need="$need $sf"; done
need="${need# }"
if [ -n "$need" ]; then
  log "step full: build_new_sf_worker.sh $T [$need]"
  bash $R/parallel_vms/build_new_sf_worker.sh "$T" "$need" >> $L 2>&1; log "step full: rc=$?"
  snap
else log "step full: all full DBs present"; fi
for sf in $SFS; do
  log "step samples sf$sf: build_seeded_samples.sh $T $sf $SN $LN"
  bash $R/parallel_vms/build_seeded_samples.sh "$T" "$sf" "$SN" "$LN" >> $L 2>&1; log "step samples sf$sf: rc=$?"
  snap
done
log "disk free $(df -h / | awk 'NR==2{print $4}')"
for sf in $SFS 10; do [ -e $HOME/db_cache/$T/sf$sf/db.duckdb ] || { log "step gt-check sf$sf: no cache here, skip"; continue; }
  log "step gt-check sf$sf"
  $PY $R/parallel_vms/gt_sample_check.py --task "$T" --sf "$sf" --out $D/${T}_checks.tsv >> $L 2>&1
  log "step gt-check sf$sf: rc=$? $(grep "== $T sf$sf:.*PASS" $L | tail -1)"
  gsutil -q cp $D/${T}_checks.tsv gs://ruiyingm-260511-parallel-exp/aug_build/$(hostname -s)_${T}_checks.tsv 2>/dev/null || true
done
log "===== AUG BUILD DONE $T; disk free $(df -h / | awk 'NR==2{print $4}')"
