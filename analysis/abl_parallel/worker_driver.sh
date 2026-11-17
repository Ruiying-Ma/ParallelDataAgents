#!/usr/bin/env bash
# Runs ON a task worker (nohup): the parallel-vs-batch runs of ONE task, strictly one at a time.
#   ~/abl/code/        runner.py, sampler.py          ~/abl/calls/<call>/queries.json (+ calls.json)
#   ~/abl/pkgs/<call>/ the trial's duckloop / pgloop  ~/abl/runs/<call>/<setup>/   results
# Order: DuckDB calls (PostgreSQL OFF), then PostgreSQL calls; per call: loop, then vanilla.
# Before every run: DuckDB -> a fresh writable copy of the cached sf10 DB; PostgreSQL -> stopped; then
# sync + drop the OS page cache; PostgreSQL restarted (max_parallel_workers=8 via -o, config files untouched).
# Each run is capped at CAP_S (timeout); a run killed by the OOM killer / signal is recorded as failed.
# Every 30 s a heartbeat (and every 60 s the run folders) go to $BUCKET. A run that was in progress when
# the VM went down (current.txt left behind) is recorded as failed (crash) when the driver restarts.
# Usage: [SETUPS='loop vanilla'] [SF=10] [CAP_S=1800] [BUCKET_ROOT=gs://.../abl_parallel] worker_driver.sh <task> [poweroff=1]
set -uo pipefail
TASK=$1; POWEROFF=${2:-1}
CAP_S=${CAP_S:-1800}
SETUPS=${SETUPS:-loop vanilla}
SF=${SF:-10}
A=$HOME/abl
BUCKET=${BUCKET_ROOT:-gs://ruiyingm-260511-parallel-exp/abl_parallel}/$TASK
PY=$HOME/miniconda3/envs/paragent/bin/python
export PATH=$HOME/miniconda3/envs/paragent/bin:$PATH
mkdir -p "$A/runs" "$A/db"
LOG=$A/driver_$TASK.log
exec >>"$LOG" 2>&1
DONE=$A/done.tsv; touch "$DONE"
CUR=$A/current.txt
echo "==== driver start $(date '+%F %T') $TASK sf$SF cap ${CAP_S}s"

PG_PORT=5433
PG_OPTS="-c max_parallel_workers=8 -c max_worker_processes=12"
VANILLA_SRC="${TASK}_sf${SF}_full"
export PGHOST=localhost PGPORT=$PG_PORT PGUSER=vanilla PGPASSFILE=$HOME/pg_cache/.pgpass_vanilla
pg_stop() {
  sudo pg_ctlcluster 16 main stop 2>/dev/null || true
  sudo pg_ctlcluster 16 hdd stop 2>/dev/null || true
  sudo systemctl stop postgresql 'postgresql@*' 2>/dev/null || true
}
pg_start() {
  sudo pg_ctlcluster 16 hdd start -o "$PG_OPTS" || return 1
  for _ in $(seq 1 30); do pg_isready -h localhost -p $PG_PORT -q && return 0; sleep 2; done
  return 1
}
drop_cache() { sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null; }
psql_admin() { sudo -n -u postgres psql -p $PG_PORT -XAtq -v ON_ERROR_STOP=1 "$@"; }
drop_warehouse() {   # only a database named warehouse that is labelled as a vanilla copy
  local label
  label="$(psql_admin -d postgres -c "SELECT coalesce(shobj_description(oid,'pg_database'),'<none>') FROM pg_database WHERE datname='warehouse'")" || return 1
  [ -z "$label" ] && return 0
  case "$label" in "vanilla copy of "*) ;; *) echo "[pg] REFUSED to drop warehouse ($label)"; return 1;; esac
  psql_admin -d postgres -c "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname='warehouse'" >/dev/null
  psql_admin -d postgres -c "DROP DATABASE warehouse" && echo "[pg] dropped warehouse ($label)"
}
make_warehouse() {
  psql_admin -d postgres \
    -c "CREATE DATABASE warehouse TEMPLATE \"${VANILLA_SRC}\" STRATEGY FILE_COPY" \
    -c "COMMENT ON DATABASE warehouse IS 'vanilla copy of ${VANILLA_SRC}'" \
    -c "REVOKE ALL ON DATABASE warehouse FROM PUBLIC" \
    -c "GRANT CONNECT, CREATE, TEMP ON DATABASE warehouse TO vanilla" || return 1
  psql_admin -d warehouse -c "DROP SCHEMA IF EXISTS duckloop" -c "ALTER SCHEMA public OWNER TO vanilla" \
    -c "DO \$\$ DECLARE r record; BEGIN FOR r IN SELECT tablename FROM pg_tables WHERE schemaname='public' LOOP
          EXECUTE format('ALTER TABLE public.%I OWNER TO vanilla', r.tablename); END LOOP; END \$\$" || return 1
  echo "[pg] warehouse copied from ${VANILLA_SRC}"
}
drop_scratch() {   # leftover scratch schemas of a killed run
  # a killed client leaves its backends running (and holding locks on the scratch tables): end them first,
  # or DROP SCHEMA waits for them (hr_v2: hours)
  psql_admin -d postgres -c "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE usename='vanilla'" >/dev/null 2>&1
  sleep 2
  psql_admin -d warehouse -c "DO \$\$ DECLARE r record; BEGIN FOR r IN SELECT nspname FROM pg_namespace WHERE nspname LIKE 'abl_scratch_%' LOOP
      EXECUTE format('DROP SCHEMA %I CASCADE', r.nspname); END LOOP; END \$\$" 2>/dev/null || true
}

# ── heartbeat + periodic upload ──────────────────────────────────────────────
(
  n=0
  while true; do
    echo "$(date -u +%FT%TZ) $(cat "$CUR" 2>/dev/null || echo idle) | $(free -m | awk '/Mem:/{print "mem_used_mb="$3" avail_mb="$7}') load=$(cut -d' ' -f1 /proc/loadavg)" > "$A/heartbeat.txt"
    gsutil -q cp "$A/heartbeat.txt" "$BUCKET/heartbeat.txt" 2>/dev/null
    if [ $((n % 2)) -eq 0 ]; then
      gsutil -m -q rsync -r "$A/runs" "$BUCKET/runs" 2>/dev/null
      gsutil -q cp "$DONE" "$BUCKET/done.tsv" 2>/dev/null; gsutil -q cp "$LOG" "$BUCKET/driver.log" 2>/dev/null
    fi
    n=$((n + 1)); sleep 30
  done
) &
HB=$!
trap 'kill $HB 2>/dev/null' EXIT

# ── a run interrupted by a VM crash / reboot ────────────────────────────────
if [ -s "$CUR" ]; then
  read -r cname csetup _ < "$CUR"
  if ! grep -q "^$cname	$csetup	" "$DONE"; then
    echo "[crash] $cname $csetup was running when the VM went down -> failed (crash)"
    printf '%s\t%s\t%s\t%s\n' "$cname" "$csetup" "failed" "crash: VM went down during the run" >> "$DONE"
    echo "{\"status\": \"failed\", \"reason\": \"crash: VM went down during the run\"}" > "$A/runs/$cname/$csetup/run_status.json"
  fi
  rm -f "$CUR"
fi

run_one() {   # <call> <setup> <engine>
  local call=$1 setup=$2 engine=$3
  grep -q "^$call	$setup	" "$DONE" && { echo "skip $call $setup (done)"; return; }
  local out=$A/runs/$call/$setup; rm -rf "$out"; mkdir -p "$out"
  local pkgdir=$A/pkgs/$call args=()
  if [ "$engine" = DuckDB ]; then
    rm -rf "$A/db/db.duckdb" "$A/db/db.duckdb.wal" "$A/db/db.duckdb.tmp"
    local t=$SECONDS; cp "$HOME/db_cache/$TASK/sf$SF/db.duckdb" "$A/db/db.duckdb"; chmod 644 "$A/db/db.duckdb"
    echo "  db copy $((SECONDS - t))s"
    args=(--db "$A/db/db.duckdb")
    drop_cache
  else
    pg_stop; drop_cache
    pg_start || { echo "[pg] did not start"; printf '%s\t%s\t%s\t%s\n' "$call" "$setup" failed "postgres did not start" >> "$DONE"; return; }
  fi
  echo "$call $setup $(date +%s)" > "$CUR"
  echo "== $call $setup $(date '+%T')"
  local t0; t0=$(date +%s.%N)
  timeout -k 30 "$CAP_S" "$PY" -u "$A/code/runner.py" "$A/calls/$call/queries.json" "$setup" \
      --pkg-dir "$pkgdir" --out "$out" "${args[@]}" > "$out/stdout.txt" 2>&1 &
  local rpid=$!
  sleep 0.2
  local child; child=$(pgrep -P $rpid -f runner.py | head -1); child=${child:-$rpid}
  sudo -n "$PY" "$A/code/sampler.py" "$out/sys.csv" "$child" 1 &   # root: reads the postgres processes' PSS
  local spid=$!
  wait $rpid; local rc=$?
  local t1; t1=$(date +%s.%N)
  sleep 1.5; sudo -n pkill -f "$A/code/sampler.py" 2>/dev/null; wait $spid 2>/dev/null; sudo -n chown "$(id -un)" "$out/sys.csv"
  local status reason=""
  case $rc in
    0) status=ok;;
    124|137) if awk "BEGIN{exit !($t1 - $t0 >= $CAP_S - 1)}"; then status=capped; reason="hit the ${CAP_S}s cap"; else status=failed; reason="killed (rc=$rc)"; fi;;
    *) status=failed; reason="rc=$rc";;
  esac
  if [ "$status" = failed ] && sudo journalctl -k --since "@${t0%.*}" 2>/dev/null | grep -qi "out of memory\|oom-kill"; then
    reason="$reason; OOM killer fired"
  fi
  echo "{\"status\": \"$status\", \"reason\": \"$reason\", \"rc\": $rc, \"wall_s\": $(awk "BEGIN{printf \"%.3f\", $t1 - $t0}"), \"cap_s\": $CAP_S}" > "$out/run_status.json"
  printf '%s\t%s\t%s\t%s\n' "$call" "$setup" "$status" "$reason" >> "$DONE"
  rm -f "$CUR"
  echo "   -> $status $reason ($(awk "BEGIN{printf \"%d\", $t1 - $t0}")s)"
  if [ "$engine" = PG ] && [ "$status" != ok ]; then drop_scratch; fi
  gsutil -m -q rsync -r "$A/runs/$call" "$BUCKET/runs/$call" 2>/dev/null
  gsutil -q cp "$DONE" "$BUCKET/done.tsv" 2>/dev/null
}

SHORT=$(case $TASK in correlated_pairs) echo cp;; gender_spending_pattern) echo gsp;; habitual_returner_discovery_v2) echo hr_v2;; trend_diagnosis_a) echo td_a;; *) echo "$TASK";; esac)
CALLS=$("$PY" -c "import json;[print(c['name'], c['engine']) for c in json.load(open('$A/calls.json')) if c['task']=='$SHORT']")
echo "calls: $(echo $CALLS | tr '\n' ' ')"

# ── DuckDB (PostgreSQL off) ──────────────────────────────────────────────────
pg_stop
if pgrep -x postgres >/dev/null; then echo "[no-postgres] ABORT: PostgreSQL still running"; else
  while read -r call engine; do
    [ "$engine" = DuckDB ] || continue
    for setup in $SETUPS; do run_one "$call" "$setup" DuckDB; done
  done <<< "$CALLS"
fi
rm -rf "$A/db/db.duckdb" "$A/db/db.duckdb.wal" "$A/db/db.duckdb.tmp"

# ── PostgreSQL ───────────────────────────────────────────────────────────────
if grep -q " PG$" <<< "$CALLS"; then
  if pg_start && drop_warehouse && make_warehouse; then
    while read -r call engine; do
      [ "$engine" = PG ] || continue
      for setup in $SETUPS; do run_one "$call" "$setup" PG; done
    done <<< "$CALLS"
    pg_stop; pg_start && drop_warehouse
  else
    echo "[pg] ABORT: could not prepare the warehouse copy"
  fi
  pg_stop
fi

echo "==== driver end $(date '+%F %T') $TASK"
gsutil -m -q rsync -r "$A/runs" "$BUCKET/runs"; gsutil -q cp "$DONE" "$BUCKET/done.tsv"; gsutil -q cp "$LOG" "$BUCKET/driver.log"
echo "finished $(date -u +%FT%TZ)" | gsutil -q cp - "$BUCKET/FINISHED"
[ "$POWEROFF" = 1 ] && sudo poweroff
