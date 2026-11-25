#!/usr/bin/env bash
# Control-side, ONE-TIME setup of an on-VM trial queue (then the VM runs alone):
#
#   QUEUE="vanilla 3,pgloop 0,..." TASK=<task> SF=10 PROMPT=cmpr_budg MODEL=gpt-5.6-sol \
#   PG_STORAGE=hdd TIME_LIMIT="30 minutes" CODEX_REASONING_EFFORT=high \
#     bash parallel_vms/setup_worker_queue.sh <vm>
#
# ENGINE=duckdb (QUEUE modes duckloop|noloop|noloop_new|vanilla, SAMPLE_* env): skips step 1's
# PostgreSQL config (stops PostgreSQL instead, lists the cached samples) and syncs
# the DuckDB wrap_pool_pertable code in step 2.
# ENGINE=duckdb queue modes also include v1|v2|v3 (wrap_pool_pertable_v1/_v2/_v3).
# EXTRA_TASKS="t1 t2 ...": also sync these tasks' files (for queue lines
# "<engine> <mode> <sf> <run_id> <task>"); TASK_ENV_DIR=<dir>: copy each
# <dir>/<task>.env to ~/trial_queue.<task>.env (sourced for that task's lines).
# ENGINE=mixed (needs PG_STORAGE): QUEUE lines are "<engine> <mode> <sf> <run_id>"
# (engine pg|duckdb; see worker_queue_runner.sh); step 1 does the PG config and
# step 2 syncs BOTH the pgloop and the DuckDB code.
#
# 1. (hdd) installs postgres_config/<worker-N>/hdd/duckloop.conf live (backup
#    .bak-<date>), verifies the settings, stops PostgreSQL;
# 2. syncs the code exactly like run_wrap_pool_pertable_pg_restart.sh sync_code;
# 3. writes ~/trial_queue.txt + ~/trial_queue.env, installs worker_queue_runner.sh
#    and the systemd unit paragent-queue.service (enabled);
# 4. checks the VM can write the results bucket with its own credentials;
# 5. reboots the VM: the queue starts at boot, reboots between trials and powers
#    the VM off after the last one. Nothing on the control machine is needed after.
set -euo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
BUCKET_NAME=ruiyingm-260511-parallel-exp
REMOTE=/home/ruiying021120/ParallelAgents
VM="${1:?usage: setup_worker_queue.sh <vm>}"
: "${QUEUE:?}" "${TASK:?}" "${SF:?}" "${PROMPT:?}" "${MODEL:?}" "${TIME_LIMIT:?}"
# ENGINE=pg (default; needs PG_STORAGE) or ENGINE=duckdb (queue modes duckloop|noloop|noloop_new|vanilla;
# SAMPLE_RATIO/MIN_ROWS/MAX_ROWS + SAMPLE_LARGE_* forwarded to the duckloop trial)
ENGINE="${ENGINE:-pg}"
[ "$ENGINE" = pg ] || [ "$ENGINE" = mixed ] && : "${PG_STORAGE:?}"
PG_STORAGE="${PG_STORAGE:-}"
HERE="$(dirname "$(readlink -f "$0")")"; REPO="$(readlink -f "$HERE/..")"
WN="$(echo "$VM" | grep -o 'worker-[0-9]*')"
ssh_vm() { gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="$1"; }
scp_vm() { gcloud compute scp "$@" --project="$PROJECT" --zone="$ZONE" --quiet; }
log() { echo "[$(date -u +%T)] [$VM] $*"; }

log "start VM"
gcloud compute instances start "$VM" --project="$PROJECT" --zone="$ZONE" --quiet >/dev/null 2>&1 || true
for _ in $(seq 1 40); do timeout 20 gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command=true >/dev/null 2>&1 && break; sleep 10; done
ssh_vm "systemctl is-enabled paragent-queue.service 2>/dev/null | grep -q enabled && { echo 'ABORT: a queue is already enabled'; exit 1; } || true"

# ── 1. HDD config ──────────────────────────────────────────────────────────────
if [ "$PG_STORAGE" = hdd ]; then
  conf="$REPO/postgres_config/$WN/hdd/duckloop.conf"
  [ -f "$conf" ] || { log "ABORT: no $conf"; exit 1; }
  scp_vm "$conf" "$VM:/home/ruiying021120/duckloop.hdd.new.conf" >/dev/null
  ssh_vm 'set -e; C=/etc/postgresql/16/hdd/conf.d/duckloop.conf
    if ! sudo cmp -s ~/duckloop.hdd.new.conf $C; then
      sudo cp -p $C $C.bak-$(date -u +%Y%m%d%H%M); sudo install -o root -g root -m 644 ~/duckloop.hdd.new.conf $C; echo "hdd config installed"
    else echo "hdd config already current"; fi
    rm -f ~/duckloop.hdd.new.conf
    sudo pg_ctlcluster 16 main stop 2>/dev/null || true; sudo pg_ctlcluster 16 hdd start
    for _ in $(seq 1 30); do pg_isready -h localhost -p 5433 -q && break; sleep 2; done
    for k in parallel_setup_cost parallel_tuple_cost random_page_cost effective_io_concurrency jit checkpoint_timeout; do
      printf "  %s = %s\n" $k "$(sudo -n -u postgres psql -p 5433 -XAtqc "SHOW $k")"; done
    python3 ~/ParallelAgents/parallel_vms/pg_integrity.py check --port 5433
    sudo pg_ctlcluster 16 hdd stop'
fi

if [ "$ENGINE" = duckdb ]; then
  ssh_vm "sudo systemctl stop postgresql 'postgresql@*' 2>/dev/null; sudo pg_ctlcluster 16 main stop 2>/dev/null; sudo pg_ctlcluster 16 hdd stop 2>/dev/null
    pgrep -x postgres >/dev/null && echo 'WARNING: postgres still running' || echo 'postgres: stopped'
    echo 'cached sf$SF samples:'; ls -1 ~/db_cache/$TASK/sf$SF/ ~/db_cache/$TASK/sf$SF/samples_var/ 2>/dev/null | grep -E 'sample|duckdb$|:' | sed 's/^/  /'
    df -h ~ | tail -1 | awk '{print \"boot disk free: \" \$4}'"
fi

# ── 2. code (= run_wrap_pool_pertable_pg_restart.sh sync_code) ────────────────
log "sync code"
if [ "$ENGINE" = pg ] || [ "$ENGINE" = mixed ]; then
for f in .env run_codex.py run_claude.py parse_trace.py tasks/runner.py tasks/_db_cache.py \
         parallel_vms/pg_integrity.py parallel_vms/trial_profiler.sh; do
  [ -f "$REPO/$f" ] && scp_vm "$REPO/$f" "$VM:$REMOTE/$f" >/dev/null
done
ssh_vm "mkdir -p $REMOTE/tasks/$TASK"
for f in run.py "task_vanilla_${PROMPT}.md" metrics_template.sql duckloop_hint.md \
         fd_determinant_template.sql ground_truth.sql ground_truth_metrics.sql \
         metric.sql schema_map.json pattern_template.sql habitual_returner_label.sql; do
  [ -f "$REPO/tasks/$TASK/$f" ] && scp_vm "$REPO/tasks/$TASK/$f" "$VM:$REMOTE/tasks/$TASK/$f" >/dev/null
done
ssh_vm "rm -rf $REMOTE/pgloop && mkdir -p $REMOTE/pgloop"
scp_vm --recurse "$REPO/pgloop/wrap_pool_pertable" "$REPO/pgloop/readmes" "$VM:$REMOTE/pgloop/" >/dev/null
ssh_vm "find $REMOTE/pgloop -name __pycache__ -prune -exec rm -rf {} +"
scp_vm "$HERE/worker_wrap_pool_pertable_pg_trial.sh" "$HERE/worker_queue_runner.sh" \
  "$HERE/paragent-queue.service" "$VM:/home/ruiying021120/" >/dev/null
fi
if [ "$ENGINE" = duckdb ] || [ "$ENGINE" = mixed ]; then  # (= run_wrap_pool_pertable_restart.sh sync_code + _speculate.py)
  for f in .env run_codex.py run_claude.py parse_trace.py tasks/runner.py tasks/_db_cache.py \
           tasks/_sample_db_common.py duckloop/__init__.py duckloop/_render.py duckloop/_util.py \
           duckloop/_log.py duckloop_readmes/wrap_small.md duckloop_readmes/wrap_large.md \
           duckloop_readmes/wrap_pool_small.md duckloop_readmes/wrap_pool_large.md \
           duckloop_readmes/wrap_pool_large_noprefix.md duckloop_readmes/wrap_pool_large_noloop.md \
           duckloop_readmes/wrap_pool_large_newprompt_noloop.md \
           duckloop_readmes/wrap_pool_large_newprompt_gemini.md \
           duckloop_readmes/wrap_pool_large_newprompt.md \
           duckloop_readmes/wrap_pool_large_newprompt_v1.md \
           duckloop_readmes/wrap_pool_large_newprompt_v2.md \
           duckloop_readmes/wrap_pool_large_newprompt_v3.md; do
    [ -f "$REPO/$f" ] && scp_vm "$REPO/$f" "$VM:$REMOTE/$f" >/dev/null
  done
  for t in $TASK ${EXTRA_TASKS:-}; do
    ssh_vm "mkdir -p $REMOTE/tasks/$t"
    for f in run.py _sample_db.py "task_vanilla_${PROMPT}.md" metrics_template.sql duckloop_hint.md \
             fd_determinant_template.sql pattern_template.sql habitual_returner_label.sql schema_map.json \
             ground_truth.sql ground_truth_metrics.sql metric.sql modify_db.sql trend.sql; do
      [ -f "$REPO/tasks/$t/$f" ] && scp_vm "$REPO/tasks/$t/$f" "$VM:$REMOTE/tasks/$t/$f" >/dev/null
    done
  done
  V=duckloop_variants/loop_sample_db
  ssh_vm "rm -f $REMOTE/duckloop_readmes/wrap_pool_pertable_small.md $REMOTE/duckloop_readmes/wrap_pool_pertable_large.md
    rm -rf $REMOTE/$V/wrap $REMOTE/$V/wrap_pool $REMOTE/$V/wrap_pool_pertable; mkdir -p $REMOTE/$V/wrap $REMOTE/$V/wrap_pool $REMOTE/$V/wrap_pool_pertable"
  scp_vm $(printf "$REPO/$V/wrap/%s " __init__.py _chunker.py _loop.py _materialize.py _plan_cost.py _render.py _sample.py sitecustomize.py) "$VM:$REMOTE/$V/wrap/" >/dev/null
  scp_vm --recurse "$REPO/$V/wrap/cost_estimate" "$VM:$REMOTE/$V/wrap/" >/dev/null
  scp_vm $(printf "$REPO/$V/wrap_pool/%s " __init__.py _loop.py _render.py _sample.py _stddev.py) "$VM:$REMOTE/$V/wrap_pool/" >/dev/null
  scp_vm $(printf "$REPO/$V/wrap_pool_pertable/%s " __init__.py _pertable.py _speculate.py _stddev.py) "$VM:$REMOTE/$V/wrap_pool_pertable/" >/dev/null
  ssh_vm "find $REMOTE/$V -name __pycache__ -prune -exec rm -rf {} +"
  scp_vm "$HERE/worker_wrap_pool_pertable_trial.sh" "$HERE/worker_vanilla_trial.sh" "$HERE/worker_queue_runner.sh" \
    "$HERE/paragent-queue.service" "$VM:/home/ruiying021120/" >/dev/null
fi

# ── 3. queue ───────────────────────────────────────────────────────────────────
tmp="$(mktemp -d)"
tr ',' '\n' <<< "$QUEUE" | sed 's/^ *//; s/ *$//' | grep -v '^$' > "$tmp/trial_queue.txt"
remote_path="$(ssh_vm 'echo $PATH'):/snap/bin"
cat > "$tmp/trial_queue.env" <<EOF
export PATH='$remote_path'
export HOME=/home/ruiying021120
export BUCKET_NAME='$BUCKET_NAME'
export TASK='$TASK' SF='$SF' PROMPT='$PROMPT' CODEX_MODEL='$MODEL' PG_STORAGE='$PG_STORAGE'
export TIME_LIMIT='$TIME_LIMIT' CODEX_SANDBOX='${CODEX_SANDBOX:-}'
export CODEX_REASONING_EFFORT='${CODEX_REASONING_EFFORT:-}'
export ENGINE='$ENGINE' TRIAL_TIMEOUT='${TRIAL_TIMEOUT:-3h}'
EOF
if [ "$ENGINE" = duckdb ] || [ "$ENGINE" = mixed ]; then
  for k in SAMPLE_RATIO SAMPLE_MIN_ROWS SAMPLE_MAX_ROWS SAMPLE_LARGE_RATIO SAMPLE_LARGE_MIN_ROWS SAMPLE_LARGE_MAX_ROWS \
           DUCKLOOP_PERTABLE_SMALL DUCKLOOP_PERTABLE_LARGE DUCKLOOP_SUBSAMPLE_OVERRIDE DUCKLOOP_README; do
    [ -n "${!k:-}" ] && echo "export $k='${!k}'" >> "$tmp/trial_queue.env"
  done
fi
scp_vm "$tmp/trial_queue.txt" "$tmp/trial_queue.env" "$VM:/home/ruiying021120/" >/dev/null
rm -rf "$tmp"
if [ -n "${TASK_ENV_DIR:-}" ]; then   # per-task settings for "<...> <task>" queue lines
  ssh_vm "rm -f ~/trial_queue.*.env"
  for e in "$TASK_ENV_DIR"/*.env; do
    scp_vm "$e" "$VM:/home/ruiying021120/trial_queue.$(basename "$e")" >/dev/null
  done
fi
ssh_vm 'set -e; rm -f ~/trial_queue.started; mkdir -p ~/trial_queue_logs
  sudo install -o root -g root -m 644 ~/paragent-queue.service /etc/systemd/system/paragent-queue.service
  sudo systemctl daemon-reload; sudo systemctl enable paragent-queue.service
  echo "queue:"; sed "s/^/  /" ~/trial_queue.txt; echo "env:"; grep -v PATH ~/trial_queue.env | sed "s/^/  /"'

# ── 4. the VM writes the bucket with its own credentials ───────────────────────
ssh_vm "source ~/trial_queue.env; echo \"queue set up \$(date -u +%FT%TZ)\" | gsutil -q cp - gs://$BUCKET_NAME/$TASK/logs/queue_setup_\$(hostname -s).txt && echo 'bucket write: OK' && gsutil config -l 2>/dev/null | head -0; gcloud config get-value account 2>/dev/null | sed 's/^/account: /'"

# ── 5. go ──────────────────────────────────────────────────────────────────────
log "reboot -> the queue starts at boot"
ssh_vm "sudo systemctl reboot" || true
