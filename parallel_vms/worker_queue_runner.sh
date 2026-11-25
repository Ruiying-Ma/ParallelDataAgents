#!/usr/bin/env bash
# On-VM trial queue (no control machine needed). Run at every boot by the
# systemd unit paragent-queue.service (parallel_vms/paragent-queue.service):
#
#   1. take the NEXT line of ~/trial_queue.txt ("<mode> <run_id>", or
#      "<engine> <mode> <sf> <run_id>" to override ENGINE / SF per line) -- popped
#      BEFORE the trial runs, so a crash / reboot can never loop on one trial;
#   2. run it with ~/worker_wrap_pool_pertable_pg_trial.sh (cold PostgreSQL,
#      integrity pre/post check, profile, upload with the VM's service account),
#      or, with ENGINE=duckdb, the DuckDB trial scripts (see the case below),
#      inside a TRIAL_TIMEOUT (default 3h) timeout;
#   3. if trials remain: reboot (the next trial gets a fresh boot); otherwise
#      disable this service and power the VM off (-> TERMINATED).
#
# ~/trial_queue.env holds the trial settings (TASK, SF, PROMPT, CODEX_MODEL,
# PG_STORAGE, TIME_LIMIT, CODEX_REASONING_EFFORT, ...) and PATH.
# Progress: ~/trial_queue_logs/queue.log (also copied to <bucket>/<task>/logs/).
set -u
H=/home/ruiying021120
Q=$H/trial_queue.txt
LOGD=$H/trial_queue_logs
mkdir -p "$LOGD"
# shellcheck disable=SC1091
source "$H/trial_queue.env"
log() { echo "[$(date -u +%FT%TZ)] $*" >> "$LOGD/queue.log"; }
push_log() { gsutil -q cp "$LOGD/queue.log" "gs://${BUCKET_NAME}/${TASK}/logs/queue_$(hostname -s).log" 2>/dev/null || true; }

finish() {
  log "queue empty -> disable service, power off"
  push_log
  sudo systemctl disable paragent-queue.service
  sudo poweroff
  exit 0
}

next="$(grep -m1 -v '^[[:space:]]*$' "$Q" 2>/dev/null || true)"
[ -n "$next" ] || finish
# pop before running
grep -v '^[[:space:]]*$' "$Q" | tail -n +2 > "$Q.tmp" && mv "$Q.tmp" "$Q"
echo "$(date -u +%FT%TZ) $next" >> "$H/trial_queue.started"
# A line is "<mode> <run_id>" (ENGINE / SF from ~/trial_queue.env), or
# "<engine> <mode> <sf> <run_id>" (engine pg|duckdb), which overrides ENGINE and SF
# for that trial only -- one queue can then mix engines and scale factors -- or
# "<engine> <mode> <sf> <run_id> <task>", which also overrides TASK and then sources
# ~/trial_queue.<task>.env (that task's sample settings) if present.
read -r F1 F2 F3 F4 F5 <<< "$next"
if [ -n "${F4:-}" ]; then
  ENGINE="$F1"; MODE="$F2"; SF="$F3"; RID="$F4"
else
  MODE="$F1"; RID="$F2"
fi
if [ -n "${F5:-}" ]; then
  TASK="$F5"
  # shellcheck disable=SC1090
  [ -f "$H/trial_queue.$TASK.env" ] && source "$H/trial_queue.$TASK.env"
fi
export ENGINE SF TASK

# network + metadata server (the trial script reads the task / bucket from it)
for _ in $(seq 1 60); do
  curl -sf -H 'Metadata-Flavor: Google' \
    http://metadata.google.internal/computeMetadata/v1/instance/hostname >/dev/null && break
  sleep 5
done
# ENGINE=pg (default): "<pgloop|vanilla> <id>" -> worker_wrap_pool_pertable_pg_trial.sh
# ENGINE=duckdb: "duckloop <id>" -> worker_wrap_pool_pertable_trial.sh,
#                "vanilla <id>"  -> worker_vanilla_trial.sh (both stop PostgreSQL first)
#                "noloop <id>"   -> worker_wrap_pool_pertable_trial.sh with
#                                   VARIANT=wrap_pool_pertable_noloop (con.loop removed)
#                "noloop_new <id>" -> the same with VARIANT=wrap_pool_pertable_noloop_newprompt
#                                   (no-loop README based on the new prompt)
#                "v1|v2|v3 <id>"   -> the same with VARIANT=wrap_pool_pertable_v1|_v2|_v3
#                                   (loop-mode ablations of the R-prompt loop)
ENGINE="${ENGINE:-pg}"
case "$ENGINE:$MODE" in
  pg:*)            TRIAL="worker_wrap_pool_pertable_pg_trial.sh"; TLOG="trial_pg_${MODE}_${PG_STORAGE:-}_sf${SF}_run${RID}.log" ;;
  duckdb:duckloop) TRIAL="worker_wrap_pool_pertable_trial.sh";    TLOG="trial_duckdb_${MODE}_sf${SF}_run${RID}.log" ;;
  duckdb:vanilla)  TRIAL="worker_vanilla_trial.sh";               TLOG="trial_duckdb_${MODE}_sf${SF}_run${RID}.log" ;;
  # no-loop ablation: the duckloop trial with con.loop removed
  duckdb:noloop)   TRIAL="worker_wrap_pool_pertable_trial.sh";    TLOG="trial_duckdb_${MODE}_sf${SF}_run${RID}.log"
                   TRIAL_VARIANT="wrap_pool_pertable_noloop" ;;
  duckdb:noloop_new) TRIAL="worker_wrap_pool_pertable_trial.sh";  TLOG="trial_duckdb_${MODE}_sf${SF}_run${RID}.log"
                   TRIAL_VARIANT="wrap_pool_pertable_noloop_newprompt" ;;
  # loop-mode ablations: the duckloop trial with VARIANT=wrap_pool_pertable_<mode>
  duckdb:v1|duckdb:v2|duckdb:v3)
                   TRIAL="worker_wrap_pool_pertable_trial.sh";    TLOG="trial_duckdb_${MODE}_${TASK}_sf${SF}_run${RID}.log"
                   TRIAL_VARIANT="wrap_pool_pertable_${MODE}" ;;
  *)               TRIAL=""; TLOG="trial_${ENGINE}_${MODE}_run${RID}.log" ;;
esac
log "start $MODE run$RID (ENGINE=$ENGINE TASK=$TASK SF=$SF storage=${PG_STORAGE:-} model=$CODEX_MODEL effort=${CODEX_REASONING_EFFORT:-default})"
push_log
if [ -n "$TRIAL" ]; then
  PG_MODE="$MODE" RUN_ID="$RID" VARIANT="${TRIAL_VARIANT:-}" \
    timeout ${TRIAL_TIMEOUT:-3h} bash "$H/$TRIAL" > "$H/$TLOG" 2>&1
  rc=$?
else
  log "unknown ENGINE:MODE $ENGINE:$MODE -> skipped"; rc=2
fi
log "end $MODE run$RID rc=$rc$([ $rc = 124 ] && echo " (TIMEOUT after ${TRIAL_TIMEOUT:-3h})")"
push_log

if [ -n "$(grep -v '^[[:space:]]*$' "$Q" 2>/dev/null)" ]; then
  log "trials remain ($(grep -cv '^[[:space:]]*$' "$Q")) -> reboot"
  push_log
  sudo reboot
else
  finish
fi
