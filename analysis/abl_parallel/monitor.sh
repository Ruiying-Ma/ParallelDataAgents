#!/usr/bin/env bash
# Control side: watch the task workers of the parallel-vs-batch experiment WITHOUT touching them
# (gcloud instance status + the bucket heartbeat only). Polls every 120 s; appends one line per worker to
# $LOG; EXITS (to wake the operator) as soon as a worker looks crashed -- VM not RUNNING before its FINISHED
# marker, heartbeat older than STALE_S, or 'idle' (stuck between runs) for more than IDLE_S; exit 2 when gcloud
# itself fails (login expired) -- or when every worker has FINISHED.
# Usage: monitor.sh <log> [task ...]   (default: the five tasks)
LOG=$1; shift
STALE_S=${STALE_S:-300}
IDLE_S=${IDLE_S:-900}   # a driver stuck between runs (heartbeat says idle) for this long
declare -A IDLE_SINCE
B=${ABL_BUCKET:-gs://ruiyingm-260511-parallel-exp/abl_parallel}
Z="--project=ruiyingm-260511 --zone=us-central1-a"
declare -A VM=([fd_hard]=parallel-worker-1-correlated-pairs [habitual_returner_discovery_v2]=parallel-worker-2-fd-hard
               [trend_diagnosis_a]=parallel-worker-3-gender-spending-pattern-3 [correlated_pairs]=parallel-worker-4-habitual-returner-discovery
               [gender_spending_pattern]=parallel-worker-5-trend-diagnosis)
TASKS=("$@"); [ ${#TASKS[@]} -eq 0 ] && TASKS=("${!VM[@]}")
while true; do
  now=$(date +%s); fin=0; alarm=""
  for t in "${TASKS[@]}"; do
    st=$(gcloud compute instances describe "${VM[$t]}" $Z --format="value(status)" 2>/dev/null)
    if gsutil -q stat "$B/$t/FINISHED" 2>/dev/null; then fin=$((fin + 1)); echo "$(date -u +%T) $t FINISHED vm=$st" >> "$LOG"; continue; fi
    hb=$(gsutil cat "$B/$t/heartbeat.txt" 2>/dev/null)
    ts=$(date -d "$(echo "$hb" | awk '{print $1}')" +%s 2>/dev/null || echo 0)
    age=$((now - ts))
    ndone=$(gsutil cat "$B/$t/done.tsv" 2>/dev/null | wc -l)
    echo "$(date -u +%T) $t vm=$st hb_age=${age}s done=$ndone | $hb" >> "$LOG"
    if [ -z "$st" ]; then echo "ALARM gcloud returned nothing (login expired?)"; exit 2; fi
    if echo "$hb" | grep -q " idle "; then IDLE_SINCE[$t]=${IDLE_SINCE[$t]:-$now}; else unset "IDLE_SINCE[$t]"; fi
    if [ "$st" != RUNNING ]; then alarm="$alarm $t:vm=$st"
    elif [ -n "${IDLE_SINCE[$t]:-}" ] && [ $((now - IDLE_SINCE[$t])) -gt "$IDLE_S" ]; then alarm="$alarm $t:idle_$((now - IDLE_SINCE[$t]))s"
    elif [ "$ts" -gt 0 ] && [ "$age" -gt "$STALE_S" ]; then alarm="$alarm $t:heartbeat_stale_${age}s"
    fi
  done
  if [ -n "$alarm" ]; then echo "ALARM$alarm"; exit 1; fi
  if [ "$fin" -eq ${#TASKS[@]} ]; then echo "ALL FINISHED"; exit 0; fi
  sleep 120
done
