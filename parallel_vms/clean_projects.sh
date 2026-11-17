#!/usr/bin/env bash
#
# Reclaim disk on every worker VM by clearing the redundant finished-run
# archive:  ~/paragent_projects/projects/*
#
# SAFE, because:
#   - the live in-progress run lives DIRECTLY under ~/paragent_projects/
#     (NOT inside projects/), so it is never touched;
#   - everything under projects/ is duplicated in tasks/<task>/trials/, which
#     is what we upload to GCS and collect — so nothing collectible is lost;
#   - the run-skip logic reads tasks/<task>/trials/, not projects/, so cleaning
#     never causes a re-run.
#
# One pass over all 6 VMs. Run it manually, or hourly via cron (see the
# "HOW TO RUN HOURLY" notes at the bottom of this file).
#
set -uo pipefail

# cron has a minimal PATH; make sure snap's gcloud/gsutil are found.
export PATH=/snap/bin:/usr/bin:/bin:$PATH

PROJECT=ruiyingm-260511
ZONE=us-central1-a
VMS=(
  parallel-worker-1-correlated-pairs
  parallel-worker-2-fd-hard
  parallel-worker-3-gender-spending-pattern-3
  parallel-worker-4-habitual-returner-discovery
  parallel-worker-5-trend-diagnosis
  parallel-worker-6-view-reverse-engineering
)

echo "==== clean pass $(date '+%F %T %Z') ===="
for vm in "${VMS[@]}"; do
  echo ">>> $vm"
  timeout 120 gcloud compute ssh "$vm" --project="$PROJECT" --zone="$ZONE" --quiet \
    --command='echo -n "  before: "; df -h / | tail -1; rm -rf ~/paragent_projects/projects/* 2>/dev/null; echo -n "  after:  "; df -h / | tail -1' \
    2>&1 | grep -vE "zonal-dns|global DNS|reduce the risk|Learn more|WARNING: Some requests|known hosts|Updating project|propagate"
done
echo "==== done $(date '+%F %T %Z') ===="

# ─────────────────────────────────────────────────────────────────────────────
# HOW TO RUN HOURLY (pick ONE; do this on THIS control machine):
#
# A) cron (survives logout AND reboot — recommended):
#      crontab -e
#    then add this line (runs at the top of every hour, logs to a file):
#      0 * * * * /home/ruiying021120/ParallelAgents/parallel_vms/clean_projects.sh >> /home/ruiying021120/ParallelAgents/parallel_vms/clean_projects.cron.log 2>&1
#
# B) background loop (survives logout, NOT reboot):
#      nohup bash -c 'while true; do bash /home/ruiying021120/ParallelAgents/parallel_vms/clean_projects.sh; sleep 3600; done' \
#        > /home/ruiying021120/ParallelAgents/parallel_vms/clean_loop.log 2>&1 &
#    stop it later with:  pkill -f clean_projects.sh
# ─────────────────────────────────────────────────────────────────────────────
