#!/usr/bin/env bash
#
# Sync code to ONE worker VM, then run an ORDERED sequence of matrix "phases".
# Each phase = one full worker_matrix.sh run for a given prompt + sf-subset.
# Phases are CHAINED (run strictly one-after-another, not concurrently) and the
# whole chain runs DETACHED (survives disconnect).
#
# Usage:
#   bash parallel_vms/launch_plan.sh <vm> "<prompt>:<sfs>" ["<prompt>:<sfs>" ...]
#     <sfs> = space-separated scale factors: "1 10", "100", or "1 10 100".
#
# Example — fd_hard: sf1/sf10 (budg) first, then sf100 budg, then sf100 eff:
#   bash parallel_vms/launch_plan.sh parallel-worker-2-fd-hard \
#     "cmpr_budg:1 10" "cmpr_budg:100" "cmpr_eff:100"
#
# worker_matrix.sh's run_id-aware skip means each phase runs only the MISSING
# (sf, run_id) trials — completed runs are skipped (no duplicates).
#
# Only run on an IDLE VM (freshly started, or MATRIX DONE). Launching a plan on
# top of a still-running matrix would double up.
#
set -euo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
REMOTE_REPO=/home/ruiying021120/ParallelAgents

VM="${1:?usage: launch_plan.sh <vm> \"<prompt>:<sfs>\" [more phases...]}"; shift
[ "$#" -ge 1 ] || { echo "error: need >=1 phase, e.g. \"cmpr_budg:1 10\"" >&2; exit 1; }
PHASES=( "$@" )

HERE="$(dirname "$(readlink -f "$0")")"
REPO="$(readlink -f "$HERE/..")"

# ── sync updated code (user-requested) + the harness script ───────────────────
SYNC_FILES=( run_codex.py tasks/runner.py )
echo ">>> $VM : syncing code"
for f in "${SYNC_FILES[@]}"; do
  echo "    $f"
  gcloud compute scp "$REPO/$f" "$VM:$REMOTE_REPO/$f" --project="$PROJECT" --zone="$ZONE" --quiet
done
echo "    worker_matrix.sh"
gcloud compute scp "$HERE/worker_matrix.sh" "$VM:/home/ruiying021120/worker_matrix.sh" \
  --project="$PROJECT" --zone="$ZONE" --quiet

# ── build the ordered plan as a script, ship it, run it chained + detached ────
# (generating a plan file avoids fragile nested-quoting over ssh)
plan="$(mktemp)"
{
  echo "#!/usr/bin/env bash"
  echo "# auto-generated ordered plan for $VM"
  for ph in "${PHASES[@]}"; do
    prompt="${ph%%:*}"; sfs="${ph#*:}"
    echo "echo \"===== PHASE prompt=$prompt sfs=[$sfs] start \$(date -u +%FT%TZ) =====\""
    echo "MATRIX_SFS='$sfs' PROMPT='$prompt' bash /home/ruiying021120/worker_matrix.sh"
  done
  echo "echo \"===== PLAN COMPLETE \$(date -u +%FT%TZ) =====\""
} > "$plan"

echo ">>> $VM : plan (${#PHASES[@]} phase(s), executed in order):"
grep -E "^(MATRIX_SFS|echo .*PHASE)" "$plan" | sed 's/^/    /'

gcloud compute scp "$plan" "$VM:/home/ruiying021120/run_plan.sh" --project="$PROJECT" --zone="$ZONE" --quiet
rm -f "$plan"

echo ">>> $VM : launching plan (chained, detached)"
gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="\
  nohup bash /home/ruiying021120/run_plan.sh > /home/ruiying021120/launch_plan.log 2>&1 < /dev/null & \
  echo launched pid=\$!"

echo ""
echo "Watch:   bash parallel_vms/status.sh ; bash parallel_vms/progress.sh"
echo "Collect: bash parallel_vms/collect.sh"
