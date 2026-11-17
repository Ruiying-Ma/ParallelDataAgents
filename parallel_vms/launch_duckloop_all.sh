#!/usr/bin/env bash
#
# Convenience launcher: start all THREE duckloop restart-drivers CONCURRENTLY,
# each in its own tmux session on the control machine. One driver per worker VM;
# the three VMs run in parallel (rebooting one VM does not affect the others).
#
#   fd_hard                      -> parallel-worker-2-fd-hard
#   habitual_returner_discovery  -> parallel-worker-4-habitual-returner-discovery
#   trend_diagnosis              -> parallel-worker-5-trend-diagnosis
#
# Each driver runs its VM's 9 trials sequentially, rebooting before every trial
# except the first (see run_duckloop_restart.sh).
#
# Watch:   tmux ls
#          tmux attach -t dl-fd_hard      (Ctrl-b d to detach)
#          tail -f /tmp/dl-fd_hard.log
# Stop:    tmux kill-session -t dl-fd_hard
#
set -euo pipefail
HERE="$(dirname "$(readlink -f "$0")")"
DRIVER="$HERE/run_duckloop_restart.sh"

# session : vm : task
JOBS=(
  "dl-fd_hard:parallel-worker-2-fd-hard:fd_hard"
  "dl-habitual:parallel-worker-4-habitual-returner-discovery:habitual_returner_discovery"
  "dl-trend:parallel-worker-5-trend-diagnosis:trend_diagnosis"
)

command -v tmux >/dev/null || { echo "tmux not found on the control machine" >&2; exit 1; }

for j in "${JOBS[@]}"; do
  sess="${j%%:*}"; rest="${j#*:}"; vm="${rest%%:*}"; task="${rest##*:}"
  if tmux has-session -t "$sess" 2>/dev/null; then
    echo "!! tmux session '$sess' already exists — skipping (kill it first to relaunch)"
    continue
  fi
  echo ">>> tmux '$sess' : $vm  $task"
  tmux new-session -d -s "$sess" \
    "bash '$DRIVER' '$vm' '$task' 2>&1 | tee /tmp/${sess}.log"
done

echo ""
echo "Started. 'tmux ls' to view; attach with 'tmux attach -t <session>'."
