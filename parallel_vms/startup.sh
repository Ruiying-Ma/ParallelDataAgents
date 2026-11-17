#!/usr/bin/env bash
#
# Startup script for a parallel-experiment worker VM.
#
# Runs automatically on every boot (GCE startup-script, as root). It:
#   1. reads its assigned task + results bucket from instance metadata,
#   2. runs run_<task>.sh as user ruiying021120 in the cloned repo,
#      using the `paragent` conda env's python3 + the claude CLI on PATH,
#   3. uploads results (trials + paragent_projects) + log to GCS.
#
# It does NOT shut down or delete the VM — the VM is kept alive so you can
# SSH in and inspect anything that is missing.
#
# Metadata keys expected on the instance (set by launch.sh):
#   task-name        e.g. correlated_pairs
#   results-bucket   e.g. gs://ruiyingm-260511-parallel-exp
#
set -uo pipefail

USER_NAME=ruiying021120
REPO=/home/$USER_NAME/ParallelAgents
WORKERLOG=/var/log/parallel-worker.log

meta() {
  curl -s -H "Metadata-Flavor: Google" \
    "http://metadata.google.internal/computeMetadata/v1/instance/attributes/$1"
}

TASK="$(meta task-name)"
BUCKET="$(meta results-bucket)"   # e.g. gs://my-bucket (no trailing slash)
HOST="$(hostname)"
RUNLOG=$REPO/run_${TASK}.log

echo "startup begin $(date -u +%FT%TZ) task=$TASK bucket=$BUCKET host=$HOST" > "$WORKERLOG"

if [ -z "$TASK" ] || [ -z "$BUCKET" ]; then
  echo "ERROR: missing task-name or results-bucket metadata" >> "$WORKERLOG"
  exit 1
fi

# Mark as running (gsutil runs as root -> uses the VM service account creds).
gsutil -q cp - "$BUCKET/$TASK/STATUS" <<< "RUNNING $HOST $(date -u +%FT%TZ)" || true

# ── run the task as the user, with the paragent env + claude on PATH ──────────
# codex is the openai-codex Python SDK inside the paragent conda env, so we only
# need that env's python3 first on PATH; no `conda activate` required.
sudo -u "$USER_NAME" -H bash <<EOF
export PATH=/home/$USER_NAME/miniconda3/envs/paragent/bin:/home/$USER_NAME/.local/bin:\$PATH
cd "$REPO"
bash "run_${TASK}.sh" > "$RUNLOG" 2>&1
EOF
RC=$?
echo "task exit rc=$RC $(date -u +%FT%TZ)" >> "$WORKERLOG"

# ── upload results (both output locations) + log, namespaced by task ──────────
gsutil -m rsync -r "$REPO/tasks/$TASK/trials" \
  "$BUCKET/$TASK/trials" 2>>"$WORKERLOG" || true
gsutil -m rsync -r "/home/$USER_NAME/paragent_projects/projects" \
  "$BUCKET/$TASK/paragent_projects" 2>>"$WORKERLOG" || true
gsutil -q cp "$RUNLOG" "$BUCKET/$TASK/run.log" 2>>"$WORKERLOG" || true
gsutil -q cp - "$BUCKET/$TASK/STATUS" <<< "DONE exit=$RC $HOST $(date -u +%FT%TZ)" || true

echo "startup end rc=$RC $(date -u +%FT%TZ)" >> "$WORKERLOG"
# NOTE: intentionally NO shutdown/delete — VM kept alive for inspection.
