#!/usr/bin/env bash
# One-trial launcher for cust_fulfillment_analysis, invoked by startup.sh on boot
# (startup.sh runs `bash run_${TASK}.sh`). Reads sf + run-id from instance
# metadata and runs a single vanilla cmpr_eff codex (gpt-5.5) trial. startup.sh
# then rsyncs tasks/cust_fulfillment_analysis/trials + paragent_projects to GCS.
set -uo pipefail
USER_NAME=ruiying021120
REPO=/home/$USER_NAME/ParallelAgents
meta(){ curl -s -H "Metadata-Flavor: Google" \
  "http://metadata.google.internal/computeMetadata/v1/instance/attributes/$1"; }
SF="$(meta sf)"; RUN_ID="$(meta run-id)"
PROMPT=cmpr_eff; MODEL=gpt-5.5
: "${SF:?missing sf metadata}"; : "${RUN_ID:?missing run-id metadata}"
cd "$REPO" || exit 1
echo "cust_fulfillment_analysis one-trial: sf=$SF run_id=$RUN_ID prompt=$PROMPT model=$MODEL"
python3 tasks/cust_fulfillment_analysis/run.py \
  --agent codex --mode vanilla --vanilla-prompt "$PROMPT" \
  --sf "$SF" --model "$MODEL" --run_id "$RUN_ID"
