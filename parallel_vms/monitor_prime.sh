#!/usr/bin/env bash
# One monitoring snapshot of the 3 trend_diagnosis priming workers.
PROJECT=ruiyingm-260511; ZONE=us-central1-a
REPO=/home/ruiying021120/ParallelAgents
echo "===== monitor snapshot $(date -u +%FT%TZ) ====="
for vm in parallel-worker-1-correlated-pairs parallel-worker-2-fd-hard parallel-worker-3-gender-spending-pattern-3; do
  st=$(gcloud compute instances describe "$vm" --project=$PROJECT --zone=$ZONE --format='value(status)' 2>/dev/null)
  echo "### ${vm%%-*}-${vm#*-worker-}  [$st] ###"
  if [ "$st" = "TERMINATED" ]; then
    if grep -q '\[prime\] DONE' "$REPO/prime_${vm}.log" 2>/dev/null; then
      echo "  ✅ FINISHED (VM stopped, DONE logged). Cache:"
      grep -A6 'final cache listing' "$REPO/prime_${vm}.log" 2>/dev/null | grep -E 'db\.(duckdb|sample)' | sed 's/^/    /'
    else
      echo "  ⚠️ VM stopped but no DONE — check driver log:"; tail -6 "$REPO/prime_${vm}.log" 2>/dev/null | sed 's/^/    /'
    fi
  else
    timeout 30 gcloud compute ssh "$vm" --project=$PROJECT --zone=$ZONE --quiet --command='
      if ps -eo rss,etime,cmd | grep -q "[p]ython3.*prime_td"; then
        ps -eo rss,etime,cmd | grep "[p]ython3.*prime_td" | sort -rn | head -1 \
          | awk "{printf \"  proc: ALIVE  rss %dMB  elapsed %s\n\",\$1/1024,\$2}"
      elif grep -q "\[prime\] DONE" \$HOME/prime_td.log 2>/dev/null; then
        echo "  proc: ✅ DONE"
      else
        echo "  proc: ⚠️ NOT RUNNING and no DONE -> likely OOM-killed (needs restart)"
      fi
      echo "  log:  $(tail -1 \$HOME/prime_td.log 2>/dev/null)"
      free -g | awk "/Mem:/{printf \"  mem:  %d/%dGB used\n\",\$3,\$2}"
      echo "  cache:"; ls -la \$HOME/db_cache/trend_diagnosis/sf100/ 2>/dev/null \
        | grep -E "db\.(duckdb|sample)" | awk "{printf \"    %14d  %s\n\",\$5,\$9}"
    ' 2>/dev/null || echo "  (SSH busy — box saturated mid-build)"
  fi
done
echo "===== end snapshot ====="