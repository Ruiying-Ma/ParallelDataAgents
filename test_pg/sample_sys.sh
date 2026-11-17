#!/usr/bin/env bash
# Per-second system sampler (run ON the worker, in the background):
#   bash sample_sys.sh <out.csv> <stop-file>   -- stops when <stop-file> exists.
# Columns: epoch, cpu_user, cpu_sys, cpu_iowait, cpu_idle (vmstat %, over 1 s),
# io_read_MBps, io_write_MBps (vmstat bi/bo), mem_used_MB (MemTotal - MemAvailable),
# mem_avail_MB, page_cache_MB, pg_procs (postgres processes), pg_parallel_workers,
# pg_private_MB (sum of Postgres processes' private memory, RssAnon: excludes
# shared_buffers).
OUT=$1
STOP=$2
echo "epoch,cpu_user,cpu_sys,cpu_iowait,cpu_idle,io_read_MBps,io_write_MBps,mem_used_MB,mem_avail_MB,page_cache_MB,pg_procs,pg_parallel_workers,pg_private_MB" > "$OUT"
while [ ! -e "$STOP" ]; do
  # second line of "vmstat 1 2" = averages over the last 1 s
  read -r r b swpd free buff cache si so bi bo in cs us sy id wa st rest < <(vmstat -n 1 2 | tail -1)
  tot=$(awk '/^MemTotal/{print $2}' /proc/meminfo); av=$(awk '/^MemAvailable/{print $2}' /proc/meminfo)
  pc=$(awk '/^Cached/{print $2}' /proc/meminfo)
  procs=0; workers=0; priv=0
  for p in $(pgrep -x postgres); do
    procs=$((procs+1))
    tr '\0' ' ' < /proc/$p/cmdline 2>/dev/null | grep -q "parallel worker" && workers=$((workers+1))
    a=$(awk '/^RssAnon/{print $2}' /proc/$p/status 2>/dev/null); priv=$((priv + ${a:-0}))
  done
  echo "$(date +%s),$us,$sy,$wa,$id,$((bi/1024)),$((bo/1024)),$(( (tot-av)/1024 )),$((av/1024)),$((pc/1024)),$procs,$workers,$((priv/1024))" >> "$OUT"
done
