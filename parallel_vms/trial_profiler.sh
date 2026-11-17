#!/usr/bin/env bash
# Per-second system profile of a trial (run ON the worker, in the background):
#   bash trial_profiler.sh <out.csv> <stop-file>   -- stops when <stop-file> exists.
#
# One CSV row per second:
#   epoch, utc                     sample time (epoch seconds; ISO UTC)
#   cpu_user, cpu_sys, cpu_iowait, cpu_idle, cpu_steal
#                                  vmstat %, averaged over the last 1 s (all vCPUs)
#   run_queue                      runnable processes (vmstat r)
#   mem_used_MB, mem_avail_MB      MemTotal - MemAvailable; MemAvailable
#   page_cache_MB, swap_used_MB    Cached; SwapTotal - SwapFree
#   io_read_MBps, io_write_MBps    all block devices (vmstat bi/bo)
#   <dev>_read_MBps, <dev>_write_MBps, <dev>_util_pct
#                                  per physical disk (/proc/diskstats deltas; util =
#                                  % of the second the device was busy). On the
#                                  workers sda = boot pd-standard (HDD cluster 16/hdd,
#                                  ~/db_cache), sdb = pd-ssd (/mnt/pg, cluster 16/main).
#   pg_procs, pg_parallel_workers, pg_private_MB
#                                  PostgreSQL processes; of them parallel workers;
#                                  their summed private memory (RssAnon, excludes
#                                  shared_buffers)
#   py_procs, py_rss_MB            python processes (the agent's scripts / pgloop /
#                                  DuckDB run in-process) and their summed RSS
#   codex_rss_MB                   the codex agent processes' summed RSS
set -u
OUT=$1
STOP=$2

disks=()
for d in /sys/block/*; do
  n=$(basename "$d")
  case "$n" in loop*|ram*|zram*|dm-*|sr*) continue ;; esac
  [ -e "$d/device" ] && disks+=("$n")
done

hdr="epoch,utc,cpu_user,cpu_sys,cpu_iowait,cpu_idle,cpu_steal,run_queue,mem_used_MB,mem_avail_MB,page_cache_MB,swap_used_MB,io_read_MBps,io_write_MBps"
for n in "${disks[@]}"; do hdr="$hdr,${n}_read_MBps,${n}_write_MBps,${n}_util_pct"; done
hdr="$hdr,pg_procs,pg_parallel_workers,pg_private_MB,py_procs,py_rss_MB,codex_rss_MB"
echo "$hdr" > "$OUT"

declare -A prev_r prev_w prev_t
read_disks() {  # sectors read (field 6), written (field 10), ms busy (field 13)
  while read -r _ _ name _ _ rs _ _ _ ws _ _ ms _; do
    for n in "${disks[@]}"; do
      if [ "$name" = "$n" ]; then cur_r[$n]=$rs; cur_w[$n]=$ws; cur_t[$n]=$ms; fi
    done
  done < /proc/diskstats
}
declare -A cur_r cur_w cur_t
read_disks
for n in "${disks[@]}"; do prev_r[$n]=${cur_r[$n]:-0}; prev_w[$n]=${cur_w[$n]:-0}; prev_t[$n]=${cur_t[$n]:-0}; done

while [ ! -e "$STOP" ]; do
  # second line of "vmstat 1 2" = averages over the last 1 s
  read -r r b swpd free buff cache si so bi bo in cs us sy id wa st rest < <(vmstat -n 1 2 | tail -1)
  ts=$(date +%s)
  read_disks
  disk_cols=""
  for n in "${disks[@]}"; do
    dr=$(( ${cur_r[$n]:-0} - ${prev_r[$n]:-0} )); dw=$(( ${cur_w[$n]:-0} - ${prev_w[$n]:-0} ))
    dt=$(( ${cur_t[$n]:-0} - ${prev_t[$n]:-0} ))
    util=$(( dt / 10 )); [ "$util" -gt 100 ] && util=100
    disk_cols="$disk_cols,$(awk -v a="$dr" -v b="$dw" 'BEGIN{printf "%.1f,%.1f", a*512/1048576, b*512/1048576}'),$util"
    prev_r[$n]=${cur_r[$n]:-0}; prev_w[$n]=${cur_w[$n]:-0}; prev_t[$n]=${cur_t[$n]:-0}
  done
  eval "$(awk '/^MemTotal/{t=$2} /^MemAvailable/{a=$2} /^Cached:/{c=$2} /^SwapTotal/{st=$2} /^SwapFree/{sf=$2}
               END{printf "mt=%d ma=%d pc=%d sw=%d", t, a, c, st-sf}' /proc/meminfo)"
  pgp=0; pgw=0; pgpriv=0
  for p in $(pgrep -x postgres); do
    pgp=$((pgp+1))
    tr '\0' ' ' < /proc/$p/cmdline 2>/dev/null | grep -q "parallel worker" && pgw=$((pgw+1))
    a=$(awk '/^RssAnon/{print $2}' /proc/$p/status 2>/dev/null); pgpriv=$((pgpriv + ${a:-0}))
  done
  pyp=0; pyrss=0
  for p in $(pgrep -f '^[^ ]*python[0-9.]* '); do
    pyp=$((pyp+1)); a=$(awk '/^VmRSS/{print $2}' /proc/$p/status 2>/dev/null); pyrss=$((pyrss + ${a:-0}))
  done
  cxrss=0
  for p in $(pgrep -f '[c]odex'); do
    case "$(tr '\0' ' ' < /proc/$p/cmdline 2>/dev/null)" in *python*) continue ;; esac
    a=$(awk '/^VmRSS/{print $2}' /proc/$p/status 2>/dev/null); cxrss=$((cxrss + ${a:-0}))
  done
  echo "$ts,$(date -u -d "@$ts" +%FT%TZ),$us,$sy,$wa,$id,$st,$r,$(( (mt-ma)/1024 )),$((ma/1024)),$((pc/1024)),$((sw/1024)),$((bi/1024)),$((bo/1024))$disk_cols,$pgp,$pgw,$((pgpriv/1024)),$pyp,$((pyrss/1024)),$((cxrss/1024))" >> "$OUT"
done
