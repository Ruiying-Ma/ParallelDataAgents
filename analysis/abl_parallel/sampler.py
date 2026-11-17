#!/usr/bin/env python3
"""Resource profile of the VM during one run, sampled every INTERVAL seconds from /proc (no dependencies).

One CSV row per sample, flushed immediately (survives a crash up to the last second):
  t, cpu_pct (all cores), cpu_user_pct, cpu_sys_pct, cpu_iowait_pct, load1, procs_running,
  mem_used_mb, mem_avail_mb, cached_mb, swap_used_mb, disk_read_mbs, disk_write_mbs,
  runner_rss_mb, runner_threads, runner_cpu_pct            (the runner process: DuckDB lives in it)
  pg_procs, pg_active, pg_pss_mb, pg_threads, pg_cpu_pct     (all postgres processes; PSS counts shared buffers once)
Usage: sampler.py <out.csv> <runner pid> [interval]
"""
import os
import re
import sys
import time

INTERVAL = float(sys.argv[3]) if len(sys.argv) > 3 else 1.0
TICK = os.sysconf("SC_CLK_TCK")
NCPU = os.cpu_count()


def cpu_times():
    f = open("/proc/stat").readline().split()[1:]
    v = list(map(int, f))
    return v   # user nice system idle iowait irq softirq steal ...


def meminfo():
    m = {}
    for l in open("/proc/meminfo"):
        k, v = l.split(":")
        m[k] = int(v.split()[0]) // 1024
    return m


def disk():
    r = w = 0
    for l in open("/proc/diskstats"):
        f = l.split()
        if re.fullmatch(r"sd[a-z]+|vd[a-z]+|nvme\d+n\d+", f[2]):   # whole disks, not partitions
            r += int(f[5]) * 512
            w += int(f[9]) * 512
    return r, w


def proc_stat(pid):
    try:
        s = open(f"/proc/{pid}/stat").read()
        f = s[s.rindex(")") + 2:].split()
        state, utime, stime, threads = f[0], int(f[11]), int(f[12]), int(f[17])
        rss = int(f[21]) * os.sysconf("SC_PAGE_SIZE") // (1 << 20)
        return state, utime + stime, threads, rss
    except Exception:
        return None


def pss(pid):
    try:
        for l in open(f"/proc/{pid}/smaps_rollup"):
            if l.startswith("Pss:"):
                return int(l.split()[1]) // 1024
    except Exception:
        pass
    return 0


def pg_pids():
    out = []
    for p in os.listdir("/proc"):
        if p.isdigit():
            try:
                if open(f"/proc/{p}/comm").read().strip() == "postgres":
                    out.append(int(p))
            except Exception:
                pass
    return out


def main():
    out, runner = sys.argv[1], int(sys.argv[2])
    f = open(out, "w", buffering=1)
    f.write("t,cpu_pct,cpu_user_pct,cpu_sys_pct,cpu_iowait_pct,load1,procs_running,mem_used_mb,mem_avail_mb,"
            "cached_mb,swap_used_mb,disk_read_mbs,disk_write_mbs,runner_rss_mb,runner_threads,runner_cpu_pct,"
            "pg_procs,pg_active,pg_pss_mb,pg_threads,pg_cpu_pct\n")
    t0 = time.time()
    pc, pd, pt = cpu_times(), disk(), time.time()
    prev_run, prev_pg = None, {}
    while True:
        time.sleep(INTERVAL)
        now = time.time()
        dt = now - pt
        c = cpu_times()
        d = [a - b for a, b in zip(c, pc)]
        tot = sum(d[:8]) or 1
        busy = tot - d[3] - d[4]
        m = meminfo()
        dr, dw = disk()
        la = open("/proc/loadavg").read().split()
        st = proc_stat(runner)
        if st:
            run_cpu = (st[1] - prev_run) / TICK / dt * 100 if prev_run is not None else 0.0
            prev_run = st[1]
        pg = {p: proc_stat(p) for p in pg_pids()}
        pg = {p: s for p, s in pg.items() if s}
        pg_cpu = sum(s[1] - prev_pg.get(p, s[1]) for p, s in pg.items()) / TICK / dt * 100
        prev_pg = {p: s[1] for p, s in pg.items()}
        f.write(",".join(str(x) for x in [
            f"{now - t0:.2f}", f"{busy / tot * 100:.1f}", f"{(d[0] + d[1]) / tot * 100:.1f}",
            f"{(d[2] + d[5] + d[6]) / tot * 100:.1f}", f"{d[4] / tot * 100:.1f}", la[0], la[3].split("/")[0],
            m["MemTotal"] - m["MemAvailable"], m["MemAvailable"], m.get("Cached", 0),
            m["SwapTotal"] - m["SwapFree"], f"{(dr - pd[0]) / dt / 1e6:.1f}", f"{(dw - pd[1]) / dt / 1e6:.1f}",
            st[3] if st else "", st[2] if st else "", f"{run_cpu:.1f}" if st else "",
            len(pg), sum(1 for s in pg.values() if s[0] in "RD"), sum(pss(p) for p in pg) if pg else 0,
            sum(s[2] for s in pg.values()), f"{pg_cpu:.1f}"]) + "\n")
        pc, pd, pt = c, (dr, dw), now
        if not st and not os.path.exists(f"/proc/{runner}"):
            break


if __name__ == "__main__":
    main()
