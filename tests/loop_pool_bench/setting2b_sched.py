"""setting2b + SCHEDULE capture: same as setting2b_sample_rw.py (rw-copy regular
`name`, read-only pool@8 loop over all 732 parts) but records, per query, which
worker ran it and when — so we can judge whether the 8-worker scheduling is
effective given the heavy per-query skew.

Writes results/setting2b_schedule.csv and prints a balance/efficiency summary.
"""
from __future__ import annotations
import csv, time, threading, shutil, os
from concurrent.futures import ThreadPoolExecutor
import duckdb
import common

W = common.load_wrap()
_sample = W["_sample"]
_tl = threading.local()
_worker_ids = {}
_wlock = threading.Lock()


def _worker_idx():
    tid = threading.get_ident()
    with _wlock:
        if tid not in _worker_ids:
            _worker_ids[tid] = len(_worker_ids)
        return _worker_ids[tid]


def main():
    prefix, parts, meta = common.load_captured()
    name = common.cte_terminal_name(prefix)
    COPY = "db_rw.duckdb"
    if os.path.exists(COPY):
        os.remove(COPY)
    shutil.copy2(common.SAMPLE_DB, COPY)
    os.chmod(COPY, 0o644)

    rw = duckdb.connect(COPY, config={
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
        "temp_directory": common.TEMP_DIR, "max_temp_directory_size": "20GB"})
    t = time.perf_counter()
    rw.execute(f'CREATE OR REPLACE TABLE "{name}" AS ({prefix.rstrip().rstrip(";")}\nSELECT * FROM "{name}")')
    mat = time.perf_counter() - t
    rw.close()
    print(f"[2b-sched] materialize regular '{name}' in copy: {mat:.2f}s", flush=True)

    ro = duckdb.connect(COPY, read_only=True, config={
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS})

    schedule = []
    slock = threading.Lock()
    items = list(enumerate(parts))
    t0 = time.perf_counter()

    def one(it):
        idx, part = it
        if not hasattr(_tl, "c"):
            _tl.c = ro.cursor()
        w = _worker_idx()
        ts = time.perf_counter()
        _tl.c.execute(_sample._wrap(idx, part)).df()
        te = time.perf_counter()
        with slock:
            schedule.append((idx, w, ts - t0, te - t0, te - ts))

    with ThreadPoolExecutor(max_workers=common.BATCH_SIZE) as ex:
        list(ex.map(one, items))
    makespan = time.perf_counter() - t0
    ro.close()
    os.remove(COPY)

    # ---- write schedule ----
    schedule.sort(key=lambda r: r[2])
    with open(common.HERE / "results" / "setting2b_schedule.csv", "w", newline="") as fh:
        wcsv = csv.writer(fh)
        wcsv.writerow(["query_idx", "worker_idx", "t_start_s", "t_end_s", "duration_s"])
        for idx, w, ts, te, d in schedule:
            wcsv.writerow([idx, w, f"{ts:.4f}", f"{te:.4f}", f"{d:.4f}"])

    # ---- analysis ----
    n = len(schedule)
    total_work = sum(r[4] for r in schedule)
    ideal = total_work / common.BATCH_SIZE
    per = {}
    for idx, w, ts, te, d in schedule:
        e = per.setdefault(w, {"n": 0, "busy": 0.0, "last_end": 0.0, "heavy": []})
        e["n"] += 1; e["busy"] += d; e["last_end"] = max(e["last_end"], te)
        if d >= 5.0:
            e["heavy"].append((idx, round(d, 1), round(ts, 1), round(te, 1)))

    print(f"\n[2b-sched] queries={n}  makespan(wall)={makespan:.1f}s")
    print(f"           total query-work={total_work:.1f}s  ideal(work/8)={ideal:.1f}s  "
          f"efficiency={ideal/makespan*100:.0f}%  (100% = perfect balance)")
    print(f"\n  {'worker':>6}  {'#q':>4}  {'busy_s':>8}  {'idle_s':>7}  {'finish_s':>8}  heavy(>5s) [idx:dur@start-end]")
    for w in sorted(per):
        e = per[w]
        idle = makespan - e["busy"]
        hv = " ".join(f"{i}:{d}s@{s}-{en}" for i, d, s, en in sorted(e["heavy"], key=lambda x: -x[1]))
        print(f"  {w:>6}  {e['n']:>4}  {e['busy']:>8.1f}  {idle:>7.1f}  {e['last_end']:>8.1f}  {hv}")
    finishes = sorted(e["last_end"] for e in per.values())
    print(f"\n  worker finish times: earliest={finishes[0]:.1f}s  latest={finishes[-1]:.1f}s  "
          f"tail-imbalance={finishes[-1]-finishes[0]:.1f}s")
    print(f"  -> results/setting2b_schedule.csv")


if __name__ == "__main__":
    main()
