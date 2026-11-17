"""setting2b + PER-QUERY TIMEOUT: same as setting2b_sched.py (rw-copy regular
`name`, read-only pool@8 loop over all 732 parts) but each query gets a 2 s
watchdog — if it hasn't finished, the worker's cursor is interrupted and the
query is DISCARDED (no result). Measures the new makespan and which queries were
killed (should be the low-NDV dimension-key blow-ups).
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
TIMEOUT = 2.0   # seconds per query
WORKERS = int(os.environ.get("POOL_WORKERS", common.BATCH_SIZE))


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
    print(f"[timeout] materialize regular '{name}' in copy: {mat:.2f}s  (per-query timeout={TIMEOUT}s, workers={WORKERS})", flush=True)

    ro = duckdb.connect(COPY, read_only=True, config={
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS})

    schedule = []
    slock = threading.Lock()
    items = list(enumerate(parts))
    t0 = time.perf_counter()

    def one(it):
        idx, part = it
        if getattr(_tl, "c", None) is None:
            _tl.c = ro.cursor()
        cur = _tl.c
        w = _worker_idx()
        fired = {"v": False}
        def _kill():
            fired["v"] = True
            try:
                cur.interrupt()
            except Exception:
                pass
        timer = threading.Timer(TIMEOUT, _kill)
        ts = time.perf_counter()
        timer.start()
        try:
            cur.execute(_sample._wrap(idx, part)).df()
            status = "ok"
        except Exception:
            status = "timeout" if fired["v"] else "error"
            _tl.c = None   # interrupted cursor -> get a fresh one next time
        finally:
            timer.cancel()
        te = time.perf_counter()
        with slock:
            schedule.append((idx, w, ts - t0, te - t0, te - ts, status))

    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        list(ex.map(one, items))
    makespan = time.perf_counter() - t0
    ro.close()
    os.remove(COPY)

    schedule.sort(key=lambda r: r[2])
    with open(common.HERE / "results" / "setting2b_timeout_schedule.csv", "w", newline="") as fh:
        wcsv = csv.writer(fh)
        wcsv.writerow(["query_idx", "worker_idx", "t_start_s", "t_end_s", "duration_s", "status"])
        for idx, w, ts, te, d, st in schedule:
            wcsv.writerow([idx, w, f"{ts:.4f}", f"{te:.4f}", f"{d:.4f}", st])

    ok = [r for r in schedule if r[5] == "ok"]
    to = [r for r in schedule if r[5] == "timeout"]
    err = [r for r in schedule if r[5] == "error"]
    total_work = sum(r[4] for r in schedule)
    ideal = total_work / WORKERS
    print(f"\n[timeout] workers={WORKERS}  makespan(wall) = {makespan:.1f}s")
    print(f"          total work={total_work:.0f}s  ideal(work/{WORKERS})={ideal:.1f}s  "
          f"efficiency={ideal/makespan*100:.0f}%")
    print(f"          completed={len(ok)}  timed-out(discarded)={len(to)}  errored={len(err)}")
    print(f"          work spent on completed={sum(r[4] for r in ok):.0f}s  "
          f"on killed(<= {TIMEOUT}s each)={sum(r[4] for r in to):.0f}s")
    print(f"          killed query idxs: {sorted(r[0] for r in to)}")
    print(f"  -> results/setting2b_timeout_schedule.csv")


if __name__ == "__main__":
    main()
