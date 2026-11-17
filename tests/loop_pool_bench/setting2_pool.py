"""Setting 2 — 8-worker pool for load balancing across non-uniform per-query times.

- one :memory: instance; memory_limit/threads = common.* (SAME totals as setting 1,
  shared by DuckDB's scheduler across the concurrent cursors)
- ATTACH the small sample READ-ONLY as `s`; copy `habitual_returner_labels` into
  memory; materialize the prefix as a REGULAR table in :memory: (base-table reads
  qualified with `s.`). In-memory regular table => TEMP-like latency + shared across
  cursors (no 8x copies, no disk/WAL).
- run every captured part via a ThreadPoolExecutor(BATCH_SIZE); each worker thread
  owns one db.cursor(). The executor hands each idle worker the next query
  (dynamic work-stealing). DuckDB releases the GIL during execute -> real parallelism.

Logs the full schedule (results/setting2_schedule.csv):
    query_idx, worker_idx, t_start_s, t_end_s, duration_s
and results/setting2.json (materialize time, loop time, total).
"""
from __future__ import annotations
import csv, json, threading, time
from concurrent.futures import ThreadPoolExecutor
import duckdb
import common

W = common.load_wrap()
_sample = W["_sample"]

_tl = threading.local()
_worker_ids = {}
_worker_lock = threading.Lock()


def _worker_idx():
    """Stable small integer id per worker thread (0..BATCH_SIZE-1)."""
    tid = threading.get_ident()
    with _worker_lock:
        if tid not in _worker_ids:
            _worker_ids[tid] = len(_worker_ids)
        return _worker_ids[tid]


def main():
    prefix, parts, meta = common.load_captured()

    db = duckdb.connect(":memory:", config={
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
        "temp_directory": common.TEMP_DIR, "max_temp_directory_size": "20GB",
    })
    db.execute(f"ATTACH '{common.SAMPLE_DB}' AS s (READ_ONLY)")

    # ---- materialize prefix as a REGULAR in-memory table ----
    t = time.perf_counter()
    # labels copied into memory so the parts' bare `habitual_returner_labels` resolves.
    # Targets qualified `memory.` so they unambiguously land in the writable
    # in-memory catalog (never the read-only attached `s`).
    db.execute("CREATE TABLE memory.habitual_returner_labels AS "
               "SELECT * FROM s.habitual_returner_labels")
    name = common.cte_terminal_name(prefix)          # 'name' terminal CTE of the #70 prefix
    qprefix = common.qualify_base_tables(prefix)     # base-table reads -> s.<table>
    db.execute(f'CREATE TABLE memory."{name}" AS ({qprefix}\nSELECT * FROM "{name}")')
    mat_time = time.perf_counter() - t
    prefix_rows = db.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0]
    print(f"[setting2] materialized prefix REGULAR (in-memory) table '{name}': "
          f"{prefix_rows:,} rows in {mat_time:.3f}s")

    # ---- run all parts via an 8-cursor work-stealing pool ----
    schedule = []   # (query_idx, worker_idx, t_start, t_end, duration)
    sched_lock = threading.Lock()
    t0 = time.perf_counter()

    def run_one(item):
        idx, part = item
        if not hasattr(_tl, "cur"):
            _tl.cur = db.cursor()                    # one cursor per worker thread
        w = _worker_idx()
        ts = time.perf_counter()
        _tl.cur.execute(_sample._wrap(idx, part)).df()
        te = time.perf_counter()
        with sched_lock:
            schedule.append((idx, w, ts - t0, te - t0, te - ts))
        return idx

    with ThreadPoolExecutor(max_workers=common.BATCH_SIZE) as pool:
        list(pool.map(run_one, list(enumerate(parts))))
    loop_time = time.perf_counter() - t0

    # ---- write schedule + summary ----
    schedule.sort(key=lambda r: r[2])   # by start time
    with open(common.HERE / "results" / "setting2_schedule.csv", "w", newline="") as fh:
        wcsv = csv.writer(fh)
        wcsv.writerow(["query_idx", "worker_idx", "t_start_s", "t_end_s", "duration_s"])
        for idx, w, ts, te, d in schedule:
            wcsv.writerow([idx, w, f"{ts:.4f}", f"{te:.4f}", f"{d:.4f}"])

    # per-worker totals (busy time / #queries) for quick balance analysis
    per_worker = {}
    for idx, w, ts, te, d in schedule:
        e = per_worker.setdefault(w, {"queries": 0, "busy_s": 0.0})
        e["queries"] += 1; e["busy_s"] += d
    for w in per_worker:
        per_worker[w]["busy_s"] = round(per_worker[w]["busy_s"], 3)

    out = {
        "setting": "pool_8_workers",
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
        "workers": common.BATCH_SIZE, "n_parts": len(parts), "prefix_rows": prefix_rows,
        "materialize_seconds": round(mat_time, 4),
        "loop_seconds": round(loop_time, 4),
        "total_seconds": round(mat_time + loop_time, 4),
        "per_worker": per_worker,
    }
    (common.HERE / "results" / "setting2.json").write_text(json.dumps(out, indent=2))
    print(f"\n[setting2] DONE  materialize={mat_time:.2f}s  loop={loop_time:.2f}s  "
          f"total={mat_time+loop_time:.2f}s")
    print(f"[setting2] per-worker: {per_worker}")
    print("[setting2] schedule -> results/setting2_schedule.csv ; summary -> results/setting2.json")


if __name__ == "__main__":
    main()
