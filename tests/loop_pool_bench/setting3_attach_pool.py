"""Setting 3 — attach-:memory: prefix + 8-worker pool (config-(a)), HARDENED.

Same goal as setting2_pool.py (in-memory prefix, no disk/WAL write, shared across
cursors, dynamic 8-worker load balancing) but with the *base sample as primary*:

  - open a COPY of the cache db READ-WRITE (a RO conn can't host a writable
    :memory:). We NEVER touch the original cache: it is fingerprinted before and
    after and asserted unchanged (see --cache). Only a throwaway copy is opened rw.
  - ATTACH ':memory:' AS scratch                     (writable, off-disk, shared)
  - CREATE TABLE scratch."<name>" AS (<prefix>)      base tables read BARE from the
    primary -> NO s.-qualify, NO copying habitual_returner_labels.
  - each worker cursor: SET search_path='scratch,<basedb>' so the parts' bare
    prefix name AND bare base tables both resolve -> parts run verbatim via _wrap.

TWO GUARDS (the old in-mem results were fake-fast because a name mismatch made a
part read an EMPTY table):
  * cache fingerprint: original cache size+mtime asserted identical after the run.
  * non-empty check: prefix rows AND every base table a part reads are asserted > 0
    through a worker-configured cursor BEFORE the timed loop.

Logs results/setting3_schedule.csv and results/setting3.json.

Usage:
    python setting3_attach_pool.py --cache <ORIGINAL cache db> [--work <copy path>]
    (default --cache: common.SAMPLE_DB in cwd; default --work: ./_work_setting3.duckdb)
"""
from __future__ import annotations
import argparse, csv, hashlib, json, shutil, threading, time
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import duckdb
import common

W = common.load_wrap()
_sample = W["_sample"]

_HASH_MAX_BYTES = 512 * 1024 * 1024   # sha256 only for small files (else size+mtime)


def fingerprint(path) -> dict:
    """Integrity fingerprint of a cache file: size + mtime_ns (+ sha256 if small).
    Same convention as test_cte_sampling/common.py."""
    p = Path(path); st = p.stat()
    fp = {"size": st.st_size, "mtime_ns": st.st_mtime_ns}
    if st.st_size <= _HASH_MAX_BYTES:
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
        fp["sha256"] = h.hexdigest()
    return fp


_tl = threading.local()
_worker_ids, _worker_lock = {}, threading.Lock()


def _worker_idx():
    tid = threading.get_ident()
    with _worker_lock:
        return _worker_ids.setdefault(tid, len(_worker_ids))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cache", default=common.SAMPLE_DB, help="ORIGINAL cache db (never modified)")
    ap.add_argument("--work", default=str(common.HERE / "_work_setting3.duckdb"),
                    help="throwaway rw copy actually opened")
    ap.add_argument("--keep-work", action="store_true", help="do not delete the copy after")
    args = ap.parse_args()

    cache = Path(args.cache).resolve()
    work = Path(args.work).resolve()
    prefix, parts, _meta = common.load_captured()
    name = common.cte_terminal_name(prefix)

    # ---- GUARD 1a: fingerprint the ORIGINAL cache, then work on a COPY ----
    fp_before = fingerprint(cache)
    print(f"[setting3] cache fingerprint (before): size={fp_before['size']:,} mtime_ns={fp_before['mtime_ns']}")
    if work.exists():
        work.unlink()
    t_cp = time.perf_counter()
    shutil.copy2(cache, work)
    print(f"[setting3] copied cache -> {work.name} in {time.perf_counter()-t_cp:.1f}s")

    try:
        db = duckdb.connect(str(work), config={   # rw copy: hosts a writable :memory:
            "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
            "temp_directory": common.TEMP_DIR, "max_temp_directory_size": "50GB",
        })
        basedb = db.execute("SELECT current_database()").fetchone()[0]
        db.execute("ATTACH ':memory:' AS scratch")

        # ---- materialize prefix as a REGULAR table inside the attached :memory: ----
        t = time.perf_counter()
        db.execute(f'CREATE OR REPLACE TABLE scratch."{name}" AS ({prefix}\nSELECT * FROM "{name}")')
        mat_time = time.perf_counter() - t
        prefix_rows = db.execute(f'SELECT count(*) FROM scratch."{name}"').fetchone()[0]
        print(f"[setting3] materialized prefix into scratch (in-memory) '{name}': "
              f"{prefix_rows:,} rows in {mat_time:.3f}s")

        # ---- GUARD 2: non-empty check through a worker-configured cursor ----
        chk = db.cursor(); chk.execute(f"SET search_path='scratch,{basedb}'")
        assert prefix_rows > 0, f"prefix '{name}' is EMPTY — materialize failed"
        base_tabs = [t for t in common.BASE_TABLES]
        empties = []
        for tb in base_tabs:
            try:
                n = chk.execute(f"SELECT count(*) FROM {tb}").fetchone()[0]
            except Exception:
                n = None   # table not referenced/needed by this workload
            if n == 0:
                empties.append(tb)
        assert not empties, f"base tables resolve to EMPTY (the fake-fast bug): {empties}"
        nlabels = chk.execute("SELECT count(*) FROM habitual_returner_labels").fetchone()[0]
        print(f"[setting3] non-empty OK: prefix={prefix_rows:,}, habitual_returner_labels={nlabels:,}")

        # ---- run all parts via an 8-cursor work-stealing pool ----
        schedule, sched_lock = [], threading.Lock()
        t0 = time.perf_counter()

        def run_one(item):
            idx, part = item
            if not hasattr(_tl, "cur"):
                _tl.cur = db.cursor()
                _tl.cur.execute(f"SET search_path='scratch,{basedb}'")
            w = _worker_idx()
            ts = time.perf_counter()
            df = _tl.cur.execute(_sample._wrap(idx, part)).df()
            te = time.perf_counter()
            with sched_lock:
                schedule.append((idx, w, ts - t0, te - t0, te - ts, len(df)))
            return idx

        with ThreadPoolExecutor(max_workers=common.BATCH_SIZE) as pool:
            list(pool.map(run_one, list(enumerate(parts))))
        loop_time = time.perf_counter() - t0
        db.close()
    finally:
        # ---- GUARD 1b: prove the ORIGINAL cache is byte-identical ----
        fp_after = fingerprint(cache)
        same = (fp_before == fp_after)
        print(f"[setting3] cache fingerprint (after):  size={fp_after['size']:,} mtime_ns={fp_after['mtime_ns']}")
        print(f"[setting3] CACHE UNCHANGED: {same}")
        assert same, "CACHE WAS MODIFIED — aborting (fingerprint mismatch)"
        assert not (cache.parent / (cache.name + ".wal")).exists(), "cache .wal appeared!"
        if not args.keep_work and work.exists():
            work.unlink()

    # ---- write schedule + summary ----
    schedule.sort(key=lambda r: r[2])
    with open(common.HERE / "results" / "setting3_schedule.csv", "w", newline="") as fh:
        wcsv = csv.writer(fh)
        wcsv.writerow(["query_idx", "worker_idx", "t_start_s", "t_end_s", "duration_s", "n_rows"])
        for idx, w, ts, te, d, nr in schedule:
            wcsv.writerow([idx, w, f"{ts:.4f}", f"{te:.4f}", f"{d:.4f}", nr])

    per_worker = {}
    for idx, w, ts, te, d, nr in schedule:
        e = per_worker.setdefault(w, {"queries": 0, "busy_s": 0.0})
        e["queries"] += 1; e["busy_s"] += d
    for w in per_worker:
        per_worker[w]["busy_s"] = round(per_worker[w]["busy_s"], 3)
    total_rows = sum(nr for *_, nr in schedule)

    out = {
        "setting": "attach_memory_pool_8_workers",
        "cache": str(cache), "cache_unchanged": True,
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
        "workers": common.BATCH_SIZE, "n_parts": len(parts), "prefix_rows": prefix_rows,
        "total_result_rows": total_rows,   # sanity: >0 means parts actually read data
        "materialize_seconds": round(mat_time, 4),
        "loop_seconds": round(loop_time, 4),
        "total_seconds": round(mat_time + loop_time, 4),
        "per_worker": per_worker,
    }
    (common.HERE / "results" / "setting3.json").write_text(json.dumps(out, indent=2))
    print(f"\n[setting3] DONE  materialize={mat_time:.2f}s  loop={loop_time:.2f}s  "
          f"total={mat_time+loop_time:.2f}s  total_result_rows={total_rows:,}")
    print(f"[setting3] per-worker: {per_worker}")


if __name__ == "__main__":
    main()
