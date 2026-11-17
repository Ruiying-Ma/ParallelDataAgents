"""Does running the pooled+timeout loop on a READ-WRITE connection cost more than
on a READ-ONLY one? Materialize the regular `name` once, then time the loop on the
rw conn and on a reopened ro conn — each after an untimed WARM pass, so both are
buffer-warm and the only difference is rw vs ro query execution.

8 workers, 2 s per-query timeout (= setting2b_timeout).
"""
from __future__ import annotations
import time, threading, shutil, os
from concurrent.futures import ThreadPoolExecutor
import duckdb
import common

W = common.load_wrap()
_sample = W["_sample"]
TIMEOUT = 2.0
WORKERS = 8


def pool_once(conn, parts):
    """One pooled pass with per-query timeout. Returns (wall_seconds, killed)."""
    tl = threading.local()
    killed = [0]
    klock = threading.Lock()
    def one(it):
        idx, part = it
        if getattr(tl, "c", None) is None:
            tl.c = conn.cursor()
        cur = tl.c
        fired = {"v": False}
        def kill():
            fired["v"] = True
            try:
                cur.interrupt()
            except Exception:
                pass
        tm = threading.Timer(TIMEOUT, kill)
        tm.start()
        try:
            cur.execute(_sample._wrap(idx, part)).df()
        except Exception:
            if fired["v"]:
                with klock:
                    killed[0] += 1
            tl.c = None
        finally:
            tm.cancel()
    t = time.perf_counter()
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        list(ex.map(one, list(enumerate(parts))))
    return time.perf_counter() - t, killed[0]


def main():
    prefix, parts, meta = common.load_captured()
    name = common.cte_terminal_name(prefix)
    COPY = "db_rw.duckdb"
    if os.path.exists(COPY):
        os.remove(COPY)
    shutil.copy2(common.SAMPLE_DB, COPY)
    os.chmod(COPY, 0o644)
    cfg = {"memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
           "temp_directory": common.TEMP_DIR, "max_temp_directory_size": "20GB"}

    # ---- materialize regular name on the rw conn ----
    rw = duckdb.connect(COPY, config=cfg)
    t = time.perf_counter()
    rw.execute(f'CREATE OR REPLACE TABLE "{name}" AS ({prefix.rstrip().rstrip(";")}\nSELECT * FROM "{name}")')
    mat = time.perf_counter() - t
    print(f"[rw-vs-ro] materialize regular '{name}': {mat:.2f}s  (timeout={TIMEOUT}s, workers={WORKERS})", flush=True)

    # ---- RW loop only (cold, single timed pass) ----
    rw_wall, rw_killed = pool_once(rw, parts)
    print(f"[rw-vs-ro] RW conn loop (cold): {rw_wall:.1f}s  killed={rw_killed}", flush=True)
    rw.close()
    os.remove(COPY)


if __name__ == "__main__":
    main()
