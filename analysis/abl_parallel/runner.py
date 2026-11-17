#!/usr/bin/env python3
"""One run of the parallel-vs-batch experiment: one con.loop call x one setup, on sf10 full data.

  loop     the prefix materialized as duckloop / pgloop do, then the N queries run INDIVIDUALLY on a pool
           of 8 workers (DuckDB: 8 cursors of one connection; PostgreSQL: 8 connections, each with
           pgloop's per-worker budget). No per-query timeout, no sampling.
  vanilla  the same prefix materialization, then the N queries in UNION ALL batches of 8 (duckloop's
           batched path: _chunker / _run_batches), one batch at a time on one connection.
  original the fused query exactly as the agent wrote it (fused-query benchmark; queries.json "original").
  sequential  the same prefix materialization, then the N queries one at a time on ONE connection (the loop
           path with a pool of 1: DuckDB one cursor; PostgreSQL one session with the full budget, as vanilla's).
  inline   NO materialization: the prefix (its CTEs, with any MATERIALIZED / NOT MATERIALIZED hint removed so
           the optimizer decides) is put in front of every query, which then run on the loop's 8-worker pool.

Both setups: memory 20 GB, 8 threads; queries wrapped as duckloop / pgloop do (SELECT idx AS _qidx, ...).
Reuses the trial's own duckloop / pgloop modules (materialization, wrapping, PG session budget).

Streams (line-buffered, flushed per row) into <out>/:
  events.csv   one row per query (loop) or per batch (vanilla): kind, idx(s), worker, t_start, t_end, secs,
               rows, ok, error -- plus phase rows (connect, autofix, materialize per CTE, cleanup)
  summary.json written at the end (the driver writes it if the run is killed / capped / crashes)
Usage: runner.py <queries.json> <loop|vanilla|sequential|original|inline> --pkg-dir <trial pkg parent> --out <dir>
         [--db <duckdb file>] [--pg-dbname warehouse]
"""
import argparse
import csv
import json
import math
import os
import re
import sys
import threading
import time
import types
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed

MEM_BYTES = 20 * 1024 ** 3
THREADS = 8
WORKERS = 8
BATCH = 8


def load_pkg(parent, name):
    """Import <parent>/<name>/ submodules WITHOUT running its __init__ (which would wrap duckdb / psycopg)."""
    pkg = types.ModuleType(name)
    pkg.__path__ = [os.path.join(parent, name)]
    sys.modules[name] = pkg
    return pkg


class Events:
    COLS = ["kind", "name", "idx", "n", "worker", "t_start", "t_end", "secs", "rows", "ok", "error"]

    def __init__(self, path, t0):
        self.f = open(path, "w", newline="", buffering=1)
        self.w = csv.writer(self.f)
        self.w.writerow(self.COLS)
        self.lock = threading.Lock()
        self.t0 = t0

    def row(self, kind, name="", idx="", n=1, worker="", t_start=0.0, t_end=0.0, rows="", ok=True, error=""):
        with self.lock:
            self.w.writerow([kind, name, idx, n, worker, f"{t_start - self.t0:.6f}", f"{t_end - self.t0:.6f}",
                             f"{t_end - t_start:.6f}", rows, int(ok), error[:300].replace("\n", " ")])
            self.f.flush()


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


# ── DuckDB ───────────────────────────────────────────────────────────────────
def run_duck(q, setup, db, ev, summary):
    import duckdb
    from duckloop import _materialize, _sample   # the trial's own code
    wrap = _sample._wrap
    sep = _sample._SEPARATOR
    t = time.perf_counter()
    conn = duckdb.connect(db, config={"memory_limit": f"{MEM_BYTES // 1024 ** 3}GB", "threads": THREADS})
    ev.row("phase", "connect", t_start=t, t_end=time.perf_counter())

    # duckloop's autofix (parser-only; before any timing of the queries)
    t = time.perf_counter()
    prefix, _tok, _ok = _materialize.autofix_sql(conn, q["prefix"], is_prefix=True)
    parts = list(q["parts"])
    fixed = 0
    for i, p in enumerate(parts):
        np_, tok, _ = _materialize.autofix_sql(conn, p)
        if np_ != p:
            parts[i], fixed = np_, fixed + 1
    ev.row("phase", "autofix", n=fixed, t_start=t, t_end=time.perf_counter())
    summary["autofixed_parts"] = fixed

    # prefix: EVERY CTE as a regular table (duckloop wrap_pool: materialize_prefix(temp=False)), timed per CTE
    t_mat = time.perf_counter()
    eff, made = prefix, []
    if setup == "inline":
        eff = inline_prefix(prefix) if prefix and prefix.strip() else ""
        summary["inlined_prefix"] = eff
    elif prefix and prefix.strip():
        ctes = _materialize.parse_ctes(conn, prefix)
        if ctes:
            for name, body, aliases in ctes:
                t = time.perf_counter()
                _materialize._materialize_one_cte(conn, name, body, aliases, "")
                rows = conn.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0]
                ev.row("materialize", name, rows=rows, t_start=t, t_end=time.perf_counter())
                log(f"materialized {name}: {rows} rows in {time.perf_counter() - t:.2f}s")
                made.append(name)
            eff = ""
        else:
            eff, _tbl = _materialize.materialize_prefix(conn, prefix, temp=False)
    summary["materialize_s"] = time.perf_counter() - t_mat
    summary["prefix_tables"] = made

    t_q = time.perf_counter()
    if setup == "original":   # the fused query exactly as the agent wrote it, on one connection
        s = time.perf_counter()
        try:
            df = conn.execute(original_sql(q)).df()
            keep(df)
            ev.row("query", idx="original", t_start=s, t_end=time.perf_counter(), rows=len(df))
        except Exception as e:
            ev.row("query", idx="original", t_start=s, t_end=time.perf_counter(), ok=False,
                   error=f"{type(e).__name__}: {e}")
    elif setup in ("loop", "sequential", "inline"):
        tl = threading.local()

        def one(item):
            idx, part = item
            if getattr(tl, "cur", None) is None:
                tl.cur = conn.cursor()
            s = time.perf_counter()
            try:
                df = tl.cur.execute(eff + wrap(idx, part)).df()
                keep(df)
                ev.row("query", idx=idx, worker=threading.get_ident() % 100000, t_start=s, t_end=time.perf_counter(),
                       rows=len(df))
            except Exception as e:
                ev.row("query", idx=idx, worker=threading.get_ident() % 100000, t_start=s, t_end=time.perf_counter(),
                       ok=False, error=f"{type(e).__name__}: {e}")
        run_pool(one, list(enumerate(parts)), summary, workers=1 if setup == "sequential" else WORKERS)
    else:
        for b in range(0, len(parts), BATCH):
            chunk = list(enumerate(parts))[b:b + BATCH]
            sql = eff + sep.join(wrap(i, p) for i, p in chunk)
            s = time.perf_counter()
            try:
                df = conn.execute(sql).df()
                keep(df)
                ev.row("batch", idx=" ".join(str(i) for i, _ in chunk), n=len(chunk), t_start=s,
                       t_end=time.perf_counter(), rows=len(df))
            except Exception as e:
                ev.row("batch", idx=" ".join(str(i) for i, _ in chunk), n=len(chunk), t_start=s,
                       t_end=time.perf_counter(), ok=False, error=f"{type(e).__name__}: {e}")
            progress(b + len(chunk), len(parts), t_q)
    summary["queries_s"] = time.perf_counter() - t_q
    t = time.perf_counter()
    for name in reversed(made):
        conn.execute(f'DROP TABLE IF EXISTS "{name}"')
    conn.close()
    ev.row("phase", "cleanup", t_start=t, t_end=time.perf_counter())


# ── PostgreSQL ───────────────────────────────────────────────────────────────
def run_pg(q, setup, dbname, ev, summary):
    from pgloop import _conn, _scratch, _sql   # the trial's own code
    schema = f"abl_scratch_{uuid.uuid4().hex[:10]}"
    t = time.perf_counter()
    control = _conn.connect_tier(dbname, MEM_BYTES, THREADS)
    control.execute(f'CREATE SCHEMA "{schema}"')
    ev.row("phase", "connect", t_start=t, t_end=time.perf_counter())
    summary["schema"] = schema
    parts = list(q["parts"])
    try:
        # prefix: every CTE as an UNLOGGED table in the scratch schema, no sub-sampling (n_rows=None),
        # timed per CTE (pgloop _scratch.materialize, unrolled)
        t_mat = time.perf_counter()
        eff, made = q["prefix"], []
        text = q["prefix"].strip()
        if setup == "inline":
            eff = inline_prefix(q["prefix"]) if text else ""
            summary["inlined_prefix"] = eff
        elif text:
            ctes = _sql.parse_ctes(q["prefix"])
            if ctes:
                control.execute(f'SET search_path TO "{schema}", public')
                for name, body, aliases, self_ref in ctes:
                    target = f"{_sql.qident(schema)}.{_sql.qident(name)}"
                    if self_ref:
                        query, col_aliases = _sql.cte_select(name, body, aliases, True), []
                    else:
                        query, col_aliases = body, aliases
                    t = time.perf_counter()
                    _scratch._build(control, target, query, col_aliases)
                    rows = control.execute(f"SELECT count(*) FROM {target}").fetchone()[0]
                    ev.row("materialize", name, rows=rows, t_start=t, t_end=time.perf_counter())
                    log(f"materialized {name}: {rows} rows in {time.perf_counter() - t:.2f}s")
                    made.append(name)
                eff = ""
            else:
                _scratch._check_table_prefix(control, text)
                eff = ""
        summary["materialize_s"] = time.perf_counter() - t_mat
        summary["prefix_tables"] = made
        search_path = [schema, "public"]

        t_q = time.perf_counter()
        if setup == "original":   # the fused query as written, one session with the full budget
            c = _conn.connect_tier(dbname, MEM_BYTES, THREADS, search_path=search_path, timeout_s=0)
            s = time.perf_counter()
            try:
                with c.cursor() as cur:
                    cur.execute(original_sql(q))
                    df = _conn.fetch_df(cur, typed_numeric=True)
                keep(df)
                ev.row("query", idx="original", t_start=s, t_end=time.perf_counter(), rows=0 if df is None else len(df))
            except Exception as e:
                ev.row("query", idx="original", t_start=s, t_end=time.perf_counter(), ok=False,
                       error=f"{type(e).__name__}: {e}")
            c.close()
        elif setup in ("loop", "sequential", "inline"):
            w = 1 if setup == "sequential" else max(1, min(WORKERS, len(parts)))
            mem_w, thr_w = math.ceil(MEM_BYTES / w), math.ceil(THREADS / w)   # pgloop: (ceil(m/w), ceil(t/w))
            summary["worker_budget"] = {"workers": w, "work_mem_bytes": mem_w, "threads": thr_w}
            tl = threading.local()
            opened, lock = [], threading.Lock()

            def one(item):
                idx, part = item
                if getattr(tl, "c", None) is None:
                    tl.c = _conn.connect_tier(dbname, mem_w, thr_w, search_path=search_path, timeout_s=0)
                    with lock:
                        opened.append(tl.c)
                s = time.perf_counter()
                try:
                    with tl.c.cursor() as cur:
                        cur.execute(eff + _sql.wrap(idx, part))
                        df = _conn.fetch_df(cur, typed_numeric=True)
                    keep(df)
                    ev.row("query", idx=idx, worker=threading.get_ident() % 100000, t_start=s,
                           t_end=time.perf_counter(), rows=0 if df is None else len(df))
                except Exception as e:
                    ev.row("query", idx=idx, worker=threading.get_ident() % 100000, t_start=s,
                           t_end=time.perf_counter(), ok=False, error=f"{type(e).__name__}: {e}")
            try:
                run_pool(one, list(enumerate(parts)), summary, workers=w)
            finally:
                for c in opened:
                    try:
                        c.close()
                    except Exception:
                        pass
        else:
            c = _conn.connect_tier(dbname, MEM_BYTES, THREADS, search_path=search_path, timeout_s=0)
            summary["session_budget"] = {"work_mem_bytes": MEM_BYTES, "threads": THREADS}
            for b in range(0, len(parts), BATCH):
                chunk = list(enumerate(parts))[b:b + BATCH]
                sql = eff + "\nUNION ALL\n".join(_sql.wrap(i, p) for i, p in chunk)
                s = time.perf_counter()
                try:
                    with c.cursor() as cur:
                        cur.execute(sql)
                        df = _conn.fetch_df(cur, typed_numeric=True)
                    keep(df)
                    ev.row("batch", idx=" ".join(str(i) for i, _ in chunk), n=len(chunk), t_start=s,
                           t_end=time.perf_counter(), rows=0 if df is None else len(df))
                except Exception as e:
                    ev.row("batch", idx=" ".join(str(i) for i, _ in chunk), n=len(chunk), t_start=s,
                           t_end=time.perf_counter(), ok=False, error=f"{type(e).__name__}: {e}")
                progress(b + len(chunk), len(parts), t_q)
            c.close()
        summary["queries_s"] = time.perf_counter() - t_q
    finally:
        t = time.perf_counter()
        try:
            control.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            control.close()
        except Exception as e:
            log(f"cleanup failed: {e}")
        ev.row("phase", "cleanup", t_start=t, t_end=time.perf_counter())


# ── shared ───────────────────────────────────────────────────────────────────
_last = [0.0]
RESULTS, _rlock = [], threading.Lock()


def keep(df):
    """Collect result rows (written to results.csv at the end, to cross-check the setups' outputs)."""
    if df is not None:
        with _rlock:
            RESULTS.append(df)


def inline_prefix(prefix):
    """The prefix as plain CTEs: 'AS [NOT] MATERIALIZED (' -> 'AS (' (inline setup)."""
    return re.sub(r"(?i)\bAS\s+(NOT\s+)?MATERIALIZED\s*\(", "AS (", prefix).rstrip() + "\n"


def original_sql(q):
    sql = "\n".join(l for l in q["original"].splitlines() if not l.lstrip().startswith("--")).strip()
    return sql.rstrip().rstrip(";")


def progress(done, total, t0, every=10.0):
    now = time.perf_counter()
    if now - _last[0] >= every or done == total:
        _last[0] = now
        log(f"{done}/{total} queries, {now - t0:.1f}s")


def run_pool(one, items, summary, workers=WORKERS):
    w = max(1, min(workers, len(items)))
    summary["pool_workers"] = w
    t0 = time.perf_counter()
    done = 0
    with ThreadPoolExecutor(max_workers=w) as pool:
        for f in as_completed([pool.submit(one, it) for it in items]):
            f.result()
            done += 1
            progress(done, len(items), t0)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("queries")
    ap.add_argument("setup", choices=("loop", "vanilla", "sequential", "original", "inline"))
    ap.add_argument("--pkg-dir", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--db")
    ap.add_argument("--pg-dbname", default="warehouse")
    a = ap.parse_args()
    q = json.load(open(a.queries))
    os.makedirs(a.out, exist_ok=True)
    load_pkg(a.pkg_dir, q["pkg"])
    t0 = time.perf_counter()
    summary = {"name": q["name"], "engine": q["engine"], "setup": a.setup, "n_queries": len(q["parts"]),
               "memory_bytes": MEM_BYTES, "threads": THREADS, "batch": BATCH, "workers": WORKERS,
               "wall_clock_start": time.time(), "status": "running"}
    json.dump(summary, open(os.path.join(a.out, "summary.json"), "w"), indent=1)
    ev = Events(os.path.join(a.out, "events.csv"), t0)
    log(f"{q['name']} {a.setup}: {len(q['parts'])} queries, prefix={'yes' if q['prefix'].strip() else 'no'}")
    try:
        if q["engine"] == "DuckDB":
            run_duck(q, a.setup, a.db, ev, summary)
        else:
            run_pg(q, a.setup, a.pg_dbname, ev, summary)
        summary["status"] = "ok"
    except Exception as e:
        summary["status"] = "error"
        summary["error"] = f"{type(e).__name__}: {e}"[:500]
        log(f"ERROR {summary['error']}")
        raise
    finally:
        summary["total_s"] = time.perf_counter() - t0
        if RESULTS and q.get("save_results"):
            try:
                import pandas as pd
                pd.concat(RESULTS, ignore_index=True).to_csv(os.path.join(a.out, "results.csv.gz"), index=False)
            except Exception as e:
                log(f"could not save results: {e}")
        json.dump(summary, open(os.path.join(a.out, "summary.json"), "w"), indent=1)
        log(f"done: {summary['status']} in {summary['total_s']:.1f}s")


if __name__ == "__main__":
    main()
