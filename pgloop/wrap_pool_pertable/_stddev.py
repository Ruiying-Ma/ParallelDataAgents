"""Cross-sample standard deviation of a query's numeric result columns (pgloop).

Same reporting as duckloop's wrap_pool_pertable ``_stddev`` (the numeric
detection / per-row stddev / sentence are copied verbatim); the replica runners
connect to the replica DATABASES (``_conn.tiers()``: ``small[1:]`` /
``large[1:]``) instead of opening sample files.

Budget: when ``share`` samples run concurrently each gets
``(ceil(m / share), ceil(t / share))`` -- con.execute passes
``share = #samples incl. the primary``; the con.loop top-1 stddev runs on the
replicas only (``share = #replicas``).

* ``ReplicaExecRunner`` -- con.execute: the query on every replica in background
  threads started up front (overlapping the primary). ``close()`` also cancels a
  replica query still running on the server; ``results_by_db()`` keeps the
  replicas that finished before a close (a speculative stop), so a resumed
  stage re-runs only the others.
* ``run_top1_subsampled_on_replicas`` -- con.loop: the top-1 query on each
  replica over ITS OWN same-size sub-sample of the prefix (prefix inlined, the
  terminal CTE ``AS MATERIALIZED (.. ORDER BY random() LIMIT n)``).
"""
from __future__ import annotations

import math
import numbers
import decimal
import threading
from concurrent.futures import ThreadPoolExecutor

import numpy as _np
import pandas as _pd

from . import _conn, _speculate, _sql

is_ordered = _sql.is_ordered


_DDOF = 1  # sample standard deviation


def numeric_columns(df):
    """Result columns that carry a numeric measure (see module docstring)."""
    cols = []
    for c in df.columns:
        s = df[c]
        try:
            if _pd.api.types.is_bool_dtype(s):
                continue
            if _pd.api.types.is_numeric_dtype(s):
                cols.append(c)
                continue
        except Exception:
            pass
        if s.dtype == object:
            nn = s.dropna()
            if len(nn) and all(
                isinstance(v, (numbers.Number, decimal.Decimal))
                and not isinstance(v, bool)
                for v in nn
            ):
                cols.append(c)
    return cols


def _col_floats(df, col, n):
    """First ``n`` values of ``col`` coerced to float64 (bad/None -> NaN)."""
    return _pd.to_numeric(df[col].iloc[:n], errors="coerce").to_numpy(dtype="float64")


def _per_row_stddev(dfs, cols):
    """{col: ndarray of per-row-position stddev across samples}, aligned to the
    common ``R = min(len(df))``. A row-position with <2 finite values -> NaN."""
    r = min(len(df) for df in dfs)
    if r <= 0:
        return {}, 0
    out = {}
    for c in cols:
        try:
            mat = _np.vstack([_col_floats(df, c, r) for df in dfs])  # (n_samples, R)
        except Exception:
            continue
        # Only positions with >= 2 finite values get a std; asking nanstd for one
        # with fewer emits "Degrees of freedom <= 0" (a Python warning that
        # errstate does not silence) for a value that is discarded anyway.
        cnt = _np.sum(_np.isfinite(mat), axis=0)
        sd = _np.full(mat.shape[1], _np.nan)
        ok = cnt >= 2
        if ok.any():
            with _np.errstate(all="ignore"):
                sd[ok] = _np.nanstd(mat[:, ok], axis=0, ddof=_DDOF)
        out[c] = sd
    return out, r


def _fmt(x):
    return f"{x:.4g}"


def format_line(label, dfs, *, ordered=True, sample_word="small"):
    """The stddev sentence from per-sample result frames (primary first; all
    share the schema). ``sample_word`` names the tier ("small" or "larger").
    ``None`` if there is nothing to report (<2 samples, no numeric column, or no
    aligned rows)."""
    if not dfs or len(dfs) < 2:
        return None
    cols = numeric_columns(dfs[0])
    if not cols:
        return None
    sd_map, r = _per_row_stddev(dfs, cols)
    if r <= 0 or not sd_map:
        return None
    parts = []
    for c in cols:
        sd = sd_map.get(c)
        if sd is None:
            continue
        finite = sd[_np.isfinite(sd)]
        if finite.size == 0:
            continue
        lo, hi = float(finite.min()), float(finite.max())
        if finite.size == 1 or math.isclose(lo, hi, rel_tol=1e-9, abs_tol=0.0):
            parts.append(f"{c} = {_fmt(lo)}")
        else:
            parts.append(f"{c} = {_fmt(lo)}–{_fmt(hi)}")
    if not parts:
        return None
    tag = ""
    if r > 1:
        tag = (f" (per-row min–max over {r} rows"
               + ("" if ordered else ", unordered/positional") + ")")
    return (f"For {label}, the standard deviation across {len(dfs)} {sample_word} "
            f"samples is: " + ", ".join(parts) + tag + ".")


# ── con.execute: run the query on the replica samples ────────────────────────
_CANCELLED = object()   # a replica query ended by close(), not by its own error


class ReplicaExecRunner:
    """Runs ``query`` on each replica database in background threads started UP
    FRONT, so they overlap the primary's run; each at ``ceil(budget / share)``.
    ``results()`` blocks until every replica finishes and returns the successful
    result DataFrames (an erroring / result-less replica is dropped);
    ``close()`` frees the pool on an early-return path and cancels replica
    queries still running on the server."""

    def __init__(self, query, parameters, mem_bytes, threads, dbnames, share=None):
        self._query = query
        self._params = _conn.params_or_none(parameters)
        self._dbs = list(dbnames or [])
        self._share = max(1, int(share)) if share else max(1, len(self._dbs))
        self._res = _conn.share(mem_bytes, threads, self._share)
        self._ex = None
        self._futs = []
        self._done = False
        self._results = []
        self._live = set()
        self._lock = threading.Lock()
        self._closing = False
        if self._dbs:
            self._ex = ThreadPoolExecutor(max_workers=len(self._dbs))
            self._futs = [self._ex.submit(self._run_one, d) for d in self._dbs]

    def _run_one(self, dbname):
        con = None
        try:
            con = _conn.connect_tier(dbname, *self._res)
            with self._lock:
                self._live.add(con)
            with con.cursor() as cur:
                cur.execute(self._query, self._params)
                return _conn.fetch_df(cur)
        except Exception:
            return _CANCELLED if self._closing else None
        finally:
            if con is not None:
                with self._lock:
                    self._live.discard(con)
                _conn.close_quietly(con)

    def results_by_db(self):
        """``{dbname: df_or_None}`` for the replicas that FINISHED (``None`` = it
        failed or had no result set); a replica cancelled by ``close()`` (or never
        started) is left out. Waits for the running ones (after a ``close()`` they
        end promptly)."""
        out = {}
        for d, f in zip(self._dbs, self._futs):
            if f.cancelled():
                continue
            try:
                df = f.result()
            except Exception:
                df = None
            if df is _CANCELLED:
                continue
            out[d] = df
        if self._ex is not None:
            self._ex.shutdown(wait=False)
            self._ex = None
        return out

    def results(self):
        """Block until every replica query finishes; return the successful result
        DataFrames. Idempotent; shuts the pool down."""
        if not self._done:
            self._done = True
            out = []
            for f in self._futs:
                try:
                    df = f.result()
                except Exception:
                    df = None
                if df is not None and df is not _CANCELLED:
                    out.append(df)
            self._results = out
        if self._ex is not None:
            self._ex.shutdown(wait=False)
            self._ex = None
        return self._results

    def close(self):
        """Free the pool without waiting; cancel replica queries still running."""
        self._closing = True
        for f in self._futs:
            if not f.done():
                f.cancel()
        with self._lock:
            live = list(self._live)
        for con in live:
            try:
                con.cancel_safe()
            except Exception:
                pass
        if self._ex is not None:
            self._ex.shutdown(wait=False)
            self._ex = None


# ── con.loop: the top-1 query on the replicas over their own sub-sample ───────
def run_top1_subsampled_on_replicas(prefix, part, n_rows, parameters, *,
                                    mem_bytes, threads, dbnames, share=None,
                                    ctl=None):
    """On each replica database, INLINE the prefix with its terminal CTE
    sub-sampled to ``n_rows`` (one consistent ``MATERIALIZED`` draw) and run the
    top-1 ``part`` over it -- one self-contained query per replica, in parallel,
    nothing written. Returns the successful result DataFrames. Budget split
    across ``share`` samples (default: the replicas). A speculative stop
    (``ctl``) cancels the replica queries and raises ``_speculate.Stopped``."""
    dbs = list(dbnames or [])
    if not dbs:
        return []
    sh = max(1, int(share)) if share else len(dbs)
    res = _conn.share(mem_bytes, threads, sh)
    q = _sql.inline_prefix_subsample(prefix, part, n_rows)
    params = _conn.params_or_none(parameters)
    live, lock = set(), threading.Lock()

    def _one(dbname):
        con = None
        try:
            if _speculate.stopped(ctl):
                return None
            con = _conn.connect_tier(dbname, *res)
            with lock:
                live.add(con)
            if _speculate.stopped(ctl):
                return None
            with con.cursor() as cur:
                cur.execute(q, params)
                return _conn.fetch_df(cur)
        except Exception:
            return None
        finally:
            if con is not None:
                with lock:
                    live.discard(con)
            _conn.close_quietly(con)

    def _cancel():
        with lock:
            cons = list(live)
        for c in cons:
            try:
                c.cancel_safe()
            except Exception:
                pass

    out = []
    with _speculate.interruptible(ctl, _cancel), \
            ThreadPoolExecutor(max_workers=len(dbs)) as ex:
        for df in ex.map(_one, dbs):
            if df is not None:
                out.append(df)
    _speculate.check(ctl)
    return out
