"""Cross-sample standard deviation of a query's numeric result columns.

wrap_pool-only add-on. Immediately before the small-sample pass's "proceed?"
prompt (and ONLY for that small-sample pass), we run the same query on the
OTHER small samples the harness staged and report, per numeric result column,
the standard deviation of the result ACROSS samples — a quick read on how
sample-draw-sensitive the answer is.

The samples
-----------
* primary  — the sample this connection is already backed by (its result is
  REUSED, never re-run; re-opening it would clash with the agent's read-write
  handle on the same file).
* replicas — ``DUCKLOOP_SAMPLE_DB_REPLICAS`` (an ``os.pathsep``-joined list of
  absolute paths to the additional small samples). Opened READ-ONLY here.

So "5 small samples" = primary (reused) + up to 4 replicas.

Numeric columns
---------------
Detected from the result DataFrame: pandas-numeric dtypes (int*/uint*/float*
from DuckDB TINYINT..BIGINT/UTINYINT..UBIGINT/FLOAT/DOUBLE, and DECIMAL/HUGEINT
which this DuckDB maps to float64), PLUS object columns whose non-null cells are
all Python numbers / ``Decimal`` (covers versions that surface HUGEINT/DECIMAL
as objects). BOOLEAN, dates/timestamps, strings, and list/struct/map are
excluded. Values are coerced to float for the stddev math (sample stddev,
ddof=1).

Multi-row results
-----------------
Per-numeric-column, the per-sample results are aligned BY ROW POSITION and the
cross-sample stddev is taken per row; a single-row result yields one number,
a multi-row result is summarised as the min–max RANGE of those per-row stddevs.

con.loop top-1 (inlined)
------------------------
For ``con.loop`` there is NO replica pre-materialization. Once the top-1 query is
known (at the escalation prompt), its prefix is INLINED into the query
(``inline_prefix``: prepend the ``WITH``-clause) so each replica runs one
self-contained read-only query, in parallel, via ``run_query_on_replicas``. The
primary keeps its own regular-table materialization untouched.
"""
from __future__ import annotations

import decimal
import math
import numbers
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb
import numpy as _np
import pandas as _pd

_REPLICAS_ENV = "DUCKLOOP_SAMPLE_DB_REPLICAS"            # small-sample replicas
_LARGE_REPLICAS_ENV = "DUCKLOOP_SAMPLE_DB_LARGE_REPLICAS"  # larger-sample replicas (sf>=100)
_DDOF = 1  # sample standard deviation


def replica_paths(env=_REPLICAS_ENV):
    """Absolute paths of the staged replica samples for ``env`` (existing files
    only). ``env`` selects the small-sample replicas (default) or the larger-sample
    replicas (``_LARGE_REPLICAS_ENV``)."""
    raw = os.environ.get(env, "") or ""
    return [p for p in (s.strip() for s in raw.split(os.pathsep))
            if p and Path(p).is_file()]


def _scale_mem(memory_limit, share):
    """``memory_limit`` divided by ``share`` (CEILING), re-emitted as an integer-MB
    string (min 1MB). Ceiling so each replica gets at least the rounded-up share
    rather than being starved by flooring. Returns the input unchanged when it is
    None, ``share<=1``, or unparseable — so the caller leaves the setting alone."""
    if memory_limit is None or share <= 1:
        return memory_limit
    import re
    m = re.match(r"\s*([\d.]+)\s*([a-zA-Z]*)\s*$", str(memory_limit))
    if not m:
        return memory_limit
    unit = m.group(2).lower()
    mult = {"": 1, "b": 1, "kb": 1024, "kib": 1024, "mb": 1024 ** 2,
            "mib": 1024 ** 2, "gb": 1024 ** 3, "gib": 1024 ** 3,
            "tb": 1024 ** 4, "tib": 1024 ** 4}.get(unit)
    if mult is None:
        return memory_limit
    mb = math.ceil(float(m.group(1)) * mult / share / (1024 ** 2))
    return f"{max(1, mb)}MB"


def _apply_cfg(con, memory_limit, threads, share=1):
    """Configure a replica handle: forbid disk spill, silence the progress bar,
    and apply the primary's ``memory_limit`` / ``threads`` DIVIDED by ``share``
    (the number of replicas running concurrently), using CEILING division so each
    replica gets at least the rounded-up share rather than being starved by
    flooring. Unset (None) settings are left at DuckDB's default."""
    share = max(1, int(share))
    mem = _scale_mem(memory_limit, share)
    if mem is not None:
        try:
            con.execute(f"PRAGMA memory_limit='{mem}'")
        except Exception:
            pass
    if threads is not None:
        try:
            con.execute(f"PRAGMA threads={max(1, math.ceil(int(threads) / share))}")
        except Exception:
            pass
    try:
        con.execute("SET max_temp_directory_size='0B'")
    except Exception:
        pass
    try:
        con.execute("PRAGMA disable_progress_bar")
    except Exception:
        pass


def is_ordered(sql):
    """Heuristic: does the query impose a row order (a top-level ORDER BY)? Used
    only to tag a multi-row result's range as positional vs ordered."""
    try:
        return re_search_order(sql)
    except Exception:
        return False


def re_search_order(sql):
    import re
    return bool(re.search(r"\border\s+by\b", sql or "", re.I))


# ── numeric-column detection ─────────────────────────────────────────────────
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
        with _np.errstate(all="ignore"):
            cnt = _np.sum(_np.isfinite(mat), axis=0)
            sd = _np.nanstd(mat, axis=0, ddof=_DDOF)
        out[c] = _np.where(cnt >= 2, sd, _np.nan)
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


# ── con.execute: run the query on the replica small samples ──────────────────
class ReplicaExecRunner:
    """Runs ``query`` on each replica small sample (READ-ONLY, no prefix) in
    background threads started UP FRONT — so they OVERLAP the primary's
    small-sample execution (con.execute has no prefix, so the whole query is known
    at entry). The budget is split across the replicas (see ``_apply_cfg``) so they
    do not multiply it. ``results()`` blocks
    until every replica finishes and returns the successful result DataFrames (a
    replica that errors, spills, or yields no result set is dropped); ``close()``
    frees the pool on any early-return path (running threads self-close their own
    connections)."""

    def __init__(self, query, parameters, memory_limit, threads, env=_REPLICAS_ENV):
        self._query = query
        self._params = parameters
        self._ml = memory_limit
        self._threads = threads
        self._paths = replica_paths(env)
        self._share = max(1, len(self._paths))  # split the budget across replicas
        self._ex = None
        self._futs = []
        self._done = False
        self._results = []
        if self._paths:
            self._ex = ThreadPoolExecutor(max_workers=len(self._paths))
            self._futs = [self._ex.submit(self._run_one, p) for p in self._paths]

    def _run_one(self, path):
        con = None
        try:
            con = duckdb.connect(str(path), read_only=True)
            _apply_cfg(con, self._ml, self._threads, self._share)
            cur = (con.execute(self._query, self._params)
                   if self._params is not None else con.execute(self._query))
            if getattr(con, "description", None) is None:
                return None
            return cur.df()
        except Exception:
            return None
        finally:
            if con is not None:
                try:
                    con.close()
                except Exception:
                    pass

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
                if df is not None:
                    out.append(df)
            self._results = out
        if self._ex is not None:
            self._ex.shutdown(wait=False)
            self._ex = None
        return self._results

    def close(self):
        """Free the pool without waiting (safe on any early-return path)."""
        for f in self._futs:
            if not f.done():
                f.cancel()
        if self._ex is not None:
            self._ex.shutdown(wait=False)
            self._ex = None


# ── con.loop: inline the prefix into the top-1 query, run on the replicas ─────
def inline_prefix(prefix, part):
    """Build one self-contained query from a loop ``prefix`` + a single query
    ``part``: prepend the prefix's ``WITH``-clause so the part's CTE references
    resolve inline — no pre-materialized table needed on the replica. An empty
    prefix, or a bare existing-table-name prefix (the table already exists on the
    replica), returns ``part`` unchanged; a ``WITH`` prefix is prepended verbatim
    (a ``MATERIALIZED`` hint is preserved)."""
    import re
    text = (prefix or "").strip()
    if not text:
        return part
    if re.match(r"(?is)^\s*with\b", text):
        return text.rstrip().rstrip(";") + "\n" + part
    return part


def run_query_on_replicas(query, parameters, *, memory_limit, threads,
                          env=_REPLICAS_ENV):
    """Run ``query`` on each replica READ-ONLY, in parallel, and return the list of
    result DataFrames (a replica that errors, spills, or yields no result set is
    dropped). ``env`` picks the small-sample replicas (default) or the larger-sample
    replicas (``_LARGE_REPLICAS_ENV``). The primary's ``memory_limit`` / ``threads``
    are split across the concurrent replicas (ceiling; see ``_apply_cfg``) so they do
    not multiply the budget. Synchronous — for con.loop's inlined top-1 query and
    con.execute's larger-sample pass."""
    paths = replica_paths(env)
    if not paths:
        return []
    share = len(paths)

    def _one(path):
        con = None
        try:
            con = duckdb.connect(str(path), read_only=True)
            _apply_cfg(con, memory_limit, threads, share)
            cur = (con.execute(query, parameters) if parameters is not None
                   else con.execute(query))
            if getattr(con, "description", None) is None:
                return None
            return cur.df()
        except Exception:
            return None
        finally:
            if con is not None:
                try:
                    con.close()
                except Exception:
                    pass

    out = []
    with ThreadPoolExecutor(max_workers=len(paths)) as ex:
        for df in ex.map(_one, paths):
            if df is not None:
                out.append(df)
    return out
