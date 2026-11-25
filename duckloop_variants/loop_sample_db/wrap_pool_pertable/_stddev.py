"""Cross-sample standard deviation of a query's numeric result columns.

wrap_pool_pertable variant of wrap_pool's ``_stddev``. Same reporting, plus:

* ``ReplicaExecRunner``/``run_query_on_replicas`` accept an explicit ``share`` so
  con.execute can divide the budget by the number of samples INCLUDING the
  primary (5), giving every sample an equal ceil(budget/5) — the variant runs
  S1..S5 (and L1..L5) at equal resources rather than a full-budget primary.
* ``run_top1_subsampled_on_replicas`` — for con.loop: each replica materializes
  the prefix and reservoir-sub-samples the terminal CTE to the SAME row count the
  primary looped over (10k small / 100k large), so the cross-sample stddev is
  apples-to-apples with the primary's sub-sampled loop result.

The samples
-----------
* primary  — the sample this connection is already backed by (its result is
  REUSED, never re-run; re-opening it would clash with the agent's read-write
  handle on the same file).
* replicas — ``DUCKLOOP_SAMPLE_DB_REPLICAS`` (an ``os.pathsep``-joined list of
  absolute paths to the additional small samples). Opened READ-ONLY here.

Numeric columns
---------------
Detected from the result DataFrame: pandas-numeric dtypes (int*/uint*/float*
from DuckDB TINYINT..BIGINT/UTINYINT..UBIGINT/FLOAT/DOUBLE, and DECIMAL/HUGEINT
which this DuckDB maps to float64), PLUS object columns whose non-null cells are
all Python numbers / ``Decimal``. BOOLEAN, dates/timestamps, strings, and
list/struct/map are excluded. Values are coerced to float (sample stddev, ddof=1).

Multi-row results
-----------------
Per-numeric-column, the per-sample results are aligned BY ROW POSITION and the
cross-sample stddev is taken per row; a single-row result yields one number,
a multi-row result is summarised as the min–max RANGE of those per-row stddevs.
"""
from __future__ import annotations

import decimal
import math
import numbers
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb
import numpy as _np
import pandas as _pd

from . import _materialize  # prefix materialization on replicas (con.loop stddev)
from . import _speculate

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
    (the number of samples running concurrently), using CEILING division so each
    sample gets at least the rounded-up share rather than being starved by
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
    share the schema). ``sample_word`` names the tier ("small" or "larger"; "" for
    the one-sample v1 mode).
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
    word = f"{sample_word} " if sample_word else ""   # "" -> "across 5 samples"
    return (f"For {label}, the standard deviation across {len(dfs)} {word}"
            f"samples is: " + ", ".join(parts) + tag + ".")


# ── con.execute: run the query on the replica small samples ──────────────────
_CANCELLED = object()   # a replica query ended by close(), not by its own error


class ReplicaExecRunner:
    """Runs ``query`` on each replica small sample (READ-ONLY, no prefix) in
    background threads started UP FRONT — so they OVERLAP the primary's
    small-sample execution (con.execute has no prefix, so the whole query is known
    at entry). The budget is split across ``share`` samples (see ``_apply_cfg``);
    ``share`` defaults to the number of replicas, but the wrap_pool_pertable
    variant passes ``share = #replicas + 1`` so the primary and every replica get
    an EQUAL ceil(budget/5). ``results()`` blocks until every replica finishes and
    returns the successful result DataFrames (a replica that errors, spills, or
    yields no result set is dropped); ``close()`` frees the pool on any
    early-return path (running threads self-close their own connections) and
    interrupts replica queries still running; ``results_by_path()`` keeps the
    replicas that finished before a close (a speculative stop), so a resumed
    stage re-runs only the others (``paths=`` the ones still missing)."""

    def __init__(self, query, parameters, memory_limit, threads, env=_REPLICAS_ENV,
                 share=None, paths=None):
        self._query = query
        self._params = parameters
        self._ml = memory_limit
        self._threads = threads
        self._paths = replica_paths(env) if paths is None else list(paths)
        self._live = set()
        self._lock = threading.Lock()
        self._closing = False
        # split the budget across `share` samples (default: the replicas only);
        # the variant passes #replicas+1 so primary+replicas each get budget/5.
        self._share = max(1, int(share)) if share else max(1, len(self._paths))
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
            if self._closing:
                return _CANCELLED
            con = duckdb.connect(str(path), read_only=True)
            with self._lock:
                self._live.add(con)
            if self._closing:
                return _CANCELLED
            _apply_cfg(con, self._ml, self._threads, self._share)
            cur = (con.execute(self._query, self._params)
                   if self._params is not None else con.execute(self._query))
            if getattr(con, "description", None) is None:
                return None
            return cur.df()
        except Exception:
            return _CANCELLED if self._closing else None
        finally:
            if con is not None:
                with self._lock:
                    self._live.discard(con)
                try:
                    con.close()
                except Exception:
                    pass

    def results_by_path(self):
        """``{path: df_or_None}`` for the replicas that FINISHED (``None`` = it
        failed or had no result set); one cancelled by ``close()`` (or never
        started) is left out. Waits for the running ones (after a ``close()``
        they end promptly)."""
        out = {}
        for p, f in zip(self._paths, self._futs):
            if f.cancelled():
                continue
            try:
                df = f.result()
            except Exception:
                df = None
            if df is _CANCELLED:
                continue
            out[p] = df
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
        """Free the pool without waiting (safe on any early-return path); interrupt
        replica queries still running."""
        self._closing = True
        for f in self._futs:
            if not f.done():
                f.cancel()
        with self._lock:
            live = list(self._live)
        for con in live:
            try:
                con.interrupt()
            except Exception:
                pass
        if self._ex is not None:
            self._ex.shutdown(wait=False)
            self._ex = None


# ── con.loop: inline the prefix into the top-1 query, run on the replicas ─────
_WITH_HEAD_RE = r"(?is)^\s*with\s+recursive\b\s*|^\s*with\b\s*"


def _splice_ctes(decls, part):
    """Combine leading CTE declarations ``decls`` (a list of ``name AS (...)``
    strings) with ``part`` into ONE statement under a single ``WITH RECURSIVE``.
    If ``part`` already starts with its OWN ``WITH [RECURSIVE]`` clause, its CTEs
    are spliced in AFTER ``decls`` (with a comma) — chaining two ``WITH`` clauses
    is a syntax error, which is why an agent loop whose query wraps its metric in
    ``WITH dist AS (...) ...`` would otherwise break the inlined replica query."""
    import re
    head = "WITH RECURSIVE " + ",\n".join(decls)
    m = re.match(_WITH_HEAD_RE, part)
    if m:
        return head + ",\n" + part[m.end():]
    return head + "\n" + part


def inline_prefix(prefix, part):
    """Build one self-contained query from a loop ``prefix`` + a single query
    ``part``: prepend the prefix's ``WITH``-clause so the part's CTE references
    resolve inline — no pre-materialized table needed on the replica. An empty
    prefix, or a bare existing-table-name prefix (the table already exists on the
    replica), returns ``part`` unchanged. A ``WITH`` prefix is prepended; if the
    part ALSO starts with its own ``WITH``, the two are MERGED into one ``WITH``
    (chaining two ``WITH`` clauses is a syntax error)."""
    import re
    text = (prefix or "").strip()
    if not text:
        return part
    if re.match(r"(?is)^\s*with\b", text):
        pfx = text.rstrip().rstrip(";")
        m = re.match(_WITH_HEAD_RE, part)
        if m:                                    # part has its own WITH -> splice
            return pfx + ",\n" + part[m.end():]
        return pfx + "\n" + part
    return part


def inline_prefix_subsample(con, prefix, part, n_rows):
    """Build ONE self-contained query = the prefix's ``WITH``-clause inlined, but
    with the TERMINAL CTE reservoir-sub-sampled to ``n_rows`` — so a replica runs
    the top-1 over a same-size sub-sample of ITS prefix (apples-to-apples with the
    primary's 10k/100k loop table), with NO temp table and NO write (read-only OK).

    The terminal CTE ``T`` is split into ``__dl_T_full`` (the original body) plus a
    new ``T AS MATERIALIZED (SELECT * FROM __dl_T_full USING SAMPLE reservoir(N))``.
    ``MATERIALIZED`` is essential: a self-join in ``part`` (``cs1``/``cs2``) must
    see ONE consistent reservoir draw, not two independent re-evaluations. Earlier
    CTEs are kept verbatim (only the terminal is sampled, matching the primary).
    Falls back to a plain inline (no sample) when ``prefix`` is not a WITH-CTE.
    ``con`` is used only to parse the CTE map (``json_serialize_sql``)."""
    text = (prefix or "").strip()
    if not text:
        return part
    ctes = _materialize.parse_ctes(con, prefix)
    if not ctes:
        return inline_prefix(prefix, part)
    term_name, term_body, term_aliases = ctes[-1]
    internal = f"__dl_{term_name}_full"
    decls = []
    for name, body, aliases in ctes[:-1]:
        cols = f'({", ".join(aliases)})' if aliases else ""
        decls.append(f'"{name}"{cols} AS ({body})')
    tcols = f'({", ".join(term_aliases)})' if term_aliases else ""
    decls.append(f'"{internal}"{tcols} AS ({term_body})')
    decls.append(f'"{term_name}" AS MATERIALIZED '
                 f'(SELECT * FROM "{internal}" USING SAMPLE reservoir({int(n_rows)} ROWS))')
    return _splice_ctes(decls, part)


def run_query_on_replicas(query, parameters, *, memory_limit, threads,
                          env=_REPLICAS_ENV, share=None):
    """Run ``query`` on each replica READ-ONLY, in parallel, and return the list of
    result DataFrames (a replica that errors, spills, or yields no result set is
    dropped). ``env`` picks the small-sample replicas (default) or the larger-sample
    replicas (``_LARGE_REPLICAS_ENV``). The primary's ``memory_limit`` / ``threads``
    are split across ``share`` samples (default: the replicas; ceiling, see
    ``_apply_cfg``). Synchronous."""
    paths = replica_paths(env)
    if not paths:
        return []
    sh = max(1, int(share)) if share else len(paths)

    def _one(path):
        con = None
        try:
            con = duckdb.connect(str(path), read_only=True)
            _apply_cfg(con, memory_limit, threads, sh)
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


def run_top1_subsampled_on_replicas(prefix, part, n_rows, parameters, *,
                                    memory_limit, threads, env=_REPLICAS_ENV,
                                    share=None, ctl=None):
    """con.loop stddev for the wrap_pool_pertable variant: on each replica, INLINE
    the prefix with the terminal CTE reservoir-sub-sampled to ``n_rows`` (see
    ``inline_prefix_subsample``) and run the top-1 ``part`` over it — one
    read-only self-contained query per replica, no temp table. This matches the
    primary's 10k/100k sub-sampled loop (apples-to-apples). Returns the successful
    result DataFrames (a replica that errors/spills/empties is dropped). Budget
    split across ``share`` samples (default: the replicas). A speculative stop
    (``ctl``) interrupts the replica queries and raises ``_speculate.Stopped``."""
    paths = replica_paths(env)
    if not paths:
        return []
    sh = max(1, int(share)) if share else len(paths)
    live, lock = set(), threading.Lock()

    def _interrupt():
        with lock:
            cons = list(live)
        for c in cons:
            try:
                c.interrupt()
            except Exception:
                pass

    def _one(path):
        con = None
        try:
            if _speculate.stopped(ctl):
                return None
            con = duckdb.connect(str(path), read_only=True)
            with lock:
                live.add(con)
            if _speculate.stopped(ctl):
                return None
            _apply_cfg(con, memory_limit, threads, sh)
            q = inline_prefix_subsample(con, prefix, part, n_rows)
            cur = (con.execute(q, parameters) if parameters is not None
                   else con.execute(q))
            if getattr(con, "description", None) is None:
                return None
            return cur.df()
        except Exception:
            return None
        finally:
            if con is not None:
                with lock:
                    live.discard(con)
                try:
                    con.close()
                except Exception:
                    pass

    out = []
    with _speculate.interruptible(ctl, _interrupt), \
            ThreadPoolExecutor(max_workers=len(paths)) as ex:
        for df in ex.map(_one, paths):
            if df is not None:
                out.append(df)
    _speculate.check(ctl)
    return out
