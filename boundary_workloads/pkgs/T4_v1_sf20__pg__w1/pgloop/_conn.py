"""PostgreSQL connections, resource budgets and tier/sidecar lookup for pgloop.

Every connection pgloop opens goes through ``connect_tier``:

* ``autocommit=True`` -- a failed statement never leaves the session in an
  aborted transaction, and scratch DDL is immediately visible to the worker
  connections of the pool;
* ``numeric`` is loaded as Python ``float`` (not ``Decimal``) on ALL connections;
* the budget is applied per session: ``work_mem`` = the memory share and
  ``max_parallel_workers_per_gather`` = threads - 1 (the backend itself is one
  process).

The caller's budget ``(m, t)`` is read from the caller's own session
(``session_budget``: its ``work_mem`` and ``max_parallel_workers_per_gather`` +
1), set the usual PostgreSQL way. A budget shared by ``w`` concurrent sessions
gives each ``(ceil(m / w), ceil(t / w))`` (``share``) -- used for the loop worker
pool (``w = min(8, #queries)``) and for running one query on several samples
(``w = #samples``).

Tiers are separate PostgreSQL databases named by the harness through env vars:
``DUCKLOOP_PG_SMALL`` / ``DUCKLOOP_PG_LARGE`` (comma lists, primary first) and
``DUCKLOOP_PG_FULL``. Sidecars (``<db>.sizes.json``) live in
``DUCKLOOP_PG_SIDECAR_DIR``. Host / port / user / password come from libpq's
own ``PG*`` env vars (``PGHOST``, ``PGPORT``, ``PGUSER``, ``PGPASSFILE``).
"""
from __future__ import annotations

import contextlib
import json
import math
import os
from pathlib import Path

import pandas as _pd
import psycopg as _pg   # the GENUINE psycopg (imported before the shim rebinds it)
from psycopg import sql as _sql
from psycopg.types.numeric import FloatLoader as _FloatLoader

_SMALL_ENV = "DUCKLOOP_PG_SMALL"
_LARGE_ENV = "DUCKLOOP_PG_LARGE"
_FULL_ENV = "DUCKLOOP_PG_FULL"
_SIDECAR_ENV = "DUCKLOOP_PG_SIDECAR_DIR"
# Loop prefix sub-sample row counts "small,large" (sf100: 10k/100k; sf10: 1k/10k).
_SUBSAMPLE_ENV = "DUCKLOOP_PG_SUBSAMPLE"

_MAX_WORK_MEM_KB = 2147483647          # PostgreSQL's work_mem ceiling (INT_MAX kB)


# ── tiers / sidecars ─────────────────────────────────────────────────────────
def _env_list(name):
    raw = os.environ.get(name, "") or ""
    return [s.strip() for s in raw.split(",") if s.strip()]


def tiers():
    """``{"small": [S1..S5], "large": [L1..L5], "full": dbname | None}`` from the
    env. ``small[0]`` / ``large[0]`` are the primaries, the rest replicas."""
    return {
        "small": _env_list(_SMALL_ENV),
        "large": _env_list(_LARGE_ENV),
        "full": (os.environ.get(_FULL_ENV) or "").strip() or None,
    }


def subsample_sizes():
    """``(small_rows, large_rows)`` for the con.loop prefix sub-sample."""
    vals = _env_list(_SUBSAMPLE_ENV)
    if len(vals) == 2:
        return int(vals[0]), int(vals[1])
    return 10_000, 100_000


def sidecar(dbname):
    """Parsed ``<sidecar dir>/<dbname>.sizes.json`` (``{"sample": {table: rows},
    "full": {table: rows}, ...}``), or ``None`` if absent/unreadable."""
    d = os.environ.get(_SIDECAR_ENV)
    if not d or not dbname:
        return None
    p = Path(d) / f"{dbname}.sizes.json"
    try:
        return json.loads(p.read_text())
    except Exception:
        return None


def sample_pct(dbname):
    """Sample size / full size of a sample tier, by total rows over all tables
    (from its sidecar): ``"0.x%"`` (one decimal) below 1%, else ``"x%"``.
    ``None`` without a sidecar."""
    sc = sidecar(dbname)
    if not sc:
        return None
    try:
        s = sum(int(v) for v in (sc.get("sample") or {}).values())
        f = sum(int(v) for v in (sc.get("full") or {}).values())
    except Exception:
        return None
    if f <= 0:
        return None
    pct = 100.0 * s / f
    return f"{pct:.1f}%" if pct < 1 else f"{pct:.0f}%"


# ── budgets ──────────────────────────────────────────────────────────────────
def session_budget(conn):
    """The caller's budget, read from its own session the usual PostgreSQL way:
    ``(work_mem in bytes, max_parallel_workers_per_gather + 1)`` -- memory per
    sort/hash operation, and processes per query (the backend + its parallel
    workers). Whatever set them counts: the server default, ``options='-c
    work_mem=...'`` at connect, ``PGOPTIONS``, or a later ``SET``."""
    wm_kb = int(conn.execute(
        "SELECT setting::bigint FROM pg_settings WHERE name = 'work_mem'").fetchone()[0])
    pw = int(_show(conn, "max_parallel_workers_per_gather"))
    return wm_kb * 1024, max(0, pw) + 1


def share(mem_bytes, threads, w):
    """Per-session budget when ``w`` sessions share ``(mem_bytes, threads)``:
    ``(ceil(mem / w), ceil(threads / w))``."""
    w = max(1, int(w))
    return int(math.ceil(mem_bytes / w)), max(1, int(math.ceil(threads / w)))


def _work_mem_kb(mem_bytes):
    return max(64, min(_MAX_WORK_MEM_KB, int(math.ceil(mem_bytes / 1024))))


# ── connections ──────────────────────────────────────────────────────────────
def configure(conn, mem_bytes, threads, *, search_path=None, timeout_s=None):
    """Apply a budget (and optionally a ``search_path`` / per-statement timeout)
    to an open session. ``timeout_s=None`` leaves ``statement_timeout`` alone;
    ``0`` disables it."""
    conn.execute(_sql.SQL("SET work_mem = {}").format(
        _sql.Literal(f"{_work_mem_kb(mem_bytes)}kB")))
    conn.execute(_sql.SQL("SET max_parallel_workers_per_gather = {}").format(
        _sql.Literal(max(0, int(threads) - 1))))
    if search_path:
        conn.execute(_sql.SQL("SET search_path TO {}").format(
            _sql.SQL(", ").join(_sql.Identifier(s) for s in search_path)))
    if timeout_s is not None:
        conn.execute(_sql.SQL("SET statement_timeout = {}").format(
            _sql.Literal(int(max(0.0, timeout_s) * 1000))))


def connect_agent(dbname, options=None):
    """The caller's own session on ``dbname``: autocommit, numeric -> float, and
    the caller's libpq ``options`` (e.g. ``-c work_mem=1GB``) applied as-is; no
    budget of pgloop's is imposed on it."""
    conn = _pg.connect(dbname=dbname, autocommit=True,
                       **({"options": options} if options else {}))
    try:
        conn.adapters.register_loader("numeric", _FloatLoader)
    except Exception:
        conn.close()
        raise
    return conn


def connect_tier(dbname, mem_bytes, threads, *, search_path=None, timeout_s=None):
    """Open an autocommit session on tier database ``dbname`` with the given
    budget (numeric -> float). Host/user/password come from the ``PG*`` env."""
    conn = _pg.connect(dbname=dbname, autocommit=True)
    try:
        conn.adapters.register_loader("numeric", _FloatLoader)
        configure(conn, mem_bytes, threads, search_path=search_path,
                  timeout_s=timeout_s)
    except Exception:
        conn.close()
        raise
    return conn


def _show(conn, name):
    return conn.execute("SELECT current_setting(%s)", [name]).fetchone()[0]


@contextlib.contextmanager
def budget(conn, mem_bytes, threads):
    """Temporarily run ``conn`` at ``(mem_bytes, threads)``; restore the
    session's previous ``work_mem`` / ``max_parallel_workers_per_gather`` on
    exit (used to throttle the agent's own connection for an equal-budget run
    and for planning that run's cost)."""
    prev_wm = _show(conn, "work_mem")
    prev_pw = _show(conn, "max_parallel_workers_per_gather")
    configure(conn, mem_bytes, threads)
    try:
        yield conn
    finally:
        with contextlib.suppress(Exception):
            conn.execute(_sql.SQL("SET work_mem = {}").format(_sql.Literal(prev_wm)))
            conn.execute(_sql.SQL("SET max_parallel_workers_per_gather = {}").format(
                _sql.Literal(prev_pw)))


def mem_settings(conn):
    """``(work_mem_kb, hash_mem_multiplier)`` of a session (for the spill tests)."""
    wm = int(conn.execute(
        "SELECT setting::bigint FROM pg_settings WHERE name = 'work_mem'").fetchone()[0])
    hm = float(_show(conn, "hash_mem_multiplier"))
    return wm, hm


# PostgreSQL numeric type OIDs: int2, int4, int8, oid, float4, float8, numeric.
_NUMERIC_OIDS = frozenset({21, 23, 20, 26, 700, 701, 1700})


def fetch_df(cur, *, typed_numeric=False):
    """The cursor's current result as a DataFrame (``None`` if the statement
    returned no result set). ``typed_numeric``: give every numeric-typed column
    a numeric dtype, NULL -> NaN (as DuckDB's ``.df()`` does). Without it a
    numeric column that is NULL in every row stays an object column of ``None``,
    which pandas warns about when per-query results are concatenated."""
    if cur.description is None:
        return None
    cols = [d.name for d in cur.description]
    df = _pd.DataFrame(cur.fetchall(), columns=cols)
    if typed_numeric:
        for i, d in enumerate(cur.description):
            if d.type_code in _NUMERIC_OIDS:
                df.isetitem(i, _pd.to_numeric(df.iloc[:, i], errors="coerce"))
    return df


def params_or_none(params):
    """psycopg parses ``%`` placeholders whenever params are passed (even an
    empty dict), which would break a literal ``%`` in the SQL -- pass ``None``
    when there is nothing to bind."""
    return params if params else None


def close_quietly(conn):
    if conn is None:
        return
    with contextlib.suppress(Exception):
        conn.close()
