"""wrap_pool_pertable overrides for ``con.execute`` / ``con.loop``.

Reuses EVERY helper from wrap_pool's ``_sample`` (materialize/pool/estimate/
print/finalize/trim/escalate); only the two orchestration entry points differ:

* ``run_exec`` (con.execute): run S1..S5 (primary + replicas) at an EQUAL
  ceil(budget/5) — the primary's read-write handle is throttled to /5 for the
  run and restored afterwards; replicas run read-only at /5 (share=#reps+1),
  overlapping the primary. Same for the larger tier L1..L5. The full-data tier
  keeps full budget.

* ``run_passes`` (con.loop): with >1 query, materialize the prefix into a
  per-call IN-MEMORY catalog (the base sample is read-only) then reservoir-
  SUB-sample the terminal CTE (default 10k rows small / 100k large, per (task, sf)
  from DUCKLOOP_SUBSAMPLE) and loop
  over that via the worker pool (the larger tier has only a 1-hour safety cap per
  query); a single query instead inlines the sub-sampled prefix (no table, no
  pool), like wrap_pool's single-query shortcut; the top-1 stddev runs on the replicas over THEIR OWN
  same-size reservoir sub-sample (apples-to-apples), budget split across the
  replicas (÷4).

Every [Y/N] prompt of both speculates (``_speculate``): the next stage starts
while the agent decides; a stage stopped by the speculation budget keeps what it
finished (pooled queries, the in-memory prefix, finished replica queries) and a
late yes resumes from there.

Importing this module monkeypatches ``_sample.run_exec`` / ``_sample.run_passes``
so ``LoopConnection.execute`` and ``_loop.loop`` (which call ``_sample.*``) use
these versions without further wiring.
"""
from __future__ import annotations

import contextlib
import functools
import math
import os
import threading
import time
import types
import uuid
from collections import namedtuple
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import duckdb

from . import _materialize, _sample, _speculate, _stddev, cost_estimate as _ce
from .cost_estimate.config import _parse_bytes as _ce_parse_bytes
from .cost_estimate.constants import BUDGET_FRACTION as _CE_BUDGET_FRACTION

_pd = _sample._pd

# Reservoir row targets for the con.loop prefix sub-sample, per tier. The runner
# sets DUCKLOOP_SUBSAMPLE="small,large" per (task, sf) (runner._loop_subsample,
# the same table as pgloop); 10k / 100k when unset.
def _subsample_rows():
    try:
        small, large = (int(v) for v in os.environ["DUCKLOOP_SUBSAMPLE"].split(","))
        return small, large
    except (KeyError, ValueError):
        return 10_000, 100_000


_SMALL_SUBSAMPLE, _LARGE_SUBSAMPLE = _subsample_rows()

# Per-query cap on the larger-sample pool. A safety net only, not a budget: the
# small-sample pass keeps its dynamic _SMALL_PASS_LIMIT-derived limit.
_LARGE_TIER_TIMEOUT_S = 3600.0


# Loop-mode ablations (wrap_pool_pertable_v1 / _v2 / _v3): the runner drops
# ``.duckloop_mode`` (holding the mode name) next to the package. No marker = the
# default flow described in the module docstring.
#   v1: ONE sample (the runner stages only the larger tier, as db.sample.*).
#       con.loop runs every query on it, no prompt; con.execute runs on the full
#       data directly.
#   v2: con.loop runs the whole small pass without the first-batch stop.
#   v3: con.loop stops after the first batch and then runs ALL queries on the
#       larger sample (no rest-of-small pass, no top_k / top_p trimming).
# Every mode runs without any per-query kill limit (and so no ``killed`` column).
def _read_mode():
    marker = Path(__file__).resolve().parent.parent / ".duckloop_mode"
    try:
        mode = marker.read_text().strip()
    except OSError:
        return ""
    if mode not in ("v1", "v2", "v3"):
        raise ValueError(f"duckloop: unknown loop mode {mode!r} in {marker}")
    return mode


_MODE = _read_mode()
_NO_KILL = bool(_MODE)


# ── shared small helpers ─────────────────────────────────────────────────────
def _restore_cfg(con, memory_limit, threads):
    """Re-apply the caller's FULL memory_limit / threads to ``con`` (undo a
    temporary /share throttle). Unset settings are left alone."""
    if memory_limit is not None:
        with contextlib.suppress(Exception):
            con.execute(f"PRAGMA memory_limit='{memory_limit}'")
    if threads is not None:
        with contextlib.suppress(Exception):
            con.execute(f"PRAGMA threads={int(threads)}")


def _open_sample(path, threads, memory_limit):
    """Open the larger-tier sample READ-ONLY. Its pooled prefix + sub-sample go to
    a per-call in-memory catalog (``_attach_scratch``), never into this file.
    Spilling is forbidden; the progress bar is silenced."""
    con = duckdb.connect(str(path), read_only=True)
    if threads is not None:
        with contextlib.suppress(Exception):
            con.execute(f"PRAGMA threads={int(threads)}")
    if memory_limit is not None:
        with contextlib.suppress(Exception):
            con.execute(f"PRAGMA memory_limit='{memory_limit}'")
    with contextlib.suppress(Exception):
        con.execute("SET max_temp_directory_size='0B'")
    _sample._set_progress_bar(con, False)
    return con


# ── progress bar, drawn from Python ──────────────────────────────────────────
class _ProgressBar:
    """DuckDB-style progress bar for the statements run on cursor ``cur`` inside
    the ``with`` block. DuckDB itself prints its bar straight to file descriptor
    1, out of Python's reach, so it cannot be held back while a stage runs
    speculatively. Instead DuckDB TRACKS progress without printing it
    (``enable_progress_bar`` on, ``enable_progress_bar_print`` off) and a thread
    polls ``cur.query_progress()`` and draws the same frames through Python's
    output (``_speculate.write_frame`` / ``end_frames``): after
    ``progress_bar_time`` (2 s) a statement gets a redraw on every 1 % change and,
    when it ends, the final 100 % frame with its elapsed time. If the tracking
    settings are unavailable, no bar is shown."""

    _WIDTH = 38                                   # bar cells, as DuckDB draws them
    _PARTIAL = ("", "▏", "▎", "▍", "▌", "▋", "▊", "▉")
    _TAIL = 26                                    # padded width of the "(...)" tail
    _POLL_S = 0.1

    def __init__(self, cur):
        self._cur = cur
        self._stop = threading.Event()
        self._thread = None
        self._start = None        # current statement's start (None between statements)
        self._shown = False       # ... whether a frame was drawn for it
        self._last = -1           # ... and the last percentage drawn
        self._first = True        # the first statement starts at __enter__

    def __enter__(self):
        try:
            self._cur.execute("SET enable_progress_bar_print = false")
            self._cur.execute("SET enable_progress_bar = true")
            self._delay = int(self._cur.execute(
                "SELECT current_setting('progress_bar_time')").fetchone()[0]) / 1000.0
        except Exception:
            _sample._set_progress_bar(self._cur, False)
            return self
        self._t_enter = time.perf_counter()
        self._thread = threading.Thread(target=self._poll, name="duckloop-progress",
                                        daemon=True)
        self._thread.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        if self._thread is None:
            return False
        self._stop.set()
        self._thread.join()
        self._end(finished=exc_type is None)
        _sample._set_progress_bar(self._cur, False)
        return False

    def _poll(self):
        while not self._stop.wait(self._POLL_S):
            try:
                p = self._cur.query_progress()
            except Exception:
                continue
            now = time.perf_counter()
            if p is None or p < 0:                 # between statements
                if self._start is not None:
                    self._end(finished=True)
                continue
            if self._start is None:
                self._start = self._t_enter if self._first else now
                self._first = False
            elapsed = now - self._start
            if elapsed < self._delay:
                continue
            pct = min(int(p), 99)
            if pct != self._last:
                _speculate.write_frame(self._frame(pct, ""))
                self._shown, self._last = True, pct

    def _end(self, finished):
        """Close the current statement's bar (if one was drawn)."""
        if self._shown:
            if finished:
                el = time.perf_counter() - self._start
                h, rest = divmod(el, 3600)
                m, sec = divmod(rest, 60)
                _speculate.end_frames(
                    self._frame(100, f"({int(h):02d}:{int(m):02d}:{sec:05.2f} elapsed)") + "\n")
            else:
                _speculate.end_frames("\n")
        self._start, self._shown, self._last = None, False, -1

    @classmethod
    def _frame(cls, pct, tail):
        cells = pct / 100.0 * cls._WIDTH
        full = int(cells)
        part = cls._PARTIAL[int((cells - full) * 8)] if full < cls._WIDTH else ""
        bar = ("█" * full + part).ljust(cls._WIDTH)
        return f"\r{pct:>3}% ▕{bar}▏ {tail.ljust(cls._TAIL)}"


# ── per-call in-memory scratch catalog for the pooled prefix ────────────────
_Scratch = namedtuple("_Scratch", "name search_path cur")


def _attach_scratch(conn):
    """Attach a FRESH, uniquely-named ':memory:' catalog for ONE pooled pass and
    return it with a dedicated cursor whose search_path resolves bare names
    scratch-first, then the (read-only) base. Unique per call so concurrent calls,
    even on a shared DuckDB instance, never share or clobber a prefix.
    (READ_WRITE) is mandatory: the default ':memory:' ATTACH fails on a read-only
    primary."""
    name = f"duckloop_scratch_{uuid.uuid4().hex[:12]}"
    conn.execute(f"ATTACH ':memory:' AS \"{name}\" (READ_WRITE)")
    basedb = conn.execute("SELECT current_database()").fetchone()[0]
    sp = f'"{name}","{basedb}"'
    cur = conn.cursor()
    cur.execute(f"SET search_path='{sp}'")
    return _Scratch(name, sp, cur)


def _detach_scratch(conn, scratch):
    """Close the scratch cursor and DETACH the catalog (frees the prefix's RAM)."""
    if scratch is None:
        return
    with contextlib.suppress(Exception):
        scratch.cur.close()
    with contextlib.suppress(Exception):
        conn.execute(f'DETACH "{scratch.name}"')


def _materialize_ctes_mem(scratch, ctes):
    """Materialize EVERY CTE into the scratch catalog in declaration order (a later
    body reads an earlier CTE by bare name -> resolved in scratch through the
    scratch cursor's search_path). A recursive body is retried under
    WITH RECURSIVE. Pertable copy of ``_materialize._materialize_one_cte`` with a
    catalog-qualified target."""
    for name, body, aliases in ctes:
        cols = ("(" + ", ".join(f'"{a}"' for a in aliases) + ")") if aliases else ""
        tgt = f'"{scratch.name}"."{name}"'
        try:
            sel = f'SELECT * FROM ({body}) AS _dl{cols}' if aliases else body
            scratch.cur.execute(f'CREATE OR REPLACE TABLE {tgt} AS ({sel})')
        except Exception:
            scratch.cur.execute(
                f'CREATE OR REPLACE TABLE {tgt} AS '
                f'(WITH RECURSIVE "{name}"{cols} AS ({body}) SELECT * FROM "{name}")')


def _materialize_pool_mem(conn, prefix, where, scratch):
    """Pertable copy of ``_sample._materialize_pool``: the prefix's CTE tables go
    to the per-call in-memory scratch catalog, not the sample file. Returns
    ``(eff_prefix, mat_dur)``."""
    text = prefix.strip() if prefix else ""
    if not text:
        return prefix, 0.0
    ctes = _materialize.parse_ctes(conn, prefix)
    if not ctes:
        # bare existing-table name (or a clear error): referenced directly, no write
        eff, _tbl = _materialize.materialize_prefix(scratch.cur, prefix, temp=False)
        return eff, 0.0
    names = ", ".join(n for n, _b, _a in ctes)
    print(f"Materializing prefix as in-memory table(s) {names} for the {where} run...",
          flush=True)
    t0 = time.perf_counter()
    _materialize_ctes_mem(scratch, ctes)
    dur = time.perf_counter() - t0
    print(f"\t{_sample._fmt_dur(dur)}", flush=True)
    return "", dur


def _subsample_terminal(prefix, n_rows, scratch):
    """Replace the terminal CTE's scratch table with a reservoir sub-sample of
    ``n_rows`` rows (the pooled loop then runs over a small, fixed-size draw of the
    prefix). Returns the extra elapsed seconds. No-op for a non-CTE prefix."""
    ctes = _materialize.parse_ctes(scratch.cur, prefix)
    if not ctes:
        return 0.0
    term = ctes[-1][0]
    t0 = time.perf_counter()
    scratch.cur.execute(
        f'CREATE OR REPLACE TABLE "{scratch.name}"."{term}" AS '
        f'SELECT * FROM "{scratch.name}"."{term}" '
        f'USING SAMPLE reservoir({int(n_rows)} ROWS)')
    return time.perf_counter() - t0


def _prepare_prefix(conn, prefix, where, n_queries, n_rows, ctl=None):
    """Set up the prefix for one tier pass; returns ``(eff_prefix, mat_dur, scratch)``.

    * 1 query  -> INLINE the prefix with its terminal CTE reservoir-sub-sampled to
      ``n_rows`` (``_stddev.inline_prefix_subsample``): no table, no pool,
      ``scratch=None``. Same shortcut as wrap_pool, but sub-sampled.
      ``n_rows=None`` inlines the prefix unsampled (full-data tier).
    * >1 query -> materialize every CTE into a fresh per-call in-memory catalog,
      then reservoir-sub-sample the terminal table to ``n_rows``.
    A speculative stop (``ctl``) interrupts the materialization, detaches the
    scratch and raises ``_speculate.Stopped``."""
    if n_queries <= 1:
        if n_rows is None:
            return _stddev.inline_prefix(prefix, ""), 0.0, None
        return _stddev.inline_prefix_subsample(conn, prefix, "", n_rows), 0.0, None
    scratch = _attach_scratch(conn)
    try:
        with _speculate.interruptible(ctl, scratch.cur.interrupt):
            eff, mat_dur = _materialize_pool_mem(conn, prefix, where, scratch)
            if n_rows is not None:
                mat_dur += _subsample_terminal(prefix, n_rows, scratch)
        _speculate.check(ctl)
    except BaseException:
        _detach_scratch(conn, scratch)
        _speculate.check(ctl)
        raise
    return eff, mat_dur, scratch


class _PoolState:
    """What a stopped pooled pass already finished (see ``_run_pool_mem``)."""

    def __init__(self):
        self.results, self.per_q, self.discarded = {}, {}, []
        self.wall = 0.0          # compute time of the stopped call(s)
        self.header = False      # the progress-table header was printed

    def finished(self):
        return set(self.per_q) | set(self.discarded)


def _run_pool_mem(conn, eff_prefix, indexed_chunks, sql_params, *, total_queries,
                  logger, kind, scratch, timeout=None,
                  workers=_sample._POOL_WORKERS, start_ran=0, start_elapsed=0.0,
                  batch_index_offset=0, ctl=None, state=None):
    """Pertable copy of ``_sample._run_pool``. Differences: (1) every worker cursor
    gets the call's scratch ``search_path`` (cursors do NOT inherit it), so bare
    prefix names resolve in the in-memory catalog; (2) an explicit ``timeout``
    overrides the dynamic small-pass limit (used for the larger tier);
    (3) speculation: a stop (``ctl``) interrupts every worker cursor -- a query
    interrupted by the STOP (not its timeout) is not discarded but left to run
    again -- and raises ``_speculate.Stopped``; with a ``_PoolState`` a second
    call runs only the unfinished queries, continuing the progress table.
    Returns ``(combined_df_or_None, ran, elapsed_wall, per_q, discarded)``."""
    all_items = [(idx, part) for chunk in indexed_chunks for (idx, part) in chunk]
    state = state if state is not None else _PoolState()
    done_before = state.finished()
    items = [it for it in all_items if it[0] not in done_before]
    results, per_q, discarded = state.results, state.per_q, state.discarded
    lock = threading.Lock()
    _tl = threading.local()
    curs = []
    if timeout is None:
        timeout = _sample._per_query_timeout(total_queries, workers)

    def _run_one(item):
        """True once the query finished (ran or was discarded); False if the
        pass was stopped first (the query runs again on a resume)."""
        if _speculate.stopped(ctl):
            return False
        idx, part = item
        if getattr(_tl, "cur", None) is None:
            _tl.cur = conn.cursor()
            with lock:
                curs.append(_tl.cur)
            _tl.cur.execute(f"SET search_path='{scratch.search_path}'")
        cur = _tl.cur
        if _speculate.stopped(ctl):
            return False
        fired = {"v": False}
        def _kill():
            fired["v"] = True
            try:
                cur.interrupt()
            except Exception:
                pass
        timer = None if _NO_KILL else threading.Timer(timeout, _kill)
        t0 = time.perf_counter()
        if timer is not None:
            timer.start()
        try:
            df = cur.execute(eff_prefix + _sample._wrap(idx, part), sql_params).df()
            dt = time.perf_counter() - t0
            with lock:
                results[idx] = df
                per_q[idx] = dt
            if fired["v"]:          # timer fired in the finish window -> drop cursor
                _tl.cur = None       # (a pending interrupt would hit the next query)
            return True
        except Exception:
            if _speculate.stopped(ctl):   # interrupted by the stop, not the timeout
                _tl.cur = None
                return False
            if fired["v"]:
                with lock:
                    discarded.append(idx)
                _tl.cur = None
                return True
            raise
        finally:
            if timer is not None:
                timer.cancel()

    def _interrupt_all():
        with lock:
            live = list(curs)
        for c in live:
            with contextlib.suppress(Exception):
                c.interrupt()

    def _row(ran_now, elapsed_now):   # one progress-table row (incl. running kills)
        avg = elapsed_now / ran_now if ran_now else 0.0
        eta = max(total_queries - ran_now, 0) * avg
        killed = "" if _NO_KILL else f"  {len(discarded):>7}"
        print(f"\t{f'{ran_now}/{total_queries}':>9}  {_sample._fmt_dur(elapsed_now):>10}  "
              f"{_sample._fmt_dur(avg):>10}  {_sample._fmt_dur(eta):>10}"
              f"{killed}", flush=True)
        _speculate.mark(ctl)

    if batch_index_offset == 0 and not state.header:   # header once, before the first row
        killed = "" if _NO_KILL else f"  {'killed':>7}"
        print(f"\t{'done':>9}  {'elapsed':>10}  {'avg/q':>10}  {'ETA':>10}"
              f"{killed}", flush=True)
        state.header = True
        _speculate.mark(ctl)
    # a resumed pass continues the table: counts and elapsed of the stopped call(s)
    row_ran0 = start_ran + len(done_before)
    row_el0 = start_elapsed + state.wall
    t_wall = time.perf_counter()
    done = 0
    last_print = t_wall
    try:
        if items:
            if logger is not None:
                logger.event("batch_start", kind=kind,
                             batch_index=batch_index_offset, n_parts=len(items))
            with _speculate.interruptible(ctl, _interrupt_all), \
                    ThreadPoolExecutor(max_workers=min(workers, len(items))) as pool:
                futs = [pool.submit(_run_one, it) for it in items]
                for fut in as_completed(futs):
                    if not fut.result():   # propagates a non-timeout error (e.g. spill)
                        continue
                    done += 1
                    now = time.perf_counter()
                    if (now - last_print >= _sample._PROGRESS_PRINT_INTERVAL_S
                            and not _speculate.stopped(ctl)):
                        _row(row_ran0 + done, row_el0 + (now - t_wall))
                        last_print = now
            if logger is not None:
                logger.event("batch_end", kind=kind, batch_index=batch_index_offset,
                             n_parts=len(items), stopped=_speculate.stopped(ctl))
    finally:
        with lock:
            live = list(curs)
        for c in live:
            with contextlib.suppress(Exception):
                c.close()
        state.wall += time.perf_counter() - t_wall
    _speculate.check(ctl)
    ran = start_ran + len(all_items)
    elapsed = start_elapsed + state.wall
    _row(ran, elapsed)   # final row always prints, so completion shows immediately
    if not results:
        return None, ran, elapsed, per_q, discarded
    dfs = [results[i] for i in sorted(results)]
    combined = _pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]
    return combined, ran, elapsed, per_q, discarded


# ── loop estimate (cost_estimate, on the bodies the loop actually reads) ─────
def _terminal_body(conn, prefix):
    """``(name, body)`` for the TERMINAL CTE, made SELF-CONTAINED: earlier CTEs are
    attached as a leading WITH, so the body plans on a connection where they do not
    exist as tables (the prefix lives in a per-call in-memory catalog, and on the
    larger sample nothing is materialized yet at estimate time). Column aliases are
    applied as ``_materialize_one_cte`` does. ``None`` for a non-CTE prefix."""
    ctes = _materialize.parse_ctes(conn, prefix)
    if not ctes:
        return None
    name, body, aliases = ctes[-1]
    if aliases:
        cols = "(" + ", ".join(f'"{a}"' for a in aliases) + ")"
        body = f"SELECT * FROM ({body}) AS _dl{cols}"
    if len(ctes) > 1:
        decls = [f'"{n}"' + (f'({", ".join(a)})' if a else "") + f" AS ({b})"
                 for n, b, a in ctes[:-1]]
        body = "WITH RECURSIVE " + ",\n".join(decls) + "\n" + body
    return name, body


def _subsampled(body, n_rows):
    """The terminal body as the LOOP reads it: a reservoir draw of ``n_rows`` rows
    (the planner estimates this as ``min(n_rows, |body|)``). ``None`` -> unsampled."""
    if n_rows is None:
        return body
    return (f"SELECT * FROM ({body}) AS _dls "
            f"USING SAMPLE reservoir({int(n_rows)} ROWS)")


def _estimate_loop_between(es_conn, ef_conn, parts, survivor_idx, per_q, prefix,
                           mat_dur, sizes, *, n_rows_s, n_rows_f, inline_s):
    """Pertable two-phase loop estimate ``(total, mat, query, mat_spill,
    query_spill)``, costed with ``cost_estimate`` on the bodies the loop ACTUALLY
    reads on each side.

    * pooled -> pooled  : mat = CTAS(full body); query = mean(Ef_q/Es_q) x sum(per_q),
                          q planned over the n_rows_s / n_rows_f sub-sample per side.
    * pooled -> inlined : same estimate, reported as mat=0, query=mat+query (the
                          inlined statement computes the prefix itself).
    * inlined -> inlined: the WHOLE inlined statement is one query:
                          est = per_q x Ef(inlined_f) / Es(inlined_s).
    Falls back to a product-of-ratios on a non-CTE prefix or an estimator error."""
    tb = _terminal_body(es_conn, prefix)
    inline_f = len(survivor_idx) == 1
    if tb and sizes and sizes.get("full_ndv"):
        name, body = tb
        try:
            budget = _ce.effective_budget(es_conn)
            if inline_s:                                      # inlined -> inlined
                i = survivor_idx[0]
                head_s = _stddev.inline_prefix_subsample(es_conn, prefix, "", n_rows_s)
                head_f = (_stddev.inline_prefix_subsample(es_conn, prefix, "", n_rows_f)
                          if n_rows_f is not None else _stddev.inline_prefix(prefix, ""))
                q = _sample._wrap(i, parts[i])                # exactly what ran
                est, spill = _ce.estimate_exec_time(
                    es_conn, ef_conn, head_s + q, per_q.get(i, 0.0), sizes, budget,
                    full_sql=head_f + q)
                if est is not None:
                    return est, 0.0, est, False, spill
            else:
                total, est_mat, est_query, mat_spill, query_spill = \
                    _ce.estimate_loop_time(
                        es_conn, ef_conn, parts, survivor_idx, per_q, name, body,
                        mat_dur, sizes, budget,
                        query_body_s=_subsampled(body, n_rows_s),
                        query_body_f=_subsampled(body, n_rows_f))
                if total is not None:
                    if inline_f:                              # pooled -> inlined
                        return total, 0.0, total, False, (mat_spill or query_spill)
                    return total, est_mat, est_query, mat_spill, query_spill
        except Exception:
            pass
    # fallback: product-of-ratios, on the self-contained body for the prefix scale
    try:
        s = {k: int(v) for k, v in (sizes.get("sample") or {}).items()}
        f = {k: int(v) for k, v in (sizes.get("full") or {}).items()}
    except Exception:
        return None, None, None, False, False
    est_mat, extra_ratios = 0.0, {}
    if tb:
        name, body = tb
        pf = _sample._scale_factor(es_conn, body, s, f)
        est_mat = (mat_dur or 0.0) * pf
        extra_ratios[name] = (1.0 / pf) if pf > 0 else 1.0
    est_query = sum(
        per_q.get(i, 0.0) * _sample._scale_factor(es_conn, parts[i], s, f, extra_ratios)
        for i in survivor_idx)
    if inline_f:
        return est_mat + est_query, 0.0, est_mat + est_query, False, False
    return est_mat + est_query, est_mat, est_query, False, False


# ── con.execute tier estimate (cost_estimate, per-side resources) ───────────
def _tier_resources(conn, memory_limit, threads, share):
    """``(budget_bytes, threads)`` a tier run has at an equal ``1/share`` split of
    the caller's ``memory_limit`` / ``threads`` -- the same ceiling split
    ``_stddev._apply_cfg`` applies. Derived from the caller's settings, NOT read
    back from ``conn`` (whose settings may still be throttled from its own run);
    ``conn`` is consulted only for a setting the caller left unset (never
    throttled, so its current value is what the run had)."""
    share = max(1, int(share))
    mem = _stddev._scale_mem(memory_limit, share)
    nbytes = _ce_parse_bytes(mem) if mem is not None else None
    budget = (_CE_BUDGET_FRACTION * nbytes) if nbytes else _ce.effective_budget(conn)
    thr = (max(1, math.ceil(int(threads) / share)) if threads is not None
           else _ce.thread_count(conn))
    return budget, thr


def _estimate_exec_tiers(es_conn, ef_conn, query, ts, sizes, res_s, res_f):
    """``(time, spill)`` on the Ef tier for ``query`` measured on Es
    (``ts * Ef / Es``), costed with ``cost_estimate`` -- the same model as the loop
    estimate -- with each side at its OWN resources: ``res_s`` = what the Es run
    had, ``res_f`` = what the Ef run will have (``(budget_bytes, threads)``).
    Product-of-ratios fallback (``spill=False``); ``(None, False)`` if neither
    works."""
    try:
        if sizes and sizes.get("full_ndv"):
            tf, spill = _ce.estimate_exec_time(
                es_conn, ef_conn, query, ts, sizes, res_s[0],
                budget_f=res_f[0], threads_s=res_s[1], threads_f=res_f[1])
            if tf is not None:
                return tf, spill
    except Exception:
        pass
    try:
        s = {k: int(v) for k, v in (sizes.get("sample") or {}).items()}
        f = {k: int(v) for k, v in (sizes.get("full") or {}).items()}
        if s and f:
            return ts * _sample._scale_factor(es_conn, query, s, f), False
    except Exception:
        pass
    return None, False


# ── con.execute (single query) ───────────────────────────────────────────────
def run_exec(sample_conn, query, parameters=None, *, original_path=None,
             large_path=None, threads=None, memory_limit=None, logger=None):
    """Interactive single-query execute — wrap_pool_pertable equal-budget variant.

    Runs the query on S1..S5 in parallel at ceil(budget/5) each (primary's rw
    handle throttled to /5 for the run, then restored), displays S1's result and
    the 5-sample stddev, then escalates through the larger sample (L1..L5, same
    /5 split) and finally the FULL data (full budget), asking [Y/N] before each
    escalation. Returns an ``_ExecResult`` of the last accepted tier."""
    query, _af_tokens, _af_ok = _materialize.autofix_sql(sample_conn, query)
    if _af_tokens:
        print(_materialize.autofix_log_line(_af_tokens, _af_ok, running="query"),
              flush=True)
    if _MODE == "v1":
        return _run_exec_full(sample_conn, query, parameters, original_path=original_path,
                              threads=threads, memory_limit=memory_limit, logger=logger)
    sample_path = _sample._database_path(sample_conn)

    # Equal budget across all small samples: primary + replicas each get /(#reps+1).
    n_small = len(_stddev.replica_paths(_stddev._REPLICAS_ENV))
    share_small = n_small + 1
    # Launch the replica small-sample queries UP FRONT (overlap the primary) at
    # the equal /share budget. No-op without replicas.
    _repl = _stddev.ReplicaExecRunner(
        query, parameters, memory_limit, threads, share=share_small)
    # Throttle the primary's rw handle to the SAME equal share for its run.
    if share_small > 1:
        _stddev._apply_cfg(sample_conn, memory_limit, threads, share_small)
    primary_restored = False

    def _restore_primary():
        nonlocal primary_restored
        if not primary_restored and share_small > 1:
            _restore_cfg(sample_conn, memory_limit, threads)
        primary_restored = True

    if logger is not None:
        logger.event("exec_start", kind="sample")
    t0 = time.perf_counter()
    try:
        cur = (sample_conn.execute(query, parameters) if parameters is not None
               else sample_conn.execute(query))
        has_result = getattr(sample_conn, "description", None) is not None
        if not has_result:
            _repl.close()
            _restore_primary()
            if logger is not None:
                logger.event("exec_end", kind="sample")
            return _sample._ExecResult(None)
        sample_df = cur.df()
    except Exception as e:
        _repl.close()
        _restore_primary()
        if _sample._is_spill_error(e):
            print(f"\n{_sample._spill_msg('the small sample')}", flush=True)
            return _sample._ExecResult(None)
        raise
    dur = time.perf_counter() - t0
    if logger is not None:
        logger.event("exec_end", kind="sample")

    print(flush=True)
    if _sample._print_results_capped(
            "Estimated query results (estimated on a sample)", sample_df):
        dumped = _sample._dump_full_result(sample_df)
        if dumped:
            print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)

    small_sidecar = _sample._sidecar_for(sample_path)
    tiers = []
    if large_path and original_path:
        tiers.append({"path": str(large_path), "is_full": False,
                      "sidecar": _sample._sidecar_for(str(large_path))})
    if original_path:
        prev_sc = tiers[-1]["sidecar"] if tiers else small_sidecar
        tiers.append({"path": str(original_path), "is_full": True,
                      "sidecar": prev_sc})

    if not tiers:
        _repl.close()
        _restore_primary()
        print(
            "This connection is in-memory; there is no full database to run on. "
            "The estimated result (shown above) is returned.",
            flush=True,
        )
        return _sample._ExecResult(sample_df)

    # 5-sample stddev on the small pass (primary + replicas ran at equal budget).
    try:
        _rep_dfs = _repl.results()
        _line = _stddev.format_line(
            "this query", [sample_df] + _rep_dfs, ordered=_stddev.is_ordered(query))
        if _line:
            print("\n" + _line, flush=True)
    except Exception:
        _repl.close()
    # The primary's small-sample file is not used again (tiers open their own
    # connections); restore its full budget now.
    _restore_primary()

    # The tiers as a chain of steps (``_speculate.run_chain``): per tier, the
    # estimate (ending in its [Y/N] prompt), the run, and its results. The first
    # estimate runs live; from its prompt on, every remaining step -- including
    # the full-data run -- runs in the background while the agent decides.
    to_close = []
    P = types.SimpleNamespace(conn=sample_conn, ts=dur, df=sample_df,
                              sidecar=small_sidecar, name="the estimation",
                              share=share_small)  # the small pass ran at an equal 1/share split

    def _steps(tier):
        tier_name = Path(tier["path"]).name
        target = "the full data" if tier["is_full"] else "a larger sample"
        named = f"{target} {tier_name}" if tier["is_full"] else target
        kind = "full" if tier["is_full"] else "large"
        # Each side at its own resources: Es = what the previous run had (its
        # 1/share split), Ef = what this tier's run will have (1/share for the
        # larger tier's L1..L5, the whole budget for the full data).
        tier_share = (1 if tier["is_full"] else
                      len(_stddev.replica_paths(_stddev._LARGE_REPLICAS_ENV)) + 1)
        T = {"conn": None, "stage": None, "st": None}

        def s_estimate(ctl):
            if T["conn"] is None:
                T["conn"] = _sample._open_full_connection(
                    tier["path"], threads, memory_limit, forbid_spill=True)
                to_close.append(T["conn"])
                T["stage"] = _exec_tier_stage(tier, T["conn"], query, parameters,
                                              memory_limit, threads, kind, logger)
            sizes = _sample._tier_sizes(P.sidecar, tier["sidecar"], tier["is_full"])
            est, est_spill = _estimate_exec_tiers(
                P.conn, T["conn"], query, P.ts, sizes,
                _tier_resources(P.conn, memory_limit, threads, P.share),
                _tier_resources(T["conn"], memory_limit, threads, tier_share))
            _speculate.check(ctl)
            prev_df = P.df

            def on_no():
                print(
                    f"Not proceeding to {target}; the results shown above are "
                    f"returned.",
                    flush=True,
                )
                return _sample._ExecResult(prev_df)

            return _speculate.Prompt(
                f"Elapsed on {P.name}: {_sample._fmt_dur(P.ts)}. Estimated time on "
                f"{named}: {_sample._fmt_est(est)}"
                f"{' (possible disk spill)' if est_spill else ''}. "
                f"Proceed to run this query on {target}? [Y/N]: ",
                on_no, label=f"exec_{kind}")

        def s_run(ctl):
            try:
                T["st"] = T["stage"](ctl)
            except _speculate.Stopped:
                raise
            except Exception as e:
                if _sample._is_spill_error(e):
                    where = "the full data" if tier["is_full"] else "the larger sample"
                    print(f"\n{_sample._spill_msg(where)}", flush=True)
                    return _speculate.Done(_sample._ExecResult(P.df))
                raise
            return _speculate.NEXT

        def s_print(ctl):
            st = T["st"]
            tier_df, tier_dur = st["df"], st["dur"]
            print(flush=True)
            if tier["is_full"]:
                if _sample._print_results_capped(
                    f"Query results on the full data {tier_name} "
                    f"({len(tier_df)} rows)"
                    if len(tier_df) <= _sample._ROW_DISPLAY_CAP
                    else f"Query results on the full data {tier_name}",
                    tier_df):
                    dumped = _sample._dump_full_result(tier_df)
                    if dumped:
                        print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)
                print(f"Elapsed on {target}: {_sample._fmt_dur(tier_dur)}.", flush=True)
                next_prev_name = target
            else:
                if _sample._print_results_capped(
                    "Estimated query results (estimated on a larger sample)",
                    tier_df):
                    dumped = _sample._dump_full_result(tier_df)
                    if dumped:
                        print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)
                # 5-sample stddev on the larger tier (primary large + replicas,
                # run in the tier stage).
                try:
                    _lrep = [st["reps"][p] for p in st["paths"]
                             if st["reps"].get(p) is not None]
                    _lline = _stddev.format_line(
                        "this query", [tier_df] + _lrep,
                        ordered=_stddev.is_ordered(query), sample_word="larger")
                    if _lline:
                        print("\n" + _lline, flush=True)
                except Exception:
                    pass
                next_prev_name = "the estimation on the larger sample"
            P.conn, P.ts, P.df = T["conn"], tier_dur, tier_df
            P.sidecar, P.name, P.share = tier["sidecar"], next_prev_name, tier_share
            return _speculate.NEXT

        return [s_estimate, s_run, s_print]

    steps = [s for tier in tiers for s in _steps(tier)]
    steps.append(lambda ctl: _speculate.Done(_sample._ExecResult(P.df)))
    try:
        return _speculate.run_chain(_sample._ask_proceed, steps, logger=logger,
                                    label="exec")
    finally:
        _restore_primary()
        for c in to_close:
            with contextlib.suppress(Exception):
                c.close()


def _run_exec_full(sample_conn, query, parameters, *, original_path, threads,
                   memory_limit, logger):
    """v1 con.execute: the query runs on the FULL data directly, at the full
    budget (no sample tiers, no stddev, no estimate, no prompt). Prints what the
    default flow's full-data stage prints. An in-memory connection has no full
    database, so the query runs on it as-is."""
    if not original_path:
        cur = (sample_conn.execute(query, parameters) if parameters is not None
               else sample_conn.execute(query))
        if getattr(sample_conn, "description", None) is None:
            return _sample._ExecResult(None)
        return _sample._ExecResult(cur.df())
    full_conn = _sample._open_full_connection(original_path, threads, memory_limit,
                                              forbid_spill=True)
    try:
        cur = full_conn.cursor()
        _sample._set_progress_bar(cur, False)
        if logger is not None:
            logger.event("exec_start", kind="full")
        try:
            with _ProgressBar(cur):
                t1 = time.perf_counter()
                (cur.execute(query, parameters) if parameters is not None
                 else cur.execute(query))
                df = cur.df() if cur.description is not None else None
                dur = time.perf_counter() - t1
        except Exception as e:
            if _sample._is_spill_error(e):
                print(f"\n{_sample._spill_msg('the full data')}", flush=True)
                return _sample._ExecResult(None)
            raise
        finally:
            with contextlib.suppress(Exception):
                cur.close()
        if logger is not None:
            logger.event("exec_end", kind="full")
        if df is None:
            return _sample._ExecResult(None)
        tier_name = Path(original_path).name
        print(flush=True)
        if _sample._print_results_capped(
            f"Query results on the full data {tier_name} ({len(df)} rows)"
            if len(df) <= _sample._ROW_DISPLAY_CAP
            else f"Query results on the full data {tier_name}",
            df):
            dumped = _sample._dump_full_result(df)
            if dumped:
                print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)
        print(f"Elapsed on the full data: {_sample._fmt_dur(dur)}.", flush=True)
        return _sample._ExecResult(df)
    finally:
        with contextlib.suppress(Exception):
            full_conn.close()


def _exec_tier_stage(tier, tier_conn, query, parameters, memory_limit, threads,
                     kind, logger):
    """The run of one escalation tier as a resumable speculation stage. LARGER
    tier: L1..L5 at an equal /(#large_reps+1) split -- the primary large handle is
    throttled and the large replicas run alongside it (overlap). FULL tier: the
    query alone at the full budget. The primary runs on a fresh cursor of
    ``tier_conn`` per call (an interrupt left pending on a cursor would hit its
    next query); the full-data run shows the Python-drawn ``_ProgressBar`` (held
    back with the rest of the stage's output while it runs speculatively). Returns the
    state dict ``{"df", "dur", "reps", "paths"}``; a stop keeps the replicas that
    finished."""
    paths = ([] if tier["is_full"]
             else _stddev.replica_paths(_stddev._LARGE_REPLICAS_ENV))
    share = len(paths) + 1
    st = {"done": False, "df": None, "dur": None, "reps": {}, "paths": paths,
          "throttled": False}

    def stage(ctl):
        if not tier["is_full"] and share > 1 and not st["throttled"]:
            _stddev._apply_cfg(tier_conn, memory_limit, threads, share)
            st["throttled"] = True
        repl = None
        missing = [p for p in paths if p not in st["reps"]]
        if missing:
            repl = _stddev.ReplicaExecRunner(
                query, parameters, memory_limit, threads,
                env=_stddev._LARGE_REPLICAS_ENV, share=share, paths=missing)
        try:
            with _speculate.interruptible(ctl, repl.close if repl else (lambda: None)):
                if not st["done"]:
                    cur = tier_conn.cursor()
                    _sample._set_progress_bar(cur, False)
                    ctx = _ProgressBar(cur) if tier["is_full"] else contextlib.nullcontext()
                    if logger is not None:
                        logger.event("exec_start", kind=kind)
                    try:
                        with _speculate.interruptible(ctl, cur.interrupt), ctx:
                            t1 = time.perf_counter()
                            df = ((cur.execute(query, parameters) if parameters is not None
                                   else cur.execute(query)).df())
                            dur = time.perf_counter() - t1
                    except Exception:
                        _speculate.check(ctl)
                        raise
                    finally:
                        with contextlib.suppress(Exception):
                            cur.close()
                    if logger is not None:
                        logger.event("exec_end", kind=kind)
                    st.update(done=True, df=df, dur=dur)
                if repl is not None:
                    st["reps"].update(repl.results_by_path())
        except BaseException:
            if repl is not None:
                repl.close()
                st["reps"].update(repl.results_by_path())   # keep the finished ones
            raise
        _speculate.check(ctl)
        return st

    return stage


# ── con.loop (templated sweep) ───────────────────────────────────────────────
def run_passes(conn, prefix, chunks, sql_params, logger=None,
               top_k=None, top_p=None, order_by=None,
               param_keys=None, param_combos=None,
               original_path=None, large_path=None, threads=None, memory_limit=None):
    """con.loop — wrap_pool_pertable variant. See module docstring: the small and
    larger passes each loop over a reservoir SUB-sample (10k / 100k rows) of the
    prefix, and the top-1 stddev runs on the replicas over their own same-size
    sub-sample."""
    trimming_requested = top_k is not None or top_p is not None
    order_cols = None
    top_p_pairs = None
    if trimming_requested:
        if order_by is None:
            raise ValueError(
                "duckloop: top_k / top_p require order_by — pass "
                "order_by=[(column, 'asc'|'desc'), ...].")
        order_cols = _sample._normalize_order_by(order_by)
    elif order_by is not None:
        order_cols = _sample._normalize_order_by(order_by)

    if top_k is not None:
        top_k = float(top_k)
        if not (0 <= top_k < 1):
            raise ValueError(f"duckloop: top_k is a ratio in [0, 1), got {top_k!r}.")
    if top_p is not None:
        top_p_pairs = _sample._normalize_top_p(top_p, order_cols)

    parts = [p for chunk in chunks for p in chunk]
    n_queries = len(parts)
    indexed = _sample._index_chunks(chunks)
    per_q_timeout = _sample._per_query_timeout(n_queries)
    m = _sample._topk_m(top_k, n_queries) if top_k is not None else None

    if logger is not None:
        logger.event("loop_start")

    to_close = []
    tier_scratch = []      # the tier pass's in-memory prefix
    sample_conn = conn
    S = types.SimpleNamespace(scratch=None, tier_conn=None, discarded=[],
                              rest_blank=False, tier_header=False)

    def _report_discards(header, dumped_path):
        idx = sorted(S.discarded)
        n_killed = len(idx)
        if param_combos is not None:
            killed = [param_combos[i] for i in idx if i < len(param_combos)]
            schema = ", ".join(map(str, param_keys)) if param_keys else ""
            head = f"({schema})"
            rows = killed
            cols = list(param_keys) if param_keys else None
        else:
            killed = idx
            head = "query indices"
            rows = [(i,) for i in idx]
            cols = ["query_index"]
        if header:
            print(header, flush=True)
        print(f"{head}: {killed[:_sample._DISCARD_PREVIEW]}", flush=True)
        if n_killed > _sample._DISCARD_PREVIEW:
            dumped_d = _sample._dump_discarded(rows, cols, dumped_path)
            where = (f"the full list of {n_killed} discarded candidates "
                     f"is stored in {dumped_d.path} "
                     f"(~{dumped_d.tokens} tokens, {dumped_d.lines} lines)" if dumped_d
                     else f"({n_killed - _sample._DISCARD_PREVIEW} more, not shown)")
            print(f"... and {n_killed - _sample._DISCARD_PREVIEW} more; {where}",
                  flush=True)

    def _v1_results():
        """v1: the one pass is final -- show its results (ordered by ``order_by``;
        no trimming) and the top-1 stddev across the replicas, then return."""
        result = _sample._finalize(S.combined, order_cols, param_keys, param_combos)
        print(flush=True)
        if _sample._print_results_capped(
            f"Results over the sample ({len(result)} rows returned)"
            if len(result) <= _sample._ROW_DISPLAY_CAP
            else "Results over the sample",
            result,
        ):
            dumped = _sample._dump_full_result(result)
            if dumped:
                print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)
        try:
            top1 = _v1_top1(S.combined)
            primary = (S.combined[S.combined[_sample._QIDX] == top1]
                       .drop(columns=[_sample._QIDX]).reset_index(drop=True))
            if _stddev.numeric_columns(primary):
                reps = _stddev.run_top1_subsampled_on_replicas(
                    prefix, parts[top1], _SMALL_SUBSAMPLE, sql_params,
                    memory_limit=memory_limit, threads=threads)
                line = _stddev.format_line(
                    "the top-1 query", [primary] + reps,
                    ordered=_stddev.is_ordered(parts[top1]), sample_word="")
                if line:
                    print("\n" + line, flush=True)
        except Exception:
            pass
        return _speculate.Done(result)

    def _v1_top1(combined):
        qids = combined[_sample._QIDX]
        if order_cols:
            ranked = _sample._rank(combined, order_cols)
            if ranked is not None and not ranked.empty:
                return int(ranked[_sample._QIDX].iloc[0])
        return int(qids.min())

    # ---- steps (``_speculate.run_chain``: live up to the first prompt, then
    # ---- chained in the background through every remaining step) ----
    def s_first(ctl):
        """Materialize the prefix on the sample, sub-sample to 10k, first batch.
        >1 query: in-memory prefix + reservoir sub-sample + pool (dynamic small-pass
        time limit). 1 query: inline the sub-sampled prefix, run as one batch (no
        table, no pool, no timeout) -- wrap_pool's single-query shortcut."""
        S.sample_path = _sample._database_path(conn)
        S.use_pool = n_queries > 1
        S.eff_sample, S.mat_dur, S.scratch = _prepare_prefix(
            conn, prefix, "sample" if _MODE == "v1" else "estimation", n_queries,
            _SMALL_SUBSAMPLE)
        if S.use_pool:
            _run = functools.partial(_run_pool_mem, scratch=S.scratch)
        else:
            def _run(*a, **k):   # inline path: same 5-tuple contract, no discards
                c, r, e, pq = _sample._run_batches(*a, **k)
                return c, r, e, pq, []
        if _MODE == "v1":
            print(f"\nRunning all {n_queries} queries on the sample...", flush=True)
        else:
            print("\nEstimating the sweep on a sample...", flush=True)
        # v1 / v2: the whole pass in one go (no first-batch stop).
        S.combined, S.ran, S.elapsed, S.per_q, disc0 = _run(
            sample_conn, S.eff_sample, indexed if _MODE in ("v1", "v2") else indexed[:1],
            sql_params, total_queries=n_queries, logger=logger, kind="sample",
        )
        S.discarded += disc0
        if S.combined is None:
            print(flush=True)
            print(
                f"All {S.ran} queries in the first sample batch were killed for "
                f"exceeding the {per_q_timeout:.3g}s per-query limit -- too "
                f"expensive to estimate even on the sample, so no results can be "
                f"produced. Stop.",
                flush=True,
            )
            _report_discards(None, None)
            return _speculate.Done(_pd.DataFrame())
        if _MODE == "v1":
            return _v1_results()
        S.rest = [] if _MODE in ("v2", "v3") else indexed[1:]
        if not S.rest and _MODE != "v3":
            return _speculate.NEXT
        # ---- INTERACTION 1: pause after the first batch ----
        print(flush=True)
        first = _sample._finalize(S.combined, order_cols, param_keys, param_combos)
        _sample._print_results_capped(
            f"Estimated results for the first batch "
            f"({S.ran} of {n_queries} queries)", first)
        if _MODE == "v3":
            # s_summary / s_estimate / s_small_stddev then set up, estimate and
            # ask for ALL queries on the larger sample.
            S.first = first
            return _speculate.NEXT
        avg = S.elapsed / S.ran if S.ran else 0.0
        eta = max(n_queries - S.ran, 0) * avg
        S.rest_state = _PoolState()
        S.ran0, S.elapsed0 = S.ran, S.elapsed

        def on_no():
            print(
                "Stopping after the first batch; its estimated results "
                "(shown above) are returned.",
                flush=True,
            )
            return first

        return _speculate.Prompt(
            f"Finishing the remaining {n_queries - S.ran} queries on the sample "
            f"is estimated at ~{_sample._fmt_dur(eta)} (see the ETA column above). "
            f"Proceed with the rest of the estimation pass? [Y/N]: ",
            on_no, label="loop_rest")

    def s_rest(ctl):
        """The rest of the small pass (resumable pool)."""
        if not S.rest:
            return _speculate.NEXT
        if not S.rest_blank:
            print(flush=True)
            S.rest_blank = True
            _speculate.mark(ctl)
        df_rest, S.ran, S.elapsed, per_q_rest, disc1 = _run_pool_mem(
            sample_conn, S.eff_sample, S.rest, sql_params,
            total_queries=n_queries, logger=logger, kind="sample",
            scratch=S.scratch, start_ran=S.ran0, start_elapsed=S.elapsed0,
            batch_index_offset=1, ctl=ctl, state=S.rest_state)
        S.per_q.update(per_q_rest)
        S.discarded += disc1
        if df_rest is not None:
            S.combined = _pd.concat([S.combined, df_rest], ignore_index=True)
        return _speculate.NEXT

    def s_summary(ctl):
        """Sample pass complete: show all results; survivors; the tier."""
        if _MODE == "v3":
            # Only the first batch ran on the small sample (already shown); EVERY
            # query goes to the larger sample, untrimmed.
            S.sample_results = S.first
            S.survivors, S.trimmed = list(range(n_queries)), False
            return _set_tier()
        S.sample_results = _sample._finalize(S.combined, order_cols, param_keys,
                                             param_combos)
        print(flush=True)
        dumped = None
        if _sample._print_results_capped(
            f"Estimated results for all {n_queries} queries",
            S.sample_results,
        ):
            dumped = _sample._dump_full_result(S.sample_results)
            if dumped:
                print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)
        if S.discarded:
            print(flush=True)
            _report_discards(f"The following candidates were discarded for running "
                             f"longer than {per_q_timeout:.3g}s:",
                             dumped.path if dumped else None)
        if not original_path:
            print(
                "This connection is in-memory; there is no full database to run "
                "on. The estimated results (shown above) are returned.",
                flush=True,
            )
            return _speculate.Done(S.sample_results)
        # ---- survivors after pass 1: top_k INTERSECT top_p ----
        completed = [i for i in range(n_queries) if i not in set(S.discarded)]
        if trimming_requested and _sample._one_row_per_query(S.combined, len(completed)):
            ranked = _sample._rank(S.combined, order_cols)
            selected = _sample._selected_indices(ranked, order_cols, m, top_p_pairs)
            S.survivors = [i for i in ranked[_sample._QIDX].tolist() if i in selected]
            S.trimmed = True
        else:
            S.survivors = completed
            S.trimmed = False
        if not S.survivors:
            print(
                "\nNo query survived trimming (top_k / top_p); nothing to "
                "escalate.",
                flush=True,
            )
            return _speculate.Done(
                S.combined.iloc[0:0].drop(columns=[_sample._QIDX]).reset_index(drop=True))
        return _set_tier()

    def _set_tier():
        # ---- the ONE escalation tier (the larger sample; full only if none staged) ----
        S.small_sidecar = _sample._sidecar_for(S.sample_path)
        if large_path:
            S.tier = {"path": str(large_path), "is_full": False,
                      "sidecar": _sample._sidecar_for(str(large_path)),
                      "where": "larger sample", "target": "a larger sample"}
        else:
            S.tier = {"path": str(original_path), "is_full": True,
                      "sidecar": S.small_sidecar, "where": "full data",
                      "target": "the full data"}
        S.n_run = len(S.survivors)
        S.n_desc = _sample._survivor_desc(S.trimmed, top_k, top_p, S.n_run)
        S.tier_name = Path(S.tier["path"]).name
        S.target = S.tier["target"]
        S.named = f"{S.target} {S.tier_name}" if S.tier["is_full"] else S.target
        return _speculate.NEXT

    def s_estimate(ctl):
        """Estimate the tier pass from the small sample. Both tiers are opened
        READ-ONLY; the larger-sample tier's pooled prefix + sub-sample live in a
        per-call in-memory catalog (_attach_scratch). (The runner stages a larger
        sample at every sf, so the tier is always the larger sample -- the
        full-data branch is a safety fallback for a layout without one.)"""
        tier = S.tier
        if S.tier_conn is None:
            if tier["is_full"]:
                S.tier_conn = _sample._open_full_connection(
                    tier["path"], threads, memory_limit, forbid_spill=True)
            else:
                S.tier_conn = _open_sample(tier["path"], threads, memory_limit)
            to_close.append(S.tier_conn)
        sizes = _sample._tier_sizes(S.small_sidecar, tier["sidecar"], tier["is_full"])
        per_q_est = S.per_q
        if S.use_pool and S.elapsed > 0:
            work = sum(S.per_q.values()) + len(S.discarded) * per_q_timeout
            factor = work / S.elapsed
            if factor > 1:
                per_q_est = {i: t / factor for i, t in S.per_q.items()}
        # v3: only the first batch ran on the small sample. Estimate those queries
        # on the tier, then extrapolate the query part to all N (x N / #measured).
        est_idx = sorted(S.per_q) if _MODE == "v3" else S.survivors
        S.est = _estimate_loop_between(
            sample_conn, S.tier_conn, parts, est_idx, per_q_est, prefix, S.mat_dur,
            sizes, n_rows_s=_SMALL_SUBSAMPLE,
            n_rows_f=None if tier["is_full"] else _LARGE_SUBSAMPLE,   # full tier: unsampled
            inline_s=not S.use_pool)
        if _MODE == "v3" and est_idx and S.est[0] is not None:
            total, est_mat, est_query, mat_spill, query_spill = S.est
            est_query *= S.n_run / len(est_idx)
            S.est = (est_mat + est_query, est_mat, est_query, mat_spill, query_spill)
        _speculate.check(ctl)
        return _speculate.NEXT

    def s_small_stddev(ctl):
        """Cross-sample stddev of the TOP-1 query -- primary value reused from the
        10k loop `combined`; replicas run the top-1 over their OWN 10k reservoir
        sub-sample of the prefix (apples-to-apples), budget split across the
        replicas (/4). Numeric-output gate; never fatal. Then INTERACTION 2."""
        # v3: no stddev at this stop (only the first batch ran on the small sample).
        if _MODE != "v3":
            try:
                _qids = S.combined[_sample._QIDX]
                if order_cols:
                    _ranked_s = _sample._rank(S.combined, order_cols)
                    _top1 = (int(_ranked_s[_sample._QIDX].iloc[0])
                             if _ranked_s is not None and not _ranked_s.empty
                             else int(_qids.min()))
                else:
                    _top1 = int(_qids.min())
                _primary_top1 = (S.combined[S.combined[_sample._QIDX] == _top1]
                                 .drop(columns=[_sample._QIDX]).reset_index(drop=True))
                if _stddev.numeric_columns(_primary_top1):
                    _rep_dfs = _stddev.run_top1_subsampled_on_replicas(
                        prefix, parts[_top1], _SMALL_SUBSAMPLE, sql_params,
                        memory_limit=memory_limit, threads=threads, ctl=ctl)
                    _line = _stddev.format_line(
                        "the top-1 query", [_primary_top1] + _rep_dfs,
                        ordered=_stddev.is_ordered(parts[_top1]))
                    if _line:
                        print("\n" + _line, flush=True)
            except _speculate.Stopped:
                raise
            except Exception:
                pass
        est_total, est_mat, est_query, mat_spill, query_spill = S.est
        spill_note = " (possible disk spill)"

        def on_no():
            print(
                f"Not proceeding to {S.target}; the results shown above are "
                f"returned.",
                flush=True,
            )
            return S.sample_results

        return _speculate.Prompt(
            f"Running {S.n_desc} on {S.named} is estimated at "
            f"{_sample._fmt_est(est_total)} (materialization {_sample._fmt_est(est_mat)}"
            f"{spill_note if mat_spill else ''}, "
            f"query execution {_sample._fmt_est(est_query)}"
            f"{spill_note if query_spill else ''}). "
            f"Proceed to {S.target}? [Y/N]: ",
            on_no, label="loop_tier")

    ts = {"prep": None, "pool": _PoolState(), "out": None, "lrep": None}

    def s_tier(ctl):
        """The tier pass: materialize, pool, larger-sample top-1 stddev
        (resumable)."""
        tier, tier_conn = S.tier, S.tier_conn
        if not S.tier_header:
            print(f"\nRunning {S.n_desc} on {S.named}...", flush=True)
            S.tier_header = True
            _speculate.mark(ctl)
        try:
            if ts["out"] is None:
                if tier["is_full"]:
                    # safety path (no larger sample staged): full data uses
                    # wrap's TEMP + fused batches, no sub-sample. Not resumable; a
                    # fresh cursor per call (TEMP tables + a pending interrupt stay
                    # on it).
                    cur = tier_conn.cursor()
                    _sample._set_progress_bar(cur, False)
                    try:
                        with _speculate.interruptible(ctl, cur.interrupt), _ProgressBar(cur):
                            combined_t, _pq, _mt = _sample._run_survivor_batches(
                                cur, prefix, S.survivors, parts, sql_params,
                                logger=logger, kind="full", where=tier["where"])
                    except Exception:
                        _speculate.check(ctl)
                        raise
                    finally:
                        with contextlib.suppress(Exception):
                            cur.close()
                    _speculate.check(ctl)
                    ts["out"] = (combined_t, [])
                else:
                    if ts["prep"] is None:         # (re)materialize the prefix
                        prep = _prepare_prefix(tier_conn, prefix, tier["where"], S.n_run,
                                               _LARGE_SUBSAMPLE, ctl=ctl)
                        ts["prep"] = prep
                        if prep[2] is not None:
                            tier_scratch.append(prep[2])
                        _speculate.mark(ctl)
                    eff_t, _mat_t, scr = ts["prep"]
                    indexed_t = _sample._index_survivors(S.survivors, parts)
                    if scr is None:   # single survivor -> inline, one batch, no pool
                        cur = tier_conn.cursor()
                        _sample._set_progress_bar(cur, False)
                        try:
                            with _speculate.interruptible(ctl, cur.interrupt):
                                combined_t, _ran, _el, _pq = _sample._run_batches(
                                    cur, eff_t, indexed_t, sql_params,
                                    total_queries=S.n_run, logger=logger, kind="large")
                        except Exception:
                            _speculate.check(ctl)
                            raise
                        finally:
                            with contextlib.suppress(Exception):
                                cur.close()
                        _speculate.check(ctl)
                        disc_t = []
                    else:
                        combined_t, _ran, _el, _pq, disc_t = _run_pool_mem(
                            tier_conn, eff_t, indexed_t, sql_params, total_queries=S.n_run,
                            logger=logger, kind="large", scratch=scr,
                            timeout=_LARGE_TIER_TIMEOUT_S, ctl=ctl, state=ts["pool"])
                    ts["out"] = (combined_t, disc_t)
        except _speculate.Stopped:
            raise
        except Exception as e:
            if _sample._is_spill_error(e):
                where = "the full data" if tier["is_full"] else "the larger sample"
                print(f"\n{_sample._spill_msg(where)}", flush=True)
                return _speculate.Done(S.sample_results)
            raise
        combined_t = ts["out"][0]
        # Larger-sample stddev (the terminal tier): re-rank, reuse the large
        # top-1 primary (100k sub-sample), run the top-1 on the large replicas
        # over their own 100k reservoir sub-sample. Nothing on the full tier.
        if ts["lrep"] is None:
            lrep = ()
            if not tier["is_full"] and combined_t is not None:
                try:
                    _lqids = combined_t[_sample._QIDX]
                    if order_cols:
                        _lranked = _sample._rank(combined_t, order_cols)
                        _ltop1 = (int(_lranked[_sample._QIDX].iloc[0])
                                  if _lranked is not None and not _lranked.empty
                                  else int(_lqids.min()))
                    else:
                        _ltop1 = int(_lqids.min())
                    _lprimary = (combined_t[combined_t[_sample._QIDX] == _ltop1]
                                 .drop(columns=[_sample._QIDX]).reset_index(drop=True))
                    if _stddev.numeric_columns(_lprimary):
                        _reps = _stddev.run_top1_subsampled_on_replicas(
                            prefix, parts[_ltop1], _LARGE_SUBSAMPLE, sql_params,
                            memory_limit=memory_limit, threads=threads,
                            env=_stddev._LARGE_REPLICAS_ENV, ctl=ctl)
                        lrep = (_ltop1, _lprimary, _reps)
                except _speculate.Stopped:
                    raise
                except Exception:
                    lrep = ()
            ts["lrep"] = lrep
        return _speculate.NEXT

    def s_tier_results(ctl):
        """Show the tier pass's results and its stddev line."""
        combined_tier, disc_tier = ts["out"]
        if combined_tier is None:
            print(
                "\nEvery surviving query was killed on the larger sample for "
                "exceeding the per-query limit; the small-sample results (shown "
                "above) are returned.",
                flush=True,
            )
            return _speculate.Done(S.sample_results)
        completed_large = [i for i in S.survivors if i not in set(disc_tier)]
        if S.trimmed and _sample._one_row_per_query(combined_tier, len(completed_large)):
            ranked_final = _sample._rank(combined_tier, order_cols)
            final_sel = _sample._selected_indices(ranked_final, order_cols, m, top_p_pairs)
            result = ranked_final[ranked_final[_sample._QIDX].isin(final_sel)].reset_index(drop=True)
            tracker = _sample._candidate_tracker(result[_sample._QIDX].tolist(), param_keys, param_combos)
            result = result.drop(columns=[_sample._QIDX]).reset_index(drop=True)
            if tracker is not None:
                result = _pd.concat([tracker, result], axis=1)
        else:
            result = _sample._finalize(combined_tier, order_cols, param_keys, param_combos)
        print(flush=True)
        where_label = (f"the full data {S.tier_name}" if S.tier["is_full"]
                       else "a larger sample")
        if _sample._print_results_capped(
            f"Results over {where_label} ({len(result)} rows returned)"
            if len(result) <= _sample._ROW_DISPLAY_CAP
            else f"Results over {where_label}",
            result,
        ):
            dumped = _sample._dump_full_result(result)
            if dumped:
                print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)
        # Larger-sample stddev (computed in the tier step, printed here).
        if ts["lrep"]:
            try:
                _ltop1, _lprimary, _lrep = ts["lrep"]
                _lline = _stddev.format_line(
                    "the top-1 query", [_lprimary] + _lrep,
                    ordered=_stddev.is_ordered(parts[_ltop1]), sample_word="larger")
                if _lline:
                    print("\n" + _lline, flush=True)
            except Exception:
                pass
        return _speculate.Done(result)

    try:
        return _speculate.run_chain(
            _sample._ask_proceed,
            [s_first, s_rest, s_summary, s_estimate, s_small_stddev, s_tier,
             s_tier_results],
            logger=logger, label="loop")
    except Exception as e:
        if _sample._is_spill_error(e):
            print(f"\n{_sample._spill_msg('the small sample')}", flush=True)
            return _pd.DataFrame()
        raise
    finally:
        _detach_scratch(conn, S.scratch)
        for scr in tier_scratch:
            _detach_scratch(S.tier_conn, scr)
        for c in to_close:
            with contextlib.suppress(Exception):
                c.close()
        if logger is not None:
            logger.event("loop_end")


# ── install the variant entry points ─────────────────────────────────────────
_sample.run_exec = run_exec
_sample.run_passes = run_passes
