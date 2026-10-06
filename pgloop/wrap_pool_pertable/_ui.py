"""Display / prompt / result-file helpers for pgloop (engine-neutral).

Copied VERBATIM from ``duckloop_variants/loop_sample_db/wrap_pool/_sample.py``
(duration formatting, the [Y/N] proceed prompt, the capped result display + CSV
dump, the cursor-like ``_ExecResult``, ``order_by`` / ``top_p`` validation, the
progress-print interval, the pool constants and the per-query timeout). None of
it touches a database, so it is shared unchanged by the PostgreSQL variant.
"""
from __future__ import annotations

import math
import os
import time
from collections import namedtuple

import pandas as _pd



# Synthetic column tagging each result row with the index of the query that
# produced it, so a batch's ``UNION ALL`` rows stay attributable to queries
# (needed to rank / select). Dropped before the result is returned.
_QIDX = "__dl_qidx__"



# ── duration formatting ─────────────────────────────────────────────────────

def _fmt_dur(seconds):
    """Human-readable duration: ms / s / min / hr."""
    if seconds < 1:
        return f"{seconds * 1000:.1f} ms"
    if seconds < 60:
        return f"{seconds:.2f} s"
    if seconds < 3600:
        return f"{seconds / 60:.2f} min"
    return f"{seconds / 3600:.2f} hr"


# ── interaction: display, estimate (placeholder), and the proceed prompt ─────

def _fmt_est(seconds):
    """Format an estimate component that may be ``None`` (couldn't estimate)."""
    return "n/a" if seconds is None else _fmt_dur(seconds)




def _ask_proceed(question):
    """Print ``question`` and block on stdin for a yes/no answer. Returns ``True``
    only for an explicit yes; EOF / no input / anything else is ``False`` (do not
    proceed), so the full data is never touched without an explicit yes.

    A blank line is printed first, separating the results shown above from this
    interaction prompt."""
    print(flush=True)  # separator: results block -> interaction prompt
    try:
        answer = input(question)
    except EOFError:
        print("(no input available; treating as 'N' — not proceeding.)", flush=True)
        return False
    except Exception:
        return False
    return answer.strip().lower() in ("y", "yes")


def _print_results(title, df):
    """Print a labelled result frame in FULL — every row and every cell, no
    truncation — so the caller sees the complete results before deciding whether
    to proceed. ``max_rows=None`` keeps all rows; ``max_colwidth=None`` keeps
    long cell values (e.g. multi-attribute determinant strings) uncut."""
    print(f"{title}:", flush=True)
    print(df.to_string(index=False, max_rows=None, max_colwidth=None), flush=True)


# A loop can produce thousands of rows; printing them all overflows the caller's
# tool-output token budget, which then blind-truncates the middle. So loop result
# displays are capped to the top rows (``df`` is already ordered by order_by, so
# these are the top-ranked ones); the full result is still RETURNED by the call.
# Task-specific via DUCKLOOP_ROW_CAP (set by the runner from the task name):
# default 100, 50 for habitual_returner_discovery.
_ROW_DISPLAY_CAP = int(os.environ.get("DUCKLOOP_ROW_CAP") or 100)

# On-screen output budget for the result table. codex truncates exec output at a
# ~10 KiB BYTE cap (not the nominal 10k-token budget), so we size the RENDERED
# table in UTF-8 BYTES and keep it under a fraction of that cap (0.75 by default)
# to leave room for the surrounding log lines + [Y/N] prompt + estimation error.
# Both are env-tunable.
_OUTPUT_BYTE_CAP = int(os.environ.get("DUCKLOOP_OUTPUT_BYTE_CAP") or 10240)           # ~10 KiB
_DISPLAY_BYTE_BUDGET = int(os.environ.get("DUCKLOOP_DISPLAY_BYTE_BUDGET")
                           or round(0.75 * _OUTPUT_BYTE_CAP))                         # ~7.5 KiB
# Max leading elements shown per non-atomic (list/struct/map) cell. The adaptive
# display searches k in [1, _MAX_CELL_ELEMS]; a cell with <= k elements prints in
# full. Atomic and string cells are ALWAYS shown in full.
_MAX_CELL_ELEMS = 16


def _print_results_capped(title, df, cap=_ROW_DISPLAY_CAP):
    """Display the result within the on-screen byte budget (``_DISPLAY_BYTE_BUDGET``).

    Shows at most ``cap`` rows and, when a full render would overflow the budget,
    shrinks each NON-ATOMIC cell (list/array/struct/map) to its first ``k``
    elements (k in [1, _MAX_CELL_ELEMS]); if even k=1 for ``cap`` rows overflows,
    fewer rows are shown instead. Atomic and string cells are always shown in
    full. Returns ``True`` if anything was hidden (fewer rows than ``df``, or any
    cell truncated) so the caller can spill the full result to CSV. The query's
    returned DataFrame is never modified."""
    total = len(df)
    n = min(cap, total)
    if n == 0:
        print(f"{title}:", flush=True)
        print(df.to_string(index=False, max_rows=None, max_colwidth=None), flush=True)
        return False
    sizer = _RowSizer(df, n)
    rows, k = _plan_display(sizer, n, _DISPLAY_BYTE_BUDGET)
    # Render the chosen (rows, k) — non-atomic cells rendered by us (k=0 => full)
    # so the text matches what we budgeted and numpy/pandas never silently
    # abbreviates an array cell — then VERIFY against the actual byte length and
    # trim rows if the width estimate under-shot (padding variance), so the
    # printed table never exceeds the byte budget.
    def _render(nrows):
        d = df.head(nrows)
        if sizer.has_nonatomic:
            d = d.copy()
            for col, kind in sizer.kinds.items():
                if kind == "nonatomic":
                    d[col] = [_render_cell(v, k) for v in d[col]]
        return d.to_string(index=False, max_rows=None, max_colwidth=None)
    body = _render(rows)
    while rows > 1 and len(body.encode("utf-8")) > _DISPLAY_BYTE_BUDGET:
        shrink = rows * _DISPLAY_BYTE_BUDGET // max(1, len(body.encode("utf-8")))
        rows = max(1, min(shrink, rows - 1))
        body = _render(rows)
    cell_trunc = k > 0 and sizer.has_nonatomic
    truncated = (rows < total) or cell_trunc
    notes = []
    if rows < total:
        notes.append(f"first {rows} of {total} rows")
    if cell_trunc:
        notes.append(f"first {k} of each list/struct column")
    print(f"{title} (showing {', '.join(notes)}):" if notes else f"{title}:", flush=True)
    print(body, flush=True)
    return truncated


# When a result has MORE rows than the on-screen cap (``_ROW_DISPLAY_CAP``), the
# FULL (uncapped) result is also written to a CSV in the agent's workspace (cwd =
# work/) and a pointer line is printed after the capped table — so the CSV appears
# exactly when the display is truncated. The on-screen output is unchanged.


_TOKENIZER = None


def _count_tokens(text: str) -> int:
    """Approximate token count of ``text`` using the ``o200k_base`` encoding —
    the tokenizer the codex harness uses for the GPT-4o/5 model family — so the
    figure matches how codex counts tool-output tokens. For a large CSV the count
    is extrapolated from a fixed-size prefix (rows are homogeneous) to bound the
    cost. Falls back to a ~4-chars/token estimate if ``tiktoken`` is unavailable."""
    global _TOKENIZER
    if _TOKENIZER is None:
        try:
            import tiktoken
            _TOKENIZER = tiktoken.get_encoding("o200k_base")
        except Exception:
            _TOKENIZER = False
    if _TOKENIZER:
        try:
            _SAMPLE = 2_000_000
            if len(text) > _SAMPLE:
                n = len(_TOKENIZER.encode(text[:_SAMPLE], disallowed_special=()))
                return round(n * len(text) / _SAMPLE)
            return len(_TOKENIZER.encode(text, disallowed_special=()))
        except Exception:
            pass
    return max(1, len(text) // 4)


# A dumped CSV: its filename plus the token count (o200k_base) and physical line
# count of its content, so callers can tell the agent how large the full result
# is — "stored in <csv> (~N tokens, M lines)".
_Dump = namedtuple("_Dump", ["path", "tokens", "lines"])


# ── adaptive result display (token-budgeted, first-k for non-atomic cells) ──────
def _is_ensemble(v):
    """A non-atomic cell: an ordered sequence (LIST/ARRAY -> list/tuple/ndarray)
    or a key-value map (STRUCT/MAP -> dict). Excludes str/bytes (their own class)."""
    if isinstance(v, (str, bytes, bytearray)):
        return False
    if isinstance(v, (list, tuple, set, dict)):
        return True
    return hasattr(v, "__len__") and hasattr(v, "__iter__")  # e.g. numpy.ndarray


def _render_cell(v, k):
    """Render a cell showing the first ``k`` elements of a non-atomic value
    (``k == 0`` => all), with a ``… (+M)`` marker when truncated. Atomic/string
    values render in full via ``str``."""
    if v is None:
        return ""
    if not _is_ensemble(v):
        return str(v)
    if isinstance(v, dict):
        items = list(v.items()); m = len(items)
        show = items if k == 0 else items[:min(k, m)]
        more = m - len(show)
        body = ", ".join(f"{a}: {b}" for a, b in show)
        return "{" + body + (f", … (+{more})" if more else "") + "}"
    seq = list(v); m = len(seq)
    show = seq if k == 0 else seq[:min(k, m)]
    more = m - len(show)
    body = ", ".join(str(e) for e in show)
    return "[" + body + (f", … (+{more})" if more else "") + "]"


def _classify_columns(df):
    """Map each column to 'atomic' | 'string' | 'nonatomic' from its first
    non-null cell (all rows of a column share a DuckDB type)."""
    kinds = {}
    for col in df.columns:
        cell = None
        for v in df[col]:
            if v is None or (isinstance(v, float) and math.isnan(v)):
                continue
            cell = v
            break
        if _is_ensemble(cell):
            kinds[col] = "nonatomic"
        elif isinstance(cell, (str, bytes, bytearray)):
            kinds[col] = "string"
        else:
            kinds[col] = "atomic"
    return kinds


def _cell_bytes(v, k):
    """UTF-8 byte length of a rendered cell — codex caps exec output on BYTES."""
    return len(_render_cell(v, k).encode("utf-8"))


class _RowSizer:
    """Sizes the rendered table in UTF-8 BYTES (codex caps exec output at ~10 KiB).
    Models pandas' column padding: every cell in a column renders at that column's
    WIDEST cell, so a rendered row's byte-width is constant = sum of per-column max
    widths. Per-column max widths are precomputed once; ``row_width(k)`` is
    O(#columns). ``k`` = leading elements shown per non-atomic cell."""

    def __init__(self, df, n):
        self.n = n
        self.kinds = _classify_columns(df)
        self.has_nonatomic = any(v == "nonatomic" for v in self.kinds.values())
        head = df.head(n)
        self._atomic = {}   # col -> max byte-width
        self._string = {}   # col -> max byte-width
        self._nonat = {}    # col -> {k: max byte-width}
        for col in df.columns:
            vals = list(head[col])
            hdr = len(str(col).encode("utf-8"))          # the header cell's width
            kind = self.kinds[col]
            if kind == "atomic":
                self._atomic[col] = max([hdr] + [_cell_bytes(v, 0) for v in vals])
            elif kind == "string":
                self._string[col] = max([hdr] + [_cell_bytes(v, 0) for v in vals])
            else:
                self._nonat[col] = {kk: max([hdr] + [_cell_bytes(v, kk) for v in vals])
                                    for kk in range(0, _MAX_CELL_ELEMS + 1)}
        self._ncols = len(df.columns)

    def row_width(self, k):
        """Rendered byte-width of ONE row at cell-truncation ``k`` (constant across
        rows due to column padding), incl. ~2 separator bytes per column gap."""
        w = sum(self._atomic.values()) + sum(self._string.values())
        for d in self._nonat.values():
            w += d[k if k <= _MAX_CELL_ELEMS else _MAX_CELL_ELEMS]
        return w + 2 * self._ncols + 1

    def total(self, n_rows, k):
        return (n_rows + 1) * self.row_width(k)          # + 1 header row


def _plan_display(sizer, n_rows, budget):
    """Return (rows_to_show, k): keep all n_rows with full cells if they fit; else
    shrink non-atomic cells to the largest k in [1, _MAX_CELL_ELEMS] that fits;
    else (even k=1 overflows) show fewer rows at k=1. Rows all cost the same
    rendered width, so the row count is a division. A render-and-verify pass in
    the caller corrects any residual estimate error."""
    if n_rows == 0:
        return 0, 0
    if sizer.total(n_rows, 0) <= budget:
        return n_rows, 0
    if sizer.total(n_rows, 1) > budget:
        rows = max(1, budget // sizer.row_width(1) - 1)   # -1 for the header row
        return min(rows, n_rows), 1
    lo, hi, best = 1, _MAX_CELL_ELEMS, 1     # largest k in [1, MAX] with total <= budget
    while lo <= hi:
        mid = (lo + hi) // 2
        if sizer.total(n_rows, mid) <= budget:
            best = mid; lo = mid + 1
        else:
            hi = mid - 1
    return n_rows, best


def _write_csv_claiming(df, base, text=None):
    """Write ``df`` (or the pre-rendered CSV ``text``, when given) to
    ``<base>.csv`` in the current working directory (the agent's ``work/``),
    claiming the name atomically (``O_EXCL``, so two writers that hit the same
    name — even in different processes — never write to the same file; the loser
    falls through to the next ``_N`` suffix). Returns the filename, or ``None`` on
    any write error (so a failed dump never breaks the sweep)."""
    try:
        candidate = f"{base}.csv"
        n = 2
        while True:
            try:
                fd = os.open(candidate, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
                break
            except FileExistsError:
                candidate = f"{base}_{n}.csv"
                n += 1
        with os.fdopen(fd, "w", newline="") as fh:
            if text is not None:
                fh.write(text)
            else:
                df.to_csv(fh, index=False)
        return candidate
    except Exception:
        return None


def _dump_full_result(df, n_batches=None):
    """Write the FULL (uncapped) result to an ``<HHMMSS>.csv`` file in the current
    working directory (the agent's ``work/``) and return a ``_Dump`` (its filename
    + the token count and line count of the CSV content), or ``None`` on error.
    Called by the display path exactly when the on-screen table was truncated
    (fewer rows and/or shrunk cells), so the full result is always recoverable.
    ``n_batches`` is accepted but unused. The filename is the wall-clock time
    (hour/minute/second)."""
    if df is None:
        return None
    csv_text = df.to_csv(index=False)
    path = _write_csv_claiming(df, time.strftime("%H%M%S"), text=csv_text)
    return _Dump(path, _count_tokens(csv_text), csv_text.count("\n")) if path is not None else None


def _dump_discarded(rows, cols, results_csv):
    """Write ALL timed-out (discarded) candidates ``rows`` (columns ``cols``) to a
    CSV, so the console preview can show only the first few. Named after the
    sweep's results CSV with a ``_discarded`` suffix (``<results>_discarded.csv``),
    or a fresh ``<HHMMSS>_discarded.csv`` (same naming rule) when the results were
    small enough not to be dumped. Returns a ``_Dump`` (filename + the token count
    of the CSV content), or ``None`` on error."""
    try:
        df = _pd.DataFrame(list(rows), columns=cols)
        base = (results_csv[:-len(".csv")] if results_csv and results_csv.endswith(".csv")
                else time.strftime("%H%M%S")) + "_discarded"
        csv_text = df.to_csv(index=False)
        path = _write_csv_claiming(df, base, text=csv_text)
        return _Dump(path, _count_tokens(csv_text), csv_text.count("\n")) if path is not None else None
    except Exception:
        return None


_Column = namedtuple("Column", "name type_code display_size internal_size "
                                "precision scale null_ok")


class _ExecResult:
    """A minimal, duckdb-cursor-like holder for the DataFrame chosen by an
    interactive ``con.execute`` (sample result, or full result if the caller
    proceeded). Supports the common fetch methods so ``con.execute(q).df()`` /
    ``.fetchall()`` / ``.fetchone()`` keep working. ``df`` is ``None`` for a
    statement with no result set (e.g. DDL)."""

    def __init__(self, df):
        self._df = df
        self._rows = None
        self._pos = 0

    def df(self):
        return self._df

    fetchdf = df
    fetch_df = df

    # pgloop: the DB-API (psycopg) cursor attributes, derived from the frame.
    @property
    def description(self):
        """One ``Column`` per result column (``.name`` / index 0 = the name),
        ``None`` for a statement with no result set."""
        if self._df is None:
            return None
        return [_Column(str(c), None, None, None, None, None, None)
                for c in self._df.columns]

    @property
    def rowcount(self):
        return -1 if self._df is None else len(self._df)

    def _materialize_rows(self):
        if self._rows is None:
            self._rows = ([] if self._df is None
                          else list(self._df.itertuples(index=False, name=None)))
        return self._rows

    def fetchall(self):
        rows = self._materialize_rows()
        out = rows[self._pos:]
        self._pos = len(rows)
        return out

    def fetchone(self):
        rows = self._materialize_rows()
        if self._pos < len(rows):
            r = rows[self._pos]
            self._pos += 1
            return r
        return None

    def fetchmany(self, size=1):
        rows = self._materialize_rows()
        chunk = rows[self._pos:self._pos + size]
        self._pos += len(chunk)
        return chunk

    def __iter__(self):
        return iter(self._materialize_rows())



# ── order_by / top_p validation ─────────────────────────────────────────────

def _normalize_order_by(order_by):
    """Validate/normalize ``order_by`` into ``(col, "asc"|"desc")`` pairs."""
    if not order_by:
        raise ValueError(
            "duckloop: order_by must be a non-empty list of "
            "(column, 'asc'|'desc') pairs."
        )
    norm = []
    for item in order_by:
        if isinstance(item, str):
            col, direction = item, "asc"
        else:
            seq = tuple(item)
            col = seq[0]
            direction = seq[1] if len(seq) > 1 else "asc"
        direction = str(direction).strip().lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"duckloop: order_by direction must be 'asc' or 'desc', "
                f"got {direction!r} for column {col!r}."
            )
        norm.append((str(col), direction))
    return norm


def _normalize_top_p(top_p, order_cols):
    """Validate/normalize ``top_p`` into an ordered list of ``(col, threshold)``
    and check every column also appears in ``order_by``."""
    if not top_p:
        raise ValueError(
            "duckloop: top_p must be a non-empty list of (column, threshold) "
            "pairs when set."
        )
    order_names = {c for c, _ in order_cols}
    pairs = []
    for item in top_p:
        seq = tuple(item)
        if len(seq) != 2:
            raise ValueError(
                f"duckloop: each top_p entry must be a (column, threshold) "
                f"pair, got {item!r}."
            )
        col, threshold = str(seq[0]), seq[1]
        if col not in order_names:
            raise ValueError(
                f"duckloop: top_p column {col!r} is not in order_by "
                f"{sorted(order_names)}; every top_p column must appear in "
                f"order_by."
            )
        pairs.append((col, threshold))
    return pairs



# The batched progress table (done/elapsed/avg/ETA) is throttled to at most one
# row per this many seconds, so a many-thousand-batch sweep doesn't flood the
# caller's output (which truncates, hiding the final results). The last batch of
# each pass always prints, so completion is shown immediately.
_PROGRESS_PRINT_INTERVAL_S = 10.0


# ── wrap_pool: regular prefix table + worker pool with a per-query timeout ─────
# The prefix is materialized as a REGULAR table (column stats -> filter-then-join,
# not the stats-less TEMP table's join-then-filter fan-out) directly in the
# read-WRITE sample connection, so the pool's sibling cursors all see it (a TEMP
# table is per-connection). Parts run INDIVIDUALLY across a cursor pool, each with
# a per-query timeout: a query that overruns is interrupted and DISCARDED — these
# are the low-NDV dimension-key self-joins (join on ~17-value keys -> near-Cartesian
# blow-up) that dominate the runtime and carry the least analytic signal. Applies
# to the SMALL sample pass only; the larger/full tiers keep wrap's TEMP+batched path.
_POOL_WORKERS = 8
# The small-sample pass is bounded to _SMALL_PASS_LIMIT seconds via a DYNAMIC
# per-query timeout: worst case (every query runs to the limit) the pooled makespan
# is n_queries * timeout / workers, so  timeout = _SMALL_PASS_LIMIT * workers /
# n_queries. Most queries finish in ms, so the real pass is far under the cap; the
# timeout only kills the low-NDV dimension-key blow-ups. (Watch: for very large
# sweeps this can drop below ~2 s — the point where meaningful customer-key queries
# start getting clipped under pool contention.)
_SMALL_PASS_LIMIT = 200.0

# How many discarded (timed-out) candidates to print inline; when there are MORE
# than this, the full list is written to a ``_discarded.csv`` instead.
_DISCARD_PREVIEW = 1


def _per_query_timeout(n_queries, workers=_POOL_WORKERS):
    """Per-query timeout that keeps the pooled small pass within _SMALL_PASS_LIMIT."""
    return _SMALL_PASS_LIMIT * workers / max(int(n_queries), 1)
