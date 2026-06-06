"""Generate a duckloop README tailored to an active configuration.

``runner.build_duckloop_package`` returns an ``active`` dict describing
which variants and primitives were assembled into the agent's project
directory. ``generate_readme(active)`` produces a README that documents
ONLY the methods that exist in that package.

The README is a USAGE MANUAL: every section tells the agent how to use
``loop`` to sweep *correctly and efficiently*, not how the library works
internally. Its spine is the four efficiency "levers" — **materialization**,
**parallelism**, **sampling**, and **streaming** — and each is emitted only
when the matching variant is active:

  * ``materialize`` — ``temp_table`` / ``perm_table`` add the
                       **Materialization** lever (reuse expensive work via
                       ``prefix``); the two differ only in table lifetime.
  * ``parallel``    — ``batched`` adds the **Parallelism** lever (plan the
                       whole query set and run it in one wide ``loop``).
  * ``sample``      — ``multi_ratio`` / ``tunable_ratio`` / ``direct_ratio``
                       make ``loop`` a streaming generator and add the
                       **Sampling** + **Streaming** levers. ``tunable_ratio``
                       and ``direct_ratio`` also document the ``sample_ratio``
                       knob (``tunable_ratio`` runs a ``0.1`` preview pass
                       first; ``direct_ratio`` runs a single pass at
                       ``sample_ratio``). All sampling variants print live
                       progress estimates (per-pass start/end plus a ~15s
                       heartbeat with throughput and ETA), documented in the
                       Streaming lever.
  * ``trim``        — ``topk`` adds the **Trimming** lever (return only the
                       top-`k` queries by an ``order_by``, pruned on a 1%
                       sample first) and documents the ``top_k`` / ``order_by``
                       knobs. ``loop`` returns a single DataFrame, so trim
                       suppresses the sampling/streaming docs when both axes
                       are selected (it overrides ``run_passes`` / ``loop``).
  * ``primitives``  — ``fd`` adds the ``search_attributes`` section and the
                       cross-table ``source`` example.

When any lever is active, a config-aware "Using duckloop efficiently"
recap section lists the matching tips.
"""
from __future__ import annotations

import textwrap


# ── helpers ────────────────────────────────────────────────────────────────────

def _join(*parts: str) -> str:
    """Join non-empty parts with blank lines, stripping leading/trailing blanks."""
    return "\n\n".join(p.strip("\n") for p in parts if p and p.strip())


def _fill(text: str) -> str:
    """Soft-wrap a prose paragraph to match the README's hand-wrapped width.

    Used for paragraphs whose wording is assembled from the active config
    (so they can't be stored pre-wrapped). Hyphenated terms and inline-code
    spans are never split.
    """
    return textwrap.fill(
        " ".join(text.split()),
        width=72,
        break_on_hyphens=False,
        break_long_words=False,
    )


def _oxford(items: list[str], conj: str = "and") -> str:
    """Join with an Oxford comma: ``[a, b, c] -> "a, b, and c"``."""
    items = list(items)
    if len(items) == 1:
        return items[0]
    if len(items) == 2:
        return f"{items[0]} {conj} {items[1]}"
    return ", ".join(items[:-1]) + f", {conj} {items[-1]}"


_NUM_WORDS = {1: "one", 2: "two", 3: "three", 4: "four"}


def _flags(active: dict) -> dict:
    """Decode an ``active`` dict into convenient booleans."""
    primitives = [p for p in (active.get("primitives") or []) if p != "none"]
    materialize = active.get("materialize", "dumb")
    sample = active.get("sample", "dumb")
    # The ``trim`` axis replaces ``run_passes`` / ``loop`` outright, and is
    # applied after ``sample`` so it wins when both are selected. When trim
    # is active, ``loop`` returns a single DataFrame (NOT a streaming
    # generator), so the sampling/streaming docs must be suppressed.
    has_trim = active.get("trim", "dumb") == "topk"
    has_sample = (not has_trim) and sample in ("multi_ratio", "tunable_ratio", "direct_ratio")
    return {
        "has_fd":      "fd" in primitives,
        "has_batched": active.get("parallel", "dumb") == "batched",
        "is_temp":     materialize == "temp_table",
        "is_perm":     materialize == "perm_table",
        # All sampling variants stream ``(ratio, df)``. ``tunable_ratio``
        # and ``direct_ratio`` additionally expose a ``sample_ratio`` knob
        # on ``loop`` (``has_sample_ratio``); ``tunable_ratio`` runs a
        # ``0.1`` preview pass before the requested ratio (``preview``);
        # ``direct_ratio`` runs exactly one pass (``single_pass``).
        "has_sample":       has_sample,
        "has_sample_ratio": has_sample and sample in ("tunable_ratio", "direct_ratio"),
        "preview":          has_sample and sample == "tunable_ratio",
        "single_pass":      has_sample and sample == "direct_ratio",
        # The ``trim`` axis exposes ``top_k`` / ``order_by`` on ``loop`` and
        # returns only the top-k queries' rows as a single DataFrame.
        "has_trim":         has_trim,
    }


def _levers(f: dict) -> list[str]:
    """The active efficiency levers, in display order."""
    levers: list[str] = []
    if f["is_temp"] or f["is_perm"]:
        levers.append("materialization")
    if f["has_batched"]:
        levers.append("parallelism")
    if f["has_sample"]:
        levers.append("sampling")
        levers.append("streaming")
    if f["has_trim"]:
        levers.append("trimming")
    return levers


def _loop_call(has_sample: bool, args_block: str) -> str:
    """Render a fenced ``con.loop(...)`` example.

    ``args_block`` is the lines between ``con.loop(`` and the closing
    paren (each already ending in a newline). When sampling is active
    ``loop`` returns a generator, so the call is shown being iterated;
    otherwise it is assigned to a single DataFrame.
    """
    if has_sample:
        return (
            "```python\n"
            "for ratio, df in con.loop(\n"
            f"{args_block}"
            "):\n"
            "    ...        # each (ratio, df) is one result slice\n"
            "```"
        )
    return (
        "```python\n"
        "df = con.loop(\n"
        f"{args_block}"
        ")\n"
        "```"
    )


# ── section: header (intro + levers + method table + forwarding) ────────────────

def _header(f: dict, optimized: bool, levers: list[str]) -> str:
    has_fd = f["has_fd"]

    intro = (
        "A drop-in wrapper around [`duckdb`](https://duckdb.org/) for the\n"
        "\"run the same query shape many times\" pattern. Whenever you would otherwise write a\n"
        "Python loop that builds SQL strings and calls `con.execute` once per\n"
        "combination, call **`con.loop`** instead: describe the sweep once and\n"
        "duckloop runs the whole thing for you"
    )
    if optimized:
        n = len(levers)
        word = _NUM_WORDS[n]
        plural = "lever" if n == 1 else "levers"
        intro += f", with {word} efficiency {plural} built\nin."
    else:
        intro += "."
    if has_fd:
        intro += (
            " It also adds `search_attributes`, a functional-dependency\n"
            "sweep builder for exploratory schema analysis."
        )

    # ── levers headline + bullets ──
    levers_block = ""
    if optimized:
        n = len(levers)
        word = _NUM_WORDS[n].capitalize()
        plural = "lever" if n == 1 else "levers"
        them = "it" if n == 1 else "them"
        bullets = {
            "materialization": (
                "* **Materialization** — compute a shared subquery (a big join, a "
                "heavy aggregation) **once** and have every iteration reuse it, "
                "instead of recomputing it per query. (Only inside `loop`; plain "
                "`con.execute` does not auto-materialize.)"
            ),
            "parallelism": (
                "* **Parallelism** — hand the *entire* set of queries to a single "
                "`loop` call so DuckDB runs them together as parallel batches, "
                "instead of one-at-a-time round-trips."
            ),
            "sampling": (
                "* **Sampling** — run the sweep on a small fraction of the data "
                "first for a fast, approximate answer, long before a full scan "
                "would finish."
            ),
            "streaming": (
                "* **Streaming** — each result is returned and printed the instant "
                "it is computed, with live progress and ETA, so you can act on "
                "early results (and stop the sweep) without waiting for it to "
                "finish."
            ),
            "trimming": (
                "* **Trimming** — when you only want the best few queries, pass "
                "`top_k`/`order_by` to `loop` instead of fetching every result "
                "and ranking it yourself in Python; `loop` prunes on a cheap "
                "sample so the full scan runs only for the survivors."
            ),
        }
        levers_block = (
            f"**{word} {plural} to make a large sweep cheap — reach for {them}, "
            "not a hand-written loop:**\n\n"
            + "\n".join(bullets[name] for name in levers)
        )

    # ── method table ──
    if f["has_trim"]:
        loop_cell = (
            "Render `template` once per element of a list / cartesian product "
            "and return the rows as one DataFrame — every query's rows by "
            "default, globally sorted when you pass `order_by`, or just the "
            "top-`k` queries (pruned on a cheap sample first) when you also "
            "pass `top_k`."
        )
    elif f["has_sample"] and f["single_pass"]:
        loop_cell = (
            "Render `template` once per element of a list / cartesian product, "
            "execute the rendered SELECTs at a chosen sampling fraction, and "
            "stream `(ratio, df)` result slices back as a generator."
        )
    elif f["has_sample"]:
        loop_cell = (
            "Render `template` once per element of a list / cartesian product, "
            "execute the rendered SELECTs at increasing sampling fractions, and "
            "stream `(ratio, df)` result slices back as a generator."
        )
    else:
        loop_cell = (
            "Render `template` once per element of a list / cartesian product, "
            "execute the rendered SELECTs, concatenate results."
        )
    rows = [
        "| Method | What it does |",
        "| --- | --- |",
        f"| `con.loop(template, ...)` | {loop_cell} |",
    ]
    if has_fd:
        rows.append(
            "| `con.search_attributes(source, target, cols)` | Sweep candidate "
            "column sets and measure whether each set functionally determines "
            "`target`. Optional binning, extra metrics, and sampling. |"
        )
    if has_fd:
        method_line = "The methods duckloop adds are:"
    else:
        method_line = "The one method you call is **`con.loop`**:"
    method_block = method_line + "\n\n" + "\n".join(rows)

    forwarding = (
        "Everything else is plain `duckdb` — the wrapper forwards every other\n"
        "method to the underlying `DuckDBPyConnection`, and `connect()` adds\n"
        "`memory_limit=` / `threads=` kwargs that emit the matching `PRAGMA`:\n\n"
        "```python\n"
        "import duckloop as duckdb            # everything from duckdb is re-exported\n\n"
        "con = duckdb.connect(\"warehouse.duckdb\", read_only=True,\n"
        "                     memory_limit=\"8GB\", threads=8)\n\n"
        "con.execute(\"SELECT 1\").df()         # standard duckdb still works\n"
        "```"
    )

    return _join(
        "# duckloop\n\n" + intro,
        levers_block,
        method_block,
        forwarding,
    )


def _source_section_fd() -> str:
    return (
        "`search_attributes` accepts a `source` argument that is **either a plain\n"
        "table name or an arbitrary `SELECT`** (auto-wrapped as a CTE). That single\n"
        "ergonomic lets the caller restrict / label / pre-aggregate rows inline,\n"
        "without needing to materialise a temp view first:\n\n"
        "```python\n"
        "con.search_attributes(\n"
        "    source=\"\"\"\n"
        "        SELECT * FROM orders\n"
        "        WHERE status = 'shipped' AND order_year = 2024\n"
        "    \"\"\",\n"
        "    target=\"region\",\n"
        "    cols=[\"customer_id\", \"warehouse_id\"],\n"
        ")\n"
        "```"
    )


# ── section: the loop method ───────────────────────────────────────────────────

def _loop_signature(has_sample: bool, has_sample_ratio: bool, has_trim: bool = False) -> str:
    ret = ") -> generator of (ratio, pandas.DataFrame)" if has_sample else ") -> pandas.DataFrame"
    sample_ratio_line = "    sample_ratio=1.0,\n" if has_sample_ratio else ""
    trim_lines = "    top_k=None,\n    order_by=None,\n" if has_trim else ""
    return (
        "```python\n"
        "con.loop(\n"
        "    template,\n"
        "    *,\n"
        "    prefix=\"\",\n"
        "    where=None,\n"
        "    distinct=False,\n"
        f"{sample_ratio_line}"
        f"{trim_lines}"
        "    **kwargs,\n"
        f"{ret}\n"
        "```"
    )


def _loop_intro(has_batched: bool, has_sample: bool) -> str:
    if has_batched and has_sample:
        return (
            "Reach for `loop` any time you would loop in Python to run \"the same\n"
            "query, once per X.\" You write the query shape **once** as a template,\n"
            "list the values to sweep, and `loop` renders, batches, samples, and\n"
            "streams the results back — no per-query string-building, batching, or\n"
            "result-stitching on your side."
        )
    verbs = ["renders"]
    if has_batched:
        verbs.append("batches")
    if has_sample:
        verbs += ["samples", "streams"]
    if has_batched or has_sample:
        phrase = _oxford(verbs) + " the results back"
    else:
        phrase = "renders and runs the whole sweep, returning the combined result"
    tail_items = ["string-building"]
    if has_batched:
        tail_items.append("batching")
    tail_items.append("result-stitching")
    tail = "no per-query " + _oxford(tail_items, "or") + " on your side."
    return _fill(
        "Reach for `loop` any time you would loop in Python to run \"the same "
        "query, once per X.\" You write the query shape **once** as a template, "
        f"list the values to sweep, and `loop` {phrase} — {tail}"
    )


def _placeholder_doc() -> str:
    return (
        "`template` is one SQL statement with two kinds of placeholders:\n\n"
        "| Syntax | Meaning | Pass as kwarg |\n"
        "| --- | --- | --- |\n"
        "| `{name}` | **Loop variable** — `loop` renders the template once per value in the list. | `name=[...]` (a list) |\n"
        "| `$name` | **SQL parameter** — bound at execute time, never substituted into the SQL text. | `name=value` (a scalar) |\n\n"
        "`loop` decides which kwargs are loop variables and which are SQL\n"
        "parameters by scanning the template for `{...}` placeholders."
    )


def _params_table(f: dict) -> str:
    has_sample = f["has_sample"]
    if f["has_trim"]:
        prefix_cell = (
            "| `prefix` | Name the data the sweep runs over — a `WITH name AS "
            "(...)` CTE or an existing table name — so it is materialized once "
            "and the prune sample is drawn from it, with the template reading "
            "`name` (see *Materialization* and *Trimming* below). |"
        )
    elif has_sample:
        prefix_cell = (
            "| `prefix` | Name the data the sweep runs over — a `WITH name AS "
            "(...)` CTE or an existing table name — so it is materialized once "
            "and sampled, with the template reading `name` (see *Materialization* "
            "and *Sampling* below). |"
        )
    elif f["is_temp"] or f["is_perm"]:
        prefix_cell = (
            "| `prefix` | Name the shared data all iterations read — a `WITH name "
            "AS (...)` CTE or an existing table name — so it is materialized once "
            "and reused, not recomputed per query (see *Materialization* below). |"
        )
    else:
        prefix_cell = (
            "| `prefix` | Emitted once before every rendered query — e.g. a CTE "
            "that all iterations reference, so you don't repeat it in the "
            "template. |"
        )
    rows = [
        "| Parameter | Use it to |",
        "| --- | --- |",
        "| `template` | Describe the query shape once, with `{name}` loop placeholders and/or `$name` SQL parameters. |",
        prefix_cell,
        "| `where` | Skip combinations before they run: `callable(**loop_vars) -> bool`; combos returning `False` are dropped. |",
        "| `distinct` | Collapse combinations whose **multiset** of loop-variable values is the same — e.g. symmetric pair sweeps. |",
    ]
    if f["preview"]:
        rows.append(
            "| `sample_ratio` | Upper-bound sampling fraction (`0 < sample_ratio ≤ "
            "1`), default `1.0`. With `sample_ratio > 0.1` a `0.1` preview pass "
            "runs first, then a pass at `sample_ratio`; with `sample_ratio ≤ 0.1` "
            "a single pass runs at that fraction (see *Sampling* below). |"
        )
    elif f["has_sample_ratio"]:
        rows.append(
            "| `sample_ratio` | Sampling fraction (`0 < sample_ratio ≤ 1`), default "
            "`1.0`. The sweep runs a single pass at this fraction; `1.0` runs over "
            "the full table (see *Sampling* below). |"
        )
    if f["has_trim"]:
        rows.append(
            "| `top_k` | Keep only the top `k` queries by `order_by` "
            "(requires `order_by`). Omit to keep every query. **Ties included** — "
            "if the `k`-th query ties later ones on the `order_by` key, those are "
            "kept too, so the result can exceed `k` rows (see *Trimming* below). |"
        )
        rows.append(
            "| `order_by` | A list of `(column, 'asc'\\|'desc')` pairs "
            "over the queries' shared output columns (a bare `'column'` string "
            "means ascending). With `top_k` it ranks which queries to keep; "
            "without `top_k` it just globally sorts the full result. Omit to "
            "return rows unordered (see *Trimming* below). |"
        )
    return "\n".join(rows)


def _minimal_example(has_sample: bool) -> str:
    call = _loop_call(
        has_sample,
        "    \"SELECT '{c}' AS col, count(DISTINCT {c}) AS n_distinct FROM orders\",\n"
        "    c=[\"region\", \"channel\", \"promo_id\", \"shipping_method\"],\n",
    )
    if has_sample:
        tail = (
            "`{c}` is the loop variable (kwarg `c` is a list), so `loop` runs the\n"
            "query once per column and streams a `(ratio, df)` slice as each result\n"
            "is ready."
        )
    else:
        tail = (
            "`{c}` is the loop variable (kwarg `c` is a list), so `loop` runs the\n"
            "query once per column and returns the combined `pandas.DataFrame`."
        )
    return (
        "### Minimal example\n\n"
        "One loop variable, swept over a list of column names:\n\n"
        + call + "\n\n" + tail
    )


def _multivar_example(has_sample: bool) -> str:
    cartesian = _loop_call(
        has_sample,
        "    \"SELECT '{a}' AS dim_a, '{b}' AS dim_b, \"\n"
        "    \"count(DISTINCT ({a}, {b})) AS n FROM orders\",\n"
        "    a=DIMS, b=DIMS,\n",
    )
    triangular = _loop_call(
        has_sample,
        "    \"SELECT '{a}' AS a, '{b}' AS b, corr({a}, {b}) AS r FROM orders\",\n"
        "    a=NUM_COLS, b=NUM_COLS,\n"
        "    where=lambda a, b: a < b,\n",
    )
    group_def = (
        "GROUPS = [\n"
        "    \"region\",                       # 1 column\n"
        "    \"region, channel\",              # 2 columns\n"
        "    \"promo_id, ship_mode, region\",  # 3 columns (irregular widths)\n"
        "]\n"
    )
    group_args = (
        "    \"SELECT '{g}' AS cols, count(DISTINCT ({g})) AS n FROM orders\",\n"
        "    g=GROUPS,\n"
    )
    if has_sample:
        list_example = (
            "```python\n" + group_def
            + "for ratio, df in con.loop(\n" + group_args
            + "):\n    ...        # each (ratio, df) is one result slice\n```"
        )
    else:
        list_example = (
            "```python\n" + group_def
            + "df = con.loop(\n" + group_args + ")\n```"
        )
    return (
        "### Two ways to sweep multiple variables\n\n"
        "**1. Cartesian product — pass multiple loop variables.** Give `loop`\n"
        "more than one loop variable and it sweeps every combination of them:\n\n"
        + cartesian + "\n\n"
        "Trim the product with `where` and `distinct` — e.g. an upper-triangular\n"
        "pair sweep that skips `a >= b` and mirror-image duplicates:\n\n"
        + triangular + "\n\n"
        "**2. Explicit list — pass a single loop variable.** When the\n"
        "combinations aren't a full product or triangle, build the list yourself\n"
        "in Python and put each combination in **one** placeholder. Substitution\n"
        "is plain text, so a single value can carry several columns:\n\n"
        + list_example + "\n\n"
        "This runs one query per list entry — no product is formed, so the list\n"
        "is the search space verbatim."
    )


def _levers_intro(levers: list[str]) -> str:
    n = len(levers)
    word = _NUM_WORDS[n].capitalize()
    plural = "lever" if n == 1 else "levers"
    para = (
        "The rest of this section shows **when and how** to reach for each of "
        f"duckloop's {_NUM_WORDS[n]} efficiency {plural}."
    )
    if n > 1:
        actions = {
            "materialization": "materialize shared work",
            "parallelism": "sweep everything in one batched call",
            "sampling": "sample first",
            "streaming": "stream the results so you can stop as soon as you have your answer",
            "trimming": "keep only the top-k queries you actually want",
        }
        clause = _oxford([actions[name] for name in levers])
        para += f" Use them together: {clause}."
    return f"### {word} {plural} for an efficient sweep\n\n" + _fill(para)


def _materialization_lever(f: dict) -> str:
    example = _loop_call(
        f["has_sample"],
        "    \"SELECT '{c}' AS col, count(*) FROM enriched WHERE {c} = 0\",\n"
        "    prefix=\"\"\"\n"
        "        WITH enriched AS (\n"
        "            SELECT * FROM web_sales JOIN date_dim USING (d_date_sk)\n"
        "        )\n"
        "    \"\"\",\n"
        "    c=NUMERIC_COLS,\n",
    )
    if f["is_perm"]:
        lifetime = (
            "The materialized table is saved in the database, so it persists after "
            "the run and can be reused by later `loop` calls or other connections; "
            "writing it requires a writable connection (`read_only=False`)."
        )
    else:
        lifetime = (
            "The materialized table is a TEMP table that lives for the rest of the "
            "connection, so other `loop` calls in the same session reuse it too "
            "(and a read-only connection is enough)."
        )
    closing = _fill(
        lifetime + " The CTE body must be self-contained — no `$name` parameters "
        "or `{name}` loop placeholders inside it."
    ) + "\n\n" + _fill(
        "Note: this auto-materialization happens **only inside `loop(...)`** via "
        "`prefix`. A plain `con.execute(\"WITH ... SELECT ...\")` does NOT cache "
        "anything — its CTE is recomputed on every call. To reuse work across "
        "ordinary queries, materialize it yourself (e.g. `CREATE TEMP TABLE`)."
    )
    return (
        "#### Materialization — reuse expensive work with `prefix`\n\n"
        "When every iteration reads the same expensive intermediate — a big join,\n"
        "a heavy aggregation — don't let it be recomputed per query. Put it in\n"
        "`prefix` as a single `WITH name AS (...)` CTE and read `name` in the\n"
        "template: duckloop materializes it **once** up front and every iteration\n"
        "reuses the stored result.\n\n"
        + example + "\n\n"
        + closing
    )


def _parallelism_lever() -> str:
    return (
        "#### Parallelism — sweep everything in one `loop` call\n\n"
        "Decide up front the **full** set of queries you want, then pass them all\n"
        "to a single `loop`. duckloop runs large sweeps in **batches**, so DuckDB\n"
        "executes the independent queries together as parallel pipelines — fewer\n"
        "round-trips and far lower latency than firing queries one at a time.\n"
        "This is automatic; the only thing you must do is **not** fragment the\n"
        "sweep:\n\n"
        "* **Do** think of every query you want to test, then express the whole\n"
        "  thing as one wide `loop` over all those combinations.\n"
        "* **Don't** issue queries ad hoc one at a time, or split a sweep across\n"
        "  many small `loop` calls — each tiny call gives up the batching and the\n"
        "  parallelism."
    )


def _sampling_lever(f: dict) -> str:
    if f["single_pass"]:
        callout = (
            "> #### ⚠️ Critical: the `prefix` name must appear in your template's `FROM`\n"
            ">\n"
            "> If the template reads some *other* table than the one named in `prefix`,\n"
            "> sampling is a silent no-op: your `sample_ratio` is ignored and the pass\n"
            "> scans the full table at full cost. The common trap: you already\n"
            "> materialized your big table, so you read it directly and pass a throwaway\n"
            "> `prefix`.\n"
            ">\n"
            "> ```python\n"
            "> # ❌ sampling is a NO-OP — `prefix` names a dummy CTE nothing reads,\n"
            "> #    so the pass is a full scan, not a `sample_ratio` sample.\n"
            "> con.loop(\"... FROM enriched GROUP BY {g}\", prefix=\"WITH base AS (SELECT 1)\", g=GROUPS)\n"
            ">\n"
            "> # ✅ name the swept table in `prefix`; the template reads that same name.\n"
            "> con.loop(\"... FROM enriched GROUP BY {g}\", prefix=\"enriched\", g=GROUPS)\n"
            "> ```\n"
            ">\n"
            "> Quick check: if your `sample_ratio=0.3` slice has the same row counts /\n"
            "> totals as a full run, sampling isn't happening."
        )
    else:
        callout = (
            "> #### ⚠️ Critical: the `prefix` name must appear in your template's `FROM`\n"
            ">\n"
            "> If the template reads some *other* table than the one named in `prefix`,\n"
            "> sampling is a silent no-op — and you still pay for both passes, so the\n"
            "> whole sweep runs twice for nothing. The common trap: you already\n"
            "> materialized your big table, so you read it directly and pass a throwaway\n"
            "> `prefix`.\n"
            ">\n"
            "> ```python\n"
            "> # ❌ sampling is a NO-OP — `prefix` names a dummy CTE nothing reads,\n"
            "> #    so every \"0.1\" pass is actually a full scan.\n"
            "> con.loop(\"... FROM enriched GROUP BY {g}\", prefix=\"WITH base AS (SELECT 1)\", g=GROUPS)\n"
            ">\n"
            "> # ✅ name the swept table in `prefix`; the template reads that same name.\n"
            "> con.loop(\"... FROM enriched GROUP BY {g}\", prefix=\"enriched\", g=GROUPS)\n"
            "> ```\n"
            ">\n"
            "> Quick check: if your `ratio=0.1` slice has the same row counts / totals\n"
            "> as `ratio=1.0`, sampling isn't happening."
        )

    if f["single_pass"]:
        intro = (
            "`loop` runs the sweep as a **single sampling pass** at the fraction you\n"
            "set with `sample_ratio` (default `1.0` = the full table). Drop\n"
            "`sample_ratio` below `1.0` for a fast, approximate answer over a slice\n"
            "of the data instead of a full scan — enough to prune candidates, check\n"
            "whether something violates a rule, or spot an obvious winner."
        )
        ratio_example = (
            "\n\nRun a single 30% sample instead of scanning the whole table:\n\n"
            "```python\n"
            "for ratio, df in con.loop(\n"
            "    \"SELECT '{c}' AS col, count(DISTINCT {c}) AS n_distinct FROM sweep\",\n"
            "    prefix=\"WITH sweep AS (SELECT * FROM orders WHERE order_year = 2024)\",\n"
            "    c=[\"region\", \"channel\", \"promo_id\"],\n"
            "    sample_ratio=0.3,    # single pass at ratio 0.3\n"
            "):\n"
            "    print(ratio, df)\n"
            "```"
        )
    elif f["preview"]:
        intro = (
            "`loop` runs a cheap `0.1` **preview pass** first, then a pass at the\n"
            "fraction you set with `sample_ratio` (default `1.0` = the full table);\n"
            "with `sample_ratio ≤ 0.1` it runs a single pass at that fraction. The\n"
            "preview slices arrive first, so you get an approximate answer long\n"
            "before the larger pass finishes — enough to prune candidates, check a\n"
            "rule, or spot an obvious winner, often before the larger pass runs\n"
            "(see *Streaming* below)."
        )
        ratio_example = (
            "\n\nCap the work at a 30% sample instead of scanning the whole table:\n\n"
            "```python\n"
            "for ratio, df in con.loop(\n"
            "    \"SELECT '{c}' AS col, count(DISTINCT {c}) AS n_distinct FROM sweep\",\n"
            "    prefix=\"WITH sweep AS (SELECT * FROM orders WHERE order_year = 2024)\",\n"
            "    c=[\"region\", \"channel\", \"promo_id\"],\n"
            "    sample_ratio=0.3,    # ratios streamed: 0.1 (preview), then 0.3\n"
            "):\n"
            "    print(ratio, df)\n"
            "```"
        )
    else:
        intro = (
            "`loop` runs the sweep at **increasing sampling fractions**: a cheap\n"
            "small-sample pass first (`ratio=0.1` ≈ 10% of the data), then the full\n"
            "table (`ratio=1.0`). The small-sample slices arrive first, so you get an\n"
            "approximate answer long before a full scan would finish. For many\n"
            "tasks — pruning candidates, checking whether something violates a rule,\n"
            "spotting an obvious winner — the sample answer is already decisive, and\n"
            "you can stop before the full pass ever runs (see *Streaming* below)."
        )
        ratio_example = ""

    return (
        "#### Sampling — get a cheap approximate answer first\n\n"
        + intro + ratio_example + "\n\n"
        "Sampling is **wired through `prefix`**: `loop` samples the data named by\n"
        "`prefix` (the CTE, or the existing table), and your template gets the\n"
        "speedup **only because it reads that name**. Your base table is never\n"
        "modified, and the per-ratio sample tables are created as TEMP tables, so\n"
        "sampling adds no permanent state — a table-name `prefix` can be swept on a\n"
        "**read-only** connection.\n\n"
        + callout
    )


def _streaming_lever(f: dict) -> str:
    if f["single_pass"]:
        ratio_paren = "(at your chosen `sample_ratio`)"
        stop_paren = "(the single sampled pass)"
    else:
        ratio_paren = "(small samples first, full table last)"
        stop_paren = "(cheap sample pass first)"
    return (
        "#### Streaming — read results, and stop, as they arrive\n\n"
        "`loop` returns a **generator**: it yields `(ratio, df)` the instant each\n"
        "slice is computed and **prints it too**, so you watch progress without\n"
        "writing any logging. `ratio` is the sampling fraction of that slice\n"
        f"{ratio_paren}; each `df` is one slice (one per\n"
        "query, grouped into batches when batching is on). You never wait for the\n"
        "whole sweep — you act on results as they land.\n\n"
        "Between slices, `loop` prints **progress estimates** to stdout: each\n"
        "pass logs when it starts and finishes, and a heartbeat roughly every 15s\n"
        "reports how many queries are done and remaining, the average time per\n"
        "query so far, and the **estimated time left** for the pass. The\n"
        "heartbeat is on a wall-clock timer, so it keeps ticking even while one\n"
        "slow query is still running.\n\n"
        "A running sweep is **never a reason to go idle** — the stream and the\n"
        "printed progress exist so you stay productive while it runs:\n\n"
        "* **Never idle — work or watch.** Either push other work forward in\n"
        "  parallel, or keep watching the streamed slices: they carry real signal\n"
        "  (an early violation, a lone survivor, a result so off it means the sweep\n"
        "  is set up wrong) that a bare \"done\" never would. Pace your check-backs\n"
        "  with the printed ETA, but keep checking.\n\n"
        "* **Decide when to stop.** Each result is available the moment it's\n"
        f"  computed {stop_paren}, so inspect slices as they land and\n"
        "  end the sweep as soon as it's decisive — rather than running every\n"
        "  remaining query to completion. Where the rule is encodable (\"stop at\n"
        "  the first survivor\"), put it in the loop so it fires automatically.\n\n"
        "**Caveat — don't hide the live stream.** duckloop flushes every slice and\n"
        "progress line as it is produced, so it reaches you live even when the\n"
        "sweep runs in the background or its output is captured to a file. Keep\n"
        "that stream visible: read the output as it flows, and don't route it\n"
        "through anything that withholds or buffers it until the sweep has already\n"
        "finished (e.g. don't pipe through `tail` / `grep`; run your own scripts\n"
        "with `python -u`)."
    )


def _loop_section(f: dict, levers: list[str]) -> str:
    parts = [
        "## `loop` — your default for every sweep",
        _loop_intro(f["has_batched"], f["has_sample"]),
        _loop_signature(f["has_sample"], f["has_sample_ratio"], f["has_trim"]),
        _placeholder_doc(),
        _params_table(f),
    ]
    if f["has_sample"]:
        parts.append(
            "**Returns** a generator that streams `(ratio, df)` result slices as the\n"
            "sweep runs — see *Streaming* below."
        )
    elif f["has_trim"]:
        parts.append(
            "**Returns** a single `pandas.DataFrame`: every query's rows by\n"
            "default, globally sorted when only `order_by` is given, or just the\n"
            "top-`top_k` queries' rows when both knobs are given — see *Trimming*\n"
            "below."
        )
    else:
        parts.append("**Returns** a single `pandas.DataFrame`.")
    parts.append(_minimal_example(f["has_sample"]))
    parts.append(_multivar_example(f["has_sample"]))
    if levers:
        parts.append(_levers_intro(levers))
        if "materialization" in levers:
            parts.append(_materialization_lever(f))
        if "parallelism" in levers:
            parts.append(_parallelism_lever())
        if "sampling" in levers:
            parts.append(_sampling_lever(f))
        if "streaming" in levers:
            parts.append(_streaming_lever(f))
        if "trimming" in levers:
            parts.append(_trimming_lever(f))
    return _join(*parts)


def _trimming_lever(f: dict) -> str:
    example = (
        "```python\n"
        "df = con.loop(\n"
        "    \"SELECT '{c}' AS col, count(DISTINCT {c}) AS n FROM orders\",\n"
        "    prefix=\"orders\",                 # the swept table (must match the FROM)\n"
        "    c=NUMERIC_COLS,                 # ~20K cols -> ~20K queries; 4*top_k=12 << 20K, so trimming pays off\n"
        "    top_k=3,\n"
        "    order_by=[(\"n\", \"desc\")],        # keep the 3 highest-`n` columns\n"
        ")\n"
        "```"
    )
    return (
        "#### Trimming — let `loop` rank and keep the top-`k` queries\n\n"
        "**Let `loop` do the ranking and trimming — never do it yourself.** When\n"
        "you only want the best few queries of a sweep, pass `top_k` and\n"
        "`order_by` to the same `loop` call. Do **not** call `loop` for the full\n"
        "result and then sort it / take the top rows in Python afterward — that\n"
        "throws away the speedup. With the knobs set, `loop` ranks the whole\n"
        "sweep on a cheap 1% sample, then re-runs only the top `~4 x top_k`\n"
        "candidates against the full table and returns the exact top-`k`.\n\n"
        "> **Keep `top_k` far smaller than the sweep — that is what makes `loop` run fast.**\n"
        "> `loop` still runs `~4 x top_k` queries on the full table, so trimming\n"
        "> saves work only while `4 x top_k` stays well under the sweep size.\n\n"
        + example + "\n\n"
        "If you pass `order_by` **without** `top_k`, nothing is trimmed — you get\n"
        "every row back, globally sorted. If you pass neither, you get the full\n"
        "unsorted sweep.\n\n"
        "**Make each query return exactly one row — otherwise you lose the\n"
        "speedup.** "
        + _fill(
            "Trimming can only rank one-row-per-query results (the "
            "aggregate-per-query shape above). If a query returns several rows or "
            "none, `loop` can't rank the sweep and silently runs **every query on "
            "the full table**, untrimmed — full cost, no speedup."
        ) + "\n\n"
        "> #### ⚠️ Also: your template must read the table named in `prefix`\n"
        ">\n"
        "> Trimming's speedup comes from sampling the table you name in `prefix`.\n"
        "> Your template's `FROM` must read that **same** name — if it reads\n"
        "> anything else, the sampling is skipped and every query scans the full\n"
        "> table, so the loop is just as slow as no trimming at all.\n"
        ">\n"
        "> ```python\n"
        "> # ❌ template reads `orders`, but `prefix` names a different table (`sample`)\n"
        "> #    -> `orders` is never sampled, so every query is a full scan\n"
        "> con.loop(\"... FROM orders ...\", prefix=\"WITH sample AS (SELECT * FROM orders)\", ...)\n"
        "> # ✅ template reads the same name given in `prefix` -> that table is sampled\n"
        "> con.loop(\"... FROM orders ...\", prefix=\"orders\", ...)\n"
        "> ```"
    )


# ── section: using duckloop efficiently ─────────────────────────────────────────

def _efficient_usage_section(f: dict) -> str:
    tips: list[str] = []
    if f["is_temp"] or f["is_perm"]:
        tips.append(
            "* **Materialize shared work once.** If every iteration reads the same "
            "big\n  join or aggregation, put it in `prefix` so it is computed once\n"
            "  and reused — never recomputed per query."
        )
    if f["has_batched"]:
        tips.append(
            "* **Sweep wide in one call.** Plan the full query set up front and pass "
            "it\n  to a single `loop` so the queries are batched and run in "
            "parallel; many\n  small `loop` calls give up that benefit."
        )
    if f["has_sample"]:
        tips.append(
            "* **Sample first, stop early.** The sample pass gives you results long\n"
            "  before a full scan would finish. Act on it as soon as it's decisive,\n"
            "  instead of waiting for `ratio=1.0`."
        )
    if f["has_trim"]:
        tips.append(
            "* **Ask only for the top-`k`.** Pass `top_k` / `order_by` to keep the\n"
            "  best few queries instead of ranking the full result yourself — and\n"
            "  keep `top_k` far smaller than the sweep, which is what makes it fast."
        )
    tips.append(
        "* **Trim the sweep up front.** Use `where` / `distinct` to skip\n"
        "  combinations you don't need, rather than generating them and discarding\n"
        "  rows from the result afterward."
    )
    return "## Using duckloop efficiently\n\n" + "\n\n".join(tips)


# ── section: search_attributes (only with fd primitive) ─────────────────────────

def _search_attributes_section() -> str:
    return (
        "## The `search_attributes` method\n\n"
        "```python\n"
        "con.search_attributes(\n"
        "    source,\n"
        "    target,\n"
        "    *,\n"
        "    cols,\n"
        "    depth=1,\n"
        "    bin_cols=None,\n"
        "    inner_metrics=\"\",\n"
        "    extra_metrics=\"\",\n"
        "    suffix=\"\",\n"
        "    sample=None,\n"
        ") -> pandas.DataFrame\n"
        "```\n\n"
        "For each candidate column set C in `cols`, groups `source` by C and\n"
        "counts the number of distinct values of `target` per group. A group\n"
        "with more than one distinct target value is a *violation* of the\n"
        "functional dependency `C → target`. Returns one row per candidate.\n\n"
        "### Parameters\n\n"
        "| Parameter | Meaning |\n"
        "| --- | --- |\n"
        "| `source` | Table name or inline `SELECT`. |\n"
        "| `target` | Column whose functional determination is being tested. |\n"
        "| `cols` | Flat list of column names (auto mode) or list of lists/tuples (explicit mode). |\n"
        "| `depth` | Auto mode only. `1` tests every single column; `2` tests every unordered pair (upper triangle). Default `1`. |\n"
        "| `bin_cols` | `{col: k}` map. Columns listed here are replaced by `NTILE(k)` buckets before grouping — useful for continuous numeric columns that should not be grouped on their exact values. |\n"
        "| `inner_metrics` | Extra SQL expressions added to the inner `GROUP BY` SELECT alongside `ndv` (e.g. `\"COUNT(*) AS group_size\"`). |\n"
        "| `extra_metrics` | Extra SQL expressions added to the outer per-C SELECT; may reference `ndv` and any `inner_metrics` columns (e.g. `\"MAX(ndv) AS max_ndv, AVG(group_size) AS avg_group_size\"`). |\n"
        "| `suffix` | SQL applied to the combined result of all per-C queries after they are `UNION ALL`-ed together (e.g. `ORDER BY`, `LIMIT`, `WHERE violates_fd = FALSE`). |\n"
        "| `sample` | Fraction of source rows to use (0 < sample ≤ 1). Run the FD sweep on a Bernoulli sample of the source for faster, approximate results on large tables. `sample=1` is treated as `sample=None` (full table, no sampling). Default `None`. |\n\n"
        "### `cols` shapes\n\n"
        "**Auto mode** — pass a flat list of column name strings:\n\n"
        "```python\n"
        "# depth=1: test each column individually\n"
        "cols=[\"customer_id\", \"region\", \"product_id\"]\n\n"
        "# depth=2: test every unordered pair\n"
        "cols=[\"customer_id\", \"region\", \"product_id\"]  # + depth=2\n"
        "```\n\n"
        "**Explicit mode** — pass a list of lists (or tuples). `depth` is ignored:\n\n"
        "```python\n"
        "cols=[\n"
        "    [\"customer_id\"],\n"
        "    [\"customer_id\", \"region\"],\n"
        "    [\"product_id\", \"warehouse_id\"],\n"
        "]\n"
        "```\n\n"
        "### Output\n\n"
        "One row per candidate column set:\n\n"
        "| Column | Meaning |\n"
        "| --- | --- |\n"
        "| `determinant_cols` | Comma-joined names of the candidate column set C. |\n"
        "| `violates_fd` | `True` if any C-group has more than one distinct target value; `False` if the FD holds exactly. |\n"
        "| *(extra columns)* | Any columns produced by `extra_metrics`. |\n\n"
        "Use `suffix=` to filter and rank directly in SQL:\n\n"
        "```python\n"
        "# Only exact FD candidates\n"
        "con.search_attributes(..., suffix=\"WHERE violates_fd = FALSE\")\n\n"
        "# Top-10 by worst-case NDV\n"
        "con.search_attributes(..., extra_metrics=\"MAX(ndv) AS max_ndv\",\n"
        "                      suffix=\"ORDER BY max_ndv ASC LIMIT 10\")\n"
        "```\n\n"
        "### Sampling\n\n"
        "Use `sample` to trade accuracy for speed on large tables: the FD sweep\n"
        "runs on a fraction of the rows and returns approximate results faster\n"
        "than a full scan.\n\n"
        "```python\n"
        "# Use 20 % of the table for a quick scan\n"
        "con.search_attributes(source=\"large_table\", target=\"region\",\n"
        "                      cols=COLS, sample=0.2)\n"
        "```\n\n"
        "### Examples\n\n"
        "**Auto depth=1**: which single column already determines `region`?\n\n"
        "```python\n"
        "df = con.search_attributes(\n"
        "    source=\"orders\",\n"
        "    target=\"region\",\n"
        "    cols=[\"customer_id\", \"warehouse_id\", \"product_id\", \"promo_id\"],\n"
        "    depth=1,\n"
        ")\n"
        "df[df[\"violates_fd\"] == False]\n"
        "```\n\n"
        "**Auto depth=2**: which column pair fully determines `region`?\n\n"
        "```python\n"
        "con.search_attributes(\n"
        "    source=\"orders\",\n"
        "    target=\"region\",\n"
        "    cols=[\"customer_id\", \"warehouse_id\", \"product_id\", \"promo_id\"],\n"
        "    depth=2,\n"
        ")\n"
        "```\n\n"
        "**Explicit mode**: test specific sets of any size:\n\n"
        "```python\n"
        "con.search_attributes(\n"
        "    source=\"\"\"\n"
        "        SELECT o.*, d.d_year\n"
        "        FROM orders o JOIN date_dim d ON o.date_sk = d.d_date_sk\n"
        "    \"\"\",\n"
        "    target=\"net_profit\",\n"
        "    cols=[\n"
        "        [\"ticket_number\"],\n"
        "        [\"store_id\", \"d_year\"],\n"
        "        [\"item_id\", \"promo_id\"],\n"
        "    ],\n"
        ")\n"
        "```\n\n"
        "**Continuous columns**: bin `amount` into 20 quantile buckets before grouping:\n\n"
        "```python\n"
        "con.search_attributes(\n"
        "    source=\"orders\",\n"
        "    target=\"region\",\n"
        "    cols=[\"customer_id\", \"amount\"],\n"
        "    bin_cols={\"amount\": 20},\n"
        ")\n"
        "```\n\n"
        "**Extra metrics**: expose the worst-case NDV per candidate:\n\n"
        "```python\n"
        "con.search_attributes(\n"
        "    source=\"orders\",\n"
        "    target=\"net_profit\",\n"
        "    cols=[\"store_id\", \"item_id\", \"promo_id\"],\n"
        "    inner_metrics=\"COUNT(*) AS group_size\",\n"
        "    extra_metrics=\"MAX(ndv) AS max_ndv, AVG(group_size) AS avg_group_size\",\n"
        "    suffix=\"ORDER BY max_ndv ASC\",\n"
        ")\n"
        "```\n\n"
        "**Common use cases:**\n\n"
        "* Find which single attribute (or minimal set) uniquely determines a\n"
        "  derived column — i.e., discover functional dependencies in the data.\n"
        "* Quantify how \"close\" a near-FD is: `extra_metrics=\"MAX(ndv) AS max_ndv\"`\n"
        "  tells you the worst-case disambiguation cost even when `violates_fd = True`.\n"
        "* Sweep cross-table attribute combinations when the determinant may span\n"
        "  multiple joined tables — pass the join as `source`.\n"
        "* Use `suffix=\"WHERE violates_fd = FALSE ORDER BY determinant_cols\"` to\n"
        "  enumerate all exact FDs in a single call."
    )


# ── section: what it does not do ────────────────────────────────────────────────

def _what_it_does_not_do(has_fd: bool) -> str:
    bullets = [
        "* **No string interpolation of SQL parameters.** Anything passed via\n"
        "  `$name` goes through DuckDB's prepared-statement binding, the same\n"
        "  as `con.execute(sql, params)`.",
        "* **No identifier quoting.** Loop variables and template-substituted\n"
        "  values are inserted with `str.format`, so the value is whatever you\n"
        "  put in the list. If you pass user-controlled column names through\n"
        "  any builder, validate them yourself first — the same advice as\n"
        "  building any SQL with f-strings.",
        "* **No template caching.** Each call re-renders. The cost is negligible\n"
        "  compared to query execution.",
        "* **No hidden iteration / driver layer.** `loop` packages a recurring SQL\n"
        "  idiom; it doesn't decide *what* to ask. You compose it into your\n"
        "  workflow.",
    ]
    if has_fd:
        bullets.append(
            "* **No FD repair or schema modification.** `search_attributes` is\n"
            "  read-only: it reports violations but does not deduplicate, normalise,\n"
            "  or alter any data."
        )
    return "## What it does *not* do\n\n" + "\n\n".join(bullets)


# ── section: why this exists ────────────────────────────────────────────────────

def _why_this_exists(f: dict, levers: list[str]) -> str:
    has_sample = f["has_sample"]
    text = (
        "## Why this exists\n\n"
        "The pattern this replaces (paraphrased from a real analysis module) — a\n"
        "Python loop that builds and runs one query per combination, serially,\n"
        "over the full table, returning nothing until the whole loop is done:\n\n"
        "```python\n"
        "results = []\n"
        "for c in cols:\n"
        "    sql = f\"\"\"\n"
        "        WITH base AS (...)\n"
        "        SELECT '{c}' AS col, count(*) AS n\n"
        "        FROM base WHERE {c} IS NULL\n"
        "    \"\"\"\n"
        "    results.append(con.execute(sql).df())   # recomputes `base`, full scan, every iteration\n"
        "df = pd.concat(results)                      # only available once every query has finished\n"
        + (
            "df = df.sort_values(\"n\", ascending=False).head(3)   # then you rank + slice the top 3 yourself\n"
            if f["has_trim"] else ""
        )
        + "```\n\n"
        "becomes:\n\n"
        + _loop_call(
            has_sample,
            "    \"SELECT '{c}' AS col, count(*) AS n FROM base WHERE {c} IS NULL\",\n"
            "    prefix=\"WITH base AS (...)\",\n"
            "    c=cols,\n"
            + (
                "    top_k=3,\n"
                "    order_by=[(\"n\", \"desc\")],   # just the 3 most-NULL columns\n"
                if f["has_trim"] else ""
            ),
        )
    )
    # Closing contrast — only mention the levers that are actually active.
    does = []
    if "materialization" in levers:
        does.append("materializes `base` once")
    if "parallelism" in levers:
        does.append("batches the queries to run in parallel")
    if "sampling" in levers:
        does.append("samples first for a cheap early read")
    if "streaming" in levers:
        does.append("streams each result the moment it's ready")
    if "trimming" in levers:
        does.append("trims the sweep to the top-k queries you asked for")
    if does:
        text += "\n\n" + _fill(
            "The hand-written version recomputes `base` on every iteration, runs "
            "the queries serially, scans the full table each time, and yields "
            "nothing until the entire loop finishes. `loop` " + _oxford(does) + "."
        )
    else:
        text += "\n\n" + _fill(
            "`loop` renders and runs every query for you and assembles the "
            "combined result, so the loop, the string-building, and the "
            "result-stitching all go away."
        )
    if f["has_fd"]:
        text += (
            "\n\nAnd the same idiom, repeated for functional-dependency sweeps over\n"
            "dozens of column combinations, becomes:\n\n"
            "```python\n"
            "df = con.search_attributes(\n"
            "    source=\"base\",\n"
            "    target=\"label\",\n"
            "    cols=cols, depth=2,\n"
            "    suffix=\"WHERE violates_fd = FALSE ORDER BY determinant_cols\",\n"
            ")\n"
            "```\n\n"
            "instead of hand-rolling nested GROUP BY / COUNT DISTINCT queries for\n"
            "every candidate, managing batching, and assembling the result manually."
        )
    return text


# ── public entry point ─────────────────────────────────────────────────────────

def generate_readme(active: dict) -> str:
    """Return README text reflecting the active duckloop configuration.

    Expected ``active`` shape::

        {
            "materialize": "dumb" | "temp_table" | "perm_table",
            "parallel":    "dumb" | "batched",
            "sample":      "dumb" | "multi_ratio" | "tunable_ratio" | "direct_ratio",
            "trim":        "dumb" | "topk",
            "primitives":  ["none"] | ["fd", ...],
        }

    ``trim`` ("topk") replaces ``run_passes`` / ``loop`` outright and is
    applied after ``sample``, so when both are active ``trim`` wins: the
    README then documents trimming (a single-DataFrame top-k return) and
    suppresses the sampling/streaming docs.
    """
    f = _flags(active)
    levers = _levers(f)
    optimized = bool(levers)

    sections: list[str] = [_header(f, optimized, levers)]
    if f["has_fd"]:
        sections.append(_source_section_fd())
    sections.append("---")
    sections.append(_loop_section(f, levers))
    if optimized:
        sections.append("---")
        sections.append(_efficient_usage_section(f))
    if f["has_fd"]:
        sections.append("---")
        sections.append(_search_attributes_section())
    sections.append("---")
    sections.append(_what_it_does_not_do(has_fd=f["has_fd"]))
    sections.append("---")
    sections.append(_why_this_exists(f, levers))
    return _join(*sections) + "\n"
