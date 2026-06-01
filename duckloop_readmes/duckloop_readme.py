"""Generate a duckloop README tailored to an active configuration.

``runner.build_duckloop_package`` returns an ``active`` dict describing
which variants and primitives were assembled into the agent's project
directory. ``generate_readme(active)`` produces a README that documents
ONLY the methods that exist in that package.

The README is written to tell the agent HOW TO USE the API — and how to
use it efficiently. How each optimization works internally lives in the
component modules' docstrings, not here. Content is emitted conditionally:

  * ``primitives``  — ``fd`` adds the ``search_attributes`` section
                       and the cross-table ``source`` example.
  * ``parallel``    — ``batched`` adds a note that large sweeps run in
                       parallel batches automatically.
  * ``materialize`` — ``temp_table`` / ``perm_table`` add the "reuse
                       expensive work with prefix" guidance.
  * ``sample``      — ``multi_ratio`` / ``tunable_ratio`` / ``direct_ratio``
                       make ``loop`` a streaming generator, add the "read
                       results as they stream" guidance, and let ``prefix``
                       name an existing table to sample. ``tunable_ratio``
                       and ``direct_ratio`` additionally document the
                       ``sample_ratio`` knob on ``loop`` (``tunable_ratio``
                       runs a ``0.1`` preview pass first; ``direct_ratio``
                       runs a single pass at ``sample_ratio``).

When any optimization is active, a config-aware "Using duckloop
efficiently" section lists usage tips.
"""
from __future__ import annotations


# ── helpers ────────────────────────────────────────────────────────────────────

def _join(*parts: str) -> str:
    """Join non-empty parts with blank lines, stripping leading/trailing blanks."""
    return "\n\n".join(p.strip("\n") for p in parts if p and p.strip())


def _flags(active: dict) -> dict:
    """Decode an ``active`` dict into convenient booleans."""
    primitives = [p for p in (active.get("primitives") or []) if p != "none"]
    materialize = active.get("materialize", "dumb")
    sample = active.get("sample", "dumb")
    return {
        "has_fd":      "fd" in primitives,
        "has_batched": active.get("parallel", "dumb") == "batched",
        "is_temp":     materialize == "temp_table",
        "is_perm":     materialize == "perm_table",
        # All sampling variants stream ``(ratio, df)``. ``tunable_ratio``
        # and ``direct_ratio`` additionally expose a ``sample_ratio`` knob
        # on ``loop`` (``has_sample_ratio``); ``tunable_ratio`` runs a
        # ``0.1`` preview pass before the requested ratio (``preview``);
        # ``direct_ratio`` runs exactly one pass (``single_pass``). These
        # flags drive variant-specific README text — each variant's README
        # is self-contained and never references another variant.
        "has_sample":       sample in ("multi_ratio", "tunable_ratio", "direct_ratio"),
        "has_sample_ratio": sample in ("tunable_ratio", "direct_ratio"),
        "preview":          sample == "tunable_ratio",
        "single_pass":      sample == "direct_ratio",
    }


# ── section: header + capabilities table ───────────────────────────────────────

def _header(has_fd: bool, optimized: bool) -> str:
    intro = (
        "A drop-in wrapper around [`duckdb`](https://duckdb.org/) that adds\n"
        "templated-sweep helpers for the \"run the same query shape many times,\n"
        "once per parameter combination, and combine the results\" pattern"
    )
    if has_fd:
        intro += ", plus\na functional-dependency sweep builder for exploratory schema analysis."
    else:
        intro += "."
    if optimized:
        intro += (
            " It is optimized for efficiency — cutting redundant work and\n"
            "latency on large-scale analytical sweeps."
        )

    return (
        "# duckloop\n\n"
        f"{intro}\n\n"
        "```python\n"
        "import duckloop as duckdb            # everything from duckdb is re-exported\n\n"
        "con = duckdb.connect(\"db.duckdb\")\n\n"
        "con.execute(\"SELECT 1\").df()         # standard duckdb still works\n"
        "```\n\n"
        "The wrapper forwards every method to the underlying\n"
        "`DuckDBPyConnection`, so anything documented for `duckdb` keeps\n"
        "working unchanged. The additions are:"
    )


def _capabilities_table(has_fd: bool, has_sample: bool, single_pass: bool = False) -> str:
    if has_sample and single_pass:
        loop_row = (
            "| `con.loop(template, ...)` | Render `template` once per element of a list / "
            "cartesian product, execute the rendered SELECTs at a chosen sampling "
            "fraction, and stream `(ratio, df)` result slices back as a generator. |"
        )
    elif has_sample:
        loop_row = (
            "| `con.loop(template, ...)` | Render `template` once per element of a list / "
            "cartesian product, execute the rendered SELECTs at increasing sampling "
            "fractions, and stream `(ratio, df)` result slices back as a generator. |"
        )
    else:
        loop_row = (
            "| `con.loop(template, ...)` | Render `template` once per element of a list / "
            "cartesian product, execute the rendered SELECTs, concatenate results. |"
        )
    rows = [
        "| Method | What it does |",
        "| --- | --- |",
        loop_row,
        "| `con.loop_sql(...)` | Render `template` once per element of a list / cartesian "
        "product, return the full SQL with all queries `UNION ALL`-ed together (no "
        "execution). |",
    ]
    if has_fd:
        rows.append(
            "| `con.search_attributes(source, target, cols)` | Sweep candidate column "
            "sets and measure whether each set functionally determines `target`. "
            "Optional binning, extra metrics, and sampling. |"
        )
    return "\n".join(rows)


def _connect_section() -> str:
    return (
        "`connect()` accepts `memory_limit=` and `threads=` kwargs that emit the\n"
        "matching `PRAGMA` automatically:\n\n"
        "```python\n"
        "con = duckdb.connect(\"warehouse.duckdb\", read_only=True,\n"
        "                     memory_limit=\"8GB\", threads=8)\n"
        "```"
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

def _loop_signature(has_sample: bool, has_sample_ratio: bool = False) -> str:
    ret = ") -> generator of (ratio, pandas.DataFrame)" if has_sample else ") -> pandas.DataFrame"
    sample_ratio_line = "    sample_ratio=1.0,\n" if has_sample_ratio else ""
    return (
        "```python\n"
        "con.loop(\n"
        "    template,\n"
        "    *,\n"
        "    prefix=\"\",\n"
        "    where=None,\n"
        "    distinct=False,\n"
        f"{sample_ratio_line}"
        "    **kwargs,\n"
        f"{ret}\n"
        "```"
    )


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


def _loop_method_section(
    *,
    has_batched: bool,
    is_temp: bool,
    is_perm: bool,
    has_sample: bool,
    has_sample_ratio: bool = False,
    preview: bool = False,
) -> str:
    head = "## The `loop` method"

    placeholder_doc = (
        "`template` is a SQL string with two kinds of placeholders:\n\n"
        "| Syntax | Meaning | Pass as kwarg |\n"
        "| --- | --- | --- |\n"
        "| `{name}` | **Loop variable.** The template is rendered once per value. | `name=[...]` (a list) |\n"
        "| `$name` | **SQL parameter.** Bound at execute time, never substituted into the SQL text. | `name=value` (a scalar) |\n\n"
        "The library decides which kwargs are loop variables and which are SQL\n"
        "parameters by scanning the template for `{...}` placeholders."
    )

    # prefix row: usage-oriented. The mechanics live in the "Reuse expensive
    # work" / "Read results as they stream" subsections below.
    if has_sample:
        prefix_cell = (
            "`prefix` | Names the data the sweep runs over — a single "
            "`WITH name AS (...)` CTE, or the name of an existing table. It is "
            "materialized once and sampled, and the template reads `name` (see "
            "*Reuse expensive work with `prefix`* and *Read results as they "
            "stream* below)."
        )
    elif is_temp or is_perm:
        prefix_cell = (
            "`prefix` | Emitted once before every rendered query. A single "
            "`WITH name AS (...)` CTE is materialized once and reused by every "
            "iteration instead of recomputed per query (see *Reuse expensive "
            "work with `prefix`* below)."
        )
    else:
        prefix_cell = (
            "`prefix` | Emitted once before every rendered query. Use it for a "
            "CTE that all iterations reference (e.g. a shared join), so you "
            "don't repeat it in the template."
        )

    rows = [
        "| Parameter | Meaning |",
        "| --- | --- |",
        "| `template` | SQL string with `{name}` loop placeholders and/or `$name` SQL parameters. |",
        f"| {prefix_cell} |",
        "| `where` | `callable(**loop_vars) -> bool`. Skips combinations that return `False`. |",
        "| `distinct` | `True` collapses combinations whose **multiset** of loop-variable values is the same. Useful for symmetric pair sweeps. |",
    ]
    if has_sample_ratio and preview:
        rows.append(
            "| `sample_ratio` | Upper-bound sampling fraction (`0 < sample_ratio ≤ 1`), "
            "default `1.0`. Bounds how much of the data the sweep samples: with "
            "`sample_ratio ≤ 0.1` a single pass runs at that fraction; with "
            "`sample_ratio > 0.1` a `0.1` preview pass runs first, then a pass at "
            "`sample_ratio`. `1.0` ends on the full table (see *Read results as they "
            "stream* below). |"
        )
    elif has_sample_ratio:
        rows.append(
            "| `sample_ratio` | Sampling fraction (`0 < sample_ratio ≤ 1`), default "
            "`1.0`. The sweep runs a single pass at this fraction; `1.0` runs over "
            "the full table (see *Read results as they stream* below). |"
        )
    params_table = "\n".join(rows)

    if has_sample:
        return_note = (
            "**Returns** a generator that streams `(ratio, df)` result slices — "
            "see *Read results as they stream*, below."
        )
    else:
        return_note = "**Returns** a single `pandas.DataFrame`."

    if has_sample:
        minimal_example = (
            "### Minimal example\n\n"
            "```python\n"
            "for ratio, df in con.loop(\n"
            "    \"\"\"\n"
            "    SELECT '{c}' AS col,\n"
            "           count(*)                                         AS n_rows,\n"
            "           count(DISTINCT {c})                              AS n_distinct,\n"
            "           sum(CASE WHEN {c} IS NULL THEN 1 ELSE 0 END)    AS n_null\n"
            "    FROM   sweep\n"
            "    \"\"\",\n"
            "    prefix=\"WITH sweep AS (SELECT * FROM orders WHERE order_year = 2024)\",\n"
            "    c=[\"region\", \"channel\", \"promo_id\", \"shipping_method\"],\n"
            "):\n"
            "    ...        # each df is one result slice at fraction `ratio`\n"
            "```\n\n"
            "`{c}` is the loop variable (kwarg `c` is a list). `loop` returns a\n"
            "**generator** — it streams a `(ratio, df)` for each slice of the\n"
            "sweep as it finishes, so you can read results as they arrive and\n"
            "`break` when you have enough (see *Read results as they stream*,\n"
            "below)."
        )
    else:
        minimal_example = (
            "### Minimal example\n\n"
            "```python\n"
            "df = con.loop(\n"
            "    \"\"\"\n"
            "    SELECT '{c}' AS col,\n"
            "           count(*)                                         AS n_rows,\n"
            "           count(DISTINCT {c})                              AS n_distinct,\n"
            "           sum(CASE WHEN {c} IS NULL THEN 1 ELSE 0 END)    AS n_null\n"
            "    FROM   orders\n"
            "    WHERE  d_year = $year\n"
            "    \"\"\",\n"
            "    c=[\"region\", \"channel\", \"promo_id\", \"shipping_method\"],\n"
            "    year=2024,\n"
            ")\n"
            "```\n\n"
            "`{c}` is the loop variable (kwarg `c` is a list); `$year` is a SQL\n"
            "parameter (kwarg `year` is a scalar). `loop` runs the query once per\n"
            "value of `c` and returns the combined `pandas.DataFrame`."
        )

    multivar_example = (
        "### Multi-variable sweeps\n\n"
        "Multiple loop variables produce a Cartesian product:\n\n"
        + _loop_call(
            has_sample,
            "    \"SELECT '{a}' AS dim_a, '{b}' AS dim_b, \"\n"
            "    \"count(DISTINCT ({a}, {b})) AS n FROM orders\",\n"
            "    a=DIMS, b=DIMS,\n"
        )
        + "\n\n"
        "Two filters trim the product:\n\n"
        "* `where=lambda **vars: ...` skips combinations that don't satisfy the predicate.\n"
        "* `distinct=True` collapses combinations whose multiset of values is equal.\n\n"
        "Upper-triangular pair sweep:\n\n"
        + _loop_call(
            has_sample,
            "    \"SELECT '{a}' AS a, '{b}' AS b, corr({a}, {b}) AS r FROM orders\",\n"
            "    a=NUM_COLS, b=NUM_COLS,\n"
            "    where=lambda a, b: a < b,\n"
        )
    )

    # ── usage subsection: materialization (only when a materializer is active) ──
    mat_section = ""
    if is_temp or is_perm:
        lifetime = (
            "The materialized table lives for the rest of the connection, so "
            "other `loop` calls in the same session reuse it too."
            if is_temp else
            "The materialized table is saved in the database, so it persists "
            "after the run and can be reused by later calls or other connections."
        )
        mat_section = (
            "### Reuse expensive work with `prefix`\n\n"
            "When every iteration reads the same expensive intermediate — a big "
            "join, a heavy aggregation — put it in `prefix` as a single "
            "`WITH name AS (...)` CTE and read `name` in the template. It is "
            "computed **once** up front and every iteration reuses the result, "
            "instead of recomputing it for each query:\n\n"
            + _loop_call(
                has_sample,
                "    \"SELECT '{c}' AS col, count(*) FROM enriched WHERE {c} = 0\",\n"
                "    prefix=\"\"\"\n"
                "        WITH enriched AS (\n"
                "            SELECT * FROM web_sales JOIN date_dim USING (d_date_sk)\n"
                "        )\n"
                "    \"\"\",\n"
                "    c=NUMERIC_COLS,\n"
            )
            + "\n\n"
            f"{lifetime} The CTE body must be self-contained — it can't contain "
            "`$name` parameters or `{name}` loop placeholders."
        )

    # ── usage subsection: sampling (only when sampling is active) ──
    sample_section = ""
    if has_sample:
        if has_sample_ratio and preview:
            ratio_doc = (
                "`ratio` is the sampling fraction of each slice. You bound it with "
                "the `sample_ratio` argument (default `1.0`): with `sample_ratio ≤ "
                "0.1` the sweep runs a single pass at that fraction; with "
                "`sample_ratio > 0.1` it runs a cheap `0.1` preview pass first and "
                "then a pass at `sample_ratio` (so `sample_ratio=1.0` previews at "
                "`0.1` then finishes on the full table). The smaller-sample results "
                "always arrive first."
            )
            sample_ratio_example = (
                "\n\nPass `sample_ratio` to cap the work — e.g. stop at a 30% "
                "sample instead of scanning the whole table:\n\n"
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
        elif has_sample_ratio:
            ratio_doc = (
                "`ratio` is the sampling fraction of each slice. You set it with the "
                "`sample_ratio` argument (default `1.0`): the sweep runs a single "
                "pass at `sample_ratio`, and `sample_ratio=1.0` runs over the full "
                "table."
            )
            sample_ratio_example = (
                "\n\nPass `sample_ratio` to cap the work — e.g. run a single 30% "
                "sample instead of scanning the whole table:\n\n"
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
        else:
            ratio_doc = (
                "`ratio` is the sampling fraction (`0.1` ≈ a 10% sample, "
                "`1.0` = the full table); the smaller-sample results arrive first, "
                "then the full-table results."
            )
            sample_ratio_example = ""
        sample_section = (
            "### Read results as they stream\n\n"
            "With sampling, `loop` returns a **generator** that streams "
            "`(ratio, df)` tuples as the sweep runs, so you can read results **as "
            "soon as they are ready** instead of waiting for the whole sweep to "
            f"finish. {ratio_doc} Each `df` is **one slice** of the "
            "result at that fraction — you receive several per fraction (one per "
            "query, grouped into batches when batching is on), so collect the "
            "slices you want and `break` once you've seen enough. Each "
            "`(ratio, df)` is also printed as it is produced, so you can watch "
            "progress without writing any logging yourself.\n\n"
            "Inspect each slice as it arrives — print it, log it, collect it, "
            "whatever you need — and `break` for whatever reason fits:\n\n"
            "```python\n"
            "for ratio, df in con.loop(\n"
            "    \"SELECT '{c}' AS col, count(DISTINCT {c}) AS n_distinct FROM sweep\",\n"
            "    prefix=\"WITH sweep AS (SELECT * FROM orders WHERE order_year = 2024)\",\n"
            "    c=[\"region\", \"channel\", \"promo_id\"],\n"
            "):\n"
            "    print(ratio, df)        # see each result slice as soon as it's ready\n"
            "    if ...:                 # stop whenever it makes sense to you\n"
            "        break\n"
            "```"
            f"{sample_ratio_example}\n\n"
            "This makes sampling a cheap way to get an early read on a large "
            "sweep, well before a full scan would finish — what you do with that "
            "read is up to you.\n\n"
            "Sampling happens only when `prefix` names the swept data — a "
            "`WITH name AS (...)` CTE, or the name of an existing table — and the "
            "template reads that `name`. Your base table is never modified."
        )

    return _join(
        head,
        _loop_signature(has_sample=has_sample, has_sample_ratio=has_sample_ratio),
        placeholder_doc,
        params_table,
        return_note,
        minimal_example,
        multivar_example,
        mat_section,
        sample_section,
    )


def _batched_behavior_note() -> str:
    return (
        "### Batched execution\n\n"
        "Large sweeps are run in **batches** so DuckDB executes the independent "
        "queries together as parallel pipelines — fewer round-trips and lower "
        "latency on big sweeps. This is automatic and needs no configuration: "
        "express your sweep as one `loop` over many combinations and it is "
        "batched for you. Prefer a single wide `loop` over many small ones — "
        "many tiny calls give up the parallelism."
    )


def _efficient_usage_section(
    *,
    has_sample: bool,
    is_temp: bool,
    is_perm: bool,
    has_batched: bool,
) -> str:
    """Config-aware 'use it smartly' callout — only mentions active features."""
    tips: list[str] = []
    if is_temp or is_perm:
        tips.append(
            "* **Materialize shared work once.** If every iteration reads the "
            "same big join or aggregation, put it in `prefix` as a CTE so it is "
            "computed once and reused — never recomputed per query."
        )
    if has_sample:
        tips.append(
            "* **The sample passes are cheap.** They give you results long "
            "before a full scan would finish, and you can `break` out at any "
            "point — what you do with an early read is entirely your call."
        )
    if has_batched:
        tips.append(
            "* **Sweep wide in one call.** Passing all combinations to a single "
            "`loop` lets them be batched and run in parallel; many small `loop` "
            "calls give up that benefit."
        )
    tips.append(
        "* **Trim the sweep up front.** Use `where` / `distinct` to skip "
        "combinations you don't need, rather than generating them and "
        "discarding rows from the result afterward."
    )
    return (
        "## Using duckloop efficiently\n\n"
        + "\n\n".join(tips)
    )


# ── section: the loop_sql method ───────────────────────────────────────────────

def _loop_sql_section() -> str:
    body = (
        "## The `loop_sql` method\n\n"
        "```python\n"
        "con.loop_sql(\n"
        "    template,\n"
        "    *,\n"
        "    prefix=\"\",\n"
        "    where=None,\n"
        "    distinct=False,\n"
        "    **kwargs,\n"
        ") -> tuple[str, dict]\n"
        "```\n\n"
        "Renders the looped SQL **without executing it**. Returns\n"
        "`(sql, sql_params)` where `sql_params` contains only the scalar kwargs\n"
        "that were not loop variables — i.e. the ones intended as `$name`\n"
        "DuckDB parameters.\n\n"
        "Useful for inspecting the generated SQL before running it:\n\n"
        "```python\n"
        "sql, params = con.loop_sql(\n"
        "    \"SELECT '{c}' AS col, count(*) FROM orders WHERE {c} IS NULL AND d_year = $year\",\n"
        "    c=[\"region\", \"channel\"],\n"
        "    year=2024,\n"
        ")\n"
        "print(sql)\n"
        "# SELECT 'region' AS col, count(*) FROM orders WHERE region IS NULL AND d_year = $year\n"
        "# UNION ALL\n"
        "# SELECT 'channel' AS col, count(*) FROM orders WHERE channel IS NULL AND d_year = $year\n"
        "print(params)\n"
        "# {'year': 2024}\n"
        "```"
    )
    return body


# ── section: search_attributes (only with fd primitive) ────────────────────────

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


# ── section: what it does not do ───────────────────────────────────────────────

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
        "* **No hidden iteration / driver layer.** The builders package recurring\n"
        "  SQL idioms; they don't decide *what* to ask. The caller composes them\n"
        "  into a workflow.",
    ]
    if has_fd:
        bullets.append(
            "* **No FD repair or schema modification.** `search_attributes` is\n"
            "  read-only: it reports violations but does not deduplicate, normalise,\n"
            "  or alter any data."
        )
    return "## What it does *not* do\n\n" + "\n\n".join(bullets)


# ── section: why this exists ───────────────────────────────────────────────────

def _why_this_exists(has_fd: bool, has_sample: bool) -> str:
    text = (
        "## Why this exists\n\n"
        "The pattern this replaces (paraphrased from a real analysis module):\n\n"
        "```python\n"
        "parts = []\n"
        "for c in cols:\n"
        "    parts.append(f\"\"\"\n"
        "        SELECT '{c}' AS col, count(*) AS n\n"
        "        FROM base WHERE {c} IS NULL\n"
        "    \"\"\")\n"
        "sql = \"WITH base AS (...)\\n\" + \"\\nUNION ALL\\n\".join(parts)\n"
        "df  = con.execute(sql).df()\n"
        "```\n\n"
        "becomes:\n\n"
        + _loop_call(
            has_sample,
            "    \"SELECT '{c}' AS col, count(*) AS n FROM base WHERE {c} IS NULL\",\n"
            "    prefix=\"WITH base AS (...)\",\n"
            "    c=cols,\n"
        )
    )
    if has_fd:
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
            "primitives":  ["none"] | ["fd", ...],
        }
    """
    f = _flags(active)
    optimized = f["has_batched"] or f["is_temp"] or f["is_perm"] or f["has_sample"]
    sections: list[str] = [
        _header(has_fd=f["has_fd"], optimized=optimized),
        _capabilities_table(has_fd=f["has_fd"], has_sample=f["has_sample"], single_pass=f["single_pass"]),
        _connect_section(),
    ]
    if f["has_fd"]:
        sections.append(_source_section_fd())
    sections.append("---")
    sections.append(_loop_method_section(
        has_batched=f["has_batched"],
        is_temp=f["is_temp"],
        is_perm=f["is_perm"],
        has_sample=f["has_sample"],
        has_sample_ratio=f["has_sample_ratio"],
        preview=f["preview"],
    ))
    if f["has_batched"]:
        sections.append(_batched_behavior_note())
    if optimized:
        sections.append("---")
        sections.append(_efficient_usage_section(
            has_sample=f["has_sample"],
            is_temp=f["is_temp"],
            is_perm=f["is_perm"],
            has_batched=f["has_batched"],
        ))
    sections.append("---")
    sections.append(_loop_sql_section())
    if f["has_fd"]:
        sections.append("---")
        sections.append(_search_attributes_section())
    sections.append("---")
    sections.append(_what_it_does_not_do(has_fd=f["has_fd"]))
    sections.append("---")
    sections.append(_why_this_exists(has_fd=f["has_fd"], has_sample=f["has_sample"]))
    return _join(*sections) + "\n"
