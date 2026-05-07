# duckloop

A drop-in wrapper around [`duckdb`](https://duckdb.org/) that adds
templated-sweep helpers for the "render the same query many times,
once per parameter, and combine the results" pattern.

```python
import duckloop as duckdb            # everything from duckdb is re-exported

con = duckdb.connect("db.duckdb", read_only=True)

con.execute("SELECT 1").df()         # standard duckdb still works
```

The wrapper forwards every method to the underlying
`DuckDBPyConnection`, so anything documented for `duckdb` keeps
working unchanged. The additions are:

| Method | What it does |
| --- | --- |
| `con.loop(template, ...)` | Render `template` once per element of a list / cartesian product, `UNION ALL` the rendered SQL, execute. |
| `con.loop_sql(...)` | Same as `loop()` but returns the rendered SQL string instead of executing. |
| `con.search_predicates(source, target, cols)` | Sweep one or two columns and count how many rows in each value bucket satisfy a target boolean predicate. Optional `binning="ntile"` for continuous columns. |
| `con.search_relational_predicates(source, target, cols)` | Sweep predicates of the form `A op B` where `A` and `B` are *both columns*. Optional `conj_depth=2` to AND-conjoin top-K single inequalities. |
| `con.compare_distributions(source, label, cols)` | Per-column min/max/avg/stddev/quantile split by a boolean label, with a `non_overlapping` flag for clean numeric separators. |
| `con.validate_predicates(source, ref, predicates)` | Evaluate a batch of candidate boolean predicates against a reference predicate; return a confusion matrix per candidate. |
| `con.self_join_trend(source, ...)` | Templated period-over-period self-join, optionally split into multiple labelled partitions. Supports `extra_metrics` for arbitrary aggregates alongside `metric_y1`/`metric_y2`. |
| `con.period_ratio(source, ...)` | Per-identity ratio of a metric in a target period vs reference periods. |
| `con.search_determinant_attributes(source, target, cols)` | Sweep candidate attribute sets and measure how many groups violate functional dependency `cols → target`. Returns group-level and row-level violation stats. |
| `con.count_distinct_combinations(source, cols)` | Count distinct value combinations for each candidate attribute set, with a `uniqueness_ratio` that measures how close the set is to a unique key. |

`connect()` accepts `memory_limit=` and `threads=` kwargs that emit the
matching `PRAGMA` automatically:

```python
con = duckdb.connect("warehouse.duckdb", read_only=True,
                     memory_limit="4GB", threads=4)
```

All templated builders accept a `source` argument that is **either
a plain table name or an arbitrary `SELECT`** (auto-wrapped as a CTE).
That single ergonomic lets the caller restrict / label / pre-aggregate
rows inline, without needing to materialize a temp view first.

---

## The `loop` method

```python
con.loop(
    template,
    *,
    prefix="",
    suffix="",
    separator="\nUNION ALL\n",
    where=None,
    distinct=False,
    **kwargs,
) -> DuckDBPyConnection
```

`template` is a SQL string with two kinds of placeholders:

| Syntax | Meaning | Pass as kwarg |
| --- | --- | --- |
| `{name}` | **Loop variable.** The template is rendered once per value. | `name=[...]` (a list) |
| `$name` | **SQL parameter.** Bound at execute time, never substituted into the SQL text. | `name=value` (a scalar) |

The library decides which kwargs are loop variables and which are SQL
parameters by scanning the template for `{...}` placeholders.

### Minimal example

```python
df = con.loop(
    """
    SELECT '{c}' AS col,
           count(*)                                      AS n_rows,
           min(CASE WHEN {c} <> 0 THEN residual / {c} END) AS min_ratio,
           max(CASE WHEN {c} <> 0 THEN residual / {c} END) AS max_ratio
    FROM   base
    WHERE  d_year = $year AND residual <> 0
    """,
    c=["ws_quantity", "ws_list_price", "ws_ext_ship_cost"],
    year=2001,
).df()
```

`{c}` is the loop variable (kwarg `c` is a list); `$year` is a duckdb
parameter (kwarg `year` is a scalar). The library renders three copies
of the SELECT, joins them with `UNION ALL`, and executes the result
with `year=2001` bound the normal duckdb way.

### `prefix` / `suffix`

When every iteration of the loop should reference the **same CTE**,
emit the CTE once via `prefix=` instead of letting it be repeated:

```python
df = con.loop(
    "SELECT '{c}' AS col, count(*) FROM base WHERE {c} = 0",
    prefix="""
        WITH base AS (
            SELECT * FROM web_sales JOIN date_dim USING (d_date_sk)
        )
    """,
    suffix=" ORDER BY 2 DESC",
    c=NUMERIC_AMOUNT_COLS,
).df()
```

### Multi-variable sweeps

Multiple loop variables produce a Cartesian product:

```python
df = con.loop(
    "SELECT '{a}' AS dim_a, '{b}' AS dim_b, count(DISTINCT ({a}, {b})) AS n FROM base",
    a=DIMS, b=DIMS,
).df()
```

Two filters are available to trim the product:

* `where=lambda **vars: ...` skips combinations that don't satisfy the
  predicate. The lambda is called with the loop variables as kwargs.
* `distinct=True` collapses combinations whose **multiset of values**
  is the same — `(a=x, b=y)` and `(a=y, b=x)` produce one part, not
  two. Useful for symmetric pair sweeps.

Upper-triangular pair sweep:

```python
df = con.loop(
    "SELECT '{a}' AS a, '{b}' AS b, ... FROM base",
    a=cols, b=cols,
    where=lambda a, b: a < b,
).df()
```

### Inspecting the rendered SQL

`loop_sql` does the rendering without executing, returning
`(sql, sql_params)`:

```python
sql, params = con.loop_sql(
    "SELECT '{c}' AS col, count(*) FROM base WHERE {c} = 0 AND d_year = $year",
    c=["a", "b"], year=2001,
)
print(sql)
```

### `separator`

Defaults to `"\nUNION ALL\n"`. Override for `UNION` (deduped),
`INTERSECT`, `EXCEPT`, or any other binary set operator.

---

## Templated builders

The builders below are built on top of `loop()` and `loop_sql()`.
They package the SQL idioms that recur across exploratory analysis
work: predicate sweeps, predicate evaluation against a label,
period-over-period joins, per-identity time ratios, functional
dependency violation sweeps, and
attribute-set granularity counts.

### The `source` argument convention

Every builder takes a `source` argument that is **either**:

* a plain identifier — `"my_table"` or `"schema.my_table"` (used directly),
* an arbitrary `SELECT` statement — automatically wrapped as a CTE
  `WITH _src AS (...)` so the builder can reference it many times in
  one statement.

This lets you scope a sweep to a sub-population without a separate
temp-view step:

```python
# Ad-hoc sub-population, defined inline
con.search_predicates(
    source="""
        SELECT * FROM orders
        WHERE status = 'shipped' AND ordered_year = 2024
    """,
    target_predicate="refund_amount > 0",
    cols=["region", "channel", "promo_id"],
)
```

### `search_predicates`

```python
con.search_predicates(
    source,
    target_predicate,
    cols,
    *,
    depth=1,
    min_match=1,
    pair_filter=None,
    binning=None,         # None or "ntile"
    n_bins=10,
) -> DataFrame
```

Sweep one column (`depth=1`) or every unordered column pair
(`depth=2`) and report, for each value bucket, how many rows of
`source` satisfy `target_predicate` (`match`) and how many do not
(`nonmatch`).

For continuous numeric columns, pass `binning="ntile"` to bucket each
column into `n_bins` quantile buckets before counting. Output rows
then carry `bucket_lo`/`bucket_hi` so the caller can read off the
threshold range each bucket spans. (Binning is only supported at
`depth=1`.)

| Parameter | Meaning |
| --- | --- |
| `source` | Table name or inline `SELECT`. |
| `target_predicate` | Boolean SQL expression. Defines the "true" class. |
| `cols` | Sequence of column names to sweep. |
| `depth` | `1` for per-column sweep, `2` for per-pair sweep. |
| `min_match` | Drop output rows where `match < min_match`. |
| `pair_filter` | Override the default upper-triangular `a < b` filter for `depth=2`. |
| `binning` | `None` (group by distinct values) or `"ntile"` (quantile buckets). `depth=1` only. |
| `n_bins` | Number of quantile buckets when `binning="ntile"`. |

**Output**

| mode | columns |
| --- | --- |
| `depth=1`, `binning=None`  | `col, val, match, nonmatch` |
| `depth=1`, `binning=ntile` | `col, bucket, bucket_lo, bucket_hi, match, nonmatch` |
| `depth=2`                  | `col_a, col_b, val_a, val_b, match, nonmatch` |

The caller derives shares, lift, or other rankings from the raw counts:

```python
df = con.search_predicates(
    source="orders_2024",
    target_predicate="refund_amount > 0",
    cols=["region", "channel", "promo_id", "shipping_method"],
    depth=1,
    min_match=2,
)
df["share"] = df["match"] / (df["match"] + df["nonmatch"])
df.sort_values("share", ascending=False).head(20)
```

Quantile-bucket sweep on continuous columns:

```python
df = con.search_predicates(
    source="orders_2024",
    target_predicate="refund_amount > 0",
    cols=["order_value", "ship_distance_km", "items_in_cart"],
    binning="ntile", n_bins=10,
    min_match=5,
)
# bucket_lo / bucket_hi tell you which value range concentrates refunds
```

**Common use cases:**
* Find which categorical values concentrate a target class
  (anomaly cohort, fraud flags, churners, A/B converters).
* Rule out columns whose distribution is even across the target.
* Cohort discovery: which (region, channel) pairs explain a metric
  shift.
* For continuous columns, find the value range that concentrates the
  target -- e.g., "refunds spike in the top decile of order_value".

### `search_relational_predicates`

```python
con.search_relational_predicates(
    source,
    target_predicate,
    cols,
    *,
    ops=("<", "<=", ">", ">="),
    min_match=1,
    pair_filter=None,
    conj_depth=1,
    conj_top_k=20,
) -> DataFrame
```

Sweep predicates of the form `A op B` where **`A` and `B` are both
columns** of `source` (not column-vs-value).

`cols` accepts two shapes:

* **Flat list** (`["x", "y", "z"]`): every ordered pair `(a, b)` of
  distinct columns × every `op` is evaluated.
  `O(|cols|^2 * |ops|)` SQL branches.
* **Explicit pair list** (`[(a1, b1), (a2, b2), ...]`): only those
  pairs are swept, one predicate `ai op bi` per (pair, op) combo.
  `O(|pairs| * |ops|)` branches — use this when you already know
  which column pairs to compare (e.g. paired self-join aliases) to
  avoid the n² blow-up.

For each rendered predicate, count how many rows satisfy it AND
`target_predicate` (`match`) versus AND-NOT `target_predicate`
(`nonmatch`).

With `conj_depth=2` the call additionally evaluates AND-conjunctions
of the top-`conj_top_k` single inequalities, which is the practical
way to find compound predicates like
`cs2.x < cs1.x AND cs2.y > cs1.y` without an `O(n^2)` exhaustive
search over every conjunction pair.

| Parameter | Meaning |
| --- | --- |
| `source` | Table name or inline `SELECT`. |
| `target_predicate` | Boolean SQL expression. Defines the "true" class. |
| `cols` | Either a flat list of columns (cartesian-product mode) or a list of `(lhs, rhs)` pairs (explicit-pair mode). Entries may be qualified (`"t.col"`). |
| `ops` | Comparison operators to try. Default: `("<", "<=", ">", ">=")`. |
| `min_match` | Drop output rows where `match < min_match`. |
| `pair_filter` | `callable(a, b) -> bool`. Default in flat-list mode is `a != b` (skip the trivial diagonal); pair-list mode applies no default filter. |
| `conj_depth` | `1` returns single inequalities; `2` AND-conjoins top-K. |
| `conj_top_k` | Number of top single inequalities fed into the depth-2 sweep. |

**Output**

| mode | columns |
| --- | --- |
| `conj_depth=1` | `lhs, op, rhs, match, nonmatch, share` |
| `conj_depth=2` | `predicate, match, nonmatch, share` (predicate is the AND-joined SQL string) |

```python
# Find pairs of paired-alias columns (cd1/cd2, hd1/hd2, ad1/ad2, ib1/ib2)
# whose inequality concentrates the anomaly:
df = con.search_relational_predicates(
    source="cross_sales_rows",
    target_predicate="ss_wholesale_cost > 100 AND syear = 2002",
    cols=["b_income_lower", "c_income_lower",
          "b_hd_dep_count", "c_hd_dep_count"],
    ops=("<", ">"),
    conj_depth=2,
    conj_top_k=12,
)
df.head()
# Top conjunction at recall=100% surfaces:
#   (c_hd_dep_count > b_hd_dep_count) AND (c_income_lower < b_income_lower)

# Explicit pair-list mode: sweep only the bill-vs-customer pairs we
# care about, skipping cross-pairs like (b_income_lower vs
# c_hd_dep_count). 4 pairs x 2 ops = 8 SQL branches instead of the
# 4 x 4 x 2 = 32 the flat-list mode would emit.
df = con.search_relational_predicates(
    source="cross_sales_rows",
    target_predicate="ss_wholesale_cost > 100 AND syear = 2002",
    cols=[("b_income_lower",  "c_income_lower"),
          ("b_hd_dep_count",  "c_hd_dep_count"),
          ("b_cd_purchase_estimate", "c_cd_purchase_estimate"),
          ("b_ad_market",     "c_ad_market")],
    ops=("<", ">"),
)
```

**Common use cases:**
* Schemas where the cohort-defining property is an inequality between
  two row-level columns -- e.g., paired aliases of the same dimension
  table after a self-join (`cs1.col` vs `cs2.col`, `ad1.col` vs
  `ad2.col`).
* Data-quality discovery: find rows where one column unexpectedly
  exceeds another (price > MSRP, refund > sale, ship-to demographics
  worse than bill-to demographics, etc.).
* Any time the search-for-explanation involves comparing two columns
  of the same row, not a column vs a constant.

### `compare_distributions`

```python
con.compare_distributions(
    source,
    label_predicate,
    cols,
    *,
    stats=("min", "max", "avg", "stddev"),
) -> DataFrame
```

Per-column distribution summary split by a boolean label. For each
column in `cols`, compute the requested statistics over rows where
`label_predicate` is TRUE (the *positive* bucket) and rows where it
is FALSE (the *negative* bucket), in one round-trip. When both `min`
and `max` are requested, the output also includes a
`non_overlapping` flag — TRUE when the positive range lies entirely
above or entirely below the negative range, i.e. a clean threshold
separator exists.

| Parameter | Meaning |
| --- | --- |
| `source` | Table name or inline `SELECT`. |
| `label_predicate` | Boolean SQL expression. TRUE = positive bucket. |
| `cols` | Numeric (or other orderable) columns to summarize. |
| `stats` | Subset of `{min, max, avg, stddev, median, p10, p25, p75, p90}`. |

**Output**

`col, n_pos, n_neg, {stat}_pos, {stat}_neg ...` plus
`non_overlapping` when both `min` and `max` are requested.

```python
df = con.compare_distributions(
    source="orders_2024",
    label_predicate="refund_amount > 0",
    cols=["order_value", "ship_distance_km", "items_in_cart",
          "discount_pct"],
    stats=("min", "max", "avg", "median", "p90"),
)
df.query("non_overlapping")  # columns that perfectly separate refunds
```

**Common use cases:**
* "How does the cohort differ from the baseline?" inspection.
* Identify numeric columns whose ranges cleanly separate positive
  from negative.
* Sanity-check that a candidate cohort is meaningfully different
  from the rest of the population.

### `validate_predicates`

```python
con.validate_predicates(
    source,
    reference_predicate,
    predicates,
    *,
    scope_predicate="TRUE",
) -> DataFrame
```

Evaluate a batch of candidate boolean predicates against a reference
predicate, in one round-trip. The reference predicate is treated as
the ground-truth label.

| Parameter | Meaning |
| --- | --- |
| `source` | Table name or inline `SELECT`. |
| `reference_predicate` | Boolean SQL expression. The "ground truth". |
| `predicates` | Iterable of candidate boolean SQL expressions. |
| `scope_predicate` | Optional restriction on which rows count toward TP/FP/FN/TN. Default `"TRUE"`. |

**Output**

`predicate, tp, fp, fn, tn, recall, precision`

`recall` is `tp / (tp + fn)` (fraction of reference-positive rows
captured); `precision` is `tp / (tp + fp)` (fraction of captured rows
that are reference-positive).

```python
con.validate_predicates(
    source="orders_2024",
    reference_predicate="refund_amount > 0",
    predicates=[
        "channel = 'mobile'",
        "channel = 'mobile' AND region = 'EU'",
        "promo_id IS NOT NULL AND shipping_method = 'air'",
    ],
)
```

Predicate strings can contain single quotes (string literals) -- the
label column SQL-escapes them automatically.

**Common use cases:**
* Search for the rule that best separates a labelled class.
* Compare several candidate cohort definitions side by side.
* Evaluate heuristics or proposed eligibility rules against an oracle.

### `self_join_trend`

```python
con.self_join_trend(
    source,
    *,
    join_on,
    period_col,
    metric_y1,
    metric_y2,
    period_offset=1,
    extra_join_predicate="TRUE",
    partitions=None,
    extra_group_by=(),
    extra_metrics=None,
) -> DataFrame
```

Self-join `source` to itself on `join_on` with
`cs2.period_col = cs1.period_col + period_offset`. Aggregate
`metric_y1` over the cs1 (earlier-period) side and `metric_y2` over
the cs2 (later-period) side. If `partitions` is supplied, each
labelled partition produces one UNION-ALL part with rows restricted
to that predicate, so multiple subgroups end up side-by-side in one
result.

| Parameter | Meaning |
| --- | --- |
| `source` | Table name or inline `SELECT`. |
| `join_on` | Identity columns matched between cs1 and cs2 (e.g. `["product_id", "store_id"]`). |
| `period_col` | Column carrying the period (year, month, week, ...). |
| `metric_y1`, `metric_y2` | SQL aggregate expressions. Use `cs1.col` / `cs2.col` to reference the respective sides. |
| `period_offset` | Default `1`. `cs2.period_col = cs1.period_col + period_offset`. |
| `extra_join_predicate` | Default `"TRUE"`. Extra ON clause. Use `cs1.`/`cs2.` prefixes. |
| `partitions` | `{label: row_predicate}`. Default `{"all": "TRUE"}`. |
| `extra_group_by` | Additional cs1 columns to GROUP BY for finer slicing. |
| `extra_metrics` | `{output_alias: SQL aggregate expression}`. Each entry adds a column to the output alongside `metric_y1`/`metric_y2`. Use when the trend you're reproducing has more than two aggregates (e.g. a `COUNT(DISTINCT ...)` row count). |

**Output**

`partition, period1, period2, metric_y1, metric_y2, n_pairs` plus
each `extra_metrics` alias and any `extra_group_by` columns.

```python
con.self_join_trend(
    source="store_sales_summary",
    join_on=["product_id", "store_id"],
    period_col="year",
    metric_y1="SUM(cs1.units) * 1.0 / NULLIF(SUM(cs1.n), 0)",
    metric_y2="SUM(cs2.units) * 1.0 / NULLIF(SUM(cs2.n), 0)",
    extra_join_predicate="cs2.units <= cs1.units",
    partitions={
        "treatment": "experiment_arm = 'B'",
        "control":   "experiment_arm = 'A'",
    },
)
```

**Common use cases:**
* Year-over-year sales / activity comparisons.
* Cohort retention metrics across consecutive time windows.
* A/B vs control trend differences in one query.
* Before/after measurements split by attribute.

### `period_ratio`

```python
con.period_ratio(
    source,
    *,
    metric,
    identity_cols,
    period_col,
    target_period,
    reference_periods,
    aggregate="AVG",
) -> DataFrame
```

For each identity (defined by `identity_cols`) present in **both** the
`target_period` and the union of `reference_periods`, compute the
ratio `aggregate(metric in target) / aggregate(metric in reference)`.

| Parameter | Meaning |
| --- | --- |
| `source` | Table name or inline `SELECT`. |
| `metric` | Per-row SQL expression. |
| `identity_cols` | Columns identifying the same entity across periods. |
| `period_col` | Column containing the period identifier. |
| `target_period` | Period value to investigate. |
| `reference_periods` | Period values used as baseline. |
| `aggregate` | DuckDB aggregate name. `"AVG"` (default), `"SUM"`, `"MEDIAN"` (rewritten as `quantile_cont(.., 0.5)`), etc. |

**Output**

One row per matched identity: `identity_cols..., m_spike, m_ref, ratio`,
sorted by ratio descending. (`m_spike` is the target-period aggregate;
`m_ref` is the reference-period aggregate.)

```python
con.period_ratio(
    source="prices",
    metric="unit_price",
    identity_cols=["product_id", "region"],
    period_col="month",
    target_period="2025-04",
    reference_periods=["2025-01", "2025-02", "2025-03"],
    aggregate="MEDIAN",
)
```

**Common use cases:**
* Identify items whose price drifted between periods.
* Find customers whose spend doubled in a window.
* Detect constant-factor inflation in ETL pipelines (e.g.,
  upstream feed multiplied a column by some factor for a subset of
  rows).
* Surface relative-value outliers whose absolute value stays within
  the normal range.

### `search_determinant_attributes`

```python
con.search_determinant_attributes(
    source,
    target,
    cols,
    *,
    depth=1,
    filter_predicate="TRUE",
    pair_filter=None,
) -> DataFrame
```

For each candidate attribute set, group `source` by that set and count the
number of distinct values of `target` per group. A group with more than one
distinct target value is a *violation* of the functional dependency
`cols → target`. Returns one row per candidate with both group-level and
row-level violation statistics.

`cols` accepts two shapes:

* **Flat list** (`["x", "y", "z"]`): auto mode. `depth=1` tests each column
  individually; `depth=2` tests every upper-triangular pair `(a, b)` with
  `a < b`. `O(|cols|)` or `O(|cols|²/2)` SQL branches.
* **Explicit list of sets** (`[["x"], ["x","y"], ["x","y","z"]]`): each entry
  is tested as-is, regardless of size. `depth` and `pair_filter` are ignored.
  `O(|sets|)` SQL branches.

Pass a pre-joined `SELECT` as `source` to sweep attributes that span multiple
tables without materialising a temp view.

| Parameter | Meaning |
| --- | --- |
| `source` | Table name or inline `SELECT`. |
| `target` | Column whose functional determination is being tested. |
| `cols` | Flat list (auto mode) or explicit list of column sets. |
| `depth` | Auto mode only. `1` sweeps single columns; `2` sweeps pairs. |
| `filter_predicate` | Boolean SQL expression restricting which rows are considered. Default `"TRUE"`. |
| `pair_filter` | `callable(a, b) -> bool`. Auto `depth=2` only. Default `a < b`. |

**Output**

| Column | Meaning |
| --- | --- |
| `lhs` | String representation of the candidate attribute set. |
| `violations` | Groups with more than one distinct target value. 0 = FD holds exactly. |
| `clean_groups` | Groups with at most one distinct target value (including all-NULL groups). |
| `total_groups` | `violations + clean_groups`. |
| `max_d` | Worst-case distinct target values in a single group. |
| `avg_d` | Average distinct target values per group. |
| `n_violation_rows` | Rows belonging to a violating group. |
| `n_clean_rows` | Rows belonging to a clean group. |
| `total_rows` | `n_violation_rows + n_clean_rows`. |
| `violation_rate` | `violations / total_groups`. |
| `row_violation_rate` | `n_violation_rows / total_rows`. Near-zero means the FD holds for almost all data even if a few groups formally violate it. |

Sorted by `violations` ascending, then `n_violation_rows` ascending, so
exact-FD candidates surface first.

```python
# Auto depth=1: which single column already determines net_profit?
df = con.search_determinant_attributes(
    source="store_sales",
    target="ss_net_profit",
    cols=["ss_store_sk", "ss_item_sk", "ss_promo_sk", "ss_ticket_number"],
    depth=1,
)
df[df["violations"] == 0]  # exact single-column FDs

# Auto depth=2: which column pair fully determines net_profit?
con.search_determinant_attributes(
    source="store_sales",
    target="ss_net_profit",
    cols=["ss_store_sk", "ss_item_sk", "ss_promo_sk", "ss_ticket_number"],
    depth=2,
)

# Explicit mode: test specific sets of any size, including cross-table joins
con.search_determinant_attributes(
    source="""
        SELECT ss.*, d.d_year
        FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
    """,
    target="ss_net_profit",
    cols=[
        ["ss_ticket_number"],
        ["ss_store_sk", "d_year"],
        ["ss_item_sk", "ss_promo_sk"],
    ],
)

# Filter to a sub-population before testing
con.search_determinant_attributes(
    source="store_sales",
    target="ss_net_profit",
    cols=["ss_store_sk", "ss_item_sk"],
    depth=1,
    filter_predicate="ss_quantity > 0",
)
```

**Common use cases:**
* Find which single attribute (or minimal set) uniquely determines a derived
  column — i.e., discover functional dependencies in the data.
* Quantify how "close" a near-FD is via `violation_rate` and
  `row_violation_rate` — a low rate may indicate fixable data-quality noise
  rather than a fundamentally wrong hypothesis.
* Sweep cross-table attribute combinations when the determinant may span
  multiple joined tables.

### `count_distinct_combinations`

```python
con.count_distinct_combinations(
    source,
    cols,
    *,
    depth=1,
    filter_predicate="TRUE",
    pair_filter=None,
) -> DataFrame
```

For each attribute set in `cols`, count how many distinct value combinations
appear in `source`. The `uniqueness_ratio` output tells you how close a
candidate is to being a unique key: 1.0 means the set identifies every row
uniquely.

`cols` accepts the same two shapes as `search_determinant_attributes`:
a flat list (auto mode, `depth=1` or `depth=2`) or an explicit list of
column sets of any size.

| Parameter | Meaning |
| --- | --- |
| `source` | Table name or inline `SELECT`. |
| `cols` | Flat list (auto mode) or explicit list of column sets. |
| `depth` | Auto mode only. `1` sweeps single columns; `2` sweeps pairs. |
| `filter_predicate` | Boolean SQL expression restricting which rows are counted. Default `"TRUE"`. |
| `pair_filter` | `callable(a, b) -> bool`. Auto `depth=2` only. Default `a < b`. |

**Output**

`attr_set, n_distinct, total_rows, uniqueness_ratio`

Sorted by `n_distinct` descending (most granular candidates first).

```python
# How many distinct values does each column have?
con.count_distinct_combinations(
    source="store_sales",
    cols=["ss_store_sk", "ss_item_sk", "ss_promo_sk", "ss_ticket_number"],
    depth=1,
)

# Explicit sets of varying size
con.count_distinct_combinations(
    source="store_sales",
    cols=[
        ["ss_ticket_number"],
        ["ss_store_sk", "ss_item_sk"],
        ["ss_store_sk", "ss_item_sk", "ss_promo_sk"],
    ],
)
```

**Common use cases:**
* Understand the granularity of candidate attribute sets before running a
  full FD sweep — a set with `uniqueness_ratio = 1.0` is already a unique
  key and trivially determines everything.
* Compare how much additional discrimination each extra attribute provides
  (e.g. does adding `ss_promo_sk` to `ss_store_sk, ss_item_sk` increase
  `n_distinct` meaningfully?).
* Quickly rule out low-cardinality columns that cannot possibly determine
  a high-cardinality target.

---

## End-to-end example: explaining a metric shift

Suppose a sales dashboard shows the average wholesale-cost-per-unit
spiked in 2024 vs prior years. We want to identify which subset of
customers / products / stores is responsible.

```python
import duckloop as duckdb
con = duckdb.connect("warehouse.duckdb", read_only=True,
                     memory_limit="4GB", threads=4)

# 1. Per-identity ratio: which (product, store) pairs shifted?
ratios = con.period_ratio(
    source="wholesale_summary",
    metric="cost_per_unit",
    identity_cols=["product_id", "store_id"],
    period_col="year",
    target_period=2024,
    reference_periods=[2021, 2022, 2023],
    aggregate="MEDIAN",
)
shifted = ratios.query("ratio >= 1.5")  # rough cut

# 2a. Categorical sweep: which attribute values concentrate the shift?
con.register("shifted_keys", shifted[["product_id", "store_id"]])
target = ("(product_id, store_id) IN "
          "(SELECT (product_id, store_id) FROM shifted_keys)")
top_columns = con.search_predicates(
    source="SELECT w.* FROM wholesale_summary w WHERE w.year = 2024",
    target_predicate=target,
    cols=["category", "channel", "supplier_region", "promo_tier"],
    depth=1, min_match=3,
)

# 2b. Continuous-column sweep: any value range that concentrates it?
con.search_predicates(
    source="SELECT w.* FROM wholesale_summary w WHERE w.year = 2024",
    target_predicate=target,
    cols=["order_value", "ship_distance_km"],
    binning="ntile", n_bins=10,
)

# 2c. Distribution comparison: are any numeric columns cleanly
#     separated by the cohort label?
con.compare_distributions(
    source="SELECT w.* FROM wholesale_summary w WHERE w.year = 2024",
    label_predicate=target,
    cols=["order_value", "ship_distance_km", "discount_pct"],
    stats=("min", "max", "avg", "p90"),
)

# 2d. Cross-column relational sweep -- catches inequalities like
#     "ship_to_income < bill_to_income AND ship_to_deps > bill_to_deps".
#     Useful whenever the schema has paired aliases (cs1/cs2, ad1/ad2,
#     etc.). conj_depth=2 AND-conjoins the top-K single inequalities.
con.search_relational_predicates(
    source="SELECT w.* FROM wholesale_summary w WHERE w.year = 2024",
    target_predicate=target,
    cols=["bill_to_income", "ship_to_income",
          "bill_to_deps",   "ship_to_deps"],
    ops=("<", ">"),
    conj_depth=2,
)

# 3. Compare a few candidate hypotheses for the cohort definition.
con.validate_predicates(
    source="wholesale_summary",
    scope_predicate="year = 2024",
    reference_predicate=target,
    predicates=[
        "supplier_region = 'APAC'",
        "supplier_region = 'APAC' AND channel = 'wholesale'",
        "promo_tier IS NULL AND category = 'electronics'",
    ],
)

# 4. Trend split: does the candidate cohort show the year-over-year
#    spike that the rest of the data does not? extra_metrics adds the
#    same row-count metric the original dashboard query used.
con.self_join_trend(
    source="wholesale_summary",
    join_on=["product_id", "store_id"],
    period_col="year",
    metric_y1="AVG(cs1.cost_per_unit)",
    metric_y2="AVG(cs2.cost_per_unit)",
    extra_metrics={
        "n_product_stores":
            "COUNT(DISTINCT cs1.product_id || '|' || cs1.store_id)",
    },
    partitions={
        "candidate": "supplier_region = 'APAC' AND channel = 'wholesale'",
        "rest":      "NOT (supplier_region = 'APAC' AND channel = 'wholesale')",
    },
)
```

The workflow is a handful of DB round-trips. Each builder is
independent, returns a DataFrame, and composes via Python — there's
no opinionated "diagnose" entry point in the library, just templates
for the SQL shapes that recur in cohort discovery.

**A note on which sweep to reach for first.** Categorical equality
sweeps (`search_predicates` without binning) and continuous-column
quantile sweeps (`binning="ntile"`) and cross-column relational
sweeps (`search_relational_predicates`) cover three structurally
different kinds of cohort. If a "no clean predicate" conclusion comes
out of one alone, run the other two before declaring the search
exhaustive.

---

## What it does *not* do

* **No string interpolation of SQL parameters.** Anything passed via
  `$name` goes through duckdb's prepared-statement binding, the same
  as `con.execute(sql, params)`.
* **No identifier quoting.** Loop variables and template-substituted
  values are inserted with `str.format`, so the value is whatever you
  put in the list. If you pass user-controlled column names through
  any builder, validate them yourself first — the same advice as
  building any SQL with f-strings.
* **No template caching.** Each call re-renders. The cost is
  negligible compared to query execution.
* **No hidden iteration / driver layer.** The templated builders
  package recurring SQL idioms; they don't decide *what* to ask. The
  caller composes them into a workflow.

---

## Why this exists

The pattern this replaces (paraphrased from a real analysis module):

```python
parts = []
for c in cols:
    parts.append(f"""
        SELECT '{c}' AS col, ...
        FROM base WHERE {c} <> 0
    """)
sql = enriched_base_cte() + "\nUNION ALL\n".join(parts)
df  = con.execute(sql, {"year": year}).df()
```

becomes:

```python
df = con.loop(
    "SELECT '{c}' AS col, ... FROM base WHERE {c} <> 0",
    prefix=enriched_base_cte(),
    c=cols, year=year,
).df()
```

And the same idiom, repeated for confusion-matrix sweeps,
period-over-period joins, and per-identity ratios, becomes one of the
four builders above instead of a fresh hand-rolled query each time.
