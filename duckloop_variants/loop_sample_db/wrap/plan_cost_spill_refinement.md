# plan_cost spill-footprint refinement — implementation note

Target file: `duckloop_variants/loop_sample_db/wrap/_plan_cost.py`
Target function: `plan_cost(root, group_cols, ndv_map, width_map, dcol, dcol_ndv, budget, w=W)`

## 0. What this note is

`plan_cost` currently estimates each blocking operator's in-memory working set
`ws` with only its leading term: group-key width for aggregate, a flat 16
bytes/row for join and sort. That undercounts the real footprint (it drops the
hash/pointer arrays, aggregate state, validity bitmaps, stored hashes, payload
widths). This note lists every refinement that is derivable **from inputs
plan_cost already has** — the physical `EXPLAIN (FORMAT json)` tree, the parser
AST, the sidecar `{col: NDV}` / `{col: width}` maps, and `budget` — and gives
code-level instructions to add each.

### Critical invariant — do not break

- These terms refine **`ws`** (the working set tested by `if ws <= budget`).
  They must NOT change the base cost `e` (`e = inp` / `build+probe` / `n log n`).
  `e` stays row-based; only `ws` gets richer.
- `width_map` is identical on the sample side and the full side (widths don't
  change with scale; only cardinalities/NDV do). So every width term added below
  is the same on both sides and cancels in the `Ef/Es` ratio EXCEPT through the
  `ws <= budget` threshold and the `passes = ceil(ws/budget)` multiplier — which
  is exactly the spill-cliff behavior we want to sharpen. Adding these does not
  distort non-spilling queries.
- Keep the "any failure returns None" contract: wrap any new parsing in
  try/except and fall back to the current crude term on failure.

## 1. Inventory of additions (all LOW complexity unless noted)

| id | term | class | where | complexity |
|----|------|-------|-------|-----------|
| #1 | aggregate per-group state `Σ agg.state_size` | agg | `_AGG` branch | low |
| #2 | validity bitmap `ceil(ncols/8)` per row | agg, join, sort | all branches | low |
| #3 | stored hash `+8` per row | agg, join | `_AGG`,`_JOIN` | trivial |
| #4 | aggregate pointer array `NextPow2(G*1.5)*8` | agg | `_AGG` | trivial |
| #5 | join next-pointer `+8` per build row | join | `_JOIN` | trivial |
| #6 | join pointer table `NextPow2(build*2.0)*8` | join | `_JOIN` | trivial |
| #7 | real widths for join key/payload cols (not flat 16) | join | `_JOIN` + resolver | low (base) / med (payload) |
| #8 | real widths for sort key/payload cols (not flat 16) | sort | `_SORT` + resolver | low (base) / med (payload) |
| #10 | columnar CTE width `rows*Σ physical_width(out)` | materialize | `estimate_loop_time` (separate fn) | low |
| #12 | precise per-operator retained-column set via `#i` threading | join, sort | resolver Tier B | med (OPTIONAL) |

`#9` (joint distinct-pair NDV) and `#11` (retained rows) are intentionally NOT
here: we reuse DuckDB's estimated cardinality for rows, and the existing
`per_group_distinct = min(dcol_ndv, inp/G)` term stands in for distinct pairs.

## 2. New module-level constants (top of file, near `W`)

```python
_HT_ENTRY        = 8      # ht_entry_t bytes (agg + join pointer array)
_AGG_LOAD_FACTOR = 1.5    # aggregate_hashtable LOAD_FACTOR
_JOIN_LOAD_FACTOR = 2.0   # join DEFAULT_LOAD_FACTOR
_HASH_BYTES      = 8      # stored per-row hash
_NEXT_PTR        = 8      # join build-row next pointer
_DEFAULT_WIDTH   = 8      # missing-column width fallback (matches current .get(c, 8))
```

## 3. Helpers to add

### 3a. NextPow2 and validity

```python
def _next_pow2(n):
    n = max(int(n), 1)
    return 1 << (n - 1).bit_length()

def _flag_width(ncols):
    return (max(int(ncols), 1) + 7) // 8   # ceil(ncols/8)
```

### 3b. Aggregate state size, by function name (#1)

Parse `extra_info["Aggregates"]` (a list of strings like `"sum(#3)"`,
`"count(DISTINCT #2)"`). Return the FIXED per-group state bytes. Exact-DISTINCT
aggregates return 0 here — their cost is the separate `per_group_distinct` term
already in the code, so we don't double count.

```python
import re

def _agg_fn_name(agg_text):
    m = re.match(r"\s*([A-Za-z_][A-Za-z0-9_]*)\s*\(", agg_text or "")
    return m.group(1).lower() if m else ""

def _agg_is_distinct(agg_text):
    return "distinct" in (agg_text or "").lower()

def _agg_state_bytes(agg_text):
    if _agg_is_distinct(agg_text):
        return 0                      # handled by per_group_distinct term
    fn = _agg_fn_name(agg_text)
    if fn in ("count", "count_star"):                       return 8
    if fn in ("sum", "sumkahan"):                           return 16   # int sum -> hugeint (approx)
    if fn == "avg":                                         return 16   # (count,sum) pair
    if fn in ("stddev", "stddev_samp", "stddev_pop",
              "var_samp", "var_pop", "variance"):           return 24
    if fn in ("min", "max", "first", "last",
              "arg_min", "arg_max"):                        return 8    # ~ arg width; 8 default
    if fn in ("string_agg", "listagg", "list", "array_agg"): return 8   # pointer; heap ignored
    if fn == "approx_count_distinct":                       return 12288  # ~12 KB HLL sketch
    return 8

def _aggregates_of(node):
    ei = node.get("extra_info")
    aggs = ei.get("Aggregates") if isinstance(ei, dict) else None
    if isinstance(aggs, str):
        aggs = [aggs]
    return aggs or []
```

### 3c. Column-width resolver for join/sort (#7, #8, #12)

Tiered. Tier A (base names from `extra_info`) is enough for the common case;
Tier B (`#i` threading) is optional and deferrable to the safe fallback.

```python
def _cols_from_conditions(cond_text):
    # "ss_item_sk = i_item_sk AND a = b" -> ['ss_item_sk','i_item_sk','a','b']
    return re.findall(r"[A-Za-z_][A-Za-z0-9_]*", cond_text or "")

def _row_width_from_names(names, width_map):
    seen, total = set(), 0
    for c in names:
        if c in width_map and c not in seen:
            seen.add(c); total += width_map[c]
    return total

def _join_row_width(node, width_map, subtree_sql, conn):
    """Tier A: key columns from Conditions (base cols in sidecar).
    Payload: safe over-count via projected_row_width of the build subtree.
    Fallback: 16."""
    ei = node.get("extra_info") or {}
    keys = _cols_from_conditions(ei.get("Conditions", "")) if isinstance(ei, dict) else []
    kw = _row_width_from_names(keys, width_map)
    # payload fallback: reuse existing _projected_row_width over the subtree SQL
    try:
        pw = _projected_row_width(conn, subtree_sql, width_map) if subtree_sql else 0
    except Exception:
        pw = 0
    body = kw + pw
    return (body if body > 0 else 16) + _HASH_BYTES + _NEXT_PTR

def _sort_row_width(node, width_map, subtree_sql, conn):
    ei = node.get("extra_info") or {}
    keys = _cols_from_conditions(ei.get("Order By", "")) if isinstance(ei, dict) else []
    kw = _row_width_from_names(keys, width_map)
    try:
        pw = _projected_row_width(conn, subtree_sql, width_map) if subtree_sql else 0
    except Exception:
        pw = 0
    body = kw + pw
    return body if body > 0 else 16
```

NOTE on `subtree_sql`/`conn`: `plan_cost` today has neither the per-node SQL nor
a connection. Two options:
1. **Cheapest:** skip payload, pass `subtree_sql=None`. Then join width =
   `key_width + 16 + 8 + 8` and sort width = `key_width or 16`. Still far better
   than flat 16 because it adds the pointer arrays (#6) which dominate.
2. **Full:** thread the `conn` and the operator's originating SQL into
   `plan_cost` (new optional args) so `_projected_row_width` can run. This is the
   Tier-B payload path (#12). Defer unless base-tier proves insufficient.

Recommend option 1 first — the pointer arrays (#4/#6), not payload width, are the
dominant missing mass.

## 4. Exact edits to `plan_cost`

### 4a. `_AGG` branch — replace the `ws` computation

Current:
```python
if name in _AGG:
    g = min(prod_ndv, inp) if group_cols else eff
    g = max(int(g), 1)
    per_group_distinct = min(dcol_ndv, max(inp / g, 1)) if (dcol and dcol_ndv) else 0
    group_row_width = key_width + per_group_distinct * dwidth
    ws = g * group_row_width
    if ws <= budget:
        e = inp
    else:
        passes = math.ceil(ws / budget)
        e = inp * (1 + 2 * w * passes)
        spill_ops.add("agg")
```

Refined (add #1, #2, #3, #4; keep the distinct term and the whole `e` logic):
```python
if name in _AGG:
    g = min(prod_ndv, inp) if group_cols else eff
    g = max(int(g), 1)
    per_group_distinct = min(dcol_ndv, max(inp / g, 1)) if (dcol and dcol_ndv) else 0

    aggs = _aggregates_of(node)                              # #1
    state = sum(_agg_state_bytes(a) for a in aggs)           # #1
    flag = _flag_width(len(group_cols) + len(aggs))          # #2
    group_row_width = (flag + key_width + state + _HASH_BYTES # #2,#3
                       + per_group_distinct * dwidth)         # (existing distinct)
    data = g * group_row_width
    table = _next_pow2(g * _AGG_LOAD_FACTOR) * _HT_ENTRY      # #4
    ws = data + table

    if ws <= budget:
        e = inp
    else:
        passes = math.ceil(ws / budget)
        e = inp * (1 + 2 * w * passes)
        spill_ops.add("agg")
```

### 4b. `_JOIN` branch — replace the `ws` computation

Current:
```python
elif name in _JOIN:
    if ch:
        build, probe = min(ch), max(ch)
        ws = build * 16
        if ws <= budget:
            e = build + probe
        else:
            passes = math.ceil(ws / budget)
            e = (build + probe) * (1 + 2 * w * passes)
            spill_ops.add("join")
    else:
        e = eff
```

Refined (add #2, #3, #5, #6, #7 — `e` unchanged). Using option-1 resolver
(no subtree SQL):
```python
elif name in _JOIN:
    if ch:
        build, probe = min(ch), max(ch)
        row_bytes = _join_row_width(node, width_map, None, None)  # #2,#3,#5,#7 (payload skipped)
        data = build * row_bytes
        table = _next_pow2(build * _JOIN_LOAD_FACTOR) * _HT_ENTRY  # #6
        ws = data + table
        if ws <= budget:
            e = build + probe
        else:
            passes = math.ceil(ws / budget)
            e = (build + probe) * (1 + 2 * w * passes)
            spill_ops.add("join")
    else:
        e = eff
```
(With option 1, `_join_row_width` returns `key_width + 16 + 8 + 8`; add `_flag_width`
of the key count inside it if you want #2 on the join too.)

### 4c. `_SORT` branch — replace only the `ws` line

Current:
```python
elif name in _SORT:
    e = inp * max(math.log2(max(inp, 2)), 1.0)
    ws = inp * 16
    if ws > budget:
        runs = math.ceil(ws / budget)
        e += inp * 2 * max(math.ceil(math.log2(max(runs, 2))), 1) * w
        spill_ops.add("sort")
```

Refined (#8; `e` and the run-merge term unchanged):
```python
elif name in _SORT:
    e = inp * max(math.log2(max(inp, 2)), 1.0)
    row_bytes = _sort_row_width(node, width_map, None, None)   # #8 (payload skipped in option 1)
    ws = inp * row_bytes
    if ws > budget:
        runs = math.ceil(ws / budget)
        e += inp * 2 * max(math.ceil(math.log2(max(runs, 2))), 1) * w
        spill_ops.add("sort")
```

## 5. #10 — CTE / materialize columnar width (separate function)

Not in `plan_cost`. In `estimate_loop_time`, the write term already uses
`_projected_row_width(sample_conn, cte_body, width)`. Upgrade = sum widths of the
CTE body's ACTUAL output columns instead of all referenced columns. Cheapest
improvement: keep `_projected_row_width` (it is already a safe over-count). Only
change if the over-count proves too loose; then parse the outermost SELECT list
of `cte_body` and sum those column widths. Low priority.

## 6. Order of implementation (by mass recovered per line of code)

1. #4 + #6 pointer arrays — biggest missing term, ~4 lines total, no parsing.
2. #1 aggregate state — needs `_aggregates_of` + `_agg_state_bytes`, ~25 lines.
3. #2 + #3 + #5 constants — fold into the row-width expressions, ~3 lines.
4. #7 + #8 base-column key widths via `_join_row_width`/`_sort_row_width` option 1.
5. (Optional) #12 payload via subtree SQL threading — only if base tier too low.

## 7. Validation

- Re-run the demo in the scratchpad (`per_op.py`): confirm the refined `ws`
  values rise (aggregate/join now include the pointer array) and that the spill
  cliff moves to a realistic budget. The `Ef/Es` ratio for a NON-spilling query
  should stay close to its current value (width terms cancel across sides).
- Compare predicted spill boolean against `EXPLAIN (ANALYZE, FORMAT json)`
  ground truth: `system_peak_temp_dir_size > 0` means it really spilled. Sweep a
  few `memory_limit` values and check the predicted crossing lines up.
- Guard every new parse (`_aggregates_of`, `_cols_from_conditions`) in
  try/except; on any failure fall back to the old flat term so the None-contract
  and existing behavior are preserved.
