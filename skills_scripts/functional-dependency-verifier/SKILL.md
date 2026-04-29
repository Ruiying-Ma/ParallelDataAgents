---
name: functional-dependency-verifier
description: Verify functional dependencies in a database. Use when given a list of (attributes, target) pairs and need to check whether each set of attributes functionally determines its target attribute. Returns violation statistics per pair, or an error message if execution errors occur for that pair.
allowed-tools: Bash(python *)
---

# Functional Dependency Verifier

A set of attributes X functionally determines attribute Y (X → Y) if and only if any two rows that agree on all attributes in X also agree on Y — i.e., the values of X uniquely determine the value of Y.

Given a list of pairs, each specifying X and Y, verify whether X → Y holds in the database. Returns one result per pair: violation statistics, or an error message if an execution error occurs for that pair (e.g., invalid column reference, missing join condition).

## Input Format

Pass a JSON array as a string argument, where each element is a dictionary with:
- `"attributes"`: list of column references in `"table.column"` format (the determinant set X)
- `"target"`: a single column reference in `"table.column"` format (the dependent attribute Y)
- `"join_on"`: list of `["table1.col", "table2.col"]` pairs specifying join conditions (required when attributes or target span multiple tables)

## Usage

```bash
python .claude/skills/functional-dependency-verifier/scripts/verify.py '<json_array>'
```

Single-table example:
```json
[{"attributes": ["orders.customer_id"], "target": "orders.customer_name"}]
```

Multi-table example:
```json
[{
  "attributes": ["orders.customer_id", "customers.region"],
  "target": "customers.country",
  "join_on": [["orders.customer_id", "customers.id"]]
}]
```

The script verifies all pairs in parallel and prints a JSON array, one entry per pair.

On execution error (e.g., invalid column reference, missing join condition): a string containing the error message.

Otherwise an object with these keys:

| Key | Type | Meaning |
|---|---|---|
| `fd_holds` | bool | `true` iff `violating_groups == 0` (convenience flag) |
| `max_distinct` | int | Largest count of distinct target values seen in any single group. `1` ⇒ FD holds. |
| `violating_groups` | int | Number of groups (distinct attribute tuples) where the target took more than one value |
| `violating_rows` | int | Total rows that fall inside violating groups — measures the *scale* of the violation, not just how many groups are affected |
| `total_groups` | int | Number of distinct attribute tuples in the joined data |
| `total_rows` | int | Rows considered after the joins |
| `distinct_targets` | int | Distinct target values across all rows (target's overall cardinality) |
| `max_group_size` | int | Row count in the largest group |
| `avg_group_size` | float | `total_rows / total_groups`. **Crucial triviality check:** if ≈ 1.0 the determinant is essentially row-unique, so the FD holds *vacuously* and tells you nothing about real structure. |
| `null_target_rows` | int | Rows where target is NULL. Note `COUNT(DISTINCT)` ignores NULLs, so a group of all-NULL targets shows as `max_distinct=0` — this counter surfaces them. |

**Reading the output**

- `fd_holds=true` *and* `avg_group_size ≫ 1` ⇒ a meaningful FD that genuinely clusters rows.
- `fd_holds=true` *and* `avg_group_size ≈ 1` ⇒ trivially holding because each row has its own attribute tuple. You probably need to look for a smaller, non-trivial determinant, or accept that the target is row-level and not derivable from a coarser key.
- `fd_holds=false` with high `violating_groups` but tiny `violating_rows` ⇒ FD almost holds; only a handful of edge cases break it.
- `fd_holds=false` with `max_distinct` close to `distinct_targets` ⇒ the determinant has almost no constraining power.
- `null_target_rows > 0` is worth inspecting separately; the FD machinery treats NULL specially via `COUNT(DISTINCT)`.
