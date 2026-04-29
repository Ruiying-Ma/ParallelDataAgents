---
name: functional-dependency-verifier
description: Verify functional dependencies in a database. Use when given a list of (attributes, target) pairs and need to check whether each set of attributes functionally determines its target attribute.
allowed-tools: Bash(python *)
---

# Functional Dependency Verifier

A set of attributes X functionally determines attribute Y (X → Y) if and only if any two rows that agree on all attributes in X also agree on Y — i.e., the values of X uniquely determine the value of Y.

Given a list of pairs, each specifying X and Y, verify whether X → Y holds in the database. Returns a list of booleans, one per pair.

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

The script verifies all pairs in parallel and prints a list, one entry per pair:
- On success: `{"max_distinct": <int>, "violating_groups": <int>}`, where `max_distinct` is the maximum number of distinct target values across all attribute groups, and `violating_groups` is the number of groups with more than one distinct target value. An FD holds iff `violating_groups == 0`.
- On error: a string containing the error message.
