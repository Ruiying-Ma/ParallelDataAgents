# Decomposing a fused query into per-candidate pieces

Each folder `results_main/abl/fused_decomp/queries/<name>/` holds `original.sql`: one statement a vanilla agent
ran that evaluates SEVERAL candidate hypotheses in one pass (header comments give engine, task, method). Write
`pieces.json` next to it:

```json
{"engine": "duckdb" | "pg",
 "pieces": [{"label": "<short candidate name>", "sql": "<one SELECT>"}, ...],
 "notes": "how the original was split; anything not carried over"}
```

## Rules

1. **One piece per candidate.** A candidate = one hypothesis the original evaluates:
   - fused projection: one candidate aggregate (one `corr(x, y)` incl. its own `FILTER`; one per-attribute group of
     aggregates, e.g. `min(a), max(a), count(a), string_agg(a)` for attribute a);
   - GROUPING SETS: one grouping set (its own `GROUP BY`);
   - LATERAL VALUES unpivot: one `('label', expr)` branch (the unpivot removed, `attr`/`val` replaced by the
     constant label and the expression);
   - unpivot + threshold sweep: one attribute (with its own quantile cut points).
2. **Keep everything shared in every piece**: the same `FROM` / joins / `WHERE` / CTEs, the same `GROUP BY` keys
   (minus the other candidates' grouping columns), and the shared non-candidate outputs (e.g. `count(*) AS n`,
   year columns, totals). Each piece must be a standalone query a person could have run instead.
3. **Per-candidate parts of shared clauses go to their piece**: a `HAVING (cond_a) OR (cond_b)` becomes
   `HAVING cond_a` in piece a and `HAVING cond_b` in piece b; a re-pivot by `GROUPING()` labels becomes the piece's
   constant label; outer `ORDER BY` / `LIMIT` that rank across candidates are kept per piece (note it).
4. **Long format, identical across the pieces of one query** (so any 8 pieces can be `UNION ALL`ed; loop and
   serial run the very same SQL):
   `SELECT '<label>' AS cand, <group keys as text: g1, g2, ... (CAST(... AS VARCHAR) / ::text)>,
           <metrics: m1, m2, ...>`
   - same number of columns, same aliases, same order in every piece; pad a missing key/metric with
     `CAST(NULL AS VARCHAR)` / `CAST(NULL AS DOUBLE)`;
   - numeric metrics `CAST(... AS DOUBLE)` (PG: `::double precision`), text metrics `CAST(... AS VARCHAR)` (PG: `::text`);
   - no trailing `;`, no `ORDER BY` at the top level unless rule 3 needs it (then wrap: `SELECT * FROM (...) t`),
     so the piece is legal inside `UNION ALL`.
5. **Same dialect as the original** (DuckDB or PostgreSQL); do not "fix" or optimize the original's logic.
6. Do not edit `original.sql`.

## Check

`python analysis/fused_decomp/validate.py <name> [...]` parses every piece, checks the column counts match, builds
a `UNION ALL` of all pieces, and for DuckDB queries runs the original, every piece and the union on a local sf1
database, printing row counts and timings. Make every query pass, and compare piece results against the
corresponding columns of the original's output by eye (e.g. the corr values must be equal).
