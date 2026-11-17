# Rewrite rules in `ast_rewrite`

How the loop-invariant **prefix** is separated from the per-candidate **loop**.

**Core mechanism.** `ast_rewrite` does not move operators up/down one at a time (that is
the plan-based `pullup.py`). It works on the AST and does one thing: find a varying block `B`
whose **FROM subtree `F` is invariant**, materialize all of `F` as the prefix, and leave every
varying part (varying WHERE, projection, GROUP BY, ...) in the loop, **wrapping** the prefix.
This is always correct (materialize-whole-FROM, then filter above), and DuckDB's own
FilterPushdown re-places the *invariant* filter optimally when the prefix runs. So Rules 3-7
below are reached as an *effect* of this mechanism, not implemented as explicit moves.

Status legend: ✅ implemented · ⚠️ partial · ➖ effect achieved by the core mechanism · ❌ not built.

---

## Rule 1 — filter_split   ✅

**What:** a WHERE that is `A AND B`, with `A` invariant and `B` varying, splits: `A` joins the
prefix, `B` stays in the loop.
**Why valid:** `WHERE A AND B` = `WHERE A` then `WHERE B`; AND-conditions apply separately, in any order.
**In AST:** `where_conjuncts()` splits on top-level `AND`; invariant conjuncts → prefix, varying → loop.
```
WHERE gender IN ('F','M') AND x <= $c
  →  prefix: WHERE gender IN ('F','M')     (invariant)
     loop:   WHERE x <= $c                 (varying)
```

## Rule 2 — projection_split   ⚠️ (two halves)

**What:** a projection with some invariant and some varying outputs splits — lower projection keeps
invariant columns + the inputs the varying expressions read; upper projection computes the varying part.

- **(a) drop unneeded columns** — ✅ done, as a separate **minimum-column prune**. The prefix projects
  only the columns the loop reads (union over candidates), not `SELECT *`.
  ```
  invariant FROM exposes {gender, net_paid, x, cat}
  loop reads only {gender, net_paid, x}
    →  prefix projects gender, net_paid, x   (keeps x — the varying expr needs it; drops cat)
  ```
- **(b) stage an invariant computed column into the prefix** — ❌ not built. An invariant computed
  expression sitting in a varying block's SELECT is recomputed in the loop, not hoisted.
  ```
  SELECT foo(y) AS bar, (x <= $c)::INT AS attr FROM T
    would-be:  prefix computes foo(y) AS bar once; loop computes attr
    actual:    only raw columns hoisted; foo(y) recomputed every candidate
  ```
  Note: for the 26.py case this does not matter — `ast_rewrite` from-cuts at the invariant FROM, so
  `gender, net_paid` land in the prefix and `(x<=$c)::INT AS attr` stays in the loop automatically,
  giving the same output without a projection split.

---

Rules 3-7 lift a varying FILTER; the operator it passes joins the prefix. `ast_rewrite` reaches the
same end state via *materialize-whole-FROM + wrap*, so none is coded as an explicit move.

## Rule 3 — pullup_filter   ➖

**What:** an invariant FILTER on top of a varying FILTER → swap them.
**Why valid:** stacked filters commute: `σP(σQ x) = σQ(σP x)`.
**In AST:** a block's filters are one WHERE, so this is just Rule 1's conjunct split — no swap needed.

## Rule 4 — pullup_projection   ➖

**What:** a varying FILTER below a PROJECTION → lift it above the projection.
**Guard (plan world):** every column the filter tests must still be output by the projection.
**In AST:** projection and WHERE live in the same block and both stay in the loop, so the filter is
never moved across a projection — the guard is moot.

## Rule 5 — pullup_from_left   ➖  (⚠️ size risk)

**What:** a varying FILTER on a join input → lift it above the join. Plan-world side rule: left input
always; right input only if INNER (LEFT/SEMI/ANTI are null-producing on the right).
**In AST:** we materialize the **whole join** and wrap the varying filter above it — always valid, no
INNER guard needed on our side. The invariant filter's placement onto the correct join side happens
inside the prefix via DuckDB's pushdown (which enforces the guard itself).
**⚠️ RISK (see Size caveats):** we keep the *selective* (varying) filter OUT of the prefix, so a
weakly-filtered join can make the materialized prefix far larger than anything a single candidate builds.

## Rule 6 — pullup_both_side   ➖  (⚠️ size risk — worst case)

**What:** a varying FILTER on either input of a CROSS_PRODUCT → lift it above. No guard (cross product
matches on nothing; the filter touches only its own side).
**In AST:** same as Rule 5 — materialize the whole cross product, wrap the filter above.
**⚠️ RISK (severe, see Size caveats):** the materialized cross product is `|A| × |B|` rows — the worst
case of the same risk: a huge prefix no single candidate ever forms.

## Rule 7 — pullup_set_operation   ✅  (steps 1–4 built; grounded in DuckDB's FilterPullup)

**What:** a set op whose branches vary only through a per-branch WHERE filter → materialize the set-op
**body** (branches minus their varying conjuncts) ONCE as a prefix, and apply the pulled filter above it
in the loop. This moves the **operator** (dedup / intersect / except) into the prefix so it runs once
instead of per candidate. Without this rule you get a separate prefix per branch and the operator in
every loop iteration.

**Why fire (cost).** The gain is amortizing the operator, so we only fire where it is expensive:

| Set op | Operator | Fire? |
|---|---|---|
| UNION ALL | free concatenation | no — falls back to per-branch |
| UNION (distinct) | dedup | yes |
| INTERSECT / INTERSECT ALL | set-intersection | yes |
| EXCEPT / EXCEPT ALL | set-difference | yes |

**Per-type combine (mirrors DuckDB — UNION `PullupBothSide` would be unsound, so DuckDB and we exclude it):**

| Set op | Pull | Combined filter | Different placeholders? |
|---|---|---|---|
| INTERSECT[ALL] | both branches | `PL AND PR` | allowed (result rows equal in every column) |
| EXCEPT[ALL] | left only (right must be invariant) | `PL` | left may vary, right invariant |
| UNION (distinct) | one filter, only if `PL ≡ PR` (canonical) at matching positions | `P` | not allowed |

**Correctness:** `σPL(A) ∩ σPR(B) = σ(PL∧PR)(A∩B)`; `σPL(A) EXCEPT B = σPL(A EXCEPT B)`; `σP(A) ∪ σP(B) =
σP(A∪B)` only when `P` identical. Guards (abort → per-branch fallback, always equivalent): every filter
column must be a **bare pass-through output** (mirrors DuckDB's `ProjectSetOperation` revert); a nested
subquery in the varying filter aborts; `LIMIT` without `ORDER BY` aborts (nondeterministic rows).

**How (uniform positional path).** Re-alias the left branch's items to `__c0…__cn`, so the prefix has
clean columns; the loop reads them and **restores the original output names** (`SELECT __cj AS <origj>`).
The filter is remapped to `__c<position>` (position found by matching a column to a bare pass-through
item in its branch). ORDER BY / LIMIT stay in the loop **above** the filter.
```
INTERSECT: (A WHERE invA AND PL) INTERSECT (B WHERE invB AND PR)
  → prefix: (A WHERE invA) INTERSECT (B WHERE invB)   loop: SELECT __cj AS origj FROM prefix WHERE PL AND PR
```
Verified: `test_setop_rule7.py` (23 cases — every fire path + every abort path, equivalence-checked).

---

## Additional rules (beyond the plan-world 1-7)

## Rule A — invariant-aggregate hoist   ✅  (our addition)

**What:** when a block's FROM + WHERE + GROUP BY + SELECT list + modifiers are all invariant and **only
HAVING varies**, materialize the grouped aggregate once (one row per group); the varying HAVING becomes
a WHERE over that prefix.
**Why valid:** HAVING is by definition a post-aggregation filter, so filtering the materialized groups
yields the same rows. The groups and every aggregate value are identical across candidates.
**Robust gate (no hand-coded clause list):** the only structural variation (hole) anywhere in the block
is inside HAVING, AND nothing outside HAVING references a candidate-varying CTE. Conservatively bails on
QUALIFY / TABLESAMPLE. Aggregate detection uses DuckDB's own catalog (`count(*)` → `count_star`).
```
SELECT region, sum(qty) AS s FROM sales GROUP BY region HAVING {h}   -- h ∈ {sum(qty)>100, count(*)>3}
  prefix: SELECT region, sum(qty), count(*) FROM sales GROUP BY region
  loop:   SELECT region, s FROM prefix WHERE <h over those columns>
```

## Rule B — fully-invariant sub-block hoist   ❌  (not built)

**What:** an invariant, self-contained sub-block (e.g. a scalar subquery with its own FROM) inside a
varying block → hoist it out into its own tiny prefix.
**Why not Rule 2(b):** 2(b) would root the prefix on the outer base table (materialize many rows to
carry a constant); the sub-block hoist gives a 1-row prefix.
```
SELECT s.id, ({e})::DOUBLE AS v, (SELECT avg(price) FROM sales) AS gp FROM sales s
  prefix: SELECT avg(price) AS gp FROM sales          (1 row)
  loop:   SELECT s.id, ({e})::DOUBLE AS v, (SELECT gp FROM prefix) AS gp FROM sales s
```

---

## Size caveats (Rules 5, 6, 7 — deferred, iterate later)

These three rules share one risk: we deliberately keep the **selective (varying) filter OUT of the
prefix**, so the materialized prefix can be **larger than any single candidate's working set** — a
per-candidate run with pushdown might filter early and never build the full intermediate, while our
prefix builds it all first.

- **Rule 5 (join):** a weakly-filtered join prefix can be large.
- **Rule 6 (cross product):** worst case — `|A| × |B|` rows.
- **Rule 7 (set op):** the prefix holds the full operator result *before* the varying filter.
  INTERSECT/EXCEPT results are bounded (≤ a branch), so lower risk; UNION-distinct can reach `|A|+|B|`.

A future **size/cost guard** should compare *prefix built once* against *the work recomputed per
candidate × N* before choosing to materialize, and is where the "skip UNION ALL / cheap operators"
decision also belongs. Not built yet.

## Summary

| Rule | Status | Note |
|---|---|---|
| 1 filter_split | ✅ | WHERE conjunct split |
| 2a column prune | ✅ | prefix projects minimum columns |
| 2b computed-column hoist | ❌ | invariant computed SELECT items recomputed in loop |
| 3 pullup_filter | ➖ | subsumed by Rule 1 |
| 4 pullup_projection | ➖ | projection + WHERE stay together in loop |
| 5 pullup_from_left | ➖ ⚠️ | materialize whole join; size caveat |
| 6 pullup_both_side | ➖ ⚠️ | materialize whole cross product; severe size caveat |
| 7 pullup_set_operation | ✅ ⚠️ | set-op body merged (INTERSECT both / EXCEPT left / UNION identical); size caveat |
| A invariant-aggregate hoist | ✅ | only HAVING varies |
| B sub-block hoist | ❌ | scalar-subquery case |

Tests: `test_ast_rewrite.py` (25 general templates), `test_setop_rule7.py` (23 set-op cases).
