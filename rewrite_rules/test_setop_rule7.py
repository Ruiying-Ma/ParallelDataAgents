"""Comprehensive tests for Rule 7 (set-operation filter merge) in ast_rewrite.

Each test renders a con.loop template's candidates, runs the pipeline, and checks:
  - EQUIVALENCE (the hard requirement): every candidate's rewrite == the original (float-tolerant),
  - FIRED: whether the set-op MERGE actually fired (a `setop` cut) matches expectation. When the merge
    is expected to abort, the pipeline must still be equivalent via the per-branch fallback.

Covers: UNION / UNION ALL / INTERSECT[ALL] / EXCEPT[ALL]; identical vs different branch filters;
different placeholders; per-candidate differing columns; invariant+varying conjunct split; rule-1
inside a branch; qualified refs; top-level vs FROM-subquery set ops; ORDER BY / LIMIT handling; and
every abort path (non-projected column, mismatched positions, EXCEPT right varies, UNION non-identical,
STAR, nested set op, varying projection, subquery-in-filter, LIMIT-without-ORDER, UNION ALL skip).

Run: python test_setop_rule7.py
"""
import duckdb
import ast_rewrite as ar
from test_ast_rewrite import build


TESTS = []


def T(name, expect_merge, template, note="", check_equiv=True, **kw):
    """expect_merge: True (merge must fire), False (must NOT fire, fall back), None (don't care).
    check_equiv=False when the ORIGINAL query is nondeterministic (LIMIT without ORDER BY)."""
    TESTS.append(dict(name=name, template=template, kw=kw, expect=expect_merge, note=note,
                      check_equiv=check_equiv))


# ---- MERGE expected -------------------------------------------------------------------------
T("union-identical", True,
  "SELECT count(*) AS n FROM ((SELECT id,qty FROM sales WHERE region='east' AND {p}) "
  "UNION (SELECT id,qty FROM sales WHERE region='west' AND {p})) u",
  p=["qty>5", "qty<3"], note="UNION distinct, identical filter both branches")

T("intersect-identical", True,
  "SELECT count(*) AS n FROM ((SELECT id,qty FROM sales WHERE region='east' AND {p}) "
  "INTERSECT (SELECT id,qty FROM sales WHERE channel='web' AND {p})) u",
  p=["qty>2", "qty<8"], note="INTERSECT, same filter")

T("intersect-diff-filters", True,
  "SELECT count(*) AS n FROM ((SELECT id,qty FROM sales WHERE region='east' AND {p}) "
  "INTERSECT (SELECT id,qty FROM sales WHERE channel='web' AND {q})) u",
  p=["qty>2", "qty<8"], q=["qty>1", "qty<9"], note="INTERSECT, DIFFERENT placeholders -> AND both")

T("intersect-all", True,
  "SELECT count(*) AS n FROM ((SELECT id,qty FROM sales WHERE region='east' AND {p}) "
  "INTERSECT ALL (SELECT id,qty FROM sales WHERE channel='web' AND {p})) u",
  p=["qty>2", "qty<8"], note="INTERSECT ALL")

T("except-left", True,
  "SELECT count(*) AS n FROM ((SELECT id,qty FROM sales WHERE region='east' AND {p}) "
  "EXCEPT (SELECT id,qty FROM sales WHERE region='west')) u",
  p=["qty>5", "qty<8"], note="EXCEPT, left varies, right invariant")

T("except-all", True,
  "SELECT count(*) AS n FROM ((SELECT id,qty FROM sales WHERE {p}) "
  "EXCEPT ALL (SELECT id,qty FROM sales WHERE region='west')) u",
  p=["qty>5", "qty<8"], note="EXCEPT ALL, left varies")

T("qualified-refs", True,
  "SELECT count(*) AS n FROM ((SELECT s.id, s.qty FROM sales s WHERE s.region='east' AND {p}) "
  "UNION (SELECT s.id, s.qty FROM sales s WHERE s.region='west' AND {p})) u",
  p=["s.qty>5", "s.qty<3"], note="qualified column refs, consistent")

T("top-level-setop", True,
  "(SELECT id,qty FROM sales WHERE {p}) UNION (SELECT id,qty FROM sales WHERE {p})",
  p=["qty>5", "qty<3"], note="set op IS the whole query (bare base, dedup amortized)")

T("order-limit", True,
  "(SELECT id,qty FROM sales WHERE {p}) UNION (SELECT id,qty FROM sales WHERE {p}) ORDER BY id LIMIT 5",
  p=["qty>5", "qty<3"], note="ORDER BY (total) + LIMIT kept above the filter")

T("multi-conjunct-varying", True,
  "SELECT count(*) AS n FROM ((SELECT id,qty,price FROM sales WHERE region='east' AND {p} AND {r}) "
  "UNION (SELECT id,qty,price FROM sales WHERE region='west' AND {p} AND {r})) u",
  p=["qty>5", "qty<3"], r=["price<50", "price>10"], note="two varying conjuncts -> P AND R")

T("per-candidate-diff-cols", True,
  "SELECT count(*) AS n FROM ((SELECT id,qty,price FROM sales WHERE region='east' AND {p}) "
  "UNION (SELECT id,qty,price FROM sales WHERE region='west' AND {p})) u",
  p=["qty>5", "price<20"], note="candidates reference DIFFERENT cols; both projected -> merge")

T("cte-dep", True,
  "WITH base AS (SELECT id, qty, region, channel FROM sales) "
  "SELECT count(*) AS n FROM ((SELECT id,qty FROM base WHERE region='east' AND {p}) "
  "UNION (SELECT id,qty FROM base WHERE channel='web' AND {p})) u",
  p=["qty>5", "qty<3"], note="branches read an invariant CTE -> WITH carried into prefix")

T("intersect-3col", True,
  "SELECT count(*) AS n FROM ((SELECT id,qty,price FROM sales WHERE region='east' AND {p}) "
  "INTERSECT (SELECT id,qty,price FROM sales WHERE channel='web' AND {q})) u",
  p=["qty>2", "price<50"], q=["price>5", "qty<9"], note="INTERSECT, filters on different cols each side")


# ---- ABORT expected (must fall back, still equivalent) ---------------------------------------
T("union-all-skip", False,
  "SELECT count(*) AS n FROM ((SELECT id,qty FROM sales WHERE region='east' AND {p}) "
  "UNION ALL (SELECT id,qty FROM sales WHERE region='west' AND {p})) u",
  p=["qty>5", "qty<3"], note="UNION ALL: operator free -> no merge (per-branch)")

T("union-diff-filters", False,
  "SELECT count(*) AS n FROM ((SELECT id,qty FROM sales WHERE region='east' AND {p}) "
  "UNION (SELECT id,qty FROM sales WHERE region='west' AND {q})) u",
  p=["qty>5", "qty<3"], q=["qty>2", "qty<9"], note="UNION with DIFFERENT filters -> not identical")

T("col-not-projected", False,
  "SELECT count(*) AS n FROM ((SELECT id FROM sales WHERE region='east' AND {p}) "
  "UNION (SELECT id FROM sales WHERE region='west' AND {p})) u",
  p=["qty>5", "qty<3"], note="filter tests qty but only id projected -> abort")

T("union-diff-positions", False,
  "SELECT count(*) AS n FROM ((SELECT id,qty FROM sales WHERE {p}) "
  "UNION (SELECT qty,id FROM sales WHERE {p})) u",
  p=["qty>5", "qty<3"], note="qty at different output positions per branch -> abort")

T("except-right-varies", False,
  "SELECT count(*) AS n FROM ((SELECT id,qty FROM sales WHERE region='east') "
  "EXCEPT (SELECT id,qty FROM sales WHERE region='west' AND {p})) u",
  p=["qty>5", "qty<3"], note="EXCEPT with a varying RIGHT filter -> cannot pull -> abort")

T("limit-no-order", False,
  "(SELECT id,qty FROM sales WHERE {p}) UNION (SELECT id,qty FROM sales WHERE {p}) LIMIT 5",
  p=["qty>5", "qty<3"], check_equiv=False,
  note="LIMIT without ORDER BY -> abort (original is nondeterministic; equiv not checkable)")

T("star-projection", False,
  "SELECT count(*) AS n FROM ((SELECT * FROM sales WHERE {p}) "
  "UNION (SELECT * FROM sales WHERE {p})) u",
  p=["qty>5", "qty<3"], note="STAR cannot be positionally re-aliased -> abort")

T("projection-varies", False,
  "SELECT count(*) AS n FROM ((SELECT id, ({e})::DOUBLE AS v FROM sales) "
  "UNION ALL (SELECT id, ({e})::DOUBLE AS v FROM sales)) u",
  e=["qty*price", "price"], note="branches vary in PROJECTION not filter -> not Rule 7")

T("subquery-in-varying-filter", False,
  "SELECT count(*) AS n FROM ((SELECT id,qty FROM sales WHERE region='east' "
  "AND qty > (SELECT {k}*avg(qty) FROM sales)) "
  "UNION (SELECT id,qty FROM sales WHERE region='west' "
  "AND qty > (SELECT {k}*avg(qty) FROM sales))) u",
  k=["0.5", "1.5"], note="the VARYING conjunct itself contains a subquery -> conservative abort")

T("nested-setop", None,
  "SELECT count(*) AS n FROM (((SELECT id,qty FROM sales WHERE {p}) "
  "UNION (SELECT id,qty FROM sales WHERE {p})) "
  "INTERSECT (SELECT id,qty FROM sales WHERE {p})) u",
  p=["qty>5", "qty<3"], note="nested set op: outer aborts; equivalence must still hold")


# ---------------------------------------------------------------------------
def run_one(con, t):
    asgs = list(ar.assignments(t["kw"]))
    originals = [ar.render(t["template"], a) for a in asgs]
    try:
        members = [ar.parse(o)["node"] for o in originals]
    except Exception as e:
        return ("PARSE-ERR", False, f"{type(e).__name__}: {str(e)[:50]}")
    fired = False
    tot_ok = tot = 0
    try:
        for sig, idxs in ar.cluster([{"node": m} for m in members]):
            tmpl = ar.annotate([members[i] for i in idxs])
            cuts = ar.find_cuts(tmpl, members, idxs, con)
            fired = fired or any(c["kind"] == "setop" for c in cuts)
            pfx, loops = ar.emit(members, cuts, idxs, con=con)
            ok, n = ar.verify(con, [originals[i] for i in idxs], loops, pfx)
            tot_ok += ok
            tot += n
    except Exception as e:
        import traceback
        return ("ERROR", fired, f"{type(e).__name__}: {str(e)[:60]}")
    equiv = tot_ok == tot
    equiv_ok = equiv or not t["check_equiv"]
    ok_fire = t["expect"] is None or fired == t["expect"]
    verdict = "PASS" if (equiv_ok and ok_fire) else \
        ("FAIL-EQUIV" if not equiv_ok else "FAIL-FIRE")
    return (verdict, fired, f"{tot_ok}/{tot}" + ("" if t["check_equiv"] else "*"))


def main():
    con = duckdb.connect()
    build(con)
    ar._con = con
    print(f"{'test':26} {'verdict':11} {'expect':7} {'fired':6} {'equiv':6} note")
    print("-" * 118)
    npass = 0
    for t in TESTS:
        verdict, fired, eq = run_one(con, t)
        npass += verdict == "PASS"
        exp = {True: "merge", False: "abort", None: "any"}[t["expect"]]
        print(f"{t['name']:26} {verdict:11} {exp:7} {str(fired):6} {eq:6} {t['note']}")
    print("-" * 118)
    print(f"{npass}/{len(TESTS)} PASS (equivalence + expected merge/abort behavior)")


if __name__ == "__main__":
    main()
