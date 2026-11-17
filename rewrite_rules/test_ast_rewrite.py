"""Robustness tests for ast_rewrite on ARBITRARY con.loop templates.

Self-contained: builds a tiny schema with data, then runs a battery of templates covering
  - placeholder POSITION: select item, where-conjunct, whole-where, group-by, having, order-by,
    aggregate fn, join condition, from-table, a whole {query}, ...
  - placeholder FORMAT: a column, a constant, an expression, an IN-list, a CASE, a whole subquery
    whose instances are themselves templatized (sub-template),
  - query SHAPE: SPJ, group-by+agg, nested subquery, single/chained/recursive CTE, UNION,
    correlated / scalar subquery, window, self-join, DISTINCT, multi-placeholder.

Each test = (name, template, kw, where?, distinct?, note). PASS = the emitted (prefix + per-candidate
loop) is EQUIVALENT to the original instantiated query for every candidate (float-tolerant oracle).
Run: python test_ast_rewrite.py
"""
import duckdb
import ast_rewrite as ar


# ---------------------------------------------------------------------------
def build(con):
    con.execute("INSTALL json; LOAD json")
    con.execute("""CREATE TABLE customers AS
        SELECT i AS cust_id, ['F','M'][i%2+1] AS gender, 18+i%50 AS age,
               ['NYC','LA','SF'][i%3+1] AS city FROM range(100) t(i)""")
    con.execute("""CREATE TABLE items AS
        SELECT i AS item_id, ['A','B','C'][i%3+1] AS category, ['x','y'][i%2+1] AS brand,
               (1+i%20)::DOUBLE AS cost FROM range(50) t(i)""")
    con.execute("""CREATE TABLE sales AS
        SELECT i AS id, i%100 AS cust_id, i%50 AS item_id, ['east','west'][i%2+1] AS region,
               ['web','store','call'][i%3+1] AS channel, (1+i%10) AS qty,
               (1.0+i%100)::DOUBLE AS price, 2020+i%3 AS sold_year
        FROM range(1000) t(i)""")


# ---------------------------------------------------------------------------
def sub(template, **lists):
    """Render a sub-template into a candidate list (for a {query} placeholder whose instances are
    themselves templatized). Cartesian product over the given lists."""
    import itertools
    keys = list(lists)
    out = []
    for combo in itertools.product(*(lists[k] for k in keys)):
        s = template
        for k, v in zip(keys, combo):
            s = s.replace("{" + k + "}", v)
        out.append(s)
    return out


TESTS = []


def T(name, template, note="", where=None, distinct=False, **kw):
    TESTS.append(dict(name=name, template=template, kw=kw, where=where, distinct=distinct, note=note))


# ---- placeholder POSITION (SPJ base) ----
T("select-item-expr", "SELECT id, ({e})::DOUBLE AS v FROM sales",
  e=["qty * price", "qty + 1", "price"], note="hole in a SELECT item")
T("where-conjunct", "SELECT id FROM sales WHERE region = 'east' AND ({p})",
  p=["qty > 5", "price < 10", "channel = 'web'"], note="invariant conj + varying conj (rule 1)")
T("where-whole", "SELECT id FROM sales WHERE {p}",
  p=["qty > 5", "price < 10"], note="whole WHERE varies -> no prefix")
T("group-by-key", "SELECT {g} AS k, count(*) AS n FROM sales GROUP BY {g}",
  g=["region", "channel", "sold_year"], note="hole is the GROUP key")
T("having-pred", "SELECT region, sum(qty) AS s FROM sales GROUP BY region HAVING {h}",
  h=["sum(qty) > 100", "count(*) > 3"], note="hole in HAVING")
T("order-by", "SELECT id FROM sales ORDER BY {o} LIMIT 5",
  o=["qty", "price", "sold_year"], note="hole in ORDER BY")
T("agg-fn", "SELECT {f}(qty) AS a FROM sales",
  f=["sum", "avg", "max", "min"], note="hole is the aggregate function name")
T("in-list", "SELECT id FROM sales WHERE channel IN ({vals})",
  vals=["'web'", "'web','store'", "'call'"], note="hole is an IN-list")
T("case-expr", "SELECT id, CASE WHEN {c} THEN 1 ELSE 0 END AS f FROM sales",
  c=["qty > 5", "price > 50", "region = 'east'"], note="hole inside a CASE")

# ---- query SHAPE ----
T("spj-join-select", "SELECT s.id, ({e})::DOUBLE AS v FROM sales s JOIN items i ON i.item_id=s.item_id",
  e=["s.price - i.cost", "s.qty * i.cost", "i.cost"], note="hole in SELECT over an invariant join")
T("nested-from-agg",
  "SELECT count(*) AS n FROM (SELECT s.region, {g} AS k, count(*) AS c "
  "FROM sales s JOIN customers c ON c.cust_id=s.cust_id GROUP BY s.region, {g}) q",
  g=["c.gender", "c.city", "s.channel"], note="invariant join, hole in inner SELECT+GROUP (48-like)")
T("cte-downstream",
  "WITH base AS (SELECT s.id, s.qty, s.price, c.gender, i.category "
  "FROM sales s JOIN customers c ON c.cust_id=s.cust_id JOIN items i ON i.item_id=s.item_id) "
  "SELECT count(*) AS n FROM (SELECT gender, ({e})::DOUBLE AS m FROM base WHERE qty>0) x GROUP BY gender",
  e=["price * qty", "price", "qty"], note="invariant base CTE + hole in consumer (26-like)")
T("cte-chain",
  "WITH a AS (SELECT * FROM sales WHERE qty>0), "
  "b AS (SELECT region, ({e})::DOUBLE AS v FROM a) "
  "SELECT region, sum(v) AS s FROM b GROUP BY region",
  e=["price*qty", "price"], note="chained CTEs, hole in the second")
T("scalar-subquery-select",
  "SELECT s.id, ({e})::DOUBLE AS v, (SELECT avg(price) FROM sales) AS gp FROM sales s",
  e=["s.qty * s.price", "s.price"], note="hole beside a scalar subquery")
T("correlated-subquery",
  "SELECT s.id FROM sales s WHERE s.price > (SELECT avg(price) FROM sales x WHERE x.region=s.region) AND ({p})",
  p=["s.qty > 3", "s.channel = 'web'"], note="correlated subquery + varying conjunct")
T("window-partition",
  "SELECT id, row_number() OVER (PARTITION BY {g} ORDER BY price) AS rn FROM sales",
  g=["region", "channel"], note="hole in window PARTITION BY")
T("union-both-branches",
  "SELECT k, sum(v) AS s FROM ((SELECT region AS k, ({e})::DOUBLE AS v FROM sales) "
  "UNION ALL (SELECT region AS k, ({e})::DOUBLE AS v FROM sales)) u GROUP BY k",
  e=["price*qty", "price"], note="same hole in both UNION branches")
T("self-join",
  "SELECT count(*) AS n FROM sales a JOIN sales b ON a.item_id=b.item_id AND a.id<b.id WHERE {p}",
  p=["a.region = b.region", "a.qty > b.qty"], note="self-join, hole in WHERE")
T("distinct",
  "SELECT DISTINCT {g} AS k FROM sales WHERE qty > 0",
  g=["region", "channel"], note="DISTINCT, hole is the projected/target column")

# ---- placeholder FORMAT = a whole {query} ----
T("query-placeholder-single",
  "SELECT count(*) AS n, avg(x) AS ax FROM ({query}) q WHERE x IS NOT NULL",
  query=["SELECT price AS x FROM sales", "SELECT qty AS x FROM sales",
         "SELECT cost AS x FROM items"], note="the placeholder IS a whole subquery (32-like)")
T("query-placeholder-templatized",
  "WITH g AS ({query}) SELECT count(*) AS n FROM g",
  query=sub("SELECT {a} AS a, {b} AS b, count(*) AS c FROM sales s {join} GROUP BY {a},{b}",
            join=["JOIN customers cu ON cu.cust_id=s.cust_id",
                  "JOIN items it ON it.item_id=s.item_id"],
            a=["s.region"], b=["s.channel"]),
  note="{query} instances are themselves templatized; different joins -> may split clusters (52-like)")

# ---- multi-placeholder ----
T("two-holes-groupby",
  "SELECT {a} AS x, {b} AS y, count(*) AS n FROM sales GROUP BY {a}, {b}",
  a=["region", "channel"], b=["sold_year", "channel"], note="two placeholders (60-like)")

# ---- edge cases ----
T("from-table-varies", "SELECT count(*) AS n FROM {tbl}",
  tbl=["sales", "customers", "items"], note="hole is the FROM table -> different schemas")
T("everything-invariant-filter",
  "SELECT count(*) AS n FROM sales WHERE region='east' AND price>0 AND ({p})",
  p=["qty>5", "qty<3"], note="two invariant conjuncts hoist to prefix, one varies")
T("reads-different-cols",
  "WITH base AS (SELECT region, qty, price, sold_year FROM sales) "
  "SELECT count(*) AS n FROM (SELECT ({e})::DOUBLE AS v FROM base) x",
  e=["qty", "price", "sold_year", "qty*price"], note="candidates read different cols -> prefix union")


# ---------------------------------------------------------------------------
def run_one(con, t):
    kw = t["kw"]
    asgs = list(ar.assignments(kw, where=t["where"], distinct=t["distinct"]))
    originals = [ar.render(t["template"], a) for a in asgs]
    try:
        members = [ar.parse(o)["node"] for o in originals]
    except Exception as e:
        return ("PARSE-ERR", 0, 0, [], f"{type(e).__name__}: {str(e)[:60]}")
    clusters = ar.cluster([{"node": m} for m in members])
    tot_ok = tot = ncuts = 0
    widths = []
    try:
        for sig, idxs in clusters:
            tmpl = ar.annotate([members[i] for i in idxs])
            cuts = ar.find_cuts(tmpl, members, idxs, con)
            ncuts += len(cuts)
            pfx, loops = ar.emit(members, cuts, idxs, con=con)
            for pn, sql in pfx.items():
                widths.append(len(con.execute("SELECT * FROM (" + sql + ") __d LIMIT 0").description))
            ok, n = ar.verify(con, [originals[i] for i in idxs], loops, pfx)
            tot_ok += ok
            tot += n
    except Exception as e:
        import traceback
        return ("ERROR", len(clusters), ncuts, widths, f"{type(e).__name__}: {str(e)[:70]}")
    verdict = "PASS" if tot_ok == tot else f"FAIL {tot_ok}/{tot}"
    return (verdict, len(clusters), ncuts, widths, "")


def main():
    con = duckdb.connect()
    build(con)
    ar._con = con
    print(f"{'test':32} {'verdict':10} {'clus':>4} {'cuts':>4} {'pfx widths':12} note/err")
    print("-" * 110)
    npass = 0
    for t in TESTS:
        verdict, nclus, ncuts, widths, err = run_one(con, t)
        npass += verdict == "PASS"
        print(f"{t['name']:32} {verdict:10} {nclus:>4} {ncuts:>4} {str(widths):12} "
              f"{err or t['note']}")
    print("-" * 110)
    print(f"{npass}/{len(TESTS)} templates PASS (rewrite equivalent to original for all candidates)")


if __name__ == "__main__":
    main()
