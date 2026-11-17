source = open("sweep_single.py").read()
exec(source[: source.rfind("\ncon.loop(")])

con.loop(
    """
WITH dist AS (
    SELECT {expr1} AS grp1, {expr2} AS grp2,
           100.0 * SUM(net_paid) FILTER (WHERE gender='F') /
             (SELECT SUM(net_paid) FROM all_sales WHERE gender='F') AS F_pct,
           100.0 * SUM(net_paid) FILTER (WHERE gender='M') /
             (SELECT SUM(net_paid) FROM all_sales WHERE gender='M') AS M_pct
    FROM all_sales
    GROUP BY grp1, grp2
), diffs AS (
    SELECT ABS(F_pct-M_pct) AS diff FROM dist
)
SELECT AVG(diff) AS avg_diff FROM diffs
""",
    prefix=prefix,
    expr1=exprs,
    expr2=exprs,
    where=lambda expr1, expr2: expr1 != expr2,
    distinct=True,
    order_by=[("avg_diff", "desc")],
    top_k=0.015,
)
