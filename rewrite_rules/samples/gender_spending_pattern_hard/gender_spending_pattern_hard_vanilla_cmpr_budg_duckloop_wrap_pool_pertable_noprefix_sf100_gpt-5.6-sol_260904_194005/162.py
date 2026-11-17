import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)


def bins(column):
    return [
        f"{column} = 0",
        f"{column} <= 1",
        f"{column} <= 2",
        f"{column} >= 2",
        f"{column} >= 3",
        f"{column} >= 4",
        f"{column} >= 5",
        f"{column} >= 6",
    ]


con.loop(
    """
WITH all_sales AS (
 SELECT ss_net_paid net_paid, cd_gender gender, cd_dep_count, cd_dep_employed_count, cd_dep_college_count
 FROM store_sales JOIN customer_demographics ON cd_demo_sk=ss_cdemo_sk
 WHERE ss_net_paid IS NOT NULL AND cd_gender IN ('F','M')
 UNION ALL
 SELECT cs_net_paid, cd_gender, cd_dep_count, cd_dep_employed_count, cd_dep_college_count
 FROM catalog_sales JOIN customer_demographics ON cd_demo_sk=cs_bill_cdemo_sk
 WHERE cs_net_paid IS NOT NULL AND cd_gender IN ('F','M')
 UNION ALL
 SELECT ws_net_paid, cd_gender, cd_dep_count, cd_dep_employed_count, cd_dep_college_count
 FROM web_sales JOIN customer_demographics ON cd_demo_sk=ws_bill_cdemo_sk
 WHERE ws_net_paid IS NOT NULL AND cd_gender IN ('F','M')
), dist AS (
 SELECT CAST(({a}) AS INTEGER) a, CAST(({b}) AS INTEGER) b, CAST(({c}) AS INTEGER) c,
 100.0*SUM(net_paid) FILTER(WHERE gender='F')/SUM(SUM(net_paid) FILTER(WHERE gender='F')) OVER() f_pct,
 100.0*SUM(net_paid) FILTER(WHERE gender='M')/SUM(SUM(net_paid) FILTER(WHERE gender='M')) OVER() m_pct
 FROM all_sales GROUP BY a,b,c
)
SELECT AVG(ABS(f_pct-m_pct)) avg_diff, MIN(LEAST(f_pct,m_pct)) min_gender_group_pct, COUNT(*) group_count FROM dist
""",
    a=bins("cd_dep_count"),
    b=bins("cd_dep_employed_count"),
    c=bins("cd_dep_college_count"),
    top_k=0.02,
    order_by=[("avg_diff", "desc")],
)
