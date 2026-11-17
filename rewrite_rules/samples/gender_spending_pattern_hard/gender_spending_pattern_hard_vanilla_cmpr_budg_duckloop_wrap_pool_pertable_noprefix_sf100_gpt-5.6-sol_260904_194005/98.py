import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)

candidates = [
    ("purchase", "cd_purchase_estimate >= 2500"),
    ("purchase", "cd_purchase_estimate >= 5000"),
    ("purchase", "cd_purchase_estimate >= 7500"),
    ("cd_dep", "cd_dep_count >= 2"),
    ("cd_dep", "cd_dep_count >= 4"),
    ("cd_dep", "cd_dep_count >= 6"),
    ("cd_emp", "cd_dep_employed_count >= 2"),
    ("cd_emp", "cd_dep_employed_count >= 4"),
    ("cd_emp", "cd_dep_employed_count >= 6"),
    ("cd_college", "cd_dep_college_count >= 2"),
    ("cd_college", "cd_dep_college_count >= 4"),
    ("cd_college", "cd_dep_college_count >= 6"),
    ("hd_dep", "hd_dep_count >= 3"),
    ("hd_dep", "hd_dep_count >= 5"),
    ("hd_dep", "hd_dep_count >= 8"),
    ("vehicle", "hd_vehicle_count >= 1"),
    ("vehicle", "hd_vehicle_count >= 2"),
    ("vehicle", "hd_vehicle_count >= 3"),
    ("income", "ib_lower_bound >= 30000"),
    ("income", "ib_lower_bound >= 70000"),
    ("income", "ib_lower_bound >= 120000"),
    ("birth_year", "c_birth_year >= 1940"),
    ("birth_year", "c_birth_year >= 1960"),
    ("birth_year", "c_birth_year >= 1980"),
    ("birth_month", "c_birth_month >= 4"),
    ("birth_month", "c_birth_month >= 7"),
    ("birth_month", "c_birth_month >= 10"),
    ("birth_day", "c_birth_day >= 8"),
    ("birth_day", "c_birth_day >= 16"),
    ("birth_day", "c_birth_day >= 24"),
]
exprs = [x[1] for x in candidates]
base = {expression: name for name, expression in candidates}

con.loop(
    """
    WITH all_sales AS (
        SELECT ss.ss_net_paid AS net_paid, cd.cd_gender AS gender,
               cd.cd_purchase_estimate, cd.cd_dep_count, cd.cd_dep_employed_count,
               cd.cd_dep_college_count, hd.hd_dep_count, hd.hd_vehicle_count,
               ib.ib_lower_bound, c.c_birth_year, c.c_birth_month, c.c_birth_day
        FROM store_sales ss
        JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
        JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
        JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
        JOIN customer c ON c.c_customer_sk = ss.ss_customer_sk
        WHERE ss.ss_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
        UNION ALL
        SELECT cs.cs_net_paid, cd.cd_gender, cd.cd_purchase_estimate, cd.cd_dep_count,
               cd.cd_dep_employed_count, cd.cd_dep_college_count, hd.hd_dep_count,
               hd.hd_vehicle_count, ib.ib_lower_bound, c.c_birth_year, c.c_birth_month, c.c_birth_day
        FROM catalog_sales cs
        JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
        JOIN household_demographics hd ON hd.hd_demo_sk = cs.cs_bill_hdemo_sk
        JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
        JOIN customer c ON c.c_customer_sk = cs.cs_bill_customer_sk
        WHERE cs.cs_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
        UNION ALL
        SELECT ws.ws_net_paid, cd.cd_gender, cd.cd_purchase_estimate, cd.cd_dep_count,
               cd.cd_dep_employed_count, cd.cd_dep_college_count, hd.hd_dep_count,
               hd.hd_vehicle_count, ib.ib_lower_bound, c.c_birth_year, c.c_birth_month, c.c_birth_day
        FROM web_sales ws
        JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
        JOIN household_demographics hd ON hd.hd_demo_sk = ws.ws_bill_hdemo_sk
        JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
        JOIN customer c ON c.c_customer_sk = ws.ws_bill_customer_sk
        WHERE ws.ws_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
    ), dist AS (
        SELECT CAST(COALESCE(({a}), FALSE) AS INTEGER) AS attr_a,
               CAST(COALESCE(({b}), FALSE) AS INTEGER) AS attr_b,
               CAST(COALESCE(({c}), FALSE) AS INTEGER) AS attr_c,
               100.0 * SUM(net_paid) FILTER (WHERE gender = 'F') / SUM(SUM(net_paid) FILTER (WHERE gender = 'F')) OVER () AS f_pct,
               100.0 * SUM(net_paid) FILTER (WHERE gender = 'M') / SUM(SUM(net_paid) FILTER (WHERE gender = 'M')) OVER () AS m_pct
        FROM all_sales GROUP BY attr_a, attr_b, attr_c
    )
    SELECT CASE WHEN COUNT(*) = 8 THEN AVG(ABS(f_pct - m_pct)) END AS avg_diff,
           MIN(LEAST(f_pct, m_pct)) AS min_gender_group_pct, COUNT(*) AS group_count
    FROM dist
    """,
    a=exprs,
    b=exprs,
    c=exprs,
    where=lambda a, b, c: base[a] != base[b]
    and base[a] != base[c]
    and base[b] != base[c],
    distinct=True,
    top_k=0.003,
    order_by=[("avg_diff", "desc")],
)
