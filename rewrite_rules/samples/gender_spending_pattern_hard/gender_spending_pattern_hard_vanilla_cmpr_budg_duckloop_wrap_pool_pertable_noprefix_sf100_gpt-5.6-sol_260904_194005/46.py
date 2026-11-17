import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)

expressions = [
    "cd_marital_status = 'M'",
    "cd_marital_status IN ('M', 'S')",
    "cd_education_status IN ('4 yr Degree', 'Advanced Degree')",
    "cd_education_status IN ('College', '4 yr Degree', 'Advanced Degree')",
    "cd_purchase_estimate >= 5000",
    "cd_purchase_estimate >= 7000",
    "cd_credit_rating IN ('Excellent', 'Good')",
    "cd_credit_rating IN ('Poor', 'High Risk')",
    "cd_dep_count >= 2",
    "cd_dep_count > 0",
    "cd_dep_employed_count > 0",
    "cd_dep_college_count > 0",
    "hd_buy_potential IN ('5001-10000', '>10000')",
    "hd_buy_potential IN ('1001-5000', '5001-10000', '>10000')",
    "hd_dep_count >= 2",
    "hd_dep_count > 0",
    "hd_vehicle_count >= 2",
    "hd_vehicle_count > 0",
    "ib_lower_bound >= 50000",
    "ib_lower_bound >= 70000",
    "ib_lower_bound >= 100000",
    "c_preferred_cust_flag = 'Y'",
    "c_birth_year >= 1970",
    "c_birth_year >= 1980",
    "c_birth_country = 'UNITED STATES'",
    "channel = 'store'",
    "channel = 'web'",
]

con.loop(
    """
    WITH all_sales AS (
        SELECT ss.ss_net_paid AS net_paid, cd.cd_gender AS gender, 'store' AS channel,
               cd.cd_marital_status, cd.cd_education_status, cd.cd_purchase_estimate,
               cd.cd_credit_rating, cd.cd_dep_count, cd.cd_dep_employed_count,
               cd.cd_dep_college_count, hd.hd_buy_potential, hd.hd_dep_count,
               hd.hd_vehicle_count, ib.ib_lower_bound, c.c_preferred_cust_flag,
               c.c_birth_year, c.c_birth_country
        FROM store_sales ss
        JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
        JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
        JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
        JOIN customer c ON c.c_customer_sk = ss.ss_customer_sk
        WHERE ss.ss_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
        UNION ALL
        SELECT cs.cs_net_paid, cd.cd_gender, 'catalog',
               cd.cd_marital_status, cd.cd_education_status, cd.cd_purchase_estimate,
               cd.cd_credit_rating, cd.cd_dep_count, cd.cd_dep_employed_count,
               cd.cd_dep_college_count, hd.hd_buy_potential, hd.hd_dep_count,
               hd.hd_vehicle_count, ib.ib_lower_bound, c.c_preferred_cust_flag,
               c.c_birth_year, c.c_birth_country
        FROM catalog_sales cs
        JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
        JOIN household_demographics hd ON hd.hd_demo_sk = cs.cs_bill_hdemo_sk
        JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
        JOIN customer c ON c.c_customer_sk = cs.cs_bill_customer_sk
        WHERE cs.cs_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
        UNION ALL
        SELECT ws.ws_net_paid, cd.cd_gender, 'web',
               cd.cd_marital_status, cd.cd_education_status, cd.cd_purchase_estimate,
               cd.cd_credit_rating, cd.cd_dep_count, cd.cd_dep_employed_count,
               cd.cd_dep_college_count, hd.hd_buy_potential, hd.hd_dep_count,
               hd.hd_vehicle_count, ib.ib_lower_bound, c.c_preferred_cust_flag,
               c.c_birth_year, c.c_birth_country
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
               100.0 * SUM(net_paid) FILTER (WHERE gender = 'F')
                   / SUM(SUM(net_paid) FILTER (WHERE gender = 'F')) OVER () AS f_pct,
               100.0 * SUM(net_paid) FILTER (WHERE gender = 'M')
                   / SUM(SUM(net_paid) FILTER (WHERE gender = 'M')) OVER () AS m_pct
        FROM all_sales
        GROUP BY attr_a, attr_b, attr_c
    )
    SELECT CASE WHEN COUNT(*) = 8 THEN AVG(ABS(f_pct - m_pct)) END AS avg_diff,
           MIN(LEAST(f_pct, m_pct)) AS min_gender_group_pct,
           COUNT(*) AS group_count
    FROM dist
    """,
    a=expressions,
    b=expressions,
    c=expressions,
    where=lambda a, b, c: a != b and a != c and b != c,
    distinct=True,
    top_k=0.002,
    order_by=[("avg_diff", "desc")],
)
