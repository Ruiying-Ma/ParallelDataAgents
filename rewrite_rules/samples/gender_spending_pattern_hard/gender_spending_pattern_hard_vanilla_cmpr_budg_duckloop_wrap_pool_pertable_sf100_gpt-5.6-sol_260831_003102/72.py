import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)
prefix = """
WITH all_sales AS (
 SELECT cd.cd_gender gender, ss.ss_net_paid net_paid,
        cd.cd_marital_status,cd.cd_education_status,cd.cd_purchase_estimate,cd.cd_credit_rating,
        cd.cd_dep_count,cd.cd_dep_employed_count,cd.cd_dep_college_count,
        hd.hd_buy_potential,hd.hd_dep_count,hd.hd_vehicle_count,ib.ib_lower_bound
 FROM store_sales ss JOIN customer_demographics cd ON cd.cd_demo_sk=ss.ss_cdemo_sk
 JOIN household_demographics hd ON hd.hd_demo_sk=ss.ss_hdemo_sk
 LEFT JOIN income_band ib ON ib.ib_income_band_sk=hd.hd_income_band_sk
 WHERE cd.cd_gender IN ('F','M') AND ss.ss_net_paid IS NOT NULL
 UNION ALL
 SELECT cd.cd_gender,cs.cs_net_paid,cd.cd_marital_status,cd.cd_education_status,cd.cd_purchase_estimate,cd.cd_credit_rating,
        cd.cd_dep_count,cd.cd_dep_employed_count,cd.cd_dep_college_count,
        hd.hd_buy_potential,hd.hd_dep_count,hd.hd_vehicle_count,ib.ib_lower_bound
 FROM catalog_sales cs JOIN customer_demographics cd ON cd.cd_demo_sk=cs.cs_bill_cdemo_sk
 JOIN household_demographics hd ON hd.hd_demo_sk=cs.cs_bill_hdemo_sk
 LEFT JOIN income_band ib ON ib.ib_income_band_sk=hd.hd_income_band_sk
 WHERE cd.cd_gender IN ('F','M') AND cs.cs_net_paid IS NOT NULL
 UNION ALL
 SELECT cd.cd_gender,ws.ws_net_paid,cd.cd_marital_status,cd.cd_education_status,cd.cd_purchase_estimate,cd.cd_credit_rating,
        cd.cd_dep_count,cd.cd_dep_employed_count,cd.cd_dep_college_count,
        hd.hd_buy_potential,hd.hd_dep_count,hd.hd_vehicle_count,ib.ib_lower_bound
 FROM web_sales ws JOIN customer_demographics cd ON cd.cd_demo_sk=ws.ws_bill_cdemo_sk
 JOIN household_demographics hd ON hd.hd_demo_sk=ws.ws_bill_hdemo_sk
 LEFT JOIN income_band ib ON ib.ib_income_band_sk=hd.hd_income_band_sk
 WHERE cd.cd_gender IN ('F','M') AND ws.ws_net_paid IS NOT NULL
)
"""
c = []


def add(source, exprs):
    for expr in exprs:
        c.append((source, expr))


add(
    "marital",
    [
        f"CASE WHEN cd_marital_status='{v}' THEN 1 ELSE 0 END"
        for v in ["D", "M", "S", "U", "W"]
    ],
)
add(
    "education",
    [
        f"CASE WHEN cd_education_status='{v}' THEN 1 ELSE 0 END"
        for v in [
            "2 yr Degree",
            "4 yr Degree",
            "Advanced Degree",
            "College",
            "Primary",
            "Secondary",
            "Unknown",
        ]
    ],
)
add(
    "purchase",
    [
        f"CASE WHEN cd_purchase_estimate>={v} THEN 1 ELSE 0 END"
        for v in [2000, 3500, 5000, 6500, 8000]
    ],
)
add(
    "credit",
    [
        f"CASE WHEN cd_credit_rating='{v}' THEN 1 ELSE 0 END"
        for v in ["Good", "High Risk", "Low Risk", "Unknown"]
    ],
)
for source in ["cd_dep_count", "cd_dep_employed_count", "cd_dep_college_count"]:
    add(source, [f"CASE WHEN {source}>={v} THEN 1 ELSE 0 END" for v in range(1, 7)])
add(
    "buy_potential",
    [
        f"CASE WHEN hd_buy_potential='{v}' THEN 1 ELSE 0 END"
        for v in ["0-500", "501-1000", "1001-5000", "5001-10000", ">10000", "Unknown"]
    ],
)
add(
    "hd_dep_count",
    [f"CASE WHEN hd_dep_count>={v} THEN 1 ELSE 0 END" for v in range(1, 10)],
)
add(
    "vehicle_count",
    [f"CASE WHEN hd_vehicle_count>={v} THEN 1 ELSE 0 END" for v in range(1, 6)],
)
add(
    "income",
    [
        f"CASE WHEN ib_lower_bound>={v} THEN 1 ELSE 0 END"
        for v in [47501, 95001, 142501]
    ],
)
values = [e for _, e in c]
source = {e: s for s, e in c}
rank = {e: i for i, e in enumerate(values)}
con.loop(
    """
WITH d0 AS (
 SELECT {a} a,{b} b,{c} c,
 SUM(net_paid) FILTER(WHERE gender='F') f_paid,
 SUM(net_paid) FILTER(WHERE gender='M') m_paid
 FROM all_sales GROUP BY 1,2,3
),d AS (
 SELECT *,100.0*f_paid/SUM(f_paid) OVER() f_pct,100.0*m_paid/SUM(m_paid) OVER() m_pct FROM d0
)
SELECT AVG(ABS(f_pct-m_pct)) avg_diff,MIN(ABS(f_pct-m_pct)) min_diff,
MAX(ABS(f_pct-m_pct)) max_diff,COUNT(*) group_count,
COUNT(*) FILTER(WHERE f_paid IS NOT NULL AND m_paid IS NOT NULL) valid_groups
FROM d
""",
    prefix=prefix,
    a=values,
    b=values,
    c=values,
    where=lambda a, b, c: rank[a] < rank[b] < rank[c]
    and len({source[a], source[b], source[c]}) == 3,
    top_k=0.005,
    order_by=[("valid_groups", "desc"), ("avg_diff", "desc"), ("min_diff", "desc")],
)
