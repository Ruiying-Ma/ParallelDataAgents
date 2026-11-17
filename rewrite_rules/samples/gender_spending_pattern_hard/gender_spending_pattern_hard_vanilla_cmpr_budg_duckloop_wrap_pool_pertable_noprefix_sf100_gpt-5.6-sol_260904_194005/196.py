import itertools, duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)


def parts(col, vals):
    out = []
    first = vals[0]
    for n in range(len(vals)):
        for sub in itertools.combinations(vals[1:], n):
            chosen = (first,) + sub
            if len(chosen) == len(vals):
                continue
            out.append(
                f"COALESCE({col}, 'STORE') IN ("
                + ", ".join("'" + v + "'" for v in chosen)
                + ")"
            )
    return out


channels = parts("channel", ["store", "catalog", "web"])
types = parts(
    "ship_type", ["EXPRESS", "LIBRARY", "NEXT DAY", "OVERNIGHT", "REGULAR", "TWO DAY"]
)
codes = parts("ship_code", ["AIR", "BIKE", "SEA", "SURFACE"])
con.loop(
    """
WITH all_sales AS (
 SELECT ss_net_paid net_paid,cd_gender gender,'store' channel,NULL::VARCHAR ship_type,NULL::VARCHAR ship_code
 FROM store_sales JOIN customer_demographics ON cd_demo_sk=ss_cdemo_sk WHERE ss_net_paid IS NOT NULL AND cd_gender IN ('F','M')
 UNION ALL
 SELECT cs_net_paid,cd_gender,'catalog',sm_type,sm_code FROM catalog_sales JOIN customer_demographics ON cd_demo_sk=cs_bill_cdemo_sk LEFT JOIN ship_mode ON sm_ship_mode_sk=cs_ship_mode_sk WHERE cs_net_paid IS NOT NULL AND cd_gender IN ('F','M')
 UNION ALL
 SELECT ws_net_paid,cd_gender,'web',sm_type,sm_code FROM web_sales JOIN customer_demographics ON cd_demo_sk=ws_bill_cdemo_sk LEFT JOIN ship_mode ON sm_ship_mode_sk=ws_ship_mode_sk WHERE ws_net_paid IS NOT NULL AND cd_gender IN ('F','M')
),dist AS (
 SELECT CAST(({a}) AS INTEGER)a,CAST(({b}) AS INTEGER)b,CAST(({c}) AS INTEGER)c,
 100.0*SUM(net_paid) FILTER(WHERE gender='F')/SUM(SUM(net_paid) FILTER(WHERE gender='F')) OVER() f_pct,
 100.0*SUM(net_paid) FILTER(WHERE gender='M')/SUM(SUM(net_paid) FILTER(WHERE gender='M')) OVER() m_pct
 FROM all_sales GROUP BY a,b,c)
SELECT AVG(ABS(f_pct-m_pct)) avg_diff,MIN(LEAST(f_pct,m_pct)) min_gender_group_pct,COUNT(*) group_count FROM dist
""",
    a=channels,
    b=types,
    c=codes,
    top_k=0.02,
    order_by=[("avg_diff", "desc")],
)
