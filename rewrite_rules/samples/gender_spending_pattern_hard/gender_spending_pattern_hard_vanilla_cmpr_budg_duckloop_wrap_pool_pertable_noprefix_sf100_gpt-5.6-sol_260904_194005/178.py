import itertools
import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)


def partitions(column, values):
    first, rest = values[0], values[1:]
    out = []
    for size in range(len(rest) + 1):
        for subset in itertools.combinations(rest, size):
            chosen = (first,) + subset
            if len(chosen) == len(values):
                continue
            quoted = ", ".join("'" + v.replace("'", "''") + "'" for v in chosen)
            out.append(f"{column} IN ({quoted})")
    return out


channels = partitions("channel", ["store", "catalog", "web"])
days = partitions(
    "d_day_name",
    ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"],
)
meals = partitions("t_meal_time", ["", "breakfast", "lunch", "dinner"])
con.loop(
    """
WITH all_sales AS (
 SELECT ss_net_paid net_paid, cd_gender gender, 'store' channel, d_day_name, t_meal_time
 FROM store_sales JOIN customer_demographics ON cd_demo_sk=ss_cdemo_sk
 JOIN date_dim ON d_date_sk=ss_sold_date_sk JOIN time_dim ON t_time_sk=ss_sold_time_sk
 WHERE ss_net_paid IS NOT NULL AND cd_gender IN ('F','M')
 UNION ALL
 SELECT cs_net_paid, cd_gender, 'catalog', d_day_name, t_meal_time
 FROM catalog_sales JOIN customer_demographics ON cd_demo_sk=cs_bill_cdemo_sk
 JOIN date_dim ON d_date_sk=cs_sold_date_sk JOIN time_dim ON t_time_sk=cs_sold_time_sk
 WHERE cs_net_paid IS NOT NULL AND cd_gender IN ('F','M')
 UNION ALL
 SELECT ws_net_paid, cd_gender, 'web', d_day_name, t_meal_time
 FROM web_sales JOIN customer_demographics ON cd_demo_sk=ws_bill_cdemo_sk
 JOIN date_dim ON d_date_sk=ws_sold_date_sk JOIN time_dim ON t_time_sk=ws_sold_time_sk
 WHERE ws_net_paid IS NOT NULL AND cd_gender IN ('F','M')
), dist AS (
 SELECT CAST(({a}) AS INTEGER) a, CAST(({b}) AS INTEGER) b, CAST(({c}) AS INTEGER) c,
 100.0*SUM(net_paid) FILTER(WHERE gender='F')/SUM(SUM(net_paid) FILTER(WHERE gender='F')) OVER() f_pct,
 100.0*SUM(net_paid) FILTER(WHERE gender='M')/SUM(SUM(net_paid) FILTER(WHERE gender='M')) OVER() m_pct
 FROM all_sales GROUP BY a,b,c
)
SELECT AVG(ABS(f_pct-m_pct)) avg_diff, MIN(LEAST(f_pct,m_pct)) min_gender_group_pct, COUNT(*) group_count FROM dist
""",
    a=channels,
    b=days,
    c=meals,
    top_k=0.01,
    order_by=[("avg_diff", "desc")],
)
