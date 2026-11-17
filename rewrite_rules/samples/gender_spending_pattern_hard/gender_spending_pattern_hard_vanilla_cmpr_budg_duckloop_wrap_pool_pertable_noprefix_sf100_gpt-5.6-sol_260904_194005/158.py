import itertools
import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)


def partitions(column, values):
    first, rest = values[0], values[1:]
    result = []
    for size in range(len(rest) + 1):
        for subset in itertools.combinations(rest, size):
            chosen = (first,) + subset
            if len(chosen) == len(values):
                continue
            quoted = ", ".join("'" + value.replace("'", "''") + "'" for value in chosen)
            result.append(f"{column} IN ({quoted})")
    return result


marital = partitions("cd_marital_status", ["D", "M", "S", "U", "W"])
education = partitions(
    "cd_education_status",
    [
        "2 yr Degree",
        "4 yr Degree",
        "Advanced Degree",
        "College",
        "Primary",
        "Secondary",
        "Unknown",
    ],
)
credit = partitions("cd_credit_rating", ["Good", "High Risk", "Low Risk", "Unknown"])

con.loop(
    """
WITH all_sales AS (
 SELECT ss_net_paid AS net_paid, cd_gender AS gender, cd_marital_status, cd_education_status, cd_credit_rating
 FROM store_sales JOIN customer_demographics ON cd_demo_sk=ss_cdemo_sk
 WHERE ss_net_paid IS NOT NULL AND cd_gender IN ('F','M')
 UNION ALL
 SELECT cs_net_paid, cd_gender, cd_marital_status, cd_education_status, cd_credit_rating
 FROM catalog_sales JOIN customer_demographics ON cd_demo_sk=cs_bill_cdemo_sk
 WHERE cs_net_paid IS NOT NULL AND cd_gender IN ('F','M')
 UNION ALL
 SELECT ws_net_paid, cd_gender, cd_marital_status, cd_education_status, cd_credit_rating
 FROM web_sales JOIN customer_demographics ON cd_demo_sk=ws_bill_cdemo_sk
 WHERE ws_net_paid IS NOT NULL AND cd_gender IN ('F','M')
), dist AS (
 SELECT CAST(({a}) AS INTEGER) a, CAST(({b}) AS INTEGER) b, CAST(({c}) AS INTEGER) c,
 100.0*SUM(net_paid) FILTER(WHERE gender='F')/SUM(SUM(net_paid) FILTER(WHERE gender='F')) OVER() f_pct,
 100.0*SUM(net_paid) FILTER(WHERE gender='M')/SUM(SUM(net_paid) FILTER(WHERE gender='M')) OVER() m_pct
 FROM all_sales GROUP BY a,b,c
)
SELECT CASE WHEN COUNT(*)=8 THEN AVG(ABS(f_pct-m_pct)) END avg_diff,
 MIN(LEAST(f_pct,m_pct)) min_gender_group_pct, COUNT(*) group_count FROM dist
""",
    a=marital,
    b=education,
    c=credit,
    top_k=0.001,
    order_by=[("avg_diff", "desc")],
)
