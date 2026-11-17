import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)
prefix = """
WITH all_sales AS (
 SELECT cd.cd_gender gender,ss.ss_net_paid net_paid,'store' channel,
 ss.ss_quantity quantity,ss.ss_sales_price sales_price,ss.ss_list_price list_price,
 ss.ss_ext_discount_amt discount_amt,ss.ss_coupon_amt coupon_amt,ss.ss_net_profit net_profit,
 i.i_category,i.i_current_price,i.i_wholesale_cost,i.i_size,i.i_units,
 d.d_year,d.d_moy,d.d_day_name,d.d_weekend,d.d_holiday,
 t.t_shift,t.t_sub_shift,t.t_meal_time
 FROM store_sales ss JOIN customer_demographics cd ON cd.cd_demo_sk=ss.ss_cdemo_sk
 JOIN item i ON i.i_item_sk=ss.ss_item_sk JOIN date_dim d ON d.d_date_sk=ss.ss_sold_date_sk
 JOIN time_dim t ON t.t_time_sk=ss.ss_sold_time_sk
 WHERE cd.cd_gender IN ('F','M') AND ss.ss_net_paid IS NOT NULL
 UNION ALL
 SELECT cd.cd_gender,cs.cs_net_paid,'catalog',cs.cs_quantity,cs.cs_sales_price,cs.cs_list_price,
 cs.cs_ext_discount_amt,cs.cs_coupon_amt,cs.cs_net_profit,
 i.i_category,i.i_current_price,i.i_wholesale_cost,i.i_size,i.i_units,
 d.d_year,d.d_moy,d.d_day_name,d.d_weekend,d.d_holiday,t.t_shift,t.t_sub_shift,t.t_meal_time
 FROM catalog_sales cs JOIN customer_demographics cd ON cd.cd_demo_sk=cs.cs_bill_cdemo_sk
 JOIN item i ON i.i_item_sk=cs.cs_item_sk JOIN date_dim d ON d.d_date_sk=cs.cs_sold_date_sk
 JOIN time_dim t ON t.t_time_sk=cs.cs_sold_time_sk
 WHERE cd.cd_gender IN ('F','M') AND cs.cs_net_paid IS NOT NULL
 UNION ALL
 SELECT cd.cd_gender,ws.ws_net_paid,'web',ws.ws_quantity,ws.ws_sales_price,ws.ws_list_price,
 ws.ws_ext_discount_amt,ws.ws_coupon_amt,ws.ws_net_profit,
 i.i_category,i.i_current_price,i.i_wholesale_cost,i.i_size,i.i_units,
 d.d_year,d.d_moy,d.d_day_name,d.d_weekend,d.d_holiday,t.t_shift,t.t_sub_shift,t.t_meal_time
 FROM web_sales ws JOIN customer_demographics cd ON cd.cd_demo_sk=ws.ws_bill_cdemo_sk
 JOIN item i ON i.i_item_sk=ws.ws_item_sk JOIN date_dim d ON d.d_date_sk=ws.ws_sold_date_sk
 JOIN time_dim t ON t.t_time_sk=ws.ws_sold_time_sk
 WHERE cd.cd_gender IN ('F','M') AND ws.ws_net_paid IS NOT NULL
)
"""
c = []


def add(s, es):
    for e in es:
        c.append((s, e))


add(
    "channel",
    [
        "CASE WHEN channel='store' THEN 1 ELSE 0 END",
        "CASE WHEN channel='web' THEN 1 ELSE 0 END",
    ],
)
add("quantity", [f"CASE WHEN quantity>={v} THEN 1 ELSE 0 END" for v in [25, 51, 76]])
add(
    "sales_price",
    [f"CASE WHEN sales_price>={v} THEN 1 ELSE 0 END" for v in [11.93, 32.77, 68.19]],
)
add(
    "list_price",
    [f"CASE WHEN list_price>={v} THEN 1 ELSE 0 END" for v in [43.3, 84.88, 131.55]],
)
add(
    "discount_amt",
    [f"CASE WHEN discount_amt>{v} THEN 1 ELSE 0 END" for v in [0, 558.24, 2364.36]],
)
add("coupon_amt", ["CASE WHEN coupon_amt>0 THEN 1 ELSE 0 END"])
add(
    "net_profit",
    [
        f"CASE WHEN net_profit>={v} THEN 1 ELSE 0 END"
        for v in [-1245.72, -219.2, 0, 219.52]
    ],
)
add(
    "i_category",
    [
        f"CASE WHEN i_category='{v}' THEN 1 ELSE 0 END"
        for v in [
            "Books",
            "Children",
            "Electronics",
            "Home",
            "Jewelry",
            "Men",
            "Music",
            "Shoes",
            "Sports",
            "Women",
        ]
    ],
)
add(
    "i_current_price",
    [f"CASE WHEN i_current_price>={v} THEN 1 ELSE 0 END" for v in [2.12, 4.18, 7.5]],
)
add(
    "i_wholesale_cost",
    [f"CASE WHEN i_wholesale_cost>={v} THEN 1 ELSE 0 END" for v in [1.14, 2.36, 4.31]],
)
add(
    "i_size",
    [
        f"CASE WHEN i_size='{v}' THEN 1 ELSE 0 END"
        for v in ["N/A", "economy", "extra large", "large", "medium", "petite", "small"]
    ],
)
add(
    "i_units",
    [
        f"CASE WHEN i_units='{v}' THEN 1 ELSE 0 END"
        for v in [
            "Box",
            "Case",
            "Dozen",
            "Each",
            "Lb",
            "N/A",
            "Ounce",
            "Pound",
            "Unknown",
        ]
    ],
)
add("d_year", [f"CASE WHEN d_year>={v} THEN 1 ELSE 0 END" for v in [1999, 2000, 2001]])
add(
    "d_moy",
    [
        "CASE WHEN d_moy IN (12,1,2) THEN 1 ELSE 0 END",
        "CASE WHEN d_moy IN (3,4,5) THEN 1 ELSE 0 END",
        "CASE WHEN d_moy IN (6,7,8) THEN 1 ELSE 0 END",
        "CASE WHEN d_moy IN (9,10,11) THEN 1 ELSE 0 END",
    ],
)
add(
    "d_day_name",
    [
        f"CASE WHEN d_day_name='{v}' THEN 1 ELSE 0 END"
        for v in [
            "Monday",
            "Tuesday",
            "Wednesday",
            "Thursday",
            "Friday",
            "Saturday",
            "Sunday",
        ]
    ],
)
add("d_weekend", ["CASE WHEN d_weekend='Y' THEN 1 ELSE 0 END"])
add("d_holiday", ["CASE WHEN d_holiday='Y' THEN 1 ELSE 0 END"])
add(
    "t_shift",
    [
        f"CASE WHEN t_shift='{v}' THEN 1 ELSE 0 END"
        for v in ["first", "second", "third"]
    ],
)
add(
    "t_sub_shift",
    [
        f"CASE WHEN t_sub_shift='{v}' THEN 1 ELSE 0 END"
        for v in ["morning", "afternoon", "evening", "night"]
    ],
)
add(
    "t_meal_time",
    [
        f"CASE WHEN t_meal_time='{v}' THEN 1 ELSE 0 END"
        for v in ["breakfast", "lunch", "dinner", ""]
    ],
)
values = [e for _, e in c]
src = {e: s for s, e in c}
rank = {e: i for i, e in enumerate(values)}
con.loop(
    """
WITH d0 AS(SELECT {a} a,{b} b,{c} c,SUM(net_paid) FILTER(WHERE gender='F') f_paid,SUM(net_paid) FILTER(WHERE gender='M') m_paid FROM all_sales GROUP BY 1,2,3),
d AS(SELECT *,100.0*f_paid/SUM(f_paid)OVER() f_pct,100.0*m_paid/SUM(m_paid)OVER() m_pct FROM d0)
SELECT AVG(ABS(f_pct-m_pct)) avg_diff,MIN(ABS(f_pct-m_pct)) min_diff,MAX(ABS(f_pct-m_pct)) max_diff,
COUNT(*) group_count,COUNT(*) FILTER(WHERE f_paid IS NOT NULL AND m_paid IS NOT NULL) valid_groups FROM d
""",
    prefix=prefix,
    a=values,
    b=values,
    c=values,
    where=lambda a, b, c: rank[a] < rank[b] < rank[c]
    and len({src[a], src[b], src[c]}) == 3,
    top_k=0.004,
    order_by=[("valid_groups", "desc"), ("avg_diff", "desc"), ("min_diff", "desc")],
)
