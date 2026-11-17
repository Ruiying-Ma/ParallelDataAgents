import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='6GB', threads=6)

prefix = """
WITH matched AS (
    SELECT 'pos' AS channel,
           p.ptx_quantity::DOUBLE AS s1,
           p.ptx_wholesale_cost::DOUBLE AS s2,
           p.ptx_sales_price::DOUBLE AS s3,
           p.ptx_coupon_amt::DOUBLE AS s4,
           r.prt_return_quantity::DOUBLE AS r1,
           r.prt_fee::DOUBLE AS r2,
           r.prt_return_ship_cost::DOUBLE AS r3,
           r.prt_refunded_cash::DOUBLE AS r4,
           r.prt_reversed_charge::DOUBLE AS r5,
           r.prt_store_credit::DOUBLE AS r6
    FROM pos_transaction p
    JOIN pos_return r
      ON p.ptx_item_sk = r.prt_item_sk
     AND p.ptx_ticket_number = r.prt_ticket_number
    UNION ALL
    SELECT 'mail', m.mor_quantity::DOUBLE, m.mor_wholesale_cost::DOUBLE,
           m.mor_sales_price::DOUBLE, m.mor_coupon_amt::DOUBLE,
           r.mrt_return_quantity::DOUBLE, r.mrt_fee::DOUBLE,
           r.mrt_return_ship_cost::DOUBLE, r.mrt_refunded_cash::DOUBLE,
           r.mrt_reversed_charge::DOUBLE, r.mrt_store_credit::DOUBLE
    FROM mail_order m
    JOIN mail_return r
      ON m.mor_item_sk = r.mrt_item_sk
     AND m.mor_order_number = r.mrt_order_number
    UNION ALL
    SELECT 'online', o.onl_quantity::DOUBLE, o.onl_wholesale_cost::DOUBLE,
           o.onl_sales_price::DOUBLE, o.onl_coupon_amt::DOUBLE,
           r.ort_return_quantity::DOUBLE, r.ort_fee::DOUBLE,
           r.ort_return_ship_cost::DOUBLE, r.ort_refunded_cash::DOUBLE,
           r.ort_reversed_charge::DOUBLE, r.ort_account_credit::DOUBLE
    FROM online_order o
    JOIN online_return r
      ON o.onl_item_sk = r.ort_item_sk
     AND o.onl_order_number = r.ort_order_number
)
"""

con.loop(
    """
    SELECT count(*) AS n_pairs,
           abs(corr({sale_col}, {return_col})) AS abs_pearson
    FROM matched
    WHERE channel = '{channel}'
      AND {sale_col} IS NOT NULL
      AND {return_col} IS NOT NULL
    """,
    prefix=prefix,
    channel=['pos', 'mail', 'online'],
    sale_col=['s1', 's2', 's3', 's4'],
    return_col=['r1', 'r2', 'r3', 'r4', 'r5', 'r6'],
    top_k=0.15,
    order_by=[('abs_pearson', 'desc'), ('n_pairs', 'desc')],
)
