import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='6GB', threads=6)

prefix = """
WITH sold AS (
    SELECT 'pos' AS channel, ptx_item_sk AS item_sk,
           ptx_quantity::DOUBLE AS m1, ptx_wholesale_cost::DOUBLE AS m2,
           ptx_sales_price::DOUBLE AS m3, ptx_coupon_amt::DOUBLE AS m4
    FROM pos_transaction
    UNION ALL
    SELECT 'mail', mor_item_sk, mor_quantity::DOUBLE, mor_wholesale_cost::DOUBLE,
           mor_sales_price::DOUBLE, mor_coupon_amt::DOUBLE
    FROM mail_order
    UNION ALL
    SELECT 'online', onl_item_sk, onl_quantity::DOUBLE, onl_wholesale_cost::DOUBLE,
           onl_sales_price::DOUBLE, onl_coupon_amt::DOUBLE
    FROM online_order
), priced AS (
    SELECT s.channel, s.m1, s.m2, s.m3, s.m4,
           p.prd_current_price::DOUBLE AS current_price
    FROM sold s
    JOIN product p ON s.item_sk = p.prd_item_sk
)
"""

con.loop(
    """
    SELECT count(*) AS n_pairs,
           abs(corr(current_price, {measure})) AS abs_pearson
    FROM priced
    WHERE channel = '{channel}'
      AND current_price IS NOT NULL
      AND {measure} IS NOT NULL
    """,
    prefix=prefix,
    channel=['pos', 'mail', 'online'],
    measure=['m1', 'm2', 'm3', 'm4'],
    top_k=0.25,
    order_by=[('abs_pearson', 'desc'), ('n_pairs', 'desc')],
)
