import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='6GB', threads=6)

sources = ['pos_transaction', 'mail_order', 'online_order', 'pos_return', 'mail_return', 'online_return']
columns = ['m1', 'm2', 'm3', 'm4', 'm5', 'm6']
valid_counts = {
    'pos_transaction': 4,
    'mail_order': 4,
    'online_order': 4,
    'pos_return': 6,
    'mail_return': 6,
    'online_return': 6,
}

prefix = """
WITH measures AS (
    SELECT 'pos_transaction' AS source,
           ptx_quantity::DOUBLE AS m1,
           ptx_wholesale_cost::DOUBLE AS m2,
           ptx_sales_price::DOUBLE AS m3,
           ptx_coupon_amt::DOUBLE AS m4,
           NULL::DOUBLE AS m5,
           NULL::DOUBLE AS m6
    FROM pos_transaction
    UNION ALL
    SELECT 'mail_order', mor_quantity::DOUBLE, mor_wholesale_cost::DOUBLE,
           mor_sales_price::DOUBLE, mor_coupon_amt::DOUBLE, NULL::DOUBLE, NULL::DOUBLE
    FROM mail_order
    UNION ALL
    SELECT 'online_order', onl_quantity::DOUBLE, onl_wholesale_cost::DOUBLE,
           onl_sales_price::DOUBLE, onl_coupon_amt::DOUBLE, NULL::DOUBLE, NULL::DOUBLE
    FROM online_order
    UNION ALL
    SELECT 'pos_return', prt_return_quantity::DOUBLE, prt_fee::DOUBLE,
           prt_return_ship_cost::DOUBLE, prt_refunded_cash::DOUBLE,
           prt_reversed_charge::DOUBLE, prt_store_credit::DOUBLE
    FROM pos_return
    UNION ALL
    SELECT 'mail_return', mrt_return_quantity::DOUBLE, mrt_fee::DOUBLE,
           mrt_return_ship_cost::DOUBLE, mrt_refunded_cash::DOUBLE,
           mrt_reversed_charge::DOUBLE, mrt_store_credit::DOUBLE
    FROM mail_return
    UNION ALL
    SELECT 'online_return', ort_return_quantity::DOUBLE, ort_fee::DOUBLE,
           ort_return_ship_cost::DOUBLE, ort_refunded_cash::DOUBLE,
           ort_reversed_charge::DOUBLE, ort_account_credit::DOUBLE
    FROM online_return
)
"""

def keep(source, x, y):
    limit = valid_counts[source]
    return int(x[1:]) <= limit and int(y[1:]) <= limit and x < y

con.loop(
    """
    SELECT count(*) AS n_pairs,
           abs(corr({x}, {y})) AS abs_pearson
    FROM measures
    WHERE source = '{source}' AND {x} IS NOT NULL AND {y} IS NOT NULL
    """,
    prefix=prefix,
    source=sources,
    x=columns,
    y=columns,
    where=keep,
    top_k=0.15,
    order_by=[('abs_pearson', 'desc'), ('n_pairs', 'desc')],
)
