import duckdb

con = duckdb.connect(
    "db.duckdb",
    read_only=True,
    memory_limit="8GB",
    threads=8,
)

sales_metrics = [
    "quantity",
    "wholesale_cost",
    "sales_price",
    "coupon_amt",
    "extended_warranty_months",
]

con.loop(
    """
    SELECT count(*) AS n_pairs,
           abs(corr({x}, {y})) AS abs_pearson
    FROM sales
    WHERE source = {source}
      AND {x} IS NOT NULL
      AND {y} IS NOT NULL
    """,
    prefix="""
    WITH sales AS (
        SELECT 'mail' AS source,
               mor_quantity AS quantity,
               mor_wholesale_cost AS wholesale_cost,
               mor_sales_price AS sales_price,
               mor_coupon_amt AS coupon_amt,
               NULL::INTEGER AS extended_warranty_months
        FROM mail_order
        UNION ALL
        SELECT 'online', onl_quantity, onl_wholesale_cost, onl_sales_price,
               onl_coupon_amt, NULL::INTEGER
        FROM online_order
        UNION ALL
        SELECT 'pos', ptx_quantity, ptx_wholesale_cost, ptx_sales_price,
               ptx_coupon_amt, ptx_extended_warranty_months
        FROM pos_transaction
    )
    """,
    source=["'mail'", "'online'", "'pos'"],
    x=sales_metrics,
    y=sales_metrics,
    where=lambda source, x, y: sales_metrics.index(x) < sales_metrics.index(y)
    and (source == "'pos'" or "extended_warranty_months" not in (x, y)),
    top_k=0.2,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)

return_metrics = [
    "return_quantity",
    "fee",
    "return_ship_cost",
    "refunded_cash",
    "reversed_charge",
    "credit",
]

con.loop(
    """
    SELECT count(*) AS n_pairs,
           abs(corr({x}, {y})) AS abs_pearson
    FROM returns
    WHERE source = {source}
      AND {x} IS NOT NULL
      AND {y} IS NOT NULL
    """,
    prefix="""
    WITH returns AS (
        SELECT 'mail' AS source,
               mrt_return_quantity AS return_quantity,
               mrt_fee AS fee,
               mrt_return_ship_cost AS return_ship_cost,
               mrt_refunded_cash AS refunded_cash,
               mrt_reversed_charge AS reversed_charge,
               mrt_store_credit AS credit
        FROM mail_return
        UNION ALL
        SELECT 'online', ort_return_quantity, ort_fee, ort_return_ship_cost,
               ort_refunded_cash, ort_reversed_charge, ort_account_credit
        FROM online_return
        UNION ALL
        SELECT 'pos', prt_return_quantity, prt_fee, prt_return_ship_cost,
               prt_refunded_cash, prt_reversed_charge, prt_store_credit
        FROM pos_return
    )
    """,
    source=["'mail'", "'online'", "'pos'"],
    x=return_metrics,
    y=return_metrics,
    where=lambda source, x, y: return_metrics.index(x) < return_metrics.index(y),
    top_k=0.15,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)
