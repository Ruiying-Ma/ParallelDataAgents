import duckdb

con = duckdb.connect(
    "db.duckdb",
    read_only=True,
    memory_limit="8GB",
    threads=8,
)

sale_metrics = ["sale_quantity", "wholesale_cost", "sales_price", "coupon_amt"]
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
           abs(corr({sale_metric}, {return_metric})) AS abs_pearson
    FROM linked
    WHERE source = {source}
      AND {sale_metric} IS NOT NULL
      AND {return_metric} IS NOT NULL
    """,
    prefix="""
    WITH linked AS (
        SELECT 'mail' AS source,
               mor_quantity AS sale_quantity,
               mor_wholesale_cost AS wholesale_cost,
               mor_sales_price AS sales_price,
               mor_coupon_amt AS coupon_amt,
               mrt_return_quantity AS return_quantity,
               mrt_fee AS fee,
               mrt_return_ship_cost AS return_ship_cost,
               mrt_refunded_cash AS refunded_cash,
               mrt_reversed_charge AS reversed_charge,
               mrt_store_credit AS credit
        FROM mail_order
        JOIN mail_return
          ON mor_order_number = mrt_order_number AND mor_item_sk = mrt_item_sk
        UNION ALL
        SELECT 'online', onl_quantity, onl_wholesale_cost, onl_sales_price,
               onl_coupon_amt, ort_return_quantity, ort_fee,
               ort_return_ship_cost, ort_refunded_cash,
               ort_reversed_charge, ort_account_credit
        FROM online_order
        JOIN online_return
          ON onl_order_number = ort_order_number AND onl_item_sk = ort_item_sk
        UNION ALL
        SELECT 'pos', ptx_quantity, ptx_wholesale_cost, ptx_sales_price,
               ptx_coupon_amt, prt_return_quantity, prt_fee,
               prt_return_ship_cost, prt_refunded_cash,
               prt_reversed_charge, prt_store_credit
        FROM pos_transaction
        JOIN pos_return
          ON ptx_ticket_number = prt_ticket_number AND ptx_item_sk = prt_item_sk
    )
    """,
    source=["'mail'", "'online'", "'pos'"],
    sale_metric=sale_metrics,
    return_metric=return_metrics,
    top_k=0.1,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)
