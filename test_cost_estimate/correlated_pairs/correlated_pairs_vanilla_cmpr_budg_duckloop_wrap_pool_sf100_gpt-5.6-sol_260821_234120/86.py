import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=8)
sale_metrics = ["quantity", "wholesale_cost", "sales_price", "coupon_amt"]
con.loop(
    "SELECT count(*) n_pairs, abs(corr({metric}, quantity_on_hand)) abs_pearson FROM linked WHERE source={source} AND {metric} IS NOT NULL AND quantity_on_hand IS NOT NULL",
    prefix="""WITH linked AS (
      SELECT 'mail' source, mor_quantity quantity, mor_wholesale_cost wholesale_cost, mor_sales_price sales_price, mor_coupon_amt coupon_amt, stk_quantity_on_hand quantity_on_hand
      FROM mail_order JOIN stock_level ON mor_item_sk=stk_item_sk AND mor_warehouse_sk=stk_warehouse_sk AND mor_sold_date_sk=stk_date_sk
      UNION ALL
      SELECT 'online', onl_quantity, onl_wholesale_cost, onl_sales_price, onl_coupon_amt, stk_quantity_on_hand
      FROM online_order JOIN stock_level ON onl_item_sk=stk_item_sk AND onl_warehouse_sk=stk_warehouse_sk AND onl_sold_date_sk=stk_date_sk
    )""",
    source=["'mail'", "'online'"], metric=sale_metrics, top_k=0.26,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)

return_metrics = ["return_quantity", "fee", "return_ship_cost", "refunded_cash", "reversed_charge", "credit"]
con.loop(
    "SELECT count(*) n_pairs, abs(corr({metric}, current_price)) abs_pearson FROM linked WHERE source={source} AND {metric} IS NOT NULL AND current_price IS NOT NULL",
    prefix="""WITH linked AS (
      SELECT 'mail' source, mrt_return_quantity return_quantity, mrt_fee fee, mrt_return_ship_cost return_ship_cost, mrt_refunded_cash refunded_cash, mrt_reversed_charge reversed_charge, mrt_store_credit credit, prd_current_price current_price
      FROM mail_return JOIN product ON mrt_item_sk=prd_item_sk
      UNION ALL
      SELECT 'online', ort_return_quantity, ort_fee, ort_return_ship_cost, ort_refunded_cash, ort_reversed_charge, ort_account_credit, prd_current_price
      FROM online_return JOIN product ON ort_item_sk=prd_item_sk
      UNION ALL
      SELECT 'pos', prt_return_quantity, prt_fee, prt_return_ship_cost, prt_refunded_cash, prt_reversed_charge, prt_store_credit, prd_current_price
      FROM pos_return JOIN product ON prt_item_sk=prd_item_sk
    )""",
    source=["'mail'", "'online'", "'pos'"], metric=return_metrics, top_k=0.12,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)
