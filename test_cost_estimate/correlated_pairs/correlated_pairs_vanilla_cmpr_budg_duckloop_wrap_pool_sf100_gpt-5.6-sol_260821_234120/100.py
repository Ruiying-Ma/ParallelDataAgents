import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=8)
left_metrics = ["left_quantity", "left_wholesale", "left_sales", "left_coupon"]
right_metrics = ["right_quantity", "right_wholesale", "right_sales", "right_coupon"]
con.loop(
    "SELECT count(*) n_pairs, abs(corr({left_metric}, {right_metric})) abs_pearson FROM paired WHERE channel_pair={channel_pair} AND {left_metric} IS NOT NULL AND {right_metric} IS NOT NULL",
    prefix="""WITH paired AS (
      SELECT 'mail_online' channel_pair, mor_quantity left_quantity, mor_wholesale_cost left_wholesale, mor_sales_price left_sales, mor_coupon_amt left_coupon, onl_quantity right_quantity, onl_wholesale_cost right_wholesale, onl_sales_price right_sales, onl_coupon_amt right_coupon
      FROM mail_order JOIN online_order ON mor_item_sk=onl_item_sk
      UNION ALL
      SELECT 'mail_pos', mor_quantity, mor_wholesale_cost, mor_sales_price, mor_coupon_amt, ptx_quantity, ptx_wholesale_cost, ptx_sales_price, ptx_coupon_amt
      FROM mail_order JOIN pos_transaction ON mor_item_sk=ptx_item_sk
      UNION ALL
      SELECT 'online_pos', onl_quantity, onl_wholesale_cost, onl_sales_price, onl_coupon_amt, ptx_quantity, ptx_wholesale_cost, ptx_sales_price, ptx_coupon_amt
      FROM online_order JOIN pos_transaction ON onl_item_sk=ptx_item_sk
    )""",
    channel_pair=["'mail_online'", "'mail_pos'", "'online_pos'"],
    left_metric=left_metrics,
    right_metric=right_metrics,
    top_k=0.12,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)
