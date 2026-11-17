import duckdb

con = duckdb.connect(
    "db.duckdb",
    read_only=True,
    memory_limit="8GB",
    threads=8,
)

fact_metrics = ["quantity", "wholesale_cost", "sales_price", "coupon_amt"]

con.loop(
    """
    SELECT count(*) AS n_pairs,
           abs(corr({fact_metric}, current_price)) AS abs_pearson
    FROM product_sales
    WHERE source = {source}
      AND {fact_metric} IS NOT NULL
      AND current_price IS NOT NULL
    """,
    prefix="""
    WITH product_sales AS (
        SELECT 'mail' AS source, mor_quantity AS quantity,
               mor_wholesale_cost AS wholesale_cost,
               mor_sales_price AS sales_price, mor_coupon_amt AS coupon_amt,
               prd_current_price AS current_price
        FROM mail_order JOIN product ON mor_item_sk = prd_item_sk
        UNION ALL
        SELECT 'online', onl_quantity, onl_wholesale_cost, onl_sales_price,
               onl_coupon_amt, prd_current_price
        FROM online_order JOIN product ON onl_item_sk = prd_item_sk
        UNION ALL
        SELECT 'pos', ptx_quantity, ptx_wholesale_cost, ptx_sales_price,
               ptx_coupon_amt, prd_current_price
        FROM pos_transaction JOIN product ON ptx_item_sk = prd_item_sk
    )
    """,
    source=["'mail'", "'online'", "'pos'"],
    fact_metric=fact_metrics,
    top_k=0.25,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)

campaign_metrics = ["campaign_cost", "response_target"]
con.loop(
    """
    SELECT count(*) AS n_pairs,
           abs(corr({fact_metric}, {campaign_metric})) AS abs_pearson
    FROM campaign_sales
    WHERE source = {source}
      AND {fact_metric} IS NOT NULL
      AND {campaign_metric} IS NOT NULL
    """,
    prefix="""
    WITH campaign_sales AS (
        SELECT 'mail' AS source, mor_quantity AS quantity,
               mor_wholesale_cost AS wholesale_cost,
               mor_sales_price AS sales_price, mor_coupon_amt AS coupon_amt,
               cmp_cost AS campaign_cost, cmp_response_target AS response_target
        FROM mail_order JOIN campaign ON mor_promo_sk = cmp_promo_sk
        UNION ALL
        SELECT 'online', onl_quantity, onl_wholesale_cost, onl_sales_price,
               onl_coupon_amt, cmp_cost, cmp_response_target
        FROM online_order JOIN campaign ON onl_promo_sk = cmp_promo_sk
        UNION ALL
        SELECT 'pos', ptx_quantity, ptx_wholesale_cost, ptx_sales_price,
               ptx_coupon_amt, cmp_cost, cmp_response_target
        FROM pos_transaction JOIN campaign ON ptx_promo_sk = cmp_promo_sk
    )
    """,
    source=["'mail'", "'online'", "'pos'"],
    fact_metric=fact_metrics,
    campaign_metric=campaign_metrics,
    top_k=0.15,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)
