import duckdb

con = duckdb.connect(
    "db.duckdb",
    read_only=True,
    memory_limit="8GB",
    threads=8,
)

fact_metrics = ["quantity", "wholesale_cost", "sales_price", "coupon_amt"]
profile_metrics = [
    "purchase_estimate",
    "dep_count",
    "dep_employed_count",
    "dep_college_count",
]

con.loop(
    """
    SELECT count(*) AS n_pairs,
           abs(corr({fact_metric}, {profile_metric})) AS abs_pearson
    FROM profiled_sales
    WHERE source = {source}
      AND {fact_metric} IS NOT NULL
      AND {profile_metric} IS NOT NULL
    """,
    prefix="""
    WITH profiled_sales AS (
        SELECT 'mail' AS source, mor_quantity AS quantity,
               mor_wholesale_cost AS wholesale_cost,
               mor_sales_price AS sales_price, mor_coupon_amt AS coupon_amt,
               prf_purchase_estimate AS purchase_estimate,
               prf_dep_count AS dep_count,
               prf_dep_employed_count AS dep_employed_count,
               prf_dep_college_count AS dep_college_count
        FROM mail_order JOIN client_profile ON mor_bill_cdemo_sk = prf_demo_sk
        UNION ALL
        SELECT 'online', onl_quantity, onl_wholesale_cost, onl_sales_price,
               onl_coupon_amt, prf_purchase_estimate, prf_dep_count,
               prf_dep_employed_count, prf_dep_college_count
        FROM online_order JOIN client_profile ON onl_bill_cdemo_sk = prf_demo_sk
        UNION ALL
        SELECT 'pos', ptx_quantity, ptx_wholesale_cost, ptx_sales_price,
               ptx_coupon_amt, prf_purchase_estimate, prf_dep_count,
               prf_dep_employed_count, prf_dep_college_count
        FROM pos_transaction JOIN client_profile ON ptx_cdemo_sk = prf_demo_sk
    )
    """,
    source=["'mail'", "'online'", "'pos'"],
    fact_metric=fact_metrics,
    profile_metric=profile_metrics,
    top_k=0.08,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)

household_metrics = ["dep_count", "vehicle_count"]
con.loop(
    """
    SELECT count(*) AS n_pairs,
           abs(corr({fact_metric}, {household_metric})) AS abs_pearson
    FROM household_sales
    WHERE source = {source}
      AND {fact_metric} IS NOT NULL
      AND {household_metric} IS NOT NULL
    """,
    prefix="""
    WITH household_sales AS (
        SELECT 'mail' AS source, mor_quantity AS quantity,
               mor_wholesale_cost AS wholesale_cost,
               mor_sales_price AS sales_price, mor_coupon_amt AS coupon_amt,
               hh_dep_count AS dep_count, hh_vehicle_count AS vehicle_count
        FROM mail_order JOIN household_profile ON mor_bill_hdemo_sk = hh_demo_sk
        UNION ALL
        SELECT 'online', onl_quantity, onl_wholesale_cost, onl_sales_price,
               onl_coupon_amt, hh_dep_count, hh_vehicle_count
        FROM online_order JOIN household_profile ON onl_bill_hdemo_sk = hh_demo_sk
        UNION ALL
        SELECT 'pos', ptx_quantity, ptx_wholesale_cost, ptx_sales_price,
               ptx_coupon_amt, hh_dep_count, hh_vehicle_count
        FROM pos_transaction JOIN household_profile ON ptx_hdemo_sk = hh_demo_sk
    )
    """,
    source=["'mail'", "'online'", "'pos'"],
    fact_metric=fact_metrics,
    household_metric=household_metrics,
    top_k=0.12,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)
