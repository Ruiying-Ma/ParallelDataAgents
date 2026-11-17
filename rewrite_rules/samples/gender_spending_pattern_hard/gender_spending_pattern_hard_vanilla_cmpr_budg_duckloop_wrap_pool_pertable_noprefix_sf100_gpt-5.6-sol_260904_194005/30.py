import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)

con.loop(
    """
    WITH all_sales AS (
        SELECT ss_{col}::DOUBLE AS value FROM store_sales WHERE ss_{col} IS NOT NULL
        UNION ALL
        SELECT cs_{col}::DOUBLE FROM catalog_sales WHERE cs_{col} IS NOT NULL
        UNION ALL
        SELECT ws_{col}::DOUBLE FROM web_sales WHERE ws_{col} IS NOT NULL
    )
    SELECT MIN(value) AS min_value,
           approx_quantile(value, 0.25) AS q25,
           approx_quantile(value, 0.5) AS median,
           approx_quantile(value, 0.75) AS q75,
           MAX(value) AS max_value
    FROM all_sales
    """,
    col=[
        "quantity",
        "wholesale_cost",
        "list_price",
        "sales_price",
        "ext_discount_amt",
        "ext_sales_price",
        "ext_tax",
        "coupon_amt",
    ],
)
