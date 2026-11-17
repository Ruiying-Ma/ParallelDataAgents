import duckdb

con = duckdb.connect(
    "db.duckdb",
    read_only=True,
    memory_limit="8GB",
    threads=8,
)

con.execute(
    """
    SELECT count(*) AS n_pairs,
           abs(corr(x, y)) AS abs_pearson,
           count(*) >= 10000 AND abs(corr(x, y)) >= 0.9 AS pass
    FROM (
        SELECT ptx_extended_warranty_months AS x,
               prf_purchase_estimate AS y
        FROM pos_transaction
        JOIN client_profile
          ON ptx_cdemo_sk = prf_demo_sk
    ) s
    WHERE x IS NOT NULL AND y IS NOT NULL
    """
)
