import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='6GB', threads=6)
con.execute("""
SELECT count(*) AS n_pairs,
       abs(corr(x, y)) AS abs_pearson,
       count(*) >= 10000 AND abs(corr(x, y)) >= 0.9 AS pass
FROM (
    SELECT d.prf_purchase_estimate AS x,
           p.ptx_extended_warranty_months AS y
    FROM pos_transaction p
    JOIN client_profile d
      ON p.ptx_cdemo_sk = d.prf_demo_sk
) s
WHERE x IS NOT NULL AND y IS NOT NULL
""").df()
