import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=8)
con.loop(
 "SELECT count(*) n_pairs, abs(corr(ptx_extended_warranty_months, {metric})) abs_pearson FROM joined WHERE ptx_extended_warranty_months IS NOT NULL AND {metric} IS NOT NULL",
 prefix="""WITH joined AS (SELECT ptx_extended_warranty_months, prd_current_price current_price, cmp_cost campaign_cost, cmp_response_target response_target FROM pos_transaction LEFT JOIN product ON ptx_item_sk=prd_item_sk LEFT JOIN campaign ON ptx_promo_sk=cmp_promo_sk)""",
 metric=["current_price","campaign_cost","response_target"], top_k=0.34,
 order_by=[("abs_pearson","desc"),("n_pairs","desc")])
