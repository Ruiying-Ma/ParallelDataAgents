import duckdb
con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=8)
con.loop(
    "SELECT '{candidate}' candidate, count(*) n_pairs, abs(corr(quantity_on_hand, current_price)) abs_pearson FROM linked WHERE quantity_on_hand IS NOT NULL AND current_price IS NOT NULL",
    prefix="""WITH linked AS (SELECT stk_quantity_on_hand quantity_on_hand, prd_current_price current_price FROM stock_level JOIN product ON stk_item_sk=prd_item_sk)""",
    candidate=["inventory_price"],
    top_k=0.5,
    order_by=[("abs_pearson","desc"),("n_pairs","desc")],
)
