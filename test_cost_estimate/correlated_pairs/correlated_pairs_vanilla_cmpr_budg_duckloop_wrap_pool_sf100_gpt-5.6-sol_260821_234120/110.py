import duckdb
con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=8)
returns = ["return_quantity", "fee", "return_ship_cost", "refunded_cash", "reversed_charge", "credit"]

con.loop(
 "SELECT count(*) n_pairs, abs(corr({ret}, {dim})) abs_pearson FROM joined WHERE {ret} IS NOT NULL AND {dim} IS NOT NULL",
 prefix="""WITH joined AS (SELECT mrt_return_quantity return_quantity,mrt_fee fee,mrt_return_ship_cost return_ship_cost,mrt_refunded_cash refunded_cash,mrt_reversed_charge reversed_charge,mrt_store_credit credit,sup_employees employees,sup_sq_ft sq_ft,sup_gmt_offset gmt_offset,sup_tax_percentage tax_percentage FROM mail_return JOIN support_center ON mrt_call_center_sk=sup_call_center_sk)""",
 ret=returns, dim=["employees","sq_ft","gmt_offset","tax_percentage"], top_k=0.1,
 order_by=[("abs_pearson","desc"),("n_pairs","desc")])

con.loop(
 "SELECT count(*) n_pairs, abs(corr({ret}, {dim})) abs_pearson FROM joined WHERE {ret} IS NOT NULL AND {dim} IS NOT NULL",
 prefix="""WITH joined AS (SELECT ort_return_quantity return_quantity,ort_fee fee,ort_return_ship_cost return_ship_cost,ort_refunded_cash refunded_cash,ort_reversed_charge reversed_charge,ort_account_credit credit,spg_char_count char_count,spg_image_count image_count,spg_max_ad_count max_ad_count FROM online_return JOIN site_page ON ort_web_page_sk=spg_web_page_sk)""",
 ret=returns, dim=["char_count","image_count","max_ad_count"], top_k=0.12,
 order_by=[("abs_pearson","desc"),("n_pairs","desc")])

con.loop(
 "SELECT count(*) n_pairs, abs(corr({ret}, {dim})) abs_pearson FROM joined WHERE {ret} IS NOT NULL AND {dim} IS NOT NULL",
 prefix="""WITH joined AS (SELECT prt_return_quantity return_quantity,prt_fee fee,prt_return_ship_cost return_ship_cost,prt_refunded_cash refunded_cash,prt_reversed_charge reversed_charge,prt_store_credit credit,out_number_employees employees,out_floor_space floor_space,out_gmt_offset gmt_offset,out_tax_percentage tax_percentage FROM pos_return JOIN outlet ON prt_store_sk=out_store_sk)""",
 ret=returns, dim=["employees","floor_space","gmt_offset","tax_percentage"], top_k=0.1,
 order_by=[("abs_pearson","desc"),("n_pairs","desc")])
