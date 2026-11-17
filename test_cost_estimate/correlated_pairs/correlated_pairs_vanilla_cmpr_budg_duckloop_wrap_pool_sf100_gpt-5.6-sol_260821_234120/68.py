import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=8)
facts = ["quantity", "wholesale_cost", "sales_price", "coupon_amt"]

outlet_metrics = ["employees", "floor_space", "gmt_offset", "tax_percentage"]
con.loop(
    "SELECT count(*) n_pairs, abs(corr({fact}, {dim})) abs_pearson FROM joined WHERE {fact} IS NOT NULL AND {dim} IS NOT NULL",
    prefix="""WITH joined AS (SELECT ptx_quantity quantity, ptx_wholesale_cost wholesale_cost, ptx_sales_price sales_price, ptx_coupon_amt coupon_amt, out_number_employees employees, out_floor_space floor_space, out_gmt_offset gmt_offset, out_tax_percentage tax_percentage FROM pos_transaction JOIN outlet ON ptx_store_sk=out_store_sk)""",
    fact=facts, dim=outlet_metrics, top_k=0.15,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)

support_metrics = ["employees", "sq_ft", "gmt_offset", "tax_percentage"]
con.loop(
    "SELECT count(*) n_pairs, abs(corr({fact}, {dim})) abs_pearson FROM joined WHERE {fact} IS NOT NULL AND {dim} IS NOT NULL",
    prefix="""WITH joined AS (SELECT mor_quantity quantity, mor_wholesale_cost wholesale_cost, mor_sales_price sales_price, mor_coupon_amt coupon_amt, sup_employees employees, sup_sq_ft sq_ft, sup_gmt_offset gmt_offset, sup_tax_percentage tax_percentage FROM mail_order JOIN support_center ON mor_call_center_sk=sup_call_center_sk)""",
    fact=facts, dim=support_metrics, top_k=0.15,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)

site_metrics = ["char_count", "image_count", "max_ad_count"]
con.loop(
    "SELECT count(*) n_pairs, abs(corr({fact}, {dim})) abs_pearson FROM joined WHERE {fact} IS NOT NULL AND {dim} IS NOT NULL",
    prefix="""WITH joined AS (SELECT onl_quantity quantity, onl_wholesale_cost wholesale_cost, onl_sales_price sales_price, onl_coupon_amt coupon_amt, spg_char_count char_count, spg_image_count image_count, spg_max_ad_count max_ad_count FROM online_order JOIN site_page ON onl_web_page_sk=spg_web_page_sk)""",
    fact=facts, dim=site_metrics, top_k=0.17,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)

depot_metrics = ["warehouse_sq_ft", "gmt_offset"]
con.loop(
    "SELECT count(*) n_pairs, abs(corr({fact}, {dim})) abs_pearson FROM joined WHERE source={source} AND {fact} IS NOT NULL AND {dim} IS NOT NULL",
    prefix="""WITH joined AS (SELECT 'mail' source, mor_quantity quantity, mor_wholesale_cost wholesale_cost, mor_sales_price sales_price, mor_coupon_amt coupon_amt, dep_warehouse_sq_ft warehouse_sq_ft, dep_gmt_offset gmt_offset FROM mail_order JOIN depot ON mor_warehouse_sk=dep_warehouse_sk UNION ALL SELECT 'online', onl_quantity, onl_wholesale_cost, onl_sales_price, onl_coupon_amt, dep_warehouse_sq_ft, dep_gmt_offset FROM online_order JOIN depot ON onl_warehouse_sk=dep_warehouse_sk)""",
    source=["'mail'", "'online'"], fact=facts, dim=depot_metrics, top_k=0.15,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)
