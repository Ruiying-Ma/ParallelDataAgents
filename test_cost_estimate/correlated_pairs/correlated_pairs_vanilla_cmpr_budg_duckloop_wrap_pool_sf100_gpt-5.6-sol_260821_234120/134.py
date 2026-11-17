import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=8)
rets=["return_quantity","fee","return_ship_cost","refunded_cash","reversed_charge","credit"]
prof=["purchase_estimate","dep_count","dep_employed_count","dep_college_count"]
con.loop(
 "SELECT count(*) n_pairs, abs(corr({ret},{dim})) abs_pearson FROM joined WHERE source={source} AND {ret} IS NOT NULL AND {dim} IS NOT NULL",
 prefix="""WITH joined AS (
 SELECT 'mail' source,mrt_return_quantity return_quantity,mrt_fee fee,mrt_return_ship_cost return_ship_cost,mrt_refunded_cash refunded_cash,mrt_reversed_charge reversed_charge,mrt_store_credit credit,prf_purchase_estimate purchase_estimate,prf_dep_count dep_count,prf_dep_employed_count dep_employed_count,prf_dep_college_count dep_college_count FROM mail_return JOIN client_profile ON mrt_refunded_cdemo_sk=prf_demo_sk
 UNION ALL SELECT 'online',ort_return_quantity,ort_fee,ort_return_ship_cost,ort_refunded_cash,ort_reversed_charge,ort_account_credit,prf_purchase_estimate,prf_dep_count,prf_dep_employed_count,prf_dep_college_count FROM online_return JOIN client_profile ON ort_refunded_cdemo_sk=prf_demo_sk
 UNION ALL SELECT 'pos',prt_return_quantity,prt_fee,prt_return_ship_cost,prt_refunded_cash,prt_reversed_charge,prt_store_credit,prf_purchase_estimate,prf_dep_count,prf_dep_employed_count,prf_dep_college_count FROM pos_return JOIN client_profile ON prt_cdemo_sk=prf_demo_sk)""",
 source=["'mail'","'online'","'pos'"],ret=rets,dim=prof,top_k=0.06,
 order_by=[("abs_pearson","desc"),("n_pairs","desc")])

facts=["quantity","wholesale_cost","sales_price","coupon_amt"]
con.loop(
 "SELECT count(*) n_pairs, abs(corr({fact},{dim})) abs_pearson FROM joined WHERE source={source} AND {fact} IS NOT NULL AND {dim} IS NOT NULL",
 prefix="""WITH joined AS (
 SELECT 'mail' source,mor_quantity quantity,mor_wholesale_cost wholesale_cost,mor_sales_price sales_price,mor_coupon_amt coupon_amt,loc_gmt_offset gmt_offset FROM mail_order JOIN client_location ON mor_bill_addr_sk=loc_address_sk
 UNION ALL SELECT 'online',onl_quantity,onl_wholesale_cost,onl_sales_price,onl_coupon_amt,loc_gmt_offset FROM online_order JOIN client_location ON onl_bill_addr_sk=loc_address_sk
 UNION ALL SELECT 'pos',ptx_quantity,ptx_wholesale_cost,ptx_sales_price,ptx_coupon_amt,loc_gmt_offset FROM pos_transaction JOIN client_location ON ptx_addr_sk=loc_address_sk)""",
 source=["'mail'","'online'","'pos'"],fact=facts,dim=["gmt_offset"],top_k=0.18,
 order_by=[("abs_pearson","desc"),("n_pairs","desc")])

con.loop(
 "SELECT count(*) n_pairs, abs(corr({fact},{dim})) abs_pearson FROM joined WHERE {fact} IS NOT NULL AND {dim} IS NOT NULL",
 prefix="""WITH joined AS (SELECT onl_quantity quantity,onl_wholesale_cost wholesale_cost,onl_sales_price sales_price,onl_coupon_amt coupon_amt,wpr_gmt_offset gmt_offset,wpr_tax_percentage tax_percentage FROM online_order JOIN web_property ON onl_web_site_sk=wpr_site_sk)""",
 fact=facts,dim=["gmt_offset","tax_percentage"],top_k=0.26,
 order_by=[("abs_pearson","desc"),("n_pairs","desc")])
