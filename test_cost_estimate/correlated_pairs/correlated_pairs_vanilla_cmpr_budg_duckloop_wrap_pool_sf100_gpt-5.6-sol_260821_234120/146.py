import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=8)
sales=["sale_quantity","wholesale_cost","sales_price","coupon_amt"]
rets=["return_quantity","fee","return_ship_cost","refunded_cash","reversed_charge","credit"]
con.loop(
 "SELECT count(*) n_pairs, abs(corr({sale},{ret})) abs_pearson FROM linked WHERE source={source} AND {sale} IS NOT NULL AND {ret} IS NOT NULL",
 prefix="""WITH linked AS (
 SELECT 'mail' source,mor_quantity sale_quantity,mor_wholesale_cost wholesale_cost,mor_sales_price sales_price,mor_coupon_amt coupon_amt,mrt_return_quantity return_quantity,mrt_fee fee,mrt_return_ship_cost return_ship_cost,mrt_refunded_cash refunded_cash,mrt_reversed_charge reversed_charge,mrt_store_credit credit FROM mail_order JOIN mail_return ON mor_item_sk=mrt_item_sk
 UNION ALL SELECT 'online',onl_quantity,onl_wholesale_cost,onl_sales_price,onl_coupon_amt,ort_return_quantity,ort_fee,ort_return_ship_cost,ort_refunded_cash,ort_reversed_charge,ort_account_credit FROM online_order JOIN online_return ON onl_item_sk=ort_item_sk
 UNION ALL SELECT 'pos',ptx_quantity,ptx_wholesale_cost,ptx_sales_price,ptx_coupon_amt,prt_return_quantity,prt_fee,prt_return_ship_cost,prt_refunded_cash,prt_reversed_charge,prt_store_credit FROM pos_transaction JOIN pos_return ON ptx_item_sk=prt_item_sk)""",
 source=["'mail'","'online'","'pos'"],sale=sales,ret=rets,top_k=0.1,
 order_by=[("abs_pearson","desc"),("n_pairs","desc")])
