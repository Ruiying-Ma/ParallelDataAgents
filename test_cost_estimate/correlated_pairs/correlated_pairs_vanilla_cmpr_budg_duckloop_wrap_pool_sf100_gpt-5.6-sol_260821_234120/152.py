import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=8)
metrics=["quantity","wholesale_cost","sales_price","coupon_amt"]
con.loop(
 "SELECT count(*) n_pairs, abs(corr(quantity_on_hand,{metric})) abs_pearson FROM linked WHERE source={source} AND quantity_on_hand IS NOT NULL AND {metric} IS NOT NULL",
 prefix="""WITH linked AS (
 SELECT 'mail' source,stk_quantity_on_hand quantity_on_hand,mor_quantity quantity,mor_wholesale_cost wholesale_cost,mor_sales_price sales_price,mor_coupon_amt coupon_amt FROM stock_level JOIN mail_order ON stk_item_sk=mor_item_sk AND stk_warehouse_sk=mor_warehouse_sk
 UNION ALL SELECT 'online',stk_quantity_on_hand,onl_quantity,onl_wholesale_cost,onl_sales_price,onl_coupon_amt FROM stock_level JOIN online_order ON stk_item_sk=onl_item_sk AND stk_warehouse_sk=onl_warehouse_sk)""",
 source=["'mail'","'online'"],metric=metrics,top_k=0.26,
 order_by=[("abs_pearson","desc"),("n_pairs","desc")])
rets=["return_quantity","fee","return_ship_cost","refunded_cash","reversed_charge","credit"]
con.loop(
 "SELECT count(*) n_pairs, abs(corr(quantity_on_hand,{ret})) abs_pearson FROM linked WHERE source={source} AND quantity_on_hand IS NOT NULL AND {ret} IS NOT NULL",
 prefix="""WITH linked AS (
 SELECT 'mail' source,stk_quantity_on_hand quantity_on_hand,mrt_return_quantity return_quantity,mrt_fee fee,mrt_return_ship_cost return_ship_cost,mrt_refunded_cash refunded_cash,mrt_reversed_charge reversed_charge,mrt_store_credit credit FROM stock_level JOIN mail_return ON stk_item_sk=mrt_item_sk AND stk_warehouse_sk=mrt_warehouse_sk
 UNION ALL SELECT 'online',stk_quantity_on_hand,ort_return_quantity,ort_fee,ort_return_ship_cost,ort_refunded_cash,ort_reversed_charge,ort_account_credit FROM stock_level JOIN online_return ON stk_item_sk=ort_item_sk
 UNION ALL SELECT 'pos',stk_quantity_on_hand,prt_return_quantity,prt_fee,prt_return_ship_cost,prt_refunded_cash,prt_reversed_charge,prt_store_credit FROM stock_level JOIN pos_return ON stk_item_sk=prt_item_sk)""",
 source=["'mail'","'online'","'pos'"],ret=rets,top_k=0.12,
 order_by=[("abs_pearson","desc"),("n_pairs","desc")])
con.loop(
 "SELECT count(*) n_pairs, abs(corr(ptx_extended_warranty_months,{ret})) abs_pearson FROM linked WHERE ptx_extended_warranty_months IS NOT NULL AND {ret} IS NOT NULL",
 prefix="""WITH linked AS (SELECT ptx_extended_warranty_months,prt_return_quantity return_quantity,prt_fee fee,prt_return_ship_cost return_ship_cost,prt_refunded_cash refunded_cash,prt_reversed_charge reversed_charge,prt_store_credit credit FROM pos_transaction JOIN pos_return ON ptx_item_sk=prt_item_sk)""",
 ret=rets,top_k=0.18,order_by=[("abs_pearson","desc"),("n_pairs","desc")])
