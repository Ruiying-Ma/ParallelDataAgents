import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=8)
rets=["return_quantity","fee","return_ship_cost","refunded_cash","reversed_charge","credit"]
con.loop(
 "SELECT count(*) n_pairs, abs(corr({ret},{dim})) abs_pearson FROM joined WHERE source={source} AND {ret} IS NOT NULL AND {dim} IS NOT NULL",
 prefix="""WITH joined AS (
 SELECT 'mail' source,mrt_return_quantity return_quantity,mrt_fee fee,mrt_return_ship_cost return_ship_cost,mrt_refunded_cash refunded_cash,mrt_reversed_charge reversed_charge,mrt_store_credit credit,hh_dep_count dep_count,hh_vehicle_count vehicle_count FROM mail_return JOIN household_profile ON mrt_refunded_hdemo_sk=hh_demo_sk
 UNION ALL SELECT 'online',ort_return_quantity,ort_fee,ort_return_ship_cost,ort_refunded_cash,ort_reversed_charge,ort_account_credit,hh_dep_count,hh_vehicle_count FROM online_return JOIN household_profile ON ort_refunded_hdemo_sk=hh_demo_sk
 UNION ALL SELECT 'pos',prt_return_quantity,prt_fee,prt_return_ship_cost,prt_refunded_cash,prt_reversed_charge,prt_store_credit,hh_dep_count,hh_vehicle_count FROM pos_return JOIN household_profile ON prt_hdemo_sk=hh_demo_sk)""",
 source=["'mail'","'online'","'pos'"],ret=rets,dim=["dep_count","vehicle_count"],top_k=0.08,
 order_by=[("abs_pearson","desc"),("n_pairs","desc")])
con.loop(
 "SELECT count(*) n_pairs, abs(corr({ret},gmt_offset)) abs_pearson FROM joined WHERE source={source} AND {ret} IS NOT NULL AND gmt_offset IS NOT NULL",
 prefix="""WITH joined AS (
 SELECT 'mail' source,mrt_return_quantity return_quantity,mrt_fee fee,mrt_return_ship_cost return_ship_cost,mrt_refunded_cash refunded_cash,mrt_reversed_charge reversed_charge,mrt_store_credit credit,loc_gmt_offset gmt_offset FROM mail_return JOIN client_location ON mrt_refunded_addr_sk=loc_address_sk
 UNION ALL SELECT 'online',ort_return_quantity,ort_fee,ort_return_ship_cost,ort_refunded_cash,ort_reversed_charge,ort_account_credit,loc_gmt_offset FROM online_return JOIN client_location ON ort_refunded_addr_sk=loc_address_sk
 UNION ALL SELECT 'pos',prt_return_quantity,prt_fee,prt_return_ship_cost,prt_refunded_cash,prt_reversed_charge,prt_store_credit,loc_gmt_offset FROM pos_return JOIN client_location ON prt_addr_sk=loc_address_sk)""",
 source=["'mail'","'online'","'pos'"],ret=rets,top_k=0.12,
 order_by=[("abs_pearson","desc"),("n_pairs","desc")])
con.loop(
 "SELECT count(*) n_pairs, abs(corr({ret},{dim})) abs_pearson FROM joined WHERE {ret} IS NOT NULL AND {dim} IS NOT NULL",
 prefix="""WITH joined AS (SELECT mrt_return_quantity return_quantity,mrt_fee fee,mrt_return_ship_cost return_ship_cost,mrt_refunded_cash refunded_cash,mrt_reversed_charge reversed_charge,mrt_store_credit credit,dep_warehouse_sq_ft warehouse_sq_ft,dep_gmt_offset gmt_offset FROM mail_return JOIN depot ON mrt_warehouse_sk=dep_warehouse_sk)""",
 ret=rets,dim=["warehouse_sq_ft","gmt_offset"],top_k=0.18,
 order_by=[("abs_pearson","desc"),("n_pairs","desc")])
