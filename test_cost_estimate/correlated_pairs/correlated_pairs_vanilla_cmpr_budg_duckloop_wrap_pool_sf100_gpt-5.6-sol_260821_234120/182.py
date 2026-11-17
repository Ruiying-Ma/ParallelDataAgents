import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=8)
con.loop(
 "SELECT count(*) n_pairs, abs(corr(warranty_months,{dim})) abs_pearson FROM joined WHERE warranty_months IS NOT NULL AND {dim} IS NOT NULL",
 prefix="""WITH joined AS (SELECT ptx_extended_warranty_months warranty_months,out_number_employees employees,out_floor_space floor_space,out_gmt_offset gmt_offset,out_tax_percentage tax_percentage,prf_purchase_estimate purchase_estimate,prf_dep_count profile_dep_count,prf_dep_employed_count dep_employed_count,prf_dep_college_count dep_college_count,hh_dep_count household_dep_count,hh_vehicle_count vehicle_count,loc_gmt_offset customer_gmt FROM pos_transaction LEFT JOIN outlet ON ptx_store_sk=out_store_sk LEFT JOIN client_profile ON ptx_cdemo_sk=prf_demo_sk LEFT JOIN household_profile ON ptx_hdemo_sk=hh_demo_sk LEFT JOIN client_location ON ptx_addr_sk=loc_address_sk)""",
 dim=["employees","floor_space","gmt_offset","tax_percentage","purchase_estimate","profile_dep_count","dep_employed_count","dep_college_count","household_dep_count","vehicle_count","customer_gmt"],top_k=0.19,
 order_by=[("abs_pearson","desc"),("n_pairs","desc")])
