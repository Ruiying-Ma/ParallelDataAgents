import duckloop as duckdb

con = duckdb.connect('/home/ruiying/ParallelAgents/tasks_scripts/tpcds/sf1.0/tpcds_fd2_old.duckdb', read_only=True)
con.execute('''CREATE TEMP TABLE joined AS
    SELECT *
    FROM catalog_sales cs
    LEFT JOIN call_center cc  ON cs.cs_call_center_sk  = cc.cc_call_center_sk
    LEFT JOIN catalog_page cp ON cs.cs_catalog_page_sk = cp.cp_catalog_page_sk
    LEFT JOIN warehouse w     ON cs.cs_warehouse_sk    = w.w_warehouse_sk
    LEFT JOIN customer c      ON cs.cs_bill_customer_sk = c.c_customer_sk''')
# # Quad sweep: cd_education_status, ib_lower_bound, d_year + 1
# others = ['cd_gender', 'cd_marital_status', 'cd_purchase_estimate',
#         'cd_credit_rating', 'cd_dep_count', 'cd_dep_employed_count',
# 'cd_dep_college_count',
#         'hd_buy_potential', 'hd_dep_count', 'hd_vehicle_count',
#         'p_channel_dmail', 'p_channel_email', 'p_channel_catalog', 'p_channel_tv',
#         'p_channel_radio', 'p_channel_press', 'p_channel_event', 'p_channel_demo',
#         'p_discount_active',
#         't_hour', 't_am_pm', 't_shift', 't_meal_time',
#         'd_dow', 'd_moy', 'd_qoy', 'd_holiday', 'd_weekend',
#         'c_preferred_cust_flag', 'c_birth_year']
# quads = [['cd_education_status', 'ib_lower_bound', 'd_year', o] for o in others]
# quads += [['cd_education_status', 'ib_lower_bound', 'p_channel_dmail', o] for o in
# others if o != 'd_year']

# net profit, cc division, catalog number, warehouse sqft, salutation
quads = [['cs_net_profit', 'cc_division', 'cp_catalog_number', 'w_warehouse_sq_ft', 'c_salutation']]

df = con.search_attributes(source='joined', target='cs_fulfillment_tier', cols=quads,
                            extra_metrics='MAX(ndv) AS max_ndv', suffix='ORDER BY max_ndv ASC LIMIT 30')
print(df.to_string())