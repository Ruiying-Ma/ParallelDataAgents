import duckloop as duckdb

# con = duckdb.connect('/home/ruiying/ParallelAgents/tasks_scripts/tpcds/sf1.0/tpcds_fd2.duckdb', read_only=True)
con = duckdb.connect('/home/ruiying/paragent_projects/fd2_sf1_dlp_opus_260510_1642/db.duckdb', read_only=True)
con.execute('''CREATE TEMP TABLE joined AS
    SELECT *
    FROM store_sales ss
    LEFT JOIN date_dim d              ON ss.ss_sold_date_sk = d.d_date_sk
    LEFT JOIN time_dim t              ON ss.ss_sold_time_sk = t.t_time_sk
    LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk    = cd.cd_demo_sk
    LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk   = hd.hd_demo_sk
    LEFT JOIN item i                  ON ss.ss_item_sk      = i.i_item_sk''')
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

# d_day_name, t_shift, cd_credit_rating, hd_buy_potential, i_size
quads =  [['d_day_name', 't_shift', 'cd_credit_rating', 'hd_buy_potential', 'i_size']]

df = con.search_attributes(source='joined', target='ss_visit_segment', cols=quads,
                            extra_metrics='MAX(ndv) AS max_ndv', suffix='ORDER BY max_ndv ASC LIMIT 30')
print(df.to_string())