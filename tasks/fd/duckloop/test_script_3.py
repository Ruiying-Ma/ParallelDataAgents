import duckloop as duckdb

con = duckdb.connect('/home/ruiying/paragent_projects/fd1_sf1_van_opus_260510_1403/db.duckdb', read_only=True)
con.execute('''CREATE TEMP TABLE joined AS
    SELECT s.ss_loyalty_level,
            c.cd_gender, c.cd_marital_status, c.cd_education_status,
c.cd_purchase_estimate,
            c.cd_credit_rating, c.cd_dep_count, c.cd_dep_employed_count,
c.cd_dep_college_count,
            h.hd_buy_potential, h.hd_dep_count, h.hd_vehicle_count,
            ib.ib_lower_bound, ib.ib_upper_bound,
            p.p_cost, p.p_response_target, p.p_channel_dmail, p.p_channel_email,
            p.p_channel_catalog, p.p_channel_tv, p.p_channel_radio, p.p_channel_press,
            p.p_channel_event, p.p_channel_demo, p.p_purpose, p.p_discount_active,
            t.t_hour, t.t_am_pm, t.t_shift, t.t_meal_time,
            d.d_year, d.d_dow, d.d_moy, d.d_qoy, d.d_holiday, d.d_weekend,
d.d_day_name,
            cu.c_preferred_cust_flag, cu.c_birth_year
    FROM store_sales s
    LEFT JOIN customer_demographics c ON s.ss_cdemo_sk = c.cd_demo_sk
    LEFT JOIN household_demographics h ON s.ss_hdemo_sk = h.hd_demo_sk
    LEFT JOIN income_band ib ON h.hd_income_band_sk = ib.ib_income_band_sk
    LEFT JOIN promotion p ON s.ss_promo_sk = p.p_promo_sk
    LEFT JOIN time_dim t ON s.ss_sold_time_sk = t.t_time_sk
    LEFT JOIN date_dim d ON s.ss_sold_date_sk = d.d_date_sk
    LEFT JOIN customer cu ON s.ss_customer_sk = cu.c_customer_sk''')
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

quads = [['cd_education_status', 'ib_upper_bound', 'd_year', 'p_channel_dmail']]

df = con.search_attributes(source='joined', target='ss_loyalty_level', cols=quads,
                            extra_metrics='MAX(ndv) AS max_ndv', suffix='ORDER BY max_ndv ASC LIMIT 30')
print(df.to_string())