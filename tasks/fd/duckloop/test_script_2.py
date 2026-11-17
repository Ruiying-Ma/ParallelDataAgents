import duckloop as duckdb
import pandas as pd
import itertools
pd.set_option('display.max_colwidth', None)
pd.set_option('display.width', None)
con = duckdb.connect('/home/ruiying/paragent_projects/fd1_sf1_dlp_opus_260510_0235/db.duckdb', read_only=True, threads=12, memory_limit="8GB")

SOURCE = """
SELECT 
    ss.ss_loyalty_level,
    cd.cd_gender, cd.cd_marital_status, cd.cd_education_status, 
    cd.cd_purchase_estimate, cd.cd_credit_rating, 
    cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
    hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
    ib.ib_lower_bound, ib.ib_upper_bound,
    i.i_brand_id, i.i_class_id, i.i_class, i.i_category_id, i.i_manufact_id, i.i_manufact,
    i.i_size, i.i_color, i.i_units, i.i_current_price, i.i_wholesale_cost, i.i_manager_id
FROM store_sales ss
JOIN customer_demographics cd ON ss.ss_cdemo_sk = cd.cd_demo_sk
JOIN household_demographics hd ON ss.ss_hdemo_sk = hd.hd_demo_sk
JOIN income_band ib ON hd.hd_income_band_sk = ib.ib_income_band_sk
JOIN item i ON ss.ss_item_sk = i.i_item_sk
"""

POOL = ["cd_gender","cd_marital_status","cd_education_status","cd_purchase_estimate","cd_credit_rating",
       "cd_dep_count","cd_dep_employed_count","cd_dep_college_count",
       "hd_buy_potential","hd_dep_count","hd_vehicle_count",
       "ib_lower_bound","ib_upper_bound",
       "i_brand_id","i_class_id","i_class","i_category_id","i_manufact_id","i_manufact",
       "i_size","i_color","i_units","i_current_price","i_wholesale_cost","i_manager_id"]

print(f"Pool size: {len(POOL)}")
quints = [list(c) for c in itertools.combinations(POOL, 5)]
print(f"Testing {len(quints)} 5-tuples")

df_all = []
chunk = 200
for i in range(0, len(quints), chunk):
    if i % 5000 == 0:
        print(f"  Progress: {i}/{len(quints)}")
    df = con.search_attributes(source=SOURCE, target="ss_loyalty_level", cols=quints[i:i+chunk],
                              extra_metrics="MAX(ndv) AS max_ndv",
                              suffix="WHERE violates_fd = FALSE")
    if len(df) > 0:
        df_all.append(df)

if df_all:
    result = pd.concat(df_all, ignore_index=True)
    print(f"\nFound {len(result)} valid 5-tuples:")
    print(result.to_string())
else:
    print("\nNo valid 5-tuples")