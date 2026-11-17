#!/usr/bin/env python3
"""Run the vanilla #98/#99 profile (change = avg2002 - avg2001 per column/value,
NO support filter) on sf1(full), sf10(full), and sf100 @0.05/0.01/0.001 samples.
Compare to the #99 result (full sf100, WITH MIN SUPPORT 100000), where the GT
extremes were the clean top-4 at ~+0.7."""
import duckdb, os

CACHE = os.path.expanduser("~/db_cache/trend_diagnosis/sf100")
BUILD = os.path.expanduser("~/ddb_build")
DATASETS = [
    ("sf1  (full)",   f"{BUILD}/inj_sf1.duckdb"),
    ("sf10 (full)",   f"{BUILD}/inj_sf10.duckdb"),
    ("sf100 @0.05",   f"{CACHE}/db.sample.large.duckdb__r0.05_min10000_max500000"),
    ("sf100 @0.01",   f"{CACHE}/db.sample.duckdb__r0.01_min1000_max50000"),
    ("sf100 @0.001",  f"{CACHE}/db.sample.duckdb__r0.001_min1000_max50000"),
]

COLS = ['i_category','i_class','i_brand','i_manufact','i_size','i_color','i_units','i_container',
 's_state','s_county','s_city','s_market_id','s_division_id','s_company_id',
 'cd1_gender','cd1_marital_status','cd1_education_status','cd1_purchase_estimate','cd1_credit_rating','cd1_dep_count','cd1_dep_employed_count','cd1_dep_college_count',
 'cd2_gender','cd2_marital_status','cd2_education_status','cd2_purchase_estimate','cd2_credit_rating','cd2_dep_count','cd2_dep_employed_count','cd2_dep_college_count',
 'hd1_buy_potential','hd1_dep_count','hd1_vehicle_count','hd2_buy_potential','hd2_dep_count','hd2_vehicle_count',
 'ib1_lower_bound','ib2_lower_bound','ad1_state','ad1_county','ad1_location_type','ad2_state','ad2_county','ad2_location_type',
 'p_channel_dmail','p_channel_email','p_channel_catalog','p_channel_tv','p_channel_radio','p_channel_press','p_channel_event','p_channel_demo','p_purpose','p_discount_active',
 'c_preferred_cust_flag','c_birth_month','c_birth_year','c_birth_country','fsyear','s2year']
GT_ATTRS = {'ib1_lower_bound','ib2_lower_bound','hd1_dep_count','hd2_dep_count'}
# canonical #99 winners (full sf100, MIN SUPPORT 100000): value, and its #99 change
GT_CANON = [('ib1_lower_bound',170001,0.761),('ib2_lower_bound',30001,0.726),
            ('hd2_dep_count',9,0.718),('hd1_dep_count',0,0.680)]

BUILD_SQL = """
CREATE OR REPLACE TABLE detail AS
WITH cs_ui AS (
  SELECT cs_item_sk, sum(cs_ext_list_price) AS sale,
         sum(cr_refunded_cash+cr_reversed_charge+cr_store_credit) AS refund
  FROM src.catalog_sales, src.catalog_returns
  WHERE cs_item_sk = cr_item_sk AND cs_order_number = cr_order_number
  GROUP BY cs_item_sk
  HAVING sum(cs_ext_list_price) > 2*sum(cr_refunded_cash+cr_reversed_charge+cr_store_credit))
SELECT i_item_sk item_sk, s_store_name store_name, s_zip store_zip,
  d1.d_year syear, d2.d_year fsyear, d3.d_year s2year,
  i_category, i_class, i_brand, i_manufact, i_size, i_color, i_units, i_container,
  s_state, s_county, s_city, s_market_id, s_division_id, s_company_id,
  cd1.cd_gender cd1_gender, cd1.cd_marital_status cd1_marital_status, cd1.cd_education_status cd1_education_status,
  cd1.cd_purchase_estimate cd1_purchase_estimate, cd1.cd_credit_rating cd1_credit_rating, cd1.cd_dep_count cd1_dep_count,
  cd1.cd_dep_employed_count cd1_dep_employed_count, cd1.cd_dep_college_count cd1_dep_college_count,
  cd2.cd_gender cd2_gender, cd2.cd_marital_status cd2_marital_status, cd2.cd_education_status cd2_education_status,
  cd2.cd_purchase_estimate cd2_purchase_estimate, cd2.cd_credit_rating cd2_credit_rating, cd2.cd_dep_count cd2_dep_count,
  cd2.cd_dep_employed_count cd2_dep_employed_count, cd2.cd_dep_college_count cd2_dep_college_count,
  hd1.hd_buy_potential hd1_buy_potential, hd1.hd_dep_count hd1_dep_count, hd1.hd_vehicle_count hd1_vehicle_count,
  hd2.hd_buy_potential hd2_buy_potential, hd2.hd_dep_count hd2_dep_count, hd2.hd_vehicle_count hd2_vehicle_count,
  ib1.ib_lower_bound ib1_lower_bound, ib2.ib_lower_bound ib2_lower_bound,
  ad1.ca_state ad1_state, ad1.ca_county ad1_county, ad1.ca_location_type ad1_location_type,
  ad2.ca_state ad2_state, ad2.ca_county ad2_county, ad2.ca_location_type ad2_location_type,
  p_channel_dmail, p_channel_email, p_channel_catalog, p_channel_tv, p_channel_radio,
  p_channel_press, p_channel_event, p_channel_demo, p_purpose, p_discount_active,
  c_preferred_cust_flag, c_birth_month, c_birth_year, c_birth_country,
  count(*) cnt, sum(ss_wholesale_cost) s1
FROM src.store_sales, src.store_returns, cs_ui,
     src.date_dim d1, src.date_dim d2, src.date_dim d3,
     src.store, src.customer, src.customer_demographics cd1, src.customer_demographics cd2,
     src.promotion, src.household_demographics hd1, src.household_demographics hd2,
     src.customer_address ad1, src.customer_address ad2,
     src.income_band ib1, src.income_band ib2, src.item
WHERE ss_store_sk=s_store_sk AND ss_sold_date_sk=d1.d_date_sk AND ss_customer_sk=c_customer_sk
  AND ss_cdemo_sk=cd1.cd_demo_sk AND ss_hdemo_sk=hd1.hd_demo_sk AND ss_addr_sk=ad1.ca_address_sk
  AND ss_item_sk=i_item_sk AND ss_item_sk=sr_item_sk AND ss_ticket_number=sr_ticket_number
  AND ss_item_sk=cs_ui.cs_item_sk AND c_current_cdemo_sk=cd2.cd_demo_sk AND c_current_hdemo_sk=hd2.hd_demo_sk
  AND c_current_addr_sk=ad2.ca_address_sk AND c_first_sales_date_sk=d2.d_date_sk AND c_first_shipto_date_sk=d3.d_date_sk
  AND ss_promo_sk=p_promo_sk AND hd1.hd_income_band_sk=ib1.ib_income_band_sk AND hd2.hd_income_band_sk=ib2.ib_income_band_sk
  AND cd1.cd_marital_status <> cd2.cd_marital_status
GROUP BY ALL;
"""

print("#99 reference (full sf100, MIN SUPPORT 100000): GT extremes were the clean top-4:")
print("   +0.761 ib1_lower_bound=170001 | +0.726 ib2_lower_bound=30001 | +0.718 hd2_dep_count=9 | +0.680 hd1_dep_count=0")

for label, path in DATASETS:
    if not os.path.exists(path):
        print(f"\n##### {label}: MISSING {path}"); continue
    c = duckdb.connect(":memory:")
    c.execute("SET memory_limit='12GB'"); c.execute("SET threads=6")
    c.execute("SET temp_directory='/home/ruiying021120/ddb_tmp'")
    c.execute(f"ATTACH '{path}' AS src (READ_ONLY)"); c.execute(BUILD_SQL)
    ndet = c.execute("select count(*) from detail").fetchone()[0]
    res = []
    for col in COLS:
        q = (f"select {col} v, "
             f"sum(s1) filter(where syear=2001)/nullif(sum(cnt) filter(where syear=2001),0) a1, "
             f"sum(s1) filter(where syear=2002)/nullif(sum(cnt) filter(where syear=2002),0) a2, "
             f"sum(cnt) filter(where syear=2001) n1, sum(cnt) filter(where syear=2002) n2 "
             f"from detail where syear in (2001,2002) group by 1")
        for v, a1, a2, n1, n2 in c.execute(q).fetchall():
            if a1 is not None and a2 is not None:
                res.append((float(a2 - a1), col, str(v), int(n1), int(n2)))
    res.sort(reverse=True)
    print(f"\n=================== {label}   (detail rows={ndet:,}) ===================")
    print(f"  TOP 10 by change, NO support filter:")
    print(f"    {'change':>8}  {'column':20}{'value':16}{'n2001':>7}{'n2002':>7}")
    for chg, col, v, n1, n2 in res[:10]:
        tag = "  <-- GT attr" if col in GT_ATTRS else ""
        print(f"    {chg:>+8.2f}  {col:20}{v:16}{n1:>7}{n2:>7}{tag}")
    print(f"  GT attributes @ their #99 canonical value (the real signal):")
    for col, val, ref in GT_CANON:
        r = c.execute(f"select sum(s1) filter(where syear=2001)/nullif(sum(cnt) filter(where syear=2001),0), "
                      f"sum(s1) filter(where syear=2002)/nullif(sum(cnt) filter(where syear=2002),0), "
                      f"sum(cnt) filter(where syear=2001), sum(cnt) filter(where syear=2002) "
                      f"from detail where {col} = {val} and syear in (2001,2002)").fetchone()
        a1, a2, n1, n2 = r
        if a1 is None or a2 is None:
            print(f"    {col}={val:<8} (absent)   [#99 full sf100: {ref:+.3f}]")
        else:
            rank = next((i+1 for i,(ch,cc,vv,_,_) in enumerate(res) if cc==col and vv==str(val)), None)
            print(f"    {col}={val:<8} change={a2-a1:+7.3f}  n=({n1},{n2})  rank #{rank}/{len(res)}   [#99: {ref:+.3f}]")
    c.close()
print("\n[done]")
