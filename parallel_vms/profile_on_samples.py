#!/usr/bin/env python3
"""Reproduce the vanilla run's #98/#99 single-dimension profile on the SMALL samples.

For each sample: build the agent's `detail` table (extended cross_sales = trend.sql
join minus the self-join, exposing all demographic columns, with cnt and
s1=sum(ss_wholesale_cost)), then compute per (column,value):
    a1 = avg wholesale 2001, a2 = avg wholesale 2002, change = a2 - a1
NO MIN SUPPORT filter (we are already on samples) — only require both years present.
Show the global top-by-change and the 4 GT attributes' top values.
"""
import duckdb, sys, os

CACHE = os.path.expanduser("~/db_cache/trend_diagnosis/sf100")
SAMPLES = [
    ("0.001 small", "db.sample.duckdb__r0.001_min1000_max50000"),
    ("0.003 small", "db.sample.duckdb__r0.003_min1000_max50000"),
    ("0.01  small", "db.sample.duckdb__r0.01_min1000_max50000"),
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

BUILD = """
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

for label, fname in SAMPLES:
    path = os.path.join(CACHE, fname)
    if not os.path.exists(path):
        print(f"\n##### {label}: MISSING {path}"); continue
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='10GB'"); con.execute("SET threads=6")
    con.execute("SET temp_directory='/home/ruiying021120/ddb_tmp'")
    con.execute(f"ATTACH '{path}' AS src (READ_ONLY)")
    con.execute(BUILD)
    ndet, tot = con.execute("select count(*), sum(cnt) from detail").fetchone()
    print(f"\n############## {label}  (detail rows={ndet:,}, sum(cnt)={int(tot):,}) ##############")
    res = []
    for c in COLS:
        q = (f"select {c} v, "
             f"sum(s1) filter(where syear=2001)/nullif(sum(cnt) filter(where syear=2001),0) a1, "
             f"sum(s1) filter(where syear=2002)/nullif(sum(cnt) filter(where syear=2002),0) a2, "
             f"sum(cnt) filter(where syear=2001) n1, sum(cnt) filter(where syear=2002) n2 "
             f"from detail where syear in (2001,2002) group by 1")
        for v, a1, a2, n1, n2 in con.execute(q).fetchall():
            if a1 is not None and a2 is not None:   # both years present; NO support floor
                res.append((float(a2 - a1), c, str(v), int(n1), int(n2)))
    res.sort(reverse=True)
    print(f"  full-data #99 reference (top-4 were the GT extremes, all ~+0.7):")
    print(f"     +0.761 ib1_lower_bound=170001 | +0.726 ib2_lower_bound=30001 | +0.718 hd2_dep_count=9 | +0.680 hd1_dep_count=0")
    print(f"\n  --- TOP 20 by change (no support filter) ---")
    print(f"    {'change':>8}  {'column':22}{'value':14}{'n2001':>8}{'n2002':>8}")
    for chg, c, v, n1, n2 in res[:20]:
        tag = "  <-- GT attr" if c in GT_ATTRS else ""
        print(f"    {chg:>+8.3f}  {c:22}{v:14}{n1:>8}{n2:>8}{tag}")
    print(f"\n  --- the 4 GT attributes: their single best value + rank ---")
    for attr in ['ib1_lower_bound','ib2_lower_bound','hd2_dep_count','hd1_dep_count']:
        sub = [(i, r) for i, r in enumerate(res) if r[1] == attr]
        if sub:
            rank, (chg, c, v, n1, n2) = sub[0]
            print(f"    {attr:18} best value={v:10} change={chg:+.3f}  n=({n1},{n2})  global_rank=#{rank+1}/{len(res)}")
    con.close()
print("\n[done]")
