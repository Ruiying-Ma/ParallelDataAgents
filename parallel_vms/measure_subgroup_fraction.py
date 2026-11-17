#!/usr/bin/env python3
"""Subgroup (GT cohort) fraction of cross_sales, on full sf100 vs the 0.1/0.3/1% entity-samples.

Subgroup = ib2.ib_lower_bound < ib1.ib_lower_bound AND hd2.hd_dep_count > hd1.hd_dep_count.
Measured on the demographic-EXTENDED cross_sales (trend.sql's cross_sales grouping + the 4
predicate columns), so each row has a well-defined cohort membership. Reports fraction by
rows and by store_sales (cnt-weighted).
"""
import duckdb, time

CACHE = "/home/ruiying021120/db_cache/trend_diagnosis/sf100"
DBS = [
    ("full sf100",  f"{CACHE}/db.duckdb"),
    ("0.1% (r0.001)", f"{CACHE}/db.sample.duckdb__r0.001_min1000_max50000"),
    ("0.3% (r0.003)", f"{CACHE}/db.sample.duckdb__r0.003_min1000_max50000"),
    ("1% (r0.01 large)", f"{CACHE}/db.sample.large.duckdb__r0.01_min10000_max500000"),
]

Q = """
WITH cs_ui AS (
  SELECT cs_item_sk, sum(cs_ext_list_price) AS sale,
         sum(cr_refunded_cash+cr_reversed_charge+cr_store_credit) AS refund
  FROM catalog_sales, catalog_returns
  WHERE cs_item_sk = cr_item_sk AND cs_order_number = cr_order_number
  GROUP BY cs_item_sk
  HAVING sum(cs_ext_list_price) > 2*sum(cr_refunded_cash+cr_reversed_charge+cr_store_credit)),
xcs AS (
  SELECT hd1.hd_dep_count AS hd1_dep, hd2.hd_dep_count AS hd2_dep,
         ib1.ib_lower_bound AS ib1_lb, ib2.ib_lower_bound AS ib2_lb,
         count(*) AS cnt
  FROM store_sales, store_returns, cs_ui, date_dim d1, date_dim d2, date_dim d3,
       store, customer, customer_demographics cd1, customer_demographics cd2,
       promotion, household_demographics hd1, household_demographics hd2,
       customer_address ad1, customer_address ad2, income_band ib1, income_band ib2, item
  WHERE ss_store_sk = s_store_sk AND ss_sold_date_sk = d1.d_date_sk
    AND ss_customer_sk = c_customer_sk AND ss_cdemo_sk = cd1.cd_demo_sk
    AND ss_hdemo_sk = hd1.hd_demo_sk AND ss_addr_sk = ad1.ca_address_sk
    AND ss_item_sk = i_item_sk AND ss_item_sk = sr_item_sk
    AND ss_ticket_number = sr_ticket_number AND ss_item_sk = cs_ui.cs_item_sk
    AND c_current_cdemo_sk = cd2.cd_demo_sk AND c_current_hdemo_sk = hd2.hd_demo_sk
    AND c_current_addr_sk = ad2.ca_address_sk AND c_first_sales_date_sk = d2.d_date_sk
    AND c_first_shipto_date_sk = d3.d_date_sk AND ss_promo_sk = p_promo_sk
    AND hd1.hd_income_band_sk = ib1.ib_income_band_sk
    AND hd2.hd_income_band_sk = ib2.ib_income_band_sk
    AND cd1.cd_marital_status <> cd2.cd_marital_status
  GROUP BY i_product_name, i_item_sk, s_store_name, s_zip,
           ad1.ca_street_number, ad1.ca_street_name, ad1.ca_city, ad1.ca_zip,
           ad2.ca_street_number, ad2.ca_street_name, ad2.ca_city, ad2.ca_zip,
           d1.d_year, d2.d_year, d3.d_year,
           hd1.hd_dep_count, hd2.hd_dep_count, ib1.ib_lower_bound, ib2.ib_lower_bound)
SELECT count(*) AS total_rows,
       count(*) FILTER (WHERE ib2_lb < ib1_lb AND hd2_dep > hd1_dep) AS sub_rows,
       sum(cnt) AS total_ss,
       sum(cnt) FILTER (WHERE ib2_lb < ib1_lb AND hd2_dep > hd1_dep) AS sub_ss
FROM xcs
"""

print(f"{'dataset':20} {'xcs rows':>12} {'sub rows':>10} {'frac(rows)':>11} {'frac(sales)':>12}   (time)", flush=True)
for name, path in DBS:
    con = duckdb.connect(path, read_only=True)
    for p in ["SET memory_limit='24GB'","SET threads=8","SET temp_directory='/home/ruiying021120/ddb_bp'","SET preserve_insertion_order=false"]:
        con.execute(p)
    t0=time.time(); r=con.execute(Q).fetchone(); dt=time.time()-t0
    tot, sub, tot_ss, sub_ss = r
    fr = sub/tot if tot else 0
    fs = (sub_ss/tot_ss) if tot_ss else 0
    print(f"{name:20} {tot:>12,} {sub:>10,} {fr*100:>10.3f}% {fs*100:>11.3f}%   ({dt:.0f}s)", flush=True)
    con.close()
print("[done]", flush=True)
