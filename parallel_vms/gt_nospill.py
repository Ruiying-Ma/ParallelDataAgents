#!/usr/bin/env python3
"""Measure a predicate's EP+concentration on the full sf100 DB WITHOUT disk spill.
Rewrite vs the fused trend query: materialize cross_sales ONCE to an on-disk table
(in a separate writable working db; the full DB is ATTACHed read-only) carrying F/S/C
conditional aggregates, then run the three light self-joins on that table. This keeps
the 18-table join+aggregate and the self-join as SEPARATE phases, so neither peak
holds cross_sales AND a self-join build at the same time.

Env: PRED (predicate), TREND_DIR (has metric.sql). Arg: full db path."""
import os, sys, duckdb
FULL = sys.argv[1]
PRED = os.environ["PRED"]
METRIC = open(os.path.join(os.environ["TREND_DIR"], "metric.sql")).read()
WORK = "/tmp/cs_work.duckdb"
SPILL = "/tmp/duck_spill"
for p in (WORK, WORK + ".wal"):
    try: os.remove(p)
    except OSError: pass

con = duckdb.connect(WORK)
con.execute(f"SET temp_directory='{SPILL}'")
con.execute("SET memory_limit='26GB'")
con.execute("SET preserve_insertion_order=false")
con.execute(f"ATTACH '{FULL}' AS src (READ_ONLY)")

CS_MAT = f"""
CREATE TABLE cs_mat AS
WITH cs_ui AS (
  SELECT cs_item_sk
  FROM src.main.catalog_sales, src.main.catalog_returns
  WHERE cs_item_sk = cr_item_sk AND cs_order_number = cr_order_number
  GROUP BY cs_item_sk
  HAVING SUM(cs_ext_list_price) > 2*SUM(cr_refunded_cash+cr_reversed_charge+cr_store_credit))
SELECT i_product_name AS product_name, i_item_sk AS item_sk, s_store_name AS store_name, s_zip AS store_zip,
       d1.d_year AS syear,
       count(*) AS cnt, sum(ss_wholesale_cost) AS s1,
       count(*) FILTER (WHERE {PRED}) AS cnt_s, sum(ss_wholesale_cost) FILTER (WHERE {PRED}) AS s1_s,
       count(*) FILTER (WHERE NOT ({PRED})) AS cnt_c, sum(ss_wholesale_cost) FILTER (WHERE NOT ({PRED})) AS s1_c
FROM src.main.store_sales, src.main.store_returns, cs_ui,
     src.main.date_dim d1, src.main.date_dim d2, src.main.date_dim d3, src.main.store, src.main.customer,
     src.main.customer_demographics cd1, src.main.customer_demographics cd2, src.main.promotion,
     src.main.household_demographics hd1, src.main.household_demographics hd2,
     src.main.customer_address ad1, src.main.customer_address ad2,
     src.main.income_band ib1, src.main.income_band ib2, src.main.item
WHERE ss_store_sk = s_store_sk AND ss_sold_date_sk = d1.d_date_sk AND ss_customer_sk = c_customer_sk
  AND ss_cdemo_sk = cd1.cd_demo_sk AND ss_hdemo_sk = hd1.hd_demo_sk AND ss_addr_sk = ad1.ca_address_sk
  AND ss_item_sk = i_item_sk AND ss_item_sk = sr_item_sk AND ss_ticket_number = sr_ticket_number
  AND ss_item_sk = cs_ui.cs_item_sk AND c_current_cdemo_sk = cd2.cd_demo_sk AND c_current_hdemo_sk = hd2.hd_demo_sk
  AND c_current_addr_sk = ad2.ca_address_sk AND c_first_sales_date_sk = d2.d_date_sk AND c_first_shipto_date_sk = d3.d_date_sk
  AND ss_promo_sk = p_promo_sk AND hd1.hd_income_band_sk = ib1.ib_income_band_sk AND hd2.hd_income_band_sk = ib2.ib_income_band_sk
  AND cd1.cd_marital_status <> cd2.cd_marital_status
GROUP BY i_product_name, i_item_sk, s_store_name, s_zip,
         ad1.ca_street_number, ad1.ca_street_name, ad1.ca_city, ad1.ca_zip,
         ad2.ca_street_number, ad2.ca_street_name, ad2.ca_city, ad2.ca_zip,
         d1.d_year, d2.d_year, d3.d_year
"""
print("building cs_mat (one 18-table join, materialized to disk) ...", flush=True)
con.execute(CS_MAT)
n = con.execute("SELECT count(*) FROM cs_mat").fetchone()[0]
print(f"cs_mat rows = {n:,}", flush=True)

def tail(cnt, s1, extra):
    return f"""SELECT cs1.syear AS year1, cs2.syear AS year2,
        SUM(cs1.{s1})/SUM(cs1.{cnt}) AS avg_wholesale_price_year1,
        SUM(cs2.{s1})/SUM(cs2.{cnt}) AS avg_wholesale_price_year2,
        COUNT(DISTINCT cs1.product_name||'|'||cs1.store_name) AS n_product_stores
      FROM cs_mat cs1, cs_mat cs2
      WHERE cs1.item_sk=cs2.item_sk AND cs2.syear=cs1.syear+1 AND cs2.{cnt}<=cs1.{cnt}
        AND cs1.store_name=cs2.store_name AND cs1.store_zip=cs2.store_zip {extra}
      GROUP BY 1,2"""
con.execute("CREATE TEMP TABLE F AS " + tail("cnt", "s1", ""))
con.execute("CREATE TEMP TABLE S AS " + tail("cnt_s", "s1_s", "AND cs1.cnt_s>0 AND cs2.cnt_s>0"))
con.execute("CREATE TEMP TABLE C AS " + tail("cnt_c", "s1_c", "AND cs1.cnt_c>0 AND cs2.cnt_c>0"))
sup = con.execute("SELECT n_product_stores FROM F WHERE year1=2001").fetchone()
r = con.execute(METRIC).df()
print(f"\nfull-sf100 (no-spill rewrite)  support(2001->02)={sup[0] if sup else 0:,}  "
      f"EP={float(r['explanatory_power'][0]):.3f}  conc={float(r['concentration'][0]):.3f}", flush=True)
con.close()
