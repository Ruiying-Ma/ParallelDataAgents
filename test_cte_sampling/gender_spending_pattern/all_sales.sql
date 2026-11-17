/*
Setup: task gender_spending_pattern; wrap_pool-style materialize (all CTEs -> regular
tables); 8GB mem; 8 threads. Samples + sf1/sf10 full: 3 runs; sf100 full: 1 run.
compute-only = read-only EXPLAIN ANALYZE of the result relation (no table write).

Materialization time (seconds):
  db                    worker     raw_sales -> enriched(=all_sales)     min   median      max
  --------------------  ---------  --------------------------------   ------   ------   ------
  sf100 small r0.001    worker-4      504,127 ->    483,694             7.19     7.33     7.54
  sf100 large r0.01     worker-4    5,037,109 ->  4,831,716            23.72    24.35    24.92
  sf1  full             worker-6    5,041,336 ->  4,836,080            18.90    19.10    27.26
  sf10 full             worker-5   50,399,818 -> 48,342,949           222.85   225.26   246.78
  sf100 full            worker-4  503,995,326 -> 483,447,415         2494.35 (1 run)

Compute vs write (seconds, median; write = materialize - compute-only):
  db                    materialize   compute-only   write
  --------------------  -----------   ------------   -------
  sf100 small r0.001         7.33          0.34         6.99
  sf100 large r0.01         24.35          2.33        22.02
  sf1  full                 19.10          1.05        18.05
  sf10 full                225.26         11.25       214.01
  sf100 full              2494.35        145.80      2348.55

Full-sf100 spill estimate (wrap_pool _plan_cost, EXPLAIN-only; 8GB/8 = 0.93 GiB/thread):
  metric                 value
  ---------------------  --------------------------------
  spill                  NO
  est. materialize time  ~310s (small) / ~474s (large)
*/
WITH raw_sales AS (
    SELECT
        'store' AS channel,
        ss_net_paid AS net_paid,
        ss_quantity AS ss_quantity,
        ss_item_sk AS item_sk,
        ss_sold_date_sk AS sold_date_sk,
        ss_customer_sk AS customer_sk,
        ss_cdemo_sk AS cdemo_sk,
        ss_hdemo_sk AS hdemo_sk,
        ss_addr_sk AS addr_sk,
        ss_promo_sk AS promo_sk
    FROM store_sales
    UNION ALL
    SELECT
        'catalog', cs_net_paid, cs_quantity, cs_item_sk, cs_sold_date_sk,
        cs_bill_customer_sk, cs_bill_cdemo_sk, cs_bill_hdemo_sk,
        cs_bill_addr_sk, cs_promo_sk
    FROM catalog_sales
    UNION ALL
    SELECT
        'web', ws_net_paid, ws_quantity, ws_item_sk, ws_sold_date_sk,
        ws_bill_customer_sk, ws_bill_cdemo_sk, ws_bill_hdemo_sk,
        ws_bill_addr_sk, ws_promo_sk
    FROM web_sales
), enriched AS (
    SELECT
        r.*,
        cd.cd_gender AS gender,
        cd.cd_marital_status,
        cd.cd_education_status,
        cd.cd_purchase_estimate,
        cd.cd_credit_rating,
        cd.cd_dep_count,
        cd.cd_dep_employed_count,
        cd.cd_dep_college_count,
        hd.hd_buy_potential,
        hd.hd_dep_count,
        hd.hd_vehicle_count,
        ib.ib_lower_bound,
        c.c_birth_year,
        c.c_preferred_cust_flag,
        ca.ca_location_type,
        i.i_category,
        i.i_current_price,
        i.i_wholesale_cost,
        d.d_weekend,
        d.d_holiday,
        d.d_moy,
        d.d_dow,
        d.d_year,
        p.p_discount_active,
        p.p_channel_email,
        p.p_channel_catalog,
        p.p_channel_tv,
        p.p_channel_event
    FROM raw_sales r
    JOIN customer_demographics cd ON cd.cd_demo_sk = r.cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = r.hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    LEFT JOIN customer c ON c.c_customer_sk = r.customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = r.addr_sk
    LEFT JOIN item i ON i.i_item_sk = r.item_sk
    LEFT JOIN date_dim d ON d.d_date_sk = r.sold_date_sk
    LEFT JOIN promotion p ON p.p_promo_sk = r.promo_sk
    WHERE cd.cd_gender IN ('F', 'M') AND r.net_paid IS NOT NULL
), all_sales AS (
    SELECT * FROM enriched
)
