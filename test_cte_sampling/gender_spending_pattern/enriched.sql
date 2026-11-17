/*
Setup: task gender_spending_pattern; one-shot sample of the enriched CTE from the FULL db
(WITH raw_sales, enriched  SELECT * FROM enriched USING SAMPLE reservoir(N ROWS)); 8GB mem;
8 threads. compute-only = EXPLAIN ANALYZE (no write); end-to-end = CREATE TABLE (writes the
sample to a disposable temp db; cache read-only, verified unchanged). COLD: OS page cache
dropped + fresh process before EVERY run (uniformly cold), so baseline and sampled face the
same state. Runs (mean): sf1 & sf10 = 3; sf100 = 1.

Times in seconds (mean, cold). full = no-sample compute-only baseline.
sample compute-only = EXPLAIN ANALYZE of the sampled query; sample write = end-to-end - compute-only
(so sample compute-only + sample write = end-to-end write time).

sf1   full (compute-only): 1.54
        target      MB    sample compute-only    sample write
        10k        0.8            1.55               -0.03
        100k       4.5            1.77                0.44
        1m        40.6            3.12                5.42

sf10  full (compute-only): 15.62
        target      MB    sample compute-only    sample write
        10k        0.8           16.57               -0.35
        100k       4.5           17.65                0.18
        1m        40.9           30.12                3.22

sf100 full (compute-only): 151.44
        target      MB    sample compute-only    sample write
        10k        0.8           156.21               3.61
        100k       4.7           184.73              54.17
        1m        42.0           391.26               6.91
  (sf100 = 1 run: cold removed the cache artifact -- samp=co-full now all positive --
   but single-run I/O jitter remains, e.g. the 100k sample-write 54.17 is an outlier
   vs 1m 6.91; needs repeat>=3 to clean the sf100 magnitudes.)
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
)
