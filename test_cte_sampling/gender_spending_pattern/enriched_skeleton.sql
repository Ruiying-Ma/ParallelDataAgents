/*
rowid-based skeleton of `enriched`, in two phases.

  Phase 1 (skeleton): the FULL `enriched` relation (all 8 joins + the gender/net_paid
    filter, exactly as enriched.sql), but projected down to only the row identity
    (src, rowid). Sampling it gives a tiny 2-column reservoir instead of the wide
    ~35-col result. `rowid` is DuckDB's native per-base-table row id, captured in
    raw_sales before the UNION; `src` disambiguates the 3-way union.
  Phase 2 (flesh)   : fetch each sampled fact row BY rowid (recovers the fact MEASURES
    net_paid/ss_quantity/channel for free), then re-join the dimensions to add the wide
    attributes -> identical to `SELECT * FROM enriched USING SAMPLE reservoir(N)`.

Notes:
  * Sample is applied to the wrapped `enriched` CTE (not a base table), so it samples
    the joined+filtered result, not a pre-filter table.
  * `WHERE rowid IN (...)` is a full scan + SEMI JOIN (no rowid index) -> phase 2
    re-scans the fact tables once to resolve the sampled rowids.
  * `rowid` is valid only on base tables and stable only while the DB is unmodified
    (fine for the read-only cache). Run read-only; TEMP tables are allowed there.
*/

-- ── Phase 1: skeleton = enriched projected to (src, rowid), then sampled ──────────
CREATE OR REPLACE TEMP TABLE skel AS
WITH raw_sales AS (
    SELECT 'store' AS src, rowid AS rid,
           ss_item_sk AS item_sk, ss_sold_date_sk AS sold_date_sk, ss_customer_sk AS customer_sk,
           ss_cdemo_sk AS cdemo_sk, ss_hdemo_sk AS hdemo_sk, ss_addr_sk AS addr_sk,
           ss_promo_sk AS promo_sk, ss_net_paid AS net_paid
    FROM store_sales
    UNION ALL
    SELECT 'catalog', rowid,
           cs_item_sk, cs_sold_date_sk, cs_bill_customer_sk, cs_bill_cdemo_sk,
           cs_bill_hdemo_sk, cs_bill_addr_sk, cs_promo_sk, cs_net_paid
    FROM catalog_sales
    UNION ALL
    SELECT 'web', rowid,
           ws_item_sk, ws_sold_date_sk, ws_bill_customer_sk, ws_bill_cdemo_sk,
           ws_bill_hdemo_sk, ws_bill_addr_sk, ws_promo_sk, ws_net_paid
    FROM web_sales
), enriched AS (
    SELECT r.src, r.rid                         -- skeleton = row identity of each enriched row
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
SELECT * FROM enriched USING SAMPLE reservoir(100000 ROWS);   -- N = sample size (10k / 100k / 1m)

-- ── Phase 2: flesh the N survivors -> full enriched columns ───────────────────────
WITH facts AS (
    SELECT 'store' AS channel, ss_net_paid AS net_paid, ss_quantity AS ss_quantity,
           ss_item_sk AS item_sk, ss_sold_date_sk AS sold_date_sk, ss_customer_sk AS customer_sk,
           ss_cdemo_sk AS cdemo_sk, ss_hdemo_sk AS hdemo_sk, ss_addr_sk AS addr_sk, ss_promo_sk AS promo_sk
    FROM store_sales   WHERE rowid IN (SELECT rid FROM skel WHERE src = 'store')
    UNION ALL
    SELECT 'catalog', cs_net_paid, cs_quantity, cs_item_sk, cs_sold_date_sk, cs_bill_customer_sk,
           cs_bill_cdemo_sk, cs_bill_hdemo_sk, cs_bill_addr_sk, cs_promo_sk
    FROM catalog_sales WHERE rowid IN (SELECT rid FROM skel WHERE src = 'catalog')
    UNION ALL
    SELECT 'web', ws_net_paid, ws_quantity, ws_item_sk, ws_sold_date_sk, ws_bill_customer_sk,
           ws_bill_cdemo_sk, ws_bill_hdemo_sk, ws_bill_addr_sk, ws_promo_sk
    FROM web_sales     WHERE rowid IN (SELECT rid FROM skel WHERE src = 'web')
)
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
FROM facts r
JOIN customer_demographics cd ON cd.cd_demo_sk = r.cdemo_sk
LEFT JOIN household_demographics hd ON hd.hd_demo_sk = r.hdemo_sk
LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
LEFT JOIN customer c ON c.c_customer_sk = r.customer_sk
LEFT JOIN customer_address ca ON ca.ca_address_sk = r.addr_sk
LEFT JOIN item i ON i.i_item_sk = r.item_sk
LEFT JOIN date_dim d ON d.d_date_sk = r.sold_date_sk
LEFT JOIN promotion p ON p.p_promo_sk = r.promo_sk;
