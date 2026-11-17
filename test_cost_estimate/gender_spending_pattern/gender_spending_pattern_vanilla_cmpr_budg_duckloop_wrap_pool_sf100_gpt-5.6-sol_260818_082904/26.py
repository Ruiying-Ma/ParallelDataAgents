import duckdb


con = duckdb.connect(
    "db.duckdb",
    read_only=True,
    memory_limit="8GB",
    threads=6,
)

single_bins = [
    "CASE WHEN channel = 'store' THEN 1 ELSE 0 END",
    "CASE WHEN channel = 'catalog' THEN 1 ELSE 0 END",
    "CASE WHEN channel = 'web' THEN 1 ELSE 0 END",
    "CASE WHEN i_category = 'Women' THEN 1 ELSE 0 END",
    "CASE WHEN i_category = 'Men' THEN 1 ELSE 0 END",
    "CASE WHEN i_category = 'Jewelry' THEN 1 ELSE 0 END",
    "CASE WHEN i_category = 'Shoes' THEN 1 ELSE 0 END",
    "CASE WHEN i_category = 'Children' THEN 1 ELSE 0 END",
    "CASE WHEN i_category = 'Electronics' THEN 1 ELSE 0 END",
    "CASE WHEN i_category = 'Home' THEN 1 ELSE 0 END",
    "CASE WHEN i_category = 'Sports' THEN 1 ELSE 0 END",
    "CASE WHEN i_category IN ('Women', 'Jewelry', 'Shoes') THEN 1 ELSE 0 END",
    "CASE WHEN i_category IN ('Men', 'Sports', 'Electronics') THEN 1 ELSE 0 END",
    "CASE WHEN i_current_price >= MEDIAN(i_current_price) OVER () THEN 1 ELSE 0 END",
    "CASE WHEN i_wholesale_cost >= MEDIAN(i_wholesale_cost) OVER () THEN 1 ELSE 0 END",
    "CASE WHEN ss_quantity >= MEDIAN(ss_quantity) OVER () THEN 1 ELSE 0 END",
    "CASE WHEN cd_marital_status = 'M' THEN 1 ELSE 0 END",
    "CASE WHEN cd_marital_status IN ('M', 'S') THEN 1 ELSE 0 END",
    "CASE WHEN cd_education_status IN ('Advanced Degree', 'College') THEN 1 ELSE 0 END",
    "CASE WHEN cd_credit_rating IN ('High Risk', 'Unknown') THEN 1 ELSE 0 END",
    "CASE WHEN cd_purchase_estimate >= MEDIAN(cd_purchase_estimate) OVER () THEN 1 ELSE 0 END",
    "CASE WHEN cd_dep_count >= MEDIAN(cd_dep_count) OVER () THEN 1 ELSE 0 END",
    "CASE WHEN cd_dep_employed_count >= MEDIAN(cd_dep_employed_count) OVER () THEN 1 ELSE 0 END",
    "CASE WHEN cd_dep_college_count >= MEDIAN(cd_dep_college_count) OVER () THEN 1 ELSE 0 END",
    "CASE WHEN hd_buy_potential = 'Unknown' THEN 1 ELSE 0 END",
    "CASE WHEN hd_buy_potential = '>10000' THEN 1 ELSE 0 END",
    "CASE WHEN hd_dep_count >= MEDIAN(hd_dep_count) OVER () THEN 1 ELSE 0 END",
    "CASE WHEN hd_vehicle_count >= MEDIAN(hd_vehicle_count) OVER () THEN 1 ELSE 0 END",
    "CASE WHEN ib_lower_bound >= MEDIAN(ib_lower_bound) OVER () THEN 1 ELSE 0 END",
    "CASE WHEN c_birth_year >= MEDIAN(c_birth_year) OVER () THEN 1 ELSE 0 END",
    "CASE WHEN c_preferred_cust_flag = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN ca_location_type = 'single family' THEN 1 ELSE 0 END",
    "CASE WHEN d_weekend = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN d_holiday = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN d_moy <= 6 THEN 1 ELSE 0 END",
    "CASE WHEN d_dow IN (1, 2, 3) THEN 1 ELSE 0 END",
    "CASE WHEN d_year >= MEDIAN(d_year) OVER () THEN 1 ELSE 0 END",
    "CASE WHEN p_discount_active = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN promo_sk IS NOT NULL THEN 1 ELSE 0 END",
    "CASE WHEN p_channel_email = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN p_channel_catalog = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN p_channel_tv = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN p_channel_event = 'Y' THEN 1 ELSE 0 END",
]

pair_base = single_bins[:13] + single_bins[16:32] + single_bins[32:]
pairs = []
for left_index, left in enumerate(pair_base):
    for right in pair_base[left_index + 1:]:
        pairs.append(f"struct_pack(bin1 := ({left}), bin2 := ({right}))")

candidates = single_bins + pairs

prefix = """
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
"""

template = """
WITH binned AS (
    SELECT gender, net_paid, {attrs} AS group_key
    FROM all_sales
), grouped AS (
    SELECT
        group_key,
        SUM(net_paid) FILTER (WHERE gender = 'F') AS f_spend,
        SUM(net_paid) FILTER (WHERE gender = 'M') AS m_spend
    FROM binned
    GROUP BY group_key
), dist AS (
    SELECT
        *,
        100.0 * f_spend / SUM(f_spend) OVER () AS f_pct,
        100.0 * m_spend / SUM(m_spend) OVER () AS m_pct
    FROM grouped
)
SELECT AVG(ABS(f_pct - m_pct)) AS avg_diff
FROM dist
"""

con.loop(
    template,
    prefix=prefix,
    attrs=candidates,
    top_k=0.01,
    order_by=[("avg_diff", "desc")],
)
