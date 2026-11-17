import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='6GB', threads=6)

prefix = r"""
WITH raw AS MATERIALIZED (
    SELECT
        cd.cd_gender AS gender,
        'store' AS channel,
        ss.ss_net_paid AS net_paid,
        ss.ss_quantity AS quantity,
        ss.ss_wholesale_cost AS wholesale_cost,
        ss.ss_list_price AS list_price,
        ss.ss_sales_price AS sales_price,
        ss.ss_ext_discount_amt AS discount_amt,
        ss.ss_ext_tax AS tax_amt,
        ss.ss_coupon_amt AS coupon_amt,
        CAST(0 AS DECIMAL(7,2)) AS ship_cost,
        ss.ss_net_profit AS net_profit,
        i.i_current_price AS item_current_price,
        i.i_wholesale_cost AS item_wholesale_cost,
        p.p_cost AS promo_cost,
        p.p_response_target AS promo_response_target,
        p.p_discount_active AS promo_discount_active,
        p.p_channel_email AS promo_email,
        p.p_channel_catalog AS promo_catalog,
        p.p_channel_tv AS promo_tv,
        p.p_channel_event AS promo_event,
        d.d_dow AS day_of_week,
        d.d_moy AS month_of_year,
        d.d_holiday AS holiday,
        d.d_weekend AS weekend,
        t.t_hour AS hour_of_day,
        t.t_am_pm AS am_pm,
        hd.hd_dep_count AS household_dependents,
        hd.hd_vehicle_count AS vehicle_count,
        ib.ib_lower_bound AS income_lower_bound,
        cd.cd_purchase_estimate AS purchase_estimate,
        cd.cd_dep_count AS customer_dependents,
        cd.cd_dep_employed_count AS employed_dependents,
        cd.cd_dep_college_count AS college_dependents
    FROM store_sales ss
    JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
    LEFT JOIN item i ON i.i_item_sk = ss.ss_item_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ss.ss_promo_sk
    LEFT JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = ss.ss_sold_time_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    WHERE cd.cd_gender IN ('F', 'M') AND ss.ss_net_paid IS NOT NULL

    UNION ALL

    SELECT
        cd.cd_gender, 'catalog', cs.cs_net_paid, cs.cs_quantity,
        cs.cs_wholesale_cost, cs.cs_list_price, cs.cs_sales_price,
        cs.cs_ext_discount_amt, cs.cs_ext_tax, cs.cs_coupon_amt,
        cs.cs_ext_ship_cost, cs.cs_net_profit,
        i.i_current_price, i.i_wholesale_cost,
        p.p_cost, p.p_response_target, p.p_discount_active,
        p.p_channel_email, p.p_channel_catalog, p.p_channel_tv, p.p_channel_event,
        d.d_dow, d.d_moy, d.d_holiday, d.d_weekend,
        t.t_hour, t.t_am_pm,
        hd.hd_dep_count, hd.hd_vehicle_count, ib.ib_lower_bound,
        cd.cd_purchase_estimate, cd.cd_dep_count, cd.cd_dep_employed_count,
        cd.cd_dep_college_count
    FROM catalog_sales cs
    JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
    LEFT JOIN item i ON i.i_item_sk = cs.cs_item_sk
    LEFT JOIN promotion p ON p.p_promo_sk = cs.cs_promo_sk
    LEFT JOIN date_dim d ON d.d_date_sk = cs.cs_sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = cs.cs_sold_time_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = cs.cs_bill_hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    WHERE cd.cd_gender IN ('F', 'M') AND cs.cs_net_paid IS NOT NULL

    UNION ALL

    SELECT
        cd.cd_gender, 'web', ws.ws_net_paid, ws.ws_quantity,
        ws.ws_wholesale_cost, ws.ws_list_price, ws.ws_sales_price,
        ws.ws_ext_discount_amt, ws.ws_ext_tax, ws.ws_coupon_amt,
        ws.ws_ext_ship_cost, ws.ws_net_profit,
        i.i_current_price, i.i_wholesale_cost,
        p.p_cost, p.p_response_target, p.p_discount_active,
        p.p_channel_email, p.p_channel_catalog, p.p_channel_tv, p.p_channel_event,
        d.d_dow, d.d_moy, d.d_holiday, d.d_weekend,
        t.t_hour, t.t_am_pm,
        hd.hd_dep_count, hd.hd_vehicle_count, ib.ib_lower_bound,
        cd.cd_purchase_estimate, cd.cd_dep_count, cd.cd_dep_employed_count,
        cd.cd_dep_college_count
    FROM web_sales ws
    JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
    LEFT JOIN item i ON i.i_item_sk = ws.ws_item_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ws.ws_promo_sk
    LEFT JOIN date_dim d ON d.d_date_sk = ws.ws_sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = ws.ws_sold_time_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ws.ws_bill_hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    WHERE cd.cd_gender IN ('F', 'M') AND ws.ws_net_paid IS NOT NULL
),
thresholds AS (
    SELECT
        median(quantity) AS quantity_cut,
        median(wholesale_cost) AS wholesale_cost_cut,
        median(list_price) AS list_price_cut,
        median(sales_price) AS sales_price_cut,
        median(discount_amt) AS discount_amt_cut,
        median(tax_amt) AS tax_amt_cut,
        median(coupon_amt) AS coupon_amt_cut,
        median(ship_cost) AS ship_cost_cut,
        median(net_profit) AS net_profit_cut,
        median(item_current_price) AS item_current_price_cut,
        median(item_wholesale_cost) AS item_wholesale_cost_cut,
        median(promo_cost) AS promo_cost_cut,
        median(promo_response_target) AS promo_response_target_cut,
        median(hour_of_day) AS hour_of_day_cut,
        median(household_dependents) AS household_dependents_cut,
        median(vehicle_count) AS vehicle_count_cut,
        median(income_lower_bound) AS income_lower_bound_cut,
        median(purchase_estimate) AS purchase_estimate_cut,
        median(customer_dependents) AS customer_dependents_cut,
        median(employed_dependents) AS employed_dependents_cut,
        median(college_dependents) AS college_dependents_cut
    FROM raw
),
all_sales AS MATERIALIZED (
    SELECT
        gender, net_paid,
        CAST(channel = 'store' AS INTEGER) AS channel_store,
        CAST(channel = 'web' AS INTEGER) AS channel_web,
        CAST(COALESCE(quantity > quantity_cut, FALSE) AS INTEGER) AS quantity_high,
        CAST(COALESCE(wholesale_cost > wholesale_cost_cut, FALSE) AS INTEGER) AS wholesale_cost_high,
        CAST(COALESCE(list_price > list_price_cut, FALSE) AS INTEGER) AS list_price_high,
        CAST(COALESCE(sales_price > sales_price_cut, FALSE) AS INTEGER) AS sales_price_high,
        CAST(COALESCE(discount_amt > discount_amt_cut, FALSE) AS INTEGER) AS discount_high,
        CAST(COALESCE(tax_amt > tax_amt_cut, FALSE) AS INTEGER) AS tax_high,
        CAST(COALESCE(coupon_amt > coupon_amt_cut, FALSE) AS INTEGER) AS coupon_high,
        CAST(COALESCE(ship_cost > ship_cost_cut, FALSE) AS INTEGER) AS ship_cost_high,
        CAST(COALESCE(net_profit > net_profit_cut, FALSE) AS INTEGER) AS net_profit_high,
        CAST(COALESCE(item_current_price > item_current_price_cut, FALSE) AS INTEGER) AS item_price_high,
        CAST(COALESCE(item_wholesale_cost > item_wholesale_cost_cut, FALSE) AS INTEGER) AS item_cost_high,
        CAST(COALESCE(promo_cost > promo_cost_cut, FALSE) AS INTEGER) AS promo_cost_high,
        CAST(COALESCE(promo_response_target > promo_response_target_cut, FALSE) AS INTEGER) AS promo_response_high,
        CAST(COALESCE(promo_discount_active = 'Y', FALSE) AS INTEGER) AS active_discount,
        CAST(COALESCE(promo_email = 'Y', FALSE) AS INTEGER) AS email_promo,
        CAST(COALESCE(promo_catalog = 'Y', FALSE) AS INTEGER) AS catalog_promo,
        CAST(COALESCE(promo_tv = 'Y', FALSE) AS INTEGER) AS tv_promo,
        CAST(COALESCE(promo_event = 'Y', FALSE) AS INTEGER) AS event_promo,
        CAST(COALESCE(day_of_week IN (0, 6), FALSE) AS INTEGER) AS calendar_weekend,
        CAST(COALESCE(month_of_year >= 7, FALSE) AS INTEGER) AS second_half_year,
        CAST(COALESCE(holiday = 'Y', FALSE) AS INTEGER) AS holiday_sale,
        CAST(COALESCE(weekend = 'Y', FALSE) AS INTEGER) AS weekend_sale,
        CAST(COALESCE(hour_of_day > hour_of_day_cut, FALSE) AS INTEGER) AS late_day,
        CAST(COALESCE(am_pm = 'PM', FALSE) AS INTEGER) AS pm_sale,
        CAST(COALESCE(household_dependents > household_dependents_cut, FALSE) AS INTEGER) AS household_dependents_high,
        CAST(COALESCE(vehicle_count > vehicle_count_cut, FALSE) AS INTEGER) AS vehicle_count_high,
        CAST(COALESCE(income_lower_bound > income_lower_bound_cut, FALSE) AS INTEGER) AS income_high,
        CAST(COALESCE(purchase_estimate > purchase_estimate_cut, FALSE) AS INTEGER) AS purchase_estimate_high,
        CAST(COALESCE(customer_dependents > customer_dependents_cut, FALSE) AS INTEGER) AS customer_dependents_high,
        CAST(COALESCE(employed_dependents > employed_dependents_cut, FALSE) AS INTEGER) AS employed_dependents_high,
        CAST(COALESCE(college_dependents > college_dependents_cut, FALSE) AS INTEGER) AS college_dependents_high
    FROM raw CROSS JOIN thresholds
)
"""

candidates = [
    'channel_store', 'channel_web', 'quantity_high', 'wholesale_cost_high',
    'list_price_high', 'sales_price_high', 'discount_high', 'tax_high',
    'coupon_high', 'ship_cost_high', 'net_profit_high', 'item_price_high',
    'item_cost_high', 'promo_cost_high', 'promo_response_high', 'active_discount',
    'email_promo', 'catalog_promo', 'tv_promo', 'event_promo',
    'calendar_weekend', 'second_half_year', 'holiday_sale', 'weekend_sale',
    'late_day', 'pm_sale', 'household_dependents_high', 'vehicle_count_high',
    'income_high', 'purchase_estimate_high', 'customer_dependents_high',
    'employed_dependents_high', 'college_dependents_high'
]

template = r"""
WITH dist AS (
    SELECT {a}, {b},
           100.0 * SUM(net_paid) FILTER (WHERE gender = 'F')
             / SUM(SUM(net_paid) FILTER (WHERE gender = 'F')) OVER () AS F_pct,
           100.0 * SUM(net_paid) FILTER (WHERE gender = 'M')
             / SUM(SUM(net_paid) FILTER (WHERE gender = 'M')) OVER () AS M_pct
    FROM all_sales
    GROUP BY {a}, {b}
), diffs AS (
    SELECT ABS(COALESCE(F_pct, 0) - COALESCE(M_pct, 0)) AS diff FROM dist
)
SELECT AVG(diff) AS avg_diff FROM diffs
"""

con.loop(
    template,
    prefix=prefix,
    a=candidates,
    b=candidates,
    where=lambda a, b: a != b,
    distinct=True,
    top_k=0.02,
    order_by=[('avg_diff', 'desc')],
)
