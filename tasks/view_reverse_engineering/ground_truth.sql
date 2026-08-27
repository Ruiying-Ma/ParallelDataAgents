-- Ground truth: CREATE TABLE target_view AS
SELECT
    i.i_category                          AS category,
    i.i_class                             AS class,
    i.i_brand                             AS brand,
    cd.cd_gender                          AS cd_gender,
    cd.cd_marital_status                  AS cd_marital_status,
    cd.cd_education_status                AS cd_education_status,
    hd.hd_buy_potential                   AS hd_buy_potential,
    COUNT(DISTINCT ss.ss_customer_sk)                       AS num_customers,
    COUNT(DISTINCT ss.ss_ticket_number)                     AS num_orders,
    SUM(ss.ss_quantity)                                     AS units_sold,
    SUM(ss.ss_net_paid)                                     AS gross_revenue,
    SUM(ss.ss_net_paid) FILTER (WHERE d.d_weekend = 'Y')    AS weekend_revenue,
    SUM(ss.ss_net_paid) FILTER (WHERE ss.ss_coupon_amt > 0) AS coupon_revenue,
    SUM(ss.ss_ext_discount_amt)                             AS total_discount,
    AVG(ss.ss_sales_price)                                  AS avg_sales_price,
    SUM(ss.ss_ext_discount_amt) / SUM(ss.ss_ext_list_price) AS discount_rate
FROM store_sales ss
JOIN item i                    ON ss.ss_item_sk      = i.i_item_sk
JOIN customer_demographics cd  ON ss.ss_cdemo_sk     = cd.cd_demo_sk
JOIN household_demographics hd ON ss.ss_hdemo_sk     = hd.hd_demo_sk
JOIN date_dim d                ON ss.ss_sold_date_sk = d.d_date_sk
JOIN promotion p               ON ss.ss_promo_sk     = p.p_promo_sk
WHERE d.d_year = 2001 /* 2001 report */
  AND ss.ss_sales_price >= i.i_wholesale_cost /* non-loss sales */
GROUP BY i.i_category, i.i_class, i.i_brand,
         cd.cd_gender, cd.cd_marital_status, cd.cd_education_status, hd.hd_buy_potential
HAVING COUNT(DISTINCT ss.ss_customer_sk) >= 3
   AND SUM(ss.ss_net_paid) > SUM(ss.ss_ext_wholesale_cost)
