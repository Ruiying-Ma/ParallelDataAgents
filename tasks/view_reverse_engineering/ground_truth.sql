-- Ground truth: CREATE TABLE sales_profile AS
SELECT ROW_NUMBER() OVER (ORDER BY round(avg(ss_quantity), 2),
                                   round(avg(ss_list_price), 2),
                                   round(avg(ss_coupon_amt), 2),
                                   round(avg(ss_sales_price), 2)) AS id,
       round(avg(ss_quantity), 2)    AS avg_qty,
       round(avg(ss_list_price), 2)  AS avg_list_price,
       round(avg(ss_coupon_amt), 2)  AS avg_coupon,
       round(avg(ss_sales_price), 2) AS avg_sales_price
FROM store_sales,
     customer_demographics,
     date_dim,
     item,
     promotion
WHERE ss_sold_date_sk = d_date_sk
  AND ss_item_sk = i_item_sk
  AND ss_cdemo_sk = cd_demo_sk
  AND ss_promo_sk = p_promo_sk
  AND cd_gender = 'M'
  AND cd_marital_status = 'S'
  AND cd_education_status = 'College'
  AND p_channel_dmail = 'N'
  AND d_year = 2000
GROUP BY i_item_id
ORDER BY id
