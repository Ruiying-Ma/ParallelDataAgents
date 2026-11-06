WITH all_sales AS (
  SELECT 'store' AS channel,
         ss_sold_date_sk AS sold_date_sk,
         ss_item_sk AS item_sk,
         ss_cdemo_sk AS cdemo_sk,
         ss_hdemo_sk AS hdemo_sk,
         ss_promo_sk AS promo_sk,
         ss_net_paid AS net_paid
  FROM store_sales
  UNION ALL
  SELECT 'catalog', cs_sold_date_sk, cs_item_sk, cs_bill_cdemo_sk, cs_bill_hdemo_sk, cs_promo_sk, cs_net_paid
  FROM catalog_sales
  UNION ALL
  SELECT 'web', ws_sold_date_sk, ws_item_sk, ws_bill_cdemo_sk, ws_bill_hdemo_sk, ws_promo_sk, ws_net_paid
  FROM web_sales
),
sales AS
  (SELECT d.d_year AS year,
          s.net_paid
   FROM all_sales s
   JOIN date_dim d ON s.sold_date_sk = d.d_date_sk
   JOIN item i ON s.item_sk = i.i_item_sk
   LEFT JOIN customer_demographics cd ON s.cdemo_sk = cd.cd_demo_sk
   LEFT JOIN household_demographics hd ON s.hdemo_sk = hd.hd_demo_sk
   LEFT JOIN promotion p ON s.promo_sk = p.p_promo_sk
   WHERE d.d_year BETWEEN 1998 AND 2002
     AND s.net_paid IS NOT NULL
     AND (i.i_current_price >= (SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY i_current_price) FROM item))
         <> (s.channel <> 'store')
),
yearly AS
  (SELECT year,
          avg(net_paid) AS avg_net_paid,
          count(*) AS n_sales
   FROM sales
   GROUP BY year)
SELECT y1.year AS year1,
       y2.year AS year2,
       y1.avg_net_paid AS avg_net_paid_year1,
       y2.avg_net_paid AS avg_net_paid_year2,
       y1.n_sales AS n_sales
FROM yearly y1
JOIN yearly y2 ON y2.year = y1.year + 1
ORDER BY year1;
