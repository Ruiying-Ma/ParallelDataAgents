import itertools
import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='6GB', threads=6)

features = [
    ('channel_store', 'channel'), ('channel_web', 'channel'),
    ('married', 'marital'), ('single', 'marital'),
    ('degree_educated', 'education'), ('college_or_more', 'education'),
    ('good_credit', 'credit'), ('low_risk_credit', 'credit'),
    ('high_purchase_estimate', 'purchase_estimate'),
    ('many_customer_dependents', 'customer_dependents'),
    ('many_employed_dependents', 'employed_dependents'),
    ('many_college_dependents', 'college_dependents'),
    ('high_buy_potential', 'buy_potential'),
    ('many_household_dependents', 'household_dependents'),
    ('multi_vehicle_household', 'vehicles'),
    ('high_income', 'income'),
    ('higher_priced_item', 'item_price'),
    ('fashion_item', 'item_category'), ('media_electronics_item', 'item_category'),
    ('family_home_item', 'item_category'), ('sports_item', 'item_category'),
    ('sized_item', 'item_size'),
    ('weekend_purchase', 'weekend'), ('holiday_purchase', 'holiday'),
    ('second_half_purchase', 'month'), ('fourth_quarter_purchase', 'quarter'),
    ('large_quantity', 'quantity'), ('high_discount', 'discount'),
    ('coupon_used', 'coupon'),
]

triples = []
for combo in itertools.combinations(features, 3):
    if len({source for _, source in combo}) == 3:
        triples.append(', '.join(name for name, _ in combo))

prefix = r"""
WITH raw_sales AS MATERIALIZED (
    SELECT ss_net_paid::DOUBLE AS net_paid, cd_gender AS gender,
           'store' AS channel, cd_marital_status, cd_education_status,
           cd_purchase_estimate, cd_credit_rating, cd_dep_count,
           cd_dep_employed_count, cd_dep_college_count,
           hd_buy_potential, hd_dep_count, hd_vehicle_count,
           ib_lower_bound, i_current_price::DOUBLE AS item_price,
           i_category, i_size, d_moy, d_qoy, d_holiday, d_weekend,
           ss_quantity AS quantity, ss_ext_discount_amt::DOUBLE AS discount_amt,
           ss_coupon_amt::DOUBLE AS coupon_amt
    FROM store_sales
    JOIN customer_demographics ON cd_demo_sk = ss_cdemo_sk
    JOIN household_demographics ON hd_demo_sk = ss_hdemo_sk
    LEFT JOIN income_band ON ib_income_band_sk = hd_income_band_sk
    JOIN item ON i_item_sk = ss_item_sk
    JOIN date_dim ON d_date_sk = ss_sold_date_sk
    UNION ALL
    SELECT cs_net_paid::DOUBLE, cd_gender, 'catalog', cd_marital_status, cd_education_status,
           cd_purchase_estimate, cd_credit_rating, cd_dep_count,
           cd_dep_employed_count, cd_dep_college_count,
           hd_buy_potential, hd_dep_count, hd_vehicle_count,
           ib_lower_bound, i_current_price::DOUBLE,
           i_category, i_size, d_moy, d_qoy, d_holiday, d_weekend,
           cs_quantity, cs_ext_discount_amt::DOUBLE, cs_coupon_amt::DOUBLE
    FROM catalog_sales
    JOIN customer_demographics ON cd_demo_sk = cs_bill_cdemo_sk
    JOIN household_demographics ON hd_demo_sk = cs_bill_hdemo_sk
    LEFT JOIN income_band ON ib_income_band_sk = hd_income_band_sk
    JOIN item ON i_item_sk = cs_item_sk
    JOIN date_dim ON d_date_sk = cs_sold_date_sk
    UNION ALL
    SELECT ws_net_paid::DOUBLE, cd_gender, 'web', cd_marital_status, cd_education_status,
           cd_purchase_estimate, cd_credit_rating, cd_dep_count,
           cd_dep_employed_count, cd_dep_college_count,
           hd_buy_potential, hd_dep_count, hd_vehicle_count,
           ib_lower_bound, i_current_price::DOUBLE,
           i_category, i_size, d_moy, d_qoy, d_holiday, d_weekend,
           ws_quantity, ws_ext_discount_amt::DOUBLE, ws_coupon_amt::DOUBLE
    FROM web_sales
    JOIN customer_demographics ON cd_demo_sk = ws_bill_cdemo_sk
    JOIN household_demographics ON hd_demo_sk = ws_bill_hdemo_sk
    LEFT JOIN income_band ON ib_income_band_sk = hd_income_band_sk
    JOIN item ON i_item_sk = ws_item_sk
    JOIN date_dim ON d_date_sk = ws_sold_date_sk
),
all_sales AS MATERIALIZED (
    SELECT net_paid, gender,
      (channel = 'store')::INT AS channel_store,
      (channel = 'web')::INT AS channel_web,
      (cd_marital_status = 'M')::INT AS married,
      (cd_marital_status = 'S')::INT AS single,
      (cd_education_status IN ('4 yr Degree', 'Advanced Degree'))::INT AS degree_educated,
      (cd_education_status IN ('College', '4 yr Degree', 'Advanced Degree'))::INT AS college_or_more,
      (cd_credit_rating = 'Good')::INT AS good_credit,
      (cd_credit_rating = 'Low Risk')::INT AS low_risk_credit,
      (cd_purchase_estimate >= 5000)::INT AS high_purchase_estimate,
      (cd_dep_count >= 3)::INT AS many_customer_dependents,
      (cd_dep_employed_count >= 3)::INT AS many_employed_dependents,
      (cd_dep_college_count >= 3)::INT AS many_college_dependents,
      (hd_buy_potential IN ('5001-10000', '>10000'))::INT AS high_buy_potential,
      (hd_dep_count >= 5)::INT AS many_household_dependents,
      (hd_vehicle_count >= 2)::INT AS multi_vehicle_household,
      (ib_lower_bound >= 90001)::INT AS high_income,
      (item_price >= 4.19)::INT AS higher_priced_item,
      (i_category IN ('Women', 'Men', 'Shoes', 'Jewelry'))::INT AS fashion_item,
      (i_category IN ('Books', 'Music', 'Electronics'))::INT AS media_electronics_item,
      (i_category IN ('Children', 'Home'))::INT AS family_home_item,
      (i_category = 'Sports')::INT AS sports_item,
      (i_size NOT IN ('N/A', 'Unknown'))::INT AS sized_item,
      (d_weekend = 'Y')::INT AS weekend_purchase,
      (d_holiday = 'Y')::INT AS holiday_purchase,
      (d_moy >= 7)::INT AS second_half_purchase,
      (d_qoy = 4)::INT AS fourth_quarter_purchase,
      (quantity >= 51)::INT AS large_quantity,
      (discount_amt >= 74.27)::INT AS high_discount,
      (coupon_amt > 0)::INT AS coupon_used
    FROM raw_sales
    WHERE gender IN ('F', 'M') AND net_paid IS NOT NULL
)
"""

con.loop(
    r"""
    WITH dist AS (
      SELECT {attrs},
        100.0 * SUM(net_paid) FILTER (WHERE gender = 'F')
          / SUM(SUM(net_paid) FILTER (WHERE gender = 'F')) OVER () AS F_pct,
        100.0 * SUM(net_paid) FILTER (WHERE gender = 'M')
          / SUM(SUM(net_paid) FILTER (WHERE gender = 'M')) OVER () AS M_pct
      FROM all_sales
      GROUP BY {attrs}
    )
    SELECT AVG(ABS(F_pct - M_pct)) AS avg_diff,
           MIN(ABS(F_pct - M_pct)) AS min_diff,
           COUNT(*) AS group_count
    FROM dist
    """,
    prefix=prefix,
    attrs=triples,
    order_by=[('avg_diff', 'desc'), ('min_diff', 'desc')],
    top_k=0.005
)
