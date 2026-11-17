import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)

candidates = [
    "c.c_birth_country",
    "((d.d_year - c.c_birth_year) // 10)",
    "c.c_preferred_cust_flag",
    "cd.cd_gender",
    "cd.cd_marital_status",
    "cd.cd_education_status",
    "cd.cd_purchase_estimate",
    "cd.cd_credit_rating",
    "cd.cd_dep_count",
    "cd.cd_dep_employed_count",
    "cd.cd_dep_college_count",
    "hd.hd_buy_potential",
    "hd.hd_dep_count",
    "hd.hd_vehicle_count",
    "ib.ib_lower_bound",
    "ca.ca_state",
    "ca.ca_location_type",
    "d.d_year",
    "d.d_dow",
    "d.d_moy",
    "d.d_dom",
    "d.d_qoy",
    "d.d_holiday",
    "t.t_hour",
    "t.t_shift",
    "t.t_sub_shift",
    "t.t_meal_time",
    "i.i_size",
    "i.i_category",
    "i.i_class",
    "i.i_brand",
    "i.i_manufact",
    "i.i_color",
    "i.i_units",
    "s.s_city",
    "s.s_state",
    "s.s_tax_percentage",
    "ss.ss_quantity // 10",
    "CAST(ss.ss_sales_price // 25 AS INTEGER)",
]

con.loop(
    """
    SELECT COUNT(*) FILTER (WHERE target_count > 1) AS violating_groups,
           MAX(target_count) AS max_targets_per_group,
           COUNT(*) AS determinant_groups
    FROM (
        SELECT {left_attr} AS left_value, {right_attr} AS right_value,
               COUNT(DISTINCT ss.ss_visit_segment) AS target_count
        FROM store_sales ss
        LEFT JOIN customer c ON c.c_customer_sk = ss.ss_customer_sk
        LEFT JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
        LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
        LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
        LEFT JOIN customer_address ca ON ca.ca_address_sk = ss.ss_addr_sk
        LEFT JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
        LEFT JOIN time_dim t ON t.t_time_sk = ss.ss_sold_time_sk
        LEFT JOIN item i ON i.i_item_sk = ss.ss_item_sk
        LEFT JOIN store s ON s.s_store_sk = ss.ss_store_sk
        GROUP BY {left_attr}, {right_attr}
    ) candidate_groups
    """,
    left_attr=candidates,
    right_attr=candidates,
    where=lambda left_attr, right_attr: left_attr != right_attr,
    distinct=True,
    top_k=0.03,
    order_by=[("violating_groups", "asc"), ("max_targets_per_group", "asc")],
)
