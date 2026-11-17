import duckdb
from itertools import combinations

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)

domains = {
    "date": (
        [
            "d.d_year",
            "d.d_dow",
            "d.d_moy",
            "d.d_dom",
            "d.d_qoy",
            "d.d_holiday",
            "d.d_weekend",
            "d.d_following_holiday",
        ],
        "JOIN date_dim d ON d.d_date_sk=ss.ss_sold_date_sk",
    ),
    "time": (
        [
            "t.t_hour",
            "t.t_minute",
            "t.t_second",
            "t.t_am_pm",
            "t.t_shift",
            "t.t_sub_shift",
            "t.t_meal_time",
        ],
        "JOIN time_dim t ON t.t_time_sk=ss.ss_sold_time_sk",
    ),
    "customer_demographics": (
        [
            "cd.cd_gender",
            "cd.cd_marital_status",
            "cd.cd_education_status",
            "cd.cd_purchase_estimate",
            "cd.cd_credit_rating",
            "cd.cd_dep_count",
            "cd.cd_dep_employed_count",
            "cd.cd_dep_college_count",
        ],
        "JOIN customer_demographics cd ON cd.cd_demo_sk=ss.ss_cdemo_sk",
    ),
    "household": (
        ["hd.hd_buy_potential", "hd.hd_dep_count", "hd.hd_vehicle_count"],
        "JOIN household_demographics hd ON hd.hd_demo_sk=ss.ss_hdemo_sk",
    ),
    "item": (
        [
            "i.i_current_price",
            "i.i_wholesale_cost",
            "i.i_brand",
            "i.i_class",
            "i.i_category",
            "i.i_manufact",
            "i.i_size",
            "i.i_formulation",
            "i.i_color",
            "i.i_units",
            "i.i_container",
            "i.i_product_name",
        ],
        "JOIN item i ON i.i_item_sk=ss.ss_item_sk",
    ),
    "store": (
        [
            "s.s_store_name",
            "s.s_number_employees",
            "s.s_floor_space",
            "s.s_hours",
            "s.s_manager",
            "s.s_geography_class",
            "s.s_market_desc",
            "s.s_division_name",
            "s.s_city",
            "s.s_county",
            "s.s_state",
            "s.s_zip",
            "s.s_gmt_offset",
            "s.s_tax_percentage",
        ],
        "JOIN store s ON s.s_store_sk=ss.ss_store_sk",
    ),
    "promotion": (
        [
            "p.p_cost",
            "p.p_response_target",
            "p.p_promo_name",
            "p.p_channel_dmail",
            "p.p_channel_email",
            "p.p_channel_catalog",
            "p.p_channel_tv",
            "p.p_channel_radio",
            "p.p_channel_press",
            "p.p_channel_event",
            "p.p_channel_demo",
            "p.p_purpose",
            "p.p_discount_active",
        ],
        "JOIN promotion p ON p.p_promo_sk=ss.ss_promo_sk",
    ),
    "fact": (
        [
            "ss.ss_quantity",
            "ss.ss_wholesale_cost",
            "ss.ss_list_price",
            "ss.ss_sales_price",
            "ss.ss_ext_discount_amt",
            "ss.ss_ext_sales_price",
            "ss.ss_ext_wholesale_cost",
            "ss.ss_ext_list_price",
            "ss.ss_ext_tax",
            "ss.ss_coupon_amt",
            "ss.ss_net_paid",
            "ss.ss_net_paid_inc_tax",
            "ss.ss_net_profit",
        ],
        "",
    ),
}
queries = []
for domain, (columns, join) in domains.items():
    for left, right in combinations(columns, 2):
        queries.append(
            f"SELECT {left} AS a, {right} AS b, COUNT(DISTINCT ss.ss_visit_segment) AS target_count FROM store_sales ss {join} GROUP BY {left},{right}"
        )

template = """
WITH grouped AS ({query})
SELECT COUNT(*) FILTER (WHERE target_count > 1) AS violating_groups,
       MAX(target_count) AS max_target_count,
       COUNT(*) AS determinant_groups
FROM grouped
"""
con.loop(
    template,
    query=queries,
    top_k=0.08,
    order_by=[
        ("violating_groups", "asc"),
        ("max_target_count", "asc"),
        ("determinant_groups", "desc"),
    ],
)
