import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)

columns = [
    "i_size",
    "i_container",
    "i_category",
    "i_class",
    "i_brand",
    "i_manufact",
    "d_dow",
    "d_weekend",
    "d_holiday",
    "d_moy",
    "s_division_name",
    "s_company_name",
    "s_geography_class",
    "s_country",
    "p_channel_email",
    "p_channel_tv",
    "p_channel_radio",
    "p_channel_catalog",
    "p_channel_press",
    "p_channel_event",
    "p_channel_demo",
    "p_purpose",
    "p_response_target",
    "p_discount_active",
    "ca_country",
    "t_shift",
    "cd_gender",
    "c_birth_country",
]

prefix = """
WITH base AS (
    SELECT ss.ss_visit_segment,
           d.*, t.*, cd.*, ca.*, s.*, i.*, p.*, c.*
    FROM store_sales ss
    LEFT JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = ss.ss_sold_time_sk
    LEFT JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = ss.ss_addr_sk
    LEFT JOIN store s ON s.s_store_sk = ss.ss_store_sk
    LEFT JOIN item i ON i.i_item_sk = ss.ss_item_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ss.ss_promo_sk
    LEFT JOIN customer c ON c.c_customer_sk = ss.ss_customer_sk
)
"""

con.loop(
    """
    SELECT COUNT(*) AS violating_groups,
           COALESCE(SUM(target_count - 1), 0) AS excess_targets,
           COALESCE(MAX(target_count), 0) AS max_targets_per_group
    FROM (
        SELECT {col1}, {col2}, {col3}, COUNT(DISTINCT ROW(ss_visit_segment)) AS target_count
        FROM base
        GROUP BY {col1}, {col2}, {col3}
        HAVING COUNT(DISTINCT ROW(ss_visit_segment)) > 1
    ) v
    """,
    prefix=prefix,
    col1=columns,
    col2=columns,
    col3=columns,
    where=lambda col1, col2, col3: len({col1, col2, col3}) == 3,
    distinct=True,
    top_k=0.02,
    order_by=[
        ("excess_targets", "asc"),
        ("violating_groups", "asc"),
        ("max_targets_per_group", "asc"),
    ],
)
