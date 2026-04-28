import os

query_nl_folder = "/home/ruiying/ParallelAgents/tasks_scripts/tpcds/sf1.0/nl_queries"

query_nl_files = os.listdir(query_nl_folder)

# randomly shuffle the files
import random
random.shuffle(query_nl_files)
QUERY_TABLE_NAMES = {
    1:  "customer_store_refund_summary",
    2:  "web_catalog_weekly_sales_comparison",
    3:  "store_top_items_by_brand_and_category",
    4:  "customer_lifetime_value_by_channel",
    5:  "channel_net_profit_by_type",
    6:  "state_customers_above_avg_sales",
    7:  "demographics_avg_quantity_and_price",
    8:  "store_revenue_by_zip_code",
    9:  "warehouse_conditional_avg_sales",
    10: "customer_count_by_market_and_demographics",
    11: "customer_yearly_sales_web_vs_store",
    12: "web_items_revenue_by_category",
    13: "store_sales_by_education_and_state",
    14: "cross_category_item_sales_analysis",
    15: "catalog_sales_by_zip_and_category",
    16: "catalog_orders_by_ship_mode_and_county",
    17: "store_returns_analysis_by_item_and_store",
    18: "catalog_sales_by_gender_and_geography",
    19: "store_brand_sales_by_manager",
    20: "catalog_category_sales_by_month",
    21: "inventory_change_analysis_by_item",
    22: "avg_inventory_by_warehouse_and_item",
    23: "top_customers_cross_channel_purchases",
    24: "store_sales_net_profit_by_color",
    25: "store_catalog_sales_returns_by_item",
    26: "catalog_sales_by_coupon_and_category",
    27: "store_sales_by_education_and_state_b",
    28: "store_sales_by_list_price_range",
    29: "store_returns_duration_analysis",
    30: "customer_returns_by_state_web",
    31: "quarterly_web_store_sales_by_county",
    32: "catalog_excess_discount_revenue",
    33: "top_item_families_by_channel",
    34: "customer_count_by_store_ticket_size",
    35: "customer_demographics_by_state",
    36: "store_gross_margin_by_category",
    37: "item_price_range_and_returns_analysis",
    38: "unique_customers_across_all_channels",
    39: "monthly_inventory_variance_by_warehouse",
    40: "catalog_returns_effect_on_profit",
    41: "item_count_by_size_and_color",
    42: "store_electronics_sales_by_hour",
    43: "store_sales_by_gmt_offset",
    44: "store_top_and_bottom_items_by_revenue",
    45: "web_sales_by_zip_and_category",
    46: "store_sales_city_demographics_analysis",
    47: "store_brand_monthly_sales_ranking",
    48: "store_sales_quantity_by_education",
    49: "catalog_web_returns_net_loss_analysis",
    50: "store_returns_by_seasonal_period",
    51: "web_store_cumulative_sales_revenue",
    52: "store_brand_sales_december_analysis",
    53: "store_item_category_monthly_ranking",
    54: "catalog_web_customers_by_county",
    55: "store_brand_holiday_season_sales",
    56: "store_catalog_web_color_item_sales",
    57: "catalog_call_center_monthly_sales",
    58: "cross_channel_item_sales_comparison",
    59: "weekly_store_sales_by_day",
    60: "store_catalog_web_category_sales",
    61: "store_promotional_sales_ratio",
    62: "web_orders_pending_by_ship_time",
    63: "store_item_category_monthly_sales",
    64: "store_sales_customer_history_analysis",
    65: "store_item_revenue_vs_category_avg",
    66: "catalog_web_shipping_revenue_by_month",
    67: "store_item_quarterly_sales_ranking",
    68: "store_sales_by_city_demographics",
    69: "customer_channel_preference_by_geography",
    70: "store_sales_state_ranking",
    71: "store_catalog_web_item_hourly_revenue",
    72: "catalog_returns_by_warehouse_and_item",
    73: "store_customers_by_ticket_size_and_county",
    74: "customer_yearly_web_vs_store_sales",
    75: "item_return_to_sales_ratio_by_channel",
    76: "channel_sales_by_return_reason",
    77: "store_catalog_web_channel_profit_summary",
    78: "channel_sales_return_comparison",
    79: "top_store_customers_by_city",
    80: "channel_net_profit_comparison",
    81: "catalog_customer_returns_by_state",
    82: "high_inventory_items_by_category",
    83: "store_returns_by_reason_and_category",
    84: "customers_with_large_return_amounts",
    85: "web_returns_by_reason_and_demographics",
    86: "web_cumulative_sales_by_category",
    87: "customers_only_in_web_channel",
    88: "store_sales_count_by_hour_of_day",
    89: "store_sales_by_category_and_month",
    90: "web_to_store_sales_ratio_by_hour",
    91: "catalog_returns_by_call_center",
    92: "web_items_excess_discount_revenue",
    93: "store_returns_lost_sales_analysis",
    94: "web_orders_by_ship_date",
    95: "web_returns_by_state_and_reason",
    96: "store_sales_count_by_time_of_day",
    97: "exclusive_catalog_web_customers",
    98: "store_items_by_category_and_date",
    99: "catalog_orders_by_warehouse_and_ship_mode",
}

descript_str = ""
dst_md_file = "/home/ruiying/ParallelAgents/tasks_scripts/tpcds/sf1.0/nl_queries_matched.md"

for file in query_nl_files:
    with open(os.path.join(query_nl_folder, file), "r") as f:
        content = f.read()
        query_id = int(file.split(".")[0])
        query_name = QUERY_TABLE_NAMES[query_id]
        descript_str += f"## materialized_{query_name}\n\n"
        descript_str += content + "\n\n"

with open(dst_md_file, "w") as f:
    f.write(descript_str)