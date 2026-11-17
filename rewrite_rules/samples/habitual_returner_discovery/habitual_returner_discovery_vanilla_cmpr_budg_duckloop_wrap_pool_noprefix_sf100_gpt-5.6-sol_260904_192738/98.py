import duckdb
from activity_config import activities

measures = {
    "ss": [
        "ss_quantity",
        "ss_wholesale_cost",
        "ss_list_price",
        "ss_sales_price",
        "ss_ext_discount_amt",
        "ss_ext_sales_price",
        "ss_ext_wholesale_cost",
        "ss_ext_list_price",
        "ss_ext_tax",
        "ss_coupon_amt",
        "ss_net_paid",
        "ss_net_paid_inc_tax",
        "ss_net_profit",
    ],
    "sr": [
        "sr_return_quantity",
        "sr_return_amt",
        "sr_return_tax",
        "sr_return_amt_inc_tax",
        "sr_fee",
        "sr_return_ship_cost",
        "sr_refunded_cash",
        "sr_reversed_charge",
        "sr_store_credit",
        "sr_net_loss",
    ],
    "cs": [
        "cs_quantity",
        "cs_wholesale_cost",
        "cs_list_price",
        "cs_sales_price",
        "cs_ext_discount_amt",
        "cs_ext_sales_price",
        "cs_ext_wholesale_cost",
        "cs_ext_list_price",
        "cs_ext_tax",
        "cs_coupon_amt",
        "cs_ext_ship_cost",
        "cs_net_paid",
        "cs_net_paid_inc_tax",
        "cs_net_paid_inc_ship",
        "cs_net_paid_inc_ship_tax",
        "cs_net_profit",
    ],
    "cr": [
        "cr_return_quantity",
        "cr_return_amount",
        "cr_return_tax",
        "cr_return_amt_inc_tax",
        "cr_fee",
        "cr_return_ship_cost",
        "cr_refunded_cash",
        "cr_reversed_charge",
        "cr_store_credit",
        "cr_net_loss",
    ],
    "ws": [
        "ws_quantity",
        "ws_wholesale_cost",
        "ws_list_price",
        "ws_sales_price",
        "ws_ext_discount_amt",
        "ws_ext_sales_price",
        "ws_ext_wholesale_cost",
        "ws_ext_list_price",
        "ws_ext_tax",
        "ws_coupon_amt",
        "ws_ext_ship_cost",
        "ws_net_paid",
        "ws_net_paid_inc_tax",
        "ws_net_paid_inc_ship",
        "ws_net_paid_inc_ship_tax",
        "ws_net_profit",
    ],
    "wr": [
        "wr_return_quantity",
        "wr_return_amt",
        "wr_return_tax",
        "wr_return_amt_inc_tax",
        "wr_fee",
        "wr_return_ship_cost",
        "wr_refunded_cash",
        "wr_reversed_charge",
        "wr_account_credit",
        "wr_net_loss",
    ],
}
candidates = []
for left_name, left in activities.items():
    for right_name, right in activities.items():
        for left_col in measures[left_name]:
            for right_col in measures[right_name]:
                # Keep integer quantities with quantities, decimals with decimals.
                if ("quantity" in left_col) != ("quantity" in right_col):
                    continue
                label = f"{left_name}>{right_name}:{left_col}={right_col}"
                candidates.append(f"""
SELECT DISTINCT e1.{left['customer']} AS customer_sk FROM {left['table']} e1
WHERE EXISTS (SELECT 1 FROM {right['table']} e2
 WHERE e1.{left_col}=e2.{right_col} AND e1.{left['date']}<e2.{right['date']})
/* {label} */
""")
con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop(
    """
WITH matched AS ({pattern})
SELECT count(*) FILTER(WHERE habitual_returner=1) matched_positive,
 count(*) FILTER(WHERE habitual_returner=0) matched_negative,count(*) matched_total,
 count(*) FILTER(WHERE habitual_returner=1)::DOUBLE/(SELECT count(*) FROM habitual_returner_labels WHERE habitual_returner=1) coverage,
 avg(habitual_returner)::DOUBLE purity
FROM matched JOIN habitual_returner_labels USING(customer_sk)
""",
    pattern=candidates,
    top_k=0.01,
    order_by=[("matched_negative", "asc"), ("coverage", "desc"), ("purity", "desc")],
)
