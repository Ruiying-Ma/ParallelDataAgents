import duckdb
from activity_config import activities

G = {
    "ss": {
        "qty": ["ss_quantity"],
        "tax": ["ss_ext_tax"],
        "amount": [
            "ss_sales_price",
            "ss_ext_sales_price",
            "ss_net_paid",
            "ss_net_paid_inc_tax",
        ],
        "cost": ["ss_wholesale_cost", "ss_ext_wholesale_cost", "ss_net_profit"],
        "ship": [],
        "credit": ["ss_coupon_amt", "ss_ext_discount_amt"],
    },
    "sr": {
        "qty": ["sr_return_quantity"],
        "tax": ["sr_return_tax"],
        "amount": ["sr_return_amt", "sr_return_amt_inc_tax", "sr_refunded_cash"],
        "cost": ["sr_net_loss"],
        "ship": ["sr_return_ship_cost", "sr_fee"],
        "credit": ["sr_reversed_charge", "sr_store_credit"],
    },
    "cs": {
        "qty": ["cs_quantity"],
        "tax": ["cs_ext_tax"],
        "amount": [
            "cs_sales_price",
            "cs_ext_sales_price",
            "cs_net_paid",
            "cs_net_paid_inc_tax",
            "cs_net_paid_inc_ship",
            "cs_net_paid_inc_ship_tax",
        ],
        "cost": ["cs_wholesale_cost", "cs_ext_wholesale_cost", "cs_net_profit"],
        "ship": ["cs_ext_ship_cost"],
        "credit": ["cs_coupon_amt", "cs_ext_discount_amt"],
    },
    "cr": {
        "qty": ["cr_return_quantity"],
        "tax": ["cr_return_tax"],
        "amount": ["cr_return_amount", "cr_return_amt_inc_tax", "cr_refunded_cash"],
        "cost": ["cr_net_loss"],
        "ship": ["cr_return_ship_cost", "cr_fee"],
        "credit": ["cr_reversed_charge", "cr_store_credit"],
    },
    "ws": {
        "qty": ["ws_quantity"],
        "tax": ["ws_ext_tax"],
        "amount": [
            "ws_sales_price",
            "ws_ext_sales_price",
            "ws_net_paid",
            "ws_net_paid_inc_tax",
            "ws_net_paid_inc_ship",
            "ws_net_paid_inc_ship_tax",
        ],
        "cost": ["ws_wholesale_cost", "ws_ext_wholesale_cost", "ws_net_profit"],
        "ship": ["ws_ext_ship_cost"],
        "credit": ["ws_coupon_amt", "ws_ext_discount_amt"],
    },
    "wr": {
        "qty": ["wr_return_quantity"],
        "tax": ["wr_return_tax"],
        "amount": ["wr_return_amt", "wr_return_amt_inc_tax", "wr_refunded_cash"],
        "cost": ["wr_net_loss"],
        "ship": ["wr_return_ship_cost", "wr_fee"],
        "credit": ["wr_reversed_charge", "wr_account_credit"],
    },
}
order = ["cr", "sr", "wr", "cs", "ss", "ws"]
returns = {"cr", "sr", "wr"}
candidates = []
for left_name in order:
    left = activities[left_name]
    for right_name in order:
        if left_name not in returns and right_name not in returns:
            continue
        right = activities[right_name]
        for group in G[left_name]:
            for left_col in G[left_name][group]:
                for right_col in G[right_name][group]:
                    label = f"{left_name}>{right_name}:{left_col}={right_col}"
                    candidates.append(f"""
SELECT DISTINCT e1.{left['customer']} customer_sk FROM {left['table']} e1
WHERE EXISTS(SELECT 1 FROM {right['table']} e2 WHERE e1.{left_col}=e2.{right_col} AND e1.{left['date']}<e2.{right['date']})
/* {label} */
""")
con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop(
    """
WITH matched AS ({pattern}) SELECT count(*) FILTER(WHERE habitual_returner=1) matched_positive,
count(*) FILTER(WHERE habitual_returner=0) matched_negative,count(*) matched_total,
count(*) FILTER(WHERE habitual_returner=1)::DOUBLE/(SELECT count(*) FROM habitual_returner_labels WHERE habitual_returner=1) coverage,
avg(habitual_returner)::DOUBLE purity FROM matched JOIN habitual_returner_labels USING(customer_sk)
""",
    pattern=candidates,
    top_k=0.03,
    order_by=[("matched_negative", "asc"), ("coverage", "desc"), ("purity", "desc")],
)
