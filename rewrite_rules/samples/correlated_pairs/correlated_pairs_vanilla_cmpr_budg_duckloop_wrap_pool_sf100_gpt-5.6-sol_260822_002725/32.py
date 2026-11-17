import duckdb

sales = {
    "mail_order": (
        "mor",
        "mor_item_sk",
        "mor_promo_sk",
        "mor_bill_cdemo_sk",
        "mor_bill_hdemo_sk",
        ["mor_quantity", "mor_wholesale_cost", "mor_sales_price", "mor_coupon_amt"],
    ),
    "online_order": (
        "onl",
        "onl_item_sk",
        "onl_promo_sk",
        "onl_bill_cdemo_sk",
        "onl_bill_hdemo_sk",
        ["onl_quantity", "onl_wholesale_cost", "onl_sales_price", "onl_coupon_amt"],
    ),
    "pos_transaction": (
        "ptx",
        "ptx_item_sk",
        "ptx_promo_sk",
        "ptx_cdemo_sk",
        "ptx_hdemo_sk",
        [
            "ptx_quantity",
            "ptx_wholesale_cost",
            "ptx_sales_price",
            "ptx_coupon_amt",
            "ptx_extended_warranty_months",
        ],
    ),
}

candidate_sql = []
for table, (
    _,
    item_key,
    promo_key,
    profile_key,
    household_key,
    measures,
) in sales.items():
    candidate_sql.extend(
        f"s.{measure}::DOUBLE AS x, p.prd_current_price::DOUBLE AS y FROM {table} s JOIN product p ON s.{item_key} = p.prd_item_sk"
        for measure in measures
    )
    candidate_sql.extend(
        f"s.{measure}::DOUBLE AS x, c.{campaign_measure}::DOUBLE AS y FROM {table} s JOIN campaign c ON s.{promo_key} = c.cmp_promo_sk"
        for measure in measures
        for campaign_measure in ["cmp_cost", "cmp_response_target"]
    )
    candidate_sql.extend(
        f"s.{measure}::DOUBLE AS x, d.{profile_measure}::DOUBLE AS y FROM {table} s JOIN client_profile d ON s.{profile_key} = d.prf_demo_sk"
        for measure in measures
        for profile_measure in [
            "prf_purchase_estimate",
            "prf_dep_count",
            "prf_dep_employed_count",
            "prf_dep_college_count",
        ]
    )
    candidate_sql.extend(
        f"s.{measure}::DOUBLE AS x, h.{household_measure}::DOUBLE AS y FROM {table} s JOIN household_profile h ON s.{household_key} = h.hh_demo_sk"
        for measure in measures
        for household_measure in ["hh_dep_count", "hh_vehicle_count"]
    )

candidate_sql.extend(
    f"s.{measure}::DOUBLE AS x, o.{outlet_measure}::DOUBLE AS y FROM pos_transaction s JOIN outlet o ON s.ptx_store_sk = o.out_store_sk"
    for measure in sales["pos_transaction"][5]
    for outlet_measure in [
        "out_number_employees",
        "out_floor_space",
        "out_tax_percentage",
    ]
)

return_joins = [
    (
        "mail_order",
        "mail_return",
        "mor",
        "mrt",
        "mor_order_number = r.mrt_order_number AND s.mor_item_sk = r.mrt_item_sk",
        [
            "mrt_return_quantity",
            "mrt_fee",
            "mrt_return_ship_cost",
            "mrt_refunded_cash",
            "mrt_reversed_charge",
            "mrt_store_credit",
        ],
    ),
    (
        "online_order",
        "online_return",
        "onl",
        "ort",
        "onl_order_number = r.ort_order_number AND s.onl_item_sk = r.ort_item_sk",
        [
            "ort_return_quantity",
            "ort_fee",
            "ort_return_ship_cost",
            "ort_refunded_cash",
            "ort_reversed_charge",
            "ort_account_credit",
        ],
    ),
    (
        "pos_transaction",
        "pos_return",
        "ptx",
        "prt",
        "ptx_ticket_number = r.prt_ticket_number AND s.ptx_item_sk = r.prt_item_sk",
        [
            "prt_return_quantity",
            "prt_fee",
            "prt_return_ship_cost",
            "prt_refunded_cash",
            "prt_reversed_charge",
            "prt_store_credit",
        ],
    ),
]
for (
    sales_table,
    return_table,
    sales_prefix,
    _,
    predicate,
    return_measures,
) in return_joins:
    sales_measures = sales[sales_table][5]
    candidate_sql.extend(
        f"s.{sales_measure}::DOUBLE AS x, r.{return_measure}::DOUBLE AS y FROM {sales_table} s JOIN {return_table} r ON s.{predicate}"
        for sales_measure in sales_measures
        for return_measure in return_measures
    )

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)
con.loop(
    """
    SELECT count(*) AS n_pairs, abs(corr(x, y)) AS abs_pearson
    FROM (SELECT {candidate_sql}) q
    WHERE x IS NOT NULL AND y IS NOT NULL
    """,
    candidate_sql=candidate_sql,
    top_k=0.05,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)
