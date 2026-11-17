import duckdb, itertools

cols = {
    "campaign": ["cmp_cost", "cmp_response_target"],
    "client_profile": [
        "prf_purchase_estimate",
        "prf_dep_count",
        "prf_dep_employed_count",
        "prf_dep_college_count",
    ],
    "depot": ["dep_warehouse_sq_ft", "dep_gmt_offset"],
    "household_profile": ["hh_dep_count", "hh_vehicle_count"],
    "mail_order": [
        "mor_quantity",
        "mor_wholesale_cost",
        "mor_sales_price",
        "mor_coupon_amt",
    ],
    "mail_return": [
        "mrt_return_quantity",
        "mrt_fee",
        "mrt_return_ship_cost",
        "mrt_refunded_cash",
        "mrt_reversed_charge",
        "mrt_store_credit",
    ],
    "online_order": [
        "onl_quantity",
        "onl_wholesale_cost",
        "onl_sales_price",
        "onl_coupon_amt",
    ],
    "online_return": [
        "ort_return_quantity",
        "ort_fee",
        "ort_return_ship_cost",
        "ort_refunded_cash",
        "ort_reversed_charge",
        "ort_account_credit",
    ],
    "outlet": [
        "out_number_employees",
        "out_floor_space",
        "out_gmt_offset",
        "out_tax_percentage",
    ],
    "pos_return": [
        "prt_return_quantity",
        "prt_fee",
        "prt_return_ship_cost",
        "prt_refunded_cash",
        "prt_reversed_charge",
        "prt_store_credit",
    ],
    "pos_transaction": [
        "ptx_quantity",
        "ptx_wholesale_cost",
        "ptx_sales_price",
        "ptx_coupon_amt",
        "ptx_extended_warranty_months",
    ],
    "site_page": ["spg_char_count", "spg_image_count", "spg_max_ad_count"],
    "support_center": [
        "sup_employees",
        "sup_sq_ft",
        "sup_gmt_offset",
        "sup_tax_percentage",
    ],
    "web_property": ["wpr_gmt_offset", "wpr_tax_percentage"],
}

candidates = [
    f"(SELECT {x} AS x, {y} AS y FROM {t})"
    for t, cs in cols.items()
    for x, y in itertools.combinations(cs, 2)
]


con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)

con.loop(
    "SELECT count(*) FILTER (WHERE x IS NOT NULL AND y IS NOT NULL) AS n_pairs, abs(corr(x,y) FILTER (WHERE x IS NOT NULL AND y IS NOT NULL)) AS abs_pearson FROM {candidate} AS v",
    candidate=candidates,
    top_k=0.12,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)
