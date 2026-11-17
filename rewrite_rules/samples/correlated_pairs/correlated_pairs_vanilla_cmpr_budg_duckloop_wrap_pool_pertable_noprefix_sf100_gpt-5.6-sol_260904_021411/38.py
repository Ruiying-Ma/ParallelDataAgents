import duckdb

c = []
add = lambda lt, rt, on, lc, rc: [
    c.append(f"(SELECT {x} AS x, {y} AS y FROM {lt} JOIN {rt} ON {on})")
    for x in lc
    for y in rc
]
sales = {
    "pos_transaction s": (
        [
            "s.ptx_quantity",
            "s.ptx_wholesale_cost",
            "s.ptx_sales_price",
            "s.ptx_coupon_amt",
            "s.ptx_extended_warranty_months",
        ],
        "s.ptx_item_sk",
    ),
    "mail_order s": (
        [
            "s.mor_quantity",
            "s.mor_wholesale_cost",
            "s.mor_sales_price",
            "s.mor_coupon_amt",
        ],
        "s.mor_item_sk",
    ),
    "online_order s": (
        [
            "s.onl_quantity",
            "s.onl_wholesale_cost",
            "s.onl_sales_price",
            "s.onl_coupon_amt",
        ],
        "s.onl_item_sk",
    ),
    "pos_return s": (
        [
            "s.prt_return_quantity",
            "s.prt_fee",
            "s.prt_return_ship_cost",
            "s.prt_refunded_cash",
            "s.prt_reversed_charge",
            "s.prt_store_credit",
        ],
        "s.prt_item_sk",
    ),
    "mail_return s": (
        [
            "s.mrt_return_quantity",
            "s.mrt_fee",
            "s.mrt_return_ship_cost",
            "s.mrt_refunded_cash",
            "s.mrt_reversed_charge",
            "s.mrt_store_credit",
        ],
        "s.mrt_item_sk",
    ),
    "online_return s": (
        [
            "s.ort_return_quantity",
            "s.ort_fee",
            "s.ort_return_ship_cost",
            "s.ort_refunded_cash",
            "s.ort_reversed_charge",
            "s.ort_account_credit",
        ],
        "s.ort_item_sk",
    ),
}
[
    add("product p", t, f"p.prd_item_sk = {key}", ["p.prd_current_price"], measures)
    for t, (measures, key) in sales.items()
]
add(
    "pos_transaction o",
    "pos_return r",
    "o.ptx_item_sk=r.prt_item_sk AND o.ptx_ticket_number=r.prt_ticket_number",
    [
        "o.ptx_quantity",
        "o.ptx_wholesale_cost",
        "o.ptx_sales_price",
        "o.ptx_coupon_amt",
        "o.ptx_extended_warranty_months",
    ],
    [
        "r.prt_return_quantity",
        "r.prt_fee",
        "r.prt_return_ship_cost",
        "r.prt_refunded_cash",
        "r.prt_reversed_charge",
        "r.prt_store_credit",
    ],
)
add(
    "mail_order o",
    "mail_return r",
    "o.mor_item_sk=r.mrt_item_sk AND o.mor_order_number=r.mrt_order_number",
    ["o.mor_quantity", "o.mor_wholesale_cost", "o.mor_sales_price", "o.mor_coupon_amt"],
    [
        "r.mrt_return_quantity",
        "r.mrt_fee",
        "r.mrt_return_ship_cost",
        "r.mrt_refunded_cash",
        "r.mrt_reversed_charge",
        "r.mrt_store_credit",
    ],
)
add(
    "online_order o",
    "online_return r",
    "o.onl_item_sk=r.ort_item_sk AND o.onl_order_number=r.ort_order_number",
    ["o.onl_quantity", "o.onl_wholesale_cost", "o.onl_sales_price", "o.onl_coupon_amt"],
    [
        "r.ort_return_quantity",
        "r.ort_fee",
        "r.ort_return_ship_cost",
        "r.ort_refunded_cash",
        "r.ort_reversed_charge",
        "r.ort_account_credit",
    ],
)
add(
    "outlet d",
    "pos_transaction f",
    "d.out_store_sk=f.ptx_store_sk",
    [
        "d.out_number_employees",
        "d.out_floor_space",
        "d.out_gmt_offset",
        "d.out_tax_percentage",
    ],
    [
        "f.ptx_quantity",
        "f.ptx_wholesale_cost",
        "f.ptx_sales_price",
        "f.ptx_coupon_amt",
        "f.ptx_extended_warranty_months",
    ],
)
add(
    "support_center d",
    "mail_order f",
    "d.sup_call_center_sk=f.mor_call_center_sk",
    ["d.sup_employees", "d.sup_sq_ft", "d.sup_gmt_offset", "d.sup_tax_percentage"],
    ["f.mor_quantity", "f.mor_wholesale_cost", "f.mor_sales_price", "f.mor_coupon_amt"],
)
add(
    "depot d",
    "mail_order f",
    "d.dep_warehouse_sk=f.mor_warehouse_sk",
    ["d.dep_warehouse_sq_ft", "d.dep_gmt_offset"],
    ["f.mor_quantity", "f.mor_wholesale_cost", "f.mor_sales_price", "f.mor_coupon_amt"],
)
add(
    "depot d",
    "online_order f",
    "d.dep_warehouse_sk=f.onl_warehouse_sk",
    ["d.dep_warehouse_sq_ft", "d.dep_gmt_offset"],
    ["f.onl_quantity", "f.onl_wholesale_cost", "f.onl_sales_price", "f.onl_coupon_amt"],
)
add(
    "depot d",
    "stock_level f",
    "d.dep_warehouse_sk=f.stk_warehouse_sk",
    ["d.dep_warehouse_sq_ft", "d.dep_gmt_offset"],
    ["f.stk_quantity_on_hand"],
)
add(
    "campaign d",
    "pos_transaction f",
    "d.cmp_promo_sk=f.ptx_promo_sk",
    ["d.cmp_cost", "d.cmp_response_target"],
    [
        "f.ptx_quantity",
        "f.ptx_wholesale_cost",
        "f.ptx_sales_price",
        "f.ptx_coupon_amt",
        "f.ptx_extended_warranty_months",
    ],
)
add(
    "campaign d",
    "mail_order f",
    "d.cmp_promo_sk=f.mor_promo_sk",
    ["d.cmp_cost", "d.cmp_response_target"],
    ["f.mor_quantity", "f.mor_wholesale_cost", "f.mor_sales_price", "f.mor_coupon_amt"],
)
add(
    "campaign d",
    "online_order f",
    "d.cmp_promo_sk=f.onl_promo_sk",
    ["d.cmp_cost", "d.cmp_response_target"],
    ["f.onl_quantity", "f.onl_wholesale_cost", "f.onl_sales_price", "f.onl_coupon_amt"],
)
add(
    "site_page d",
    "online_order f",
    "d.spg_web_page_sk=f.onl_web_page_sk",
    ["d.spg_char_count", "d.spg_image_count", "d.spg_max_ad_count"],
    ["f.onl_quantity", "f.onl_wholesale_cost", "f.onl_sales_price", "f.onl_coupon_amt"],
)
add(
    "client_profile d",
    "pos_transaction f",
    "d.prf_demo_sk=f.ptx_cdemo_sk",
    [
        "d.prf_purchase_estimate",
        "d.prf_dep_count",
        "d.prf_dep_employed_count",
        "d.prf_dep_college_count",
    ],
    [
        "f.ptx_quantity",
        "f.ptx_wholesale_cost",
        "f.ptx_sales_price",
        "f.ptx_coupon_amt",
        "f.ptx_extended_warranty_months",
    ],
)
add(
    "client_profile d",
    "mail_order f",
    "d.prf_demo_sk=f.mor_bill_cdemo_sk",
    [
        "d.prf_purchase_estimate",
        "d.prf_dep_count",
        "d.prf_dep_employed_count",
        "d.prf_dep_college_count",
    ],
    ["f.mor_quantity", "f.mor_wholesale_cost", "f.mor_sales_price", "f.mor_coupon_amt"],
)
add(
    "client_profile d",
    "online_order f",
    "d.prf_demo_sk=f.onl_bill_cdemo_sk",
    [
        "d.prf_purchase_estimate",
        "d.prf_dep_count",
        "d.prf_dep_employed_count",
        "d.prf_dep_college_count",
    ],
    ["f.onl_quantity", "f.onl_wholesale_cost", "f.onl_sales_price", "f.onl_coupon_amt"],
)
add(
    "household_profile d",
    "pos_transaction f",
    "d.hh_demo_sk=f.ptx_hdemo_sk",
    ["d.hh_dep_count", "d.hh_vehicle_count"],
    [
        "f.ptx_quantity",
        "f.ptx_wholesale_cost",
        "f.ptx_sales_price",
        "f.ptx_coupon_amt",
        "f.ptx_extended_warranty_months",
    ],
)
add(
    "household_profile d",
    "mail_order f",
    "d.hh_demo_sk=f.mor_bill_hdemo_sk",
    ["d.hh_dep_count", "d.hh_vehicle_count"],
    ["f.mor_quantity", "f.mor_wholesale_cost", "f.mor_sales_price", "f.mor_coupon_amt"],
)
add(
    "household_profile d",
    "online_order f",
    "d.hh_demo_sk=f.onl_bill_hdemo_sk",
    ["d.hh_dep_count", "d.hh_vehicle_count"],
    ["f.onl_quantity", "f.onl_wholesale_cost", "f.onl_sales_price", "f.onl_coupon_amt"],
)
con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)
con.loop(
    "SELECT count(*) FILTER (WHERE x IS NOT NULL AND y IS NOT NULL) AS n_pairs, abs(corr(x,y) FILTER (WHERE x IS NOT NULL AND y IS NOT NULL)) AS abs_pearson FROM {candidate} AS v",
    candidate=c,
    top_k=0.05,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)
