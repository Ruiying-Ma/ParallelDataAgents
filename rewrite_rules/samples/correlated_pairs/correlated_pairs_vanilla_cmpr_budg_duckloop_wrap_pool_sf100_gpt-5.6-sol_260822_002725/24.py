import itertools
import duckdb

groups = {
    "mail_order": [
        "mor_quantity",
        "mor_wholesale_cost",
        "mor_sales_price",
        "mor_coupon_amt",
    ],
    "online_order": [
        "onl_quantity",
        "onl_wholesale_cost",
        "onl_sales_price",
        "onl_coupon_amt",
    ],
    "pos_transaction": [
        "ptx_quantity",
        "ptx_wholesale_cost",
        "ptx_sales_price",
        "ptx_coupon_amt",
        "ptx_extended_warranty_months",
    ],
    "mail_return": [
        "mrt_return_quantity",
        "mrt_fee",
        "mrt_return_ship_cost",
        "mrt_refunded_cash",
        "mrt_reversed_charge",
        "mrt_store_credit",
    ],
    "online_return": [
        "ort_return_quantity",
        "ort_fee",
        "ort_return_ship_cost",
        "ort_refunded_cash",
        "ort_reversed_charge",
        "ort_account_credit",
    ],
    "pos_return": [
        "prt_return_quantity",
        "prt_fee",
        "prt_return_ship_cost",
        "prt_refunded_cash",
        "prt_reversed_charge",
        "prt_store_credit",
    ],
    "client_profile": [
        "prf_purchase_estimate",
        "prf_dep_count",
        "prf_dep_employed_count",
        "prf_dep_college_count",
    ],
    "site_page": ["spg_char_count", "spg_image_count", "spg_max_ad_count"],
}

candidate_sql = [
    f"{left}::DOUBLE AS x, {right}::DOUBLE AS y FROM {table}"
    for table, columns in groups.items()
    for left, right in itertools.combinations(columns, 2)
]

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)
con.loop(
    """
    SELECT count(*) AS n_pairs, abs(corr(x, y)) AS abs_pearson
    FROM (SELECT {candidate_sql}) s
    WHERE x IS NOT NULL AND y IS NOT NULL
    """,
    candidate_sql=candidate_sql,
    top_k=0.1,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)
