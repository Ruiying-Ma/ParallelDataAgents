import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='6GB', threads=6)

sources = ['client_profile', 'household_profile', 'campaign', 'site_page', 'outlet', 'support_center', 'pos_transaction']
valid_counts = {
    'client_profile': 4,
    'household_profile': 2,
    'campaign': 2,
    'site_page': 3,
    'outlet': 3,
    'support_center': 3,
    'pos_transaction': 5,
}
columns = ['m1', 'm2', 'm3', 'm4', 'm5']

prefix = """
WITH measures AS (
    SELECT 'client_profile' AS source,
           prf_purchase_estimate::DOUBLE AS m1,
           prf_dep_count::DOUBLE AS m2,
           prf_dep_employed_count::DOUBLE AS m3,
           prf_dep_college_count::DOUBLE AS m4,
           NULL::DOUBLE AS m5
    FROM client_profile
    UNION ALL
    SELECT 'household_profile', hh_dep_count::DOUBLE, hh_vehicle_count::DOUBLE,
           NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE
    FROM household_profile
    UNION ALL
    SELECT 'campaign', cmp_cost::DOUBLE, cmp_response_target::DOUBLE,
           NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE
    FROM campaign
    UNION ALL
    SELECT 'site_page', spg_char_count::DOUBLE, spg_image_count::DOUBLE,
           spg_max_ad_count::DOUBLE, NULL::DOUBLE, NULL::DOUBLE
    FROM site_page
    UNION ALL
    SELECT 'outlet', out_number_employees::DOUBLE, out_floor_space::DOUBLE,
           out_tax_percentage::DOUBLE, NULL::DOUBLE, NULL::DOUBLE
    FROM outlet
    UNION ALL
    SELECT 'support_center', sup_employees::DOUBLE, sup_sq_ft::DOUBLE,
           sup_tax_percentage::DOUBLE, NULL::DOUBLE, NULL::DOUBLE
    FROM support_center
    UNION ALL
    SELECT 'pos_transaction', ptx_quantity::DOUBLE, ptx_wholesale_cost::DOUBLE,
           ptx_sales_price::DOUBLE, ptx_coupon_amt::DOUBLE,
           ptx_extended_warranty_months::DOUBLE
    FROM pos_transaction
)
"""

def keep(source, x, y):
    limit = valid_counts[source]
    return int(x[1:]) <= limit and int(y[1:]) <= limit and x < y

con.loop(
    """
    SELECT count(*) AS n_pairs,
           abs(corr({x}, {y})) AS abs_pearson
    FROM measures
    WHERE source = '{source}' AND {x} IS NOT NULL AND {y} IS NOT NULL
    """,
    prefix=prefix,
    source=sources,
    x=columns,
    y=columns,
    where=keep,
    top_k=0.2,
    order_by=[('abs_pearson', 'desc'), ('n_pairs', 'desc')],
)
