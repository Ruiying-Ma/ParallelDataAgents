"""Adapted from fd1_sf1_stress_testing_260508_1428/test_script.py.

Uses duckloop.LoopConnection.search_attributes in place of
duckloop_fd.search_determinant_attributes.  The output schema is kept
identical so downstream logic (filtering, sorting, display) is unchanged.
"""
import sys
import itertools
sys.path.insert(0, '/home/ruiying/ParallelAgents/duckloop')
import duckloop as duckdb
import logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

con = duckdb.connect('/home/ruiying/ParallelAgents/tasks_scripts/tpcds/sf10.0/tpcds_fd1.duckdb', read_only=True, memory_limit='4GB', threads=4)

# Materialize joined data once
src = """
SELECT
    ss.ss_unknown,
    c.c_email_address,
    c.c_birth_year,
    c.c_birth_country,
    i.i_product_name,
    i.i_item_desc,
    cd.cd_gender, cd.cd_marital_status, cd.cd_education_status,
    cd.cd_purchase_estimate, cd.cd_credit_rating,
    cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count
FROM store_sales ss
LEFT JOIN customer c ON ss.ss_customer_sk = c.c_customer_sk
LEFT JOIN item i ON ss.ss_item_sk = i.i_item_sk
LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk = cd.cd_demo_sk
"""

cdemo_attrs = [
    'cd_gender', 'cd_marital_status', 'cd_education_status',
    'cd_purchase_estimate', 'cd_credit_rating',
    'cd_dep_count', 'cd_dep_employed_count', 'cd_dep_college_count'
]

# Try (c_birth_year + i_product_name + cdemo subsets)
candidates = []
for cust_attr in [['c_email_address'], ['c_birth_year']]:
    for k_keep in range(0, len(cdemo_attrs) + 1):
        for combo_keep in itertools.combinations(cdemo_attrs, k_keep):
            cset = cust_attr + ['i_product_name'] + list(combo_keep)
            candidates.append(cset)


print(f"Total candidates: {len(candidates)}")

# inner_metrics: per-group row count, referenced by extra_metrics below.
# extra_metrics: reproduce all numeric columns from search_determinant_attributes.
logging.info("Running search_attributes with candidates...")
df = con.search_attributes(
    source=src,
    target='ss_unknown',
    cols=candidates,
    inner_metrics="COUNT(*) AS n_rows",
    extra_metrics=
    """
    COUNT(*)                                                              AS total_groups,
    array_length(string_split(determinant_cols, ', '))                   AS n_attrs
    """,
    # """
    #     SUM(CASE WHEN ndv > 1 THEN 1 ELSE 0 END)                           AS violations,
    #     SUM(CASE WHEN ndv <= 1 THEN 1 ELSE 0 END)                          AS clean_groups,
    #     COUNT(*)                                                              AS total_groups,
    #     MAX(ndv)                                                              AS max_d,
    #     AVG(ndv)                                                              AS avg_d,
    #     SUM(CASE WHEN ndv > 1 THEN n_rows ELSE 0 END)                      AS n_violation_rows,
    #     SUM(CASE WHEN ndv <= 1 THEN n_rows ELSE 0 END)                     AS n_clean_rows,
    #     SUM(n_rows)                                                           AS total_rows,
    #     SUM(CASE WHEN ndv > 1 THEN 1    ELSE 0 END) * 1.0
    #         / NULLIF(COUNT(*), 0)                                             AS violation_rate,
    #     SUM(CASE WHEN ndv > 1 THEN n_rows ELSE 0 END) * 1.0
    #         / NULLIF(SUM(n_rows), 0)                                         AS row_violation_rate,
    #     array_length(string_split(determinant_cols, ', '))                   AS n_attrs
    # """,
    suffix="""
        WHERE violates_fd = FALSE
        ORDER BY n_attrs
        LIMIT 15
    """,
)
logging.info("Done.")

# df = df[df['violates_fd'] == False].copy()
# df.sort_values(by=['n_attrs'], inplace=True)
df = df.rename(columns={"determinant_cols": "attr_set"})
df.to_csv("test_script_result.csv", index=False)

print("\nTop 0-viol sets:")
print(df[['attr_set', 'n_attrs', 'total_groups']].to_string())
print(f"\nMin attrs: {df['n_attrs'].min()}")
