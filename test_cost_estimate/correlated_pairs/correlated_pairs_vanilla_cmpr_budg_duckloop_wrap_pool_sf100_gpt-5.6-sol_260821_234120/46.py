import duckdb

con = duckdb.connect(
    "db.duckdb",
    read_only=True,
    memory_limit="8GB",
    threads=8,
)

profile_metrics = [
    "prf_purchase_estimate",
    "prf_dep_count",
    "prf_dep_employed_count",
    "prf_dep_college_count",
]
con.loop(
    """
    SELECT count(*) AS n_pairs,
           abs(corr({x}, {y})) AS abs_pearson
    FROM client_profile
    WHERE {x} IS NOT NULL AND {y} IS NOT NULL
    """,
    prefix="client_profile",
    x=profile_metrics,
    y=profile_metrics,
    where=lambda x, y: profile_metrics.index(x) < profile_metrics.index(y),
    top_k=0.35,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)

page_metrics = ["spg_char_count", "spg_image_count", "spg_max_ad_count"]
con.loop(
    """
    SELECT count(*) AS n_pairs,
           abs(corr({x}, {y})) AS abs_pearson
    FROM site_page
    WHERE {x} IS NOT NULL AND {y} IS NOT NULL
    """,
    prefix="site_page",
    x=page_metrics,
    y=page_metrics,
    where=lambda x, y: page_metrics.index(x) < page_metrics.index(y),
    top_k=0.34,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)
