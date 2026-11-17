import duckdb
from activity_config import activities

roles = ["customer", "item", "transaction"]
returns = {"sr", "cr", "wr"}
first_order = ["ss", "cs", "ws"]
rest_order = ["sr", "cr", "wr", "ss", "cs", "ws"]
candidates = []
for a_name in first_order:
    a = activities[a_name]
    for b_name in rest_order:
        b = activities[b_name]
        for c_name in rest_order:
            c = activities[c_name]
            if not ({a_name, b_name, c_name} & returns):
                continue
            for role1 in roles:
                if role1 not in a["roles"] or role1 not in b["roles"]:
                    continue
                for role2 in roles:
                    if role2 not in b["roles"] or role2 not in c["roles"]:
                        continue
                    for ac in a["roles"][role1]:
                        for bc1 in b["roles"][role1]:
                            for bc2 in b["roles"][role2]:
                                for cc in c["roles"][role2]:
                                    label = f"{a_name}>{b_name}>{c_name}:{ac}={bc1};{bc2}={cc}"
                                    candidates.append(f"""
SELECT DISTINCT e1.{a['customer']} customer_sk FROM {a['table']} e1
WHERE EXISTS(SELECT 1 FROM {b['table']} e2 WHERE e1.{ac}=e2.{bc1} AND e1.{a['date']}<e2.{b['date']}
 AND EXISTS(SELECT 1 FROM {c['table']} e3 WHERE e2.{bc2}=e3.{cc} AND e2.{b['date']}<e3.{c['date']}))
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
    top_k=0.01,
    order_by=[("matched_negative", "asc"), ("coverage", "desc"), ("purity", "desc")],
)
