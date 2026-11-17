import itertools
import sys

import duckloop as duckdb


cols = [f"c{i}" for i in range(40)]


def projection(combo):
    label = ",".join(combo)
    weighted = " + ".join(f"{i + 1} * {col}" for i, col in enumerate(combo))
    return (
        f"'{label}' AS cols, "
        "count(*) AS n, "
        f"avg((({weighted} + r.i) % 9973)::DOUBLE) AS score"
    )


projections = [projection(combo) for combo in itertools.combinations(cols, 4)]

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="4GB", threads=4)

try:
    df = con.loop(
        "SELECT {projection} FROM data CROSS JOIN range(30) AS r(i)",
        prefix="WITH data AS (SELECT * FROM t)",
        projection=projections,
        order_by=[("score", "desc"), ("n", "desc")],
        top_k=0.01,
    )
except KeyboardInterrupt as exc:
    print(f"Stopped sweep: {exc}", flush=True)
    sys.exit(130)

print(df, flush=True)
