import itertools
import os

import duckloop as duckdb


cols = [f"c{i}" for i in range(40)]
combos = [
    (
        f"'{'+'.join(group)}' AS combo, "
        f"avg(({'+'.join(group)})::DOUBLE) AS score, "
        "count(*) AS n"
    )
    for group in itertools.combinations(cols, 4)
]

print(f"pid={os.getpid()} queries={len(combos)}", flush=True)

con = duckdb.connect(
    "db.duckdb",
    read_only=True,
    memory_limit="8GB",
    threads=4,
)

con.loop(
    "SELECT {projection} FROM t",
    prefix="t",
    projection=combos,
    order_by=[("score", "desc")],
    top_k=0.001,
)
