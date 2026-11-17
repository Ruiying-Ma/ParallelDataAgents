#!/usr/bin/env python3
"""Score a trend_diagnosis subgroup answer.

The answer (``trend_subgroup.sql`` from the agent, or ``ground_truth.sql``) is a
FULL query that EXTENDS trend.sql's ``manufacturer_year_cost`` CTE with whatever
join tables and predicates define the subgroup. Scoring:

    F = trend.sql            (the public trend, unchanged)
    S = the answer           (the subgroup trend)
    C = F - S                (complement, by subtraction at the CTE level)

C is obtained by subtracting the subgroup's per-(manufacturer, year) cnt/s1 from
the full trend's -- valid because the subgroup is a SUBSET of the full population
(any added joins are lossless lookups / non-null filters, never fan-out). This
avoids having to negate a predicate, so it works for answers that add arbitrary
join tables. metric.sql is then run over F / S / C unchanged.

Usage:
    python score.py --db db.duckdb [--answer trend_subgroup.sql]
                    [--trend trend.sql] [--metric metric.sql]
"""
import argparse
from pathlib import Path
import duckdb

TD = Path(__file__).parent


def cte_of(query: str) -> str:
    """'<the manufacturer_year_cost CTE> SELECT * FROM manufacturer_year_cost'.
    Relies on the outer trend query starting with 'SELECT y1.syear' (agents are
    told to modify only the CTE and leave the outer query unchanged)."""
    head = query.split("SELECT y1.syear")[0].rstrip()
    if "manufacturer_year_cost" not in head:
        raise SystemExit("[reject] answer has no manufacturer_year_cost CTE")
    return head + "\nSELECT * FROM manufacturer_year_cost"


def _trend_selfjoin(tbl: str) -> str:
    return (f"SELECT y1.syear AS year1, y2.syear AS year2, "
            f"SUM(y1.s1)/SUM(y1.cnt) AS avg_wholesale_cost_year1, "
            f"SUM(y2.s1)/SUM(y2.cnt) AS avg_wholesale_cost_year2, "
            f"COUNT(DISTINCT y1.manufact_id) AS n_manufacturers "
            f"FROM {tbl} y1, {tbl} y2 "
            f"WHERE y1.manufact_id=y2.manufact_id AND y2.syear=y1.syear+1 "
            f"GROUP BY 1,2 ORDER BY 1")


def score(con, trend_sql: str, answer_sql: str, metric_sql: str):
    con.execute("CREATE OR REPLACE TEMP TABLE mycF AS " + cte_of(trend_sql))
    con.execute("CREATE OR REPLACE TEMP TABLE mycS AS " + cte_of(answer_sql))
    # Guard: the subgroup must be a subset of the full population (no fan-out).
    fanout = con.execute(
        "SELECT count(*) FROM mycF f LEFT JOIN mycS s USING(manufact_id, syear) "
        "WHERE COALESCE(s.cnt, 0) > f.cnt").fetchone()[0]
    if fanout:
        raise SystemExit(f"[reject] answer is not a subset of the trend (fan-out) "
                         f"in {fanout} (manufacturer, year) groups")
    con.execute(
        "CREATE OR REPLACE TEMP TABLE mycC AS "
        "SELECT f.manufact_id, f.syear, "
        "       f.cnt - COALESCE(s.cnt, 0) AS cnt, "
        "       f.s1  - COALESCE(s.s1,  0) AS s1 "
        "FROM mycF f LEFT JOIN mycS s USING(manufact_id, syear) "
        "WHERE f.cnt - COALESCE(s.cnt, 0) > 0")
    for rel, tbl in [("F", "mycF"), ("S", "mycS"), ("C", "mycC")]:
        con.execute(f"CREATE OR REPLACE TEMP TABLE {rel} AS " + _trend_selfjoin(tbl))
    r = con.execute(metric_sql).df()
    return float(r["explanatory_power"][0]), float(r["concentration"][0])


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", required=True, help="path to the injected db.duckdb")
    ap.add_argument("--answer", default=str(TD / "ground_truth.sql"))
    ap.add_argument("--trend", default=str(TD / "trend.sql"))
    ap.add_argument("--metric", default=str(TD / "metric.sql"))
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--memory-limit", default="24GB")
    a = ap.parse_args()

    con = duckdb.connect(a.db, read_only=True)
    con.execute(f"PRAGMA threads={int(a.threads)}")
    con.execute(f"PRAGMA memory_limit='{a.memory_limit}'")
    ep, cc = score(con, Path(a.trend).read_text(),
                   Path(a.answer).read_text(), Path(a.metric).read_text())
    con.close()
    verdict = "PASS" if (ep >= 0.7 and cc >= 3.5) else "FAIL"
    print(f"explanatory_power={ep:.4f}  concentration={cc:.4f}  -> {verdict}")


if __name__ == "__main__":
    main()
