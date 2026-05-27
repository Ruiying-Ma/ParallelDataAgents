"""Compare CTE materialization vs inline CTE for the FD-sweep loop in duckloop.

Two settings, identical fragment list, identical batching:
  - mat:    CREATE TEMP TABLE joined AS (<JOIN>), then run FD fragments against `joined`.
  - no_mat: each batch wraps the FD fragments in `WITH joined AS (<JOIN>) ...`.

The wall clock for each setting includes the materialization cost (mat) or the
repeated CTE evaluation cost (no_mat).

Source: the JOIN from tasks/fd/duckloop/test_script_3.py, plus s.ss_quantity as the
FD target (base_sf1.duckdb has no ss_loyalty_level). Candidates: the `quads` list
from test_script_3.py.
"""

from __future__ import annotations

import statistics
import sys
import time

sys.path.insert(0, "/home/ruiying021120/ParallelAgents/tasks/fd/duckloop")

import duckdb
from duckloop import _build_fd_fragment


DB_PATH = "/home/ruiying021120/ParallelAgents/tpcds/databases/base_sf1.duckdb"

# CTE body from test_script_3.py, with s.ss_quantity added as the FD target
# (base_sf1.duckdb has no ss_loyalty_level).
JOIN_SQL = """SELECT c.cd_gender, c.cd_marital_status, c.cd_education_status,
       c.cd_purchase_estimate,
       c.cd_credit_rating, c.cd_dep_count, c.cd_dep_employed_count,
       c.cd_dep_college_count,
       h.hd_buy_potential, h.hd_dep_count, h.hd_vehicle_count,
       ib.ib_lower_bound, ib.ib_upper_bound,
       p.p_cost, p.p_response_target, p.p_channel_dmail, p.p_channel_email,
       p.p_channel_catalog, p.p_channel_tv, p.p_channel_radio, p.p_channel_press,
       p.p_channel_event, p.p_channel_demo, p.p_purpose, p.p_discount_active,
       t.t_hour, t.t_am_pm, t.t_shift, t.t_meal_time,
       d.d_year, d.d_dow, d.d_moy, d.d_qoy, d.d_holiday, d.d_weekend,
       d.d_day_name,
       cu.c_preferred_cust_flag, cu.c_birth_year,
       s.ss_quantity
FROM store_sales s
LEFT JOIN customer_demographics c ON s.ss_cdemo_sk = c.cd_demo_sk
LEFT JOIN household_demographics h ON s.ss_hdemo_sk = h.hd_demo_sk
LEFT JOIN income_band ib ON h.hd_income_band_sk = ib.ib_income_band_sk
LEFT JOIN promotion p ON s.ss_promo_sk = p.p_promo_sk
LEFT JOIN time_dim t ON s.ss_sold_time_sk = t.t_time_sk
LEFT JOIN date_dim d ON s.ss_sold_date_sk = d.d_date_sk
LEFT JOIN customer cu ON s.ss_customer_sk = cu.c_customer_sk"""

TARGET = "ss_quantity"
EXTRA_METRICS = "MAX(ndv) AS max_ndv"

OTHERS = [
    "cd_gender", "cd_marital_status", "cd_purchase_estimate",
    "cd_credit_rating", "cd_dep_count", "cd_dep_employed_count",
    "cd_dep_college_count",
    "hd_buy_potential", "hd_dep_count", "hd_vehicle_count",
    "p_channel_dmail", "p_channel_email", "p_channel_catalog", "p_channel_tv",
    "p_channel_radio", "p_channel_press", "p_channel_event", "p_channel_demo",
    "p_discount_active",
    "t_hour", "t_am_pm", "t_shift", "t_meal_time",
    "d_dow", "d_moy", "d_qoy", "d_holiday", "d_weekend",
    "c_preferred_cust_flag", "c_birth_year",
]

QUADS = [["cd_education_status", "ib_lower_bound", "d_year", o] for o in OTHERS]
QUADS += [
    ["cd_education_status", "ib_lower_bound", "p_channel_dmail", o]
    for o in OTHERS
    if o != "d_year"
]


def _build_fragments(src_ref: str) -> list[str]:
    return [
        _build_fd_fragment(tuple(c), TARGET, src_ref, {}, "", EXTRA_METRICS)
        for c in QUADS
    ]


def run_mat(con: duckdb.DuckDBPyConnection, batch_size: int) -> float:
    """Materialize the CTE as a TEMP TABLE, then run fragments against it."""
    fragments = _build_fragments("joined_mat")
    con.execute("DROP TABLE IF EXISTS joined_mat")
    t0 = time.perf_counter()
    con.execute(f"CREATE TEMP TABLE joined_mat AS ({JOIN_SQL})")
    for i in range(0, len(fragments), batch_size):
        chunk = fragments[i : i + batch_size]
        sql = "\nUNION ALL\n".join(chunk)
        con.execute(sql).fetchall()
    elapsed = time.perf_counter() - t0
    con.execute("DROP TABLE IF EXISTS joined_mat")
    return elapsed


def run_no_mat(con: duckdb.DuckDBPyConnection, batch_size: int) -> float:
    """Each batch inlines `WITH joined_cte AS (<JOIN>) ...`."""
    fragments = _build_fragments("joined_cte")
    t0 = time.perf_counter()
    for i in range(0, len(fragments), batch_size):
        chunk = fragments[i : i + batch_size]
        sql = f"WITH joined_cte AS (\n{JOIN_SQL}\n)\n" + "\nUNION ALL\n".join(chunk)
        con.execute(sql).fetchall()
    elapsed = time.perf_counter() - t0
    return elapsed


def time_setting(con, label: str, fn, batch_size: int, n_timed: int = 3) -> list[float]:
    print(f"[{label:6s} | bs={batch_size}] warmup...", flush=True)
    fn(con, batch_size)
    times: list[float] = []
    for k in range(n_timed):
        t = fn(con, batch_size)
        times.append(t)
        print(f"[{label:6s} | bs={batch_size}] run {k + 1}: {t:7.3f}s", flush=True)
    return times


def main() -> None:
    print(f"DB:         {DB_PATH}")
    print(f"Target:     {TARGET}")
    print(f"Fragments:  {len(QUADS)}")
    print()

    con = duckdb.connect(DB_PATH, read_only=True)
    try:
        results: dict[tuple[str, int], list[float]] = {}
        for bs in (1, 4):
            results[("mat", bs)] = time_setting(con, "mat", run_mat, bs)
            results[("no_mat", bs)] = time_setting(con, "no_mat", run_no_mat, bs)
            print()
    finally:
        con.close()

    print("=" * 64)
    print(f"{'setting':<8}{'batch':>6}{'median':>10}{'min':>10}{'max':>10}    runs")
    print("-" * 64)
    for (label, bs), ts in results.items():
        runs_str = ", ".join(f"{t:.2f}" for t in ts)
        print(
            f"{label:<8}{bs:>6}{statistics.median(ts):>10.3f}"
            f"{min(ts):>10.3f}{max(ts):>10.3f}    [{runs_str}]"
        )
    print()

    for bs in (1, 4):
        m_med = statistics.median(results[("mat", bs)])
        n_med = statistics.median(results[("no_mat", bs)])
        diff = n_med - m_med
        ratio = n_med / m_med if m_med > 0 else float("inf")
        verdict = "mat wins" if diff > 0 else "no_mat wins"
        print(
            f"batch_size={bs}: no_mat={n_med:.2f}s vs mat={m_med:.2f}s  "
            f"({ratio:.2f}x, {diff:+.2f}s, {verdict})"
        )


if __name__ == "__main__":
    main()
