"""Realistic, long-running test of tunable_ratio sampling + progress.

This replays a REAL ``con.loop(...)`` call captured from an agent trace
(``tasks/fd/trials/fd_duckloop_sf1_claude-opus-4-7_260529_210156`` —
tool_use ``...GW5Hp9``): a TPC-DS sf1 functional-dependency sweep that
tests, for many ``(A, B)`` column pairs, whether
``(cd_credit_rating, hd_buy_potential, A, B)`` determines the target
column ``ss_visit_segment`` over the wide ``ss_join`` table.

The trace ran it at ``sample_ratio=0.1`` (a SINGLE pass under
tunable_ratio). Here we drive it at ``sample_ratio=0.5`` so the variant
runs TWO passes — ratios ``[0.1, 0.5]`` — which is the case the new
15-second progress heartbeat is built for: it lets us watch the
heartbeat tick within each pass and fire START/END lines across the
pass boundary on a multi-minute workload.

The ``ss_join`` table is rebuilt exactly as the agent built it (trace
tool_use ``...zyYt3w``) by attaching the saved sf1 database read-only —
no mutation of the source db, nothing copied.

NOTE: this is a slow integration test (minutes), NOT part of the fast
unit suite. The fast proofs (estimator math + mid-pass heartbeat) live
in ``test_progress.py``.

Knobs (environment variables):
    FD_DB           path to the sf1 duckdb (default: the trial's db.duckdb)
    FD_NCOLS        how many columns to sweep, C(N,2) queries per pass.
                    Default 46 = the full original sweep (1035 queries/pass).
                    At ~0.12s/query the 2-pass run is ~4 min (>2 min), so
                    the 15s heartbeat fires repeatedly within each pass.
                    ~33 is the smallest width whose 2 passes still exceed
                    2 min; drop to single digits for a quick smoke run.
    FD_SAMPLE_RATIO requested sample_ratio, >0.1 gives 2 passes (default 0.5)
    FD_PROGRESS_LOG where to write the JSONL progress events
                    (default: ./duckloop_events.realistic.jsonl)

Run (full ~4 min replay, default):
    python duckloop_variants/loop_sampled/tunable_ratio/test_progress_realistic.py

    # quick smoke (still 2 passes, ~seconds, too short for a 15s heartbeat):
    FD_NCOLS=4 python duckloop_variants/loop_sampled/tunable_ratio/test_progress_realistic.py
"""
from __future__ import annotations

import json
import os
import sys
import time
from contextlib import ExitStack
from itertools import combinations
from pathlib import Path

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
sys.path.insert(0, _REPO_ROOT)

import duckloop as dl
from duckloop_variants._overlay import apply_variant, install_module

HERE = Path(__file__).resolve().parent
SAMPLE_FILE = HERE / "_sample.py"
LOOP_FILE = HERE / "_loop.py"
# Shared progress module, one level up; installed as duckloop._progress so
# the overlaid _sample.py's ``from . import _progress`` resolves (mirrors
# the runner shipping _progress.py into the agent's duckloop/).
PROGRESS_FILE = HERE.parent / "_progress.py"

DEFAULT_DB = os.path.join(
    _REPO_ROOT, "tasks/fd/trials/fd_duckloop_sf1_claude-opus-4-7_260529_171204/db.duckdb"
)

# The exact column universe swept in the traced GW5Hp9 call (46 cols).
SEM_COLS = [
    "d_year", "d_moy", "d_dom", "d_dow", "d_qoy", "d_holiday", "d_weekend",
    "d_following_holiday",
    "t_hour", "t_am_pm", "t_shift", "t_sub_shift", "t_meal_time",
    "s_store_name", "s_city", "s_state", "s_county", "s_market_id",
    "s_company_id", "s_gmt_offset", "s_tax_percentage", "s_number_employees",
    "s_floor_space", "s_zip",
    "i_brand", "i_class", "i_category", "i_manager_id", "i_color", "i_size",
    "i_units", "i_container",
    "cd_gender", "cd_marital_status", "cd_education_status",
    "cd_purchase_estimate", "cd_dep_count", "cd_dep_employed_count",
    "cd_dep_college_count",
    "hd_dep_count", "hd_vehicle_count",
    "ca_city", "ca_state", "ca_county", "ca_gmt_offset", "ca_location_type",
]

# Exact ss_join recipe from the trace (tool_use ...zyYt3w), reading from a
# read-only ATTACHed copy of the source db so nothing is mutated.
_SS_JOIN_SQL = """
CREATE TABLE ss_join AS
SELECT
  ss.ss_visit_segment,
  d.d_year, d.d_moy, d.d_dom, d.d_dow, d.d_qoy, d.d_holiday, d.d_weekend,
  d.d_following_holiday,
  t.t_hour, t.t_am_pm, t.t_shift, t.t_sub_shift, t.t_meal_time,
  s.s_store_name, s.s_city, s.s_state, s.s_county, s.s_market_id,
  s.s_company_id, s.s_gmt_offset, s.s_tax_percentage, s.s_number_employees,
  s.s_floor_space, s.s_zip,
  i.i_brand, i.i_class, i.i_category, i.i_manager_id, i.i_color, i.i_size,
  i.i_units, i.i_container,
  cd.cd_gender, cd.cd_marital_status, cd.cd_education_status,
  cd.cd_purchase_estimate, cd.cd_dep_count, cd.cd_dep_employed_count,
  cd.cd_dep_college_count, cd.cd_credit_rating,
  hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
  ca.ca_city, ca.ca_state, ca.ca_county, ca.ca_gmt_offset, ca.ca_location_type
FROM src.store_sales ss
LEFT JOIN src.date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
LEFT JOIN src.time_dim t ON ss.ss_sold_time_sk = t.t_time_sk
LEFT JOIN src.store s ON ss.ss_store_sk = s.s_store_sk
LEFT JOIN src.item i ON ss.ss_item_sk = i.i_item_sk
LEFT JOIN src.customer_demographics cd ON ss.ss_cdemo_sk = cd.cd_demo_sk
LEFT JOIN src.household_demographics hd ON ss.ss_hdemo_sk = hd.hd_demo_sk
LEFT JOIN src.customer_address ca ON ss.ss_addr_sk = ca.ca_address_sk
"""

# The exact sweep template from the traced GW5Hp9 call.
TEMPLATE = """
SELECT '{a}' AS a, '{b}' AS b, COUNT(*) AS n_groups,
       SUM(CASE WHEN n_y > 1 THEN 1 ELSE 0 END) AS viol,
       MAX(n_y) AS max_n_y
FROM (
  SELECT cd_credit_rating, hd_buy_potential, {a}, {b},
         COUNT(DISTINCT ss_visit_segment) AS n_y
  FROM ss_join GROUP BY cd_credit_rating, hd_buy_potential, {a}, {b}
)
"""


def main():
    db = os.environ.get("FD_DB", DEFAULT_DB)
    ncols = int(os.environ.get("FD_NCOLS", "46"))
    sample_ratio = float(os.environ.get("FD_SAMPLE_RATIO", "0.5"))
    log_path = os.environ.get(
        "FD_PROGRESS_LOG", os.path.join(os.getcwd(), "duckloop_events.realistic.jsonl")
    )

    cols = SEM_COLS[:ncols]
    n_queries = len(list(combinations(cols, 2)))  # a < b
    assert sample_ratio > 0.1, "use sample_ratio > 0.1 for the 2-pass case"

    print("=== realistic test: tunable_ratio 2-pass sampling + progress ===")
    print(f"db            : {db}")
    print(f"swept columns : {ncols}  -> {n_queries} queries per pass (a<b pairs)")
    print(f"sample_ratio  : {sample_ratio}  -> passes at ratios [0.1, {sample_ratio}]")
    print(f"progress log  : {log_path}")
    if not os.path.exists(db):
        sys.exit(f"DB not found: {db} (set FD_DB).")
    if os.path.exists(log_path):
        os.remove(log_path)

    # Build ss_join from a read-only attach of the source db (no copy, no mutation).
    print("\nbuilding ss_join (read-only attach of source db)...")
    con = dl.connect()
    con.execute(f"ATTACH '{db}' AS src (READ_ONLY)")
    t0 = time.perf_counter()
    con.execute(_SS_JOIN_SQL)
    rows = con.execute("SELECT COUNT(*) FROM ss_join").fetchone()[0]
    print(f"  ss_join: {rows:,} rows, built in {time.perf_counter() - t0:.1f}s")

    seen_ratios = []
    n_yields = 0
    wall0 = time.perf_counter()
    try:
        os.environ["DUCKLOOP_LOG"] = log_path
        with ExitStack() as stack:
            stack.enter_context(install_module("duckloop._progress", str(PROGRESS_FILE)))
            stack.enter_context(apply_variant(
                variant_file=str(SAMPLE_FILE),
                target_module="duckloop._sample", attrs=["run_passes"]))
            stack.enter_context(apply_variant(
                variant_file=str(LOOP_FILE),
                target_module="duckloop._loop", attrs=["loop"]))

            print("\n── streaming (watch for 'Progress:' START/END + 15s heartbeats) ──\n")
            for ratio, df in con.loop(
                TEMPLATE,
                a=cols, b=cols,
                where=lambda a, b: a < b,
                sample_ratio=sample_ratio,
            ):
                n_yields += 1
                if not seen_ratios or seen_ratios[-1] != ratio:
                    seen_ratios.append(ratio)
    finally:
        os.environ.pop("DUCKLOOP_LOG", None)
        con.close()

    elapsed = time.perf_counter() - wall0
    print(f"\n── done in {elapsed:.1f}s — {n_yields} yields across ratios {seen_ratios} ──")

    # ── assertions / summary from the structured log ──
    events = [json.loads(l) for l in Path(log_path).read_text().splitlines() if l.strip()]
    prog = [e for e in events if e.get("event") == "progress"]
    by_trigger = {}
    for e in prog:
        by_trigger.setdefault(e["trigger"], []).append(e)
    starts = by_trigger.get("pass_start", [])
    ends = by_trigger.get("pass_end", [])
    periodic = by_trigger.get("periodic", [])
    queries = by_trigger.get("query", [])

    print("\nprogress events by trigger:",
          {k: len(v) for k, v in by_trigger.items()})

    # Two passes streamed at the expected ratios.
    assert seen_ratios == [0.1, sample_ratio], seen_ratios
    assert n_yields == 2 * n_queries, (n_yields, n_queries)
    # One start + one end per pass.
    assert len(starts) == 2 and len(ends) == 2, (len(starts), len(ends))
    assert [round(s["ratio"], 6) for s in starts] == [0.1, sample_ratio]
    # A per-query progress event for every query of every pass.
    assert len(queries) == 2 * n_queries, len(queries)
    # est_next_interval / eta_pass contract on the last query of pass 1.
    p1q = [q for q in queries if abs(q["ratio"] - 0.1) < 1e-9]
    last = p1q[-1]
    avg, rem, interval = last["avg_s"], last["remaining"], last["interval_s"]
    assert last["est_next_interval"] == min(int(interval / avg), rem), last
    assert abs(last["eta_pass_s"] - rem * avg) < 1e-6, last

    print("  ✓ streamed exactly 2 passes at ratios [0.1, %.2f]" % sample_ratio)
    print("  ✓ pass_start/pass_end logged once per pass")
    print("  ✓ a progress event logged for every query (%d)" % len(queries))
    print("  ✓ est_next_interval == min(floor(interval/avg), remaining); "
          "eta_pass == remaining*avg")
    if elapsed > 120:
        print("  ✓ run exceeded 2 minutes — %d periodic 15s heartbeats fired" % len(periodic))
    else:
        print("  • run was under 2 min (raise FD_NCOLS for the full >2min replay); "
              "%d periodic heartbeats" % len(periodic))

    print("\nPASS — realistic tunable_ratio 2-pass sampling streams with live progress")


if __name__ == "__main__":
    main()
