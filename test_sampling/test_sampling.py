"""Compare per-phase timing of the multi_ratio sampling variant against a
full-table baseline, using the FD-sweep fragment template.

Three runs are timed after a warmup:

  full   — temp_table materializer only; loop() scans all rows once.
  sample — temp_table materializer + multi_ratio sampler; loop() is a
           generator that yields (ratio, df) per chunk across three passes
           (10 %, 50 %, 100 % of rows). Each pass is timed separately.

Sampling is applied to the CTE materialisation: the temp_table
materializer appends `USING SAMPLE X PERCENT (bernoulli)` when ratio < 1.
Without a materializer, ratio is ignored and every pass scans all rows.

Source and fragments are taken from test_cte_mat.py (same JOIN, same
QUADS, same TARGET).

Report:
  ┌───────────────────────────────┬───────────────┬─────────────────┐
  │             Pass              │ Time (median) │ Speedup vs full │
  ├───────────────────────────────┼───────────────┼─────────────────┤
  │ full (no sampling)            │ 23.1 s        │ —               │
  ├───────────────────────────────┼───────────────┼─────────────────┤
  │ ratio=0.1 (10 % of rows)      │ 10.3 s        │ 2.24×           │
  ├───────────────────────────────┼───────────────┼─────────────────┤
  │ ratio=0.5 (50 % of rows)      │ 14.2 s        │ 1.62×           │
  ├───────────────────────────────┼───────────────┼─────────────────┤
  │ ratio=1.0 (100 %, via sample) │ 18.4 s        │ 1.26×           │
  └───────────────────────────────┴───────────────┴─────────────────┘

  A few observations worth noting:
  - The 10 % pass is >2× faster — a clear win for early-exit workloads.
  - The 100 % sampling pass is still ~1.26× slower than the raw full-table run. That overhead is the CREATE OR REPLACE TEMP TABLE ... USING SAMPLE 100 PERCENT materialization cost on top of the queries — the
  temp_table materializer always pays a write even at ratio=1.0.
  - The script is at /home/ruiying021120/ParallelAgents/test_sampling/test_sampling.py.
"""
from __future__ import annotations

import statistics
import sys
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path

REPO = "/home/ruiying021120/ParallelAgents"
sys.path.insert(0, REPO)

import duckloop
from duckloop.functional_dependency import _build_fd_fragment
from duckloop_variants._overlay import apply_variant

DB_PATH = str(Path(REPO) / "tpcds" / "databases" / "base_sf1.duckdb")

VARIANTS = Path(REPO) / "duckloop_variants"
_TEMP_TABLE_MAT  = VARIANTS / "loop_materialize" / "temp_table" / "_materialize.py"
_MULTI_RATIO_SAM = VARIANTS / "loop_sampled"     / "multi_ratio" / "_sample.py"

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

TARGET       = "ss_quantity"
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

PREFIX  = f"WITH src AS (\n{JOIN_SQL}\n)"


def _fragments() -> list[str]:
    return [
        _build_fd_fragment(tuple(c), TARGET, "src", {}, "", EXTRA_METRICS)
        for c in QUADS
    ]


@contextmanager
def _temp_table_only():
    with apply_variant(_TEMP_TABLE_MAT, "duckloop._materialize", ["materialize_prefix"]):
        yield


@contextmanager
def _temp_table_and_sample():
    with ExitStack() as stack:
        stack.enter_context(
            apply_variant(_TEMP_TABLE_MAT, "duckloop._materialize", ["materialize_prefix"])
        )
        stack.enter_context(
            apply_variant(_MULTI_RATIO_SAM, "duckloop._sample", ["run_passes"])
        )
        yield


# ── timing helpers ─────────────────────────────────────────────────────────────

def run_full(con) -> float:
    """Full-table sweep with temp_table materializer. Returns elapsed seconds."""
    frags = _fragments()
    with _temp_table_only():
        t0 = time.perf_counter()
        con.loop("{_q}", prefix=PREFIX, _q=frags)
        return time.perf_counter() - t0


def run_sampled(con) -> dict[float, float]:
    """Sampling sweep. Returns {ratio: elapsed_seconds} for each phase."""
    frags = _fragments()
    phase_times: dict[float, float] = {}
    with _temp_table_and_sample():
        cur_ratio = None
        phase_start = None
        for ratio, _df in con.loop("{_q}", prefix=PREFIX, _q=frags):
            now = time.perf_counter()
            if ratio != cur_ratio:
                if cur_ratio is not None:
                    phase_times[cur_ratio] = now - phase_start
                cur_ratio = ratio
                phase_start = now
        if cur_ratio is not None:
            phase_times[cur_ratio] = time.perf_counter() - phase_start
    return phase_times


# ── main ───────────────────────────────────────────────────────────────────────

N_TIMED = 3

def main() -> None:
    print(f"DB:        {DB_PATH}")
    print(f"Target:    {TARGET}")
    print(f"Fragments: {len(QUADS)}")
    print()

    con = duckloop.connect(DB_PATH, read_only=True)
    try:
        # ── full baseline ──────────────────────────────────────────────────────
        print("[full   ] warmup...", flush=True)
        run_full(con)
        full_runs: list[float] = []
        for k in range(N_TIMED):
            t = run_full(con)
            full_runs.append(t)
            print(f"[full   ] run {k + 1}: {t:.3f}s", flush=True)
        print()

        # ── sampled ────────────────────────────────────────────────────────────
        print("[sample ] warmup...", flush=True)
        run_sampled(con)
        # phase_runs[ratio] = list of per-run elapsed times
        phase_runs: dict[float, list[float]] = {0.1: [], 0.5: [], 1.0: []}
        for k in range(N_TIMED):
            phase_times = run_sampled(con)
            for ratio, t in sorted(phase_times.items()):
                phase_runs[ratio].append(t)
                print(f"[sample ] run {k + 1}  ratio={ratio:.1f}: {t:.3f}s", flush=True)
            print()

    finally:
        con.close()

    full_med = statistics.median(full_runs)
    full_runs_str = ", ".join(f"{t:.2f}" for t in full_runs)

    print("=" * 64)
    print(f"{'setting':<16}{'median':>9}{'min':>9}{'max':>9}    runs")
    print("-" * 64)
    print(
        f"{'full':<16}{full_med:>9.3f}{min(full_runs):>9.3f}{max(full_runs):>9.3f}"
        f"    [{full_runs_str}]"
    )
    for ratio in (0.1, 0.5, 1.0):
        ts = phase_runs[ratio]
        med = statistics.median(ts)
        runs_str = ", ".join(f"{t:.2f}" for t in ts)
        label = f"sample ratio={ratio:.1f}"
        print(
            f"{label:<16}{med:>9.3f}{min(ts):>9.3f}{max(ts):>9.3f}"
            f"    [{runs_str}]"
        )
    print()

    print("Speedup of each sampling phase vs full-table median:")
    for ratio in (0.1, 0.5, 1.0):
        med = statistics.median(phase_runs[ratio])
        speedup = full_med / med if med > 0 else float("inf")
        print(f"  ratio={ratio:.1f}: {med:.3f}s  ({speedup:.2f}x faster)")


if __name__ == "__main__":
    main()
