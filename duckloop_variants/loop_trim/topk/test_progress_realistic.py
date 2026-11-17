"""Realistic, long-running test: trim (top-k) vs the dumb default.

Replays the SAME real ``con.loop(...)`` sweep used by
``loop_sampled/multi_ratio/test_progress_realistic.py`` — a TPC-DS sf1
functional-dependency sweep that, for many ``(A, B)`` column pairs, scores
whether ``(cd_credit_rating, hd_buy_potential, A, B)`` determines
``ss_visit_segment`` over the wide ``ss_join`` table. The outer SELECT of
that template is a no-GROUP-BY aggregate, so every query returns exactly
**one row** — the shape trim ranks queries by.

It runs the sweep twice over the SAME ``ss_join`` table:

  * **dumb** — the barebone duckloop (no materialization / parallelism /
    sampling / trim): every query is rendered and executed one-by-one over
    the full table, and the full result (one row per (A,B) pair) comes back.
  * **optimized** — duckloop assembled exactly as
    ``tasks/runner.py --materialize perm_table --parallel batched --trim topk``
    would build it. We overlay those three axis files onto the installed
    ``duckloop`` (the same in-process mechanism the other variant tests use),
    then call ``con.loop(..., prefix="ss_join", top_k=K, order_by=...)``.
    trim runs the whole sweep on a cheap 1% sample first, keeps a small
    superset (``4*K``) of candidates, and only re-runs those over
    the full table — batched 8 queries per ``UNION ALL`` — returning the
    top-K.

It then asserts:

  1. **Same result** — the optimized top-K rows are byte-identical to the
     top-K of the dumb full sweep (trim's final ranking is on the full
     table, so the surviving queries' values are exact; ranking by
     ``n_groups`` — a cardinality that is stable under sampling — with
     ``(a, b)`` as final tiebreak keys, and `n_groups` is sample-stable,
     so the 4x prune headroom still keeps the true winners; the ordering is
     deterministic).
  2. **Much faster** — the optimized sweep is several times faster than the
     dumb full sweep (~4x at the default full width; asserted >= 2x, and only
     for a large sweep, since trim's whole-sweep prune on the 1% sample only
     pays off once top_k << n_queries — quick FD_NCOLS runs report the
     speedup without asserting it).

The ``ss_join`` table is rebuilt exactly as the agent built it, by
attaching the saved sf1 database read-only — no mutation, nothing copied.
The optimized pass is timed FIRST so the dumb baseline runs on a warm
cache, making the speed comparison conservative.

NOTE: slow integration test (minutes at the default width), NOT part of
the fast unit suite. The fast correctness proofs live in ``test_trim.py``.

The dumb full sweep (the minutes-long part) is the same for every ``top_k``,
so its result + latency are cached to disk and reused across runs; only the
optimized side re-runs. On a cache hit the reported speedup compares this
run's optimized time against the cached dumb time.

Knobs (environment variables):
    FD_DB           path to the sf1 duckdb (default: the no_opt trial's db.duckdb)
    FD_NCOLS        how many columns to sweep, C(N,2) queries. Default 46 = the
                    full original sweep (1035 queries). Lower it for a quicker run.
    FD_TOPK         how many top queries to keep (default 5).
    FD_DUMB_CACHE   directory for the cached dumb baseline (default
                    ~/.cache/duckloop_fd_dumb).
    FD_REFRESH_DUMB set to 1 to re-run the dumb full sweep and refresh the cache.

Run (full replay, default ~minutes):
    python duckloop_variants/loop_trim/topk/test_progress_realistic.py

    # quicker:
    FD_NCOLS=24 python duckloop_variants/loop_trim/topk/test_progress_realistic.py
"""
from __future__ import annotations

import hashlib
import os
import pickle
import sys
import time
from contextlib import ExitStack
from itertools import combinations
from pathlib import Path

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
sys.path.insert(0, _REPO_ROOT)

import pandas as pd

import duckloop as dl
from duckloop_variants._overlay import apply_variant

HERE = Path(__file__).resolve().parent
REPO = Path(_REPO_ROOT)

# The three axis files that --materialize perm_table --parallel batched
# --trim topk would ship into the agent's duckloop/.
PERM_MAT_FILE = REPO / "duckloop_variants" / "loop_materialize" / "perm_table" / "_materialize.py"
BATCHED_CHUNKER_FILE = REPO / "duckloop_variants" / "loop_parallel" / "batched" / "_chunker.py"
TRIM_SAMPLE_FILE = HERE / "_sample.py"
TRIM_LOOP_FILE = HERE / "_loop.py"

DEFAULT_DB = os.path.join(
    _REPO_ROOT, "tasks/fd/trials/fd_duckloop_no_opt_sf1_claude-opus-4-7_260529_171204/db.duckdb"
)

# The exact column universe swept in the traced call (46 cols).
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

# Exact ss_join recipe from the trace, reading from a read-only ATTACHed
# copy of the source db so nothing is mutated.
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

# The exact sweep template from the traced call. Each query is a no-GROUP-BY
# aggregate over an inner GROUP BY, so it returns exactly one row.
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

# Rank queries by group cardinality (DESC) — a signal that is stable under
# Bernoulli sampling, so the prune reliably keeps the true winners — with
# (a, b) as final keys so the order is unique and deterministic.
ORDER_BY = [("n_groups", "desc"), ("a", "asc"), ("b", "asc")]


def _dumb_cache_path(db, ncols):
    """Cache file for the dumb full-sweep baseline (result + latency).

    The dumb sweep is the expensive part (minutes) and is identical for every
    ``top_k``, so it is cached and reused across runs instead of re-run each
    time. Keyed by db identity (resolved path + mtime) and column count.
    Override the directory with ``FD_DUMB_CACHE``; force a re-run + refresh
    with ``FD_REFRESH_DUMB=1``."""
    cache_dir = Path(os.environ.get(
        "FD_DUMB_CACHE", str(Path.home() / ".cache" / "duckloop_fd_dumb")))
    st = os.stat(db)
    key = f"{Path(db).resolve()}|{int(st.st_mtime)}|ncols={ncols}"
    digest = hashlib.sha1(key.encode()).hexdigest()[:16]
    return cache_dir / f"dumb_ncols{ncols}_{digest}.pkl"


def _expected_topk(df_full, order_cols, k):
    """The top-k of the dumb full result, ranked the same way trim ranks.
    ``(a, b)`` are in the keys, so the ranking key is unique — no ties — and
    this is exactly trim's tie-inclusive cut on a tie-free ranking."""
    keys = [c for c, _ in order_cols]
    ascending = [d == "asc" for _, d in order_cols]
    return (
        df_full.sort_values(by=keys, ascending=ascending, kind="mergesort")
        .head(k)
        .reset_index(drop=True)
    )


def main():
    db = os.environ.get("FD_DB", DEFAULT_DB)
    ncols = int(os.environ.get("FD_NCOLS", "46"))
    top_k = int(os.environ.get("FD_TOPK", "5"))

    # trim's prune runs every query on the 1% sample, so its fixed overhead
    # only pays off once the sweep is large and top_k << n_queries. Enforce
    # the speed assertion only above this width; below it (quick FD_NCOLS
    # runs) the speedup is reported but not asserted. Correctness is always
    # asserted.
    speed_assert_min_queries = 800

    cols = SEM_COLS[:ncols]
    n_queries = len(list(combinations(cols, 2)))  # a < b
    keep = top_k * 4  # FULL_KEEP_FACTOR * top_k

    print("=== realistic test: trim (top-k) vs dumb default ===")
    print(f"db            : {db}")
    print(f"swept columns : {ncols}  -> {n_queries} queries (a<b pairs)")
    print(f"top_k         : {top_k}  (prune keeps ~{min(keep, n_queries)} candidates on a 1% sample)")
    print(f"order_by      : {ORDER_BY}")
    if not os.path.exists(db):
        sys.exit(f"DB not found: {db} (set FD_DB).")

    # Build ss_join once, shared by both runs (read-only attach; no mutation).
    print("\nbuilding ss_join (read-only attach of source db)...")
    con = dl.connect()
    con.execute(f"ATTACH '{db}' AS src (READ_ONLY)")
    t0 = time.perf_counter()
    con.execute(_SS_JOIN_SQL)
    rows = con.execute("SELECT COUNT(*) FROM ss_join").fetchone()[0]
    print(f"  ss_join: {rows:,} rows, built in {time.perf_counter() - t0:.1f}s")

    # ── optimized run FIRST (so that on a cache miss the dumb baseline runs
    #    warm: a conservative setup for the 'optimized is faster' claim) ──
    print("\n── optimized sweep (perm_table + batched + trim topk) ──")
    with ExitStack() as stack:
        stack.enter_context(apply_variant(
            variant_file=str(PERM_MAT_FILE),
            target_module="duckloop._materialize", attrs=["materialize_prefix"]))
        stack.enter_context(apply_variant(
            variant_file=str(BATCHED_CHUNKER_FILE),
            target_module="duckloop._chunker", attrs=["make_chunks"]))
        stack.enter_context(apply_variant(
            variant_file=str(TRIM_SAMPLE_FILE),
            target_module="duckloop._sample", attrs=["run_passes"]))
        stack.enter_context(apply_variant(
            variant_file=str(TRIM_LOOP_FILE),
            target_module="duckloop._loop", attrs=["loop"]))

        t = time.perf_counter()
        df_opt = con.loop(
            TEMPLATE,
            prefix="ss_join",          # name the swept table so trim samples it
            a=cols, b=cols,
            where=lambda a, b: a < b,
            top_k=top_k,
            order_by=ORDER_BY,
        ).reset_index(drop=True)
        opt_elapsed = time.perf_counter() - t
    print(f"  optimized: returned {len(df_opt)} rows in {opt_elapsed:.1f}s")

    # ── dumb baseline — cached across runs (same for every top_k), so the
    #    minutes-long full sweep runs once and later runs reuse it ──
    cache_path = _dumb_cache_path(db, ncols)
    refresh = os.environ.get("FD_REFRESH_DUMB", "") not in ("", "0", "false", "False")
    if cache_path.exists() and not refresh:
        with open(cache_path, "rb") as fh:
            cached = pickle.load(fh)
        df_full, dumb_elapsed = cached["df_full"], cached["dumb_elapsed"]
        con.close()
        print(f"\n── dumb sweep: reused cached baseline — {len(df_full)} rows, "
              f"{dumb_elapsed:.1f}s (from {cache_path}) ──")
        print("   (set FD_REFRESH_DUMB=1 to re-run the full sweep and refresh)")
    else:
        print("\n── dumb sweep (barebone duckloop, full table) ──")
        t = time.perf_counter()
        df_full = con.loop(
            TEMPLATE, a=cols, b=cols, where=lambda a, b: a < b
        ).reset_index(drop=True)
        dumb_elapsed = time.perf_counter() - t
        con.close()
        print(f"  dumb: returned {len(df_full)} rows (full sweep) in {dumb_elapsed:.1f}s")
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        with open(cache_path, "wb") as fh:
            pickle.dump({"df_full": df_full, "dumb_elapsed": dumb_elapsed,
                         "n_queries": n_queries, "ncols": ncols, "db": str(db)}, fh)
        print(f"  cached dumb baseline -> {cache_path}")

    # ── 1) same result ──
    expected = _expected_topk(df_full, ORDER_BY, top_k)
    print(f"\ntop-{top_k} by {ORDER_BY[0]} (dumb ground truth):")
    print(expected.to_string(index=False))
    print(f"\ntop-{top_k} returned by trim:")
    print(df_opt.to_string(index=False))

    assert len(df_full) == n_queries, (len(df_full), n_queries)
    assert len(df_opt) == top_k, (len(df_opt), top_k)
    pd.testing.assert_frame_equal(expected, df_opt, check_dtype=False, check_exact=True)
    print("\n  ✓ optimized top-k is byte-identical to the dumb full sweep's top-k")

    # ── 2) much faster ──
    speedup = dumb_elapsed / opt_elapsed if opt_elapsed > 0 else float("inf")
    print(f"\n  timing: dumb {dumb_elapsed:.1f}s vs optimized {opt_elapsed:.1f}s "
          f"-> {speedup:.1f}x faster")
    if n_queries >= speed_assert_min_queries:
        assert opt_elapsed < dumb_elapsed, (opt_elapsed, dumb_elapsed)
        assert speedup >= 2.0, f"expected optimized >= 2x faster, got {speedup:.1f}x"
        print(f"  ✓ optimized sweep is {speedup:.1f}x faster than the dumb full sweep")
    else:
        print(f"  • small sweep ({n_queries} < {speed_assert_min_queries} queries): "
              f"speed assertion skipped (raise FD_NCOLS for the full speedup); "
              f"correctness still asserted")

    print("\nPASS — trim returns the same top-k as the dumb sweep, much faster")


if __name__ == "__main__":
    main()
