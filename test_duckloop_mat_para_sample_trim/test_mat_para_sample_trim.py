"""End-to-end test of the ``mat_para_sample_trim`` duckloop variant on real
TPC-DS data — correctness AND speedup — using the FD-sweep workload from
``test_sampling/test_sampling.py``.

The variant (see ``duckloop_variants/loop_sample_db/mat_para_sample_trim``)
combines materialization + UNION-ALL batching + a pre-built stratified
sample database + top_k/top_p trimming. ``con.loop(...)`` loops over the
*sample* database to rank the queries cheaply, then re-runs only the
surviving (top) queries over the *full* data and returns their full-data
rows as a single ``pandas.DataFrame``.

Workload
--------
The queries are the functional-dependency fragments of
``test_sampling/test_sampling.py``: the same ``store_sales ⋈`` dimensions
join materialized as the ``src`` CTE, and the same ``QUADS`` column-sets fed
through ``_build_fd_fragment``. Each fragment is one query producing one row
(``determinant_cols``, ``violates_fd``, ``max_ndv``), so trimming's
one-row-per-query assumption holds.

The FD *target* is changed from ``ss_quantity`` to the high-cardinality
``ss_net_paid``: ``ss_quantity`` has only 100 distinct values, so
``max_ndv = MAX(COUNT(DISTINCT target))`` saturates at 100 for every
column-set (all tied → nothing to trim). With ``ss_net_paid`` (~463 K
distinct) ``max_ndv`` varies across column-sets, so ``top_k`` / ``top_p``
by ``max_ndv`` actually discriminate.

Setup
-----
* ``tpcds/databases/base_sf1.duckdb`` is copied into a throwaway temp dir as
  ``db.duckdb`` (so the sample sibling ``db.sample.duckdb`` is built there and
  nothing pollutes ``tpcds/databases/``). The temp dir is removed at the end.
* ``build_sample_db`` uses ``min_rows`` above the largest *dimension*
  (``customer_demographics`` ≈ 1.9 M) so every dimension is copied whole and
  only the ``store_sales`` fact (≈ 2.9 M) is sampled — the LEFT JOINs then
  stay intact on the sample and the prune ranking is meaningful.

What is asserted
----------------
Deterministic (independent of sampling luck):
  * returned rows are one-per-column-set and their ``violates_fd`` /
    ``max_ndv`` equal the FULL-data ground truth (proves the final pass ran
    on the full data, not the sample);
  * every ``top_p`` row satisfies the threshold on its full-data value;
  * the ``m == 0`` short-circuit returns all sample rows; an empty
    ``top_k ∩ top_p`` returns nothing; multi-row queries fall back to the
    sample rows.
Reported (sampling-dependent):
  * how much ``top_k`` trims, recall of the true top-k, and speedup vs a naive
    baseline — the pure default duckloop, which inlines the ``src`` CTE into
    each query and re-evaluates it per iteration (no materialization, no
    batching, no sampling).

Representative results (tpcds ``base_sf1``, 60 FD fragments, target
``ss_net_paid``, ``sample_ratio=0.1``; the stratified sample DB is built once
up front in ~8 s and reused by every loop, so it is not in these per-loop
numbers). "mat" is prefix materialization, "loop" is query execution, "acc"
is recall of the true top-6 by full-data ``max_ndv``:

    ┌──────────────────────────────────────────┬────────────┬──────────┬───────────┬───────────────────┐
    │ configuration                              │ total time │ mat time │ loop time │ acc (recall@6)    │
    ├──────────────────────────────────────────┼────────────┼──────────┼───────────┼───────────────────┤
    │ naive baseline (CTE inlined per query)     │   64.71 s  │     —    │  64.71 s  │  1.00 (reference) │
    │ sample + trim (top_k=0.1, 60 → 11 kept)    │   12.34 s  │   5.20 s │   7.04 s  │  1.00 (6/6)       │
    └──────────────────────────────────────────┴────────────┴──────────┴───────────┴───────────────────┘

    ≈ 5.2× faster end to end, with the true top-6 fully recovered. The
    sample+trim split: sample pass 1.23 s mat + 2.33 s loop over all 60
    queries (on the ~10 % sample); full pass 3.97 s mat + 4.71 s loop over
    only the 11 survivors. The naive baseline pays the full ``src`` join on
    every one of the 60 queries, hence no separate mat cost and a much larger
    loop cost.

Run:
    python test_duckloop_mat_para_sample_trim/test_mat_para_sample_trim.py
"""
from __future__ import annotations

import shutil
import sys
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

REPO = "/home/ruiying021120/ParallelAgents"
sys.path.insert(0, REPO)

import duckdb

import duckloop
from duckloop.functional_dependency import _build_fd_fragment
from duckloop_variants._overlay import apply_variant, install_module

SOURCE_DB = Path(REPO) / "tpcds" / "databases" / "base_sf1.duckdb"

VARIANT = Path(REPO) / "duckloop_variants" / "loop_sample_db" / "mat_para_sample_trim"
SAMPLE_DB_FILE = VARIANT / "_sample_db.py"
MAT_FILE = VARIANT / "_materialize.py"
CHUNKER_FILE = VARIANT / "_chunker.py"
SAMPLE_FILE = VARIANT / "_sample.py"
LOOP_FILE = VARIANT / "_loop.py"

# min_rows sits above the largest dimension (customer_demographics ≈ 1.9 M) so
# only the store_sales fact (≈ 2.9 M) is sampled; every dimension is copied
# whole, keeping the LEFT JOINs intact on the sample.
MIN_ROWS = 2_000_000
MAX_ROWS = 1_000_000
SAMPLE_RATIO = 0.1
TOP_K = 0.1

# ── FD-sweep workload (from test_sampling/test_sampling.py) ───────────────────
# Identical JOIN and column-sets; the only change is the measure projected /
# used as the FD target: ss_net_paid (high cardinality) instead of ss_quantity.
TARGET = "ss_net_paid"
EXTRA_METRICS = "MAX(ndv) AS max_ndv"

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
       s.ss_net_paid
FROM store_sales s
LEFT JOIN customer_demographics c ON s.ss_cdemo_sk = c.cd_demo_sk
LEFT JOIN household_demographics h ON s.ss_hdemo_sk = h.hd_demo_sk
LEFT JOIN income_band ib ON h.hd_income_band_sk = ib.ib_income_band_sk
LEFT JOIN promotion p ON s.ss_promo_sk = p.p_promo_sk
LEFT JOIN time_dim t ON s.ss_sold_time_sk = t.t_time_sk
LEFT JOIN date_dim d ON s.ss_sold_date_sk = d.d_date_sk
LEFT JOIN customer cu ON s.ss_customer_sk = cu.c_customer_sk"""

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

PREFIX = f"WITH src AS (\n{JOIN_SQL}\n)"
ORDER_BY = [("max_ndv", "desc")]


def _fragments():
    """One single-row FD fragment per column-set (determinant_cols,
    violates_fd, max_ndv)."""
    return [
        _build_fd_fragment(tuple(c), TARGET, "src", {}, "", EXTRA_METRICS)
        for c in QUADS
    ]


def _multi_fragments():
    """A multi-row query per column-set (one row per group), to exercise the
    trimming fallback."""
    out = []
    for cols in QUADS:
        label = ", ".join(cols)
        cols_str = ", ".join(cols)
        out.append(
            f"SELECT '{label}' AS determinant_cols, "
            f"COUNT(DISTINCT {TARGET}) AS ndv FROM src GROUP BY {cols_str}"
        )
    return out


# ── overlays ─────────────────────────────────────────────────────────────────

def _variant_overlay(stack):
    """Activate the full mat_para_sample_trim variant on the default package."""
    stack.enter_context(install_module("duckloop._sample_db", str(SAMPLE_DB_FILE)))
    stack.enter_context(apply_variant(str(MAT_FILE), "duckloop._materialize", ["materialize_prefix"]))
    stack.enter_context(apply_variant(str(CHUNKER_FILE), "duckloop._chunker", ["make_chunks"]))
    stack.enter_context(apply_variant(str(SAMPLE_FILE), "duckloop._sample", ["run_passes"]))
    stack.enter_context(apply_variant(str(LOOP_FILE), "duckloop._loop", ["loop"]))


# ── helpers ──────────────────────────────────────────────────────────────────

def _load_builder():
    """Load ``_sample_db`` as the package module so the variant's
    ``from ._sample_db import ...`` resolves and the builder can log."""
    import importlib.util
    spec = importlib.util.spec_from_file_location("duckloop._sample_db", str(SAMPLE_DB_FILE))
    mod = importlib.util.module_from_spec(spec)
    mod.__package__ = "duckloop"
    sys.modules["duckloop._sample_db"] = mod
    spec.loader.exec_module(mod)
    return mod


def _full_ground_truth(db_path, frags):
    """Naive baseline: run every fragment once over the FULL data with the
    *pure default* duckloop — no materialization, no batching. The ``src`` CTE
    is inlined into each query and re-evaluated per iteration (CTE + query).
    Returns (DataFrame indexed by determinant_cols, elapsed)."""
    con = duckloop.connect(db_path, read_only=True)
    try:
        t0 = time.perf_counter()
        df = con.loop("{_q}", prefix=PREFIX, _q=frags)
        elapsed = time.perf_counter() - t0
    finally:
        con.close()
    return df.set_index("determinant_cols"), elapsed


def _variant_loop(db_path, frags, **kw):
    con = duckloop.connect(db_path, read_only=True)
    try:
        with ExitStack() as stack:
            _variant_overlay(stack)
            t0 = time.perf_counter()
            df = con.loop("{_q}", prefix=PREFIX, _q=frags, order_by=ORDER_BY, **kw)
            elapsed = time.perf_counter() - t0
    finally:
        con.close()
    return df, elapsed


# ── main ─────────────────────────────────────────────────────────────────────

def main():
    assert SOURCE_DB.exists(), f"missing TPC-DS db: {SOURCE_DB}"
    workdir = Path(tempfile.mkdtemp(prefix="dl_mpst_"))
    orig = workdir / "db.duckdb"
    try:
        print(f"=== setup: copy {SOURCE_DB.name} -> {orig} ===")
        t0 = time.perf_counter()
        shutil.copy2(SOURCE_DB, orig)
        print(f"copied {orig.stat().st_size / 1e6:.0f} MB in {time.perf_counter() - t0:.1f}s\n")

        builder = _load_builder()
        print("=== build_sample_db (stratified: fact sampled, dims copied whole) ===")
        t0 = time.perf_counter()
        sample_path = builder.build_sample_db(
            str(orig), min_rows=MIN_ROWS, max_rows=MAX_ROWS, sample_ratio=SAMPLE_RATIO
        )
        build_s = time.perf_counter() - t0
        chk = duckdb.connect(sample_path, read_only=True)
        ss_full = chk.execute("SELECT count(*) FROM store_sales").fetchone()[0]
        cd_full = chk.execute("SELECT count(*) FROM customer_demographics").fetchone()[0]
        chk.close()
        src = duckdb.connect(str(orig), read_only=True)
        ss_orig = src.execute("SELECT count(*) FROM store_sales").fetchone()[0]
        cd_orig = src.execute("SELECT count(*) FROM customer_demographics").fetchone()[0]
        src.close()
        frags = _fragments()
        N = len(frags)
        print(f"built {Path(sample_path).name} in {build_s:.1f}s")
        print(f"  store_sales:           {ss_full}/{ss_orig} rows (sampled ~{ss_full/ss_orig:.2f})")
        print(f"  customer_demographics: {cd_full}/{cd_orig} rows (copied whole: {cd_full == cd_orig})")
        print(f"  sweep: {N} FD fragments (QUADS), target={TARGET}\n")
        assert cd_full == cd_orig, "dimensions must be copied whole for the join"
        assert ss_full < ss_orig, "store_sales must be sampled"

        # ── naive baseline: full run of all N fragments, CTE inlined ────────
        print("=== naive baseline (all fragments, CTE inlined per query, no opt) ===")
        gt, baseline_s = _full_ground_truth(str(orig), frags)
        print(f"full run: {len(gt)} fragments in {baseline_s:.2f}s")
        print(f"  max_ndv range on full data: {int(gt['max_ndv'].min())}..{int(gt['max_ndv'].max())}\n")
        gt_sorted = gt.sort_values(["max_ndv"], ascending=False)

        # ── correctness: top_k by max_ndv ───────────────────────────────────
        m = int(TOP_K * N)
        print(f"=== top_k={TOP_K} by max_ndv DESC (target m={m} of {N}) ===")
        df_k, trim_s = _variant_loop(str(orig), frags, top_k=TOP_K)
        assert df_k["determinant_cols"].is_unique, "expected one row per column-set"
        for _, row in df_k.iterrows():
            g = gt.loc[row["determinant_cols"]]
            assert bool(row["violates_fd"]) == bool(g["violates_fd"]), row["determinant_cols"]
            assert int(row["max_ndv"]) == int(g["max_ndv"]), row["determinant_cols"]
        true_topk = set(gt_sorted.head(m).index)
        got = set(df_k["determinant_cols"])
        recall = len(got & true_topk) / m
        print(f"returned {len(df_k)}/{N} fragments (trimmed to {len(df_k)}); "
              f"full-data values verified exact.")
        print(f"recall of true top-{m} (by full max_ndv): {recall:.2f} "
              f"({len(got & true_topk)}/{m})")
        assert len(df_k) >= 1
        print("PASS — top_k returns exact full-data values for the kept fragments\n")

        # ── m == 0 short-circuit → all sample rows (reused for top_p thr) ────
        tiny_k = 0.5 / N  # int(tiny_k * N) == 0
        print(f"=== top_k={tiny_k:.4f} → target 0 → all sample rows ===")
        df0, _ = _variant_loop(str(orig), frags, top_k=tiny_k)
        assert len(df0) == N, f"expected all {N} sample rows, got {len(df0)}"
        print(f"PASS — m==0 returned all {N} sample rows\n")

        # ── correctness: top_p by max_ndv, threshold from the SAMPLE scale ───
        # max_ndv on a high-cardinality target scales down under sampling, so an
        # absolute threshold must come from the sample distribution (df0) to be
        # meaningful on the sample side.
        thr = float(df0["max_ndv"].median())
        print(f"=== top_p max_ndv >= {thr:.0f} (sample-scale threshold, DESC) ===")
        df_p, _ = _variant_loop(str(orig), frags, top_p=[("max_ndv", thr)])
        # Every returned row must satisfy the threshold on its FULL-data value
        # (the final pass re-applies top_p on full data; full max_ndv >= sample).
        for _, row in df_p.iterrows():
            assert float(row["max_ndv"]) >= thr - 1e-9, (row["determinant_cols"], row["max_ndv"])
        print(f"returned {len(df_p)} fragments, all with full max_ndv >= {thr:.0f}.")
        print("PASS — top_p rows satisfy the threshold on full data\n")

        # ── empty top_k ∩ top_p → 0 rows ─────────────────────────────────────
        print("=== empty top_k ∩ top_p (max_ndv >= 1e12) → 0 rows ===")
        df_e, _ = _variant_loop(str(orig), frags, top_k=TOP_K, top_p=[("max_ndv", 1e12)])
        assert len(df_e) == 0, f"expected 0 rows, got {len(df_e)}"
        print("PASS — empty intersection returned no rows\n")

        # ── multi-row queries → trimming unsupported, sample rows returned ───
        print("=== multi-row queries → fall back to sample rows ===")
        multi = _multi_fragments()
        df_m, _ = _variant_loop(str(orig), multi, top_k=TOP_K)
        assert df_m["determinant_cols"].nunique() == N, df_m["determinant_cols"].nunique()
        assert len(df_m) > N, "multi-row fallback should return many rows per query"
        print(f"PASS — fell back to {len(df_m)} sample rows across {N} column-sets\n")

        # ── speedup summary ──────────────────────────────────────────────────
        print("=" * 70)
        print("SPEEDUP (per-loop; sample DB is a one-time up-front build)")
        print("-" * 70)
        print(f"  up-front sample build            : {build_s:6.2f}s (once, reused by every loop)")
        print(f"  naive baseline ({N} frags, CTE inlined): {baseline_s:6.2f}s")
        print(f"  sample+trim top_k ({len(df_k)} on full)     : {trim_s:6.2f}s")
        if trim_s > 0:
            print(f"  speedup vs naive baseline        : {baseline_s / trim_s:6.2f}x")
        print("=" * 70)
        print("\nALL PASS")
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    main()
