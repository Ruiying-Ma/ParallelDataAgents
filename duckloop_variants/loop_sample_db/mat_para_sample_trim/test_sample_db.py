"""End-to-end test for the sample-database + materialize + batch + trim variant.

Builds a real on-disk ``db.duckdb``, builds its stratified sample with
``build_sample_db``, then overlays the variant and drives ``con.loop(...)``.

The overlay installs ``duckloop._sample_db`` (a whole new module the variant
imports) and patches ``materialize_prefix`` / ``make_chunks`` / ``run_passes``
/ ``loop`` onto the default package.

Ranking uses ``MAX(amount)`` per region, which equals ``1000 * region``
regardless of sampling — so the top-k / top-p selection is deterministic and
the test is not flaky.

Run:
    python duckloop_variants/loop_sample_db/mat_para_sample_trim/test_sample_db.py
"""
from __future__ import annotations

import os
import sys
import tempfile
from contextlib import ExitStack
from pathlib import Path

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
sys.path.insert(0, _REPO_ROOT)

import pandas as pd

import duckloop as dl
from duckloop_variants._overlay import apply_variant


HERE = Path(__file__).resolve().parent

# The sample-db BUILDER is harness-only and no longer part of the duckloop
# package: it is the shared engine tasks/_sample_db_common.py (per-task builders
# under tasks/<task>/_sample_db.py wrap it). The agent-readable _sample.py only
# inlines sample_db_path, so no _sample_db module is installed into duckloop.
SAMPLE_DB_COMMON = Path(_REPO_ROOT) / "tasks" / "_sample_db_common.py"
MAT_FILE = HERE / "_materialize.py"
CHUNKER_FILE = HERE / "_chunker.py"
SAMPLE_FILE = HERE / "_sample.py"
LOOP_FILE = HERE / "_loop.py"

N_REGIONS = 30
ROWS_PER_REGION = 500

PREFIX = "WITH s AS (\n  SELECT region, amount FROM sales\n)"
# One row per query: a no-GROUP-BY aggregate over one region's rows.
TEMPLATE = (
    "SELECT {r} AS region, MAX(amount) AS mx, SUM(amount) AS total, "
    "COUNT(*) AS c FROM s WHERE region = {r}"
)
REGIONS = list(range(1, N_REGIONS + 1))


def build_original_db(path):
    con = dl.connect(str(path))
    con.execute(
        f"""
        CREATE TABLE sales AS
        SELECT (i % {N_REGIONS}) + 1 AS region,
               1000 * ((i % {N_REGIONS}) + 1) AS amount
        FROM range({N_REGIONS * ROWS_PER_REGION}) t(i)
        """
    )
    # A tiny lookup table (< min_rows) that must be copied whole.
    con.execute("CREATE TABLE region_names AS SELECT 1 AS region, 'north' AS name")
    con.close()


def _overlay(stack):
    # _sample.py inlines sample_db_path (no separate _sample_db module to
    # install); just overlay the variant modules onto the default package.
    stack.enter_context(apply_variant(
        variant_file=str(MAT_FILE),
        target_module="duckloop._materialize",
        attrs=["materialize_prefix"],
    ))
    stack.enter_context(apply_variant(
        variant_file=str(CHUNKER_FILE),
        target_module="duckloop._chunker",
        attrs=["make_chunks"],
    ))
    stack.enter_context(apply_variant(
        variant_file=str(SAMPLE_FILE),
        target_module="duckloop._sample",
        attrs=["run_passes"],
    ))
    stack.enter_context(apply_variant(
        variant_file=str(LOOP_FILE),
        target_module="duckloop._loop",
        attrs=["loop"],
    ))


def main():
    tmp = tempfile.mkdtemp(prefix="dl_sampledb_")
    orig = Path(tmp) / "db.duckdb"
    build_original_db(orig)

    # Load the shared builder directly (harness-only; not part of the duckloop pkg).
    import importlib.util
    spec = importlib.util.spec_from_file_location("_sdb_common", str(SAMPLE_DB_COMMON))
    sdb = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sdb)

    print("=== build_sample_db: stratified sample of the whole database ===\n")
    sample_path = sdb.build_sample_db(
        str(orig), min_rows=50, max_rows=100000, sample_ratio=0.2
    )
    print(f"sample db: {sample_path}")
    assert Path(sample_path).name == "db.sample.duckdb", sample_path
    assert Path(sample_path).exists()

    # Inspect the sample directly by row counts (no metadata tables are
    # stored): the big table is sampled (~0.2), the tiny table copied whole,
    # and only the sampled tables exist in the sample database.
    import duckdb
    chk = duckdb.connect(sample_path, read_only=True)
    sales_n = chk.execute("SELECT count(*) FROM sales").fetchone()[0]
    names_n = chk.execute("SELECT count(*) FROM region_names").fetchone()[0]
    sample_tables = {
        r[0] for r in chk.execute(
            "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'main'"
        ).fetchall()
    }
    chk.close()
    full_sales = N_REGIONS * ROWS_PER_REGION
    print(f"sales: {sales_n}/{full_sales} rows; region_names: {names_n} rows; "
          f"tables in sample db: {sorted(sample_tables)}")
    # Only the two sampled tables — no _duckloop_sample_* bookkeeping tables.
    assert sample_tables == {"sales", "region_names"}, sample_tables
    assert names_n == 1  # tiny table copied whole (<= min_rows)
    assert 0.1 * full_sales < sales_n < 0.3 * full_sales, sales_n  # sampled ~0.2
    print("PASS — stratified sample built (big table sampled, tiny table copied, no metadata)\n")

    # ---- top_k trimming ----
    print("=== top_k=0.1 by MAX(amount) DESC → top 3 regions, re-run on full ===\n")
    con = dl.connect(str(orig), read_only=True)
    with ExitStack() as stack:
        _overlay(stack)
        result = con.loop(
            TEMPLATE, prefix=PREFIX, r=REGIONS,
            top_k=0.1, order_by=[("mx", "desc")],
        )
    con.close()
    assert isinstance(result, pd.DataFrame), type(result)
    got = sorted(result["region"].tolist())
    print(f"\nreturned regions: {got}")
    assert got == [28, 29, 30], got
    # Full-data values, deterministic: mx = 1000*region.
    assert result.set_index("region")["mx"].to_dict() == {30: 30000, 29: 29000, 28: 28000}
    print("PASS — top_k keeps exactly the top 3 regions with full-data values\n")

    # ---- top_p only ----
    print("=== top_p mx>=29000 (desc) → regions 29,30 ===\n")
    con = dl.connect(str(orig), read_only=True)
    with ExitStack() as stack:
        _overlay(stack)
        result = con.loop(
            TEMPLATE, prefix=PREFIX, r=REGIONS,
            top_p=[("mx", 29000)], order_by=[("mx", "desc")],
        )
    con.close()
    got = sorted(result["region"].tolist())
    print(f"\nreturned regions: {got}")
    assert got == [29, 30], got
    print("PASS — top_p threshold narrows to the right regions\n")

    # ---- top_k AND top_p → intersection ----
    print("=== top_k=0.1 (top 3: 28,29,30) ∩ top_p mx>=29000 (29,30) → {29,30} ===\n")
    con = dl.connect(str(orig), read_only=True)
    with ExitStack() as stack:
        _overlay(stack)
        result = con.loop(
            TEMPLATE, prefix=PREFIX, r=REGIONS,
            top_k=0.1, top_p=[("mx", 29000)], order_by=[("mx", "desc")],
        )
    con.close()
    got = sorted(result["region"].tolist())
    print(f"\nreturned regions: {got}")
    assert got == [29, 30], got
    print("PASS — top_k ∩ top_p is the intersection\n")

    # ---- m == 0 short-circuit → all sample rows ----
    print("=== top_k target rounds to 0 (int(0.01*30)==0) → all sample rows ===\n")
    con = dl.connect(str(orig), read_only=True)
    with ExitStack() as stack:
        _overlay(stack)
        result = con.loop(
            TEMPLATE, prefix=PREFIX, r=REGIONS,
            top_k=0.01, order_by=[("mx", "desc")],
        )
    con.close()
    print(f"\nreturned {len(result)} rows (expected all {N_REGIONS})")
    assert len(result) == N_REGIONS, len(result)
    print("PASS — a top_k target of 0 returns all sample rows (no full pass)\n")

    # ---- empty top_k ∩ top_p → empty result (no row is force-kept) ----
    print("=== empty intersection (top 3 ∩ top_p mx>=40000 → {}) → 0 rows ===\n")
    con = dl.connect(str(orig), read_only=True)
    with ExitStack() as stack:
        _overlay(stack)
        result = con.loop(
            TEMPLATE, prefix=PREFIX, r=REGIONS,
            top_k=0.1, top_p=[("mx", 40000)], order_by=[("mx", "desc")],
        )
    con.close()
    print(f"\nreturned {len(result)} rows (expected 0)")
    assert len(result) == 0, len(result)
    print("PASS — an empty top_k ∩ top_p returns no rows (nothing force-kept)\n")

    # ---- multi-row query → trimming unsupported, sample rows returned ----
    print("=== multi-row queries → trimming unsupported (return sample rows) ===\n")
    multi_template = "SELECT {r} AS region, amount FROM s WHERE region = {r} AND amount > 0"
    con = dl.connect(str(orig), read_only=True)
    with ExitStack() as stack:
        _overlay(stack)
        result = con.loop(
            multi_template, prefix=PREFIX, r=REGIONS,
            top_k=0.1, order_by=[("amount", "desc")],
        )
    con.close()
    print(f"\nreturned {len(result)} rows across {result['region'].nunique()} regions")
    assert result["region"].nunique() == N_REGIONS, result["region"].nunique()
    assert len(result) > N_REGIONS  # many rows per region
    print("PASS — multi-row queries fall back to the sampled results\n")

    # ---- no trim knobs → sample results ----
    print("=== no top_k / top_p → sample results returned ===\n")
    con = dl.connect(str(orig), read_only=True)
    with ExitStack() as stack:
        _overlay(stack)
        result = con.loop(TEMPLATE, prefix=PREFIX, r=REGIONS)
    con.close()
    print(f"\nreturned {len(result)} rows (one per region)")
    assert len(result) == N_REGIONS, len(result)
    print("PASS — untrimmed sample sweep returns one row per query\n")

    # ---- validation ----
    print("=== argument validation ===\n")
    con = dl.connect(str(orig), read_only=True)
    with ExitStack() as stack:
        _overlay(stack)
        for bad, why in [
            (dict(r=REGIONS, top_k=0.1), "top_k without order_by"),
            (dict(r=REGIONS, top_p=[("mx", 1)]), "top_p without order_by"),
            (dict(r=REGIONS, top_k=1.0, order_by=[("mx", "desc")]), "top_k >= 1"),
            (dict(r=REGIONS, top_k=-0.1, order_by=[("mx", "desc")]), "top_k < 0"),
            (dict(r=REGIONS, top_p=[("nope", 1)], order_by=[("mx", "desc")]), "top_p col not in order_by"),
        ]:
            try:
                con.loop(TEMPLATE, prefix=PREFIX, **bad)
            except ValueError as e:
                print(f"  rejected ({why}): {str(e)[:70]}")
            else:
                raise AssertionError(f"expected ValueError for: {why}")
    con.close()
    print("\nPASS — invalid arguments rejected with clear errors\n")

    print("ALL PASS")


if __name__ == "__main__":
    main()
