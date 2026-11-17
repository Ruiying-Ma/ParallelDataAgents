"""Prove the top-k trim variant keeps the right queries and returns a
single DataFrame.

The trim variant overlays both ``_loop`` (exposes ``top_k`` / ``order_by``)
and ``_sample`` (the trimming ``run_passes``). To exercise the 1% prune
sample end-to-end we also overlay the ``temp_table`` materializer, so a
``WITH name AS (...)`` prefix is materialized and the prune sample can be
drawn from it.

Strategy:
  1. Dumb default → run the full sweep, compute the ground-truth top-k
     (rank one-row-per-query results by the same ORDER BY) ourselves.
  2. Trim variant overlaid → ``con.loop(..., top_k=k, order_by=[...])``
     returns a single DataFrame; assert it equals the ground-truth top-k.
  3. Multi-row queries → assert the variant falls back to the untrimmed
     full result (all queries, every row).

Run:
    python duckloop_variants/loop_trim/topk/test_trim.py
"""
from __future__ import annotations

import os
import sys
from contextlib import ExitStack
from pathlib import Path

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
sys.path.insert(0, _REPO_ROOT)

import pandas as pd

import duckloop as dl
from duckloop_variants._overlay import apply_variant


HERE = Path(__file__).resolve().parent
REPO = Path(_REPO_ROOT)

SAMPLE_FILE = HERE / "_sample.py"
LOOP_FILE = HERE / "_loop.py"
TEMP_MAT_FILE = REPO / "duckloop_variants" / "loop_materialize" / "temp_table" / "_materialize.py"


PREFIX = "WITH src AS (\n  SELECT v, bucket FROM big\n)"
# One row per query: a no-GROUP-BY aggregate over the rows of one bucket.
TEMPLATE = (
    "SELECT {b} AS bucket, COUNT(*) AS c, SUM(v) AS s FROM src WHERE bucket = {b}"
)
BUCKETS = list(range(13))


def build_con():
    con = dl.connect()
    con.execute(
        """
        CREATE TABLE big AS
        SELECT i AS v, (i % 13) AS bucket
        FROM range(1, 10001) t(i)
        """
    )
    return con


def build_skewed_con():
    """Buckets 0,1,2 have 1000 rows each (a clear tie); buckets 3..12 have
    100 each — a strong enough signal that a 1% prune sample reliably
    keeps the three big buckets as candidates."""
    con = dl.connect()
    con.execute(
        """
        CREATE TABLE big AS
        SELECT i AS v, (i % 3) AS bucket FROM range(1, 3001) t(i)
        UNION ALL
        SELECT i AS v, (3 + (i % 10)) AS bucket FROM range(1, 1001) t(i)
        """
    )
    return con


def _overlay(stack):
    stack.enter_context(apply_variant(
        variant_file=TEMP_MAT_FILE,
        target_module="duckloop._materialize",
        attrs=["materialize_prefix"],
    ))
    stack.enter_context(apply_variant(
        variant_file=SAMPLE_FILE,
        target_module="duckloop._sample",
        attrs=["run_passes"],
    ))
    stack.enter_context(apply_variant(
        variant_file=LOOP_FILE,
        target_module="duckloop._loop",
        attrs=["loop"],
    ))


def main():
    print("=== test: top-k trim keeps the right queries (with temp_table) ===\n")

    # SUM(v) per bucket is distinct, so this ranking has no ties at the
    # cutoff — the result is exactly TOP_K rows.
    ORDER_BY = [("s", "desc")]
    TOP_K = 3

    # 1) Ground truth from the dumb default full sweep.
    con = build_con()
    df_full = con.loop(TEMPLATE, prefix=PREFIX, b=BUCKETS)
    con.close()
    expected = (
        df_full.sort_values(by=["s"], ascending=[False], kind="mergesort")
        .head(TOP_K)
        .reset_index(drop=True)
    )
    print(f"full sweep returned {len(df_full)} rows; ground-truth top-{TOP_K} by s DESC:")
    print(expected.to_string(index=False))

    # 2) Trim variant.
    con = build_con()
    with ExitStack() as stack:
        _overlay(stack)
        df_trim = con.loop(
            TEMPLATE, prefix=PREFIX, b=BUCKETS, top_k=TOP_K, order_by=ORDER_BY
        )
    con.close()

    assert isinstance(df_trim, pd.DataFrame), f"expected a DataFrame, got {type(df_trim)}"
    df_trim = df_trim.reset_index(drop=True)
    print(f"\ntrim returned {len(df_trim)} rows:")
    print(df_trim.to_string(index=False))

    assert len(df_trim) == TOP_K, f"expected {TOP_K} rows, got {len(df_trim)}"
    pd.testing.assert_frame_equal(expected, df_trim, check_dtype=False, check_exact=True)

    print("\nPASS — trim returns the exact top-k queries the full sweep would rank highest")

    # 2b) Tie inclusion: skewed data where buckets 0,1,2 each have 1000 rows
    # (a clear tie the 1% prune reliably surfaces) and buckets 3..12 have
    # 100 each. With top_k=1 by COUNT(*) DESC, WITH TIES must return ALL
    # three 1000-row buckets — more than top_k — not a single one.
    print("\n=== test: ties at the cutoff are included (WITH TIES) ===\n")
    con = build_skewed_con()
    with ExitStack() as stack:
        _overlay(stack)
        df_tie = con.loop(
            TEMPLATE, prefix=PREFIX, b=BUCKETS, top_k=1, order_by=[("c", "desc")]
        ).reset_index(drop=True)
    con.close()
    print(f"top_k=1 by c DESC returned {len(df_tie)} rows (ties included):")
    print(df_tie.to_string(index=False))
    assert len(df_tie) == 3, f"expected all 3 tied (c==1000) buckets, got {len(df_tie)}"
    assert set(df_tie["c"]) == {1000}, df_tie["c"].tolist()
    assert set(df_tie["bucket"]) == {0, 1, 2}, df_tie["bucket"].tolist()
    # Deterministic order among ties: by query index (= bucket) ascending.
    assert df_tie["bucket"].tolist() == [0, 1, 2], df_tie["bucket"].tolist()

    print("\nPASS — tied queries at the cutoff are all included, in deterministic order")

    # 2c) Neither top_k nor order_by → return ALL results, untrimmed.
    print("\n=== test: neither top_k nor order_by → all results (untrimmed) ===\n")
    con = build_con()
    df_base = con.loop(TEMPLATE, prefix=PREFIX, b=BUCKETS)  # dumb full sweep
    con.close()
    con = build_con()
    with ExitStack() as stack:
        _overlay(stack)
        df_all = con.loop(TEMPLATE, prefix=PREFIX, b=BUCKETS)  # no top_k, no order_by
    con.close()
    print(f"trim with no knobs returned {len(df_all)} rows (expected all {len(df_base)})")
    assert len(df_all) == len(BUCKETS), (len(df_all), len(BUCKETS))
    a = df_base.sort_values("bucket").reset_index(drop=True)
    b = df_all.sort_values("bucket").reset_index(drop=True)
    pd.testing.assert_frame_equal(a, b, check_dtype=False, check_exact=True)
    print("\nPASS — no knobs returns the full untrimmed sweep, same as the dumb default")

    # 2d) order_by only (no top_k) → ALL results, globally sorted.
    print("\n=== test: order_by only (no top_k) → all results, sorted ===\n")
    con = build_con()
    with ExitStack() as stack:
        _overlay(stack)
        df_sorted = con.loop(
            TEMPLATE, prefix=PREFIX, b=BUCKETS, order_by=[("c", "desc"), ("s", "asc")]
        ).reset_index(drop=True)
    con.close()
    expected_sorted = (
        df_base.sort_values(by=["c", "s"], ascending=[False, True], kind="mergesort")
        .reset_index(drop=True)
    )
    print(f"order_by-only returned {len(df_sorted)} rows (all, sorted by c DESC, s ASC)")
    print(df_sorted.to_string(index=False))
    assert len(df_sorted) == len(BUCKETS), (len(df_sorted), len(BUCKETS))
    pd.testing.assert_frame_equal(expected_sorted, df_sorted, check_dtype=False, check_exact=True)
    print("\nPASS — order_by without top_k returns every row, globally sorted")

    # 3) Multi-row queries → fall back to the untrimmed full result.
    print("\n=== test: multi-row queries fall back to untrimmed full sweep ===\n")
    multi_template = "SELECT {b} AS bucket, v FROM src WHERE bucket = {b} AND v <= 30"
    con = build_con()
    df_default_multi = con.loop(multi_template, prefix=PREFIX, b=BUCKETS)
    con.close()

    con = build_con()
    with ExitStack() as stack:
        _overlay(stack)
        df_trim_multi = con.loop(
            multi_template, prefix=PREFIX, b=BUCKETS, top_k=2, order_by=[("v", "desc")]
        )
    con.close()

    a = df_default_multi.sort_values(["bucket", "v"]).reset_index(drop=True)
    b = df_trim_multi.sort_values(["bucket", "v"]).reset_index(drop=True)
    print(f"default multi-row sweep: {len(a)} rows; trim fallback: {len(b)} rows")
    assert len(b) == len(a) > TOP_K, (len(a), len(b))
    pd.testing.assert_frame_equal(a, b, check_dtype=False, check_exact=True)

    print("\nPASS — multi-row queries trigger the untrimmed fallback (top_k/order_by ignored)")

    # 4) Argument validation.
    print("\n=== test: argument validation ===\n")
    con = build_con()
    with ExitStack() as stack:
        _overlay(stack)
        for bad_kwargs, why in [
            (dict(b=BUCKETS, top_k=3), "top_k without order_by"),
            (dict(b=BUCKETS, top_k=0, order_by=[("c", "desc")]), "non-positive top_k"),
            (dict(b=BUCKETS, top_k=2, order_by=[("c", "sideways")]), "bad direction"),
            (dict(b=BUCKETS, top_k=2, order_by=[("nope", "desc")]), "unknown column"),
        ]:
            try:
                con.loop(TEMPLATE, prefix=PREFIX, **bad_kwargs)
            except ValueError as e:
                print(f"  rejected ({why}): {e}")
            else:
                raise AssertionError(f"expected ValueError for: {why}")
    con.close()

    print("\nPASS — invalid top_k / order_by are rejected with clear errors")


if __name__ == "__main__":
    main()
