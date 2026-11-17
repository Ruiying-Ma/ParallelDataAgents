"""Prove: with direct_ratio+temp_table active and ``sample_ratio=1.0``,
the single full pass returns rows identical to what the default
``loop()`` returns for the same query.

Sampling-axis variant by itself doesn't apply a SAMPLE clause — the
default no-op materializer ignores ``ratio``. To exercise sampling
end-to-end we apply BOTH the materialization variant and this sampling
variant's two axis files:

  * sampling axis → direct_ratio (this directory): ``_loop`` (exposes
    the ``sample_ratio`` kwarg) and ``_sample`` (consumes it).
  * materialization axis → loop_materialize/temp_table.

Strategy:
  1. With dumb default → run, get ``df_default`` (single DataFrame).
  2. With all variants overlaid → run ``con.loop(..., sample_ratio=1.0)``,
     get list of (ratio, df). There is exactly one pass (ratio==1.0,
     no preview); its batches should concatenate to the same rows.

Run:
    python duckloop_variants/loop_sampled/direct_ratio/test_matches_default.py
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
from duckloop_variants._overlay import apply_variant, install_module


HERE = Path(__file__).resolve().parent
REPO = Path(_REPO_ROOT)

SAMPLE_FILE = HERE / "_sample.py"
PROGRESS_FILE = HERE.parent / "_progress.py"
LOOP_FILE = HERE / "_loop.py"
TEMP_MAT_FILE = REPO / "duckloop_variants" / "loop_materialize" / "temp_table" / "_materialize.py"


PREFIX = "WITH src AS (\n  SELECT v, bucket FROM big\n)"
TEMPLATE = (
    "SELECT {b} AS bucket, COUNT(*) AS c, SUM(v) AS s, "
    "MIN(v) AS mn, MAX(v) AS mx FROM src WHERE bucket = {b}"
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


def main():
    print("=== test: direct_ratio@sample_ratio==1.0 matches dumb default (combined with temp_table) ===\n")

    # 1) Dumb default
    con = build_con()
    df_default = con.loop(TEMPLATE, prefix=PREFIX, b=BUCKETS).sort_values("bucket").reset_index(drop=True)
    con.close()
    print(f"dumb default returned {len(df_default)} rows")
    print(df_default.to_string(index=False))

    # 2) direct_ratio (_loop + _sample) + temp_table overlays
    con = build_con()
    with ExitStack() as stack:
        stack.enter_context(install_module("duckloop._progress", str(PROGRESS_FILE)))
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
        # sample_ratio=1.0 → exactly one full pass (no preview).
        emissions = list(con.loop(TEMPLATE, prefix=PREFIX, sample_ratio=1.0, b=BUCKETS))
    con.close()

    ratios_seen = [r for r, _ in emissions]
    print(f"\nvariant emitted {len(emissions)} batches at ratios:")
    print(f"  {ratios_seen}")

    # One pass only — with the dumb chunker (one part per chunk) that is
    # exactly ``len(BUCKETS)`` emissions, all at ratio 1.0.
    assert len(emissions) == len(BUCKETS), (
        f"expected {len(BUCKETS)} emissions (single pass), got {len(emissions)}"
    )
    assert set(ratios_seen) == {1.0}, f"expected only ratio 1.0, got {set(ratios_seen)}"

    df_full = pd.concat(
        [df for r, df in emissions if r == 1.0], ignore_index=True
    ).sort_values("bucket").reset_index(drop=True)

    print(f"\nratio==1.0 batches concatenated to {len(df_full)} rows:")
    print(df_full.to_string(index=False))

    assert df_default.shape == df_full.shape, (
        f"shape mismatch: default {df_default.shape} vs variant {df_full.shape}"
    )
    pd.testing.assert_frame_equal(
        df_default, df_full,
        check_dtype=False,
        check_exact=True,
    )

    total_full = int(df_full["c"].sum())
    print(f"\nsanity: ratio=1.0 total = {total_full} (full table = 10000)")
    assert total_full == 10000, total_full

    print("\nPASS — variant @ sample_ratio==1.0 produces byte-identical rows to dumb default")


if __name__ == "__main__":
    main()
