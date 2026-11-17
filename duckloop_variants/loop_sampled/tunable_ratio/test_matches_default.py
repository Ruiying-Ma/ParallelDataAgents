"""Prove: with tunable_ratio+temp_table active, the rows yielded at
ratio==1.0 are identical to what the default ``loop()`` returns for
the same query, when the agent passes ``sample_ratio=1.0``.

Sampling-axis variant by itself doesn't apply a SAMPLE clause — the
default no-op materializer ignores ``ratio``. To actually exercise
sampling end-to-end we apply BOTH the materialization variant and this
sampling variant's two axis files:

  * sampling axis → tunable_ratio (this directory): ``_loop`` (exposes
    the ``sample_ratio`` kwarg) and ``_sample`` (consumes it).
  * materialization axis → loop_materialize/temp_table.

Strategy:
  1. With dumb default → run, get ``df_default`` (single DataFrame).
  2. With all variants overlaid → run ``con.loop(..., sample_ratio=1.0)``,
     get list of (ratio, df). With ``sample_ratio=1.0`` the derived
     ratios are ``[0.1, 1.0]``; the ratio==1.0 batches should
     concatenate to the same rows as the default.

Run:
    python duckloop_variants/loop_sampled/tunable_ratio/test_matches_default.py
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
LOOP_FILE = HERE / "_loop.py"
PROGRESS_FILE = HERE.parent / "_progress.py"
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
    print("=== test: tunable_ratio@ratio==1.0 matches dumb default (combined with temp_table) ===\n")

    # 1) Dumb default
    con = build_con()
    df_default = con.loop(TEMPLATE, prefix=PREFIX, b=BUCKETS).sort_values("bucket").reset_index(drop=True)
    con.close()
    print(f"dumb default returned {len(df_default)} rows")
    print(df_default.to_string(index=False))

    # 2) tunable_ratio (_loop + _sample) + temp_table overlays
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
        # sample_ratio=1.0 → derived ratios [0.1, 1.0].
        emissions = list(con.loop(TEMPLATE, prefix=PREFIX, sample_ratio=1.0, b=BUCKETS))
    con.close()

    ratios_seen = [r for r, _ in emissions]
    print(f"\nvariant emitted {len(emissions)} batches at ratios:")
    print(f"  {ratios_seen}")

    # Structural: with dumb chunker (one part per chunk), each of the two
    # derived ratios produces ``len(BUCKETS)`` emissions.
    expected = 2 * len(BUCKETS)
    assert len(emissions) == expected, (
        f"expected {expected} emissions, got {len(emissions)}"
    )

    df_full = pd.concat(
        [df for r, df in emissions if r == 1.0], ignore_index=True
    ).sort_values("bucket").reset_index(drop=True)
    df_10 = pd.concat(
        [df for r, df in emissions if r == 0.1], ignore_index=True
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
    total_10 = int(df_10["c"].sum())
    print(
        f"\nsanity: ratio=0.1 total rows sampled = {total_10}, "
        f"ratio=1.0 total = {total_full} (full table = 10000)"
    )
    assert total_full == 10000, total_full
    assert total_10 < total_full, (
        f"ratio=0.1 should sample a strict subset ({total_10} vs {total_full})"
    )

    print("\nPASS — variant @ ratio==1.0 produces byte-identical rows to dumb default")


if __name__ == "__main__":
    main()
