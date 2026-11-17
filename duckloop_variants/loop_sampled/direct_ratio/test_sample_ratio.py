"""Prove direct_ratio's defining behavior: a SINGLE pass at the
agent-specified ``sample_ratio`` — no ``0.1`` preview pass, whatever
the value.

PROOF 1 — single pass at sample_ratio
    Over several ``sample_ratio`` values, only that one ratio is ever
    streamed (never an extra ``0.1`` preview), and the pass samples a
    strict subset of the full table for ``sample_ratio < 1.0``.

PROOF 2 — the ``sample_ratio`` kwarg is exposed ONLY when this variant
    is overlaid onto ``duckloop._loop.loop``. With the stock package,
    passing ``sample_ratio=`` reaches SQL rendering and raises; with the
    ``_loop`` overlay active it is consumed cleanly.

All passes use the temp_table materializer so sampling has a real
statistical effect.

Run:
    python duckloop_variants/loop_sampled/direct_ratio/test_sample_ratio.py
"""
from __future__ import annotations

import os
import sys
from contextlib import ExitStack
from pathlib import Path

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
sys.path.insert(0, _REPO_ROOT)

import duckloop as dl
from duckloop_variants._overlay import apply_variant, install_module


HERE = Path(__file__).resolve().parent
REPO = Path(_REPO_ROOT)

SAMPLE_FILE = HERE / "_sample.py"
PROGRESS_FILE = HERE.parent / "_progress.py"
LOOP_FILE = HERE / "_loop.py"
TEMP_MAT_FILE = REPO / "duckloop_variants" / "loop_materialize" / "temp_table" / "_materialize.py"


PREFIX = "WITH src AS (\n  SELECT v, bucket FROM big\n)"
TEMPLATE = "SELECT {b} AS bucket, COUNT(*) AS c FROM src WHERE bucket = {b}"
BUCKETS = list(range(13))


def build_con():
    con = dl.connect()
    con.execute(
        """
        CREATE TABLE big AS
        SELECT i AS v, (i % 13) AS bucket
        FROM range(1, 100001) t(i)
        """
    )
    return con


def _run(con, sample_ratio):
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
        return list(con.loop(TEMPLATE, prefix=PREFIX, sample_ratio=sample_ratio, b=BUCKETS))


def _ratios_and_totals(emissions):
    ratios, totals = [], {}
    for r, df in emissions:
        if r not in totals:
            ratios.append(r)
            totals[r] = 0
        totals[r] += int(df["c"].sum())
    return ratios, totals


def main():
    print("=== test: direct_ratio single pass, no preview ===\n")

    # ── PROOF 1: single pass at sample_ratio, no 0.1 preview ──
    print("── PROOF 1: single pass at sample_ratio (no preview) ──")
    for sr in (0.05, 0.1, 0.3, 0.5):
        con = build_con()
        emissions = _run(con, sr)
        con.close()
        ratios, totals = _ratios_and_totals(emissions)
        print(f"  sample_ratio={sr}: ratios={ratios}, totals={totals}")
        assert ratios == [sr], f"expected single pass [{sr}] (no preview), got {ratios}"
        assert len(emissions) == len(BUCKETS), (
            f"expected {len(BUCKETS)} emissions, got {len(emissions)}"
        )
        assert totals[sr] < 100000, f"ratio {sr} should sample a subset, got {totals[sr]}"

    # sample_ratio=1.0 → single full pass.
    con = build_con()
    emissions = _run(con, 1.0)
    con.close()
    ratios, totals = _ratios_and_totals(emissions)
    print(f"  sample_ratio=1.0: ratios={ratios}, totals={totals}")
    assert ratios == [1.0], f"expected single full pass [1.0], got {ratios}"
    assert totals[1.0] == 100000, f"ratio 1.0 should cover the full table, got {totals[1.0]}"

    print("  ✓ every sample_ratio runs exactly one pass at that fraction")
    print("  ✓ no 0.1 preview pass is ever inserted")

    # ── PROOF 2: kwarg exposed only when overlaid ──
    print("\n── PROOF 2: sample_ratio exposed only under this variant ──")
    con = build_con()
    raised = False
    try:
        con.loop(TEMPLATE, prefix=PREFIX, sample_ratio=0.3, b=BUCKETS)
    except Exception as e:
        raised = True
        print(f"  stock loop() rejected sample_ratio= as expected: {type(e).__name__}")
    finally:
        con.close()
    assert raised, "stock loop() should NOT accept a sample_ratio kwarg"

    con = build_con()
    emissions = _run(con, 0.3)
    con.close()
    assert len(emissions) > 0, "overlaid loop() should accept sample_ratio and stream"
    print("  ✓ stock loop() has no sample_ratio arg")
    print("  ✓ overlaid loop() accepts sample_ratio")

    print("\nPASS — direct_ratio runs one pass at sample_ratio with no preview")


if __name__ == "__main__":
    main()
