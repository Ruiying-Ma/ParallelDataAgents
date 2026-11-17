"""Prove the two things that make tunable_ratio different from multi_ratio:

PROOF 1 — ratio derivation from the agent-specified ``sample_ratio``
    * ``sample_ratio <= 0.1`` → a single pass at exactly that ratio.
    * ``sample_ratio  > 0.1`` → ``0.1`` (cheap preview) then ``sample_ratio``.
    Checked over several ``sample_ratio`` values by inspecting which
    ratios are streamed and that the upper-bound pass actually samples
    a strictly larger subset than the 0.1 preview.

PROOF 2 — the ``sample_ratio`` kwarg is exposed ONLY when this variant
    is overlaid onto ``duckloop._loop.loop``. With the stock package,
    passing ``sample_ratio=`` reaches SQL rendering and raises; with the
    ``_loop`` overlay active it is consumed cleanly.

All passes use the temp_table materializer so sampling has a real
statistical effect.

Run:
    python duckloop_variants/loop_sampled/tunable_ratio/test_sample_ratio.py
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
LOOP_FILE = HERE / "_loop.py"
PROGRESS_FILE = HERE.parent / "_progress.py"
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
    """Return ordered distinct ratios and {ratio: total_count}."""
    ratios = []
    totals = {}
    for r, df in emissions:
        if r not in totals:
            ratios.append(r)
            totals[r] = 0
        totals[r] += int(df["c"].sum())
    return ratios, totals


def main():
    print("=== test: tunable_ratio sample_ratio derivation & exposure ===\n")

    # ── PROOF 1: ratio derivation ──
    print("── PROOF 1: ratio derivation from sample_ratio ──")

    # sample_ratio <= 0.1 → single pass at that ratio.
    for sr in (0.1, 0.05):
        con = build_con()
        emissions = _run(con, sr)
        con.close()
        ratios, totals = _ratios_and_totals(emissions)
        print(f"  sample_ratio={sr}: ratios={ratios}, totals={totals}")
        assert ratios == [sr], f"expected single pass [{sr}], got {ratios}"
        assert len(emissions) == len(BUCKETS), (
            f"expected {len(BUCKETS)} emissions, got {len(emissions)}"
        )
        assert totals[sr] < 100000, f"ratio {sr} should sample a subset, got {totals[sr]}"

    # sample_ratio > 0.1 → [0.1, sample_ratio], upper bound is a strict superset of the preview.
    for sr in (0.3, 0.5):
        con = build_con()
        emissions = _run(con, sr)
        con.close()
        ratios, totals = _ratios_and_totals(emissions)
        print(f"  sample_ratio={sr}: ratios={ratios}, totals={totals}")
        assert ratios == [0.1, sr], f"expected [0.1, {sr}], got {ratios}"
        assert len(emissions) == 2 * len(BUCKETS), (
            f"expected {2 * len(BUCKETS)} emissions, got {len(emissions)}"
        )
        assert totals[0.1] < totals[sr] < 100000, (
            f"expected 0.1 < {sr} < full: 0.1->{totals[0.1]}, {sr}->{totals[sr]}"
        )

    print("  ✓ sample_ratio <= 0.1 runs a single pass at that ratio")
    print("  ✓ sample_ratio  > 0.1 runs [0.1, sample_ratio], upper bound samples more")

    # ── PROOF 2: kwarg exposed only when overlaid ──
    print("\n── PROOF 2: sample_ratio exposed only under this variant ──")

    # Stock package: sample_ratio is not a recognized kwarg, so it falls
    # through to SQL rendering / execution and must raise.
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

    # With the _loop overlay, the very same call is accepted.
    con = build_con()
    emissions = _run(con, 0.3)
    con.close()
    assert len(emissions) > 0, "overlaid loop() should accept sample_ratio and stream"
    print("  ✓ stock loop() has no sample_ratio arg")
    print("  ✓ overlaid loop() accepts sample_ratio")

    print("\nPASS — sample_ratio drives ratio derivation and is variant-scoped")


if __name__ == "__main__":
    main()
