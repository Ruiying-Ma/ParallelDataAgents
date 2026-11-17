#!/usr/bin/env python3
"""Prove: ``runner.build_duckloop_package`` can compose the
``direct_ratio`` sampling variant together with the ``batched`` parallel
variant, and the assembled ``duckloop/`` package works end-to-end —
``loop(..., sample_ratio=...)`` streams a SINGLE ratio's ``(ratio, df)``
slices (no preview) AND the parts are batched by the batched chunker.

Two halves:

PROOF A — assembly provenance
    Build a package with ``materialize=temp_table``, ``parallel=batched``,
    ``sample=direct_ratio`` and assert each shipped file is byte-identical
    to the source it should have come from. ``_loop.py`` must be the
    ``direct_ratio`` one (it exposes ``sample_ratio``), NOT the parallel
    axis's. The generated README must document ``sample_ratio`` and must
    NOT advertise a ``0.1`` preview pass.

PROOF B — assembled package runs
    Import the freshly-built package in a subprocess and run a sweep with
    ``sample_ratio=0.5`` over 20 buckets. Assert the only ratio streamed
    is ``[0.5]`` (no preview) and that the batched chunker grouped the 20
    parts into ceil(20/16)=2 chunks (2 emissions total).

Run:
    python tasks/test_build_direct_ratio.py
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parent
sys.path.insert(0, str(REPO_ROOT))

from tasks.runner import build_duckloop_package, REPO_ROOT as RUNNER_REPO_ROOT


_CHILD = r"""
import json, sys
import duckloop as dl

con = dl.connect()
con.execute(
    "CREATE TABLE big AS SELECT i AS v, (i % 20) AS bucket FROM range(1, 10001) t(i)"
)
PREFIX = "WITH src AS (SELECT v, bucket FROM big)"
TEMPLATE = "SELECT {b} AS bucket, COUNT(*) AS c FROM src WHERE bucket = {b}"

emissions = list(con.loop(TEMPLATE, prefix=PREFIX, sample_ratio=0.5, b=list(range(20))))
con.close()

counts = {}
for r, df in emissions:
    counts[r] = counts.get(r, 0) + 1
print("RESULT " + json.dumps({
    "ratios": sorted(counts.keys()),
    "counts": {str(k): v for k, v in counts.items()},
    "total": len(emissions),
}))
"""


def _same_bytes(a: Path, b: Path) -> bool:
    return a.read_bytes() == b.read_bytes()


def main():
    print("=== test: build + run direct_ratio composed with batched ===\n")
    assert RUNNER_REPO_ROOT == REPO_ROOT, (RUNNER_REPO_ROOT, REPO_ROOT)

    with tempfile.TemporaryDirectory() as tmp:
        dest = Path(tmp)
        active = build_duckloop_package(
            dest,
            materialize="temp_table",
            parallel="batched",
            sample="direct_ratio",
            primitives=[],
        )
        print(f"active config: {active}")
        assert active["sample"] == "direct_ratio"
        assert active["parallel"] == "batched"

        dl_dir = dest / "duckloop"

        # ── PROOF A: provenance ──
        print("\n── PROOF A: assembled file provenance ──")
        expect = {
            "_loop.py":        REPO_ROOT / "duckloop_variants" / "loop_sampled" / "direct_ratio" / "_loop.py",
            "_sample.py":      REPO_ROOT / "duckloop_variants" / "loop_sampled" / "direct_ratio" / "_sample.py",
            "_chunker.py":     REPO_ROOT / "duckloop_variants" / "loop_parallel" / "batched" / "_chunker.py",
            "_materialize.py": REPO_ROOT / "duckloop_variants" / "loop_materialize" / "temp_table" / "_materialize.py",
        }
        for fname, src in expect.items():
            got = dl_dir / fname
            assert got.exists(), f"missing {fname} in assembled package"
            assert _same_bytes(got, src), (
                f"{fname} did not come from the expected source {src}"
            )
            print(f"  ✓ {fname:16} ← {src.relative_to(REPO_ROOT)}")

        loop_src = (dl_dir / "_loop.py").read_text()
        assert "sample_ratio" in loop_src, "_loop.py is not the direct_ratio variant"
        print("  ✓ _loop.py exposes sample_ratio (direct wins over parallel)")

        readme = (dest / "duckloop_readme.md").read_text()
        assert "sample_ratio" in readme, "README does not document sample_ratio"
        # direct_ratio's README must be self-contained: describe a single pass and
        # never reference another variant's concepts (e.g. tunable's "preview").
        assert "single pass" in readme, "direct_ratio README should describe a single pass"
        assert "preview" not in readme.lower(), (
            "direct_ratio README must not mention 'preview' — that is a "
            "tunable_ratio concept; each variant's README must be self-contained"
        )
        print("  ✓ README documents sample_ratio as a self-contained single pass (no 'preview')")

        # ── PROOF B: assembled package runs ──
        print("\n── PROOF B: assembled package runs end-to-end ──")
        env = {**os.environ, "PYTHONPATH": str(dest)}
        proc = subprocess.run(
            [sys.executable, "-c", _CHILD],
            cwd=dest, env=env, capture_output=True, text=True,
        )
        if proc.returncode != 0:
            print(proc.stdout)
            print(proc.stderr)
            raise AssertionError("assembled package failed to run")
        line = [l for l in proc.stdout.splitlines() if l.startswith("RESULT ")][-1]
        result = json.loads(line[len("RESULT "):])
        print(f"  streamed ratios: {result['ratios']}")
        print(f"  per-ratio emission counts: {result['counts']}")
        print(f"  total emissions: {result['total']}")

        assert result["ratios"] == [0.5], (
            f"sample_ratio=0.5 should stream only [0.5] (no preview), got {result['ratios']}"
        )
        assert result["counts"]["0.5"] == 2, (
            f"expected 2 batched chunks, got {result['counts']['0.5']}"
        )
        assert result["total"] == 2, result["total"]
        print("  ✓ sample_ratio=0.5 streamed only [0.5] — no 0.1 preview")
        print("  ✓ 20 parts grouped into 2 batched chunks (batched chunker active)")

    print("\nPASS — direct_ratio composes with batched parallelism via the runner")


if __name__ == "__main__":
    main()
