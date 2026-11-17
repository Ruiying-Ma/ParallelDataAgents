#!/usr/bin/env python3
"""Generate every possible duckloop README into ``./generated_readmes/``.

Enumerates the full cross-product of variant choices and writes one
markdown file per combination so you can diff / eyeball how the
generator reacts to each axis.

Usage:
    python tasks/test_duckloop_readme.py [output_dir]

Default output dir is ``tasks/generated_readmes/``.
"""
from __future__ import annotations

import itertools
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from duckloop_readmes.duckloop_readme import generate_readme


MATERIALIZE = ["dumb", "temp_table", "perm_table"]
PARALLEL    = ["dumb", "batched"]
SAMPLE      = ["dumb", "multi_ratio", "tunable_ratio", "direct_ratio"]
TRIM        = ["dumb", "topk"]
PRIMITIVES  = [[], ["fd"]]


def _slug(mat: str, par: str, sam: str, trm: str, prims: list[str]) -> str:
    p = "fd" if prims else "noprim"
    return f"mat-{mat}__par-{par}__sam-{sam}__trm-{trm}__{p}"


def main(out_dir: Path) -> None:
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True)

    combos = list(itertools.product(MATERIALIZE, PARALLEL, SAMPLE, TRIM, PRIMITIVES))
    print(f"Generating {len(combos)} READMEs into {out_dir}/")

    for mat, par, sam, trm, prims in combos:
        active = {
            "materialize": mat,
            "parallel":    par,
            "sample":      sam,
            "trim":        trm,
            "primitives":  prims or ["none"],
        }
        md = generate_readme(active)
        slug = _slug(mat, par, sam, trm, prims)
        path = out_dir / f"{slug}.md"
        path.write_text(md)
        print(f"  {slug:60} {len(md):6} bytes")

    print(f"\nDone. {len(combos)} files written to {out_dir}/")


if __name__ == "__main__":
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parent / "generated_readmes"
    main(out)
