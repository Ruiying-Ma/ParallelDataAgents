"""Thin shim — the FK-preserving sampler now lives in the live variant:
  duckloop_variants/loop_sample_db/mat_para_sample_trim/_sample_db.py

This module just re-exports it (loaded by path, so `from . import _log` inside
the variant degrades to no-logging when run loosely) so the tests here keep a
stable import. Nothing here reimplements the logic anymore.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
_LIVE = REPO / "duckloop_variants" / "loop_sample_db" / "mat_para_sample_trim" / "_sample_db.py"


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, str(path))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


_v = _load("_variant_sample_db", _LIVE)

# re-exports
build_sample_db = _v.build_sample_db          # now takes fk_preserve=/fk_edges=
fk_close = _v.fk_close
dangling_counts = _v.dangling_counts
sample_db_path = _v.sample_db_path
TPCDS_FK_EDGES = _v.TPCDS_FK_EDGES


def build_fk_sample_db(original_db="db.duckdb", *, min_rows, max_rows, sample_ratio,
                       edges=None, sample_db=None, verbose=False):
    """Back-compat convenience: an FK-preserving build (now just the variant's
    default). Kept so existing callers/tests still work."""
    return build_sample_db(original_db, min_rows=min_rows, max_rows=max_rows,
                           sample_ratio=sample_ratio, fk_preserve=True,
                           fk_edges=edges, sample_db=sample_db)
