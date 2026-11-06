"""Per-task up-front sample database for ``correlated_pairs_v1`` (same sampler as correlated_pairs).

HARNESS-ONLY (lives under ``tasks/``, never shipped into the agent-readable
``duckloop/`` package). ``runner.setup_duckloop_variant`` and ``prime_db_cache.py``
dispatch here by task name to build ``db.sample.duckdb`` before the agent runs.

Unlike the other tasks, ``correlated_pairs`` DE-IDENTIFIES the database: run.py
renames every table and re-prefixes every column (``store_sales`` ->
``pos_transaction``, ``ss_cdemo_sk`` -> ``ptx_cdemo_sk``, ``customer_demographics``
-> ``client_profile``, ``cd_demo_sk`` -> ``prf_demo_sk``, ...). The generic FK graph
``TPCDS_FK_EDGES`` is keyed on the ORIGINAL names, so on the shipped (renamed) DB
it would match NOTHING and the FK closure would silently no-op — leaving the
sample's joins (including the planted pair's ``ptx_cdemo_sk = prf_demo_sk``)
broken/undersized. So we translate the FK graph through run.py's rename map
(``TABLE_MAP`` + ``_new_col``) and pass the de-identified edges explicitly.
Otherwise the generic 4-way stratified rule + FK closure is used as-is (the
planted correlation is a per-row relationship, preserved by stratified sampling).
"""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(_HERE.parent))          # tasks/ on path
import _sample_db_common as common              # noqa: E402

# Load the sibling run.py to reuse its de-identification maps (TABLE_MAP, _new_col)
# so the FK edges stay in lock-step with whatever renaming run.py performs.
_spec = importlib.util.spec_from_file_location("correlated_pairs_v1_run", _HERE / "run.py")
_run = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_run)


def _deidentified_fk_edges():
    """``TPCDS_FK_EDGES`` translated to the de-identified schema. Edges whose
    tables run.py does not rename (e.g. task-specific injected tables absent here)
    are dropped; the builder's ``_applicable_edges`` additionally skips any edge
    whose columns don't exist in the actual sample."""
    out = []
    for (child, fk, parent, pk) in common.TPCDS_FK_EDGES:
        if child not in _run.TABLE_MAP or parent not in _run.TABLE_MAP:
            continue
        out.append((
            _run.TABLE_MAP[child], _run._new_col(child, fk),
            _run.TABLE_MAP[parent], _run._new_col(parent, pk),
        ))
    return out


DEID_FK_EDGES = _deidentified_fk_edges()


def build(db_path, *, sample_ratio, min_rows, max_rows, logger=None) -> str:
    """Build ``<db_path sibling>.sample`` and return its path. Passes the
    de-identified FK edges so closure works on the renamed schema."""
    return common.build_sample_db(
        db_path,
        min_rows=min_rows,
        max_rows=max_rows,
        sample_ratio=sample_ratio,
        fk_edges=DEID_FK_EDGES,
        logger=logger,
    )
