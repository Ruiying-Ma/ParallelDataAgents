"""Per-task up-front sample database for ``cust_fulfillment_analysis``.

HARNESS-ONLY (lives under ``tasks/``, never shipped into the agent-readable
``duckloop/`` package). ``runner.setup_duckloop_variant`` dispatches here by
task name to build ``db.sample.duckdb`` before the agent runs.

cust_fulfillment_analysis plants a functional dependency (``ss_cust_fulfillment`` in ``store_sales``,
determined by three cross-table attributes). An FD that holds on the full data
holds on any row subset, so plain stratified sampling preserves it — no
equal-fraction override is needed. The generic 4-way stratified rule + FK
closure is used as-is.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # tasks/ on path
import _sample_db_common as common  # noqa: E402


def build(db_path, *, sample_ratio, min_rows, max_rows, logger=None) -> str:
    """Build ``<db_path sibling>.sample`` and return its path."""
    return common.build_sample_db(
        db_path,
        min_rows=min_rows,
        max_rows=max_rows,
        sample_ratio=sample_ratio,
        logger=logger,
    )
