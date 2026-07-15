"""Per-task up-front sample database for ``gender_spending_pattern``.

HARNESS-ONLY (lives under ``tasks/``, never shipped into the agent-readable
``duckloop/`` package). ``runner.setup_duckloop_variant`` dispatches here by
task name to build ``db.sample.duckdb`` before the agent runs.

The synthesis (run.py) plants an XOR gender signal into ``net_paid`` by scaling
each ``(item_price_high, channel_online)`` bucket by a fixed ±T. The signal's
two canceling halves straddle the sales fact tables: the ``item_price_high``
1-way marginal cancels only if ``store_sales`` (one parity half) and
``catalog_sales``/``web_sales`` (the other half) are sampled at the SAME
fraction. A fixed row-count cap samples them at different fractions and leaks a
large spurious 1-way signal (~43pp), so the fact tables are sampled equal-frac:
uniform Bernoulli at ``sample_ratio``, no ``max_rows`` cap. Dimensions keep the
generic stratified rule and are FK-closed.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # tasks/ on path
import _sample_db_common as common  # noqa: E402

# Sales fact tables the ±T signal straddles; all sampled at the same fraction.
FACT_TABLES = ("store_sales", "catalog_sales", "web_sales")


def build(db_path, *, sample_ratio, min_rows, max_rows, logger=None) -> str:
    """Build ``<db_path sibling>.sample`` and return its path."""
    return common.build_sample_db(
        db_path,
        min_rows=min_rows,
        max_rows=max_rows,
        sample_ratio=sample_ratio,
        equal_frac_tables=FACT_TABLES,
        logger=logger,
    )
