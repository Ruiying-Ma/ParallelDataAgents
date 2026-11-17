"""Roofline a-priori plan-cost estimator (see ``duckloop_plan_model_simple.md``).

Drop-in replacement for ``_plan_cost`` at the API level. duckloop uses it the
same way::

    from . import cost_estimate as pc      # instead of  _plan_cost
    sizes  = pc.load_sizes(db_path)
    budget = pc.effective_budget(conn)
    tf, spill = pc.estimate_exec_time(sample_conn, full_conn, sql, ts, sizes, budget)

Model summary:
  * per operator: WorkCount(o, role) [calibrated c_mem-unit constants],
    Bytes(o) [spillable footprint, breakers only].
  * spill: Spilled = max(0, Bytes - M); charged as extra CPU + I/O bytes.
  * plan: max(W_cpu / p, W_io).
  * time: tf = ts * Ef / Es (absolute unit cancels; c_mem = 1).

``estimate_loop_time`` is temporarily delegated to ``_plan_cost``.
"""
from __future__ import annotations

from .sidecar import load_sizes, flatten
from .config import effective_budget, thread_count
from .plan import explain_tree, group_columns, distinct_agg_column
from .context import Context
from .constants import Constants, DEFAULT_CONSTANTS
from .estimate import plan_estimate, estimate_exec_time, estimate_loop_time

__all__ = [
    "load_sizes", "flatten", "effective_budget", "thread_count",
    "explain_tree", "group_columns", "distinct_agg_column",
    "Context", "Constants", "DEFAULT_CONSTANTS",
    "plan_estimate", "estimate_exec_time", "estimate_loop_time",
]
