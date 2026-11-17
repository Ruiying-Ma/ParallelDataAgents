"""Programmatic rewrite rules for con.loop templates.

Pipeline:
  roles.classify(template)  -> where each {placeholder} lands (its clause role)
  fuse.fuse(template, ...)  -> one fused SQL + unpivot(), or None to keep the
                               per-query path

Rules, keyed by the clause a placeholder varies in:
  R1  AGG_ARG            -> merge the aggregate projections            (fuse.py)
  R2  col = {ph}         -> promote col to GROUP BY                     (fuse.py)
  guard  {ph} IS NOT NULL (on an agg arg) -> drop; null-skipping aggs   (fuse.py)
  guard  count(*) + 2 dropped null-guards -> regr_count(y, x)          (fuse.py)
  R4  GROUP_KEY          -> GROUPING SETS                              (TODO)
  R5  invariant FROM     -> WITH x AS MATERIALIZED (...)  (no-prefix)  (TODO)
"""
from .roles import classify, placeholder_names
from .fuse import fuse, FusedPlan

__all__ = ["classify", "placeholder_names", "fuse", "FusedPlan"]
