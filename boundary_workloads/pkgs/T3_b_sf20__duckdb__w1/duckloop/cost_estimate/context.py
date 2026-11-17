"""Per-side estimation context: the statistics for one database side (sample or
full) plus the hardware oracles. Everything an operator needs to cost itself."""
from __future__ import annotations

from dataclasses import dataclass, field

from .constants import Constants, DEFAULT_CONSTANTS


@dataclass
class Context:
    ndv: dict           # {col: distinct_values} for this side
    width: dict         # {col: byte_width} (side-independent, but carried here)
    rows: dict          # {table: row_count} for this side
    budget: float       # M, per-operator byte budget
    threads: int = 1    # p
    consts: Constants = field(default=None)
    # group / distinct hints for the query being costed (set by the estimator)
    group_cols: list = field(default_factory=list)
    dcol: str = None
    dcol_ndv: int = 0

    def __post_init__(self):
        if self.consts is None:
            self.consts = DEFAULT_CONSTANTS

    def ndv_of(self, col, default=1):
        return max(self.ndv.get(col, default), 1)

    def table_rows(self, table, default=0):
        return self.rows.get(table, default)
