"""Connection-derived oracles: the memory budget M and the thread count p."""
from __future__ import annotations

import re

from .constants import BUDGET_FRACTION


def _parse_bytes(s):
    if s is None:
        return None
    s = str(s).strip()
    m = re.match(r"([\d.]+)\s*([KMGT]?)i?B?", s, re.I)
    if not m:
        try:
            return float(s)
        except Exception:
            return None
    val = float(m.group(1))
    unit = m.group(2).upper()
    return val * {"": 1, "K": 1024, "M": 1024 ** 2,
                  "G": 1024 ** 3, "T": 1024 ** 4}[unit]


def _setting(conn, name):
    try:
        return conn.execute(f"SELECT current_setting('{name}')").fetchone()[0]
    except Exception:
        return None


def effective_budget(conn):
    """Per-operator byte budget ``M = BUDGET_FRACTION * memory_limit``.

    Note: unlike ``_plan_cost.effective_budget`` (which divides by threads), the
    roofline model gives each breaker a fraction of the whole limit and accounts
    for parallelism separately via ``thread_count`` in the CPU term. Falls back
    to 0.7 * 4 GiB."""
    mem = _parse_bytes(_setting(conn, "memory_limit")) or (4 * 1024 ** 3)
    return BUDGET_FRACTION * mem


def thread_count(conn):
    """Worker threads ``p`` (>= 1)."""
    try:
        return max(int(_setting(conn, "threads") or 1), 1)
    except Exception:
        return 1
