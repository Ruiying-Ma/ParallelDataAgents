"""Byte-width helpers: resolve column-set widths and aggregate state size from
the sidecar's per-column width / NDV maps."""
from __future__ import annotations

from . import plan

_DEFAULT_WIDTH = 8


def width(cols, width_map):
    """Summed byte width of a column-name iterable (missing -> 8 each)."""
    total = 0
    for c in cols or ():
        total += width_map.get(c, _DEFAULT_WIDTH)
    return total


def width_of_names_in(text, width_map):
    """Summed width of the DISTINCT base columns named in a plan expression
    string that resolve in ``width_map`` (0 if none resolve)."""
    total = 0
    for c in plan.colrefs_in(text):
        if c in width_map:
            total += width_map[c]
    return total


def agg_state_bytes(agg_text):
    """Fixed per-group state bytes for one aggregate. Exact DISTINCT aggregates
    return 0 (their state is sized separately via the distinct column)."""
    t = (agg_text or "").lower()
    if "distinct" in t:
        return 0
    fn = t.split("(", 1)[0].strip()
    if fn in ("count", "count_star"):
        return 8
    if fn in ("sum", "sumkahan"):
        return 16
    if fn == "avg":
        return 16
    if fn in ("stddev", "stddev_samp", "stddev_pop",
              "var_samp", "var_pop", "variance"):
        return 24
    if fn in ("min", "max", "first", "last", "arg_min", "arg_max"):
        return 8
    if fn in ("string_agg", "listagg", "list", "array_agg"):
        return 8
    if fn == "approx_count_distinct":
        return 12288
    return 8


def agg_state_total(aggs):
    return sum(agg_state_bytes(a) for a in (aggs or ()))
