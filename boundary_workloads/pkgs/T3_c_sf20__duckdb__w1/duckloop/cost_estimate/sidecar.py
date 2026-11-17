"""Read the ``<sample_db>.sizes.json`` sidecar (row counts + per-column NDV +
byte width). Identical format to the one consumed by ``_plan_cost``."""
from __future__ import annotations

import json
from pathlib import Path


def load_sizes(sample_db_path):
    """Return the parsed sidecar dict, or ``None`` if absent/unreadable.

    Keys: ``full`` / ``sample`` (per-table row counts), ``full_ndv`` /
    ``sample_ndv`` (``{table: {col: ndv}}``), ``width`` (``{table: {col: bytes}}``)."""
    if not sample_db_path:
        return None
    p = Path(str(sample_db_path) + ".sizes.json")
    if not p.is_file():
        return None
    try:
        return json.loads(p.read_text())
    except Exception:
        return None


def flatten(by_table):
    """``{table: {col: v}}`` -> ``{col: v}`` (TPC-DS column names are ~unique;
    last-writer-wins is fine for a cost heuristic)."""
    out = {}
    for cols in (by_table or {}).values():
        if isinstance(cols, dict):
            out.update(cols)
    return out


def row_counts(by_table):
    """``{table: count}`` with values coerced to int (0 on failure)."""
    out = {}
    for t, v in (by_table or {}).items():
        try:
            out[t] = int(v)
        except Exception:
            out[t] = 0
    return out
