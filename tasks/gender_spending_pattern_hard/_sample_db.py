"""Per-task up-front sample database for ``gender_spending_pattern_hard``.

HARNESS-ONLY. ``gender_spending_pattern_hard`` uses the same 3-attribute-XOR
synthesis as ``gender_spending_pattern_3`` (only the scoring metric differs), so
the planted signal straddles the same three sales fact tables and it reuses
gender_spending_pattern's sampler verbatim (equal-frac on the fact tables + FK
closure). This module re-exports that ``build``. (The resulting samples are
identical to gender_spending_pattern_3's, which is why the db_cache is shared —
see ``_DB_SHARE`` in run.py and ``_DB_CACHE_ALIAS`` in runner.py.)
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

_GSP_SAMPLE_DB = (
    Path(__file__).resolve().parent.parent
    / "gender_spending_pattern" / "_sample_db.py"
)
_spec = importlib.util.spec_from_file_location("_gsp_sample_db", _GSP_SAMPLE_DB)
_gsp = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_gsp)

FACT_TABLES = _gsp.FACT_TABLES
build = _gsp.build
