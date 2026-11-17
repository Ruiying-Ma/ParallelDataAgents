"""Tests for the batched parallelism variant.

Verifies that overlaying ``batched/_chunker.py`` + ``batched/_loop.py``
on top of the dumb defaults:
  * still produces correct query results
  * groups the rendered parts into batches of 8 (one execute per batch)
"""
from __future__ import annotations

import os
import sys
import unittest
from contextlib import ExitStack, contextmanager
from pathlib import Path

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
sys.path.insert(0, _REPO_ROOT)

import duckloop as dl
from duckloop_variants._overlay import apply_variant


HERE = Path(__file__).resolve().parent


@contextmanager
def _apply():
    # Overlay chunker first so the variant _loop.py's relative
    # ``from . import _chunker`` picks up the variant chunker.
    with ExitStack() as stack:
        stack.enter_context(apply_variant(
            variant_file=HERE / "_chunker.py",
            target_module="duckloop._chunker",
            attrs=["make_chunks"],
        ))
        stack.enter_context(apply_variant(
            variant_file=HERE / "_loop.py",
            target_module="duckloop._loop",
            attrs=["loop"],
        ))
        yield


class _CountingConn:
    """Wraps a real duckdb connection; counts execute() calls."""

    def __init__(self, real):
        object.__setattr__(self, "_real", real)
        object.__setattr__(self, "n_execs", 0)

    def execute(self, sql, *a, **kw):
        object.__setattr__(self, "n_execs", self.n_execs + 1)
        return self._real.execute(sql, *a, **kw)

    def __getattr__(self, name):
        return getattr(self._real, name)


class TestBatchedVariant(unittest.TestCase):

    VALS = list(range(1, 37))  # 36 parts

    def setUp(self):
        self.con = dl.connect()

    def tearDown(self):
        self.con.close()

    def test_result_matches_dumb(self):
        df_dumb = self.con.loop("SELECT {v} AS v", v=self.VALS).sort_values("v").reset_index(drop=True)
        with _apply():
            df_var = self.con.loop("SELECT {v} AS v", v=self.VALS)
            df_var = df_var.sort_values("v").reset_index(drop=True)
            self.assertTrue(df_dumb.equals(df_var))

    def test_batches_8_parts_per_execute(self):
        # 36 parts at fixed batch size 8 → 5 batches (8, 8, 8, 8, 4)
        real = self.con._conn
        counter = _CountingConn(real)
        object.__setattr__(self.con, "_conn", counter)
        try:
            with _apply():
                counter.n_execs = 0
                self.con.loop("SELECT {v} AS v", v=self.VALS)
                self.assertEqual(counter.n_execs, 5)
        finally:
            object.__setattr__(self.con, "_conn", real)

    def test_dumb_runs_one_per_part(self):
        # Without the variant, dumb runs one execute per part → 36 executes.
        real = self.con._conn
        counter = _CountingConn(real)
        object.__setattr__(self.con, "_conn", counter)
        try:
            counter.n_execs = 0
            self.con.loop("SELECT {v} AS v", v=self.VALS)
            self.assertEqual(counter.n_execs, 36)
        finally:
            object.__setattr__(self.con, "_conn", real)
