"""Tests for the DUMB defaults of duckloop.

Covers:
  * ``_render_parts`` — template expansion
  * ``loop_sql``      — pure string rendering
  * ``loop``          — execution, returns a single DataFrame, runs
                        queries one-at-a-time, inlines the prefix into
                        every query (no materialization). The dumb
                        ``loop`` has no ``batch_size`` kwarg — that
                        lives only in the ``loop_parallel/batched``
                        variant.

Tests for variants live next to each variant under
``duckloop_variants/<component>/<variance>/``.
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import unittest
import pandas as pd
import duckloop as dl
from duckloop import _render_parts, LoopConnection


def make_con():
    con = dl.connect()
    con.execute("""
        CREATE TABLE nums AS
        SELECT unnest([1, 2, 3, 4, 5]) AS n
    """)
    con.execute("""
        CREATE TABLE kv AS
        SELECT unnest(['a', 'b', 'c']) AS k,
               unnest([10,  20,  30 ]) AS v
    """)
    return con


# ── _render_parts ────────────────────────────────────────────────────────────

class TestRenderParts(unittest.TestCase):

    def test_single_var(self):
        parts, params = _render_parts("SELECT {x}", x=[1, 2, 3])
        self.assertEqual(parts, ["SELECT 1", "SELECT 2", "SELECT 3"])
        self.assertEqual(params, {})

    def test_cartesian_product(self):
        parts, _ = _render_parts("SELECT {a}, {b}", a=[1, 2], b=["x", "y"])
        self.assertEqual(len(parts), 4)
        self.assertIn("SELECT 1, x", parts)
        self.assertIn("SELECT 2, y", parts)

    def test_sql_params_passthrough(self):
        parts, params = _render_parts("SELECT {col}", col=["n"], limit=100)
        self.assertEqual(params, {"limit": 100})

    def test_where_filter(self):
        parts, _ = _render_parts(
            "SELECT {a}, {b}",
            a=[1, 2, 3], b=[1, 2, 3],
            where=lambda a, b: a < b,
        )
        self.assertEqual(len(parts), 3)

    def test_distinct_dedup(self):
        parts, _ = _render_parts(
            "SELECT {a}, {b}",
            a=[1, 2], b=[1, 2],
            where=lambda a, b: a != b,
            distinct=True,
        )
        self.assertEqual(len(parts), 1)

    def test_missing_placeholder_raises(self):
        with self.assertRaises(ValueError, msg="missing placeholder"):
            _render_parts("SELECT {x} + {y}", x=[1])

    def test_all_filtered_raises(self):
        with self.assertRaises(ValueError, msg="0 queries"):
            _render_parts("SELECT {x}", x=[1, 2], where=lambda x: False)

    def test_no_placeholders(self):
        parts, params = _render_parts("SELECT 42")
        self.assertEqual(parts, ["SELECT 42"])

    def test_single_value_not_list(self):
        parts, _ = _render_parts("SELECT {x}", x=7)
        self.assertEqual(parts, ["SELECT 7"])

    def test_string_value_not_split(self):
        parts, _ = _render_parts("SELECT '{x}'", x="hello")
        self.assertEqual(parts, ["SELECT 'hello'"])


# ── loop_sql ──────────────────────────────────────────────────────────────────

class TestLoopSql(unittest.TestCase):

    def setUp(self):
        self.con = make_con()

    def tearDown(self):
        self.con.close()

    def test_returns_string_and_dict(self):
        sql, params = self.con.loop_sql("SELECT {n}", n=[1, 2])
        self.assertIsInstance(sql, str)
        self.assertIsInstance(params, dict)

    def test_union_all_separator(self):
        sql, _ = self.con.loop_sql("SELECT {n}", n=[1, 2])
        self.assertIn("UNION ALL", sql)

    def test_prefix_included(self):
        sql, _ = self.con.loop_sql(
            "SELECT {n}",
            prefix="-- prefix\n",
            n=[1],
        )
        self.assertTrue(sql.startswith("-- prefix"))


# ── loop() — dumb default ─────────────────────────────────────────────────────

class TestLoopDumb(unittest.TestCase):

    def setUp(self):
        self.con = make_con()

    def tearDown(self):
        self.con.close()

    def test_returns_dataframe(self):
        df = self.con.loop("SELECT {n} AS val", n=[1, 2, 3])
        self.assertIsInstance(df, pd.DataFrame)

    def test_row_count_single_var(self):
        df = self.con.loop("SELECT {n} AS val", n=[1, 2, 3])
        self.assertEqual(len(df), 3)

    def test_values_correct(self):
        df = self.con.loop("SELECT {n} AS val", n=[10, 20])
        self.assertSetEqual(set(df["val"]), {10, 20})

    def test_cartesian_product_rows(self):
        df = self.con.loop("SELECT {a} AS a, {b} AS b", a=[1, 2], b=[10, 20])
        self.assertEqual(len(df), 4)

    def test_where_filter(self):
        df = self.con.loop(
            "SELECT {a} AS a, {b} AS b",
            a=[1, 2, 3], b=[1, 2, 3],
            where=lambda a, b: a < b,
        )
        self.assertEqual(len(df), 3)
        for _, row in df.iterrows():
            self.assertLess(row["a"], row["b"])

    def test_distinct(self):
        df = self.con.loop(
            "SELECT {a} AS a, {b} AS b",
            a=[1, 2], b=[1, 2],
            where=lambda a, b: a != b,
            distinct=True,
        )
        self.assertEqual(len(df), 1)

    def test_connection_forwarding(self):
        df = self.con.execute("SELECT COUNT(*) AS c FROM nums").df()
        self.assertEqual(df["c"].iloc[0], 5)

    def test_context_manager(self):
        with dl.connect() as con:
            df = con.execute("SELECT 42 AS x").df()
        self.assertEqual(df["x"].iloc[0], 42)

    def test_batch_size_kwarg_rejected(self):
        # The dumb ``loop`` has no ``batch_size`` kwarg — passing one
        # treats it as a ``$batch_size`` SQL parameter the template
        # never references, and duckdb raises a binder error.
        with self.assertRaises(Exception):
            self.con.loop("SELECT {n} AS val", n=[1, 2, 3], batch_size=2)


# ── loop() — prefix handling (dumb = inline) ──────────────────────────────────

class TestLoopPrefixDumb(unittest.TestCase):
    """The dumb default does NO materialization — the prefix is inlined
    into every query. Test that result correctness still holds.
    """

    PREFIX = "WITH src AS (\n    SELECT unnest([10, 20, 30]) AS val\n)"

    def setUp(self):
        self.con = make_con()

    def tearDown(self):
        self.con.close()

    def test_cte_result_correct(self):
        df = self.con.loop(
            "SELECT COUNT(*) AS c FROM src WHERE val > {t}",
            prefix=self.PREFIX,
            t=[10, 20],
        )
        self.assertEqual(len(df), 2)
        self.assertSetEqual(set(df["c"]), {1, 2})

    def test_non_cte_prefix_passthrough(self):
        df = self.con.loop(
            "SELECT n FROM nums WHERE n = {n}",
            prefix="-- just a comment\n",
            n=[1, 2],
        )
        self.assertEqual(len(df), 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
