"""Tests for duckloop.py."""

import sys
import os
sys.path.insert(0, os.path.dirname(__file__))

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
        # 2x2 = 4 parts; keys sorted → a, b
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
        # upper-triangular: (1,2),(1,3),(2,3) = 3 parts
        self.assertEqual(len(parts), 3)

    def test_distinct_dedup(self):
        parts, _ = _render_parts(
            "SELECT {a}, {b}",
            a=[1, 2], b=[1, 2],
            where=lambda a, b: a != b,
            distinct=True,
        )
        # (1,2) and (2,1) are the same multiset → 1 part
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

    def test_prefix_and_suffix_included(self):
        sql, _ = self.con.loop_sql(
            "SELECT {n}",
            prefix="-- prefix\n",
            suffix="\n-- suffix",
            n=[1],
        )
        self.assertTrue(sql.startswith("-- prefix"))
        self.assertTrue(sql.endswith("-- suffix"))

    def test_custom_separator(self):
        sql, _ = self.con.loop_sql("SELECT {n}", separator="\nINTERSECT\n", n=[1, 2])
        self.assertIn("INTERSECT", sql)
        self.assertNotIn("UNION ALL", sql)


# ── loop() — basics ───────────────────────────────────────────────────────────

class TestLoopBasic(unittest.TestCase):

    def setUp(self):
        self.con = make_con()

    def tearDown(self):
        self.con.close()

    def test_returns_dataframe(self):
        df = self.con.loop("SELECT {n} AS val", n=[1, 2, 3], batch_size=None)
        self.assertIsInstance(df, pd.DataFrame)

    def test_row_count_single_var(self):
        df = self.con.loop("SELECT {n} AS val", n=[1, 2, 3], batch_size=None)
        self.assertEqual(len(df), 3)

    def test_values_correct(self):
        df = self.con.loop("SELECT {n} AS val", n=[10, 20], batch_size=None)
        self.assertSetEqual(set(df["val"]), {10, 20})

    def test_cartesian_product_rows(self):
        df = self.con.loop(
            "SELECT {a} AS a, {b} AS b",
            a=[1, 2], b=[10, 20],
            batch_size=None,
        )
        self.assertEqual(len(df), 4)

    def test_where_filter(self):
        df = self.con.loop(
            "SELECT {a} AS a, {b} AS b",
            a=[1, 2, 3], b=[1, 2, 3],
            where=lambda a, b: a < b,
            batch_size=None,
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
            batch_size=None,
        )
        self.assertEqual(len(df), 1)

    def test_connection_forwarding(self):
        df = self.con.execute("SELECT COUNT(*) AS c FROM nums").df()
        self.assertEqual(df["c"].iloc[0], 5)

    def test_context_manager(self):
        with dl.connect() as con:
            df = con.execute("SELECT 42 AS x").df()
        self.assertEqual(df["x"].iloc[0], 42)


# ── loop() — CTE prefix materialization ──────────────────────────────────────

class TestLoopCtePrefix(unittest.TestCase):

    PREFIX = "WITH src AS (\n    SELECT unnest([10, 20, 30]) AS val\n)"
    TEMPLATE = "SELECT {label} AS label, SUM(val) AS total FROM src WHERE val {op} 15"

    def setUp(self):
        self.con = make_con()

    def tearDown(self):
        self.con.close()

    def test_cte_result_correct(self):
        df = self.con.loop(
            "SELECT COUNT(*) AS c FROM src WHERE val > {t}",
            prefix=self.PREFIX,
            t=[10, 20],
            batch_size=None,
        )
        self.assertEqual(len(df), 2)

    def test_temp_table_dropped_after(self):
        self.con.loop(
            "SELECT COUNT(*) AS c FROM src WHERE val > {t}",
            prefix=self.PREFIX,
            t=[10],
            batch_size=None,
        )
        with self.assertRaises(Exception, msg="src temp table should be gone"):
            self.con.execute("SELECT * FROM src").df()

    def test_non_cte_prefix_passthrough(self):
        df = self.con.loop(
            "SELECT n FROM nums WHERE n = {n}",
            prefix="-- just a comment\n",
            n=[1, 2],
            batch_size=None,
        )
        self.assertEqual(len(df), 2)

    def test_cte_with_batching(self):
        df_one = self.con.loop(
            "SELECT COUNT(*) AS c FROM src WHERE val > {t}",
            prefix=self.PREFIX,
            t=[5, 10, 15, 20, 25],
            batch_size=None,
        )
        df_batch = self.con.loop(
            "SELECT COUNT(*) AS c FROM src WHERE val > {t}",
            prefix=self.PREFIX,
            t=[5, 10, 15, 20, 25],
            batch_size=2,
        )
        self.assertEqual(
            sorted(df_one["c"].tolist()),
            sorted(df_batch["c"].tolist()),
        )


# ── loop() — batch_size ───────────────────────────────────────────────────────

class TestLoopBatchSize(unittest.TestCase):

    VALS = list(range(1, 11))  # 10 values → easy to check chunking

    def setUp(self):
        self.con = make_con()

    def tearDown(self):
        self.con.close()

    def _run(self, batch_size):
        return self.con.loop(
            "SELECT {v} AS v",
            v=self.VALS,
            batch_size=batch_size,
        )

    def test_none_matches_explicit_full(self):
        df_none = self._run(None)
        df_full = self._run(len(self.VALS))
        self.assertSetEqual(set(df_none["v"]), set(df_full["v"]))
        self.assertEqual(len(df_none), len(df_full))

    def test_batch1_sequential(self):
        df = self._run(1)
        self.assertSetEqual(set(df["v"]), set(self.VALS))
        self.assertEqual(len(df), len(self.VALS))

    def test_batch2(self):
        df = self._run(2)
        self.assertSetEqual(set(df["v"]), set(self.VALS))
        self.assertEqual(len(df), len(self.VALS))

    def test_batch_larger_than_parts(self):
        df = self._run(1000)
        self.assertSetEqual(set(df["v"]), set(self.VALS))

    def test_suffix_applied_once_when_batching(self):
        df = self.con.loop(
            "SELECT {v} AS v",
            v=[3, 1, 2],
            suffix=" ORDER BY v ASC",
            batch_size=1,
        )
        self.assertEqual(list(df["v"]), [1, 2, 3])

    def test_suffix_in_oneshot(self):
        df = self.con.loop(
            "SELECT {v} AS v",
            v=[3, 1, 2],
            suffix=" ORDER BY v ASC",
            batch_size=None,
        )
        self.assertEqual(list(df["v"]), [1, 2, 3])

    def test_all_batch_sizes_agree(self):
        reference = sorted(self._run(None)["v"].tolist())
        for bs in [1, 2, 3, 5, 7, 100]:
            result = sorted(self._run(bs)["v"].tolist())
            self.assertEqual(result, reference, f"Mismatch at batch_size={bs}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
