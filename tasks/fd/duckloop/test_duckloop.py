"""Tests for duckloop.py."""

import sys
import os
sys.path.insert(0, os.path.dirname(__file__))

import unittest
import pandas as pd
import duckloop as dl
from duckloop import (
    _render_parts, LoopConnection,
    _detect_vfd_false, _parse_order_limit,
    _LIMIT_STRIP_RE,
)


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


from pathlib import Path

_TPCDS_DB = str(Path.home() / "ParallelAgents/tasks_scripts/tpcds/sf1.0/tpcds_base.duckdb")
_TPCDS_AVAILABLE = os.path.exists(_TPCDS_DB)


def make_large_fd_con():
    """100-row orders table for 2-pass tests.

    Same FD structure as make_fd_con() but large enough that a 10 % sample
    reliably detects violations (expected ~10 rows per sample).

    order_id   → customer_id : holds   (order_id is unique)
    region     → customer_id : violates (East/West each cover 10 customers)
    product_id → customer_id : violates (each product bought by many customers)
    """
    con = dl.connect()
    con.execute("""
        CREATE TABLE orders AS
        SELECT
            i + 1                               AS order_id,
            101 + (i % 20)                      AS customer_id,
            CASE WHEN i % 2 = 0 THEN 'East'
                 ELSE 'West' END                AS region,
            CASE (i % 5)
                WHEN 0 THEN 'A' WHEN 1 THEN 'B'
                WHEN 2 THEN 'C' WHEN 3 THEN 'D'
                ELSE 'E' END                    AS product_id
        FROM range(100) t(i)
    """)
    return con


def make_fd_con():
    """In-memory connection with a small `orders` table.

    Schema: order_id, customer_id, region, product_id, amount

    Known FDs for target=customer_id:
      order_id   → customer_id : False  (each order belongs to one customer)
      region     → customer_id : True   (East has customers 101 and 103)
      product_id → customer_id : True   (product A bought by 101 and 102)

    Known FDs for target=amount:
      order_id                → amount : False
      customer_id             → amount : True  (customer 101 has 10 and 20)
      (customer_id,product_id)→ amount : False (unique per transaction)
    """
    con = dl.connect()
    con.execute("""
        CREATE TABLE orders AS SELECT * FROM (VALUES
            (1, 101, 'East', 'A', 10.0),
            (2, 101, 'East', 'B', 20.0),
            (3, 102, 'West', 'A', 15.0),
            (4, 102, 'West', 'C', 25.0),
            (5, 103, 'East', 'B', 30.0),
            (6, 103, 'East', 'D', 35.0)
        ) t(order_id, customer_id, region, product_id, amount)
    """)
    return con


# ── search_attributes — unit tests ────────────────────────────────────────────

class TestSearchAttributesUnit(unittest.TestCase):

    def setUp(self):
        self.con = make_fd_con()

    def tearDown(self):
        self.con.close()

    # --- output schema ---

    def test_output_has_required_columns(self):
        df = self.con.search_attributes("orders", "customer_id", cols=["region"])
        self.assertIn("determinant_cols", df.columns)
        self.assertIn("violates_fd", df.columns)

    def test_output_is_dataframe(self):
        df = self.con.search_attributes("orders", "customer_id", cols=["order_id"])
        self.assertIsInstance(df, pd.DataFrame)

    # --- depth=1 auto mode ---

    def test_depth1_row_count(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region", "product_id"], depth=1,
        )
        self.assertEqual(len(df), 3)

    def test_depth1_fd_holds(self):
        df = self.con.search_attributes("orders", "customer_id",
                                        cols=["order_id"], depth=1)
        row = df[df["determinant_cols"] == "order_id"].iloc[0]
        self.assertFalse(row["violates_fd"])

    def test_depth1_fd_violated(self):
        df = self.con.search_attributes("orders", "customer_id",
                                        cols=["region"], depth=1)
        row = df[df["determinant_cols"] == "region"].iloc[0]
        self.assertTrue(row["violates_fd"])

    def test_depth1_mixed_violations(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region"], depth=1,
        )
        by = df.set_index("determinant_cols")["violates_fd"]
        self.assertFalse(by["order_id"])
        self.assertTrue(by["region"])

    # --- depth=2 auto mode ---

    def test_depth2_row_count(self):
        # C(3,2) = 3
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region", "product_id"], depth=2,
        )
        self.assertEqual(len(df), 3)

    def test_depth2_no_self_pairs(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region", "product_id"], depth=2,
        )
        for det in df["determinant_cols"]:
            parts = [p.strip() for p in det.split(",")]
            self.assertEqual(len(parts), len(set(parts)),
                             f"self-pair in: {det!r}")

    def test_depth2_no_duplicate_unordered_pairs(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region", "product_id"], depth=2,
        )
        seen: set = set()
        for det in df["determinant_cols"]:
            key = frozenset(p.strip() for p in det.split(","))
            self.assertNotIn(key, seen, f"duplicate unordered pair: {det!r}")
            seen.add(key)

    def test_depth2_compound_fd_no_violation(self):
        # (customer_id, product_id) → amount: each combination is unique
        df = self.con.search_attributes(
            "orders", "amount",
            cols=["customer_id", "product_id"], depth=2,
        )
        self.assertEqual(len(df), 1)
        self.assertFalse(df.iloc[0]["violates_fd"])

    def test_depth2_compound_fd_violation(self):
        # (customer_id, region) → amount: e.g. (101, East) has amounts 10 and 20
        df = self.con.search_attributes(
            "orders", "amount",
            cols=["customer_id", "region"], depth=2,
        )
        self.assertEqual(len(df), 1)
        self.assertTrue(df.iloc[0]["violates_fd"])

    # --- explicit mode ---

    def test_explicit_mode_single_unary_set(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=[["region"]],
        )
        self.assertEqual(len(df), 1)
        self.assertEqual(df.iloc[0]["determinant_cols"], "region")
        self.assertTrue(df.iloc[0]["violates_fd"])

    def test_explicit_mode_single_binary_set(self):
        df = self.con.search_attributes(
            "orders", "amount",
            cols=[["customer_id", "product_id"]],
        )
        self.assertEqual(len(df), 1)
        self.assertFalse(df.iloc[0]["violates_fd"])

    def test_explicit_mode_multiple_sets(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=[["order_id"], ["region"]],
        )
        self.assertEqual(len(df), 2)
        by = df.set_index("determinant_cols")["violates_fd"]
        self.assertFalse(by["order_id"])
        self.assertTrue(by["region"])

    def test_explicit_mode_varying_widths(self):
        # Mix unary and binary sets in one call
        df = self.con.search_attributes(
            "orders", "amount",
            cols=[["order_id"], ["customer_id", "product_id"]],
        )
        self.assertEqual(len(df), 2)
        by = df.set_index("determinant_cols")["violates_fd"]
        self.assertFalse(by["order_id"])
        self.assertFalse(by["customer_id, product_id"])

    # --- bin_cols ---

    def test_bin_cols_no_error(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["amount"], depth=1,
            bin_cols={"amount": 3},
        )
        self.assertEqual(len(df), 1)
        self.assertIn("violates_fd", df.columns)

    def test_bin_cols_correct_result(self):
        # NTILE(3) on amounts [10,15,20,25,30,35]:
        #   tile 1: {10,15} → customers {101,102} → NDV=2 → violation
        #   tile 2: {20,25} → customers {101,102} → NDV=2 → violation
        #   tile 3: {30,35} → customers {103,103} → NDV=1
        # BOOL_OR(ndv > 1) = True
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["amount"], depth=1,
            bin_cols={"amount": 3},
        )
        self.assertTrue(df.iloc[0]["violates_fd"])

    def test_bin_cols_irrelevant_col_ignored(self):
        # bin_cols specifies a column not in cols → no binning applied
        df_no_bin = self.con.search_attributes(
            "orders", "customer_id", cols=["region"],
        )
        df_ignored = self.con.search_attributes(
            "orders", "customer_id", cols=["region"],
            bin_cols={"amount": 5},
        )
        self.assertEqual(df_no_bin.iloc[0]["violates_fd"],
                         df_ignored.iloc[0]["violates_fd"])

    # --- extra_metrics ---

    def test_extra_metrics_column_present(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["region"],
            extra_metrics="MAX(ndv) AS max_ndv",
        )
        self.assertIn("max_ndv", df.columns)

    def test_extra_metrics_value(self):
        # region → customer_id:
        #   East: NDV=2, West: NDV=1  → MAX(ndv)=2, COUNT(*)=2
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["region"],
            extra_metrics="MAX(ndv) AS max_ndv, COUNT(*) AS num_groups",
        )
        row = df.iloc[0]
        self.assertEqual(row["max_ndv"], 2)
        self.assertEqual(row["num_groups"], 2)

    # --- inner_metrics ---

    def test_inner_and_extra_metrics(self):
        # inner: COUNT(*) AS row_count
        # outer: SUM(row_count) AS total_rows
        #   East=4 rows, West=2 rows → total=6
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["region"],
            inner_metrics="COUNT(*) AS row_count",
            extra_metrics="SUM(row_count) AS total_rows",
        )
        self.assertIn("total_rows", df.columns)
        self.assertEqual(df.iloc[0]["total_rows"], 6)

    def test_inner_metric_referenced_by_extra(self):
        # max of per-group row count: East=4, West=2 → MAX=4
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["region"],
            inner_metrics="COUNT(*) AS row_count",
            extra_metrics="MAX(row_count) AS max_group_size",
        )
        self.assertEqual(df.iloc[0]["max_group_size"], 4)

    # --- CTE source ---

    def test_cte_source_filters_correctly(self):
        # Only East rows: product B used by both 101 and 103 → violation
        src = "SELECT * FROM orders WHERE region = 'East'"
        df = self.con.search_attributes(src, "customer_id",
                                        cols=["product_id"], depth=1)
        self.assertEqual(len(df), 1)
        self.assertTrue(df.iloc[0]["violates_fd"])

    def test_cte_source_hold_fd(self):
        # Within West only, product_id → customer_id: no violation
        # (West rows: A→102, C→102 → each product maps to one customer)
        src = "SELECT * FROM orders WHERE region = 'West'"
        df = self.con.search_attributes(src, "customer_id",
                                        cols=["product_id"], depth=1)
        self.assertEqual(len(df), 1)
        self.assertFalse(df.iloc[0]["violates_fd"])

    # --- suffix ---

    def test_suffix_orders_result(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region", "product_id"],
            suffix="ORDER BY determinant_cols ASC",
        )
        self.assertEqual(
            list(df["determinant_cols"]),
            sorted(df["determinant_cols"].tolist()),
        )

    # --- sample parameter ---

    def test_sample_full_schema(self):
        df = self.con.search_attributes("orders", "customer_id",
                                        cols=["order_id"], sample=1.0)
        self.assertIn("determinant_cols", df.columns)
        self.assertIn("violates_fd", df.columns)

    def test_sample_full_fd_holds(self):
        # sample=1.0 keeps all rows; order_id → customer_id still holds
        df = self.con.search_attributes("orders", "customer_id",
                                        cols=["order_id"], sample=1.0)
        self.assertFalse(df.iloc[0]["violates_fd"])

    def test_sample_one_row_per_col_set(self):
        # output always has exactly one row per column set regardless of sample size
        df = self.con.search_attributes("orders", "customer_id",
                                        cols=["order_id", "region"], sample=0.5)
        self.assertEqual(len(df), 2)

    def test_sample_1_equals_no_sample(self):
        # sample=1 must produce the same result as sample=None (no sampling applied)
        df_none = self.con.search_attributes("orders", "customer_id",
                                             cols=["order_id", "region"])
        df_one = self.con.search_attributes("orders", "customer_id",
                                            cols=["order_id", "region"], sample=1)
        self.assertSetEqual(
            set(zip(df_none["determinant_cols"], df_none["violates_fd"])),
            set(zip(df_one["determinant_cols"], df_one["violates_fd"])),
        )

    def test_sample_cte_source(self):
        # sample works with a subquery source, not just a table name
        src = "SELECT * FROM orders WHERE region = 'East'"
        df = self.con.search_attributes(src, "customer_id",
                                        cols=["order_id"], sample=0.9)
        self.assertIn("violates_fd", df.columns)

    def test_sample_zero_raises(self):
        with self.assertRaises(ValueError):
            self.con.search_attributes("orders", "customer_id",
                                       cols=["order_id"], sample=0)

    def test_sample_above_one_raises(self):
        with self.assertRaises(ValueError):
            self.con.search_attributes("orders", "customer_id",
                                       cols=["order_id"], sample=1.1)

    def test_sample_negative_raises(self):
        with self.assertRaises(ValueError):
            self.con.search_attributes("orders", "customer_id",
                                       cols=["order_id"], sample=-0.5)

    # --- error cases ---

    def test_empty_cols_raises(self):
        with self.assertRaises(ValueError):
            self.con.search_attributes("orders", "customer_id", cols=[])

    def test_invalid_depth_raises(self):
        with self.assertRaises(ValueError):
            self.con.search_attributes("orders", "customer_id",
                                       cols=["region"], depth=3)

    def test_depth2_single_col_raises(self):
        # Only one column → no pairs → empty col_sets → ValueError
        with self.assertRaises(ValueError):
            self.con.search_attributes("orders", "customer_id",
                                       cols=["region"], depth=2)


# ── suffix-parsing helpers ────────────────────────────────────────────────────

class TestSuffixParsers(unittest.TestCase):

    # _detect_vfd_false
    def test_vfd_eq_false(self):
        self.assertTrue(_detect_vfd_false("WHERE violates_fd = FALSE"))

    def test_vfd_eq_false_lower(self):
        self.assertTrue(_detect_vfd_false("WHERE violates_fd = false"))

    def test_vfd_eq_zero(self):
        self.assertTrue(_detect_vfd_false("WHERE violates_fd = 0"))

    def test_vfd_is_false(self):
        self.assertTrue(_detect_vfd_false("WHERE violates_fd IS FALSE"))

    def test_vfd_is_not_true(self):
        self.assertTrue(_detect_vfd_false("WHERE violates_fd IS NOT TRUE"))

    def test_vfd_ne_true(self):
        self.assertTrue(_detect_vfd_false("WHERE violates_fd != TRUE"))

    def test_vfd_ne_angle_true(self):
        self.assertTrue(_detect_vfd_false("WHERE violates_fd <> TRUE"))

    def test_vfd_in_false(self):
        self.assertTrue(_detect_vfd_false("WHERE violates_fd IN (FALSE)"))

    def test_vfd_not_col(self):
        self.assertTrue(_detect_vfd_false("WHERE NOT violates_fd"))

    def test_vfd_not_paren(self):
        self.assertTrue(_detect_vfd_false("WHERE NOT (violates_fd)"))

    def test_vfd_inside_and(self):
        self.assertTrue(_detect_vfd_false(
            "WHERE violations < 3 AND violates_fd = FALSE ORDER BY violations"
        ))

    def test_vfd_false_negative_order_only(self):
        # ORDER BY violates_fd should NOT trigger — but our regex is column-name
        # based, not context-aware; this is a known acceptable false-positive
        # when the column appears in ORDER BY with an = FALSE comparison.
        # Test that plain ORDER BY without predicate does NOT trigger:
        self.assertFalse(_detect_vfd_false("ORDER BY violations ASC LIMIT 5"))

    def test_vfd_false_negative_no_pred(self):
        self.assertFalse(_detect_vfd_false("ORDER BY total_groups DESC LIMIT 10"))

    # _parse_order_limit
    def test_order_limit_basic(self):
        self.assertEqual(_parse_order_limit("ORDER BY x LIMIT 10"), (10, 0))

    def test_order_limit_with_offset(self):
        self.assertEqual(
            _parse_order_limit("ORDER BY x ASC LIMIT 5 OFFSET 20"), (5, 20)
        )

    def test_order_limit_no_order_by(self):
        self.assertIsNone(_parse_order_limit("LIMIT 10"))

    def test_order_limit_no_limit(self):
        self.assertIsNone(_parse_order_limit("ORDER BY x"))

    def test_order_limit_combined_suffix(self):
        suffix = "WHERE violates_fd = FALSE ORDER BY violations ASC LIMIT 3"
        self.assertEqual(_parse_order_limit(suffix), (3, 0))

    # --- line-break safety ---

    def test_vfd_newline_around_operator(self):
        self.assertTrue(_detect_vfd_false("WHERE violates_fd\n= FALSE"))
        self.assertTrue(_detect_vfd_false("WHERE violates_fd =\nFALSE"))

    def test_multiline_suffix_vfd_and_order_limit(self):
        suffix = "WHERE violates_fd = FALSE\nORDER BY violations ASC\nLIMIT 10"
        self.assertTrue(_detect_vfd_false(suffix))
        self.assertEqual(_parse_order_limit(suffix), (10, 0))

    def test_order_by_multiline_cols(self):
        suffix = "ORDER BY violations ASC,\n    n_attrs DESC\nLIMIT 5 OFFSET 2"
        k, o = _parse_order_limit(suffix)
        self.assertEqual((k, o), (5, 2))

    def test_order_newline_between_keywords(self):
        # ORDER\nBY is unusual but \s+ handles it
        self.assertEqual(_parse_order_limit("ORDER\nBY violations LIMIT 3"), (3, 0))

    def test_limit_offset_on_separate_lines(self):
        self.assertEqual(
            _parse_order_limit("ORDER BY x\nLIMIT 10\nOFFSET 3"), (10, 3)
        )

    # _LIMIT_STRIP_RE
    def test_limit_strip_basic(self):
        result = _LIMIT_STRIP_RE.sub("", "ORDER BY x LIMIT 10").strip()
        self.assertEqual(result, "ORDER BY x")

    def test_limit_strip_with_offset(self):
        result = _LIMIT_STRIP_RE.sub("", "ORDER BY x LIMIT 5 OFFSET 20").strip()
        self.assertEqual(result, "ORDER BY x")

    def test_limit_strip_multiline(self):
        suffix = "WHERE violates_fd = FALSE\nORDER BY violations\nLIMIT 10"
        result = _LIMIT_STRIP_RE.sub("", suffix).strip()
        self.assertNotIn("LIMIT", result.upper())
        self.assertIn("WHERE", result.upper())
        self.assertIn("ORDER BY", result.upper())

    def test_limit_strip_newline_in_limit(self):
        # LIMIT and its argument on separate lines
        result = _LIMIT_STRIP_RE.sub("", "ORDER BY x\nLIMIT\n10").strip()
        # \s+ in the pattern covers the newline between LIMIT and 10
        self.assertNotIn("10", result)

    def test_limit_strip_no_limit(self):
        # Nothing to strip when LIMIT is absent
        suffix = "WHERE violates_fd = FALSE ORDER BY violations"
        result = _LIMIT_STRIP_RE.sub("", suffix).strip()
        self.assertEqual(result, suffix)


# ── 2-pass optimisation — unit tests ─────────────────────────────────────────

class TestTwoPassOptimisation(unittest.TestCase):
    """Verify the 2-pass strategy produces correct results.

    Uses make_large_fd_con() (100 rows) so a 10 % sample is reliable enough
    to detect violations implicitly via the WHERE clause in pass-1.
    """

    def setUp(self):
        self.con = make_large_fd_con()

    def tearDown(self):
        self.con.close()

    # The 100-row orders table has:
    #   order_id   → customer_id : holds    (order_id is unique)
    #   region     → customer_id : violates (East/West each have 10 customers)
    #   product_id → customer_id : violates (each product has 20 customers)

    def test_vfd_filter_removes_violators(self):
        # With violates_fd = FALSE suffix, only order_id should survive
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region", "product_id"],
            suffix="WHERE violates_fd = FALSE",
        )
        self.assertEqual(len(df), 1)
        self.assertEqual(df.iloc[0]["determinant_cols"], "order_id")
        self.assertFalse(df.iloc[0]["violates_fd"])

    def test_vfd_filter_is_false_variant(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region"],
            suffix="WHERE violates_fd IS FALSE",
        )
        self.assertEqual(len(df), 1)
        self.assertFalse(df.iloc[0]["violates_fd"])

    def test_vfd_filter_not_col_variant(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region"],
            suffix="WHERE NOT violates_fd",
        )
        self.assertEqual(len(df), 1)

    def test_order_limit_reduces_candidates(self):
        # With extra_metrics counting groups, ORDER BY + LIMIT 1 should return 1 row
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region", "product_id"],
            extra_metrics="COUNT(*) AS n_groups",
            suffix="ORDER BY n_groups DESC LIMIT 1",
        )
        self.assertEqual(len(df), 1)

    def test_both_filters_combined(self):
        # suffix filters non-violators AND limits to top-1 by group count
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region", "product_id"],
            extra_metrics="COUNT(*) AS n_groups",
            suffix="WHERE violates_fd = FALSE ORDER BY n_groups DESC LIMIT 1",
        )
        self.assertEqual(len(df), 1)
        self.assertFalse(df.iloc[0]["violates_fd"])

    def test_no_two_pass_below_threshold(self):
        # sample=0.5 < 0.8 → single pass; suffix is still applied
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region"],
            suffix="WHERE violates_fd = FALSE",
            sample=0.5,
        )
        # Result may vary due to sampling, but schema must be correct
        self.assertIn("violates_fd", df.columns)

    def test_two_pass_with_high_sample(self):
        # sample=0.9 ≥ 0.8 → 2-pass triggered
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region", "product_id"],
            suffix="WHERE violates_fd = FALSE",
            sample=0.9,
        )
        # All returned rows must be non-violating
        self.assertTrue((df["violates_fd"] == False).all())

    def test_window_formula_zero_offset(self):
        # LIMIT 2 OFFSET 0: lower=max(0,0-6)=0, upper=min(3,8-0)=3 → keep all 3 candidates
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region", "product_id"],
            extra_metrics="COUNT(*) AS n_groups",
            suffix="ORDER BY n_groups ASC LIMIT 2",
        )
        self.assertEqual(len(df), 2)

    def test_empty_remaining_returns_empty_df(self):
        # All candidates violate FD; suffix filters them out → empty result
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["region", "product_id"],   # both violate
            suffix="WHERE violates_fd = FALSE",
        )
        self.assertEqual(len(df), 0)
        self.assertIn("determinant_cols", df.columns)


# ── 2-pass correctness: compare with/without 2-pass ─────────────────────────

class TestTwoPassCorrectness(unittest.TestCase):
    """Verify that search_attributes with sample=1 (triggers 2-pass when the
    suffix matches) returns the same result as a single-pass full-table scan
    with equivalent Python-side filtering/sorting.

    The 100-row orders table has deterministic FD results, making pass-1
    (10 % Bernoulli sample ≈ 10 rows) reliable enough to not mis-prune.

    FDs for target=customer_id:
      order_id   → customer_id : holds    (order_id is unique)
      product_id → customer_id : violates (4 distinct customers per product)
      region     → customer_id : violates (10 distinct customers per region)
    """

    COLS = ["order_id", "region", "product_id"]

    def setUp(self):
        self.con = make_large_fd_con()

    def tearDown(self):
        self.con.close()

    def _full_scan(self, extra_metrics="", suffix=""):
        """Single-pass full-table scan — no triggering suffix, no 2-pass."""
        return self.con.search_attributes(
            "orders", "customer_id",
            cols=self.COLS,
            extra_metrics=extra_metrics,
            suffix=suffix,
        )

    # ── violates_fd = FALSE suffix ────────────────────────────────────────────

    def test_vfd_false_equals_python_filter(self):
        ref = self._full_scan()
        expected = set(ref[ref["violates_fd"] == False]["determinant_cols"])

        result = self.con.search_attributes(
            "orders", "customer_id",
            cols=self.COLS,
            suffix="WHERE violates_fd = FALSE",
            sample=1,
        )
        self.assertEqual(set(result["determinant_cols"]), expected)
        self.assertTrue((result["violates_fd"] == False).all())

    def test_not_violates_fd_equals_python_filter(self):
        ref = self._full_scan()
        expected = set(ref[ref["violates_fd"] == False]["determinant_cols"])

        result = self.con.search_attributes(
            "orders", "customer_id",
            cols=self.COLS,
            suffix="WHERE NOT violates_fd",
            sample=1,
        )
        self.assertEqual(set(result["determinant_cols"]), expected)

    # ── ORDER BY + LIMIT suffix ───────────────────────────────────────────────

    def test_order_limit_top1_equals_python_head(self):
        # Reference: full scan with same ORDER BY but no LIMIT (no 2-pass trigger)
        ref = self._full_scan(
            extra_metrics="MAX(ndv) AS max_ndv",
            suffix="ORDER BY max_ndv ASC, determinant_cols ASC",
        )
        expected = set(ref.head(1)["determinant_cols"])

        result = self.con.search_attributes(
            "orders", "customer_id",
            cols=self.COLS,
            extra_metrics="MAX(ndv) AS max_ndv",
            suffix="ORDER BY max_ndv ASC, determinant_cols ASC LIMIT 1",
            sample=1,
        )
        self.assertEqual(len(result), 1)
        self.assertEqual(set(result["determinant_cols"]), expected)

    def test_order_limit_top2_equals_python_head(self):
        ref = self._full_scan(
            extra_metrics="MAX(ndv) AS max_ndv",
            suffix="ORDER BY max_ndv ASC, determinant_cols ASC",
        )
        expected = set(ref.head(2)["determinant_cols"])

        result = self.con.search_attributes(
            "orders", "customer_id",
            cols=self.COLS,
            extra_metrics="MAX(ndv) AS max_ndv",
            suffix="ORDER BY max_ndv ASC, determinant_cols ASC LIMIT 2",
            sample=1,
        )
        self.assertEqual(len(result), 2)
        self.assertEqual(set(result["determinant_cols"]), expected)

    # ── combined: violates_fd = FALSE + ORDER BY + LIMIT ─────────────────────

    def test_vfd_false_and_order_limit_equals_reference(self):
        # Reference: full scan (no suffix triggers), filter+sort in Python
        ref = self._full_scan(extra_metrics="MAX(ndv) AS max_ndv")
        expected = set(
            ref[ref["violates_fd"] == False]
            .sort_values(["max_ndv", "determinant_cols"])
            .head(1)["determinant_cols"]
        )

        result = self.con.search_attributes(
            "orders", "customer_id",
            cols=self.COLS,
            extra_metrics="MAX(ndv) AS max_ndv",
            suffix=(
                "WHERE violates_fd = FALSE"
                " ORDER BY max_ndv ASC, determinant_cols ASC"
                " LIMIT 1"
            ),
            sample=1,
        )
        self.assertEqual(set(result["determinant_cols"]), expected)
        self.assertTrue((result["violates_fd"] == False).all())


# ── search_attributes — TPC-DS integration tests ─────────────────────────────

@unittest.skipUnless(_TPCDS_AVAILABLE, "TPC-DS database not found")
class TestSearchAttributesTpcds(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.con = dl.connect(_TPCDS_DB, read_only=True)

    @classmethod
    def tearDownClass(cls):
        cls.con.close()

    # --- known FDs that hold (violates_fd = False) ---

    def test_pk_date_sk_determines_date(self):
        df = self.con.search_attributes("date_dim", "d_date",
                                        cols=["d_date_sk"], depth=1)
        self.assertFalse(df.iloc[0]["violates_fd"])

    def test_month_seq_determines_year(self):
        df = self.con.search_attributes("date_dim", "d_year",
                                        cols=["d_month_seq"], depth=1)
        self.assertFalse(df.iloc[0]["violates_fd"])

    def test_zip_determines_state(self):
        df = self.con.search_attributes("store", "s_state",
                                        cols=["s_zip"], depth=1)
        self.assertFalse(df.iloc[0]["violates_fd"])

    def test_item_pk_determines_brand(self):
        df = self.con.search_attributes("item", "i_brand_id",
                                        cols=["i_item_sk"], depth=1)
        self.assertFalse(df.iloc[0]["violates_fd"])

    # --- known FDs that are violated (violates_fd = True) ---

    def test_year_does_not_determine_month_seq(self):
        df = self.con.search_attributes("date_dim", "d_month_seq",
                                        cols=["d_year"], depth=1)
        self.assertTrue(df.iloc[0]["violates_fd"])

    def test_state_does_not_determine_zip(self):
        df = self.con.search_attributes("store", "s_zip",
                                        cols=["s_state"], depth=1)
        self.assertTrue(df.iloc[0]["violates_fd"])

    # --- compound FDs (explicit mode) ---

    def test_year_moy_dom_determines_date(self):
        df = self.con.search_attributes(
            "date_dim", "d_date",
            cols=[["d_year", "d_moy", "d_dom"]],
        )
        self.assertEqual(len(df), 1)
        self.assertFalse(df.iloc[0]["violates_fd"])

    def test_year_moy_does_not_determine_dom(self):
        df = self.con.search_attributes(
            "date_dim", "d_dom",
            cols=[["d_year", "d_moy"]],
        )
        self.assertEqual(len(df), 1)
        self.assertTrue(df.iloc[0]["violates_fd"])

    # --- depth=1 sweep: mixed violations in one call ---

    def test_depth1_sweep_date_dim_mixed(self):
        df = self.con.search_attributes(
            "date_dim", "d_month_seq",
            cols=["d_date_sk", "d_year"], depth=1,
        )
        self.assertEqual(len(df), 2)
        by = df.set_index("determinant_cols")["violates_fd"]
        self.assertFalse(by["d_date_sk"])
        self.assertTrue(by["d_year"])

    def test_depth1_sweep_store(self):
        df = self.con.search_attributes(
            "store", "s_state",
            cols=["s_zip", "s_state"], depth=1,
        )
        by = df.set_index("determinant_cols")["violates_fd"]
        self.assertFalse(by["s_zip"])
        self.assertFalse(by["s_state"])  # trivially: group by X, count distinct X = 1

    # --- row count correctness ---

    def test_row_count_depth1(self):
        cols = ["d_date_sk", "d_year", "d_moy", "d_dom"]
        df = self.con.search_attributes("date_dim", "d_date",
                                        cols=cols, depth=1)
        self.assertEqual(len(df), len(cols))

    def test_row_count_depth2(self):
        cols = ["d_date_sk", "d_year", "d_moy", "d_dom"]
        n = len(cols)
        df = self.con.search_attributes("date_dim", "d_date",
                                        cols=cols, depth=2)
        self.assertEqual(len(df), n * (n - 1) // 2)

    # --- inner_metrics + extra_metrics ---

    def test_inner_extra_metrics_tpcds(self):
        # d_year → d_moy: 12 months per year, total rows = 73049
        df = self.con.search_attributes(
            "date_dim", "d_moy",
            cols=["d_year"],
            inner_metrics="COUNT(*) AS day_count",
            extra_metrics="MAX(ndv) AS max_ndv, SUM(day_count) AS total_days",
        )
        self.assertEqual(len(df), 1)
        row = df.iloc[0]
        self.assertEqual(row["max_ndv"], 12)
        self.assertEqual(row["total_days"], 73049)

    # --- bin_cols ---

    def test_bin_cols_store_sales(self):
        df = self.con.search_attributes(
            "store_sales", "ss_store_sk",
            cols=["ss_sales_price"],
            bin_cols={"ss_sales_price": 10},
        )
        self.assertEqual(len(df), 1)
        self.assertTrue(df.iloc[0]["violates_fd"])

    # --- CTE source ---

    def test_cte_source_year_filter(self):
        # Within year 2000, each d_moy has exactly one d_month_seq
        src = "SELECT * FROM date_dim WHERE d_year = 2000"
        df = self.con.search_attributes(src, "d_month_seq",
                                        cols=["d_moy"], depth=1)
        self.assertEqual(len(df), 1)
        self.assertFalse(df.iloc[0]["violates_fd"])

    def test_cte_source_violation_survives_filter(self):
        # Even within one year, d_moy → d_date violates (month has many dates)
        src = "SELECT * FROM date_dim WHERE d_year = 2000"
        df = self.con.search_attributes(src, "d_date",
                                        cols=["d_moy"], depth=1)
        self.assertEqual(len(df), 1)
        self.assertTrue(df.iloc[0]["violates_fd"])

    # --- suffix ---

    def test_suffix_orders_output(self):
        cols = ["d_date_sk", "d_year", "d_moy"]
        df = self.con.search_attributes(
            "date_dim", "d_date",
            cols=cols,
            suffix="ORDER BY determinant_cols",
        )
        self.assertEqual(len(df), 3)
        self.assertEqual(
            list(df["determinant_cols"]),
            sorted(df["determinant_cols"].tolist()),
        )



if __name__ == "__main__":
    unittest.main(verbosity=2)
