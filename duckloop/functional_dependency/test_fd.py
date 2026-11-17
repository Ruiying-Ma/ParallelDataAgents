"""Tests for duckloop functional_dependency primitives: search_attributes,
suffix parsers, and the 2-pass optimisation."""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import unittest
import pandas as pd
import duckloop as dl
from duckloop import (
    _detect_vfd_false, _parse_order_limit,
    _LIMIT_STRIP_RE,
)

from pathlib import Path

_TPCDS_DB = str(Path.home() / "ParallelAgents/tasks_scripts/tpcds/sf1.0/tpcds_base.duckdb")
_TPCDS_AVAILABLE = os.path.exists(_TPCDS_DB)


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


def make_large_fd_con():
    """100-row orders table for 2-pass tests.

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
        df = self.con.search_attributes(
            "orders", "amount",
            cols=["customer_id", "product_id"], depth=2,
        )
        self.assertEqual(len(df), 1)
        self.assertFalse(df.iloc[0]["violates_fd"])

    def test_depth2_compound_fd_violation(self):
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
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["amount"], depth=1,
            bin_cols={"amount": 3},
        )
        self.assertTrue(df.iloc[0]["violates_fd"])

    def test_bin_cols_irrelevant_col_ignored(self):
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
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["region"],
            inner_metrics="COUNT(*) AS row_count",
            extra_metrics="SUM(row_count) AS total_rows",
        )
        self.assertIn("total_rows", df.columns)
        self.assertEqual(df.iloc[0]["total_rows"], 6)

    def test_inner_metric_referenced_by_extra(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["region"],
            inner_metrics="COUNT(*) AS row_count",
            extra_metrics="MAX(row_count) AS max_group_size",
        )
        self.assertEqual(df.iloc[0]["max_group_size"], 4)

    # --- CTE source ---

    def test_cte_source_filters_correctly(self):
        src = "SELECT * FROM orders WHERE region = 'East'"
        df = self.con.search_attributes(src, "customer_id",
                                        cols=["product_id"], depth=1)
        self.assertEqual(len(df), 1)
        self.assertTrue(df.iloc[0]["violates_fd"])

    def test_cte_source_hold_fd(self):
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
        df = self.con.search_attributes("orders", "customer_id",
                                        cols=["order_id"], sample=1.0)
        self.assertFalse(df.iloc[0]["violates_fd"])

    def test_sample_one_row_per_col_set(self):
        df = self.con.search_attributes("orders", "customer_id",
                                        cols=["order_id", "region"], sample=0.5)
        self.assertEqual(len(df), 2)

    def test_sample_1_equals_no_sample(self):
        df_none = self.con.search_attributes("orders", "customer_id",
                                             cols=["order_id", "region"])
        df_one = self.con.search_attributes("orders", "customer_id",
                                            cols=["order_id", "region"], sample=1)
        self.assertSetEqual(
            set(zip(df_none["determinant_cols"], df_none["violates_fd"])),
            set(zip(df_one["determinant_cols"], df_one["violates_fd"])),
        )

    def test_sample_cte_source(self):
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
        result = _LIMIT_STRIP_RE.sub("", "ORDER BY x\nLIMIT\n10").strip()
        self.assertNotIn("10", result)

    def test_limit_strip_no_limit(self):
        suffix = "WHERE violates_fd = FALSE ORDER BY violations"
        result = _LIMIT_STRIP_RE.sub("", suffix).strip()
        self.assertEqual(result, suffix)


# ── 2-pass optimisation — unit tests ─────────────────────────────────────────

class TestTwoPassOptimisation(unittest.TestCase):

    def setUp(self):
        self.con = make_large_fd_con()

    def tearDown(self):
        self.con.close()

    def test_vfd_filter_removes_violators(self):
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
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region", "product_id"],
            extra_metrics="COUNT(*) AS n_groups",
            suffix="ORDER BY n_groups DESC LIMIT 1",
        )
        self.assertEqual(len(df), 1)

    def test_both_filters_combined(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region", "product_id"],
            extra_metrics="COUNT(*) AS n_groups",
            suffix="WHERE violates_fd = FALSE ORDER BY n_groups DESC LIMIT 1",
        )
        self.assertEqual(len(df), 1)
        self.assertFalse(df.iloc[0]["violates_fd"])

    def test_no_two_pass_below_threshold(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region"],
            suffix="WHERE violates_fd = FALSE",
            sample=0.5,
        )
        self.assertIn("violates_fd", df.columns)

    def test_two_pass_with_high_sample(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region", "product_id"],
            suffix="WHERE violates_fd = FALSE",
            sample=0.9,
        )
        self.assertTrue((df["violates_fd"] == False).all())

    def test_window_formula_zero_offset(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["order_id", "region", "product_id"],
            extra_metrics="COUNT(*) AS n_groups",
            suffix="ORDER BY n_groups ASC LIMIT 2",
        )
        self.assertEqual(len(df), 2)

    def test_empty_remaining_returns_empty_df(self):
        df = self.con.search_attributes(
            "orders", "customer_id",
            cols=["region", "product_id"],
            suffix="WHERE violates_fd = FALSE",
        )
        self.assertEqual(len(df), 0)
        self.assertIn("determinant_cols", df.columns)


# ── 2-pass correctness: compare with/without 2-pass ─────────────────────────

class TestTwoPassCorrectness(unittest.TestCase):

    COLS = ["order_id", "region", "product_id"]

    def setUp(self):
        self.con = make_large_fd_con()

    def tearDown(self):
        self.con.close()

    def _full_scan(self, extra_metrics="", suffix=""):
        return self.con.search_attributes(
            "orders", "customer_id",
            cols=self.COLS,
            extra_metrics=extra_metrics,
            suffix=suffix,
        )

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

    def test_order_limit_top1_equals_python_head(self):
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

    def test_vfd_false_and_order_limit_equals_reference(self):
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

    def test_year_does_not_determine_month_seq(self):
        df = self.con.search_attributes("date_dim", "d_month_seq",
                                        cols=["d_year"], depth=1)
        self.assertTrue(df.iloc[0]["violates_fd"])

    def test_state_does_not_determine_zip(self):
        df = self.con.search_attributes("store", "s_zip",
                                        cols=["s_state"], depth=1)
        self.assertTrue(df.iloc[0]["violates_fd"])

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
        self.assertFalse(by["s_state"])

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

    def test_inner_extra_metrics_tpcds(self):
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

    def test_bin_cols_store_sales(self):
        df = self.con.search_attributes(
            "store_sales", "ss_store_sk",
            cols=["ss_sales_price"],
            bin_cols={"ss_sales_price": 10},
        )
        self.assertEqual(len(df), 1)
        self.assertTrue(df.iloc[0]["violates_fd"])

    def test_cte_source_year_filter(self):
        src = "SELECT * FROM date_dim WHERE d_year = 2000"
        df = self.con.search_attributes(src, "d_month_seq",
                                        cols=["d_moy"], depth=1)
        self.assertEqual(len(df), 1)
        self.assertFalse(df.iloc[0]["violates_fd"])

    def test_cte_source_violation_survives_filter(self):
        src = "SELECT * FROM date_dim WHERE d_year = 2000"
        df = self.con.search_attributes(src, "d_date",
                                        cols=["d_moy"], depth=1)
        self.assertEqual(len(df), 1)
        self.assertTrue(df.iloc[0]["violates_fd"])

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
