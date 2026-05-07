"""Tests for duckloop_fd.

Run with:  pytest test_duckloop_fd.py -v

Two fixture classes:
  * ``mem`` -- in-memory DuckDB with tiny synthetic tables for exact assertions.
  * ``tpcds`` -- read-only connection to the TPC-DS sf1 database for
    integration tests against real data.  Path is hard-coded; adjust if needed.
"""

import re
import sys
import os
import pytest
import pandas as pd

# Allow importing duckloop from the same directory as this test file.
sys.path.insert(0, os.path.dirname(__file__))
import duckloop as dl                # the duckloop_fd module


# ---------------------------------------------------------------------------
# Raw-SQL helpers used by accuracy tests.
# These are written independently of the wrapper and bypass it entirely via
# con._conn.execute().  They serve as the ground-truth oracle.
# ---------------------------------------------------------------------------

_IDENT_RE_RAW = re.compile(r"^[A-Za-z_]\w*(\.[A-Za-z_]\w*)?$")


def _raw_src(source: str):
    """Return (with_prefix, from_alias) for raw SQL helpers.

    Uses alias ``_raw_src`` (distinct from the wrapper's ``_src``) to make
    the independence of the raw SQL explicit.
    """
    s = source.strip().rstrip(";")
    if _IDENT_RE_RAW.match(s):
        return "", s
    return f"WITH _raw_src AS (\n{s}\n)\n", "_raw_src"


def _raw_sda(con, source: str, target: str, cols, filter_pred: str = "TRUE") -> dict:
    """Compute search_determinant_attributes stats via hand-written SQL.

    ``cols`` is either a single column name (str) or a list of column names
    that form a composite determinant set.
    """
    if isinstance(cols, str):
        cols = [cols]
    cols_csv = ", ".join(cols)
    pfx, src = _raw_src(source)
    sql = f"""{pfx}
        SELECT
            SUM(CASE WHEN d > 1 THEN 1 ELSE 0 END)       AS violations,
            SUM(CASE WHEN d <= 1 THEN 1 ELSE 0 END)      AS clean_groups,
            COUNT(*)                                       AS total_groups,
            MAX(d)                                         AS max_d,
            AVG(d)                                         AS avg_d,
            SUM(CASE WHEN d > 1 THEN n_rows ELSE 0 END)  AS n_violation_rows,
            SUM(CASE WHEN d <= 1 THEN n_rows ELSE 0 END) AS n_clean_rows,
            SUM(n_rows)                                    AS total_rows
        FROM (
            SELECT {cols_csv},
                   COUNT(DISTINCT {target}) AS d,
                   COUNT(*)                 AS n_rows
            FROM {src}
            WHERE ({filter_pred})
            GROUP BY {cols_csv}
        ) _grp
    """
    row = con._conn.execute(sql).fetchone()
    v, cg, tg, md, ad, nvr, ncr, tr = row
    return {
        "violations":        int(v),
        "clean_groups":      int(cg),
        "total_groups":      int(tg),
        "max_d":             float(md),
        "avg_d":             float(ad),
        "n_violation_rows":  int(nvr),
        "n_clean_rows":      int(ncr),
        "total_rows":        int(tr),
        "violation_rate":    int(v)   / max(int(tg), 1),
        "row_violation_rate": int(nvr) / max(int(tr), 1),
    }


def _raw_cdv(con, source: str, cols, filter_pred: str = "TRUE") -> dict:
    """Compute count_distinct_values stats via hand-written SQL."""
    if isinstance(cols, str):
        cols = [cols]
    cols_csv = ", ".join(cols)
    pfx, src = _raw_src(source)
    sql = f"""{pfx}
        SELECT COUNT(*) AS n_distinct, MAX(n_total) AS total_rows
        FROM (
            SELECT DISTINCT {cols_csv}, COUNT(*) OVER () AS n_total
            FROM {src}
            WHERE ({filter_pred})
        ) _d
    """
    row = con._conn.execute(sql).fetchone()
    nd, tr = row
    return {
        "n_distinct":       int(nd),
        "total_rows":       int(tr),
        "uniqueness_ratio": int(nd) / max(int(tr), 1),
    }


def _assert_sda_row(wrapper_row, raw: dict, rel: float = 1e-9):
    """Assert that a wrapper DataFrame row matches raw-SQL ground truth."""
    assert int(wrapper_row["violations"])       == raw["violations"],       "violations"
    assert int(wrapper_row["clean_groups"])     == raw["clean_groups"],     "clean_groups"
    assert int(wrapper_row["total_groups"])     == raw["total_groups"],     "total_groups"
    assert int(wrapper_row["n_violation_rows"]) == raw["n_violation_rows"], "n_violation_rows"
    assert int(wrapper_row["n_clean_rows"])     == raw["n_clean_rows"],     "n_clean_rows"
    assert int(wrapper_row["total_rows"])       == raw["total_rows"],       "total_rows"
    assert float(wrapper_row["max_d"]) == pytest.approx(raw["max_d"], rel=rel), "max_d"
    assert float(wrapper_row["avg_d"]) == pytest.approx(raw["avg_d"], rel=rel), "avg_d"
    assert float(wrapper_row["violation_rate"])     == pytest.approx(raw["violation_rate"],     abs=1e-12), "violation_rate"
    assert float(wrapper_row["row_violation_rate"]) == pytest.approx(raw["row_violation_rate"], abs=1e-12), "row_violation_rate"


def _assert_cdv_row(wrapper_row, raw: dict, rel: float = 1e-9):
    """Assert that a wrapper DataFrame row matches raw-SQL ground truth."""
    assert int(wrapper_row["n_distinct"])  == raw["n_distinct"],  "n_distinct"
    assert int(wrapper_row["total_rows"])  == raw["total_rows"],  "total_rows"
    assert float(wrapper_row["uniqueness_ratio"]) == pytest.approx(raw["uniqueness_ratio"], abs=1e-12), "uniqueness_ratio"

TPCDS_DB = os.path.join(
    os.path.dirname(__file__),
    "../../tasks_scripts/tpcds/sf1.0/tpcds_base.duckdb",
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def mem():
    """In-memory connection with small controlled tables."""
    con = dl.connect(":memory:")

    # fd_table: (id, grp, val, target)
    #   grp -> target  holds exactly (each grp has one distinct target)
    #   id  -> target  also holds (each id is unique)
    #   val -> target  does NOT hold (grp 'A' maps to target 1 and 2)
    con._conn.execute("""
        CREATE TABLE fd_table AS
        SELECT * FROM (VALUES
            (1,  'A', 'x', 10),
            (2,  'A', 'y', 10),
            (3,  'B', 'x', 20),
            (4,  'B', 'z', 20),
            (5,  'C', 'w', 30)
        ) t(id, grp, val, target)
    """)

    # null_table: target has NULLs; grp='N' has all-NULL target (d=0 -> clean).
    con._conn.execute("""
        CREATE TABLE null_table AS
        SELECT * FROM (VALUES
            (1, 'A', 10),
            (2, 'A', 10),
            (3, 'B', 20),
            (4, 'N', NULL),
            (5, 'N', NULL)
        ) t(id, grp, target)
    """)

    # unique_table: pk is unique key; cat has 2 distinct values.
    con._conn.execute("""
        CREATE TABLE unique_table AS
        SELECT * FROM (VALUES
            (1, 'X'), (2, 'X'), (3, 'Y'), (4, 'Y'), (5, 'Z')
        ) t(pk, cat)
    """)

    yield con
    con.close()


@pytest.fixture(scope="module")
def tpcds():
    """Read-only connection to the TPC-DS sf1 database."""
    con = dl.connect(TPCDS_DB, read_only=True)
    yield con
    con.close()


# ---------------------------------------------------------------------------
# connect() and LoopConnection
# ---------------------------------------------------------------------------

class TestConnect:
    def test_returns_loop_connection(self):
        con = dl.connect(":memory:")
        assert isinstance(con, dl.LoopConnection)
        con.close()

    def test_memory_limit_pragma(self):
        con = dl.connect(":memory:", memory_limit="256MB")
        # If the PRAGMA was invalid, connect() would have raised.
        con.close()

    def test_threads_pragma(self):
        con = dl.connect(":memory:", threads=2)
        con.close()

    def test_standard_execute_forwarded(self, mem):
        result = mem.execute("SELECT 42").fetchone()
        assert result[0] == 42

    def test_context_manager(self):
        with dl.connect(":memory:") as con:
            assert con.execute("SELECT 1").fetchone()[0] == 1

    def test_repr(self, mem):
        assert "LoopConnection" in repr(mem)


# ---------------------------------------------------------------------------
# loop() and loop_sql()
# ---------------------------------------------------------------------------

class TestLoop:
    def test_single_variable(self, mem):
        df = mem.loop(
            "SELECT '{c}' AS col, COUNT(*) AS n FROM fd_table",
            c=["grp", "val"],
        ).df()
        assert len(df) == 2
        assert set(df["col"]) == {"grp", "val"}

    def test_multi_variable_cartesian(self, mem):
        # No FROM needed -- each part is a constant row; UNION ALL of constants is valid.
        df = mem.loop(
            "SELECT '{a}' AS a, '{b}' AS b",
            a=["grp", "val"], b=["id", "target"],
        ).df()
        # 2 x 2 = 4 combinations, each contributing 1 row
        assert len(df) == 4

    def test_where_filter(self, mem):
        df = mem.loop(
            "SELECT '{a}' AS a, '{b}' AS b",
            a=["grp", "val", "id"], b=["grp", "val", "id"],
            where=lambda a, b: a < b,
        ).df()
        # upper triangle of 3x3: (grp,id), (grp,val), (id,val) -> 3 combos
        assert len(df) == 3

    def test_distinct_deduplication(self, mem):
        df = mem.loop(
            "SELECT '{a}' AS a, '{b}' AS b FROM fd_table LIMIT 1",
            a=["x", "y"], b=["x", "y"],
            where=lambda a, b: a != b,
            distinct=True,
        ).df()
        # (x,y) and (y,x) collapse to one
        assert len(df) == 1

    def test_sql_parameter_forwarded(self, mem):
        df = mem.loop(
            "SELECT '{c}' AS col, COUNT(*) AS n FROM fd_table WHERE id > $lo",
            c=["grp"],
            lo=2,
        ).df()
        assert df.iloc[0]["n"] == 3   # rows with id in {3,4,5}

    def test_prefix_emitted_once(self, mem):
        sql, _ = mem.loop_sql(
            "SELECT '{c}' AS c FROM base",
            prefix="WITH base AS (SELECT * FROM fd_table)\n",
            c=["grp", "val"],
        )
        assert sql.count("WITH base AS") == 1

    def test_loop_sql_returns_params(self, mem):
        sql, params = mem.loop_sql(
            "SELECT '{c}' AS c FROM fd_table WHERE id > $lo",
            c=["grp"], lo=5,
        )
        assert params == {"lo": 5}
        assert "$lo" in sql

    def test_missing_placeholder_raises(self, mem):
        with pytest.raises(ValueError, match="Template uses placeholders"):
            mem.loop("SELECT '{c}' AS c FROM fd_table")  # no c= kwarg

    def test_empty_product_raises(self, mem):
        with pytest.raises(ValueError, match="0 queries"):
            mem.loop(
                "SELECT '{a}' AS a FROM fd_table LIMIT 1",
                a=["x", "y"],
                where=lambda a: False,
            )

    def test_separator_override(self, mem):
        sql, _ = mem.loop_sql(
            "SELECT '{c}' AS c FROM fd_table LIMIT 1",
            c=["grp", "val"],
            separator="\nUNION\n",
        )
        assert "\nUNION\n" in sql
        assert "UNION ALL" not in sql

    def test_no_loop_vars(self, mem):
        # Template with no {placeholders} -- valid, runs once.
        df = mem.loop("SELECT COUNT(*) AS n FROM fd_table").df()
        assert df.iloc[0]["n"] == 5


# ---------------------------------------------------------------------------
# search_determinant_attributes -- output schema
# ---------------------------------------------------------------------------

EXPECTED_SDA_COLS = {
    "lhs", "violations", "clean_groups", "total_groups",
    "max_d", "avg_d", "n_violation_rows", "n_clean_rows",
    "total_rows", "violation_rate", "row_violation_rate",
}

class TestSearchDeterminantAttributesSchema:
    def test_output_columns(self, mem):
        df = mem.search_determinant_attributes("fd_table", "target", ["grp", "val"])
        assert set(df.columns) == EXPECTED_SDA_COLS

    def test_row_count_depth1(self, mem):
        df = mem.search_determinant_attributes("fd_table", "target", ["grp", "val", "id"])
        assert len(df) == 3   # one row per column swept

    def test_row_count_depth2(self, mem):
        df = mem.search_determinant_attributes(
            "fd_table", "target", ["grp", "val", "id"], depth=2
        )
        # upper-triangle pairs of 3 cols: (grp,id),(grp,val),(id,val) -> 3
        assert len(df) == 3

    def test_explicit_mode_row_count(self, mem):
        df = mem.search_determinant_attributes(
            "fd_table", "target",
            [["grp"], ["val"], ["grp", "val"]],
        )
        assert len(df) == 3


# ---------------------------------------------------------------------------
# search_determinant_attributes -- correctness (controlled data)
# ---------------------------------------------------------------------------

class TestSearchDeterminantAttributesCorrectness:
    def test_fd_holds_exact(self, mem):
        # grp -> target: each grp maps to exactly one target value
        df = mem.search_determinant_attributes("fd_table", "target", ["grp"])
        row = df[df["lhs"] == "grp"].iloc[0]
        assert row["violations"] == 0
        assert row["clean_groups"] == 3   # A, B, C
        assert row["total_groups"] == 3
        assert row["n_violation_rows"] == 0
        assert row["total_rows"] == 5
        assert row["violation_rate"] == pytest.approx(0.0)
        assert row["row_violation_rate"] == pytest.approx(0.0)

    def test_fd_violated(self, mem):
        # val -> target: 'x' appears with target 10 (id=1) and 20 (id=3) -> violation
        df = mem.search_determinant_attributes("fd_table", "target", ["val"])
        row = df[df["lhs"] == "val"].iloc[0]
        assert row["violations"] == 1    # group val='x'
        assert row["clean_groups"] == 3  # 'y' -> 10, 'z' -> 20, 'w' -> 30
        # wait: val values are x, y, z, w. x has targets 10 and 20 (2 distinct). violation=1
        # y -> 10 (1 distinct, clean), z -> 20 (1 distinct, clean), w -> 30 (1 distinct, clean)
        assert row["clean_groups"] == 3
        assert row["total_groups"] == 4
        assert row["n_violation_rows"] == 2  # rows id=1 and id=3 have val='x'
        assert row["violation_rate"] == pytest.approx(1 / 4)
        assert row["row_violation_rate"] == pytest.approx(2 / 5)

    def test_group_counts_sum_correctly(self, mem):
        df = mem.search_determinant_attributes("fd_table", "target", ["grp", "val"])
        for _, row in df.iterrows():
            assert row["violations"] + row["clean_groups"] == row["total_groups"]
            assert row["n_violation_rows"] + row["n_clean_rows"] == row["total_rows"]

    def test_violation_rate_formula(self, mem):
        df = mem.search_determinant_attributes("fd_table", "target", ["grp", "val"])
        for _, row in df.iterrows():
            expected_vr = row["violations"] / max(row["total_groups"], 1)
            assert row["violation_rate"] == pytest.approx(expected_vr)

    def test_row_violation_rate_formula(self, mem):
        df = mem.search_determinant_attributes("fd_table", "target", ["grp", "val"])
        for _, row in df.iterrows():
            expected_rvr = row["n_violation_rows"] / max(row["total_rows"], 1)
            assert row["row_violation_rate"] == pytest.approx(expected_rvr)

    def test_sorted_violations_ascending(self, mem):
        df = mem.search_determinant_attributes("fd_table", "target", ["grp", "val"])
        assert list(df["violations"]) == sorted(df["violations"])

    def test_max_d_at_least_one_for_violations(self, mem):
        df = mem.search_determinant_attributes("fd_table", "target", ["val"])
        row = df[df["lhs"] == "val"].iloc[0]
        assert row["max_d"] >= 2   # group 'x' has 2 distinct targets

    def test_null_groups_counted_as_clean(self, mem):
        # grp='N' has all-NULL target -> COUNT(DISTINCT target)=0 -> d=0 -> clean
        df = mem.search_determinant_attributes("null_table", "target", ["grp"])
        row = df[df["lhs"] == "grp"].iloc[0]
        assert row["violations"] == 0
        assert row["clean_groups"] == 3   # A, B, N

    def test_explicit_mode_matches_auto(self, mem):
        auto = mem.search_determinant_attributes("fd_table", "target", ["grp"])
        explicit = mem.search_determinant_attributes(
            "fd_table", "target", [["grp"]]
        )
        for col in ["violations", "clean_groups", "total_groups", "n_violation_rows"]:
            assert auto.iloc[0][col] == explicit.iloc[0][col]

    def test_depth2_pair_label_format(self, mem):
        df = mem.search_determinant_attributes(
            "fd_table", "target", ["grp", "val"], depth=2
        )
        assert df.iloc[0]["lhs"] == "grp, val"

    def test_filter_predicate_restricts_rows(self, mem):
        # Only rows with id <= 2 (grp='A') -- within that, grp -> target holds
        full = mem.search_determinant_attributes("fd_table", "target", ["grp"])
        filt = mem.search_determinant_attributes(
            "fd_table", "target", ["grp"],
            filter_predicate="id <= 2",
        )
        row = filt[filt["lhs"] == "grp"].iloc[0]
        assert row["total_rows"] == 2   # only 2 rows pass the filter

    def test_inline_select_source(self, mem):
        # Source as SELECT -- should be CTE-wrapped automatically.
        df = mem.search_determinant_attributes(
            "SELECT * FROM fd_table WHERE id > 2",
            "target",
            ["grp"],
        )
        assert df.iloc[0]["total_rows"] == 3   # rows id=3,4,5

    def test_explicit_mode_multi_column_set(self, mem):
        # (grp, val) together -- each (grp,val) pair is unique -> 0 violations
        df = mem.search_determinant_attributes(
            "fd_table", "target", [["grp", "val"]]
        )
        assert df.iloc[0]["violations"] == 0

    def test_invalid_depth_raises(self, mem):
        with pytest.raises(ValueError, match="depth must be 1 or 2"):
            mem.search_determinant_attributes("fd_table", "target", ["grp"], depth=3)

    def test_empty_explicit_cols_raises(self, mem):
        with pytest.raises((ValueError, Exception)):
            mem.search_determinant_attributes("fd_table", "target", [])

    def test_pair_filter_custom(self, mem):
        # Custom pair_filter: only (val, grp) -- reversed order from default a<b
        df = mem.search_determinant_attributes(
            "fd_table", "target", ["grp", "val"], depth=2,
            pair_filter=lambda a, b: a == "val" and b == "grp",
        )
        assert len(df) == 1
        assert df.iloc[0]["lhs"] == "val, grp"


# ---------------------------------------------------------------------------
# count_distinct_values -- output schema
# ---------------------------------------------------------------------------

EXPECTED_CDV_COLS = {"attr_set", "n_distinct", "total_rows", "uniqueness_ratio"}

class TestCountDistinctValuesSchema:
    def test_output_columns(self, mem):
        df = mem.count_distinct_values("fd_table", ["grp", "val"])
        assert set(df.columns) == EXPECTED_CDV_COLS

    def test_row_count_depth1(self, mem):
        df = mem.count_distinct_values("fd_table", ["grp", "val", "id"])
        assert len(df) == 3

    def test_row_count_depth2(self, mem):
        df = mem.count_distinct_values("fd_table", ["grp", "val", "id"], depth=2)
        assert len(df) == 3   # upper-triangular pairs

    def test_explicit_mode_row_count(self, mem):
        df = mem.count_distinct_values(
            "fd_table",
            [["grp"], ["val"], ["grp", "val"]],
        )
        assert len(df) == 3


# ---------------------------------------------------------------------------
# count_distinct_values -- correctness (controlled data)
# ---------------------------------------------------------------------------

class TestCountDistinctValuesCorrectness:
    def test_unique_pk(self, mem):
        # id is unique -> n_distinct == total_rows -> uniqueness_ratio == 1.0
        df = mem.count_distinct_values("unique_table", ["pk"])
        row = df[df["attr_set"] == "pk"].iloc[0]
        assert row["n_distinct"] == row["total_rows"]
        assert row["uniqueness_ratio"] == pytest.approx(1.0)

    def test_low_cardinality_column(self, mem):
        # cat has 3 distinct values, 5 rows
        df = mem.count_distinct_values("unique_table", ["cat"])
        row = df[df["attr_set"] == "cat"].iloc[0]
        assert row["n_distinct"] == 3
        assert row["total_rows"] == 5
        assert row["uniqueness_ratio"] == pytest.approx(3 / 5)

    def test_uniqueness_ratio_formula(self, mem):
        df = mem.count_distinct_values("fd_table", ["grp", "val", "id"])
        for _, row in df.iterrows():
            expected = row["n_distinct"] / max(row["total_rows"], 1)
            assert row["uniqueness_ratio"] == pytest.approx(expected)

    def test_sorted_n_distinct_descending(self, mem):
        df = mem.count_distinct_values("fd_table", ["id", "grp", "val"])
        vals = list(df["n_distinct"])
        assert vals == sorted(vals, reverse=True)

    def test_total_rows_consistent_across_cols(self, mem):
        # All attr_sets should see the same total_rows for the same source
        df = mem.count_distinct_values("fd_table", ["grp", "val", "id"])
        assert df["total_rows"].nunique() == 1
        assert df["total_rows"].iloc[0] == 5

    def test_multi_column_pair(self, mem):
        # (grp, val) -- every (grp,val) pair is distinct in fd_table -> 5 distinct
        df = mem.count_distinct_values("fd_table", [["grp", "val"]])
        assert df.iloc[0]["n_distinct"] == 5
        assert df.iloc[0]["uniqueness_ratio"] == pytest.approx(1.0)

    def test_filter_predicate_restricts_rows(self, mem):
        df = mem.count_distinct_values(
            "fd_table", ["grp"], filter_predicate="id <= 2"
        )
        row = df.iloc[0]
        assert row["total_rows"] == 2
        assert row["n_distinct"] == 1   # only grp='A' in those 2 rows

    def test_inline_select_source(self, mem):
        df = mem.count_distinct_values(
            "SELECT * FROM fd_table WHERE id > 2",
            ["grp"],
        )
        assert df.iloc[0]["total_rows"] == 3

    def test_depth2_label_format(self, mem):
        df = mem.count_distinct_values("fd_table", ["grp", "val"], depth=2)
        assert df.iloc[0]["attr_set"] == "grp, val"

    def test_invalid_depth_raises(self, mem):
        with pytest.raises(ValueError, match="depth must be 1 or 2"):
            mem.count_distinct_values("fd_table", ["grp"], depth=3)

    def test_explicit_mode_matches_auto(self, mem):
        auto = mem.count_distinct_values("fd_table", ["grp"])
        explicit = mem.count_distinct_values("fd_table", [["grp"]])
        assert auto.iloc[0]["n_distinct"] == explicit.iloc[0]["n_distinct"]
        assert auto.iloc[0]["total_rows"] == explicit.iloc[0]["total_rows"]


# ---------------------------------------------------------------------------
# Integration tests against TPC-DS sf1
# ---------------------------------------------------------------------------

class TestTpcdsIntegration:
    # --- search_determinant_attributes ---

    def test_sda_ticket_number_determines_store(self, tpcds):
        # ss_ticket_number -> ss_store_sk: known exact FD in TPC-DS
        df = tpcds.search_determinant_attributes(
            "store_sales", "ss_store_sk", ["ss_ticket_number"]
        )
        row = df[df["lhs"] == "ss_ticket_number"].iloc[0]
        assert row["violations"] == 0
        assert row["violation_rate"] == pytest.approx(0.0)

    def test_sda_ticket_number_determines_date(self, tpcds):
        df = tpcds.search_determinant_attributes(
            "store_sales", "ss_sold_date_sk", ["ss_ticket_number"]
        )
        row = df[df["lhs"] == "ss_ticket_number"].iloc[0]
        assert row["violations"] == 0

    def test_sda_item_does_not_determine_wholesale_cost(self, tpcds):
        # ss_item_sk -> ss_wholesale_cost: known non-FD (same item sold at
        # different costs across transactions)
        df = tpcds.search_determinant_attributes(
            "store_sales", "ss_wholesale_cost", ["ss_item_sk"]
        )
        row = df[df["lhs"] == "ss_item_sk"].iloc[0]
        assert row["violations"] > 0

    def test_sda_ticket_item_pair_determines_net_profit(self, tpcds):
        # (ss_ticket_number, ss_item_sk) is the composite PK of store_sales
        df = tpcds.search_determinant_attributes(
            "store_sales", "ss_net_profit",
            [["ss_ticket_number", "ss_item_sk"]],
        )
        assert df.iloc[0]["violations"] == 0

    def test_sda_depth2_includes_pair(self, tpcds):
        df = tpcds.search_determinant_attributes(
            "store_sales", "ss_net_profit",
            ["ss_ticket_number", "ss_item_sk"],
            depth=2,
        )
        # upper-triangle of 2 cols: one pair
        assert len(df) == 1
        assert df.iloc[0]["violations"] == 0

    def test_sda_inline_select_source(self, tpcds):
        # Restrict to one store before sweeping
        df = tpcds.search_determinant_attributes(
            source="SELECT * FROM store_sales WHERE ss_store_sk = 1",
            target="ss_sold_date_sk",
            cols=["ss_ticket_number"],
        )
        assert df.iloc[0]["violations"] == 0

    def test_sda_filter_predicate(self, tpcds):
        df = tpcds.search_determinant_attributes(
            "store_sales", "ss_store_sk",
            ["ss_ticket_number"],
            filter_predicate="ss_quantity > 0",
        )
        row = df[df["lhs"] == "ss_ticket_number"].iloc[0]
        assert row["violations"] == 0
        # Filtered rows should be fewer than total
        assert row["total_rows"] < 2_880_404

    def test_sda_output_row_per_candidate(self, tpcds):
        cols = ["ss_store_sk", "ss_item_sk", "ss_promo_sk"]
        df = tpcds.search_determinant_attributes("store_sales", "ss_net_profit", cols)
        assert len(df) == 3

    def test_sda_group_counts_sum(self, tpcds):
        df = tpcds.search_determinant_attributes(
            "store_sales", "ss_net_profit",
            ["ss_ticket_number", "ss_item_sk"],
        )
        for _, row in df.iterrows():
            assert row["violations"] + row["clean_groups"] == row["total_groups"]
            assert row["n_violation_rows"] + row["n_clean_rows"] == row["total_rows"]

    def test_sda_cross_table_join_source(self, tpcds):
        # Attribute from joined table: does (ss_ticket_number, d_year) determine ss_store_sk?
        df = tpcds.search_determinant_attributes(
            source="""
                SELECT ss.*, d.d_year
                FROM store_sales ss
                JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
            """,
            target="ss_store_sk",
            cols=[["ss_ticket_number", "d_year"]],
        )
        assert df.iloc[0]["violations"] == 0

    def test_sda_item_sk_is_pk_of_item(self, tpcds):
        # i_item_sk -> i_item_id: primary key relationship
        df = tpcds.search_determinant_attributes(
            "item", "i_item_id", ["i_item_sk"]
        )
        assert df.iloc[0]["violations"] == 0

    def test_sda_brand_does_not_determine_item_sk(self, tpcds):
        df = tpcds.search_determinant_attributes(
            "item", "i_item_sk", ["i_brand"]
        )
        assert df.iloc[0]["violations"] > 0

    # --- count_distinct_values ---

    def test_cdv_composite_pk_ratio_one(self, tpcds):
        # (ss_ticket_number, ss_item_sk) is the PK -> uniqueness_ratio = 1.0
        df = tpcds.count_distinct_values(
            "store_sales",
            [["ss_ticket_number", "ss_item_sk"]],
        )
        assert df.iloc[0]["uniqueness_ratio"] == pytest.approx(1.0, abs=1e-6)

    def test_cdv_date_dim_pk_unique(self, tpcds):
        df = tpcds.count_distinct_values("date_dim", ["d_date_sk"])
        row = df[df["attr_set"] == "d_date_sk"].iloc[0]
        assert row["n_distinct"] == row["total_rows"]
        assert row["uniqueness_ratio"] == pytest.approx(1.0)

    def test_cdv_store_sk_low_cardinality(self, tpcds):
        # store_sales has far fewer distinct store_sk values than total rows
        df = tpcds.count_distinct_values("store_sales", ["ss_store_sk"])
        row = df[df["attr_set"] == "ss_store_sk"].iloc[0]
        assert row["n_distinct"] < 100          # store_sk is low-cardinality
        assert row["total_rows"] == 2_880_404
        assert row["uniqueness_ratio"] < 0.001  # very far from a unique key

    def test_cdv_total_rows_consistent(self, tpcds):
        df = tpcds.count_distinct_values(
            "store_sales",
            ["ss_store_sk", "ss_item_sk", "ss_ticket_number"],
        )
        assert df["total_rows"].nunique() == 1

    def test_cdv_sorted_descending(self, tpcds):
        df = tpcds.count_distinct_values(
            "store_sales",
            ["ss_store_sk", "ss_item_sk", "ss_ticket_number"],
        )
        vals = list(df["n_distinct"])
        assert vals == sorted(vals, reverse=True)

    def test_cdv_adding_column_increases_n_distinct(self, tpcds):
        # (ticket, item) should be >= ticket alone
        df_single = tpcds.count_distinct_values("store_sales", ["ss_ticket_number"])
        df_pair = tpcds.count_distinct_values(
            "store_sales", [["ss_ticket_number", "ss_item_sk"]]
        )
        n_single = df_single.iloc[0]["n_distinct"]
        n_pair = df_pair.iloc[0]["n_distinct"]
        assert n_pair >= n_single

    def test_cdv_filter_reduces_rows(self, tpcds):
        full = tpcds.count_distinct_values("store_sales", ["ss_store_sk"])
        filt = tpcds.count_distinct_values(
            "store_sales", ["ss_store_sk"],
            filter_predicate="ss_store_sk = 1",
        )
        assert filt.iloc[0]["total_rows"] < full.iloc[0]["total_rows"]
        assert filt.iloc[0]["n_distinct"] == 1

    def test_cdv_uniqueness_ratio_formula(self, tpcds):
        df = tpcds.count_distinct_values(
            "store_sales", ["ss_ticket_number", "ss_item_sk"]
        )
        for _, row in df.iterrows():
            expected = row["n_distinct"] / max(row["total_rows"], 1)
            assert row["uniqueness_ratio"] == pytest.approx(expected, rel=1e-6)

    def test_cdv_depth2_upper_triangle(self, tpcds):
        cols = ["ss_store_sk", "ss_item_sk", "ss_promo_sk"]
        df = tpcds.count_distinct_values("store_sales", cols, depth=2)
        # 3 cols -> 3 upper-triangular pairs
        assert len(df) == 3

    def test_cdv_inline_select_source(self, tpcds):
        df = tpcds.count_distinct_values(
            source="SELECT * FROM store_sales WHERE ss_store_sk = 1",
            cols=["ss_ticket_number"],
        )
        assert df.iloc[0]["uniqueness_ratio"] <= 1.0
        assert df.iloc[0]["total_rows"] > 0


# ---------------------------------------------------------------------------
# Accuracy tests: wrapper output == hand-written SQL ground truth
# ---------------------------------------------------------------------------

class TestAccuracySDA:
    """Each test runs an independent raw SQL query and asserts the wrapper
    returns byte-for-byte identical numbers.  This catches bugs in SQL
    generation, CTE assembly, post-processing, and column naming."""

    # --- depth=1, in-memory controlled tables ---

    def test_depth1_fd_holds(self, mem):
        # grp -> target: zero-violation case
        raw = _raw_sda(mem, "fd_table", "target", "grp")
        df  = mem.search_determinant_attributes("fd_table", "target", ["grp"])
        _assert_sda_row(df[df["lhs"] == "grp"].iloc[0], raw)

    def test_depth1_fd_violated(self, mem):
        # val -> target: one violating group
        raw = _raw_sda(mem, "fd_table", "target", "val")
        df  = mem.search_determinant_attributes("fd_table", "target", ["val"])
        _assert_sda_row(df[df["lhs"] == "val"].iloc[0], raw)

    def test_depth1_id_is_pk(self, mem):
        # id -> target: every group has exactly one row -> d=1 always
        raw = _raw_sda(mem, "fd_table", "target", "id")
        df  = mem.search_determinant_attributes("fd_table", "target", ["id"])
        _assert_sda_row(df[df["lhs"] == "id"].iloc[0], raw)

    def test_depth1_multiple_cols_all_match(self, mem):
        # Compare every row when sweeping grp, val, id together
        cols = ["grp", "val", "id"]
        df = mem.search_determinant_attributes("fd_table", "target", cols, depth=1)
        for col in cols:
            raw = _raw_sda(mem, "fd_table", "target", col)
            _assert_sda_row(df[df["lhs"] == col].iloc[0], raw)

    def test_depth1_null_table(self, mem):
        # grp -> target on null_table: grp='N' has all-NULL target (d=0, clean)
        raw = _raw_sda(mem, "null_table", "target", "grp")
        df  = mem.search_determinant_attributes("null_table", "target", ["grp"])
        _assert_sda_row(df[df["lhs"] == "grp"].iloc[0], raw)

    # --- depth=2, in-memory ---

    def test_depth2_pair(self, mem):
        # (grp, val) -> target: each (grp,val) pair maps to exactly one target
        raw = _raw_sda(mem, "fd_table", "target", ["grp", "val"])
        df  = mem.search_determinant_attributes("fd_table", "target", ["grp", "val"], depth=2)
        _assert_sda_row(df[df["lhs"] == "grp, val"].iloc[0], raw)

    def test_depth2_all_pairs(self, mem):
        # Sweep three cols at depth=2 and verify every pair
        cols = ["grp", "val", "id"]
        df   = mem.search_determinant_attributes("fd_table", "target", cols, depth=2)
        for col_a, col_b in [("grp", "id"), ("grp", "val"), ("id", "val")]:
            raw  = _raw_sda(mem, "fd_table", "target", [col_a, col_b])
            label = f"{col_a}, {col_b}"
            _assert_sda_row(df[df["lhs"] == label].iloc[0], raw)

    # --- explicit mode, in-memory ---

    def test_explicit_single_col(self, mem):
        raw = _raw_sda(mem, "fd_table", "target", ["grp"])
        df  = mem.search_determinant_attributes("fd_table", "target", [["grp"]])
        _assert_sda_row(df.iloc[0], raw)

    def test_explicit_multi_col_set(self, mem):
        raw = _raw_sda(mem, "fd_table", "target", ["grp", "val"])
        df  = mem.search_determinant_attributes("fd_table", "target", [["grp", "val"]])
        _assert_sda_row(df.iloc[0], raw)

    def test_explicit_multiple_sets(self, mem):
        sets = [["grp"], ["val"], ["grp", "val"]]
        df   = mem.search_determinant_attributes("fd_table", "target", sets)
        for s in sets:
            label = ", ".join(s)
            raw   = _raw_sda(mem, "fd_table", "target", s)
            _assert_sda_row(df[df["lhs"] == label].iloc[0], raw)

    # --- filter_predicate ---

    def test_filter_predicate(self, mem):
        filt = "id > 2"
        raw  = _raw_sda(mem, "fd_table", "target", "grp", filter_pred=filt)
        df   = mem.search_determinant_attributes("fd_table", "target", ["grp"],
                                                  filter_predicate=filt)
        _assert_sda_row(df[df["lhs"] == "grp"].iloc[0], raw)

    def test_filter_predicate_depth2(self, mem):
        filt = "id <= 4"
        raw  = _raw_sda(mem, "fd_table", "target", ["grp", "val"], filter_pred=filt)
        df   = mem.search_determinant_attributes("fd_table", "target", ["grp", "val"],
                                                  depth=2, filter_predicate=filt)
        _assert_sda_row(df[df["lhs"] == "grp, val"].iloc[0], raw)

    # --- inline SELECT source ---

    def test_inline_select_source_depth1(self, mem):
        src = "SELECT * FROM fd_table WHERE id > 2"
        raw = _raw_sda(mem, src, "target", "grp")
        df  = mem.search_determinant_attributes(src, "target", ["grp"])
        _assert_sda_row(df[df["lhs"] == "grp"].iloc[0], raw)

    def test_inline_select_source_explicit(self, mem):
        src = "SELECT * FROM fd_table WHERE id != 3"
        raw = _raw_sda(mem, src, "target", ["grp", "val"])
        df  = mem.search_determinant_attributes(src, "target", [["grp", "val"]])
        _assert_sda_row(df.iloc[0], raw)

    # --- TPC-DS integration accuracy ---

    def test_tpcds_ticket_determines_store(self, tpcds):
        raw = _raw_sda(tpcds, "store_sales", "ss_store_sk", "ss_ticket_number")
        df  = tpcds.search_determinant_attributes(
            "store_sales", "ss_store_sk", ["ss_ticket_number"]
        )
        _assert_sda_row(df[df["lhs"] == "ss_ticket_number"].iloc[0], raw)

    def test_tpcds_item_vs_cost_violation(self, tpcds):
        raw = _raw_sda(tpcds, "store_sales", "ss_wholesale_cost", "ss_item_sk")
        df  = tpcds.search_determinant_attributes(
            "store_sales", "ss_wholesale_cost", ["ss_item_sk"]
        )
        _assert_sda_row(df[df["lhs"] == "ss_item_sk"].iloc[0], raw)

    def test_tpcds_depth2_pair(self, tpcds):
        # default pair_filter is a < b; "ss_item_sk" < "ss_ticket_number" (i < t),
        # so the generated label is "ss_item_sk, ss_ticket_number".
        raw = _raw_sda(tpcds, "store_sales", "ss_net_profit",
                       ["ss_item_sk", "ss_ticket_number"])
        df  = tpcds.search_determinant_attributes(
            "store_sales", "ss_net_profit",
            ["ss_ticket_number", "ss_item_sk"], depth=2,
        )
        _assert_sda_row(df[df["lhs"] == "ss_item_sk, ss_ticket_number"].iloc[0], raw)

    def test_tpcds_explicit_set(self, tpcds):
        raw = _raw_sda(tpcds, "store_sales", "ss_sold_date_sk",
                       ["ss_ticket_number", "ss_item_sk"])
        df  = tpcds.search_determinant_attributes(
            "store_sales", "ss_sold_date_sk",
            [["ss_ticket_number", "ss_item_sk"]],
        )
        _assert_sda_row(df.iloc[0], raw)

    def test_tpcds_with_filter(self, tpcds):
        filt = "ss_store_sk = 4"
        raw  = _raw_sda(tpcds, "store_sales", "ss_sold_date_sk",
                        "ss_ticket_number", filter_pred=filt)
        df   = tpcds.search_determinant_attributes(
            "store_sales", "ss_sold_date_sk", ["ss_ticket_number"],
            filter_predicate=filt,
        )
        _assert_sda_row(df[df["lhs"] == "ss_ticket_number"].iloc[0], raw)

    def test_tpcds_inline_select(self, tpcds):
        src = "SELECT * FROM store_sales WHERE ss_store_sk = 2"
        raw = _raw_sda(tpcds, src, "ss_sold_date_sk", "ss_ticket_number")
        df  = tpcds.search_determinant_attributes(src, "ss_sold_date_sk",
                                                   ["ss_ticket_number"])
        _assert_sda_row(df[df["lhs"] == "ss_ticket_number"].iloc[0], raw)

    def test_tpcds_cross_table_join(self, tpcds):
        src = """
            SELECT ss.*, d.d_year
            FROM store_sales ss
            JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
        """
        raw = _raw_sda(tpcds, src, "ss_store_sk", ["ss_ticket_number", "d_year"])
        df  = tpcds.search_determinant_attributes(
            src, "ss_store_sk", [["ss_ticket_number", "d_year"]]
        )
        _assert_sda_row(df.iloc[0], raw)


class TestAccuracyCDV:
    """Same oracle approach for count_distinct_values."""

    # --- depth=1, in-memory ---

    def test_depth1_low_cardinality(self, mem):
        raw = _raw_cdv(mem, "unique_table", "cat")
        df  = mem.count_distinct_values("unique_table", ["cat"])
        _assert_cdv_row(df[df["attr_set"] == "cat"].iloc[0], raw)

    def test_depth1_unique_pk(self, mem):
        raw = _raw_cdv(mem, "unique_table", "pk")
        df  = mem.count_distinct_values("unique_table", ["pk"])
        _assert_cdv_row(df[df["attr_set"] == "pk"].iloc[0], raw)

    def test_depth1_multiple_cols(self, mem):
        cols = ["grp", "val", "id"]
        df   = mem.count_distinct_values("fd_table", cols, depth=1)
        for col in cols:
            raw = _raw_cdv(mem, "fd_table", col)
            _assert_cdv_row(df[df["attr_set"] == col].iloc[0], raw)

    # --- depth=2, in-memory ---

    def test_depth2_pair(self, mem):
        raw = _raw_cdv(mem, "fd_table", ["grp", "val"])
        df  = mem.count_distinct_values("fd_table", ["grp", "val"], depth=2)
        _assert_cdv_row(df[df["attr_set"] == "grp, val"].iloc[0], raw)

    def test_depth2_all_pairs(self, mem):
        cols = ["grp", "val", "id"]
        df   = mem.count_distinct_values("fd_table", cols, depth=2)
        for col_a, col_b in [("grp", "id"), ("grp", "val"), ("id", "val")]:
            raw   = _raw_cdv(mem, "fd_table", [col_a, col_b])
            label = f"{col_a}, {col_b}"
            _assert_cdv_row(df[df["attr_set"] == label].iloc[0], raw)

    # --- explicit mode, in-memory ---

    def test_explicit_single_col(self, mem):
        raw = _raw_cdv(mem, "fd_table", ["grp"])
        df  = mem.count_distinct_values("fd_table", [["grp"]])
        _assert_cdv_row(df.iloc[0], raw)

    def test_explicit_multi_col_set(self, mem):
        raw = _raw_cdv(mem, "fd_table", ["grp", "val"])
        df  = mem.count_distinct_values("fd_table", [["grp", "val"]])
        _assert_cdv_row(df.iloc[0], raw)

    def test_explicit_multiple_sets(self, mem):
        sets = [["grp"], ["val"], ["grp", "val"]]
        df   = mem.count_distinct_values("fd_table", sets)
        for s in sets:
            label = ", ".join(s)
            raw   = _raw_cdv(mem, "fd_table", s)
            _assert_cdv_row(df[df["attr_set"] == label].iloc[0], raw)

    # --- filter_predicate ---

    def test_filter_predicate(self, mem):
        filt = "id > 2"
        raw  = _raw_cdv(mem, "fd_table", "grp", filter_pred=filt)
        df   = mem.count_distinct_values("fd_table", ["grp"], filter_predicate=filt)
        _assert_cdv_row(df[df["attr_set"] == "grp"].iloc[0], raw)

    def test_filter_predicate_depth2(self, mem):
        filt = "id != 1"
        raw  = _raw_cdv(mem, "fd_table", ["grp", "val"], filter_pred=filt)
        df   = mem.count_distinct_values("fd_table", ["grp", "val"],
                                          depth=2, filter_predicate=filt)
        _assert_cdv_row(df[df["attr_set"] == "grp, val"].iloc[0], raw)

    # --- inline SELECT source ---

    def test_inline_select_source_depth1(self, mem):
        src = "SELECT * FROM fd_table WHERE grp != 'C'"
        raw = _raw_cdv(mem, src, "grp")
        df  = mem.count_distinct_values(src, ["grp"])
        _assert_cdv_row(df[df["attr_set"] == "grp"].iloc[0], raw)

    def test_inline_select_source_explicit(self, mem):
        src = "SELECT * FROM fd_table WHERE id <= 4"
        raw = _raw_cdv(mem, src, ["grp", "val"])
        df  = mem.count_distinct_values(src, [["grp", "val"]])
        _assert_cdv_row(df.iloc[0], raw)

    # --- TPC-DS integration accuracy ---

    def test_tpcds_ticket_number(self, tpcds):
        raw = _raw_cdv(tpcds, "store_sales", "ss_ticket_number")
        df  = tpcds.count_distinct_values("store_sales", ["ss_ticket_number"])
        _assert_cdv_row(df[df["attr_set"] == "ss_ticket_number"].iloc[0], raw)

    def test_tpcds_store_sk(self, tpcds):
        raw = _raw_cdv(tpcds, "store_sales", "ss_store_sk")
        df  = tpcds.count_distinct_values("store_sales", ["ss_store_sk"])
        _assert_cdv_row(df[df["attr_set"] == "ss_store_sk"].iloc[0], raw)

    def test_tpcds_composite_pk(self, tpcds):
        raw = _raw_cdv(tpcds, "store_sales", ["ss_ticket_number", "ss_item_sk"])
        df  = tpcds.count_distinct_values(
            "store_sales", [["ss_ticket_number", "ss_item_sk"]]
        )
        _assert_cdv_row(df.iloc[0], raw)

    def test_tpcds_depth2_pairs(self, tpcds):
        # default pair_filter is a < b; alphabetical order:
        # ss_item_sk < ss_promo_sk < ss_store_sk (i < p < s)
        cols = ["ss_store_sk", "ss_item_sk", "ss_promo_sk"]
        df   = tpcds.count_distinct_values("store_sales", cols, depth=2)
        for col_a, col_b in [("ss_item_sk",  "ss_promo_sk"),
                              ("ss_item_sk",  "ss_store_sk"),
                              ("ss_promo_sk", "ss_store_sk")]:
            raw   = _raw_cdv(tpcds, "store_sales", [col_a, col_b])
            label = f"{col_a}, {col_b}"
            _assert_cdv_row(df[df["attr_set"] == label].iloc[0], raw)

    def test_tpcds_with_filter(self, tpcds):
        filt = "ss_store_sk = 4"   # store_sk values in sf1: 1,2,4,7,8,10
        raw  = _raw_cdv(tpcds, "store_sales", "ss_ticket_number", filter_pred=filt)
        df   = tpcds.count_distinct_values("store_sales", ["ss_ticket_number"],
                                            filter_predicate=filt)
        _assert_cdv_row(df[df["attr_set"] == "ss_ticket_number"].iloc[0], raw)

    def test_tpcds_inline_select(self, tpcds):
        src = "SELECT * FROM store_sales WHERE ss_store_sk IN (1, 2)"
        raw = _raw_cdv(tpcds, src, "ss_ticket_number")
        df  = tpcds.count_distinct_values(src, ["ss_ticket_number"])
        _assert_cdv_row(df[df["attr_set"] == "ss_ticket_number"].iloc[0], raw)

    def test_tpcds_date_dim_pk(self, tpcds):
        raw = _raw_cdv(tpcds, "date_dim", "d_date_sk")
        df  = tpcds.count_distinct_values("date_dim", ["d_date_sk"])
        _assert_cdv_row(df[df["attr_set"] == "d_date_sk"].iloc[0], raw)
