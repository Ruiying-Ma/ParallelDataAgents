"""Tests for the temp_table materialization variant.

Verifies that overlaying ``temp_table/_materialize.py`` on top of the
dumb default:
  * still produces correct query results
  * actually creates a TEMP TABLE that the per-batch SELECTs reference
  * keeps the temp table alive for the connection (NOT dropped per loop)
  * for ``ratio < 1.0``, builds a separately-named sample table
    (base name + ratio suffix) by sampling the full table
"""
from __future__ import annotations

import os
import sys
import unittest
from pathlib import Path

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
sys.path.insert(0, _REPO_ROOT)

import duckloop as dl
from duckloop_variants._overlay import apply_variant


HERE = Path(__file__).resolve().parent
VARIANT_FILE = HERE / "_materialize.py"

PREFIX = "WITH src AS (\n    SELECT unnest([10, 20, 30, 40, 50]) AS val\n)"


def _apply():
    return apply_variant(
        variant_file=VARIANT_FILE,
        target_module="duckloop._materialize",
        attrs=["materialize_prefix"],
    )


class TestTempTableVariant(unittest.TestCase):

    def setUp(self):
        self.con = dl.connect()

    def tearDown(self):
        self.con.close()

    def test_result_matches_dumb(self):
        # First with dumb default
        df_dumb = self.con.loop(
            "SELECT {t} AS t, COUNT(*) AS c FROM src WHERE val > {t}",
            prefix=PREFIX, t=[10, 20, 30],
        ).sort_values("t").reset_index(drop=True)

        # Now with the temp_table variant
        with _apply():
            df_var = self.con.loop(
                "SELECT {t} AS t, COUNT(*) AS c FROM src WHERE val > {t}",
                prefix=PREFIX, t=[10, 20, 30],
            ).sort_values("t").reset_index(drop=True)

        self.assertTrue(df_dumb.equals(df_var))

    def test_temp_table_persists_after_loop(self):
        with _apply():
            self.con.loop(
                "SELECT COUNT(*) FROM src WHERE val > {t}",
                prefix=PREFIX, t=[10],
            )
        # After the loop, ``src`` must still exist as a TEMP table — temp
        # materialization persists for the lifetime of the connection.
        row = self.con.execute(
            "SELECT COUNT(*) FROM duckdb_tables() "
            "WHERE table_name = 'src' AND temporary"
        ).fetchone()
        self.assertEqual(row[0], 1, "src must persist as a TEMP table after loop")
        n = self.con.execute("SELECT COUNT(*) FROM src").fetchone()[0]
        self.assertEqual(n, 5)

    def test_temp_table_created_during_loop(self):
        # Use a UDF-style trick: in the middle of the loop, check that
        # the temp table exists. We accomplish this by inspecting
        # duckdb_tables() *inside* the loop's query.
        with _apply():
            df = self.con.loop(
                "SELECT {t} AS t, (SELECT COUNT(*) FROM duckdb_tables() "
                "WHERE table_name = 'src' AND temporary) AS src_is_temp "
                "FROM src WHERE val > {t}",
                prefix=PREFIX, t=[10, 20, 30],
            )
        # Every row must report that ``src`` exists as a TEMP table.
        self.assertTrue(
            (df["src_is_temp"] == 1).all(),
            f"src should be a TEMP TABLE during the loop, got: {df['src_is_temp'].tolist()}"
        )

    def test_ratio_builds_separate_sample_table(self):
        # Build a larger source, then materialize via the variant with
        # ratio=0.5. The full table ``src`` must hold all rows and a
        # separate ``src_0_5`` must hold the ~50% Bernoulli sample. The
        # effective prefix aliases ``src`` to the sample table.
        big_prefix = "WITH src AS (SELECT i AS val FROM range(1, 10001) t(i))"

        from duckloop import _materialize  # the overlaid module
        with _apply():
            with _materialize.materialize_prefix(self.con._conn, big_prefix, ratio=0.5) as eff:
                self.assertEqual(eff, "WITH src AS (SELECT * FROM src_0_5)")
                n_full = self.con._conn.execute("SELECT COUNT(*) FROM src").fetchone()[0]
                n_sample = self.con._conn.execute("SELECT COUNT(*) FROM src_0_5").fetchone()[0]

        # Full table holds everything; sample is a strict ~50% subset.
        self.assertEqual(n_full, 10000)
        self.assertGreater(n_sample, 4000, f"sampled count too low: {n_sample}")
        self.assertLess(n_sample, 6000, f"sampled count too high: {n_sample}")

    def test_non_cte_prefix_passthrough(self):
        # If prefix isn't a single WITH-CTE, the variant should pass it
        # through unchanged (same as the dumb default).
        with _apply():
            df = self.con.loop(
                "SELECT {n} AS n",
                prefix="-- just a comment\n",
                n=[1, 2, 3],
            )
        self.assertEqual(sorted(df["n"]), [1, 2, 3])

    def test_table_name_prefix_samples_in_place(self):
        # A bare table name as prefix samples that existing table into a
        # separate table; the base table is never modified.
        self.con.execute("CREATE TABLE base AS SELECT i AS val FROM range(1, 10001) t(i)")

        from duckloop import _materialize  # the overlaid module
        with _apply():
            with _materialize.materialize_prefix(self.con._conn, "base", ratio=0.5) as eff:
                self.assertEqual(eff, "WITH base AS (SELECT * FROM base_0_5)")
                n_base = self.con._conn.execute("SELECT COUNT(*) FROM base").fetchone()[0]
                n_sample = self.con._conn.execute("SELECT COUNT(*) FROM base_0_5").fetchone()[0]
            # Full pass references the existing table directly (no aliasing).
            with _materialize.materialize_prefix(self.con._conn, "base", ratio=1.0) as eff_full:
                self.assertEqual(eff_full, "")

        self.assertEqual(n_base, 10000, "base table must be left intact")
        self.assertGreater(n_sample, 4000, f"sampled count too low: {n_sample}")
        self.assertLess(n_sample, 6000, f"sampled count too high: {n_sample}")

    def test_missing_table_name_prefix_raises(self):
        from duckloop import _materialize
        with _apply():
            with self.assertRaises(ValueError):
                with _materialize.materialize_prefix(self.con._conn, "does_not_exist", ratio=0.5):
                    pass


if __name__ == "__main__":
    unittest.main(verbosity=2)
