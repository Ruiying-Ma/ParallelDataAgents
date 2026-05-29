"""Tests for the perm_table materialization variant.

Verifies that overlaying ``perm_table/_materialize.py`` on top of the
dumb default:
  * still produces correct query results
  * creates a PERMANENT table (not TEMP) that survives the loop call
  * applies a Bernoulli sample clause when ``ratio < 1.0`` is passed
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


class TestPermTableVariant(unittest.TestCase):

    def setUp(self):
        self.con = dl.connect()

    def tearDown(self):
        # Best-effort cleanup of any persistent src table left behind.
        try:
            self.con.execute("DROP TABLE IF EXISTS src")
        except Exception:
            pass
        self.con.close()

    def test_result_matches_dumb(self):
        df_dumb = self.con.loop(
            "SELECT {t} AS t, COUNT(*) AS c FROM src WHERE val > {t}",
            prefix=PREFIX, t=[10, 20, 30],
        ).sort_values("t").reset_index(drop=True)

        with _apply():
            df_var = self.con.loop(
                "SELECT {t} AS t, COUNT(*) AS c FROM src WHERE val > {t}",
                prefix=PREFIX, t=[10, 20, 30],
            ).sort_values("t").reset_index(drop=True)

        self.assertTrue(df_dumb.equals(df_var))

    def test_table_persists_after_loop(self):
        with _apply():
            self.con.loop(
                "SELECT COUNT(*) FROM src WHERE val > {t}",
                prefix=PREFIX, t=[10],
            )
        # After the loop, src must still exist and be a NON-TEMP table.
        row = self.con.execute(
            "SELECT COUNT(*) FROM duckdb_tables() "
            "WHERE table_name = 'src' AND NOT temporary"
        ).fetchone()
        self.assertEqual(row[0], 1, "src must exist as a permanent table after loop")
        # And the data should be readable
        n = self.con.execute("SELECT COUNT(*) FROM src").fetchone()[0]
        self.assertEqual(n, 5)

    def test_visible_to_other_connection_same_db(self):
        # Use a file-backed db so the perm table is observable from
        # a second connection opened after the writer is closed.
        import tempfile, os
        with tempfile.TemporaryDirectory() as tmp:
            dbpath = os.path.join(tmp, "shared.db")
            writer = dl.connect(dbpath)
            with _apply():
                writer.loop(
                    "SELECT COUNT(*) FROM src WHERE val > {t}",
                    prefix=PREFIX, t=[10],
                )
            writer.close()

            # The permanent table must be visible to a fresh connection
            # opened after the writer is closed.
            reader = dl.connect(dbpath, read_only=True)
            n = reader.execute("SELECT COUNT(*) FROM src").fetchone()[0]
            self.assertEqual(n, 5)
            reader.close()

    def test_ratio_builds_separate_sample_table(self):
        big_prefix = "WITH src AS (SELECT i AS val FROM range(1, 10001) t(i))"
        from duckloop import _materialize
        with _apply():
            with _materialize.materialize_prefix(self.con._conn, big_prefix, ratio=0.5) as eff:
                self.assertEqual(eff, "WITH src AS (SELECT * FROM src_0_5)")
                n_full = self.con._conn.execute("SELECT COUNT(*) FROM src").fetchone()[0]
                n_sample = self.con._conn.execute("SELECT COUNT(*) FROM src_0_5").fetchone()[0]
            # Both tables persist permanently after the context exits.
            self.assertEqual(
                self.con._conn.execute("SELECT COUNT(*) FROM src_0_5").fetchone()[0],
                n_sample,
            )
        self.assertEqual(n_full, 10000)
        self.assertGreater(n_sample, 4000, f"sampled count too low: {n_sample}")
        self.assertLess(n_sample, 6000, f"sampled count too high: {n_sample}")

    def test_table_name_prefix_samples_in_place(self):
        # A bare table name as prefix samples an existing table into a
        # separate table; the base table is never modified.
        self.con.execute("CREATE TABLE base AS SELECT i AS val FROM range(1, 10001) t(i)")
        from duckloop import _materialize
        with _apply():
            with _materialize.materialize_prefix(self.con._conn, "base", ratio=0.5) as eff:
                self.assertEqual(eff, "WITH base AS (SELECT * FROM base_0_5)")
                n_base = self.con._conn.execute("SELECT COUNT(*) FROM base").fetchone()[0]
                n_sample = self.con._conn.execute("SELECT COUNT(*) FROM base_0_5").fetchone()[0]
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
