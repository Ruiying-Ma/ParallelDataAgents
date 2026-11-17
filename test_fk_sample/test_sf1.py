"""Integration / regression test on real TPC-DS sf1.

Reproduces the sf10 bug we found (independent sampling -> broken joins ->
false-negative for the true cross-table determinant) at sf1, and shows the FK
closure fixes it.

Ground-truth determinant for ss_visit_segment: (d_day_name, i_size, c_birth_country).
With a small min_rows the dimension tables get sampled, so:
  * plain sample  -> the ground-truth FD shows violations (false negative)
  * FK-closed one -> 0 violations, and no dangling FKs anywhere.

Takes ~1-2 min (copies the 314MB base, injects the segment, builds two samples).
"""
import importlib.util
import shutil
import sys
import tempfile
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
import fk_sample as fk

REPO = fk.REPO
BASE = REPO / "tpcds" / "databases" / "base_sf1.duckdb"

FD = """
SELECT count(*) FROM (
  SELECT count(DISTINCT ss.ss_visit_segment) AS nt
  FROM store_sales ss
  LEFT JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
  LEFT JOIN item i     ON ss.ss_item_sk      = i.i_item_sk
  LEFT JOIN customer c ON ss.ss_customer_sk  = c.c_customer_sk
  GROUP BY d.d_day_name, i.i_size, c.c_birth_country
  HAVING count(DISTINCT ss.ss_visit_segment) > 1
) v
"""


def _inject_segment(db_path):
    """Reuse fd_hard/run.py's own ss_visit_segment injection (imported, not copied)."""
    spec = importlib.util.spec_from_file_location("fd_run", str(REPO / "tasks/fd_hard/run.py"))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    m._inject_visit_segment(db_path)


def _fd_violations(db):
    con = duckdb.connect(str(db), read_only=True)
    try:
        con.execute("PRAGMA memory_limit='8GB'")
        return con.execute(FD).fetchone()[0]
    finally:
        con.close()


def main():
    assert BASE.exists(), f"missing {BASE}"
    d = Path(tempfile.mkdtemp(prefix="fk_sf1_"))
    try:
        full = d / "db.duckdb"
        print(f"  copying + injecting ss_visit_segment into {full} ...")
        shutil.copy2(BASE, full)
        _inject_segment(full)
        assert _fd_violations(full) == 0, "ground-truth FD must hold on full sf1"

        # small min_rows -> customer/item/date_dim get sampled -> joins break
        params = dict(min_rows=1000, max_rows=10**9, sample_ratio=0.1)

        plain = fk.build_sample_db(str(full), **params, fk_preserve=False,
                                   sample_db=str(d / "plain.sample.duckdb"))
        vpl, dpl = _fd_violations(plain), fk.dangling_counts(plain)
        assert vpl > 0 and dpl, f"expected breakage on plain sample (FD={vpl}, dangling={len(dpl)})"
        print(f"  plain : FD_violations={vpl}  dangling_edges={len(dpl)}   (bug reproduced)")

        fkdb = fk.build_fk_sample_db(str(full), **params, sample_db=str(d / "fk.sample.duckdb"))
        vfk, dfk = _fd_violations(fkdb), fk.dangling_counts(fkdb)
        assert not dfk, f"dangling FKs after closure: {dfk}"
        assert vfk == 0, f"FK-closed sample must have 0 FD violations, got {vfk}"
        print(f"  fk    : FD_violations=0  dangling_edges=0             (fix verified)")
        print("SF1 TEST PASSED")
    finally:
        shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    main()
