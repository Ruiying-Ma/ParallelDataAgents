"""Tests for the transparent-wrapper duckloop variant (``wrap``).

The variant makes ``duckdb`` a drop-in wrapper whose connections are silently
backed by an up-front *sample* database: every ordinary query runs on the
sample, and only ``con.loop``'s trimmed ``top_k`` / ``top_p`` pass touches the
full data. These tests assemble the package the way the harness does (base
always-files + the variant files + the ``sitecustomize`` shim) into a temp
project dir, then drive it from a *subprocess* with the project dir on
``PYTHONPATH`` — the only faithful way to exercise the ``import duckdb`` ->
wrapper rebind that ``sitecustomize`` performs at interpreter startup.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path

import duckdb
import pytest

# This test lives in the (non-package) loop_sample_db/ dir — one level ABOVE
# the variant package — so pytest does not try to import the shipped
# wrap/__init__.py (which needs the assembled layout).
_WRAP_DIR = Path(__file__).resolve().parent / "wrap"
_REPO = _WRAP_DIR.parents[2]                    # duckloop_variants/../ -> repo root
_BASE = _REPO / "duckloop"

# Match runner.setup_duckloop_variant: wrap ships its OWN _render.py (the 4-tuple
# returning loop keys/combos that _loop.py unpacks), so it is a VARIANT file, not
# a base always-file. Copying the base 2-tuple _render.py here mispaired it with
# wrap's 4-tuple-expecting _loop.py.
_BASE_ALWAYS = ("_util.py", "_log.py")   # __init__.py + _render.py come from variant
_VARIANT_FILES = ("__init__.py", "_chunker.py", "_loop.py", "_materialize.py", "_plan_cost.py", "_render.py", "_sample.py")


def _assemble(proj: Path) -> None:
    """Lay out the ``duckloop/`` package + sitecustomize shim exactly as
    ``runner.setup_duckloop_variant`` does for this variant."""
    pkg = proj / "duckloop"
    pkg.mkdir()
    for n in _BASE_ALWAYS:
        shutil.copy2(_BASE / n, pkg / n)
    for n in _VARIANT_FILES:
        shutil.copy2(_WRAP_DIR / n, pkg / n)
    shutil.copy2(_WRAP_DIR / "sitecustomize.py", proj / "sitecustomize.py")


def _build_dbs(proj: Path, *, full_rows: int, sample_rows: int) -> None:
    """A full db (x = 0..full_rows-1) and a strictly smaller sample sibling
    with the SAME schema, so a row count distinguishes which one a query hit."""
    con = duckdb.connect(str(proj / "db.duckdb"))
    con.execute(f"CREATE TABLE t AS SELECT range AS x FROM range({full_rows})")
    con.close()
    con = duckdb.connect(str(proj / "db.sample.duckdb"))
    con.execute(f"CREATE TABLE t AS SELECT range AS x FROM range({sample_rows})")
    con.close()


def _run(proj: Path, body: str, answers: str = "") -> subprocess.CompletedProcess:
    """Run ``body`` as a subprocess with the wrapper shadow active. ``answers``
    is fed to stdin so the interactive [Y/N] prompts get deterministic replies."""
    env = {**os.environ, "PYTHONPATH": str(proj), "DUCKLOOP_LOG": str(proj / "ev.jsonl")}
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(body)],
        cwd=proj, env=env, input=answers, capture_output=True, text=True,
    )


@pytest.fixture()
def proj(tmp_path):
    _assemble(tmp_path)
    _build_dbs(tmp_path, full_rows=1000, sample_rows=10)
    return tmp_path


def test_import_duckdb_is_wrapper(proj):
    r = _run(proj, """
        import duckdb
        assert getattr(duckdb, "_IS_DUCKLOOP_WRAPPER", False), "duckdb is not the wrapper"
        print("OK_WRAPPER")
    """)
    assert r.returncode == 0, r.stderr
    assert "OK_WRAPPER" in r.stdout


def test_execute_declining_returns_sample(proj):
    # Interactive execute: runs on sample, prompts; 'n' -> keep the SAMPLE rows.
    r = _run(proj, """
        import duckdb
        con = duckdb.connect("db.duckdb", read_only=True)
        n = con.execute("SELECT count(*) FROM t").fetchone()[0]
        print("COUNT", n)
        assert n == 10, f"expected sample count 10, got {n}"
    """, answers="n\n")
    assert r.returncode == 0, r.stderr
    assert "COUNT 10" in r.stdout


def test_execute_approving_returns_full(proj):
    # 'y' -> re-run on the full data and return those rows.
    r = _run(proj, """
        import duckdb
        con = duckdb.connect("db.duckdb", read_only=True)
        n = con.execute("SELECT count(*) FROM t").fetchone()[0]
        print("COUNT", n)
        assert n == 1000, f"expected full count 1000, got {n}"
    """, answers="y\n")
    assert r.returncode == 0, r.stderr
    assert "COUNT 1000" in r.stdout


def test_loop_trim_approve_full(proj):
    # 3 queries -> one batch (no interaction #1); approve interaction #2 -> full.
    r = _run(proj, """
        import duckdb
        con = duckdb.connect("db.duckdb", read_only=True)
        df = con.loop(
            "SELECT {v} AS v, count(*) AS n FROM t WHERE x >= {v}",
            v=[0, 5, 8],
            order_by=[("n", "desc")],
            top_k=0.5,
        )
        recs = df.to_dict("records")
        print("RECS", recs)
        # top_k=0.5 of 3 -> m=1 -> keep the top tied-group (v=0). Full-data n=1000.
        assert [r["v"] for r in recs] == [0], recs
        assert [r["n"] for r in recs] == [1000], recs
    """, answers="y\n")
    assert r.returncode == 0, r.stderr
    assert "RECS" in r.stdout


def test_loop_decline_full_returns_sample_untrimmed(proj):
    # Decline interaction #2: return ALL sample rows, order_by applied, NOT trimmed.
    r = _run(proj, """
        import duckdb
        con = duckdb.connect("db.duckdb", read_only=True)
        df = con.loop(
            "SELECT {v} AS v, count(*) AS n FROM t WHERE x >= {v}",
            v=[0, 5, 8],
            order_by=[("n", "desc")],
            top_k=0.5,
        )
        recs = {r["v"]: r["n"] for r in df.to_dict("records")}
        print("RECS", recs)
        # Declined -> untrimmed SAMPLE rows for all 3 queries (x>=0->10, >=5->5, >=8->2).
        assert recs == {0: 10, 5: 5, 8: 2}, recs
    """, answers="n\n")
    assert r.returncode == 0, r.stderr
    assert "RECS" in r.stdout


def test_loop_decline_first_batch_returns_batch(proj):
    # 12 queries -> two batches; decline interaction #1 -> only the first 8 rows.
    r = _run(proj, """
        import duckdb
        con = duckdb.connect("db.duckdb", read_only=True)
        df = con.loop(
            "SELECT {v} AS v, count(*) AS n FROM t WHERE x >= {v}",
            v=list(range(1, 13)),
        )
        vs = sorted(df["v"].tolist())
        print("VS", vs)
        assert vs == list(range(1, 9)), vs   # first batch = v=1..8
    """, answers="n\n")
    assert r.returncode == 0, r.stderr
    assert "VS" in r.stdout


def test_loop_proceed_both_no_trim_runs_all_on_full(proj):
    # 12 queries, no trim; approve #1 (finish sample) and #2 (full = ALL queries).
    r = _run(proj, """
        import duckdb
        con = duckdb.connect("db.duckdb", read_only=True)
        df = con.loop(
            "SELECT {v} AS v, count(*) AS n FROM t WHERE x >= {v}",
            v=list(range(1, 13)),
        )
        recs = {r["v"]: r["n"] for r in df.to_dict("records")}
        print("NROWS", len(recs))
        assert len(recs) == 12, recs
        assert recs[1] == 999, recs   # full data: x in 1..999 -> 999 rows
    """, answers="y\ny\n")
    assert r.returncode == 0, r.stderr
    assert "NROWS 12" in r.stdout


# ── three-tier flow (sf>=100: small sample -> larger sample -> full) ──────────

def _build_dbs3(proj: Path, *, full_rows, large_rows, small_rows) -> None:
    """Full db + a LARGER sample + a SMALLER sample, same schema, distinct sizes
    so a COUNT(*) reveals which tier a query hit."""
    for name, n in (("db.duckdb", full_rows),
                    ("db.sample.large.duckdb", large_rows),
                    ("db.sample.duckdb", small_rows)):
        con = duckdb.connect(str(proj / name))
        con.execute(f"CREATE TABLE t AS SELECT range AS x FROM range({n})")
        con.close()


def _run3(proj: Path, body: str, answers: str = "") -> subprocess.CompletedProcess:
    """Like ``_run`` but points the wrapper at BOTH samples so con.execute /
    con.loop run the three-tier flow."""
    env = {**os.environ, "PYTHONPATH": str(proj), "DUCKLOOP_LOG": str(proj / "ev.jsonl"),
           "DUCKLOOP_SAMPLE_DB": str(proj / "db.sample.duckdb"),
           "DUCKLOOP_SAMPLE_DB_LARGE": str(proj / "db.sample.large.duckdb")}
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(body)],
        cwd=proj, env=env, input=answers, capture_output=True, text=True,
    )


@pytest.fixture()
def proj3(tmp_path):
    _assemble(tmp_path)
    _build_dbs3(tmp_path, full_rows=1000, large_rows=100, small_rows=10)
    return tmp_path


def test_exec_three_tier_proceed_all_reaches_full(proj3):
    # small(10) -> [y] larger(100) -> [y] full(1000). Result must be the full count.
    r = _run3(proj3, """
        import duckdb
        con = duckdb.connect("db.duckdb", read_only=True)
        n = con.execute("SELECT count(*) AS n FROM t").fetchone()[0]
        print("N", n)
        assert n == 1000, n
    """, answers="y\ny\n")
    assert r.returncode == 0, r.stderr
    assert "N 1000" in r.stdout
    assert "larger sample" in r.stdout and "full data" in r.stdout


def test_exec_three_tier_decline_first_returns_small(proj3):
    r = _run3(proj3, """
        import duckdb
        con = duckdb.connect("db.duckdb", read_only=True)
        n = con.execute("SELECT count(*) AS n FROM t").fetchone()[0]
        print("N", n)
        assert n == 10, n   # declined at the first gate -> small sample
    """, answers="n\n")
    assert r.returncode == 0, r.stderr
    assert "N 10" in r.stdout


def test_exec_three_tier_decline_second_returns_large(proj3):
    r = _run3(proj3, """
        import duckdb
        con = duckdb.connect("db.duckdb", read_only=True)
        n = con.execute("SELECT count(*) AS n FROM t").fetchone()[0]
        print("N", n)
        assert n == 100, n   # proceed to larger, decline full -> larger sample
    """, answers="y\nn\n")
    assert r.returncode == 0, r.stderr
    assert "N 100" in r.stdout


def test_loop_three_tier_reaches_full(proj3):
    # 5 queries, top_k keeps a subset; proceed through larger then full.
    r = _run3(proj3, """
        import duckdb
        con = duckdb.connect("db.duckdb", read_only=True)
        df = con.loop(
            "SELECT {v} AS v, count(*) AS n FROM t WHERE x < {v}*100",
            v=list(range(1, 6)),
            order_by=[("n", "desc")],
            top_k=0.6,
        )
        recs = {r["v"]: r["n"] for r in df.to_dict("records")}
        print("RECS", recs)
        # full data (1000 rows): x < v*100 -> min(v*100, 1000)
        assert recs and max(recs.values()) == 500, recs
    """, answers="y\ny\ny\n")
    assert r.returncode == 0, r.stderr
    assert "larger sample" in r.stdout and "full data" in r.stdout
