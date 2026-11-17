#!/usr/bin/env python3
"""Interactive playground for the duckloop ``wrap`` variant.

Run it in your TERMINAL and answer the ``[Y/N]`` prompts yourself:

    python interactive_wrap_test.py

It mirrors the real harness layout, where the sample DB and the wrapper live
OUTSIDE the agent's working directory. Under ``./wrap_playground/`` it builds:

    wrap_playground/            (parent — NOT the agent cwd)
      work/                     (the agent cwd)
        db.duckdb               (full DB: events, 500k rows, 20 skewed regions)
      duckloop/                 (wrapper package, outside cwd)
      sitecustomize.py          (import shim, outside cwd)
      db.sample.duckdb          (stratified sample, outside cwd)

The demo then `chdir`s into ``work/``, puts the parent on ``PYTHONPATH`` and
``DUCKLOOP_SAMPLE_DB`` (exactly like the agent's env), and runs a ``con.execute``
and a ``con.loop`` so you can drive the sample -> (ask) -> full flow.

Options:
    --rebuild      rebuild the databases / package even if they already exist
    --build-only   set up the playground but don't run the interactive demo
"""
from __future__ import annotations

import argparse
import os
import shutil
import sys
from pathlib import Path

# Genuine duckdb (this repo ships no top-level ``duckdb`` package). Used only to
# BUILD the databases; the demo uses the wrapper.
import duckdb as _real_duckdb

REPO = Path(__file__).resolve().parent
WRAP = REPO / "duckloop_variants" / "loop_sample_db" / "wrap"
BASE = REPO / "duckloop"
PLAYGROUND = REPO / "wrap_playground"          # parent
WORK = PLAYGROUND / "work"                      # agent cwd
FULL_DB = WORK / "db.duckdb"                     # full DB, in the agent's cwd
SAMPLE_DB = PLAYGROUND / "db.sample.duckdb"      # SMALL sample, OUTSIDE the agent's cwd
SAMPLE_DB_LARGE = PLAYGROUND / "db.sample.large.duckdb"  # LARGER sample (3-tier)

_BASE_ALWAYS = ("_render.py", "_util.py", "_log.py")            # __init__ from wrap
_WRAP_FILES = ("__init__.py", "_chunker.py", "_loop.py", "_materialize.py", "_plan_cost.py", "_sample.py")


def assemble_package() -> None:
    """Lay out the wrapper + shim in the PARENT (outside work/)."""
    pkg = PLAYGROUND / "duckloop"
    if pkg.exists():
        shutil.rmtree(pkg)
    pkg.mkdir(parents=True)
    for n in _BASE_ALWAYS:
        shutil.copy2(BASE / n, pkg / n)
    for n in _WRAP_FILES:
        shutil.copy2(WRAP / n, pkg / n)
    shutil.copy2(WRAP / "sitecustomize.py", PLAYGROUND / "sitecustomize.py")


def build_databases() -> None:
    """Full DB in work/; stratified sample built by the harness sampler, then
    relocated to the parent (outside work/)."""
    WORK.mkdir(parents=True, exist_ok=True)
    con = _real_duckdb.connect(str(FULL_DB))
    con.execute("DROP TABLE IF EXISTS events")
    con.execute(
        """
        CREATE TABLE events AS
        SELECT
            i                                        AS id,
            CAST(floor(sqrt(i % 400)) AS INTEGER)    AS region,
            ((i % 1000) / 10.0)                      AS amount
        FROM range(500000) AS r(i)
        """
    )
    con.close()

    sys.path.insert(0, str(REPO / "tasks"))
    import _sample_db_common as common  # noqa: E402

    def _build(out_path, *, min_rows, max_rows, sample_ratio):
        built = common.build_sample_db(
            str(FULL_DB), min_rows=min_rows, max_rows=max_rows,
            sample_ratio=sample_ratio,
        )  # writes the sibling work/db.sample.duckdb
        if out_path.exists():
            out_path.unlink()
        shutil.move(built, str(out_path))  # relocate OUTSIDE work/
        built_sizes = Path(str(built) + ".sizes.json")
        if built_sizes.exists():
            sizes_out = Path(str(out_path) + ".sizes.json")
            if sizes_out.exists():
                sizes_out.unlink()
            shutil.move(str(built_sizes), str(sizes_out))

    # Two samples (mirrors the sf>=100 harness): the LARGER first, then the
    # smaller. The agent's connection is backed by the SMALL one.
    _build(SAMPLE_DB_LARGE, min_rows=1000, max_rows=50_000, sample_ratio=0.1)
    _build(SAMPLE_DB, min_rows=1000, max_rows=5_000, sample_ratio=0.01)

    with _real_duckdb.connect(str(FULL_DB), read_only=True) as c:
        full_n = c.execute("SELECT count(*) FROM events").fetchone()[0]
    with _real_duckdb.connect(str(SAMPLE_DB_LARGE), read_only=True) as c:
        large_n = c.execute("SELECT count(*) FROM events").fetchone()[0]
    with _real_duckdb.connect(str(SAMPLE_DB), read_only=True) as c:
        samp_n = c.execute("SELECT count(*) FROM events").fetchone()[0]
    print(f"[playground] full={full_n} rows -> larger sample={large_n} -> "
          f"small sample={samp_n} (agent is backed by the small one)")


def run_demo() -> None:
    """Reproduce the agent's environment: cwd = work/, parent on PYTHONPATH,
    sample DB pointed outside cwd — then run the interactive demo."""
    os.environ["DUCKLOOP_SAMPLE_DB"] = str(SAMPLE_DB)
    os.environ["DUCKLOOP_SAMPLE_DB_LARGE"] = str(SAMPLE_DB_LARGE)  # -> 3-tier flow
    # Mirror the harness: the agent (sandboxed to work/) writes loop events to a
    # writable, hidden, neutral-named file in work/; the real run folds it into
    # the parent's duckloop_events.jsonl at archive time.
    os.environ["DUCKLOOP_LOG"] = str(WORK / ".loop_events.jsonl")
    sys.path.insert(0, str(PLAYGROUND))     # so `import duckloop` resolves in the parent
    os.chdir(WORK)                          # agent cwd
    import duckloop as duckdb               # the sample-backed, interactive wrapper

    bar = "=" * 78
    print(f"\n{bar}\nInteractive duckloop `wrap` demo\n{bar}")
    print(
        "cwd is work/ — `ls` here shows only the task + full db, NOT the sample\n"
        "or the wrapper (both live in the parent). Each con.execute / con.loop runs\n"
        "on the sample first, shows you the result + an estimate, and asks before\n"
        "touching the full data. Answer y/n at each prompt.\n"
    )
    print("cwd contents (what the agent sees):", sorted(os.listdir(".")))

    con = duckdb.connect("db.duckdb", read_only=True)

    print(f"\n{bar}\n[1] con.execute — a single aggregate query\n{bar}")
    res = con.execute(
        "SELECT count(*) AS n_events, round(avg(amount), 2) AS avg_amount FROM events"
    )
    print("\n>>> con.execute(...).df() returned:")
    print(res.df().to_string(index=False))

    print(f"\n{bar}\n[2] con.loop — a 20-query sweep (one per region)\n{bar}")
    df = con.loop(
        "SELECT {r} AS region, count(*) AS n, round(avg(amount), 2) AS avg_amount "
        "FROM base WHERE region = {r}",
        r=list(range(20)),
        prefix="WITH base AS (SELECT * FROM events)",
        order_by=[("n", "desc")],
        top_k=0.2,
    )
    print("\n>>> con.loop(...) returned:")
    print(df.to_string(index=False))

    print(f"\n{bar}\nDone. Playground: {PLAYGROUND}\n{bar}")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rebuild", action="store_true",
                    help="rebuild the databases / package even if they exist")
    ap.add_argument("--build-only", action="store_true",
                    help="set up the playground but do not run the interactive demo")
    args = ap.parse_args()

    PLAYGROUND.mkdir(exist_ok=True)
    need_build = (
        args.rebuild
        or not FULL_DB.exists()
        or not SAMPLE_DB.exists()
        or not SAMPLE_DB_LARGE.exists()
        or not (PLAYGROUND / "duckloop" / "__init__.py").exists()
    )
    if need_build:
        print("[playground] assembling wrap package + building databases ...")
        assemble_package()
        build_databases()
        print(f"[playground] ready at {PLAYGROUND}")
    else:
        print(f"[playground] reusing existing setup at {PLAYGROUND} "
              f"(use --rebuild to rebuild)")

    if args.build_only:
        return
    if not sys.stdin.isatty():
        print("\nNOTE: stdin is not a TTY, so the [Y/N] prompts can't be answered "
              "interactively.\nRun this directly in your terminal: python interactive_wrap_test.py")
    run_demo()


if __name__ == "__main__":
    main()
