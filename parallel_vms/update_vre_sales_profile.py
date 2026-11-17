#!/usr/bin/env python3
"""Refresh ONLY the ``sales_profile`` table in the cached view_reverse_engineering
sf100 artifacts so it matches the CURRENT run.py VIEW_SQL. Base tables are never
touched (they do not depend on the view predicate).

  1) full DB  ~/db_cache/view_reverse_engineering/sf100/db.duckdb
       build sales_profile fresh from VIEW_SQL (build-new -> drop-old -> rename,
       so the cache is never left without the table); base-table row counts are
       asserted unchanged before/after.
  2) each pertable sample (5x pertable100k + 5x pertable1m)
       re-derive its sales_profile from the REBUILT full DB's sales_profile,
       matching the sample's per-table row target (reservoir(N) if the full table
       is larger than N, else a full copy), and patch the {sample, full} counts for
       sales_profile in the .sizes.json sidecar. Base tables in the sample are left
       intact (only sales_profile is dropped + recreated).

Idempotent + safe: sample DBs are writable (0664); the full DB is chmod 644 for the
rewrite then restored to 0444.
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
from pathlib import Path

import duckdb

REPO = Path("/home/ruiying021120/ParallelAgents")
CACHE = Path.home() / "db_cache" / "view_reverse_engineering" / "sf100"
FULL = CACHE / "db.duckdb"
MEM = os.environ.get("UPD_MEM", "24GB")
TH = int(os.environ.get("UPD_THREADS", "8"))

_run = (REPO / "tasks" / "view_reverse_engineering" / "run.py").read_text()
VIEW_SQL = re.search(r'VIEW_SQL = """(.*?)""".strip\(\)', _run, re.S).group(1).strip()
TGT = re.search(r'TARGET_TABLE = "(.*?)"', _run).group(1)

# (filename, per-table row target) — mirrors how build_pertable_sample.py sized them.
SAMPLES = (
    [(f"db.sample.pertable100k.rep{r}.duckdb", 100_000) for r in range(5)]
    + [("db.sample.pertable1m.duckdb", 1_000_000)]
    + [(f"db.sample.pertable1m.rep{r}.duckdb", 1_000_000) for r in (1, 2, 3, 4)]
)


def _cfg(con):
    con.execute(f"PRAGMA memory_limit='{MEM}'")
    con.execute(f"PRAGMA threads={TH}")


def rebuild_full() -> int:
    if not FULL.is_file():
        sys.exit(f"[abort] full DB missing: {FULL}")
    os.chmod(FULL, 0o644)
    con = duckdb.connect(str(FULL))
    try:
        _cfg(con)
        ss = con.execute("SELECT count(*) FROM store_sales").fetchone()[0]
        prm = con.execute("SELECT count(*) FROM promotion").fetchone()[0]
        t = time.time()
        con.execute(f"DROP TABLE IF EXISTS {TGT}_new")
        con.execute(f"CREATE TABLE {TGT}_new AS {VIEW_SQL}")
        con.execute(f"DROP TABLE IF EXISTS {TGT}")
        con.execute(f"ALTER TABLE {TGT}_new RENAME TO {TGT}")
        n = con.execute(f"SELECT count(*) FROM {TGT}").fetchone()[0]
        leaked = con.execute(
            "SELECT count(*) FROM duckdb_views() WHERE view_name = ?", [TGT]
        ).fetchone()[0]
        assert leaked == 0, f"{TGT} is a VIEW"
        assert con.execute("SELECT count(*) FROM store_sales").fetchone()[0] == ss, "store_sales changed!"
        assert con.execute("SELECT count(*) FROM promotion").fetchone()[0] == prm, "promotion changed!"
        con.execute("CHECKPOINT")
    finally:
        con.close()
    os.chmod(FULL, 0o444)
    print(f"[full] {TGT} rebuilt: {n} rows in {time.time()-t:.0f}s (store_sales+promotion unchanged)")
    return n


def resample(name: str, rows: int) -> None:
    p = CACHE / name
    if not p.is_file():
        print(f"[skip] missing sample {name}")
        return
    con = duckdb.connect(str(p))
    try:
        _cfg(con)
        base_ss = con.execute("SELECT count(*) FROM store_sales").fetchone()[0]
        con.execute(f"ATTACH '{FULL}' AS _full (READ_ONLY)")
        fn = con.execute(f"SELECT count(*) FROM _full.main.{TGT}").fetchone()[0]
        con.execute(f"DROP TABLE IF EXISTS {TGT}_new")
        if fn <= rows:
            con.execute(f"CREATE TABLE {TGT}_new AS SELECT * FROM _full.main.{TGT}")
        else:
            con.execute(
                f"CREATE TABLE {TGT}_new AS SELECT * FROM _full.main.{TGT} USING SAMPLE reservoir({rows} ROWS)"
            )
        con.execute(f"DROP TABLE IF EXISTS {TGT}")
        con.execute(f"ALTER TABLE {TGT}_new RENAME TO {TGT}")
        sn = con.execute(f"SELECT count(*) FROM {TGT}").fetchone()[0]
        con.execute("DETACH _full")
        assert con.execute("SELECT count(*) FROM store_sales").fetchone()[0] == base_ss, "base table changed in sample!"
        con.execute("CHECKPOINT")
    finally:
        con.close()
    sc = Path(str(p) + ".sizes.json")
    if sc.exists():
        d = json.loads(sc.read_text())
        d.setdefault("full", {})[TGT] = fn
        d.setdefault("sample", {})[TGT] = sn
        sc.write_text(json.dumps(d, indent=2, sort_keys=True))
        note = "sidecar patched"
    else:
        note = "no sidecar"
    print(f"[sample] {name}: {TGT} {sn} rows (full {fn}); {note}")


def main() -> None:
    print(f"==== VRE sales_profile refresh start {time.strftime('%FT%TZ', time.gmtime())} on {os.uname().nodename} ====")
    print(f"[info] VIEW_SQL predicate -> {'p_channel_dmail' if 'p_channel_dmail' in VIEW_SQL else '??'}")
    rebuild_full()
    for name, rows in SAMPLES:
        resample(name, rows)
    print("[VRE-SP-UPDATE DONE]")


if __name__ == "__main__":
    main()
