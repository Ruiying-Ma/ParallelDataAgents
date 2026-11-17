"""Benchmark plain vs FK-closed sampling across sf=1,10.

For each scale factor logs: result sizes (rows + file MB), FK integrity
(dangling foreign keys — must be >0 for plain, 0 for fk), build timings
(plain build, closure, fk total), and the per-table sampling-mode breakdown
(copy / min / ratio / max) so the ``min`` floor case is visible. Writes to
bench_results.log.

Params: min_rows=1000, max_rows=10000, sample_ratio=0.01/sf.
"""
import os
import sys
import shutil
import tempfile
import time
import traceback
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import fk_sample as fk
import duckdb

REPO = fk.REPO
LOG = Path(__file__).resolve().parent / "bench_results.log"
MIN_ROWS, MAX_ROWS = 1000, 10000
SFS = [1, 10]
KEY = ["store_sales", "customer_demographics", "customer", "item",
       "customer_address", "date_dim", "time_dim"]


class ModeCollector:
    """Minimal logger passed to build_sample_db to capture each table's
    sampling mode from the materialize_end events."""

    def __init__(self):
        self.modes = {}

    def event(self, name, **fields):
        if name == "materialize_end" and fields.get("kind") == "sample_table":
            self.modes[fields["table"]] = fields.get("mode")

    def counts(self):
        c = {}
        for m in self.modes.values():
            c[m] = c.get(m, 0) + 1
        return c


def log(msg=""):
    line = f"[{time.strftime('%F %T')}] {msg}" if msg else ""
    print(line, flush=True)
    with open(LOG, "a") as f:
        f.write(line + "\n")


def snapshot(path):
    """(total_rows, file_MB, {key_table: rows})."""
    con = duckdb.connect(path, read_only=True)
    try:
        tbls = [r[0] for r in con.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema='main'").fetchall()]
        total = 0
        per = {}
        for t in tbls:
            n = con.execute(f'SELECT count(*) FROM main."{t}"').fetchone()[0]
            total += n
            if t in KEY:
                per[t] = n
    finally:
        con.close()
    return total, os.path.getsize(path) / 1e6, per


def dangling(path):
    d = fk.dangling_counts(path)
    return len(d), sum(d.values())


def full_total(base):
    con = duckdb.connect(str(base), read_only=True)
    try:
        tbls = [r[0] for r in con.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema='main'").fetchall()]
        return sum(con.execute(f'SELECT count(*) FROM main."{t}"').fetchone()[0] for t in tbls)
    finally:
        con.close()


open(LOG, "w").close()
log(f"=== FK-closure benchmark  min_rows={MIN_ROWS} max_rows={MAX_ROWS} sample_ratio=0.01/sf ===")
for sf in SFS:
    try:
        base = REPO / "tpcds" / "databases" / f"base_sf{sf}.duckdb"
        if not base.exists():
            log(f"sf{sf}: base missing ({base}) — skip")
            continue
        ratio = 0.01 / sf
        d = Path(tempfile.mkdtemp(prefix=f"fkbench_sf{sf}_"))
        dbfile = str(d / "s.sample.duckdb")
        log("")
        log(f"---- sf{sf}  ratio={ratio:g} ----")
        ftot = full_total(base)
        log(f"sf{sf}: FULL total_rows={ftot:,}")

        # PLAIN
        mc = ModeCollector()
        t = time.perf_counter()
        fk.build_sample_db(str(base), min_rows=MIN_ROWS, max_rows=MAX_ROWS,
                           sample_ratio=ratio, sample_db=dbfile, fk_preserve=False,
                           logger=mc)
        t_plain = time.perf_counter() - t
        ptot, psz, pper = snapshot(dbfile)
        pne, pnr = dangling(dbfile)
        log(f"sf{sf}: PLAIN rows={ptot:,} file={psz:.1f}MB dangling_edges={pne} dangling_rows={pnr:,} build={t_plain:.1f}s")
        log(f"sf{sf}: PLAIN modes={mc.counts()}")
        log(f"sf{sf}: PLAIN key={ {k: pper.get(k, 0) for k in KEY} }")

        # FK closure (in place)
        t = time.perf_counter()
        fk.fk_close(dbfile, str(base))
        t_close = time.perf_counter() - t
        xtot, xsz, xper = snapshot(dbfile)
        xne, xnr = dangling(dbfile)
        log(f"sf{sf}: FK    rows={xtot:,} file={xsz:.1f}MB dangling_edges={xne} dangling_rows={xnr:,} "
            f"close={t_close:.1f}s fk_total={t_plain + t_close:.1f}s")
        log(f"sf{sf}: FK    key={ {k: xper.get(k, 0) for k in KEY} }")
        log(f"sf{sf}: CORRECTNESS {'PASS' if xne == 0 and pne > 0 else 'CHECK'} "
            f"(plain dangling_edges={pne} -> fk dangling_edges={xne})")

        shutil.rmtree(d, ignore_errors=True)
    except Exception as e:
        log(f"sf{sf}: ERROR {e}\n{traceback.format_exc()}")

log("")
log("=== done ===")
