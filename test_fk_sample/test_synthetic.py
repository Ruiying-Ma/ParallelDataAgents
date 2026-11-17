"""Hermetic unit test: a tiny star+snowflake DB with a known FD.

Demonstrates (a) that plain independent sampling breaks joins and produces a
false-negative FD, and (b) that FK closure repairs both. Runs in <1s, no
external data.

Schema:
  fact(f_id, day_sk, ctry_sk, hd_sk, sz, seg)   -- seg = f(day_name, lang, sz)
  d_day(day_sk, day_name)          d_ctry(ctry_sk, lang)
  d_hd(hd_sk, ib_sk) -> d_ib(ib_sk, band)        -- 2-level snowflake

True FD: (d_day.day_name, d_ctry.lang, fact.sz) -> fact.seg  (0 violations on full).
"""
import random
import shutil
import sys
import tempfile
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
import fk_sample as fk

DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
LANGS = [f"L{i % 12}" for i in range(60)]      # 60 countries -> 12 languages

# custom edge list for this synthetic schema (child, fk, parent, parent_pk)
EDGES = [
    ("fact", "day_sk", "d_day", "day_sk"),
    ("fact", "ctry_sk", "d_ctry", "ctry_sk"),
    ("fact", "hd_sk", "d_hd", "hd_sk"),
    ("d_hd", "ib_sk", "d_ib", "ib_sk"),        # snowflake level 2
]

FD = """
SELECT count(*) FROM (
  SELECT count(DISTINCT f.seg) AS nt
  FROM fact f
  LEFT JOIN d_day  dd ON f.day_sk = dd.day_sk
  LEFT JOIN d_ctry dc ON f.ctry_sk = dc.ctry_sk
  GROUP BY dd.day_name, dc.lang, f.sz
  HAVING count(DISTINCT f.seg) > 1
) v
"""


def _make_db(path):
    con = duckdb.connect(str(path))
    con.execute("CREATE TABLE d_day(day_sk INT, day_name VARCHAR)")
    con.executemany("INSERT INTO d_day VALUES (?,?)", list(enumerate(DAYS)))
    con.execute("CREATE TABLE d_ctry(ctry_sk INT, lang VARCHAR)")
    con.executemany("INSERT INTO d_ctry VALUES (?,?)", list(enumerate(LANGS)))
    con.execute("CREATE TABLE d_ib(ib_sk INT, band VARCHAR)")
    con.executemany("INSERT INTO d_ib VALUES (?,?)", [(i, f"B{i}") for i in range(20)])
    con.execute("CREATE TABLE d_hd(hd_sk INT, ib_sk INT)")
    con.executemany("INSERT INTO d_hd VALUES (?,?)", [(i, i % 20) for i in range(200)])
    rng = random.Random(0)
    rows = []
    for fid in range(20000):
        dsk, csk, hsk, sz = rng.randrange(7), rng.randrange(60), rng.randrange(200), rng.randrange(7)
        seg = f"{DAYS[dsk]}|{LANGS[csk]}|{sz}"      # exact function of the 3 attrs
        rows.append((fid, dsk, csk, hsk, sz, seg))
    con.execute("CREATE TABLE fact(f_id INT, day_sk INT, ctry_sk INT, hd_sk INT, sz INT, seg VARCHAR)")
    con.executemany("INSERT INTO fact VALUES (?,?,?,?,?,?)", rows)
    con.close()


def _fd_violations(db):
    con = duckdb.connect(str(db), read_only=True)
    try:
        return con.execute(FD).fetchone()[0]
    finally:
        con.close()


def main():
    d = Path(tempfile.mkdtemp(prefix="fk_syn_"))
    try:
        full = d / "db.duckdb"
        _make_db(full)
        assert _fd_violations(full) == 0, "FD must hold on full data by construction"

        # min_rows=0 forces even the tiny dims to be Bernoulli-sampled -> broken joins
        params = dict(min_rows=0, max_rows=10**9, sample_ratio=0.3)

        # (a) plain sampling (fk_preserve=False): bug present
        plain = fk.build_sample_db(str(full), **params, fk_preserve=False,
                                   sample_db=str(d / "plain.sample.duckdb"))
        dpl, vpl = fk.dangling_counts(plain, EDGES), _fd_violations(plain)
        assert dpl, "expected dangling FKs in the plain (unclosed) sample"
        assert vpl > 0, f"expected an FD false-negative in the plain sample, got {vpl}"
        print(f"  plain : dangling_edges={len(dpl)}  FD_violations={vpl}   (bug reproduced)")

        # (b) FK-closed sampling: fixed
        fkdb = fk.build_fk_sample_db(str(full), **params, edges=EDGES,
                                     sample_db=str(d / "fk.sample.duckdb"))
        dfk, vfk = fk.dangling_counts(fkdb, EDGES), _fd_violations(fkdb)
        assert not dfk, f"FK-closed sample still has dangling FKs: {dfk}"
        assert vfk == 0, f"FK-closed sample must have 0 FD violations, got {vfk}"

        con = duckdb.connect(fkdb, read_only=True)
        nfact = con.execute("SELECT count(*) FROM fact").fetchone()[0]
        con.close()
        assert nfact < 20000, "fact table should have been sampled (test would be vacuous otherwise)"
        print(f"  fk    : dangling_edges=0  FD_violations=0  fact_rows={nfact}   (fix verified)")
        print("SYNTHETIC TEST PASSED")
    finally:
        shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    main()
