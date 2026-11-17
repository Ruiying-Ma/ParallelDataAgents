"""Isolate: compute prefix into an in-RAM attached table  vs  write it as an on-disk
regular table. Same compute in both; the delta is the pure disk-write cost.

One MODE per invocation (fresh process, so caches/plans don't leak between modes):
  --mode mem   CREATE TABLE scratch."name" AS (<prefix>)   -> attached ':memory:' (RAM)
  --mode disk  CREATE TABLE "name" AS (<prefix>)           -> the copy's own MAIN (on disk)
  (--mode disk --checkpoint  also CHECKPOINTs to force the flush, timed in)

NEVER touches the original cache: it is fingerprinted (size+mtime) before/after and
asserted identical; only a throwaway rw COPY is opened/written.

Usage:
    python bench_prefix_materialize.py --cache <ORIGINAL cache db> --mode mem|disk [--checkpoint]
"""
from __future__ import annotations
import argparse, hashlib, time
from pathlib import Path
import shutil
import duckdb
import common

_HASH_MAX_BYTES = 512 * 1024 * 1024


def fingerprint(path) -> dict:
    p = Path(path); st = p.stat()
    fp = {"size": st.st_size, "mtime_ns": st.st_mtime_ns}
    if st.st_size <= _HASH_MAX_BYTES:
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
        fp["sha256"] = h.hexdigest()
    return fp


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cache", default=common.SAMPLE_DB, help="ORIGINAL cache db (never modified)")
    ap.add_argument("--work", default="/tmp/_bench_matz.duckdb", help="throwaway rw copy")
    ap.add_argument("--mode", choices=["mem", "disk"], required=True)
    ap.add_argument("--checkpoint", action="store_true", help="(disk) force flush, timed in")
    args = ap.parse_args()

    cache = Path(args.cache).resolve(); work = Path(args.work).resolve()
    prefix, _parts, _m = common.load_captured()
    name = common.cte_terminal_name(prefix)

    fp0 = fingerprint(cache)
    if work.exists():
        work.unlink()
    shutil.copy2(cache, work)
    body = f'({prefix}\nSELECT * FROM "{name}")'

    try:
        db = duckdb.connect(str(work), config={
            "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
            "temp_directory": common.TEMP_DIR, "max_temp_directory_size": "50GB",
        })
        db.execute("ATTACH ':memory:' AS scratch")
        sz_before = work.stat().st_size

        if args.mode == "mem":
            t = time.perf_counter()
            db.execute(f'CREATE OR REPLACE TABLE scratch."{name}" AS {body}')
            dt = time.perf_counter() - t
            rows = db.execute(f'SELECT count(*) FROM scratch."{name}"').fetchone()[0]
            extra = ""
        else:
            t = time.perf_counter()
            db.execute(f'CREATE OR REPLACE TABLE "{name}" AS {body}')
            if args.checkpoint:
                db.execute("CHECKPOINT")
            dt = time.perf_counter() - t
            rows = db.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0]
            db.execute("CHECKPOINT")   # settle file size for the report (untimed)
            extra = f" checkpoint={args.checkpoint}"
        db.close()
        sz_after = work.stat().st_size
        grew_mb = (sz_after - sz_before) / 1e6
        print(f"[matz] mode={args.mode}{extra}  rows={rows:,}  time={dt:.3f}s  "
              f"work_file_grew={grew_mb:+.1f} MB")
    finally:
        fp1 = fingerprint(cache)
        assert fp0 == fp1, "CACHE WAS MODIFIED — fingerprint mismatch"
        assert not (cache.parent / (cache.name + ".wal")).exists(), "cache .wal appeared!"
        if work.exists():
            work.unlink()


if __name__ == "__main__":
    main()
