"""Measure CPU and block-I/O rate while materializing the prefix, in-RAM vs on-disk.

For the chosen --mode, wraps the CTAS (disk mode also CHECKPOINTs, inside the window, so
the flush I/O is captured) and reports over that window:
  wall            seconds
  cpu             process CPU seconds (user+sys, all DuckDB threads) via getrusage
  cores           cpu/wall  (avg cores busy; 4 = all cores pinned)
  wr_MB / rd_MB   actual block-device bytes (/proc/self/io write_bytes/read_bytes)
  wr_rate/rd_rate MB/s to/from the block layer

Cache is fingerprinted + only a throwaway copy is written.

Usage: python bench_matz_rates.py --cache <db> --mode mem|disk
"""
from __future__ import annotations
import argparse, hashlib, resource, shutil, time
from pathlib import Path
import duckdb
import common

_HASH_MAX = 512 * 1024 * 1024


def fingerprint(path):
    p = Path(path); st = p.stat()
    fp = {"size": st.st_size, "mtime_ns": st.st_mtime_ns}
    if st.st_size <= _HASH_MAX:
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for c in iter(lambda: f.read(1 << 20), b""):
                h.update(c)
        fp["sha256"] = h.hexdigest()
    return fp


def proc_io():
    d = {}
    for line in open("/proc/self/io"):
        k, _, v = line.partition(":")
        d[k.strip()] = int(v)
    return d


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cache", default=common.SAMPLE_DB)
    ap.add_argument("--work", default="/tmp/_bench_rates.duckdb")
    ap.add_argument("--mode", choices=["mem", "disk"], required=True)
    args = ap.parse_args()
    cache = Path(args.cache).resolve(); work = Path(args.work).resolve()
    prefix, _p, _m = common.load_captured(); name = common.cte_terminal_name(prefix)
    body = f'({prefix}\nSELECT * FROM "{name}")'

    fp0 = fingerprint(cache)
    if work.exists():
        work.unlink()
    shutil.copy2(cache, work)
    try:
        db = duckdb.connect(str(work), config={
            "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
            "temp_directory": common.TEMP_DIR, "max_temp_directory_size": "50GB"})
        db.execute("ATTACH ':memory:' AS scratch")

        io0 = proc_io(); ru0 = resource.getrusage(resource.RUSAGE_SELF); t0 = time.perf_counter()
        if args.mode == "mem":
            db.execute(f'CREATE OR REPLACE TABLE scratch."{name}" AS {body}')
        else:
            db.execute(f'CREATE OR REPLACE TABLE "{name}" AS {body}')
            db.execute("CHECKPOINT")   # force flush INSIDE the measured window
        wall = time.perf_counter() - t0
        ru1 = resource.getrusage(resource.RUSAGE_SELF); io1 = proc_io()
        db.close()

        cpu = (ru1.ru_utime + ru1.ru_stime) - (ru0.ru_utime + ru0.ru_stime)
        wr = (io1["write_bytes"] - io0["write_bytes"]) / 1e6
        rd = (io1["read_bytes"] - io0["read_bytes"]) / 1e6
        print(f"[rates] mode={args.mode:4s} wall={wall:5.2f}s cpu={cpu:5.2f}s "
              f"cores={cpu/wall:4.2f} wr={wr:7.1f}MB ({wr/wall:7.1f} MB/s) "
              f"rd={rd:7.1f}MB ({rd/wall:7.1f} MB/s)")
    finally:
        assert fp0 == fingerprint(cache), "CACHE MODIFIED"
        if work.exists():
            work.unlink()


if __name__ == "__main__":
    main()
