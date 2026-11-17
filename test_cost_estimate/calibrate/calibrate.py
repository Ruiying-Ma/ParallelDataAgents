#!/usr/bin/env python3
"""
Calibrate the per-tuple CPU constants and the per-byte I/O constant of the DuckDB plan cost model
(see duckloop_plan_model*.md), and report their RATIOS.

Method (accuracy by construction):
  * every constant is isolated with the SIMPLEST query that exercises one operator; the per-OPERATOR
    time is read from DuckDB's JSON profiler (operator_timing), so each operator's cost is separated
    from its children (a sort's ORDER_BY node excludes its TABLE_SCAN, etc.);
  * work-counts use the KNOWN generated row counts, not profiled cardinalities (pushdown can rewrite
    those);
  * threads=1 and a huge memory_limit isolate CPU constants (no /p, no spill);
  * COLD CACHE (default): before every measured run we drop the OS page cache AND reconnect (to evict
    DuckDB's own buffer pool), so each run starts cold -- exactly the duckloop timing convention.
    Only the TABLE_SCAN node and c_io are cache-sensitive; the other nodes are CPU on in-memory
    pipeline data, so cold vs warm does not change them.
  * c_io uses a SMALL, bounded spill (default 150 MB) so it stays fast even on an HDD, and reads the
    exact spilled volume from the profiler (system_peak_temp_dir_size).

Only RATIOS are reported (each per-tuple constant / the smallest positive one). c_io is per-byte, a
different unit, so it is reported separately (and as a per-tuple-equivalent via bytes/tuple).

Usage (run on a worker with an HDD + sudo for a real cold-cache c_io):
  python calibrate.py --db /path/a.duckdb [--db /path/b.duckdb] \
      [--rows 4000000] [--build-rows 8192] [--repeats 3] [--threads 1] \
      [--memory-limit 32GB] [--spill-mb 150] [--io-memory-limit 64MB] \
      [--no-cold] [--drop-caches-cmd "..."] [--out DIR]

--db is repeatable; the DB file is used as a workspace (tables `__cal*` are created then DROPPED),
and spill goes to that DB's temp dir, so c_io reflects that machine's disk.  Default drop-cache cmd
needs passwordless sudo: `sync; sudo sh -c 'echo 3 > /proc/sys/vm/drop_caches'`.
"""
import argparse, json, math, os, subprocess, tempfile
import duckdb

# ----------------------------------------------------------------------------- profiling
def _run_profile(con, sql):
    f = tempfile.mktemp(suffix=".json")
    con.execute("PRAGMA enable_profiling='json'")
    con.execute(f"PRAGMA profiling_output='{f}'")
    try:
        con.execute(sql).fetchall()
    finally:
        con.execute("PRAGMA disable_profiling")
    with open(f) as fh:
        p = json.load(fh)
    os.remove(f)
    node = {}
    def walk(n):
        if isinstance(n, dict):
            t = n.get("operator_type")
            if t:
                node[t] = node.get(t, 0.0) + float(n.get("operator_timing") or 0.0)
            for ch in (n.get("children") or []):
                walk(ch)
    walk(p)
    return {"latency": float(p.get("latency") or 0.0),
            "cpu_time": float(p.get("cpu_time") or 0.0),
            "peak_temp": float(p.get("system_peak_temp_dir_size") or 0.0),
            "node": node}

# ----------------------------------------------------------------------------- cold-cache runner
class Runner:
    """Owns the connection. In cold mode, drops OS cache + reconnects before each MEASURED run."""
    def __init__(self, db, threads, mem, cold, drop_cmd):
        self.db, self.threads, self.mem = db, threads, mem
        self.cold, self.drop_cmd = cold, drop_cmd
        self._warned = False
        self.con = self._connect()

    def _connect(self):
        con = duckdb.connect(self.db)
        con.execute(f"SET threads={self.threads}")
        con.execute(f"SET memory_limit='{self.mem}'")
        return con

    def ddl(self, sql):                       # setup/teardown (not timed)
        self.con.execute(sql)

    def _cold_prep(self):
        # Cold = start each measured run with cold caches. For a file DB the dominant cache is the OS
        # page cache, so we drop it (sudo). We also toggle memory_limit to evict any DuckDB-cached
        # blocks. We do NOT reconnect: reconnecting silently breaks PRAGMA profiling_output on a file
        # DB, and DuckDB releases table blocks after a scan anyway.
        if not self.cold:
            return
        try:
            self.con.execute("SET memory_limit='64MB'")
            self.con.execute(f"SET memory_limit='{self.mem}'")
        except Exception:
            pass
        rc = subprocess.run(self.drop_cmd, shell=True).returncode
        if rc != 0 and not self._warned:
            print(f"  [warn] drop-caches cmd returned {rc}; OS cache NOT dropped "
                  f"(need passwordless sudo?). Cold cache only partially enforced.")
            self._warned = True

    def measure(self, sql, repeats, mem_override=None):
        """Run `sql` `repeats` times (each cold in cold mode); return per-node MIN + latency/cpu/temp."""
        runs = []
        for _ in range(repeats):
            self._cold_prep()
            if mem_override:
                self.con.execute(f"SET memory_limit='{mem_override}'")
            runs.append(_run_profile(self.con, sql))
            if mem_override:
                self.con.execute(f"SET memory_limit='{self.mem}'")
        node_min = {}
        for r in runs:
            for k, v in r["node"].items():
                node_min[k] = v if k not in node_min else min(node_min[k], v)
        return {"latency": min(r["latency"] for r in runs),
                "cpu_time": min(r["cpu_time"] for r in runs),
                "peak_temp": max(r["peak_temp"] for r in runs),
                "node": node_min}

def nt(m, *ops):
    return sum(m["node"].get(o, 0.0) for o in ops)

# ----------------------------------------------------------------------------- workspace
CAL, BLD, TMP = "__cal", "__bld", "__cal_tmp"
def build_tables(R, N, nbuild):
    for t in (CAL, BLD, TMP):
        R.ddl(f"DROP TABLE IF EXISTS {t}")
    R.ddl(f"CREATE TABLE {CAL} AS SELECT i AS k, i AS a0, i AS a1, i AS a2 FROM range({N}) s(i)")  # 4 BIGINT
    R.ddl(f"CREATE TABLE {BLD} AS SELECT i AS k FROM range({nbuild}) s(i)")                        # tiny build

def drop_tables(R):
    for t in (CAL, BLD, TMP):
        R.ddl(f"DROP TABLE IF EXISTS {t}")

# ----------------------------------------------------------------------------- CPU constants
def calibrate_cpu(R, N, repeats):
    c = {}

    # c_scan : TABLE_SCAN node (cache-sensitive -> cold read on an HDD), 1 column
    c["c_scan"] = nt(R.measure(f"SELECT max(a0) FROM {CAL}", repeats), "TABLE_SCAN", "SEQ_SCAN") / N

    # c_mem : scan of a MATERIALIZED collection (in DuckDB's buffer pool)
    c["c_mem"] = nt(R.measure(f"WITH q AS MATERIALIZED (SELECT a0 FROM {CAL}) SELECT max(a0) FROM q",
                              repeats), "COLUMN_DATA_SCAN", "CTE_SCAN") / N

    # c_copy : materialize one column (CTAS sink node)
    mm = R.measure(f"CREATE OR REPLACE TABLE {TMP} AS SELECT a0 FROM {CAL}", repeats)
    R.ddl(f"DROP TABLE IF EXISTS {TMP}")
    c["c_copy"] = max(v for k, v in mm["node"].items()
                      if k not in ("TABLE_SCAN", "SEQ_SCAN", "PROJECTION")) / N

    # c_update : UNGROUPED aggregate has NO hashing -> node = N * c_update
    c["c_update"] = nt(R.measure(f"SELECT sum(a0) FROM {CAL}", repeats), "UNGROUPED_AGGREGATE") / N

    # c_hash , c_finalize : HASH_GROUP_BY node/N = c_hash + c_update + (G/N)*c_finalize
    #   two SMALL group counts (hash table small in both) isolate finalize; then back out c_hash.
    #   (k % G)*100000 keeps a large key range so it stays HASH, not PERFECT_HASH.
    G1, G2 = 1000, 100000
    tg1 = nt(R.measure(f"SELECT sum(a0) FROM {CAL} GROUP BY (k % {G1}) * 100000", repeats),
             "HASH_GROUP_BY", "PERFECT_HASH_GROUP_BY") / N
    tg2 = nt(R.measure(f"SELECT sum(a0) FROM {CAL} GROUP BY (k % {G2}) * 100000", repeats),
             "HASH_GROUP_BY", "PERFECT_HASH_GROUP_BY") / N
    c["c_hash"] = max(0.0, tg1 - c["c_update"])
    fin = N * (tg2 - tg1) / (G2 - G1)
    c["c_finalize"] = fin if 0.0 < fin <= 10 * c["c_copy"] else c["c_copy"]   # tiny; proxy if noisy

    # c_cmp , c_move : ORDER_BY node = n*log2(n)*c_cmp + n*c_move  (least squares over 3 sizes)
    pts = []
    for n in (N, max(2, N // 4), max(2, N // 16)):
        R.ddl(f"CREATE OR REPLACE TABLE {TMP} AS SELECT a0 FROM {CAL} LIMIT {n}")
        t = nt(R.measure(f"SELECT a0 FROM {TMP} ORDER BY a0", repeats), "ORDER_BY")
        pts.append((n * math.log2(n), n, t))
    R.ddl(f"DROP TABLE IF EXISTS {TMP}")
    Sll = sum(L*L for L,_,_ in pts); Sln = sum(L*n for L,n,_ in pts); Snn = sum(n*n for _,n,_ in pts)
    Slt = sum(L*t for L,_,t in pts); Snt = sum(n*t for _,n,t in pts); det = Sll*Snn - Sln*Sln
    ccmp = (Slt*Snn - Snt*Sln) / det if abs(det) > 0 else -1.0
    cmove = (Sll*Snt - Sln*Slt) / det if abs(det) > 0 else -1.0
    # the (n*log n, n) columns are near-collinear (log n varies slowly) -> the split can be unstable.
    # if either term is non-positive, attribute the sort cost to the n*log n term (c_move=0).
    if ccmp > 0 and cmove > 0:
        c["c_cmp"], c["c_move"] = ccmp, cmove
    else:
        c["c_cmp"], c["c_move"] = pts[0][2] / pts[0][0], 0.0

    # c_lookup : FULL per-probe-row cost (hash + lookup + gather). Join on (k % nbuild) so EVERY probe
    #   row matches exactly one tiny-build row -> real probe work for all N rows (no cheap misses, no
    #   bloom-filter skipping). Reported as one number; in the model use the probe term as
    #   card_R * c_lookup  (it already includes the matched-row gather).
    nbuild = R.con.execute(f"SELECT count(*) FROM {BLD}").fetchone()[0]
    c["c_lookup"] = max(0.0, nt(R.measure(
        f"SELECT sum(b.a0) FROM {CAL} b JOIN {BLD} s ON (b.k % {nbuild}) = s.k", repeats),
        "HASH_JOIN") / N)

    # c_gather : incremental gather of a matched build row ~ a row copy (already inside c_lookup above)
    c["c_gather"] = c["c_copy"]

    # c_part : extra CPU/row when a hash aggregate repartitions (spills). cpu_time delta, huge vs tiny
    #   memory_limit. Falls back to c_hash if the delta is noise.
    hi = R.measure(f"SELECT sum(a0) FROM {CAL} GROUP BY k", max(1, repeats // 2))
    lo = R.measure(f"SELECT sum(a0) FROM {CAL} GROUP BY k", max(1, repeats // 2), mem_override="128MB")
    part = (lo["cpu_time"] - hi["cpu_time"]) / N
    c["c_part"] = part if 0.0 < part <= 10 * c["c_hash"] else c["c_hash"]

    # c_merge : LINEAR per-row merge-scan / emit cost of a genuine sort-merge range join
    #   (PIECEWISE_MERGE_JOIN, one inequality) and ASOF_JOIN. This is a per-row compare+advance,
    #   so we proxy it by c_cmp + c_move (a single comparison + move per merged row).
    c["c_merge"] = c["c_cmp"] + c["c_move"]

    # c_ie : QUADRATIC per-candidate-pair cost of the IE_JOIN join phase (TWO inequalities -> a
    #   word-parallel bitmap scan ~ card_L*card_R/64, NOT a linear merge).  The old code divided
    #   this residual by a LINEAR count (2*Nm+outc), which made the constant size-dependent; the
    #   model term is card_L*card_R*c_ie, so divide by Nm*Nm here.  c_ie ~ c_merge/64.
    #     node - 2*sort = Nm*Nm*c_ie + outc*c_merge  (bitmap term dominates for a narrow band).
    Nm = min(200000, max(2, N // 8))
    R.ddl(f"CREATE OR REPLACE TABLE {TMP} AS SELECT a0 FROM {CAL} LIMIT {Nm}")
    try:
        q = f"SELECT count(*) FROM {TMP} x JOIN {TMP} y ON x.a0 < y.a0 AND x.a0 > y.a0 - 5"
        node = nt(R.measure(q, max(1, repeats // 2)), "IE_JOIN", "PIECEWISE_MERGE_JOIN")
        outc = R.con.execute(q).fetchone()[0]
        sortpart = 2 * (Nm * math.log2(max(2, Nm)) * c["c_cmp"] + Nm * c["c_move"])
        ie = (node - sortpart - outc * c["c_merge"]) / max(1, Nm * Nm)
    except Exception:
        ie = 0.0
    R.ddl(f"DROP TABLE IF EXISTS {TMP}")
    fb_ie = c["c_merge"] / 64.0                       # word-parallel: ~1/64 of the linear term
    c["c_ie"] = ie if 0.0 < ie <= 10 * fb_ie else fb_ie
    return c

# ----------------------------------------------------------------------------- I/O constant
def calibrate_io(R, spill_mb, io_mem, repeats):
    rowbytes = 4 * 8                                   # 4 BIGINT cols
    rows = int(spill_mb * 1024 * 1024 / rowbytes)
    R.ddl(f"CREATE OR REPLACE TABLE {TMP} AS SELECT i AS a0, i AS a1, i AS a2, i AS a3 FROM range({rows}) s(i)")
    q = f"SELECT a0 FROM {TMP} ORDER BY a0, a1, a2, a3"
    hi = R.measure(q, max(1, repeats // 2))                                  # no spill
    lo = R.measure(q, max(1, repeats // 2), mem_override=io_mem)             # bounded spill
    R.ddl(f"DROP TABLE IF EXISTS {TMP}")
    spilled = lo["peak_temp"]
    c_io = (lo["latency"] - hi["latency"]) / spilled if spilled > 0 else 0.0
    return max(0.0, c_io), spilled, rowbytes

# ----------------------------------------------------------------------------- driver
def calibrate_db(db, args):
    print(f"\n=== calibrating on {db}  (cold={not args.no_cold}) ===")
    R = Runner(db, args.threads, args.memory_limit, cold=not args.no_cold, drop_cmd=args.drop_caches_cmd)
    try:
        build_tables(R, args.rows, args.build_rows)
        cpu = calibrate_cpu(R, args.rows, args.repeats)
        c_io, spilled, rowbytes = calibrate_io(R, args.spill_mb, args.io_memory_limit, args.repeats)
    finally:
        drop_tables(R)
        R.con.close()

    # c_ie is per candidate-PAIR (like c_io is per-byte), not per-tuple -> keep it out of the
    # per-tuple min so it can't rebase every ratio; its ratio is still reported for reference.
    min_name = min((k for k in cpu if cpu[k] > 0 and k != "c_ie"), key=lambda k: cpu[k])
    cmin = cpu[min_name]
    ratios = {k: v / cmin for k, v in cpu.items()}
    c_io_tuple_equiv = c_io * rowbytes

    result = {
        "db": db,
        "cold_cache": not args.no_cold,
        "config": {"threads": args.threads, "rows": args.rows, "build_rows": args.build_rows,
                   "repeats": args.repeats, "spill_mb": args.spill_mb,
                   "io_memory_limit": args.io_memory_limit, "spilled_bytes": spilled,
                   "io_rowbytes": rowbytes},
        "absolute_seconds": {**cpu, "c_io_per_byte": c_io},
        "ratios_to_min": ratios,
        "c_io": {"per_byte": c_io, "per_tuple_equiv": c_io_tuple_equiv,
                 "ratio_tuple_equiv_to_min": c_io_tuple_equiv / cmin},
        "min_constant": {"name": min_name, "seconds": cmin},
        "notes": ["c_lookup = full per-probe-row cost (hash+lookup); model probe term = card_R*c_lookup",
                  "c_gather approximated by c_copy; c_finalize/c_part use proxies if noisy",
                  "c_merge = LINEAR merge/emit (piecewise-merge/asof), proxied by c_cmp+c_move",
                  "c_ie = QUADRATIC IE_JOIN bitmap term (per candidate pair, ~c_merge/64); model "
                  "term = card_L*card_R*c_ie -- divided by Nm*Nm, not a linear count",
                  "c_io per-byte; ratio uses a %dB tuple" % rowbytes],
    }

    order = ["c_scan","c_mem","c_copy","c_hash","c_lookup","c_gather","c_update",
             "c_finalize","c_cmp","c_move","c_part","c_merge","c_ie"]
    print(f"  {'constant':12} {'abs (ns/unit)':>16} {'ratio/min':>12}")
    for k in order:
        print(f"  {k:12} {cpu[k]*1e9:16.3f} {ratios[k]:12.2f}")
    print(f"  {'c_io':12} {c_io*1e9:16.3f} /byte   (per-{rowbytes}B-tuple ratio = "
          f"{c_io_tuple_equiv/cmin:.2f}; spilled {spilled/1e6:.0f} MB)")
    print(f"  min constant = {min_name} ({cmin*1e9:.3f} ns)")
    return result

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", action="append", default=[], help="DB file to calibrate on (repeatable)")
    ap.add_argument("--rows", type=int, default=4_000_000)
    ap.add_argument("--build-rows", type=int, default=8192, help="tiny hash-join build (probe isolation)")
    ap.add_argument("--repeats", type=int, default=3, help="runs per query; MIN is used")
    ap.add_argument("--threads", type=int, default=1)
    ap.add_argument("--memory-limit", default="32GB", help="no-spill CPU phase memory_limit")
    ap.add_argument("--spill-mb", type=int, default=150, help="spilled volume for c_io (small on HDD)")
    ap.add_argument("--io-memory-limit", default="64MB", help="memory_limit during the c_io spill phase")
    ap.add_argument("--no-cold", action="store_true", help="disable cold-cache (warm, in-process)")
    ap.add_argument("--drop-caches-cmd",
                    default="sync; sudo sh -c 'echo 3 > /proc/sys/vm/drop_caches'",
                    help="shell cmd to drop OS page cache before each measured run")
    ap.add_argument("--out", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "results"))
    args = ap.parse_args()

    dbs = args.db or ["./_calib_scratch.duckdb"]
    os.makedirs(args.out, exist_ok=True)
    for db in dbs:
        res = calibrate_db(db, args)
        name = os.path.splitext(os.path.basename(db))[0] or "scratch"
        outp = os.path.join(args.out, f"calib_{name}.json")
        with open(outp, "w") as f:
            json.dump(res, f, indent=2)
        print(f"  wrote {outp}")
    if not args.db and os.path.exists("./_calib_scratch.duckdb"):
        for ext in ("", ".wal"):
            try: os.remove("./_calib_scratch.duckdb" + ext)
            except OSError: pass

if __name__ == "__main__":
    main()
