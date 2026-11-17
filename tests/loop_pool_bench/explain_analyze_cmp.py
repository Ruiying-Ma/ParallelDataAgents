import duckdb, os, sys, re, time, common
W=common.load_wrap(); _sample=W["_sample"]
prefix, parts, meta = common.load_captured()
NAME=common.cte_terminal_name(prefix); SAMPLE=sys.argv[1]; part=parts[0]; NAT="/tmp/pfx.duckdb"
def con(): 
    c=duckdb.connect(SAMPLE, read_only=True); c.execute("PRAGMA threads=4"); c.execute("PRAGMA memory_limit='8GB'"); return c
c=con(); c.execute("ATTACH ':memory:' AS s (READ_WRITE)")
c.execute(f'CREATE TABLE s."{NAME}" AS ({prefix}\nSELECT * FROM "{NAME}")')
if os.path.exists(NAT): os.remove(NAT)
c.execute(f"ATTACH '{NAT}' AS w (READ_WRITE)"); c.execute(f'CREATE TABLE w."{NAME}" AS SELECT * FROM s."{NAME}"'); c.execute("CHECKPOINT w"); c.execute("DETACH w"); c.close()

def repeat_time(setup, reps=40):
    c=con()
    if setup=="temp":
        c.execute(f'CREATE TEMP TABLE "{NAME}" AS ({prefix}\nSELECT * FROM "{NAME}")')
    else:
        c.execute(f"ATTACH '{NAT}' AS pfx (READ_ONLY)"); b=c.execute("SELECT current_database()").fetchone()[0]; c.execute(f"SET search_path='pfx,{b}'")
    c.execute(part).fetchall()  # warm
    t=time.perf_counter()
    for _ in range(reps): c.execute(part).fetchall()
    dt=(time.perf_counter()-t)/reps
    # one EXPLAIN ANALYZE for operator timing
    ea=c.execute("EXPLAIN ANALYZE "+part).fetchall()[0][1]
    c.close(); return dt, ea

for setup in ("temp","attached"):
    dt, ea = repeat_time(setup)
    # extract per-operator timing lines (DuckDB EXPLAIN ANALYZE shows "  (X.Xs)" or timing per node)
    times=re.findall(r"(\w[\w ]*?)\s*\n[^\n]*?(\d+\.\d+)s", ea)
    print(f"\n===== {setup}: avg part-0 time = {dt*1000:.1f} ms/query =====")
    # print the timing summary block (top lines of EXPLAIN ANALYZE)
    for l in ea.splitlines()[:6]: print("  ", l.strip()[:80])
    # find SEQ_SCAN name timings and total
    for l in ea.splitlines():
        s=l.strip().strip("│").strip()
        if re.search(r"\d+\.\d+s", s) or "Total Time" in s or "SEQ_SCAN" in s or "HASH_JOIN" in s:
            if s: print("   ·", s[:70])
