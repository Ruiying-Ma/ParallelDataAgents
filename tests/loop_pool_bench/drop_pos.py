import duckdb, os, sys, time, common
W=common.load_wrap(); _sample=W["_sample"]
prefix, parts, meta = common.load_captured()
NAME=common.cte_terminal_name(prefix); SAMPLE=sys.argv[1]; NAT="/tmp/pfx.duckdb"
def drop(): os.system("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null 2>&1")
def newc():
    c=duckdb.connect(SAMPLE, read_only=True); c.execute(f"PRAGMA threads={common.THREADS}"); c.execute(f"PRAGMA memory_limit='{common.MEMORY_LIMIT}'"); return c
def do_loop(c):
    BS=common.BATCH_SIZE; tot=0; t=time.perf_counter()
    for i in range(0,len(parts),BS):
        ch=parts[i:i+BS]; sql=_sample._SEPARATOR.join(_sample._wrap(i+j,p) for j,p in enumerate(ch)); tot+=len(c.execute(sql).df())
    return time.perf_counter()-t
# persist native once
c=newc(); c.execute("ATTACH ':memory:' AS s (READ_WRITE)"); c.execute(f'CREATE TABLE s."{NAME}" AS ({prefix}\nSELECT * FROM "{NAME}")')
if os.path.exists(NAT): os.remove(NAT)
c.execute(f"ATTACH '{NAT}' AS w (READ_WRITE)"); c.execute(f'CREATE TABLE w."{NAME}" AS SELECT * FROM s."{NAME}"'); c.execute("CHECKPOINT w"); c.execute("DETACH w"); c.close()

def run_before():   # drop BEFORE connect+attach (setting5 style, was 375s)
    drop(); c=newc(); c.execute(f"ATTACH '{NAT}' AS pfx (READ_ONLY)")
    b=c.execute("SELECT current_database()").fetchone()[0]; c.execute(f"SET search_path='pfx,{b}'")
    dt=do_loop(c); c.close(); return dt
def run_after():    # connect+attach, THEN drop, THEN loop (temp_file_pq style, was 218s)
    c=newc(); c.execute(f"ATTACH '{NAT}' AS pfx (READ_ONLY)")
    b=c.execute("SELECT current_database()").fetchone()[0]; c.execute(f"SET search_path='pfx,{b}'")
    drop(); dt=do_loop(c); c.close(); return dt

for rnd in (1,2):
    print(f"[r{rnd}] drop-BEFORE-attach = {run_before():.1f}s", flush=True)
    print(f"[r{rnd}] drop-AFTER-attach  = {run_after():.1f}s", flush=True)
