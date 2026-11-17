import duckdb, os, sys, time, common
W=common.load_wrap(); _sample=W["_sample"]
prefix, parts, meta = common.load_captured()
NAME=common.cte_terminal_name(prefix); SAMPLE=sys.argv[1]
def drop(): os.system("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null 2>&1")
def con(): 
    c=duckdb.connect(SAMPLE, read_only=True); c.execute(f"PRAGMA threads={common.THREADS}"); c.execute(f"PRAGMA memory_limit='{common.MEMORY_LIMIT}'"); return c

def run(kind):   # kind: 'compressed' or 'uncompressed'
    NAT=f"/tmp/pfx_{kind}.duckdb"
    c=con(); c.execute("ATTACH ':memory:' AS s (READ_WRITE)")
    c.execute(f'CREATE TABLE s."{NAME}" AS ({prefix}\nSELECT * FROM "{NAME}")')
    if os.path.exists(NAT): os.remove(NAT)
    if kind=="uncompressed": c.execute("PRAGMA force_compression='Uncompressed'")
    c.execute(f"ATTACH '{NAT}' AS w (READ_WRITE)"); c.execute(f'CREATE TABLE w."{NAME}" AS SELECT * FROM s."{NAME}"'); c.execute("CHECKPOINT w"); c.execute("DETACH w")
    if kind=="uncompressed": c.execute("PRAGMA force_compression='Auto'")
    c.close()
    sz=os.path.getsize(NAT)/1024**2
    drop()
    c=con(); c.execute(f"ATTACH '{NAT}' AS pfx (READ_ONLY)"); b=c.execute("SELECT current_database()").fetchone()[0]; c.execute(f"SET search_path='pfx,{b}'")
    BS=common.BATCH_SIZE; total=0; t=time.perf_counter()
    for i in range(0,len(parts),BS):
        ch=parts[i:i+BS]; sql=_sample._SEPARATOR.join(_sample._wrap(i+j,p) for j,p in enumerate(ch)); total+=len(c.execute(sql).df())
    loop=time.perf_counter()-t; c.close()
    print(f"[{kind} native] file={sz:.0f}MB  loop={loop:.2f}s  total_result_rows={total}", flush=True)

run("uncompressed")
run("compressed")
