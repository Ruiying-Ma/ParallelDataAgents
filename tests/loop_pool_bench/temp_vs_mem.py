import duckdb, os, sys, time, common
W=common.load_wrap(); _sample=W["_sample"]
prefix, parts, meta = common.load_captured()
NAME=common.cte_terminal_name(prefix); SAMPLE=sys.argv[1]
def drop(): os.system("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null 2>&1")
def loop(c):
    BS=common.BATCH_SIZE; tot=0; t=time.perf_counter()
    for i in range(0,len(parts),BS):
        ch=parts[i:i+BS]; sql=_sample._SEPARATOR.join(_sample._wrap(i+j,p) for j,p in enumerate(ch)); tot+=len(c.execute(sql).df())
    return time.perf_counter()-t, tot

def run_temp():
    c=duckdb.connect(SAMPLE, read_only=True); c.execute(f"PRAGMA threads={common.THREADS}"); c.execute(f"PRAGMA memory_limit='{common.MEMORY_LIMIT}'")
    c.execute(f'CREATE TEMP TABLE "{NAME}" AS ({prefix}\nSELECT * FROM "{NAME}")'); drop()
    dt,tot=loop(c); c.close(); return dt,tot
def run_mem():
    c=duckdb.connect(SAMPLE, read_only=True); c.execute(f"PRAGMA threads={common.THREADS}"); c.execute(f"PRAGMA memory_limit='{common.MEMORY_LIMIT}'")
    c.execute("ATTACH ':memory:' AS mem (READ_WRITE)"); c.execute(f'CREATE TABLE mem."{NAME}" AS ({prefix}\nSELECT * FROM "{NAME}")')
    b=c.execute("SELECT current_database()").fetchone()[0]; c.execute(f"SET search_path='mem,{b}'"); drop()
    dt,tot=loop(c); c.close(); return dt,tot

# back-to-back, same process; run each twice, alternating, to expose any ordering/variance
for rnd in (1,2):
    t1,n1=run_temp();  print(f"[round {rnd}] TEMP loop={t1:.1f}s rows={n1}", flush=True)
    t2,n2=run_mem();   print(f"[round {rnd}] attached :memory: loop={t2:.1f}s rows={n2}", flush=True)
