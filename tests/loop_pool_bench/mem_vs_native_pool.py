import duckdb, os, sys, time, threading, common
from concurrent.futures import ThreadPoolExecutor
W=common.load_wrap(); _sample=W["_sample"]
prefix, parts, meta = common.load_captured()
NAME=common.cte_terminal_name(prefix); SAMPLE=sys.argv[1]; NAT="/tmp/pfx.duckdb"
def drop(): os.system("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null 2>&1")
def newc():
    c=duckdb.connect(SAMPLE, read_only=True); c.execute(f"PRAGMA threads={common.THREADS}"); c.execute(f"PRAGMA memory_limit='{common.MEMORY_LIMIT}'"); return c
# persist native once
c=newc(); c.execute("ATTACH ':memory:' AS s (READ_WRITE)"); c.execute(f'CREATE TABLE s."{NAME}" AS ({prefix}\nSELECT * FROM "{NAME}")')
if os.path.exists(NAT): os.remove(NAT)
c.execute(f"ATTACH '{NAT}' AS w (READ_WRITE)"); c.execute(f'CREATE TABLE w."{NAME}" AS SELECT * FROM s."{NAME}"'); c.execute("CHECKPOINT w"); c.execute("DETACH w"); c.close()

def run_pool(db, sp):
    _tl=threading.local()
    def run_one(item):
        idx,part=item
        if not hasattr(_tl,"cur"):
            _tl.cur=db.cursor(); _tl.cur.execute(f"SET search_path='{sp}'")
        _tl.cur.execute(_sample._wrap(idx,part)).df()
    t=time.perf_counter()
    with ThreadPoolExecutor(max_workers=common.BATCH_SIZE) as ex:
        list(ex.map(run_one, list(enumerate(parts))))
    return time.perf_counter()-t

def mem_pool():   # setting3 style: attached :memory: scratch (built fresh), cold, pool
    db=newc(); db.execute("ATTACH ':memory:' AS scratch (READ_WRITE)")
    db.execute(f'CREATE TABLE scratch."{NAME}" AS ({prefix}\nSELECT * FROM "{NAME}")')
    b=db.execute("SELECT current_database()").fetchone()[0]
    drop(); dt=run_pool(db, f"scratch,{b}"); db.close(); return dt
def native_pool():  # persisted native file attached read-only, cold, pool
    db=newc(); db.execute(f"ATTACH '{NAT}' AS pfx (READ_ONLY)")
    b=db.execute("SELECT current_database()").fetchone()[0]
    drop(); dt=run_pool(db, f"pfx,{b}"); db.close(); return dt

for rnd in (1,2):
    print(f"[r{rnd}] attached-:memory: + POOL8   = {mem_pool():.1f}s", flush=True)
    print(f"[r{rnd}] attach-native-FILE + POOL8  = {native_pool():.1f}s", flush=True)
