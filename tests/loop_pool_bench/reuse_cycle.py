import duckdb, os, sys, time, threading
from concurrent.futures import ThreadPoolExecutor
import common
W=common.load_wrap(); _sample=W["_sample"]
prefix, parts, meta = common.load_captured()
NAME=common.cte_terminal_name(prefix); SAMPLE=sys.argv[1]; NAT="/tmp/pfx.duckdb"
def drop(): os.system("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null 2>&1")
def newc():  # threads=4, mem=8GB
    c=duckdb.connect(SAMPLE, read_only=True); c.execute("PRAGMA threads=4"); c.execute("PRAGMA memory_limit='8GB'"); return c
def build_scratch(db):
    db.execute("ATTACH ':memory:' AS scratch (READ_WRITE)")
    db.execute(f'CREATE TABLE scratch."{NAME}" AS ({prefix}\nSELECT * FROM "{NAME}")')
    return db.execute("SELECT current_database()").fetchone()[0]
def pool_loop(db, sp):
    _tl=threading.local()
    def run_one(item):
        idx,part=item
        if not hasattr(_tl,"cur"): _tl.cur=db.cursor(); _tl.cur.execute(f"SET search_path='{sp}'")
        _tl.cur.execute(_sample._wrap(idx,part)).df()
    t=time.perf_counter()
    with ThreadPoolExecutor(max_workers=8) as ex:
        list(ex.map(run_one, list(enumerate(parts))))
    return time.perf_counter()-t
def persist(conn, src="scratch"):
    if os.path.exists(NAT): os.remove(NAT)
    t=time.perf_counter()
    conn.execute(f"ATTACH '{NAT}' AS w (READ_WRITE)"); conn.execute(f'CREATE TABLE w."{NAME}" AS SELECT * FROM {src}."{NAME}"'); conn.execute("CHECKPOINT w"); conn.execute("DETACH w")
    return time.perf_counter()-t

def test1():  # in-mem + pool + CONCURRENT bg persist  (cold start)
    db=newc(); b=build_scratch(db); drop(); pinfo={}
    def bg(): pinfo['p']=persist(db.cursor())
    t=time.perf_counter(); th=threading.Thread(target=bg); th.start()
    loop=pool_loop(db, f"scratch,{b}"); th.join(); tot=time.perf_counter()-t; db.close(); return tot, pinfo.get('p')

def test2():  # (a) cold loop, (b) warm same-conn persist, (c) cold reuse: attach native + pool
    db=newc(); b=build_scratch(db); drop()
    la=pool_loop(db, f"scratch,{b}")        # (a) cold
    pb=persist(db)                           # (b) warm, same conn
    db.close()
    drop()                                   # clear cache for reuse
    db2=newc(); db2.execute(f"ATTACH '{NAT}' AS pfx (READ_ONLY)"); b2=db2.execute("SELECT current_database()").fetchone()[0]
    lc=pool_loop(db2, f"pfx,{b2}")          # (c) cold reuse
    db2.close(); return la, pb, lc

for rnd in (1,2):
    t1,p1=test1(); print(f"[r{rnd}] TEST1 in-mem+pool+CONCURRENT persist = {t1:.1f}s (persist {p1:.1f}s overlapped)", flush=True)
    la,pb,lc=test2(); print(f"[r{rnd}] TEST2  a)first-loop={la:.1f}s  b)persist-warm-sameconn={pb:.1f}s  c)reuse attach-native+pool={lc:.1f}s", flush=True)
