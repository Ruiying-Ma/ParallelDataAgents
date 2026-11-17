import duckdb, os, sys, time, threading
from concurrent.futures import ThreadPoolExecutor
import common
W=common.load_wrap(); _sample=W["_sample"]
prefix, parts, meta = common.load_captured()
NAME=common.cte_terminal_name(prefix); SAMPLE=sys.argv[1]; NAT="/tmp/pfx_bg.duckdb"
def drop(): os.system("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null 2>&1")
def newc():  # instance: threads=8, mem=16GB  (= loop's 4 + persist's 4)
    c=duckdb.connect(SAMPLE, read_only=True); c.execute("PRAGMA threads=8"); c.execute("PRAGMA memory_limit='16GB'"); return c

def run(with_persist):
    db=newc(); db.execute("ATTACH ':memory:' AS scratch (READ_WRITE)")
    db.execute(f'CREATE TABLE scratch."{NAME}" AS ({prefix}\nSELECT * FROM "{NAME}")')
    b=db.execute("SELECT current_database()").fetchone()[0]
    drop()
    pinfo={}
    def do_persist():
        cur=db.cursor()
        if os.path.exists(NAT): os.remove(NAT)
        t0=time.perf_counter()
        cur.execute(f"ATTACH '{NAT}' AS w (READ_WRITE)"); cur.execute(f'CREATE TABLE w."{NAME}" AS SELECT * FROM scratch."{NAME}"'); cur.execute("CHECKPOINT w"); cur.execute("DETACH w")
        pinfo['dur']=time.perf_counter()-t0; pinfo['end']=time.perf_counter()
    _tl=threading.local()
    def run_one(item):
        idx,part=item
        if not hasattr(_tl,"cur"): _tl.cur=db.cursor(); _tl.cur.execute(f"SET search_path='scratch,{b}'")
        _tl.cur.execute(_sample._wrap(idx,part)).df()
    t=time.perf_counter()
    pth=None
    if with_persist:
        pth=threading.Thread(target=do_persist); pth.start()
    with ThreadPoolExecutor(max_workers=8) as ex:
        list(ex.map(run_one, list(enumerate(parts))))
    loop=time.perf_counter()-t
    if pth: pth.join()
    db.close()
    return loop, pinfo

for rnd in (1,2):
    a,_=run(False); print(f"[r{rnd}] pool ALONE (threads=8/16GB)      = {a:.1f}s", flush=True)
    l,pi=run(True); print(f"[r{rnd}] pool + concurrent PERSIST        = {l:.1f}s  (persist took {pi['dur']:.1f}s, finished {pi['end']-(time.perf_counter()-l):.1f}s into the loop)", flush=True)
