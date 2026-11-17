import duckdb, os, sys, time, common
W=common.load_wrap(); _sample=W["_sample"]
prefix, parts, meta = common.load_captured()
NAME=common.cte_terminal_name(prefix); SAMPLE=sys.argv[1]
def drop(): os.system("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null 2>&1")
c=duckdb.connect(SAMPLE, read_only=True); c.execute(f"PRAGMA threads={common.THREADS}"); c.execute(f"PRAGMA memory_limit='{common.MEMORY_LIMIT}'")
t=time.perf_counter(); c.execute(f'CREATE TEMP TABLE "{NAME}" AS ({prefix}\nSELECT * FROM "{NAME}")'); C=time.perf_counter()-t
drop()   # same protocol as setting5: cold before loop (temp table stays in RAM; base evicted)
BS=common.BATCH_SIZE; total=0
t=time.perf_counter()
for i in range(0, len(parts), BS):
    chunk=parts[i:i+BS]
    sql=_sample._SEPARATOR.join(_sample._wrap(i+j,p) for j,p in enumerate(chunk))
    total+=len(c.execute(sql).df())
loop=time.perf_counter()-t
print(f"[temp, THIS session] create={C:.2f}s  loop={loop:.2f}s  total_result_rows={total}", flush=True)
