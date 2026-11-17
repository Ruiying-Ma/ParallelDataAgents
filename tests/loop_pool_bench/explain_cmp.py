import duckdb, os, sys, re, common
W=common.load_wrap(); _sample=W["_sample"]
prefix, parts, meta = common.load_captured()
NAME=common.cte_terminal_name(prefix)
SAMPLE=sys.argv[1]; IDX=int(sys.argv[2]) if len(sys.argv)>2 else 0
part=parts[IDX]; NAT="/tmp/pfx.duckdb"
def con(): 
    c=duckdb.connect(SAMPLE, read_only=True); c.execute("PRAGMA threads=4"); c.execute("PRAGMA memory_limit='8GB'"); return c
# persist name to native file
c=con(); c.execute("ATTACH ':memory:' AS s (READ_WRITE)")
c.execute(f'CREATE TABLE s."{NAME}" AS ({prefix}\nSELECT * FROM "{NAME}")')
if os.path.exists(NAT): os.remove(NAT)
c.execute(f"ATTACH '{NAT}' AS w (READ_WRITE)"); c.execute(f'CREATE TABLE w."{NAME}" AS SELECT * FROM s."{NAME}"'); c.execute("CHECKPOINT w"); c.execute("DETACH w"); c.close()

def plan_temp():
    c=con(); c.execute(f'CREATE TEMP TABLE "{NAME}" AS ({prefix}\nSELECT * FROM "{NAME}")')
    p=c.execute("EXPLAIN "+part).fetchall()[0][1]; c.close(); return p
def plan_attached():
    c=con(); c.execute(f"ATTACH '{NAT}' AS pfx (READ_ONLY)")
    b=c.execute("SELECT current_database()").fetchone()[0]; c.execute(f"SET search_path='pfx,{b}'")
    p=c.execute("EXPLAIN "+part).fetchall()[0][1]; c.close(); return p

def summarize(tag, plan):
    # compact operator + estimated-rows sequence + max est cardinality (fan-out indicator)
    ops=[]; maxrows=0
    lines=plan.splitlines()
    for i,l in enumerate(lines):
        s=l.strip().strip("│").strip()
        for op in ("HASH_JOIN","SEQ_SCAN","FILTER","PROJECTION","AGGREGATE","ORDER_BY","IE_JOIN","NESTED_LOOP","PIECEWISE","BLOCKWISE"):
            if op in s: ops.append(op)
        m=re.match(r"~([\d,]+) Rows", s.replace(",",""))
        m=re.search(r"~(\d+) Rows", s)
        if m: maxrows=max(maxrows,int(m.group(1)))
    print(f"\n===== {tag} =====  max_est_rows={maxrows:,}")
    print("  op order (top->bottom):", " > ".join(ops))
    print(plan)

summarize("TEMP name (setting1-style)", plan_temp())
summarize("ATTACHED read-only pfx.name (setting5-style)", plan_attached())
