#!/usr/bin/env python3
"""Back-projection test on sf10: sampled detail -> synthesized base tables ->
run trend.sql -> verify it regenerates EXACTLY the sampled detail.

Stratified-by-group sampling at ratios 1% / 3% / 10% of the detail table.
"""
import duckdb, shutil, time
from pathlib import Path

BASE = "tpcds/databases/base_sf10.duckdb"
INJ  = "/tmp/sf10_inj.duckdb"
MODIFY = Path("tasks/trend_diagnosis/modify_db.sql").read_text()
WITH = "\n".join(Path("tasks/trend_diagnosis/trend.sql").read_text().splitlines()[:80])
RATIOS = [0.01, 0.03, 0.10]

# value columns of a detail row (excludes the re-keyed item_sk)
V1 = "product_name,store_name,store_zip,b1n,b1s,b1c,b1z,c1n,c1s,c1c,c1z,sy1,fsy1,s2y1,cnt1,s1_1"
V2 = "b2n,b2s,b2c,b2z,c2n,c2s,c2c,c2z,sy2,fsy2,s2y2,cnt2,s1_2"
VALCOLS = V1 + "," + V2

def detail_select(cs):  # build the join-pair detail from a cross_sales table/alias
    return f"""
    SELECT a.product_name, a.item_sk, a.store_name, a.store_zip,
      a.b_street_number b1n,a.b_street_name b1s,a.b_city b1c,a.b_zip b1z,
      a.c_street_number c1n,a.c_street_name c1s,a.c_city c1c,a.c_zip c1z,
      a.syear sy1,a.fsyear fsy1,a.s2year s2y1,a.cnt cnt1,a.s1 s1_1,
      b.b_street_number b2n,b.b_street_name b2s,b.b_city b2c,b.b_zip b2z,
      b.c_street_number c2n,b.c_street_name c2s,b.c_city c2c,b.c_zip c2z,
      b.syear sy2,b.fsyear fsy2,b.s2year s2y2,b.cnt cnt2,b.s1 s1_2
    FROM {cs} a, {cs} b
    WHERE a.item_sk=b.item_sk AND b.syear=a.syear+1 AND b.cnt<=a.cnt
      AND a.store_name=b.store_name AND a.store_zip=b.store_zip"""

TREND_ON_DETAIL = """
SELECT sy1 AS year1, sy2 AS year2,
       ROUND(SUM(s1_1)/SUM(cnt1),4) avg_y1, ROUND(SUM(s1_2)/SUM(cnt2),4) avg_y2,
       ROUND(SUM(s1_2)/SUM(cnt2)-SUM(s1_1)/SUM(cnt1),4) delta,
       COUNT(DISTINCT product_name||'|'||store_name) AS n_ps, count(*) AS n_rows
FROM {T} GROUP BY 1,2 ORDER BY 1,2"""

# ---- Phase A: inject sf10 + compute full detail (once) --------------------------
if not Path(INJ).exists():
    print("[inject] copying + applying modify_db.sql ...", flush=True)
    shutil.copy(BASE, INJ)
    c = duckdb.connect(INJ); c.execute("SET memory_limit='8GB'"); c.execute(MODIFY); c.close()

src = duckdb.connect(INJ, read_only=True)
for p in ["SET memory_limit='10GB'","SET threads=6","SET temp_directory='/tmp/ddb_bp'","SET preserve_insertion_order=false"]:
    src.execute(p)
t0=time.time()
src.execute("CREATE TEMP TABLE cs AS\n"+WITH+"\nSELECT * FROM cross_sales")
src.execute("CREATE TEMP TABLE detail AS "+detail_select("cs"))
full = src.execute("SELECT count(*) FROM detail").fetchone()[0]
print(f"[full] detail size = {full:,}  ({time.time()-t0:.0f}s)", flush=True)
grp = src.execute("SELECT sy1,sy2,count(*) FROM detail GROUP BY 1,2 ORDER BY 1,2").fetchall()
ngroups=len(grp)
print(f"[full] {ngroups} groups: "+", ".join(f"{a}->{b}:{n:,}" for a,b,n in grp), flush=True)
print(f"[full] trend:\n"+src.execute(TREND_ON_DETAIL.format(T='detail')).df().to_string(index=False), flush=True)

# ---- per ratio: stratified sample -> back-project -> verify ---------------------
for r in RATIOS:
    K = max(1, round(r*full/ngroups))
    src.execute("DROP TABLE IF EXISTS sp")
    src.execute(f"""CREATE TEMP TABLE sp AS
      SELECT row_number() OVER () AS pid, * EXCLUDE(rn,item_sk) FROM (
        SELECT *, row_number() OVER (PARTITION BY sy1,sy2 ORDER BY random()) rn FROM detail
      ) WHERE rn <= {K}""")
    sp_df = src.execute("SELECT * FROM sp").df()
    nsamp=len(sp_df)

    db = duckdb.connect()  # fresh in-memory sample DB
    db.execute("SET temp_directory='/tmp/ddb_bp'")
    db.register("sp_v", sp_df); db.execute("CREATE TABLE sp AS SELECT * FROM sp_v")
    db.execute(f"""CREATE TABLE groups AS
      SELECT 2*pid gid,pid,product_name,store_name,store_zip,
             b1n bn,b1s bs,b1c bc,b1z bz, c1n cn,c1s cs,c1c cc,c1z cz,
             sy1 syear,fsy1 fsyear,s2y1 s2year,cnt1 cnt,s1_1 s1 FROM sp
      UNION ALL
      SELECT 2*pid+1,pid,product_name,store_name,store_zip,
             b2n,b2s,b2c,b2z, c2n,c2s,c2c,c2z, sy2,fsy2,s2y2,cnt2,s1_2 FROM sp""")
    # base tables (minimal columns trend.sql references)
    db.execute("CREATE TABLE item AS SELECT DISTINCT pid i_item_sk, product_name i_product_name FROM groups")
    db.execute("CREATE TABLE store AS SELECT DISTINCT pid s_store_sk, store_name s_store_name, store_zip s_zip FROM groups")
    db.execute("""CREATE TABLE customer_address AS
      SELECT gid*10+1 ca_address_sk,bn ca_street_number,bs ca_street_name,bc ca_city,bz ca_zip FROM groups
      UNION ALL SELECT gid*10+2,cn,cs,cc,cz FROM groups""")
    db.execute("""CREATE TABLE date_dim AS
      SELECT gid*10+1 d_date_sk, syear d_year FROM groups
      UNION ALL SELECT gid*10+2, fsyear FROM groups
      UNION ALL SELECT gid*10+3, s2year FROM groups""")
    db.execute("""CREATE TABLE customer AS
      SELECT gid c_customer_sk, gid*10+2 c_current_cdemo_sk, gid*10+2 c_current_hdemo_sk,
             gid*10+2 c_current_addr_sk, gid*10+2 c_first_sales_date_sk, gid*10+3 c_first_shipto_date_sk FROM groups""")
    db.execute("""CREATE TABLE customer_demographics AS
      SELECT gid*10+1 cd_demo_sk, 'S' cd_marital_status FROM groups
      UNION ALL SELECT gid*10+2, 'M' FROM groups""")
    db.execute("""CREATE TABLE household_demographics AS
      SELECT gid*10+1 hd_demo_sk, gid*10+1 hd_income_band_sk FROM groups
      UNION ALL SELECT gid*10+2, gid*10+2 FROM groups""")
    db.execute("""CREATE TABLE income_band AS
      SELECT gid*10+1 ib_income_band_sk FROM groups UNION ALL SELECT gid*10+2 FROM groups""")
    db.execute("CREATE TABLE promotion AS SELECT gid p_promo_sk FROM groups")
    db.execute("CREATE TABLE catalog_sales AS SELECT DISTINCT pid cs_item_sk, pid cs_order_number, 10.0 cs_ext_list_price FROM groups")
    db.execute("CREATE TABLE catalog_returns AS SELECT DISTINCT pid cr_item_sk, pid cr_order_number, 0.0 cr_refunded_cash, 0.0 cr_reversed_charge, 0.0 cr_store_credit FROM groups")
    mc = db.execute("SELECT max(cnt) FROM groups").fetchone()[0]
    db.execute(f"CREATE TABLE nums AS SELECT * FROM range(1,{int(mc)+1}) t(k)")
    db.execute("""CREATE TABLE store_sales AS
      SELECT pid ss_item_sk, pid ss_store_sk, gid*10+1 ss_sold_date_sk, gid ss_customer_sk,
             gid*10+1 ss_cdemo_sk, gid*10+1 ss_hdemo_sk, gid*10+1 ss_addr_sk, gid ss_promo_sk,
             row_number() OVER () ss_ticket_number,
             CASE WHEN n.k=1 THEN s1 ELSE 0.0 END ss_wholesale_cost
      FROM groups g JOIN nums n ON n.k <= g.cnt""")
    db.execute("CREATE TABLE store_returns AS SELECT ss_item_sk sr_item_sk, ss_ticket_number sr_ticket_number FROM store_sales")

    # reconstruct detail + trend from the synthesized base tables (via trend.sql's CTEs)
    db.execute("CREATE TABLE cs AS\n"+WITH+"\nSELECT * FROM cross_sales")
    db.execute("CREATE TABLE recon AS "+detail_select("cs"))
    rsize = db.execute("SELECT count(*) FROM recon").fetchone()[0]
    # multiset equality on value columns (both directions)
    d1 = db.execute(f"SELECT count(*) FROM (SELECT {VALCOLS} FROM recon EXCEPT ALL SELECT {VALCOLS} FROM sp)").fetchone()[0]
    d2 = db.execute(f"SELECT count(*) FROM (SELECT {VALCOLS} FROM sp EXCEPT ALL SELECT {VALCOLS} FROM recon)").fetchone()[0]
    exact = (rsize==nsamp and d1==0 and d2==0)
    print(f"\n===== ratio {r:g}: K={K}/group, sampled={nsamp:,} rows =====", flush=True)
    print(f"  reconstructed detail rows = {rsize:,} ; multiset diff recon-sp={d1}, sp-recon={d2}  -> EXACT MATCH: {exact}", flush=True)
    print(f"  sampled-detail trend:\n"+src.execute(TREND_ON_DETAIL.format(T='sp').replace('sy1','sy1')).df().to_string(index=False), flush=True)
    print(f"  reconstructed-DB trend:\n"+db.execute(TREND_ON_DETAIL.format(T='recon')).df().to_string(index=False), flush=True)
    db.close()

src.close(); print("\n[done]", flush=True)
