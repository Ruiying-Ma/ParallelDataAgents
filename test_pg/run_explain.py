#!/usr/bin/env python3
"""One measurement of a query file against one tier database (run ON a worker).

  python3 run_explain.py <mode> <dbname> <sql_file> [--port 5432] [--options '-c ...']

mode = plain   : execute the query as-is (like validate_final.py) and time it
       explain : EXPLAIN (ANALYZE, BUFFERS) -- prints the text plan and saves the
                 JSON plan next to the output (operator-level breakdown)

Connects as the `duckloop` role (read-only on the tier databases), session
read-only. The caller makes each run cold (stop PG, drop OS cache, start PG).
"""
import argparse, json, os, time
import psycopg

ap = argparse.ArgumentParser()
ap.add_argument("mode", choices=["plain", "explain"])
ap.add_argument("dbname")
ap.add_argument("sql_file")
ap.add_argument("--port", type=int, default=5432)
ap.add_argument("--options", default="-c work_mem=512MB -c max_parallel_workers_per_gather=2")
ap.add_argument("--json-out", default=None)
a = ap.parse_args()

sql = open(a.sql_file).read().strip().rstrip(";")
t_conn = time.perf_counter()
con = psycopg.connect(host="localhost", port=a.port, user="duckloop", dbname=a.dbname,
                      passfile=os.path.expanduser("~/pg_cache/.pgpass_duckloop"),
                      options=a.options + " -c default_transaction_read_only=on", autocommit=True)
connect_s = time.perf_counter() - t_conn
t_show = time.perf_counter()
settings = {k: con.execute(f"SHOW {k}").fetchone()[0]
            for k in ("work_mem", "max_parallel_workers_per_gather", "jit")}
show_s = time.perf_counter() - t_show
print(f"== {a.mode} on {a.dbname} (port {a.port}) settings={settings}")
print(f"   connect={connect_s:.3f}s  show_settings={show_s:.3f}s")
t = time.perf_counter()
if a.mode == "plain":
    cur = con.execute(sql)          # returns once the server has sent the result
    t_exec = time.perf_counter()
    row = cur.fetchone()
    t_end = time.perf_counter()
    print(f"result={row}  wall={t_end - t:.2f}s  (execute={t_exec - t:.3f}s fetch={t_end - t_exec:.4f}s)")
else:
    plan = con.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql).fetchone()[0]
    wall = time.perf_counter() - t
    if a.json_out:
        json.dump(plan, open(a.json_out, "w"), indent=1)
    print(f"wall={wall:.2f}s  execution={plan[0]['Execution Time'] / 1000:.2f}s  "
          f"planning={plan[0]['Planning Time'] / 1000:.3f}s")
con.close()
