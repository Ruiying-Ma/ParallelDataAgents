#!/usr/bin/env python3
"""Measure the real overheads behind parallel_setup_cost / parallel_tuple_cost
(run ON a worker, PostgreSQL running, data WARM so only CPU/IPC is measured):

  python3 calibrate_parallel.py <dbname> <port>

1. setup: SELECT ss_item_sk FROM store_sales LIMIT 1 (~no work), serial vs
   forced parallel with N = 1..4 workers (leader not participating), 50
   repetitions, medians -> extra time of launching + shutting down N workers.
2. per-row transfer: `store_sales`, warm;
     partial: SELECT count(ss_item_sk) FROM store_sales
              (partial aggregation: each worker sends 1 row through the Gather)
     funnel : SELECT count(x) FROM (SELECT ss_item_sk x FROM store_sales OFFSET 0) s
              (OFFSET 0 keeps the subquery's rows above the Gather: every row is
               sent to the leader)
   both parallel (4 workers, leader not participating) and serial; per-row
   transfer = ((funnel_par - partial_par) - (funnel_ser - partial_ser)) / rows.
3. reference: serial warm count(*) on store_sales, measured time / the planner's
   estimated total cost -> time per planner cost unit (warm).
Runs as `duckloop`, read-only.
"""
import os, statistics, sys, time
import psycopg

db, port = sys.argv[1], int(sys.argv[2])
con = psycopg.connect(host="localhost", port=port, user="duckloop", dbname=db,
                      passfile=os.path.expanduser("~/pg_cache/.pgpass_duckloop"),
                      options="-c default_transaction_read_only=on -c jit=off", autocommit=True,
                      prepare_threshold=None)   # no server-side prepare: plans follow SET changes
S = lambda q: con.execute(q)

def timed(q, reps):
    ts = []
    for _ in range(reps):
        t = time.perf_counter(); con.execute(q).fetchall(); ts.append(time.perf_counter() - t)
    return statistics.median(ts)

def plan_workers(q):
    txt = "\n".join(r[0] for r in con.execute("EXPLAIN (ANALYZE) " + q).fetchall())
    return [l.strip() for l in txt.splitlines() if "Workers Launched" in l or "Gather" in l][:2]

def serial():
    S("SET max_parallel_workers_per_gather = 0")

def parallel(n):
    S(f"SET max_parallel_workers_per_gather = {n}")
    S("SET parallel_setup_cost = 0"); S("SET parallel_tuple_cost = 0")
    S("SET min_parallel_table_scan_size = 0"); S("SET parallel_leader_participation = off")
    if n == 1:
        S("SET debug_parallel_query = on")   # cost-based planning never picks 1 worker here

def reset():
    for g in ("max_parallel_workers_per_gather", "parallel_setup_cost", "parallel_tuple_cost",
              "min_parallel_table_scan_size", "parallel_leader_participation", "debug_parallel_query"):
        S(f"RESET {g}")

# ---- 1. setup: LIMIT 1 does ~no work, so parallel - serial = launch + shutdown of N workers ----
q_tiny = "SELECT ss_item_sk FROM store_sales LIMIT 1"
reset(); serial(); timed(q_tiny, 20); t_ser = timed(q_tiny, 50)
print(f"[setup] LIMIT 1 serial: {t_ser * 1e3:.3f} ms")
setup = {}
for n in (1, 2, 3, 4):
    reset(); parallel(n); timed(q_tiny, 5)
    t = timed(q_tiny, 50); setup[n] = t - t_ser
    print(f"[setup] {n} worker(s): {t * 1e3:.3f} ms  -> overhead {setup[n] * 1e3:.3f} ms   {plan_workers(q_tiny)}")

# ---- 2. per-row transfer ----
rows = con.execute("SELECT count(*) FROM store_sales").fetchone()[0]   # also warms the table
con.execute("SELECT count(*) FROM store_sales").fetchone()
q_part = "SELECT count(ss_item_sk) FROM store_sales"
q_fun = "SELECT count(x) FROM (SELECT ss_item_sk AS x FROM store_sales OFFSET 0) s"
reset(); serial()
ps, fs = timed(q_part, 5), timed(q_fun, 5)
reset(); parallel(4)
pp, fp = timed(q_part, 5), timed(q_fun, 5)
print(f"[transfer] rows = {rows:,}")
print(f"[transfer] serial  : partial {ps:.2f} s, funnel {fs:.2f} s")
print(f"[transfer] parallel: partial {pp:.2f} s, funnel {fp:.2f} s   partial plan {plan_workers(q_part)}  funnel plan {plan_workers(q_fun)}")
t_row = ((fp - pp) - (fs - ps)) / rows
print(f"[transfer] per-row Gather transfer = {t_row * 1e9:.1f} ns")

# ---- 3. reference: serial per-row scan cost ----
# planner's own estimate for the same serial query -> time per planner cost unit (warm)
reset(); serial()
q_ref = "SELECT count(*) FROM store_sales"
t_ref = timed(q_ref, 5)
c_ref = con.execute("EXPLAIN (FORMAT JSON) " + q_ref).fetchone()[0][0]["Plan"]["Total Cost"]
unit = t_ref / c_ref
print(f"[reference] serial warm count(*): {t_ref:.2f} s, planner cost {c_ref:,.0f} "
      f"-> {unit * 1e9:.1f} ns per cost unit ({t_ref / rows * 1e9:.1f} ns/row)")

SEQ_PAGE_COLD_US = 116.5   # measured: cold sequential 8 kB page on worker-5's pd-standard disk
print("\n==> calibrated values (setup per N workers)")
print(f"   (a) unit = cold HDD sequential page ({SEQ_PAGE_COLD_US} us):")
print("       parallel_setup_cost = " + ", ".join(f"N={n}: {setup[n] * 1e6 / SEQ_PAGE_COLD_US:.1f}" for n in setup))
print(f"       parallel_tuple_cost = {t_row * 1e6 / SEQ_PAGE_COLD_US:.6f}")
print(f"   (b) unit = warm planner cost unit ({unit * 1e9:.1f} ns):")
print("       parallel_setup_cost = " + ", ".join(f"N={n}: {setup[n] / unit:.0f}" for n in setup))
print(f"       parallel_tuple_cost = {t_row / unit:.4f}")
reset(); con.close()
