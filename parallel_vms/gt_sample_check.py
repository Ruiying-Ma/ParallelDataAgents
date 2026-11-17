#!/usr/bin/env python3
"""Ground-truth check on a task's loop samples (run ON the task's worker).

For every sample replica of one (task, sf) -- small S1..S5 and large L1..L5 -- the
task's ground truth is evaluated

  * raw: on the sample as-is;
  * sub: the way ``con.loop`` reads it (wrap_pool_pertable ``_pertable.py``): the
    row-level prefix is materialized, REPLACED by ``USING SAMPLE reservoir(N ROWS)``
    (N = the (task, sf) loop sub-sample from tasks/runner.py: small / large), and the
    final aggregation runs on that draw -- ``--draws`` independent draws;

and compared with the task's FULL-DATA pass bar (the verdict criteria used for
results_main). The full DB itself is evaluated once as the reference.

Read-only connections + TEMP tables only (no cache file is modified; size+mtime of
every input are fingerprinted before and after). Failures never abort: every
check is one TSV row (``--out``), and a summary of the failures is printed.

    python gt_sample_check.py --task gender_spending_pattern --sf 40 --out x.tsv
"""
from __future__ import annotations

import argparse
import glob
import os
import re
import sys
import time
from pathlib import Path

import duckdb

R = Path.home() / "ParallelAgents"
sys.path.insert(0, str(R / "tasks"))


def _subsample_sizes(task, sf):
    import runner  # noqa: E402  (tasks/runner.py)
    return runner._loop_subsample(task, sf)


# ── per-task ground truth ──────────────────────────────────────────────────────
# Each entry: prefix(con)  -> builds the row-level TEMP table ``_prefix`` (the
#                             relation the loop would sub-sample),
#             final(con)   -> computes the metric dict from ``_prefix``,
#             passes(m)    -> bool (full-data bar),
#             samples(dir) -> [(tier, replica_label, path)].

def _strip(sql):
    return re.sub(r"--[^\n]*", "", sql)


# gender_spending_pattern: ground_truth_metrics.sql = item_binary; all_sales; diff
def _gsp_stmts():
    sql = _strip((R / "tasks/gender_spending_pattern/ground_truth_metrics.sql").read_text())
    parts = [s.strip() for s in sql.split(";") if s.strip()]
    assert len(parts) == 3, len(parts)
    return parts


def gsp_prefix(con):
    item_binary, all_sales, _ = _gsp_stmts()
    con.execute(item_binary)
    con.execute(all_sales.replace("TEMP TABLE all_sales", "TEMP TABLE _prefix"))


def gsp_final(con):
    q = """WITH dist AS (
             SELECT channel_online, item_price_high,
               100.0 * SUM(net_paid) FILTER (WHERE gender='F')
                     / (SELECT SUM(net_paid) FROM _prefix WHERE gender='F') AS f,
               100.0 * SUM(net_paid) FILTER (WHERE gender='M')
                     / (SELECT SUM(net_paid) FROM _prefix WHERE gender='M') AS m
             FROM _prefix GROUP BY ALL)
           SELECT AVG(ABS(coalesce(f,0) - coalesce(m,0))), count(*) FROM dist"""
    avg_diff, n_groups = con.execute(q).fetchone()
    return {"avg_diff": avg_diff, "n_groups": n_groups}


def gsp_passes(m):
    return m["avg_diff"] is not None and m["avg_diff"] > 47 and m["n_groups"] == 4


def pertable_samples(cdir):
    out = []
    for tier, key in (("small", "pertable100k"), ("large", "pertable1m")):
        prim = cdir / f"db.sample.{key}.duckdb"
        if not prim.exists():
            prim = cdir / f"db.sample.{key}.rep0.duckdb"
        out.append((tier, "rep0", prim))
        for i in range(1, 5):
            out.append((tier, f"rep{i}", cdir / f"db.sample.{key}.rep{i}.duckdb"))
    return out


def seeded_samples(small_n, large_n):
    """Seeded FK samples (tasks/<task>/_sample_db.py): primary
    db.sample[.large].duckdb__r1_min<n>_max<n> + samples_var/<key>.rep<i>.seed<i>."""
    def f(cdir):
        out = []
        for tier, key in (("small", f"db.sample.duckdb__r1_min{small_n}_max{small_n}"),
                          ("large", f"db.sample.large.duckdb__r1_min{large_n}_max{large_n}")):
            out.append((tier, "rep0", cdir / key))
            for i in range(1, 5):
                out.append((tier, f"rep{i}", cdir / "samples_var" / f"{key}.rep{i}.seed{i}"))
        return out
    return f


# fd_hard: ground_truth.sql = determinant (row level) -> per_group -> violating_groups
def _fd_sql():
    sql = _strip((R / "tasks/fd_hard/ground_truth.sql").read_text())
    det = sql.split("WITH determinant AS (", 1)[1].split("),\nper_group AS", 1)[0]
    return det


def fd_prefix(con):
    con.execute(f"CREATE OR REPLACE TEMP TABLE _prefix AS {_fd_sql()}")


def fd_final(con):
    groups, viol, mx = con.execute(
        """SELECT count(*), count(*) FILTER (WHERE n > 1), max(n) FROM (
             SELECT count(DISTINCT ss_visit_segment) n FROM _prefix
             GROUP BY c_birth_country, d_day_name, i_size)""").fetchone()
    return {"violating_groups": viol, "determinant_groups": groups, "max_segments": mx}


def fd_passes(m):
    return m["violating_groups"] == 0 and m["determinant_groups"] > 0


# habitual_returner_discovery_v2: the 4-event chain (habitual_returner_label.sql's
# ``habitual`` CTE) vs the injected labels. The loop's unit is a customer: the
# prefix is one row per labelled customer (label, chain matched on the sample), and
# the sub-sample draws customers (the chain is evaluated on the sample first).
def hr_prefix(con, task="habitual_returner_discovery_v2"):
    sql = (R / f"tasks/{task}/habitual_returner_label.sql").read_text()
    hab = sql.split("WITH habitual AS (")[1].split(")\n\nSELECT")[0]
    con.execute(f"""CREATE OR REPLACE TEMP TABLE _prefix AS
        WITH habitual AS ({hab})
        SELECT l.customer_sk, l.habitual_returner AS label,
               (h.customer_sk IS NOT NULL)::INT AS matched
        FROM habitual_returner_labels l LEFT JOIN habitual h USING (customer_sk)""")


def hr_final(con):
    pos, m, mp = con.execute("""SELECT sum(label), sum(matched), sum(label * matched)
                                FROM _prefix""").fetchone()
    return {"coverage": (mp / pos) if pos else None, "purity": (mp / m) if m else None,
            "positives": pos}


def hr_passes(m):
    return m["coverage"] == 1.0 and m["purity"] == 1.0


# trend_diagnosis_a: trend.sql's row-level ``sales`` (+ channel, item price, the GT
# cause flag) is the prefix; F / S / C = trend / cause subgroup / complement, scored
# by metric.sql. The item-price median is the sample's item table (as trend_subgroup.sql).
def td_prefix(con):
    tdir = R / "tasks/trend_diagnosis_a"
    trend = (tdir / "trend.sql").read_text()
    head = trend.split("\nsales AS")[0].rstrip().rstrip(",")
    con.execute(f"""CREATE OR REPLACE TEMP TABLE _prefix AS
        {head}
        SELECT d.d_year AS year, s.net_paid,
               (i.i_current_price >= (SELECT PERCENTILE_CONT(0.5) WITHIN GROUP
                                       (ORDER BY i_current_price) FROM item))
                 <> (s.channel <> 'store') AS cause
        FROM all_sales s
        JOIN date_dim d ON s.sold_date_sk = d.d_date_sk
        JOIN item i ON s.item_sk = i.i_item_sk
        LEFT JOIN customer_demographics cd ON s.cdemo_sk = cd.cd_demo_sk
        LEFT JOIN household_demographics hd ON s.hdemo_sk = hd.hd_demo_sk
        LEFT JOIN promotion p ON s.promo_sk = p.p_promo_sk
        WHERE d.d_year BETWEEN 1998 AND 2002 AND s.net_paid IS NOT NULL""")


def td_final(con):
    def trend(where):
        return f"""WITH yearly AS (SELECT year, avg(net_paid) AS avg_net_paid, count(*) AS n_sales
                                   FROM _prefix {where} GROUP BY year)
                   SELECT y1.year AS year1, y2.year AS year2, y1.avg_net_paid AS avg_net_paid_year1,
                          y2.avg_net_paid AS avg_net_paid_year2, y1.n_sales AS n_sales
                   FROM yearly y1 JOIN yearly y2 ON y2.year = y1.year + 1"""
    for k, w in (("F", ""), ("S", "WHERE cause"), ("C", "WHERE NOT cause")):
        con.execute(f"CREATE OR REPLACE TEMP TABLE {k} AS {trend(w)}")
    metric = _strip((R / "tasks/trend_diagnosis_a/metric.sql").read_text()).strip().rstrip(";")
    ep, cc = con.execute(metric).fetchone()
    return {"explanatory_power": ep, "concentration": cc}


def td_passes(m):
    return (m["explanatory_power"] is not None and m["concentration"] is not None
            and m["explanatory_power"] >= 0.75 and m["concentration"] >= 2.2)


TASKS = {
    "gender_spending_pattern": dict(prefix=gsp_prefix, final=gsp_final, passes=gsp_passes,
                                    samples=pertable_samples,
                                    bar="avg_diff > 47 and n_groups == 4"),
    "fd_hard": dict(prefix=fd_prefix, final=fd_final, passes=fd_passes,
                    samples=seeded_samples(100000, 1000000),
                    bar="GT FD {c_birth_country, d_day_name, i_size} -> ss_visit_segment: 0 violating groups"),
    "habitual_returner_discovery_v2": dict(prefix=hr_prefix, final=hr_final, passes=hr_passes,
                                           samples=seeded_samples(5000, 50000),
                                           bar="4-event chain vs labels: coverage = purity = 1.0"),
    # hr_v2_v1: its own 3-event chain (sr -> ws within 10 days -> wr); default sizes = sf10's.
    "habitual_returner_discovery_v2_v1": dict(
        prefix=lambda con: hr_prefix(con, "habitual_returner_discovery_v2_v1"),
        final=hr_final, samples=seeded_samples(5000, 50000),
        # bar relaxed 2026-10-31 (user): coverage >= 0.99 (sf40 samples miss 1 of ~3.1k positives
        # through split web orders), purity = 1.0
        passes=lambda m: m["coverage"] is not None and m["coverage"] >= 0.99 and m["purity"] == 1.0,
        bar="3-event chain (sr -> ws <=10d -> wr) vs labels: coverage >= 0.99, purity = 1.0"),
    "trend_diagnosis_a": dict(prefix=td_prefix, final=td_final, passes=td_passes,
                              samples=seeded_samples(5000, 10000),
                              bar="explanatory_power >= 0.75 and concentration >= 2.2"),
}


# ── driver ─────────────────────────────────────────────────────────────────────
def _fp(paths):
    return {str(p): (p.stat().st_size, p.stat().st_mtime) for p in paths if p.exists()}


def evaluate(path, spec, n_sub, threads, mem):
    con = duckdb.connect(str(path), read_only=True)
    con.execute(f"SET threads={threads}; SET memory_limit='{mem}'; "
                f"SET temp_directory='/tmp/gt_sample_check_spill'")
    t = time.time()
    spec["prefix"](con)
    n_prefix = con.execute("SELECT count(*) FROM _prefix").fetchone()[0]
    if n_sub is not None:
        con.execute(f"CREATE OR REPLACE TEMP TABLE _prefix AS SELECT * FROM _prefix "
                    f"USING SAMPLE reservoir({int(n_sub)} ROWS)")
    n_used = con.execute("SELECT count(*) FROM _prefix").fetchone()[0]
    m = spec["final"](con)
    con.close()
    return m, n_prefix, n_used, time.time() - t


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--task", required=True, choices=sorted(TASKS))
    ap.add_argument("--sf", required=True)
    ap.add_argument("--draws", type=int, default=3)
    ap.add_argument("--out", required=True)
    ap.add_argument("--no-full", action="store_true", help="skip the full-DB reference")
    ap.add_argument("--small-n", type=int, default=None, help="override the seeded small-sample size")
    ap.add_argument("--large-n", type=int, default=None, help="override the seeded large-sample size")
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--mem", default="20GB")
    a = ap.parse_args()
    os.makedirs("/tmp/gt_sample_check_spill", exist_ok=True)
    spec = TASKS[a.task]
    cdir = Path.home() / "db_cache" / a.task / f"sf{a.sf}"
    n_small, n_large = _subsample_sizes(a.task, a.sf)
    samples = (seeded_samples(a.small_n, a.large_n) if a.small_n and a.large_n else spec["samples"])(cdir)
    full = cdir / "db.duckdb"
    fp0 = _fp([full] + [p for _, _, p in samples])
    rows = []

    def record(tier, rep, mode, draw, path, n_sub):
        if not Path(path).exists():
            rows.append([a.task, a.sf, tier, rep, mode, draw, "", "", "", "MISSING", "", str(path)])
            print(f"[MISSING] {tier} {rep} {path}", flush=True)
            return
        try:
            m, n_pre, n_used, dt = evaluate(path, spec, n_sub, a.threads, a.mem)
            ok = spec["passes"](m)
            met = " ".join(f"{k}={v:.4f}" if isinstance(v, float) else f"{k}={v}" for k, v in m.items())
            rows.append([a.task, a.sf, tier, rep, mode, draw, n_pre, n_used, met,
                         "PASS" if ok else "FAIL", f"{dt:.1f}", Path(path).name])
            print(f"[{'PASS' if ok else 'FAIL'}] sf{a.sf} {tier:5s} {rep} {mode:4s} d{draw} "
                  f"prefix={n_pre:,} used={n_used:,} {met} ({dt:.1f}s)", flush=True)
        except Exception as e:  # never abort the sweep
            rows.append([a.task, a.sf, tier, rep, mode, draw, "", "", f"{type(e).__name__}: {e}"[:300],
                         "ERROR", "", Path(path).name])
            print(f"[ERROR] {tier} {rep} {mode} d{draw}: {type(e).__name__}: {e}", flush=True)

    print(f"== {a.task} sf{a.sf}: bar [{spec['bar']}], loop sub-sample small={n_small:,} "
          f"large={n_large:,}, {a.draws} draws; duckdb {duckdb.__version__}", flush=True)
    if not a.no_full:
        record("full", "-", "raw", 0, full, None)
    for tier, rep, path in samples:
        record(tier, rep, "raw", 0, path, None)
        for d in range(1, a.draws + 1):
            record(tier, rep, "sub", d, path, n_small if tier == "small" else n_large)

    fp1 = _fp([full] + [p for _, _, p in samples])
    unchanged = fp0 == fp1
    hdr = ["task", "sf", "tier", "replica", "mode", "draw", "prefix_rows", "rows_used",
           "metric", "result", "secs", "file"]
    new = not Path(a.out).exists()
    with open(a.out, "a") as f:
        if new:
            f.write("\t".join(hdr) + "\n")
        for r in rows:
            f.write("\t".join(str(x) for x in r) + "\n")
    bad = [r for r in rows if r[9] != "PASS"]
    print(f"== {a.task} sf{a.sf}: {len(rows) - len(bad)}/{len(rows)} PASS; "
          f"caches unchanged: {'yes' if unchanged else 'NO'}", flush=True)
    for r in bad:
        print("   NOT PASS:", "\t".join(str(x) for x in r), flush=True)
    sys.exit(0 if unchanged else 3)


if __name__ == "__main__":
    main()
