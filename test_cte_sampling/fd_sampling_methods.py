#!/usr/bin/env python3
"""Compare sampling methods for fd_hard (sf10) -- harness-only experiment.

The FD under test: X -> ss_visit_segment over
    store_sales LEFT JOIN <its parents> (+ hd -> income_band) LEFT JOIN store_returns (on its PK).
A sample is SOUND for this query shape iff every joined row of the sample equals a
joined row of the full data (sample join = subset of full join): then an FD that
holds on the full data holds on the sample.

Methods (each at the small 0.01/1k/50k and large 0.1/10k/500k per-table rule):
  naive   per-table rule on every table, NO FK closure (control: should be unsound)
  m0      the current sampler: common.build_sample_db (per-table rule + parent closure);
          store_returns sampled independently
  m1      method 1: per-table rule on store_sales; keep every parent row its keys reference
          (transitively) and every store_returns row of a sampled sale; other tables:
          per-table rule; then parent closure
  m2      method 2 (literal): per-table rule on each direct parent's PK; store_sales keeps
          rows whose every non-NULL FK is sampled (AND); store_returns of kept sales;
          parent closure
  m2c     method 2, calibrated: the 6 large parents (date, time, item, customer, cdemo,
          addr) Bernoulli-sampled at one rate p chosen so ~50k / 500k sales survive;
          hd / store / promotion kept whole

Usage:  python fd_sampling_methods.py build|eval|all [--methods m0,m1,...]
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sys
import time
from pathlib import Path

import duckdb

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "tasks"))
import _sample_db_common as common  # noqa: E402

FULL = Path.home() / "db_cache" / "fd_hard" / "sf10" / "db.duckdb"
OUT = Path(os.environ.get("FDSAMP_OUT", "/tmp/fdsamp"))
SETTINGS = {"S": (0.01, 1_000, 50_000), "L": (0.1, 10_000, 500_000)}
SEED = 7
SS_FK = {  # store_sales fk -> (parent, pk)
    "ss_sold_date_sk": ("date_dim", "d_date_sk"), "ss_sold_time_sk": ("time_dim", "t_time_sk"),
    "ss_item_sk": ("item", "i_item_sk"), "ss_customer_sk": ("customer", "c_customer_sk"),
    "ss_cdemo_sk": ("customer_demographics", "cd_demo_sk"),
    "ss_hdemo_sk": ("household_demographics", "hd_demo_sk"),
    "ss_addr_sk": ("customer_address", "ca_address_sk"), "ss_store_sk": ("store", "s_store_sk"),
    "ss_promo_sk": ("promotion", "p_promo_sk"),
}
LARGE_PARENTS = ["date_dim", "time_dim", "item", "customer", "customer_demographics", "customer_address"]
REACHABLE = set(p for p, _ in SS_FK.values()) | {"income_band", "store_returns", "reason"}


def log(m):
    print(f"[{time.strftime('%H:%M:%S')}] {m}", flush=True)


def tables(con, db):
    return [r[0] for r in con.execute(
        f"SELECT table_name FROM duckdb_tables() WHERE database_name='{db}' AND schema_name='main' "
        "ORDER BY 1").fetchall()]


def rule_sql(con, t, ratio, mn, mx, seed=SEED):
    """The per-table rule of _sample_db_common (copy / reservoir min / Bernoulli / reservoir max)."""
    n = con.execute(f'SELECT count(*) FROM src.main."{t}"').fetchone()[0]
    if n <= mn:
        return f'SELECT * FROM src.main."{t}"'
    if n * ratio < mn:
        return f'SELECT * FROM src.main."{t}" USING SAMPLE reservoir({mn} ROWS) REPEATABLE ({seed})'
    if n * ratio < mx:
        return f'SELECT * FROM src.main."{t}" WHERE hash(rowid + {seed}) % 1000000 < {int(ratio * 1e6)}'
    return f'SELECT * FROM src.main."{t}" USING SAMPLE reservoir({mx} ROWS) REPEATABLE ({seed})'


def open_out(path):
    for p in (path, Path(str(path) + ".wal")):
        if p.exists():
            p.unlink()
    con = duckdb.connect(str(path))
    con.execute("SET threads = 4; SET memory_limit = '20GB'; SET preserve_insertion_order = false")
    con.execute(f"ATTACH '{FULL}' AS src (READ_ONLY)")
    return con


SR_OF_SS = ('SELECT sr.* FROM src.main.store_returns sr WHERE EXISTS (SELECT 1 FROM main.store_sales ss '
            'WHERE ss.ss_ticket_number = sr.sr_ticket_number AND ss.ss_item_sk = sr.sr_item_sk)')


def build(method, setting):
    ratio, mn, mx = SETTINGS[setting]
    out = OUT / f"{method}_{setting}.duckdb"
    t0 = time.time()
    if method == "m0":
        if out.exists():
            out.unlink()
        common.build_sample_db(str(FULL), sample_db=str(out), min_rows=mn, max_rows=mx, sample_ratio=ratio)
        return out, time.time() - t0, {}
    con = open_out(out)
    info = {}
    tl = tables(con, "src")
    if method == "naive":
        for t in tl:
            con.execute(f'CREATE TABLE main."{t}" AS {rule_sql(con, t, ratio, mn, mx)}')
        con.close()
        return out, time.time() - t0, info
    if method == "m1":
        con.execute(f'CREATE TABLE main.store_sales AS {rule_sql(con, "store_sales", ratio, mn, mx)}')
        con.execute(f"CREATE TABLE main.store_returns AS {SR_OF_SS}")
        for t in tl:
            if t in ("store_sales", "store_returns"):
                continue
            sql = (f'SELECT * FROM src.main."{t}" LIMIT 0' if t in REACHABLE
                   else rule_sql(con, t, ratio, mn, mx))
            con.execute(f'CREATE TABLE main."{t}" AS {sql}')
    elif method in ("m2", "m2c"):
        if method == "m2c":
            # p such that E[#sales kept] ~= the setting's store_sales size (mx): every sale
            # survives with prob p^(# of its non-NULL large-parent FKs).
            large_fks = [f for f, (p, _) in SS_FK.items() if p in LARGE_PARENTS]
            nn = "+".join(f"({f} IS NOT NULL)::int" for f in large_fks)
            hist = dict(con.execute(f"SELECT {nn} AS k, count(*) FROM src.main.store_sales GROUP BY 1").fetchall())
            lo, hi = 0.0, 1.0
            for _ in range(60):
                p = (lo + hi) / 2
                e = sum(c * p ** k for k, c in hist.items())
                lo, hi = (p, hi) if e < mx else (lo, p)
            info["p"] = round(p, 4)
            log(f"m2c_{setting}: p = {p:.4f}")
        for fk, (par, pk) in SS_FK.items():
            if method == "m2":
                sql = rule_sql(con, par, ratio, mn, mx)
            elif par in LARGE_PARENTS:
                sql = f'SELECT * FROM src.main."{par}" WHERE hash({pk} + {SEED}) % 1000000 < {int(info["p"] * 1e6)}'
            else:
                sql = f'SELECT * FROM src.main."{par}"'
            con.execute(f'CREATE TABLE main."{par}" AS {sql}')
        cond = " AND ".join(f'(ss.{fk} IS NULL OR ss.{fk} IN (SELECT {pk} FROM main."{par}"))'
                            for fk, (par, pk) in SS_FK.items())
        con.execute(f"CREATE TABLE main.store_sales AS SELECT ss.* FROM src.main.store_sales ss WHERE {cond}")
        con.execute(f"CREATE TABLE main.store_returns AS {SR_OF_SS}")
        done = set(p for p, _ in SS_FK.values()) | {"store_sales", "store_returns"}
        for t in tl:
            if t in done:
                continue
            sql = (f'SELECT * FROM src.main."{t}" LIMIT 0' if t in REACHABLE
                   else rule_sql(con, t, ratio, mn, mx))
            con.execute(f'CREATE TABLE main."{t}" AS {sql}')
    con.close()
    info["closure_added"] = common.fk_close(str(out), str(FULL))
    return out, time.time() - t0, info


# ── evaluation ────────────────────────────────────────────────────────────────
ALIAS = {"store_sales": "ss", "date_dim": "d", "time_dim": "t", "item": "i", "customer": "c",
         "customer_demographics": "cd", "household_demographics": "hd", "income_band": "ib",
         "customer_address": "ca", "store": "s", "promotion": "p", "store_returns": "sr"}
JOIN = """FROM store_sales ss
LEFT JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
LEFT JOIN time_dim t ON ss.ss_sold_time_sk = t.t_time_sk
LEFT JOIN item i ON ss.ss_item_sk = i.i_item_sk
LEFT JOIN customer c ON ss.ss_customer_sk = c.c_customer_sk
LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk = cd.cd_demo_sk
LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk = hd.hd_demo_sk
LEFT JOIN income_band ib ON hd.hd_income_band_sk = ib.ib_income_band_sk
LEFT JOIN customer_address ca ON ss.ss_addr_sk = ca.ca_address_sk
LEFT JOIN store s ON ss.ss_store_sk = s.s_store_sk
LEFT JOIN promotion p ON ss.ss_promo_sk = p.p_promo_sk
LEFT JOIN store_returns sr ON ss.ss_ticket_number = sr.sr_ticket_number AND ss.ss_item_sk = sr.sr_item_sk"""
GT = ("d_day_name", "i_size", "c_birth_country")


def attributes(con):
    rows = con.execute("SELECT table_name, column_name FROM duckdb_columns() WHERE schema_name='main' "
                       "ORDER BY table_name, column_index").fetchall()
    out = []
    for t, c in rows:
        if t not in ALIAS or c.endswith("_sk") or c.endswith("_id") or c in (
                "ss_ticket_number", "sr_ticket_number", "ss_visit_segment"):
            continue
        out.append((ALIAS[t], c))
    return out


def fd_pass(con, src, combos, batch=60):
    """{combo: holds?} -- combo -> y holds iff #distinct(X) == #distinct(X, y)."""
    res = {}
    for i in range(0, len(combos), batch):
        part = combos[i:i + batch]
        aggs = []
        for k, cb in enumerate(part):
            x = ", ".join(cb)
            aggs.append(f"count(DISTINCT row({x}, 0)) AS a{k}, count(DISTINCT row({x}, y)) AS b{k}")
        r = con.execute(f"SELECT {', '.join(aggs)} FROM {src}").fetchone()
        for k, cb in enumerate(part):
            res[cb] = r[2 * k] == r[2 * k + 1]
    return res


def joined_cols(attrs):
    return ", ".join(f"{a}.{c}" for a, c in attrs) + ", ss.ss_visit_segment AS y"


def evaluate(methods):
    OUT.mkdir(parents=True, exist_ok=True)
    fcon = duckdb.connect(str(FULL), read_only=True)
    fcon.execute("SET threads = 4; SET memory_limit = '20GB'")
    attrs = attributes(fcon)
    names = [c for _, c in attrs]
    singles = [(c,) for c in names]
    pairs = [(a, b) for i, a in enumerate(names) for b in names[i + 1:]]
    near = [tuple(sorted(set(g2) | {c})) for g2 in [(GT[0], GT[1]), (GT[0], GT[2]), (GT[1], GT[2])]
            for c in names if c not in g2]
    near = sorted(set(near)) + [GT, ("d_dow", "i_size", "c_birth_country")]
    log(f"{len(names)} attributes; {len(singles)} singles, {len(pairs)} pairs, {len(near)} near-GT triples")
    results = {}
    for m in methods:
        for st in SETTINGS:
            p = OUT / f"{m}_{st}.duckdb"
            con = duckdb.connect()
            con.execute("SET threads = 4; SET memory_limit = '20GB'")
            con.execute(f"ATTACH '{p}' AS smp (READ_ONLY); USE smp")
            con.execute(f"CREATE TEMP TABLE j AS SELECT {joined_cols(attrs)} {JOIN}")
            t0 = time.time()
            r = {"singles": fd_pass(con, "temp.main.j", singles),
                 "pairs": fd_pass(con, "temp.main.j", pairs),
                 "near": fd_pass(con, "temp.main.j", near)}
            results[(m, st)] = r
            log(f"eval {m}_{st}: {sum(r['pairs'].values())} pairs pass ({time.time()-t0:.0f}s)")
            con.close()
    # full-data truth: all singles + near; pairs only where some sample passes (a pair that
    # fails on a sound sample fails on the full data; unsound samples' passes are included too)
    cand_pairs = sorted({cb for r in results.values() for cb, ok in r["pairs"].items() if ok})
    log(f"full-data check: {len(singles)} singles, {len(near)} near, {len(cand_pairs)} candidate pairs")
    src = f"(SELECT {joined_cols(attrs)} {JOIN})"
    t0 = time.time()
    truth = {"singles": fd_pass(fcon, src, singles, batch=40), "near": fd_pass(fcon, src, near, batch=40),
             "pairs": fd_pass(fcon, src, cand_pairs, batch=40) if cand_pairs else {}}
    log(f"full-data check done ({time.time()-t0:.0f}s)")
    rep = {}
    for (m, st), r in results.items():
        row = {}
        for kind in ("singles", "pairs", "near"):
            tr = truth[kind]
            passed = {cb for cb, ok in r[kind].items() if ok}
            true_fd = {cb for cb, ok in tr.items() if ok}
            row[kind] = {"pass": len(passed), "true": len(true_fd & set(r[kind])),
                         "false_fd": len(passed - true_fd),
                         "missed_true_fd": len(true_fd & set(r[kind]) - passed)}
        row["gt_day_name"] = r["near"][GT]
        row["gt_dow"] = r["near"][("d_dow", "i_size", "c_birth_country")]
        rep[f"{m}_{st}"] = row
    (OUT / "eval.json").write_text(json.dumps(rep, indent=1))
    print(json.dumps(rep, indent=1))


def sizes(methods):
    rep = {}
    for m in methods:
        for st in SETTINGS:
            p = OUT / f"{m}_{st}.duckdb"
            con = duckdb.connect(str(p), read_only=True)
            cnt = {t: con.execute(f'SELECT count(*) FROM "{t}"').fetchone()[0] for t in tables(con, p.stem)}
            con.close()
            rep[f"{m}_{st}"] = {"MB": round(p.stat().st_size / 1e6, 1), "total_rows": sum(cnt.values()),
                                **{k: cnt[k] for k in ("store_sales", "store_returns", "date_dim", "time_dim",
                                                       "item", "customer", "customer_demographics",
                                                       "customer_address", "household_demographics")}}
    (OUT / "sizes.json").write_text(json.dumps(rep, indent=1))
    print(json.dumps(rep, indent=1))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["build", "eval", "sizes", "all"])
    ap.add_argument("--methods", default="naive,m0,m1,m2,m2c")
    a = ap.parse_args()
    ms = a.methods.split(",")
    OUT.mkdir(parents=True, exist_ok=True)
    if a.cmd in ("build", "all"):
        bt = {}
        for m in ms:
            for st in SETTINGS:
                out, dt, info = build(m, st)
                bt[f"{m}_{st}"] = {"build_s": round(dt, 1), **info}
                log(f"built {out.name} in {dt:.0f}s {info}")
        (OUT / "build.json").write_text(json.dumps(bt, indent=1, default=str))
    if a.cmd in ("sizes", "build", "all"):
        sizes(ms)
    if a.cmd in ("eval", "all"):
        evaluate(ms)


if __name__ == "__main__":
    main()
