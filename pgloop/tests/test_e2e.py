#!/usr/bin/env python3
"""End-to-end test of pgloop through the real ``import psycopg`` shim.

Needs a local test PostgreSQL with the tiers built by ``build_test_tiers.py``
and this env (example):

    PGHOST=localhost PGPORT=55433 PGUSER=postgres
    DUCKLOOP_PG_SMALL=t1_s1,t1_s2,t1_s3 DUCKLOOP_PG_LARGE=t1_l1,t1_l2
    DUCKLOOP_PG_FULL=tpcds1 DUCKLOOP_PG_SIDECAR_DIR=<dir> DUCKLOOP_PG_SUBSAMPLE=1000,10000
    PYTHONPATH=<dir holding pgloop/ + sitecustomize.py>:<psycopg/pglast>

Every [Y/N] prompt is answered yes. Exits non-zero on the first failure.
"""
from __future__ import annotations

import io
import os
import sys
from contextlib import redirect_stdout

import psycopg          # -> pgloop, via sitecustomize

assert getattr(psycopg, "_IS_PGLOOP_WRAPPER", False), "shim not active"
import pgloop._exec as _exec      # noqa: E402
import pgloop._passes as _passes  # noqa: E402

PROMPTS = []


def _yes(q):
    PROMPTS.append(q)
    return True


_exec._ask_proceed = _yes
_passes._ask_proceed = _yes


def run(label, fn):
    buf = io.StringIO()
    with redirect_stdout(buf):
        out = fn()
    text = buf.getvalue()
    print(f"\n######## {label}\n{text[-2500:]}")
    return out, text


def scratch_schemas(conn):
    return [r[0] for r in conn.execute(
        "SELECT nspname FROM pg_namespace WHERE nspname LIKE 'duckloop\\_scratch\\_%'"
    ).fetchall()]


def main():
    # the budget is set the usual PostgreSQL way (libpq options / SET), and a
    # DuckDB-style kwarg is rejected exactly as genuine psycopg rejects it
    try:
        psycopg.connect("dbname=warehouse", memory_limit="2GB")
        raise AssertionError("memory_limit= was accepted")
    except psycopg.ProgrammingError as e:
        assert "memory_limit" in str(e), e
    conn = psycopg.connect(
        "dbname=warehouse",
        options="-c work_mem=2GB -c max_parallel_workers_per_gather=3")
    assert conn._budget() == (2 * 1024 ** 3, 4), conn._budget()
    raw = psycopg.Connection.connect(dbname="tpcds1", autocommit=True)  # genuine, for checks

    # 1. con.execute: small -> larger -> full
    q1 = ("SELECT i_category, count(*) AS n, avg(ss_net_paid) AS spend "
          "FROM store_sales JOIN item ON ss_item_sk = i_item_sk "
          "GROUP BY 1 ORDER BY 1")
    res, text = run("execute (3 tiers)", lambda: conn.execute(q1))
    df = res.df()
    truth = raw.execute(q1).fetchall()
    assert len(df) == len(truth), (len(df), len(truth))
    assert [r[1] for r in res.fetchall()] == [r[1] for r in truth], "full-data counts differ"
    assert any("Estimated time on a larger sample" in q for q in PROMPTS), PROMPTS
    assert any("Estimated time on the full data warehouse" in q for q in PROMPTS), PROMPTS
    print("PROMPTS:", *PROMPTS[-2:], sep="\n  ")
    assert "standard deviation across 3 small samples" in text
    assert "standard deviation across 2 larger samples" in text
    assert res.description[0].name == "i_category" and res.rowcount == len(truth)
    assert str(df["spend"].dtype) == "float64", "numeric not loaded as float"

    # 2. cursor().execute goes through the same flow
    with conn.cursor() as cur:
        _, text = run("cursor().execute", lambda: cur.execute(
            "SELECT count(*) FROM customer WHERE c_birth_year > %(y)s", {"y": 1980}))
        n = cur.fetchone()[0]
    assert n == raw.execute("SELECT count(*) FROM customer WHERE c_birth_year > 1980"
                            ).fetchone()[0]

    # 3. pooled loop: CTE prefix, template var, SQL param, top_k -> larger tier
    prefix = ("WITH base AS (SELECT ss_customer_sk, ss_net_paid, i_category "
              "FROM store_sales JOIN item ON ss_item_sk = i_item_sk "
              "WHERE ss_net_paid > %(lo)s)")
    prefix = prefix.replace("%(lo)s", "0")   # prefixes are not parameter-bound
    cats = [r[0] for r in raw.execute(
        "SELECT DISTINCT rtrim(i_category) FROM item WHERE i_category IS NOT NULL ORDER BY 1"
    ).fetchall()]
    tmpl = ("SELECT '{cat}' AS cat, count(*) AS n, avg(ss_net_paid) AS spend "
            "FROM base WHERE i_category = '{cat}' AND ss_net_paid > %(minpaid)s")
    out, text = run("loop (pooled, top_k)", lambda: conn.loop(
        tmpl, prefix=prefix, cat=cats, minpaid=1.0,
        order_by=[("spend", "desc")], top_k=0.5))
    assert len(out) >= 1 and "spend" in out.columns, out
    assert "Materializing prefix as table(s) base" in text
    assert "on a larger sample" in text, text
    print("PROMPT:", PROMPTS[-1])
    assert scratch_schemas(raw) == [], "scratch schema left behind on full tier?"
    s1 = psycopg.Connection.connect(dbname="t1_s1", autocommit=True)
    l1 = psycopg.Connection.connect(dbname="t1_l1", autocommit=True)
    assert scratch_schemas(s1) == [] and scratch_schemas(l1) == [], "scratch not dropped"

    # 4. single-query loop: inline (no scratch, no pool)
    out1, text = run("loop (single query, inline)", lambda: conn.loop(
        "SELECT count(*) AS n FROM base", prefix=prefix))
    assert len(out1) == 1 and "Materializing" not in text

    # 5. orphan sweep: a schema whose creating backend is gone is dropped on connect
    s1.execute("CREATE SCHEMA duckloop_scratch_999999_deadbeef0000")
    conn2 = psycopg.connect("dbname=warehouse")
    assert "duckloop_scratch_999999_deadbeef0000" not in scratch_schemas(s1)
    conn2.close()

    # 6. the planner's spill flag shows up in a prompt when work_mem is tiny
    small_conn = psycopg.connect("dbname=warehouse")
    small_conn.execute("SET work_mem = '64kB'")          # SET runs on the session
    small_conn.cursor().execute("SET max_parallel_workers_per_gather = 0")
    assert small_conn.execute("SHOW work_mem").fetchone() == ("64kB",)
    assert small_conn._budget() == (64 * 1024, 1), small_conn._budget()
    _, text = run("execute with 64kB budget", lambda: small_conn.execute(
        "SELECT ss_customer_sk, ss_net_paid FROM store_sales ORDER BY ss_net_paid DESC"
        " LIMIT 100000"))
    assert any("(possible disk spill)" in q for q in PROMPTS[-2:]), PROMPTS[-2:]
    print("PROMPTS:", *PROMPTS[-2:], sep="\n  ")
    small_conn.close()

    conn.close()
    print(f"\nALL E2E CHECKS PASSED ({len(PROMPTS)} prompts answered)")


if __name__ == "__main__":
    sys.exit(main())
