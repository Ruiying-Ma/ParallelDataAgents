#!/usr/bin/env python3
"""Unit tests for pgloop/_sql.py (no database needed; needs pglast).

    PYTHONPATH=<pglast> python test_sql.py
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pglast import parse_sql  # noqa: E402

from wrap_pool_pertable import _sql  # noqa: E402

PREFIX = '''-- leading comment
WITH a AS (SELECT ss_item_sk, ss_net_paid FROM store_sales WHERE ss_quantity > 3),
"B"(x, y) AS MATERIALIZED (SELECT ss_item_sk, sum(ss_net_paid) FROM a GROUP BY 1);'''


def parses(sql):
    parse_sql(sql)
    return True


def test_parse_ctes():
    ctes = _sql.parse_ctes(PREFIX)
    assert [c[0] for c in ctes] == ["a", "B"]
    assert ctes[1][2] == ["x", "y"] and ctes[1][3] is False
    assert _sql.parse_ctes("store_sales") is None
    assert _sql.parse_ctes("") is None
    rec = _sql.parse_ctes("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL "
                          "SELECT n + 1 FROM t WHERE n < 5)")
    assert rec[0][3] is True                      # self-referencing


def test_terminal_body_and_subsample():
    name, body = _sql.terminal_body(PREFIX)
    assert name == "B" and parses(body)
    assert "ORDER BY random() LIMIT 10" in _sql.subsampled(body, 10)
    assert _sql.subsampled(body, None) == body


def test_inline():
    part = "SELECT x, y FROM \"B\" WHERE y > 0"
    q = _sql.inline_prefix_subsample(PREFIX, part, 1000)
    assert parses(q) and 'AS MATERIALIZED' in q and "LIMIT 1000" in q
    q_full = _sql.inline_prefix_subsample(PREFIX, part, None)
    assert parses(q_full) and "random()" not in q_full
    # a part with its own WITH is spliced into one WITH clause
    part2 = "WITH z AS (SELECT x FROM \"B\") SELECT count(*) FROM z"
    assert parses(_sql.inline_prefix_subsample(PREFIX, part2, 5))
    assert parses(_sql.inline_prefix(PREFIX, part2))


def test_wrap_and_order():
    w = _sql.wrap(7, "SELECT 1 AS v;")
    assert parses(w) and "7 AS __dl_qidx__" in w
    assert _sql.is_ordered("SELECT 1 ORDER BY 1") and not _sql.is_ordered("SELECT 1")


def test_table_groups():
    g = _sql.table_groups("SELECT * FROM a, b JOIN c ON b.x = c.x "
                          "WHERE b.y IN (SELECT y FROM d)")
    assert ["a", "b", "c"] in g and ["d"] in g


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
    print("ALL _sql TESTS PASSED")
