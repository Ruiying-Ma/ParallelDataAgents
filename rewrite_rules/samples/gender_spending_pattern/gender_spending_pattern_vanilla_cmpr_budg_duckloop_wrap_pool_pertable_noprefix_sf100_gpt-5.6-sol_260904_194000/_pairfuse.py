"""Shared helper for 40_rewrite_1/_2: fuse binary-attribute PAIRS into one query.

Each candidate is a pair (A, B) of binary attributes (CASE ... THEN 1 ELSE 0). The
original groups all_sales by (A, B) into a 2x2 contingency and computes, over the 4
cells, avg_diff = AVG|f_pct - m_pct| (only when all 4 cells have BOTH F and M spend,
else 0) and group_count = #non-empty cells.

Fusion: compute in ONE scan, via FILTER aggregates, the globals, the per-attribute
marginals, and per-pair the JOINT (A=1 AND B=1) sums/counts. The other 3 cells are
derived from marginals + totals (inclusion-exclusion), so each pair needs only 4 joint
aggregates instead of 16. Then the per-pair metric is arithmetic in the SELECT.
"""


def prefix(union_sql):
    """all_sales pre-filtered to F/M non-null net_paid (candidate-independent)."""
    return (
        f"WITH all_sales AS (SELECT * FROM ({union_sql}) _u "
        f"WHERE gender IN ('F','M') AND net_paid IS NOT NULL)"
    )


def _lit(s):
    return "'" + s.replace("'", "''") + "'"


def build_fused(attributes, pairs):
    """One SQL query over `all_sales` computing (attr_a, attr_b, avg_diff, group_count)
    for the given list of (i, j) index pairs. Marginals are emitted only for attributes
    used by `pairs`."""
    used = sorted({i for p in pairs for i in p})
    a = {i: f"({attributes[i]})" for i in used}  # binary attr expr

    aggs = [
        "COALESCE(SUM(net_paid) FILTER (WHERE gender='F'),0) AS t_f",
        "COALESCE(SUM(net_paid) FILTER (WHERE gender='M'),0) AS t_m",
        "COUNT(*) FILTER (WHERE gender='F') AS cf",
        "COUNT(*) FILTER (WHERE gender='M') AS cm",
    ]
    for i in used:
        aggs += [
            f"COALESCE(SUM(net_paid) FILTER (WHERE gender='F' AND {a[i]}=1),0) AS sfa_{i}",
            f"COALESCE(SUM(net_paid) FILTER (WHERE gender='M' AND {a[i]}=1),0) AS sma_{i}",
            f"COUNT(*) FILTER (WHERE gender='F' AND {a[i]}=1) AS cfa_{i}",
            f"COUNT(*) FILTER (WHERE gender='M' AND {a[i]}=1) AS cma_{i}",
        ]
    for i, j in pairs:
        aggs += [
            f"COALESCE(SUM(net_paid) FILTER (WHERE gender='F' AND {a[i]}=1 AND {a[j]}=1),0) AS sfj_{i}_{j}",
            f"COALESCE(SUM(net_paid) FILTER (WHERE gender='M' AND {a[i]}=1 AND {a[j]}=1),0) AS smj_{i}_{j}",
            f"COUNT(*) FILTER (WHERE gender='F' AND {a[i]}=1 AND {a[j]}=1) AS cfj_{i}_{j}",
            f"COUNT(*) FILTER (WHERE gender='M' AND {a[i]}=1 AND {a[j]}=1) AS cmj_{i}_{j}",
        ]
    s = f"WITH s AS (SELECT {', '.join(aggs)} FROM all_sales)"

    rows = []
    for i, j in pairs:
        # F cell sums (11 joint; others by inclusion-exclusion)
        sf11, sf10, sf01 = (
            f"sfj_{i}_{j}",
            f"(sfa_{i}-sfj_{i}_{j})",
            f"(sfa_{j}-sfj_{i}_{j})",
        )
        sf00 = f"(t_f-sfa_{i}-sfa_{j}+sfj_{i}_{j})"
        sm11, sm10, sm01 = (
            f"smj_{i}_{j}",
            f"(sma_{i}-smj_{i}_{j})",
            f"(sma_{j}-smj_{i}_{j})",
        )
        sm00 = f"(t_m-sma_{i}-sma_{j}+smj_{i}_{j})"
        cf11, cf10, cf01 = (
            f"cfj_{i}_{j}",
            f"(cfa_{i}-cfj_{i}_{j})",
            f"(cfa_{j}-cfj_{i}_{j})",
        )
        cf00 = f"(cf-cfa_{i}-cfa_{j}+cfj_{i}_{j})"
        cm11, cm10, cm01 = (
            f"cmj_{i}_{j}",
            f"(cma_{i}-cmj_{i}_{j})",
            f"(cma_{j}-cmj_{i}_{j})",
        )
        cm00 = f"(cm-cma_{i}-cma_{j}+cmj_{i}_{j})"

        def d(sf, sm):  # |f_pct - m_pct| for a cell
            return f"abs(100.0*{sf}/t_f - 100.0*{sm}/t_m)"

        diffs = f"({d(sf11,sm11)}+{d(sf10,sm10)}+{d(sf01,sm01)}+{d(sf00,sm00)})/4.0"
        # gate: all 4 cells have both F and M rows  (=> COUNT(f_spend)=COUNT(m_spend)=COUNT(*)=4)
        gate = " AND ".join(
            f"{x}>0" for x in (cf11, cf10, cf01, cf00, cm11, cm10, cm01, cm00)
        )
        gc = " + ".join(
            f"(({cfx})+({cmx})>0)::INT"
            for cfx, cmx in ((cf11, cm11), (cf10, cm10), (cf01, cm01), (cf00, cm00))
        )
        rows.append(
            f"SELECT {_lit(attributes[i])} AS attr_a, {_lit(attributes[j])} AS attr_b, "
            f"CASE WHEN {gate} THEN {diffs} ELSE 0 END AS avg_diff, "
            f"({gc}) AS group_count FROM s"
        )
    return s + " " + " UNION ALL ".join(rows)
