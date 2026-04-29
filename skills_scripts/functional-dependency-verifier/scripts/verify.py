#!/usr/bin/env python3
import sys
import json
import os
from concurrent.futures import ThreadPoolExecutor


def make_connection():
    DB_TYPE = os.environ["DB_TYPE"]
    DB_PATH = os.environ["DB_PATH"]
    if DB_TYPE == "duckdb":
        import duckdb
        return duckdb.connect(DB_PATH, read_only=True)
    elif DB_TYPE == "sqlite":
        import sqlite3
        return sqlite3.connect(DB_PATH)
    else:
        raise ValueError(f"Unsupported DB_TYPE: {DB_TYPE!r}")


def parse_ref(ref):
    parts = ref.split(".")
    if len(parts) != 2:
        raise ValueError(f"Invalid column reference {ref!r}: expected 'table.column'")
    return parts[0], parts[1]


def build_from_clause(tables, join_on):
    if len(tables) == 1:
        return tables[0]
    from_clause = tables[0]
    joined = {tables[0]}
    remaining = list(tables[1:])
    while remaining:
        progressed = False
        for table in list(remaining):
            conditions = []
            for left, right in join_on:
                lt = parse_ref(left)[0]
                rt = parse_ref(right)[0]
                if (lt == table and rt in joined) or (rt == table and lt in joined):
                    conditions.append(f"{left} = {right}")
            if conditions:
                from_clause += f" JOIN {table} ON {' AND '.join(conditions)}"
                joined.add(table)
                remaining.remove(table)
                progressed = True
        if not progressed:
            raise ValueError(f"No join condition found for tables {remaining!r}")
    return from_clause


def verify_fd(pair):
    try:
        attributes = pair["attributes"]
        target = pair["target"]
        join_on = pair.get("join_on", [])

        tables = list(dict.fromkeys(parse_ref(r)[0] for r in attributes + [target]))
        from_clause = build_from_clause(tables, join_on)
        attrs_sql = ", ".join(attributes)

        groups_query = (
            f"SELECT "
            f"  COUNT(*) AS total_groups, "
            f"  COALESCE(SUM(n), 0) AS total_rows, "
            f"  COALESCE(MAX(d), 0) AS max_distinct, "
            f"  COALESCE(SUM(CASE WHEN d > 1 THEN 1 ELSE 0 END), 0) AS violating_groups, "
            f"  COALESCE(SUM(CASE WHEN d > 1 THEN n ELSE 0 END), 0) AS violating_rows, "
            f"  COALESCE(MAX(n), 0) AS max_group_size, "
            f"  COALESCE(SUM(nn), 0) AS null_target_rows "
            f"FROM ("
            f"  SELECT COUNT(DISTINCT {target}) AS d, "
            f"         COUNT(*) AS n, "
            f"         SUM(CASE WHEN {target} IS NULL THEN 1 ELSE 0 END) AS nn "
            f"  FROM {from_clause} GROUP BY {attrs_sql}"
            f") _groups"
        )

        targets_query = f"SELECT COUNT(DISTINCT {target}) FROM {from_clause}"

        conn = make_connection()
        try:
            g = conn.execute(groups_query).fetchone()
            t = conn.execute(targets_query).fetchone()
        finally:
            conn.close()

        def _i(v):
            return int(v) if v is not None else 0

        total_groups = _i(g[0])
        total_rows = _i(g[1])
        violating_groups = _i(g[3])

        return {
            "fd_holds": violating_groups == 0,
            "max_distinct": _i(g[2]),
            "violating_groups": violating_groups,
            "violating_rows": _i(g[4]),
            "total_groups": total_groups,
            "total_rows": total_rows,
            "distinct_targets": _i(t[0]),
            "max_group_size": _i(g[5]),
            "avg_group_size": (total_rows / total_groups) if total_groups else 0.0,
            "null_target_rows": _i(g[6]),
        }
    except Exception as e:
        return str(e)


def main():
    if len(sys.argv) != 2:
        print("Usage: verify.py '<json_array>'", file=sys.stderr)
        sys.exit(1)

    pairs = json.loads(sys.argv[1])

    with ThreadPoolExecutor() as executor:
        results = list(executor.map(verify_fd, pairs))

    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
