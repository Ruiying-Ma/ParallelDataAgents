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
        query = (
            f"SELECT MAX(cnt), SUM(CASE WHEN cnt > 1 THEN 1 ELSE 0 END) FROM ("
            f"SELECT COUNT(DISTINCT {target}) AS cnt FROM {from_clause} "
            f"GROUP BY {attrs_sql}"
            f") _groups"
        )

        conn = make_connection()
        try:
            row = conn.execute(query).fetchone()
        finally:
            conn.close()

        max_distinct = int(row[0]) if row[0] is not None else 0
        violating_groups = int(row[1]) if row[1] is not None else 0
        return {"max_distinct": max_distinct, "violating_groups": violating_groups}
    except Exception as e:
        return str(e)


def main():
    if len(sys.argv) != 2:
        print("Usage: verify.py '<json_array>'", file=sys.stderr)
        sys.exit(1)

    pairs = json.loads(sys.argv[1])

    with ThreadPoolExecutor() as executor:
        results = list(executor.map(verify_fd, pairs))

    print(results)


if __name__ == "__main__":
    main()
