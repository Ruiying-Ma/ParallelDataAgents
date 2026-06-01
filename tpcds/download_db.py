#!/usr/bin/env python3
"""Generate a TPC-DS DuckDB database for a given scale factor."""
import argparse
import os
import sys
import duckdb

DATABASES_DIR = os.path.join(os.path.dirname(__file__), "databases")


def main():
    parser = argparse.ArgumentParser(description="Generate TPC-DS DuckDB database")
    parser.add_argument("sf", type=float, help="Scale factor (e.g. 1, 10, 100)")
    args = parser.parse_args()

    sf = args.sf
    sf_str = str(int(sf)) if sf == int(sf) else str(sf)
    db_path = os.path.join(DATABASES_DIR, f"base_sf{sf_str}.duckdb")

    if os.path.exists(db_path):
        print(f"Database already exists: {db_path}")
        sys.exit(0)

    os.makedirs(DATABASES_DIR, exist_ok=True)
    print(f"Generating TPC-DS sf={sf_str} -> {db_path} ...")

    con = duckdb.connect(db_path)
    con.execute("INSTALL tpcds")
    con.execute("LOAD tpcds")
    con.execute(f"CALL dsdgen(sf={sf})")
    con.close()

    size_mb = os.path.getsize(db_path) / 1024 / 1024
    print(f"Done. Database size: {size_mb:.1f} MB")


if __name__ == "__main__":
    main()
