#!/usr/bin/env python3
"""
Validate FD columns created by generate_tpcds.py apply_fd.

Checks per fd_mode:
  1. Schema      — target column exists on the expected table
  2. Coverage    — every row has a non-null, non-empty target value
  3. Correctness — stored value matches the formula recomputed from determinant attributes
  4. FD integrity — delegates to verify.py (functional-dependency-verifier skill)

Usage:
    python validate_fd.py --db_path sf1.0/tpcds_fd1.duckdb --fd_mode fd1
    python validate_fd.py --db_path sf1.0/tpcds_fd2.duckdb --fd_mode fd2
"""

import argparse
import importlib.util
import os
import sys
from pathlib import Path

import duckdb

VERIFY_SCRIPT = (
    Path(__file__).parent / "../../skills_scripts/functional-dependency-verifier/scripts/verify.py"
).resolve()


def load_verify_fd():
    spec = importlib.util.spec_from_file_location("verify", VERIFY_SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.verify_fd


def check(label: str, passed: bool, detail: str = "") -> int:
    status = "PASS" if passed else "FAIL"
    line = f"  [{status}] {label}"
    if detail:
        line += f": {detail}"
    print(line)
    return 0 if passed else 1


def validate_fd1(con: duckdb.DuckDBPyConnection, verify_fd) -> int:
    """
    fd1: store_sales.ss_unknown
    Determinants: d_year, cd_education_status, ib_upper_bound, p_channel_dmail
    """
    print("Validating fd1 — store_sales.ss_unknown")
    print("-" * 52)
    errors = 0

    # 1. Schema
    cols = {r[0] for r in con.execute("DESCRIBE store_sales").fetchall()}
    errors += check("Column ss_unknown exists on store_sales", "ss_unknown" in cols)
    if "ss_unknown" not in cols:
        return errors

    total = con.execute("SELECT COUNT(*) FROM store_sales").fetchone()[0]
    print(f"  Total rows in store_sales: {total:,}")

    # 2. Coverage
    null_or_empty = con.execute(
        "SELECT COUNT(*) FROM store_sales WHERE ss_unknown IS NULL OR ss_unknown = ''"
    ).fetchone()[0]
    errors += check(
        "No NULL/empty ss_unknown values",
        null_or_empty == 0,
        f"{null_or_empty:,} rows unset" if null_or_empty else "",
    )

    # 3. Formula correctness — recompute from determinant attributes and compare
    mismatch = con.execute("""
        SELECT COUNT(*) FROM (
            SELECT ss_unknown,
                md5(CAST(CAST(
                    CASE p_channel_dmail
                        WHEN 'None' THEN 3
                        WHEN 'N'    THEN 4
                        WHEN 'Y'    THEN 5
                        ELSE 3
                    END * 343 +
                    (d_year / 100 - 19) * 343 +
                    (ib_upper_bound / 10000 / 7) * 49 +
                    (ib_upper_bound / 10000 % 7) * 7 +
                    CASE cd_education_status
                        WHEN 'Unknown'         THEN 0
                        WHEN 'Advanced Degree' THEN 1
                        WHEN 'College'         THEN 2
                        WHEN '2 yr Degree'     THEN 3
                        WHEN '4 yr Degree'     THEN 4
                        WHEN 'Primary'         THEN 5
                        WHEN 'Secondary'       THEN 6
                        ELSE 0
                    END
                AS INTEGER) AS VARCHAR)) AS expected
            FROM store_sales
            JOIN date_dim               ON ss_sold_date_sk        = d_date_sk
            JOIN customer_demographics  ON ss_cdemo_sk            = cd_demo_sk
            JOIN household_demographics ON ss_hdemo_sk            = hd_demo_sk
            JOIN income_band            ON hd_income_band_sk      = ib_income_band_sk
            JOIN promotion              ON ss_promo_sk            = p_promo_sk
        ) t
        WHERE ss_unknown <> expected
    """).fetchone()[0]
    errors += check(
        "All ss_unknown values match the formula",
        mismatch == 0,
        f"{mismatch:,} mismatches" if mismatch else "",
    )

    # 4. FD integrity via verify.py
    result = verify_fd({
        "attributes": [
            "date_dim.d_year",
            "customer_demographics.cd_education_status",
            "income_band.ib_upper_bound",
            "promotion.p_channel_dmail",
        ],
        "target": "store_sales.ss_unknown",
        "join_on": [
            ["store_sales.ss_sold_date_sk",              "date_dim.d_date_sk"],
            ["store_sales.ss_cdemo_sk",                  "customer_demographics.cd_demo_sk"],
            ["store_sales.ss_hdemo_sk",                  "household_demographics.hd_demo_sk"],
            ["household_demographics.hd_income_band_sk", "income_band.ib_income_band_sk"],
            ["store_sales.ss_promo_sk",                  "promotion.p_promo_sk"],
        ],
    })
    if isinstance(result, str):
        errors += check("FD check (verify.py)", False, result)
    else:
        errors += check(
            "FD holds: (year, education, income_band, promo_dmail) → ss_unknown",
            result["fd_holds"],
            f"{result['violating_groups']} violating groups, {result['violating_rows']} rows"
            if not result["fd_holds"] else "",
        )

    return errors


def validate_fd2(con: duckdb.DuckDBPyConnection, verify_fd) -> int:
    """
    fd2: catalog_sales.cs_unknown
    Determinants: cs_net_profit, cc_division, cp_catalog_number, w_warehouse_sq_ft, c_salutation
    """
    print("Validating fd2 — catalog_sales.cs_unknown")
    print("-" * 52)
    errors = 0

    # 1. Schema
    cols = {r[0] for r in con.execute("DESCRIBE catalog_sales").fetchall()}
    errors += check("Column cs_unknown exists on catalog_sales", "cs_unknown" in cols)
    if "cs_unknown" not in cols:
        return errors

    total = con.execute("SELECT COUNT(*) FROM catalog_sales").fetchone()[0]
    print(f"  Total rows in catalog_sales: {total:,}")

    # 2. Coverage
    null_or_empty = con.execute(
        "SELECT COUNT(*) FROM catalog_sales WHERE cs_unknown IS NULL OR cs_unknown = ''"
    ).fetchone()[0]
    errors += check(
        "No NULL/empty cs_unknown values",
        null_or_empty == 0,
        f"{null_or_empty:,} rows unset" if null_or_empty else "",
    )

    # 3. Formula correctness — recompute from determinant attributes and compare
    mismatch = con.execute("""
        SELECT COUNT(*) FROM (
            SELECT cs_unknown,
                md5(CAST(CAST(
                    LEAST(7, GREATEST(0, CAST((cs_net_profit + 10000) / 3750 AS INTEGER))) * 4096 +
                    (cc_division % 8) * 512 +
                    (cp_catalog_number % 8) * 64 +
                    LEAST(7, CAST(w_warehouse_sq_ft / 150000 AS INTEGER)) * 8 +
                    CASE c_salutation
                        WHEN 'Mr.'  THEN 0
                        WHEN 'Mrs.' THEN 1
                        WHEN 'Ms.'  THEN 2
                        WHEN 'Miss' THEN 3
                        WHEN 'Dr.'  THEN 4
                        WHEN 'Sir'  THEN 5
                        ELSE 6
                    END
                AS INTEGER) AS VARCHAR)) AS expected
            FROM catalog_sales
            JOIN call_center  ON cs_call_center_sk   = cc_call_center_sk
            JOIN catalog_page ON cs_catalog_page_sk  = cp_catalog_page_sk
            JOIN warehouse    ON cs_warehouse_sk     = w_warehouse_sk
            JOIN customer     ON cs_bill_customer_sk = c_customer_sk
        ) t
        WHERE cs_unknown <> expected
    """).fetchone()[0]
    errors += check(
        "All cs_unknown values match the formula",
        mismatch == 0,
        f"{mismatch:,} mismatches" if mismatch else "",
    )

    # 4. FD integrity via verify.py
    result = verify_fd({
        "attributes": [
            "catalog_sales.cs_net_profit",
            "call_center.cc_division",
            "catalog_page.cp_catalog_number",
            "warehouse.w_warehouse_sq_ft",
            "customer.c_salutation",
        ],
        "target": "catalog_sales.cs_unknown",
        "join_on": [
            ["catalog_sales.cs_call_center_sk",   "call_center.cc_call_center_sk"],
            ["catalog_sales.cs_catalog_page_sk",  "catalog_page.cp_catalog_page_sk"],
            ["catalog_sales.cs_warehouse_sk",     "warehouse.w_warehouse_sk"],
            ["catalog_sales.cs_bill_customer_sk", "customer.c_customer_sk"],
        ],
    })
    if isinstance(result, str):
        errors += check("FD check (verify.py)", False, result)
    else:
        errors += check(
            "FD holds: (net_profit, cc_division, catalog_number, warehouse_sqft, salutation) → cs_unknown",
            result["fd_holds"],
            f"{result['violating_groups']} violating groups, {result['violating_rows']} rows"
            if not result["fd_holds"] else "",
        )

    return errors


def main():
    parser = argparse.ArgumentParser(
        description="Validate FD columns created by generate_tpcds.py apply_fd."
    )
    parser.add_argument("--db_path", required=True, help="Path to the DuckDB database file")
    parser.add_argument(
        "--fd_mode",
        required=True,
        choices=["fd1", "fd2"],
        help="fd1 → store_sales.ss_unknown  |  fd2 → catalog_sales.cs_unknown",
    )
    args = parser.parse_args()

    if not VERIFY_SCRIPT.exists():
        print(f"Error: verify.py not found at {VERIFY_SCRIPT}", file=sys.stderr)
        sys.exit(1)

    # verify.py reads DB connection info from environment variables
    os.environ["DB_TYPE"] = "duckdb"
    os.environ["DB_PATH"] = args.db_path

    verify_fn = load_verify_fd()
    con = duckdb.connect(args.db_path, read_only=True)

    print(f"Database : {args.db_path}")
    print(f"Mode     : {args.fd_mode}\n")

    try:
        if args.fd_mode == "fd1":
            errors = validate_fd1(con, verify_fn)
        else:
            errors = validate_fd2(con, verify_fn)
    finally:
        con.close()

    print()
    if errors == 0:
        print("Result: ALL CHECKS PASSED")
        sys.exit(0)
    else:
        print(f"Result: {errors} CHECK(S) FAILED")
        sys.exit(1)


if __name__ == "__main__":
    main()
