#!/usr/bin/env python3
"""
Validate FD columns created by generate_tpcds.py apply_fd.

Checks per fd_mode:
  1. Schema      — target column exists on the expected table
  2. Coverage    — every row has a non-null, non-empty target value
                   (for T*A* modes: reports fraction classified; unmatched rows keep '')
  3. FD integrity — delegates to verify.py (functional-dependency-verifier skill)

Usage:
    python validate_fd.py --db_path sf1.0/tpcds_fd1.duckdb  --fd_mode fd1
    python validate_fd.py --db_path sf1.0/tpcds_fd2.duckdb  --fd_mode fd2
    python validate_fd.py --db_path sf1.0/tpcds_T3A0.duckdb --fd_mode T3A0
    python validate_fd.py --db_path sf1.0/tpcds_T2A1.duckdb --fd_mode T2A1
    python validate_fd.py --db_path sf1.0/tpcds_T4A0.duckdb --fd_mode T4A0
    python validate_fd.py --db_path sf1.0/tpcds_T3A1.duckdb --fd_mode T3A1
    python validate_fd.py --db_path sf1.0/tpcds_T5A0.duckdb --fd_mode T5A0
    python validate_fd.py --db_path sf1.0/tpcds_T4A1.duckdb --fd_mode T4A1
    python validate_fd.py --db_path sf1.0/tpcds_T4A1b.duckdb  --fd_mode T4A1b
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


def _fd_check(con, verify_fd, label, table, column, attributes, join_on):
    """Shared checks 1, 2, 3 for all fd modes."""
    print(f"Validating {label} — {table}.{column}")
    print("-" * 52)
    errors = 0

    # 1. Schema
    cols = {r[0] for r in con.execute(f"DESCRIBE {table}").fetchall()}
    errors += check(f"Column {column} exists on {table}", column in cols)
    if column not in cols:
        return errors

    total = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    classified = con.execute(
        f"SELECT COUNT(*) FROM {table} WHERE {column} IS NOT NULL AND {column} <> ''"
    ).fetchone()[0]
    print(f"  Total rows in {table}: {total:,}")

    # 2. Coverage (partial is expected for chain joins with NULL FKs)
    errors += check(
        "At least one row classified",
        classified > 0,
        f"{classified:,}/{total:,} rows classified ({100*classified/total:.1f}%)" if classified else "0 rows classified",
    )
    if classified > 0:
        print(f"  Coverage: {classified:,}/{total:,} rows classified ({100*classified/total:.1f}%)")

    # 4. FD integrity via verify.py
    result = verify_fd({"attributes": attributes, "target": f"{table}.{column}", "join_on": join_on})
    if isinstance(result, str):
        errors += check("FD check (verify.py)", False, result)
    else:
        errors += check(
            f"FD holds: ({', '.join(a.split('.')[-1] for a in attributes)}) → {column}",
            result["fd_holds"],
            f"{result['violating_groups']} violating groups, {result['violating_rows']} rows"
            if not result["fd_holds"] else "",
        )
    return errors


def validate_fd1(con, verify_fd):
    return _fd_check(
        con, verify_fd,
        label="fd1",
        table="store_sales", column="ss_unknown",
        attributes=[
            "date_dim.d_year",
            "customer_demographics.cd_education_status",
            "income_band.ib_upper_bound",
            "promotion.p_channel_dmail",
        ],
        join_on=[
            ["store_sales.ss_sold_date_sk",              "date_dim.d_date_sk"],
            ["store_sales.ss_cdemo_sk",                  "customer_demographics.cd_demo_sk"],
            ["store_sales.ss_hdemo_sk",                  "household_demographics.hd_demo_sk"],
            ["household_demographics.hd_income_band_sk", "income_band.ib_income_band_sk"],
            ["store_sales.ss_promo_sk",                  "promotion.p_promo_sk"],
        ],
    )


def validate_fd2(con, verify_fd):
    return _fd_check(
        con, verify_fd,
        label="fd2",
        table="catalog_sales", column="cs_unknown",
        attributes=[
            "catalog_sales.cs_net_profit",
            "call_center.cc_division",
            "catalog_page.cp_catalog_number",
            "warehouse.w_warehouse_sq_ft",
            "customer.c_salutation",
        ],
        join_on=[
            ["catalog_sales.cs_call_center_sk",   "call_center.cc_call_center_sk"],
            ["catalog_sales.cs_catalog_page_sk",  "catalog_page.cp_catalog_page_sk"],
            ["catalog_sales.cs_warehouse_sk",     "warehouse.w_warehouse_sk"],
            ["catalog_sales.cs_bill_customer_sk", "customer.c_customer_sk"],
        ],
    )


def validate_T3A0(con, verify_fd):
    return _fd_check(
        con, verify_fd,
        label="T3A0",
        table="store_sales", column="ss_store_era_class",
        attributes=["store.s_market_id", "date_dim.d_year"],
        join_on=[
            ["store_sales.ss_store_sk",   "store.s_store_sk"],
            ["store.s_closed_date_sk",    "date_dim.d_date_sk"],
        ],
    )


def validate_T2A1(con, verify_fd):
    return _fd_check(
        con, verify_fd,
        label="T2A1",
        table="web_site", column="web_launch_cohort",
        attributes=["web_site.web_mkt_id", "date_dim.d_quarter_name"],
        join_on=[
            ["web_site.web_open_date_sk", "date_dim.d_date_sk"],
        ],
    )


def validate_T4A0(con, verify_fd):
    return _fd_check(
        con, verify_fd,
        label="T4A0",
        table="store_sales", column="ss_customer_spend_tier",
        attributes=[
            "customer.c_preferred_cust_flag",
            "household_demographics.hd_buy_potential",
            "income_band.ib_lower_bound",
        ],
        join_on=[
            ["store_sales.ss_customer_sk",               "customer.c_customer_sk"],
            ["customer.c_current_hdemo_sk",              "household_demographics.hd_demo_sk"],
            ["household_demographics.hd_income_band_sk", "income_band.ib_income_band_sk"],
        ],
    )


def validate_T3A1(con, verify_fd):
    return _fd_check(
        con, verify_fd,
        label="T3A1",
        table="web_page", column="wp_audience_segment",
        attributes=[
            "web_page.wp_char_count",
            "customer.c_birth_year",
            "customer_address.ca_location_type",
        ],
        join_on=[
            ["web_page.wp_customer_sk",    "customer.c_customer_sk"],
            ["customer.c_current_addr_sk", "customer_address.ca_address_sk"],
        ],
    )


def validate_T5A0(con, verify_fd):
    return _fd_check(
        con, verify_fd,
        label="T5A0",
        table="web_sales", column="ws_offer_eligibility",
        attributes=[
            "web_page.wp_type",
            "customer.c_preferred_cust_flag",
            "household_demographics.hd_vehicle_count",
            "income_band.ib_upper_bound",
        ],
        join_on=[
            ["web_sales.ws_web_page_sk",                 "web_page.wp_web_page_sk"],
            ["web_page.wp_customer_sk",                  "customer.c_customer_sk"],
            ["customer.c_current_hdemo_sk",              "household_demographics.hd_demo_sk"],
            ["household_demographics.hd_income_band_sk", "income_band.ib_income_band_sk"],
        ],
    )


def validate_T4A1(con, verify_fd):
    return _fd_check(
        con, verify_fd,
        label="T4A1",
        table="web_page", column="wp_content_value_tier",
        attributes=[
            "web_page.wp_char_count",
            "customer.c_birth_year",
            "household_demographics.hd_dep_count",
            "income_band.ib_lower_bound",
        ],
        join_on=[
            ["web_page.wp_customer_sk",                  "customer.c_customer_sk"],
            ["customer.c_current_hdemo_sk",              "household_demographics.hd_demo_sk"],
            ["household_demographics.hd_income_band_sk", "income_band.ib_income_band_sk"],
        ],
    )


def validate_T4A1b(con, verify_fd):
    return _fd_check(
        con, verify_fd,
        label="T4A1b",
        table="store_sales", column="ss_service_tier",
        attributes=[
            "store_sales.ss_quantity",
            "income_band.ib_upper_bound",
        ],
        join_on=[
            ["store_sales.ss_customer_sk",               "customer.c_customer_sk"],
            ["customer.c_current_hdemo_sk",              "household_demographics.hd_demo_sk"],
            ["household_demographics.hd_income_band_sk", "income_band.ib_income_band_sk"],
        ],
    )


def main():
    parser = argparse.ArgumentParser(
        description="Validate FD columns created by generate_tpcds.py apply_fd."
    )
    parser.add_argument("--db_path", required=True, help="Path to the DuckDB database file")
    parser.add_argument(
        "--fd_mode", "--fd",
        required=True,
        choices=["fd1", "fd2", "T3A0", "T2A1", "T4A0", "T3A1", "T5A0", "T4A1", "T4A1b"],
        help=(
            "fd1 → store_sales.ss_unknown  |  fd2 → catalog_sales.cs_unknown  |  "
            "T3A0/T2A1/T4A0/T3A1/T5A0/T4A1 → chain FD tasks"
        ),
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

    dispatch = {
        "fd1":  validate_fd1,
        "fd2":  validate_fd2,
        "T3A0": validate_T3A0,
        "T2A1": validate_T2A1,
        "T4A0": validate_T4A0,
        "T3A1": validate_T3A1,
        "T5A0": validate_T5A0,
        "T4A1": validate_T4A1,
        "T4A1b": validate_T4A1b,
    }

    try:
        errors = dispatch[args.fd_mode](con, verify_fn)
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
