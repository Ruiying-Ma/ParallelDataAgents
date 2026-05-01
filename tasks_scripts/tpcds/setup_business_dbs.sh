#!/usr/bin/env bash
set -euo pipefail

# for mode in T3A0 T2A1 T4A0 T3A1 T5A0 T4A1 T4A1b; do
for mode in T4A1b; do
    src="sf1.0/tpcds_${mode}.duckdb"
    dst="business_260501_fd_${mode}"

    mkdir -p "$dst"
    cp "$src" "$dst/business.duckdb"
    echo "Created ${dst}/business.duckdb"
done
