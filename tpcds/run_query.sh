#!/bin/bash
set -e

DB="/home/ruiying/ParallelAgents/tpcds/databases/base_sf1.duckdb"
SQLS_DIR="$(dirname "$0")/sqls"

if [ -z "$1" ]; then
    echo "Usage: $0 <query_name>"
    echo "Example: $0 q17"
    echo "         $0 q17_v1"
    exit 1
fi

SQL_FILE="$SQLS_DIR/$1.sql"

if [ ! -f "$SQL_FILE" ]; then
    echo "Error: $SQL_FILE not found"
    echo "Available queries:"
    ls "$SQLS_DIR"/*.sql | xargs -n1 basename | sed 's/.sql//' | sort
    exit 1
fi

duckdb "$DB" < "$SQL_FILE"
