#!/usr/bin/env bash
#
# Build one task's dataset and its offline samples (DuckDB) in ~/db_cache/<task>/sf<sf>/.
# Guide needs 5 small and 5 large samples per task.
#
# Usage: bash create_samples.sh <task> <sf>
#   e.g. bash create_samples.sh fd_hard 10
#
# There are two ways to create the samples, and this script builds both for every
# task. Each method creates 5 small and 5 large samples: 1 small and 1 large sample
# compute the query result, and the remaining 4 of each size estimate its uncertainty.
#
#   1. Join synopsis: pick one source table, sample it, and keep all rows linked
#      to the sampled source rows, so that joins along foreign keys stay complete.
#      Each choice of source table gives a different set of samples.
#
#   2. Per-table sampling: sample each table on its own, with a fixed number of rows.
#
# Samples the agent uses for each task:
#
#   | Template | Method                | Source table |
#   |----------|-----------------------|--------------|
#   | T1       | 2. Per-table sampling | -            |
#   | T2       | 1. Join synopsis      | store_sales  |
#   | T3       | 2. Per-table sampling | -            |
#   | T4       | 1. Join synopsis      | customer     |
#   | T5       | 1. Join synopsis      | item         |

set -euo pipefail

TASK="${1:?usage: create_samples.sh <task> <sf>}"
SF="${2:?usage: create_samples.sh <task> <sf>}"
cd "$(dirname "$0")"

# Task dataset, plus 1 small and 1 large sample by method 1
python prime_db_cache.py --task "$TASK" --sf "$SF"

# Method 1: the remaining 4 small and 4 large samples
python parallel_vms/make_var_samples.py --task "$TASK" --sf "$SF" --reps 4 --sample small
python parallel_vms/make_var_samples.py --task "$TASK" --sf "$SF" --reps 4 --sample large

# Method 2
for i in 0 1 2 3 4; do
  python test_cte_sampling/build_pertable_sample.py --task "$TASK" --sf "$SF" \
    --rows 100000 --out "db.sample.pertable100k.rep$i.duckdb"
done
python test_cte_sampling/build_pertable_sample.py --task "$TASK" --sf "$SF" \
  --rows 1000000 --out db.sample.pertable1m.duckdb
for i in 1 2 3 4; do
  python test_cte_sampling/build_pertable_sample.py --task "$TASK" --sf "$SF" \
    --rows 1000000 --out "db.sample.pertable1m.rep$i.duckdb"
done
