#!/usr/bin/env bash
# Review before running. Delete explicit paths one by one.

# --- Orphaned *.duckdb.tmp/ temp-spill dirs (~17.6 GB, safe) ---
rm -rf "/home/ruiying021120/ParallelAgents/tasks/correlated_pairs/trials_v1/correlated_pairs_vanilla_cmpr_budg_sf100_claude-opus-4-7_260626_233140/db.duckdb.tmp"
rm -rf "/home/ruiying021120/ParallelAgents/tasks/gender_spending_pattern/trials_v1/gender_spending_pattern_vanilla_cmpr_budg_sf100_claude-opus-4-7_260629_184105/db.duckdb.tmp"
rm -rf "/home/ruiying021120/ParallelAgents/tasks/gender_spending_pattern/trials_v1/gender_spending_pattern_vanilla_cmpr_sf100_claude-opus-4-7_260626_041628/db.duckdb.tmp"
rm -rf "/home/ruiying021120/ParallelAgents/tasks/gender_spending_pattern/trials_v1/gender_spending_pattern_vanilla_cmpr_sf100_claude-opus-4-7_260630_082521/db.duckdb.tmp"

# --- Persisted *.duckdb databases (~33 GB, real outputs) ---
rm -f "/home/ruiying021120/ParallelAgents/tasks/gender_spending_pattern/trials_v1/gender_spending_pattern_vanilla_cmpr_budg_sf100_claude-opus-4-7_260629_212427/analysis_cache.duckdb"
rm -f "/home/ruiying021120/ParallelAgents/tasks/gender_spending_pattern/trials_v1/gender_spending_pattern_vanilla_cmpr_budg_sf100_claude-opus-4-7_260701_183715/_work.duckdb"
rm -f "/home/ruiying021120/ParallelAgents/tasks/gender_spending_pattern/trials_v1/gender_spending_pattern_vanilla_cmpr_sf10_gpt-5.5_260626_020730/db_work.duckdb"
