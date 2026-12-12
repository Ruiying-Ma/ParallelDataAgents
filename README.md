# Guide

This is the repository for [Guided Speculation for Efficient Agentic Exploration](./technical_report.pdf). Data, prompts, and agentic trajectories are available on [Google Drive](https://drive.google.com/drive/folders/1gYr_-bu-Wyd3ODyx-SJaKxP-mgjJ4-zn?usp=drive_link).


## Prerequisites

- Python 3.10+ with `duckdb`, `python-dotenv`, and the `openai-codex` SDK.
- For PostgreSQL runs, we use PostgreSQL 16, `psycopg[binary]==3.3.6`, and `pglast==6.16`. The setup is in [the config file](pgloop.conf).
- Codex with an OpenAI API key, set as `OPENAI_API_KEY` in `.env` at the repo root. The paper uses `export CODEX_REASONING_EFFORT=high`.


## Datasets

We created the base TPC-DS datasets in DuckDB by running:
```bash
python tpcds/download_db.py 10     # -> base_sf10.duckdb (scale factor 10)
```
The datasets for scale factors 10, 20, and 40 used in the paper are available on
[Google Drive](https://drive.google.com/drive/folders/1BP-A6IZtEptMYqghzIWtflyxwhJCcI6D?usp=drive_link).

Then, for each task, we modify the base dataset and create the offline samples in DuckDB:
```bash
bash create_samples.sh <task> <sf>
```

For PostgreSQL, we copied these DuckDB datasets directly into Postgres:
```bash
python build_pg_cache.py --task <task> --sf <sf> --pg "host=localhost user=pgadmin"
```


## Tasks and Prompts

| Template | Tasks |
|---|---|
| T1: correlated column pair | [`correlated_pairs`](./tasks/correlated_pairs/), [`correlated_pairs_v2`](./tasks/correlated_pairs_v2/) |
| T2: functional dependency | [`fd_hard`](./tasks/fd_hard/), [`fd_hard_a`](./tasks/fd_hard_a/) |
| T3: gender spending pattern | [`gender_spending_pattern`](./tasks/gender_spending_pattern/), [`gender_spending_pattern_b`](./tasks/gender_spending_pattern_b/), [`gender_spending_pattern_c`](./tasks/gender_spending_pattern_c/) |
| T4: habitual returners | [`habitual_returner_discovery_v2`](./tasks/habitual_returner_discovery_v2/), [`habitual_returner_discovery_v2_v1`](./tasks/habitual_returner_discovery_v2_v1/) |
| T5: trend diagnosis | [`trend_diagnosis_a`](./tasks/trend_diagnosis_a/), [`trend_diagnosis_a_c`](./tasks/trend_diagnosis_a_c/) |

The prompts for all tasks are on [Google Drive](https://drive.google.com/drive/folders/1c4Oer9vTrpQd-KFfVFUwsEk2wd96r2vJ). 

The Guide agent's prompt also includes a description of the system ([DuckDB](https://drive.google.com/file/d/1Xr4tzbWscZ2Mph-5qnEJGjX4hKwwSV4p/view), [PostgreSQL](https://drive.google.com/file/d/1u5de0S9MntTPHlP9HQx9sKPQUtBZ6_hT/view)).


## How to Run Agents

For example, to run on scale factor 10 with GPT-5.6-sol:

```bash
# DuckDB, vanilla
python tasks/<task>/run.py --agent codex --model gpt-5.6-sol \
  --mode vanilla --vanilla-prompt cmpr_budg --sf 10 --run_id 0

# DuckDB, Guide
DUCKLOOP_README=wrap_pool_large_newprompt.md \
python tasks/<task>/run.py --agent codex --model gpt-5.6-sol \
  --mode vanilla --vanilla-prompt cmpr_budg --duckloop wrap_pool_pertable --sf 10 --run_id 0

# PostgreSQL, vanilla
python tasks/<task>/run.py --agent codex --model gpt-5.6-sol \
  --mode vanilla --vanilla-prompt cmpr_budg --backend pg --pg-storage hdd --sf 10 --run_id 0

# PostgreSQL, Guide
python tasks/<task>/run.py --agent codex --model gpt-5.6-sol \
  --mode vanilla --vanilla-prompt cmpr_budg --duckloop wrap_pool_pertable_pg --pg-storage hdd --sf 10 --run_id 0
```
