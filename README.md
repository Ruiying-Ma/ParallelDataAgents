# ParallelAgents

A benchmark for LLM data-analysis agents (Claude, Codex). Each task hides a
target — a functional dependency, a correlated pair, the cause of a trend spike,
etc. — inside a TPC-DS database at a chosen scale factor; the agent must
discover it, and `ground_truth.sql` grades the answer.

## 0. Setup

- Python 3.10+, `duckdb`, and the `openai-codex` / Claude Code SDKs.
- TPC-DS base databases at `tpcds/databases/base_sf{1,10,100}.duckdb`， downloadable via [tpcds/download_db.py](<./tpcds/download_db.py>).
- `.env` at the repo root:
  ```
  OPENAI_API_KEY=...        # for --agent codex
  OPENAI_API_BASE=...       # OpenAI-compatible endpoint
  ```
  Claude runs use your Claude Code login (or `ANTHROPIC_API_KEY`).

## 1. Tasks

6 tasks under `tasks/`. Each `tasks/<task>/` contains:

- `run.py` — builds a run: a TPC-DS DB at scale `sf` + `task.md` + a SQL answer template.
- `task_vanilla_cmpr*.md` — the three prompt variants (see §2).
- `ground_truth.sql` — the grader.
- `trials/` — archived runs.

| Task | Goal |
|---|---|
| `fd`, `fd_hard` | find the hidden functional dependency (which columns determine a target) |
| `correlated_pairs` | find the correlated column pair |
| `gender_spending_pattern`, `gender_spending_pattern_3` | whether/how male vs. female customers spend differently |
| `habitual_returner_discovery` | the buy→return chain shared by all habitual returners |
| `trend_diagnosis` | the cause of a trend spike |
| `view_reverse_engineering` | reconstruct the SQL of a hidden view |

`_hard` / `_3` suffixes are harder or larger variants of the same problem.

## 2. Run

```bash
python tasks/<task>/run.py \
  --agent codex --model gpt-5.5 \
  --mode vanilla --vanilla-prompt cmpr_eff \
  --sf 10 --run_id 0
```

- `--agent` `codex` | `claude`; `--model` e.g. `gpt-5.5` (codex), `sonnet` / `opus` (claude).
- `--sf` `1` | `10` | `100` — TPC-DS scale factor (dataset size).
- `--vanilla-prompt` `cmpr` | `cmpr_eff` | `cmpr_budg` — prompt variant.
- `--mode` `vanilla` (default) or `duckloop` (sampled-DB wrapper variant).
- Each run is archived as a trial dir (`raw_trace.html` / `.jsonl`, `time.txt`, the answer).
- Runs hard-stop after 10000 s (`--hard-timeout-s`).


