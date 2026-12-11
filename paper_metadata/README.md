# Paper experiments → per-run data

Paper: *Guided Speculation for Efficient Agentic Exploration* (technical report,
`Ruiying-Ma.github.io/data/guided_speculation_tr.pdf`). The paper reports aggregates only; this file maps
every experiment to the trial folders and the finest-grained files behind each number.

Paths are relative to `~/ParallelAgents` unless they start with `~` or `gs://`
(`gs://` = `gs://ruiyingm-260511-parallel-exp`). Naming: **Guide** = `duckloop_wrap_pool_pertable` (DuckDB) /
`duckloop_wrap_pool_pertable_pg_hdd` (PG) trials; **vanilla** = `vanilla_cmpr_budg[_pg_hdd]`. Model = Codex
gpt-5.6-sol, effort high, "R prompt". Run times are always from the trial's `time.txt`
(End-to-End / LLM Total / Tool Execution); cost = `results_main/compute_metrics.py`
`cost_usd(token_usage(trial_dir))` at list price ($4 / $0.40 cached / $20 per 1M tokens).

Task ↔ template: T1 = `correlated_pairs`, T1(v2) = `correlated_pairs_v2`; T2 = `fd_hard`, T2(a) = `fd_hard_a`;
T3 = `gender_spending_pattern`, T3(b) = `_b`, T3(c) = `_c`; T4 = `habitual_returner_discovery_v2`,
T4(v1) = `habitual_returner_discovery_v2_v1`; T5 = `trend_diagnosis_a`, T5(c) = `trend_diagnosis_a_c`.

## Files in this directory

| File | Rows | What |
|---|---|---|
| `main_runs.tsv` | 1,760 | One row per main-experiment run (§7.3): template, task, db, sf, agent, trial_folder, local_path, e2e_s, llm_s, tool_s, cost_usd, correct, status, verdict_source, grader_note |
| `killed_2h_runs.tsv` | 15 | 2-hour kills found in the on-VM queue logs (`rc=124 TIMEOUT after 2h`): task, db, sf, run id, start time |
| `table7_sample_size_runs.tsv` | 28 | Per-run rows of Guide(÷5)=φ0.2 and Guide(×5)=φ5 (Table 7) |
| `build_main_runs.py`, `build_table7_runs.py` | – | Scripts that rebuild the two TSVs (from the verdict files, trial `time.txt`, `verdict.json`, token usage) |

Checks done (2026-12-02): from `main_runs.tsv`, every tool time and accuracy in Table 4, Table 5 and the T4(v1)
DuckDB speedups (2.6×/5.0×/2.0×/15.5×) reproduce exactly. From `table7_sample_size_runs.tsv` + `main_runs.tsv`,
all of Table 7 reproduces. Table 6 reproduces with `results_loop_modes/rounds/paper_numbers.py`. Table 3 and
Table 9 reproduce from the files listed below.

## §7.3 Main results — Tables 3, 4, 5, Figure 3, §7.3.1 kill count, §7.3.3

**Runs:** 88 workloads (11 tasks × sf10/20/40/80 × DuckDB/PG) × {vanilla, Guide} × 10 = 1,760 runs →
`paper_metadata/main_runs.tsv` (column `local_path` = trial folder; `n_local_copies` > 1 means duplicates exist).

| Paper item | Finest-grained source | Notes |
|---|---|---|
| Table 4, Fig. 3, Table 5, §7.3.3 (tool time, accuracy) | `paper_metadata/main_runs.tsv`; also `analysis/runned_candidates_10runs/work/tool_runs10.json` (1,760 × `{cell, db, role, acc, tool, id}`) | Killed / OOM runs count as tool = 7200 s, accuracy 0 |
| Verdicts sf10–40 | `results_main_aug_aug/verdicts_R_tab_regraded.tsv` (468 original R-tab runs), `results_main_aug_aug/verdicts.tsv` (849 r21 top-up runs) | Grader + rules: `results_main_aug_aug/summary.md` |
| Verdicts sf80 | `verdict.json` in each sf80 trial folder; `~/regrade80/runs_graded.json` (428), `~/regrade80/verdicts/*.json`, raw grader output `~/regrade80/answers*/results_*.tsv` | Scripts `~/regrade80/{grade21,collect80,write_verdicts,kept80}.py` |
| Table 4 cost | `main_runs.tsv` `cost_usd` (recomputed from each trial's token usage); r21 runs also in `verdicts.tsv` col `cost_usd` | ⚠ Killed runs have no trace → no cost. The recomputed means match the paper except for vanilla cells containing kills/older runs (e.g. sf80 PG vanilla 1.34 vs paper 1.51; others within $0.02). The R-tab per-run cost files used for the sheet (`g21old/old_costs.json`, `g21/st20_cache.json`, scratchpad) no longer exist; per-setting means are in `parallel_results/sheet_by_prompt/R_prompt/manifest.tsv` and `results_main_aug_aug/summary.md` |
| §7.3.1 "17 of 880 vanilla runs killed by the 2-hour limit; none of Guide's" | `main_runs.tsv` column `status`: 16 × `killed_2h` + 1 × `oom_killed_no_time_txt` (T5(c) sf80 PG, `OOM_KILLED.txt` in folder) = 17; list also in row 0 of `analysis/runned_candidates_10runs/work/sheet10_vals.json` | 2 R-tab vanilla runs ran > 2 h before the limit existed (`over_2h_no_kill_limit_yet`: T2 sf20 PG 8387 s, T3 sf40 DuckDB 8241 s) and are counted with their real times |
| Table 3 (#queries, #batches) | Aggregates: `analysis/runned_candidates_10runs/work/sheet10_vals.json` (row 104 = vanilla 310 / 863 runs; row 248 = Guide 7,088 / 5.8 batches / 1,030 per batch over 880 runs), structured in `sheet10.json`; joined by `merge10.py` | Per-run: `manifest.json`, `final_vanilla.json` (vanilla distinct queries per trial: `wh`, `all`, `python`, …), `loop_rows.json` (Guide, one entry per `con.loop` batch with per-round counts) in each of `analysis/runned_candidates_7runs/work/` (7 kept runs, sf10–40), `analysis/runned_candidates_7runs/sf80/work/` (sf80), `analysis/runned_candidates_10runs/work/` (the 3 other runs). Flat per-run TSVs for the 7 kept runs: `results_main_aug_aug/runned_candidates_7runs{,_sf80}.tsv`. Vanilla splitting rules: `analysis/runned_candidates_7runs/work/rules_*.md`, `fam_*.py`. Replayed statements: `van_rows3.json` (117 MB) |

**Trial folders:** all 1,745 runs that left a folder are local. ⚠ The 15 runs in `killed_2h_runs.tsv` (3 r21 sf10/40
+ 12 sf80, all vanilla) never uploaded a folder (no trace exists anywhere); the R-tab T4(v1) sf40 PG kill has a partial
folder (`…_run2_killed`). The paper says trajectories are public, so these 15 runs have no trajectory to publish.

## §7.4 Interaction-plan ablation — Figure 4, Table 6

5 workloads (one task per template, DuckDB sf40) × {vanilla, Guide, Verify=V1, Prune-Verify=V2, Predict-Verify=V3} × 10 = 250 runs.

| Paper item | Source |
|---|---|
| Runs | `results_loop_modes/trial_manifest.tsv` (250 × `workload task agent acc e2e_s tool_s local_folder`); vanilla/Guide rows are the sf40 DuckDB runs of `main_runs.tsv` |
| Fig. 4 (accuracy, tool time) | `results_loop_modes/ablation_runs.json` (25 keys `T1|V1` …, 10 runs each `{id, a, e, t, c}`; c = cost), built by `build_ablation_tab.py`; V1–V3 verdicts in `results_loop_modes/verdicts.tsv` (150), grading in `results_loop_modes/grading/` |
| Table 6 (time per round per batch) | `results_loop_modes/rounds/probes.json`: per `con.loop` batch (`probe`) of each agent: `{w, run, pred, N, t1, n1, go2, t2, n2, n_rest, go3, t3, n3}`; built by `rounds.py`, aggregated by `paper_numbers.py` (run from repo root) |

## §7.5 System components — Table 7 (sample sizes), Table 8, Figure 5, Table 9

| Paper item | Source |
|---|---|
| Table 7, Guide(÷5)/(×5) | `paper_metadata/table7_sample_size_runs.tsv`. Trial folders: T1/T2 in `results_ablation/sampling_param/{correlated_pairs,fd_hard}/{div5,x5}/` (3 runs each; verdicts `verdicts_ablation.tsv`); T5 in `parallel_results/trend_diagnosis_a/trials/*_261201_*` (φ0.2 runs 30–39: 9 valid; φ5 runs 50–59: 7 incl. frozen run 50 in `trials_frozen_t5/`). ⚠ T5 grading dir is gone; verdicts are kept in the TSV and in sheet tab "Sample size (sf10)" rows 108–140. Excluded T5 runs (Arena 402s / PG permission error): `parallel_results/trend_diagnosis_a/trials_invalid_t5_{402,noperm}/` |
| Table 7, Guide(default) and vanilla | T1/T2/T5 sf10 DuckDB rows of `main_runs.tsv` |
| Table 8 (data creation / query execution / feedback per round) | `analysis/mat_time/rounds_breakdown.tsv` (4,518 batches × `r1_prefix_setup r1_exec r1_after r2_exec r2_after_stats r3_setup r3_exec r3_after_stddev`), built by `rounds_breakdown.py`; sample-materialization times `mat_printed.tsv`, `mat_per_trial.json` (`parse_mat.py`). ⚠ The script that averaged these into Table 8 wasn't found; plain column means reproduce some cells (r1 exec 0.73 / 2.03, r3 feedback 3.51 / 15.76) but not all, so the exact aggregation rule (e.g. how unexecuted rounds count) needs confirming |
| Figure 5 (predicted vs actual next-round time) | `analysis/mat_time/probes_10runs.json` (880 trials, 4,518 batches): predicted `pred.loop_rest[1]` vs actual `t2` (round 1→2) and `pred.loop_tier[1]` vs `t3` (round 2→3); built by `probes_10runs.py` |
| Table 9 batches | `results_main/abl/parallel_vs_batch_sf1/calls.json` (28 batches: 13 DuckDB / 9,352 queries, 15 PG / 16,967 queries) and `calls/<batch>/queries.json` (SQL) |
| Table 9, parallel | `results_main/abl/parallel_vs_batch_sf1/runs/<batch>/loop/{events.csv, summary.json, run_status.json, sys.csv}` (`events.csv` = one row per query: worker, t_start, t_end, secs, rows, ok, error); older sf1 runs in `~/mig_archive/bucket/abl_parallel_sf1/` |
| Table 9, UNION ALL | Per-batch summary `results_main/abl/parallel_vs_batch_sf1/unionall.md`. ⚠ Raw runs only in `gs://abl_unionall_sf1/<task>/runs/<batch>/{unionall,unionall_deep}/` + `done.tsv` (322 MB), not downloaded. Code: `analysis/abl_parallel/` (`runner.py`, `worker_driver_ua.sh`) |

## Not covered / gaps
- Intro and §7 headline numbers ("$3.1K and 540 hours", "1.7–5.1×") are aggregates over the sources above; no separate file.
- Per-run costs of killed runs and the original R-tab cost cache (see Table 4 row).
- T5 sample-size grading artifacts (only verdicts survive).
- The Table 8 aggregation script.
