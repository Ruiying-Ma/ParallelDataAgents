# Trace analysis (sf10)

Qualitative analysis of the agent traces behind `results/sf10_loop_vs_vanilla.png`:
4 tasks x {DuckDB, PostgreSQL} x {vanilla, loop} x 3 runs = 48 trials.

- `build_manifest.py` -> `manifest.tsv`: one row per trial (task, db, variant, prompt, run,
  verdict, End-to-End / LLM / Tool seconds, LLM steps, trial folder). Trials are referenced
  in place, not copied:
  - loop: `results/<db>/sf10/<task>/` (cp, hr_v2 = old prompt; fd_hard, gsp = new prompt)
  - vanilla: `results_old/<db>/sf10/<task>/` (read-only)
- Each trial folder has `raw_trace.jsonl` / `raw_trace.html` (the agent trace), `time.txt`,
  and the deliverable (vanilla: top level; loop: `work/`).

Analysis scripts and their outputs go in this folder.

## Scripts

- `plot_sf10_noloop.py` -> `sf10_noloop_vs_loop_vs_vanilla.png`: cp and gsp, vanilla vs noloop
  (duckloop without `con.loop`) vs duckloop.
- `count_loop_queries.py` -> `results_main/loop_query_counts.md` (per trial) and
  `results_main/loop_query_counts_loops.tsv` (per `con.loop` call): per successfully launched
  call, the queries issued (N) and the queries truly run in stage 1 (first small-sample batch),
  stage 2 (rest of the small-sample pass) and stage 3 (survivors on the larger sample), each split
  into ran-to-end / killed by timeout. N is cross-checked by re-running the agent's Python against
  a mock `duckdb` / `psycopg`.
- `count_loop_calls.py` -> `results_main/loop_call_counts.md`: successful `con.loop` calls per
  loop trial (no error raised), re-using `count_loop_queries.py`'s trace parsing.
- `count_vanilla_queries.py` -> `results_main/vanilla_query_counts.md` (+ `_statements.tsv`): method B
  for the vanilla trials -- data statements counted by re-running the agent's Python against a mock
  `duckdb` / `psycopg`; bounds `≥certain (≈estimate)` because the mock cannot follow data-dependent control flow.
- `replay_vanilla_queries.py` + `replay_shim.py` + `replay_worker.sh` -> `results_main/vanilla_query_counts_replay.md`
  (+ `_replay_statements.tsv`): method A -- the same programs re-run on each task's worker against the real
  sf10 database (fresh DuckDB copy / fresh PG `warehouse` copy), every statement logged by a wrapper around the
  genuine drivers; each process gets the wall time it had in the trace. Per-trial JSONs in `replay_out/`
  (also `gs://ruiyingm-260511-parallel-exp/replay/<task>/`). `python analysis/replay_vanilla_queries.py report`
  rebuilds the tables.
- `count_noloop_queries.py` -> `results_ablation/noloop/query_counts.md` (+ `query_counts_calls.tsv`): queries run
  by the noloop trials (wrapper with only `con.execute`): per `con.execute` call, the runs on the small sample /
  larger sample / full data from `duckloop_events.jsonl` (speculative runs included), labelled data / metadata /
  ... by matching the mock replay's statements (or the runner script's command line / `.sql` file) to the calls;
  compared with the vanilla and loop counts of the same trials in `results_main/`.
