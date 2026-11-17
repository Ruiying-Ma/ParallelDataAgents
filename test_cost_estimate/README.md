# test_cost_estimate — microbenchmark for the sample-based cost estimator

Real agent-written `con.loop` / `con.execute` snippets that ran on the SMALL
sample and printed a full-data / larger-sample time estimate. Use them to test
the estimator in `duckloop_variants/loop_sample_db/wrap/cost_estimate/`.

## Layout

```
<task>/<trial_dirname>/<card>.py
```

`<card>` is the `#N` card number of the c-llm card in the trial's
`raw_trace.html` where the snippet was written and run. Each `.py` is a complete,
self-contained script (built by replaying the trial's file operations), so it can
be run directly against that task's sample database.

Trials collected (5 tasks x 3 trials, all `wrap_pool_sf100_gpt-5.6-sol`):

| task | trials | snippets |
|---|---|---|
| correlated_pairs | 260821_234120, 260822_002624, 260822_002725 | 29 |
| fd_hard | 260827_223551, 260828_051210, 260828_173313 | 21 |
| gender_spending_pattern | 260818_082758, 260818_082801, 260818_082904 | 31 |
| gender_spending_pattern_hard | 260818_180543, 260818_180640, 260818_180650 | 16 |
| habitual_returner_discovery | 260814_090225, 260814_090228, 260814_091257 | 33 |

Total: 130 snippets.

## Selection rules (see extract_snippets.py)

A card's run is extracted iff:

1. It runs a script that uses `con.loop(` or `con.execute(`.
2. The run succeeded and projected a TIER estimate: some output card in the run's
   window contains an estimate for a **larger sample** or the **full data**
   (`Estimated time on a larger sample|the full data` for `con.execute`; `... on a
   larger sample|the full data ... is estimated at` for `con.loop`) with no
   `Traceback`. Exit status is ignored: these runs block at the interactive
   `[Y/N]` prompt, so they are captured as "Process running with session ID ...",
   never "exited with code 0". `con.loop` sweeps background and are polled over
   several cards, so the estimate can appear a few cards after the run card.
3. Named `<card>.py` by the c-llm run card's number.
4. Self-contained: every c-llm bash command is replayed in a sandbox in trace
   order (heredoc `cat >`, `apply_patch`, `cp`/`sed`/`perl -pi`, `python -c`
   splices), only the DuckDB run itself neutralised. A script built from an
   earlier file is snapshotted whole, so no cross-file references remain to align.

## Regenerate

```
python extract_snippets.py <trial>/raw_trace.html <out_dir>
```
