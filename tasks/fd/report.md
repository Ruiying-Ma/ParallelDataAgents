# Functional-Dependency Discovery (`tasks/fd`): Trace Analysis

Model: `claude-opus-4-7`,
scale factor `sf1`.

---

## 1. The task

The agent must find the **smallest, semantically-meaningful set of attributes
that functionally determines** the synthetic column `ss_visit_segment` in a
TPC-DS `db.duckdb` (the answer spans five cross-table attributes), and explain
the mapping.

---

## 2. duckloop

**Barebone (no optimization).** `duckloop` is a drop-in `duckdb` wrapper whose
`con.loop(template, …)` executes SQL queries **one at a time** — one `con.execute` round-trip per query — and
concatenates their DataFrames into one result; no materialization, no batching,
no sampling.

**Three optimizations** (described here in their *print-result-immediately*
form, which [Section 4](#4-ablation-does-printing-ratio-df-matter) ablates):

- **Materialization** — a shared expensive intermediate is declared once in
  `prefix` as a `WITH name AS (…)` CTE and materialized to a real table that live across connections (in contrast to a temp table that live within the connection where it is created), so
  every iteration can reuse it.
- **Parallelism** — instead of one query per round-trip (in barebone), 4 rendered queries
  are fused into a single `UNION ALL` statement and run in one shot (in batches),
  so DuckDB executes the independent queries together as parallel pipelines and
  round-trips collapse.
- **Sampling** — `con.loop` becomes a generator that streams `(ratio, df)` 
  slices (via `yield`) at sampling fraction `ratio`: each `df` is the execution result of 4 queries (fused by `UNION ALL` over the sampled table, as described above in Parallelism); once one fused query finishes, duckloop *prints its `df` immediately* and then `yield` , so the agent gets an early read on a 10% sample and
  can choose to `break` long before a full scan finishes. Three variants:
  - **multi-ratio** — fixed sampling schedule `(0.1, 1.0)`: first loop over a sample of ratio 10 % (as a preview), then loop over the full data; the agent cannot temper with the sampling mechanism (but can kill the program at any time)
  - **tunable-ratio** — the agent passes `sample_ratio`; `≤0.1` runs one
    pass with that ratio, `>0.1` runs a `0.1` preview then `sample_ratio`.
  - **direct-ratio** — the agent passes `sample_ratio` and exactly one pass runs
    at that ratio.

---

## 3. Results

Five settings (the barebone, vanilla, and the three *print-immediately* sampling
variants).


| Setting | Description |
|---|---|
| **Vanilla** | No duckloop provided (plain duckdb) |
| **No-opt** | duckloop, barebone (no materialize / parallel / sample) |
| **Multi-ratio** | duckloop, all opts, multi-ratio sampling, prints `(ratio, df)` immediately |
| **Tunable-ratio** | duckloop, all opts, tunable-ratio sampling, prints `(ratio, df)` immediately |
| **Direct-ratio** | duckloop, all opts, direct-ratio sampling, prints `(ratio, df)` immediately |

### Table 1 — End-to-end latency split

*What it shows:* how each run's total wall-clock divides between LLM thinking and tool execution, alongside how many of each call it made.

*Columns*:
- **e2e** — end-to-end wall-clock, from the first user message to the last step.
- **LLM (ratio)** — total time spent in LLM steps (the agent thinking / emitting tool calls), and its share of e2e.
- **Tool (ratio)** — e2e − LLM: wall-clock outside LLM steps, i.e. tool execution including any time spent waiting/idling on tools, and its share of e2e.
- **#LLM calls** — number of LLM steps.
- **#Tool calls** — number of tool steps.
- **Cost** — total LLM API cost (USD), summed over every message's token usage in `raw_trace.jsonl` at the Claude Opus 4.7 rate card (input $5, output $25, cache-read $0.50, cache-write 5m $6.25, cache-write 1h $10, per Mtok). Computed by `trace_cost.py`.

| Setting | e2e | LLM (ratio) | Tool (ratio) | #LLM calls | #Tool calls | Cost |
|---|---|---|---|---|---|---|
| Vanilla | 5760.6s | 1086.6s (19%) | 4674.0s (81%) | 79 | 78 | $7.30 |
| No-opt | 6072.5s | 831.6s (14%) | 5241.0s (86%) | 75 | 74 | $6.38 |
| Multi-ratio | **2265.4s** | 1307.9s (58%) | 957.5s (42%) | 102 | 101 | $11.14 |
| Tunable-ratio | **2156.0s** | 916.9s (43%) | 1239.2s (57%) | 80 | 79 | $7.16 |
| Direct-ratio | 3225.6s | 1090.3s (34%) | 2135.3s (66%) | 85 | 84 | $8.34 |




The two un-optimized settings (vanilla, no-opt) take ~2.6–2.8× longer end-to-end, and spend
80–86% of it in tool execution; the optimized settings cut tool time sharply and
shift the balance back toward LLM thinking.

### Table 2 — Tool-execution breakdown

*What it shows:* where each run's tool-execution time (the Tool column of Table 1) went — background time vs. genuine large work vs. small quick calls.

*Columns*: Each column is split into a count (#) and a wall-clock time subcolumn;
the duckloop share (tool calls that actually ran `con.loop`, as opposed to raw
duckdb or hand-written Python for-loops) is in parentheses. A tool call's
duration is measured from when it is issued (the end of the preceding LLM step)
until its result returns. Every tool call is in **exactly one** of the following category:

- **background** — a tool call that is pushed to background. It is the
  sum of three things:
  1. *foreground running* — time spent on running foreground. In Claude Code, a foreground tool call that exceeded ~120s will be
     auto-moved to the background by the harness (See `CLAUDE_AUTO_BACKGROUND_TASKS` env var in [official docs](https://code.claude.com/docs/en/env-vars)); each
     contributes the ~120s it ran in the foreground before being pushed.
  2. *waiting* — time spent on issuing and running tool calls whose only job is to wait on this
     already-backgrounded task: `TaskOutput`, `TaskStop`, or a Bash that just
     `time.sleep(...)`s / polls.
  3. *idling* — wall-clock that falls inside no single tool call at all
     (notification gaps, `ScheduleWakeup` sleeps); i.e. Tool execution (in table 1) minus the
     sum of all individual tool-call durations.

  The duckloop share here counts only the *foreground running* portion, since when a loop is moved to background, the agent may call and run other tools in the foreground that occupise the *waiting/idling time*.
- **large** — a tool call that ran
  **≥30s** in the foreground but was never pushed back to the background: a genuine long-running computation (e.g. a real
  sweep).
- **small** — a tool call that ran
  **<30s** (and therefore has never been pushed to background): quick reads, edits, small queries, tiny sweeps, `TaskCreate`/`TaskUpdate`, etc.

Vanilla has no duckloop, so its duckloop split is n/a.

| Setting | background # | background time | large # | large time | small # | small time |
|---|---|---|---|---|---|---|
| Vanilla | 4 (n/a) | 3297.0s (n/a) | 8 (n/a) | 1227.1s (n/a) | 59 (n/a) | 150.0s (n/a) |
| No-opt | 3 (2) | 4965.3s (241.3s) | 3 (3) | 187.9s (187.9s) | 58 (1) | 87.8s (9.0s) |
| Multi-ratio | 2 (1) | 241.1s (120.4s) | 9 (6) | 511.3s (289.0s) | 88 (3) | 205.1s (19.7s) |
| Tunable-ratio | 3 (3) | 955.2s (361.9s) | 1 (1) | 76.4s (76.4s) | 69 (14) | 207.6s (143.7s) |
| Direct-ratio | 3 (3) | 1863.0s (362.3s) | 1 (0) | 38.0s (0.0s) | 74 (6) | 234.3s (104.3s) |



No-opt burns 4965s and Vanilla 3297s
of pure overhead — the agent launches a long blocking sweep, the harness pushes
it to the background, and the agent then idles/polls for thousands of seconds.

The optimized settings cut that overhead by 3–20×. We suspect that materialization and sampling makes each sweep runs faster.
For more analysis about the effects of sampling, see [Table 3](#table-3--duckloop-usage-kills-and-sampling).

### Table 3 — duckloop usage, kills, and sampling

*What it shows:* how much each run actually use duckloop's `con.loop` — its usage rate, how long it let work run before killing it, and how often it requested sampling.

*Columns:*
- **tool calls using duckloop** — number (and % of all tool calls) of tool call that actually used `con.loop`.
- **# killed tool calls (duckloop)** — sometimes the agent starts a long-running process and then kills it before it finishes (either by `TaskStop`-ing a still-running background task, or by running a bash `kill <pid>` that we trace back to the call that launched the process). This column reports how many launching tool calls were killed before finishing; the duckloop share — those that ran `con.loop` — is in parentheses.
- **avg initiate→kill interval (duckloop)** — For each killed call, we measure its *initiate→kill interval*: the wall-clock from when the process was launched to when it was killed (i.e. how long it ran before the agent gave up on it). This column reports the **average of those intervals** across all killed calls; the number in parentheses is the same average computed over only the killed calls that ran `con.loop`.
- **# calls with sample_ratio<1** — of the inline `con.loop` calls, how many specified `sample_ratio=x` with 0<x<1. The motivation is to check whether the agent *actually uses* sampling when the library lets it. Only two variants expose a caller-settable `sample_ratio` argument — **tunable-ratio** and **direct-ratio** — so this column tells us, for those two, whether the agent took the opportunity to sample (a non-zero count) or ignored it and just ran the full data (zero). (The other settings have no such knob: **multi-ratio** fixes the schedule internally, and **vanilla**/**no-opt** have no sampling at all.)

| Setting | tool calls using duckloop | # killed tool calls (duckloop) | avg initiate→kill interval (duckloop) | # calls with sample_ratio<1 |
|---|---|---|---|---|
| Vanilla | n/a (no duckloop) | 1 (n/a) | 1234.6s (n/a) | n/a |
| No-opt | 6 (8%) | 0 (0) | n/a (none killed) | n/a |
| Multi-ratio | 10 (10%) | 2 (1) | 200.0s (147.4s) | n/a |
| Tunable-ratio | 19 (24%) | 1 (1) | 330.1s (330.1s) | **17** |
| Direct-ratio | 9 (11%) | 2 (2) | 293.6s (293.6s) | 0 |


- Claude code agent sometimes write Python for-loop, instead of duckloop's `con.loop(...)` primitive, to loop over SQLs. We observe that one major cause is when the search space is not structured as a Cartesian product. 
  - A structured search space for functional dependency looks like: 
    ```
    col_a <- A={a, b, ...}, col_b <- B={x, y, ...}
    ```
    where agent searches over pairs of (col_a, col_b), with the search space being A×B.
  - A not structured search space may look like:
  ```
  Given five columns (a, b, c, d, e), and a list of other columns A={x, y, ...}, find all five-column candidates that replace two columns from (a, b, c, d, e) with two columns from A.
  ```
  where, instead of using duckloop, agent prefer writing a Python for-loop. **Therefore, as one next step, we plan to refine the prompt by explicitly telling the agent that it can still use duckloop over less structured search space by providing the candidates as a list rather than a Cartesian product.**

- **Does the agent actually leverage sampling via the `sample_ratio`?** Comparing the only two settings that expose `sample_ratio`: **tunable-ratio** did (17 of 19), whereas **direct-ratio** didn't (0).

- Since the agent under **direct-ratio** never set a `sample_ratio` smaller than 1 (i.e., always chooses to run on the full table) the only differences between **direct-ratio** and **No-opt settings** are:
  - **direct-ratio** uses materialization.
  - **direct-ratio** streams `(ratio, df)` and prints immediately after `df` each `df` is calculated, while **No-opt settings** waits until loops finish (no printin, no streaming). **Therefore, as one next step, we plan to run a streaming-based no-opt setting, whereh results are streamed and printed immediately, while no optimizations are used. The goal is to verify that latency reduction come from materialization.**

- Since the agent under **direct-ratio** never set a `sample_ratio` smaller than 1, this means that the agent never come up with the idea of using sampling to prune candidates for FD task. **Therefore, as one next step, we plan to prompt agent explicitly that in FD task, it can first run on a sample, then drops all candidate that violate FD on the sample, before running on the full table. The goal is to make lower primitive achieve latency similar to higher primitive (using higher-level search_attribute primitive, as reported in the course project final paper, the latency is only 12min).**


- Kills are rare across all runs, and only happen on long sweeps that are pushed to background (i.e., background category in [Table 2](#table-2--tool-execution-breakdown)). 
**Therefore, to maximize the effect of duckloop's sampling optimization, as one next step, we plan to either**
  - **disable claude code from pushing tool calls to background, in order to study agent's killing behavior facing foreground-running tools, or**
  - **smaller the time thresholds that agent uses to push foreground tool calls to background (e.g.,  from 2min to 30s), in order to study agents waiting/polling/idling behavior facing background-running tools. Specifically, we want to add an estimation mechanism to duckloop that help agent schedules its waiting/polling when a program is running in backgroun:**
    - **Our observation: sometimes, when a tool call is pushed to background, the agent sleeps a while -> poll the status of this tool call -> sleeps a while -> poll -> ... (repeats this sleep-poll loop) -> kill.**
    - **We want duckloop to proactive provides an estimation, e.g., by telling agent that in the following 10 sec, duckloop will produce 5 results. Therefore, the agent can schedule better facing long-running tool calls, e.g., determining the time to wakeup checking the status, the time to kill the program.**

---

## 4. Ablation: does printing `(ratio, df)` matter?

**Goal.** Show that only streaming `(ratio, df)` via `yield` doesn't work, and that **printing** each streamed `(ratio, df)` as it is produced is
essential, and that it must be built into the library by us — not left for the
agent to add. 
Specifically, with optimization, `con.loop` is a generator (built on Python `yield`): if nobody consumes and
prints it, the slices are computed but invisible. 
The question is whether the
agent reliably prints them itself, or whether the run degrades when the library
doesn't.

**Setting 1 — Multi-ratio, no print**: identical to Multi-ratio
(all optimizations, fixed `(0.1, 1.0)` sampling), **except** the generator does
*not* `print` each `(ratio, df)` as it is yielded — the agent must consume and surface it.

**Setting 2 — Multi-ratio (with print)**: same library,
but each `(ratio, df)` is `print`-ed as it is yielded, so progress is visible
even when the loop runs inside a background script.

### Table 1 — End-to-end latency split

*What it shows:* the LLM-vs-tool time split for the two ablation runs (columns as in Section 3's Table 1).

| Setting | e2e | LLM (ratio) | Tool (ratio) | #LLM calls | #Tool calls | Cost |
|---|---|---|---|---|---|---|
| Multi-ratio, no print | 3438.0s | 1138.8s (33%) | 2299.2s (67%) | 101 | 99 | $8.70 |
| Multi-ratio (with print) | **2265.4s** | 1307.9s (58%) | 957.5s (42%) | 102 | 101 | $11.14 |

### Table 2 — Tool-execution breakdown

*What it shows:* where tool-execution time went for the two ablation runs (columns as in Section 3's Table 2).

| Setting | background # | background time | large # | large time | small # | small time |
|---|---|---|---|---|---|---|
| Multi-ratio, no print | 9 (5) | 1791.6s (603.7s) | 8 (6) | 385.7s (320.3s) | 79 (6) | 121.9s (51.2s) |
| Multi-ratio (with print) | 2 (1) | 241.1s (120.4s) | 9 (6) | 511.3s (289.0s) | 88 (3) | 205.1s (19.7s) |

### Table 3 — duckloop usage, kills, and sampling

*What it shows:* duckloop usage, kills, and sampling for the two ablation runs (columns as in Section 3's Table 3).

| Setting | tool calls using duckloop | # killed tool calls (duckloop) | avg initiate→kill interval (duckloop) | # calls with sample_ratio<1 |
|---|---|---|---|---|
| Multi-ratio, no print | 18 (18%) | 0 (0) | n/a (none killed) | 0 |
| Multi-ratio (with print) | 10 (10%) | 2 (1) | 200.0s (147.4s) | 0 |

Removing the built-in print is costly: end-to-end goes from 2265s to
3438s (+52%), and wasted background time jumps from 241s to **1792s** — driven by
**9 background pushes vs. 2**. 

Without duckloop printing the streaming output, the agent never proactively print them (even though in the prompt we provide hints and examples that tell agent to leverage sampling for real-time inspection and early break). 
The sampling optimizations are present in both runs, but their payoff (early reads and breaks via
sampling) is only realized when the slices are actually surfaced — which the
agent does not reliably arrange on its own. Hence we push printing to duckloop instead of leaving it to agent.
