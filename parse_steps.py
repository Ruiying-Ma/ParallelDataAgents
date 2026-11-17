#!/usr/bin/env python3
"""
Parse Claude Code traces of the `correlated_pairs` trials into per-step metadata.

Each trial's raw_trace.jsonl is a Claude Code conversation. In this task there is
a one-to-one map between an LLM step and its following tool step (except the very
last LLM step, which is the final textual answer and has no tool call). We pair
each LLM step with its tool step and call the pair a "step".

For every step we record:
  - llm_time_s       : duration of the LLM step
  - tool_exec_time_s : duration of the paired tool step (None for the final answer)
  - step_type        : one of {sweep, data_exploration, polling, results_lookup, other}
  - if sweep         : candidates list, num_swept, num_printed, results_persisted
  - if data_exploration : list of stat function-forms (e.g. "COUNT(DISTINCT col)")

Step-type labelling and the sweep / data_exploration stat extraction are done with
SINGLE Haiku LLM calls, made through the `claude` CLI in a locked-down single-turn,
no-tools, custom-system-prompt mode so each call is one stateless completion
(authenticated via the user's Claude subscription — no API key needed).

Output: steps_analysis.json written inside each trial directory.

Usage:
    python parse_steps.py                 # process all valid claude-opus trials
    python parse_steps.py --dirs <dir>... # only these trial dirs
    python parse_steps.py --workers 8     # parallelism for LLM calls (default 6)
    python parse_steps.py --force         # re-run dirs that already have output
    python parse_steps.py --dry-run       # build steps + print, no LLM calls
"""
import argparse
import json
import os
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

# Reuse the battle-tested step builder from parse_trace.py.
sys.path.insert(0, str(Path(__file__).parent))
from parse_trace import build_steps  # noqa: E402

TRIALS_DIR = Path(__file__).parent / "tasks" / "correlated_pairs" / "trials"
MODEL = "haiku"
# head/tail character budget for the (deduped) step text fed to the LLM.
HEAD_CHARS = 9000
TAIL_CHARS = 4000


# ── claude CLI single-call wrapper ──────────────────────────────────────────────

SYS_PROMPT = (
    "You are a precise classifier and information extractor for analysing the "
    "steps of a data-analysis agent. You always reply with a single valid JSON "
    "object and nothing else: no prose, no markdown fences, no explanation "
    "outside the JSON."
)

# LLM backend, selectable at runtime. "openai" uses the OpenAI SDK with the key in
# .env (default); "claude" drives the claude CLI (subscription OAuth).
PROVIDER = "openai"          # "openai" | "claude"
OPENAI_MODEL = "gpt-5.4-nano"
_OAI_CLIENT = None


def _openai_client():
    global _OAI_CLIENT
    if _OAI_CLIENT is None:
        from openai import OpenAI
        from dotenv import dotenv_values
        env = dotenv_values(Path(__file__).parent / ".env")
        _OAI_CLIENT = OpenAI(api_key=env.get("OPENAI_API_KEY"),
                             base_url=(env.get("OPENAI_API_BASE") or None))
    return _OAI_CLIENT


def call_openai(prompt: str, retries: int = 3):
    """One stateless OpenAI chat completion (JSON mode). Returns a parsed dict."""
    client = _openai_client()
    msgs = [{"role": "system", "content": SYS_PROMPT},
            {"role": "user", "content": prompt}]
    for _ in range(retries):
        txt = None
        try:
            r = client.chat.completions.create(
                model=OPENAI_MODEL, messages=msgs,
                response_format={"type": "json_object"})
            txt = r.choices[0].message.content
        except Exception:
            try:                                   # retry once without JSON mode
                r = client.chat.completions.create(model=OPENAI_MODEL, messages=msgs)
                txt = r.choices[0].message.content
            except Exception:
                continue
        obj = _extract_json(txt)
        if obj is not None:
            return obj
    return None


def _extract_json(text: str):
    """Pull the first JSON object out of an LLM reply (handles ``` fences)."""
    if not text:
        return None
    t = text.strip()
    # strip code fences if present
    if t.startswith("```"):
        t = re.sub(r"^```[a-zA-Z]*\n?", "", t)
        t = re.sub(r"\n?```$", "", t).strip()
    # fast path
    try:
        return json.loads(t)
    except Exception:
        pass
    # fall back to the outermost {...}
    start = t.find("{")
    end = t.rfind("}")
    if start != -1 and end != -1 and end > start:
        try:
            return json.loads(t[start:end + 1])
        except Exception:
            return None
    return None


def call_llm(prompt: str, retries: int = 3):
    """One stateless LLM completion returning a parsed JSON dict (or None).
    Dispatches to the configured PROVIDER. The claude path is a locked-down,
    single-turn, no-tools CLI call (subscription OAuth); the openai path is a
    JSON-mode chat completion."""
    if PROVIDER == "openai":
        return call_openai(prompt, retries)
    cmd = [
        "claude", "-p", prompt,
        "--model", MODEL,
        "--max-turns", "1",
        "--tools", "",
        "--system-prompt", SYS_PROMPT,
        "--output-format", "json",
    ]
    for _ in range(retries):
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
        except subprocess.TimeoutExpired:
            continue
        if proc.returncode != 0:
            continue
        try:
            wrapper = json.loads(proc.stdout)
        except Exception:
            continue
        obj = _extract_json(wrapper.get("result", ""))
        if obj is not None:
            return obj
    return None


# ── Step text rendering (dedup LLM content vs tool content) ─────────────────────

def _tool_input_text(name: str, inp: dict) -> str:
    """Compact text for a tool call's INPUT (rendered once, from the LLM step)."""
    if name == "Bash":
        cmd = inp.get("command", "")
        desc = inp.get("description", "")
        bg = " [run_in_background]" if inp.get("run_in_background") else ""
        head = f"# {desc}\n" if desc else ""
        return f"{head}$ {cmd}{bg}"
    if name == "Write":
        return f"Write file: {inp.get('file_path', '')}\n{inp.get('content', '')}"
    if name == "Edit":
        return (f"Edit file: {inp.get('file_path', '')}\n"
                f"- {inp.get('old_string', '')}\n+ {inp.get('new_string', '')}")
    if name == "Read":
        return f"Read file: {inp.get('file_path', '')}"
    # generic (ToolSearch, TaskCreate, TaskUpdate, TaskOutput, ScheduleWakeup, ...)
    return json.dumps(inp, default=str)


def _result_text(result: dict) -> str:
    """Extract plain text from a tool_result content (string or block list)."""
    c = result.get("content", "")
    if isinstance(c, list):
        parts = []
        for b in c:
            if isinstance(b, dict) and b.get("type") == "text":
                parts.append(b.get("text", ""))
        c = "\n".join(parts)
    return str(c)


def _truncate(s: str) -> str:
    if len(s) <= HEAD_CHARS + TAIL_CHARS:
        return s
    return (s[:HEAD_CHARS]
            + f"\n... [truncated {len(s) - HEAD_CHARS - TAIL_CHARS} chars] ...\n"
            + s[-TAIL_CHARS:])


def render_step_input(llm: dict, tool: dict | None) -> str:
    """Build a single deduped text block describing the step for the LLM.

    The tool-call INPUT (e.g. the Bash command) is echoed in both the LLM step
    (as a tool_use block) and the tool step (as context). We render it ONCE here,
    from the LLM step, and add ONLY the tool's OUTPUT from the tool step — keeping
    the LLM's thinking / short summary phrases, which appear only on the LLM side.
    """
    blocks = [b for b in llm.get("content", []) if isinstance(b, dict)]
    thinking = "\n".join(b.get("thinking", "") for b in blocks if b.get("type") == "thinking")
    notes = "\n".join(b.get("text", "") for b in blocks if b.get("type") == "text")
    tool_uses = [b for b in blocks if b.get("type") == "tool_use"]

    parts = []
    if thinking.strip():
        parts.append("[ASSISTANT THINKING]\n" + thinking.strip())
    if notes.strip():
        parts.append("[ASSISTANT NOTE]\n" + notes.strip())
    for b in tool_uses:
        name = b.get("name", "?")
        parts.append(f"[TOOL CALL: {name}]\n" + _tool_input_text(name, b.get("input", {})))

    if tool is not None:
        uses_ctx = tool.get("uses", {})
        for tr in tool.get("results", []):
            uid = tr.get("tool_use_id", "")
            name = uses_ctx.get(uid, {}).get("name", "?")
            err = " (ERROR)" if tr.get("is_error") else ""
            out = _result_text(tr).strip()
            if out:
                parts.append(f"[TOOL RESULT: {name}{err}]\n" + out)
    else:
        parts.append("[NO TOOL CALL — this is the final answer]")

    return _truncate("\n\n".join(parts))


# ── Step pairing ────────────────────────────────────────────────────────────────

def pair_steps(steps: list) -> list:
    """Pair each LLM step with the tool step that immediately follows it.

    Returns a list of dicts: {llm, tool|None, llm_time_s, tool_exec_time_s|None}.
    User steps are skipped (only the initial task prompt exists for these traces).
    """
    paired = []
    i = 0
    while i < len(steps):
        s = steps[i]
        if s["kind"] != "llm":
            i += 1
            continue
        tool = None
        if i + 1 < len(steps) and steps[i + 1]["kind"] == "tool":
            tool = steps[i + 1]
        paired.append({
            "llm": s,
            "tool": tool,
            "llm_time_s": round((s["end_ms"] - s["start_ms"]) / 1000, 2),
            "tool_exec_time_s": (round((tool["end_ms"] - tool["start_ms"]) / 1000, 2)
                                 if tool is not None else None),
        })
        i += 2 if tool is not None else 1
    return paired


# ── LLM prompts ─────────────────────────────────────────────────────────────────

LABEL_PROMPT = """\
You are labelling ONE step of an agent solving this task: find the most correlated \
pair of columns in a DuckDB database by sweeping candidate column pairs (computing \
their Pearson correlation under various joins/aggregations).

A step = the agent's reasoning + ONE tool call + that tool's result. Classify the \
step into EXACTLY ONE of these types:

1. "sweep" — COMPUTES THE PEARSON CORRELATION for one or more candidate \
column-pairs (the task's target metric). This is "sweep" REGARDLESS OF HOW MANY \
pairs — a large programmatic loop/ranking over many candidates AND a small ad-hoc \
check of just a few hand-picked or hard-coded pairs are BOTH "sweep", because both \
compute corr() between candidate columns to look for a correlated pair. Signals: \
corr(...) / CORR / Pearson over candidate columns; running correlation_discovery.py \
with a --sweep*/--within/--grain/--all flag; an inline query/script that computes \
correlation(s) for candidate pair(s); output reporting r values ("r=0.62", "N pairs \
evaluated", a ranked list). If it LAUNCHES the sweep as a background job (result \
says "Command running in background with ID ..."), it is STILL "sweep" — NOT \
"polling".

2. "data_exploration" — inspects the database to understand its structure or \
contents WITHOUT computing any candidate-pair correlation. Signals: listing tables, \
row counts, column names/types, distinct-value counts, min/max/mean/stddev/median, \
value samples, coverage/overlap checks, null counts. It computes DESCRIPTIVE \
statistics ABOUT columns/tables. The moment a step computes corr()/Pearson between \
candidate columns, it is "sweep", NOT data_exploration.

3. "polling" — waits on or checks the STATUS or RESULT of a SEPARATELY-RUNNING \
(background) script started in an earlier step. Signals: ScheduleWakeup / sleep; \
calling TaskOutput / BashOutput; results containing <retrieval_status>, \
<status>running</status> or <status>completed</status>; reading the final output \
of that background job once it finishes. (Polling NEVER launches the job itself.)

4. "results_lookup" — reads previously-computed, stored sweep results from disk \
(e.g. reading results/sweep_cross.json, results/sweep_intra.json) produced by an \
EARLIER run, instead of recomputing them.

5. "other" — anything else: writing or editing the correlation_discovery.py \
script, ToolSearch (loading tool schemas), creating/updating a task tracker \
(TaskCreate/TaskUpdate), the final textual answer, or any step fitting none above.

Disambiguation:
- sweep vs data_exploration: computes corr()/Pearson between candidate columns → \
sweep (even for a single pair or a few hard-coded ones). Only descriptive stats, no \
correlation → data_exploration.
- launching a (background) sweep → sweep; later checking that job → polling.
- recomputing a sweep → sweep; reading a saved sweep file → results_lookup.

Reply with ONLY this JSON:
{{"step_type": "sweep|data_exploration|polling|results_lookup|other", "reason": "<one short sentence>"}}

=== STEP ===
{step}
"""

SWEEP_PROMPT = """\
This step performs a candidate-pair correlation SWEEP. You are given the COMMAND, \
its OUTPUT, and the EXACT RECONSTRUCTED SOURCE of the code that ran at this moment \
(the script being executed and any locally-imported modules, reconstructed from \
the Write/Edit history up to this tool call). BASE YOUR ANSWER ON THE CODE — the \
output is only for calibration.

A sweep evaluates many candidate column-pairs — usually the cartesian product (or \
similar combinatorial rule) of column sets under several aggregations and/or join \
paths — computing a Pearson correlation for each. Do NOT enumerate every candidate \
(there may be thousands). Instead characterise the candidate space and COUNT it.

Extract:
- sql_template: ONE parameterized SQL query that computes the Pearson correlation \
for a GENERIC candidate pair, with placeholders for the parts that vary across \
candidates — e.g. {{agg}}, {{left_col}}, {{right_col}}, {{join}}, {{grain}}. It must \
reflect what the code actually computes (the join, the aggregation, corr(...), the \
grain/GROUP BY). Use real DuckDB SQL with braces for the holes.
- candidate_generation_rule: how candidates are enumerated, CONCRETELY, naming the \
actual sets and their sizes from the code — e.g. "cartesian product of product \
numeric cols {{prd_current_price, prd_warranty_months}} (2) × aggregations \
{{AVG,SUM,MIN,MAX,MEDIAN}} (5) × fact tables {{pos_transaction, mail_order, \
online_order}} (3)". State each set's size.
- num_swept: the EXACT total number of candidate pairs the code evaluates, computed \
from the generation rule's combinatorics (the length of the full candidate list, \
NOT the number printed). RULES, in order: (a) if the OUTPUT shows the run CRASHED \
(a Python traceback / error before any sweep results were produced), set num_swept \
to null and write "run crashed" in num_swept_basis; (b) if the run was launched in \
the BACKGROUND or has not finished returning, STILL compute num_swept from the \
code's combinatorics; (c) otherwise compute the EXACT integer from the code. If the \
count is NOT fully pinned down by the code/output — e.g. it depends on a runtime DB \
schema query such as candidate_columns(con) whose result is not shown — set \
num_swept to null and say why in num_swept_basis. DO NOT GUESS or estimate a \
number; null is the correct answer when the code does not determine it.
- num_swept_basis: the arithmetic, e.g. "2 × 5 × 3 = 30".
- num_printed: the CAP on how many candidates this step prints/returns, as set by \
the CODE's selective-output logic — the k in top_k, the N in ORDER BY ... LIMIT N / \
head(N) / nlargest(N) / slicing [:N]. Read this LIMIT from the code; it is the \
configured cap, NOT however many rows this particular run happened to emit (a run \
may error or return fewer). If the code prints all candidates, num_printed = \
num_swept. If a threshold filter (not a fixed N) decides output, use null and note \
it in num_swept_basis.
- results_persisted: whether the FULL sweep results are SAVED by the code (writes to \
a results/*.json, to_csv, a DuckDB/parquet table, a cache file), vs only printed to \
stdout. Infer from the code.

Reply with ONLY this JSON:
{{"sql_template": "...", "candidate_generation_rule": "...", "num_swept": <int|null>, "num_swept_basis": "...", "num_printed": <int|null>, "results_persisted": <true|false>}}

=== STEP (command + output) and reconstructed CODE ===
{ctx}
"""

EXPLORE_PROMPT = """\
This step performs DATA EXPLORATION: it inspects the database to compute \
statistics about its tables/columns. List EVERY distinct statistic computed in \
this step, expressed as a GENERIC FUNCTION FORM describing HOW it is computed — \
NOT the concrete column names.

Use generic placeholders like col, colA, colB, table. Examples of the desired form:
  "COUNT(*)"                      (row count of a table)
  "COUNT(DISTINCT col)"           (distinct-value count)
  "MIN(col)" / "MAX(col)" / "AVG(col)" / "STDDEV(col)" / "MEDIAN(col)"
  "column dtype listing"          (listing column names/types of a table)
  "value sample of col"           (showing example values)
Deduplicate: if AVG is computed for several columns, list "AVG(col)" once.
NOTE: a Pearson correlation between columns is NEVER a data_exploration stat (that \
step would be labelled "sweep"), so do not list CORR/corr here.

Do NOT use concrete names like avg_sales_price or COUNT(ptx_item_sk); always \
abstract to col/colA/colB/table so the result is easy to parse.

Reply with ONLY this JSON:
{{"stats": ["COUNT(DISTINCT col)", "MIN(col)", ...]}}

=== STEP ===
{step}
"""

# Fill in num_swept for sweeps launched as background jobs, where the pair count
# is NOT in the launch step (it only prints later, in the polling/TaskOutput step
# that retrieves the finished job). We feed that completed polling OUTPUT here.
FILL_PROMPT = """\
The following text is the captured OUTPUT of a background "sweep" job that \
evaluated many candidate column-pairs (computing a correlation for each). Report \
the TOTAL number of candidate pairs/combinations evaluated by this job. If counts \
are reported per phase (e.g. "[same_table] 70 pairs evaluated", "[per_item] 170 \
pairs evaluated"), SUM them. If no count is determinable, use null.

Reply with ONLY this JSON:
{{"num_swept": <int|null>}}

=== OUTPUT ===
{text}
"""

LAUNCH_RE = re.compile(r"Command running in background with ID:\s*(\w+)")

# For null sweeps with no count anywhere in the trace output: infer how many
# candidate pairs the sweep evaluated by reading the CODE that ran it (inline
# command, or the script reconstructed from its Write/Edit steps in the trace).
INFER_PROMPT = """\
Below is the CODE that ran a candidate-pair correlation SWEEP, plus the command \
and any visible output. A sweep evaluates many candidate column-pairs — typically \
pairing columns under various joins and aggregation functions — and computes a \
Pearson correlation for each.

Determine the TOTAL number of candidate column-pair combinations this sweep \
EVALUATES. Work it out from the code's candidate lists and loops, computing the \
combinatorics EXPLICITLY. E.g. if the code pairs each column in several per-table \
lists against M target columns under A aggregation functions, the total is \
sum_over_tables(len(list_t)) * M * A — adjust to what the code actually does, and \
count each evaluated (pair, join, aggregation) combination once. Use any counts in \
the output to calibrate. If the exact number depends on runtime values not shown, \
give your single best CONCRETE integer estimate (never a range, never null unless \
truly impossible).

Reply with ONLY this JSON:
{{"num_swept": <int|null>, "basis": "<short formula / explanation>"}}

=== CONTEXT ===
{context}
"""

SCRIPT_RE = re.compile(r"python3?\s+(\S+\.py)")


def _reconstruct_code(paired: list, upto_idx: int, basename: str):
    """Reconstruct a script's source as of step `upto_idx` from the Write/Edit
    tool calls earlier in the trace (latest full Write + any later Edits)."""
    blocks: list = []
    for k in range(upto_idx):
        for b in paired[k]["llm"].get("content", []):
            if not isinstance(b, dict) or b.get("type") != "tool_use":
                continue
            inp = b.get("input", {})
            if not str(inp.get("file_path", "")).endswith(basename):
                continue
            if b.get("name") == "Write":
                blocks = [("Write", inp.get("content", ""))]       # reset to latest full file
            elif b.get("name") == "Edit":
                blocks.append(("Edit", f"- {inp.get('old_string', '')}\n+ {inp.get('new_string', '')}"))
    if not blocks:
        return None
    return "\n\n".join(f"[{kind}]\n{txt}" for kind, txt in blocks)


# ── Faithful code reconstruction for code-aware sweep extraction ────────────────

def _file_ops_before(paired: list, upto_idx: int):
    """Yield (tool_name, input_dict) for every Write/Edit in steps [0, upto_idx)."""
    for k in range(upto_idx):
        for b in paired[k]["llm"].get("content", []):
            if (isinstance(b, dict) and b.get("type") == "tool_use"
                    and b.get("name") in ("Write", "Edit")):
                yield b["name"], b.get("input", {})


def reconstruct_file(paired: list, upto_idx: int, basename: str):
    """The TRUE content of `basename` as of step `upto_idx`: replay every Write
    (full content) then apply every Edit (old->new, honouring replace_all), in
    trace order. Returns the reconstructed source, or None if never written."""
    content = None
    for name, inp in _file_ops_before(paired, upto_idx):
        if str(inp.get("file_path", "")).rsplit("/", 1)[-1] != basename:
            continue
        if name == "Write":
            content = inp.get("content", "")
        elif name == "Edit" and content is not None:
            old, new = inp.get("old_string", ""), inp.get("new_string", "")
            content = (content.replace(old, new) if inp.get("replace_all")
                       else content.replace(old, new, 1))
    return content


def _local_module_map(paired: list, upto_idx: int) -> dict:
    """module_name -> filename.py for every .py written/edited before upto_idx."""
    mods = {}
    for _, inp in _file_ops_before(paired, upto_idx):
        base = str(inp.get("file_path", "")).rsplit("/", 1)[-1]
        if base.endswith(".py"):
            mods[base[:-3]] = base
    return mods


def resolve_sweep_code(paired: list, idx: int, command: str, trial_dir: Path) -> dict:
    """Reconstruct the code executed by a sweep command, as of step `idx`.

    Returns {filename: source}. For `python X.py` the entry is X.py; for inline
    (`python -c` / heredoc) the code is in the command and the entry set is empty.
    Then transitively pulls in any LOCALLY-written module the code imports."""
    mods = _local_module_map(paired, idx)
    files: dict = {}
    frontier: list = []

    def load(base):
        c = reconstruct_file(paired, idx, base)
        if c is None and (trial_dir / base).is_file():   # fallback: final on-disk file
            c = (trial_dir / base).read_text()
        return c

    sm = SCRIPT_RE.search(command)
    if sm:
        base = sm.group(1).rsplit("/", 1)[-1]
        c = load(base)
        if c is not None:
            files[base] = c
            frontier.append(c)
    else:
        frontier.append(command)        # inline code lives in the command itself

    while frontier:
        txt = frontier.pop()
        for mod, base in mods.items():
            if base in files:
                continue
            if re.search(r"(?:^|\n)\s*(?:from|import)\s+" + re.escape(mod) + r"\b", txt):
                c = load(base)
                if c is not None:
                    files[base] = c
                    frontier.append(c)
    return files


def sweep_stats(paired: list, idx: int, base_text: str, trial_dir: Path) -> dict:
    """Code-aware sweep extraction: feed the command+output AND the reconstructed
    source of the code that ran, then ask the LLM for sql_template / generation
    rule / num_swept (true code count) / num_printed / results_persisted."""
    command = base_text.split("[TOOL RESULT", 1)[0]
    files = resolve_sweep_code(paired, idx, command, trial_dir)
    parts = [f"=== COMMAND + OUTPUT ===\n{base_text}"]
    for base, content in files.items():
        parts.append(f"=== FILE: {base} (exact source at execution time) ===\n{content}")

    # A foreground crash (traceback) means no candidates were actually swept. Note
    # that `cmd 2>&1 | tail` masks the exit code, so detect it from the output text.
    crashed = ("Traceback (most recent call last)" in base_text
               or " (ERROR)]" in base_text)
    if crashed:
        parts.insert(0, "=== NOTE: this run CRASHED (traceback in the output below). "
                        "Per the rules, set num_swept to null (\"run crashed\"). ===")

    ctx = "\n\n".join(parts)[:80000]
    res = call_llm(SWEEP_PROMPT.format(ctx=ctx))
    if not res:
        return {"error": "sweep-stats call failed"}
    res["code_files_included"] = list(files.keys())
    res["run_crashed"] = crashed
    return res


def infer_sweep_counts(trial_dir: Path, output_name: str) -> tuple:
    """Resolve remaining null `num_swept` on sweep steps:
      - background job launched but never retrieved -> 0
      - otherwise -> infer the candidate count from the code (one LLM call)."""
    out_path = trial_dir / output_name
    if not out_path.exists():
        print(f"[skip] {trial_dir.name} (no {output_name})")
        return (0, 0)
    data = json.loads(out_path.read_text())
    records = [json.loads(l) for l in (trial_dir / "raw_trace.jsonl").read_text().splitlines() if l.strip()]
    paired = pair_steps(build_steps(records))
    texts = [render_step_input(p["llm"], p["tool"]) for p in paired]

    inferred = zeroed = 0
    for rec in data["steps"]:
        if rec.get("step_type") != "sweep":
            continue
        sw = rec.get("sweep", {})
        if isinstance(sw.get("num_swept"), int):
            continue
        i = rec["index"]
        if i >= len(texts):
            continue
        t = texts[i]

        # background launched but never retrieved -> 0 candidates recoverable
        m = LAUNCH_RE.search(t)
        if m and not any(m.group(1) in texts[j] for j in range(i + 1, len(texts))):
            sw["num_swept"] = 0
            sw["num_swept_source"] = "background job launched but never retrieved"
            rec["sweep"] = sw
            zeroed += 1
            continue

        # build code context: inline code is already in `t`; for `python X.py`
        # reconstruct X.py from the trace (fall back to the on-disk final file).
        ctx = t
        sm = SCRIPT_RE.search(t)
        if sm:
            base = os.path.basename(sm.group(1))
            code = _reconstruct_code(paired, i, base)
            if not code and (trial_dir / base).is_file():
                code = (trial_dir / base).read_text()
            if code:
                ctx = f"=== CODE ({base}) ===\n{code}\n\n=== SWEEP STEP (command + output) ===\n{t}"

        res = call_llm(INFER_PROMPT.format(context=ctx[:45000]))
        if res and isinstance(res.get("num_swept"), int):
            sw["num_swept"] = res["num_swept"]
            sw["num_swept_source"] = "inferred from code"
            sw["num_swept_basis"] = res.get("basis", "")
            rec["sweep"] = sw
            inferred += 1

    if inferred or zeroed:
        out_path.write_text(json.dumps(data, indent=2))
    print(f"[{trial_dir.name}] inferred {inferred}, zeroed {zeroed}")
    return (inferred, zeroed)


# ── Per-step processing ─────────────────────────────────────────────────────────

def process_step(idx: int, paired: list, trial_dir: Path, dry_run: bool) -> dict:
    step = paired[idx]
    llm = step["llm"]
    tool = step["tool"]
    text = render_step_input(llm, tool)

    rec = {
        "index": idx,
        "llm_time_s": step["llm_time_s"],
        "tool_exec_time_s": step["tool_exec_time_s"],
        "preview": text[:200].replace("\n", " "),
    }

    # Final answer (no tool call) is unambiguously "other"; skip the LLM call.
    if tool is None:
        rec["step_type"] = "other"
        rec["type_reason"] = "final answer (no tool call)"
        return rec

    # A TaskOutput / BashOutput call only RETRIEVES the result of a background job
    # started in an earlier step — it is polling by definition, never a sweep. We
    # decide this deterministically: when such a retrieval surfaces the COMPLETED
    # output of a background sweep (the "N pairs evaluated / r=0.62 / ranked list"
    # text), the LLM otherwise mislabels it "sweep", double-counting the launch's
    # candidate pairs. Skip the LLM call for these.
    tool_names = {b.get("name", "") for b in llm.get("content", [])
                  if isinstance(b, dict) and b.get("type") == "tool_use"}
    if tool_names & {"TaskOutput", "BashOutput"}:
        rec["step_type"] = "polling"
        rec["type_reason"] = "retrieves the output of a background job (TaskOutput/BashOutput)"
        return rec

    if dry_run:
        rec["step_type"] = "?"
        return rec

    label = call_llm(LABEL_PROMPT.format(step=text))
    if not label or "step_type" not in label:
        rec["step_type"] = "unknown"
        rec["type_reason"] = "labelling call failed"
        return rec

    st = str(label.get("step_type", "")).strip()
    rec["step_type"] = st
    rec["type_reason"] = label.get("reason", "")

    if st == "sweep":
        rec["sweep"] = sweep_stats(paired, idx, text, trial_dir)
    elif st == "data_exploration":
        expl = call_llm(EXPLORE_PROMPT.format(step=text))
        rec["data_exploration"] = expl if expl else {"error": "explore-stats call failed"}

    return rec


def process_trial(trial_dir: Path, workers: int, dry_run: bool) -> dict:
    trace = trial_dir / "raw_trace.jsonl"
    records = [json.loads(l) for l in trace.read_text().splitlines() if l.strip()]
    steps = build_steps(records)
    paired = pair_steps(steps)
    model = next((s["llm"].get("model", "") for s in paired), "")

    backend = OPENAI_MODEL if PROVIDER == "openai" else MODEL
    print(f"  {len(paired)} steps; labelling with {backend} "
          f"({'dry-run' if dry_run else f'{workers} workers'}) ...")

    if workers > 1 and not dry_run:
        with ThreadPoolExecutor(max_workers=workers) as ex:
            results = list(ex.map(
                lambda i: process_step(i, paired, trial_dir, dry_run), range(len(paired))))
    else:
        results = [process_step(i, paired, trial_dir, dry_run) for i in range(len(paired))]

    # quick type tally for the console
    tally: dict = {}
    for r in results:
        tally[r["step_type"]] = tally.get(r["step_type"], 0) + 1
    print("    types: " + ", ".join(f"{k}={v}" for k, v in sorted(tally.items())))

    return {
        "trial": trial_dir.name,
        "model": model,
        "n_steps": len(results),
        "type_counts": tally,
        "steps": results,
    }


def resweep_trial(trial_dir: Path, output_name: str, workers: int) -> int:
    """Re-extract the `sweep` field for every step already labelled `sweep`, using
    the code-aware method (reconstructed source -> sql_template / generation rule /
    num_swept / num_printed / results_persisted). Step types are left untouched."""
    out_path = trial_dir / output_name
    if not out_path.exists():
        print(f"[skip] {trial_dir.name} (no {output_name})")
        return 0
    data = json.loads(out_path.read_text())
    records = [json.loads(l) for l in (trial_dir / "raw_trace.jsonl").read_text().splitlines() if l.strip()]
    paired = pair_steps(build_steps(records))
    idxs = [r["index"] for r in data["steps"]
            if r.get("step_type") == "sweep" and r["index"] < len(paired)]

    def do(i):
        base_text = render_step_input(paired[i]["llm"], paired[i]["tool"])
        return i, sweep_stats(paired, i, base_text, trial_dir)

    if workers > 1:
        with ThreadPoolExecutor(max_workers=workers) as ex:
            res_map = dict(ex.map(do, idxs))
    else:
        res_map = dict(do(i) for i in idxs)

    for r in data["steps"]:
        if r.get("step_type") == "sweep" and r["index"] in res_map:
            r["sweep"] = res_map[r["index"]]
    out_path.write_text(json.dumps(data, indent=2))
    print(f"[{trial_dir.name}] re-extracted {len(res_map)} sweep step(s)")
    return len(res_map)


# ── Deterministic num_swept recovery from output (no LLM) ───────────────────────
# A correlation value printed in the output (a float in [-1,1], incl. scientific
# notation), or a per-candidate "ERROR for X" line, marks one evaluated candidate.
_SCI_FLOAT = re.compile(r"(?<![\w.])[-+]?\d*\.\d+(?:[eE][-+]?\d+)?(?![\d%])")
_ERR_CAND = re.compile(r"ERROR for (\S+?):")
# A "Top N", "top_k", or "... by |correlation|" header means the output is a RANKED
# SUBSET (= num_printed), so its cell count is NOT the total num_swept.
_TOPK_MARK = re.compile(r"top[\s_-]*\d+|top_k|by\s+\|?correlation\|?", re.I)
_OUT_PATH = re.compile(r"Output is being written to:\s*(\S+)")
# Result-file paths a sweep's code writes (rule 2). Captures the path literal.
_WRITE_PATH = re.compile(
    r"""(?:to_csv|to_parquet|to_json|open|np\.save\w*)\s*\(\s*[^)]*?['"]([^'"]+\.(?:json|jsonl|csv|parquet|npy))['"]""")
_PROJ_RE = re.compile(r"(/[^ \n]*?/paragent_projects/[^/]+)/")


def _project_dir(paired: list):
    """The paragent_projects/<project> dir for this trace, from Write/Edit paths."""
    for p in paired:
        for b in p["llm"].get("content", []):
            if isinstance(b, dict) and b.get("type") == "tool_use" and b.get("name") in ("Write", "Edit"):
                m = _PROJ_RE.search(str(b.get("input", {}).get("file_path", "")))
                if m:
                    return Path(m.group(1))
    return None


def _count_records(fp: Path):
    """Number of result rows in a persisted sweep-results file."""
    try:
        if fp.suffix == ".json":
            obj = json.loads(fp.read_text())
            if isinstance(obj, list):
                return len(obj)
            if isinstance(obj, dict):
                lists = [v for v in obj.values() if isinstance(v, list)]
                return sum(len(v) for v in lists) if lists else len(obj)
        elif fp.suffix == ".jsonl":
            return sum(1 for l in fp.read_text().splitlines() if l.strip())
        elif fp.suffix == ".csv":
            return max(0, sum(1 for _ in fp.read_text().splitlines()) - 1)
        elif fp.suffix == ".parquet":
            import pyarrow.parquet as pq          # optional dep
            return pq.ParquetFile(str(fp)).metadata.num_rows
    except Exception:
        return None
    return None


def _rule2_count(paired: list, i: int, project_dir):
    """Rule 2: if the sweep's code persists ALL evaluated candidates to a file,
    read that file and count its records. Returns (count, path) or (None, None)."""
    if not project_dir:
        return None, None
    # reconstruct the code that ran + scan it (and the command) for output paths
    cmd = ""
    for b in paired[i]["llm"].get("content", []):
        if isinstance(b, dict) and b.get("type") == "tool_use":
            cmd = _tool_input_text(b.get("name", ""), b.get("input", {}))
    code_files = resolve_sweep_code(paired, i, cmd, project_dir)
    blob = cmd + "\n" + "\n".join(code_files.values())
    best = None
    for rel in _WRITE_PATH.findall(blob):
        fp = (project_dir / rel) if not rel.startswith("/") else Path(rel)
        if fp.is_file():
            n = _count_records(fp)
            if isinstance(n, int) and n > 0 and (best is None or n > best[0]):
                best = (n, str(fp))
    return best if best else (None, None)


def _sweep_full_output(paired: list, i: int) -> str:
    """Untruncated text of the tool result(s) for step i."""
    tool = paired[i]["tool"]
    if not tool:
        return ""
    parts = []
    for r in tool.get("results", []):
        c = r.get("content", "")
        if isinstance(c, list):
            c = "\n".join(b.get("text", "") for b in c if isinstance(b, dict))
        parts.append(str(c))
    return "\n".join(parts)


def _count_printed_candidates(out: str) -> int:
    """Number of evaluated candidates visible in a FULL (non-top-k) sweep output:
    each printed Pearson value (|r|<=1) plus each per-candidate error line."""
    out = out.replace("\r", "\n")
    corr = sum(1 for t in _SCI_FLOAT.findall(out) if abs(float(t)) <= 1.0)
    errs = len(set(_ERR_CAND.findall(out)))
    return corr + errs


def count_from_output(trial_dir: Path, output_name: str) -> int:
    """Deterministically reduce null num_swept (NO LLM). For each sweep step with
    null num_swept that did NOT crash: take its output (for a background launch,
    read the job's <id>.output file the launch names); if the output is a ranked
    SUBSET ("Top N"), leave null (the total isn't printed); otherwise the sweep
    printed every candidate it evaluated, so num_swept = the count of printed
    correlation cells (+ per-candidate error lines)."""
    out_path = trial_dir / output_name
    if not out_path.exists():
        print(f"[skip] {trial_dir.name} (no {output_name})")
        return 0
    data = json.loads(out_path.read_text())
    records = [json.loads(l) for l in (trial_dir / "raw_trace.jsonl").read_text().splitlines() if l.strip()]
    paired = pair_steps(build_steps(records))
    project_dir = _project_dir(paired)

    filled = filled_file = 0
    for rec in data["steps"]:
        if rec.get("step_type") != "sweep":
            continue
        sw = rec.get("sweep", {})
        if isinstance(sw.get("num_swept"), int) or sw.get("run_crashed"):
            continue
        i = rec["index"]
        if i >= len(paired):
            continue
        out = _sweep_full_output(paired, i)
        if LAUNCH_RE.search(out):                       # background: read the job's file
            mp = _OUT_PATH.search(out)
            fp = Path(mp.group(1).rstrip(".")) if mp else None
            out = fp.read_text() if (fp and fp.is_file()) else ""

        # Rule 1: a FULL (non-top-k) output prints every evaluated candidate.
        if out.strip() and not _TOPK_MARK.search(out):
            n = _count_printed_candidates(out)
            if n > 0:
                sw["num_swept"] = n
                sw["num_swept_source"] = "counted from printed correlations (full, non-top-k output)"
                rec["sweep"] = sw
                filled += 1
                continue

        # Rule 2: top-k / empty output — read the persisted full-results file, if any.
        n, src = _rule2_count(paired, i, project_dir)
        if isinstance(n, int) and n > 0:
            sw["num_swept"] = n
            sw["num_swept_source"] = f"counted from results file {src}"
            rec["sweep"] = sw
            filled_file += 1

    out_path.write_text(json.dumps(data, indent=2))
    print(f"[{trial_dir.name}] filled {filled} from output, {filled_file} from results file")
    return filled + filled_file


def fill_sweep_counts(trial_dir: Path, output_name: str) -> int:
    """Post-pass: fill null `num_swept` on background-launched sweep steps by
    pulling the pair count from the matching completed polling result (linked by
    the background task id). Updates steps_analysis.json in place."""
    out_path = trial_dir / output_name
    if not out_path.exists():
        print(f"[skip] {trial_dir.name} (no {output_name})")
        return 0
    data = json.loads(out_path.read_text())

    records = [json.loads(l) for l in (trial_dir / "raw_trace.jsonl").read_text().splitlines() if l.strip()]
    paired = pair_steps(build_steps(records))
    texts = [render_step_input(p["llm"], p["tool"]) for p in paired]

    filled = 0
    for rec in data["steps"]:
        if rec.get("step_type") != "sweep":
            continue
        sw = rec.get("sweep", {})
        if isinstance(sw.get("num_swept"), int):
            continue
        idx = rec["index"]
        if idx >= len(texts):
            continue
        m = LAUNCH_RE.search(texts[idx])          # was this sweep a background launch?
        if not m:
            continue
        bg_id = m.group(1)
        # Retrieval can be a TaskOutput poll (<task_id>id</task_id>) OR a later
        # Read/cat of the job's <id>.output file. Both echo the launch id, so link
        # by: any LATER step whose text contains that id carries (part of) the
        # result. Concatenate them and let the LLM sum the pair count.
        later = [texts[j] for j in range(idx + 1, len(texts)) if bg_id in texts[j]]
        if not later:
            continue
        # Put result-bearing retrievals (success / actual pair output) first so a
        # long stream of "running"/"timeout" polls can't truncate the count away.
        markers = ("success", "completed", "pairs eval", "evaluated", "Top ")
        later.sort(key=lambda t: any(k in t for k in markers), reverse=True)
        blob = _truncate("\n\n----\n\n".join(later))
        res = call_llm(FILL_PROMPT.format(text=blob))
        if res and isinstance(res.get("num_swept"), int):
            sw["num_swept"] = res["num_swept"]
            sw["num_swept_source"] = f"background job {bg_id} result"
            rec["sweep"] = sw
            filled += 1

    if filled:
        out_path.write_text(json.dumps(data, indent=2))
        # refresh top-level type_counts? counts unchanged; only num_swept filled.
    print(f"[{trial_dir.name}] filled {filled} background-sweep count(s)")
    return filled


# ── Discovery / main ─────────────────────────────────────────────────────────────

def valid_claude_dirs() -> list:
    out = []
    for d in sorted(TRIALS_DIR.iterdir()):
        if not d.is_dir():
            continue
        if d.name.startswith("INVALID_"):
            continue
        if "claude-opus" not in d.name:
            continue
        if (d / "raw_trace.jsonl").is_file():
            out.append(d)
    return out


def main():
    global PROVIDER, OPENAI_MODEL
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dirs", nargs="*", type=Path, default=None,
                    help="Specific trial dirs (default: all valid claude-opus dirs)")
    ap.add_argument("--workers", type=int, default=6,
                    help="Parallel LLM calls per trial (default 6)")
    ap.add_argument("--force", action="store_true",
                    help="Re-run dirs that already have steps_analysis.json")
    ap.add_argument("--dry-run", action="store_true",
                    help="Build/pair steps and print, but make no LLM calls")
    ap.add_argument("-o", "--output-name", default="steps_analysis.json",
                    help="Output filename written inside each trial dir")
    ap.add_argument("--fill-sweep-counts", action="store_true",
                    help="Post-pass only: fill null num_swept on background-launched "
                         "sweeps from their completed polling result (no relabelling)")
    ap.add_argument("--infer-sweep-counts", action="store_true",
                    help="Post-pass only: resolve remaining null num_swept — 0 for a "
                         "never-retrieved background launch, else infer from the code")
    ap.add_argument("--resweep", action="store_true",
                    help="Post-pass only: re-extract the sweep field of every sweep "
                         "step using the code-aware method (reconstructed source -> "
                         "sql_template/generation rule/num_swept/...). No relabelling.")
    ap.add_argument("--count-from-output", action="store_true",
                    help="Post-pass only (NO LLM): reduce null num_swept by counting "
                         "the correlations a full (non-top-k) sweep printed; reads the "
                         "<id>.output file for background launches. Crashed/top-k stay null.")
    ap.add_argument("--provider", choices=["claude", "openai"], default=PROVIDER,
                    help="LLM backend for the labelling/extraction calls")
    ap.add_argument("--openai-model", default=OPENAI_MODEL,
                    help="OpenAI model id when --provider openai (e.g. gpt-5.4-nano)")
    args = ap.parse_args()

    PROVIDER = args.provider
    OPENAI_MODEL = args.openai_model

    dirs = args.dirs if args.dirs else valid_claude_dirs()
    print(f"Processing {len(dirs)} trial dir(s)\n")

    if args.fill_sweep_counts:
        for d in dirs:
            fill_sweep_counts(d, args.output_name)
        return

    if args.infer_sweep_counts:
        for d in dirs:
            infer_sweep_counts(d, args.output_name)
        return

    if args.resweep:
        for d in dirs:
            resweep_trial(d, args.output_name, args.workers)
        return

    if args.count_from_output:
        for d in dirs:
            count_from_output(d, args.output_name)
        return

    for d in dirs:
        out_path = d / args.output_name
        if out_path.exists() and not args.force and not args.dry_run:
            print(f"[skip] {d.name} (output exists; use --force)")
            continue
        print(f"[{d.name}]")
        result = process_trial(d, args.workers, args.dry_run)
        if not args.dry_run:
            out_path.write_text(json.dumps(result, indent=2))
            print(f"  → {out_path}")
        print()


if __name__ == "__main__":
    main()
