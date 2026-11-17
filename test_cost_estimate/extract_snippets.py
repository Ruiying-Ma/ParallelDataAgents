"""Extract runnable agent sweep/exec snippets from a trial's ``raw_trace.html``
into ``test_cost_estimate/<task>/<trial_dirname>/<card>.py``.

A microbenchmark for the sample-based cost estimator: each extracted ``.py`` is
a script the agent actually wrote AND ran on the SMALL sample, whose run
succeeded and printed a full-data / larger-sample time estimate.

Selection rules (one file per qualifying card):
  * The script uses ``con.loop(`` or ``con.execute(``.
  * The run SUCCEEDED: the paired tool output shows ``Process exited with code
    0``, contains an ``Estimated time on`` line (the small-sample pass finished
    and projected to the larger sample / full data), and has NO ``Traceback``.
  * Named by the CARD NUMBER (the ``#N`` snum of the c-llm card that runs it).
  * Self-contained: every c-llm bash command is replayed in a sandbox in trace
    order (heredoc ``cat >``, ``apply_patch``, ``cp`` + ``sed`` / ``python -c``
    splices), so a script built from an earlier file is snapshotted whole. Only
    the DuckDB run itself (``python x.py``) is neutralised during replay.

Usage:
    python extract_snippets.py <raw_trace.html> <out_dir>
"""
from __future__ import annotations

import html
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

# apply_patch shim (codex Add/Update/Delete File semantics) — reused from
# rewrite_rules/extract_scripts.py.
APPLY_PATCH_SHIM = r'''#!/usr/bin/env python3
import sys, re, os
text = sys.stdin.read()
lines = text.split("\n")
i = 0
def rd(path): return open(path).read().split("\n") if os.path.exists(path) else []
def find_block(cur, old):
    if not old: return 0
    for s in range(0, len(cur) - len(old) + 1):
        if cur[s:s+len(old)] == old: return s
    trimmed = [x for x in old if x.strip() != ""]
    if trimmed:
        for s in range(0, len(cur)):
            win = [x for x in cur[s:s+len(old)+4] if x.strip() != ""]
            if win[:len(trimmed)] == trimmed: return s
    return -1
def apply_hunk(cur, old, new):
    s = find_block(cur, old)
    if s < 0: return cur + new
    return cur[:s] + new + cur[s+len(old):]
while i < len(lines):
    ln = lines[i]
    m = re.match(r"\*\*\* Add File: (.+)", ln)
    if m:
        fn = m.group(1).strip(); body = []; i += 1
        while i < len(lines) and not lines[i].startswith("*** "):
            body.append(re.sub(r"^\+", "", lines[i])); i += 1
        os.makedirs(os.path.dirname(fn) or ".", exist_ok=True)
        open(fn, "w").write("\n".join(body).rstrip("\n") + "\n"); continue
    m = re.match(r"\*\*\* Delete File: (.+)", ln)
    if m:
        fn = m.group(1).strip()
        if os.path.exists(fn): os.remove(fn)
        i += 1; continue
    m = re.match(r"\*\*\* Update File: (.+)", ln)
    if m:
        fn = m.group(1).strip(); i += 1
        cur = rd(fn)
        while i < len(lines) and not lines[i].startswith("*** "):
            if lines[i].startswith("@@"):
                i += 1; continue
            old_block, new_block = [], []
            while (i < len(lines) and not lines[i].startswith("*** ")
                   and not lines[i].startswith("@@")):
                h = lines[i]
                if h.startswith("-"): old_block.append(h[1:])
                elif h.startswith("+"): new_block.append(h[1:])
                else:
                    c = h[1:] if h.startswith(" ") else h
                    old_block.append(c); new_block.append(c)
                i += 1
            cur = apply_hunk(cur, old_block, new_block)
        open(fn, "w").write("\n".join(cur).rstrip("\n") + "\n"); continue
    i += 1
'''

# Neutralise the actual DuckDB run during replay (needs the DB); keep everything
# else (cat/apply_patch/cp/sed/python -c splices).
RUN_RE = re.compile(r'^\s*(?:python3?|py)\s+\S+\.py\b.*$', re.M)

CARD_RE = re.compile(
    r'<div class="card c-(\w+)"><details>(.*?)</details></div>', re.S)
SNUM_RE = re.compile(r'snum">#(\d+)<')
BASH_RE = re.compile(
    r'Tool Call[^<]*</div><div class="sec-body"><pre class="code">(.*?)</pre>', re.S)
OUT_RE = re.compile(
    r'>Output</div><div class="sec-body"><pre class="code">(.*?)</pre>', re.S)
PYRUN_RE = re.compile(r'\b(?:python3?|py)\s+(\S+\.py)\b')
USES_RE = re.compile(r'con\.(?:loop|execute)\(')

# A TIER estimate line: the small-sample pass finished and projected the time to
# run on a LARGER SAMPLE or the FULL DATA. Two wordings:
#   con.execute: "... Estimated time on a larger sample: ..." / "... on the full data ..."
#   con.loop:    "Running <desc> on a larger sample is estimated at ..." / "... on the full data <db> is estimated at ..."
# The intra-pass progress line "Finishing the remaining N queries on the sample
# is estimated at ..." says "on the sample" (not larger/full) and is excluded.
TIER_EST_RE = re.compile(
    r'Estimated time on (?:a larger sample|the full data)'
    r'|on (?:a larger sample|the full data).*?is estimated at')


def parse_cards(html_path):
    """Ordered list of cards: (snum, kind, bash_cmd_or_None, output_or_None)."""
    txt = pathlib.Path(html_path).read_text()
    cards = []
    for m in CARD_RE.finditer(txt):
        kind, body = m.group(1), m.group(2)
        sm = SNUM_RE.search(body)
        snum = int(sm.group(1)) if sm else None
        bm = BASH_RE.search(body)
        om = OUT_RE.search(body)
        bash = html.unescape(bm.group(1)) if bm else None
        out = html.unescape(om.group(1)) if om else None
        cards.append((snum, kind, bash, out))
    return cards


def _run_window(cards, i):
    """Tool outputs belonging to the run started at c-llm card i: every c-tool
    card from i+1 up to (but not including) the next c-llm card that starts a NEW
    ``python x.py`` run. A con.loop sweep backgrounds and is polled over several
    cards, so its tier estimate can appear well after the run card."""
    outs = []
    for j in range(i + 1, len(cards)):
        snum, kind, bash, out = cards[j]
        if kind == "llm" and bash and PYRUN_RE.search(bash):
            break  # a new script run begins
        if kind == "tool" and out:
            outs.append(out)
    return outs


def _window_ok(outs):
    """Run succeeded on the small sample and projected a tier estimate.

    con.loop / con.execute print the estimate and then BLOCK at the interactive
    ``[Y/N]`` prompt, so the exec tool captures them as "Process running with
    session ID ..." rather than "exited with code 0"; exit status is ignored. The
    success signal is a TIER estimate line (project to a larger sample / full
    data) in an output with no ``Traceback``."""
    return any(TIER_EST_RE.search(o) and "Traceback" not in o for o in outs)


def extract(html_path, out_dir):
    out_dir = pathlib.Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    cards = parse_cards(html_path)

    sandbox = pathlib.Path(tempfile.mkdtemp(prefix="extract_snips_"))
    shim = sandbox / "_bin" / "apply_patch"
    shim.parent.mkdir()
    shim.write_text(APPLY_PATCH_SHIM)
    shim.chmod(0o755)
    env = dict(os.environ, PATH=f"{shim.parent}:{os.environ['PATH']}")

    written, skipped = [], []
    for i, (snum, kind, bash, _out) in enumerate(cards):
        if kind != "llm" or not bash:
            continue
        # The rendered tool call is prefixed with a "$ " shell prompt; strip it
        # from the first line so the heredoc / command replays cleanly.
        if bash.startswith("$ "):
            bash = bash[2:]
        # Replay this card's file ops (neutralise the DuckDB run).
        subprocess.run(["bash", "-c", RUN_RE.sub("", bash)], cwd=sandbox, env=env,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        # Does this card RUN a script that uses con.loop / con.execute?
        run_targets = PYRUN_RE.findall(bash)
        if not run_targets:
            continue
        target = None
        for t in run_targets:
            f = sandbox / t
            if f.exists() and USES_RE.search(f.read_text()):
                target = t  # last qualifying run target on the card
        if target is None:
            continue
        outs = _run_window(cards, i)
        if not _window_ok(outs):
            skipped.append((snum, target, _skip_reason(outs)))
            continue
        src = (sandbox / target).read_text().rstrip() + "\n"
        (out_dir / f"{snum}.py").write_text(src)
        written.append((snum, target, len(src)))

    shutil.rmtree(sandbox, ignore_errors=True)
    return written, skipped


def _skip_reason(outs):
    if not outs:
        return "no output"
    if any("Traceback" in o for o in outs) and not any(
            TIER_EST_RE.search(o) and "Traceback" not in o for o in outs):
        return "traceback"
    return "no tier estimate"


def main(html_path, out_dir):
    written, skipped = extract(html_path, out_dir)
    print(f"wrote {len(written)} snippets to {out_dir}")
    for snum, tgt, n in written:
        print(f"  {snum}.py  <- {tgt}  ({n} bytes)")
    if skipped:
        print(f"skipped {len(skipped)} con.loop/execute runs:")
        for snum, tgt, why in skipped:
            print(f"  #{snum}  {tgt}  [{why}]")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
