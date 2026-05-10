#!/usr/bin/env python3
"""
Analyze and visualize a trace JSONL file produced by run_claude.py.

  1. End-to-end time : first span start → last span end
  2. LLM API time   : merged wall-clock of all llm_request spans (overlaps counted once)
  3. Ratio           : LLM vs other (tool + overhead = 1 - ratio_llm)
  4. Gantt chart     : text timeline showing span timing and thinking vs generation

  ░ = thinking (ttft)   █ = generating/executing   · = idle

Usage:
  python analyze_trace.py <trace.jsonl> [<trace.jsonl> ...]
"""
import argparse
import json
from datetime import datetime
from pathlib import Path

BAR_WIDTH   = 56
LABEL_WIDTH = 26

# ── colours ───────────────────────────────────────────────────────────────────
_CLR = {
    "think": "\033[33m",   # yellow
    "gen":   "\033[32m",   # green
    "exec":  "\033[36m",   # cyan
    "idle":  "\033[2m",    # dim
    "reset": "\033[0m",
}

def clr(s: str, key: str) -> str:
    return f"{_CLR[key]}{s}{_CLR['reset']}" if s else ""


# ── helpers ───────────────────────────────────────────────────────────────────

def parse_iso(s: str) -> float:
    return datetime.fromisoformat(s).timestamp()


def merge_intervals(intervals: list[tuple[float, float]]) -> list[tuple[float, float]]:
    merged = []
    for s, e in sorted(intervals):
        if merged and s <= merged[-1][1]:
            assert s >= merged[-1][0], "Intervals should be valid (start ≤ end)"
            merged[-1] = (merged[-1][0], max(merged[-1][1], e))
        else:
            merged.append([s, e])
    return merged


def bar(t0, t1, t_start, t_end, ttft_ms=None, fill="█") -> str:
    """BAR_WIDTH string: ░ for ttft, fill char for active, · for idle."""
    fill_key = "exec" if fill == "▓" else "gen"
    total = t_end - t_start
    if total == 0:
        return clr(fill * BAR_WIDTH, fill_key)
    lo = int((t0 - t_start) / total * BAR_WIDTH)
    hi = int((t1 - t_start) / total * BAR_WIDTH)
    hi = max(hi, lo + 1)
    hi = min(hi, BAR_WIDTH)
    width = hi - lo
    if ttft_ms is not None and isinstance(ttft_ms, (int, float)):
        span_s = t1 - t0
        ttft_w = max(1, round(ttft_ms / 1000 / span_s * width)) if span_s > 0 else width
        content = clr("░" * min(ttft_w, width), "think") + clr(fill * max(0, width - ttft_w), fill_key)
    else:
        content = clr(fill * width, fill_key)
    return clr("·" * lo, "idle") + content + clr("·" * (BAR_WIDTH - hi), "idle")


def span_label(s: dict, depth: int) -> str:
    indent = "  " * depth
    stype  = s.get("span.type", "")
    if stype == "interaction":
        return indent + "interaction"
    if stype == "llm_request":
        m     = s.get("model", "?")
        short = "haiku" if "haiku" in m else "sonnet" if "sonnet" in m else m.split("-")[0]
        ctx   = "bg" if s.get("llm_request.context") == "standalone" else "llm"
        return indent + f"{ctx} [{short}]"
    if stype == "tool":
        return indent + f"tool: {s.get('tool_name', '?')}"
    if stype == "tool.execution":
        return indent + "execution"
    if stype == "tool.blocked_on_user":
        return indent + "perm-check"
    return indent + stype


def span_extra(s: dict) -> str:
    dur   = f"{s['durationMs']:.0f}ms"
    stype = s.get("span.type", "")
    if stype == "llm_request":
        ttft = s.get("ttft_ms", "?")
        gen  = round(s["durationMs"] - ttft, 0) if isinstance(ttft, (int, float)) else "?"
        tok  = f"in={s.get('input_tokens','?')} out={s.get('output_tokens','?')}"
        return f"  {dur}  ttft={ttft}ms gen≈{gen}ms  {tok}"
    return f"  {dur}"


# ── tree ──────────────────────────────────────────────────────────────────────

def build_tree(spans: list) -> list[tuple[dict, int]]:
    """DFS pre-order list of (span, depth)."""
    children: dict[str, list] = {s["spanId"]: [] for s in spans if s.get("spanId")}
    roots: list = []
    for s in spans:
        pid = s.get("parentSpanId", "")
        if pid and pid in children:
            children[pid].append(s)
        else:
            roots.append(s)
    for kids in children.values():
        kids.sort(key=lambda s: s.get("startTime", ""))
    roots.sort(key=lambda s: s.get("startTime", ""))

    result: list[tuple[dict, int]] = []
    def dfs(s, depth):
        result.append((s, depth))
        for child in children.get(s.get("spanId", ""), []):
            dfs(child, depth + 1)
    for r in roots:
        dfs(r, 0)
    return result


# ── main ──────────────────────────────────────────────────────────────────────

def analyze(path: Path):
    metadata = None
    spans    = []
    log_bodies = []   # raw JSON-parsed bodies of log records
    with open(path) as f:
        for line in f:
            r = json.loads(line)
            if r["recordType"] == "metadata":
                metadata = r
            elif r["recordType"] == "span" and r.get("startTime") and r.get("endTime"):
                spans.append(r)
            elif r["recordType"] == "log":
                body = r.get("body", "")
                if isinstance(body, str) and body.startswith("{"):
                    try:
                        log_bodies.append(json.loads(body))
                    except json.JSONDecodeError:
                        pass

    if not spans:
        print(f"[{path.name}] no spans found — skipping")
        return

    t_start = min(parse_iso(s["startTime"]) for s in spans)
    t_end   = max(parse_iso(s["endTime"])   for s in spans)
    total_ms = (t_end - t_start) * 1000

    llm_spans = [s for s in spans if s.get("span.type") == "llm_request"]

    # Split LLM time into thinking (ttft) and generation intervals, then merge each
    thinking_ivs   = []
    generation_ivs = []
    for s in llm_spans:
        t0   = parse_iso(s["startTime"])
        t1   = parse_iso(s["endTime"])
        ttft = s.get("ttft_ms")
        if isinstance(ttft, (int, float)):
            t_mid = min(t0 + ttft / 1000, t1)
            thinking_ivs.append((t0, t_mid))
            if t_mid < t1:
                generation_ivs.append((t_mid, t1))
        else:
            generation_ivs.append((t0, t1))

    thinking_ms   = sum((e - s) * 1000 for s, e in merge_intervals(thinking_ivs))
    generation_ms = sum((e - s) * 1000 for s, e in merge_intervals(generation_ivs))
    total_llm_ms  = sum((e - s) * 1000 for s, e in merge_intervals(
        [(parse_iso(s["startTime"]), parse_iso(s["endTime"])) for s in llm_spans]
    ))

    # Tool execution time (tool.execution spans only, not the parent tool span)
    exec_spans   = [s for s in spans if s.get("span.type") == "tool.execution"]
    exec_ivs     = [(parse_iso(s["startTime"]), parse_iso(s["endTime"])) for s in exec_spans]
    execution_ms = sum((e - s) * 1000 for s, e in merge_intervals(exec_ivs))

    other_ms = max(0.0, total_ms - total_llm_ms - execution_ms)

    run_name = metadata["run_name"] if metadata else path.stem
    model    = metadata.get("model", "?") if metadata else "?"
    prompt   = (metadata.get("prompt", "") if metadata else "")[:60]

    W = LABEL_WIDTH + 2 + BAR_WIDTH + 36
    print("═" * W)
    print(f"  {run_name}  [{model}]  {total_ms/1000:.3f}s")
    print(f"  Prompt: {prompt!r}")
    print("─" * W)

    # ── Gantt ──
    ruler_gap = BAR_WIDTH - len(f"{total_ms:.0f}ms") - 3
    print(f"{'':>{LABEL_WIDTH}}  0ms{'':>{ruler_gap}}{total_ms:.0f}ms")
    print(f"{'':>{LABEL_WIDTH}}  {'├' + '─' * (BAR_WIDTH - 2) + '┤'}")

    print(f"  {clr('░','think')} = thinking  {clr('█','gen')} = generating  {clr('▓','exec')} = executing (tool)  {clr('·','idle')} = idle")
    print("─" * W)
    for s, depth in build_tree(spans):
        t0    = parse_iso(s["startTime"])
        t1    = parse_iso(s["endTime"])
        stype = s.get("span.type", "")
        ttft  = s.get("ttft_ms") if stype == "llm_request" else None
        fill  = "▓" if stype in ("tool.execution", "tool.blocked_on_user") else "█"
        lbl   = span_label(s, depth)
        b     = bar(t0, t1, t_start, t_end, ttft_ms=ttft, fill=fill)
        print(f"{lbl:>{LABEL_WIDTH}}  {b}{span_extra(s)}")

    print("─" * W)
    print()

    # ── summary ──
    def pct(ms): return f"{ms/total_ms*100:.1f}%" if total_ms else "—"
    print(f"  End-to-end: {total_ms/1000:.3f}s")
    print(f"  Thinking:   {thinking_ms/1000:.3f}s  ({pct(thinking_ms)})")
    print(f"  Generation: {generation_ms/1000:.3f}s  ({pct(generation_ms)})")
    print(f"  Execution:  {execution_ms/1000:.3f}s  ({pct(execution_ms)})")
    print(f"  Other:      {other_ms/1000:.3f}s  ({pct(other_ms)})")
    print()

    # ── per-call breakdown ──
    print(f"  LLM calls ({len(llm_spans)}):")
    for i, s in enumerate(llm_spans, 1):
        ttft = s.get("ttft_ms", "?")
        dur  = s["durationMs"]
        gen  = round(dur - ttft, 1) if isinstance(ttft, (int, float)) else "?"
        ctx  = s.get("llm_request.context", "?")
        print(
            f"    #{i}  {dur:7.0f}ms total"
            f"  ttft={ttft}ms  gen≈{gen}ms"
            f"  [{ctx}]  model={s.get('model','?')}"
            f"  in={s.get('input_tokens','?')} out={s.get('output_tokens','?')} tok"
        )
    print()

    # ── final output ──
    # Last assistant message whose content contains at least one text block,
    # excluding the background title-generation response ({"title": "..."}).
    def is_title_response(texts: list[str]) -> bool:
        if len(texts) != 1:
            return False
        try:
            obj = json.loads(texts[0])
            return isinstance(obj, dict) and list(obj.keys()) == ["title"]
        except (json.JSONDecodeError, ValueError):
            return False

    final_text = None
    for obj in reversed(log_bodies):
        if obj.get("role") == "assistant":
            texts = [
                b["text"] for b in obj.get("content", [])
                if b.get("type") == "text" and b.get("text", "").strip()
            ]
            if texts and not is_title_response(texts):
                final_text = "\n".join(texts)
                break
    if final_text:
        print(f"  Final output:")
        for line in final_text.splitlines():
            print(f"    {line}")
        print()


def main():
    parser = argparse.ArgumentParser(description="Analyze and visualize run_claude.py trace files.")
    parser.add_argument("traces", nargs="+", type=Path, help=".jsonl trace file(s)")
    args = parser.parse_args()
    for path in args.traces:
        if not path.is_file():
            print(f"Error: '{path}' not found")
        else:
            analyze(path)


if __name__ == "__main__":
    main()
