"""Extract the times-of-interest from each snippet's <card>.log.

For each snippet (loop or exec), pull actual + estimated per-pass times and
disk-spill flags. Writes test_cost_estimate/extracted_times.{json,csv}.

Pass model:
  con.loop : pass1 = small first batch, pass2 = small remainder, pass3 = larger.
  con.exec : pass1 = sample, pass2 = larger sample, pass3 = full data.

Sources (all from the verbatim log):
  * mat times      -> "Materializing prefix as <regular|temp> table(s) ... <estimation|larger sample> run..." then a "\t <dur>" line.
  * loop times     -> the progress-table rows "<done>/<total>  <elapsed> ...".
                      loop pass2 = final_small_elapsed - pass1_elapsed (elapsed is CUMULATIVE).
  * exec times     -> "Elapsed on the estimation: X" (sample), "... on the larger sample: X" (larger), "Elapsed on the full data: X" (full).
  * estimates      -> "Finishing the remaining ... estimated at ~X" (loop pass2, no spill marker);
                      "Running ... on a larger sample is estimated at T (materialization M[ (possible disk spill)], query execution Q[ (possible disk spill)])" (loop pass3);
                      "Estimated time on <a larger sample|the full data ...>: X[ (possible disk spill)]" (exec pass2/pass3).
  * disk-spill ACTUAL  -> "this query would spill to disk on <the small sample|the larger sample|the full data>" (spill is disabled, so it errors).
  * disk-spill ESTIMATED -> the "(possible disk spill)" note attached to an estimate.
"""
from __future__ import annotations

import csv
import glob
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent

# order matters: multi-char units (hr, ms, min) must precede their single-char
# prefixes (h, s) so e.g. "169.14 hr" matches "hr" and not just "h" (which would
# leave a stray "r" and detach a trailing "(possible disk spill)" marker).
_DUR = r"([\d.]+)\s*(us|ms|min|hr|h|s)"
_FACT = {"us": 1e-6, "ms": 1e-3, "s": 1.0, "min": 60.0, "hr": 3600.0, "h": 3600.0}


def dur_to_s(txt):
    m = re.search(_DUR, txt)
    if not m:
        return None
    return float(m.group(1)) * _FACT[m.group(2)]


def _kind(log, summ):
    if summ and summ.get("calls"):
        return summ["calls"][0].get("type")
    if "Materializing prefix as" in log and re.search(r"\d+/\d+\s+[\d.]", log):
        return "loop"
    if "Estimated time on" in log:
        return "execute"
    return None


def _progress_rows(text):
    """(done, total, elapsed_s) for each clean progress-table row."""
    rows = []
    for m in re.finditer(r"(?m)^\s*(\d+)/(\d+)\s+" + _DUR, text):
        rows.append((int(m.group(1)), int(m.group(2)),
                     float(m.group(3)) * _FACT[m.group(4)]))
    return rows


def _mat_after(text, marker):
    """The '\t <dur>' materialization time printed right after a marker line."""
    i = text.find(marker)
    if i < 0:
        return None
    tail = text[i + len(marker): i + len(marker) + 200]
    m = re.search(r"\n\s*" + _DUR, tail)
    return float(m.group(1)) * _FACT[m.group(2)] if m else None


def parse_loop(log):
    out = {"kind": "loop"}
    # ---- materialization (actual) ----
    out["a1_mat"] = _mat_after(log, "as regular table(s)")   # small (estimation run)
    out["a3_mat"] = _mat_after(log, "as temp table(s)")       # larger sample run
    # ---- split progress rows into small vs larger by the larger-mat position ----
    split = log.find("as temp table(s)")
    small_txt = log[:split] if split >= 0 else log
    large_txt = log[split:] if split >= 0 else ""
    small = _progress_rows(small_txt)
    large = _progress_rows(large_txt)
    out["a1_loop"] = small[0][2] if small else None           # first batch
    small_final = small[-1][2] if small else None
    out["a2_loop"] = (small_final - out["a1_loop"]) if (small_final is not None
                     and out["a1_loop"] is not None) else None
    out["a3_loop"] = large[-1][2] if large else None
    # ---- estimates ----
    m = re.search(r"Finishing the remaining .*? is estimated at ~" + _DUR, log)
    out["e2_loop"] = (float(m.group(1)) * _FACT[m.group(2)]) if m else None
    out["e2_spill"] = False  # this line never carries a spill marker
    m = re.search(
        r"is estimated at .*?\(materialization\s+" + _DUR +
        r"(?P<ms>\s*\(possible disk spill\))?, query execution\s+" + _DUR +
        r"(?P<qs>\s*\(possible disk spill\))?\)", log)
    if m:
        out["e3_mat"] = float(m.group(1)) * _FACT[m.group(2)]
        out["e3_mat_spill"] = bool(m.group("ms"))
        out["e3_loop"] = float(m.group(4)) * _FACT[m.group(5)]
        out["e3_loop_spill"] = bool(m.group("qs"))
    else:
        out.update(e3_mat=None, e3_mat_spill=None, e3_loop=None, e3_loop_spill=None)
    # ---- actual disk-spill (spill disabled -> error) ----
    sm = "would spill to disk on the small sample" in log
    lg = "would spill to disk on the larger sample" in log
    out["a1_spill"] = out["a2_spill"] = sm
    out["a3_spill"] = lg
    return out



CALL_MARK = "Estimating the sweep on a sample"


def _mat_before(text, end, marker="for the estimation run", window=500):
    """Materialization dur printed just before position `end` (the mat line +
    its '\t <dur>' precede the sweep header). None if no prefix was materialized."""
    seg = text[max(0, end - window):end]
    i = seg.rfind(marker)
    if i < 0:
        return None
    m = re.search(r"\n\s*" + _DUR, seg[i:])
    return float(m.group(1)) * _FACT[m.group(2)] if m else None


def parse_loop_calls(log):
    """One record per con.loop CALL (a snippet may call con.loop several times)."""
    starts = [m.start() for m in re.finditer(re.escape(CALL_MARK), log)]
    if not starts:
        return []
    bounds = starts + [len(log)]
    recs = []
    for ci in range(len(starts)):
        p0, p1 = bounds[ci], bounds[ci + 1]
        block = log[p0:p1]
        r = {"kind": "loop", "call": ci}
        # actual mat (small) sits just before this call's sweep header
        r["a1_mat"] = _mat_before(log, p0)
        # split the block into small vs larger at the larger-sample proceed line
        lg_i = re.search(r"Running .*? on a larger sample is estimated at", block)
        lg_split = lg_i.start() if lg_i else len(block)
        small_txt, large_txt = block[:lg_split], block[lg_split:]
        small = _progress_rows(small_txt)
        large = _progress_rows(large_txt)
        r["a1_loop"] = small[0][2] if small else None
        # remainder (pass 2) actual = last cumulative elapsed - first batch elapsed.
        # With a single progress row there are two distinct cases:
        #   done >= total -> the whole sweep finished in the first batch, so the
        #                    remainder time is genuinely 0.
        #   done <  total -> the remainder pass never completed (log truncated /
        #                    declined); its time is UNKNOWN -> None, not 0.
        if not small:
            r["a2_loop"] = None
        elif len(small) > 1:
            r["a2_loop"] = small[-1][2] - r["a1_loop"]
        else:
            done, total, _ = small[0]
            r["a2_loop"] = 0.0 if done >= total else None
        # larger actual: mat (for the larger sample run) + its progress row
        r["a3_mat"] = _mat_before(large_txt + " ", len(large_txt),
                                  marker="for the larger sample run", window=len(large_txt) + 1) if large_txt else None
        r["a3_loop"] = large[-1][2] if large else None
        # estimates
        m = re.search(r"Finishing the remaining .*? is estimated at ~" + _DUR, block)
        r["e2_loop"] = (float(m.group(1)) * _FACT[m.group(2)]) if m else None
        r["e2_spill"] = False
        m = re.search(r"is estimated at .*?\(materialization\s+" + _DUR +
                      r"(?P<ms>\s*\(possible disk spill\))?, query execution\s+" + _DUR +
                      r"(?P<qs>\s*\(possible disk spill\))?\)", block)
        if m:
            r["e3_mat"] = float(m.group(1)) * _FACT[m.group(2)]
            r["e3_mat_spill"] = bool(m.group("ms"))
            r["e3_loop"] = float(m.group(4)) * _FACT[m.group(5)]
            r["e3_loop_spill"] = bool(m.group("qs"))
        else:
            r.update(e3_mat=None, e3_mat_spill=None, e3_loop=None, e3_loop_spill=None)
        sm = "would spill to disk on the small sample" in block
        lg = "would spill to disk on the larger sample" in block
        r["a1_spill"] = r["a2_spill"] = sm
        r["a3_spill"] = lg
        recs.append(r)
    return recs


def parse_exec(log, summ):
    out = {"kind": "execute"}
    # ---- actual per-tier times ----
    m = re.search(r"Elapsed on the estimation:\s+" + _DUR, log)
    out["a1_time"] = dur_to_s(m.group(0)) if m else None
    m = re.search(r"Elapsed on the estimation on the larger sample:\s+" + _DUR, log)
    a2 = dur_to_s(m.group(0)) if m else None
    m = re.search(r"Elapsed on a larger sample:\s+" + _DUR, log)
    if a2 is None and m:
        a2 = dur_to_s(m.group(0))
    out["a2_time"] = a2
    m = re.search(r"Elapsed on the full data:\s+" + _DUR, log)
    out["a3_time"] = dur_to_s(m.group(0)) if m else None
    # fallback to events summary for any missing actual
    if summ and summ.get("calls"):
        for c in summ["calls"]:
            for p in c.get("passes", []):
                if p["kind"] == "sample" and out["a1_time"] is None:
                    out["a1_time"] = p["dur_s"]
                if p["kind"] == "large" and out["a2_time"] is None:
                    out["a2_time"] = p["dur_s"]
                if p["kind"] == "full" and out["a3_time"] is None:
                    out["a3_time"] = p["dur_s"]
    out["missing_full"] = out["a3_time"] is None
    # ---- estimates (+ spill) ----
    m = re.search(r"Estimated time on a larger sample:\s+" + _DUR +
                  r"(?P<s>\s*\(possible disk spill\))?", log)
    out["e2_time"] = (float(m.group(1)) * _FACT[m.group(2)]) if m else None
    out["e2_spill"] = bool(m.group("s")) if m else None
    m = re.search(r"Estimated time on the full data[^:]*:\s+" + _DUR +
                  r"(?P<s>\s*\(possible disk spill\))?", log)
    out["e3_time"] = (float(m.group(1)) * _FACT[m.group(2)]) if m else None
    out["e3_spill"] = bool(m.group("s")) if m else None
    # ---- actual disk-spill ----
    out["a1_spill"] = "would spill to disk on the small sample" in log
    out["a2_spill"] = "would spill to disk on the larger sample" in log
    out["a3_spill"] = "would spill to disk on the full data" in log
    return out


def extract_one(pypath, tag=""):
    sfx = f".{tag}" if tag else ""
    logp = pypath.parent / (pypath.stem + sfx + ".log")
    if not logp.exists():
        return None
    log = logp.read_text(errors="replace")
    summ = None
    sp = pypath.parent / (pypath.stem + sfx + ".summary.json")
    if sp.exists():
        try:
            summ = json.loads(sp.read_text())
        except Exception:
            summ = None
    tb = "Traceback (most recent call last)" in log
    if CALL_MARK in log:
        recs = parse_loop_calls(log)
    elif "Elapsed on the estimation:" in log or (summ and summ.get("calls") and summ["calls"][0].get("type") == "execute"):
        recs = [parse_exec(log, summ)]
    else:
        recs = [{"kind": ("error" if tb else None), "call": 0}]
    for i, rec in enumerate(recs):
        rec.setdefault("call", i)
        rec["error"] = tb
        rec["task"] = pypath.parts[-3]
        rec["trial"] = pypath.parts[-2]
        rec["card"] = pypath.stem
    return recs


def main():
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", default="", help="log filename tag to read "
                    "(e.g. v2 -> <card>.v2.log); output -> extracted_times[_tag]")
    tag = ap.parse_args().tag
    stem = f"extracted_times_{tag}" if tag else "extracted_times"
    recs = []
    for py in sorted(HERE.glob("*/*/*.py")):
        rs = extract_one(Path(py), tag=tag)
        if rs:
            recs.extend(rs)
    (HERE / f"{stem}.json").write_text(json.dumps(recs, indent=2))
    # flat CSV: union of all keys
    keys = ["task", "trial", "card", "call", "kind", "error"]
    for r in recs:
        for k in r:
            if k not in keys:
                keys.append(k)
    with open(HERE / f"{stem}.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        for r in recs:
            w.writerow(r)
    n_loop = sum(1 for r in recs if r["kind"] == "loop")
    n_exec = sum(1 for r in recs if r["kind"] == "execute")
    print(f"extracted {len(recs)} snippets ({n_loop} loop, {n_exec} exec) "
          f"with logs -> {stem}.{{json,csv}}")


if __name__ == "__main__":
    main()
