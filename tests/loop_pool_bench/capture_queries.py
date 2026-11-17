"""Capture the EXACT #70 workload (prefix + 732 rendered triple queries).

Runs the reconstructed pipeline on the small sample (db.duckdb in CWD):
  phase 1: sweep_pairs_fast.py  -> real pair sweep via con.loop -> pair_results.csv
  phase 2: sweep_triples.py     -> builds the 732 triple candidates + prefix,
           then con.loop(...) is INTERCEPTED: we render the parts exactly as the
           runtime would (_render_parts) and dump them, without running them.

We monkeypatch `duckdb.connect` to return a Shim whose `.loop()`:
  - phase "pairs":   delegates to the real wrap runtime `_sample.run_passes`
                     (so pair_results.csv is byte-identical to what #70 used),
  - phase "triples": renders parts via `_render._render_parts`, dumps
                     captured/{prefix.sql, parts.jsonl, template.sql, meta.json},
                     then raises CaptureDone to stop before executing them.

Output: captured/ (consumed identically by setting1_batched.py and setting2_pool.py).
"""
from __future__ import annotations
import builtins, sys
import duckdb
import common

W = common.load_wrap()
_render, _chunker, _sample = W["_render"], W["_chunker"], W["_sample"]

MODE = {"phase": "pairs"}
_real_connect = duckdb.connect


class CaptureDone(Exception):
    pass


class Shim:
    """Wraps a real DuckDB connection; adds .loop() (the wrap-runtime entrypoint).

    The sweep scripts call duckdb.connect('db.duckdb', read_only=True,
    memory_limit='8GB', threads=4) — the wrap shim accepts those settings as
    kwargs, but real duckdb.connect only takes config={...}; fold them in."""
    def __init__(self, database=":memory:", read_only=False, config=None, **kw):
        cfg = dict(config or {})
        cfg.update(kw)                       # memory_limit, threads, ... -> config
        self._conn = _real_connect(database, read_only=read_only, config=cfg)

    def __getattr__(self, name):          # proxy execute/cursor/close/... to the real conn
        return getattr(self._conn, name)

    def loop(self, template, *, prefix="", where=None, distinct=False,
             top_k=None, top_p=None, order_by=None, **kwargs):
        parts, sql_params = _render._render_parts(template, where=where, distinct=distinct, **kwargs)
        if MODE["phase"] == "triples":
            common.dump_captured(prefix, parts, template, sql_params)
            raise CaptureDone()
        # pairs: run the real sweep so pair_results.csv matches #70 exactly.
        # The pair parts reference an INTERMEDIATE CTE (`events`) as well as the
        # terminal (`label_stats`); run_passes' single-terminal materialize would
        # drop `events`. So materialize EVERY top-level CTE as a temp table here,
        # then run with prefix="" (nothing left for run_passes to materialize).
        import re as _re
        for cte in dict.fromkeys(_re.findall(r"(\w+)\s+AS\s*\(", prefix)):
            try:
                self._conn.execute(
                    f'CREATE OR REPLACE TEMP TABLE "{cte}" AS ({prefix}\nSELECT * FROM "{cte}")')
            except Exception:
                pass   # skip regex false-positives (subquery aliases, etc.)
        chunks = _chunker.make_chunks(parts)
        return _sample.run_passes(
            self._conn, prefix="", chunks=chunks, sql_params=sql_params,
            logger=None, top_k=top_k, top_p=top_p, order_by=order_by,
            original_path=None, large_path=None,   # no escalation: small pass only
        )


def main():
    duckdb.connect = Shim

    # Drive run_passes' interactive prompts non-interactively: Y (finish the
    # small pass), then N (never escalate — no paths configured anyway).
    _answers = iter(["y", "n"] + ["n"] * 10)
    builtins.input = lambda *a, **k: next(_answers, "n")

    print("=== phase 1: pair sweep -> pair_results.csv ===", flush=True)
    MODE["phase"] = "pairs"
    g1 = {"__name__": "__main__"}
    exec(compile(open("sweep_pairs_fast.py").read(), "sweep_pairs_fast.py", "exec"), g1)

    print("\n=== phase 2: triple gen -> capture prefix + parts ===", flush=True)
    MODE["phase"] = "triples"
    g2 = {"__name__": "__main__"}
    try:
        exec(compile(open("sweep_triples.py").read(), "sweep_triples.py", "exec"), g2)
    except CaptureDone:
        print("[capture] triples con.loop intercepted; capture complete.")
    else:
        print("[capture] WARNING: triples con.loop was not reached — check the pipeline.")


if __name__ == "__main__":
    main()
