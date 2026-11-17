"""Speculation at the [Y/N] checkpoints of wrap_pool_pertable (``_speculate``).

Assembles the variant package the way ``tasks/runner.py`` does (base always-files
+ wrap + wrap_pool overlay + wrap_pool_pertable overlay + cost_estimate) into a
temp dir, builds tiny tier databases (small primary + 2 replicas, larger primary
+ 1 replica, full), and drives ``con.execute`` / ``con.loop`` with scripted
answers: each prompt is answered ``delay_s`` after it is printed. Queries are
made slow by data size (a filtered self cross join), per database, so a stage is
still running -- or already done -- when the answer arrives.

Checks per case: the result, output order, what was re-run after a budget stop
(finished replica / pooled queries are kept), the stop delay after an N, and
that no thread is left running. Run: ``python test_pertable_speculate.py`` (or
via pytest).
"""
from __future__ import annotations

import io
import os
import re
import shutil
import sys
import tempfile
import threading
import time
from contextlib import redirect_stdout
from pathlib import Path

import duckdb

_HERE = Path(__file__).resolve().parent
_REPO = _HERE.parents[1]
_BASE_ALWAYS = ("_util.py", "_log.py")
_WRAP_FILES = ("__init__.py", "_chunker.py", "_loop.py", "_materialize.py",
               "_plan_cost.py", "_render.py", "_sample.py")
_WRAP_POOL_OVERLAY = ("_sample.py", "_loop.py", "_render.py", "__init__.py", "_stddev.py")
_PERTABLE_OVERLAY = ("__init__.py", "_pertable.py", "_speculate.py", "_stddev.py")

# rows of t (execute) / u (loop) per database: t's self-join is ~4 s on the
# larger primary and the full data, instant elsewhere; u's per-query loop work
# is ~1 s on the samples
_ROWS = {"full": (15000, 10000), "s1": (500, 8000), "s2": (500, 8000),
         "s3": (500, 8000), "l1": (14000, 10000), "l2": (500, 10000)}
# rows of big (progress-bar cases): a group-by with steady progress, ~6-8 s on
# the full data, instant on the samples
_BIG = {"full": 80_000_000}


def _assemble(root: Path) -> None:
    dst = root / "duckloop"
    dst.mkdir(parents=True)
    for f in _BASE_ALWAYS:
        shutil.copy2(_REPO / "duckloop" / f, dst / f)
    for f in _WRAP_FILES:
        shutil.copy2(_HERE / "wrap" / f, dst / f)
    for f in _WRAP_POOL_OVERLAY:
        shutil.copy2(_HERE / "wrap_pool" / f, dst / f)
    for f in _PERTABLE_OVERLAY:
        shutil.copy2(_HERE / "wrap_pool_pertable" / f, dst / f)
    shutil.copytree(_HERE / "wrap" / "cost_estimate", dst / "cost_estimate",
                    ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))


def _build(root: Path) -> dict:
    paths = {}
    for name, (nt, nu) in _ROWS.items():
        p = root / f"{name}.duckdb"
        con = duckdb.connect(str(p))
        con.execute(f"CREATE TABLE t AS SELECT range AS x FROM range({nt})")
        con.execute(f"CREATE TABLE u AS SELECT range AS x FROM range({nu})")
        con.execute(f"CREATE TABLE big AS SELECT range AS x, hash(range) % 5000000 AS g "
                    f"FROM range({_BIG.get(name, 1000)})")
        con.close()
        paths[name] = p
    return paths


SCRIPT, ANSWERED, ASKED = [], [], []
REPLICA_RUNS, WRAPS, PASS = [], {}, [None]


def _scripted(q):
    ASKED.append(time.perf_counter())
    delay, ans = SCRIPT.pop(0)
    print(q, flush=True)
    time.sleep(delay)
    ANSWERED.append((q, ans, time.perf_counter()))
    print(f"<answer {ans}>", flush=True)
    return ans == "Y"


def _install_spies(dl):
    dl._sample._ask_proceed = _scripted
    orig_rer = dl._stddev.ReplicaExecRunner.__init__

    def spy_rer(self, *a, **k):
        orig_rer(self, *a, **k)
        REPLICA_RUNS.append([Path(p).stem for p in self._paths])

    dl._stddev.ReplicaExecRunner.__init__ = spy_rer
    orig_wrap, orig_pool = dl._sample._wrap, dl._pertable._run_pool_mem

    def spy_wrap(idx, part):
        if PASS[0] is not None:
            WRAPS[(PASS[0], idx)] = WRAPS.get((PASS[0], idx), 0) + 1
        return orig_wrap(idx, part)

    def spy_pool(*a, **k):
        PASS[0] = k.get("kind")
        try:
            return orig_pool(*a, **k)
        finally:
            PASS[0] = None

    dl._sample._wrap = spy_wrap
    dl._pertable._run_pool_mem = spy_pool


def _run(dl, label, fn, script, budget):
    SCRIPT[:] = list(script)
    ANSWERED.clear()
    ASKED.clear()
    REPLICA_RUNS.clear()
    WRAPS.clear()
    dl._speculate.SPECULATION_BUDGET_S = budget
    n_threads = threading.active_count()
    buf = io.StringIO()
    t0 = time.perf_counter()
    with redirect_stdout(buf):
        out = fn()
    t1 = time.perf_counter()
    text = buf.getvalue()
    print(f"\n######## {label} ({t1 - t0:.1f}s)\n{text[-2500:]}")
    assert not SCRIPT, f"{label}: unanswered {SCRIPT}"
    time.sleep(0.5)
    assert threading.active_count() <= n_threads, \
        f"{label}: threads left running: {[t.name for t in threading.enumerate()]}"
    return out, text, t0, t1


def main(root: Path | None = None) -> None:
    root = Path(root or tempfile.mkdtemp(prefix="dl_spec_"))
    _assemble(root / "pkg")
    paths = _build(root)
    os.environ["DUCKLOOP_SAMPLE_DB"] = str(paths["s1"])
    os.environ["DUCKLOOP_SAMPLE_DB_LARGE"] = str(paths["l1"])
    os.environ["DUCKLOOP_SAMPLE_DB_REPLICAS"] = os.pathsep.join(
        str(paths[n]) for n in ("s2", "s3"))
    os.environ["DUCKLOOP_SAMPLE_DB_LARGE_REPLICAS"] = str(paths["l2"])
    os.environ["DUCKLOOP_LOG"] = str(root / "events.jsonl")
    sys.path.insert(0, str(root / "pkg"))
    import duckloop as dl                      # noqa: E402  the assembled wrapper
    _install_spies(dl)

    con = dl.connect(str(paths["full"]), threads=4, memory_limit="4GB")
    q = "SELECT count(*) AS n FROM t a, t b WHERE (a.x * 7 + b.x) % 1013 = 0"
    truth = duckdb.connect(str(paths["full"]), read_only=True).execute(q).fetchone()[0]

    # A. execute: Y while each stage is still running
    res, text, t0, t1 = _run(dl, "A execute: Y while running",
                             lambda: con.execute(q), [(1, "Y"), (1, "Y")], budget=60)
    assert res.fetchone()[0] == truth
    assert [r for r in REPLICA_RUNS if "l2" in r] == [["l2"]], REPLICA_RUNS
    assert "standard deviation across 2 larger samples" in text, text

    # B. execute: Y after the larger stage is done, then N mid full-data run
    res, text, t0, t1 = _run(dl, "B execute: Y after done, then N mid-run",
                             lambda: con.execute(q), [(12, "Y"), (1, "N")], budget=60)
    stop_delay = t1 - ANSWERED[-1][2]
    print(f"[B] stop delay after N: {stop_delay * 1000:.0f} ms")
    assert text.index("<answer Y>") < text.index(
        "Estimated query results (estimated on a larger sample)")

    # C. execute: the budget (1.5 s) stops the larger stage while the primary
    #    runs; replica l2 had finished -> kept; a late Y re-runs only the primary
    res, text, t0, t1 = _run(dl, "C execute: budget stop, late Y",
                             lambda: con.execute(q), [(3, "Y"), (0.5, "N")], budget=1.5)
    assert [r for r in REPLICA_RUNS if "l2" in r] == [["l2"]], \
        f"replica re-run after the stop: {REPLICA_RUNS}"
    assert "standard deviation across 2 larger samples" in text, text

    # loops over u: 24 queries
    prefix = "WITH base AS (SELECT x FROM u)"
    tmpl = ("SELECT {k} AS k, count(*) AS n, avg(a.x) AS m FROM base a, base b "
            "WHERE (a.x * {k} + b.x) % 1013 = 0")
    ks = list(range(3, 27))

    def _loop():
        return con.loop(tmpl, prefix=prefix, k=ks, order_by=[("n", "desc")], top_k=0.5)

    # D. loop: both stages stopped by the budget (2 s), late Y (4 s) resumes
    out, text, t0, t1 = _run(dl, "D loop: budget stop + resume at both checkpoints",
                             _loop, [(4, "Y"), (4, "Y")], budget=2)
    n_surv = int(re.search(r"top_k=0.5 \((\d+)\) queries", text).group(1))
    assert len(out) == n_surv, (len(out), n_surv)
    for kind in ("sample", "large"):
        runs = {i: c for (k, i), c in WRAPS.items() if k == kind}
        reruns = {i: c for i, c in runs.items() if c > 1}
        print(f"[D] {kind} pass: {len(runs)} queries run, {len(reruns)} of them twice")
        assert all(c == 2 for c in reruns.values()), reruns
        assert len(reruns) <= 8, reruns
    assert text.count("for the larger sample run") == 1, text
    assert f"{len(ks)}/{len(ks)}" in text and f"{n_surv}/{n_surv}" in text, text
    assert "the standard deviation across 2 larger samples" in text, text

    # E. loop: Y while running, then N mid tier pass
    out, text, t0, t1 = _run(dl, "E loop: Y while running, then N mid tier pass",
                             _loop, [(1, "Y"), (3, "N")], budget=60)
    assert len(out) == len(ks), len(out)
    assert all(c == 1 for c in WRAPS.values()), WRAPS
    stop_delay = t1 - ANSWERED[-1][2]
    print(f"[E] stop delay after N: {stop_delay * 1000:.0f} ms")
    # ---- chaining through every remaining stage ----
    # F. execute: a long wait at prompt 1 (20 s) -> the chain runs the larger
    #    sample AND the full data meanwhile; both later answers are instant
    res, text, t0, t1 = _run(dl, "F execute: long wait at P1, chain finishes the call",
                             lambda: con.execute(q), [(20, "Y"), (0.2, "Y")], budget=60)
    assert res.fetchone()[0] == truth
    p2_after_y1, end_after_y2 = ASKED[1] - ANSWERED[0][2], t1 - ANSWERED[1][2]
    print(f"[F] prompt 2 shown {p2_after_y1 * 1000:.0f} ms after Y1; "
          f"call returned {end_after_y2 * 1000:.0f} ms after Y2")
    assert p2_after_y1 < 0.5 and end_after_y2 < 0.5, (p2_after_y1, end_after_y2)

    # G. loop: the chain ran the tier pass during a long wait; N at prompt 2 ->
    #    the small-sample results, nothing of the tier pass shown
    out, text, t0, t1 = _run(dl, "G loop: chain ran ahead, then N at P2", _loop,
                             [(40, "Y"), (0.5, "N")], budget=60)
    assert len(out) == len(ks), len(out)
    assert any(k == "large" for k, _ in WRAPS), "the chain did not run the tier pass"
    assert "Results over a larger sample" not in text and "for the larger sample run" not in text

    # H. execute: the budget (6 s) fires while the chain is already in the
    #    full-data run (larger sample done at ~4 s) -> segment 1 kept; a late Y
    #    shows it at once and the chain resumes the full-data run
    res, text, t0, t1 = _run(dl, "H execute: budget fires in a later stage",
                             lambda: con.execute(q), [(8, "Y"), (0.5, "Y")], budget=6)
    assert res.fetchone()[0] == truth
    assert text.count("Estimated query results (estimated on a larger sample)") == 1, text
    p2_after_y1 = ASKED[1] - ANSWERED[0][2]
    print(f"[H] prompt 2 shown {p2_after_y1 * 1000:.0f} ms after Y1")
    assert p2_after_y1 < 0.5, p2_after_y1

    # I. an error in a later stage is shown only after the yes that reaches it
    qe = ("SELECT CASE WHEN (SELECT count(*) FROM big) > 1000000 "
          "THEN error('boom on the full data') ELSE 1 END AS x")
    res, text, *_ = _run(dl, "I1 execute: error in the full-data stage, N at P2",
                         lambda: con.execute(qe), [(5, "Y"), (0.5, "N")], budget=60)
    assert res.fetchone()[0] == 1 and "boom" not in text
    try:
        _run(dl, "I2 execute: error in the full-data stage, Y at P2",
             lambda: con.execute(qe), [(5, "Y"), (0.5, "Y")], budget=60)
        raise AssertionError("the full-data error was not raised")
    except AssertionError:
        raise
    except Exception as e:
        assert "boom on the full data" in str(e), repr(e)
        print(f"[I2] {type(e).__name__} raised after Y at P2, as without speculation")

    # ---- progress bar on the full-data execute (Python-drawn, _ProgressBar) ----
    _check_replay_rules(dl)
    qb = "SELECT count(*) AS n FROM (SELECT g, sum(x) FROM big GROUP BY g)"
    fr = re.compile(r"\r\s*(\d+)% ▕")

    def frames(text):
        return [int(m.group(1)) for m in fr.finditer(text)]

    def after_answer(text):
        return text[text.rindex("<answer"):]

    # case 1: the run finished before the Y -> no bar at all
    res, text, *_ = _run(dl, "bar 1: finished, then Y", lambda: con.execute(qb),
                         [(0.5, "Y"), (20, "Y")], budget=60)
    assert frames(text) == [], frames(text)
    assert "Query results on the full data" in text
    # case 2: Y while the bar shows -> its latest frame, then live to 100 %
    #   (chained: the full-data run starts right after prompt 1, so Y2 at 3 s
    #   lands ~3.5 s into it)
    res, text, *_ = _run(dl, "bar 2: Y while the bar shows", lambda: con.execute(qb),
                         [(0.5, "Y"), (3, "Y")], budget=60)
    f = frames(text)
    print(f"[bar 2] frames shown: {f[:4]} ... {f[-3:]}")
    assert frames(text[:text.rindex("<answer")]) == [], "bar shown before the answer"
    assert f[0] > 0 and f == sorted(f) and len(set(f)) == len(f) and f[-1] == 100, f
    assert after_answer(text).count("elapsed)") == 1
    # case 3: Y before the 2 s mark -> the bar appears live
    res, text, *_ = _run(dl, "bar 3: Y before 2 s", lambda: con.execute(qb),
                         [(0.5, "Y"), (0.2, "Y")], budget=60)
    f = frames(text)
    assert f and f == sorted(f) and f[-1] == 100, f
    # case 4: the budget (3 s) stops the run; Y at 5 s -> fresh bar from the rerun
    res, text, *_ = _run(dl, "bar 4: budget stop, then Y", lambda: con.execute(qb),
                         [(0.5, "Y"), (5, "Y")], budget=3)
    f = frames(text)
    print(f"[bar 4] frames shown: {f[:4]} ... {f[-3:]}")
    assert f and f == sorted(f) and f[-1] == 100 and text.count("elapsed)") == 1, f
    # N while the bar shows -> no bar
    res, text, *_ = _run(dl, "bar N: N while the bar shows", lambda: con.execute(qb),
                         [(0.5, "Y"), (4, "N")], budget=60)
    assert frames(text) == [], frames(text)

    con.close()
    print("\nALL SPECULATION CHECKS PASSED")


def _check_replay_rules(dl):
    """Showing a segment: a finished bar is dropped, an unfinished one collapsed to its
    latest frame, other output kept in order."""
    sp = dl._speculate
    for writes, want in (
            ([("frame", "\r 5%"), ("frame", "\r 9%"), ("end", "\r100%\n"), ("text", "R\n")],
             "R\n"),
            ([("text", "A\n"), ("frame", "\r 5%"), ("frame", "\r 9%")], "A\n\r 9%"),
            ([("frame", "\r 5%"), ("end", "\n"), ("text", "B\n"), ("frame", "\r 3%")],
             "B\n\r 3%")):
        buf = io.StringIO()
        with redirect_stdout(buf):
            router = sp._Router()

            def stage_thread():
                for kind, t in writes:
                    {"frame": sp.write_frame, "end": sp.end_frames,
                     "text": sys.stdout.write}[kind](t)

            th = threading.Thread(target=stage_thread)
            th.start()
            th.join()
            router.show(1)                 # the worker wrote segment 1
            router.uninstall()
        assert buf.getvalue() == want, (writes, buf.getvalue())
    print("[bar] replay rules OK")


def test_speculation(tmp_path):
    main(tmp_path)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else None)
