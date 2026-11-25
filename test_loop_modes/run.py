"""Loop-mode test: wrap_pool_pertable (base) vs _v1 / _v2 / _v3 on synthetic data.

Builds the synthetic DB + samples (build_synth.py), stages them as a fake
pertable cache, prepares one layout per variant with the REAL runner setup, and
runs each scenario (scenario.py) as a fresh agent process with scripted stdin
answers. Outputs land in test_loop_modes/outputs/<variant>__<scenario>.txt.

usage: python test_loop_modes/run.py <scratch_dir>
"""
import os
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
R = HERE.parent
sys.path.insert(0, str(R / "tasks"))
sys.path.insert(0, str(HERE))
import _db_cache  # noqa: E402
import build_synth  # noqa: E402

TASK, SF = "correlated_pairs", 1           # any real task name; data is synthetic
VARIANTS = ["wrap_pool_pertable", "wrap_pool_pertable_v1",
            "wrap_pool_pertable_v2", "wrap_pool_pertable_v3"]
SCENARIOS = ["exec", "loop", "loop_decline", "loop_single", "loop_nokill"]


def answers(mode, scenario):
    if mode == "v1":
        return ""                           # v1 must never prompt (EOF would = no)
    return "n\n" * 4 if scenario == "loop_decline" else "y\n" * 4


def main(scratch: Path):
    synth = scratch / "synth"
    full = build_synth.build(synth)
    # fake pertable cache: small_r0..4 -> pertable100k (+reps), large_r0..4 -> pertable1m
    _db_cache.CACHE_ROOT = scratch / "fakecache_synth"
    cdir = _db_cache.cache_dir(TASK, SF)
    cdir.mkdir(parents=True, exist_ok=True)
    for tier, kind in (("small", "100k"), ("large", "1m")):
        for i in range(5):
            name = (f"db.sample.pertable{kind}.duckdb" if i == 0
                    else f"db.sample.pertable{kind}.rep{i}.duckdb")
            for suf in ("", ".sizes.json"):
                dst = cdir / (name + suf)
                if not dst.exists():
                    dst.symlink_to(synth / f"{tier}_r{i}.duckdb{suf}")
    import runner
    os.environ.pop("DUCKLOOP_README", None)
    out_dir = HERE / "outputs"
    out_dir.mkdir(exist_ok=True)
    for v in VARIANTS:
        mode = v.rsplit("_", 1)[-1] if v[-2:] in ("v1", "v2", "v3") else "base"
        folder = scratch / "looptest" / f"{TASK}_looptest_{v}"
        if folder.exists():
            shutil.rmtree(folder)
        folder.mkdir(parents=True)
        (folder / "task.md").write_text("# synthetic loop-mode test\n")
        (folder / "db.duckdb").symlink_to(full)
        log = subprocess.run(
            [sys.executable, "-c",
             "import sys; sys.path[:0] = sys.argv[1:3]; import _db_cache, runner; "
             "from pathlib import Path; _db_cache.CACHE_ROOT = Path(sys.argv[3]); "
             f"runner.setup_duckloop_variant(Path(sys.argv[4]), {v!r}, sample_ratio=0.001, "
             f"min_rows=1000, max_rows=50000, sf={SF}, connector='CONNECTOR')",
             str(R / "tasks"), str(HERE), str(_db_cache.CACHE_ROOT), str(folder)],
            capture_output=True, text=True)
        if log.returncode:
            raise SystemExit(log.stdout + log.stderr)
        env = dict(os.environ)
        add = runner.duckloop_agent_env(folder, v)
        env.update(add)
        layout = sorted(p.name for p in (folder / "work" / ".sample").iterdir())
        for sc in SCENARIOS:
            p = subprocess.run([sys.executable, str(HERE / "scenario.py"), sc, mode],
                               cwd=folder / "work", env=env, input=answers(mode, sc),
                               text=True, capture_output=True, timeout=1200)
            text = (f"# variant={v} scenario={sc} stdin={answers(mode, sc)!r}\n"
                    f"# work/.sample: {layout}\n\n{p.stdout}"
                    + (f"\n--- STDERR ---\n{p.stderr}" if p.stderr.strip() else ""))
            (out_dir / f"{v}__{sc}.txt").write_text(text)
            print(f"{v:24s} {sc:13s} rc={p.returncode} "
                  f"{[l for l in p.stdout.splitlines() if l.startswith('[test]')]}")
    # ground truth on the full data
    import duckdb
    c = duckdb.connect(str(full), read_only=True)
    print("GT exec sum(n) =", c.execute("SELECT count(*) FROM sensor").fetchone()[0])
    print("GT corr(t, c) on pump =", c.execute(
        "SELECT corr(t, c) FROM sensor s JOIN device d USING (dev) "
        "WHERE kind = 'pump'").fetchone()[0])


if __name__ == "__main__":
    main(Path(sys.argv[1]))
