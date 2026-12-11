"""Synthetic data for the loop-mode test (test_loop_modes/run.py).

full.duckdb   sensor (3M rows) + device (50 rows). Planted: t = 2.5 * c + noise
              (corr(t, c) ~ 0.93); every other column is independent noise.
small_r{0..4} 1% of sensor (independent hash draws per replica), device whole.
large_r{0..4} 10% of sensor (likewise).
Each sample gets the .sizes.json sidecar the wrapper's estimator reads.
"""
import sys
from pathlib import Path

import duckdb

R = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(R / "tasks"))
from _sample_db_common import write_sizes_sidecar  # noqa: E402

N_ROWS = 3_000_000


def build(out_dir: Path):
    out_dir.mkdir(parents=True, exist_ok=True)
    full = out_dir / "full.duckdb"
    if not full.exists():
        con = duckdb.connect(str(full))
        con.execute("SELECT setseed(0.42)")
        con.execute(f"""
            CREATE TABLE sensor AS
            SELECT i AS id, (i % 50)::INT AS dev, (i % 10)::INT AS region,
                   random() AS a, random() AS b, random() AS c, random() AS d, random() AS e
            FROM range({N_ROWS}) r(i)""")
        con.execute("ALTER TABLE sensor ADD COLUMN t DOUBLE")
        con.execute("UPDATE sensor SET t = 2.5 * c + 0.35 * (random() - 0.5)")
        con.execute("""CREATE TABLE device AS
                       SELECT i AS dev, ['pump', 'fan', 'valve', 'motor', 'meter'][1 + i % 5] AS kind
                       FROM range(50) r(i)""")
        con.close()
    for tier, mod in (("small", 100), ("large", 10)):
        for seed in range(5):
            p = out_dir / f"{tier}_r{seed}.duckdb"
            if p.exists():
                continue
            con = duckdb.connect(str(p))
            con.execute(f"ATTACH '{full}' AS f (READ_ONLY)")
            con.execute(f"CREATE TABLE sensor AS SELECT * FROM f.sensor "
                        f"WHERE hash(id * 7919 + {seed}) % {mod} = 0")
            con.execute("CREATE TABLE device AS SELECT * FROM f.device")
            con.close()
            write_sizes_sidecar(str(p), str(full))
    return full


if __name__ == "__main__":
    build(Path(sys.argv[1]))
