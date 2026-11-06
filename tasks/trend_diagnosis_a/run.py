#!/usr/bin/env python3
"""
Project setup for trend_diagnosis_a (anomalous-trend root-cause diagnosis, GSP-style cause).

Creates a project folder containing:
    db.duckdb   — copy of tpcds/databases/base_sf{sf}.duckdb with a synthetic 2002
                  anomaly in net_paid across all three sales channels. The cause is
                  an either-or of two binary attributes (GSP's XOR pattern):
                    item price at/above the median  XOR  sold online (catalog / web)
                  i.e. expensive items sold in stores, or cheap items sold online.
                  In 2002 those sales' net_paid is raised and the other sales'
                  net_paid is lowered slightly, by per-cell factors solved EXACTLY
                  from the 2002 cell totals (as GSP solves its transfer T) so that
                  every channel and both price halves show the same 2001->2002
                  change: no single attribute carries a signal, only the
                  price x channel combination does. See ``_inject_trend_spike``.
    trend.sql   — the trend query whose 2001->2002 spike the agent must explain
    metric.sql  — explanatory_power / concentration of a candidate subgroup
    task.md     — task description

The original base_sf{sf}.duckdb is never modified.

Usage:
    python run.py --mode <vanilla|duckloop> --sf <sf> --model <model> --run_id <id> ...
"""
import shutil
import sys
import duckdb
import numpy as np
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from runner import REPO_ROOT, run_task

TASK_NAME = "trend_diagnosis_a"
TASK_DIR  = Path(__file__).parent
ASSETS_DIR = TASK_DIR


# ── Synthesis ─────────────────────────────────────────────────────────────────
#
# Cells: price half (i_current_price >= median of item.i_current_price) x channel
# (store / catalog / web). The cause = expensive & store, cheap & catalog, cheap & web.
# Only 2002 sales with a non-NULL net_paid are touched. For each cell c a per-row amount
# x_c is solved (KKT least squares around the soft targets +G / -R x the cell's 2002
# average) under the exact constraints
#     sum_{c in channel k} x_c N_c = D * N_k     (every channel)
#     sum_{c in price half h} x_c N_c = D * N_h  (both price halves)
# with D the common per-row change; sales of items without a price get D too.
# Each cell's x_c is applied as one multiplicative factor on its ELIGIBLE rows (those
# whose new net_paid stays inside the column's existing [min, max]), so the factor is
# solved on the eligible rows' totals and the cell's total change is exactly x_c * N_c.
#
# Afterwards every money column of the three sales and three returns tables except
# *_net_paid is DROPPED (``dropped_column``): TPC-DS derives net_paid from the sale's
# prices (e.g. ss_net_paid = ss_ext_sales_price - ss_ext_discount_amt), and a return's
# amounts from the sale's unit price, so with those columns present a value-only change
# of net_paid breaks a per-row formula in every 2002 sale (an agent found exactly that).

TARGET_GT, TARGET_REST = 0.25, 0.05

CHANNELS = [
    dict(name="store",   table="store_sales",   date="ss_sold_date_sk", item="ss_item_sk",
         paid="ss_net_paid", deps=[]),
    dict(name="catalog", table="catalog_sales", date="cs_sold_date_sk", item="cs_item_sk",
         paid="cs_net_paid", deps=[]),
    dict(name="web",     table="web_sales",     date="ws_sold_date_sk", item="ws_item_sk",
         paid="ws_net_paid", deps=[]),
]

DROP_TABLES = ("store_sales", "catalog_sales", "web_sales",
               "store_returns", "catalog_returns", "web_returns")


def dropped_column(table: str, column: str, data_type: str) -> bool:
    """The columns removed from the task DB: every money (DECIMAL) column of the sales
    and returns tables except *_net_paid. Also used by build_full_cache.py's verify."""
    return (table in DROP_TABLES and data_type.upper().startswith("DECIMAL")
            and not column.endswith("_net_paid"))


def _is_cause(ph: int, ch: int) -> bool:
    return (ph == 1) != (ch > 0)


def _solve(N, avg, cells):
    """Per-row amounts x (6 cells) and common change D; see the header comment."""
    rows = []
    for k in range(3):
        rows.append([N[i] if cells[i][1] == k else 0.0 for i in range(6)]
                    + [-sum(N[i] for i in range(6) if cells[i][1] == k)])
    for h in (0, 1):
        rows.append([N[i] if cells[i][0] == h else 0.0 for i in range(6)]
                    + [-sum(N[i] for i in range(6) if cells[i][0] == h)])
    A = np.array(rows)
    target = np.array([TARGET_GT * avg[i] if _is_cause(*cells[i]) else -TARGET_REST * avg[i]
                       for i in range(6)])
    W = np.diag(list(1.0 / avg ** 2) + [1e-12])
    t = np.concatenate([target, [0.0]])
    K = np.block([[2 * W, A.T], [A, np.zeros((A.shape[0], A.shape[0]))]])
    rhs = np.concatenate([2 * W @ t, np.zeros(A.shape[0])])
    sol = np.linalg.lstsq(K, rhs, rcond=None)[0]
    return sol[:6], sol[6]


def _inject_trend_spike(db_path: Path) -> None:
    con = duckdb.connect(str(db_path))
    try:
        print("[setup] Injecting the 2002 net_paid anomaly (price half x channel XOR) ...")
        med = con.execute("SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY i_current_price) "
                          "FROM item WHERE i_current_price IS NOT NULL").fetchone()[0]
        # 2002 rows of every channel: rowid, price half (NULL = no price), the columns.
        for k, ch in enumerate(CHANNELS):
            cols = [ch["paid"]] + ch["deps"]
            lim = con.execute("SELECT " + ", ".join(f"min({c}), max({c})" for c in cols)
                              + f" FROM {ch['table']}").fetchone()
            ch["limits"] = {c: (float(lim[2 * j]), float(lim[2 * j + 1])) for j, c in enumerate(cols)}
            con.execute(f"""CREATE OR REPLACE TEMP TABLE _r{k} AS
                SELECT s.rowid AS rid, {k} AS ch,
                       CASE WHEN i.i_current_price IS NULL THEN NULL
                            WHEN i.i_current_price >= {med} THEN 1 ELSE 0 END AS ph,
                       {', '.join(f's.{c}::DOUBLE AS {c}' for c in cols)}
                FROM {ch['table']} s JOIN date_dim d ON s.{ch['date']} = d.d_date_sk
                JOIN item i ON s.{ch['item']} = i.i_item_sk
                WHERE d.d_year = 2002 AND s.{ch['paid']} IS NOT NULL""")

        def eligible(k, factor_sql):
            ch = CHANNELS[k]
            conds = []
            for c in [ch["paid"]] + ch["deps"]:
                lo, hi = ch["limits"][c]
                conds.append(f"{c} + ({factor_sql} - 1) * {ch['paid']} BETWEEN {lo} AND {hi}")
            return " AND ".join(conds)

        cells = [(h, k) for h in (0, 1) for k in range(3)]
        N = np.array([con.execute(f"SELECT count(*) FROM _r{k} WHERE ph = {h}").fetchone()[0]
                      for h, k in cells], float)
        avg = np.array([con.execute(f"SELECT avg({CHANNELS[k]['paid']}) FROM _r{k} WHERE ph = {h}").fetchone()[0]
                        for h, k in cells], float)
        x, D = _solve(N, avg, cells)
        # factor per cell on its eligible rows; iterate (eligibility depends on the factor)
        f = 1 + x / avg
        for _ in range(4):
            Se = np.array([con.execute(f"SELECT coalesce(sum({CHANNELS[k]['paid']}), 0) FROM _r{k} "
                                       f"WHERE ph = {h} AND {eligible(k, repr(float(f[i])))}").fetchone()[0]
                           for i, (h, k) in enumerate(cells)], float)
            f = 1 + x * N / Se
        # sales of items without a price: the common per-row change D, per channel
        fnull = []
        for k in range(3):
            n0, s0 = con.execute(f"SELECT count(*), sum({CHANNELS[k]['paid']}) FROM _r{k} WHERE ph IS NULL").fetchone()
            g = 1 + D / (s0 / n0) if n0 else 1.0
            for _ in range(4):
                se = con.execute(f"SELECT coalesce(sum({CHANNELS[k]['paid']}), 0) FROM _r{k} "
                                 f"WHERE ph IS NULL AND {eligible(k, repr(float(g)))}").fetchone()[0]
                g = 1 + D * n0 / se if se else 1.0
            fnull.append(float(g))
        for i, (h, k) in enumerate(cells):
            print(f"  {'expensive' if h else 'cheap':9} & {CHANNELS[k]['name']:7} rows {int(N[i]):>10,}  "
                  f"factor x{f[i]:.4f}{'  (cause)' if _is_cause(h, k) else ''}")
        print(f"  no-price items: factors {', '.join(f'x{g:.4f}' for g in fnull)}; common change D = {D:+.2f}")
        # apply
        for k, ch in enumerate(CHANNELS):
            fac = ("CASE WHEN ph IS NULL THEN " + repr(float(fnull[k])) + " "
                   + " ".join(f"WHEN ph = {h} THEN {repr(float(f[i]))}" for i, (h, kk) in enumerate(cells) if kk == k)
                   + " END")
            con.execute(f"""CREATE OR REPLACE TEMP TABLE _u{k} AS
                SELECT rid, ROUND({ch['paid']} * f, 2) - {ch['paid']} AS delta FROM (
                    SELECT *, {fac} AS f FROM _r{k}) WHERE {eligible(k, 'f')}""")
            sets = ", ".join(f"{c} = {c} + u.delta" for c in [ch["paid"]] + ch["deps"])
            con.execute(f"UPDATE {ch['table']} AS s SET {sets} FROM _u{k} AS u WHERE s.rowid = u.rid")
            n = con.execute(f"SELECT count(*) FROM _u{k} WHERE delta <> 0").fetchone()[0]
            print(f"  {ch['table']}: {n:,} rows changed")
        # drop the money columns net_paid could be checked against
        cols = con.execute("SELECT table_name, column_name, data_type FROM duckdb_columns() "
                           "WHERE database_name = current_database()").fetchall()
        drop = [(t, c) for t, c, ty in cols if dropped_column(t, c, ty)]
        for t, c in drop:
            con.execute(f'ALTER TABLE "{t}" DROP COLUMN "{c}"')
        con.execute("CHECKPOINT")
        print(f"  dropped {len(drop)} money columns from {len({t for t, _ in drop})} tables")
        print("  Done.")
    finally:
        con.close()


# ── Task setup ────────────────────────────────────────────────────────────────

_DUCKLOOP_PROMPTS: dict = {
}


def _resolve_duckloop_prompt(duckloop_cfg: dict | None) -> str:
    """Pick the duckloop task.md from the chosen axes; raise if unsupported."""
    cfg = duckloop_cfg or {}
    key = (cfg.get("materialize"), cfg.get("parallel"), cfg.get("sample"), cfg.get("trim"))
    md = _DUCKLOOP_PROMPTS.get(key)
    if md is None:
        supported = ", ".join(str(k) for k in _DUCKLOOP_PROMPTS) or "(none)"
        raise ValueError(
            f"duckloop prompt unsupported for (materialize, parallel, sample, trim)={key}. "
            f"Supported: {supported}. Add a task_duckloop_*.md and register it in _DUCKLOOP_PROMPTS."
        )
    return md


def setup(project_dir: Path, mode: str, sf: str, vanilla_prompt: str,
          time_limit: str | None = None, duckloop_cfg: dict | None = None) -> None:
    # ── database ───────────────────────────────────────────────────────────────
    db_src = REPO_ROOT / "tpcds" / "databases" / f"base_sf{sf}.duckdb"
    if not db_src.exists():
        raise FileNotFoundError(f"Database not found: {db_src}")

    db_dst = project_dir / "db.duckdb"
    # Reuse a cached full DB (base + deterministic spike injection) if one exists.
    _reused = False
    try:
        import sys as _sys
        _sys.path.insert(0, str(REPO_ROOT / "tasks"))
        import _db_cache
        # wrap variants open db.duckdb READ-ONLY (hardlink the cache); plain vanilla
        # opens it read-write and needs a real copy.
        _is_wrap = bool(duckloop_cfg and duckloop_cfg.get("variant"))
        _reused = _db_cache.place_full_db(
            TASK_NAME, sf, db_dst, writable=(mode == "vanilla" and not _is_wrap))
        if _reused:
            print(f"[setup] reused cached full db.duckdb ({_db_cache.full_db_path(TASK_NAME, sf)})")
    except Exception as _e:
        print(f"[setup] full-DB cache unavailable ({_e}); building fresh")
        _reused = False
    if not _reused:
        print(f"[setup] Copying {db_src.name} → db.duckdb ...")
        shutil.copy2(db_src, db_dst)          # copy; original stays untouched
        _inject_trend_spike(db_dst)
        try:
            import _db_cache
            _db_cache.save_full_db(TASK_NAME, sf, db_dst)
            print("[setup] cached full db.duckdb for future reuse")
        except Exception as _e:
            print(f"[setup] could not cache full db.duckdb ({_e})")

    # ── trend query and metric ────────────────────────────────────────────────
    for name in ("trend.sql", "metric.sql"):
        src = ASSETS_DIR / name
        if not src.exists():
            raise FileNotFoundError(f"{name} not found: {src}")
        shutil.copy2(src, project_dir / name)

    # ── task description ───────────────────────────────────────────────────────
    if mode == "vanilla":
        task_src = TASK_DIR / f"task_vanilla_{vanilla_prompt}.md"
    else:
        task_src = TASK_DIR / _resolve_duckloop_prompt(duckloop_cfg)
    if not task_src.exists():
        raise FileNotFoundError(f"Task file not found: {task_src}")
    text = task_src.read_text()
    if vanilla_prompt == "cmpr_budg":
        if not time_limit:
            raise ValueError("cmpr_budg requires a time_limit to fill in {{time_limit}}")
        text = text.replace("{{time_limit}}", time_limit)
    (project_dir / "task.md").write_text(text)


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    run_task(
        task_name    = TASK_NAME,
        setup_fn     = setup,
        valid_modes  = ["vanilla", "duckloop"],
        result_files = ["trend_subgroup.sql"],
        description  = __doc__,
    )
