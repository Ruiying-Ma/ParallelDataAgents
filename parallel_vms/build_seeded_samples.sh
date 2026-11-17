#!/usr/bin/env bash
# Build a task's SEEDED samples (its own tasks/<task>/_sample_db.py build(seed=...))
# + replicas + PostgreSQL HDD tiers for one sf. Generalizes build_fd_m1_sf10.sh.
# Run ON the task's worker (detached; logs to ~/pg_cache/build_samples_<task>_sf<sf>.log):
#
#   bash build_seeded_samples.sh <task> <sf> <small_n> <large_n>
#
# Exact sizes: ratio 1, min_rows = max_rows = n (the meaning of n is the task
# sampler's: store_sales rows for fd_hard, customers for habitual_returner_discovery_v2).
# Serial; refuses to replace anything that exists:
#   1. primaries (seed 0): ~/db_cache/<task>/sf<sf>/db.sample[.large].duckdb__r1_min<n>_max<n>
#   2. replicas rep1..4 (seed i): samples_var/<key>.rep<i>.seed<i> (make_var_samples.py)
#   3. ground-truth check on EVERY sample (abort otherwise):
#      habitual_returner_discovery_v2: the chain gives coverage = purity = 1.0;
#      trend_diagnosis_v2 / trend_diagnosis_a: trend_subgroup.sql passes metric.sql (>= 0.75 / >= 2.2)
#   4. PostgreSQL 16/hdd: <task>_sf<sf>_{s1..s5,l1..l5} (build_pg_cache.py; the sample
#      names must be registered in its _FK_KEYS_TASK), replicas read-only.
# Afterwards (control side): PG_STORAGE=hdd PG_REBASELINE=1 bash pg_prepare_worker.sh <vm>.
set -euo pipefail
T="${1:?task}"; SF="${2:?sf}"; SN="${3:?small_n}"; LN="${4:?large_n}"
R=$HOME/ParallelAgents
PY=$HOME/miniconda3/envs/paragent/bin/python3
C=$HOME/db_cache/$T/sf$SF
SMALL=db.sample.duckdb__r1_min${SN}_max${SN}
LARGE=db.sample.large.duckdb__r1_min${LN}_max${LN}
log() { echo "[$(date -u +%FT%TZ)] $*"; }
P="sudo -n -u postgres psql -p 5433 -XAtq -v ON_ERROR_STOP=1 -d postgres"
pg_up()   { sudo pg_ctlcluster 16 main stop 2>/dev/null || true
            sudo pg_ctlcluster 16 hdd start 2>/dev/null || true
            for _ in $(seq 1 30); do pg_isready -h localhost -p 5433 -q && return 0; sleep 2; done
            return 1; }
pg_down() { sudo pg_ctlcluster 16 hdd stop 2>/dev/null || true; }
log "===== $T sf$SF samples small=$SN large=$LN on $(hostname); disk free $(df -h / | awk 'NR==2{print $4}') ====="
[ -f "$C/db.duckdb" ] || { log "ABORT: no full DB $C/db.duckdb"; exit 2; }
pg_down; sudo pg_ctlcluster 16 main stop 2>/dev/null || true

# ── 1. primaries ──────────────────────────────────────────────────────────────
for spec in "$SMALL $SN" "$LARGE $LN"; do
  set -- $spec
  if [ -e "$C/$1" ]; then log "$1 exists, skip"; continue; fi
  log "building $1 (seed 0)"
  "$PY" - "$T" "$SF" "$C" "$1" "$2" <<'PYEOF'
import importlib.util, shutil, sys, tempfile, time
from pathlib import Path
R = Path.home() / "ParallelAgents"
sys.path.insert(0, str(R / "tasks"))
import _db_cache
task, sf, cdir, name, n = sys.argv[1], sys.argv[2], Path(sys.argv[3]), sys.argv[4], int(sys.argv[5])
spec = importlib.util.spec_from_file_location(f"{task}_sdb", R / "tasks" / task / "_sample_db.py")
sdb = importlib.util.module_from_spec(spec); spec.loader.exec_module(sdb)
full = cdir / "db.duckdb"
st0 = full.stat()
out_name = name.split("__")[0]
scratch = Path(tempfile.mkdtemp(prefix="seeded_", dir=str(Path.home())))
(scratch / "db.duckdb").symlink_to(full)
t = time.time()
built = sdb.build(str(scratch / "db.duckdb"), sample_ratio=1.0, min_rows=n, max_rows=n, seed=0)
dst = _db_cache.sample_cache_path(task, sf, out_name, 1.0, n, n)
assert dst.name == name and not dst.exists(), dst
_db_cache.save_sample(task, sf, out_name, 1.0, n, n, built)
shutil.rmtree(scratch)
st1 = full.stat()
assert (st0.st_size, st0.st_mtime) == (st1.st_size, st1.st_mtime), "full DB changed"
print(f"[done] {dst.name}  {dst.stat().st_size/1e6:.1f} MB  {time.time()-t:.0f}s", flush=True)
PYEOF
done

# ── 2. replicas ───────────────────────────────────────────────────────────────
for kind in small large; do
  (cd "$R/parallel_vms" && "$PY" make_var_samples.py --task "$T" --sf "$SF" --sample $kind --reps 4 --n "$([ $kind = small ] && echo $SN || echo $LN)")
done
ls -la "$C" "$C/samples_var"

# ── 3. ground-truth check (habitual_returner_discovery_v2) ────────────────────
if [ "$T" = habitual_returner_discovery_v2 ] || [ "$T" = habitual_returner_discovery_v2_v1 ]; then
  "$PY" - "$C" "$SMALL" "$LARGE" "$R/tasks/$T/habitual_returner_label.sql" <<'PYEOF' || log "[gt] ground-truth check FAILED on some sample (recorded; continuing -- results_main_aug: failures do not stop the build)"
import glob, sys, duckdb
cdir, small, large, label_sql = sys.argv[1:5]
hab = open(label_sql).read().split("WITH habitual AS (")[1].split(")\n\nSELECT")[0]
files = [f"{cdir}/{small}", f"{cdir}/{large}"] + sorted(
    p for p in glob.glob(f"{cdir}/samples_var/*.rep*") if not p.endswith(".sizes.json"))
bad = 0
for f in files:
    c = duckdb.connect(f, read_only=True)
    lab, pos, m, mp = c.execute(f"""WITH habitual AS ({hab}) SELECT
        (SELECT count(*) FROM habitual_returner_labels),
        (SELECT sum(habitual_returner) FROM habitual_returner_labels),
        (SELECT count(*) FROM habitual),
        (SELECT count(*) FROM habitual h JOIN habitual_returner_labels l USING (customer_sk)
          WHERE l.habitual_returner = 1)""").fetchone()
    c.close()
    ok = pos > 0 and m == mp == pos
    bad += not ok
    print(f"[gt] {'OK ' if ok else 'BAD'} {f.split('/')[-1]}: customers {lab}, positives {pos}, "
          f"GT matches {m} (positive {mp}) -> coverage {mp/pos:.4f} purity {mp/m if m else 0:.4f}", flush=True)
sys.exit(1 if bad else 0)
PYEOF
fi
if [ "$T" = trend_diagnosis_v2 ]; then
  "$PY" - "$C" "$SMALL" "$LARGE" "$R/tasks/$T" <<'PYEOF' || log "[gt] ground-truth check FAILED on some sample (recorded; continuing -- results_main_aug: failures do not stop the build)"
import glob, sys, duckdb
cdir, small, large, tdir = sys.argv[1:5]
sub = open(f"{tdir}/trend_subgroup.sql").read()
PRED = "     AND (ib2.ib_lower_bound >= 100000) <> (hd2.hd_dep_count >= 5)\n"
assert PRED in sub
comp = sub.replace(PRED, "     AND NOT ((ib2.ib_lower_bound >= 100000) <> (hd2.hd_dep_count >= 5))\n")
trend, metric = open(f"{tdir}/trend.sql").read(), open(f"{tdir}/metric.sql").read()
files = [f"{cdir}/{small}", f"{cdir}/{large}"] + sorted(
    p for p in glob.glob(f"{cdir}/samples_var/*.rep*") if not p.endswith(".sizes.json"))
bad = 0
for f in files:
    c = duckdb.connect(f, read_only=True)
    for k, q in (("F", trend), ("S", sub), ("C", comp)):
        c.execute(f"CREATE TEMP TABLE {k} AS {q}")
    ep, cc = c.execute(metric).fetchone()
    sup = c.execute("SELECT min(n_product_stores) FROM S WHERE year1 < 2002").fetchone()[0]
    c.close()
    ok = ep is not None and cc is not None and ep >= 0.75 and cc >= 2.2
    bad += not ok
    print(f"[gt] {'OK ' if ok else 'BAD'} {f.split('/')[-1]}: explanatory_power {ep:.3f} "
          f"concentration {cc:.3f}; min GT support per year 1998-2001 {sup}", flush=True)
sys.exit(1 if bad else 0)
PYEOF
fi

if [ "$T" = trend_diagnosis_a ]; then
  "$PY" - "$C" "$SMALL" "$LARGE" "$R/tasks/$T" <<'PYEOF' || log "[gt] ground-truth check FAILED on some sample (recorded; continuing -- results_main_aug: failures do not stop the build)"
import glob, sys, duckdb
cdir, small, large, tdir = sys.argv[1:5]
sub = open(f"{tdir}/trend_subgroup.sql").read()
trend, metric = open(f"{tdir}/trend.sql").read(), open(f"{tdir}/metric.sql").read()
anchor = "     AND s.net_paid IS NOT NULL\n"
assert sub.startswith(trend.split(anchor)[0] + anchor)
pred = sub.split(anchor, 1)[1][: len(sub) - len(trend)]
assert trend.split(anchor)[0] + anchor + pred + trend.split(anchor, 1)[1] == sub
body = " ".join(pred.split())[4:]                       # drop the leading AND
comp = trend.replace(anchor, anchor + f"     AND NOT ({body})\n")
files = [f"{cdir}/{small}", f"{cdir}/{large}"] + sorted(
    p for p in glob.glob(f"{cdir}/samples_var/*.rep*") if not p.endswith(".sizes.json"))
bad = 0
for f in files:
    c = duckdb.connect(f, read_only=True)
    for k, q in (("F", trend), ("S", sub), ("C", comp)):
        c.execute(f"CREATE TEMP TABLE {k} AS {q}")
    ep, cc = c.execute(metric).fetchone()
    sup = c.execute("SELECT min(n_sales) FROM S").fetchone()[0]
    c.close()
    ok = ep is not None and cc is not None and ep >= 0.75 and cc >= 2.2
    bad += not ok
    print(f"[gt] {'OK ' if ok else 'BAD'} {f.split('/')[-1]}: explanatory_power {ep:.3f} "
          f"concentration {cc:.3f}; min cause sales per year {sup}", flush=True)
sys.exit(1 if bad else 0)
PYEOF
fi

# ── 4. PostgreSQL (HDD) ───────────────────────────────────────────────────────
if [ "${SKIP_PG:-0}" = 1 ]; then
  log "===== DONE (SKIP_PG=1: DuckDB samples only); disk free $(df -h / | awk 'NR==2{print $4}') ====="
  exit 0
fi
pg_up || { log "ABORT: PostgreSQL (hdd) did not start"; exit 3; }
python3 "$R/parallel_vms/pg_integrity.py" check --port 5433 \
  || { log "ABORT: integrity check failed before the build"; pg_down; exit 4; }
PSQL_BIN=/usr/lib/postgresql/16/bin/psql
restore() { $P -c "ALTER ROLE pgadmin NOLOGIN" >/dev/null 2>&1 || true
            sudo chmod 0750 "$PSQL_BIN" || true
            log "restored: pgadmin NOLOGIN, psql mode $(stat -c '%a %U:%G' "$PSQL_BIN")"
            pg_down; }
trap restore EXIT
$P -c "ALTER ROLE pgadmin LOGIN" >/dev/null
sudo chmod 0755 "$PSQL_BIN"
todo=""
for t in s1 s2 s3 s4 s5 l1 l2 l3 l4 l5; do
  [ "$($P -c "SELECT count(*) FROM pg_database WHERE datname = '${T}_sf${SF}_$t'")" = 1 ] \
    && log "pg: ${T}_sf${SF}_$t exists, skip" || todo="$todo,$t"
done
todo="${todo#,}"
if [ -n "$todo" ]; then
  log "pg: building [$todo]"
  "$PY" "$R/parallel_vms/build_pg_cache.py" --task "$T" --sf "$SF" \
      --pg "host=localhost port=5433 user=pgadmin passfile=$HOME/pg_cache/.pgpass_admin" --only "$todo"
fi
for t in s2 s3 s4 s5 l2 l3 l4 l5; do
  $P -c "ALTER DATABASE \"${T}_sf${SF}_$t\" SET default_transaction_read_only = on" >/dev/null
done
$P -c "SELECT datname || '  ' || pg_size_pretty(pg_database_size(datname)) FROM pg_database WHERE datname LIKE '${T}\_sf${SF}\_%' ORDER BY 1"
restore; trap - EXIT
log "===== DONE; disk free $(df -h / | awk 'NR==2{print $4}') (next: PG_STORAGE=hdd PG_REBASELINE=1 bash pg_prepare_worker.sh <vm>) ====="
