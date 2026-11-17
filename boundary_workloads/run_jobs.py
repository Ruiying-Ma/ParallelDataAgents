# Worker side: run the first J jobs (8 queries each, FIXED query order) of one workload on the
# small sample with the trial's OWN loop package pool code -- duckloop _pertable._run_pool_mem or
# pgloop _pool.run_pool: same 8 workers and dynamic per-query timeout as the real small pass, one
# job at a time. The prefix sub-sample is SEEDED (DuckDB reservoir REPEATABLE(42) / PG setseed(0.42))
# so results are reproducible and later jobs can be appended to the same draw.
# Appends one row per job to <wdir>/jobs.jsonl; writes <wdir>/tables/k<8j>.txt with the package's
# own _finalize + _print_results_capped, and <wdir>/sample_pct.txt.
# usage: python run_jobs.py <cfg.json>   (cfg: engine, pkg_parent, wdir, jobs, sample | pg tiers, budget)
import sys, os, json, time, io, socket, contextlib, math
cfg = json.load(open(sys.argv[1]))
wdir, J, eng = cfg['wdir'], int(cfg['jobs']), cfg['engine']
os.environ.update({k: str(v) for k, v in cfg['env'].items()})
os.environ['DUCKLOOP_LOG'] = os.devnull
sys.path.insert(0, cfg['pkg_parent'])
sw = json.load(open(f'{wdir}/sweep.json'))
parts = [json.loads(l)['sql'] for l in open(f'{wdir}/queries.jsonl')]
n = len(parts)
keys = sw['param_keys']; combos = [tuple(c) if isinstance(c, list) else c for c in sw['param_combos']] if sw['param_combos'] else None
assert not os.path.exists(f'{wdir}/jobs.jsonl'), 'jobs.jsonl exists: refusing to mix runs'
os.makedirs(f'{wdir}/tables', exist_ok=True)
meta = {'host': socket.gethostname(), 'engine': eng, 'subsample_seed': 42, **cfg.get('meta', {})}

if eng == 'duckdb':
    import duckdb
    from duckloop import _pertable as P, _sample as S, _chunker
    def _seeded(prefix, n_rows, scratch):        # P._subsample_terminal + REPEATABLE seed
        ctes = P._materialize.parse_ctes(scratch.cur, prefix)
        if not ctes: return 0.0
        term = ctes[-1][0]; t0 = time.perf_counter()
        scratch.cur.execute(f'CREATE OR REPLACE TABLE "{scratch.name}"."{term}" AS SELECT * FROM '
                            f'"{scratch.name}"."{term}" USING SAMPLE reservoir({int(n_rows)} ROWS) REPEATABLE (42)')
        return time.perf_counter() - t0
    P._subsample_terminal = _seeded
    st0 = os.stat(cfg['sample'])
    conn = duckdb.connect(cfg['sample'], read_only=True)
    if cfg.get('threads'): conn.execute(f"PRAGMA threads={int(cfg['threads'])}")
    if cfg.get('memory_limit'): conn.execute(f"PRAGMA memory_limit='{cfg['memory_limit']}'")
    meta.update(duckdb=duckdb.__version__, sample=cfg['sample'], threads=cfg.get('threads'), memory_limit=cfg.get('memory_limit'))
    sc = json.load(open(cfg['sample'] + '.sizes.json'))
    s = sum(int(v) for v in sc['sample'].values()); f = sum(int(v) for v in sc['full'].values())
    pct = 100 * s / f; pct = f'{pct:.1f}%' if pct < 1 else f'{pct:.0f}%'
    eff, mat_s, scratch = P._prepare_prefix(conn, sw['prefix'], 'estimation', n, P._SMALL_SUBSAMPLE)
    def run_job(chunk):
        return P._run_pool_mem(conn, eff, [chunk], sw['sql_params'], total_queries=n, logger=None,
                               kind='sample', scratch=scratch)
    finalize, show, timeout = S._finalize, S._print_results_capped, S._per_query_timeout(n)
    index_chunks, make_chunks = S._index_chunks, _chunker.make_chunks
    def cleanup():
        st1 = os.stat(cfg['sample'])
        assert (st0.st_size, st0.st_mtime) == (st1.st_size, st1.st_mtime), 'sample cache changed!'
else:
    from pgloop import _conn as C, _passes as PP, _pool, _rank, _ui, _scratch, _chunker
    small_db = C.tiers()['small'][0]
    conn = C.connect_agent(small_db, cfg.get('pg_options'))
    m, t = C.session_budget(conn)
    pct = C.sample_pct(small_db)
    conn.execute('SELECT setseed(0.42)')
    eff, mat_s, schema = PP._prepare_prefix(conn, small_db, sw['prefix'], 'estimation', n, C.subsample_sizes()[0])
    meta.update(small_db=small_db, work_mem_bytes=m, processes=t, pg_options=cfg.get('pg_options'))
    def run_job(chunk):
        return _pool.run_pool(small_db, eff, [chunk], sw['sql_params'], total_queries=n, mem_bytes=m,
                              threads=t, logger=None, kind='sample', schema=schema)
    finalize, show, timeout = _rank._finalize, _ui._print_results_capped, _ui._per_query_timeout(n)
    index_chunks, make_chunks = _rank._index_chunks, _chunker.make_chunks
    def cleanup():
        if schema: _scratch.drop(conn, schema)

open(f'{wdir}/sample_pct.txt', 'w').write(str(pct))
order_cols = None
if sw['order_by']:
    norm = (S._normalize_order_by if eng == 'duckdb' else _ui._normalize_order_by)
    order_cols = norm(sw['order_by'])
indexed = index_chunks(make_chunks(parts))
frames = []
try:
    with open(f'{wdir}/jobs.jsonl', 'a') as out:
        for j in range(min(J, len(indexed))):
            with contextlib.redirect_stdout(io.StringIO()):
                t0 = time.perf_counter()
                df, ran, el, per_q, disc = run_job(indexed[j])
                d = time.perf_counter() - t0
            if df is not None: frames.append(df)
            tb = io.StringIO()
            if frames:
                import pandas as pd
                with contextlib.redirect_stdout(tb):
                    show('TITLE', finalize(pd.concat(frames, ignore_index=True), order_cols, keys, combos))
            open(f'{wdir}/tables/k{8 * (j + 1)}.txt', 'w').write(tb.getvalue())
            qidx = [i for i, _ in indexed[j]]
            out.write(json.dumps({
                'wid': sw['wid'], 'job': j + 1, 'query_indices': qidx, 'd_s': d,
                'per_query_s': {str(k): v for k, v in per_q.items()}, 'killed': sorted(disc),
                'per_query_timeout_s': timeout, 'pool_wall_s': el,
                'results': (df.to_dict(orient='records') if df is not None else None),
                'meta': {**meta, 'prefix_materialize_s': mat_s if j == 0 else None, 'cold_cache': j == 0,
                         'run_ts': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}}, default=str) + '\n')
            out.flush()
            print(f"{sw['wid']} job {j + 1}: d={d:.4f}s killed={len(disc)}", flush=True)
finally:
    cleanup()
