# Render a workload's queries in their fixed order with the trial's OWN _render_parts (pure Python,
# no DB). Source = the sweep script recovered by extract_source.py (saved as sweep_source.py).
# Writes data/<wid>/{sweep_source.py, queries.jsonl (query_index, sql), sweep.json}.
# usage: python render_queries.py <wid>
import json, sys, os, ast, importlib.util, shutil, tempfile
from pathlib import Path
from extract_source import recorded_sources

def loop_calls(src):
    return sorted([n for n in ast.walk(ast.parse(src)) if isinstance(n, ast.Call)
                   and isinstance(n.func, ast.Attribute) and n.func.attr == 'loop'],
                  key=lambda c: (c.lineno, c.col_offset))

def locate(w):
    """(source, ordinal of the target con.loop inside it) from the process's recorded sources."""
    left = w['loop_ordinal']
    for s in recorded_sources(w):
        if not s['src'] or '.loop(' not in s['src']: continue
        try: n = len(loop_calls(s['src']))
        except SyntaxError: continue
        if left < n: return s['src'], left
        left -= n
    raise RuntimeError('target con.loop not found in the recorded sources')

def is_connect(st):
    v = getattr(st, 'value', None)
    return isinstance(v, ast.Call) and 'connect' in ast.unparse(v.func)

if __name__ == '__main__':
    wid = sys.argv[1]
    w = next(x for x in json.load(open('workloads_66.json')) if x['wid'] == wid)
    d = Path(f'data/{wid}'); d.mkdir(parents=True, exist_ok=True)
    src, ordn = locate(w)
    (d / 'sweep_source.py').write_text(src)
    pkg = 'duckloop' if w['db'] == 'duckdb' else 'pgloop'
    spec = importlib.util.spec_from_file_location('_r', f"{w['trial_dir']}/{pkg}/_render.py")
    R = importlib.util.module_from_spec(spec); spec.loader.exec_module(R)
    tree = ast.parse(src); call = loop_calls(src)[ordn]
    top = next(st for st in tree.body if st.lineno <= call.lineno <= st.end_lineno)
    pre = [st for st in tree.body if st.lineno < top.lineno and not is_connect(st)]
    sb = tempfile.mkdtemp(prefix='bw_exec_'); cwd = os.getcwd()
    tw = Path(w['trial_dir']) / 'work'
    if tw.is_dir():
        for f in tw.iterdir():
            if f.is_file(): shutil.copy2(f, sb)
    os.chdir(sb)
    try:
        ns = {'__name__': 'sweep'}; exec(compile(ast.Module(pre, []), 'sweep', 'exec'), ns)
        args = [eval(compile(ast.Expression(a), 'a', 'eval'), ns) for a in call.args]
        kw = {k.arg: eval(compile(ast.Expression(k.value), 'k', 'eval'), ns) for k in call.keywords}
    finally:
        os.chdir(cwd); shutil.rmtree(sb, ignore_errors=True)
    knobs = {k: kw.pop(k) for k in ('prefix', 'top_k', 'top_p', 'order_by') if k in kw}
    parts, sql_params, keys, combos = R._render_parts(args[0], **kw)
    assert len(parts) == w['n_queries'], f"rendered {len(parts)} != trace {w['n_queries']}"
    with open(d / 'queries.jsonl', 'w') as f:
        for i, p in enumerate(parts): f.write(json.dumps({'query_index': i, 'sql': p}) + '\n')
    json.dump({'wid': wid, 'loop_ordinal_in_source': ordn, 'template': args[0], 'prefix': knobs.get('prefix', ''),
               'order_by': knobs.get('order_by'), 'sql_params': sql_params, 'param_keys': keys,
               'param_combos': combos, 'n_queries': len(parts)}, open(d / 'sweep.json', 'w'), default=str)
    print(wid, len(parts), 'queries; first:', parts[0][:80].replace('\n', ' '))
