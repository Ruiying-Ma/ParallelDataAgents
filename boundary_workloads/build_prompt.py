# Build the e-elicitation prompt for workload <wid> at boundary k (k = 8*j queries done).
# usage: python build_prompt.py <wid> <k> <results_table_file>
# Parts: vanilla task prompt (task + time budget, boilerplate dropped) + the files task.md
# references + the agent's own code that enumerates the queries + results of queries 1..k
# (no timing) + the remaining-time question. PROMPT_VERSION goes into every e.jsonl row.
import json, re, sys, os, glob, textwrap
PROMPT_VERSION = 'v3'
import ast
R = os.path.expanduser('~/ParallelAgents/parallel_results/sheet_by_prompt/R_prompt')
sys.path.insert(0, os.path.expanduser('~/ParallelAgents')); import trace_simulator as ts

def vanilla_task(cell, db):
    for f in sorted(glob.glob(f'{R}/{cell}/{db}/vanilla/*/*_run*.jsonl')):
        p = json.loads(open(f).readline()).get('prompt')
        if p: break
    return p[p.index('# Task:'):].strip(), os.path.dirname(f)

def referenced_files(task_text, vdir, task):
    """Files task.md names in backticks that the agent was given: the repo's task folder
    (canonical), else the vanilla trial folder. Deliverables (not given) are skipped."""
    out = []
    for name in dict.fromkeys(re.findall(r'`([\w./-]+\.(?:sql|py|csv|json|md))`', task_text)):
        for f in (os.path.expanduser(f'~/ParallelAgents/tasks/{task}/{name}'), f'{vdir}/{name}'):
            if os.path.isfile(f) and name != DELIVERABLE.get(task):
                out.append((name, open(f).read().strip())); break
    return out

def sweep_code(w):
    f = f"{os.path.dirname(os.path.abspath(__file__))}/data/{w['wid']}/sweep_source.py"
    if os.path.exists(f): return open(f).read().strip()
    p = ts.segment(ts.load_records(f"{w['trial_dir']}/raw_trace.jsonl"))[w['proc']]
    m = re.search(r"cat > \S+ <<'(\w+)'\n(.*?)\n\1\n", p.cmd, re.S)
    return (m.group(2) if m else p.cmd).strip()

LABEL = {'metric.sql': 'scoring query', 'metrics_template.sql': 'scoring query', 'trend.sql': 'trend query',
         'fd_determinant_template.sql': 'template query', 'pattern_template.sql': 'template query'}
DELIVERABLE = {}   # filled from the Deliverables section at build time
SWEEP_ONLY = {'top_k', 'top_p', 'order_by'}      # duckloop trimming knobs: not part of the queries

def describe_queries(src, ordinal, sw):
    """The agent's script rewritten without duckloop: the code that builds the loop values
    (imports / duckdb.connect dropped), then the query template and how it is filled."""
    tree = ast.parse(src)
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
             and n.func.attr == 'loop']
    call = sorted(calls, key=lambda c: (c.lineno, c.col_offset))[ordinal]
    seg = lambda n: ast.get_source_segment(src, n)
    def is_setup(st):
        if isinstance(st, (ast.Import, ast.ImportFrom)):
            return any(a.name.split('.')[0] in ('duckdb', 'psycopg', 'psycopg2', 'duckloop', 'pgloop') for a in st.names) \
                or getattr(st, 'module', '') in ('duckdb', 'psycopg', 'duckloop', 'pgloop')
        v = getattr(st, 'value', None)
        return isinstance(v, ast.Call) and 'connect' in (seg(v.func) or '')
    top = next(st for st in tree.body if st.lineno <= call.lineno <= st.end_lineno)
    code = '\n'.join(seg(st) for st in tree.body if st.lineno < top.lineno and not is_setup(st))
    tmpl = sw['template']
    kw = {k.arg: k.value for k in call.keywords}
    prefix = sw['prefix'] or ''
    loopvars = [(k, seg(v)) for k, v in kw.items() if k not in SWEEP_ONLY | {'prefix', 'where', 'distinct'}]
    out = []
    if code: out.append('The values below are built by this code:\n\n```python\n' + code + '\n```')
    targ = call.args[0] if call.args else kw.get('template')
    pnode = kw.get('prefix')
    named = lambda n: isinstance(n, ast.Name) and code and re.search(rf'^{n.id}\s*=', code, re.M)
    if prefix.strip():
        if named(pnode): out.append(f'Every query starts with `{pnode.id}` (defined above).')
        else: out.append('Every query starts with this shared part:\n\n```sql\n' + textwrap.dedent(prefix).strip() + '\n```')
    if named(targ): out.append(f'Each query is the template `{targ.id}` (defined above),')
    else: out.append('Each query is this template:\n\n```sql\n' + textwrap.dedent(tmpl).strip() + '\n```')
    fill = ', '.join(f'`{{{k}}}` replaced by one value of `{v}`' for k, v in loopvars)
    tail = f'with {fill}' + (' (one query per combination)' if len(loopvars) > 1 else '') + '.'
    if named(targ): out[-1] = out[-1] + ' ' + tail
    else: out.append(tail)
    if 'where' in kw: out.append(f'Only combinations that satisfy `{seg(kw["where"])}` are run.')
    if 'distinct' in kw and seg(kw['distinct']) == 'True': out.append('Combinations that give the same query are run only once.')
    return '\n\n'.join(out)

def _sw(w):
    return json.load(open(f"{os.path.dirname(os.path.abspath(__file__))}/data/{w['wid']}/sweep.json"))

def build(w, k, table, sample_pct):
    task, vdir = vanilla_task(w['cell'], w['db'])
    m = re.search(r'## Deliverables(.*?)(?:\n---|\Z)', task, re.S)
    DELIVERABLE[w['task']] = (re.findall(r'`([\w./-]+)`', m.group(1)) or [None])[0] if m else None
    refs = referenced_files(task, vdir, w['task'])
    lab = {nm: LABEL.get(nm, nm.rsplit('.', 1)[0].replace('_', ' ') + ' query') for nm, _ in refs}
    def unname(x):
        for nm, l in lab.items():
            x = x.replace(f"`{nm}`'s", f"the {l}'s").replace(f'`{nm}`', f'the {l} below').replace(f"{nm}'s", f"the {l}'s").replace(nm, f'the {l}')
        return x
    task = re.sub(r'(^|\n|[.!?] )the (\w+ query)', lambda m: m.group(1) + 'The ' + m.group(2), unname(task))
    files = ''.join(f'\n\nThe {lab[nm]}:\n```sql\n{unname(t)}\n```' for nm, t in refs)
    task = re.sub(r' ?\(?in this directory\)?', '', task).replace('the `db.duckdb` database', 'the database').replace('the PostgreSQL database `warehouse`', 'the database')
    n = w['n_queries']
    return f"""You are working on the task below.

{task}{files}

---

To search for the answer, you started a sweep of {n} queries.

{describe_queries(sweep_code(w), _sw(w).get('loop_ordinal_in_source', w['loop_ordinal']), _sw(w))}

Estimated results on a small sample ({sample_pct} of the full data) for the first {k} queries ({k} of {n} queries):
{table}

{n - k} queries have not run yet.

Question: from now on, what is the longest time you would wait for the remaining {n - k} queries to finish? If they would take longer than that, you would stop the sweep now and continue the task with only the results above.

Answer with one line and nothing else:
E=<seconds>
"""

if __name__ == '__main__':
    wid, k, tf = sys.argv[1], int(sys.argv[2]), sys.argv[3]
    w = next(x for x in json.load(open('workloads_66.json')) if x['wid'].startswith(wid))
    tb = re.sub(r'^TITLE:\n', '', open(tf).read()).rstrip('\n'); print(build(w, k, tb, sys.argv[4] if len(sys.argv) > 4 else 'xx%'))
