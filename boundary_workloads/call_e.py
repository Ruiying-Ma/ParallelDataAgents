# Ask gpt-5.6-sol for e at each boundary of one workload and append to data/<wid>/e.jsonl.
# Same gateway/model/effort as the R-prompt trials (trial metadata: provider arena-custom,
# api_base https://api.preview.arena.ai/v1, wire_api responses, gpt-5.6-sol, effort high).
# The key is read from the repo .env (ARENA_API_KEY) and never printed.
# usage: python call_e.py <wid> [k ...] [--rep N]   (default k = 8 16 24 32 40, rep 1)
import json, os, re, sys, time
from pathlib import Path
from openai import OpenAI

ROOT = Path(__file__).resolve().parent
from build_prompt import PROMPT_VERSION
MODEL, EFFORT, BASE = 'gpt-5.6-sol', 'high', 'https://api.preview.arena.ai/v1'
PRICE = {'input': 4.00, 'cached': 0.40, 'output': 20.00}   # $ per 1M tokens (compute_metrics.py)

def env_key():
    for line in (ROOT.parent / '.env').read_text().splitlines():
        m = re.match(r'\s*(?:export\s+)?ARENA_API_KEY\s*=\s*["\']?([^"\'\s]+)', line)
        if m: return m.group(1)
    sys.exit('ARENA_API_KEY not found in .env')

wid = sys.argv[1]
args = sys.argv[2:]
rep = int(args.pop(args.index('--rep') + 1)) if '--rep' in args else 1
if '--rep' in args: args.remove('--rep')
ks = [int(k) for k in args] or [8, 16, 24, 32, 40]
d = ROOT / 'data' / wid
client = OpenAI(api_key=env_key(), base_url=BASE)
with open(d / 'e.jsonl', 'a') as out:
    for k in ks:
        prompt = (d / 'prompts' / f'k{k}.txt').read_text()
        t0 = time.time()
        r = client.responses.create(model=MODEL, input=prompt, reasoning={'effort': EFFORT})
        text = r.output_text.strip()
        m = re.search(r'E\s*=\s*([0-9]+(?:\.[0-9]+)?)', text)
        u = r.usage
        cached = getattr(getattr(u, 'input_tokens_details', None), 'cached_tokens', 0) or 0
        cost = ((u.input_tokens - cached) * PRICE['input'] + cached * PRICE['cached']
                + u.output_tokens * PRICE['output']) / 1e6
        row = {'wid': wid, 'k': k, 'rep': rep, 'prompt_version': PROMPT_VERSION, 'model': MODEL,
               'effort': EFFORT, 'answer_raw': text, 'E_remaining_s': float(m.group(1)) if m else None,
               'parse_ok': bool(m), 'input_tokens': u.input_tokens, 'cached_tokens': cached,
               'output_tokens': u.output_tokens, 'cost_usd': round(cost, 5), 'latency_s': round(time.time() - t0, 1),
               'response_id': r.id, 'ts': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}
        out.write(json.dumps(row) + '\n'); out.flush()
        print(f"k={k:3d}  E={row['E_remaining_s']}  raw={text[:60]!r}  tokens in/out={u.input_tokens}/{u.output_tokens}  ${row['cost_usd']}")
