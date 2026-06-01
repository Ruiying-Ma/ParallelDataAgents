#!/usr/bin/env python3
"""
Compute the LLM API dollar cost of a Claude Code trace from raw_trace.jsonl.

Usage:
    python trace_cost.py <raw_trace.jsonl> [<raw_trace.jsonl> ...]

Cost = sum over every unique assistant message of its token usage priced at the
Claude Opus 4.7 rate card (USD per million tokens):

    input (uncached)        $ 5.00
    output                  $25.00
    cache read (hit/refresh) $0.50
    cache write, 5m TTL     $ 6.25
    cache write, 1h TTL     $10.00

Each assistant message carries a ``usage`` block. A single logical message can be
split across several streamed records that share the same ``message.id`` and
repeat the SAME usage; we therefore count usage once per unique message id.

The 5m/1h split of cache-creation tokens is read from
``usage.cache_creation.{ephemeral_5m,ephemeral_1h}_input_tokens`` when present;
otherwise the whole ``cache_creation_input_tokens`` is priced at the 5m rate.
"""
import json
import sys

# Claude Opus 4.7 rate card, USD per token.
PRICE = {
    'input':       5.00 / 1e6,
    'output':     25.00 / 1e6,
    'cache_read':  0.50 / 1e6,
    'cache_5m':    6.25 / 1e6,
    'cache_1h':   10.00 / 1e6,
}


def trace_cost(path: str) -> dict:
    seen = {}  # message.id -> usage (dedup repeated streamed records)
    for line in open(path):
        line = line.strip()
        if not line:
            continue
        r = json.loads(line)
        if r.get('type') != 'assistant':
            continue
        msg = r.get('message', {})
        u = msg.get('usage')
        if not u:
            continue
        seen[msg.get('id', '')] = u

    tot = {'input': 0, 'output': 0, 'cache_read': 0, 'cache_5m': 0, 'cache_1h': 0}
    for u in seen.values():
        tot['input']      += u.get('input_tokens', 0)
        tot['output']     += u.get('output_tokens', 0)
        tot['cache_read'] += u.get('cache_read_input_tokens', 0)
        cc = u.get('cache_creation') or {}
        m5 = cc.get('ephemeral_5m_input_tokens')
        h1 = cc.get('ephemeral_1h_input_tokens')
        if m5 is None and h1 is None:
            # No split available: price all cache-creation at the 5m rate.
            tot['cache_5m'] += u.get('cache_creation_input_tokens', 0)
        else:
            tot['cache_5m'] += m5 or 0
            tot['cache_1h'] += h1 or 0

    cost = sum(tot[k] * PRICE[k] for k in tot)
    return {'tokens': tot, 'cost': cost, 'messages': len(seen)}


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(1)
    for path in sys.argv[1:]:
        r = trace_cost(path)
        t = r['tokens']
        print(f"{path}")
        print(f"  messages={r['messages']}  "
              f"in={t['input']}  out={t['output']}  "
              f"cache_read={t['cache_read']}  cache_5m={t['cache_5m']}  cache_1h={t['cache_1h']}")
        print(f"  cost = ${r['cost']:.2f}")


if __name__ == '__main__':
    main()
