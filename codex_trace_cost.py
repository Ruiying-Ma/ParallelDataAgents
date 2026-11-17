#!/usr/bin/env python3
"""Calculate the cost of a codex trace from its raw_trace.jsonl.

Cost is summed PER REQUEST: every `token_count` event carries a
`last_token_usage` delta for that single request. The short/long tier is a
per-request context-window limit, so it is decided from each request's own
`input_tokens` (a single request can never exceed the model's context window,
so in practice everything is short-context).

  Short context (<272K tokens): per 1M tokens (input, cached input, output) = (5, 0.5, 30)
  Long  context (>272K tokens): per 1M tokens (input, cached input, output) = (10, 1,   45)

Cache convention (codex reports `input_tokens` INCLUSIVE of `cached_input_tokens`):
  default (OpenAI-style): non-cached input at input rate, cached at cached rate
      cost = input_cost  * (input_tokens - cached_input_tokens)
           + cached_cost * cached_input_tokens
           + output_cost * (reasoning_output_tokens + output_tokens)
  --literal: charge full input_tokens at input rate AND cached again at cached rate
      cost = input_cost  * input_tokens
           + cached_cost * cached_input_tokens
           + output_cost * (reasoning_output_tokens + output_tokens)
"""
import argparse
import json
import sys

CONTEXT_THRESHOLD = 272_000

# (input, cached_input, output) USD per 1M tokens
PRICING = {
    "short": (5.0, 0.5, 30.0),
    "long": (10.0, 1.0, 45.0),
}


def iter_request_usage(path):
    """Yield each request's `last_token_usage` delta from the trace."""
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                continue
            payload = entry.get("payload", {})
            if payload.get("type") == "token_count":
                usage = (payload.get("info") or {}).get("last_token_usage")
                if usage:
                    yield usage


def request_cost(usage, literal=False):
    input_tokens = usage.get("input_tokens", 0)
    cached_input_tokens = usage.get("cached_input_tokens", 0)
    output_tokens = usage.get("output_tokens", 0)
    reasoning_output_tokens = usage.get("reasoning_output_tokens", 0)

    tier = "long" if input_tokens > CONTEXT_THRESHOLD else "short"
    input_cost, cached_cost, output_cost = PRICING[tier]

    billable_input = input_tokens if literal else (input_tokens - cached_input_tokens)
    cost = (
        input_cost * billable_input
        + cached_cost * cached_input_tokens
        + output_cost * (reasoning_output_tokens + output_tokens)
    ) / 1_000_000
    return tier, cost


def compute_cost(path, literal=False):
    """Return (total_cost, aggregated_usage, n_requests, tiers_seen)."""
    total = 0.0
    n = 0
    tiers = set()
    agg = {"input_tokens": 0, "cached_input_tokens": 0,
           "output_tokens": 0, "reasoning_output_tokens": 0}
    for usage in iter_request_usage(path):
        tier, cost = request_cost(usage, literal=literal)
        total += cost
        n += 1
        tiers.add(tier)
        for k in agg:
            agg[k] += usage.get(k, 0)
    return total, agg, n, tiers


def main():
    parser = argparse.ArgumentParser(description="Compute codex trace cost from raw_trace.jsonl")
    parser.add_argument("trace", help="path to raw_trace.jsonl")
    parser.add_argument("--literal", action="store_true",
                        help="use the double-counting cache formula (full input at input rate + cached at cached rate)")
    args = parser.parse_args()

    total, agg, n, tiers = compute_cost(args.trace, literal=args.literal)
    if n == 0:
        print(f"No token_count entry found in {args.trace}", file=sys.stderr)
        sys.exit(1)

    print(f"trace:      {args.trace}")
    print(f"requests:   {n}  (tiers: {', '.join(sorted(tiers))})")
    print(f"input:      {agg['input_tokens']:>12,}")
    print(f"  cached:   {agg['cached_input_tokens']:>12,}")
    print(f"output:     {agg['output_tokens']:>12,}")
    print(f"reasoning:  {agg['reasoning_output_tokens']:>12,}")
    print(f"cache mode: {'literal (double-count)' if args.literal else 'OpenAI-style (non-cached input only)'}")
    print(f"cost:       ${total:.6f}")


if __name__ == "__main__":
    main()
