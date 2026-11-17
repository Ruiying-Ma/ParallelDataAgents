#!/usr/bin/env python3
"""Per-operator time breakdown of an EXPLAIN (ANALYZE, FORMAT JSON) plan.

  python3 plan_breakdown.py plan.json

Self time = node's total time minus its children's (times are per-loop averages
in EXPLAIN, multiplied by loops; parallel nodes sum their worker processes).
InitPlans / SubPlans (CTEs, scalar subqueries) are listed as their own subtrees.
"""
import json, sys

def walk(node, depth, out):
    loops = node.get("Actual Loops", 1) or 1
    total = node.get("Actual Total Time", 0.0) * loops
    kids = node.get("Plans", [])
    child_total = sum(k.get("Actual Total Time", 0.0) * (k.get("Actual Loops", 1) or 1) for k in kids)
    label = node["Node Type"]
    for key in ("Relation Name", "CTE Name", "Subplan Name", "Strategy", "Join Type", "Parent Relationship"):
        if key in node and key != "Parent Relationship":
            label += f" [{node[key]}]"
    if node.get("Parent Relationship") in ("InitPlan", "SubPlan"):
        label = f"({node['Parent Relationship']}) " + label
    extra = []
    if node.get("Workers Launched") is not None:
        extra.append(f"workers {node['Workers Launched']}/{node.get('Workers Planned')}")
    if "Sort Method" in node:
        extra.append(f"{node['Sort Method']} {node.get('Sort Space Used')}kB {node.get('Sort Space Type')}")
    if "Hash Batches" in node:
        extra.append(f"batches {node['Hash Batches']} mem {node.get('Peak Memory Usage')}kB")
    reads = node.get("Shared Read Blocks", 0); temp = node.get("Temp Written Blocks", 0)
    if reads: extra.append(f"read {reads * 8 // 1024}MB")
    if temp: extra.append(f"temp written {temp * 8 // 1024}MB")
    out.append((depth, label, node.get("Actual Rows", 0) * loops, total, max(total - child_total, 0.0), loops, "; ".join(extra)))
    for k in kids:
        walk(k, depth + 1, out)

plan = json.load(open(sys.argv[1]))[0]
rows = []
walk(plan["Plan"], 0, rows)
print(f"Planning {plan['Planning Time']:.1f} ms | Execution {plan['Execution Time']:.1f} ms")
print(f"{'operator':70s} {'rows':>11s} {'incl ms':>9s} {'self ms':>9s} {'loops':>5s}  notes")
for depth, label, n, tot, self_, loops, extra in rows:
    print(f"{('  ' * depth + label)[:70]:70s} {int(n):11d} {tot:9.1f} {self_:9.1f} {loops:5d}  {extra}")
