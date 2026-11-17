"""Task -> worker + variant + cache config for the snippet microbenchmark.

Resolved from test_cte_sampling/worker_task_map.txt (the authoritative task->
worker cache groups) PLUS a live pertable-availability survey of all 6 workers
(2026-09-27).

Cache groups (full DB + ratio-based small/large samples, replicated x3):
    Group A {worker-1,2,3}: fd_hard, habitual_returner_discovery, trend_diagnosis
    Group B {worker-4,5,6}: correlated_pairs, gender_spending_pattern, gender_spending_pattern_3

Pertable samples (db.sample.pertable100k.rep0..4 / pertable1m[.rep1..4]) were
built for correlated_pairs (w4), gender_spending_pattern (w5),
gender_spending_pattern_3 (w6), trend_diagnosis (w1-3), view_reverse_engineering
(w4-6). They were NOT built for fd_hard or habitual_returner_discovery.

Variant per task (per the user):
  * correlated_pairs / gender_spending_pattern / gender_spending_pattern_hard:
    wrap_pool_pertable, backed by the cached PERTABLE samples.
  * fd_hard / habitual_returner_discovery: wrap_pool, backed by the ORIGINAL
    ratio-based samples (pertable is unsound for their deep FK joins).

GCP: project ruiyingm-260511, zone us-central1-a.
"""

PROJECT = "ruiyingm-260511"
ZONE = "us-central1-a"

# instance names carry a stale task suffix; index by number only.
WORKER = {
    1: "parallel-worker-1-correlated-pairs",
    2: "parallel-worker-2-fd-hard",
    3: "parallel-worker-3-gender-spending-pattern-3",
    4: "parallel-worker-4-habitual-returner-discovery",
    5: "parallel-worker-5-trend-diagnosis",
    6: "parallel-worker-6-view-reverse-engineering",
}

# task -> {worker number, duckloop variant, db_cache task folder}
TASKS = {
    "correlated_pairs":             {"worker": 4, "variant": "wrap_pool_pertable", "cache_task": "correlated_pairs"},
    "gender_spending_pattern":      {"worker": 5, "variant": "wrap_pool_pertable", "cache_task": "gender_spending_pattern"},
    "gender_spending_pattern_hard": {"worker": 6, "variant": "wrap_pool_pertable", "cache_task": "gender_spending_pattern_3"},
    "fd_hard":                      {"worker": 1, "variant": "wrap_pool",          "cache_task": "fd_hard"},
    "habitual_returner_discovery":  {"worker": 1, "variant": "wrap_pool",          "cache_task": "habitual_returner_discovery"},
}

# forced connection settings for every snippet run
MEMORY_LIMIT = "24GB"
THREADS = 4
