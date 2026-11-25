#!/usr/bin/env python3
"""
Shared runner infrastructure for ParallelAgents tasks.

Task-specific run.py scripts call run_task() from this module.
They are responsible only for populating the project directory
(copying files, injecting synthetic data, etc.).

Public API
----------
    REPO_ROOT     : Path  — repository root (tasks/../)
    PROJECTS_DIR  : Path  — ~/paragent_projects/

    run_task(
        task_name    : str,
        setup_fn     : Callable[[Path, str, str], None],
        valid_modes  : list[str],
        result_files : list[str],
        prompt       : str = "Complete the task described in task.md.",
        description  : str = "",
    )

setup_fn signature
------------------
    setup_fn(project_dir: Path, mode: str, sf: str, vanilla_prompt: str,
             time_limit: str | None = None) -> None

    Called after the project directory is created.  The function must
    populate project_dir with whatever the task needs (db, task.md, …).
    ``vanilla_prompt`` selects which task_vanilla_<type>.md variant to ship
    as task.md when ``mode == "vanilla"`` (ignored for other modes).
    ``time_limit`` is the cmpr_budg budget string (e.g. "1 hour") to fill into
    the {{time_limit}} placeholder; None for every other variant. The 5th
    parameter is optional — runner only passes it to setups that declare it.
"""
import argparse
import inspect
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Callable

REPO_ROOT       = Path(__file__).parent.parent   # tasks/../  →  ParallelAgents/
PROJECTS_DIR    = Path.home() / "paragent_projects"
FLUSH_WAIT_SECS = 7

# ── duckloop assembly registry ─────────────────────────────────────────────────
# Each component (axis) ships one or more files. ``default`` and each
# entry under ``variances`` is a {filename → source path} map; assembly
# copies every (filename, source) pair under the selected entry into
# the agent's ``duckloop/`` directory. Most axes only swap one file,
# but some swap several: the parallel axis ships BOTH ``_chunker.py``
# and ``_loop.py``, and the sample ``tunable_ratio`` / ``direct_ratio``
# variants ship both ``_sample.py`` and ``_loop.py`` — they change
# ``loop()``'s signature to expose ``sample_ratio``, which the other
# sample variants do not. Every sample variant additionally ships
# ``_progress.py`` (each ``_sample.py`` imports it via ``from . import
# _progress`` for the live progress reporting), so that module must land
# in the agent's ``duckloop/`` alongside it.
#
# Axes that share a filename (here, ``_loop.py`` is shipped by both the
# parallel and sample axes) are resolved by ``build_duckloop_package``'s
# fixed apply order — see ``_DUCKLOOP_AXIS_ORDER`` there.
#
# To add a new variance: add an entry under ``variances`` and extend
# the matching argparse choices below.
_DUCKLOOP_AXES = {
    "materialize": {
        "default": {
            "_materialize.py": REPO_ROOT / "duckloop" / "_materialize.py",
        },
        "variances": {
            "temp_table": {
                "_materialize.py": REPO_ROOT / "duckloop_variants" / "loop_materialize" / "temp_table" / "_materialize.py",
            },
            "perm_table": {
                "_materialize.py": REPO_ROOT / "duckloop_variants" / "loop_materialize" / "perm_table" / "_materialize.py",
            },
        },
    },
    "parallel": {
        "default": {
            "_chunker.py": REPO_ROOT / "duckloop" / "_chunker.py",
            "_loop.py":    REPO_ROOT / "duckloop" / "_loop.py",
        },
        "variances": {
            "batched": {
                "_chunker.py": REPO_ROOT / "duckloop_variants" / "loop_parallel" / "batched" / "_chunker.py",
                "_loop.py":    REPO_ROOT / "duckloop_variants" / "loop_parallel" / "batched" / "_loop.py",
            },
        },
    },
    "sample": {
        "default": {
            "_sample.py": REPO_ROOT / "duckloop" / "_sample.py",
        },
        "variances": {
            "multi_ratio": {
                "_sample.py":   REPO_ROOT / "duckloop_variants" / "loop_sampled" / "multi_ratio" / "_sample.py",
                "_progress.py": REPO_ROOT / "duckloop_variants" / "loop_sampled" / "_progress.py",
            },
            "tunable_ratio": {
                "_sample.py":   REPO_ROOT / "duckloop_variants" / "loop_sampled" / "tunable_ratio" / "_sample.py",
                "_loop.py":     REPO_ROOT / "duckloop_variants" / "loop_sampled" / "tunable_ratio" / "_loop.py",
                "_progress.py": REPO_ROOT / "duckloop_variants" / "loop_sampled" / "_progress.py",
            },
            "direct_ratio": {
                "_sample.py":   REPO_ROOT / "duckloop_variants" / "loop_sampled" / "direct_ratio" / "_sample.py",
                "_loop.py":     REPO_ROOT / "duckloop_variants" / "loop_sampled" / "direct_ratio" / "_loop.py",
                "_progress.py": REPO_ROOT / "duckloop_variants" / "loop_sampled" / "_progress.py",
            },
        },
    },
    # The ``trim`` axis ships NO default files: the dumb ``_sample.py`` /
    # ``_loop.py`` already arrive from the ``sample`` / ``parallel`` axis
    # defaults, so an unselected trim axis must leave them untouched. When
    # ``topk`` is selected it ships its own ``_sample.py`` (a top-k trimming
    # ``run_passes``) and ``_loop.py`` (exposes ``top_k`` / ``order_by``),
    # which — because ``trim`` is applied last (see ``_DUCKLOOP_AXIS_ORDER``)
    # — override whatever the earlier axes wrote. ``trim`` and ``sample`` are
    # alternative ``run_passes`` mechanisms; selecting both lets ``trim`` win.
    "trim": {
        "default": {},
        "variances": {
            "topk": {
                "_sample.py": REPO_ROOT / "duckloop_variants" / "loop_trim" / "topk" / "_sample.py",
                "_loop.py":   REPO_ROOT / "duckloop_variants" / "loop_trim" / "topk" / "_loop.py",
            },
        },
    },
}

# Order in which axes are applied during assembly. When two axes ship a
# file of the same name, the LATER axis wins. ``sample`` is applied after
# ``parallel`` so that the ``tunable_ratio`` ``_loop.py`` (which exposes
# ``sample_ratio``) overrides the parallel axis's ``_loop.py``. This is
# safe because ``tunable_ratio``'s ``_loop.py`` is chunker-agnostic — it
# calls ``_chunker.make_chunks`` generically — so it composes with the
# ``batched`` parallel variant's ``_chunker.py`` (batched chunks +
# tunable sampling + streaming all work together).
_DUCKLOOP_AXIS_ORDER = ("materialize", "parallel", "sample", "trim")

# Files always copied verbatim from duckloop/ regardless of variant choice.
# ``_log.py`` ships always: timing logging is always-on and writes to the
# agent's project folder (it is not exposed in the loop() API).
_DUCKLOOP_ALWAYS_FILES = ("__init__.py", "_render.py", "_util.py", "_log.py")

# High-level primitives: name → subpackage directory inside ``duckloop/``.
# Currently none. The functional-dependency ``search_attributes`` primitive
# was retired (``duckloop/__init__.py`` no longer wires it onto the
# connection), so there is nothing to ship here. The ``functional_dependency``
# subpackage still lives under ``duckloop/`` for its low-level
# ``_build_fd_fragment`` helper, but it is no longer copied in as a wired
# primitive.
_DUCKLOOP_PRIMITIVES: dict[str, Path] = {}

# ── standalone duckloop variant wiring (opt-in, --duckloop) ─────────────────────
# Separate from the axis-based ``build_duckloop_package`` above: a self-contained
# variant is assembled into the project dir BEFORE the agent runs (so it can
# ``import duckloop``), its up-front sample database is built from db.duckdb, and
# its README is appended to task.md. Shared by run_claude.py / run_codex.py so
# all three entry points prepare the folder identically.
#
#   * ``mat_para_sample_trim`` — the caller opens the FULL database; only
#     ``con.loop`` reaches the sample internally.
#   * ``wrap``                 — a fully transparent duckdb replacement: the
#     caller's connection is silently backed by the sample, so EVERY query runs
#     on the sample; only ``con.loop``'s trimmed pass touches the full data. It
#     ships its own ``__init__.py`` (overriding the base one) plus a
#     ``sitecustomize.py`` dropped in the project root, so that even a bare
#     ``import duckdb`` resolves to the wrapper (see ``duckloop_agent_env``).
DUCKLOOP_VARIANTS = ("mat_para_sample_trim", "wrap", "wrap_pool", "wrap_pool_pertable",
                     "wrap_pool_noprefix", "wrap_pool_pertable_noprefix",
                     "wrap_pool_pertable_noloop", "wrap_pool_pertable_noloop_newprompt",
                     "wrap_pool_pertable_pg",
                     "wrap_pool_pertable_v1", "wrap_pool_pertable_v2", "wrap_pool_pertable_v3")

# The variant-specific files that override / extend the base ``duckloop/``
# skeleton (``_DUCKLOOP_ALWAYS_FILES`` above), plus its README. NOTE: the sample
# database BUILDER is NOT bundled here — it is a harness-only, per-task module
# (``tasks/<task>/_sample_db.py`` + the shared ``tasks/_sample_db_common.py``)
# dispatched by ``setup_duckloop_variant``. Only ``sample_db_path`` (deriving the
# sibling ``.sample`` filename) is needed inside the agent-readable package, and
# it is inlined into the shipped ``_sample.py``.
_MAT_PARA_SAMPLE_TRIM_DIR = (
    REPO_ROOT / "duckloop_variants" / "loop_sample_db" / "mat_para_sample_trim"
)
_MAT_PARA_SAMPLE_TRIM_FILES = (
    "_chunker.py", "_loop.py", "_materialize.py", "_sample.py",
)
_MAT_PARA_SAMPLE_TRIM_README = REPO_ROOT / "duckloop_readmes" / "mat_para_sample_trim.md"

# The transparent-wrapper variant (``wrap``). Unlike the non-wrap variant it
# ALSO ships its own ``__init__.py`` (a sample-backed drop-in duckdb
# replacement), so the base ``__init__.py`` is NOT copied for it. It also ships
# its own ``_render.py`` (the 4-tuple returning loop keys/combos so the loop can
# prepend candidate-tracker columns); the remaining base always-files (``_util``
# / ``_log``) are still copied from ``duckloop/``.
_WRAP_DIR = (
    REPO_ROOT / "duckloop_variants" / "loop_sample_db" / "wrap"
)
_WRAP_FILES = (
    "__init__.py", "_chunker.py", "_loop.py", "_materialize.py", "_plan_cost.py",
    "_render.py", "_sample.py",
)
# ``wrap_pool`` is identical to ``wrap`` except it overlays its own ``_sample.py``
# (regular in-memory prefix table + worker pool for the sample passes). Only that
# one file differs, so it is applied on top of the assembled wrap package.
_WRAP_POOL_DIR = (
    REPO_ROOT / "duckloop_variants" / "loop_sample_db" / "wrap_pool"
)
# wrap_pool overrides these wrap/base files: _sample.py (regular-table + pooled
# loop + per-query timeout), _loop.py (thread param combos), _render.py (return
# combos/schema for the discard sentinel), __init__.py (open the sample rw). It
# also ships one NEW file: _stddev.py (cross-sample stddev of the result shown
# before the small-sample-pass proceed prompt), imported by wrap_pool/_sample.py.
_WRAP_POOL_OVERLAY = ("_sample.py", "_loop.py", "_render.py", "__init__.py", "_stddev.py")
_WRAP_SITECUSTOMIZE = _WRAP_DIR / "sitecustomize.py"
# The wrap variant's README, routed by scale factor: sf>=100 builds a second
# (larger) sample and runs the three-tier flow (wrap_large.md); sf1/sf10 use the
# single-sample two-tier flow (wrap_small.md).
_WRAP_README_SMALL = REPO_ROOT / "duckloop_readmes" / "wrap_small.md"
_WRAP_README_LARGE = REPO_ROOT / "duckloop_readmes" / "wrap_large.md"
# wrap_pool ships its own READMEs (they document the per-query kill on the small
# pass); fall back to the wrap READMEs if a wrap_pool one is missing.
_WRAP_POOL_README_SMALL = REPO_ROOT / "duckloop_readmes" / "wrap_pool_small.md"
_WRAP_POOL_README_LARGE = REPO_ROOT / "duckloop_readmes" / "wrap_pool_large.md"
# ``*_noprefix`` variants (wrap_pool_noprefix / wrap_pool_pertable_noprefix) behave
# EXACTLY like their base but ship a README that never mentions the ``prefix``
# parameter — so the agent never learns it exists and every con.loop runs with the
# default empty prefix. sf100-only (only the large no-prefix manual exists).
_WRAP_POOL_LARGE_NOPREFIX = REPO_ROOT / "duckloop_readmes" / "wrap_pool_large_noprefix.md"
_NOPREFIX_SUFFIX = "_noprefix"
# ``wrap_pool_pertable_noloop`` (ablation) is wrap_pool_pertable without
# ``con.loop``: the same samples and the same ``con.execute``, but a README that
# never mentions ``con.loop``, and setup drops ``_NOLOOP_MARKER`` next to the
# package so the connection has no ``loop`` method (see its ``__init__.py``).
_WRAP_POOL_LARGE_NOLOOP = REPO_ROOT / "duckloop_readmes" / "wrap_pool_large_noloop.md"
_NOLOOP_SUFFIX = "_noloop"
_NOLOOP_MARKER = ".duckloop_noloop"
# ``wrap_pool_pertable_noloop_newprompt``: the same ablation with a README based
# on the new (explore-first) prompt instead of the old one.
_WRAP_POOL_LARGE_NEWPROMPT_NOLOOP = REPO_ROOT / "duckloop_readmes" / "wrap_pool_large_newprompt_noloop.md"
_NOLOOP_NEWPROMPT_SUFFIX = "_noloop_newprompt"
# Loop-mode ablations of the R-prompt loop (wrap_pool_pertable_v1/_v2/_v3, DuckDB
# only). Same assembly as wrap_pool_pertable; setup drops ``_LOOP_MODE_MARKER``
# (holding v1/v2/v3) next to the package, which switches con.loop / con.execute
# (``_pertable._MODE``), and ships the mode's README. None runs a per-query kill.
#   v1: ONE sample (the larger tier, staged as the only sample); con.loop runs
#       every query on it, no prompt; con.execute runs on the full data directly.
#   v2: con.loop runs the whole small pass, no first-batch stop.
#   v3: con.loop stops after the first batch, then runs ALL queries on the
#       larger sample.
_LOOP_MODES = ("v1", "v2", "v3")
_LOOP_MODE_MARKER = ".duckloop_mode"
_LOOP_MODE_README = {m: REPO_ROOT / "duckloop_readmes" / f"wrap_pool_large_newprompt_{m}.md"
                     for m in _LOOP_MODES}


def _loop_mode(v):
    """``"v1"`` / ``"v2"`` / ``"v3"`` for a loop-mode variant name, else ``None``."""
    for m in _LOOP_MODES:
        if v and v.endswith(f"_{m}"):
            return m
    return None


def _base_variant(v):
    """Strip the ``_noprefix`` / ``_noloop`` / ``_noloop_newprompt`` suffix (and a
    loop-mode ``_v1``/``_v2``/``_v3``) so such a variant drives the same behavior
    (assembly / samples / layout) as its base; the full name is kept only for the
    README choice, the no-loop / loop-mode marker and the trial name."""
    m = _loop_mode(v)
    if m:
        return v.replace(f"_{m}", "", 1)
    for suffix in (_NOPREFIX_SUFFIX, _NOLOOP_NEWPROMPT_SUFFIX, _NOLOOP_SUFFIX):
        if v and v.endswith(suffix):
            return v[: -len(suffix)]
    return v

# ``wrap_pool_pertable`` is ``wrap_pool`` backed by the per-table flat-N samples
# (pertable100k S1..S5 / pertable1m L1..L5). It overlays its own __init__.py (adds
# the _pertable import hook), _pertable.py (equal-budget execute + reservoir
# sub-sampled loop + apples-to-apples stddev), and _stddev.py (share= override +
# sub-sampled replica runner) ON TOP of the wrap_pool overlay; every other file is
# reused from wrap_pool. sf100-only.
_WRAP_POOL_PERTABLE_DIR = (
    REPO_ROOT / "duckloop_variants" / "loop_sample_db" / "wrap_pool_pertable"
)
_WRAP_POOL_PERTABLE_OVERLAY = ("__init__.py", "_pertable.py", "_speculate.py", "_stddev.py")
_WRAP_POOL_PERTABLE_README_SMALL = REPO_ROOT / "duckloop_readmes" / "wrap_pool_pertable_small.md"
_WRAP_POOL_PERTABLE_README_LARGE = REPO_ROOT / "duckloop_readmes" / "wrap_pool_pertable_large.md"
# Tasks whose wrap_pool_pertable runs stage the ORIGINAL ratio samples (+ their cached
# replicas), exactly as wrap_pool does, instead of per-table flat-N samples: per-table
# sampling is unsound for their deep FK joins, so no pertable samples are built for
# them. The pertable CODE (equal-budget execute, in-memory sub-sampled loop) is used
# unchanged on top of these samples. Any other task without pertable samples still
# fails loudly (no silent fallback).
_PERTABLE_RATIO_SAMPLE_TASKS = frozenset({"fd_hard", "fd_hard_a", "fd_hard_b", "fd_hard_c",
                                           "habitual_returner_discovery",
                                           "habitual_returner_discovery_v2",
                                           "habitual_returner_discovery_v2_v1",
                                           "trend_diagnosis_v2", "trend_diagnosis_a",
                                           "trend_diagnosis_a_c"})

# Variants whose agent process must run with the project dir on PYTHONPATH so
# the shipped ``sitecustomize.py`` is imported at interpreter startup (before
# any agent code) and rebinds ``import duckdb`` to the wrapper.
_PYTHONPATH_VARIANTS = ("wrap", "wrap_pool", "wrap_pool_pertable",
                        "wrap_pool_noprefix", "wrap_pool_pertable_noprefix",
                        "wrap_pool_pertable_noloop", "wrap_pool_pertable_noloop_newprompt",
                        "wrap_pool_pertable_pg",
                        "wrap_pool_pertable_v1", "wrap_pool_pertable_v2", "wrap_pool_pertable_v3")

# ``wrap_pool_pertable_pg`` is the PostgreSQL port of wrap_pool_pertable
# (pgloop/wrap_pool_pertable): the agent's ``import psycopg`` is rebound to the
# pgloop package, and every tier is a prebuilt PostgreSQL database on this
# worker (``parallel_vms/build_pg_cache.py``): <task>_sf<sf>_{s1..s5,l1..l5,full},
# with sidecars in ~/pg_cache/<task>/sf<sf>/. Setup copies nothing -- it only
# checks that the databases exist. Every later step (agent env, prompt, archive
# cleanup) keys off the marker file ``_PG_MARKER`` that setup writes, since the
# delegated run_codex.py is launched without ``--duckloop``.
_PG_VARIANTS = ("wrap_pool_pertable_pg",)
_PGLOOP_DIR = REPO_ROOT / "pgloop" / "wrap_pool_pertable"
_PGLOOP_README_SMALL = REPO_ROOT / "pgloop" / "readmes" / "wrap_pool_pertable_pg_small.md"
_PGLOOP_README_LARGE = REPO_ROOT / "pgloop" / "readmes" / "wrap_pool_pertable_pg_large.md"
_PG_CACHE_ROOT = Path.home() / "pg_cache"
_PG_MARKER = ".duckloop_backend.json"
_PG_HOST = "localhost"
# Which PostgreSQL cluster a run uses. Each worker can hold two copies of the tier
# databases: ``ssd`` = cluster 16/main (data dir on the pd-ssd, port 5432) and
# ``hdd`` = cluster 16/hdd (data dir on the boot pd-standard disk, the same disk
# as the DuckDB cache, port 5433; parallel_vms/pg_hdd_copy_worker.sh). Selected
# by --pg-storage, which sets the PG_STORAGE env var (the worker script sets it
# too); the chosen port is recorded in the trial's marker file, so the agent env
# and pg_cleanup follow it. Default ssd.
_PG_STORAGE_PORTS = {"ssd": 5432, "hdd": 5433}
_PG_STORAGE_ENV = "PG_STORAGE"


def _pg_storage() -> str:
    st = os.environ.get(_PG_STORAGE_ENV, "ssd") or "ssd"
    if st not in _PG_STORAGE_PORTS:
        raise ValueError(f"{_PG_STORAGE_ENV}={st!r}: expected one of {sorted(_PG_STORAGE_PORTS)}")
    return st


def _pg_port(marker=None) -> int:
    """The port of this run's cluster: the marker's (set at setup) if given, else
    the current PG_STORAGE selection."""
    if marker is not None and "port" in marker:
        return int(marker["port"])
    return _PG_STORAGE_PORTS[_pg_storage()]


_PG_AGENT_ROLE, _PG_AGENT_PASSFILE = "duckloop", _PG_CACHE_ROOT / ".pgpass_duckloop"
# The harness never connects as an admin role: the agent can read every file the
# harness can, so an admin password file would hand it a superuser. Admin work
# (the vanilla copy, integrity checks) runs in the worker scripts as
# ``sudo -u postgres psql``, which the sandboxed agent cannot do.
#
# Vanilla on PostgreSQL (``--backend pg``): the worker script copies the task's
# full database to ``_PG_VANILLA_DB`` (CREATE DATABASE ... TEMPLATE, labelled
# with a database comment) owned by ``_PG_VANILLA_ROLE``, which may write
# anything in it and cannot connect to the shared tier databases.
_PG_VANILLA_ROLE, _PG_VANILLA_PASSFILE = "vanilla", _PG_CACHE_ROOT / ".pgpass_vanilla"
_PG_VANILLA_DB = "warehouse"
_PG_VANILLA_VARIANT = "vanilla_pg"
# con.loop prefix sub-sample rows (small, large) per sf -- shared by pgloop
# (wrap_pool_pertable_pg) and duckloop (wrap_pool_pertable).
_LOOP_SUBSAMPLE = {"100": (10_000, 100_000), "10": (1_000, 10_000)}
# Per-task overrides: gsp + correlated_pairs sf10 use sf100's per-table sample
# sizes (small 100k, large 1m rows/table; PG: the HDD-cluster tiers), so they take
# sf100's sub-sample too. Their PG SSD-cluster tiers are still the OLD 10k/100k
# samples and are blocked for pgloop (see _PG_HDD_ONLY_TIERS).
_LOOP_SUBSAMPLE_TASK = {
    ("gender_spending_pattern", "10"): (10_000, 100_000),
    ("correlated_pairs", "10"): (10_000, 100_000),
    # correlated_pairs_v1 (cp with a different planted pair, 2026-10-30): the same
    # per-table samples as cp sf10 (100k / 1m rows/table) -> the same sub-sample.
    ("correlated_pairs_v1", "10"): (10_000, 100_000),
    # correlated_pairs_v2 (cp, planted column driven by client birth year, 2026-10-30): same samples.
    ("correlated_pairs_v2", "10"): (10_000, 100_000),
    # fd_hard sf10 m1 (join-synopsis) samples: 100k / 1m store_sales rows, the same
    # sizes as gsp/cp's sf10 per-table samples -> the same 10k / 100k loop sub-sample.
    ("fd_hard", "10"): (10_000, 100_000),
    # habitual_returner_discovery_v2 sf10 (customer universe samples, 5k / 50k
    # customers): the same 10k / 100k loop sub-sample as the other tasks.
    ("habitual_returner_discovery_v2", "10"): (10_000, 100_000),
    # fd_hard sf20 / sf40 m1 samples (same 100k / 1m store_sales rows as sf10).
    ("fd_hard", "20"): (10_000, 100_000),
    ("fd_hard", "40"): (10_000, 100_000),
    # fd_hard_a / _b / _c (fd_hard variants with different planted determinants, 2026-10-12):
    # the same m1 samples (100k / 1m store_sales rows) -> the same 10k / 100k sub-sample.
    ("fd_hard_a", "10"): (10_000, 100_000),
    # fd_hard_a sf20 / sf40 (2026-10-30, w6): the same m1 samples (100k / 1m store_sales rows).
    ("fd_hard_a", "20"): (10_000, 100_000),
    ("fd_hard_a", "40"): (10_000, 100_000),
    ("fd_hard_b", "10"): (10_000, 100_000),
    ("fd_hard_c", "10"): (10_000, 100_000),
    # gender_spending_pattern_a (gsp with a 3-attribute XOR; formerly _3, 2026-10-12): the same
    # per-table samples as gsp sf10 (100k / 1m rows/table) -> the same sub-sample.
    ("gender_spending_pattern_a", "10"): (10_000, 100_000),
    # gender_spending_pattern_b (channel-free 3-attribute XOR, all median cuts: price x purchase estimate x income, 2026-10-13):
    # the same per-table samples as gsp sf10 -> the same sub-sample.
    ("gender_spending_pattern_b", "10"): (10_000, 100_000),
    # gender_spending_pattern_c (1 attribute: i_wholesale_cost >= median) / _d (gsp_b + hd_vehicle_count
    # >= median, 4-attribute XOR), 2026-10-14: the same per-table samples as gsp_b -> the same sub-sample.
    ("gender_spending_pattern_c", "10"): (10_000, 100_000),
    ("gender_spending_pattern_d", "10"): (10_000, 100_000),
}
# trend_diagnosis_v2 (item-universe samples, 5k / 10k items): 500k / 1m at every
# sf. trend.sql's year-over-year self-join keeps ~p^2 of the pairs under a row
# sub-sample, so only ~40% row sub-samples keep the ground truth stable (sf10:
# 500k of 1.19M / 1m of 2.41M cross_sales rows -> 5/5 passes; 10k / 100k -> 0/5, 3/5).
for _sf in ("1", "2", "5", "10", "20", "40", "100"):
    _LOOP_SUBSAMPLE_TASK[("trend_diagnosis_v2", _sf)] = (500_000, 1_000_000)
# trend_diagnosis_a (item-universe samples like td_v2, 5k / 10k items): trend.sql is a
# plain per-year average (no self-join). sf10 (2026-10-13): 100k (~20k sales/year) is too
# noisy on the 5k-item sample (cause fails 1/5 draws, quadrant EP up to 0.62); 500k
# passes 8/8 (lowest 1.28 / 2.27); 1m on the 10k-item sample passes 5/5.
for _sf in ("1", "2", "5", "10", "20", "40", "100"):
    _LOOP_SUBSAMPLE_TASK[("trend_diagnosis_a", _sf)] = (500_000, 1_000_000)
# trend_diagnosis_a_c (2026-10-31): td_a with gsp_c's 1-attribute cause (wholesale cost
# >= median); the same item-universe samples -> the same sub-sample.
for _sf in ("1", "2", "5", "10", "20", "40", "100"):
    _LOOP_SUBSAMPLE_TASK[("trend_diagnosis_a_c", _sf)] = (500_000, 1_000_000)
# gsp + correlated_pairs sf 1/2/5/20/40 (built 2026-10-10): the same 100k / 1m
# per-table samples -> the same 10k / 100k sub-sample. Listed explicitly (the
# fallback would give sf100's values too) so the PG setup accepts these sfs.
for _t in ("gender_spending_pattern", "correlated_pairs"):
    for _sf in ("1", "2", "5", "20", "40"):
        _LOOP_SUBSAMPLE_TASK[(_t, _sf)] = (10_000, 100_000)
# correlated_pairs_v1 sf20 / sf40 (2026-10-30): the same 100k / 1m per-table samples as cp.
for _sf in ("20", "40"):
    _LOOP_SUBSAMPLE_TASK[("gender_spending_pattern_c", _sf)] = (10_000, 100_000)   # 2026-10-31: same per-table samples as sf10
    _LOOP_SUBSAMPLE_TASK[("correlated_pairs_v1", _sf)] = (10_000, 100_000)
    _LOOP_SUBSAMPLE_TASK[("correlated_pairs_v2", _sf)] = (10_000, 100_000)
# fd_hard sf2 / sf5 (m1 samples, same 100k / 1m store_sales rows as sf10) and
# habitual_returner_discovery_v2 sf2 / sf5 / sf40 (same 5k / 50k customer-universe
# samples as sf10), 2026-10-28 (results_main_aug data-scale sweep): the same 10k / 100k.
for _sf in ("2", "5"):
    _LOOP_SUBSAMPLE_TASK[("fd_hard", _sf)] = (10_000, 100_000)
for _sf in ("2", "5", "20", "40"):
    _LOOP_SUBSAMPLE_TASK[("habitual_returner_discovery_v2", _sf)] = (10_000, 100_000)
# habitual_returner_discovery_v2_v1 (hr_v2 with a 3-event sr -> ws (<= 10 days) -> wr chain,
# 2026-10-31): customer-universe samples like hr_v2 (sf10 5k / 50k, sf20 / sf40 row-matched)
# -> the same 10k / 100k loop sub-sample.
for _sf in ("10", "20", "40"):
    _LOOP_SUBSAMPLE_TASK[("habitual_returner_discovery_v2_v1", _sf)] = (10_000, 100_000)
_PG_SUBSAMPLE, _PG_SUBSAMPLE_TASK = _LOOP_SUBSAMPLE, _LOOP_SUBSAMPLE_TASK
# wrap_pool_pertable (DuckDB): setup writes the (task, sf) sub-sample here
# (<folder>, outside the agent's work/); wrap_agent_env exports DUCKLOOP_SUBSAMPLE.
_SUBSAMPLE_MARKER = ".duckloop_subsample"


def _loop_subsample(ctask, sf):
    """``(small, large)`` con.loop prefix sub-sample rows for ``(ctask, sf)``."""
    sf = str(sf)
    # Sampling-size ablation override (env DUCKLOOP_SUBSAMPLE_OVERRIDE="small,large").
    _ov = os.environ.get("DUCKLOOP_SUBSAMPLE_OVERRIDE")
    if _ov:
        return tuple(int(v) for v in _ov.split(","))
    return _LOOP_SUBSAMPLE_TASK.get((ctask, sf), _LOOP_SUBSAMPLE.get(sf, _LOOP_SUBSAMPLE["100"]))
_PG_HDD_ONLY_TIERS = {("gender_spending_pattern", "10"), ("correlated_pairs", "10"),
                      ("correlated_pairs_v1", "10"), ("correlated_pairs_v2", "10")}
# The sf 1/2/5/20/40 tier databases exist on the HDD cluster only.
_PG_HDD_ONLY_TIERS |= {("gender_spending_pattern_c", "20"), ("gender_spending_pattern_c", "40")}
_PG_HDD_ONLY_TIERS |= {("correlated_pairs_v1", "20"), ("correlated_pairs_v1", "40"),
                       ("correlated_pairs_v2", "20"), ("correlated_pairs_v2", "40")}
_PG_HDD_ONLY_TIERS |= {(t, sf) for t in ("gender_spending_pattern", "correlated_pairs")
                       for sf in ("1", "2", "5", "20", "40")}
# fd_hard sf20 / sf40 tiers: HDD cluster only.
_PG_HDD_ONLY_TIERS |= {("fd_hard", "20"), ("fd_hard", "40")}
# fd_hard_a / _b / _c sf10 tiers: HDD cluster only.
_PG_HDD_ONLY_TIERS |= {(t, "10") for t in ("fd_hard_a", "fd_hard_b", "fd_hard_c")}
_PG_HDD_ONLY_TIERS |= {("fd_hard_a", "20"), ("fd_hard_a", "40")}
# gender_spending_pattern_a sf10 tiers: HDD cluster only (like gsp sf10).
_PG_HDD_ONLY_TIERS |= {("gender_spending_pattern_a", "10"), ("gender_spending_pattern_b", "10"),
                       ("gender_spending_pattern_c", "10"), ("gender_spending_pattern_d", "10")}
# trend_diagnosis_a sf10 tiers: HDD cluster only (worker-3 has no SSD cluster).
_PG_HDD_ONLY_TIERS |= {("trend_diagnosis_a", "10")}
_PG_HDD_ONLY_TIERS |= {("trend_diagnosis_a_c", "10")}
# The name the agent is told to connect to (display only: pgloop always opens S1).
_PG_DISPLAY_DB = "warehouse"
# task.md wording -> the PostgreSQL database (longest phrase first).
_PG_DB_PHRASES = (
    ("the `db.duckdb` database in this directory", f"the PostgreSQL database `{_PG_DISPLAY_DB}`"),
    ("`db.duckdb` in this directory", f"the PostgreSQL database `{_PG_DISPLAY_DB}`"),
    ("`db.duckdb`", f"the PostgreSQL database `{_PG_DISPLAY_DB}`"),
)

# One sentence tying the task to the duckloop manual. The manual is inlined into
# the user prompt (below this connector) by build_agent_prompt, so the connector
# points "below" rather than at a file the agent must open.
_DUCKLOOP_CONNECTOR = "To be efficient, you must use duckloop, as described below."

_RESOURCE_FIELDS = frozenset({
    "host.arch", "os.type", "os.version", "service.name", "service.version",
    "wsl.version", "terminal.type", "session.id",
})
_UNSAFE_FIELDS = frozenset({
    "organization.id", "user.email", "user.account_uuid", "user.account_id",
})

_PROMPT_DEFAULT = "Complete the task described in task.md."


# ── OTLP helpers ──────────────────────────────────────────────────────────────

def find_free_port() -> int:
    with socket.socket() as s:
        s.bind(("localhost", 0))
        return s.getsockname()[1]


def _ns_to_iso(ns_str: str) -> str:
    try:
        return datetime.fromtimestamp(int(ns_str) / 1e9, tz=timezone.utc).isoformat()
    except Exception:
        return ""


def _extract_value(v: dict):
    for key in ("stringValue", "intValue", "doubleValue", "boolValue", "arrayValue"):
        if key in v:
            val = v[key]
            if key == "intValue":
                return int(val)
            if key == "doubleValue":
                return float(val)
            if key == "arrayValue":
                return [_extract_value(item) for item in val.get("values", [])]
            return val
    return None


def _parse_attrs(attrs: list) -> dict:
    return {a["key"]: _extract_value(a["value"]) for a in (attrs or [])}


def _parse_body(body: dict):
    return _extract_value(body) if body else None


def _make_handler(records: list, resource_info: dict):
    class OTLPHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path == "/v1/traces":
                self._handle_traces()
            elif self.path == "/v1/logs":
                self._handle_logs()
            else:
                self.send_response(404)
                self.end_headers()

        def _read_json(self):
            length = int(self.headers.get("Content-Length", 0))
            return json.loads(self.rfile.read(length))

        def _ok(self):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b"{}")

        def _handle_traces(self):
            try:
                data = self._read_json()
                for rs in data.get("resourceSpans", []):
                    resource_attrs = _parse_attrs(rs.get("resource", {}).get("attributes", []))
                    if not resource_info:
                        resource_info.update({
                            k: v for k, v in resource_attrs.items()
                            if k not in _UNSAFE_FIELDS
                        })
                    for ss in rs.get("scopeSpans", []):
                        for span in ss.get("spans", []):
                            start_ns = span.get("startTimeUnixNano", "0")
                            end_ns   = span.get("endTimeUnixNano",   "0")
                            span_attrs = {
                                k: v for k, v in _parse_attrs(span.get("attributes", [])).items()
                                if k not in _RESOURCE_FIELDS and k not in _UNSAFE_FIELDS
                            }
                            events = [
                                {
                                    "name": e.get("name"),
                                    "time": _ns_to_iso(e.get("timeUnixNano", "0")),
                                    **_parse_attrs(e.get("attributes", [])),
                                }
                                for e in span.get("events", [])
                            ]
                            record = {
                                "recordType":   "span",
                                "name":         span.get("name"),
                                "traceId":      span.get("traceId"),
                                "spanId":       span.get("spanId"),
                                "parentSpanId": span.get("parentSpanId", ""),
                                "startTime":    _ns_to_iso(start_ns),
                                "endTime":      _ns_to_iso(end_ns),
                                "durationMs":   round((int(end_ns) - int(start_ns)) / 1e6, 2),
                                **span_attrs,
                            }
                            if events:
                                record["events"] = events
                            records.append(record)
                self._ok()
            except Exception as e:
                self.send_response(500)
                self.end_headers()
                self.wfile.write(str(e).encode())

        def _handle_logs(self):
            try:
                data = self._read_json()
                for rl in data.get("resourceLogs", []):
                    resource_attrs = _parse_attrs(rl.get("resource", {}).get("attributes", []))
                    if not resource_info:
                        resource_info.update({
                            k: v for k, v in resource_attrs.items()
                            if k not in _UNSAFE_FIELDS
                        })
                    for sl in rl.get("scopeLogs", []):
                        for lr in sl.get("logRecords", []):
                            log_attrs = {
                                k: v for k, v in _parse_attrs(lr.get("attributes", [])).items()
                                if k not in _RESOURCE_FIELDS and k not in _UNSAFE_FIELDS
                            }
                            record = {
                                "recordType": "log",
                                "time":       _ns_to_iso(lr.get("timeUnixNano", "0")),
                                "body":       _parse_body(lr.get("body", {})),
                                **log_attrs,
                            }
                            records.append(record)
                self._ok()
            except Exception as e:
                self.send_response(500)
                self.end_headers()
                self.wfile.write(str(e).encode())

        def log_message(self, fmt, *args):
            pass

    return OTLPHandler


# ── telemetry env ──────────────────────────────────────────────────────────────

def _make_telemetry_env(port: int) -> dict:
    return {
        "CLAUDE_CODE_ENABLE_TELEMETRY":          "1",
        "CLAUDE_CODE_ENHANCED_TELEMETRY_BETA":   "1",
        "OTEL_TRACES_EXPORTER":                  "otlp",
        "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL":    "http/json",
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT":    f"http://localhost:{port}/v1/traces",
        "OTEL_TRACES_EXPORT_INTERVAL":           "2000",
        "OTEL_LOGS_EXPORTER":                    "otlp",
        "OTEL_EXPORTER_OTLP_LOGS_PROTOCOL":      "http/json",
        "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT":      f"http://localhost:{port}/v1/logs",
        "OTEL_LOGS_EXPORT_INTERVAL":             "2000",
        "OTEL_LOG_USER_PROMPTS":                 "1",
        "OTEL_LOG_TOOL_DETAILS":                 "1",
        "OTEL_LOG_TOOL_CONTENT":                 "1",
        "OTEL_LOG_RAW_API_BODIES":               "1",
    }


# ── Claude Code settings ───────────────────────────────────────────────────────

def _build_settings(
    project_dir: Path,
    port: int | None = None,
    bash_default_timeout_ms: int | None = None,
    bash_max_timeout_ms: int | None = None,
) -> str:
    abs_glob         = str(project_dir.resolve()) + "/**"
    duckloop_glob    = str(project_dir.resolve()) + "/duckloop/**"

    ban_folder_list = [
        "/" + str(Path.home() / "paragent_projects/projects"),
        "/" + str(Path.home() / "paragent_projects/.history"),
    ]
    for p in Path.home().iterdir():
        if p.is_dir() and p.name != "paragent_projects":
            ban_folder_list.append(f"/{str(p.resolve())}/**")

    deny_list = ["AskUserQuestion"]
    for op in ("Read", "Glob", "Grep"):
        deny_list += [f"{op}({folder})" for folder in ban_folder_list]
    # duckloop/ is read-only: the agent may import it but must not modify it.
    for op in ("Write", "Edit", "NotebookEdit"):
        deny_list.append(f"{op}(/{duckloop_glob})")

    settings: dict = {
        "permissions": {
            "allow": [
                f"Write(/{abs_glob})",
                f"Edit(/{abs_glob})",
                f"NotebookEdit(/{abs_glob})",
                "Bash(*)",
                "Monitor(*)",
                "Skill(*)",
                "ExitPlanMode",
            ],
            "deny": deny_list,
        },
    }
    # Project-local env passed to Claude Code. ``BASH_DEFAULT_TIMEOUT_MS`` /
    # ``BASH_MAX_TIMEOUT_MS`` set the per-command timeout — the deadline at
    # which a foreground command is pushed to background (in ``claude -p``
    # assistant mode). DEFAULT applies when the model gives no explicit
    # ``timeout``; MAX caps the largest ``timeout`` the model may request.
    env: dict = {}
    if port is not None:
        env.update(_make_telemetry_env(port))
    if bash_default_timeout_ms is not None:
        env["BASH_DEFAULT_TIMEOUT_MS"] = str(bash_default_timeout_ms)
    if bash_max_timeout_ms is not None:
        env["BASH_MAX_TIMEOUT_MS"] = str(bash_max_timeout_ms)
    if env:
        settings["env"] = env

    return json.dumps(settings)


# ── Claude Code native trace ───────────────────────────────────────────────────

def _copy_cc_trace(project_dir: Path, dst: Path) -> bool:
    """Copy the most-recent Claude Code conversation .jsonl to ``dst``.

    Claude Code stores transcripts under ~/.claude/projects/<encoded>/, where
    <encoded> is the project's absolute path with BOTH '/' and '_' replaced by
    '-' (the old code only replaced '/', so it never found the dir). NOTE: the
    transcript only exists when the run does NOT pass --no-session-persistence.
    """
    encoded = str(project_dir.resolve()).replace("/", "-").replace("_", "-")
    cc_dir  = Path.home() / ".claude" / "projects" / encoded
    if not cc_dir.is_dir():
        print(f"[trace] CC projects dir not found: {cc_dir}")
        return False
    jsonl_files = sorted(cc_dir.glob("*.jsonl"), key=lambda p: p.stat().st_mtime, reverse=True)
    if not jsonl_files:
        print(f"[trace] no .jsonl files in {cc_dir}")
        return False
    shutil.copy2(jsonl_files[0], dst)
    print(f"[trace] CC trace -> {dst}")
    return True


# ── archive ────────────────────────────────────────────────────────────────────

def build_duckloop_package(
    dest_dir: Path,
    *,
    materialize: str | None        = None,
    parallel:    str | None        = None,
    sample:      str | None        = None,
    trim:        str | None        = None,
    primitives:  list[str] | None  = None,
) -> dict:
    """Assemble a ``duckloop/`` package inside ``dest_dir``.

    For each axis, copy either the dumb default file or the chosen
    variant file under the dumb file's name. The resulting tree
    contains EXACTLY ONE file per axis — variants that were not picked
    do not appear.

    ``primitives`` is a list of high-level primitive names to include;
    each named primitive's subpackage is copied into ``duckloop/``. No
    primitives are currently available (``_DUCKLOOP_PRIMITIVES`` is empty),
    so this is normally left empty.

    Returns a dict describing the active configuration (for logging).
    """
    src_root = REPO_ROOT / "duckloop"
    dst_root = dest_dir / "duckloop"
    if dst_root.exists():
        raise FileExistsError(f"{dst_root} already exists")
    dst_root.mkdir(parents=True)

    for name in _DUCKLOOP_ALWAYS_FILES:
        shutil.copy2(src_root / name, dst_root / name)

    chosen = {"materialize": materialize, "parallel": parallel, "sample": sample, "trim": trim}
    active = {}
    # Apply axes in a fixed order so that when two axes ship a file of the
    # same name (e.g. both ``parallel`` and the sample ``tunable_ratio``
    # variant ship ``_loop.py``), the later axis deterministically wins.
    # ``provenance`` records which axis last wrote each file, for logging
    # and so the override is never silent.
    provenance: dict[str, str] = {}
    for axis in _DUCKLOOP_AXIS_ORDER:
        choice = chosen[axis]
        info = _DUCKLOOP_AXES[axis]
        if choice and choice in info["variances"]:
            file_map = info["variances"][choice]
            active[axis] = choice
        else:
            file_map = info["default"]
            active[axis] = "dumb"
        for filename, src_file in file_map.items():
            if filename in provenance and provenance[filename] != axis:
                print(
                    f"[duckloop] {filename}: {axis}={active[axis]} overrides "
                    f"{provenance[filename]} (later axis wins)"
                )
            shutil.copy2(src_file, dst_root / filename)
            provenance[filename] = axis

    primitives = list(primitives or [])
    for name in primitives:
        src_pkg = _DUCKLOOP_PRIMITIVES[name]
        shutil.copytree(
            src_pkg,
            dst_root / src_pkg.name,
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "test_*.py"),
        )
    active["primitives"] = primitives or ["none"]

    sys.path.insert(0, str(REPO_ROOT))
    from duckloop_readmes.duckloop_readme import generate_readme
    (dest_dir / "duckloop_readme.md").write_text(generate_readme(active))

    return active


# ── standalone duckloop variant setup (opt-in --duckloop) ───────────────────────

def add_duckloop_args(parser: argparse.ArgumentParser) -> None:
    """Register the opt-in ``--duckloop`` variant flag and its sampling knobs on
    ``parser``. Shared so runner.py / run_claude.py / run_codex.py expose the
    same CLI."""
    parser.add_argument(
        "--duckloop", default=None, choices=list(DUCKLOOP_VARIANTS),
        help="Set up a standalone duckloop variant in the project dir before the "
             "run: ship the duckloop/ package, build its up-front sample "
             "database, and append its README to task.md. Omit to leave the "
             "project untouched.",
    )
    parser.add_argument(
        "--sample-ratio", type=float, default=0.1,
        help="mat_para_sample_trim: Bernoulli sample fraction for the up-front "
             "sample database (default 0.1). Only used with --duckloop.",
    )
    parser.add_argument(
        "--sample-min-rows", type=int, default=2_000_000,
        help="mat_para_sample_trim: tables with <= this many rows are copied "
             "whole into the sample database (default 2000000). Only used with "
             "--duckloop.",
    )
    parser.add_argument(
        "--sample-max-rows", type=int, default=1_000_000,
        help="mat_para_sample_trim: cap on any table's sampled row count in the "
             "sample database (default 1000000). Only used with --duckloop.",
    )
    # wrap two-sample (sf>=100): a second, LARGER sample sits between the small
    # sample and the full data. Each large param defaults to 10x the small one.
    parser.add_argument(
        "--sample-ratio-large", type=float, default=None,
        help="wrap (sf>=100): Bernoulli fraction for the LARGER sample "
             "(default 10x --sample-ratio).",
    )
    parser.add_argument(
        "--sample-min-rows-large", type=int, default=None,
        help="wrap (sf>=100): copy-whole threshold for the LARGER sample "
             "(default 10x --sample-min-rows).",
    )
    parser.add_argument(
        "--sample-max-rows-large", type=int, default=None,
        help="wrap (sf>=100): per-table cap for the LARGER sample "
             "(default 10x --sample-max-rows).",
    )


def resolve_task_name(project_dir) -> str | None:
    """Task name for a project folder: the longest directory under ``tasks/``
    that the folder name equals or is prefixed by (handles task names that are
    prefixes of others, e.g. gender_spending_pattern vs ..._3, or
    habitual_returner_discovery vs ..._hard). Mirrors run_claude's
    ``resolve_trials_dir`` so folder → task resolves identically everywhere."""
    tasks_dir = REPO_ROOT / "tasks"
    if not tasks_dir.is_dir():
        return None
    name = Path(project_dir).name
    cands = [
        p.name for p in tasks_dir.iterdir()
        if p.is_dir() and (name == p.name or name.startswith(p.name + "_"))
    ]
    return max(cands, key=len) if cands else None


def _load_task_sample_db(task_name: str):
    """Import ``tasks/<task_name>/_sample_db.py`` (harness-only, per-task sample
    builder) and return the module, or None if the task has no such file."""
    path = REPO_ROOT / "tasks" / task_name / "_sample_db.py"
    if not path.is_file():
        return None
    import importlib.util
    tasks_dir = str(REPO_ROOT / "tasks")
    if tasks_dir not in sys.path:
        sys.path.insert(0, tasks_dir)  # so the module can import _sample_db_common
    spec = importlib.util.spec_from_file_location(f"_task_sample_db_{task_name}", path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def _project_sample_logger(folder: Path):
    """Best-effort ``_log.LoopLog`` writing sample-build events to
    ``<folder>/duckloop_events.jsonl`` (via the project's just-assembled
    ``duckloop/_log.py``). Returns None if unavailable — logging is optional."""
    log_py = folder / "duckloop" / "_log.py"
    if not log_py.is_file():
        return None
    try:
        import importlib.util
        spec = importlib.util.spec_from_file_location("_dl_sample_log", log_py)
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        return m.LoopLog(str(folder / "duckloop_events.jsonl"))
    except Exception:
        return None


def setup_duckloop_variant(folder: Path, variant: str, *,
                           sample_ratio: float, min_rows: int, max_rows: int,
                           sf=None, ratio_large=None, min_rows_large=None,
                           max_rows_large=None,
                           connector: str = _DUCKLOOP_CONNECTOR) -> None:
    """Prepare a project dir for a standalone duckloop variant, in three steps:

    1. Assemble the ``duckloop/`` package (base skeleton + variant files) into
       ``folder`` so the agent can ``import duckloop``.
    2. Build the up-front stratified sample database (``db.sample.duckdb``) from
       ``folder/db.duckdb`` — the variant's ``loop`` REQUIRES it to exist, and
       building it is the harness's job, never the agent's. The builder is
       per-task: it is dispatched (by folder → task name) to
       ``tasks/<task>/_sample_db.py``'s ``build(...)`` so each task samples in a
       way that preserves its own planted signal (and runs any task-specific
       repair). A task with no such module is a hard error.
    3. Append the variant README to ``folder/task.md``, preceded by ``connector``
       — a one-line sentence tying the task to the manual (defaults to the
       "be efficient" phrasing; the caller can override, e.g. a time-budget
       phrasing for cmpr_budg).
    """
    folder = Path(folder).resolve()
    if variant not in DUCKLOOP_VARIANTS:
        raise ValueError(f"unknown duckloop variant: {variant!r}")

    if variant in _PG_VARIANTS:
        _setup_pg_variant(folder, sf=sf, connector=connector)
        return

    if _base_variant(variant) in ("wrap", "wrap_pool", "wrap_pool_pertable"):
        _setup_wrap_variant(folder, variant=variant, sample_ratio=sample_ratio,
                            min_rows=min_rows, max_rows=max_rows, sf=sf,
                            ratio_large=ratio_large,
                            min_rows_large=min_rows_large,
                            max_rows_large=max_rows_large, connector=connector)
        return

    # ---- mat_para_sample_trim: flat layout (duckloop + sample in the folder) --
    # 1. assemble duckloop/ (base always-files + variant files)
    src_root = REPO_ROOT / "duckloop"
    dst = folder / "duckloop"
    if dst.exists():
        shutil.rmtree(dst)
    dst.mkdir(parents=True)
    for name in _DUCKLOOP_ALWAYS_FILES:
        shutil.copy2(src_root / name, dst / name)
    for name in _MAT_PARA_SAMPLE_TRIM_FILES:
        shutil.copy2(_MAT_PARA_SAMPLE_TRIM_DIR / name, dst / name)
    print(f"[duckloop] assembled {variant} package -> {dst}")

    # 2. build the up-front sample database (per-task builder)
    db = folder / "db.duckdb"
    if not db.is_file():
        raise FileNotFoundError(f"{db} not found; cannot build the sample database")
    task_name = resolve_task_name(folder)
    builder = _load_task_sample_db(task_name) if task_name else None
    if builder is None or not hasattr(builder, "build"):
        raise ValueError(
            f"no per-task sample_db builder for task {task_name!r} (folder "
            f"{folder.name!r}). Add tasks/{task_name}/_sample_db.py exposing "
            f"build(db_path, *, sample_ratio, min_rows, max_rows, logger=None) "
            f"(see tasks/_sample_db_common.py)."
        )
    logger = _project_sample_logger(folder)  # events -> duckloop_events.jsonl
    out = builder.build(str(db), sample_ratio=float(sample_ratio),
                        min_rows=int(min_rows), max_rows=int(max_rows), logger=logger)
    print(f"[duckloop] built sample database via tasks/{task_name}/_sample_db.py "
          f"(ratio={sample_ratio}, min_rows={min_rows}, max_rows={max_rows}) -> {out}")

    # 3. ship the README as a SEPARATE file (loop_augmented_duckdb.md) next to
    #    task.md, and append only the connector pointing to it (not inlined).
    task_md = folder / "task.md"
    if not task_md.is_file():
        raise FileNotFoundError(f"{task_md} not found; cannot append the duckloop README")
    readme = _MAT_PARA_SAMPLE_TRIM_README.read_text()
    (task_md.parent / "loop_augmented_duckdb.md").write_text(readme)
    with open(task_md, "a") as f:
        f.write(f"\n\n---\n\n{connector}")
    print(f"[duckloop] wrote loop_augmented_duckdb.md + connector ({variant}) -> {task_md}")


def _setup_wrap_variant(folder: Path, *, sample_ratio, min_rows, max_rows,
                        sf=None, ratio_large=None, min_rows_large=None,
                        max_rows_large=None, connector, variant="wrap") -> None:
    """Prepare the ``wrap`` layout, which HIDES the sample/wrapper from the agent:

        <folder>/                (parent — NOT the agent's cwd)
          work/                  (the agent's cwd: task + full db + agent files)
            .sample/             (wrap_pool ONLY: sample lives here, inside the
                                  writable cwd, since wrap_pool opens it read-write)
          duckloop/              (wrapper package, outside cwd)
          sitecustomize.py       (import shim, outside cwd)
          db.sample.duckdb       (wrap: the read-only sample, outside cwd)
          duckloop_events.jsonl  (timing log, outside cwd)

    ``work/`` is on the agent's ``cwd``; ``<folder>`` is on its ``PYTHONPATH``
    (so ``import duckloop`` / the ``duckdb`` shim resolve) but is otherwise
    invisible to it and — under the workspace-write sandbox — unwritable."""
    # ``*_noprefix`` variants behave identically to their base — normalize the name
    # for all the assembly / sample / layout branches below, and remember to ship
    # the no-prefix README instead of the base one.
    _noprefix = str(variant).endswith(_NOPREFIX_SUFFIX)
    _noloop_new = str(variant).endswith(_NOLOOP_NEWPROMPT_SUFFIX)
    _noloop = _noloop_new or str(variant).endswith(_NOLOOP_SUFFIX)
    _mode = _loop_mode(variant)
    variant = _base_variant(variant)
    work = folder / "work"
    work.mkdir(parents=True, exist_ok=True)

    # 1. Move the task inputs (everything currently in <folder>) into work/. At
    #    this point <folder> holds only what the caller populated (task.md, the
    #    full db, and any task files); nothing generated exists yet.
    for entry in list(folder.iterdir()):
        if entry == work:
            continue
        shutil.move(str(entry), str(work / entry.name))

    # 2. Assemble duckloop/ + sitecustomize.py into <folder> (OUTSIDE work/). The
    #    wrap variant ships its own __init__.py, so copy every base always-file
    #    EXCEPT __init__.py, then the variant files (incl. __init__.py).
    src_root = REPO_ROOT / "duckloop"
    dst = folder / "duckloop"
    if dst.exists():
        shutil.rmtree(dst)
    dst.mkdir(parents=True)
    for name in _DUCKLOOP_ALWAYS_FILES:
        if name in _WRAP_FILES:
            continue
        shutil.copy2(src_root / name, dst / name)
    for name in _WRAP_FILES:
        shutil.copy2(_WRAP_DIR / name, dst / name)
    # wrap_pool (and its pertable variant): overlay wrap_pool's files on top of the
    # assembled wrap package (regular in-memory prefix table + worker pool).
    if variant in ("wrap_pool", "wrap_pool_pertable"):
        for name in _WRAP_POOL_OVERLAY:
            shutil.copy2(_WRAP_POOL_DIR / name, dst / name)
        print(f"[duckloop] overlaid wrap_pool files {list(_WRAP_POOL_OVERLAY)} -> {dst}")
    # wrap_pool_pertable: overlay its own __init__/_pertable/_stddev ON TOP of
    # wrap_pool (equal-budget execute + reservoir sub-sampled loop). Every other
    # file (_sample.py, _loop.py, _render.py, ...) is reused from wrap_pool.
    if variant == "wrap_pool_pertable":
        for name in _WRAP_POOL_PERTABLE_OVERLAY:
            shutil.copy2(_WRAP_POOL_PERTABLE_DIR / name, dst / name)
        # pertable's loop estimate uses the cost_estimate package (a subdirectory,
        # not in the flat _WRAP_FILES list).
        shutil.copytree(_WRAP_DIR / "cost_estimate", dst / "cost_estimate",
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
                        dirs_exist_ok=True)
        print(f"[duckloop] overlaid wrap_pool_pertable files "
              f"{list(_WRAP_POOL_PERTABLE_OVERLAY)} -> {dst}")
    shutil.copy2(_WRAP_SITECUSTOMIZE, folder / "sitecustomize.py")
    if _noloop:
        (folder / _NOLOOP_MARKER).write_text("")
        print(f"[duckloop] no-loop ablation: wrote {_NOLOOP_MARKER} (con.loop removed)")
    if _mode:
        (folder / _LOOP_MODE_MARKER).write_text(_mode)
        print(f"[duckloop] loop-mode ablation: wrote {_LOOP_MODE_MARKER} ({_mode})")
    print(f"[duckloop] assembled {variant} package -> {dst} (outside agent cwd {work})")

    # 3. Build the sample(s) from work/db.duckdb, then relocate to <folder>
    #    (outside work/). The per-task builder writes the sibling
    #    work/db.sample.duckdb; move it up to the parent under a stable name.
    #    For sf>=100 a SECOND, larger sample (db.sample.large.duckdb) is built
    #    first — it sits between the small sample and the full data in the
    #    wrapper's three-tier con.execute / con.loop flow.
    db = work / "db.duckdb"
    if not db.is_file():
        raise FileNotFoundError(f"{db} not found; cannot build the sample database")
    task_name = resolve_task_name(folder)
    # wrap_pool_pertable places prebuilt cached pertable samples — it never invokes
    # a per-task builder, so a missing builder must not be fatal for it.
    builder = _load_task_sample_db(task_name) if task_name else None
    # wrap_pool_pertable on a ratio-sample task stages ratio samples like wrap_pool.
    pertable_ratio = (variant == "wrap_pool_pertable"
                      and task_name in _PERTABLE_RATIO_SAMPLE_TASKS)
    if ((variant != "wrap_pool_pertable" or pertable_ratio)
            and (builder is None or not hasattr(builder, "build"))):
        raise ValueError(
            f"no per-task sample_db builder for task {task_name!r} (folder "
            f"{folder.name!r}). Add tasks/{task_name}/_sample_db.py exposing "
            f"build(db_path, *, sample_ratio, min_rows, max_rows, logger=None) "
            f"(see tasks/_sample_db_common.py)."
        )
    logger = _project_sample_logger(folder)  # duckloop/ is in <folder> -> events land there

    # wrap_pool opens the sample READ-WRITE at runtime (it materializes a regular
    # prefix table for the cursor pool). Under codex's workspace-write sandbox the
    # agent cwd (work/) is the ONLY writable dir, so the sample must live UNDER it:
    # a hidden work/.sample/ keeps it writable in place (no "Read-only file system"
    # error) while staying out of the agent's way. wrap (read-only sample, never
    # written) keeps it at the <folder> root, outside work/.
    sample_dir = (work / ".sample") if variant in ("wrap_pool", "wrap_pool_pertable") else folder
    sample_dir.mkdir(parents=True, exist_ok=True)

    # Persistent sample cache (survives paragent_projects cleanup + reboots), so a
    # rebuilt sample for identical (task, sf, params) is reused instead of the
    # ~50-min build. Best-effort: any cache error falls back to a normal build.
    try:
        import os as _os, sys as _sys
        _sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__)))  # tasks/
        import _db_cache as _dbcache
    except Exception:
        _dbcache = None

    # Share another task's db_cache when the synthesized db + samples are identical.
    _ctask = _DB_CACHE_ALIAS.get(task_name, task_name)

    def _build_and_place(out_name, ratio, minr, maxr, dst_name=None):
        # ``dst_name``: place under another name (v1 stages the larger sample as
        # the only one, db.sample.duckdb); ``out_name`` stays the cache key.
        out = sample_dir / (dst_name or out_name)
        if _dbcache is not None:
            try:
                if _dbcache.place_sample(_ctask, sf, out_name, ratio, minr, maxr, out):
                    print(f"[duckloop] reused CACHED sample {out_name} "
                          f"(ratio={ratio}, min_rows={minr}, max_rows={maxr})")
                    return out
            except Exception as e:
                print(f"[duckloop] sample-cache read failed ({e}); building fresh")
        built = builder.build(str(db), sample_ratio=float(ratio),
                              min_rows=int(minr), max_rows=int(maxr), logger=logger)
        if out.exists():
            out.unlink()
        shutil.move(str(built), str(out))
        built_sizes = Path(str(built) + ".sizes.json")
        if built_sizes.exists():
            sizes_out = Path(str(out) + ".sizes.json")
            if sizes_out.exists():
                sizes_out.unlink()
            shutil.move(str(built_sizes), str(sizes_out))
        if _dbcache is not None:
            try:
                _dbcache.save_sample(_ctask, sf, out_name, ratio, minr, maxr, out)
                print(f"[duckloop] cached sample {out_name} for future reuse")
            except Exception as e:
                print(f"[duckloop] sample-cache write failed ({e})")
        print(f"[duckloop] built sample via tasks/{task_name}/_sample_db.py "
              f"(ratio={ratio}, min_rows={minr}, max_rows={maxr}) -> "
              f"{out} (outside agent cwd)")
        return out

    # Two samples (small + larger tier): sf>=100, and wrap_pool_pertable at EVERY sf
    # (its con.loop runs small -> larger sample, con.execute small -> larger -> full).
    two_sample = (sf is not None and int(sf) >= 100) or variant == "wrap_pool_pertable"
    if two_sample:
        rl = ratio_large if ratio_large is not None else sample_ratio * 10
        ml = min_rows_large if min_rows_large is not None else min_rows * 10
        xl = max_rows_large if max_rows_large is not None else max_rows * 10

    if pertable_ratio:
        print(f"[duckloop] wrap_pool_pertable on {task_name!r}: staging the ORIGINAL "
              f"ratio samples + cached replicas (no per-table samples for this task)")
    if variant == "wrap_pool_pertable" and not pertable_ratio:
        # No building: the per-table flat-N samples are prebuilt + cached
        # (test_cte_sampling/build_pertable_sample.py). Place them under the names
        # the wrapper expects — pertable100k rep0 -> db.sample.duckdb (S1), rep1..4
        # -> db.sample.rep*.duckdb (S2..S5); pertable1m plain -> db.sample.large.duckdb
        # (L1), rep1..4 -> db.sample.large.rep*.duckdb (L2..L5) — plus their sidecars.
        # Same names at every sf (sf10 caches them too: 100k small, 1m large).
        if _dbcache is None:
            raise RuntimeError("wrap_pool_pertable needs tasks/_db_cache.py to locate "
                               "the cached pertable samples.")
        # Sampling-size ablation override: env DUCKLOOP_PERTABLE_SMALL / _LARGE pick
        # other cached tiers (e.g. 20k / 200k); default 100k small, 1m large.
        _ksmall = os.environ.get("DUCKLOOP_PERTABLE_SMALL", "100k")
        _klarge = os.environ.get("DUCKLOOP_PERTABLE_LARGE", "1m")
        if _mode == "v1":
            # v1: ONE sample -- the larger tier, under the small-sample names
            # (db.sample.duckdb + db.sample.rep*), so nothing reveals a smaller one.
            if not _dbcache.place_pertable_sample(_ctask, sf, _klarge,
                                                  sample_dir / "db.sample.duckdb"):
                raise FileNotFoundError(
                    f"no cached pertable{_klarge} primary (db.sample.pertable{_klarge}.duckdb) "
                    f"for task {_ctask!r} sf{sf}; build it with "
                    f"test_cte_sampling/build_pertable_sample.py.")
            _reps1 = _dbcache.place_pertable_replicas(
                _ctask, sf, _klarge, sample_dir, dst_prefix="db.sample.rep")
            print(f"[duckloop] wrap_pool_pertable v1: placed pertable{_klarge} primary + "
                  f"{len(_reps1)} replica(s) as the ONLY sample -> {sample_dir}")
        else:
            if not _dbcache.place_pertable_sample(_ctask, sf, _klarge,
                                                  sample_dir / "db.sample.large.duckdb"):
                raise FileNotFoundError(
                    f"no cached pertable{_klarge} primary (db.sample.pertable{_klarge}.duckdb) for "
                    f"task {_ctask!r} sf{sf}; build it with "
                    f"test_cte_sampling/build_pertable_sample.py.")
            if not _dbcache.place_pertable_sample(_ctask, sf, _ksmall,
                                                  sample_dir / "db.sample.duckdb"):
                raise FileNotFoundError(
                    f"no cached pertable{_ksmall} primary (db.sample.pertable{_ksmall}.duckdb) "
                    f"for task {_ctask!r} sf{sf}; build it with "
                    f"test_cte_sampling/build_pertable_sample.py.")
            _sreps = _dbcache.place_pertable_replicas(
                _ctask, sf, _ksmall, sample_dir, dst_prefix="db.sample.rep")
            _lreps = _dbcache.place_pertable_replicas(
                _ctask, sf, _klarge, sample_dir, dst_prefix="db.sample.large.rep")
            print(f"[duckloop] wrap_pool_pertable: placed pertable{_ksmall} primary + "
                  f"{len(_sreps)} replica(s) and pertable{_klarge} primary + {len(_lreps)} "
                  f"replica(s) -> {sample_dir}")
    elif _mode == "v1":
        # v1 on a ratio-sample task: ONE sample -- the larger ratio sample (+ its
        # cached replicas) under the small-sample names (db.sample.duckdb /
        # db.sample.rep*); the cache keys stay the larger sample's.
        print(f"[duckloop] v1: staging only the larger sample as db.sample.duckdb")
        _build_and_place("db.sample.large.duckdb", rl, ml, xl, dst_name="db.sample.duckdb")
        if _dbcache is not None:
            try:
                _reps1 = _dbcache.place_replicas(
                    _ctask, sf, "db.sample.large.duckdb", rl, ml, xl, sample_dir,
                    dst_prefix="db.sample.rep")
                print(f"[duckloop] v1: staged {len(_reps1)} replicate sample(s) "
                      f"for cross-sample stddev -> {sample_dir}")
            except Exception as e:
                print(f"[duckloop] v1 replica staging skipped ({e})")
    else:
        if two_sample:
            print(f"[duckloop] sf={sf}: building two samples (larger first)")
            _build_and_place("db.sample.large.duckdb", rl, ml, xl)
        _build_and_place("db.sample.duckdb", sample_ratio, min_rows, max_rows)

        # wrap_pool stddev feature: stage the REPLICATE small samples (built with the
        # same method+params, differing only by the random draw; see
        # parallel_vms/make_var_samples.py) beside the primary so the wrapper can
        # report the result's standard deviation across samples before the
        # small-sample-pass proceed prompt. Only for wrap_pool, and only when reps for
        # THIS sample's exact params are cached (else a silent no-op — the wrapper
        # stays dormant). Copied read-only; the cache is never modified.
        if variant in ("wrap_pool", "wrap_pool_pertable") and _dbcache is not None:
            try:
                _reps = _dbcache.place_replicas(
                    _ctask, sf, "db.sample.duckdb",
                    sample_ratio, min_rows, max_rows, sample_dir)
                if _reps:
                    print(f"[duckloop] staged {len(_reps)} replicate small sample(s) "
                          f"for cross-sample stddev -> {sample_dir}")
            except Exception as e:
                print(f"[duckloop] replica staging skipped ({e})")

        # wrap_pool stddev feature (larger-sample pass, sf>=100 only): stage the
        # REPLICATE LARGER samples as db.sample.large.rep*.duckdb so the wrapper can
        # report the result's stddev across larger samples on the larger-sample pass.
        # No-op when reps for the large params aren't cached; cache never modified.
        if (variant in ("wrap_pool", "wrap_pool_pertable") and _dbcache is not None
                and two_sample):
            try:
                _lreps = _dbcache.place_replicas(
                    _ctask, sf, "db.sample.large.duckdb",
                    rl, ml, xl, sample_dir, dst_prefix="db.sample.large.rep")
                if _lreps:
                    print(f"[duckloop] staged {len(_lreps)} replicate LARGER sample(s) "
                          f"for cross-sample stddev -> {sample_dir}")
            except Exception as e:
                print(f"[duckloop] large-replica staging skipped ({e})")

    # 4. Append the README to work/task.md — the three-tier (large) manual for
    #    the two-sample sf>=100 layout, else the two-tier (small) manual.
    task_md = work / "task.md"
    if not task_md.is_file():
        raise FileNotFoundError(f"{task_md} not found; cannot append the duckloop README")
    if _noloop:
        # No-loop manual (never mentions con.loop). No fallback: a README that
        # documents con.loop would silently break the ablation.
        readme_path = _WRAP_POOL_LARGE_NEWPROMPT_NOLOOP if _noloop_new else _WRAP_POOL_LARGE_NOLOOP
        if not readme_path.is_file():
            raise FileNotFoundError(f"{readme_path} not found (needed by the noloop variant)")
    elif _noprefix:
        # No-prefix manual (never mentions the prefix parameter). Only the large
        # (sf>=100) no-prefix README exists; fall back to the base READMEs if absent.
        readme_path = _WRAP_POOL_LARGE_NOPREFIX
        if not readme_path.is_file():
            readme_path = _WRAP_POOL_README_LARGE if two_sample else _WRAP_POOL_README_SMALL
        if not readme_path.is_file():
            readme_path = _WRAP_README_LARGE if two_sample else _WRAP_README_SMALL
    elif _mode:
        # Loop-mode manual (wrap_pool_large_newprompt.md, the R-prompt README,
        # edited for the mode). No fallback; it wins over DUCKLOOP_README.
        readme_path = _LOOP_MODE_README[_mode]
        if os.environ.get("DUCKLOOP_README"):
            print(f"[duckloop] loop mode {_mode}: ignoring DUCKLOOP_README="
                  f"{os.environ['DUCKLOOP_README']} (the mode ships its own README)")
        if not readme_path.is_file():
            raise FileNotFoundError(f"{readme_path} not found (needed by loop mode {_mode})")
    elif variant == "wrap_pool_pertable" and os.environ.get("DUCKLOOP_README"):
        # README override (env DUCKLOOP_README = a file name in duckloop_readmes/),
        # e.g. wrap_pool_large_newprompt_gemini.md. No fallback: a missing file is an error.
        readme_path = REPO_ROOT / "duckloop_readmes" / os.environ["DUCKLOOP_README"]
        if not readme_path.is_file():
            raise FileNotFoundError(f"DUCKLOOP_README: {readme_path} not found")
    elif variant == "wrap_pool_pertable":
        # Prefer the variant's own README; fall back to wrap_pool's, then wrap's.
        readme_path = _WRAP_POOL_PERTABLE_README_LARGE if two_sample else _WRAP_POOL_PERTABLE_README_SMALL
        if not readme_path.is_file():
            readme_path = _WRAP_POOL_README_LARGE if two_sample else _WRAP_POOL_README_SMALL
        if not readme_path.is_file():
            readme_path = _WRAP_README_LARGE if two_sample else _WRAP_README_SMALL
    elif variant == "wrap_pool":
        readme_path = _WRAP_POOL_README_LARGE if two_sample else _WRAP_POOL_README_SMALL
        if not readme_path.is_file():   # fall back to the wrap README if absent
            readme_path = _WRAP_README_LARGE if two_sample else _WRAP_README_SMALL
    else:
        readme_path = _WRAP_README_LARGE if two_sample else _WRAP_README_SMALL
    readme = readme_path.read_text()
    # Fill the human-facing "~N% of the full data" figures ({{sample_ratio}} for the
    # small sample, {{sample_ratio_large}} for the larger one) from the ACTUAL sample
    # ratios THIS run uses, so the README always matches the samples the agent gets
    # (e.g. trend_diagnosis's 0.3% small instead of a hardcoded 0.1%). The env vars
    # DUCKLOOP_SAMPLE_RATIO_PCT / DUCKLOOP_SAMPLE_RATIO_LARGE_PCT override if set.
    # Values are BARE numbers (the README templates carry the literal '%', e.g.
    # '~{{sample_ratio}}%') to match the existing wrap_small.md convention.
    # wrap_pool_pertable: the figures are the staged samples' ACTUAL size (S1 / L1
    # total rows over all tables vs the full data, from their .sizes.json
    # sidecars), as pgloop does -- not --sample-ratio, which per-table samples
    # don't follow.
    import os as _os

    def _actual_pct(name, ratio):
        sc = sample_dir / f"{name}.sizes.json"
        if variant == "wrap_pool_pertable" and sc.is_file():
            return _sample_pct_number(sc)
        if variant == "wrap_pool_pertable":
            print(f"[duckloop] WARNING: no {sc.name}; README uses the sampling ratio")
        return f"{ratio * 100:g}"

    # v1: db.sample.duckdb IS the larger sample (its ratio, for the fallback).
    _small_pct = (_os.environ.get("DUCKLOOP_SAMPLE_RATIO_PCT")
                  or _actual_pct("db.sample.duckdb", rl if _mode == "v1" else sample_ratio))
    readme = readme.replace("{{sample_ratio}}", _small_pct)
    _msg = f"small={_small_pct}%"
    if two_sample and _mode != "v1":
        _large_pct = (_os.environ.get("DUCKLOOP_SAMPLE_RATIO_LARGE_PCT")
                      or _actual_pct("db.sample.large.duckdb", rl))
        readme = readme.replace("{{sample_ratio_large}}", _large_pct)
        _msg += f", large={_large_pct}%"
    print(f"[duckloop] filled README ratio figures: {_msg}")
    if variant == "wrap_pool_pertable":
        # con.loop prefix sub-sample rows for this (task, sf), read by
        # wrap_agent_env -> DUCKLOOP_SUBSAMPLE (same table as pgloop).
        _sub = _loop_subsample(_ctask, sf)
        if _mode == "v1":       # the one sample is the larger tier: its sub-sample size
            _sub = (_sub[1], _sub[1])
        (folder / _SUBSAMPLE_MARKER).write_text(",".join(str(n) for n in _sub))
        print(f"[duckloop] con.loop sub-sample rows (small, large) = {_sub}")
    # Ship the README as a SEPARATE file (loop_augmented_duckdb.md) next to
    # task.md (the agent's cwd, work/), and append only the connector that points
    # to it — the README is no longer inlined into task.md.
    (task_md.parent / "loop_augmented_duckdb.md").write_text(readme)
    with open(task_md, "a") as f:
        f.write(f"\n\n---\n\n{connector}")
    print(f"[duckloop] wrote loop_augmented_duckdb.md (from {readme_path.name}) + connector -> {task_md}")


# ── wrap_pool_pertable_pg (PostgreSQL) ─────────────────────────────────────────
def _pg_connect(dbname, role, passfile, port=None):
    """An autocommit psycopg connection to a database on this worker's server
    (``port``: default the PG_STORAGE selection), as one of the agent roles
    (never an admin role)."""
    import psycopg
    return psycopg.connect(host=_PG_HOST, port=port or _pg_port(), user=role, dbname=dbname,
                           passfile=str(passfile), autocommit=True)


def _pg_vanilla_label(source):
    """The database comment the worker script puts on the vanilla copy."""
    return f"vanilla copy of {source}"


def _pg_tiers(ctask, sf):
    base = f"{ctask}_sf{sf}"
    return {"small": [f"{base}_s{i}" for i in range(1, 6)],
            "large": [f"{base}_l{i}" for i in range(1, 6)],
            "full": f"{base}_full"}


def _sample_pct_number(sidecar_path):
    """A sample's size as a share of the full data, by total rows over all tables
    (its ``.sizes.json`` sidecar), WITHOUT the ``%`` sign: ``"0.x"`` (one
    decimal) below 1%, else ``"x"``."""
    sc = json.loads(Path(sidecar_path).read_text())
    s = sum(int(v) for v in (sc.get("sample") or {}).values())
    f = sum(int(v) for v in (sc.get("full") or {}).values())
    pct = 100.0 * s / f
    return f"{pct:.1f}" if pct < 1 else f"{pct:.0f}"


def _pg_sample_pct(sidecar_path):
    """``_sample_pct_number`` with the ``%`` sign (the pgloop READMEs have none)."""
    return _sample_pct_number(sidecar_path) + "%"


def _task_row_cap(task_name):
    """Result-row display cap for con.loop / con.execute (top N rows shown; the
    rest is written to a CSV). 50 for habitual_returner_discovery +
    gender_spending_pattern(_hard, _a, _b), 100 else."""
    return 50 if task_name in (
        "habitual_returner_discovery", "habitual_returner_discovery_v2",
        "habitual_returner_discovery_v2_v1",
        "gender_spending_pattern_hard", "gender_spending_pattern",
        "gender_spending_pattern_a", "gender_spending_pattern_b",
        "gender_spending_pattern_c", "gender_spending_pattern_d") else 100


def _setup_pg_variant(folder: Path, *, sf, connector) -> None:
    """Prepare the ``wrap_pool_pertable_pg`` layout (same shape as ``wrap``)::

        <folder>/                 (NOT the agent's cwd)
          work/                   (the agent's cwd: task.md + task files; no DB file)
          pgloop/                 (the psycopg wrapper package, outside cwd)
          sitecustomize.py        (rebinds ``import psycopg`` to pgloop)
          .duckloop_backend.json  (tier databases, sidecars, app name)

    Nothing is copied or built: the tier databases are prebuilt on this worker
    and only CHECKED (read-only). The task's DuckDB full database, hardlinked
    into the folder by the task's setup(), is removed so the agent cannot read
    it. task.md is pointed at the PostgreSQL database."""
    _tn = resolve_task_name(folder)
    _ct = _DB_CACHE_ALIAS.get(_tn, _tn)
    if sf is None or (str(sf) not in _PG_SUBSAMPLE and (_ct, str(sf)) not in _PG_SUBSAMPLE_TASK):
        raise ValueError(f"wrap_pool_pertable_pg needs sf in {sorted(_PG_SUBSAMPLE)} or a "
                         f"(task, sf) entry in _PG_SUBSAMPLE_TASK (got {_ct!r}, {sf!r})")
    sf = str(sf)
    work = folder / "work"
    work.mkdir(parents=True, exist_ok=True)
    for entry in list(folder.iterdir()):
        if entry != work:
            shutil.move(str(entry), str(work / entry.name))
    db = work / "db.duckdb"
    if db.exists():
        db.unlink()      # a hardlink to the read-only cache; the cache is untouched
        print(f"[pgloop] removed {db} (the agent works on PostgreSQL only)")

    dst = folder / "pgloop"
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(_PGLOOP_DIR, dst, ignore=shutil.ignore_patterns(
        "__pycache__", "*.pyc", "sitecustomize.py"))
    shutil.copy2(_PGLOOP_DIR / "sitecustomize.py", folder / "sitecustomize.py")
    print(f"[pgloop] assembled pgloop package -> {dst} (outside agent cwd {work})")

    task_name = resolve_task_name(folder)
    ctask = _DB_CACHE_ALIAS.get(task_name, task_name)
    if (ctask, sf) in _PG_HDD_ONLY_TIERS and _pg_storage() != "hdd":
        raise ValueError(
            f"wrap_pool_pertable_pg: {ctask} sf{sf} tiers were rebuilt (100k/1m rows per "
            f"table) on the HDD cluster only; the {_pg_storage()} cluster still holds the "
            f"old 10k/100k samples. Run with --pg-storage hdd.")
    tiers = _pg_tiers(ctask, sf)
    names = tiers["small"] + tiers["large"] + [tiers["full"]]
    with _pg_connect("postgres", _PG_AGENT_ROLE, _PG_AGENT_PASSFILE) as c:
        have = {r[0] for r in c.execute(
            "SELECT datname FROM pg_database WHERE datname = ANY(%s)", [names]).fetchall()}
    missing = [n for n in names if n not in have]
    if missing:
        raise FileNotFoundError(
            f"wrap_pool_pertable_pg: missing PostgreSQL database(s) {missing}; build "
            f"them with parallel_vms/build_pg_cache.py --task {ctask} --sf {sf}.")
    sidecar_dir = _PG_CACHE_ROOT / ctask / f"sf{sf}"
    no_sc = [n for n in tiers["small"] + tiers["large"]
             if not (sidecar_dir / f"{n}.sizes.json").is_file()]
    if no_sc:
        raise FileNotFoundError(f"wrap_pool_pertable_pg: missing sidecar(s) in "
                                f"{sidecar_dir}: {no_sc}")
    import hashlib
    marker = {
        "backend": "pg", "variant": "wrap_pool_pertable_pg",
        "storage": _pg_storage(), "port": _pg_port(),
        "task": task_name, "ctask": ctask, "sf": sf, **tiers,
        "sidecar_dir": str(sidecar_dir),
        "subsample": list(_PG_SUBSAMPLE_TASK.get((ctask, sf)) or _PG_SUBSAMPLE[sf]),
        # application_name is cut at 63 chars: a short, unique, stable tag
        "appname": "duckloop:" + hashlib.sha1(folder.name.encode()).hexdigest()[:12],
    }
    (folder / _PG_MARKER).write_text(json.dumps(marker, indent=2))
    print(f"[pgloop] tiers checked on {_pg_storage()} (port {_pg_port()}): "
          f"{names[0]} .. {names[-1]} (sidecars {sidecar_dir})")

    task_md = work / "task.md"
    text = task_md.read_text()
    for old, new in _PG_DB_PHRASES:
        text = text.replace(old, new)
    if "duckdb" in text.lower():
        raise ValueError(f"wrap_pool_pertable_pg: {task_md} still mentions DuckDB "
                         f"after the PostgreSQL rewrite; add its phrasing to _PG_DB_PHRASES.")
    task_md.write_text(text)

    readme = _PGLOOP_README_LARGE.read_text()
    readme = (readme
              .replace("{{sample_ratio}}", _pg_sample_pct(sidecar_dir / f"{tiers['small'][0]}.sizes.json"))
              .replace("{{sample_ratio_large}}", _pg_sample_pct(sidecar_dir / f"{tiers['large'][0]}.sizes.json"))
              .replace("{{row_cap}}", str(_task_row_cap(task_name))))
    if "{{" in readme:
        raise ValueError(f"wrap_pool_pertable_pg: unfilled README placeholder in {_PGLOOP_README_LARGE}")
    (work / "loop_augmented_duckdb.md").write_text(readme)
    with open(task_md, "a") as f:
        f.write(f"\n\n---\n\n{connector}")
    print(f"[pgloop] wrote loop_augmented_duckdb.md (from {_PGLOOP_README_LARGE.name}) "
          f"+ connector -> {task_md}")


def _setup_pg_vanilla(folder: Path, *, sf) -> None:
    """Prepare a vanilla run on PostgreSQL (``--backend pg``), same layout as
    ``wrap_pool_pertable_pg`` minus pgloop::

        <folder>/                 (NOT the agent's cwd)
          work/                   (the agent's cwd: task.md + task files; no DB file)
          .duckloop_backend.json  (database, role, app name)

    The agent connects with the GENUINE psycopg to ``_PG_VANILLA_DB``: a private
    writable copy of the task's full database, made by the worker script before
    this run (so nothing is copied here). Setup only CHECKS that the copy exists,
    carries the label for this task's full database, and is owned by the
    vanilla role."""
    _tn = resolve_task_name(folder)
    _ct = _DB_CACHE_ALIAS.get(_tn, _tn)
    if sf is None or (str(sf) not in _PG_SUBSAMPLE and (_ct, str(sf)) not in _PG_SUBSAMPLE_TASK):
        raise ValueError(f"--backend pg needs sf in {sorted(_PG_SUBSAMPLE)} or a (task, sf) "
                         f"entry in _PG_SUBSAMPLE_TASK (got {_ct!r}, {sf!r})")
    sf = str(sf)
    work = folder / "work"
    work.mkdir(parents=True, exist_ok=True)
    for entry in list(folder.iterdir()):
        if entry != work:
            shutil.move(str(entry), str(work / entry.name))
    db = work / "db.duckdb"
    if db.exists():
        db.unlink()      # a hardlink to the read-only cache; the cache is untouched
        print(f"[pg] removed {db} (the agent works on PostgreSQL only)")

    task_name = resolve_task_name(folder)
    ctask = _DB_CACHE_ALIAS.get(task_name, task_name)
    source = _pg_tiers(ctask, sf)["full"]
    with _pg_connect(_PG_VANILLA_DB, _PG_VANILLA_ROLE, _PG_VANILLA_PASSFILE) as c:
        label = c.execute("SELECT shobj_description(oid, 'pg_database') FROM pg_database "
                          "WHERE datname = current_database()").fetchone()[0]
        not_owned = c.execute("SELECT count(*) FROM pg_tables WHERE schemaname = 'public' "
                              "AND tableowner <> current_user").fetchone()[0]
    if label != _pg_vanilla_label(source):
        raise RuntimeError(f"--backend pg: database {_PG_VANILLA_DB!r} is labelled {label!r}, "
                           f"expected {_pg_vanilla_label(source)!r} (the worker script makes it)")
    if not_owned:
        raise RuntimeError(f"--backend pg: {not_owned} table(s) in {_PG_VANILLA_DB!r} are "
                           f"not owned by {_PG_VANILLA_ROLE!r}")
    import hashlib
    marker = {
        "backend": "pg", "variant": _PG_VANILLA_VARIANT, "task": task_name,
        "storage": _pg_storage(), "port": _pg_port(),
        "ctask": ctask, "sf": sf, "dbname": _PG_VANILLA_DB, "source": source,
        "appname": "pgvanilla:" + hashlib.sha1(folder.name.encode()).hexdigest()[:12],
    }
    (folder / _PG_MARKER).write_text(json.dumps(marker, indent=2))
    print(f"[pg] vanilla copy checked on {_pg_storage()} (port {_pg_port()}): "
          f"{_PG_VANILLA_DB} ({_pg_vanilla_label(source)})")

    task_md = work / "task.md"
    text = task_md.read_text()
    for old, new in _PG_DB_PHRASES:
        text = text.replace(old, new)
    if "duckdb" in text.lower():
        raise ValueError(f"--backend pg: {task_md} still mentions DuckDB after the "
                         f"PostgreSQL rewrite; add its phrasing to _PG_DB_PHRASES.")
    task_md.write_text(text)


def _drop_os_cache() -> None:
    """Start every agent with a cold OS page cache: setup may have just copied
    the database (vanilla) or the samples (duckloop), leaving them cached.
    ``sync`` first (drop_caches only drops clean pages). Needs passwordless sudo
    (the workers); elsewhere it warns and the run continues."""
    t0 = time.time()
    try:
        subprocess.run(["sync"], check=True)
        subprocess.run(["sudo", "-n", "tee", "/proc/sys/vm/drop_caches"], input=b"3",
                       stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, check=True)
        print(f"[run] dropped the OS page cache ({time.time() - t0:.1f}s)")
    except Exception as e:
        print(f"[warn] could not drop the OS page cache ({type(e).__name__}: {e}); "
              f"the agent may start with a warm cache")


def _pg_marker(folder):
    p = Path(folder) / _PG_MARKER
    return json.loads(p.read_text()) if p.is_file() else None


def _pg_agent_env(parent, marker) -> dict:
    """The agent env of a PostgreSQL run. Vanilla: libpq settings for the
    ``vanilla`` role and its copy (genuine psycopg). ``wrap_pool_pertable_pg``:
    pgloop on PYTHONPATH, libpq settings for the ``duckloop`` role, and the tier
    databases."""
    if marker["variant"] == _PG_VANILLA_VARIANT:
        return {
            "PGHOST": _PG_HOST, "PGPORT": str(_pg_port(marker)),
            "PGUSER": _PG_VANILLA_ROLE, "PGPASSFILE": str(_PG_VANILLA_PASSFILE),
            "PGDATABASE": marker["dbname"], "PGAPPNAME": marker["appname"],
        }
    env = {
        "PYTHONPATH": str(parent),
        "PGHOST": _PG_HOST, "PGPORT": str(_pg_port(marker)),
        "PGUSER": _PG_AGENT_ROLE, "PGPASSFILE": str(_PG_AGENT_PASSFILE),
        "PGAPPNAME": marker["appname"],
        "DUCKLOOP_PG_SMALL": ",".join(marker["small"]),
        "DUCKLOOP_PG_LARGE": ",".join(marker["large"]),
        "DUCKLOOP_PG_FULL": marker["full"],
        "DUCKLOOP_PG_SIDECAR_DIR": marker["sidecar_dir"],
        "DUCKLOOP_PG_SUBSAMPLE": ",".join(str(n) for n in marker["subsample"]),
        "DUCKLOOP_ROW_CAP": str(_task_row_cap(marker["task"])),
        "DUCKLOOP_LOG": str(parent / "work" / ".loop_events.jsonl"),
        "TIKTOKEN_CACHE_DIR": str(_TIKTOKEN_CACHE_DIR),
    }
    _prewarm_tiktoken_cache(_TIKTOKEN_CACHE_DIR)
    return env


def adapt_agent_prompt(folder, prompt: str) -> str:
    """The shared AGENT_PROMPT tells the agent to set DuckDB's memory_limit; a
    PostgreSQL run (vanilla or ``wrap_pool_pertable_pg``) names PostgreSQL's
    usual per-session settings instead. Unchanged for every other run."""
    if _pg_marker(Path(folder).resolve()) is None:
        return prompt
    old = "set DuckDB's memory_limit in your DuckDB calls"
    if old not in prompt:
        raise ValueError("adapt_agent_prompt: the DuckDB memory note was not found")
    return prompt.replace(old, "set work_mem and max_parallel_workers_per_gather in "
                               "your PostgreSQL sessions")


def pg_cleanup(folder) -> None:
    """After a PostgreSQL run: terminate the trial's backends (they are children
    of the postmaster, not of the agent, so a killed agent leaves its queries
    running) and, for ``wrap_pool_pertable_pg``, drop scratch schemas left by a
    killed process. Runs as the trial's own role (a role may end its own
    backends and drop its own schemas). The vanilla copy itself is dropped by
    the worker script. No-op for other runs; best-effort, never fatal."""
    marker = _pg_marker(Path(folder).resolve())
    if marker is None:
        return
    vanilla = marker["variant"] == _PG_VANILLA_VARIANT
    role, passfile = ((_PG_VANILLA_ROLE, _PG_VANILLA_PASSFILE) if vanilla
                      else (_PG_AGENT_ROLE, _PG_AGENT_PASSFILE))
    try:
        with _pg_connect(marker["dbname"] if vanilla else "postgres", role, passfile,
                         _pg_port(marker)) as c:
            n = c.execute("SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity "
                          "WHERE application_name = %s AND pid <> pg_backend_pid()",
                          [marker["appname"]]).fetchone()[0]
        print(f"[pg] terminated {n} PostgreSQL backend(s) of this trial")
        if vanilla:
            return
        for db in (marker["small"][0], marker["large"][0], marker["full"]):
            with _pg_connect(db, role, passfile, _pg_port(marker)) as c:
                live = {r[0] for r in c.execute("SELECT pid FROM pg_stat_activity").fetchall()}
                for (nm,) in c.execute(
                        "SELECT nspname FROM pg_namespace "
                        "WHERE nspname LIKE 'duckloop\\_scratch\\_%'").fetchall():
                    pid = nm.split("_")[2]
                    if pid.isdigit() and int(pid) not in live:
                        c.execute(f'DROP SCHEMA IF EXISTS "{nm}" CASCADE')
                        print(f"[pgloop] dropped leftover scratch schema {db}.{nm}")
    except Exception as e:
        print(f"[pgloop] cleanup skipped ({type(e).__name__}: {e})")


def _is_wrap_layout(folder) -> bool:
    """True if ``folder`` is a prepared ``wrap`` layout (agent cwd is ``work/``,
    artifacts in the parent). Detected structurally — the ``work/`` subdir plus
    the ``sitecustomize.py`` shim — so callers work whether or not ``--duckloop``
    was passed (``run_task`` prepares the folder, then launches the runner
    WITHOUT ``--duckloop``)."""
    folder = Path(folder)
    return (folder / "work").is_dir() and (folder / "sitecustomize.py").is_file()


def duckloop_paths(folder, variant=None):
    """``(agent_cwd, artifact_dir)`` for a run. The ``wrap`` variant runs the
    agent in a ``work/`` subdir while keeping generated artifacts (sample,
    duckloop, traces, logs) in the parent; every other variant / vanilla uses
    the folder as both."""
    folder = Path(folder).resolve()
    if (variant in ("wrap", "wrap_pool") or _is_wrap_layout(folder)
            or (folder / _PG_MARKER).is_file()):
        return folder / "work", folder
    return folder, folder


# Persistent tiktoken cache, shared across all trials and OUTSIDE the agent's
# work/ sandbox. The wrap display layer (`_count_tokens`, o200k_base) annotates
# CSV dumps with token counts; tiktoken otherwise caches the ~4MB vocab under
# <tempdir>/data-gym-cache, which codex's workspace-write sandbox redirects INTO
# work/ (cluttering `rg --files` and re-downloading + re-archiving per trial).
# Pointing TIKTOKEN_CACHE_DIR here fixes both — but the sandboxed agent can only
# WRITE work/, so the harness must PRE-POPULATE this (readable) dir up front.
_TIKTOKEN_CACHE_DIR = Path.home() / ".cache" / "duckloop_tiktoken"


def _prewarm_tiktoken_cache(cache_dir: Path) -> None:
    """Ensure the o200k_base vocab is present in ``cache_dir`` (best-effort, run
    by the NON-sandboxed harness). Idempotent: tiktoken skips the download when
    the file already exists. On any failure the agent's ``_count_tokens`` falls
    back to a chars/4 estimate, so this never blocks a run."""
    try:
        cache_dir.mkdir(parents=True, exist_ok=True)
        prev = os.environ.get("TIKTOKEN_CACHE_DIR")
        os.environ["TIKTOKEN_CACHE_DIR"] = str(cache_dir)
        try:
            import tiktoken
            tiktoken.get_encoding("o200k_base")
        finally:
            if prev is None:
                os.environ.pop("TIKTOKEN_CACHE_DIR", None)
            else:
                os.environ["TIKTOKEN_CACHE_DIR"] = prev
    except Exception:
        pass


def duckloop_agent_env(folder, variant=None) -> dict:
    """Extra environment variables the agent process needs for the ``wrap``
    layout: the parent ``folder`` (holding ``duckloop/`` + ``sitecustomize.py``)
    goes on ``PYTHONPATH`` so the ``duckdb`` shim runs at interpreter startup,
    and the sample DB / timing log are pointed OUTSIDE the agent's ``work/`` cwd.
    Detected from either ``variant == "wrap"`` or the folder layout, so it works
    whether or not ``--duckloop`` was passed. Returns ``{}`` otherwise. The
    caller merges this over the agent process's environment (prepending to any
    existing ``PYTHONPATH``)."""
    parent = Path(folder).resolve()
    marker = _pg_marker(parent)
    if marker is not None:
        return _pg_agent_env(parent, marker)
    if variant in ("wrap", "wrap_pool") or _is_wrap_layout(parent):
        # wrap_pool keeps its sample(s) in a writable work/.sample/ subdir (see
        # _setup_wrap_variant); wrap keeps them at <folder> root. Follow wherever
        # the sample actually is, so this is correct even on a --duckloop-less
        # re-run (variant=None) over an already-built layout.
        sample_dir = parent / "work" / ".sample"
        if not (sample_dir / "db.sample.duckdb").is_file():
            sample_dir = parent
        _row_cap = _task_row_cap(resolve_task_name(parent))
        env = {
            "PYTHONPATH": str(parent),
            "DUCKLOOP_SAMPLE_DB": str(sample_dir / "db.sample.duckdb"),
            "DUCKLOOP_ROW_CAP": str(_row_cap),
            # The agent runs sandboxed to work/ (workspace-write): it can ONLY
            # write there. Point the loop-event log at a writable, hidden,
            # neutrally-named file inside work/ (no "duckloop" in the name);
            # the archive step folds it into <parent>/duckloop_events.jsonl and
            # deletes it, keeping the archived work/ clean. Pointing it at the
            # parent (outside the sandbox) silently drops every event.
            "DUCKLOOP_LOG": str(parent / "work" / ".loop_events.jsonl"),
            # Persistent, pre-populated tiktoken cache OUTSIDE work/ (readable by
            # the sandbox) so the token-count annotations don't re-download the
            # ~4MB vocab into every trial's work/ (see _prewarm_tiktoken_cache).
            "TIKTOKEN_CACHE_DIR": str(_TIKTOKEN_CACHE_DIR),
        }
        _prewarm_tiktoken_cache(_TIKTOKEN_CACHE_DIR)
        # sf>=100 two-sample layout: point the wrapper at the larger sample too,
        # which switches con.execute / con.loop into the three-tier flow.
        large = sample_dir / "db.sample.large.duckdb"
        if large.is_file():
            env["DUCKLOOP_SAMPLE_DB_LARGE"] = str(large)
        # wrap_pool stddev: point the wrapper at the staged replicate small
        # samples (db.sample.rep*.duckdb), if any were staged for this trial.
        reps = sorted(sample_dir.glob("db.sample.rep*.duckdb"))
        if reps:
            env["DUCKLOOP_SAMPLE_DB_REPLICAS"] = os.pathsep.join(str(p) for p in reps)
        # larger-sample replicas (sf>=100) for the larger-sample-pass stddev.
        lreps = sorted(sample_dir.glob("db.sample.large.rep*.duckdb"))
        if lreps:
            env["DUCKLOOP_SAMPLE_DB_LARGE_REPLICAS"] = os.pathsep.join(str(p) for p in lreps)
        # wrap_pool_pertable: con.loop prefix sub-sample rows (small, large).
        sub = parent / _SUBSAMPLE_MARKER
        if sub.is_file():
            env["DUCKLOOP_SUBSAMPLE"] = sub.read_text().strip()
        return env
    return {}


def fold_wrap_loop_events(folder) -> None:
    """Fold the wrap layout's agent-written loop-event log
    (``work/.loop_events.jsonl``, the only place the sandboxed agent could write)
    into ``<folder>/duckloop_events.jsonl`` — which already holds the harness's
    sample-build events — then delete the work/ copy so the final log has BOTH
    and the archived work/ stays clean. No-op when the file isn't present (e.g.
    non-wrap runs, or a run with no con.loop calls)."""
    folder = Path(folder).resolve()
    src = folder / "work" / ".loop_events.jsonl"
    if not src.is_file():
        return
    dest = folder / "duckloop_events.jsonl"
    try:
        with open(dest, "a") as out, open(src) as f:
            out.write(f.read())
        src.unlink()
    except OSError:
        pass


def _archive_project_dir(project_dir: Path):
    archive_dir = PROJECTS_DIR / "archive"
    archive_dir.mkdir(parents=True, exist_ok=True)
    dst = archive_dir / project_dir.name
    shutil.move(str(project_dir), str(dst))
    print(f"[archive] {project_dir.name} -> {dst}")


# ── cmpr_budg time limits ──────────────────────────────────────────────────────
# For the ``cmpr_budg`` vanilla prompt, the task.md carries a ``{{time_limit}}``
# placeholder that must be filled with a hard wall-clock budget. The budget
# depends on the task, the scale factor, and the agent. Keyed by
# (task_name, sf, agent); any combination NOT listed here is unsupported and
# the run aborts. Add entries as more (task, sf, agent) budgets are calibrated.
_CMPR_BUDG_TIME_LIMITS = {
}

# correlated_pairs and trend_diagnosis are calibrated per (agent, model, sf):
# only the codex gpt-5.5 agent is supported, with a per-scale-factor budget. Any
# other agent/model — or an sf not listed here — is unsupported and the run aborts.
_CORRELATED_PAIRS_CODEX_GPT55_LIMITS = {
    "1":   "5 minutes",
    "10":  "10 minutes",
    "100": "15 minutes",
}

_TREND_DIAGNOSIS_CODEX_GPT55_LIMITS = {
    "1":   "3 minutes",
    "10":  "8 minutes",
    "100": "20 minutes",
}

_VIEW_REVERSE_ENGINEERING_CODEX_GPT55_LIMITS = {
    "1":   "12 minutes",
    "10":  "12 minutes",
    "100": "25 minutes",
}

_FD_HARD_CODEX_GPT55_LIMITS = {
    "1":   "20 minutes",
    "10":  "25 minutes",
    "100": "1 hour",
}

_GENDER_SPENDING_PATTERN_3_CODEX_GPT55_LIMITS = {
    "1":   "7 minutes",
    "10":  "20 minutes",
    "100": "1 hour",
}

_HABITUAL_RETURNER_DISCOVERY_CODEX_GPT55_LIMITS = {
    "1":   "10 minutes",
    "10":  "18 minutes",
    "100": "30 minutes",
}

_GENDER_SPENDING_PATTERN_CODEX_GPT55_LIMITS = {
    "1":   "9 minutes",
    "10":  "17 minutes",
    "100": "28 minutes",
}

# Tasks whose synthesized full DB + samples are byte-identical to another task's
# (same synthesis + sampler), so they SHARE that task's db_cache (full + samples)
# instead of rebuilding. Keyed name -> shared-cache task name.
_DB_CACHE_ALIAS = {
    "gender_spending_pattern_hard": "gender_spending_pattern_3",
}

_CUST_FULFILLMENT_ANALYSIS_CODEX_GPT55_LIMITS = {
    "10":  "15 minutes",
}


def _resolve_cmpr_budg_time_limit(task_name: str, sf: str, agent: str, model: str):
    """Look up the cmpr_budg time limit, or None if the combo is unsupported."""
    if task_name in ("correlated_pairs", "correlated_pairs_v1", "correlated_pairs_v2"):
        if agent == "codex" and model == "gpt-5.5":
            return _CORRELATED_PAIRS_CODEX_GPT55_LIMITS.get(str(sf))
        return None
    if task_name in ("trend_diagnosis", "trend_diagnosis_hard", "trend_diagnosis_v2", "trend_diagnosis_a",
                     "trend_diagnosis_a_c"):
        if agent == "codex" and model == "gpt-5.5":
            return _TREND_DIAGNOSIS_CODEX_GPT55_LIMITS.get(str(sf))
        return None
    if task_name == "view_reverse_engineering":
        if agent == "codex" and model == "gpt-5.5":
            return _VIEW_REVERSE_ENGINEERING_CODEX_GPT55_LIMITS.get(str(sf))
        return None
    if task_name in ("fd_hard", "fd_hard_a", "fd_hard_b", "fd_hard_c"):
        if agent == "codex" and model in ("gpt-5.5", "gpt-5.6-sol"):
            return _FD_HARD_CODEX_GPT55_LIMITS.get(str(sf))
        return None
    if task_name == "gender_spending_pattern_hard":
        if agent == "codex" and model in ("gpt-5.5", "gpt-5.6-sol"):
            return _GENDER_SPENDING_PATTERN_3_CODEX_GPT55_LIMITS.get(str(sf))
        return None
    if task_name in ("habitual_returner_discovery", "habitual_returner_discovery_v2",
                     "habitual_returner_discovery_v2_v1"):
        if agent == "codex" and model in ("gpt-5.5", "gpt-5.6-sol"):
            return _HABITUAL_RETURNER_DISCOVERY_CODEX_GPT55_LIMITS.get(str(sf))
        return None
    # gender_spending_pattern_a / _b / _c / _d share gsp's limits (clean complexity ablation, 2026-10-12..14).
    if task_name in ("gender_spending_pattern", "gender_spending_pattern_a",
                     "gender_spending_pattern_b", "gender_spending_pattern_c",
                     "gender_spending_pattern_d"):
        if agent == "codex" and model in ("gpt-5.5", "gpt-5.6-sol"):
            return _GENDER_SPENDING_PATTERN_CODEX_GPT55_LIMITS.get(str(sf))
        return None
    if task_name == "cust_fulfillment_analysis":
        if agent == "codex" and model == "gpt-5.5":
            return _CUST_FULFILLMENT_ANALYSIS_CODEX_GPT55_LIMITS.get(str(sf))
        return None
    return _CMPR_BUDG_TIME_LIMITS.get((task_name, str(sf), agent))


# ── public entry point ─────────────────────────────────────────────────────────

def run_task(
    task_name: str,
    setup_fn: Callable[..., None],
    valid_modes: list[str],
    result_files: list[str],
    prompt: str = _PROMPT_DEFAULT,
    description: str = "",
):
    """
    Parse CLI arguments, create the project directory, run Claude Code, and
    save traces + result files.

    Parameters
    ----------
    task_name    : Used for the project folder name and the results path.
    setup_fn     : Called as setup_fn(project_dir, mode, sf, vanilla_prompt)
                   or, if the function accepts a 5th parameter,
                   setup_fn(project_dir, mode, sf, vanilla_prompt, time_limit).
                   Must populate project_dir with db.duckdb, task.md, and any
                   other assets.  ``vanilla_prompt`` is the --vanilla-prompt
                   choice (selects the task_vanilla_<type>.md variant).
                   ``time_limit`` is the resolved cmpr_budg budget string (e.g.
                   "1 hour") to fill into task.md's {{time_limit}} placeholder;
                   it is None for every variant other than cmpr_budg.
    valid_modes  : Allowed values for --mode.
    result_files : File names (relative to project_dir) to copy into the
                   results directory after the run.
    prompt       : Initial prompt sent to Claude Code.
    description  : Optional argparse description string.
    """
    parser = argparse.ArgumentParser(
        description=description,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--mode", required=True, choices=valid_modes)
    parser.add_argument("--sf", required=True,
                        help="TPC-DS scale factor (e.g. 1, 10)")
    parser.add_argument("--model", default="sonnet",
                        help="Agent model slug (e.g. sonnet/opus/claude-opus-4-7 for "
                             "claude; gpt-5.5 for codex)")
    parser.add_argument("--agent", default="claude", choices=["claude", "codex"],
                        help="Which agent to run. 'claude' uses the OTLP+results pipeline "
                             "here; 'codex' delegates the run to run_codex.py (live stream "
                             "+ native rollout + trials/projects archive) after the shared "
                             "task setup. Both use the SAME setup and CLI args; the "
                             "Claude-only --bash-*-timeout-ms is ignored by codex.")
    parser.add_argument("--run_id", default=None,
                        help="Run ID for the output path (required in non-interactive mode)")
    parser.add_argument("--interactive", action="store_true",
                        help="Set up the project and print the launch command; do not run Claude")

    # ── vanilla prompt variant (only relevant when --mode vanilla) ────────────
    # Selects which task_vanilla_<type>.md the task ships as task.md:
    #   cmpr       → comprehensive-exploration prompt only
    #   cmpr_eff   → comprehensive + the "Efficient Sweep Implementation" section
    #   cmpr_budg  → cmpr_eff but with a hard {{time_limit}} budget filled in
    #                from _CMPR_BUDG_TIME_LIMITS[(task, sf, agent)]
    #   cmpr_budg_v1 → cmpr_budg + a "Hints" section (tasks that ship
    #                task_vanilla_cmpr_budg_v1.md); same time budget handling
    # Ignored for non-vanilla modes (which ship their own task.md).
    parser.add_argument(
        "--vanilla-prompt", default="cmpr_eff",
        choices=["cmpr", "cmpr_eff", "cmpr_budg", "cmpr_budg_v1"],
        help="Vanilla task prompt variant (--mode vanilla only): cmpr "
             "(comprehensive only), cmpr_eff (comprehensive + efficient "
             "sweep section), or cmpr_budg (cmpr_eff with a hard time-limit "
             "budget). Default cmpr_eff. cmpr_budg needs a time budget from "
             "--time-limit, or a (task, sf, agent) entry in _CMPR_BUDG_TIME_LIMITS.",
    )

    # ── cmpr_budg time budget ─────────────────────────────────────────────────
    # Filled into task.md's {{time_limit}} placeholder. When given it OVERRIDES
    # the per-(task, sf, agent) default in _CMPR_BUDG_TIME_LIMITS, so the budget
    # can be set per run on the CLI (e.g. run_experiments_all.sh). Only
    # meaningful with --vanilla-prompt cmpr_budg.
    parser.add_argument(
        "--time-limit", default=None, metavar="DURATION",
        help="cmpr_budg time budget as a free-form duration string (e.g. "
             "'5 minutes', '45 minutes', '2 hours'), filled verbatim into "
             "task.md's {{time_limit}}. OVERRIDES the per-(task, sf) default; omit "
             "to use that default. --vanilla-prompt cmpr_budg only.",
    )

    # ── Bash timeout / foreground→background threshold ────────────────────────
    # Both are injected into the project's .claude/settings.json ``env``. A
    # foreground command is moved to background (in ``claude -p`` mode) when it
    # reaches its effective timeout. DEFAULT is the deadline used when the model
    # passes no ``timeout``; MAX is the ceiling on a model-requested ``timeout``.
    # Set both to the same value for a single hard threshold. Omit either to let
    # Claude Code use its built-in default (DEFAULT=120000, MAX=600000).
    parser.add_argument("--bash-default-timeout-ms", type=int, default=None,
                        help="BASH_DEFAULT_TIMEOUT_MS: default per-command "
                             "timeout / fg→bg push threshold in ms "
                             "(Claude Code default 120000). Omit to leave unset.")
    parser.add_argument("--bash-max-timeout-ms", type=int, default=None,
                        help="BASH_MAX_TIMEOUT_MS: ceiling on a model-requested "
                             "per-command timeout in ms (Claude Code default "
                             "600000). Omit to leave unset.")

    # ── duckloop variant flags (only relevant when --mode duckloop) ───────────
    # Omitting a flag keeps that axis at the dumb default.
    parser.add_argument(
        "--materialize", default=None,
        choices=list(_DUCKLOOP_AXES["materialize"]["variances"].keys()),
        help="Materialization variant (--mode duckloop only). Omit for no materialization.",
    )
    parser.add_argument(
        "--parallel", default=None,
        choices=list(_DUCKLOOP_AXES["parallel"]["variances"].keys()),
        help="Parallelism variant (--mode duckloop only). Omit for no parallelism.",
    )
    parser.add_argument(
        "--sample", default=None,
        choices=list(_DUCKLOOP_AXES["sample"]["variances"].keys()),
        help="Sampling variant (--mode duckloop only). Omit for no sampling.",
    )
    parser.add_argument(
        "--trim", default=None,
        choices=list(_DUCKLOOP_AXES["trim"]["variances"].keys()),
        help="Trim variant (--mode duckloop only). Omit for no trimming. "
             "Exposes top_k / order_by on loop(); supersedes --sample "
             "(both replace run_passes, and trim is applied last).",
    )
    parser.add_argument(
        "--primitives", nargs="*", default=[],
        choices=list(_DUCKLOOP_PRIMITIVES.keys()),
        metavar="PRIMITIVE",
        help=("High-level primitive subpackages to ship (--mode duckloop "
              "only). None are currently available; low-level ``loop`` is "
              "the default."),
    )

    # Standalone duckloop variant (--duckloop mat_para_sample_trim) + its
    # sampling knobs. Orthogonal to the --mode duckloop axis flags: it ships a
    # self-contained variant package and builds its up-front sample database.
    add_duckloop_args(parser)

    # Database engine of a plain vanilla run. ``pg``: the agent works on a
    # private writable PostgreSQL copy of the full database (``_PG_VANILLA_DB``),
    # which the worker script makes before the run (see _setup_pg_vanilla). The
    # pgloop variant (--duckloop wrap_pool_pertable_pg) selects PostgreSQL by
    # itself and leaves this at the default.
    parser.add_argument("--backend", default="duckdb", choices=["duckdb", "pg"],
                        help="Database engine for a plain --mode vanilla run "
                             "(default duckdb).")
    # PostgreSQL storage (vanilla --backend pg and --duckloop wrap_pool_pertable_pg):
    # ssd = cluster 16/main (port 5432), hdd = cluster 16/hdd (port 5433, boot disk).
    parser.add_argument("--pg-storage", default=None, choices=sorted(_PG_STORAGE_PORTS),
                        help="PostgreSQL copy to use (default: $PG_STORAGE, else ssd).")

    args = parser.parse_args()
    if args.pg_storage is not None:
        os.environ[_PG_STORAGE_ENV] = args.pg_storage
    _pg_storage()  # validate PG_STORAGE early
    if args.backend == "pg" and (args.mode != "vanilla" or args.duckloop):
        parser.error("--backend pg is only valid with --mode vanilla and no --duckloop "
                     "(use --duckloop wrap_pool_pertable_pg for pgloop)")

    # Sanity: variant + primitive flags only apply when --mode duckloop.
    # Reject combos like ``--mode vanilla --materialize temp_table`` so a
    # typo can't be silently ignored.
    if args.mode != "duckloop" and (
        args.materialize or args.parallel or args.sample or args.trim or args.primitives
    ):
        parser.error(
            "--materialize / --parallel / --sample / --trim / --primitives are "
            "only valid with --mode duckloop"
        )

    # Sanity: the standalone --duckloop variant ships its own duckloop/ package,
    # so it must not be combined with the axis-based --mode duckloop builder
    # (they would both write duckloop/). Use --mode vanilla with --duckloop.
    if args.duckloop and args.mode == "duckloop":
        parser.error(
            "--duckloop <variant> (standalone) cannot be combined with "
            "--mode duckloop (the axis builder); use --mode vanilla."
        )

    # Sanity: --time-limit only applies to the cmpr_budg vanilla prompt.
    if args.time_limit is not None and not (
        args.mode == "vanilla" and args.vanilla_prompt in ("cmpr_budg", "cmpr_budg_v1")
    ):
        parser.error("--time-limit is only valid with --mode vanilla --vanilla-prompt cmpr_budg")

    # Sanity: reject non-positive timeouts and warn on an ineffective ceiling.
    # Claude Code computes the effective max as max(BASH_MAX, BASH_DEFAULT), so
    # a MAX below DEFAULT is silently raised to DEFAULT — flag it rather than
    # let it confuse experiments.
    for flag, val in (("--bash-default-timeout-ms", args.bash_default_timeout_ms),
                      ("--bash-max-timeout-ms",     args.bash_max_timeout_ms)):
        if val is not None and val <= 0:
            parser.error(f"{flag} must be a positive integer (ms)")
    if (
        args.bash_default_timeout_ms is not None
        and args.bash_max_timeout_ms is not None
        and args.bash_max_timeout_ms < args.bash_default_timeout_ms
    ):
        print(
            f"[warn] --bash-max-timeout-ms ({args.bash_max_timeout_ms}) is below "
            f"--bash-default-timeout-ms ({args.bash_default_timeout_ms}); Claude "
            f"Code will raise the effective max to the default."
        )

    # Resolve the cmpr_budg time budget (filled into task.md's {{time_limit}}).
    # Only for --mode vanilla --vanilla-prompt cmpr_budg. The --time-limit CLI
    # choice wins; otherwise fall back to the per-(task, sf, agent) default.
    time_limit = None
    if args.mode == "vanilla" and args.vanilla_prompt in ("cmpr_budg", "cmpr_budg_v1"):
        time_limit = args.time_limit or _resolve_cmpr_budg_time_limit(
            task_name, args.sf, args.agent, args.model
        )
        if time_limit is None:
            supported = ", ".join(
                f"{t}/sf{s}/{a}" for (t, s, a) in sorted(_CMPR_BUDG_TIME_LIMITS)
            )
            cp_supported = ", ".join(
                f"correlated_pairs/sf{s}/codex/gpt-5.5"
                for s in sorted(_CORRELATED_PAIRS_CODEX_GPT55_LIMITS)
            )
            td_supported = ", ".join(
                f"trend_diagnosis/sf{s}/codex/gpt-5.5"
                for s in sorted(_TREND_DIAGNOSIS_CODEX_GPT55_LIMITS)
            )
            vre_supported = ", ".join(
                f"view_reverse_engineering/sf{s}/codex/gpt-5.5"
                for s in sorted(_VIEW_REVERSE_ENGINEERING_CODEX_GPT55_LIMITS)
            )
            fd_supported = ", ".join(
                f"fd_hard/sf{s}/codex/gpt-5.5"
                for s in sorted(_FD_HARD_CODEX_GPT55_LIMITS)
            )
            gsp3_supported = ", ".join(
                f"gender_spending_pattern_hard/sf{s}/codex/gpt-5.5"
                for s in sorted(_GENDER_SPENDING_PATTERN_3_CODEX_GPT55_LIMITS)
            )
            hrd_supported = ", ".join(
                f"habitual_returner_discovery/sf{s}/codex/gpt-5.5"
                for s in sorted(_HABITUAL_RETURNER_DISCOVERY_CODEX_GPT55_LIMITS)
            )
            gsp_supported = ", ".join(
                f"gender_spending_pattern/sf{s}/codex/gpt-5.5"
                for s in sorted(_GENDER_SPENDING_PATTERN_CODEX_GPT55_LIMITS)
            )
            parser.error(
                f"--vanilla-prompt cmpr_budg needs a time budget for "
                f"task={task_name} sf={args.sf} agent={args.agent} model={args.model}: "
                f"pass --time-limit ('1 hour' or '30 minutes'), or add a budget entry "
                f"(have: {supported}, {cp_supported}, {td_supported}, {vre_supported}, "
                f"{fd_supported}, {gsp3_supported}, {hrd_supported}, {gsp_supported})."
            )

    timestamp   = datetime.now().strftime("%y%m%d_%H%M%S")
    # For vanilla runs, fold the prompt variant into the mode segment so the
    # project folder and results path distinguish e.g. vanilla_cmpr from
    # vanilla_cmpr_eff. Other modes (duckloop) ignore vanilla_prompt entirely,
    # so their naming is left unchanged.
    mode_seg    = f"{args.mode}_{args.vanilla_prompt}" if args.mode == "vanilla" else args.mode
    # A standalone --duckloop variant layers on top of a vanilla run without
    # changing --mode, so its project folder / run jsonl / results path would
    # otherwise be identical to a plain vanilla run. Fold the variant name into
    # the segment (e.g. vanilla_cmpr_eff_duckloop_mat_para_sample_trim) so the
    # two are always distinguishable.
    if getattr(args, "duckloop", None):
        mode_seg += f"_duckloop_{args.duckloop}"
    elif args.backend == "pg":
        mode_seg += "_pg"
    # PostgreSQL on the HDD copy: suffix the segment (ssd names are unchanged)
    if (args.backend == "pg" or args.duckloop in _PG_VARIANTS) and _pg_storage() != "ssd":
        mode_seg += f"_{_pg_storage()}"
    folder_name = f"{task_name}_{mode_seg}_sf{args.sf}_{args.model}_{timestamp}"
    project_dir = PROJECTS_DIR / folder_name
    project_dir.mkdir(parents=True, exist_ok=False)
    print(f"[setup] {project_dir}")

    # The chosen duckloop axes (None outside duckloop mode) — lets a setup_fn
    # pick its task prompt from the materialize / parallel / sample / trim
    # selection.
    duckloop_cfg = None
    if args.mode == "duckloop":
        duckloop_cfg = {
            "materialize": args.materialize,
            "parallel":    args.parallel,
            "sample":      args.sample,
            "trim":        args.trim,
        }
    # A standalone --duckloop variant (e.g. ``wrap``) runs with ``--mode vanilla``
    # but only ever opens the full db.duckdb READ-ONLY (the agent works off the
    # sample). Surface the variant name to setup_fn so it can hardlink the
    # read-only cached full DB instead of doing a full writable copy.
    if args.duckloop:
        duckloop_cfg = dict(duckloop_cfg or {})
        duckloop_cfg["variant"] = args.duckloop
    elif args.backend == "pg":
        # vanilla on PostgreSQL never opens db.duckdb: hardlink, don't copy it
        duckloop_cfg = dict(duckloop_cfg or {})
        duckloop_cfg["variant"] = _PG_VANILLA_VARIANT

    # Pass extra context only to setups that declare the matching parameters, so
    # legacy setups keep working unchanged: a 6th parameter receives the
    # duckloop config, a 5th receives the cmpr_budg time_limit.
    _n_setup_params = len(inspect.signature(setup_fn).parameters)
    if _n_setup_params >= 6:
        setup_fn(project_dir, args.mode, args.sf, args.vanilla_prompt, time_limit, duckloop_cfg)
    elif _n_setup_params >= 5:
        setup_fn(project_dir, args.mode, args.sf, args.vanilla_prompt, time_limit)
    else:
        setup_fn(project_dir, args.mode, args.sf, args.vanilla_prompt)

    # Use the unified AGENT_PROMPT / build_agent_prompt (defined in run_claude.py
    # and shared with run_codex.py) so the --interactive printout matches what the
    # delegated runners actually send. The ``prompt`` parameter is now vestigial:
    # the real run delegates to run_claude.py / run_codex.py, which build their own
    # prompt (inlining task.md + loop_augmented_duckdb.md, then removing the files).
    if args.backend == "pg":
        _setup_pg_vanilla(project_dir, sf=args.sf)

    sys.path.insert(0, str(REPO_ROOT))
    from run_claude import AGENT_PROMPT, build_agent_prompt
    prompt = AGENT_PROMPT

    if args.mode == "duckloop":
        active = build_duckloop_package(
            project_dir,
            materialize=args.materialize,
            parallel=args.parallel,
            sample=args.sample,
            trim=args.trim,
            primitives=args.primitives,
        )
        print(f"[duckloop] active config: {active}")
        prompt = (
            prompt
            + "\n\nIMPORTANT: The `duckloop/` directory is a read-only library. "
            "You may import and use it, but you must not create, edit, or delete "
            "any files inside it."
        )

    # Standalone duckloop variant: assemble duckloop/, build the up-front sample
    # database from db.duckdb, and append the variant README to task.md — so the
    # folder is fully prepared here (the delegated run_* is launched WITHOUT
    # --duckloop, avoiding a double setup).
    if args.duckloop:
        # cmpr_budg gets a time-budget connector (task.md's {{time_limit}} is
        # already filled with ``time_limit`` by setup_fn); every other prompt
        # gets the default "be efficient" connector. The ``wrap`` variant hides
        # the "duckloop" name from the agent — its README is a transparent duckdb
        # wrapper — so its connector says "the interface" instead. The manual is
        # inlined into the prompt right after this connector by build_agent_prompt,
        # so every connector points "described below".
        if _base_variant(args.duckloop) in ("wrap", "wrap_pool", "wrap_pool_pertable",
                                            "wrap_pool_pertable_pg"):
            connector = "To be efficient, you must use the interface described below."
            if args.vanilla_prompt in ("cmpr_budg", "cmpr_budg_v1") and time_limit:
                connector = (
                    f"To successfully complete within {time_limit}, you must use the "
                    f"interface described below."
                )
        else:
            connector = _DUCKLOOP_CONNECTOR
            if args.vanilla_prompt in ("cmpr_budg", "cmpr_budg_v1") and time_limit:
                connector = (
                    f"To successfully complete within {time_limit}, you must use duckloop, "
                    f"as described below."
                )
        setup_duckloop_variant(
            project_dir, args.duckloop,
            sample_ratio=args.sample_ratio,
            min_rows=args.sample_min_rows,
            max_rows=args.sample_max_rows,
            sf=args.sf,
            ratio_large=args.sample_ratio_large,
            min_rows_large=args.sample_min_rows_large,
            max_rows_large=args.sample_max_rows_large,
            connector=connector,
        )

        # Any task-specific post-build sample repair now lives inside the task's
        # own harness-only tasks/<task>/_sample_db.py build() (e.g.
        # habitual_returner_discovery's positive-chain reconstruction), so it has
        # already run as part of setup_duckloop_variant above — no separate step.

        # Append the task's duckloop hint (if any) at the VERY END of task.md —
        # after the variant README — so it is the last thing the agent reads.
        # For the wrap layout task.md lives in work/, not the project root.
        hint_src = REPO_ROOT / "tasks" / task_name / "duckloop_hint.md"
        if hint_src.exists():
            task_md = duckloop_paths(project_dir, args.duckloop)[0] / "task.md"
            with open(task_md, "a") as f:
                f.write("\n\n" + hint_src.read_text().strip() + "\n")
            print(f"[duckloop] appended {task_name} hint -> {task_md}")

    if args.interactive:
        port = find_free_port()
        settings_path = project_dir / ".claude" / "settings.json"
        settings_path.parent.mkdir(exist_ok=True)
        with open(settings_path, "w") as f:
            json.dump(json.loads(_build_settings(
                project_dir, port,
                bash_default_timeout_ms=args.bash_default_timeout_ms,
                bash_max_timeout_ms=args.bash_max_timeout_ms,
            )), f, indent=2)
        # Ready-to-paste launch command: a concrete --name (the folder name) and
        # NO --duckloop (the folder is already prepared above).
        if args.agent == "codex":
            cmd = (
                f"python {REPO_ROOT / 'run_codex.py'} {project_dir} "
                f"--name {folder_name} --model {args.model} --python-only"
            )
        else:
            cmd = f"cd {project_dir} && claude --model {args.model} --permission-mode dontAsk --verbose"
        print(f"\n[interactive] project ready: {project_dir}")
        if args.duckloop:
            print(f"\n[interactive] duckloop variant '{args.duckloop}' prepared "
                  f"(duckloop/, db.sample.duckdb, task.md updated) — the launch "
                  f"command needs no --duckloop.")
        print(f"\n[interactive] OTLP port: {port} (start your collector before launching)")
        print(f"\n[interactive] launch command:\n  {cmd}")
        # Preview the exact assembled prompt the delegated runner will send
        # (task.md + loop_augmented_duckdb.md inlined); remove=False so this
        # preview does not disturb the prepared folder. ``prompt`` still carries
        # any mode=="duckloop" read-only-library note appended above.
        preview_prompt = build_agent_prompt(project_dir, remove=False)
        if prompt != AGENT_PROMPT:
            preview_prompt += prompt[len(AGENT_PROMPT):]
        print(f"\n[interactive] initial prompt:\n  {preview_prompt}")
        return

    if args.run_id is None:
        print("[error] --run_id is required in non-interactive mode")
        sys.exit(1)

    # ── agent run (both agents delegate) ──────────────────────────────────────
    # The shared setup above already built db.duckdb + task.md in project_dir.
    # Delegate the actual run to the agent's standalone runner, which streams
    # events live and archives the project itself:
    #   - CC-native (claude) / native-rollout (codex) -> <project>/raw_trace.jsonl
    #   - parse_trace.py -> <project>/time.txt (+ final answer)
    #   - delete db.duckdb (saves space)
    #   - copy the project into tasks/<task>/trials/<project-name>
    #   - move the project under <paragent_projects>/projects/  (NOT archive/)
    # We pass --python-only to match the Python-only constraint baked into the
    # prompt. (The OTLP/results/archive code below is now unreachable legacy.)
    AGENT_SCRIPT = {"claude": "run_claude.py", "codex": "run_codex.py"}
    run_name = f"{task_name}_{mode_seg}_sf{args.sf}_{args.model}_run{args.run_id}"
    cmd = [
        sys.executable, str(REPO_ROOT / AGENT_SCRIPT[args.agent]), str(project_dir),
        "--name", run_name, "--model", args.model, "--python-only",
    ]
    # run_codex.py uses --sf to add a memory-limit note at large scale factors.
    if args.agent == "codex":
        cmd += ["--sf", str(args.sf)]
    # Forward the Bash timeout knobs to run_claude.py (Claude-only — run_codex.py
    # has no such setting, matching the docstring). run_claude.py injects them
    # into the run's settings.json env so they actually reach Claude Code.
    if args.agent == "claude":
        if args.bash_default_timeout_ms is not None:
            cmd += ["--bash-default-timeout-ms", str(args.bash_default_timeout_ms)]
        if args.bash_max_timeout_ms is not None:
            cmd += ["--bash-max-timeout-ms", str(args.bash_max_timeout_ms)]
    print(f"[run] agent={args.agent} task={task_name} {mode_seg} sf={args.sf} "
          f"model={args.model} run_id={args.run_id}")
    print(f"[run] delegating -> {' '.join(cmd)}")
    _drop_os_cache()
    proc = subprocess.run(cmd)
    sys.exit(proc.returncode)

    port          = find_free_port()
    records: list       = []
    resource_info: dict = {}
    server = HTTPServer(("localhost", port), _make_handler(records, resource_info))
    threading.Thread(target=server.serve_forever, daemon=True).start()

    api_key = os.environ.get("ANTHROPIC_API_KEY", "")
    if not api_key:
        print("[warn] ANTHROPIC_API_KEY not set — will use Claude Code account credits")

    env = {
        **os.environ,
        **_make_telemetry_env(port),
        **({"ANTHROPIC_API_KEY": api_key} if api_key else {}),
    }
    settings   = _build_settings(
        project_dir, port,
        bash_default_timeout_ms=args.bash_default_timeout_ms,
        bash_max_timeout_ms=args.bash_max_timeout_ms,
    )
    session_id = str(uuid.uuid4())
    start_time = datetime.now(tz=timezone.utc)

    print(
        f"[run] task={task_name} mode={args.mode} sf={args.sf} "
        f"model={args.model} run_id={args.run_id} (OTLP port={port})"
    )
    proc = subprocess.Popen(
        [
            "claude", "-p", prompt,
            "--permission-mode", "dontAsk",
            "--model", args.model,
            # NB: no --no-session-persistence — that flag suppresses the CC
            # conversation transcript entirely, which _copy_cc_trace below needs.
            "--session-id", session_id,
            "--settings", settings,
        ],
        cwd=project_dir,
        env=env,
    )
    proc.wait()

    exit_code = proc.returncode
    end_time  = datetime.now(tz=timezone.utc)
    print(f"[run] complete (exit {exit_code}), waiting {FLUSH_WAIT_SECS}s for flush...")
    time.sleep(FLUSH_WAIT_SECS)
    server.shutdown()

    # ── save results ───────────────────────────────────────────────────────────
    results_dir   = REPO_ROOT / "results" / task_name
    trace_dst_dir = results_dir / f"{mode_seg}_sf{args.sf}" / args.model / f"run_{args.run_id}"
    trace_dst_dir.mkdir(parents=True, exist_ok=True)

    for fname in result_files:
        src = project_dir / fname
        if src.exists():
            shutil.copy2(src, trace_dst_dir / fname)
            print(f"[result] -> {trace_dst_dir / fname}")
        else:
            print(f"[result] WARNING: {fname} not found in {project_dir}")

    metadata = {
        "recordType": "metadata",
        "run_id":     args.run_id,
        "session_id": session_id,
        "task":       task_name,
        "mode":       args.mode,
        "sf":         args.sf,
        "vanilla_prompt": args.vanilla_prompt,
        "model":      args.model,
        "folder":     str(project_dir.resolve()),
        "prompt":     prompt,
        "start_time": start_time.isoformat(),
        "end_time":   end_time.isoformat(),
        "duration_s": round((end_time - start_time).total_seconds(), 2),
        "exit_code":  exit_code,
        **resource_info,
    }

    trace_dst = trace_dst_dir / "raw_trace.jsonl"
    with open(trace_dst, "w") as f:
        f.write(json.dumps(metadata) + "\n")
        for record in sorted(records, key=lambda r: r.get("startTime") or r.get("time") or ""):
            f.write(json.dumps(record) + "\n")

    span_count = sum(1 for r in records if r["recordType"] == "span")
    log_count  = sum(1 for r in records if r["recordType"] == "log")
    print(f"[trace] {span_count} spans + {log_count} logs -> {trace_dst}")

    _copy_cc_trace(project_dir, project_dir / "raw_trace.jsonl")

    _archive_project_dir(project_dir)
    sys.exit(exit_code)
