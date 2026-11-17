"""Operator registry and dispatch.

Each operator module exposes ``WORK`` / ``FOOTPRINT`` / ``SPILL`` dicts keyed by
cost class. This package merges them and dispatches by ``base.cost_class``.
"""
from __future__ import annotations

from . import base, scan, join, group, sort, materialize
from .base import SINK, PROBE, SPILL_TAG, cost_class, roles_of

_MODULES = (scan, join, group, sort, materialize)

_WORK = {}
_FOOTPRINT = {}
_SPILL = {}
for _m in _MODULES:
    _WORK.update(getattr(_m, "WORK", {}))
    _FOOTPRINT.update(getattr(_m, "FOOTPRINT", {}))
    _SPILL.update(getattr(_m, "SPILL", {}))


def work_count(node, ctx, role):
    """CPU work-count of one operator acting in ``role`` (0 for FREE/unknown)."""
    fn = _WORK.get(cost_class(node, role))
    return fn(node, ctx, role) if fn else 0.0


def footprint_bytes(node, ctx):
    """Spillable in-memory bytes for a breaker at its SINK role (0 otherwise)."""
    fn = _FOOTPRINT.get(cost_class(node, SINK))
    return fn(node, ctx) if fn else 0.0


def spill_cost(node, ctx):
    """``(extra_cpu, io_bytes)`` charged when the SINK footprint overflows M."""
    fn = _SPILL.get(cost_class(node, SINK))
    return fn(node, ctx) if fn else (0.0, 0.0)


def sink_tag(node):
    """Spill class tag ('agg'|'join'|'sort'|'materialize') for the SINK role."""
    return SPILL_TAG.get(cost_class(node, SINK))
