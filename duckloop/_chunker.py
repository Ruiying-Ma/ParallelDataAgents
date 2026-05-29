"""Split the rendered SQL parts into chunks for execution.

One part per chunk, so the orchestrator executes one SELECT at a time.

    make_chunks(parts: list[str]) -> list[list[str]]
"""
from __future__ import annotations


def make_chunks(parts):
    """One part per chunk — the orchestrator runs one SELECT per call."""
    return [[p] for p in parts]
