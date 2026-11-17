"""Group the rendered SQL parts into batches for execution.

Groups parts into chunks of 8; the orchestrator emits one ``UNION ALL``
query per chunk instead of one query per part (the *parallelism* lever).

    make_chunks(parts: list[str]) -> list[list[str]]
"""
from __future__ import annotations

_BATCH_SIZE = 8


def make_chunks(parts):
    return [parts[i:i + _BATCH_SIZE] for i in range(0, len(parts), _BATCH_SIZE)]
