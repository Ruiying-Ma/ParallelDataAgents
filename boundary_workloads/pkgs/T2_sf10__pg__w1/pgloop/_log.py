"""Append-only JSONL timing log for ``con.loop(...)`` calls.

Each event is written and flushed the *moment* it occurs (open → write
→ flush → close per event), so a loop that is killed or broken out of
mid-stream still leaves every event that already happened on disk, and
no file handle is left dangling on an abandoned generator.

Event line schema (one JSON object per line):

    {
      "loop_id": str,    # groups all events of one con.loop(...) call
      "event":   str,    # loop_start | loop_end |
                         # materialize_start | materialize_end |
                         # batch_start | batch_end
      "wall":    float,  # time.time()          — absolute epoch seconds
      "mono":    float,  # time.perf_counter()  — monotonic, for durations
      ...                # event-specific fields (ratio, kind, batch_index)
    }

The hierarchy is recoverable from (loop_id, event order, ratio,
batch_index):

    loop_start
      materialize_start / materialize_end
      batch_start / batch_end
      ...
    loop_end

Logging is always on and has no caller-facing switch. It writes to a
fixed file in the folder that contains this package
(``Path(__file__).parent.parent``); the ``DUCKLOOP_LOG`` environment
variable, if set, overrides that target.
"""
from __future__ import annotations

import json
import os
import time
import uuid
from pathlib import Path


# File written in the folder that holds this package. All loops in a
# run append here; loop_id distinguishes them.
_LOG_FILENAME = "duckloop_events.jsonl"


def _project_folder():
    """The folder that contains this ``duckloop`` package.

    ``_log.py`` lives at ``<folder>/duckloop/_log.py``, so the folder is
    two levels up from this file.
    """
    return Path(__file__).resolve().parent.parent


def resolve_path():
    """Resolve the log file path.

    ``DUCKLOOP_LOG`` env var (if set) wins; otherwise the fixed file in
    the folder that holds this package.
    """
    env = os.environ.get("DUCKLOOP_LOG")
    if env:
        return env
    return str(_project_folder() / _LOG_FILENAME)


class LoopLog:
    """Append-only timing logger for a single ``con.loop(...)`` call."""

    def __init__(self, path, loop_id=None):
        self.path = path
        self.loop_id = loop_id or uuid.uuid4().hex[:12]

    def event(self, event, **fields):
        # Capture both clocks up front, before any file I/O, so the
        # recorded timestamp is the instant the event occurred.
        rec = {
            "loop_id": self.loop_id,
            "event": event,
            "wall": time.time(),
            "mono": time.perf_counter(),
        }
        rec.update(fields)
        line = json.dumps(rec) + "\n"
        # Best-effort: logging must never break the loop it instruments.
        try:
            with open(self.path, "a") as f:
                f.write(line)
                f.flush()
        except OSError:
            pass


def start_loop():
    """Create a :class:`LoopLog` for one loop. Emits no event itself.

    Always returns a writing logger targeting the project folder (see
    :func:`resolve_path`). Best-effort: if the target cannot be opened,
    individual ``event`` writes fail silently rather than breaking the
    loop (handled in :meth:`LoopLog.event`).
    """
    return LoopLog(resolve_path())
