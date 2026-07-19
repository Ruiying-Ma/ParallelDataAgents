"""Transparent duckdb shadow.

The harness drops this file into the agent's project directory and puts that
directory on ``PYTHONPATH``, so Python imports it automatically at interpreter
startup — before any agent code runs.

It imports ``duckloop`` (which, at this point, captures the *genuine* duckdb),
then rebinds ``sys.modules['duckdb']`` to the duckloop wrapper. From then on
every ``import duckdb`` in the agent's code resolves to the wrapper, whose
connections are transparently backed by the up-front sample database. The
agent therefore cannot reach the full data by any ordinary ``import duckdb``;
the only path to the full data is the wrapper's ``con.loop(...)`` trimmed pass.

Kept intentionally defensive: if duckloop cannot be imported for any reason,
this shim does nothing rather than break the interpreter.
"""
import sys

try:
    import duckloop as _duckloop
except Exception:
    # Never break interpreter startup if the wrapper is unavailable.
    pass
else:
    # Only shadow once the wrapper genuinely captured the real duckdb.
    if getattr(_duckloop, "_IS_DUCKLOOP_WRAPPER", False):
        sys.modules["duckdb"] = _duckloop
