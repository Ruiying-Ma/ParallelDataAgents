"""Transparent psycopg shadow.

The harness drops this file next to the ``pgloop`` package and puts that
directory on ``PYTHONPATH``, so Python imports it automatically at interpreter
startup -- before any agent code runs.

It imports ``pgloop`` (which, at this point, captures the *genuine* psycopg),
then rebinds ``sys.modules['psycopg']`` to the pgloop wrapper. From then on
every ``import psycopg`` in the agent's code resolves to the wrapper, whose
connections are transparently backed by the up-front sample databases.

Kept intentionally defensive: if pgloop cannot be imported for any reason, this
shim does nothing rather than break the interpreter.
"""
import sys

try:
    import pgloop as _pgloop
except Exception:
    # Never break interpreter startup if the wrapper is unavailable.
    pass
else:
    # Only shadow once the wrapper genuinely captured the real psycopg.
    if getattr(_pgloop, "_IS_PGLOOP_WRAPPER", False):
        sys.modules["psycopg"] = _pgloop
