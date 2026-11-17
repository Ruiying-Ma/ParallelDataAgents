# Installed as sitecustomize.py on PYTHONPATH by replay_vanilla_queries.py: wraps the REAL duckdb /
# psycopg / psycopg2 so that every statement the program sends is logged to $MOCK_OUT (one JSON line
# per statement: start, end, ok / error). The program itself runs unchanged against the real database.
import json
import os
import re
import sys
import time
import traceback

_OUT = os.environ.get("MOCK_OUT")
_PROG = os.environ.get("MOCK_PROG", "")
_f = open(_OUT, "a") if _OUT else None
_seq = [0]


def _line():
    for fr in reversed(traceback.extract_stack()):
        if fr.filename == _PROG:
            return fr.lineno
    return None


def _w(rec):
    if _f is not None:
        _f.write(json.dumps(rec, default=str) + "\n")
        _f.flush()


def _logged(db, sql, fn, n=1):
    _seq[0] += 1
    i, t0 = _seq[0], time.time()
    _w({"ev": "start", "i": i, "t": t0, "db": db, "sql": sql, "n": n, "line": _line()})
    try:
        r = fn()
    except BaseException as e:
        _w({"ev": "end", "i": i, "t": time.time(), "ok": False, "err": f"{type(e).__name__}: {str(e)[:200]}"})
        raise
    _w({"ev": "end", "i": i, "t": time.time(), "ok": True})
    return r


class _Proxy:
    """Delegates everything to the wrapped object except the methods overridden below."""
    def __init__(self, obj):
        object.__setattr__(self, "_o", obj)

    def __getattr__(self, k):
        return getattr(self._o, k)

    def __setattr__(self, k, v):
        setattr(self._o, k, v)

    def __iter__(self):
        return iter(self._o)

    def __next__(self):
        return next(self._o)

    def __exit__(self, *a):
        return self._o.__exit__(*a)


# ── duckdb ───────────────────────────────────────────────────────────────────
try:
    import duckdb as _duck
except Exception:
    _duck = None

if _duck is not None:
    class _DuckCon(_Proxy):
        def _db(self):
            return "memory" if self.__dict__.get("_mem") else "warehouse"

        def _attach(self, q):
            if re.search(r"\battach\b", str(q), re.I):   # an in-memory connection that attaches the DB file
                self.__dict__["_mem"] = False

        def execute(self, q, *a, **k):
            self._attach(q)
            r = _logged(self._db(), str(q), lambda: self._o.execute(q, *a, **k))
            return self if r is self._o else r

        def executemany(self, q, params=(), *a, **k):
            try:
                n = len(params)
            except TypeError:
                n = 1
            r = _logged(self._db(), str(q), lambda: self._o.executemany(q, params, *a, **k), n)
            return self if r is self._o else r

        def sql(self, q, *a, **k):
            self._attach(q)
            return _logged(self._db(), str(q), lambda: self._o.sql(q, *a, **k))

        query = sql

        def cursor(self):
            c = _DuckCon(self._o.cursor())
            c.__dict__["_mem"] = self.__dict__.get("_mem")
            return c

        def __enter__(self):
            self._o.__enter__()
            return self

    _real_connect = _duck.connect

    def _connect(database=":memory:", *a, **k):
        c = _DuckCon(_real_connect(database, *a, **k))
        c.__dict__["_mem"] = str(database) in (":memory:", "") or str(database).startswith(":memory:")
        return c

    _duck.connect = _connect
    _dflt = []

    def _default():
        if not _dflt:
            c = _DuckCon(_duck.default_connection() if callable(getattr(_duck, "default_connection", None))
                         else _real_connect(":memory:"))
            c.__dict__["_mem"] = True
            _dflt.append(c)
        return _dflt[0]

    _duck.sql = lambda q, *a, **k: _default().sql(q, *a, **k)
    _duck.query = _duck.sql
    _duck.execute = lambda q, *a, **k: _default().execute(q, *a, **k)


# ── psycopg (3) / psycopg2 ───────────────────────────────────────────────────
def _pg_text(q, conn):
    try:
        return q if isinstance(q, (str, bytes)) else q.as_string(conn)
    except Exception:
        return str(q)


class _PgCur(_Proxy):
    def __init__(self, cur, conn):
        super().__init__(cur)
        object.__setattr__(self, "_conn", conn)

    def execute(self, q, *a, **k):
        r = _logged("warehouse", _pg_text(q, self._conn), lambda: self._o.execute(q, *a, **k))
        return self if r is self._o else r

    def executemany(self, q, params=(), *a, **k):
        params = list(params)
        r = _logged("warehouse", _pg_text(q, self._conn), lambda: self._o.executemany(q, params, *a, **k), len(params))
        return self if r is self._o else r

    def copy(self, q, *a, **k):
        return _logged("warehouse", _pg_text(q, self._conn), lambda: self._o.copy(q, *a, **k))

    def copy_expert(self, q, *a, **k):
        return _logged("warehouse", _pg_text(q, self._conn), lambda: self._o.copy_expert(q, *a, **k))

    def __enter__(self):
        self._o.__enter__()
        return self


class _PgCon(_Proxy):
    def cursor(self, *a, **k):
        return _PgCur(self._o.cursor(*a, **k), self._o)

    def execute(self, q, *a, **k):   # psycopg 3 shortcut: returns a cursor
        return _PgCur(_logged("warehouse", _pg_text(q, self._o), lambda: self._o.execute(q, *a, **k)), self._o)

    def __enter__(self):
        self._o.__enter__()
        return self


for _name in ("psycopg", "psycopg2"):
    try:
        _m = __import__(_name)
    except Exception:
        continue
    _orig = _m.connect

    def _pg_connect(*a, _orig=_orig, **k):
        return _PgCon(_orig(*a, **k))
    _m.connect = _pg_connect
    if _name == "psycopg":
        try:
            _m.Connection.connect  # classmethod: psycopg.Connection.connect(...)
            _ocls = _m.Connection.connect.__func__

            def _cls_connect(cls, *a, _ocls=_ocls, **k):
                return _PgCon(_ocls(cls, *a, **k))
            _m.Connection.connect = classmethod(_cls_connect)
        except Exception:
            pass
