"""Materialize the loop's ``prefix`` as a TEMP table (the *materialization*
lever), on whichever connection it is handed.

``prefix`` names the data the per-query SELECTs loop over. It may be:

* a single ``WITH name AS ( body )`` CTE — ``body`` is materialized once
  as a TEMP table ``name`` so the per-query SELECTs read a table instead
  of re-evaluating an expensive body on every query; or
* the name of a table or view that already exists (a bare identifier,
  e.g. ``orders``) — used directly, no TEMP copy needed; or
* anything else — passed through unchanged.
"""
from __future__ import annotations

import json
import re
# Unqualified SQL identifier (no schema qualification).
_IDENT_RE = re.compile(r"^[A-Za-z_]\w*$")
# Schema-qualified identifier (e.g. ``main.orders``) — not supported.
_QUALIFIED_IDENT_RE = re.compile(r"^[A-Za-z_]\w*(\.[A-Za-z_]\w*)+$")


def parse_ctes(con, prefix):
    """Return ``[(name, body, aliases), ...]`` for ALL CTEs of a ``WITH`` prefix,
    in declaration order, or ``None`` if ``prefix`` is not a WITH-CTE.

    Uses DuckDB's own parser (``json_serialize_sql``) rather than a regex, so it
    handles every valid CTE shape an agent may write — the ``MATERIALIZED`` /
    ``NOT MATERIALIZED`` hint, a column-alias list (``base(x, y) AS ...``,
    returned in ``aliases``), leading comments, quoted identifiers, a trailing
    ``;``, and multiple chained CTEs. ``body`` is each CTE's inner query
    round-tripped back to SQL. Best-effort: any parse failure returns ``None``
    (the caller then treats the prefix as a bare table name, or errors out)."""
    if not prefix or not prefix.strip():
        return None
    # Complete the prefix into a parseable statement (the trailing SELECT is
    # irrelevant — we only read the CTE map from the AST).
    stmt = prefix.rstrip().rstrip(";") + "\nSELECT 1"
    try:
        ser = con.execute("SELECT json_serialize_sql(?)", [stmt]).fetchone()[0]
        ast = json.loads(ser)
        if ast.get("error"):
            return None
        ctes = ast["statements"][0]["node"].get("cte_map", {}).get("map", [])
        if not ctes:
            return None
        out = []
        for entry in ctes:
            # The CTE's query subtree is already statement-shaped ({node,
            # named_param_map}); drop it into the same top-level envelope the
            # serializer produced and deserialize it back to SQL text.
            env = json.loads(ser)
            env["statements"] = [entry["value"]["query"]]
            body = con.execute(
                "SELECT json_deserialize_sql(?)", [json.dumps(env)]
            ).fetchone()[0]
            aliases = entry["value"].get("aliases") or []
            out.append((entry["key"], body, aliases))
        return out
    except Exception:
        return None


def _prefix_parse_error(con, prefix):
    """Return DuckDB's own parse-error message for ``prefix`` (completed into a
    statement the same way :func:`parse_ctes` does), or ``None`` if it parses.

    Used only to enrich the error raised when ``parse_ctes`` returns ``None`` —
    so a WITH-shaped prefix that fails to parse (e.g. a reserved keyword used as
    a bare column alias) reports the actual ``syntax error at or near '...'``
    instead of the misleading "neither a CTE nor a table name"."""
    if not prefix or not prefix.strip():
        return None
    stmt = prefix.rstrip().rstrip(";") + "\nSELECT 1"
    try:
        ser = con.execute("SELECT json_serialize_sql(?)", [stmt]).fetchone()[0]
        return json.loads(ser).get("error_message") or None
    except Exception as e:
        return str(e).splitlines()[0] if str(e).strip() else None


# --- autofix: repair one narrow, safe class of agent SQL errors ----------------
# A DuckDB keyword used as a *bare* (implicit, no-``AS``) column alias — e.g.
# ``SELECT count(*) columns`` — is a parser error ("syntax error at or near
# 'columns'"), even though ``count(*) AS columns`` / ``count(*) "columns"`` parse
# fine. This spans keywords of every category (reserved / unreserved /
# type_function / column_name), so category is NOT a usable gate — only the parser
# is authoritative. The fix is to insert ``AS`` before the offending alias, which
# is semantics-preserving (unlike quoting, which would make the alias
# case-sensitive and could break downstream unquoted references).
_AT_OR_NEAR_RE = re.compile(r'at or near "([A-Za-z_]\w*)"')
_AUTOFIX_TIP = (
    "these alias names are DuckDB keywords and don't parse as a bare (implicit) "
    "alias — write `AS <name>`, quote them, or rename"
)
_KEYWORDS = None  # lazily-populated set of all DuckDB keywords (lowercased)


def _keywords(con):
    global _KEYWORDS
    if _KEYWORDS is None:
        try:
            rows = con.execute(
                "SELECT lower(keyword_name) FROM duckdb_keywords()"
            ).fetchall()
            _KEYWORDS = {r[0] for r in rows}
        except Exception:
            _KEYWORDS = set()
    return _KEYWORDS


def _dedup(xs):
    """Order-preserving de-duplication (for the compact keyword list in logs)."""
    seen, out = set(), []
    for x in xs:
        if x not in seen:
            seen.add(x)
            out.append(x)
    return out


def _parse_error(con, stmt):
    """``(error_type, error_message, position|None)`` for ``stmt`` via DuckDB's
    own parser (``json_serialize_sql``), or ``None`` if it parses. ``position``
    is DuckDB's char offset (it comes back as a string, cast to int)."""
    try:
        ser = con.execute("SELECT json_serialize_sql(?)", [stmt]).fetchone()[0]
        a = json.loads(ser)
    except Exception:
        return None  # cannot probe -> treat as "no actionable parse error"
    if not a.get("error"):
        return None
    pos = a.get("position")
    try:
        pos = int(pos)
    except (TypeError, ValueError):
        pos = None
    return (a.get("error_type"), a.get("error_message") or "", pos)


def autofix_sql(con, sql, *, is_prefix=False, max_iters=5):
    """Repair keyword-as-bare-alias parser errors in ``sql`` by inserting ``AS``.

    Returns ``(fixed_sql, tokens, ok)`` where ``tokens`` is the de-duplicated
    list of keyword aliases we inserted ``AS`` before, and ``ok`` is True iff
    ``fixed_sql`` now parses cleanly (case 1), False if we stopped on an
    out-of-scope error (case 2) or hit ``max_iters`` (case 3).

    Strictly a no-op unless the parser reports the keyword-alias signature AND
    inserting ``AS`` advances the parse: on valid SQL, an unrelated error, or any
    parser-probe gap, the ORIGINAL string is returned untouched (INV-1). When
    ``is_prefix`` the string is a bare ``WITH`` block (no terminal SELECT); it is
    completed with ``\\nSELECT 1`` only to parse, and — since that is appended at
    the end — offsets inside the prefix are unshifted, so ``AS`` insertion maps
    straight onto the original text."""
    if not sql or not sql.strip():
        return sql, [], True
    kws = _keywords(con)

    def perr(s):
        stmt = (s.rstrip().rstrip(";") + "\nSELECT 1") if is_prefix else s
        return _parse_error(con, stmt)

    fixed, tokens = sql, []
    for _ in range(max_iters):
        e = perr(fixed)
        if e is None:
            return fixed, _dedup(tokens), True
        etype, msg, pos = e
        m = _AT_OR_NEAR_RE.search(msg)
        if etype != "parser" or not m or pos is None:
            return fixed, _dedup(tokens), False           # out of scope (case 2)
        tok = m.group(1)
        if tok.lower() not in kws:
            return fixed, _dedup(tokens), False           # non-keyword syntax error
        # Localize: the token must sit (bare, un-AS'd, unquoted) at ``pos``.
        if pos < 0 or pos + len(tok) > len(fixed) \
                or fixed[pos:pos + len(tok)].lower() != tok.lower():
            return fixed, _dedup(tokens), False
        before = fixed[:pos].rstrip()
        if before.endswith('"') or before[-3:].lower() == " as":
            return fixed, _dedup(tokens), False
        cand = fixed[:pos] + "AS " + fixed[pos:]
        ce = perr(cand)
        # Accept only if it advanced: fully parses, or the next error moved past
        # the 3 chars we inserted (a non-advancing edit means we mislocalized).
        if not (ce is None or (ce[2] is not None and ce[2] > pos + 3)):
            return fixed, _dedup(tokens), False           # no progress (INV-1)
        tokens.append(tok)
        fixed = cand
    return fixed, _dedup(tokens), perr(fixed) is None     # cap hit (case 3)


# Loop-template placeholder, e.g. ``{candidate}`` (matches ``_render._PLACEHOLDER_RE``).
_TEMPLATE_PLACEHOLDER_RE = re.compile(r"\{([A-Za-z_]\w*)\}")


def autofix_template(con, template):
    """Autofix a loop TEMPLATE once, BEFORE it is rendered into N parts.

    Every rendered part shares the template's STATIC text, so the keyword-as-
    bare-alias collisions :func:`autofix_sql` repairs (e.g. ``COUNT(*) rows``,
    where ``rows`` is a DuckDB keyword) are IDENTICAL across all parts. Rather
    than parse each of the (up to tens of thousands of) rendered parts through
    DuckDB — the dominant, silent cost of a large sweep — render the template
    ONCE with placeholder stand-ins, repair that single probe, and map the
    ``AS`` insertions back onto the template. Re-rendering the returned template
    then yields already-fixed parts at zero extra parser cost.

    Returns ``(fixed_template, tokens, ok)`` — same ``tokens``/``ok`` contract as
    :func:`autofix_sql`, the tokens being the (static) keyword aliases fixed — on
    success, or ``None`` when the template cannot be handled as a unit (literal
    ``{{``/``}}`` braces, a non-format/positional placeholder, or a stand-in that
    already occurs in the template). The caller then falls back to per-part
    autofix, so behaviour is never worse than the original loop.

    Tradeoff: a collision introduced by a specific loop VALUE (a substituted
    keyword used as a bare alias) is not seen here — only the static template is
    probed — and would surface at execution instead of being pre-fixed. That is
    a rare, pathological template shape; the common static case is fully covered.
    """
    if not template or not template.strip():
        return template, [], True
    # Literal braces survive str.format as single braces; we cannot reliably
    # reverse-map the fix through that, so decline (rare in SQL text).
    if "{{" in template or "}}" in template:
        return None
    names = sorted(set(_TEMPLATE_PLACEHOLDER_RE.findall(template)))
    # A unique, non-keyword identifier stand-in per placeholder. Distinct full
    # strings (index-prefixed) so reverse-substitution can never cross-match one
    # stand-in inside another.
    sentinels = {n: f"__dlph_{i}_{n}_sentinel__" for i, n in enumerate(names)}
    if any(s in template for s in sentinels.values()):
        return None
    try:
        probe = template.format(**sentinels)
    except Exception:
        return None  # positional/attribute/malformed placeholder -> per-part fallback
    fixed_probe, tokens, ok = autofix_sql(con, probe)
    if not tokens:
        return template, [], True          # nothing to fix -> template untouched
    fixed = fixed_probe
    for n in names:
        fixed = fixed.replace(sentinels[n], "{" + n + "}")
    # Reversibility guard: re-rendering the recovered template with the same
    # stand-ins must reproduce the repaired probe EXACTLY. This guarantees every
    # ``AS`` insertion landed in static text (never adjacent to a stand-in), so
    # the recovered ``{name}`` placeholders are intact for real rendering.
    try:
        if fixed.format(**sentinels) != fixed_probe:
            return None
    except Exception:
        return None
    return fixed, tokens, ok


def autofix_log_line(tokens, ok, *, target="", running=None):
    """Build the one-line ``[autofix]`` stdout message. ``target`` names the
    location (e.g. `` in the prefix``); ``running`` names what we resume (`` the
    corrected query`` / `` sweep``) on success."""
    names = ", ".join(tokens)
    if ok:
        run = f"; running the corrected {running}" if running else ""
        return (
            f"[autofix] Inserted AS before keyword aliases {{{names}}}{target} "
            f"to resolve DuckDB keyword collisions{run}. Tip: {_AUTOFIX_TIP}."
        )
    return (
        f"[autofix] These alias names are DuckDB keywords and don't parse as a "
        f"bare (implicit) alias (write `AS <name>`, quote them, or rename): "
        f"{{{names}}}. A further error is outside auto-fix scope."
    )


def parse_cte_prefix(con, prefix):
    """``(name, body)`` for the TERMINAL (last) CTE of a ``WITH`` prefix, or
    ``None``. Thin wrapper over ``parse_ctes``, kept for the plan-cost estimator
    (which costs the terminal CTE's body)."""
    ctes = parse_ctes(con, prefix)
    if not ctes:
        return None
    name, body, _aliases = ctes[-1]
    return name, body


def _table_exists(con, name):
    """True if a table or view named ``name`` exists in the connection."""
    n = con.execute(
        "SELECT count(*) FROM ("
        "  SELECT table_name AS nm FROM duckdb_tables() "
        "  UNION ALL SELECT view_name FROM duckdb_views()"
        ") WHERE nm = ?",
        [name],
    ).fetchone()[0]
    return n > 0


def _materialize_one_cte(con, name, body, aliases, kw):
    """Materialize one CTE ``body`` as a ``kw`` (``""`` regular / ``"TEMP "``)
    table ``name``, applying its column ``aliases``. Called in declaration order,
    so earlier CTEs are already tables and a non-recursive body reads them
    directly (each CTE thus computed once, even under a ``MATERIALIZED`` hint). A
    recursive body self-references ``name`` — the bare ``CREATE ... AS (body)``
    fails ("table name does not exist"), so it is retried under ``WITH RECURSIVE``
    with ``name`` in scope."""
    cols = ("(" + ", ".join(f'"{a}"' for a in aliases) + ")") if aliases else ""
    try:
        sel = f'SELECT * FROM ({body}) AS _dl{cols}' if aliases else body
        con.execute(f'CREATE OR REPLACE {kw}TABLE "{name}" AS ({sel})')
    except Exception:
        con.execute(
            f'CREATE OR REPLACE {kw}TABLE "{name}" AS '
            f'(WITH RECURSIVE "{name}"{cols} AS ({body}) SELECT * FROM "{name}")'
        )


def materialize_prefix(con, prefix, *, temp=True):
    """Materialize ``prefix`` on ``con``; return ``(eff_prefix, table_name)``.

    ``eff_prefix`` is the SQL text to prepend before each rendered query.
    ``table_name`` is one of:

    * the terminal CTE's table (a CTE prefix — EVERY CTE in the ``WITH`` clause is
      materialized as its own table, in declaration order, so the per-query
      templates may reference ANY of them, not only the terminal one);
    * the existing table referenced (a bare-identifier prefix); or
    * ``None`` (an empty prefix).

    For both the CTE and bare-identifier cases the per-query SELECTs reference the
    table(s) directly, so ``eff_prefix`` is ``""``. ``temp=True`` (wrap's default)
    builds TEMP tables; ``temp=False`` builds regular tables (wrap_pool, whose
    sibling pool cursors must all see them).
    """
    text = prefix.strip() if prefix else ""
    if not text:
        return prefix, None

    ctes = parse_ctes(con, prefix)
    if ctes is not None:
        kw = "TEMP " if temp else ""
        for name, body, aliases in ctes:
            _materialize_one_cte(con, name, body, aliases, kw)
        return "", ctes[-1][0]

    if _IDENT_RE.match(text):
        name = text
        if not _table_exists(con, name):
            raise ValueError(
                f"duckloop: prefix {name!r} looks like a table name but no "
                f"table or view of that name exists in this connection. Pass "
                f"an existing table name, or a 'WITH {name} AS (...)' CTE."
            )
        # Already a table — reference it directly; nothing to materialize.
        return "", name

    if _QUALIFIED_IDENT_RE.match(text):
        raise ValueError(
            f"duckloop: schema-qualified table prefix {text!r} is not "
            f"supported; use an unqualified table name or a "
            f"'WITH ... AS (...)' CTE."
        )

    # Non-empty, but neither a parseable WITH-CTE nor an existing table name:
    # fail loud rather than silently passing it through (a silent passthrough
    # skips up-front materialization and reports/estimates its time as 0).
    # If DuckDB gives a concrete parse error, the prefix IS a (malformed) CTE,
    # not "neither a CTE nor a table" — lead with the real syntax error so the
    # message doesn't contradict itself (e.g. a reserved keyword used as a bare
    # column alias). Only fall back to the generic wording when there is no
    # specific parse error to report.
    parse_err = _prefix_parse_error(con, prefix)
    if parse_err:
        raise ValueError(
            f"duckloop: prefix failed to parse as SQL: {parse_err} "
            f"(got: {text[:80]!r}). Fix the CTE so it parses."
        )
    raise ValueError(
        f"duckloop: prefix is neither a 'WITH name AS (...)' CTE nor an "
        f"existing table name (got: {text[:80]!r})."
    )
