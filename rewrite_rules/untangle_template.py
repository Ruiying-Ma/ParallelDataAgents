"""untangle_template.py  --  f_B: cluster a duckloop template's candidate assignments
by UNOPTIMIZED op-type+tree structure, WITHOUT binding every candidate.

A `con.loop(template, hole=[a1..an])` sweep may entangle several *atomic templates* --
candidate queries whose unoptimized logical plans have DIFFERENT operator-type/tree shape
(e.g. 52.py: a `{join}` hole that is a real JOIN for some values and empty for others).
`untangle_template` assigns each assignment a hashable KEY such that

    untangle_template(T, a1) == untangle_template(T, a2)
      ==>  render(T,a1) and render(T,a2) have IDENTICAL unoptimized logical-plan structure
           (logical operator type + children tree topology).

It is SOUND (equal key => same structure) and one-directional: it may OVER-split, but it
never merges two candidates that actually differ in structure.

Per HOLE FRAGMENT (using DuckDB's own lexer `duckdb.tokenize` + the fixed catalog):

  1. STRUCTURE-NEUTRAL  -> "EPS"  (bind-free): a pure scalar expression -- no operator/relation
     keyword (SELECT/FROM/JOIN/GROUP/DISTINCT/...), no aggregate/window/macro CALL, and no
     view/table-func/macro name. It sits inside an existing operator's expression list and adds
     NO operator node.  (columns, comparisons, IN-lists, CASE, arithmetic, casts, scalar funcs.)

  2. BARE FUNCTION-NAME hole  -> "FN:<category>": the fragment is a single identifier that is a
     function name (the call parens live in the TEMPLATE, e.g. `{f}(qty)`). We key by the
     function's CATEGORY from the catalog (aggregate / window / macro / scalar) so `sum/avg/max`
     cluster together (all AGGREGATE) but `sum` vs `abs` (scalar) split.

  3. STRUCTURE-CHANGING  -> its OPERATOR SKELETON (`op_skeleton`): keep the operator structure
     (all keywords/operators/punctuation, nested-subquery tokens included) and ABSTRACT the
     varying identities:
        column / base-table / scalar-func identifier  -> "ID"
        aggregate / window / macro CALL               -> "AGGREGATE"/"WINDOW"/"MACRO" (args collapsed)
        view / table-macro / table-func name          -> "REL:<name>"  (kept -- it expands)
        literal                                       -> "V"
     Two fragments with equal skeleton have identical op-tree, differing only in which
     tables/columns/values fill it (so 24.py's 8 `FROM {table}` collapse to ONE; 52.py splits
     into exactly TWO: with-join vs no-join). A precise binder-based skeleton (read_unopt_plan
     -> plan_struct) can be plugged in via `skeleton_fn`.

Requires a FIXED database: pass the real DB's connection to load function categories + views
(built-ins only / no views by default).

Correctness (sketch). render(T,a) = Context_T[ sub(h,a[h]) for each hole ] -- the binder builds
the plan compositionally; each hole fills one fixed grammatical slot, so its contribution
depends only on its fragment. Context_T is constant over a. hole_signature is sound: EPS/FN/SKEL
each uniquely determine the op-type+tree of that hole's contribution. Hence equal keys => equal
Context_T filled with hole-by-hole equal sub-structures => identical op-tree.
Soundness obligations: (1) well-formed template (holes in independent slots, no hole introduces a
name another consumes); (2) STRUCT_KW complete; (3) catalog function categories + views complete;
(4) skeleton_fn precise if supplied.
CORRELATION (steps 1-3): a hole value that is a pure predicate can still change the op-tree if it
references an OUTER relation (it makes an enclosing subquery correlated -> DELIM_JOIN/DELIM_GET).
analyze_template(template_str) precomputes, per hole, its scope = (LOCAL/OUTER aliases, LOCAL/OUTER
tables) from the template FROM clauses; pass it as `scopes=` and correlated values get a '|COR' tag
(split off). Two reference kinds:
  - QUALIFIED (alias.col): outer iff alias in (OUTER - LOCAL) aliases  -- token-only, always sound.
  - BARE (unqualified col): outer iff col is not a column of any LOCAL table but is of an OUTER
    table -- needs `table_columns=load_table_columns(con)` from the FIXED DB's catalog. Since the DB
    never changes here, this is available, so bare-column correlation is resolved soundly too.
With both `scopes` and `table_columns` supplied, correlation detection is SOUND for qualified AND
bare columns. (Residual edge: a bare column whose name is a DuckDB keyword is skipped -- rare; and
outer columns exposed only through a derived-table/CTE, not a base table, aren't in table_columns ->
be conservative or use skeleton_fn=<bind> for those.)

=======================================================================================
CORE FUNCTION `_skel` -- traceability table (token -> parse strategy)
=======================================================================================
`_skel(toks, i, end, ..., ctx)` is a single left-to-right pass over the tokens of a
structure-changing fragment. It carries a context `ctx in {EXPR, REL}` and, in EXPR
context, a running scalar "run" = [nonempty, has_agg] that is FLUSHED to one symbol.
  - ctx is INITIALIZED by op_skeleton: REL if the fragment starts with a _REL_KW keyword
    (FROM/JOIN/...), else EXPR. It TOGGLES on every structural keyword (rows 4-5).
  - _REL_KW  = {FROM, JOIN, CROSS, NATURAL, LATERAL, ASOF, POSITIONAL}
  - a keyword is "structural" iff its UPPER form is in STRUCT_KW.

 #  token / situation                              ctx   example (the matched token/span)  action                          emits
 -- ---------------------------------------------  ----  -------------------------------  ------------------------------  --------------------
 1  '(' .. ')' inner head in                       any   (SELECT price FROM t)            subquery: flush run; recurse    "(" <subskeleton> ")"
      {SELECT,WITH,VALUES,FROM,TABLE}                                                     _skel(inner, ctx=EXPR)
 2  '(' .. ')' otherwise (scalar paren)            EXPR  (qty + 1) ,  (sum(x))            fold into run; agg inside ->    (nothing now; -> run)
                                                                                          run.has_agg=1
 3  '(' .. ')' otherwise (paren'd col list)        REL   USING (a, b)  -> the "(a, b)"    emit a generic expr             "EXPR"
 4  keyword in STRUCT_KW and in _REL_KW            any   FROM , JOIN , CROSS             flush run; emit; ctx <- REL     "<KEYWORD>" (UPPER)
      (FROM/JOIN/CROSS/NATURAL/LATERAL/ASOF/...)
 5  keyword in STRUCT_KW, not in _REL_KW           any   SELECT , WHERE , GROUP , ON     flush run; emit; ctx <- EXPR    "<KEYWORD>" (UPPER)
      (SELECT/WHERE/GROUP/HAVING/ORDER/ON/USING/
       QUALIFY/WINDOW/LIMIT/DISTINCT/UNION/
       EXCEPT/INTERSECT/WITH/VALUES/PIVOT/
       UNPIVOT/OVER/TABLE)
 6  identifier, name in `expandable`               REL   sales_v  (a VIEW)               keep distinct (EXPANDS ->       "REL:<name>"
      (view / table-macro / table-func)                                                  a new subtree)
 7  identifier (base table / alias)                REL   sales ,  ss  (in FROM/JOIN)     abstract (a GET leaf is a GET)  "ID"
 8  ','                                            REL   FROM a , b   -> the ","         keep (separates relations=cross)","
 9  anything else (AS, '.', operator, literal,     REL   AS ,  . ,  =  (in FROM)         skip (does not change op-tree)  (nothing)
      non-structural keyword)
 10 identifier followed by '(' whose name is an    EXPR  sum(qty) ,  count(*)            fold into run; run.has_agg=1    (nothing now; -> run)
      aggregate/window fn (per `func_cat`)                                                (induces AGGREGATE/WINDOW)
 11 anything else (identifier, literal, operator,  EXPR  qty ,  5 ,  > ,  AND ,  cost    fold into run; run.nonempty=1   (nothing now; -> run)
      '.', ',', scalar keyword AS/IN/AND/CASE,           (col `cost` / type `double`)     (pure scalar -> no op node)
      non-reserved keyword used as a name)
 12 END of slice                                   --    (run held "qty > 5")            flush run                       "AGG_EXPR" if has_agg
                                                                                                                          else "EXPR" if nonempty
                                                                                                                          else (nothing)

Helpers: _match_paren (find the matching ')'), _has_agg (does a slice contain an agg/window
CALL?), _name_of (strip qualifier + double-quotes from an identifier).

Effect: EXPRESSION clauses (WHERE/HAVING/SELECT/GROUP/ORDER/ON/...) collapse to one
EXPR / AGG_EXPR token (so a whole varying predicate is one symbol), while FROM/JOIN keeps
its relation structure (so JOIN-vs-no-join, base-table-vs-view, and cross-arity split).
Example (52.py {query}):
  SELECT d.d_year AS a, COUNT(DISTINCT ss.seg) AS c FROM ss JOIN dd d ON d.k=ss.k GROUP BY d.d_year
    -> SELECT AGG_EXPR FROM ID ID JOIN ID ID ON EXPR GROUP EXPR     (with-join)
  SELECT ss.q AS a,     COUNT(DISTINCT ss.seg) AS c FROM ss                       GROUP BY ss.q
    -> SELECT AGG_EXPR FROM ID ID GROUP EXPR                        (fact / no-join)  => 2 clusters
"""

from __future__ import annotations
import itertools
import re
import duckdb

# keywords that INDUCE an operator / relation (scalar keywords like IN/AND/CASE excluded)
STRUCT_KW = {
    "SELECT", "FROM", "JOIN", "WHERE", "GROUP", "HAVING", "UNION", "EXCEPT", "INTERSECT",
    "WITH", "ORDER", "LIMIT", "QUALIFY", "WINDOW", "USING", "ON", "CROSS", "NATURAL", "LATERAL",
    "OVER", "DISTINCT", "VALUES", "TABLE", "PIVOT", "UNPIVOT",
    "BY",   # second word of GROUP BY / ORDER BY -> anchor it so the slot is just the expression
            # (PARTITION BY inside OVER(...) sits in a scalar paren that is not walked, so unaffected)
}
_CAT_PRI = {"aggregate": 4, "window": 3, "macro": 2, "table_macro": 1}


def load_func_categories(con: "duckdb.DuckDBPyConnection") -> dict:
    """name(lower) -> non-scalar category {aggregate|window|macro|table_macro} (highest priority
    overload wins). A call to one of these induces an AGGREGATE/WINDOW node (or expands, macro).
    Scalar/table functions are omitted (treated as ordinary identifiers)."""
    cat: dict = {}
    for name, ftype in con.execute(
            "SELECT lower(function_name), function_type FROM duckdb_functions()").fetchall():
        pri = _CAT_PRI.get(ftype, 0)
        if pri > _CAT_PRI.get(cat.get(name, ""), 0):
            cat[name] = ftype
    return cat


def load_reserved_keywords(con: "duckdb.DuckDBPyConnection") -> frozenset:
    """Reserved keywords (lower) -- genuine syntax (AS/ON/IN/AND/CASE/...). A NON-reserved
    keyword token (unreserved / column_name / type_function, e.g. a column called `cost`, or the
    type `double`) is really an identifier in disguise and must be abstracted, not kept."""
    try:
        return frozenset(r[0].lower() for r in con.execute(
            "SELECT keyword_name FROM duckdb_keywords() WHERE keyword_category='reserved'").fetchall())
    except Exception:
        return frozenset()


def load_expandable_relations(con: "duckdb.DuckDBPyConnection") -> frozenset:
    """Relation names(lower) that EXPAND into a subtree -- views + table macros + table-returning
    functions. Swapping one changes the op-tree, so it must NOT be abstracted (unlike a base table)."""
    names = set()
    try:
        names |= {r[0].lower() for r in con.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_type='VIEW'").fetchall()}
    except Exception:
        pass
    try:
        names |= {r[0].lower() for r in con.execute(
            "SELECT DISTINCT lower(function_name) FROM duckdb_functions() "
            "WHERE function_type IN ('table','table_macro')").fetchall()}
    except Exception:
        pass
    return frozenset(names)


def load_table_columns(con: "duckdb.DuckDBPyConnection") -> dict:
    """table(lower) -> frozenset(column names lower), for resolving BARE (unqualified) columns
    to their table -> deciding local vs outer (correlated). Needs the fixed DB's catalog."""
    d: dict = {}
    try:
        for tbl, col in con.execute(
                "SELECT lower(table_name), lower(column_name) FROM information_schema.columns").fetchall():
            d.setdefault(tbl, set()).add(col)
    except Exception:
        pass
    return {k: frozenset(v) for k, v in d.items()}


_def = duckdb.connect()
DEFAULT_FUNC_CAT = load_func_categories(_def)       # built-ins only; pass the real DB for UDFs/macros
DEFAULT_RESERVED = load_reserved_keywords(_def)     # reserved keyword set (DB-independent)
DEFAULT_EXPANDABLE = frozenset()                    # no views by default; pass the real DB for views
DEFAULT_TABLE_COLUMNS: dict = {}                    # empty by default; pass the real DB for bare-col resolution


def _tokens(sql: str):
    """[(text, token_type)] using DuckDB's own lexer (respects strings/comments/quotes)."""
    tk = duckdb.tokenize(sql)
    return [(sql[off:(tk[i + 1][0] if i + 1 < len(tk) else len(sql))].strip(), typ)
            for i, (off, typ) in enumerate(tk)]


def _name_of(text: str) -> str:
    return text.split(".")[-1].strip('"').lower()   # strip qualifier + double quotes


def _skip_call_args(toks, i):
    """toks[i] is the '(' opening a call's args; return index just past the matching ')'."""
    depth, n = 0, len(toks)
    while i < n:
        t = toks[i][0]
        if t == "(":
            depth += 1
        elif t == ")":
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    return i


def is_structure_neutral(fragment: str,
                         func_cat: dict = DEFAULT_FUNC_CAT,
                         expandable: frozenset = DEFAULT_EXPANDABLE) -> bool:
    """True iff `fragment` is a pure scalar expression -> contributes NO logical operator."""
    toks = _tokens(fragment)
    for i, (text, typ) in enumerate(toks):
        if typ == duckdb.token_type.keyword and text.upper() in STRUCT_KW:
            return False                                # SELECT/FROM/JOIN/GROUP/DISTINCT/... -> operator
        if typ in (duckdb.token_type.identifier, duckdb.token_type.keyword):
            name = _name_of(text)
            if name in expandable:
                return False                            # a view / table-macro / table-func -> expands
            nxt = toks[i + 1][0] if i + 1 < len(toks) else ""
            if nxt == "(" and name in func_cat:
                return False                            # sum()/rank()/macro() -> AGGREGATE/WINDOW/expand
    return True


# depth-0 keywords that put us into RELATION context (list of tables / joins)
_REL_KW = {"FROM", "JOIN", "CROSS", "NATURAL", "LATERAL", "ASOF", "POSITIONAL"}
# depth-0 keywords whose following run is an EXPRESSION (collapsed to EXPR)
_EXPR_KW = {"SELECT", "WHERE", "GROUP", "HAVING", "ORDER", "QUALIFY", "WINDOW", "LIMIT",
            "DISTINCT", "UNION", "EXCEPT", "INTERSECT", "WITH", "VALUES", "PIVOT", "UNPIVOT",
            "ON", "USING"}


def _match_paren(toks, i, end):
    """toks[i] == '('; return index just past the matching ')'."""
    depth = 0
    while i < end:
        t = toks[i][0]
        if t == "(":
            depth += 1
        elif t == ")":
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    return end


def _has_agg(toks, i, end, func_cat):
    """True if a slice contains an aggregate/window CALL (name '(' where name is agg/window)."""
    for k in range(i, end):
        if toks[k][1] == duckdb.token_type.identifier:
            nxt = toks[k + 1][0] if k + 1 < end else ""
            if nxt == "(" and func_cat.get(_name_of(toks[k][0])) in ("aggregate", "window"):
                return True
    return False


def _skel(toks, i, end, func_cat, expandable, ctx):
    """Clause-aware op-skeleton of toks[i:end]. `ctx` in {"EXPR","REL"}.
    EXPR context: collapse each maximal scalar run to EXPR (or AGG_EXPR if it holds an
    aggregate/window call) -- so a whole WHERE/HAVING/SELECT predicate is one token regardless
    of its expression. REL context: keep relation structure (tables -> ID / REL:<view>, JOIN,
    commas). Nested subqueries ( SELECT ... ) are recursed (structural)."""
    out = []
    run = [False, False]        # [nonempty, has_agg]

    def flush():
        if run[0]:
            out.append("AGG_EXPR" if run[1] else "EXPR")
        run[0] = run[1] = False

    while i < end:
        text, typ = toks[i]
        if text == "(":
            j = _match_paren(toks, i, end)
            s, e = i + 1, j - 1
            head = toks[s][0].upper() if s < e else ""
            if head in ("SELECT", "WITH", "VALUES", "FROM", "TABLE"):   # a subquery -> recurse
                flush()
                out.append("(")
                out += _skel(toks, s, e, func_cat, expandable, "EXPR")
                out.append(")")
            else:                                          # scalar parenthesized expr
                if ctx == "EXPR":
                    run[0] = True
                    if _has_agg(toks, s, e, func_cat):
                        run[1] = True
                else:                                      # a parenthesized column list in REL (rare)
                    out.append("EXPR")
            i = j
            continue
        up = text.upper()
        if typ == duckdb.token_type.keyword and up in STRUCT_KW:
            flush()
            out.append(up)
            ctx = "REL" if up in _REL_KW else "EXPR"       # ON/USING/SELECT/WHERE/... -> EXPR
            i += 1
            continue
        # ordinary token
        if ctx == "REL":
            if typ == duckdb.token_type.identifier:
                name = _name_of(text)
                out.append("REL:" + name if name in expandable else "ID")
            elif text == ",":
                out.append(",")
            # else (AS, alias-punct, ...) -> skip; keeps relation structure minimal
            i += 1
        else:                                              # EXPR context: accumulate scalar run
            run[0] = True
            if typ == duckdb.token_type.identifier:
                nxt = toks[i + 1][0] if i + 1 < end else ""
                if nxt == "(" and func_cat.get(_name_of(text)) in ("aggregate", "window"):
                    run[1] = True
            i += 1
    flush()
    return out


def op_skeleton(fragment: str,
                func_cat: dict = DEFAULT_FUNC_CAT,
                expandable: frozenset = DEFAULT_EXPANDABLE,
                reserved: frozenset = DEFAULT_RESERVED) -> str:
    """Operator skeleton of a structure-changing fragment (see module docstring). Clause-aware:
    expression clauses collapse to EXPR/AGG_EXPR (so a whole WHERE/HAVING predicate is one
    token), while FROM/JOIN relation structure is preserved (so join-vs-no-join splits)."""
    toks = _tokens(fragment)
    # a leading FROM/JOIN fragment (e.g. 52's `{join}` = "JOIN dim d ON ...") starts in REL context
    head = toks[0][0].upper() if toks else ""
    ctx = "REL" if head in _REL_KW else "EXPR"
    return " ".join(_skel(toks, 0, len(toks), func_cat, expandable, ctx))


# -------------------------------------------------------------------------------------
# Correlation detection (steps 1-3): a hole value that references an OUTER alias makes an
# enclosing subquery CORRELATED -> adds DELIM_JOIN/DELIM_GET -> different op-tree, even though
# the value is a pure scalar predicate ("atomic"). We split such values into a separate cluster.
# Needs the TEMPLATE (to know each hole's scope) -> analyze_template() precomputes, per hole,
# (LOCAL aliases, OUTER aliases). SOUND for QUALIFIED refs (alias.col); bare columns need the
# catalog (see module docstring caveat).
# -------------------------------------------------------------------------------------
_HOLE_RE = re.compile(r"\{(\w+)\}")


def _sentinel(h: str) -> str:
    return "hole_%s_x" % h


def _scan_top_level(toks, i, end):
    """Return (items, nested): depth-0 tokens as (k,text,typ), and nested paren spans (s,e) with
    toks[s]=='(' and toks[e]==')' (their interior scanned separately)."""
    items, nested, k = [], [], i
    while k < end:
        t, ty = toks[k]
        if t == "(":
            d, s = 0, k
            while k < end:
                if toks[k][0] == "(":
                    d += 1
                elif toks[k][0] == ")":
                    d -= 1
                    if d == 0:
                        break
                k += 1
            nested.append((s, k))
            items.append((s, "(", None))
            k += 1
            continue
        items.append((k, t, ty))
        k += 1
    return items, nested


def _from_refs(toks, i, end):
    """(aliases, tables) introduced by FROM/JOIN at THIS scope depth (skips nested parens).
    `aliases` = every identifier in a table ref (table name AND its alias, so both `sales.x` and
    `s.x` resolve); `tables` = the base-table NAME of each ref (first identifier), for bare-column
    catalog lookup."""
    items, _ = _scan_top_level(toks, i, end)
    al, tbl, j = set(), set(), 0
    while j < len(items):
        _, t, ty = items[j]
        if ty == duckdb.token_type.keyword and t.upper() in ("FROM", "JOIN"):
            j += 1
            first = True                                # first identifier of a ref = table name
            while j < len(items):
                _, tt, tty = items[j]
                if tt == "(":
                    j += 1; first = True; continue      # derived table -> its alias follows
                if tty == duckdb.token_type.identifier:
                    nm = _name_of(tt)
                    al.add(nm)
                    if first:
                        tbl.add(nm); first = False
                    j += 1; continue
                if tt == ",":
                    j += 1; first = True; continue
                if tty == duckdb.token_type.keyword and tt.upper() == "AS":
                    j += 1; continue
                break
            continue
        j += 1
    return al, tbl


def _corr_of_paren(toks, s):
    """Is the subquery opened at toks[s]=='(' correlatable (can see outer columns)?"""
    j = s - 1
    while j >= 0 and toks[j][0].strip() == "":
        j -= 1
    p = toks[j][0].upper() if j >= 0 else ""
    if p in ("FROM", "JOIN", ","):
        return False                                    # derived table (non-lateral) -> no outer
    if p == "AS":
        return False                                    # CTE body -> no outer
    return True                                         # EXISTS/IN/=/scalar/LATERAL/WHERE context


def analyze_template(template: str) -> dict:
    """Return {hole_name: scope} from TEMPLATE tokens (step 1-2), where
    scope = (local_aliases, outer_aliases, local_tables, outer_tables).
    outer_* non-empty => the hole sits in a correlatable subquery; a ref in its value that binds
    to an outer relation is a correlated reference (step 3)."""
    holes = set(_HOLE_RE.findall(template))
    s, smap = template, {}
    for h in holes:
        s = s.replace("{%s}" % h, " %s " % _sentinel(h))
        smap[_sentinel(h)] = h
    toks = _tokens(s)
    out: dict = {}

    def parse(i, end, outer_al, outer_tbl, inherited=None):
        if inherited is not None:
            local_al, local_tbl = inherited
        else:
            local_al, local_tbl = _from_refs(toks, i, end)
        items, nested = _scan_top_level(toks, i, end)
        for _, t, ty in items:
            if ty == duckdb.token_type.identifier and t in smap:
                out[smap[t]] = (frozenset(local_al), frozenset(outer_al),
                                frozenset(local_tbl), frozenset(outer_tbl))
        for ps, pe in nested:
            head = toks[ps + 1][0].upper() if ps + 1 < pe else ""
            if head in ("SELECT", "WITH", "VALUES", "FROM", "TABLE"):        # a subquery scope
                if _corr_of_paren(toks, ps):
                    parse(ps + 1, pe, outer_al | local_al, outer_tbl | local_tbl)
                else:
                    parse(ps + 1, pe, set(), set())
            else:                                                            # scalar paren: same scope
                parse(ps + 1, pe, outer_al, outer_tbl, inherited=(local_al, local_tbl))

    parse(0, len(toks), set(), set())
    return out


def _cols_of(tables, table_columns):
    out = set()
    for t in tables:
        out |= table_columns.get(t, frozenset())
    return out


def _is_correlated(fragment: str, scope, table_columns: dict = DEFAULT_TABLE_COLUMNS) -> bool:
    """True iff a ref in `fragment` binds to an OUTER relation.
    scope = (local_aliases, outer_aliases, local_tables, outer_tables).
      - QUALIFIED ref `alias.col`: outer iff alias in (outer_aliases - local_aliases)  [token-only].
      - BARE col: outer iff col is NOT a column of any local table but IS of an outer table
        [needs table_columns from the fixed DB]."""
    local_al, outer_al, local_tbl, outer_tbl = scope
    if not outer_al and not outer_tbl:
        return False
    toks = _tokens(fragment)
    n = len(toks)
    for k in range(n):
        t, ty = toks[k]
        if ty != duckdb.token_type.identifier:
            continue
        prv = toks[k - 1][0] if k > 0 else ""
        nxt = toks[k + 1][0] if k + 1 < n else ""
        name = _name_of(t)
        if nxt == ".":                                  # qualifier of a qualified ref
            if name in (outer_al - local_al):
                return True
            continue
        if prv == ".":                                  # column part of a qualified ref -> already judged
            continue
        if nxt == "(":                                  # function call name
            continue
        # BARE column: resolve via catalog
        local_cols = _cols_of(local_tbl, table_columns)
        outer_cols = _cols_of(outer_tbl, table_columns)
        if name not in local_cols and name in outer_cols:
            return True
    return False


def hole_signature(fragment: str,
                   func_cat: dict = DEFAULT_FUNC_CAT,
                   expandable: frozenset = DEFAULT_EXPANDABLE,
                   reserved: frozenset = DEFAULT_RESERVED,
                   skeleton_fn=None,
                   scope=None,
                   table_columns: dict = DEFAULT_TABLE_COLUMNS) -> str:
    """Signature of what `fragment` contributes to the op-tree at its slot. If `scope` (from
    analyze_template) is given and the value is a correlated reference, a '|COR' tag is appended so
    correlated and uncorrelated values split (they decorrelate into DELIM -> different op-tree)."""
    cor = "|COR" if (scope is not None and _is_correlated(fragment, scope, table_columns)) else ""
    toks = _tokens(fragment)
    # (2) bare function-name hole: the call parens are in the template, e.g. `{f}(qty)`.
    if len(toks) == 1 and toks[0][1] == duckdb.token_type.identifier:
        name = _name_of(toks[0][0])
        if name in func_cat:
            return "FN:" + func_cat[name] + cor         # aggregate/window/macro -> keyed by category
    # (1) structure-neutral scalar expression
    if is_structure_neutral(fragment, func_cat, expandable):
        return "EPS" + cor
    # (3) structure-changing -> operator skeleton
    if skeleton_fn is not None:
        return "SKEL:" + skeleton_fn(fragment) + cor
    return "SKEL:" + op_skeleton(fragment, func_cat, expandable, reserved) + cor


def untangle_template(template_id, holes: dict,
                      func_cat: dict = DEFAULT_FUNC_CAT,
                      expandable: frozenset = DEFAULT_EXPANDABLE,
                      reserved: frozenset = DEFAULT_RESERVED,
                      skeleton_fn=None,
                      scopes: dict = None,
                      table_columns: dict = DEFAULT_TABLE_COLUMNS):
    """f_B. Return a hashable key for one candidate = (template_id, per-hole signatures).
    `holes` maps hole-name -> the substituted fragment string. Equal key => identical
    unoptimized op-type+tree structure (see module docstring / correctness sketch).
    `scopes` (from analyze_template) + `table_columns` (from load_table_columns) enable
    correlation splitting per hole (qualified refs need only scopes; bare cols need table_columns)."""
    scopes = scopes or {}

    def sig1(h, v):
        return hole_signature(v, func_cat, expandable, reserved, skeleton_fn,
                              scopes.get(h), table_columns)

    return (template_id, tuple(sorted((h, sig1(h, v)) for h, v in holes.items())))


def partition(template_id, assignments,
              func_cat: dict = DEFAULT_FUNC_CAT,
              expandable: frozenset = DEFAULT_EXPANDABLE,
              reserved: frozenset = DEFAULT_RESERVED,
              skeleton_fn=None,
              scopes: dict = None,
              table_columns: dict = DEFAULT_TABLE_COLUMNS) -> dict:
    """Untangle a sweep: group `assignments` (each a dict hole->fragment) by structure.
    Returns {key: [assignment, ...]} -- one bucket per atomic template. Pass `scopes` (from
    analyze_template(template_str)) and `table_columns` (from load_table_columns(con)) to also
    split correlated vs uncorrelated hole values (incl. bare-column correlation).

    NOTE: this walks the cartesian product of the hole value-lists (one `assignment` per
    instantiated query) -- O(product of hole sizes). When you only need the atomic-template
    structure, use `cluster_holes` (+ `compose_buckets`) instead: it clusters each hole's list
    ONCE -- O(sum of hole sizes) -- because a hole's signature never depends on other holes."""
    buckets: dict = {}
    for a in assignments:
        key = untangle_template(template_id, a, func_cat, expandable, reserved,
                                skeleton_fn, scopes, table_columns)
        buckets.setdefault(key, []).append(a)
    return buckets


# =====================================================================================
# FAST PATH -- per-hole clustering.
# A hole's signature depends only on (its own value, the template-level scope, the fixed
# catalog), never on the other holes' values. So the whole-query key is just the tuple of
# per-hole signatures, and the set of atomic templates is exactly the CARTESIAN PRODUCT of
# the per-hole signature classes. Clustering each hole's list once costs sum(sizes) instead
# of the product(sizes) of instantiating every query.
# =====================================================================================
def cluster_holes(template_id, hole_values: dict,
                  func_cat: dict = DEFAULT_FUNC_CAT,
                  expandable: frozenset = DEFAULT_EXPANDABLE,
                  reserved: frozenset = DEFAULT_RESERVED,
                  skeleton_fn=None,
                  scopes: dict = None,
                  table_columns: dict = DEFAULT_TABLE_COLUMNS) -> dict:
    """Cluster each hole INDEPENDENTLY. `hole_values` maps hole-name -> the list of candidate
    fragments for THAT hole (i.e. con.loop's per-hole kw lists -- NOT the product). Returns
    {hole: {signature: [values]}}. `scopes` (from analyze_template on the ORIGINAL template)
    supplies each hole's lexical scope; keep it at template level -- it is candidate-independent."""
    scopes = scopes or {}
    out: dict = {}
    for h, values in hole_values.items():
        buckets: dict = {}
        seen = set()
        for v in values:
            if v in seen:                      # dedup identical fragments within a hole
                continue
            seen.add(v)
            s = hole_signature(v, func_cat, expandable, reserved,
                               skeleton_fn, scopes.get(h), table_columns)
            buckets.setdefault(s, []).append(v)
        out[h] = buckets
    return out


def num_atomic_templates(per_hole: dict) -> int:
    """#atomic templates = product over holes of (#distinct per-hole signatures)."""
    n = 1
    for buckets in per_hole.values():
        n *= max(1, len(buckets))
    return n


def compose_buckets(template_id, per_hole: dict):
    """Expand per-hole clusters into the full atomic templates WITHOUT materializing the
    product of instantiated queries. Yields (key, {hole: [values]}) -- key is the same
    hashable key `untangle_template` would produce for any member. #yields = product of
    per-hole signature counts (see num_atomic_templates)."""
    holes = sorted(per_hole)
    per = [sorted(per_hole[h].items()) for h in holes]     # each: [(sig, [values]), ...]
    for combo in itertools.product(*per):
        key = (template_id, tuple((h, sig) for h, (sig, _) in zip(holes, combo)))
        members = {h: vals for h, (sig, vals) in zip(holes, combo)}
        yield key, members


# =====================================================================================
# MINIMIZATION -- anti-unify a cluster into (skeleton template, atomic sub-holes).
# A cluster's members share one op_skeleton, so segmenting each at the structural anchors
# (STRUCT_KW / subquery parens / REL commas) yields the SAME segment sequence. Within each
# variable slot we factor the longest common token prefix+suffix (structural OR literal, e.g.
# `WHEN..THEN 1`, `count(distinct .)`) into the template, leaving only the varying middle as a
# sub-hole -> every residual sub-hole is as small as possible (structure-neutral in the common
# case; a lone bare name/view atom otherwise).
# =====================================================================================
def _otokens(sql: str):
    """[(char_start, char_end, stripped_text, token_type)] over `sql`; char spans are contiguous
    (each token's end == next token's start) so any run reconstructs exactly by slicing `sql`."""
    tk = duckdb.tokenize(sql)
    out = []
    for i, (off, typ) in enumerate(tk):
        nxt = tk[i + 1][0] if i + 1 < len(tk) else len(sql)
        out.append((off, nxt, sql[off:nxt].strip(), typ))
    return out


def _match_paren_o(otoks, i, end):
    depth = 0
    while i < end:
        t = otoks[i][2]
        if t == "(":
            depth += 1
        elif t == ")":
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    return end


def _segments(otoks, i, end, ctx):
    """Partition otoks[i:end] into ordered segments (covering every token, no gaps):
      ("KW", a)         -- a structural anchor at token index a (keyword / paren / REL comma)
      ("SLOT", a, b)    -- a variable run over token indices [a,b)
    Mirrors _skel's control flow, so two fragments with equal op_skeleton segment identically."""
    segs = []
    run = None                                   # start index of the current SLOT run

    def flush(upto):
        nonlocal run
        if run is not None:
            segs.append(("SLOT", run, upto))
            run = None

    while i < end:
        text = otoks[i][2]
        typ = otoks[i][3]
        up = text.upper()
        if text == "(":
            j = _match_paren_o(otoks, i, end)
            s, e = i + 1, j - 1
            head = otoks[s][2].upper() if s < e else ""
            if head in ("SELECT", "WITH", "VALUES", "FROM", "TABLE"):      # subquery -> recurse
                flush(i)
                segs.append(("KW", i))                                     # "("
                segs += _segments(otoks, s, e, "EXPR")
                segs.append(("KW", j - 1))                                 # ")"
                i = j
                continue
            if run is None:                                               # scalar paren -> part of a run
                run = i
            i = j
            continue
        if typ == duckdb.token_type.keyword and up in STRUCT_KW:
            flush(i)
            segs.append(("KW", i))
            ctx = "REL" if up in _REL_KW else "EXPR"
            i += 1
            continue
        if ctx == "REL" and text == ",":
            flush(i)
            segs.append(("KW", i))
            i += 1
            continue
        if run is None:
            run = i
        i += 1
    flush(end)
    return segs


def _key(otok):
    """Normalized token identity for common-prefix/suffix matching (case-insensitive)."""
    return (otok[3], otok[2].lower())


def _common_prefix(seqs):
    m = min(len(s) for s in seqs)
    k = 0
    while k < m and all(_key(s[k]) == _key(seqs[0][k]) for s in seqs):
        k += 1
    return k


def _common_suffix(seqs, cap):
    """Longest suffix common to all, not overlapping the already-consumed prefix (per-seq cap)."""
    m = min(len(s) for s in seqs)
    limit = min(m, cap)                                  # never consume past what prefix left
    k = 0
    while k < limit and all(_key(s[len(s) - 1 - k]) == _key(seqs[0][len(seqs[0]) - 1 - k]) for s in seqs):
        k += 1
    return k


def minimize_cluster(values: list, name: str):
    """Anti-unify a cluster of hole VALUES (all sharing one op_skeleton) into a skeleton with
    atomic sub-holes. Returns (fragment, subholes): `fragment` is the rewritten hole body with
    `{sub}` placeholders, `subholes` an ORDERED list of (sub_name, [per-member values]).
    Substituting member i's sub-values into `fragment` reproduces member i (member 0 exactly;
    others up to whitespace/case in the shared frame). If members don't segment congruently it
    falls back to one whole-value sub-hole (no minimization, always sound)."""
    per = [(_otokens(v), v) for v in values]
    def ctx0(otoks):
        return "REL" if (otoks and otoks[0][2].upper() in _REL_KW) else "EXPR"
    segs0 = _segments(per[0][0], 0, len(per[0][0]), ctx0(per[0][0]))
    seg_lists = []
    for otoks, _ in per:
        sl = _segments(otoks, 0, len(otoks), ctx0(otoks))
        if len(sl) != len(segs0) or [s[0] for s in sl] != [s[0] for s in segs0]:
            return "{%s}" % name, [(name, list(values))]     # incongruent -> no minimization
        seg_lists.append(sl)

    # Pass 1: per SLOT, compute (prefix p, suffix s) and whether a varying middle remains.
    plan = {}                                                # si -> (p, s, has_hole)
    for si, seg in enumerate(segs0):
        if seg[0] != "SLOT":
            continue
        toks_per = [otks[sl[si][1]:sl[si][2]] for (otks, _), sl in zip(per, seg_lists)]
        p = _common_prefix(toks_per)
        s = _common_suffix(toks_per, cap=min(len(t) for t in toks_per) - p)
        has_hole = any(len(t) - p - s > 0 for t in toks_per)
        plan[si] = (p, s, has_hole)
    n_holes = sum(1 for v in plan.values() if v[2])

    # Pass 2: build the fragment (from member-0 source) and collect sub-hole value lists.
    out, subholes, ctr = [], [], [0]
    sql0, otoks0 = per[0][1], per[0][0]

    def new_name():
        i = ctr[0]; ctr[0] += 1
        return name if n_holes == 1 else "%s_%d" % (name, i)

    for si, seg in enumerate(segs0):
        if seg[0] == "KW":
            a = seg[1]
            out.append(sql0[otoks0[a][0]:otoks0[a][1]])      # keyword + its trailing whitespace
            continue
        p, s, has_hole = plan[si]
        a0, b0 = seg_lists[0][si][1], seg_lists[0][si][2]
        slot_start, slot_end = otoks0[a0][0], otoks0[b0 - 1][1]
        if not has_hole:                                     # slot constant -> copy verbatim
            out.append(sql0[slot_start:slot_end])
            continue
        mid_start = otoks0[a0 + p][0]                        # first middle token start
        out.append(sql0[slot_start:mid_start])               # prefix literal (+ its trailing ws)
        nm = new_name()                                      # varying middle -> sub-hole
        vals = []
        for (otks, sqlm), sl in zip(per, seg_lists):
            am, bm = sl[si][1], sl[si][2]
            ms, me = am + p, bm - s
            vals.append(sqlm[otks[ms][0]:otks[me - 1][1]].strip() if me > ms else "")
        subholes.append((nm, vals))
        out.append("{%s}" % nm)
        mid_raw_end = otoks0[(b0 - s) - 1][1]                # end (incl ws) of member-0 middle
        gap_start = mid_start + len(sql0[mid_start:mid_raw_end].rstrip())  # after stripped middle
        out.append(sql0[gap_start:slot_end])                 # gap ws + common suffix + trailing ws
    return "".join(out).strip(), subholes


# =====================================================================================
# LOCKSTEP atomic decomposition -- ONE per-value token walk yields BOTH the cluster
# signature AND the concrete atomic-slot values. Grouping by signature then aligns the slots
# for free (no n-ary pass). Target = ATOMICITY (each slot = a structure-neutral hole), not
# MINIMALITY (minimize_cluster factors shared tokens WITHIN a slot -> smaller templates, n-ary).
# =====================================================================================
def _atomize(value: str, func_cat, expandable, reserved, scope, table_columns):
    """Single walk over `value`: returns (key, pieces).
      key    -- the same cluster signature hole_signature would give (so grouping is unchanged)
      pieces -- ordered [("LIT", text) | ("SLOT", value_text, trailing_ws)] reconstructing `value`;
                each SLOT is one op_skeleton slot -> one atomic sub-hole carrying value_text."""
    key = hole_signature(value, func_cat, expandable, reserved, None, scope, table_columns)
    otoks = _otokens(value)
    ctx = "REL" if (otoks and otoks[0][2].upper() in _REL_KW) else "EXPR"
    pieces = []
    for seg in _segments(otoks, 0, len(otoks), ctx):
        if seg[0] == "KW":
            a = seg[1]
            pieces.append(("LIT", value[otoks[a][0]:otoks[a][1]]))
        else:
            a, b = seg[1], seg[2]
            raw = value[otoks[a][0]:otoks[b - 1][1]]
            pieces.append(("SLOT", raw.strip(), raw[len(raw.rstrip()):]))
    return key, pieces


def _atomic_template(hole: str, pieces):
    """Build a fragment for `hole` from member-0 `pieces`, naming slots hole / hole_0,hole_1,..."""
    nslot = sum(1 for p in pieces if p[0] == "SLOT")
    out, names, i = [], [], 0
    for p in pieces:
        if p[0] == "LIT":
            out.append(p[1])
        else:
            nm = hole if nslot == 1 else "%s_%d" % (hole, i)
            names.append(nm)
            out.append("{%s}" % nm + p[2])
            i += 1
    return "".join(out).strip(), names


# =====================================================================================
# PUBLIC top-level API.
# =====================================================================================
def untangle(template: str,
             func_cat: dict = DEFAULT_FUNC_CAT,
             expandable: frozenset = DEFAULT_EXPANDABLE,
             reserved: frozenset = DEFAULT_RESERVED,
             skeleton_fn=None,
             table_columns: dict = DEFAULT_TABLE_COLUMNS,
             mode: str = "atomic",
             **holes) -> list:
    """Untangle one duckloop sweep into its ATOMIC TEMPLATES.

    Input  (mirrors con.loop):
        untangle(template_str, hole1=[v, ...], hole2=[v, ...], ...)
        (catalog is optional: func_cat / expandable / reserved / table_columns from the fixed DB;
         defaults are DuckDB built-ins -- pass the real catalog for UDFs/macros/views/bare-cols.)

    `mode`:
      "atomic"  (default) -- LOCKSTEP: one per-value token walk yields both the cluster signature
                 and the concrete atomic-slot values, so clustering and decomposition happen
                 together. Each op_skeleton slot becomes one sub-hole (structure-neutral, except an
                 AGG_EXPR / REL:view slot is structure-CONSTANT-within-cluster; see note).
      "minimal" -- decompose AFTER clustering and additionally anti-unify shared tokens WITHIN each
                 slot (n-ary), giving the smallest templates (e.g. `count(distinct {arg})`).
      "none"    -- no decomposition: each hole -> its cluster's full value list.

    Output: a list of atomic templates, each a dict
        {"template": <template with this cluster's frame spliced in, {sub} placeholders>,
         "signatures": {orig_hole: op-signature, ...},
         <sub_hole>: [values], ...}

    Every candidate in one item instantiates to the SAME unoptimized op-type+tree, and holes are
    correlation-consistent (the |COR split keeps a cluster uniformly correlated or not).
    #items = product over holes of #distinct per-hole signatures.

    NOTE (atomicity vs neutrality): a scalar/EXPR or base-table/ID slot is structure-neutral (your
    (a)). An AGG_EXPR or REL:view slot is structure-CONSTANT within its cluster (it induces a fixed
    AGGREGATE/WINDOW/expansion) but not neutral; making it neutral means pushing the call/view frame
    into the template -- that is `mode="minimal"`, and it is irreducible when the callee/view NAME
    itself varies (then a lone bare-name atom remains, in either mode).

    NB: items enumerate the cartesian product of per-hole clusters. A cross-hole con.loop
    `where=`/`distinct=` only prunes combinations; the structure/grouping is unaffected."""
    scopes = analyze_template(template)
    out = []

    if mode == "atomic":
        # LOCKSTEP: per hole, one walk per value gives (key, pieces); group by key.
        per_hole_atomic = {}
        for hole, values in holes.items():
            scope = scopes.get(hole)
            buckets = {}
            for v in values:
                key, pieces = _atomize(v, func_cat, expandable, reserved, scope, table_columns)
                slot_vals = [p[1] for p in pieces if p[0] == "SLOT"]
                b = buckets.get(key)
                if b is None:
                    buckets[key] = b = {"pieces": pieces, "slots": [[] for _ in slot_vals]}
                for lst, sv in zip(b["slots"], slot_vals):
                    lst.append(sv)
            per_hole_atomic[hole] = buckets
        hole_names = sorted(per_hole_atomic)
        per = [sorted(per_hole_atomic[h].items()) for h in hole_names]
        for combo in itertools.product(*per):
            tmpl, item = template, {"signatures": {}}
            for h, (key, data) in zip(hole_names, combo):
                frag, names = _atomic_template(h, data["pieces"])
                tmpl = tmpl.replace("{%s}" % h, frag)
                item["signatures"][h] = key
                for nm, vals in zip(names, data["slots"]):
                    item[nm] = vals
            item["template"] = tmpl
            out.append(item)
        return out

    # "minimal" / "none": cluster first, then (optionally) anti-unify within each cluster.
    per_hole = cluster_holes(template, holes, func_cat, expandable, reserved,
                             skeleton_fn, scopes, table_columns)
    for key, members in compose_buckets(template, per_hole):
        item = {"template": template, "signatures": dict(key[1])}
        if mode == "none":
            item.update(members)
            out.append(item)
            continue
        tmpl = template
        for hole, values in members.items():
            frag, subs = minimize_cluster(list(values), hole)
            tmpl = tmpl.replace("{%s}" % hole, frag)
            for sub_name, sub_vals in subs:
                item[sub_name] = sub_vals
        item["template"] = tmpl
        out.append(item)
    return out


# =====================================================================================
# ROW-BASED atomic untangle: preserves the 1-1 mapping to instantiated queries.
# Each atomic template stores its queries as a LIST OF TUPLES (one tuple per instantiated
# query = that query's sub-hole values, in `columns` order) -- NOT per-sub-hole lists
# (those lose the pairing and, across holes, can even differ in length).
# =====================================================================================
def _render(template: str, mapping: dict) -> str:
    s = template
    for k, v in mapping.items():
        s = s.replace("{%s}" % k, v)
    return s


def untangle_rows(template: str,
                  assignments: list,
                  func_cat: dict = DEFAULT_FUNC_CAT,
                  expandable: frozenset = DEFAULT_EXPANDABLE,
                  reserved: frozenset = DEFAULT_RESERVED,
                  table_columns: dict = DEFAULT_TABLE_COLUMNS,
                  verify: bool = True) -> list:
    """Atomic untangle driven by the ACTUAL instantiated queries `assignments` (each a dict
    {hole: value} -- e.g. from cluster_shapes.assignments_from_lists, which honors where/distinct).
    Returns a list of atomic templates, each a dict:
        {"template":   <atomic template with {sub-hole} placeholders>,
         "signatures": {orig_hole: signature, ...},
         "columns":    [sub_hole_name, ...],            # tuple layout
         "rows":       [(v0, v1, ...), ...]}            # one tuple per instantiated query
    Guarantee (checked when verify=True): the rows across all atomic templates are in 1-1
    correspondence with `assignments` -- same count, and each row re-renders (its atomic
    template) to the SAME query the original template renders from its assignment."""
    scopes = analyze_template(template)
    holes_sorted = sorted({h for a in assignments for h in a})
    cache = {}                                              # (hole,value) -> (sig, pieces)

    def atom(hole, value):
        k = (hole, value)
        if k not in cache:
            cache[k] = _atomize(value, func_cat, expandable, reserved,
                                scopes.get(hole), table_columns)
        return cache[k]

    groups = {}                                            # atomic key -> item
    order = []
    for a in assignments:
        per = {h: atom(h, a[h]) for h in holes_sorted}
        akey = tuple((h, per[h][0]) for h in holes_sorted)
        g = groups.get(akey)
        if g is None:
            tmpl, columns = template, []
            for h in holes_sorted:
                frag, names = _atomic_template(h, per[h][1])   # frame from FIRST member
                tmpl = tmpl.replace("{%s}" % h, frag)
                columns += names
            g = {"template": tmpl, "signatures": {h: per[h][0] for h in holes_sorted},
                 "columns": columns, "rows": []}
            groups[akey] = g
            order.append(akey)
        row = []
        for h in holes_sorted:
            row += [p[1] for p in per[h][1] if p[0] == "SLOT"]
        g["rows"].append(tuple(row))

    items = [groups[k] for k in order]

    if verify:
        norm = lambda s: " ".join(s.split())
        total = sum(len(g["rows"]) for g in items)
        assert total == len(assignments), \
            "count changed: %d rows vs %d assignments" % (total, len(assignments))
        # 1-1: re-render each assignment through its atomic template; must match the original.
        ri = {id(g): 0 for g in items}
        for a in assignments:
            per = {h: atom(h, a[h]) for h in holes_sorted}
            akey = tuple((h, per[h][0]) for h in holes_sorted)
            g = groups[akey]
            row = g["rows"][ri[id(g)]]; ri[id(g)] += 1
            got = norm(_render(g["template"], dict(zip(g["columns"], row))))
            want = norm(_render(template, a))
            assert got == want, "1-1 mismatch:\n  atomic=%s\n  orig  =%s" % (got[:200], want[:200])
    return items


# =====================================================================================
# self-test: a battery of HOLE TYPES (positions x formats), mirroring test_ast_rewrite.py,
# each with the EXPECTED number of op-type+tree clusters.
# =====================================================================================
if __name__ == "__main__":
    import itertools

    con = duckdb.connect()
    con.execute("CREATE TABLE sales(id INT, cust_id INT, item_id INT, region TEXT, channel TEXT, "
                "qty INT, price DOUBLE, sold_year INT)")
    con.execute("CREATE TABLE customers(cust_id INT, gender TEXT, city TEXT, age INT)")
    con.execute("CREATE TABLE items(item_id INT, category TEXT, brand TEXT, cost DOUBLE)")
    con.execute("CREATE VIEW sales_v AS SELECT * FROM sales")          # a VIEW (expands)
    FC = load_func_categories(con)
    EX = load_expandable_relations(con)
    RS = load_reserved_keywords(con)

    # (name, holes={hole:[values]}, expected_clusters, note)
    BAT = [
        # ---- scalar-expression holes -> all EPS -> 1 cluster ----
        ("select-item-expr", {"e": ["qty*price", "qty+1", "price"]}, 1, "scalar expr in SELECT"),
        ("where-conjunct",   {"p": ["qty > 5", "price < 10", "channel = 'web'"]}, 1, "predicate hole"),
        ("where-whole",      {"p": ["qty > 5", "price < 10"]}, 1, "whole WHERE predicate"),
        ("group-by-key",     {"g": ["region", "channel", "sold_year"]}, 1, "GROUP key column"),
        ("order-by",         {"o": ["qty", "price", "sold_year"]}, 1, "ORDER BY column"),
        ("in-list",          {"vals": ["'web'", "'web','store'", "'call'"]}, 1, "IN-list (varying length)"),
        ("case-expr",        {"c": ["qty > 5", "price > 50", "region = 'east'"]}, 1, "predicate inside CASE"),
        ("cast-attr",        {"a": ["CASE WHEN qty<=24 THEN 1 ELSE 0 END",
                                     "CASE WHEN price>50 THEN 1 ELSE 0 END"]}, 1, "CASE attr (40.py-like)"),
        ("join-cond",        {"p": ["a.region = b.region", "a.qty > b.qty"]}, 1, "self-join condition"),
        # ---- WHOLE-CLAUSE holes (the hole VALUE includes the clause keyword) ----
        ("where-clause",     {"w": ["WHERE qty > 5", "WHERE price < 10", "WHERE channel = 'web'"]}, 1,
                             "whole WHERE clause, varying predicate -> still one FILTER -> 1"),
        ("where-optional",   {"w": ["WHERE qty > 5", ""]}, 2,
                             "WHERE present vs absent -> FILTER present vs not -> 2"),
        ("where-agg-in-having", {"w": ["HAVING sum(qty) > 5", "HAVING count(*) > 3"]}, 1,
                             "whole HAVING clause over an aggregate -> 1"),
        # ---- aggregation holes ----
        ("having-pred",      {"h": ["sum(qty) > 100", "count(*) > 3", "avg(price) > 5"]}, 1,
                             "HAVING over an aggregate (args collapsed -> 1)"),
        ("agg-fn",           {"f": ["sum", "avg", "max", "min"]}, 1,
                             "bare aggregate NAME hole -> FN:aggregate -> 1"),
        ("agg-vs-scalar",    {"f": ["sum", "avg", "abs", "ceil"]}, 2,
                             "aggregate vs scalar function name -> 2 (AGGREGATE vs PROJECTION)"),
        # ---- from-table / relation holes ----
        ("from-base-tables", {"tbl": ["sales", "customers", "items"]}, 1,
                             "base table hole -> all GET leaves -> 1 (op-type+tree)"),
        ("from-table-vs-view", {"tbl": ["sales", "sales_v"]}, 2,
                             "base table vs VIEW -> 2 (view expands)"),
        # ---- whole-subquery holes ----
        ("query-single",     {"query": ["SELECT price AS x FROM sales",
                                         "SELECT qty AS x FROM sales",
                                         "SELECT cost AS x FROM items"]}, 1,
                             "{query} = a scalar subquery, same shape -> 1"),
        ("query-join-vs-fact", {"query": [
            "SELECT d.d_year AS a, COUNT(DISTINCT ss.seg) AS c FROM ss JOIN dd d ON d.k=ss.k GROUP BY d.d_year",
            "SELECT i.p AS a, COUNT(DISTINCT ss.seg) AS c FROM ss JOIN it i ON i.k=ss.k GROUP BY i.p",
            "SELECT ss.q AS a, COUNT(DISTINCT ss.seg) AS c FROM ss GROUP BY ss.q"]}, 2,
                             "{query} with JOIN (x2) vs no-join -> 2 (52.py-like)"),
        # ---- window / multi-hole ----
        ("window-partition", {"g": ["region", "channel"]}, 1, "window PARTITION BY column"),
        ("two-holes-groupby", {"a": ["region", "channel"], "b": ["sold_year", "channel"]}, 1,
                             "two column holes"),
    ]

    print(f"{'test':22} {'clusters':>8} {'expected':>8}  verdict   note")
    print("-" * 100)
    npass = 0
    for name, holes, expected, note in BAT:
        keys = list(holes)
        assigns = [dict(zip(keys, combo)) for combo in itertools.product(*(holes[k] for k in keys))]
        buckets = partition(name, assigns, func_cat=FC, expandable=EX, reserved=RS)
        got = len(buckets)
        ok = got == expected
        npass += ok
        verdict = "PASS" if ok else ("OVER-SPLIT" if got > expected else "UNSOUND-MERGE")
        print(f"{name:22} {got:>8} {expected:>8}  {verdict:9} {note}")
    print("-" * 100)
    print(f"{npass}/{len(BAT)} hole-type tests match expected cluster count "
          f"(SOUND = never UNSOUND-MERGE; OVER-SPLIT is safe but sub-optimal)")

    # ---- correlation splitting (steps 1-3): needs the TEMPLATE (scopes) + catalog (bare cols) ----
    print("\n=== correlation splitting (predicate hole in a subquery) ===")
    TC = load_table_columns(con)                        # <- fixed-DB catalog: column -> table
    tmpl = "SELECT s.id FROM sales s WHERE EXISTS (SELECT 1 FROM items i WHERE {c})"
    scopes = analyze_template(tmpl)
    la, oa, lt, ot = scopes["c"]
    print(f"  hole c scope: local_tables={set(lt)}  outer_tables={set(ot)}")
    for lab, vals, exp in [
        ("qualified: local vs outer", ["i.cost > 5", "i.item_id = s.item_id"], 2),
        ("qualified: both local",     ["i.cost > 5", "i.item_id > 0"], 1),
        ("BARE: local vs outer col",  ["brand = 'x'", "region = 'east'"], 2),   # brand in items, region in sales
        ("BARE: both local",          ["brand = 'x'", "category = 'A'"], 1)]:   # both items columns
        b = partition("exists", [{"c": v} for v in vals], func_cat=FC, expandable=EX,
                      reserved=RS, scopes=scopes, table_columns=TC)
        v = "PASS" if len(b) == exp else "FAIL"
        print(f"  {lab:26} -> {len(b)} cluster(s) (expect {exp}) {v}   {[k[1][0][1] for k in b]}")

    # ---- minimization (anti-unify a cluster into skeleton + atomic sub-holes) ----
    print("\n=== minimize_cluster round-trip (reconstruct each member) ===")
    _norm = lambda s: " ".join(s.split())
    def _subst(frag, subs, i):
        s = frag
        for nm, vv in subs:
            s = s.replace("{%s}" % nm, vv[i])
        return s
    MIN = [
        ("p",  ["WHEN qty>1 THEN 1", "WHEN price<2 THEN 1"], 1),   # WHEN/THEN/1 -> template
        ("agg",["count(distinct x)", "count(distinct y)"], 1),     # count(distinct .) -> template
        ("e",  ["qty::DOUBLE", "price::DOUBLE", "cost::DOUBLE"], 1),# ::DOUBLE -> template
        ("j",  ["SELECT a FROM t JOIN d ON t.k=d.k",               # multi-slot: table + ON
                "SELECT a FROM t JOIN e ON t.m=e.m"], 2),
    ]
    mp = 0
    for nm, vals, nsub in MIN:
        frag, subs = minimize_cluster(vals, nm)
        rt = all(_norm(_subst(frag, subs, i)) == _norm(vals[i]) for i in range(len(vals)))
        ok = rt and len(subs) == nsub
        mp += ok
        print(f"  {nm:4} -> {len(subs)} sub-hole(s) (expect {nsub}), round-trip {'OK' if rt else 'DIFF'}"
              f" {'PASS' if ok else 'FAIL'}   frag={frag!r}")
    print(f"  {mp}/{len(MIN)} minimize tests pass")

    # ---- untangle(minimize=True) end-to-end: items carry atomic sub-holes ----
    print("\n=== untangle end-to-end ===")
    items = untangle("SELECT {agg}({col}) FROM t GROUP BY {col}",
                     func_cat=FC, expandable=EX, reserved=RS,
                     agg=["sum", "avg", "abs"], col=["x", "y"])
    print(f"  2-hole sweep -> {len(items)} atomic template(s) (expect 2)")
    for it in items:
        subs = {k: v for k, v in it.items() if k not in ("template", "signatures")}
        print(f"    template={it['template']!r}  sub-holes={ {k: v for k, v in subs.items()} }")
