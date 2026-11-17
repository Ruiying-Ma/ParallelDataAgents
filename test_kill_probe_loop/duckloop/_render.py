"""Render a SQL template into a list of per-combination SQL parts.

Kept separate from ``__init__.py`` so the execution modules can import
``_render_parts`` without a circular import on the package's
``__init__``.
"""
from __future__ import annotations

import re
from itertools import product
from typing import Any, Callable, Iterable


_PLACEHOLDER_RE = re.compile(r"\{([A-Za-z_]\w*)\}")


def _as_list(v: Any) -> list:
    if isinstance(v, str) or not isinstance(v, Iterable):
        return [v]
    return list(v)


def _render_parts(
    template: str,
    *,
    where: Callable[..., bool] | None = None,
    distinct: bool = False,
    **kwargs: Any,
) -> tuple[list[str], dict]:
    """Render template into a list of SQL parts and leftover sql_params."""
    loop_var_names = sorted(set(_PLACEHOLDER_RE.findall(template)))

    loop_vars: dict[str, list] = {}
    sql_params: dict[str, Any] = {}
    for k, v in kwargs.items():
        if k in loop_var_names:
            loop_vars[k] = _as_list(v)
        else:
            sql_params[k] = v

    missing = [n for n in loop_var_names if n not in loop_vars]
    if missing:
        raise ValueError(
            f"Template uses placeholders {missing} but no values "
            f"were passed for them. Pass them as keyword arguments."
        )

    keys = list(loop_vars.keys())
    if keys:
        combos = product(*[loop_vars[k] for k in keys]) if keys else [()]
    else:
        combos = [()]

    seen: set[tuple] = set()
    parts: list[str] = []
    for combo in combos:
        values = dict(zip(keys, combo))
        if where is not None and not where(**values):
            continue
        if distinct:
            fp = tuple(sorted(values.values(), key=repr))
            if fp in seen:
                continue
            seen.add(fp)
        parts.append(template.format(**values))

    if not parts:
        raise ValueError("Loop produced 0 queries (filter excluded all combinations).")

    return parts, sql_params
