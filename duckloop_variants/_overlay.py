"""Helper for variant tests: load a variant axis file via importlib
and patch the corresponding default module's attribute, so the
orchestrator picks up the variant without touching disk.

Usage:
    from duckloop_variants._overlay import apply_variant

    with apply_variant(
        variant_file="/abs/path/loop_materialize/temp_table/_materialize.py",
        target_module="duckloop._materialize",
        attrs=["materialize_prefix"],
    ):
        ...  # variant is active inside the block
"""
from __future__ import annotations

import importlib
import importlib.util
import sys
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def apply_variant(variant_file, target_module, attrs):
    """Load ``variant_file`` as a module, then patch ``attrs`` on the
    ``target_module`` to point at the variant's implementations.
    Restores originals on exit.

    The variant file may use relative imports (e.g. ``from . import _foo``).
    We register the loaded module under a synthetic name inside the
    ``duckloop`` package so its relative imports resolve to duckloop.
    """
    variant_file = Path(variant_file)
    synthetic_name = f"duckloop._variant_{variant_file.parent.parent.name}_{variant_file.parent.name}_{variant_file.stem}"

    spec = importlib.util.spec_from_file_location(synthetic_name, variant_file)
    mod = importlib.util.module_from_spec(spec)
    # Pretend the synthetic module lives inside the ``duckloop`` package
    # so relative imports (``from . import _chunker``) resolve to the
    # real ``duckloop._chunker`` — which may itself be overlaid by an
    # earlier ``apply_variant`` call in the same ExitStack.
    mod.__package__ = "duckloop"
    sys.modules[synthetic_name] = mod
    spec.loader.exec_module(mod)

    target = importlib.import_module(target_module)
    saved = {a: getattr(target, a) for a in attrs}
    try:
        for a in attrs:
            setattr(target, a, getattr(mod, a))
        yield mod
    finally:
        for a, v in saved.items():
            setattr(target, a, v)
        sys.modules.pop(synthetic_name, None)
