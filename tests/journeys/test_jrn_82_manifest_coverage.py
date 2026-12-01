# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""AST Manifest Coverage Gate (`STEP_06` § 3.2):
Verifies exact `82 / 82` End-to-End Journey coverage (`JRN-01`..`JRN-82`) across
`tests/journeys/test_jrn_mod01*.py` .. `tests/journeys/test_jrn_mod11*.py` with
zero missing IDs, zero duplicate IDs, and zero skipped/xfailed journeys.
"""

from __future__ import annotations

import ast
from pathlib import Path
import re

JOURNEYS_DIR = Path(__file__).resolve().parent
_JRN_FUNC_RE = re.compile(r"^test_jrn_(\d{2})_[a-z0-9_]+$")
_MOD_FILE_RE = re.compile(r"^test_jrn_mod(\d{2})_[a-z0-9_]+\.py$")


def _decorator_names(func_node: ast.FunctionDef | ast.AsyncFunctionDef) -> list[str]:
    names: list[str] = []
    for dec in func_node.decorator_list:
        target = dec.func if isinstance(dec, ast.Call) else dec
        if isinstance(target, ast.Name):
            names.append(target.id)
        elif isinstance(target, ast.Attribute):
            names.append(target.attr)
    return names


def _contains_skip_or_xfail_call(func_node: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    for node in ast.walk(func_node):
        if isinstance(node, ast.Call):
            fn = node.func
            if isinstance(fn, ast.Attribute) and fn.attr in {"skip", "xfail"}:
                return True
            if isinstance(fn, ast.Name) and fn.id in {"skip", "xfail"}:
                return True
    return False


def test_exact_82_of_82_journey_manifest_ast_coverage() -> None:
    """Assert `JRN-01`..`JRN-82` exist across `mod01`..`mod11` with 0 missing, 0 duplicates, & 0 skips."""
    mod_files = sorted(JOURNEYS_DIR.glob("test_jrn_mod*.py"))
    discovered_mods: set[int] = set()
    for mf in mod_files:
        m = _MOD_FILE_RE.match(mf.name)
        assert m is not None, f"Unexpected journey module filename: {mf.name}"
        discovered_mods.add(int(m.group(1)))

    expected_mods = set(range(1, 12))
    assert discovered_mods == expected_mods, (
        f"Expected journey modules 01..11, got: {sorted(discovered_mods)}"
    )

    seen_by_jrn_id: dict[int, list[str]] = {}
    skipped_or_xfailed: list[str] = []

    for mf in mod_files:
        tree = ast.parse(mf.read_text(encoding="utf-8"), filename=str(mf))
        for node in tree.body:
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            match = _JRN_FUNC_RE.match(node.name)
            if match is None:
                continue
            jrn_num = int(match.group(1))
            qual = f"{mf.name}::{node.name}"
            seen_by_jrn_id.setdefault(jrn_num, []).append(qual)

            decs = _decorator_names(node)
            if any(d in {"skip", "skipif", "xfail"} for d in decs) or _contains_skip_or_xfail_call(
                node
            ):
                skipped_or_xfailed.append(qual)

    expected_ids = set(range(1, 83))
    actual_ids = set(seen_by_jrn_id.keys())
    missing_ids = sorted(expected_ids - actual_ids)
    extra_ids = sorted(actual_ids - expected_ids)
    duplicate_ids = {
        f"JRN-{jid:02d}": locs for jid, locs in sorted(seen_by_jrn_id.items()) if len(locs) > 1
    }

    assert not missing_ids, (
        f"Missing journey IDs: {[f'JRN-{i:02d}' for i in missing_ids]}"
    )
    assert not extra_ids, f"Out-of-range journey IDs: {extra_ids}"
    assert not duplicate_ids, f"Duplicate journey IDs detected: {duplicate_ids}"
    assert not skipped_or_xfailed, (
        f"Skipped or xfailed journey functions are strictly forbidden: {skipped_or_xfailed}"
    )
    assert len(seen_by_jrn_id) == 82
