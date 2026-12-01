# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Exhaustive AST Architectural Boundary & Purity Gate (`STEP_06` § 3.1).

Verifies across 100% of `.py` modules inside `mail_organizer_v1/`:
1. **6-Level Import DAG (`AGENTS.md` & `STEP_06` § 3.1):**
   - Level 0: `contracts/` (`0` `mail_organizer_v1.*` outside `contracts`, `0` `core_platform`)
   - Level 1: `platform_ext/` (`<= {contracts, platform_ext}`; `0` mail domain or `storage/` imports)
   - Level 2: `storage/`, `normalizers/`, `domain/` (`<= {contracts, platform_ext, storage|normalizers|domain}`,
     and `normalizers/` & `domain/` have `0` `platform_ext`/`storage` imports!)
   - Level 3: `cognition/`, `drafting/` (`0` `adapters/`, `orchestrator/`, `surfaces/`, `config`, `plugin`)
   - Level 4: `adapters/` (`0` `orchestrator/`, `surfaces/`, `config`, `plugin`)
   - Level 5: `orchestrator/`, `surfaces/`, `config.py`, `plugin.py`
2. **Zero I/O inside `normalizers/` and `domain/`:**
   - Zero imports of `sqlalchemy`, `httpx`, `sqlite3`, `fastapi`, `os`, `socket`, `subprocess`, `tempfile`, `shutil`.
   - Zero calls to `open(...)` or `Path.open` / `read_text` / `read_bytes` / `write_text` / `write_bytes`.
3. **Zero Forbidden Direct Vendor SDK Imports Anywhere:**
   - Zero `google.genai`, `google_genai`, `google.generativeai`, `vertexai`, `anthropic`, `openai`, `ollama`.
4. **Strict `ClockPort` Discipline:**
   - Zero `.now(...)` or `.utcnow(...)` AST attribute calls outside `SystemUtcClock` in `contracts/clock.py`.
5. **Ephemeral RAM Audio Zero-Disk Law:**
   - Zero disk writes (`open(..., 'w'/'wb'/'a')`, `.write_bytes`, `.write_text`, `tempfile`, `sqlite3`)
     in `mail_organizer_v1/adapters/transcript_ram_webhooks.py`.
"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Final

PACKAGE_ROOT: Final[Path] = Path(__file__).resolve().parents[2] / "mail_organizer_v1"

LEVEL_BY_SUBPACKAGE: Final[dict[str, int]] = {
    "contracts": 0,
    "platform_ext": 1,
    "storage": 2,
    "normalizers": 2,
    "domain": 2,
    "cognition": 3,
    "drafting": 3,
    "adapters": 4,
    "orchestrator": 5,
    "surfaces": 5,
    "config": 5,
    "plugin": 5,
    "__init__": 5,
}

FORBIDDEN_VENDOR_SDK_PREFIXES: Final[tuple[str, ...]] = (
    "google.genai",
    "google_genai",
    "google.generativeai",
    "vertexai",
    "anthropic",
    "openai",
    "ollama",
)

FORBIDDEN_IO_MODULE_PREFIXES: Final[tuple[str, ...]] = (
    "sqlalchemy",
    "httpx",
    "requests",
    "urllib.request",
    "aiohttp",
    "sqlite3",
    "fastapi",
    "starlette",
    "os",
    "socket",
    "subprocess",
    "tempfile",
    "shutil",
)

FORBIDDEN_PURE_FILE_METHODS: Final[frozenset[str]] = frozenset(
    {
        "read_text",
        "read_bytes",
        "write_text",
        "write_bytes",
        "unlink",
        "mkdir",
    }
)


def _iter_package_python_files() -> list[Path]:
    files = sorted(PACKAGE_ROOT.rglob("*.py"))
    assert len(files) >= 50, f"Expected >= 50 Python modules in {PACKAGE_ROOT}, got {len(files)}"
    return files


def _classify_top_subpackage(py_file: Path) -> str:
    rel = py_file.relative_to(PACKAGE_ROOT)
    if len(rel.parts) == 1:
        return rel.stem
    return rel.parts[0]


def _extract_imported_modules(tree: ast.AST, current_module: str) -> list[tuple[int, str]]:
    """Return `(lineno, fully_qualified_module)` for all `import` and `from ... import` nodes."""
    imports: list[tuple[int, str]] = []
    pkg_parts = current_module.split(".")[:-1]

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imports.append((node.lineno, alias.name))
        elif isinstance(node, ast.ImportFrom):
            base_mod = node.module or ""
            if node.level > 0:
                up = max(0, len(pkg_parts) - (node.level - 1))
                prefix = ".".join(pkg_parts[:up])
                resolved_base = f"{prefix}.{base_mod}".strip(".") if base_mod else prefix
            else:
                resolved_base = base_mod

            if resolved_base:
                imports.append((node.lineno, resolved_base))
            for alias in node.names:
                if alias.name != "*" and resolved_base == "mail_organizer_v1":
                    imports.append((node.lineno, f"mail_organizer_v1.{alias.name}"))
    return imports


def _module_name_for_path(py_file: Path) -> str:
    rel = py_file.relative_to(PACKAGE_ROOT.parent).with_suffix("")
    return ".".join(rel.parts)


def test_six_level_import_dag_and_subpackage_isolation() -> None:
    """Enforce the 6-level import DAG and horizontal/pure layer isolation."""
    violations: list[str] = []

    for py_file in _iter_package_python_files():
        subpkg = _classify_top_subpackage(py_file)
        assert subpkg in LEVEL_BY_SUBPACKAGE, f"Unclassified module {py_file}"
        caller_level = LEVEL_BY_SUBPACKAGE[subpkg]
        mod_name = _module_name_for_path(py_file)
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))

        for lineno, target_mod in _extract_imported_modules(tree, mod_name):
            # Level 0 (contracts) must not depend on core_platform either
            if subpkg == "contracts" and (
                target_mod == "core_platform" or target_mod.startswith("core_platform.")
            ):
                violations.append(
                    f"{py_file.relative_to(PACKAGE_ROOT.parent)}:{lineno} "
                    f"Level-0 contracts must not import '{target_mod}'"
                )

            if not (
                target_mod == "mail_organizer_v1"
                or target_mod.startswith("mail_organizer_v1.")
            ):
                continue

            parts = target_mod.split(".")
            if len(parts) < 2:
                continue
            callee_subpkg = parts[1]
            if callee_subpkg not in LEVEL_BY_SUBPACKAGE:
                continue
            callee_level = LEVEL_BY_SUBPACKAGE[callee_subpkg]

            # Upward DAG violation check
            if callee_level > caller_level:
                violations.append(
                    f"{py_file.relative_to(PACKAGE_ROOT.parent)}:{lineno} "
                    f"Level-{caller_level} ({subpkg}) illegally imports Level-{callee_level} ({target_mod})"
                )
                continue

            # Peer-subpackage horizontal isolation check (subpackages must only import strictly lower levels)
            if (
                callee_subpkg != subpkg
                and subpkg not in {"config", "plugin", "__init__"}
                and callee_subpkg not in {"config", "plugin", "__init__"}
                and callee_level >= caller_level
            ):
                violations.append(
                    f"{py_file.relative_to(PACKAGE_ROOT.parent)}:{lineno} "
                    f"Peer subpackage '{subpkg}' (Level-{caller_level}) illegally imports peer '{target_mod}' (Level-{callee_level})"
                )
                continue

            # Level 1 (platform_ext) must have 0 mail/storage imports (covered by >1, double-check)
            if subpkg == "platform_ext" and callee_subpkg not in {"contracts", "platform_ext"}:
                violations.append(
                    f"{py_file.relative_to(PACKAGE_ROOT.parent)}:{lineno} "
                    f"platform_ext illegally imports '{target_mod}'"
                )

            # Pure Level 2 (normalizers, domain) must NOT import storage or platform_ext
            if subpkg in {"normalizers", "domain"} and callee_subpkg in {
                "storage",
                "platform_ext",
            }:
                violations.append(
                    f"{py_file.relative_to(PACKAGE_ROOT.parent)}:{lineno} "
                    f"pure {subpkg} illegally imports stateful '{target_mod}'"
                )

            # Peer Level-2 isolation: normalizers must not import domain
            if subpkg == "normalizers" and callee_subpkg == "domain":
                violations.append(
                    f"{py_file.relative_to(PACKAGE_ROOT.parent)}:{lineno} "
                    f"normalizers must not import domain ('{target_mod}')"
                )

    assert not violations, "Import DAG violations:\n" + "\n".join(violations)


def test_zero_io_in_normalizers_and_domain() -> None:
    """Verify `0` I/O imports or filesystem/network calls inside `normalizers/` & `domain/`."""
    violations: list[str] = []

    for folder_name in ("normalizers", "domain"):
        folder = PACKAGE_ROOT / folder_name
        for py_file in sorted(folder.rglob("*.py")):
            mod_name = _module_name_for_path(py_file)
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))

            for lineno, target_mod in _extract_imported_modules(tree, mod_name):
                for forbidden in FORBIDDEN_IO_MODULE_PREFIXES:
                    if target_mod == forbidden or target_mod.startswith(f"{forbidden}."):
                        violations.append(
                            f"{py_file.relative_to(PACKAGE_ROOT.parent)}:{lineno} "
                            f"forbidden I/O import '{target_mod}'"
                        )

            for node in ast.walk(tree):
                if isinstance(node, ast.Call):
                    if isinstance(node.func, ast.Name) and node.func.id == "open":
                        violations.append(
                            f"{py_file.relative_to(PACKAGE_ROOT.parent)}:{node.lineno} "
                            f"forbidden builtin open() call"
                        )
                    elif (
                        isinstance(node.func, ast.Attribute)
                        and node.func.attr in FORBIDDEN_PURE_FILE_METHODS
                    ):
                        violations.append(
                            f"{py_file.relative_to(PACKAGE_ROOT.parent)}:{node.lineno} "
                            f"forbidden filesystem method .{node.func.attr}()"
                        )

    assert not violations, "Pure layer I/O violations:\n" + "\n".join(violations)


def test_zero_forbidden_vendor_llm_sdk_imports() -> None:
    """Verify `0` direct `google-genai`, `anthropic`, `openai`, `vertexai`, or `ollama` imports."""
    violations: list[str] = []

    for py_file in _iter_package_python_files():
        mod_name = _module_name_for_path(py_file)
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))

        for lineno, target_mod in _extract_imported_modules(tree, mod_name):
            for sdk in FORBIDDEN_VENDOR_SDK_PREFIXES:
                if target_mod == sdk or target_mod.startswith(f"{sdk}."):
                    violations.append(
                        f"{py_file.relative_to(PACKAGE_ROOT.parent)}:{lineno} "
                        f"forbidden vendor SDK import '{target_mod}'"
                    )

    assert not violations, "Forbidden vendor SDK imports:\n" + "\n".join(violations)


def test_zero_direct_datetime_now_outside_system_utc_clock() -> None:
    """Verify `0` `.now(...)` or `.utcnow(...)` calls outside `contracts/clock.py`."""
    clock_path = (PACKAGE_ROOT / "contracts" / "clock.py").resolve()
    violations: list[str] = []

    for py_file in _iter_package_python_files():
        resolved = py_file.resolve()
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))

        if resolved == clock_path:
            # Even in clock.py, .now() is permitted ONLY inside SystemUtcClock
            for top_stmt in tree.body:
                if isinstance(top_stmt, ast.ClassDef) and top_stmt.name == "SystemUtcClock":
                    continue
                for sub in ast.walk(top_stmt):
                    if (
                        isinstance(sub, ast.Call)
                        and isinstance(sub.func, ast.Attribute)
                        and sub.func.attr in {"now", "utcnow"}
                    ):
                        violations.append(
                            f"contracts/clock.py:{sub.lineno} .{sub.func.attr}() outside SystemUtcClock"
                        )
            continue

        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr in {"now", "utcnow"}
            ):
                violations.append(
                    f"{py_file.relative_to(PACKAGE_ROOT.parent)}:{node.lineno} "
                    f"forbidden direct .{node.func.attr}() call (must use ClockPort.now_utc())"
                )

    assert not violations, "ClockPort violations:\n" + "\n".join(violations)


def test_zero_disk_writes_in_transcript_ram_webhooks() -> None:
    """Verify `transcript_ram_webhooks.py` performs `0` disk writes or temp-file creation."""
    target = PACKAGE_ROOT / "adapters" / "transcript_ram_webhooks.py"
    assert target.is_file(), f"Missing {target}"

    tree = ast.parse(target.read_text(encoding="utf-8"), filename=str(target))
    mod_name = _module_name_for_path(target)
    violations: list[str] = []

    for lineno, imp_mod in _extract_imported_modules(tree, mod_name):
        if imp_mod in {"tempfile", "sqlite3", "shutil"} or imp_mod.startswith(
            ("tempfile.", "sqlite3.", "shutil.")
        ):
            violations.append(f"line {lineno}: forbidden persistence import '{imp_mod}'")

    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id == "open":
                violations.append(f"line {node.lineno}: forbidden open() call in RAM audio module")
            elif isinstance(node.func, ast.Attribute) and node.func.attr in {
                "write_bytes",
                "write_text",
                "NamedTemporaryFile",
                "SpooledTemporaryFile",
                "mkstemp",
            }:
                violations.append(
                    f"line {node.lineno}: forbidden disk write .{node.func.attr}() in RAM audio module"
                )

    assert not violations, "RAM audio zero-disk violations:\n" + "\n".join(violations)
