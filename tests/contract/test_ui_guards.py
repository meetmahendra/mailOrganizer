# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Automated `UI-GUARD`, `I18nCatalog` & `EntitlementRegistry` Contract Audit (`STEP_06` § 3.1).

Verifies across all `5` Jinja2 templates (`surfaces/templates/*.html`), `locales/en_US.json`,
and `entitlements.json`:
1. `I18nCatalog.load_app("mail_organizer", locale_dir)` loads cleanly with `0` errors.
2. `100%` of `t('apps.mail_organizer....')` keys referenced in templates and `MailOrganizerApplication.get_ui_nav()`
   resolve in `locales/en_US.json`.
3. `0` `| safe` or `|safe` Jinja filters across all templates (XSS guard).
4. `0` inline `on*=` HTML event handler attributes (`onclick=`, `onload=`, `onerror=`, etc.).
5. `0` raw hardcoded visible English words in HTML text nodes outside `{{ ... }}` / `{% ... %}` / `<style>` / `<script>`.
6. `100%` of `<form method="post">` elements include `<input type="hidden" name="csrf_token" ...>`
   and ARIA landmarks (`<main>`, `aria-label`) are present on every template.
7. `EntitlementRegistry.register_raw("mail_organizer", manifest)` succeeds with `0` validation errors
   and maps all `11` CQRS MCP tools.
"""

from __future__ import annotations

from html.parser import HTMLParser
from pathlib import Path
import re
from typing import Final

from core_platform.app.entitlements.registry import EntitlementRegistry
from core_platform.app.i18n.catalog import I18nCatalog

from mail_organizer_v1.plugin import MailOrganizerApplication
from mail_organizer_v1.surfaces.cqrs_mcp_tools import MCP_TOOL_NAMES

TEMPLATES_DIR: Final[Path] = (
    Path(__file__).resolve().parents[2] / "mail_organizer_v1" / "surfaces" / "templates"
)
EXPECTED_TEMPLATES: Final[frozenset[str]] = frozenset(
    {
        "desktop_workspace.html",
        "admin_console.html",
        "connectors.html",
        "mobile_card.html",
        "vocal_brief.html",
    }
)

_TRANSLATE_KEY_RE: Final[re.Pattern[str]] = re.compile(
    r"""\bt\(\s*['"](?P<key>[^'"]+)['"]"""
)
_SAFE_FILTER_RE: Final[re.Pattern[str]] = re.compile(r"\|\s*safe\b")
_JINJA_EXPR_OR_TAG_RE: Final[re.Pattern[str]] = re.compile(
    r"\{\{.*?\}\}|\{%.*?%\}|\{#.*?#\}",
    re.DOTALL,
)
_RAW_ALPHA_WORD_RE: Final[re.Pattern[str]] = re.compile(r"[A-Za-z]{2,}")


class _UiGuardHtmlInspector(HTMLParser):
    """Inspects stripped HTML templates for inline `on*=`, raw visible text, CSRF inputs & landmarks."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.inline_event_attrs: list[str] = []
        self.raw_visible_text_nodes: list[str] = []
        self.has_main_landmark: bool = False
        self.aria_label_count: int = 0
        self.post_forms_total: int = 0
        self.post_forms_with_csrf: int = 0
        self._in_ignored_tag: int = 0
        self._in_post_form: bool = False
        self._current_form_has_csrf: bool = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        low_tag = tag.lower()
        attr_map = {k.lower(): (v or "") for k, v in attrs}

        if low_tag in {"style", "script"}:
            self._in_ignored_tag += 1

        if low_tag == "main":
            self.has_main_landmark = True

        if "aria-label" in attr_map:
            self.aria_label_count += 1

        for attr_name, _ in attrs:
            if attr_name.lower().startswith("on"):
                self.inline_event_attrs.append(f"<{low_tag} {attr_name}=...>")

        if low_tag == "form" and attr_map.get("method", "").strip().lower() == "post":
            self.post_forms_total += 1
            self._in_post_form = True
            self._current_form_has_csrf = False

        if (
            self._in_post_form
            and low_tag == "input"
            and attr_map.get("name") == "csrf_token"
        ):
            self._current_form_has_csrf = True

    def handle_endtag(self, tag: str) -> None:
        low_tag = tag.lower()
        if low_tag in {"style", "script"} and self._in_ignored_tag > 0:
            self._in_ignored_tag -= 1
        if low_tag == "form" and self._in_post_form:
            if self._current_form_has_csrf:
                self.post_forms_with_csrf += 1
            self._in_post_form = False
            self._current_form_has_csrf = False

    def handle_data(self, data: str) -> None:
        if self._in_ignored_tag > 0:
            return
        cleaned = data.strip()
        if not cleaned:
            return
        if _RAW_ALPHA_WORD_RE.search(cleaned):
            self.raw_visible_text_nodes.append(cleaned)


def test_i18n_catalog_and_100_percent_template_and_nav_key_coverage() -> None:
    """Verify `locales/en_US.json` loads into `I18nCatalog` and covers 100% of `t(...)` & `NavItem` keys."""
    app = MailOrganizerApplication()
    locale_dir = app.get_locale_dir()
    assert locale_dir is not None and locale_dir.is_dir()

    catalog = I18nCatalog()
    catalog.load_app(app.app_id, locale_dir)
    defined_keys = catalog.keys("en_US")
    assert len(defined_keys) >= 150

    templates = {p.name: p for p in TEMPLATES_DIR.glob("*.html")}
    assert set(templates.keys()) == EXPECTED_TEMPLATES

    missing_keys: list[str] = []
    bad_prefix_keys: list[str] = []

    for name, path in sorted(templates.items()):
        source = path.read_text(encoding="utf-8")
        found = [m.group("key") for m in _TRANSLATE_KEY_RE.finditer(source)]
        assert found, f"Template {name} did not invoke t(...) at all"
        for key in found:
            if not key.startswith("apps.mail_organizer."):
                bad_prefix_keys.append(f"{name}: {key}")
            if key not in defined_keys:
                missing_keys.append(f"{name}: {key}")

    for nav in app.get_ui_nav():
        if nav.label_key not in defined_keys:
            missing_keys.append(f"get_ui_nav: {nav.label_key}")

    assert not bad_prefix_keys, f"Non-namespaced i18n keys: {bad_prefix_keys}"
    assert not missing_keys, f"Missing keys in locales/en_US.json: {missing_keys}"


def test_templates_enforce_zero_safe_filter_zero_inline_js_zero_raw_text_csrf_and_a11y() -> None:
    """Audit all 5 templates for `0` `| safe`, `0` `on*=`, `0` raw English text, CSRF & ARIA landmarks."""
    for name in sorted(EXPECTED_TEMPLATES):
        path = TEMPLATES_DIR / name
        raw_html = path.read_text(encoding="utf-8")

        # 1. Zero | safe filter
        assert _SAFE_FILTER_RE.search(raw_html) is None, (
            f"Forbidden '| safe' filter detected in {name}"
        )

        # 2. Strip Jinja expressions/tags and inspect pure HTML DOM
        stripped_html = _JINJA_EXPR_OR_TAG_RE.sub("", raw_html)
        inspector = _UiGuardHtmlInspector()
        inspector.feed(stripped_html)

        assert not inspector.inline_event_attrs, (
            f"Forbidden inline JS handlers in {name}: {inspector.inline_event_attrs}"
        )
        assert not inspector.raw_visible_text_nodes, (
            f"Hardcoded untranslated visible HTML text in {name}: {inspector.raw_visible_text_nodes}"
        )
        assert inspector.has_main_landmark, f"Missing <main> landmark in {name}"
        assert inspector.aria_label_count >= 2, (
            f"Expected >= 2 aria-label attributes in {name}, got {inspector.aria_label_count}"
        )
        assert inspector.post_forms_with_csrf == inspector.post_forms_total, (
            f"POST form missing csrf_token input in {name} "
            f"({inspector.post_forms_with_csrf}/{inspector.post_forms_total})"
        )


def test_entitlement_manifest_registers_cleanly_and_covers_all_11_mcp_tools() -> None:
    """Verify `entitlements.json` passes `EntitlementRegistry.register_raw` and binds all 11 MCP tools."""
    app = MailOrganizerApplication()
    raw_manifest = app.get_entitlement_manifest()
    assert raw_manifest is not None

    registry = EntitlementRegistry()
    ok = registry.register_raw(app.app_id, raw_manifest)
    assert ok is True, f"EntitlementManifest rejected: {registry.rejected}"
    validated = registry.get_manifest(app.app_id)
    assert validated is not None
    assert validated.namespace == "mail"
    assert len(validated.bundles) == 4

    manifest_mcp_tools: set[str] = set()
    for action in validated.actions:
        for tool_name in action.mcp_tools:
            manifest_mcp_tools.add(tool_name)
            assert registry.action_for_mcp_tool(tool_name) == action.action_id

    assert manifest_mcp_tools == set(MCP_TOOL_NAMES)
    assert len(manifest_mcp_tools) == 11

    registered_tools = app.get_mcp_tools()
    assert [t["name"] for t in registered_tools] == list(MCP_TOOL_NAMES)
