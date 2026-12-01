# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Comprehensive Pass 5B Verification Suite (`STEP_05B` v1.2).

Covers:
1. `entitlements.json`, `locales/en_US.json` & `UI-GUARD` scan across all 5 HTML templates:
   - `EntitlementManifest` & `EntitlementRegistry` registration (`8` actions, `11` MCP tools, `4` bundles,
     `tenant_admin` & `continuity_auditor` have `0` `mail:inbox:read`),
   - `I18nCatalog.load_app("mail_organizer", LOCALES_DIR)` (`0` missing keys),
   - `UI-GUARD` static & rendered audit across all 5 `.html` templates (`0` `| safe`, `0` inline `on*=`,
     `100%` `t('apps.mail_organizer....')` coverage, `0` raw unlocalized HTML text, CSRF inputs, ARIA).
2. `PROC-U05` Desktop 4-Pane Workspace & Thread JSON APIs:
   - `GET /admin/apps/mail-organizer/workspace` (`403` for `tenant_admin`, `200` for `inbox_user`, XSS autoescape),
   - `/api/threads/{id}/{stage,approve,undo,export,relook-or-inject}` (both root & `/admin/apps/mail-organizer` mounts):
     `200`, `409` stale ETag/version, `422` Bcc/attachment/unshared-link/amount-mismatch/CRM-personal blocks,
     `30s` Undo cancellation vs expiry, `AUTHORITATIVE_MANUAL_NOTE` (`MANUAL_NOTE` + `SUPERSEDES`) & `ARCHIVE_RELOOK`,
   - `GET /api/attachments/{vault_file_id}/preview` (`200` owner PNG vs `404` cross-user IDOR).
3. `PROC-U06` 3-Tier Admin Console, Zero-Content Ops & Tier-3 Mode B Continuity Handover:
   - Tier-1 Zero-Plaintext Ops Console (`0` vault opens, `0` confidential strings leaked in HTML or JSON,
     `SEND_REAUTH_LINK` & `RESTART_USER_POLLER`),
   - Tier-2 `org-sync` (`200` for `tenant_admin`, `403` for `inbox_user`),
   - Tier-3 Continuity Handover (`403` missing `continuity_auditor`, `422` invalid dual-control payload,
     `403` `Mode A` strict zero-knowledge sealed, `403` `PERSONAL` unwrap attempt, `200` `Mode B` `WORK`-only unwrap
     with `BREAK_GLASS_CONTINUITY_UNWRAP` in `AuditEngine`, `employee_notified_utc`, & `0` `PERSONAL` exposure).
4. `connector_routes.py` — Connector Hub, PKCE OAuth, `SERVICE_PAT`, CSV/ZIP & `< 100ms` Webhooks:
   - `GET /connectors` (`0` secret leakage), `POST /connectors/{provider}` (`200` Jira PAT vs `422` CloudDrive PAT),
   - PKCE `start` + `callback` (`200` `LINKED`, `403` on replayed `state_jwt`),
   - Org CSV, Holiday CSV (`200`), WhatsApp `.zip` (`202` valid vs `422` corrupt/bomb),
   - `/webhooks/integrations/{provider}` (`202` `< 100ms` valid HMAC / Atlassian QSH JWT vs `403` invalid sig).
5. `PROC-U07` All `11` Scoped CQRS MCP Tools:
   - Exact count (`11`), `EntitlementGate("enforce")` `authorize_mcp_tool` allow/deny, cross-user IDOR block (`403`),
   - `DekScope.PERSONAL` & `Bcc:` redaction across `READ` (`01`–`04`),
   - `STAGE` (`05`–`10`, `0` external sends, `PublicWebmailDomains` blocked on `mail_update_screener_rule`),
   - `APPROVE` (`11` `mail_dispatch_approved_reply`: `403` bad sig, `409` stale version, `200` `AuditEngine` + Outbox).
6. Codebase-wide AST audit across all `mail_organizer_v1/**/*.py`:
   - Strict 6-level import DAG, `0` I/O in `normalizers/` & `domain/`, `0` forbidden vendor SDKs,
   - `0` `.now()` / `.utcnow()` outside `mail_organizer_v1/contracts/clock.py`.
"""

from __future__ import annotations

import ast
import base64
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
from html.parser import HTMLParser
import io
import json
from pathlib import Path
import re
import time
from typing import Any
from urllib.parse import parse_qs, urlparse
import zipfile

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import jwt
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from core_platform.app.auth.jwt_utils import create_jwt_token
from core_platform.app.auth.models import SecurityContext
from core_platform.app.config import settings
from core_platform.app.entitlements.audit import EntitlementAuditor
from core_platform.app.entitlements.contracts import EntitlementDeniedError
from core_platform.app.entitlements.dependencies import set_gate, set_registry, set_repository
from core_platform.app.entitlements.evaluator import EntitlementEvaluator
from core_platform.app.entitlements.gate import EntitlementGate
from core_platform.app.entitlements.models import EntitlementManifest, Scope
from core_platform.app.entitlements.registry import EntitlementRegistry
from core_platform.app.entitlements.repository import EntitlementRepository
from core_platform.app.i18n.catalog import I18nCatalog
from core_platform.app.outbox.queue import PlatformOutboxQueue
from core_platform.app.telemetry.audit_engine import AuditEngine

from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    AtomKind,
    AttachmentSourceKind,
    BreakGlassAuditEventType,
    ChannelKind,
    CommitmentDirection,
    CommitmentStatus,
    DeadlineType,
    DekScope,
    DpdpConsentMode,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EpistemicStatus,
    EventDirection,
    FactVolatility,
    MemoryTier,
    OAuthHealthStatus,
    Polarity,
    PreT0Bucket,
    PrivacyMode,
    QueueJobKind,
    RecipientAction,
    RelationshipTier,
    StaffChaseStatus,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import (
    AttachmentMetaDto,
    CommitmentDto,
    RawIngressEnvelope,
    SemanticAtomDto,
    StagedDraftDto,
)
from mail_organizer_v1.contracts.errors import (
    BccReplyLeakBlockedError,
    CrmExportPrivacyBlockedError,
    MissingApprovalSignatureError,
    PrivacyScopeSealedError,
)
from mail_organizer_v1.storage.repositories import (
    AttachmentAndExtLinkRepo,
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    ProjectAndSituationRepo,
    StaleCardVersionError,
    ThreadAndEventRepo,
)
from mail_organizer_v1.storage.tenant_models import (
    TenantSharedBase,
    TenantUserTelemetryModel,
)
from mail_organizer_v1.surfaces import (
    ADMIN_APP_PREFIX,
    ENTITLEMENTS_MANIFEST_PATH,
    LOCALES_DIR,
    MCP_TOOL_ACTIONS,
    MCP_TOOL_NAMES,
    MCP_TOOL_TIERS,
    TEMPLATES_DIR,
    ConnectorHubSurfaceService,
    CqrsMcpToolServer,
    DesktopAndAdminSurfaceService,
    InMemoryDurableInboundQueue,
    PublicWebmailSweepBlockedError,
    ThreadCardOverlayMeta,
    build_cqrs_mcp_tools,
    compute_mcp_human_approval_signature,
    create_connector_router,
    create_desktop_and_admin_router,
    ensure_mail_organizer_locales_loaded,
)

FIXED_NOW = datetime(2026, 9, 10, 9, 30, 0, tzinfo=timezone.utc)
TINY_PNG_BYTES = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x02\x00\x00\x00\x90wS\xde\x00\x00\x00\x0cIDATx\x9cc\xf8\xcf\xc0"
    b"\x00\x00\x03\x01\x01\x00\xc9\xfe\x92\xef\x00\x00\x00\x00IEND\xaeB`\x82"
)


# ============================================================================
# Shared Fakes & Test Fixtures
# ============================================================================


class _FakeMailArchiveAndSendPort:
    """In-memory `MailProviderPort` stub for archive relook and transparency notices."""

    def __init__(self) -> None:
        self.sent_messages: list[dict[str, Any]] = []
        self.staged_native_drafts: list[dict[str, Any]] = []
        self.archive_results: list[RawIngressEnvelope] = [
            RawIngressEnvelope(
                tenant_id="tenant_alpha",
                user_id=101,
                channel=ChannelKind.EMAIL,
                external_msg_id="arch_msg_2025_q4",
                external_thread_id="ext_arch_1",
                direction=EventDirection.INBOUND,
                sender_handle="priya@client.io",
                sender_display_name="Priya Nair",
                to_handles=("owner@acme.com",),
                cc_handles=(),
                bcc_detected=False,
                headers_map={},
                spf_dkim_status="PASS",
                subject="Signed Master MSA 2025",
                body_text="Agreed cap on liability is USD 250,000 per incident under Clause 14.",
                occurred_at_utc=FIXED_NOW - timedelta(days=140),
            )
        ]

    async def fetch_send_as_aliases(self, tenant_id: str, user_id: int) -> tuple[str, ...]:
        _ = (tenant_id, user_id)
        return ("owner@acme.com",)

    async def fetch_stratified_90d(
        self, tenant_id: str, user_id: int, since_utc: datetime
    ) -> tuple[list[RawIngressEnvelope], str | None]:
        _ = (tenant_id, user_id, since_utc)
        return [], "hist_1"

    async def fetch_history_delta(
        self, tenant_id: str, user_id: int, start_history_id: str
    ) -> tuple[list[RawIngressEnvelope], str]:
        _ = (tenant_id, user_id, start_history_id)
        return [], "cursor_1"

    async def search_archive_messages(
        self, tenant_id: str, user_id: int, query: str, max_results: int = 20
    ) -> list[RawIngressEnvelope]:
        _ = (tenant_id, user_id, query, max_results)
        return list(self.archive_results)

    async def has_external_sent_reply_since(
        self, tenant_id: str, user_id: int, external_thread_id: str, since_utc: datetime
    ) -> bool:
        _ = (tenant_id, user_id, external_thread_id, since_utc)
        return False

    async def create_native_draft(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        to_handles: Sequence[str],
        cc_handles: Sequence[str],
        subject: str,
        body_text: str,
    ) -> str:
        self.staged_native_drafts.append(
            {
                "tenant_id": tenant_id,
                "user_id": user_id,
                "external_thread_id": external_thread_id,
                "to": tuple(to_handles),
                "cc": tuple(cc_handles),
                "subject": subject,
                "body": body_text,
            }
        )
        return f"native_draft_{len(self.staged_native_drafts)}"

    async def send_mime_message(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        to_handles: Sequence[str],
        cc_handles: Sequence[str],
        subject: str,
        body_text: str,
        in_reply_to_msg_id: str | None = None,
        attachments: Sequence[tuple[str, str, bytes]] = (),
    ) -> str:
        self.sent_messages.append(
            {
                "tenant_id": tenant_id,
                "user_id": user_id,
                "external_thread_id": external_thread_id,
                "to": tuple(to_handles),
                "cc": tuple(cc_handles),
                "subject": subject,
                "body": body_text,
                "in_reply_to_msg_id": in_reply_to_msg_id,
                "attachments": tuple(attachments),
            }
        )
        return f"mime_msg_{len(self.sent_messages)}"


def _make_tenant_session_factory() -> tuple[Any, sessionmaker[Session]]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    TenantSharedBase.metadata.create_all(engine)
    sm = sessionmaker(bind=engine, expire_on_commit=False)

    @contextmanager
    def _factory(tenant_id: str) -> Iterator[Session]:
        _ = tenant_id
        sess = sm()
        try:
            yield sess
            sess.commit()
        except Exception:
            sess.rollback()
            raise
        finally:
            sess.close()

    return _factory, sm


def _auth_headers(
    *,
    principal_id: str = "user_101",
    roles: list[str] | None = None,
    tenant_id: str = "tenant_alpha",
    csrf_token: str | None = None,
) -> dict[str, str]:
    jwt_tok = create_jwt_token(
        principal_id=principal_id,
        roles=roles if roles is not None else ["inbox_user"],
        permitted_apps=["mail_organizer"],
        tenant_id=tenant_id,
    )
    hdrs = {"Authorization": f"Bearer {jwt_tok}"}
    if csrf_token is not None:
        hdrs["X-CSRF-Token"] = csrf_token
    return hdrs


def _make_staged_draft(
    *,
    draft_id: str = "draft_alpha",
    thread_id: str = "thr_work_1",
    draft_version: int = 1,
    status: DraftStatus = DraftStatus.STAGED,
    draft_mode: DraftMode = DraftMode.FULL_PROSE_DRAFT,
    dispatch_mode: DraftDispatchMode = DraftDispatchMode.SEND_30S_UNDO,
    to_handles: tuple[str, ...] = ("priya@client.io",),
    cc_handles: tuple[str, ...] = (),
    subject: str = "Re: Enterprise Renewal",
    body_text: str = "Dear Priya,\n\nConfirmed for Friday delivery.\n\nBest regards,\nOwner",
    attached_vault_ids: tuple[str, ...] = (),
    unshared_cloud_link_warning: bool = False,
    unshared_drive_urls: tuple[str, ...] = (),
) -> StagedDraftDto:
    return StagedDraftDto(
        draft_id=draft_id,
        thread_id=thread_id,
        draft_version=draft_version,
        status=status,
        draft_mode=draft_mode,
        dispatch_mode=dispatch_mode,
        to_handles=to_handles,
        cc_handles=cc_handles,
        subject=subject,
        body_text=body_text,
        voice_gist_pills=(),
        track_changes_html_tokens=(
            {"op": "keep", "text": "Confirmed for Friday"},
            {"op": "ins", "text": "USD 120,000"},
        ),
        readback_chips=({"kind": "AMOUNT", "canonical": "USD 120,000", "raw": "$120k"},),
        attached_vault_ids=attached_vault_ids,
        mixed_domain_warning=False,
        unshared_cloud_link_warning=unshared_cloud_link_warning,
        unshared_drive_urls=unshared_drive_urls,
        send_after_utc=None,
    )


def _build_surface_stack(
    tmp_path: Path,
    *,
    http_client: httpx.AsyncClient | None = None,
) -> tuple[
    FastAPI,
    DesktopAndAdminSurfaceService,
    ConnectorHubSurfaceService,
    CqrsMcpToolServer,
    ManualSteppingClock,
    PlatformOutboxQueue,
    AuditEngine,
    _FakeMailArchiveAndSendPort,
    sessionmaker[Session],
]:
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox.sqlite3")
    audit = AuditEngine(audit_dir=tmp_path / "audit_logs")
    mail_port = _FakeMailArchiveAndSendPort()
    inbound_q = InMemoryDurableInboundQueue()
    tenant_factory, tenant_sm = _make_tenant_session_factory()

    desktop_svc = DesktopAndAdminSurfaceService(
        inbound_queue=inbound_q,
        mail_port=mail_port,
        tenant_session_factory=tenant_factory,
        outbox=outbox,
        audit_engine=audit,
        clock=clock,
    )
    connector_svc = ConnectorHubSurfaceService(
        desktop_service=desktop_svc,
        http_client=http_client,
        clock=clock,
    )
    mcp_srv = CqrsMcpToolServer(
        desktop_service=desktop_svc,
        outbox=outbox,
        audit_engine=audit,
    )

    app = FastAPI()
    app.include_router(create_desktop_and_admin_router(desktop_svc))
    app.include_router(create_connector_router(connector_svc))
    return (
        app,
        desktop_svc,
        connector_svc,
        mcp_srv,
        clock,
        outbox,
        audit,
        mail_port,
        tenant_sm,
    )


# ============================================================================
# 1. Entitlements Manifest, `en_US.json` i18n & `UI-GUARD` Template Audit
# ============================================================================


class _HtmlUiGuardInspector(HTMLParser):
    """Inspects raw Jinja-stripped HTML templates for inline `on*=` attributes, raw text, & ARIA."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=False)
        self.inline_event_attrs: list[tuple[str, str]] = []
        self.unlocalized_text_nodes: list[str] = []
        self.aria_or_role_count: int = 0
        self.post_forms_total: int = 0
        self.post_forms_with_csrf: int = 0
        self._in_ignored_tag: int = 0
        self._in_post_form: bool = False
        self._current_form_has_csrf: bool = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag_l = tag.lower()
        if tag_l in {"style", "script"}:
            self._in_ignored_tag += 1
        attr_map = {k.lower(): (v or "") for k, v in attrs}
        for attr_name in attr_map:
            if attr_name.startswith("on"):
                self.inline_event_attrs.append((tag_l, attr_name))
            if attr_name.startswith("aria-") or attr_name == "role":
                self.aria_or_role_count += 1
        if tag_l == "form" and attr_map.get("method", "").lower() == "post":
            self._in_post_form = True
            self._current_form_has_csrf = False
            self.post_forms_total += 1
        if (
            self._in_post_form
            and tag_l == "input"
            and attr_map.get("name") == "csrf_token"
        ):
            self._current_form_has_csrf = True

    def handle_endtag(self, tag: str) -> None:
        tag_l = tag.lower()
        if tag_l in {"style", "script"} and self._in_ignored_tag > 0:
            self._in_ignored_tag -= 1
        if tag_l == "form" and self._in_post_form:
            if self._current_form_has_csrf:
                self.post_forms_with_csrf += 1
            self._in_post_form = False
            self._current_form_has_csrf = False

    def handle_data(self, data: str) -> None:
        if self._in_ignored_tag > 0:
            return
        stripped = data.strip()
        if stripped:
            self.unlocalized_text_nodes.append(stripped)


def test_entitlements_manifest_and_i18n_catalog_completeness() -> None:
    """Verify `entitlements.json` (`4` bundles, `11` MCP tools, `0` admin inbox read) & `en_US.json`."""
    raw_manifest = json.loads(ENTITLEMENTS_MANIFEST_PATH.read_text(encoding="utf-8"))
    manifest = EntitlementManifest.model_validate(raw_manifest)
    assert manifest.schema_version == 1
    assert manifest.namespace == "mail"
    assert len(manifest.actions) == 8
    assert len(manifest.bundles) == 4

    bundle_map = {b.bundle_id: b for b in manifest.bundles}
    assert set(bundle_map) == {
        "inbox_user",
        "team_manager",
        "tenant_admin",
        "continuity_auditor",
    }

    # Separation-of-duties hard law: tenant_admin & continuity_auditor NEVER get mail:inbox:read!
    for restricted_bundle in ("tenant_admin", "continuity_auditor"):
        actions_set = set(bundle_map[restricted_bundle].actions)
        assert "mail:inbox:read" not in actions_set
        assert "mail:draft:stage" not in actions_set
        assert "mail:draft:send" not in actions_set

    assert "mail:admin:continuity_handover" in bundle_map["continuity_auditor"].actions
    assert "mail:admin:continuity_handover" not in bundle_map["tenant_admin"].actions
    assert "mail:admin:continuity_handover" not in bundle_map["inbox_user"].actions

    registry = EntitlementRegistry()
    registry.register_raw("mail_organizer", raw_manifest)
    for tool_name, expected_action in MCP_TOOL_ACTIONS.items():
        assert registry.action_for_mcp_tool(tool_name) == expected_action

    # Validate I18nCatalog loads locales/en_US.json cleanly with 0 missing keys
    cat = I18nCatalog()
    cat.load_app("mail_organizer", LOCALES_DIR)
    en_keys = cat.keys("en_US")
    assert len(en_keys) >= 140
    assert cat.missing_keys() == frozenset()
    assert "apps.mail_organizer.app.title" in en_keys
    assert "apps.mail_organizer.desktop.pane4_heading" in en_keys
    assert "apps.mail_organizer.admin.tier3_heading" in en_keys
    assert "apps.mail_organizer.connectors.cloud_drive_acl_notice" in en_keys


def test_ui_guard_all_five_html_templates() -> None:
    """Enforce `UI-GUARD` across all 5 `.html` templates (`0` `| safe`, `0` `on*=`, `100%` i18n, CSRF, ARIA)."""
    ensure_mail_organizer_locales_loaded()
    cat = I18nCatalog()
    cat.load_app("mail_organizer", LOCALES_DIR)
    en_keys = cat.keys("en_US")

    html_files = sorted(p.name for p in TEMPLATES_DIR.glob("*.html"))
    assert html_files == [
        "admin_console.html",
        "connectors.html",
        "desktop_workspace.html",
        "mobile_card.html",
        "vocal_brief.html",
    ]

    safe_filter_re = re.compile(r"\|\s*safe\b")
    t_key_re = re.compile(r"""\bt\(\s*['"]([^'"]+)['"]""")
    jinja_expr_or_stmt_re = re.compile(r"\{\{.*?\}\}|\{%.*?%\}|\{#.*?#\}", re.DOTALL)

    for filename in html_files:
        raw_html = (TEMPLATES_DIR / filename).read_text(encoding="utf-8")

        # 1. Zero `| safe` filters anywhere
        assert safe_filter_re.search(raw_html) is None, f"Forbidden |safe filter in {filename}"

        # 2. Every t('...') key exists in locales/en_US.json
        referenced_keys = t_key_re.findall(raw_html)
        assert len(referenced_keys) >= 10, f"Expected localized keys in {filename}"
        for key in referenced_keys:
            assert key.startswith("apps.mail_organizer."), f"Invalid key namespace {key} in {filename}"
            assert key in en_keys, f"Missing i18n key '{key}' referenced in {filename}"

        # 3. Strip Jinja expressions/tags and inspect pure HTML structure
        stripped_html = jinja_expr_or_stmt_re.sub("", raw_html)
        inspector = _HtmlUiGuardInspector()
        inspector.feed(stripped_html)

        assert inspector.inline_event_attrs == [], (
            f"Forbidden inline JS event handlers in {filename}: {inspector.inline_event_attrs}"
        )
        assert inspector.unlocalized_text_nodes == [], (
            f"Unlocalized raw HTML text nodes in {filename}: {inspector.unlocalized_text_nodes}"
        )
        assert inspector.aria_or_role_count >= 3, f"Insufficient ARIA landmarks in {filename}"
        assert inspector.post_forms_with_csrf == inspector.post_forms_total, (
            f"POST form missing csrf_token hidden input in {filename}"
        )


# ============================================================================
# 2. `PROC-U05`: Desktop 4-Pane Workspace & Thread JSON APIs
# ============================================================================


@pytest.mark.asyncio
async def test_desktop_workspace_4pane_rbac_and_xss_autoescape(tmp_path: Path) -> None:
    """Verify `/admin/apps/mail-organizer/workspace` enforces RBAC (`403` admin vs `200` user) & autoescapes XSS."""
    app, desktop_svc, _, _, _, _, _, _, _ = _build_surface_stack(tmp_path)

    # Seed an ACTION_QUEUE thread with hostile <script> payload + a Rescued Forgotten thread
    await desktop_svc.card_service.seed_card_fixture(
        tenant_id="tenant_alpha",
        user_id=101,
        thread_id="thr_xss",
        subject='<script>alert("xss")</script> Q3 Renewal',
        card_summary='<img src=x onerror=alert(1)> Urgent pricing update.',
        staged_draft=_make_staged_draft(thread_id="thr_xss"),
    )
    keys = desktop_svc.card_service.resolve_keys("tenant_alpha", 101)
    async with desktop_svc.card_service.open_vault_session("tenant_alpha", 101, write=True) as sess:
        thr_repo = ThreadAndEventRepo(sess, desktop_svc._cipher, keys, clock=desktop_svc.clock)
        thr_repo.upsert_thread(
            external_thread_id="ext_forgotten_1",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Forgotten 45-Day Vendor Escrow Deposit",
            pre_t0_bucket=PreT0Bucket.BURIED_UNCLOSED_FORGOTTEN_15_TO_90D,
            thread_id="thr_forgotten",
            now_utc=FIXED_NOW,
        )

    client = TestClient(app)

    # 1. tenant_admin is strictly forbidden from reading user workspace (`HTTP 403`)
    r_denied = client.get(
        f"{ADMIN_APP_PREFIX}/workspace",
        headers=_auth_headers(principal_id="admin_900", roles=["tenant_admin"]),
    )
    assert r_denied.status_code == 403

    # 2. inbox_user renders all 4 panes with ETag, Rescued Forgotten list, and escaped HTML
    r_ok = client.get(
        f"{ADMIN_APP_PREFIX}/workspace?thread_id=thr_xss",
        headers=_auth_headers(principal_id="user_101", roles=["inbox_user"]),
    )
    assert r_ok.status_code == 200
    assert "ETag" in r_ok.headers
    body = r_ok.text
    assert 'id="pane-1-zones"' in body
    assert 'id="pane-2-stances"' in body
    assert 'id="pane-3-context-360"' in body
    assert 'id="pane-4-composer"' in body
    assert "Forgotten 45-Day Vendor Escrow Deposit" in body
    assert '<script>alert("xss")</script>' not in body
    assert "&lt;script&gt;alert(&#34;xss&#34;)&lt;/script&gt;" in body or "&lt;script&gt;" in body


@pytest.mark.asyncio
async def test_thread_apis_safety_gates_etag_undo_export_relook_and_preview(tmp_path: Path) -> None:
    """End-to-end HTTP test for `/api/threads/{id}/{stage,approve,undo,export,relook-or-inject}` & attachment preview."""
    app, desktop_svc, _, _, clock, outbox, _, mail_port, _ = _build_surface_stack(tmp_path)
    tid = "tenant_alpha"
    uid = 101
    hdrs = _auth_headers(principal_id="user_101", roles=["inbox_user"], tenant_id=tid)
    client = TestClient(app)

    # ── A. BCC Confidentiality Gate (`422 BCC_REPLY_LEAK_BLOCKED`) ──
    await desktop_svc.card_service.seed_card_fixture(
        tenant_id=tid,
        user_id=uid,
        thread_id="thr_bcc",
        is_bcc_recipient=True,
        staged_draft=_make_staged_draft(draft_id="d_bcc", thread_id="thr_bcc"),
        overlay=ThreadCardOverlayMeta(
            external_thread_id="ext_bcc",
            bcc_handles=("owner@acme.com",),
        ),
    )
    r_bcc_stage = client.post(
        "/api/threads/thr_bcc/stage",
        headers=hdrs,
        json={"raw_voice_gist": "Looping everyone in", "reply_all": True},
    )
    assert r_bcc_stage.status_code == 422
    assert r_bcc_stage.json()["error_code"] == "BCC_REPLY_LEAK_BLOCKED"

    # BCC export to Jira/CRM must also fail with 422 CRM_EXPORT_PRIVACY_BLOCKED
    r_bcc_exp = client.post(
        "/api/threads/thr_bcc/export",
        headers=hdrs,
        json={"provider": "jira", "target_key": "OPS"},
    )
    assert r_bcc_exp.status_code == 422
    assert r_bcc_exp.json()["error_code"] == "CRM_EXPORT_PRIVACY_BLOCKED"

    # ── B. Missing Promised Attachment (`422`) & Unshared Cloud Link (`422`) & Amount Mismatch (`422` -> `200`) ──
    await desktop_svc.card_service.seed_card_fixture(
        tenant_id=tid,
        user_id=uid,
        thread_id="thr_gates",
        staged_draft=_make_staged_draft(
            draft_id="d_gates",
            thread_id="thr_gates",
            draft_version=1,
            body_text="Please find attached the signed SOW.",
            attached_vault_ids=(),
        ),
    )
    r_att_miss = client.post(
        "/api/threads/thr_gates/approve",
        headers=hdrs,
        json={"draft_id": "d_gates", "expected_draft_version": 1},
    )
    assert r_att_miss.status_code == 422
    assert r_att_miss.json()["error_code"] == "MISSING_PROMISED_ATTACHMENT"

    await desktop_svc.card_service.seed_card_fixture(
        tenant_id=tid,
        user_id=uid,
        thread_id="thr_drive",
        staged_draft=_make_staged_draft(
            draft_id="d_drive",
            thread_id="thr_drive",
            draft_version=1,
            body_text="Sharing folder https://drive.google.com/file/d/abc123/view",
            unshared_cloud_link_warning=True,
            unshared_drive_urls=("https://drive.google.com/file/d/abc123/view",),
        ),
    )
    r_unshared = client.post(
        "/api/threads/thr_drive/approve",
        headers=hdrs,
        json={
            "draft_id": "d_drive",
            "expected_draft_version": 1,
            "unshared_link_action": "BLOCK_AWAITING_CHOICE",
        },
    )
    assert r_unshared.status_code == 422
    assert r_unshared.json()["error_code"] == "UNSHARED_EXTERNAL_LINK_BLOCKED"

    # Seed visual crop attachment + AMOUNT_MISMATCH_HOLD
    att_dto = AttachmentMetaDto(
        vault_file_id="att_crop_1",
        sha256_hash=hashlib.sha256(TINY_PNG_BYTES).hexdigest(),
        source_kind=AttachmentSourceKind.MIME,
        filename="invoice_q3.pdf",
        mime_type="application/pdf",
        byte_size=len(TINY_PNG_BYTES),
        ocr_confidence=0.92,
        alignment_confidence=0.75,
        arithmetic_verified=False,
        is_password_protected=False,
        is_blocked_extension=False,
        table_row_count=3,
        extracted_summary="Total USD 145,000 vs PO USD 120,000",
        visual_crop_png_bytes=TINY_PNG_BYTES,
    )
    await desktop_svc.card_service.seed_card_fixture(
        tenant_id=tid,
        user_id=uid,
        thread_id="thr_mismatch",
        allow_one_tap_approve=False,
        attachments=(att_dto,),
        staged_draft=_make_staged_draft(
            draft_id="d_mismatch",
            thread_id="thr_mismatch",
            draft_version=1,
            attached_vault_ids=("att_crop_1",),
        ),
        overlay=ThreadCardOverlayMeta(
            external_thread_id="ext_mismatch",
            recipient_tier=RelationshipTier.CLIENT,
            attachment_vault_ids=("att_crop_1",),
            explicit_amount_mismatch_hold=True,
            amount_mismatch_summary="Invoice USD 145k != PO USD 120k",
        ),
    )

    # Preview attachment: 200 for user_101, 404 for user_202 (cross-user IDOR blocked)
    r_prev_ok = client.get("/api/attachments/att_crop_1/preview", headers=hdrs)
    assert r_prev_ok.status_code == 200
    assert r_prev_ok.headers["content-type"] == "image/png"
    assert r_prev_ok.content == TINY_PNG_BYTES

    r_prev_idor = client.get(
        "/api/attachments/att_crop_1/preview",
        headers=_auth_headers(principal_id="user_202", roles=["inbox_user"], tenant_id=tid),
    )
    assert r_prev_idor.status_code == 404

    # Blind approve fails 422 on AMOUNT_MISMATCH_HOLD
    r_mm_block = client.post(
        f"{ADMIN_APP_PREFIX}/api/threads/thr_mismatch/approve",
        headers=hdrs,
        json={
            "draft_id": "d_mismatch",
            "expected_draft_version": 1,
            "acknowledge_amount_mismatch": False,
        },
    )
    assert r_mm_block.status_code == 422

    # Stale ETag / expected_draft_version fails 409
    r_stale = client.post(
        "/api/threads/thr_mismatch/approve",
        headers={**hdrs, "If-Match": '"thr_mismatch:v99"'},
        json={
            "draft_id": "d_mismatch",
            "expected_draft_version": 99,
            "acknowledge_amount_mismatch": True,
        },
    )
    assert r_stale.status_code == 409

    # Explicit override succeeds (`200 UNDO_HOLD`), then Undo within 30s reverts to `STAGED`
    r_mm_ok = client.post(
        "/api/threads/thr_mismatch/approve",
        headers=hdrs,
        json={
            "draft_id": "d_mismatch",
            "expected_draft_version": 1,
            "dispatch_mode": "SEND_30S_UNDO",
            "acknowledge_amount_mismatch": True,
        },
    )
    assert r_mm_ok.status_code == 200
    assert r_mm_ok.json()["status"] == "UNDO_HOLD"

    clock.advance(seconds=10)
    r_undo_ok = client.post(
        "/api/threads/thr_mismatch/undo",
        headers=hdrs,
        json={"draft_id": "d_mismatch"},
    )
    assert r_undo_ok.status_code == 200
    assert r_undo_ok.json()["status"] == "STAGED"

    # Re-approve and advance past 30s grace window -> Undo returns 409
    new_ver = int(r_undo_ok.json()["draft"]["draft_version"])
    r_reapprove = client.post(
        "/api/threads/thr_mismatch/approve",
        headers=hdrs,
        json={
            "draft_id": "d_mismatch",
            "expected_draft_version": new_ver,
            "dispatch_mode": "SEND_30S_UNDO",
            "acknowledge_amount_mismatch": True,
        },
    )
    assert r_reapprove.status_code == 200
    clock.advance(seconds=35)
    r_undo_late = client.post(
        "/api/threads/thr_mismatch/undo",
        headers=hdrs,
        json={"draft_id": "d_mismatch"},
    )
    assert r_undo_late.status_code == 409

    # ── C. Export (`200` Jira & Salesforce vs `422` PERSONAL scope) ──
    r_jira = client.post(
        "/api/threads/thr_mismatch/export",
        headers=hdrs,
        json={"provider": "jira", "target_key": "FIN-42", "note_text": "Verify PO adjustment"},
    )
    assert r_jira.status_code == 200
    assert r_jira.json()["status"] == "EXPORT_QUEUED"
    assert len(outbox.get_pending()) >= 1

    r_crm = client.post(
        "/api/threads/thr_mismatch/export",
        headers=hdrs,
        json={
            "provider": "salesforce",
            "target_key": "DEAL-88",
            "relationship_tier": "CLIENT",
            "note_text": "Approved revised schedule",
        },
    )
    assert r_crm.status_code == 200
    assert r_crm.json()["category"] == "CRM_SYSTEM"

    await desktop_svc.card_service.seed_card_fixture(
        tenant_id=tid,
        user_id=uid,
        thread_id="thr_personal",
        dek_scope=DekScope.PERSONAL,
        subject="Personal Tax Accountant Receipt",
    )
    r_pers_exp = client.post(
        "/api/threads/thr_personal/export",
        headers=hdrs,
        json={"provider": "jira", "target_key": "OPS"},
    )
    assert r_pers_exp.status_code == 422
    assert r_pers_exp.json()["error_code"] == "CRM_EXPORT_PRIVACY_BLOCKED"

    # ── D. Clue Injection (`AUTHORITATIVE_MANUAL_NOTE` + `SUPERSEDES` & `ARCHIVE_RELOOK`) ──
    prior_atom = SemanticAtomDto(
        atom_id="atom_old_cap",
        source_event_id="ev_old",
        project_id=None,
        situation_id="sit_renewal",
        dek_scope=DekScope.WORK,
        atom_kind=AtomKind.FACT,
        entity_slot_key="liability_cap",
        cnt_baseline_value="USD 100,000",
        rev_current_value="USD 100,000",
        polarity=Polarity.AFFIRMED,
        epistemic_status=EpistemicStatus.PROPOSED,
        volatility_class=FactVolatility.DURABLE_CONTRACT,
        valid_from_utc=FIXED_NOW - timedelta(days=5),
        memory_tier=MemoryTier.HOT_ACTIVE,
        activation_score=0.9,
        citation_prose_atom="[Email] USD 100,000",
        evidence_quote_span="USD 100,000",
    )
    await desktop_svc.card_service.seed_card_fixture(
        tenant_id=tid,
        user_id=uid,
        thread_id="thr_clue",
        situation_id="sit_renewal",
        atoms=(prior_atom,),
        staged_draft=_make_staged_draft(draft_id="d_clue", thread_id="thr_clue"),
    )

    r_note = client.post(
        "/api/threads/thr_clue/relook-or-inject",
        headers=hdrs,
        json={
            "mode": "AUTHORITATIVE_MANUAL_NOTE",
            "entity_slot_key": "liability_cap",
            "query_or_note": "USD 250,000 per signed addendum",
        },
    )
    assert r_note.status_code == 200
    note_json = r_note.json()
    assert note_json["inserted_atom"]["atom_kind"] == "MANUAL_NOTE"
    assert note_json["inserted_atom"]["epistemic_status"] == "AUTHORITATIVE"
    assert "atom_old_cap" in note_json["superseded_atom_ids"]

    r_relook = client.post(
        "/api/threads/thr_clue/relook-or-inject",
        headers=hdrs,
        json={"mode": "ARCHIVE_RELOOK", "query_or_note": "liability Clause 14"},
    )
    assert r_relook.status_code == 200
    assert r_relook.json()["mode"] == "ARCHIVE_RELOOK"
    assert r_relook.json()["archive_messages_found"] == len(mail_port.archive_results)


# ============================================================================
# 3. `PROC-U06`: Tier-1 Zero-Content Ops Console & Tier-3 Continuity Handover
# ============================================================================


@pytest.mark.asyncio
async def test_tier1_zero_content_admin_console_and_tier3_mode_b_vs_mode_a(
    tmp_path: Path,
) -> None:
    """Verify Tier-1 leaks `0` vault plaintext strings and Tier-3 enforces `403`/`422`/`200` `WORK`-only unwrap."""
    app, desktop_svc, _, _, _, _, audit, mail_port, tenant_sm = _build_surface_stack(tmp_path)
    client = TestClient(app)

    tid_a = "tenant_mode_a"
    tid_b = "tenant_mode_b"

    # Enroll Mode A user (201) and Mode B user (301) with real RSA-4096 OAEP escrow keys
    await desktop_svc.enroll_tenant_and_user_privacy_mode(
        tenant_id=tid_a,
        user_id=201,
        privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
        admin_user_id=900,
    )
    keys_b = await desktop_svc.enroll_tenant_and_user_privacy_mode(
        tenant_id=tid_b,
        user_id=301,
        privacy_mode=PrivacyMode.MODE_B_AUDITED_CONTINUITY_ESCROW,
        admin_user_id=900,
    )

    # Seed ultra-confidential WORK + PERSONAL vault data in Mode B user 301
    secret_work_subject = "CONFIDENTIAL_BOARD_ACQUISITION_PROJECT_TITAN_88M"
    secret_personal_subject = "PRIVATE_ONCOLOGY_LAB_RESULTS_SEALED_FOREVER"
    await desktop_svc.card_service.seed_card_fixture(
        tenant_id=tid_b,
        user_id=301,
        thread_id="thr_b_work",
        dek_scope=DekScope.WORK,
        subject=secret_work_subject,
        card_summary="Signed term sheet review due Friday.",
    )
    await desktop_svc.card_service.seed_card_fixture(
        tenant_id=tid_b,
        user_id=301,
        thread_id="thr_b_personal",
        dek_scope=DekScope.PERSONAL,
        subject=secret_personal_subject,
        card_summary="Strictly personal medical correspondence.",
    )
    async with desktop_svc.card_service.open_vault_session(tid_b, 301, write=True) as v_sess:
        cmt_repo = CommitmentAndOccasionRepo(
            v_sess, desktop_svc._cipher, keys_b, clock=desktop_svc.clock
        )
        cmt_repo.upsert_commitment(
            CommitmentDto(
                commitment_id="cmt_b_work_1",
                atom_id="atom_b_work_1",
                thread_id="thr_b_work",
                dek_scope=DekScope.WORK,
                direction=CommitmentDirection.OWED_BY_ME,
                status=CommitmentStatus.COMMITTED,
                polarity=Polarity.AFFIRMED,
                deadline_type=DeadlineType.HARD_SLA,
                counterparty_tz="Asia/Kolkata",
                title_short="Deliver Project Titan redlines",
                evidence_quote="Deliver redlines by Friday",
            )
        )
        cmt_repo.upsert_commitment(
            CommitmentDto(
                commitment_id="cmt_b_pers_1",
                atom_id="atom_b_pers_1",
                thread_id="thr_b_personal",
                dek_scope=DekScope.PERSONAL,
                direction=CommitmentDirection.OWED_BY_ME,
                status=CommitmentStatus.COMMITTED,
                polarity=Polarity.AFFIRMED,
                deadline_type=DeadlineType.HARD_SLA,
                counterparty_tz="Asia/Kolkata",
                title_short="Pay private clinic co-pay",
                evidence_quote="Clinic receipt",
            )
        )

    # Seed Plane B1 zero-plaintext telemetry counters
    with tenant_sm() as t_sess:
        t_sess.add(
            TenantUserTelemetryModel(
                tenant_id=tid_b,
                user_id=301,
                oauth_status=OAuthHealthStatus.LINKED.value,
                wa_coex_status="ACTIVE_24H",
                connector_health_json='{"jira": "LINKED"}',
                bootstrap_state="STEADY_STATE",
                last_poll_utc=FIXED_NOW,
                triaged_7d_count=42,
                action_queue_count=5,
                overdue_count=1,
                llm_cost_7d_usd=0.3845,
                median_dq1=0.94,
                dpdp_consent_mode=DpdpConsentMode.ALL_PARTY_CONSENT.value,
            )
        )
        t_sess.commit()

    # ── 1. Tier-1 Zero-Plaintext Ops Console (`0` vault opens & `0` plaintext leak) ──
    desktop_svc.vault_session_open_count = 0
    admin_hdrs_b = _auth_headers(
        principal_id="admin_900", roles=["tenant_admin"], tenant_id=tid_b
    )

    r_html = client.get(f"{ADMIN_APP_PREFIX}/admin-console", headers=admin_hdrs_b)
    assert r_html.status_code == 200
    assert desktop_svc.vault_session_open_count == 0
    assert secret_work_subject not in r_html.text
    assert secret_personal_subject not in r_html.text
    assert "priya@client.io" not in r_html.text
    assert "301" in r_html.text

    r_json = client.get(
        f"{ADMIN_APP_PREFIX}/admin-console",
        headers={**admin_hdrs_b, "Accept": "application/json"},
    )
    assert r_json.status_code == 200
    assert desktop_svc.vault_session_open_count == 0
    tel_payload = r_json.json()
    assert tel_payload["zero_plaintext_guaranteed"] is True
    assert tel_payload["vault_files_opened"] == 0
    assert tel_payload["totals"]["total_action_queue"] == 5
    raw_tel_str = json.dumps(tel_payload)
    assert secret_work_subject not in raw_tel_str
    assert secret_personal_subject not in raw_tel_str

    # Tier-1 Ops actions: SEND_REAUTH_LINK & RESTART_USER_POLLER (`0` vault opens)
    csrf_b = client.cookies.get("csrf_token") or ""
    admin_hdrs_b = {**admin_hdrs_b, "X-CSRF-Token": csrf_b}
    r_reauth = client.post(
        f"{ADMIN_APP_PREFIX}/admin-console/ops-action",
        headers=admin_hdrs_b,
        json={
            "action": "SEND_REAUTH_LINK",
            "target_user_id": 301,
            "phone_e164": "+919876543210",
        },
    )
    assert r_reauth.status_code == 200
    assert r_reauth.json()["vault_files_opened"] == 0
    assert "token=" in r_reauth.json()["magic_link_url"] or "/auth" in r_reauth.json()["magic_link_url"]

    r_restart = client.post(
        f"{ADMIN_APP_PREFIX}/admin-console/ops-action",
        headers=admin_hdrs_b,
        json={"action": "RESTART_USER_POLLER", "target_user_id": 301},
    )
    assert r_restart.status_code == 200
    assert r_restart.json()["job_kind"] == QueueJobKind.GMAIL_DELTA.value
    assert desktop_svc.vault_session_open_count == 0

    # Tier-2 Org Sync (`200` for tenant_admin, `403` for inbox_user)
    r_org_denied = client.post(
        f"{ADMIN_APP_PREFIX}/admin-console/org-sync",
        headers=_auth_headers(principal_id="user_301", roles=["inbox_user"], tenant_id=tid_b),
        json={"dpdp_consent_mode": "TWO_PARTY_EXPLICIT_NOTICE"},
    )
    assert r_org_denied.status_code == 403

    r_org_ok = client.post(
        f"{ADMIN_APP_PREFIX}/admin-console/org-sync",
        headers=admin_hdrs_b,
        json={
            "org_csv": "email,full_name,department,role_title,manager_email\nuser_301@acme.com,User 301,Sales,Director,vp@acme.com\n",
            "dpdp_consent_mode": "TWO_PARTY_EXPLICIT_NOTICE",
        },
    )
    assert r_org_ok.status_code == 200
    assert r_org_ok.json()["org_directory"]["upserted_members"] == 1

    # ── 2. Tier-3 Continuity Handover (`403` RBAC -> `422` payload -> `403` Mode A -> `200` Mode B WORK-only) ──
    # (a) tenant_admin without continuity_auditor role -> 403
    r_h_rbac = client.post(
        f"{ADMIN_APP_PREFIX}/admin-console/continuity-handover",
        headers=admin_hdrs_b,
        json={
            "target_user_id": 301,
            "backup_assignee_email": "backup@acme.com",
            "reason_code": "MEDICAL_LEAVE",
            "ticket_reference": "HR-INC-2026-99",
        },
    )
    assert r_h_rbac.status_code == 403

    auditor_hdrs_a = _auth_headers(
        principal_id="auditor_700", roles=["continuity_auditor"], tenant_id=tid_a, csrf_token=csrf_b
    )
    auditor_hdrs_b = _auth_headers(
        principal_id="auditor_700", roles=["continuity_auditor"], tenant_id=tid_b, csrf_token=csrf_b
    )

    # (b) Malformed / missing dual-control ticket or self-handover -> 422 INVALID_HANDOVER_PAYLOAD
    r_h_422_dual = client.post(
        f"{ADMIN_APP_PREFIX}/admin-console/continuity-handover",
        headers=auditor_hdrs_b,
        json={
            "target_user_id": 301,
            "backup_assignee_email": "backup@acme.com",
            "reason_code": "MEDICAL_LEAVE",
            "ticket_reference": "HR-INC-2026-99",
            "dual_control_confirmed": False,
        },
    )
    assert r_h_422_dual.status_code == 422
    assert r_h_422_dual.json()["error_code"] == "INVALID_HANDOVER_PAYLOAD"

    r_h_422_ticket = client.post(
        f"{ADMIN_APP_PREFIX}/admin-console/continuity-handover",
        headers=auditor_hdrs_b,
        json={
            "target_user_id": 301,
            "backup_assignee_email": "backup@acme.com",
            "reason_code": "MEDICAL_LEAVE",
            "ticket_reference": "",
        },
    )
    assert r_h_422_ticket.status_code == 422
    assert r_h_422_ticket.json()["error_code"] == "INVALID_HANDOVER_PAYLOAD"

    # (c) Mode A Strict Zero-Knowledge tenant -> 403 PRIVACY_SCOPE_SEALED
    r_h_mode_a = client.post(
        f"{ADMIN_APP_PREFIX}/admin-console/continuity-handover",
        headers=auditor_hdrs_a,
        json={
            "target_user_id": 201,
            "backup_assignee_email": "backup@acme.com",
            "reason_code": "MEDICAL_LEAVE",
            "ticket_reference": "HR-INC-2026-100",
        },
    )
    assert r_h_mode_a.status_code == 403
    assert r_h_mode_a.json()["error_code"] == "PRIVACY_SCOPE_SEALED"

    # (d) Mode B requesting DekScope.PERSONAL -> 403 PRIVACY_SCOPE_SEALED
    r_h_pers = client.post(
        f"{ADMIN_APP_PREFIX}/admin-console/continuity-handover",
        headers=auditor_hdrs_b,
        json={
            "target_user_id": 301,
            "backup_assignee_email": "backup@acme.com",
            "reason_code": "MEDICAL_LEAVE",
            "ticket_reference": "HR-INC-2026-101",
            "requested_scope": "PERSONAL",
        },
    )
    assert r_h_pers.status_code == 403
    assert r_h_pers.json()["error_code"] == "PRIVACY_SCOPE_SEALED"

    # (e) Mode B valid dual-control handover -> 200 WORK-only unwrap + AuditEngine + employee notice + 0 PERSONAL!
    r_h_ok = client.post(
        f"{ADMIN_APP_PREFIX}/admin-console/continuity-handover",
        headers=auditor_hdrs_b,
        json={
            "target_user_id": 301,
            "backup_assignee_email": "backup.lead@acme.com",
            "reason_code": "MEDICAL_EMERGENCY",
            "ticket_reference": "HR-INC-2026-777",
        },
    )
    assert r_h_ok.status_code == 200
    handover_body = r_h_ok.json()
    assert handover_body["status"] == "HANDOVER_ACTIVE"
    assert handover_body["audit_event_type"] == BreakGlassAuditEventType
    assert len(handover_body["audit_chain_sha256"]) == 64
    assert handover_body["unwrapped_scope"] == "WORK"
    assert handover_body["personal_scope_sealed"] is True
    assert handover_body["employee_notified_utc"] is not None
    assert handover_body["reassigned_work_commitments"] == 1

    # WORK thread/commitment exposed, PERSONAL strictly absent!
    handover_raw = json.dumps(handover_body)
    assert secret_work_subject in handover_raw
    assert "Deliver Project Titan redlines" in handover_raw
    assert secret_personal_subject not in handover_raw
    assert "Pay private clinic co-pay" not in handover_raw
    assert "thr_b_personal" not in handover_raw

    # Transparency notice dispatched via MailProviderPort + AuditEngine JSONL persisted
    assert any("HR-INC-2026-777" in m["subject"] for m in mail_port.sent_messages)
    audit_jsonl_files = list((tmp_path / "audit_logs").glob("*.jsonl"))
    assert len(audit_jsonl_files) >= 1
    audit_lines = "\n".join(p.read_text(encoding="utf-8") for p in audit_jsonl_files)
    assert BreakGlassAuditEventType in audit_lines


# ============================================================================
# 4. `connector_routes.py`: PKCE OAuth, `SERVICE_PAT`, CSV/ZIP & Webhooks
# ============================================================================


@pytest.mark.asyncio
async def test_connector_routes_pkce_pat_imports_and_webhooks(tmp_path: Path) -> None:
    """Verify PKCE authorize/callback, `CloudDrive` `SERVICE_PAT` block, CSV/ZIP imports & `< 100ms` webhooks."""

    async def _mock_oauth_handler(req: httpx.Request) -> httpx.Response:
        assert req.method == "POST"
        form_body = req.content.decode("utf-8")
        assert "code_verifier=" in form_body
        return httpx.Response(
            200,
            json={
                "access_token": "ya29.pkce_drive_access_tok",
                "refresh_token": "1//pkce_drive_refresh_tok",
                "expires_in": 3600,
                "email": "user101@acme.com",
            },
        )

    mock_http = httpx.AsyncClient(transport=httpx.MockTransport(_mock_oauth_handler))
    try:
        app, _, _, _, _, _, _, _, _ = _build_surface_stack(tmp_path, http_client=mock_http)
        client = TestClient(app)
        tid = "tenant_conn"
        hdrs = _auth_headers(principal_id="user_101", roles=["inbox_user"], tenant_id=tid)

        # 1. Save SERVICE_PAT for Jira -> 200, verify secret never leaks in GET /connectors
        super_secret_pat = "ATATT3xFfGF0_SUPER_SECRET_JIRA_PAT_998877"
        webhook_secret = "whsec_linear_hmac_test_key_32bytes_min_len"
        r_jira_pat = client.post(
            f"{ADMIN_APP_PREFIX}/connectors/jira",
            headers=hdrs,
            json={
                "auth_mode": "SERVICE_PAT",
                "base_url": "https://acme.atlassian.net",
                "client_secret": super_secret_pat,
                "webhook_secret": webhook_secret,
            },
        )
        assert r_jira_pat.status_code == 200
        assert r_jira_pat.json()["tenant_secret_encrypted"] is True

        r_linear_cfg = client.post(
            "/connectors/linear",
            headers=hdrs,
            json={
                "auth_mode": "SERVICE_PAT",
                "client_secret": "lin_api_secret_token",
                "webhook_secret": webhook_secret,
            },
        )
        assert r_linear_cfg.status_code == 200

        r_hub_html = client.get(f"{ADMIN_APP_PREFIX}/connectors", headers=hdrs)
        assert r_hub_html.status_code == 200
        assert super_secret_pat not in r_hub_html.text
        assert webhook_secret not in r_hub_html.text

        r_hub_json = client.get(
            "/connectors",
            headers={**hdrs, "Accept": "application/json"},
        )
        assert r_hub_json.status_code == 200
        assert len(r_hub_json.json()["connectors"]) == 15
        assert super_secret_pat not in json.dumps(r_hub_json.json())

        # 2. Cloud Drive SERVICE_PAT is strictly rejected (`HTTP 422 CLOUD_DRIVE_PAT_FORBIDDEN`)
        csrf_conn = client.cookies.get("csrf_token") or ""
        hdrs = {**hdrs, "X-CSRF-Token": csrf_conn}
        for drive_prv in ("google_drive", "onedrive", "sharepoint", "dropbox"):
            r_drive_pat = client.post(
                f"/connectors/{drive_prv}",
                headers=hdrs,
                json={"auth_mode": "SERVICE_PAT", "client_secret": "bad_shared_pat"},
            )
            assert r_drive_pat.status_code == 422
            assert r_drive_pat.json()["error_code"] == "CLOUD_DRIVE_PAT_FORBIDDEN"

        # 3. PKCE OAuth start + callback (`200 LINKED`, single-use `state_jwt` replay -> `403`)
        r_pkce_start = client.get(
            "/integrations/mail-organizer/oauth/google_drive/start",
            headers={**hdrs, "Accept": "application/json"},
        )
        assert r_pkce_start.status_code == 200
        auth_url = r_pkce_start.json()["authorize_url"]
        parsed_qs = parse_qs(urlparse(auth_url).query)
        assert parsed_qs["code_challenge_method"] == ["S256"]
        state_jwt = parsed_qs["state"][0]

        r_pkce_cb = client.get(
            "/integrations/mail-organizer/oauth/google_drive/callback",
            params={"state": state_jwt, "code": "oauth_auth_code_123"},
        )
        assert r_pkce_cb.status_code == 200
        assert r_pkce_cb.json()["status"] == "LINKED"

        # Replaying the exact same single-use state_jwt MUST fail with 403!
        r_pkce_replay = client.get(
            "/integrations/mail-organizer/oauth/google_drive/callback",
            params={"state": state_jwt, "code": "oauth_auth_code_123"},
        )
        assert r_pkce_replay.status_code == 403

        # 4. Org CSV, Holiday CSV (`200`) & WhatsApp `.zip` (`202` valid vs `422` corrupt)
        r_org = client.post(
            "/connectors/import/org-csv",
            headers=hdrs,
            json={
                "csv_content": (
                    "email,full_name,department,role_title,manager_email\n"
                    "anita@acme.com,Anita Rao,Finance,Controller,cfo@acme.com\n"
                )
            },
        )
        assert r_org.status_code == 200
        assert r_org.json()["upserted_members"] == 1

        r_hol = client.post(
            "/connectors/import/holiday-csv",
            headers=hdrs,
            json={
                "csv_content": (
                    "region_code,cal_date,occasion_name,is_company_holiday\n"
                    "IN-MH,2026-11-08,Diwali,true\n"
                )
            },
        )
        assert r_hol.status_code == 200
        assert r_hol.json()["upserted_holidays"] == 1

        zip_buf = io.BytesIO()
        with zipfile.ZipFile(zip_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("_chat.txt", "[10/09/26, 09:00:00] Priya: Please confirm Friday delivery\n")
        r_wa_ok = client.post(
            "/connectors/import/whatsapp-zip",
            headers=hdrs,
            files={"whatsapp_zip": ("chat_export.zip", zip_buf.getvalue(), "application/zip")},
        )
        assert r_wa_ok.status_code == 202
        assert r_wa_ok.json()["job_kind"] == QueueJobKind.WA_ZIP_IMPORT.value

        r_wa_bad = client.post(
            "/connectors/import/whatsapp-zip",
            headers=hdrs,
            files={"whatsapp_zip": ("corrupt.zip", b"NOT_A_ZIP_HEADER", "application/zip")},
        )
        assert r_wa_bad.status_code == 422
        assert r_wa_bad.json()["error_code"] == "WHATSAPP_ZIP_SAFETY_BLOCKED"

        # 5. External Webhook Ingress (`< 100ms` HMAC & Atlassian QSH JWT -> `202`, invalid -> `403`)
        wh_body = b'{"action":"update","issueKey":"FIN-42"}'
        good_hmac = hmac.new(webhook_secret.encode("utf-8"), wh_body, hashlib.sha256).hexdigest()

        r_wh_bad = client.post(
            "/webhooks/integrations/linear",
            headers={"X-Tenant-ID": tid, "Linear-Signature": "deadbeef"},
            content=wh_body,
        )
        assert r_wh_bad.status_code == 403

        r_wh_ok = client.post(
            "/webhooks/integrations/linear",
            headers={"X-Tenant-ID": tid, "Linear-Signature": good_hmac},
            content=wh_body,
        )
        assert r_wh_ok.status_code == 202
        assert r_wh_ok.json()["elapsed_ms"] < 100.0

        # Atlassian QSH JWT verification on `/webhooks/integrations/jira`
        canonical_req = "POST&/webhooks/integrations/jira&"
        qsh = hashlib.sha256(canonical_req.encode("utf-8")).hexdigest()
        now_epoch = int(time.time())
        atlassian_jwt = jwt.encode(
            {"iss": "jira-cloud", "qsh": qsh, "iat": now_epoch - 5, "exp": now_epoch + 300},
            webhook_secret,
            algorithm="HS256",
        )
        r_jira_wh = client.post(
            "/webhooks/integrations/jira",
            headers={"X-Tenant-ID": tid, "Authorization": f"JWT {atlassian_jwt}"},
            content=wh_body,
        )
        assert r_jira_wh.status_code == 202
    finally:
        await mock_http.aclose()


# ============================================================================
# 5. `PROC-U07`: All `11` Scoped CQRS MCP Tools & `authorize_mcp_tool`
# ============================================================================


@pytest.mark.asyncio
async def test_eleven_cqrs_mcp_tools_entitlements_redaction_and_outbox(tmp_path: Path) -> None:
    """Verify all `11` CQRS MCP tools enforce `authorize_mcp_tool`, `PERSONAL`/`Bcc:` redaction & HMAC dispatch."""
    _, desktop_svc, _, mcp_srv, _, outbox, _, _, _ = _build_surface_stack(tmp_path)

    tools = build_cqrs_mcp_tools(mcp_srv)
    assert len(tools) == 11
    assert tuple(t["name"] for t in tools) == MCP_TOOL_NAMES
    assert len([t for t in MCP_TOOL_NAMES if MCP_TOOL_TIERS[t].value == "READ"]) == 4
    assert len([t for t in MCP_TOOL_NAMES if MCP_TOOL_TIERS[t].value == "STAGE"]) == 6
    assert len([t for t in MCP_TOOL_NAMES if MCP_TOOL_TIERS[t].value == "APPROVE"]) == 1

    # Configure real core_platform EntitlementRegistry + EntitlementGate in "enforce" mode
    ent_engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    ent_repo = EntitlementRepository(engine=ent_engine)
    ent_registry = EntitlementRegistry()
    assert (
        ent_registry.register_raw(
            "mail_organizer",
            json.loads(ENTITLEMENTS_MANIFEST_PATH.read_text(encoding="utf-8")),
        )
        is True
    )

    tid = "tenant_mcp"
    grp_users = ent_repo.create_group(tid, "Inbox Operators", None, "USER")
    ent_repo.add_member(tid, grp_users.id, "user_101")
    ent_repo.create_binding(
        tid,
        grp_users.id,
        "mail_organizer",
        "inbox_user",
        Scope.TENANT,
        None,
        "sha256:inbox_user",
        "super_admin",
    )

    grp_admins = ent_repo.create_group(tid, "IT Ops Admins", None, "USER")
    ent_repo.add_member(tid, grp_admins.id, "admin_901")
    ent_repo.create_binding(
        tid,
        grp_admins.id,
        "mail_organizer",
        "tenant_admin",
        Scope.TENANT,
        None,
        "sha256:tenant_admin",
        "super_admin",
    )

    gate = EntitlementGate(
        EntitlementEvaluator(ent_repo, ent_registry),
        ent_repo,
        EntitlementAuditor(),
        ent_registry,
        lambda: "enforce",
    )
    set_registry(ent_registry)
    set_repository(ent_repo)
    set_gate(gate)
    try:
        ctx_user = SecurityContext(
            principal_id="user_101",
            principal_type="web_admin",
            tenant_id=tid,
            user_roles=["inbox_user"],
            permitted_apps=["mail_organizer"],
            is_authenticated=True,
        )
        ctx_admin = SecurityContext(
            principal_id="admin_901",
            principal_type="web_admin",
            tenant_id=tid,
            user_roles=["tenant_admin"],
            permitted_apps=["mail_organizer"],
            is_authenticated=True,
        )
        ctx_unbound = SecurityContext(
            principal_id="user_999",
            principal_type="web_admin",
            tenant_id=tid,
            user_roles=["viewer"],
            permitted_apps=["mail_organizer"],
            is_authenticated=True,
        )

        # Seed WORK thread, WORK BCC thread, PERSONAL thread, contact, commitments, & atoms for user_101
        await desktop_svc.card_service.seed_card_fixture(
            tenant_id=tid,
            user_id=101,
            thread_id="thr_mcp_work",
            dek_scope=DekScope.WORK,
            subject="Enterprise Renewal Schedule",
            card_summary="Confirm Friday delivery for Acme.",
            situation_id="sit_mcp_1",
            staged_draft=_make_staged_draft(draft_id="d_mcp_1", thread_id="thr_mcp_work"),
            overlay=ThreadCardOverlayMeta(
                external_thread_id="ext_mcp_work",
                recipient_tier=RelationshipTier.CLIENT,
            ),
        )
        await desktop_svc.card_service.seed_card_fixture(
            tenant_id=tid,
            user_id=101,
            thread_id="thr_mcp_bcc",
            dek_scope=DekScope.WORK,
            is_bcc_recipient=True,
            subject="Board FYI\nBcc: secret_board@acme.com",
            card_summary="FYI for secret_board@acme.com on vendor switch.",
            overlay=ThreadCardOverlayMeta(
                external_thread_id="ext_mcp_bcc",
                bcc_handles=("secret_board@acme.com",),
            ),
        )
        await desktop_svc.card_service.seed_card_fixture(
            tenant_id=tid,
            user_id=101,
            thread_id="thr_mcp_pers",
            dek_scope=DekScope.PERSONAL,
            subject="SECRET_PERSONAL_MORTGAGE_STATEMENT",
            card_summary="Personal bank account details.",
        )

        keys = desktop_svc.card_service.resolve_keys(tid, 101)
        async with desktop_svc.card_service.open_vault_session(tid, 101, write=True) as sess:
            c_repo = ContactAndIdentityRepo(sess, desktop_svc._cipher, keys, clock=desktop_svc.clock)
            cmt_repo = CommitmentAndOccasionRepo(
                sess, desktop_svc._cipher, keys, clock=desktop_svc.clock
            )
            proj_repo = ProjectAndSituationRepo(
                sess, desktop_svc._cipher, keys, clock=desktop_svc.clock
            )
            proj_repo.create_or_update_situation(
                canonical_title="Enterprise Renewal",
                dek_scope=DekScope.WORK,
                last_activity_utc=FIXED_NOW,
                situation_id="sit_mcp_1",
            )
            priya = c_repo.upsert_contact(
                handle="priya@client.io",
                display_name="Priya Nair",
                org_name="ClientCorp",
                relationship_tier=RelationshipTier.CLIENT,
                now_utc=FIXED_NOW,
            )
            assert priya is not None
            cmt_work = cmt_repo.upsert_commitment(
                CommitmentDto(
                    commitment_id="cmt_mcp_work_1",
                    atom_id="atom_mcp_work_1",
                    situation_id="sit_mcp_1",
                    thread_id="thr_mcp_work",
                    dek_scope=DekScope.WORK,
                    direction=CommitmentDirection.OWED_BY_ME,
                    counterparty_contact_id=priya.contact_id,
                    status=CommitmentStatus.COMMITTED,
                    polarity=Polarity.AFFIRMED,
                    deadline_type=DeadlineType.HARD_SLA,
                    counterparty_tz="Asia/Kolkata",
                    title_short="Send final renewal schedule",
                    evidence_quote="Send by Friday",
                )
            )
            cmt_pers = cmt_repo.upsert_commitment(
                CommitmentDto(
                    commitment_id="cmt_mcp_pers_1",
                    atom_id="atom_mcp_pers_1",
                    thread_id="thr_mcp_pers",
                    dek_scope=DekScope.PERSONAL,
                    direction=CommitmentDirection.OWED_BY_ME,
                    counterparty_contact_id=priya.contact_id,
                    status=CommitmentStatus.COMMITTED,
                    polarity=Polarity.AFFIRMED,
                    deadline_type=DeadlineType.HARD_SLA,
                    counterparty_tz="Asia/Kolkata",
                    title_short="Pay personal mortgage",
                    evidence_quote="Personal bank statement",
                )
            )

        # ── Permission & IDOR Checks ──
        with pytest.raises(EntitlementDeniedError):
            await mcp_srv.mail_get_action_queue(ctx_admin)
        with pytest.raises(EntitlementDeniedError):
            await mcp_srv.mail_get_action_queue(ctx_unbound)
        with pytest.raises(PrivacyScopeSealedError):
            await mcp_srv.mail_get_action_queue(ctx_user, user_id=999)
        with pytest.raises(PrivacyScopeSealedError):
            await mcp_srv.mail_get_action_queue(ctx_user, dek_scope="PERSONAL")

        # ── 01. mail_get_action_queue (`WORK` only + `Bcc:` scrubbed) ──
        q_res = await mcp_srv.mail_get_action_queue(ctx_user)
        q_json = json.dumps(q_res)
        assert "thr_mcp_work" in q_json
        assert "SECRET_PERSONAL_MORTGAGE_STATEMENT" not in q_json
        assert "secret_board@acme.com" not in q_json
        bcc_item = next(i for i in q_res["items"] if i["thread_id"] == "thr_mcp_bcc")
        assert bcc_item["allow_reply_all"] is False

        # ── 02. mail_get_contact_360_dossier (`0` PERSONAL commitments) ──
        dos_res = await mcp_srv.mail_get_contact_360_dossier(
            ctx_user, handle_or_contact_id="priya@client.io"
        )
        assert dos_res["found"] is True
        dos_json = json.dumps(dos_res)
        assert "Send final renewal schedule" in dos_json
        assert "Pay personal mortgage" not in dos_json

        # ── 03. mail_search_hybrid_context (`0` PERSONAL index hydration) ──
        srch_res = await mcp_srv.mail_search_hybrid_context(ctx_user, query="Renewal mortgage")
        srch_json = json.dumps(srch_res)
        assert "SECRET_PERSONAL_MORTGAGE_STATEMENT" not in srch_json

        # ── 04. mail_list_commitments (`WORK` only) ──
        cmts_res = await mcp_srv.mail_list_commitments(ctx_user)
        cmt_ids = {c["commitment_id"] for c in cmts_res["commitments"]}
        assert cmt_work.commitment_id in cmt_ids
        assert cmt_pers.commitment_id not in cmt_ids

        # ── 05. mail_stage_guided_reply (`STAGE` only, `0` outbox sends, `Bcc:` guarded) ──
        with pytest.raises(BccReplyLeakBlockedError):
            await mcp_srv.mail_stage_guided_reply(
                ctx_user,
                thread_id="thr_mcp_bcc",
                raw_voice_gist="Reply to everyone",
                reply_all=True,
            )
        outbox_before = len(outbox.get_pending())
        st_res = await mcp_srv.mail_stage_guided_reply(
            ctx_user,
            thread_id="thr_mcp_work",
            raw_voice_gist="Confirming Friday 4pm IST delivery.",
        )
        assert st_res["dispatched_externally"] is False
        assert st_res["draft"]["status"] == "STAGED"
        assert len(outbox.get_pending()) == outbox_before

        # ── 06. mail_stage_staff_one_tap_ask (`STAGED_AWAITING_TAP`, strips forbidden terms) ──
        chase_res = await mcp_srv.mail_stage_staff_one_tap_ask(
            ctx_user,
            thread_id="thr_mcp_work",
            delegate_handle="rohit@acme.com",
            redacted_question_1line="Confirm ProjectLotus inventory count by 3pm",
            forbidden_terms=("ProjectLotus",),
        )
        assert chase_res["chase"]["status"] == StaffChaseStatus.STAGED_AWAITING_TAP.value
        assert "ProjectLotus" not in chase_res["chase"]["redacted_question"]

        # ── 07. mail_link_external_work_item (`200` WORK vs `CrmExportPrivacyBlockedError` PERSONAL/Bcc) ──
        with pytest.raises(CrmExportPrivacyBlockedError):
            await mcp_srv.mail_link_external_work_item(
                ctx_user, thread_id="thr_mcp_pers", provider="jira", target_key="OPS"
            )
        with pytest.raises(CrmExportPrivacyBlockedError):
            await mcp_srv.mail_link_external_work_item(
                ctx_user, thread_id="thr_mcp_bcc", provider="jira", target_key="OPS"
            )
        link_res = await mcp_srv.mail_link_external_work_item(
            ctx_user, thread_id="thr_mcp_work", provider="linear", target_key="ENG-9"
        )
        assert link_res["status"] == "EXPORT_QUEUED"

        # ── 08. mail_confirm_revocation_checklist (`WORK` allowed, `PERSONAL` blocked) ──
        with pytest.raises(PrivacyScopeSealedError):
            await mcp_srv.mail_confirm_revocation_checklist(
                ctx_user,
                decisions=[{"commitment_id": cmt_pers.commitment_id, "decision": "CANCEL"}],
            )
        rev_res = await mcp_srv.mail_confirm_revocation_checklist(
            ctx_user,
            decisions=[{"commitment_id": cmt_work.commitment_id, "decision": "CANCEL"}],
        )
        assert rev_res["updated"][0]["status"] == CommitmentStatus.CANCELLED.value

        # ── 09. mail_update_screener_rule (`PublicWebmailDomains` sweep rejected!) ──
        with pytest.raises(PublicWebmailSweepBlockedError):
            await mcp_srv.mail_update_screener_rule(
                ctx_user,
                sender_handle_or_domain="gmail.com",
                is_domain_sweep_rule=True,
            )
        with pytest.raises(PublicWebmailSweepBlockedError):
            await mcp_srv.mail_update_screener_rule(
                ctx_user,
                sender_handle_or_domain="newsletter@outlook.com",
                is_domain_sweep_rule=True,
            )
        scr_ok = await mcp_srv.mail_update_screener_rule(
            ctx_user,
            sender_handle_or_domain="alerts@vendorsaas.io",
            relationship_tier="BULK_SWEEP",
            is_domain_sweep_rule=True,
        )
        assert scr_ok["is_domain_sweep_rule"] is True
        assert scr_ok["relationship_tier"] == "BULK_SWEEP"

        # ── 10. mail_provide_context_or_relook ──
        clue_res = await mcp_srv.mail_provide_context_or_relook(
            ctx_user,
            thread_id="thr_mcp_work",
            mode="AUTHORITATIVE_MANUAL_NOTE",
            entity_slot_key="delivery_window",
            query_or_note="Confirmed Friday 16:00 IST",
        )
        assert clue_res["inserted_atom"]["atom_kind"] == "MANUAL_NOTE"
        cur_draft_id = str(clue_res["draft"]["draft_id"])
        cur_ver = int(clue_res["draft"]["draft_version"])

        # ── 11. mail_dispatch_approved_reply (`403` bad sig, `409` stale version, `200` HMAC -> Outbox + Audit) ──
        with pytest.raises(MissingApprovalSignatureError):
            await mcp_srv.mail_dispatch_approved_reply(
                ctx_user,
                thread_id="thr_mcp_work",
                draft_id=cur_draft_id,
                expected_draft_version=cur_ver,
                human_approval_signature="forged_invalid_hmac",
            )

        stale_sig = compute_mcp_human_approval_signature(
            tenant_id=tid,
            user_id=101,
            thread_id="thr_mcp_work",
            draft_id=cur_draft_id,
            expected_draft_version=cur_ver + 50,
            dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
        )
        with pytest.raises(StaleCardVersionError):
            await mcp_srv.mail_dispatch_approved_reply(
                ctx_user,
                thread_id="thr_mcp_work",
                draft_id=cur_draft_id,
                expected_draft_version=cur_ver + 50,
                human_approval_signature=stale_sig,
            )

        valid_sig = compute_mcp_human_approval_signature(
            tenant_id=tid,
            user_id=101,
            thread_id="thr_mcp_work",
            draft_id=cur_draft_id,
            expected_draft_version=cur_ver,
            dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
        )
        outbox_pre_dispatch = len(outbox.get_pending())
        disp_res = await mcp_srv.mail_dispatch_approved_reply(
            ctx_user,
            thread_id="thr_mcp_work",
            draft_id=cur_draft_id,
            expected_draft_version=cur_ver,
            human_approval_signature=valid_sig,
        )
        assert disp_res["cqrs_tier"] == "APPROVE"
        assert disp_res["outbox_item_id"].startswith("mo2_mcp_")
        assert len(outbox.get_pending()) == outbox_pre_dispatch + 1

        audit_jsonl_files = list((tmp_path / "audit_logs").glob("*.jsonl"))
        assert len(audit_jsonl_files) >= 1
        audit_text = "\n".join(p.read_text(encoding="utf-8") for p in audit_jsonl_files)
        assert "MCP_DISPATCH_APPROVED_REPLY" in audit_text
    finally:
        set_gate(None)
        set_registry(None)
        set_repository(None)


# ============================================================================
# 6. Full Codebase AST Audit: 6-Level DAG, Purity, Zero Vendor SDKs & Clock
# ============================================================================


def test_codebase_ast_dag_purity_vendor_sdks_and_clock_discipline() -> None:
    """Scan all `mail_organizer_v1/**/*.py` to enforce the 6-level DAG, purity, SDK ban & ClockPort."""
    pkg_root = Path(__file__).resolve().parents[2] / "mail_organizer_v1"
    py_files = sorted(pkg_root.rglob("*.py"))
    assert len(py_files) >= 35

    dag_levels: dict[str, int] = {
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
    }
    forbidden_vendor_roots = {
        "google.genai",
        "google_genai",
        "google.generativeai",
        "anthropic",
        "openai",
        "ollama",
    }
    forbidden_pure_io_roots = {
        "httpx",
        "aiohttp",
        "requests",
        "socket",
        "sqlalchemy",
        "sqlite3",
        "subprocess",
        "fastapi",
    }

    for py_path in py_files:
        rel = py_path.relative_to(pkg_root)
        parts = rel.parts
        subpkg = parts[0] if len(parts) > 1 else ""
        src_level = dag_levels.get(subpkg, 5)
        is_clock_module = rel.as_posix() == "contracts/clock.py"
        is_pure_layer = subpkg in {"normalizers", "domain"}

        tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path))
        for node in ast.walk(tree):
            # 1. Check imports (DAG, vendor SDK ban, pure layer I/O ban)
            imported_modules: list[str] = []
            if isinstance(node, ast.Import):
                imported_modules.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported_modules.append(node.module)

            for mod_name in imported_modules:
                for bad_sdk in forbidden_vendor_roots:
                    assert not (
                        mod_name == bad_sdk or mod_name.startswith(f"{bad_sdk}.")
                    ), f"Forbidden vendor SDK import '{mod_name}' in {rel}"

                if is_pure_layer:
                    top_root = mod_name.split(".", 1)[0]
                    assert top_root not in forbidden_pure_io_roots, (
                        f"Forbidden I/O import '{mod_name}' in pure module {rel}"
                    )
                    assert not mod_name.startswith("urllib.request"), (
                        f"Forbidden urllib.request import in pure module {rel}"
                    )

                if mod_name.startswith("mail_organizer_v1."):
                    target_parts = mod_name.split(".")
                    if len(target_parts) >= 2 and target_parts[1] in dag_levels:
                        target_subpkg = target_parts[1]
                        target_level = dag_levels[target_subpkg]
                        if target_subpkg != subpkg:
                            assert target_level <= src_level, (
                                f"6-level DAG violation in {rel} (L{src_level}): "
                                f"imports {mod_name} (L{target_level})"
                            )
                            # Same-level peer isolation at Level 2/3/5
                            if src_level == target_level and src_level in {2, 3}:
                                raise AssertionError(
                                    f"Peer-layer violation at L{src_level}: {rel} imports {mod_name}"
                                )

            # 2. Check `.now()` / `.utcnow()` calls outside `contracts/clock.py`
            if not is_clock_module and isinstance(node, ast.Call):
                if isinstance(node.func, ast.Attribute) and node.func.attr in {"now", "utcnow"}:
                    raise AssertionError(
                        f"Forbidden .{node.func.attr}() call in {rel}:{node.lineno} "
                        "(must use injected ClockPort)"
                    )
