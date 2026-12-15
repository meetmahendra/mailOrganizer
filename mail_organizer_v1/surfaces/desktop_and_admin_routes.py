# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Desktop 4-Pane Workspace, Thread JSON APIs & 3-Tier Zero-Content / Mode B Admin Console (`STEP_05B` §§ 1–2).

Implements:
- `PROC-U05` (`/admin/apps/mail-organizer/workspace` + `/api/threads/{id}/{stage,approve,undo,export,relook-or-inject}`
  + `/api/attachments/{vault_file_id}/preview`):
  - 4-Pane Triage Workspace (`Zones + Rescued Forgotten`, `Stance Strip + Revocation Boxes`,
    `360° Atoms/CRM/K1 + Page-1 PDF Thumbnail / Visual Crop`, `Gist-Pill & <ins>/<del> Composer`),
  - `allow_reply_all == (not is_bcc_recipient)` (`HTTP 422` `BccReplyLeakBlockedError`),
  - `MissingPromisedAttachmentError` (`HTTP 422`), `UnsharedExternalLinkBlockedError` (`HTTP 422`),
    `AMOUNT_MISMATCH_HOLD` (`HTTP 422`), atomic `draft_version` ETag CAS (`HTTP 409`),
  - `30s` `Undo` (`UNDO_HOLD -> STAGED` if `now_utc < send_after_utc`, else `HTTP 409`),
  - `1-Tap` sanitized export to `PmTrackerPort`, `CalendarProviderPort`, or `CrmProviderPort`
    (raising `CrmExportPrivacyBlockedError` `HTTP 422` on `PERSONAL` or `Bcc:` threads),
  - Dual-path Clue Injection (`ARCHIVE_RELOOK` 4-Way RRF + `>90d` mail archive vs
    `AUTHORITATIVE_MANUAL_NOTE` `MANUAL_NOTE` `SemanticAtom` via `PROC-D01` + re-stage).
- `PROC-U06` (`/admin/apps/mail-organizer/admin-console*`):
  - **Tier 1 (`Mode A` & `Mode B`):** Queries **only** `mo2_tenant_user_telemetry` inside
    `with sync_tenant_scope(tid), get_tenant_session(tid) as session:` (`0` vault opens, `0` plaintext).
  - **Tier 1 Ops:** `SEND_REAUTH_LINK` (`identity.magic_link`) & `RESTART_USER_POLLER` (`GMAIL_DELTA`).
  - **Tier 2:** Org CSV, Holiday CSV, `TenantVault` connector configs, `K1` chunks, `PrivacyMode` / `DpdpConsentMode`.
  - **Tier 3 (`Mode B` Only):** `403` missing entitlement -> `422` `InvalidHandoverPayloadError` ->
    `403` `PrivacyScopeSealedError` on `Mode A` -> `200` `Mode B` `WORK`-only unwrap (`dek_personal = None`)
    with `AuditEngine.record_event(action_type=BreakGlassAuditEventType, ...)` & immediate employee notice.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractContextManager
import dataclasses
from datetime import datetime, timezone
import hashlib
import json
import os
import re
from typing import Any, Final
from urllib.parse import parse_qs, urlencode
import uuid

from fastapi import APIRouter, Cookie, Depends, Header, HTTPException, Request, Response, status
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from sqlalchemy import select, update
from sqlalchemy.orm import Session

from core_platform.app.auth.csrf import generate_csrf_token, verify_csrf_token
from core_platform.app.auth.models import SecurityContext
from core_platform.app.config import settings
from core_platform.app.db.tenant_provisioner import get_tenant_session
from core_platform.app.entitlements.contracts import DecisionReason, ResourceRef
from core_platform.app.entitlements.dependencies import get_gate, require_action
from core_platform.app.identity.magic_link import build_magic_link_url
from core_platform.app.middleware.tenant_context import sync_tenant_scope
from core_platform.app.outbox.queue import PlatformOutboxQueue, get_platform_outbox
from core_platform.app.telemetry.audit_engine import AuditEngine

from mail_organizer_v1.adapters.attachment_math_ocr import AttachmentMathOcrAdapter
from mail_organizer_v1.adapters.crm_context_adapter import ALLOWED_CRM_EXPORT_TIERS
from mail_organizer_v1.adapters.org_directory_sync import OrgDirectoryImportAdapter
from mail_organizer_v1.adapters.pm_tracker_adapter import (
    sanitize_pm_context_snippet,
    sanitize_title_short,
)
from mail_organizer_v1.adapters.transcript_ram_webhooks import EphemeralRamAudioAdapter
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    AdminOpsAction,
    AtomKind,
    AtomRelationKind,
    BallInCourt,
    BreakGlassAuditEventType,
    ChannelKind,
    CommitmentDirection,
    CommitmentStatus,
    ConnectorAuthMode,
    DekScope,
    DpdpConsentMode,
    DraftDispatchMode,
    EpistemicStatus,
    EventDirection,
    ExternalCategory,
    ExternalProviderKey,
    FactVolatility,
    MaxCommitmentTitleWords,
    MemoryTier,
    OwnerActionKind,
    Polarity,
    PreT0Bucket,
    PrivacyMode,
    QueueJobKind,
    RelationshipTier,
    ResolutionChannelTag,
    SnoozePreset,
    SovereigntyMode,
    ThreadWorkflowState,
    UiZone,
    UnsharedLinkAction,
)
from mail_organizer_v1.contracts.envelopes import (
    CntRevDiffRow,
    KnowledgeChunkDto,
    RevocationChecklistItem,
    TenantConnectorConfigDto,
    VoiceGistPill,
    canonicalize_slot_family_within_situation,
    dedup_repeated_text_block,
    extract_decimal_safe_questions,
    extract_topic_slot_facets,
    has_explicit_parameter_token,
    humanize_slot_label,
    parse_atom_citation_meta,
    select_winning_active_atoms,
    slot_matches_facets,
    transcript_has_facet_parameter,
)
from mail_organizer_v1.contracts.errors import (
    ConsentRequiredError,
    CrmExportPrivacyBlockedError,
    InvalidHandoverPayloadError,
    MailOrganizerError,
    MissingApprovalSignatureError,
    PrivacyScopeSealedError,
)
from mail_organizer_v1.contracts.ports import (
    CalendarProviderPort,
    CloudDrivePort,
    CrmProviderPort,
    DocumentScannerPort,
    DurableInboundQueuePort,
    EphemeralAudioPort,
    MailProviderPort,
    PmTrackerPort,
    SovereignVaultPort,
    TriEngineInferencePort,
    VaultCipherPort,
    WhatsAppChannelPort,
)
from mail_organizer_v1.contracts.privacy import (
    ConsentProofEnvelope,
    ContinuityHandoverRequest,
    UnlockedVaultKeys,
    enforce_dpdp_consent,
)
from mail_organizer_v1.domain.commitment_machine import fulfill_commitment_cross_channel
from mail_organizer_v1.domain.semantic_atom_graph import (
    CandidateAtomInput,
    mutate_slot_atoms,
)
from mail_organizer_v1.domain.thread_state_machine import (
    ThreadFsmSignal,
    advance_thread_workflow_state,
)
from mail_organizer_v1.domain.triage_decision_policy import (
    build_progressive_series_milestones,
    classify_card_kind,
    extract_alert_timeline_steps,
    extract_safe_source_url,
    group_similar_threads,
    series_group_key_for_thread,
)
from mail_organizer_v1.platform_ext.media_and_embedding_bridge import zero_ram_audio_buffer
from mail_organizer_v1.platform_ext.oauth_webhook_broker import CLOUD_DRIVE_PROVIDERS
from mail_organizer_v1.platform_ext.tenant_ref_service import TenantOrgAndKnowledgeService
from mail_organizer_v1.platform_ext.vault_cipher import (
    VaultCipher,
    generate_escrow_rsa4096_keypair,
    initialize_vault_keys,
)
from mail_organizer_v1.platform_ext.vault_pool import format_utc_iso, parse_utc_iso
from mail_organizer_v1.storage.ram_search_index import RamHybridSearchIndex
from mail_organizer_v1.storage.repositories import (
    AttachmentAndExtLinkRepo,
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    ProjectAndSituationRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
    assemble_four_leg_thread_evidence,
    canonicalize_handle,
)
from mail_organizer_v1.storage.tenant_models import (
    TenantConnectorConfigModel,
    TenantEscrowAuditModel,
    TenantOrgDirectoryModel,
    TenantSharedBase,
    TenantUserTelemetryModel,
)
from mail_organizer_v1.storage.vault_models import ConsentAuditModel, VaultHeaderModel
from mail_organizer_v1.surfaces.mobile_card_routes import (
    MobileCardSurfaceService,
    VerifiedCardTokenClaims,
    build_mail_organizer_templates,
    sanitize_executive_prose,
)
from mail_organizer_v1.surfaces.whatsapp_surface import InMemoryDurableInboundQueue

ADMIN_APP_PREFIX: Final[str] = "/admin/apps/mail-organizer"
APP_ID: Final[str] = "mail_organizer"

_NUMERIC_PRINCIPAL_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:user[_:]|uid[_:]|emp[_:])?(?P<uid>\d+)$",
    re.IGNORECASE,
)
_BCC_NOTE_RE: Final[re.Pattern[str]] = re.compile(r"(?im)^\s*bcc\s*:\s*\S+")

_PM_PROVIDERS: Final[frozenset[ExternalProviderKey]] = frozenset(
    {
        ExternalProviderKey.JIRA,
        ExternalProviderKey.LINEAR,
        ExternalProviderKey.ASANA,
        ExternalProviderKey.CLICKUP,
    }
)
_CRM_PROVIDERS: Final[frozenset[ExternalProviderKey]] = frozenset(
    {
        ExternalProviderKey.SALESFORCE,
        ExternalProviderKey.HUBSPOT,
        ExternalProviderKey.ZOHO_CRM,
        ExternalProviderKey.PIPEDRIVE,
    }
)

_SALUTATION_LINE_RE: Final[re.Pattern[str]] = re.compile(
    r"^\s*(?:hello|hi|dear|namaste|good\s+(?:morning|afternoon|evening))\b[^\n]{0,48}[,!]?\s*$",
    re.IGNORECASE,
)
_SIGNOFF_BLOCK_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:\n|\s+—\s+)(?:best\s+regards|warm\s+regards|kind\s+regards|regards|sincerely|thanks|thank\s+you|cheers)\b[\s\S]*$",
    re.IGNORECASE,
)
_K1_STOPWORDS: Final[frozenset[str]] = frozenset(
    {
        "this",
        "that",
        "with",
        "from",
        "your",
        "have",
        "will",
        "what",
        "when",
        "where",
        "please",
        "hello",
        "regards",
        "team",
        "update",
        "quick",
        "status",
        "need",
        "going",
        "work",
        "days",
    }
)


def _concise_stance_excerpt(raw_summary: str) -> str:
    cleaned = dedup_repeated_text_block(raw_summary or "")
    lines = [ln.strip() for ln in cleaned.splitlines() if ln.strip()]
    if lines and _SALUTATION_LINE_RE.match(lines[0]):
        lines = lines[1:]
    joined = "\n".join(lines).strip()
    joined = _SIGNOFF_BLOCK_RE.sub("", joined).strip()
    joined = re.sub(r"\s+—\s+[A-Z][A-Za-z .]{1,30}$", "", joined).strip()
    flat = " ".join(joined.split())
    if len(flat) > 180:
        return f"{flat[:177].rstrip()}..."
    return flat or cleaned[:180]


def _extract_relevance_keywords(text: str) -> set[str]:
    return {
        tok.lower()
        for tok in re.findall(r"[A-Za-z0-9]{4,}", text or "")
        if tok.lower() not in _K1_STOPWORDS
    }

TenantSessionFactory = Callable[[str], AbstractContextManager[Session]]


# ============================================================================
# Principal, Tenant & RBAC / EntitlementGate Helpers (`SHARED_03` § 1)
# ============================================================================


def resolve_principal_user_id(ctx: SecurityContext) -> int:
    """Deterministically resolve positive integer `user_id` from `SecurityContext.principal_id`."""
    raw = (ctx.principal_id or "").strip()
    if not raw:
        raise MissingApprovalSignatureError("Authenticated SecurityContext has empty principal_id.")
    match = _NUMERIC_PRINCIPAL_RE.match(raw)
    if match is not None:
        uid = int(match.group("uid"))
        if uid > 0:
            return uid
    try:
        from core_platform.app.identity.service import get_user_identity_service

        user = get_user_identity_service().find_user_for_auth(
            raw,
            tenant_id=(ctx.tenant_id or "").strip() or None,
        )
        if user is not None and getattr(user, "id", None) is not None and int(user.id) > 0:
            return int(user.id)
    except Exception:
        pass
    digest = hashlib.sha256(f"mo2_uid|{raw}".encode("utf-8")).hexdigest()
    return (int(digest[:8], 16) % 900_000_000) + 10_000_000


def resolve_effective_tenant_id(request: Request | None, ctx: SecurityContext) -> str:
    """Resolve active tenant partition without permitting cross-tenant spoofing."""
    ctx_tid = (ctx.tenant_id or "").strip()
    req_tid = (
        str(getattr(request.state, "tenant_id", "") or "").strip()
        if request is not None
        else ""
    )
    if ctx_tid and ctx_tid not in {"default_tenant", "public", "default", "system"}:
        if (
            not ctx.is_devops
            and request is not None
            and (request.headers.get("X-Tenant-ID") or request.query_params.get("tenant_id"))
        ):
            hdr_or_q = (
                request.headers.get("X-Tenant-ID")
                or request.query_params.get("tenant_id")
                or ""
            ).strip()
            if hdr_or_q and hdr_or_q != ctx_tid:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="Cross-tenant impersonation forbidden.",
                )
        return ctx_tid
    if req_tid and req_tid not in {"public", "default"}:
        return req_tid
    return ctx_tid or "default_tenant"


def _resolve_self_resource(request: Request) -> ResourceRef:
    """Extract authenticated principal for `Scope.SELF` entitlement bindings."""
    auth_cookie = request.cookies.get("admin_token")
    auth_hdr = request.headers.get("Authorization") or ""
    raw_tok = (
        auth_cookie.strip()
        if auth_cookie and auth_cookie.strip()
        else auth_hdr.removeprefix("Bearer ").strip()
        if auth_hdr
        else ""
    )
    if raw_tok:
        try:
            from core_platform.app.auth.jwt_utils import verify_jwt_token

            verified = verify_jwt_token(raw_tok)
            if verified is not None:
                return ResourceRef(owner_principal_id=verified.principal_id)
        except Exception:
            pass
    return ResourceRef(owner_principal_id=None)


def enforce_bundle_role_separation_when_gate_off(
    ctx: SecurityContext,
    action_id: str,
) -> None:
    """Enforce the 4-bundle separation-of-duties invariants when `EntitlementGate` is in `MODE_OFF`."""
    roles = {r.strip().lower() for r in ctx.user_roles if r.strip()}

    # 1. tenant_admin & continuity_auditor MUST have 0 mail:inbox:read / mail:draft:* access!
    if action_id in {
        "mail:inbox:read",
        "mail:draft:stage",
        "mail:draft:send",
        "mail:connectors:write",
    }:
        inbox_capable = roles - {"tenant_admin", "continuity_auditor"}
        if roles and not inbox_capable:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="NO_MATCHING_BINDING",
            )
        return

    # 2. Tier-3 Mode B continuity handover strictly requires continuity_auditor (or super_admin)
    if action_id == "mail:admin:continuity_handover":
        if not (roles & {"continuity_auditor", "super_admin"}):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="NO_MATCHING_BINDING",
            )
        return

    # 3. Tier-2 org provisioning requires tenant_admin / admin
    if action_id == "mail:admin:org_provision":
        if not (roles & {"tenant_admin", "admin", "super_admin", "devops_admin"}):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="NO_MATCHING_BINDING",
            )
        return

    # 4. Tier-1 zero-plaintext telemetry requires manager / admin / continuity_auditor
    if action_id == "mail:admin:telemetry_read":
        if not (
            roles
            & {
                "tenant_admin",
                "team_manager",
                "continuity_auditor",
                "admin",
                "super_admin",
                "devops_admin",
            }
        ):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="NO_MATCHING_BINDING",
            )


def require_mail_entitlement(action_id: str) -> Callable[..., SecurityContext]:
    """FastAPI dependency delegating to `core_platform` `require_action` + 4-bundle separation."""
    core_checker = require_action(action_id, resource_resolver=_resolve_self_resource)

    def _dependency(
        request: Request,
        admin_token: str | None = Cookie(default=None, alias="admin_token"),
        authorization: str | None = Header(default=None, alias="Authorization"),
        api_key: str | None = Header(default=None, alias="X-API-Key"),
    ) -> SecurityContext:
        ctx: SecurityContext = core_checker(
            request=request,
            admin_token=admin_token,
            authorization=authorization,
            api_key=api_key,
        )
        decision = get_gate().check(
            ctx,
            action_id,
            ResourceRef(owner_principal_id=ctx.principal_id),
        )
        if decision.reason == DecisionReason.MODE_OFF:
            enforce_bundle_role_separation_when_gate_off(ctx, action_id)
        return ctx

    return _dependency


# ============================================================================
# Request Body & Anti-CSRF Helpers
# ============================================================================


async def parse_json_or_form_payload(request: Request) -> dict[str, Any]:
    """Parse JSON or URL-encoded form body into a dictionary."""
    content_type = (request.headers.get("content-type") or "").lower()
    raw_bytes = await request.body()
    if not raw_bytes:
        return {}
    if "application/json" in content_type or raw_bytes.lstrip().startswith(b"{"):
        parsed = json.loads(raw_bytes.decode("utf-8"))
        return dict(parsed) if isinstance(parsed, dict) else {}

    qs = parse_qs(raw_bytes.decode("utf-8"), keep_blank_values=True)
    flat: dict[str, Any] = {}
    for key, vals in qs.items():
        flat[key] = vals[0] if len(vals) == 1 else vals
    return flat


def enforce_csrf_double_submit(request: Request, body_data: Mapping[str, Any]) -> None:
    """Enforce `core_platform.app.auth.csrf.verify_csrf_token` when `csrf_token` cookie is set."""
    cookie_token = request.cookies.get("csrf_token")
    if not cookie_token:
        return
    submitted = request.headers.get("X-CSRF-Token") or str(body_data.get("csrf_token") or "")
    if not verify_csrf_token(request, submitted_token=submitted, cookie_token=cookie_token):
        raise MissingApprovalSignatureError("Invalid or missing CSRF double-submit token.")


def coerce_bool(val: Any, default: bool = False) -> bool:
    if val is None:
        return default
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        return val.strip().lower() in {"1", "true", "yes", "on"}
    return bool(val)


def mail_error_to_json_response(exc: MailOrganizerError) -> JSONResponse:
    status_code = exc.http_status or 400
    return JSONResponse(status_code=status_code, content=exc.to_error_payload())


def _is_partial_panes_request(request: Request) -> bool:
    """Return True when the progressive-enhancement client requests an in-place partial HTML swap."""
    return (request.headers.get("x-partial-panes") or "").strip() == "1"


def prefers_html_redirect(request: Request) -> bool:
    """Return True for native browser form navigations (`Accept: text/html`) vs JSON API callers."""
    accept = (request.headers.get("accept") or "").lower()
    ctype = (request.headers.get("content-type") or "").lower()
    if "application/json" in accept or request.headers.get("X-Requested-With"):
        return False
    return "text/html" in accept and (
        "application/x-www-form-urlencoded" in ctype or "multipart/form-data" in ctype
    )


def _build_prg_redirect(
    base_path: str,
    *,
    thread_id: str | None = None,
    flash: str | None = None,
    error_code: str | None = None,
    error_msg: str | None = None,
) -> RedirectResponse:
    q: dict[str, str] = {}
    if thread_id:
        q["thread_id"] = thread_id
    if flash:
        q["flash"] = flash
    if error_code:
        q["error_code"] = error_code
    if error_msg:
        q["error_msg"] = error_msg[:200]
    url = f"{base_path}?{urlencode(q)}" if q else base_path
    return RedirectResponse(url=url, status_code=status.HTTP_303_SEE_OTHER)


# ============================================================================
# Desktop 4-Pane & 3-Tier Admin Controller Service (`PROC-U05` & `PROC-U06`)
# ============================================================================


class DesktopAndAdminSurfaceService:
    """Implements `STEP_05B` §§ 1–2: 4-Pane Desktop Workspace, Thread APIs & 3-Tier Admin Console."""

    def __init__(
        self,
        *,
        card_service: MobileCardSurfaceService | None = None,
        tenant_service: TenantOrgAndKnowledgeService | None = None,
        org_import_adapter: OrgDirectoryImportAdapter | None = None,
        inbound_queue: DurableInboundQueuePort | None = None,
        mail_port: MailProviderPort | None = None,
        whatsapp_port: WhatsAppChannelPort | None = None,
        pm_port: PmTrackerPort | None = None,
        crm_port: CrmProviderPort | None = None,
        calendar_port: CalendarProviderPort | None = None,
        cloud_drive_port: CloudDrivePort | None = None,
        scanner_port: DocumentScannerPort | None = None,
        audio_port: EphemeralAudioPort | None = None,
        inference_port: TriEngineInferencePort | None = None,
        vault_port: SovereignVaultPort | None = None,
        cipher: VaultCipherPort | None = None,
        tenant_session_factory: TenantSessionFactory | None = None,
        outbox: PlatformOutboxQueue | None = None,
        audit_engine: AuditEngine | None = None,
        clock: ClockPort | None = None,
        platform_master_key_bytes: bytes | None = None,
        jwt_secret: str | None = None,
    ) -> None:
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        eff_secret = (
            jwt_secret
            or settings.JWT_SECRET_KEY
            or "release100_dev_secret_change_in_prod_32bytes"
        ).strip()
        self._master_key: bytes = (
            platform_master_key_bytes
            if platform_master_key_bytes is not None
            else hashlib.sha256(eff_secret.encode("utf-8")).digest()
        )
        eff_cipher = VaultCipher(self._master_key)
        self._cipher: VaultCipherPort = cipher if cipher is not None else eff_cipher

        self._card_service: MobileCardSurfaceService = (
            card_service
            if card_service is not None
            else MobileCardSurfaceService(
                vault_port=vault_port,
                cipher=self._cipher,
                mail_port=mail_port,
                cloud_drive_port=cloud_drive_port,
                whatsapp_port=whatsapp_port,
                calendar_port=calendar_port,
                inference_port=inference_port,
                outbox=outbox,
                audit_engine=audit_engine,
                clock=self._clock,
                jwt_secret=jwt_secret,
            )
        )
        self._tenant_session_factory: TenantSessionFactory = (
            tenant_session_factory if tenant_session_factory is not None else get_tenant_session
        )
        self._escrow_private_keys: dict[str, str] = {}
        self._escrow_public_keys: dict[str, str] = {}
        self._vault_headers_cache: dict[tuple[str, int], tuple[PrivacyMode, bytes | None, bytes]] = {}

        self._audit_engine = audit_engine
        self._tenant_service: TenantOrgAndKnowledgeService = (
            tenant_service
            if tenant_service is not None
            else TenantOrgAndKnowledgeService(
                self._master_key,
                cipher=eff_cipher,
                clock=self._clock,
                session_factory=self._tenant_session_factory,
                vault_header_loader=self._load_vault_header_for_handover,
                escrow_private_key_resolver=lambda tid: self._escrow_private_keys.get(tid.strip()),
                audit_engine=self._audit_engine,
            )
        )
        self._org_import_adapter: OrgDirectoryImportAdapter = (
            org_import_adapter
            if org_import_adapter is not None
            else OrgDirectoryImportAdapter(
                session_factory=self._tenant_session_factory,
                clock=self._clock,
            )
        )
        self._inbound_queue: DurableInboundQueuePort = (
            inbound_queue if inbound_queue is not None else InMemoryDurableInboundQueue()
        )
        self._mail_port = mail_port
        self._whatsapp_port = whatsapp_port
        self._pm_port = pm_port
        self._crm_port = crm_port
        self._calendar_port = calendar_port
        self._scanner_port: DocumentScannerPort = (
            scanner_port if scanner_port is not None else AttachmentMathOcrAdapter()
        )
        self._audio_port: EphemeralAudioPort = (
            audio_port
            if audio_port is not None
            else EphemeralRamAudioAdapter(clock=self._clock)
        )
        self._outbox = outbox
        self._initialized_tenant_binds: set[int] = set()
        self.vault_session_open_count: int = 0
        self.transparency_notices_log: list[dict[str, Any]] = []

    @property
    def card_service(self) -> MobileCardSurfaceService:
        return self._card_service

    @property
    def tenant_service(self) -> TenantOrgAndKnowledgeService:
        return self._tenant_service

    @property
    def org_import_adapter(self) -> OrgDirectoryImportAdapter:
        return self._org_import_adapter

    @property
    def inbound_queue(self) -> DurableInboundQueuePort:
        return self._inbound_queue

    @property
    def clock(self) -> ClockPort:
        return self._clock

    def _outbox_queue(self) -> PlatformOutboxQueue:
        return self._outbox if self._outbox is not None else get_platform_outbox()

    def _audit(self) -> AuditEngine:
        return (
            self._audit_engine
            if self._audit_engine is not None
            else AuditEngine.get_instance()
        )

    def _ensure_tenant_tables(self, session: Session) -> None:
        bind = session.get_bind()
        bind_id = id(bind)
        if bind_id not in self._initialized_tenant_binds:
            TenantSharedBase.metadata.create_all(bind=bind, checkfirst=True)
            self._initialized_tenant_binds.add(bind_id)

    def _claims_for(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> VerifiedCardTokenClaims:
        now_utc = self._clock.now_utc()
        return VerifiedCardTokenClaims(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=thread_id,
            jti=uuid.uuid4().hex,
            issued_at_utc=now_utc,
            expires_at_utc=now_utc,
        )

    # ------------------------------------------------------------------------
    # Privacy Mode Enrollment & Escrow Header Resolution (`Mode A` vs `Mode B`)
    # ------------------------------------------------------------------------

    async def enroll_tenant_and_user_privacy_mode(
        self,
        *,
        tenant_id: str,
        user_id: int,
        privacy_mode: PrivacyMode,
        admin_user_id: int = 999,
        escrow_keypair_pem: tuple[str, str] | None = None,
    ) -> UnlockedVaultKeys:
        """Configure tenant `PrivacyMode` & initialize user `VaultHeaderModel` (`Mode A` or `Mode B`)."""
        clean_tid = tenant_id.strip()
        now_utc = self._clock.now_utc()
        escrow_pub_pem: str | None = None

        if privacy_mode == PrivacyMode.MODE_B_AUDITED_CONTINUITY_ESCROW:
            if escrow_keypair_pem is not None:
                priv_pem, pub_pem = escrow_keypair_pem
            elif clean_tid in self._escrow_private_keys and clean_tid in self._escrow_public_keys:
                priv_pem = self._escrow_private_keys[clean_tid]
                pub_pem = self._escrow_public_keys[clean_tid]
            else:
                priv_pem, pub_pem = generate_escrow_rsa4096_keypair()
            self._escrow_private_keys[clean_tid] = priv_pem
            self._escrow_public_keys[clean_tid] = pub_pem
            escrow_pub_pem = pub_pem

        await self._tenant_service.configure_tenant_privacy_policy(
            clean_tid,
            privacy_mode,
            now_utc,
            escrow_pub_key_pem=escrow_pub_pem,
            admin_user_id=admin_user_id,
        )

        salt_seed = hashlib.sha256(f"mo2_user_salt|{clean_tid}|{user_id}".encode("utf-8")).digest()
        header_bundle = initialize_vault_keys(
            tenant_id=clean_tid,
            user_id=user_id,
            privacy_mode=privacy_mode,
            platform_master_key_bytes=self._master_key,
            user_secret_salt_bytes=salt_seed,
            created_at_utc=now_utc,
            escrow_rsa4096_pub=escrow_pub_pem,
        )
        self._card_service._default_keys[(clean_tid, user_id)] = header_bundle.unlocked_keys
        self._vault_headers_cache[(clean_tid, user_id)] = (
            privacy_mode,
            header_bundle.wrapped_dek_work_escrow,
            header_bundle.hmac_salt,
        )

        self.vault_session_open_count += 1
        async with self._card_service.open_vault_session(clean_tid, user_id, write=True) as session:
            prof_repo = VaultProfileAndConsentRepo(
                session,
                self._cipher,
                header_bundle.unlocked_keys,
                clock=self._clock,
            )
            prof_repo.upsert_vault_header(
                privacy_mode=privacy_mode,
                wrapped_dek_work=header_bundle.wrapped_dek_work,
                wrapped_dek_personal=header_bundle.wrapped_dek_personal,
                wrapped_dek_work_escrow=header_bundle.wrapped_dek_work_escrow,
                hmac_salt=header_bundle.hmac_salt,
                created_at_utc=now_utc,
            )

        return header_bundle.unlocked_keys

    def _load_vault_header_for_handover(
        self,
        tenant_id: str,
        target_user_id: int,
    ) -> tuple[PrivacyMode, bytes | None, bytes]:
        clean_tid = tenant_id.strip()
        cached = self._vault_headers_cache.get((clean_tid, target_user_id))
        if cached is not None:
            return cached

        sess_factory = self._card_service._mem_engines.get((clean_tid, target_user_id))
        if sess_factory is not None:
            sess = sess_factory()
            try:
                hdr = sess.get(VaultHeaderModel, 1)
                if hdr is not None:
                    return (
                        PrivacyMode(hdr.privacy_mode),
                        hdr.wrapped_dek_work_escrow,
                        hdr.hmac_salt,
                    )
            finally:
                sess.close()

        return (PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE, None, os.urandom(32))

    # ------------------------------------------------------------------------
    # 1. `PROC-U05`: Desktop 4-Pane Workspace & Thread JSON APIs
    # ------------------------------------------------------------------------

    async def synthesize_thread_on_demand(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> bool:
        """Execute non-blocking background 4-leg synthesis / corroboration backfill for `thread_id`."""
        synth_fn = self._card_service.on_demand_synthesizer
        if synth_fn is None:
            return False
        return bool(await synth_fn(tenant_id, user_id, thread_id))

    async def render_desktop_workspace(
        self,
        *,
        tenant_id: str,
        user_id: int,
        selected_zone: UiZone | None = None,
        selected_thread_id: str | None = None,
        skip_column1_zones: bool = False,
    ) -> dict[str, Any]:
        """Assemble the 4-Pane Desktop Triage Workspace context (`STEP_05B` § 1 `GET /workspace`)."""
        keys = self._card_service.resolve_keys(tenant_id, user_id)
        zones_map: dict[str, list[dict[str, Any]]] = {z.value: [] for z in UiZone}
        waiting_threads: list[dict[str, Any]] = []
        resolved_threads: list[dict[str, Any]] = []
        rescued_forgotten: list[dict[str, Any]] = []
        desktop_staged_threads: list[dict[str, Any]] = []
        all_threads = []

        if not (skip_column1_zones and selected_thread_id):
            self.vault_session_open_count += 1
            async with self._card_service.open_vault_session(
                tenant_id, user_id, write=False
            ) as session:
                thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
                all_threads = thr_repo.list_threads_by_zone(None)

        for thr in all_threads:
            item_summary = {
                "thread_id": thr.thread_id,
                "subject": thr.subject,
                "ui_zone": thr.ui_zone.value,
                "urgency_tier": thr.urgency_tier.value,
                "workflow_state": thr.workflow_state.value,
                "ball_in_court": thr.ball_in_court.value,
                "is_bcc_recipient": thr.is_bcc_recipient,
                "allow_reply_all": not thr.is_bcc_recipient,
                "card_summary": thr.card_summary or "",
                "similar_count": int(thr.overlay_meta.get("series_member_count") or 1),
                "pre_t0_bucket": thr.pre_t0_bucket.value if thr.pre_t0_bucket else None,
                "desktop_staged_slot_utc": (
                    format_utc_iso(thr.desktop_staged_slot_utc)
                    if thr.desktop_staged_slot_utc is not None
                    else None
                ),
                "desktop_staged_slot_short": (
                    thr.desktop_staged_slot_utc.strftime("%b %d, %H:%M UTC")
                    if thr.desktop_staged_slot_utc is not None
                    else None
                ),
            }
            zones_map[thr.ui_zone.value].append(item_summary)
            if (
                thr.desktop_staged_slot_utc is not None
                and thr.workflow_state != ThreadWorkflowState.RESOLVED
            ):
                desktop_staged_threads.append(item_summary)
            if thr.ui_zone == UiZone.BRIEFING_WAITING:
                if thr.workflow_state == ThreadWorkflowState.RESOLVED:
                    resolved_threads.append(item_summary)
                else:
                    waiting_threads.append(item_summary)
            if thr.pre_t0_bucket == PreT0Bucket.BURIED_UNCLOSED_FORGOTTEN_15_TO_90D:
                rescued_forgotten.append(item_summary)

        active_tid = selected_thread_id
        if active_tid is None:
            target_zone = selected_zone or UiZone.ACTION_QUEUE
            zone_items = zones_map.get(target_zone.value, [])
            if zone_items:
                active_tid = str(zone_items[0]["thread_id"])
            elif all_threads:
                active_tid = all_threads[0].thread_id

        active_state: dict[str, Any] | None = None
        stances_list: list[dict[str, Any]] = []
        events_list: list[dict[str, Any]] = []
        thread_events_list: list[dict[str, Any]] = []
        corroborating_events_list: list[dict[str, Any]] = []
        atoms_list: list[dict[str, Any]] = []
        related_project_atoms_list: list[dict[str, Any]] = []
        cnt_rev_rows_view: list[dict[str, Any]] = []
        commitments_list: list[dict[str, Any]] = []
        attachments_list: list[dict[str, Any]] = []
        k1_list: list[dict[str, Any]] = []
        synthesis_brief: dict[str, Any] = {
            "counterparty_name": "",
            "counterparty_tier": "",
            "channels_present": [],
            "sender_asks": [],
            "ball_in_court": "",
            "workflow_state": "",
            "loss_aversion_banner": "",
        }
        etag = '"empty:v0"'
        needs_background_synthesis = False

        if active_tid is not None:
            claims = self._claims_for(tenant_id, user_id, active_tid)
            try:
                active_state = await self._card_service.render_card_state(
                    claims,
                    skip_blocking_synthesis=True,
                    skip_external_drift_rpc=True,
                )
                etag = str(active_state["etag"])
            except KeyError:
                active_state = None

            if active_state is not None:
                card_vm = active_state["card"]
                overlay = self._card_service.get_thread_overlay(tenant_id, user_id, active_tid)
                personal_k1_candidates: list[dict[str, str]] = []
                self.vault_session_open_count += 1
                async with self._card_service.open_vault_session(
                    tenant_id, user_id, write=False
                ) as session:
                    prof_repo = VaultProfileAndConsentRepo(
                        session, self._cipher, keys, clock=self._clock
                    )
                    contact_repo = ContactAndIdentityRepo(
                        session, self._cipher, keys, clock=self._clock
                    )
                    proj_repo = ProjectAndSituationRepo(
                        session, self._cipher, keys, clock=self._clock
                    )
                    thr_repo = ThreadAndEventRepo(
                        session, self._cipher, keys, clock=self._clock
                    )
                    atom_repo = SemanticAtomAndFactRepo(
                        session, self._cipher, keys, clock=self._clock
                    )
                    cmt_repo = CommitmentAndOccasionRepo(
                        session, self._cipher, keys, clock=self._clock
                    )
                    att_repo = AttachmentAndExtLinkRepo(
                        session, self._cipher, keys, clock=self._clock
                    )

                    self_aliases = prof_repo.get_self_aliases()
                    actor_cache: dict[str, tuple[str, str]] = {}

                    def _resolve_actor_info(cid: str | None) -> tuple[str, str]:
                        if not cid:
                            return ("Participant", "")
                        cached = actor_cache.get(cid)
                        if cached is not None:
                            return cached
                        c_rec = contact_repo.get_by_id(cid)
                        if c_rec is None:
                            res = ("Participant", "")
                        elif canonicalize_handle(c_rec.primary_handle) in self_aliases:
                            res = ("You", "OWNER")
                        else:
                            res = (
                                c_rec.display_name or c_rec.primary_handle or "Participant",
                                c_rec.relationship_tier.value,
                            )
                        actor_cache[cid] = res
                        return res

                    thr_rec_curr = thr_repo.get_thread_by_id(active_tid)
                    if thr_rec_curr is not None:
                        overlay = self._card_service._hydrate_overlay_from_thread_record(
                            session,
                            keys,
                            user_id,
                            thr_rec_curr,
                            overlay,
                        )

                    four_leg = assemble_four_leg_thread_evidence(
                        session,
                        self._cipher,
                        keys,
                        thread_id=active_tid,
                        ram_index=self._card_service.get_pooled_ram_index(tenant_id, user_id),
                        self_aliases=self_aliases,
                        clock=self._clock,
                    )
                    if thr_rec_curr is not None and four_leg.thread_events:
                        inb_own = [
                            e
                            for e in four_leg.thread_events
                            if e.direction == EventDirection.INBOUND
                        ]
                        latest_own_ev = inb_own[-1] if inb_own else four_leg.thread_events[-1]
                        synth_marker = str(
                            thr_rec_curr.overlay_meta.get("sys2_synthesized_event_id") or ""
                        )
                        if (
                            thr_rec_curr.workflow_state
                            == ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
                            and synth_marker != latest_own_ev.event_id
                        ):
                            needs_background_synthesis = True
                        elif thr_rec_curr.situation_id:
                            prior_bf_raw = str(
                                thr_rec_curr.overlay_meta.get(
                                    "internal_corrob_backfilled_upto_utc"
                                )
                                or ""
                            ).strip()
                            prior_bf_utc = parse_utc_iso(prior_bf_raw) if prior_bf_raw else None
                            sit_non_cmt_atoms = [
                                a
                                for a in (
                                    *four_leg.primary_atoms,
                                    *four_leg.related_project_atoms,
                                )
                                if a.situation_id == thr_rec_curr.situation_id
                                and not a.entity_slot_key.startswith("cmt_slot:")
                            ]
                            latest_at_utc = max(
                                (a.valid_from_utc for a in sit_non_cmt_atoms), default=None
                            )
                            for c_ev in four_leg.corroborating_events:
                                if c_ev.channel not in {
                                    ChannelKind.WHATSAPP,
                                    ChannelKind.VOICE_CALL,
                                    ChannelKind.MEETING_AUDIO,
                                }:
                                    continue
                                if (
                                    latest_at_utc is not None
                                    and c_ev.occurred_at_utc <= latest_at_utc
                                ):
                                    continue
                                if (
                                    prior_bf_utc is not None
                                    and c_ev.occurred_at_utc <= prior_bf_utc
                                ):
                                    continue
                                c_txt = (c_ev.normalized_text or "").strip()
                                if (
                                    c_txt
                                    and not c_txt.endswith("?")
                                    and has_explicit_parameter_token(c_txt)
                                ):
                                    needs_background_synthesis = True
                                    break
                    channel_by_actor_cid: dict[str, str] = {}

                    def _format_event_vm(ev: Any) -> dict[str, Any]:
                        if ev.sender_contact_id:
                            channel_by_actor_cid[ev.sender_contact_id] = ev.channel.value
                        if ev.direction in {EventDirection.OUTBOUND, EventDirection.SMB_ECHO}:
                            spk_name, spk_tier = ("You", "OWNER")
                        elif ev.sender_contact_id:
                            spk_name, spk_tier = _resolve_actor_info(ev.sender_contact_id)
                        else:
                            spk_name = overlay.sender_display_name or "Counterparty"
                            spk_tier = overlay.recipient_tier.value
                        disp_txt = dedup_repeated_text_block(
                            (ev.recap_highlights or ev.normalized_text or ev.raw_body or "").strip()
                        )
                        ev_dict: dict[str, Any] = ev.model_dump(mode="json")
                        ev_dict["speaker_name"] = spk_name
                        ev_dict["speaker_tier"] = spk_tier
                        ev_dict["occurred_short"] = ev.occurred_at_utc.strftime("%b %d, %H:%M UTC")
                        ev_dict["display_text"] = disp_txt
                        ev_dict["is_current_thread"] = ev.thread_id == active_tid
                        if ev.thread_id != active_tid and ev.channel == ChannelKind.EMAIL:
                            sib_t = thr_repo.get_thread_by_id(ev.thread_id)
                            if sib_t is not None and sib_t.subject and sib_t.subject != "(no subject)":
                                ev_dict["source_subject"] = sib_t.subject[:64]
                        return ev_dict

                    for ev_own in four_leg.thread_events:
                        thread_events_list.append(_format_event_vm(ev_own))
                    for ev_cor in four_leg.corroborating_events:
                        corroborating_events_list.append(_format_event_vm(ev_cor))
                    for ev_all in four_leg.all_scoped_events:
                        events_list.append(_format_event_vm(ev_all))

                    def _format_atom_vm(at: Any) -> dict[str, Any]:
                        at_dict: dict[str, Any] = at.model_dump(mode="json")
                        c_meta = parse_atom_citation_meta(at.citation_prose_atom)
                        at_dict["human_label"] = humanize_slot_label(at.entity_slot_key)
                        at_dict["source_channel"] = c_meta["channel"] or "VAULT"
                        at_dict["source_date"] = (
                            c_meta["date"] or at.valid_from_utc.date().isoformat()
                        )
                        at_dict["source_speaker"] = c_meta["speaker"] or "Verified"
                        return at_dict

                    for p_at in four_leg.primary_atoms:
                        atoms_list.append(_format_atom_vm(p_at))
                    for r_at in four_leg.related_project_atoms:
                        related_project_atoms_list.append(_format_atom_vm(r_at))

                    if card_vm.situation_id is not None:
                        raw_stances = proj_repo.list_chronological_stances(card_vm.situation_id)
                        direct_norms = [
                            " ".join(st.stance_summary.split()).casefold()
                            for st in raw_stances
                            if st.provenance.value == "DIRECT"
                        ]
                        seen_stance_keys: set[tuple[str, str, str]] = set()
                        seen_stance_norms: set[tuple[str, str]] = set()
                        is_gen_facet = "general_alignment" in four_leg.target_facets
                        for st in raw_stances:
                            st_norm = " ".join(st.stance_summary.split()).casefold()
                            if (
                                st.provenance.value != "DIRECT"
                                and st_norm
                                and any(st_norm in dn or dn in st_norm for dn in direct_norms)
                            ):
                                continue
                            st_ts_key: tuple[str, str, str] | None = (
                                (
                                    st.actor_contact_id,
                                    st.provenance.value,
                                    st.asserted_at_utc.isoformat(),
                                )
                                if st.actor_contact_id and st.provenance.value == "DIRECT"
                                else None
                            )
                            st_text_key = (st.actor_contact_id or "", st_norm)
                            if (st_ts_key is not None and st_ts_key in seen_stance_keys) or st_text_key in seen_stance_norms:
                                continue
                            if not is_gen_facet:
                                st_facets = extract_topic_slot_facets("", st.stance_summary)
                                if st_facets != ("general_alignment",) and not (
                                    set(four_leg.target_facets) & set(st_facets)
                                ):
                                    continue
                            if st_ts_key is not None:
                                seen_stance_keys.add(st_ts_key)
                            seen_stance_norms.add(st_text_key)
                            act_name, act_tier = (
                                _resolve_actor_info(st.actor_contact_id)
                                if st.actor_contact_id
                                else ("Quoted Context", "")
                            )
                            st_dict = st.model_dump(mode="json")
                            st_dict["actor_name"] = act_name
                            st_dict["actor_tier"] = act_tier
                            st_dict["channel_badge"] = (
                                channel_by_actor_cid.get(st.actor_contact_id or "", "")
                                or "OMNICHANNEL"
                            )
                            st_dict["occurred_short"] = st.asserted_at_utc.strftime(
                                "%b %d, %H:%M UTC"
                            )
                            st_dict["concise_summary"] = _concise_stance_excerpt(st.stance_summary)
                            stances_list.append(st_dict)

                        if not atoms_list and not related_project_atoms_list:
                            hot_atoms = list(
                                select_winning_active_atoms(
                                    atom_repo.list_situation_hot_atoms(card_vm.situation_id)
                                )
                            )
                            for at in hot_atoms:
                                atoms_list.append(_format_atom_vm(at))

                    for cr_row in card_vm.cnt_rev_rows:
                        cr_dict = cr_row.model_dump(mode="json")
                        cr_dict["human_label"] = humanize_slot_label(cr_row.slot_label)
                        cnt_rev_rows_view.append(cr_dict)

                    raw_cmts = (
                        cmt_repo.list_commitments_by_filter(situation_id=card_vm.situation_id)
                        if card_vm.situation_id is not None
                        else []
                    )
                    if not raw_cmts:
                        raw_cmts = cmt_repo.list_commitments_by_filter(thread_id=active_tid)
                    commitments_list = [c.model_dump(mode="json") for c in raw_cmts]

                    loaded_atts = self._card_service._load_thread_attachments(
                        session,
                        att_repo,
                        active_tid,
                        overlay,
                        card_vm.staged_draft,
                    )
                    attachments_list = [
                        {
                            "vault_file_id": a.vault_file_id,
                            "filename": a.filename,
                            "mime_type": a.mime_type,
                            "extracted_summary": a.extracted_summary,
                            "arithmetic_verified": a.arithmetic_verified,
                            "preview_url": f"{ADMIN_APP_PREFIX}/api/attachments/{a.vault_file_id}/preview",
                        }
                        for a in loaded_atts
                    ]
                    for pk1 in att_repo.list_personal_k1_chunks()[:6]:
                        personal_k1_candidates.append(
                            {
                                "chunk_id": pk1.chunk_id,
                                "doc_title": pk1.doc_title,
                                "doc_url": pk1.doc_url,
                                "chunk_text": pk1.chunk_text,
                            }
                        )

                shared_k1 = await self._tenant_service.query_permitted_k1_chunks(
                    tenant_id,
                    user_dept="General",
                    user_role="Staff",
                    query_vec=None,
                    top_k=6,
                )
                all_k1_candidates = [
                    *personal_k1_candidates,
                    *(
                        {
                            "chunk_id": sk1.chunk_id,
                            "doc_title": sk1.doc_title,
                            "doc_url": sk1.doc_url,
                            "chunk_text": sk1.chunk_text,
                        }
                        for sk1 in shared_k1
                    ),
                ]

                inferred_asks = [
                    q
                    for q in dict.fromkeys(str(x).strip() for x in overlay.sender_asks if str(x).strip())
                    if len(q) >= 8 and not re.match(r"^\d+\s+", q)
                ]
                desk_sys2_evaluated_asks = bool(
                    thr_rec_curr is not None
                    and (
                        thr_rec_curr.overlay_meta.get("sys2_asks_evaluated")
                        or thr_rec_curr.overlay_meta.get("sys2_synthesized_event_id")
                        or thr_rec_curr.overlay_meta.get("sender_is_automated")
                    )
                )
                if not inferred_asks and not desk_sys2_evaluated_asks:
                    for ev_d in reversed(events_list):
                        if ev_d.get("direction") == "INBOUND" and ev_d.get("is_current_thread"):
                            q_sents = [
                                q
                                for q in extract_decimal_safe_questions(
                                    str(ev_d.get("display_text", "")), max_questions=3
                                )
                                if len(q) >= 8
                            ]
                            if q_sents:
                                inferred_asks = q_sents
                                break

                context_blob_for_k1 = " ".join(
                    [
                        str(active_state.get("subject", "")),
                        str(active_state.get("card_summary", "")),
                        *inferred_asks,
                        *(str(a.get("entity_slot_key", "")) for a in atoms_list),
                    ]
                )
                k1_keywords = _extract_relevance_keywords(context_blob_for_k1)
                seen_k1_ids: set[str] = set()
                for cand_k1 in all_k1_candidates:
                    cid_k1 = cand_k1["chunk_id"]
                    if cid_k1 in seen_k1_ids:
                        continue
                    cand_words = _extract_relevance_keywords(
                        f"{cand_k1['doc_title']} {cand_k1['chunk_text']}"
                    )
                    if k1_keywords and (k1_keywords & cand_words):
                        seen_k1_ids.add(cid_k1)
                        k1_list.append(cand_k1)
                        if len(k1_list) >= 3:
                            break

                synthesis_brief = {
                    "counterparty_name": overlay.sender_display_name or "Counterparty",
                    "counterparty_tier": overlay.recipient_tier.value,
                    "channels_present": list(
                        dict.fromkeys(str(ev_d.get("channel", "")) for ev_d in events_list if ev_d.get("channel"))
                    ),
                    "sender_asks": inferred_asks,
                    "ball_in_court": card_vm.ball_in_court.value,
                    "workflow_state": card_vm.workflow_state.value,
                    "loss_aversion_banner": card_vm.loss_aversion_banner or "",
                }

        active_similar_emails: list[dict[str, Any]] = []
        active_series_milestones: list[dict[str, Any]] = []
        active_conversation_story_steps: tuple[str, ...] = ()
        active_conversation_milestones: list[dict[str, Any]] = []
        active_bounced_recipients: list[str] = []
        active_sender_is_automated = False
        active_timeline_steps: tuple[str, ...] = ()
        active_source_url = ""
        active_source_label = "Open Gmail thread"
        active_card_kind = "REPLY"
        active_draft_eligible = True
        active_why_needs_you = ""
        if active_state is not None and active_tid is not None:
            active_card_kind = str(active_state.get("card_kind") or "REPLY")
            active_draft_eligible = bool(active_state.get("draft_eligible", True))
            active_sender_is_automated = bool(active_state.get("sender_is_automated", False))
            active_source_url = str(active_state.get("source_url") or "")
            active_source_label = str(active_state.get("source_label") or "Open Gmail thread")
            active_why_needs_you = str(active_state.get("why_needs_you") or "")
            active_conversation_story_steps = tuple(
                str(x) for x in (active_state.get("conversation_story_steps") or ())
            )
            active_conversation_milestones = list(active_state.get("conversation_milestones_view") or [])
            active_bounced_recipients = list(active_state.get("bounced_recipients") or [])

        def _to_group_vms(raw_list: Sequence[Any]) -> list[dict[str, Any]]:
            grouped = group_similar_threads(raw_list)
            out: list[dict[str, Any]] = []
            for grp in grouped:
                lead_t = grp.lead
                out.append(
                    {
                        "group_key": grp.group_key,
                        "thread_id": lead_t.thread_id,
                        "subject": lead_t.subject or "(no subject)",
                        "urgency_tier": lead_t.urgency_tier.value,
                        "member_count": grp.member_count,
                        "latest_short": lead_t.updated_at_utc.strftime("%b %d"),
                        "brief_pending": any(bool(m.overlay_meta.get("brief_pending")) for m in grp.members),
                        "resolution_summary": str(lead_t.overlay_meta.get("resolution_summary") or ""),
                        "members": [
                            {
                                "thread_id": m.thread_id,
                                "subject": m.subject or "(no subject)",
                                "urgency_tier": m.urgency_tier.value,
                                "workflow_state": m.workflow_state.value,
                                "ui_zone": m.ui_zone.value,
                                "occurred_short": m.updated_at_utc.strftime("%b %d"),
                                "is_current": m.thread_id == active_tid,
                            }
                            for m in grp.members[:15]
                        ],
                    }
                )
            return out

        action_queue_groups = _to_group_vms([t for t in all_threads if t.ui_zone == UiZone.ACTION_QUEUE])
        waiting_groups = _to_group_vms(
            [t for t in all_threads if t.ui_zone == UiZone.BRIEFING_WAITING and t.workflow_state != ThreadWorkflowState.RESOLVED]
        )
        resolved_groups = _to_group_vms(
            [t for t in all_threads if t.ui_zone == UiZone.BRIEFING_WAITING and t.workflow_state == ThreadWorkflowState.RESOLVED]
        )
        swept_groups = _to_group_vms([t for t in all_threads if t.ui_zone == UiZone.AUTO_SWEPT])

        # `PROC-U08` / `PROC-U10`: congruent Desktop "Resolved for you" briefing callout + close-after-brief
        desktop_resolved_briefs: list[dict[str, Any]] = [
            {
                "thread_id": t.thread_id,
                "subject": t.subject or "(no subject)",
                "resolution_summary": str(t.overlay_meta.get("resolution_summary") or t.subject or ""),
                "member_count": int(
                    t.overlay_meta.get("resolved_series_member_count")
                    or t.overlay_meta.get("series_member_count")
                    or 1
                ),
                "resolved_short": t.updated_at_utc.strftime("%b %d"),
            }
            for t in sorted(
                [t for t in all_threads if t.ui_zone == UiZone.BRIEFING_WAITING and t.overlay_meta.get("brief_pending")],
                key=lambda x: x.updated_at_utc,
                reverse=True,
            )[:10]
        ]

        # `PROC-U08`: close-after-brief — badge is rendered from this snapshot, then the flag is cleared once.
        brief_pending_ids = [str(b["thread_id"]) for b in desktop_resolved_briefs]
        if brief_pending_ids:
            brief_now = self._clock.now_utc()
            async with self._card_service.open_vault_session(tenant_id, user_id, write=True) as b_session:
                b_repo = ThreadAndEventRepo(b_session, self._cipher, keys, clock=self._clock)
                for b_tid in brief_pending_ids:
                    b_repo.update_thread_overlay_meta(
                        b_tid,
                        {"brief_pending": False, "briefed_at_utc": brief_now.isoformat()},
                        now_utc=brief_now,
                    )

        if active_tid is not None and all_threads:
            active_thr_obj = next((t for t in all_threads if t.thread_id == active_tid), None)
            if active_thr_obj is not None:
                cur_gk = series_group_key_for_thread(
                    thread_id=active_thr_obj.thread_id,
                    subject=active_thr_obj.subject or "",
                    sender_handle=str(active_thr_obj.overlay_meta.get("sender_handle") or ""),
                    overlay_meta=active_thr_obj.overlay_meta,
                )
                same_group = [
                    t
                    for t in all_threads
                    if series_group_key_for_thread(
                        thread_id=t.thread_id,
                        subject=t.subject or "",
                        sender_handle=str(t.overlay_meta.get("sender_handle") or ""),
                        overlay_meta=t.overlay_meta,
                    )
                    == cur_gk
                ]
                same_group.sort(key=lambda t: t.updated_at_utc, reverse=True)
                active_timeline_steps = extract_alert_timeline_steps([t.subject or "" for t in same_group])
                if len(same_group) > 1 or int(active_thr_obj.overlay_meta.get("series_member_count") or 1) > 1:
                    raw_desktop_series: list[dict[str, Any]] = []
                    async with self._card_service.open_vault_session(
                        tenant_id, user_id, write=False
                    ) as sg_sess:
                        sg_repo = ThreadAndEventRepo(sg_sess, self._cipher, keys, clock=self._clock)
                        for sm in same_group[:25]:
                            sm_evs = sg_repo.list_thread_events(sm.thread_id)
                            sm_body = (sm_evs[-1].raw_body or sm_evs[-1].normalized_text) if sm_evs else ""
                            sm_src, _ = extract_safe_source_url(
                                sm_body,
                                sender_handle=str(sm.overlay_meta.get("sender_handle") or ""),
                                external_thread_id=sm.external_thread_id,
                            )
                            sm_state = (
                                "This one"
                                if sm.thread_id == active_tid
                                else ("Cleared" if sm.ui_zone == UiZone.AUTO_SWEPT else "Folded")
                            )
                            active_similar_emails.append(
                                {
                                    "thread_id": sm.thread_id,
                                    "subject": sm.subject or sm.thread_id,
                                    "occurred_short": sm.updated_at_utc.strftime("%b %d, %H:%M UTC"),
                                    "is_current": sm.thread_id == active_tid,
                                    "state_label": sm_state,
                                }
                            )
                            raw_desktop_series.append(
                                {
                                    "thread_id": sm.thread_id,
                                    "subject": sm.subject or sm.thread_id,
                                    "sender_label": str(
                                        sm.overlay_meta.get("sender_display_name")
                                        or sm.overlay_meta.get("sender_handle")
                                        or ""
                                    ),
                                    "occurred_at_utc": sm.updated_at_utc,
                                    "occurred_short": sm.updated_at_utc.strftime("%b %d"),
                                    "state_label": sm_state,
                                    "raw_body": sm_body,
                                    "source_url": sm_src,
                                    "can_reopen": sm.thread_id != active_tid,
                                }
                            )
                    desk_ai_series_summary_by_tid: dict[str, str] = {
                        sm.thread_id: sanitize_executive_prose(sm.card_summary).strip()
                        for sm in same_group[:25]
                        if bool(sm.overlay_meta.get("card_summary_is_ai"))
                        and sm.card_summary
                        and sm.card_summary.strip()
                    }
                    for d_ms in build_progressive_series_milestones(
                        raw_desktop_series, active_thread_id=active_tid
                    ):
                        eff_d_delta = (
                            desk_ai_series_summary_by_tid.get(d_ms.thread_id)
                            or d_ms.delta_line
                        )
                        active_series_milestones.append(
                            {
                                "milestone_id": d_ms.milestone_id,
                                "thread_id": d_ms.thread_id,
                                "date_label": d_ms.date_label,
                                "badge_label": d_ms.badge_label,
                                "sender_label": d_ms.sender_label,
                                "delta_line": eff_d_delta,
                                "reference_text": d_ms.reference_text,
                                "source_url": d_ms.source_url,
                                "repeat_count": d_ms.repeat_count,
                                "collapsed_items": list(d_ms.collapsed_items),
                                "is_current": d_ms.is_current,
                                "can_reopen": d_ms.can_reopen,
                            }
                        )

        return {
            "zones": zones_map,
            "waiting_threads": waiting_threads,
            "resolved_threads": resolved_threads,
            "rescued_forgotten": rescued_forgotten,
            "desktop_staged_threads": desktop_staged_threads,
            "action_queue_groups": action_queue_groups,
            "waiting_groups": waiting_groups,
            "resolved_groups": resolved_groups,
            "swept_groups": swept_groups,
            "desktop_resolved_briefs": desktop_resolved_briefs,
            "active_similar_emails": active_similar_emails,
            "active_series_milestones": active_series_milestones,
            "active_conversation_story_steps": active_conversation_story_steps,
            "active_conversation_milestones": active_conversation_milestones,
            "active_bounced_recipients": active_bounced_recipients,
            "active_sender_is_automated": active_sender_is_automated,
            "active_timeline_steps": active_timeline_steps,
            "active_card_kind": active_card_kind,
            "active_draft_eligible": active_draft_eligible,
            "active_source_url": active_source_url,
            "active_source_label": active_source_label,
            "active_why_needs_you": active_why_needs_you,
            "selected_zone": (selected_zone or UiZone.ACTION_QUEUE).value,
            "selected_thread_id": active_tid,
            "active_state": active_state,
            "synthesis_brief": synthesis_brief,
            "stances": stances_list,
            "events": events_list,
            "thread_events": thread_events_list,
            "corroborating_events": corroborating_events_list,
            "atoms": atoms_list,
            "related_project_atoms": related_project_atoms_list,
            "cnt_rev_rows_view": cnt_rev_rows_view,
            "commitments": commitments_list,
            "attachments": attachments_list,
            "k1_chunks": k1_list,
            "needs_background_synthesis": needs_background_synthesis,
            "etag": etag,
        }

    async def stage_thread_draft(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        raw_voice_gist: str = "",
        pills: Sequence[VoiceGistPill] | None = None,
        to_handles: Sequence[str] | None = None,
        cc_handles: Sequence[str] | None = None,
        reply_all: bool | None = None,
        remove_recipient_handle: str | None = None,
        recipient_only_update: bool = False,
        attached_vault_ids: Sequence[str] | None = None,
        expected_draft_version: int | None = None,
        if_match: str | None = None,
    ) -> tuple[dict[str, Any], str]:
        """Re-synthesize Pane-4 draft (`PROC-C06` + `PROC-C07`); enforce `Bcc:` `422` & ETag `409`."""
        claims = self._claims_for(tenant_id, user_id, thread_id)
        self.vault_session_open_count += 1
        staged, etag = await self._card_service.stage_draft_update(
            claims,
            raw_voice_gist=raw_voice_gist,
            pills=pills,
            to_handles=to_handles,
            cc_handles=cc_handles,
            reply_all=reply_all,
            remove_recipient_handle=remove_recipient_handle,
            recipient_only_update=recipient_only_update,
            attached_vault_ids=attached_vault_ids,
            expected_draft_version=expected_draft_version,
            if_match=if_match,
            surface="desktop",
        )
        keys = self._card_service.resolve_keys(tenant_id, user_id)
        is_bcc = False
        async with self._card_service.open_vault_session(tenant_id, user_id, write=False) as session:
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            thr_rec = thr_repo.get_thread_by_id(thread_id)
            if thr_rec is not None:
                is_bcc = bool(thr_rec.is_bcc_recipient)
        return {
            "draft": staged.model_dump(mode="json"),
            "allow_reply_all": not is_bcc,
            "etag": etag,
        }, etag

    async def update_revocation_choices(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        keep_ids: frozenset[str],
    ) -> dict[str, Any]:
        """Persist owner revocation keep-open choices in `overlay_meta` for `thread_id`."""
        keys = self._card_service.resolve_keys(tenant_id, user_id)
        now_utc = self._clock.now_utc()
        overlay = self._card_service.get_thread_overlay(tenant_id, user_id, thread_id)
        self.vault_session_open_count += 1
        async with self._card_service.open_vault_session(tenant_id, user_id, write=True) as session:
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            thr_rec = thr_repo.get_thread_by_id(thread_id)
            if thr_rec is None:
                raise KeyError(f"Unknown thread_id: {thread_id}")
            hydrated = self._card_service._hydrate_overlay_from_thread_record(
                session, keys, user_id, thr_rec, overlay
            )
            updated_items = tuple(
                RevocationChecklistItem(
                    commitment_id=item.commitment_id,
                    title_short=item.title_short,
                    recommended_action=item.recommended_action,
                    owner_selected_keep=(item.commitment_id in keep_ids),
                )
                for item in hydrated.revocation_checklist
            )
            new_ov = dataclasses.replace(hydrated, revocation_checklist=updated_items)
            self._card_service.set_thread_overlay(tenant_id, user_id, thread_id, new_ov)
            thr_repo.upsert_thread(
                external_thread_id=new_ov.external_thread_id,
                channel=thr_rec.channel,
                dek_scope=thr_rec.dek_scope,
                ui_zone=thr_rec.ui_zone,
                workflow_state=thr_rec.workflow_state,
                recipient_action=thr_rec.recipient_action,
                urgency_tier=thr_rec.urgency_tier,
                subject=thr_rec.subject,
                project_id=thr_rec.project_id,
                situation_id=thr_rec.situation_id,
                managerial_mode=thr_rec.managerial_mode,
                ball_in_court=thr_rec.ball_in_court,
                pre_t0_bucket=thr_rec.pre_t0_bucket,
                is_bcc_recipient=thr_rec.is_bcc_recipient,
                allow_one_tap_approve=thr_rec.allow_one_tap_approve,
                sla_due_utc=thr_rec.sla_due_utc,
                resurface_at_utc=thr_rec.resurface_at_utc,
                desktop_staged_slot_utc=thr_rec.desktop_staged_slot_utc,
                card_summary=thr_rec.card_summary,
                precomputed_diff=thr_rec.precomputed_diff,
                cnt_rev_rows=thr_rec.cnt_rev_rows,
                loss_aversion_banner=thr_rec.loss_aversion_banner,
                overlay_meta=self._card_service._overlay_to_meta_dict(new_ov),
                thread_id=thr_rec.thread_id,
                now_utc=now_utc,
            )
        return {
            "status": "REVOCATIONS_UPDATED",
            "thread_id": thread_id,
            "kept_commitment_ids": sorted(keep_ids),
        }

    async def approve_thread_draft(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        draft_id: str,
        expected_draft_version: int,
        dispatch_mode: DraftDispatchMode = DraftDispatchMode.SEND_30S_UNDO,
        unshared_link_action: UnsharedLinkAction = UnsharedLinkAction.BLOCK_AWAITING_CHOICE,
        exclude_unshared_links: bool = False,
        reply_all: bool = False,
        acknowledge_amount_mismatch: bool = False,
        acknowledge_mixed_domain: bool = False,
        edited_owner_body: str | None = None,
        if_match: str | None = None,
    ) -> tuple[dict[str, Any], str]:
        """Approve Pane-4 draft enforcing `422` safety gates & `409` atomic `draft_version` CAS."""
        claims = self._claims_for(tenant_id, user_id, thread_id)
        self.vault_session_open_count += 1
        approve_fn: Any = self._card_service.approve_draft
        extra_kwargs: dict[str, Any] = {}
        try:
            import inspect as _insp

            sig_params = _insp.signature(approve_fn).parameters
            if "acknowledge_mixed_domain" in sig_params or any(
                p.kind == _insp.Parameter.VAR_KEYWORD for p in sig_params.values()
            ):
                extra_kwargs["acknowledge_mixed_domain"] = bool(acknowledge_mixed_domain)
        except (TypeError, ValueError):
            extra_kwargs["acknowledge_mixed_domain"] = bool(acknowledge_mixed_domain)
        res: tuple[dict[str, Any], str] = await approve_fn(
            claims,
            draft_id=draft_id,
            expected_draft_version=expected_draft_version,
            dispatch_mode=dispatch_mode,
            unshared_link_action=unshared_link_action,
            exclude_unshared_links=exclude_unshared_links,
            reply_all=reply_all,
            acknowledge_amount_mismatch=acknowledge_amount_mismatch,
            edited_owner_body=edited_owner_body,
            if_match=if_match,
            surface="desktop",
            **extra_kwargs,
        )
        return res

    async def undo_thread_draft(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        draft_id: str | None = None,
        expected_draft_version: int | None = None,
    ) -> tuple[dict[str, Any], str]:
        """Revert `UNDO_HOLD -> STAGED` if `now_utc < send_after_utc`, else raise `HTTP 409`."""
        claims = self._claims_for(tenant_id, user_id, thread_id)
        self.vault_session_open_count += 1
        reverted, etag = await self._card_service.undo_draft_send(
            claims,
            draft_id=draft_id,
            expected_draft_version=expected_draft_version,
        )
        return {
            "status": reverted.status.value,
            "draft": reverted.model_dump(mode="json"),
            "etag": etag,
        }, etag

    async def perform_desktop_thread_action(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        action: OwnerActionKind,
        snooze_preset: SnoozePreset | None = None,
    ) -> dict[str, Any]:
        """Shared desktop alert/card action handler delegating to `MobileCardSurfaceService` (`PROC-C10`)."""
        claims = self._claims_for(tenant_id, user_id, thread_id)
        self.vault_session_open_count += 1
        return await self._card_service.perform_card_action(
            claims,
            action=action,
            snooze_preset=snooze_preset,
            surface="desktop",
        )

    async def relook_desktop_thread(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> dict[str, Any]:
        """`PROC-U10`: sync uncapped Gmail thread & re-triage inside Desktop Pane 4 Decision Deck."""
        claims = self._claims_for(tenant_id, user_id, thread_id)
        self.vault_session_open_count += 1
        return await self._card_service.relook_thread(claims, surface="desktop")

    async def resolve_thread_manually(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> dict[str, Any]:
        """Transition thread to `ThreadWorkflowState.RESOLVED` (`MANUAL_RESOLVE`) & close open commitments."""
        return await self.perform_desktop_thread_action(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=thread_id,
            action=OwnerActionKind.MANUAL_RESOLVE,
        )

    async def export_thread_work_item(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        provider: ExternalProviderKey,
        target_key: str,
        title: str = "",
        note_text: str = "",
        commitment_id: str | None = None,
        relationship_tier: RelationshipTier | None = None,
    ) -> dict[str, Any]:
        """`1-Tap` sanitized export to `PmTrackerPort`, `CalendarProviderPort`, or `CrmProviderPort`."""
        now_utc = self._clock.now_utc()
        keys = self._card_service.resolve_keys(tenant_id, user_id)
        overlay = self._card_service.get_thread_overlay(tenant_id, user_id, thread_id)

        self.vault_session_open_count += 1
        async with self._card_service.open_vault_session(tenant_id, user_id, write=True) as session:
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            ext_repo = AttachmentAndExtLinkRepo(session, self._cipher, keys, clock=self._clock)

            thread = thr_repo.get_thread_by_id(thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {thread_id}")

            # HARD PRIVACY & BCC GUARD (`STEP_05B` § 1): PERSONAL or Bcc: threads raise HTTP 422!
            if thread.dek_scope != DekScope.WORK:
                raise CrmExportPrivacyBlockedError(
                    "External export blocked: PERSONAL-scoped threads cannot be exported to shared workspace tools.",
                    details={
                        "reason": "NON_WORK_DEK_SCOPE",
                        "dek_scope": thread.dek_scope.value,
                        "provider": provider.value,
                        "thread_id": thread_id,
                    },
                )
            if (
                thread.is_bcc_recipient
                or len(overlay.bcc_handles) > 0
                or bool(_BCC_NOTE_RE.search(note_text))
            ):
                raise CrmExportPrivacyBlockedError(
                    "External export blocked: BCC-received threads must never be exported to shared CRM or trackers.",
                    details={
                        "reason": "BCC_CONFIDENTIALITY_BLOCKED",
                        "is_bcc_recipient": True,
                        "provider": provider.value,
                        "thread_id": thread_id,
                    },
                )

            eff_title = sanitize_title_short(
                title or thread.subject,
                max_words=MaxCommitmentTitleWords,
            )
            eff_note = sanitize_pm_context_snippet(
                note_text or thread.card_summary or thread.subject
            )
            clean_target = target_key.strip() or f"{provider.value}:{thread_id}"

            # 1. CRM Export (`Salesforce`, `HubSpot`, `Zoho`, `Pipedrive`)
            if provider in _CRM_PROVIDERS:
                eff_tier = relationship_tier or overlay.recipient_tier
                if eff_tier not in ALLOWED_CRM_EXPORT_TIERS:
                    raise CrmExportPrivacyBlockedError(
                        f"CRM export blocked: relationship_tier '{eff_tier.value}' is not in {{CLIENT, VIP}}.",
                        details={
                            "reason": "DISALLOWED_RELATIONSHIP_TIER",
                            "relationship_tier": eff_tier.value,
                            "provider": provider.value,
                        },
                    )
                if self._crm_port is not None:
                    outbox_id = await self._crm_port.append_approved_deal_note(
                        tenant_id,
                        user_id,
                        provider,
                        clean_target,
                        eff_note,
                        thread.dek_scope.value,
                    )
                else:
                    digest = hashlib.sha256(
                        f"{tenant_id}|{user_id}|{provider.value}|{clean_target}|{eff_note}".encode(
                            "utf-8"
                        )
                    ).hexdigest()[:16]
                    outbox_id = self._outbox_queue().enqueue(
                        app_id=APP_ID,
                        target=provider.value,
                        payload={
                            "tenant_id": tenant_id,
                            "user_id": user_id,
                            "provider": provider.value,
                            "deal_id": clean_target,
                            "thread_id": thread_id,
                            "note_text": eff_note,
                            "queued_at_utc": format_utc_iso(now_utc),
                        },
                        item_id=f"mo2_crm_{provider.value}_{clean_target}_{digest}",
                    )
                ext_url = f"https://crm.{provider.value}.local/deals/{clean_target}"
                link = ext_repo.upsert_external_link(
                    local_entity_type="THREAD",
                    local_entity_id=thread_id,
                    provider_key=provider,
                    external_key=clean_target,
                    external_url=ext_url,
                    external_status="QUEUED_OUTBOX",
                    last_synced_utc=now_utc,
                )
                return {
                    "status": "EXPORT_QUEUED",
                    "category": ExternalCategory.CRM_SYSTEM.value,
                    "provider": provider.value,
                    "external_key": clean_target,
                    "external_url": link.external_url,
                    "outbox_item_id": outbox_id,
                    "link_id": link.link_id,
                }

            # 2. Calendar Slot Export (`google_calendar`)
            if provider == ExternalProviderKey.GOOGLE_CALENDAR:
                slot_utc = (
                    await self._calendar_port.find_next_free_desktop_slot(
                        tenant_id, user_id, now_utc
                    )
                    if self._calendar_port is not None
                    else now_utc
                )
                thr_repo.upsert_thread(
                    external_thread_id=overlay.external_thread_id,
                    channel=thread.channel,
                    dek_scope=thread.dek_scope,
                    ui_zone=thread.ui_zone,
                    workflow_state=thread.workflow_state,
                    recipient_action=thread.recipient_action,
                    urgency_tier=thread.urgency_tier,
                    subject=thread.subject,
                    project_id=thread.project_id,
                    situation_id=thread.situation_id,
                    managerial_mode=thread.managerial_mode,
                    ball_in_court=thread.ball_in_court,
                    pre_t0_bucket=thread.pre_t0_bucket,
                    is_bcc_recipient=thread.is_bcc_recipient,
                    allow_one_tap_approve=thread.allow_one_tap_approve,
                    sla_due_utc=thread.sla_due_utc,
                    resurface_at_utc=thread.resurface_at_utc,
                    desktop_staged_slot_utc=slot_utc,
                    card_summary=thread.card_summary,
                    precomputed_diff=thread.precomputed_diff,
                    cnt_rev_rows=thread.cnt_rev_rows,
                    loss_aversion_banner=thread.loss_aversion_banner,
                    thread_id=thread.thread_id,
                    now_utc=now_utc,
                )
                ext_url = f"https://calendar.google.com/calendar/r/eventedit/{clean_target}"
                link = ext_repo.upsert_external_link(
                    local_entity_type="THREAD",
                    local_entity_id=thread_id,
                    provider_key=provider,
                    external_key=clean_target,
                    external_url=ext_url,
                    external_status="BOOKED_SLOT",
                    last_synced_utc=now_utc,
                )
                return {
                    "status": "CALENDAR_SLOT_BOOKED",
                    "provider": provider.value,
                    "desktop_staged_slot_utc": format_utc_iso(slot_utc),
                    "external_key": clean_target,
                    "external_url": link.external_url,
                    "link_id": link.link_id,
                }

            # 3. PM Tracker Export (`Jira`, `Linear`, `Asana`, `ClickUp`)
            if self._pm_port is not None:
                pm_res = await self._pm_port.create_or_comment_issue(
                    tenant_id,
                    user_id,
                    provider,
                    clean_target,
                    eff_title,
                    eff_note,
                )
                ext_key = str(pm_res.get("external_key") or clean_target)
                ext_url = str(
                    pm_res.get("external_url") or f"https://pm.{provider.value}.local/{ext_key}"
                )
                outbox_id = str(pm_res.get("outbox_item_id") or f"mo2_pm_{provider.value}_{ext_key}")
            else:
                ext_key = (
                    clean_target
                    if "-" in clean_target
                    else f"{clean_target.upper()}-{thread_id[-4:].upper()}"
                )
                ext_url = f"https://pm.{provider.value}.local/browse/{ext_key}"
                idem_suffix = commitment_id or thread_id
                outbox_id = self._outbox_queue().enqueue(
                    app_id=APP_ID,
                    target=provider.value,
                    payload={
                        "tenant_id": tenant_id,
                        "user_id": user_id,
                        "provider": provider.value,
                        "project_or_issue_key": clean_target,
                        "commitment_id": commitment_id,
                        "title_short": eff_title,
                        "sanitized_context_snippet": eff_note,
                        "queued_at_utc": format_utc_iso(now_utc),
                    },
                    item_id=f"mo2_pm_{provider.value}_{idem_suffix}",
                )

            link = ext_repo.upsert_external_link(
                local_entity_type="COMMITMENT" if commitment_id else "THREAD",
                local_entity_id=commitment_id or thread_id,
                provider_key=provider,
                external_key=ext_key,
                external_url=ext_url,
                external_status="QUEUED_OUTBOX",
                last_synced_utc=now_utc,
            )
            return {
                "status": "EXPORT_QUEUED",
                "category": (
                    ExternalCategory.PM_TRACKER.value
                    if provider in _PM_PROVIDERS
                    else ExternalCategory.KNOWLEDGE_WIKI.value
                ),
                "provider": provider.value,
                "title_short": eff_title,
                "external_key": ext_key,
                "external_url": ext_url,
                "outbox_item_id": outbox_id,
                "link_id": link.link_id,
            }

    async def relook_or_inject_clue(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        mode: str = "AUTHORITATIVE_MANUAL_NOTE",
        query_or_note: str = "",
        entity_slot_key: str = "manual_context_note",
        if_match: str | None = None,
    ) -> tuple[dict[str, Any], str]:
        """Dual-path Clue Injection (`STEP_05B` § 1): `ARCHIVE_RELOOK` vs `AUTHORITATIVE_MANUAL_NOTE`."""
        now_utc = self._clock.now_utc()
        keys = self._card_service.resolve_keys(tenant_id, user_id)
        overlay = self._card_service.get_thread_overlay(tenant_id, user_id, thread_id)
        clean_mode = mode.strip().upper() or "AUTHORITATIVE_MANUAL_NOTE"
        clean_text = query_or_note.strip()
        if not clean_text:
            raise ValueError("query_or_note must not be empty.")

        if clean_mode == "ARCHIVE_RELOOK":
            self.vault_session_open_count += 1
            async with self._card_service.open_vault_session(
                tenant_id, user_id, write=True
            ) as session:
                thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
                thread = thr_repo.get_thread_by_id(thread_id)
                if thread is None:
                    raise KeyError(f"Unknown thread_id: {thread_id}")

                ram_idx = RamHybridSearchIndex(clock=self._clock)
                try:
                    ram_idx.rebuild_from_vault(session, self._cipher, keys, now_utc=now_utc)
                    rrf_hits = ram_idx.search(
                        clean_text,
                        anchor_situation_id=thread.situation_id,
                        anchor_project_id=thread.project_id,
                        keys=keys,
                        top_k=6,
                        now_utc=now_utc,
                    )
                finally:
                    ram_idx.clear_and_zero_ram()

                archive_envelopes = (
                    await self._mail_port.search_archive_messages(
                        tenant_id, user_id, clean_text, max_results=10
                    )
                    if self._mail_port is not None
                    else []
                )
                for env in archive_envelopes:
                    if not thr_repo.exists_event_by_external_id(env.external_msg_id):
                        thr_repo.append_event(
                            thread_id=thread.thread_id,
                            external_msg_id=env.external_msg_id,
                            root_claim_hash=hashlib.sha256(
                                env.body_text.encode("utf-8")
                            ).hexdigest()[:32],
                            direction=env.direction,
                            channel=env.channel,
                            dek_scope=thread.dek_scope,
                            occurred_at_utc=env.occurred_at_utc,
                            raw_body=env.body_text,
                            normalized_text=env.body_text,
                            situation_id=thread.situation_id,
                            project_id=thread.project_id,
                        )

            clue_clauses: list[str] = []
            if rrf_hits:
                clue_clauses.append(rrf_hits[0].snippet_text)
            if archive_envelopes:
                clue_clauses.append(archive_envelopes[0].body_text[:200])
            gist_for_stage = "; ".join(clue_clauses) if clue_clauses else clean_text

            staged_res, etag = await self.stage_thread_draft(
                tenant_id=tenant_id,
                user_id=user_id,
                thread_id=thread_id,
                raw_voice_gist=gist_for_stage,
                if_match=if_match,
            )
            return (
                {
                    "mode": "ARCHIVE_RELOOK",
                    "rrf_hits": [h.model_dump(mode="json") for h in rrf_hits],
                    "archive_messages_found": len(archive_envelopes),
                    "draft": staged_res["draft"],
                    "etag": etag,
                },
                etag,
            )

        if clean_mode != "AUTHORITATIVE_MANUAL_NOTE":
            raise ValueError(
                f"Unsupported clue injection mode '{mode}'. Expected ARCHIVE_RELOOK or AUTHORITATIVE_MANUAL_NOTE."
            )

        clean_slot = entity_slot_key.strip() or "manual_context_note"
        superseded_ids: list[str] = []

        self.vault_session_open_count += 1
        async with self._card_service.open_vault_session(tenant_id, user_id, write=True) as session:
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            atom_repo = SemanticAtomAndFactRepo(session, self._cipher, keys, clock=self._clock)
            proj_repo = ProjectAndSituationRepo(session, self._cipher, keys, clock=self._clock)

            thread = thr_repo.get_thread_by_id(thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {thread_id}")

            sit_id = thread.situation_id
            if sit_id is None:
                sit = proj_repo.create_or_update_situation(
                    canonical_title=thread.subject,
                    dek_scope=thread.dek_scope,
                    project_id=thread.project_id,
                    last_activity_utc=now_utc,
                )
                sit_id = sit.situation_id

            if clean_slot == "manual_context_note":
                note_facet = extract_topic_slot_facets("", clean_text)[0]
                if note_facet == "general_alignment":
                    for cand_f in (
                        "sow_version",
                        "billable_hours",
                        "delivery_delay_days",
                        "milestone_fee",
                    ):
                        if transcript_has_facet_parameter(clean_text, cand_f):
                            note_facet = cand_f
                            break
                if note_facet != "general_alignment":
                    fam_matches = [
                        a
                        for a in atom_repo.list_situation_hot_atoms(sit_id)
                        if not a.entity_slot_key.startswith("cmt_slot:")
                        and slot_matches_facets(
                            a.entity_slot_key,
                            (note_facet,),
                            evidence_quote=a.evidence_quote_span,
                        )
                    ]
                    if fam_matches:
                        clean_slot = fam_matches[0].entity_slot_key
            existing_active = atom_repo.get_active_atoms_for_slot(
                clean_slot,
                situation_id=sit_id,
            )
            manual_evt = thr_repo.append_event(
                thread_id=thread.thread_id,
                external_msg_id=f"manual_note:{thread_id}:{uuid.uuid4().hex[:10]}",
                root_claim_hash=hashlib.sha256(clean_text.encode("utf-8")).hexdigest()[:32],
                direction=EventDirection.OUTBOUND,
                channel=thread.channel,
                dek_scope=thread.dek_scope,
                occurred_at_utc=now_utc,
                raw_body=clean_text,
                normalized_text=clean_text,
                situation_id=sit_id,
                project_id=thread.project_id,
            )
            cand = CandidateAtomInput(
                atom_id=f"atom_manual_{uuid.uuid4().hex[:10]}",
                source_event_id=manual_evt.event_id,
                entity_slot_key=clean_slot,
                value=clean_text,
                valid_from_utc=now_utc,
                channel=thread.channel,
                speaker_label="OWNER_MANUAL_NOTE",
                project_id=thread.project_id,
                situation_id=sit_id,
                dek_scope=thread.dek_scope,
                atom_kind=AtomKind.MANUAL_NOTE,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                evidence_quote_span=clean_text,
            )
            mut_res = mutate_slot_atoms(existing_active, cand)
            inserted_atom = atom_repo.insert_atom(
                mut_res.inserted_atom,
                recorded_at_utc=now_utc,
            )
            for edge in mut_res.emitted_edges:
                atom_repo.link_atom_relation(
                    edge.source_atom_id,
                    edge.target_atom_id,
                    edge.relation_kind,
                    now_utc=now_utc,
                )
                if edge.relation_kind == AtomRelationKind.SUPERSEDES:
                    superseded_ids.append(edge.target_atom_id)

            updated_cnt_rev: list[CntRevDiffRow] = list(thread.cnt_rev_rows)
            if mut_res.cnt_rev_diff is not None:
                updated_cnt_rev = [
                    r for r in updated_cnt_rev if r.slot_label != mut_res.cnt_rev_diff.slot_label
                ] + [mut_res.cnt_rev_diff]

            thr_repo.upsert_thread(
                external_thread_id=overlay.external_thread_id,
                channel=thread.channel,
                dek_scope=thread.dek_scope,
                ui_zone=thread.ui_zone,
                workflow_state=thread.workflow_state,
                recipient_action=thread.recipient_action,
                urgency_tier=thread.urgency_tier,
                subject=thread.subject,
                project_id=thread.project_id,
                situation_id=sit_id,
                managerial_mode=thread.managerial_mode,
                ball_in_court=thread.ball_in_court,
                pre_t0_bucket=thread.pre_t0_bucket,
                is_bcc_recipient=thread.is_bcc_recipient,
                allow_one_tap_approve=thread.allow_one_tap_approve,
                sla_due_utc=thread.sla_due_utc,
                resurface_at_utc=thread.resurface_at_utc,
                desktop_staged_slot_utc=thread.desktop_staged_slot_utc,
                card_summary=thread.card_summary,
                precomputed_diff=thread.precomputed_diff,
                cnt_rev_rows=updated_cnt_rev,
                loss_aversion_banner=thread.loss_aversion_banner,
                thread_id=thread.thread_id,
                now_utc=now_utc,
            )

        staged_res, etag = await self.stage_thread_draft(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=thread_id,
            raw_voice_gist=clean_text,
            if_match=if_match,
        )
        return (
            {
                "mode": "AUTHORITATIVE_MANUAL_NOTE",
                "inserted_atom": inserted_atom.model_dump(mode="json"),
                "superseded_atom_ids": superseded_ids,
                "draft": staged_res["draft"],
                "etag": etag,
            },
            etag,
        )

    async def get_attachment_preview_bytes(
        self,
        *,
        tenant_id: str,
        user_id: int,
        vault_file_id: str,
    ) -> tuple[bytes, str, str]:
        """Decrypt Page-1 PDF thumbnail or `visual_crop_png_bytes` strictly from caller's own `vault.db`."""
        keys = self._card_service.resolve_keys(tenant_id, user_id)
        self.vault_session_open_count += 1
        async with self._card_service.open_vault_session(tenant_id, user_id, write=False) as session:
            att_repo = AttachmentAndExtLinkRepo(session, self._cipher, keys, clock=self._clock)
            meta = att_repo.get_attachment(vault_file_id)
            if meta is None:
                raise KeyError(f"Unknown vault_file_id: {vault_file_id}")

            if meta.visual_crop_png_bytes:
                return meta.visual_crop_png_bytes, "image/png", meta.filename

            raw_blob = att_repo.get_attachment_blob(vault_file_id)
            if raw_blob is not None:
                if meta.mime_type == "application/pdf" or meta.filename.lower().endswith(".pdf"):
                    thumb = self._scanner_port.render_pdf_page1_thumbnail(raw_blob)
                    if thumb is not None:
                        return thumb, "image/png", meta.filename
                if meta.mime_type.startswith("image/"):
                    return raw_blob, meta.mime_type, meta.filename

        raise KeyError(f"No previewable bytes stored for vault_file_id: {vault_file_id}")

    # ------------------------------------------------------------------------
    # 2. `PROC-U06`: 3-Tier Admin Console, Zero-Content Ops & Mode B Handover
    # ------------------------------------------------------------------------

    def get_tier1_admin_telemetry(self, tenant_id: str) -> dict[str, Any]:
        """Tier 1 (`Mode A` & `Mode B`): Query ONLY `mo2_tenant_user_telemetry` (`0` vault opens!)."""
        clean_tid = tenant_id.strip()
        with sync_tenant_scope(clean_tid), self._tenant_session_factory(clean_tid) as session:
            self._ensure_tenant_tables(session)
            rows = session.scalars(
                select(TenantUserTelemetryModel)
                .where(TenantUserTelemetryModel.tenant_id == clean_tid)
                .order_by(TenantUserTelemetryModel.user_id.asc())
            ).all()

            policy_row = session.execute(
                select(TenantEscrowAuditModel.privacy_mode)
                .where(
                    TenantEscrowAuditModel.tenant_id == clean_tid,
                    TenantEscrowAuditModel.target_user_id.is_(None),
                )
                .order_by(TenantEscrowAuditModel.created_at_utc.desc())
                .limit(1)
            ).fetchone()

            conn_rows = session.scalars(
                select(TenantConnectorConfigModel)
                .where(TenantConnectorConfigModel.tenant_id == clean_tid)
                .order_by(TenantConnectorConfigModel.provider_key.asc())
            ).all()

            active_privacy_mode = (
                str(policy_row[0])
                if policy_row is not None
                else PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE.value
            )

            users_telemetry: list[dict[str, Any]] = []
            for r in rows:
                try:
                    conn_health = json.loads(r.connector_health_json or "{}")
                except json.JSONDecodeError:
                    conn_health = {}
                users_telemetry.append(
                    {
                        "user_id": int(r.user_id),
                        "oauth_status": str(r.oauth_status),
                        "wa_coex_status": str(r.wa_coex_status),
                        "connector_health": conn_health if isinstance(conn_health, dict) else {},
                        "bootstrap_state": str(r.bootstrap_state),
                        "last_poll_utc": (
                            format_utc_iso(
                                r.last_poll_utc.replace(tzinfo=timezone.utc)
                                if r.last_poll_utc.tzinfo is None
                                else r.last_poll_utc
                            )
                            if r.last_poll_utc is not None
                            else None
                        ),
                        "triaged_7d_count": int(r.triaged_7d_count),
                        "action_queue_count": int(r.action_queue_count),
                        "overdue_count": int(r.overdue_count),
                        "llm_cost_7d_usd": round(float(r.llm_cost_7d_usd), 6),
                        "median_dq1": (
                            round(float(r.median_dq1), 4) if r.median_dq1 is not None else None
                        ),
                        "dpdp_consent_mode": str(r.dpdp_consent_mode),
                    }
                )

            connectors_meta = [
                {
                    "provider_key": str(c.provider_key),
                    "category": str(c.category),
                    "auth_mode": str(c.auth_mode),
                    "sovereignty_mode": str(c.sovereignty_mode),
                    "is_enabled": bool(c.is_enabled),
                }
                for c in conn_rows
            ]

        return {
            "tenant_id": clean_tid,
            "privacy_mode": active_privacy_mode,
            "zero_plaintext_guaranteed": True,
            "vault_files_opened": 0,
            "users_telemetry": users_telemetry,
            "connectors_meta": connectors_meta,
            "totals": {
                "monitored_users": len(users_telemetry),
                "total_action_queue": sum(u["action_queue_count"] for u in users_telemetry),
                "total_overdue": sum(u["overdue_count"] for u in users_telemetry),
                "total_triaged_7d": sum(u["triaged_7d_count"] for u in users_telemetry),
                "total_llm_cost_7d_usd": round(
                    sum(u["llm_cost_7d_usd"] for u in users_telemetry), 6
                ),
            },
        }

    async def execute_tier1_ops_action(
        self,
        *,
        tenant_id: str,
        admin_user_id: int,
        action: AdminOpsAction,
        target_user_id: int,
        phone_e164: str | None = None,
    ) -> dict[str, Any]:
        """Tier-1 Zero-Plaintext Ops (`SEND_REAUTH_LINK` or `RESTART_USER_POLLER`, `0` vault opens)."""
        clean_tid = tenant_id.strip()
        if target_user_id <= 0:
            raise ValueError("target_user_id must be a positive integer.")
        now_utc = self._clock.now_utc()

        if action == AdminOpsAction.SEND_REAUTH_LINK:
            eff_phone = (phone_e164 or "+919999999999").strip()
            magic_url = build_magic_link_url(
                user_id=str(target_user_id),
                phone_number=eff_phone,
                tenant_id=clean_tid,
            )
            wa_msg_id: str | None = None
            if self._whatsapp_port is not None and phone_e164 and phone_e164.strip():
                wa_msg_id = await self._whatsapp_port.send_session_or_template_msg(
                    clean_tid,
                    target_user_id,
                    eff_phone,
                    f"Mail Organizer OAuth Re-Authorization Required: {magic_url}",
                    None,
                    now_utc,
                )
            self._audit().record_event(
                action_type="ADMIN_OPS_SEND_REAUTH_LINK",
                payload_summary={
                    "tenant_id": clean_tid,
                    "target_user_id": target_user_id,
                    "vault_opened": False,
                },
                operator_id=str(admin_user_id),
            )
            return {
                "status": "REAUTH_MAGIC_LINK_ISSUED",
                "action": action.value,
                "target_user_id": target_user_id,
                "magic_link_url": magic_url,
                "wa_msg_id": wa_msg_id,
                "vault_files_opened": 0,
            }

        if action == AdminOpsAction.RESTART_USER_POLLER:
            idem_key = f"ops_restart_poller:{clean_tid}:{target_user_id}:{int(now_utc.timestamp())}"
            job_id = await self._inbound_queue.enqueue_idempotent(
                clean_tid,
                target_user_id,
                QueueJobKind.GMAIL_DELTA,
                idem_key,
                json.dumps({"reason": "ADMIN_RESTART_USER_POLLER", "reset_backoff": True}),
                priority=1,
            )
            self._audit().record_event(
                action_type="ADMIN_OPS_RESTART_USER_POLLER",
                payload_summary={
                    "tenant_id": clean_tid,
                    "target_user_id": target_user_id,
                    "job_id": job_id,
                    "vault_opened": False,
                },
                operator_id=str(admin_user_id),
            )
            return {
                "status": "POLLER_RESTART_ENQUEUED",
                "action": action.value,
                "target_user_id": target_user_id,
                "enqueued_job_id": job_id,
                "job_kind": QueueJobKind.GMAIL_DELTA.value,
                "vault_files_opened": 0,
            }

        raise ValueError(f"Unsupported AdminOpsAction: {action}")

    async def execute_tier2_org_sync(
        self,
        *,
        tenant_id: str,
        admin_user_id: int,
        org_csv: str | None = None,
        holiday_csv: str | None = None,
        connector_config: Mapping[str, Any] | None = None,
        k1_chunks: Sequence[Mapping[str, Any]] | None = None,
        privacy_mode: PrivacyMode | None = None,
        escrow_pub_key_pem: str | None = None,
        dpdp_consent_mode: DpdpConsentMode | None = None,
    ) -> dict[str, Any]:
        """Tier 2 (`Mode A` & `Mode B`): Upsert org roster, holidays, `TenantVault`, `K1` & policy."""
        clean_tid = tenant_id.strip()
        now_utc = self._clock.now_utc()
        summary: dict[str, Any] = {"tenant_id": clean_tid, "status": "SYNCED"}

        if org_csv is not None and org_csv.strip():
            org_rep = await self._org_import_adapter.import_org_csv(clean_tid, org_csv)
            summary["org_directory"] = org_rep.model_dump(mode="json")

        if holiday_csv is not None and holiday_csv.strip():
            hol_rep = await self._org_import_adapter.import_holiday_calendar_csv(
                clean_tid, holiday_csv
            )
            summary["holiday_calendar"] = hol_rep.model_dump(mode="json")

        if connector_config is not None:
            prv = ExternalProviderKey(str(connector_config["provider_key"]).strip())
            auth_m = ConnectorAuthMode(str(connector_config["auth_mode"]).strip())
            if prv in CLOUD_DRIVE_PROVIDERS and auth_m == ConnectorAuthMode.SERVICE_PAT:
                raise ValueError(
                    f"Cloud Drive provider '{prv.value}' strictly requires USER_OAUTH; SERVICE_PAT is forbidden."
                )
            cfg_dto = TenantConnectorConfigDto(
                config_id=str(connector_config.get("config_id") or str(uuid.uuid4())),
                tenant_id=clean_tid,
                provider_key=prv,
                category=ExternalCategory(str(connector_config["category"]).strip()),
                base_url=(
                    str(connector_config["base_url"]).strip()
                    if connector_config.get("base_url")
                    else None
                ),
                auth_mode=auth_m,
                client_id=(
                    str(connector_config["client_id"]).strip()
                    if connector_config.get("client_id")
                    else None
                ),
                client_secret=(
                    str(connector_config["client_secret"]).strip()
                    if connector_config.get("client_secret")
                    else None
                ),
                webhook_secret=(
                    str(connector_config["webhook_secret"]).strip()
                    if connector_config.get("webhook_secret")
                    else None
                ),
                allow_shared_system1=coerce_bool(
                    connector_config.get("allow_shared_system1"), True
                ),
                sovereignty_mode=SovereigntyMode(
                    str(connector_config.get("sovereignty_mode") or SovereigntyMode.PLATFORM_MANAGED.value)
                ),
                sync_policy_json=str(connector_config.get("sync_policy_json") or "{}"),
                is_enabled=coerce_bool(connector_config.get("is_enabled"), True),
            )
            await self._tenant_service.upsert_connector_config(clean_tid, cfg_dto)
            summary["connector_upserted"] = prv.value

        if k1_chunks:
            dtos: list[KnowledgeChunkDto] = []
            for raw_c in k1_chunks:
                dtos.append(
                    KnowledgeChunkDto(
                        chunk_id=str(raw_c.get("chunk_id") or str(uuid.uuid4())),
                        tenant_id=clean_tid,
                        provider_key=ExternalProviderKey(
                            str(raw_c.get("provider_key") or ExternalProviderKey.CONFLUENCE.value)
                        ),
                        external_doc_id=str(raw_c["external_doc_id"]),
                        allowed_depts=tuple(str(d) for d in raw_c.get("allowed_depts", ["*"])),
                        allowed_roles=tuple(str(r) for r in raw_c.get("allowed_roles", ["*"])),
                        is_archived_or_draft=coerce_bool(raw_c.get("is_archived_or_draft"), False),
                        doc_title=str(raw_c["doc_title"]),
                        doc_url=str(raw_c["doc_url"]),
                        chunk_text=str(raw_c["chunk_text"]),
                        embedding_bytes=b"\x00\x00\x80?" * 4,
                        doc_updated_at_utc=(
                            parse_utc_iso(str(raw_c["doc_updated_at_utc"]))
                            if raw_c.get("doc_updated_at_utc")
                            else now_utc
                        ),
                        synced_at_utc=now_utc,
                    )
                )
            await self._tenant_service.upsert_shared_k1_chunks(clean_tid, dtos)
            summary["k1_chunks_upserted"] = len(dtos)

        if privacy_mode is not None:
            eff_pub = escrow_pub_key_pem
            if privacy_mode == PrivacyMode.MODE_B_AUDITED_CONTINUITY_ESCROW and not eff_pub:
                priv_pem, pub_pem = generate_escrow_rsa4096_keypair()
                self._escrow_private_keys[clean_tid] = priv_pem
                self._escrow_public_keys[clean_tid] = pub_pem
                eff_pub = pub_pem
            rec_id = await self._tenant_service.configure_tenant_privacy_policy(
                clean_tid,
                privacy_mode,
                now_utc,
                escrow_pub_key_pem=eff_pub,
                admin_user_id=admin_user_id,
            )
            summary["privacy_policy_record_id"] = rec_id
            summary["privacy_mode"] = privacy_mode.value

        if dpdp_consent_mode is not None:
            with sync_tenant_scope(clean_tid), self._tenant_session_factory(clean_tid) as session:
                self._ensure_tenant_tables(session)
                session.execute(
                    update(TenantUserTelemetryModel)
                    .where(TenantUserTelemetryModel.tenant_id == clean_tid)
                    .values(dpdp_consent_mode=dpdp_consent_mode.value)
                )
            summary["dpdp_consent_mode"] = dpdp_consent_mode.value

        return summary

    async def execute_tier3_continuity_handover(
        self,
        *,
        tenant_id: str,
        admin_user_id: int,
        target_user_id: int,
        backup_assignee_email: str,
        reason_code: str,
        ticket_reference: str,
        requested_scope: str = "WORK",
        dual_control_confirmed: bool = True,
    ) -> dict[str, Any]:
        """Tier 3 (`Mode B` Only): `422` payload -> `403` `Mode A` / `PERSONAL` -> `200` `WORK`-only unwrap + audit."""
        clean_tid = tenant_id.strip()
        now_utc = self._clock.now_utc()

        # Step 1 (HTTP 422): Validate dual-control payload completeness BEFORE Mode A/B check!
        if not dual_control_confirmed:
            raise InvalidHandoverPayloadError(
                "Continuity handover requires explicit dual-control approval confirmation.",
                details={"field": "dual_control_confirmed"},
            )
        req = ContinuityHandoverRequest(
            tenant_id=clean_tid,
            admin_user_id=admin_user_id,
            target_user_id=target_user_id,
            backup_assignee_email=backup_assignee_email.strip(),
            reason_code=reason_code.strip(),
            ticket_reference=ticket_reference.strip(),
        )

        # Step 2 (HTTP 422 on invalid payload, HTTP 403 on Mode A or unauthorized):
        unlocked_work_keys = await self._tenant_service.open_mode_b_handover_lease(req, now_utc)

        # Step 3 (HTTP 403): Explicitly attempting to unwrap DekScope.PERSONAL is ALWAYS forbidden!
        if requested_scope.strip().upper() == DekScope.PERSONAL.value:
            raise PrivacyScopeSealedError(
                "DekScope.PERSONAL is cryptographically sealed and can never be unwrapped under Mode B handover.",
                details={"requested_scope": requested_scope},
            )
        assert unlocked_work_keys.dek_personal is None
        assert unlocked_work_keys.is_break_glass_handover is True

        # Step 4: Resolve target employee email/phone from tenant org directory or vault profile
        target_member = await self._tenant_service.lookup_org_member(
            clean_tid, f"user_{target_user_id}@acme.com"
        )
        if target_member is None:
            with sync_tenant_scope(clean_tid), self._tenant_session_factory(clean_tid) as t_sess:
                self._ensure_tenant_tables(t_sess)
                by_backup = t_sess.scalar(
                    select(TenantOrgDirectoryModel)
                    .where(
                        TenantOrgDirectoryModel.tenant_id == clean_tid,
                        TenantOrgDirectoryModel.backup_email == req.backup_assignee_email.lower(),
                    )
                    .limit(1)
                )
                if by_backup is not None:
                    target_member = await self._tenant_service.lookup_org_member(
                        clean_tid, by_backup.email_norm
                    )
                if target_member is None:
                    prefix_row = t_sess.scalar(
                        select(TenantOrgDirectoryModel)
                        .where(
                            TenantOrgDirectoryModel.tenant_id == clean_tid,
                            TenantOrgDirectoryModel.email_norm.like(f"user%{target_user_id}@%"),
                        )
                        .limit(1)
                    )
                    if prefix_row is not None:
                        target_member = await self._tenant_service.lookup_org_member(
                            clean_tid, prefix_row.email_norm
                        )

        # Step 5: Open target vault with `unlocked_work_keys` (`dek_personal = None`) -> WORK-only!
        self.vault_session_open_count += 1
        vault_self_email: str | None = None
        async with self._card_service.open_vault_session(
            clean_tid, target_user_id, write=True
        ) as session:
            prof_repo = VaultProfileAndConsentRepo(
                session, self._cipher, unlocked_work_keys, clock=self._clock
            )
            for alias_h in prof_repo.get_self_aliases():
                if "@" in alias_h:
                    vault_self_email = alias_h
                    break
            thr_repo = ThreadAndEventRepo(
                session, self._cipher, unlocked_work_keys, clock=self._clock
            )
            cmt_repo = CommitmentAndOccasionRepo(
                session, self._cipher, unlocked_work_keys, clock=self._clock
            )
            contact_repo = ContactAndIdentityRepo(
                session, self._cipher, unlocked_work_keys, clock=self._clock
            )

            backup_contact = contact_repo.upsert_contact(
                handle=req.backup_assignee_email,
                display_name=req.backup_assignee_email.split("@", 1)[0],
                relationship_tier=RelationshipTier.STAFF,
                now_utc=now_utc,
            )
            backup_cid = backup_contact.contact_id if backup_contact is not None else None

            reassigned_count = cmt_repo.reassign_work_commitments(
                new_sponsor_user_id=admin_user_id,
                new_delegate_contact_id=backup_cid,
            )
            work_threads = [
                {
                    "thread_id": t.thread_id,
                    "dek_scope": t.dek_scope.value,
                    "subject": t.subject,
                    "ui_zone": t.ui_zone.value,
                    "workflow_state": t.workflow_state.value,
                }
                for t in thr_repo.list_threads_by_zone(None)
            ]
            work_commitments = [
                c.model_dump(mode="json")
                for c in cmt_repo.list_commitments_by_filter(dek_scope=DekScope.WORK)
            ]

        if target_member is None and vault_self_email:
            target_member = await self._tenant_service.lookup_org_member(
                clean_tid, vault_self_email
            )
        notice_email = (
            target_member.email_norm
            if target_member is not None
            else (vault_self_email or f"user{target_user_id}@tenant.local")
        )
        notice_subject = f"[Security Transparency Notice] Continuity Handover Ticket {req.ticket_reference}"
        notice_body = (
            f"An audited Mode B WORK-only continuity handover (Ticket: {req.ticket_reference}, "
            f"Reason: {req.reason_code}) was initiated by operator {admin_user_id} to "
            f"{req.backup_assignee_email}. Your PERSONAL compartment remains cryptographically sealed."
        )
        if self._mail_port is not None:
            await self._mail_port.send_mime_message(
                clean_tid,
                target_user_id,
                f"break_glass_notice:{req.ticket_reference}",
                (notice_email,),
                (),
                notice_subject,
                notice_body,
            )
        if self._whatsapp_port is not None and target_member and target_member.phone_e164:
            await self._whatsapp_port.send_session_or_template_msg(
                clean_tid,
                target_user_id,
                target_member.phone_e164,
                notice_body,
                None,
                now_utc,
            )
        self.transparency_notices_log.append(
            {
                "tenant_id": clean_tid,
                "target_user_id": target_user_id,
                "ticket_reference": req.ticket_reference,
                "employee_notified_utc": format_utc_iso(now_utc),
            }
        )

        escrow_records = await self._tenant_service.list_escrow_audit_records(
            clean_tid, target_user_id=target_user_id
        )
        latest_hash = (
            str(escrow_records[-1]["audit_chain_sha256"]) if escrow_records else ""
        )

        return {
            "status": "HANDOVER_ACTIVE",
            "audit_event_type": BreakGlassAuditEventType,
            "audit_chain_sha256": latest_hash,
            "tenant_id": clean_tid,
            "target_user_id": target_user_id,
            "backup_assignee_email": req.backup_assignee_email.lower(),
            "ticket_reference": req.ticket_reference,
            "unwrapped_scope": DekScope.WORK.value,
            "personal_scope_sealed": True,
            "employee_notified_utc": format_utc_iso(now_utc),
            "lease_expires_utc": (
                format_utc_iso(unlocked_work_keys.lease_expires_utc)
                if unlocked_work_keys.lease_expires_utc is not None
                else None
            ),
            "reassigned_work_commitments": reassigned_count,
            "work_threads": work_threads,
            "work_commitments": work_commitments,
        }

    async def capture_workspace_meeting(
        self,
        *,
        tenant_id: str,
        user_id: int,
        subject: str,
        transcript_text: str = "",
        counterparty_handle: str = "",
        speaker_name: str = "",
        occurred_at_utc: str = "",
        audio_buffer: bytearray | None = None,
        mime_type: str = "audio/webm",
        all_parties_consented: bool = False,
        thread_id: str | None = None,
    ) -> dict[str, Any]:
        """Accept Day-1 workspace meeting audio (RAM-zeroed) or transcript + DPDP consent."""
        clean_tid = tenant_id.strip()
        clean_subject = subject.strip() or "Captured Meeting Notes"
        clean_transcript = transcript_text.strip()
        clean_counterparty = counterparty_handle.strip()
        clean_speaker = speaker_name.strip()
        now_utc = self._clock.now_utc()
        eff_occurred = occurred_at_utc.strip() or now_utc.isoformat()

        max_audio_bytes = 25 * 1024 * 1024
        if audio_buffer is not None and len(audio_buffer) > max_audio_bytes:
            zero_ram_audio_buffer(audio_buffer)
            raise ValueError("Uploaded meeting audio exceeds 25 MB limit.")

        try:
            content_seed = (
                bytes(audio_buffer)
                if audio_buffer is not None and len(audio_buffer) > 0
                else f"{clean_subject}|{clean_counterparty}|{clean_transcript}|{eff_occurred}".encode("utf-8")
            )
            proof_sha256 = hashlib.sha256(content_seed).hexdigest()
            ext_ref_id = f"ws_meeting:{proof_sha256[:24]}"

            consent_env = ConsentProofEnvelope(
                channel=ChannelKind.MEETING_AUDIO,
                external_ref_id=ext_ref_id,
                policy_mode=DpdpConsentMode.ALL_PARTY_CONSENT,
                all_parties_consented=bool(all_parties_consented),
                proof_payload_sha256=proof_sha256,
                recorded_at_utc=now_utc,
            )

            keys = self._card_service.resolve_keys(clean_tid, user_id)
            if not consent_env.all_parties_consented:
                async with self._card_service.open_vault_session(
                    clean_tid, user_id, write=True
                ) as session:
                    ext_hmac = self._cipher.blind_hmac(ext_ref_id, keys.k_hmac)
                    session.add(
                        ConsentAuditModel(
                            audit_id=str(uuid.uuid4()),
                            channel=ChannelKind.MEETING_AUDIO.value,
                            external_ref_hmac=ext_hmac,
                            policy_mode=DpdpConsentMode.ALL_PARTY_CONSENT.value,
                            consent_granted=0,
                            proof_sha256=proof_sha256[:64].ljust(64, "0"),
                            recorded_at_utc=format_utc_iso(now_utc),
                        )
                    )
                    session.flush()
                raise ConsentRequiredError(
                    "DPDP all-party consent attestation is required before meeting ingestion."
                )

            enforce_dpdp_consent(consent_env)

            if not clean_transcript and (audio_buffer is None or len(audio_buffer) == 0):
                raise ValueError(
                    "Provide meeting transcript text or an audio recording to capture."
                )

            async with self._card_service.open_vault_session(
                clean_tid, user_id, write=True
            ) as session:
                prof_repo = VaultProfileAndConsentRepo(
                    session, self._cipher, keys, clock=self._clock
                )
                prof_repo.record_consent_audit(consent_env)

            if audio_buffer is not None and len(audio_buffer) > 0:
                tr_res = await self._audio_port.transcribe_and_zero_ram_buffer(
                    audio_buffer,
                    mime_type.strip() or "audio/webm",
                    consent_env,
                )
                transcribed = tr_res.transcript_text.strip()
                if transcribed:
                    clean_transcript = (
                        f"{clean_transcript}\n{transcribed}".strip()
                        if clean_transcript
                        else transcribed
                    )

            job_payload_dict: dict[str, Any] = {
                "tenant_id": clean_tid,
                "user_id": user_id,
                "provider": "workspace_capture",
                "channel": ChannelKind.MEETING_AUDIO.value,
                "external_ref_id": ext_ref_id,
                "subject": clean_subject,
                "occurred_at_utc": eff_occurred,
                "transcript_text": clean_transcript,
                "consent_proof_sha256": proof_sha256,
            }
            if clean_speaker:
                job_payload_dict["speaker_name"] = clean_speaker
            if clean_counterparty:
                job_payload_dict["counterparty_handle"] = clean_counterparty
            if thread_id and thread_id.strip():
                job_payload_dict["thread_id"] = thread_id.strip()

            job_id = await self._inbound_queue.enqueue_idempotent(
                tenant_id=clean_tid,
                user_id=user_id,
                job_kind=QueueJobKind.MEETING_TRANSCRIPT,
                idempotency_key=f"{QueueJobKind.MEETING_TRANSCRIPT.value}|{clean_tid}|{ext_ref_id}",
                payload_json=json.dumps(job_payload_dict, separators=(",", ":")),
                priority=3,
            )
            return {
                "status": "ACCEPTED",
                "provider": "workspace_capture",
                "job_id": job_id,
                "job_kind": QueueJobKind.MEETING_TRANSCRIPT.value,
                "external_ref_id": ext_ref_id,
                "ram_buffer_zeroed": True,
            }
        finally:
            if audio_buffer is not None:
                zero_ram_audio_buffer(audio_buffer)


# ============================================================================
# FastAPI Router Factory (`PROC-U05` & `PROC-U06`)
# ============================================================================


def create_desktop_and_admin_router(
    service: DesktopAndAdminSurfaceService | None = None,
) -> APIRouter:
    """Create the FastAPI `APIRouter` for `/admin/apps/mail-organizer/*` & `/api/threads/*`."""
    svc = service if service is not None else DesktopAndAdminSurfaceService()
    templates = build_mail_organizer_templates()
    router = APIRouter(tags=["mail_desktop_and_admin"])
    router.state_service = svc  # type: ignore[attr-defined]

    async def _render_partial_html(
        request: Request,
        *,
        tid: str,
        uid: int,
        thread_id: str | None,
        skip_column1_zones: bool,
        flash_message: str = "",
        error_code: str = "",
        error_message: str = "",
        http_status: int = 200,
    ) -> Response:
        ws_state = await svc.render_desktop_workspace(
            tenant_id=tid,
            user_id=uid,
            selected_zone=None,
            selected_thread_id=thread_id,
            skip_column1_zones=skip_column1_zones,
        )
        csrf_tok = request.cookies.get("csrf_token") or generate_csrf_token()
        etag_val = str(ws_state["etag"])
        html_resp: Response = templates.TemplateResponse(
            request,
            "desktop_workspace.html",
            context={
                **ws_state,
                "csrf_token": csrf_tok,
                "admin_app_prefix": ADMIN_APP_PREFIX,
                "flash_message": flash_message,
                "error_code": error_code,
                "error_message": error_message,
            },
            status_code=http_status,
            headers={"ETag": etag_val},
        )
        html_resp.set_cookie("csrf_token", csrf_tok, httponly=False, samesite="lax")
        return html_resp

    # ── 1. Desktop 4-Pane Workspace (`GET /admin/apps/mail-organizer/workspace`) ──
    @router.get(f"{ADMIN_APP_PREFIX}/workspace", response_class=HTMLResponse)
    async def get_desktop_workspace(
        request: Request,
        zone: str | None = None,
        thread_id: str | None = None,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:inbox:read")),
    ) -> Response:
        tid = resolve_effective_tenant_id(request, ctx)
        uid = resolve_principal_user_id(ctx)
        sel_zone = UiZone(zone.strip().upper()) if zone and zone.strip() else None
        skip_col1 = _is_partial_panes_request(request) and bool(thread_id and thread_id.strip())

        try:
            ws_state = await svc.render_desktop_workspace(
                tenant_id=tid,
                user_id=uid,
                selected_zone=sel_zone,
                selected_thread_id=thread_id,
                skip_column1_zones=skip_col1,
            )
        except MailOrganizerError as exc:
            return mail_error_to_json_response(exc)

        csrf_tok = request.cookies.get("csrf_token") or generate_csrf_token()
        etag = str(ws_state["etag"])

        if "application/json" in (request.headers.get("accept") or "").lower():
            active_raw = ws_state["active_state"]
            serializable_active = (
                {
                    "card": active_raw["card"].model_dump(mode="json"),
                    "subject": active_raw["subject"],
                    "card_summary": active_raw["card_summary"],
                    "etag": active_raw["etag"],
                    "has_amount_mismatch_hold": active_raw["has_amount_mismatch_hold"],
                    "missing_promised_attachment": active_raw["missing_promised_attachment"],
                    "superseded_by_external_send": active_raw["superseded_by_external_send"],
                }
                if active_raw is not None
                else None
            )
            resp = JSONResponse(
                status_code=200,
                content={
                    **{k: v for k, v in ws_state.items() if k != "active_state"},
                    "active_state": serializable_active,
                },
                headers={"ETag": etag},
            )
            resp.set_cookie("csrf_token", csrf_tok, httponly=False, samesite="lax")
            return resp

        html_resp: Response = templates.TemplateResponse(
            request,
            "desktop_workspace.html",
            context={
                **ws_state,
                "csrf_token": csrf_tok,
                "admin_app_prefix": ADMIN_APP_PREFIX,
                "flash_message": request.query_params.get("flash") or "",
                "error_code": request.query_params.get("error_code") or "",
                "error_message": request.query_params.get("error_msg") or "",
            },
            headers={"ETag": etag},
        )
        html_resp.set_cookie("csrf_token", csrf_tok, httponly=False, samesite="lax")
        return html_resp

    # ── 1a. Non-Blocking Background Synthesis API (`/api/threads/{thread_id}/synthesize` + prefixed) ──
    @router.post("/api/threads/{thread_id}/synthesize")
    @router.post(f"{ADMIN_APP_PREFIX}/api/threads/{{thread_id}}/synthesize")
    async def post_synthesize_thread(
        thread_id: str,
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:inbox:read")),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)
            synthesized = await svc.synthesize_thread_on_demand(
                tenant_id=tid,
                user_id=uid,
                thread_id=thread_id,
            )
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=tid,
                    uid=uid,
                    thread_id=thread_id,
                    skip_column1_zones=True,
                    flash_message="SYNTHESIZED" if synthesized else "",
                )
            return JSONResponse(
                status_code=200,
                content={"thread_id": thread_id, "synthesized": synthesized},
            )
        except MailOrganizerError as exc:
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=resolve_effective_tenant_id(request, ctx),
                    uid=resolve_principal_user_id(ctx),
                    thread_id=thread_id,
                    skip_column1_zones=True,
                    error_code=exc.error_code,
                    error_message=str(exc),
                )
            return mail_error_to_json_response(exc)

    # ── 1b. Revocation Choices Update (`/api/threads/{thread_id}/revocations` + prefixed) ──
    @router.post("/api/threads/{thread_id}/revocations")
    @router.post(f"{ADMIN_APP_PREFIX}/api/threads/{{thread_id}}/revocations")
    async def post_update_revocations(
        thread_id: str,
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:draft:stage")),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)
            keep_ids = frozenset(
                k.removeprefix("revocation_keep_")
                for k, v in payload.items()
                if k.startswith("revocation_keep_") and coerce_bool(v, False)
            )
            res = await svc.update_revocation_choices(
                tenant_id=tid,
                user_id=uid,
                thread_id=thread_id,
                keep_ids=keep_ids,
            )
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=tid,
                    uid=uid,
                    thread_id=thread_id,
                    skip_column1_zones=True,
                    flash_message="REVOCATIONS_UPDATED",
                )
            if prefers_html_redirect(request):
                return _build_prg_redirect(
                    f"{ADMIN_APP_PREFIX}/workspace",
                    thread_id=thread_id,
                    flash="REVOCATIONS_UPDATED",
                )
            return JSONResponse(status_code=200, content=res)
        except MailOrganizerError as exc:
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=resolve_effective_tenant_id(request, ctx),
                    uid=resolve_principal_user_id(ctx),
                    thread_id=thread_id,
                    skip_column1_zones=True,
                    error_code=exc.error_code,
                    error_message=str(exc),
                )
            if prefers_html_redirect(request):
                return _build_prg_redirect(
                    f"{ADMIN_APP_PREFIX}/workspace",
                    thread_id=thread_id,
                    error_code=exc.error_code,
                    error_msg=str(exc),
                )
            return mail_error_to_json_response(exc)
        except KeyError as exc:
            return JSONResponse(
                status_code=404,
                content={"error_code": "THREAD_NOT_FOUND", "message": str(exc)},
            )

    # ── 2. Thread Stage API (`/api/threads/{thread_id}/stage` + prefixed) ──
    @router.post("/api/threads/{thread_id}/stage")
    @router.post(f"{ADMIN_APP_PREFIX}/api/threads/{{thread_id}}/stage")
    async def post_stage_thread_draft(
        thread_id: str,
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:draft:stage")),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)

            raw_pills = payload.get("pills")
            parsed_pills = (
                tuple(VoiceGistPill.model_validate(p) for p in raw_pills)
                if isinstance(raw_pills, list)
                else None
            )
            raw_to = payload.get("to_handles")
            to_seq: tuple[str, ...] | None
            if isinstance(raw_to, list):
                to_seq = tuple(str(h) for h in raw_to if str(h).strip())
            elif isinstance(raw_to, str) and raw_to.strip():
                to_seq = tuple(str(h).strip() for h in raw_to.split(",") if str(h).strip())
            else:
                to_seq = None
            raw_cc = payload.get("cc_handles")
            cc_seq: tuple[str, ...] | None
            if isinstance(raw_cc, list):
                cc_seq = tuple(str(h) for h in raw_cc if str(h).strip())
            elif isinstance(raw_cc, str):
                cc_seq = tuple(str(h).strip() for h in raw_cc.split(",") if str(h).strip())
            else:
                cc_seq = None
            raw_att = payload.get("attached_vault_ids")
            att_seq = (
                tuple(str(a) for a in raw_att)
                if isinstance(raw_att, list)
                else None
            )
            exp_ver_raw = payload.get("expected_draft_version")
            exp_ver = (
                int(exp_ver_raw)
                if exp_ver_raw is not None and str(exp_ver_raw) != ""
                else None
            )
            reply_all_opt: bool | None = (
                coerce_bool(payload["reply_all"], False)
                if "reply_all" in payload
                and payload["reply_all"] is not None
                and str(payload["reply_all"]).strip() != ""
                else None
            )
            rem_rcpt = (
                str(payload["remove_recipient_handle"]).strip()
                if payload.get("remove_recipient_handle")
                and str(payload["remove_recipient_handle"]).strip()
                else None
            )
            rcpt_only = coerce_bool(payload.get("recipient_only_update"), False)

            out, etag = await svc.stage_thread_draft(
                tenant_id=tid,
                user_id=uid,
                thread_id=thread_id,
                raw_voice_gist=str(payload.get("raw_voice_gist") or ""),
                pills=parsed_pills,
                to_handles=to_seq,
                cc_handles=cc_seq,
                reply_all=reply_all_opt,
                remove_recipient_handle=rem_rcpt,
                recipient_only_update=rcpt_only,
                attached_vault_ids=att_seq,
                expected_draft_version=exp_ver,
                if_match=request.headers.get("If-Match"),
            )
            if _is_partial_panes_request(request):
                st_val = str(out.get("draft", {}).get("status") or "STAGED")
                return await _render_partial_html(
                    request,
                    tid=tid,
                    uid=uid,
                    thread_id=thread_id,
                    skip_column1_zones=True,
                    flash_message=st_val,
                )
            if prefers_html_redirect(request):
                st_val = str(out.get("draft", {}).get("status") or "STAGED")
                return _build_prg_redirect(
                    f"{ADMIN_APP_PREFIX}/workspace",
                    thread_id=thread_id,
                    flash=st_val,
                )
            return JSONResponse(status_code=200, content=out, headers={"ETag": etag})
        except MailOrganizerError as exc:
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=resolve_effective_tenant_id(request, ctx),
                    uid=resolve_principal_user_id(ctx),
                    thread_id=thread_id,
                    skip_column1_zones=True,
                    error_code=exc.error_code,
                    error_message=str(exc),
                )
            if prefers_html_redirect(request):
                return _build_prg_redirect(
                    f"{ADMIN_APP_PREFIX}/workspace",
                    thread_id=thread_id,
                    error_code=exc.error_code,
                    error_msg=str(exc),
                )
            return mail_error_to_json_response(exc)
        except KeyError as exc:
            return JSONResponse(
                status_code=404,
                content={"error_code": "THREAD_NOT_FOUND", "message": str(exc)},
            )

    # ── 3. Thread Approve API (`/api/threads/{thread_id}/approve` + prefixed) ──
    @router.post("/api/threads/{thread_id}/approve")
    @router.post(f"{ADMIN_APP_PREFIX}/api/threads/{{thread_id}}/approve")
    async def post_approve_thread_draft(
        thread_id: str,
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:draft:send")),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)

            draft_id = str(payload.get("draft_id") or "").strip()
            exp_ver = int(payload.get("expected_draft_version", 0))
            dispatch_mode = DraftDispatchMode(
                str(payload.get("dispatch_mode") or DraftDispatchMode.SEND_30S_UNDO.value).strip()
            )
            link_action = UnsharedLinkAction(
                str(
                    payload.get("unshared_link_action")
                    or UnsharedLinkAction.BLOCK_AWAITING_CHOICE.value
                ).strip()
            )
            if_match = request.headers.get("If-Match") or (
                str(payload["etag"]).strip()
                if "etag" in payload and str(payload["etag"]).strip()
                else None
            )

            outcome, etag = await svc.approve_thread_draft(
                tenant_id=tid,
                user_id=uid,
                thread_id=thread_id,
                draft_id=draft_id,
                expected_draft_version=exp_ver,
                dispatch_mode=dispatch_mode,
                unshared_link_action=link_action,
                exclude_unshared_links=coerce_bool(payload.get("exclude_unshared_links"), False),
                reply_all=coerce_bool(payload.get("reply_all"), False),
                acknowledge_amount_mismatch=coerce_bool(
                    payload.get("acknowledge_amount_mismatch"), False
                ),
                acknowledge_mixed_domain=coerce_bool(
                    payload.get("acknowledge_mixed_domain"), False
                ),
                edited_owner_body=(
                    str(payload["edited_owner_body"])
                    if "edited_owner_body" in payload and payload["edited_owner_body"] is not None
                    else None
                ),
                if_match=if_match,
            )
            http_code = int(outcome.get("http_status", 200))
            if _is_partial_panes_request(request):
                if http_code >= 400:
                    return await _render_partial_html(
                        request,
                        tid=tid,
                        uid=uid,
                        thread_id=thread_id,
                        skip_column1_zones=True,
                        error_code=str(outcome.get("error_code") or "APPROVE_BLOCKED"),
                        error_message=str(outcome.get("message") or ""),
                    )
                return await _render_partial_html(
                    request,
                    tid=tid,
                    uid=uid,
                    thread_id=thread_id,
                    skip_column1_zones=False,
                    flash_message=str(outcome.get("status") or "APPROVED"),
                )
            if prefers_html_redirect(request):
                if http_code >= 400:
                    return _build_prg_redirect(
                        f"{ADMIN_APP_PREFIX}/workspace",
                        thread_id=thread_id,
                        error_code=str(outcome.get("error_code") or "APPROVE_BLOCKED"),
                        error_msg=str(outcome.get("message") or ""),
                    )
                return _build_prg_redirect(
                    f"{ADMIN_APP_PREFIX}/workspace",
                    thread_id=thread_id,
                    flash=str(outcome.get("status") or "APPROVED"),
                )
            return JSONResponse(status_code=http_code, content=outcome, headers={"ETag": etag})
        except MailOrganizerError as exc:
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=resolve_effective_tenant_id(request, ctx),
                    uid=resolve_principal_user_id(ctx),
                    thread_id=thread_id,
                    skip_column1_zones=True,
                    error_code=exc.error_code,
                    error_message=str(exc),
                )
            if prefers_html_redirect(request):
                return _build_prg_redirect(
                    f"{ADMIN_APP_PREFIX}/workspace",
                    thread_id=thread_id,
                    error_code=exc.error_code,
                    error_msg=str(exc),
                )
            return mail_error_to_json_response(exc)
        except KeyError as exc:
            return JSONResponse(
                status_code=404,
                content={"error_code": "THREAD_NOT_FOUND", "message": str(exc)},
            )
        except ValueError as exc:
            return JSONResponse(
                status_code=422,
                content={"error_code": "VALIDATION_ERROR", "http_status": 422, "message": str(exc)},
            )

    # ── 4. Thread Undo API (`/api/threads/{thread_id}/undo` + prefixed) ──
    @router.post("/api/threads/{thread_id}/undo")
    @router.post(f"{ADMIN_APP_PREFIX}/api/threads/{{thread_id}}/undo")
    async def post_undo_thread_draft(
        thread_id: str,
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:draft:send")),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)

            draft_id = (
                str(payload["draft_id"]).strip()
                if "draft_id" in payload and str(payload["draft_id"]).strip()
                else None
            )
            exp_ver_raw = payload.get("expected_draft_version")
            exp_ver = (
                int(exp_ver_raw)
                if exp_ver_raw is not None and str(exp_ver_raw) != ""
                else None
            )
            out, etag = await svc.undo_thread_draft(
                tenant_id=tid,
                user_id=uid,
                thread_id=thread_id,
                draft_id=draft_id,
                expected_draft_version=exp_ver,
            )
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=tid,
                    uid=uid,
                    thread_id=thread_id,
                    skip_column1_zones=False,
                    flash_message="UNDO_RESTORED",
                )
            if prefers_html_redirect(request):
                return _build_prg_redirect(
                    f"{ADMIN_APP_PREFIX}/workspace",
                    thread_id=thread_id,
                    flash="UNDO_RESTORED",
                )
            return JSONResponse(status_code=200, content=out, headers={"ETag": etag})
        except MailOrganizerError as exc:
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=resolve_effective_tenant_id(request, ctx),
                    uid=resolve_principal_user_id(ctx),
                    thread_id=thread_id,
                    skip_column1_zones=True,
                    error_code=exc.error_code,
                    error_message=str(exc),
                )
            if prefers_html_redirect(request):
                return _build_prg_redirect(
                    f"{ADMIN_APP_PREFIX}/workspace",
                    thread_id=thread_id,
                    error_code=exc.error_code,
                    error_msg=str(exc),
                )
            return mail_error_to_json_response(exc)

    # ── 4b. Thread Manual Resolve / Close API (`/api/threads/{thread_id}/resolve` + prefixed) ──
    @router.post("/api/threads/{thread_id}/resolve")
    @router.post(f"{ADMIN_APP_PREFIX}/api/threads/{{thread_id}}/resolve")
    async def post_resolve_thread(
        thread_id: str,
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:draft:send")),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)
            out = await svc.resolve_thread_manually(
                tenant_id=tid,
                user_id=uid,
                thread_id=thread_id,
            )
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=tid,
                    uid=uid,
                    thread_id=thread_id,
                    skip_column1_zones=False,
                    flash_message="RESOLVED",
                )
            if prefers_html_redirect(request):
                return _build_prg_redirect(
                    f"{ADMIN_APP_PREFIX}/workspace",
                    thread_id=thread_id,
                    flash="RESOLVED",
                )
            return JSONResponse(status_code=200, content=out)
        except MailOrganizerError as exc:
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=resolve_effective_tenant_id(request, ctx),
                    uid=resolve_principal_user_id(ctx),
                    thread_id=thread_id,
                    skip_column1_zones=True,
                    error_code=exc.error_code,
                    error_message=str(exc),
                )
            if prefers_html_redirect(request):
                return _build_prg_redirect(
                    f"{ADMIN_APP_PREFIX}/workspace",
                    thread_id=thread_id,
                    error_code=exc.error_code,
                    error_msg=str(exc),
                )
            return mail_error_to_json_response(exc)
        except KeyError as exc:
            return JSONResponse(
                status_code=404,
                content={"error_code": "THREAD_NOT_FOUND", "message": str(exc)},
            )

    @router.post("/api/threads/{thread_id}/done")
    @router.post(f"{ADMIN_APP_PREFIX}/api/threads/{{thread_id}}/done")
    async def post_done_thread(
        thread_id: str,
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:draft:send")),
    ) -> Response:
        return await post_resolve_thread(thread_id, request, ctx)

    @router.post("/api/threads/{thread_id}/snooze")
    @router.post(f"{ADMIN_APP_PREFIX}/api/threads/{{thread_id}}/snooze")
    async def post_snooze_thread(
        thread_id: str,
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:draft:stage")),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)
            raw_p = str(payload.get("preset") or payload.get("snooze_preset") or SnoozePreset.TOMORROW_0900.value).strip().upper()
            out = await svc.perform_desktop_thread_action(
                tenant_id=tid,
                user_id=uid,
                thread_id=thread_id,
                action=OwnerActionKind.SNOOZE,
                snooze_preset=SnoozePreset(raw_p),
            )
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=tid,
                    uid=uid,
                    thread_id=thread_id,
                    skip_column1_zones=False,
                    flash_message="SNOOZED",
                )
            if prefers_html_redirect(request):
                return _build_prg_redirect(f"{ADMIN_APP_PREFIX}/workspace", thread_id=thread_id, flash="SNOOZED")
            return JSONResponse(status_code=200, content=out)
        except MailOrganizerError as exc:
            return mail_error_to_json_response(exc)
        except ValueError as exc:
            return JSONResponse(status_code=422, content={"error_code": "VALIDATION_ERROR", "message": str(exc)})

    @router.post("/api/threads/{thread_id}/not-needed")
    @router.post(f"{ADMIN_APP_PREFIX}/api/threads/{{thread_id}}/not-needed")
    async def post_not_needed_thread(
        thread_id: str,
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:draft:stage")),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)
            out = await svc.perform_desktop_thread_action(
                tenant_id=tid,
                user_id=uid,
                thread_id=thread_id,
                action=OwnerActionKind.NOT_NEEDED,
            )
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=tid,
                    uid=uid,
                    thread_id=thread_id,
                    skip_column1_zones=False,
                    flash_message="NOT_NEEDED",
                )
            if prefers_html_redirect(request):
                return _build_prg_redirect(f"{ADMIN_APP_PREFIX}/workspace", thread_id=thread_id, flash="NOT_NEEDED")
            return JSONResponse(status_code=200, content=out)
        except MailOrganizerError as exc:
            return mail_error_to_json_response(exc)

    @router.post("/api/threads/{thread_id}/reopen")
    @router.post(f"{ADMIN_APP_PREFIX}/api/threads/{{thread_id}}/reopen")
    async def post_reopen_thread(
        thread_id: str,
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:draft:stage")),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)
            out = await svc.perform_desktop_thread_action(
                tenant_id=tid,
                user_id=uid,
                thread_id=thread_id,
                action=OwnerActionKind.THIS_NEEDED_ME,
            )
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=tid,
                    uid=uid,
                    thread_id=thread_id,
                    skip_column1_zones=False,
                    flash_message="REOPENED",
                )
            if prefers_html_redirect(request):
                return _build_prg_redirect(f"{ADMIN_APP_PREFIX}/workspace", thread_id=thread_id, flash="REOPENED")
            return JSONResponse(status_code=200, content=out)
        except MailOrganizerError as exc:
            return mail_error_to_json_response(exc)

    @router.post("/api/threads/{thread_id}/relook")
    @router.post(f"{ADMIN_APP_PREFIX}/api/threads/{{thread_id}}/relook")
    async def post_relook_thread(
        thread_id: str,
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:draft:stage")),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)
            out = await svc.relook_desktop_thread(
                tenant_id=tid,
                user_id=uid,
                thread_id=thread_id,
            )
            added = int(out.get("synced_messages_added") or 0)
            flash_code = f"RELOOK_SYNCED_{added}"
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=tid,
                    uid=uid,
                    thread_id=thread_id,
                    skip_column1_zones=False,
                    flash_message=flash_code,
                )
            if prefers_html_redirect(request):
                return _build_prg_redirect(f"{ADMIN_APP_PREFIX}/workspace", thread_id=thread_id, flash=flash_code)
            return JSONResponse(status_code=200, content=out)
        except MailOrganizerError as exc:
            return mail_error_to_json_response(exc)

    @router.post("/api/threads/{thread_id}/open-source")
    @router.post(f"{ADMIN_APP_PREFIX}/api/threads/{{thread_id}}/open-source")
    async def post_open_source_thread(
        thread_id: str,
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:inbox:read")),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)
            out = await svc.perform_desktop_thread_action(
                tenant_id=tid,
                user_id=uid,
                thread_id=thread_id,
                action=OwnerActionKind.OPEN_SOURCE,
            )
            if prefers_html_redirect(request):
                return RedirectResponse(url=str(out["source_url"]), status_code=303)
            return JSONResponse(status_code=200, content=out)
        except MailOrganizerError as exc:
            return mail_error_to_json_response(exc)

    # ── 5. Thread 1-Tap Export API (`/api/threads/{thread_id}/export` + prefixed) ──
    @router.post("/api/threads/{thread_id}/export")
    @router.post(f"{ADMIN_APP_PREFIX}/api/threads/{{thread_id}}/export")
    async def post_export_thread_item(
        thread_id: str,
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:connectors:write")),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)

            provider = ExternalProviderKey(
                str(payload.get("provider") or ExternalProviderKey.JIRA.value).strip().lower()
            )
            tier_raw = payload.get("relationship_tier")
            rel_tier = (
                RelationshipTier(str(tier_raw).strip().upper())
                if tier_raw is not None and str(tier_raw).strip()
                else None
            )
            res = await svc.export_thread_work_item(
                tenant_id=tid,
                user_id=uid,
                thread_id=thread_id,
                provider=provider,
                target_key=str(payload.get("target_key") or payload.get("deal_id") or "PROJ"),
                title=str(payload.get("title") or ""),
                note_text=str(payload.get("note_text") or payload.get("body") or ""),
                commitment_id=(
                    str(payload["commitment_id"]).strip()
                    if payload.get("commitment_id")
                    else None
                ),
                relationship_tier=rel_tier,
            )
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=tid,
                    uid=uid,
                    thread_id=thread_id,
                    skip_column1_zones=True,
                    flash_message=str(res.get("status") or "EXPORTED"),
                )
            if prefers_html_redirect(request):
                return _build_prg_redirect(
                    f"{ADMIN_APP_PREFIX}/workspace",
                    thread_id=thread_id,
                    flash=str(res.get("status") or "EXPORTED"),
                )
            return JSONResponse(status_code=200, content=res)
        except MailOrganizerError as exc:
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=resolve_effective_tenant_id(request, ctx),
                    uid=resolve_principal_user_id(ctx),
                    thread_id=thread_id,
                    skip_column1_zones=True,
                    error_code=exc.error_code,
                    error_message=str(exc),
                )
            if prefers_html_redirect(request):
                return _build_prg_redirect(
                    f"{ADMIN_APP_PREFIX}/workspace",
                    thread_id=thread_id,
                    error_code=exc.error_code,
                    error_msg=str(exc),
                )
            return mail_error_to_json_response(exc)
        except KeyError as exc:
            return JSONResponse(
                status_code=404,
                content={"error_code": "THREAD_NOT_FOUND", "message": str(exc)},
            )
        except ValueError as exc:
            return JSONResponse(
                status_code=422,
                content={"error_code": "VALIDATION_ERROR", "http_status": 422, "message": str(exc)},
            )

    # ── 6. Thread Clue Injection / Archive Relook API ──
    @router.post("/api/threads/{thread_id}/relook-or-inject")
    @router.post(f"{ADMIN_APP_PREFIX}/api/threads/{{thread_id}}/relook-or-inject")
    async def post_relook_or_inject_clue(
        thread_id: str,
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:draft:stage")),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)

            res, etag = await svc.relook_or_inject_clue(
                tenant_id=tid,
                user_id=uid,
                thread_id=thread_id,
                mode=str(payload.get("mode") or "AUTHORITATIVE_MANUAL_NOTE"),
                query_or_note=str(
                    payload.get("query_or_note")
                    or payload.get("note_text")
                    or payload.get("query")
                    or ""
                ),
                entity_slot_key=str(payload.get("entity_slot_key") or "manual_context_note"),
                if_match=request.headers.get("If-Match"),
            )
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=tid,
                    uid=uid,
                    thread_id=thread_id,
                    skip_column1_zones=True,
                    flash_message=str(res.get("mode") or "CLUE_INJECTED"),
                )
            if prefers_html_redirect(request):
                return _build_prg_redirect(
                    f"{ADMIN_APP_PREFIX}/workspace",
                    thread_id=thread_id,
                    flash=str(res.get("mode") or "CLUE_INJECTED"),
                )
            return JSONResponse(status_code=200, content=res, headers={"ETag": etag})
        except MailOrganizerError as exc:
            if _is_partial_panes_request(request):
                return await _render_partial_html(
                    request,
                    tid=resolve_effective_tenant_id(request, ctx),
                    uid=resolve_principal_user_id(ctx),
                    thread_id=thread_id,
                    skip_column1_zones=True,
                    error_code=exc.error_code,
                    error_message=str(exc),
                )
            if prefers_html_redirect(request):
                return _build_prg_redirect(
                    f"{ADMIN_APP_PREFIX}/workspace",
                    thread_id=thread_id,
                    error_code=exc.error_code,
                    error_msg=str(exc),
                )
            return mail_error_to_json_response(exc)
        except KeyError as exc:
            return JSONResponse(
                status_code=404,
                content={"error_code": "THREAD_NOT_FOUND", "message": str(exc)},
            )
        except ValueError as exc:
            if prefers_html_redirect(request):
                return _build_prg_redirect(
                    f"{ADMIN_APP_PREFIX}/workspace",
                    thread_id=thread_id,
                    error_code="VALIDATION_ERROR",
                    error_msg=str(exc),
                )
            return JSONResponse(
                status_code=422,
                content={"error_code": "VALIDATION_ERROR", "http_status": 422, "message": str(exc)},
            )

    # ── 7. Attachment Page-1 Thumbnail / Visual Crop Preview ──
    @router.get("/api/attachments/{vault_file_id}/preview")
    @router.get(f"{ADMIN_APP_PREFIX}/api/attachments/{{vault_file_id}}/preview")
    async def get_attachment_preview(
        vault_file_id: str,
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:inbox:read")),
    ) -> Response:
        tid = resolve_effective_tenant_id(request, ctx)
        uid = resolve_principal_user_id(ctx)
        try:
            img_bytes, media_type, _ = await svc.get_attachment_preview_bytes(
                tenant_id=tid,
                user_id=uid,
                vault_file_id=vault_file_id,
            )
            return Response(
                content=img_bytes,
                media_type=media_type,
                headers={"Cache-Control": "private, no-store"},
            )
        except MailOrganizerError as exc:
            return mail_error_to_json_response(exc)
        except KeyError as exc:
            return JSONResponse(
                status_code=404,
                content={"error_code": "ATTACHMENT_NOT_FOUND", "message": str(exc)},
            )

    # ── 8. Tier-1 Zero-Plaintext Admin Console (`GET /admin/apps/mail-organizer/admin-console`) ──
    @router.get(f"{ADMIN_APP_PREFIX}/admin-console", response_class=HTMLResponse)
    async def get_admin_console(
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:admin:telemetry_read")),
    ) -> Response:
        tid = resolve_effective_tenant_id(request, ctx)
        telemetry_data = svc.get_tier1_admin_telemetry(tid)
        csrf_tok = request.cookies.get("csrf_token") or generate_csrf_token()

        if "application/json" in (request.headers.get("accept") or "").lower():
            resp = JSONResponse(status_code=200, content=telemetry_data)
            resp.set_cookie("csrf_token", csrf_tok, httponly=False, samesite="lax")
            return resp

        html_resp: Response = templates.TemplateResponse(
            request,
            "admin_console.html",
            context={
                **telemetry_data,
                "csrf_token": csrf_tok,
                "admin_app_prefix": ADMIN_APP_PREFIX,
            },
        )
        html_resp.set_cookie("csrf_token", csrf_tok, httponly=False, samesite="lax")
        return html_resp

    # ── 9. Tier-1 Zero-Plaintext Ops Action (`POST /admin/apps/mail-organizer/admin-console/ops-action`) ──
    @router.post(f"{ADMIN_APP_PREFIX}/admin-console/ops-action")
    async def post_admin_ops_action(
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:admin:telemetry_read")),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            tid = resolve_effective_tenant_id(request, ctx)
            admin_uid = resolve_principal_user_id(ctx)

            ops_act = AdminOpsAction(str(payload.get("action") or "").strip().upper())
            target_uid = int(payload.get("target_user_id", 0))
            phone_val = (
                str(payload["phone_e164"]).strip()
                if payload.get("phone_e164")
                else None
            )
            res = await svc.execute_tier1_ops_action(
                tenant_id=tid,
                admin_user_id=admin_uid,
                action=ops_act,
                target_user_id=target_uid,
                phone_e164=phone_val,
            )
            return JSONResponse(status_code=200, content=res)
        except MailOrganizerError as exc:
            return mail_error_to_json_response(exc)
        except ValueError as exc:
            return JSONResponse(
                status_code=422,
                content={"error_code": "VALIDATION_ERROR", "http_status": 422, "message": str(exc)},
            )

    # ── 10. Tier-2 Org Roster, Holiday & Policy Sync (`POST /admin-console/org-sync`) ──
    @router.post(f"{ADMIN_APP_PREFIX}/admin-console/org-sync")
    async def post_admin_org_sync(
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:admin:org_provision")),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            tid = resolve_effective_tenant_id(request, ctx)
            admin_uid = resolve_principal_user_id(ctx)

            priv_raw = payload.get("privacy_mode")
            priv_mode = (
                PrivacyMode(str(priv_raw).strip())
                if priv_raw is not None and str(priv_raw).strip()
                else None
            )
            dpdp_raw = payload.get("dpdp_consent_mode")
            dpdp_mode = (
                DpdpConsentMode(str(dpdp_raw).strip())
                if dpdp_raw is not None and str(dpdp_raw).strip()
                else None
            )
            conn_cfg = payload.get("connector_config")
            k1_raw = payload.get("k1_chunks")

            res = await svc.execute_tier2_org_sync(
                tenant_id=tid,
                admin_user_id=admin_uid,
                org_csv=str(payload["org_csv"]) if payload.get("org_csv") else None,
                holiday_csv=str(payload["holiday_csv"]) if payload.get("holiday_csv") else None,
                connector_config=conn_cfg if isinstance(conn_cfg, Mapping) else None,
                k1_chunks=k1_raw if isinstance(k1_raw, list) else None,
                privacy_mode=priv_mode,
                escrow_pub_key_pem=(
                    str(payload["escrow_pub_key_pem"])
                    if payload.get("escrow_pub_key_pem")
                    else None
                ),
                dpdp_consent_mode=dpdp_mode,
            )
            return JSONResponse(status_code=200, content=res)
        except MailOrganizerError as exc:
            return mail_error_to_json_response(exc)
        except ValueError as exc:
            return JSONResponse(
                status_code=422,
                content={"error_code": "VALIDATION_ERROR", "http_status": 422, "message": str(exc)},
            )

    # ── 11. Tier-3 Mode B Audited Continuity Handover (`POST /admin-console/continuity-handover`) ──
    @router.post(f"{ADMIN_APP_PREFIX}/admin-console/continuity-handover")
    async def post_continuity_handover(
        request: Request,
        ctx: SecurityContext = Depends(
            require_mail_entitlement("mail:admin:continuity_handover")
        ),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            tid = resolve_effective_tenant_id(request, ctx)
            admin_uid = resolve_principal_user_id(ctx)

            raw_target = payload.get("target_user_id")
            try:
                target_uid = int(raw_target) if raw_target is not None and str(raw_target).strip() != "" else 0
            except (TypeError, ValueError) as exc:
                raise InvalidHandoverPayloadError(
                    "target_user_id must be a valid positive integer."
                ) from exc

            dual_ok = coerce_bool(payload.get("dual_control_confirmed"), True)
            res = await svc.execute_tier3_continuity_handover(
                tenant_id=tid,
                admin_user_id=admin_uid,
                target_user_id=target_uid,
                backup_assignee_email=str(payload.get("backup_assignee_email") or ""),
                reason_code=str(payload.get("reason_code") or ""),
                ticket_reference=str(payload.get("ticket_reference") or ""),
                requested_scope=str(payload.get("requested_scope") or "WORK"),
                dual_control_confirmed=dual_ok,
            )
            return JSONResponse(status_code=200, content=res)
        except MailOrganizerError as exc:
            return mail_error_to_json_response(exc)

    # ── 12. Day-1 Workspace Meeting / Audio Capture (`POST /api/meetings/capture`) ──
    @router.post("/api/meetings/capture")
    @router.post(f"{ADMIN_APP_PREFIX}/api/meetings/capture")
    async def post_capture_workspace_meeting(
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:draft:stage")),
    ) -> Response:
        audio_ram_buf: bytearray | None = None
        try:
            ctype = (request.headers.get("content-type") or "").lower()
            thread_id_val = ""
            if "multipart/form-data" in ctype:
                form = await request.form()
                form_csrf = str(form.get("csrf_token") or "")
                enforce_csrf_double_submit(request, {"csrf_token": form_csrf})
                subject_val = str(form.get("subject") or "")
                counterparty_val = str(form.get("counterparty_handle") or "")
                speaker_val = str(form.get("speaker_name") or "")
                occurred_val = str(form.get("occurred_at_utc") or "")
                transcript_val = str(form.get("transcript_text") or "")
                thread_id_val = str(form.get("thread_id") or "").strip()
                consented_val = coerce_bool(form.get("all_parties_consented"), False)
                mime_val = str(form.get("mime_type") or "audio/webm")
                upload = form.get("audio_file")
                if upload is not None and hasattr(upload, "read"):
                    raw_upload = await upload.read()
                    if isinstance(raw_upload, (bytes, bytearray)) and len(raw_upload) > 0:
                        audio_ram_buf = bytearray(raw_upload)
                    upload_ctype = str(getattr(upload, "content_type", "") or "").strip()
                    if upload_ctype:
                        mime_val = upload_ctype
            else:
                payload = await parse_json_or_form_payload(request)
                enforce_csrf_double_submit(request, payload)
                subject_val = str(payload.get("subject") or "")
                counterparty_val = str(payload.get("counterparty_handle") or "")
                speaker_val = str(payload.get("speaker_name") or "")
                occurred_val = str(payload.get("occurred_at_utc") or "")
                transcript_val = str(payload.get("transcript_text") or "")
                thread_id_val = str(payload.get("thread_id") or "").strip()
                consented_val = coerce_bool(payload.get("all_parties_consented"), False)
                mime_val = str(payload.get("mime_type") or "audio/webm")
                raw_b64 = payload.get("audio_base64")
                if isinstance(raw_b64, str) and raw_b64.strip():
                    import base64 as _b64

                    audio_ram_buf = bytearray(_b64.b64decode(raw_b64.strip().encode("ascii")))

            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)
            res = await svc.capture_workspace_meeting(
                tenant_id=tid,
                user_id=uid,
                subject=subject_val,
                transcript_text=transcript_val,
                counterparty_handle=counterparty_val,
                speaker_name=speaker_val,
                occurred_at_utc=occurred_val,
                audio_buffer=audio_ram_buf,
                mime_type=mime_val,
                all_parties_consented=consented_val,
                thread_id=thread_id_val or None,
            )
            if prefers_html_redirect(request):
                redir_url = (
                    f"{ADMIN_APP_PREFIX}/workspace?thread_id={thread_id_val}"
                    if thread_id_val
                    else f"{ADMIN_APP_PREFIX}/workspace"
                )
                return RedirectResponse(url=redir_url, status_code=303)
            return JSONResponse(status_code=202, content=res)
        except MailOrganizerError as exc:
            return mail_error_to_json_response(exc)
        except ValueError as exc:
            return JSONResponse(
                status_code=422,
                content={"error_code": "VALIDATION_ERROR", "http_status": 422, "message": str(exc)},
            )
        finally:
            if audio_ram_buf is not None:
                zero_ram_audio_buffer(audio_ram_buf)

    return router


__all__ = [
    "ADMIN_APP_PREFIX",
    "APP_ID",
    "DesktopAndAdminSurfaceService",
    "resolve_principal_user_id",
    "resolve_effective_tenant_id",
    "require_mail_entitlement",
    "enforce_bundle_role_separation_when_gate_off",
    "parse_json_or_form_payload",
    "enforce_csrf_double_submit",
    "coerce_bool",
    "mail_error_to_json_response",
    "prefers_html_redirect",
    "create_desktop_and_admin_router",
]
