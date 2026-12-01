# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Scoped CQRS MCP Server Tools (`STEP_05B` § 3 `PROC-U07` — Exact `11` Tools).

Enforces strict CQRS & Sovereign Privacy invariants across all `11` tools:
1. Resolves `(tenant_id, authenticated_user_id)` strictly from MCP `SecurityContext` (`0` cross-user IDOR)
   and enforces `core_platform.app.entitlements.dependencies.authorize_mcp_tool(ctx, tool_name)`.
2. Redacts/excludes `DekScope.PERSONAL` compartment data (`PrivacyScopeSealedError` `HTTP 403` on explicit
   `PERSONAL` requests) and strips/blocks `Bcc:` recipient handles across all MCP responses.
3. **`READ` Tier (`01`–`04`):**
   - `mail_get_action_queue`
   - `mail_get_contact_360_dossier`
   - `mail_search_hybrid_context`
   - `mail_list_commitments`
4. **`STAGE` Tier (`05`–`10`, `0` unapproved outbound mail sends):**
   - `mail_stage_guided_reply`
   - `mail_stage_staff_one_tap_ask`
   - `mail_link_external_work_item`
   - `mail_confirm_revocation_checklist`
   - `mail_update_screener_rule` (rejects `PublicWebmailDomains`)
   - `mail_provide_context_or_relook`
5. **`APPROVE` Tier (`11`):**
   - `mail_dispatch_approved_reply` — requires valid `HMAC-SHA256` `human_approval_signature`
     (`MissingApprovalSignatureError` `HTTP 403`), 7-gate safety checks (`HTTP 422`), atomic
     `draft_version` CAS (`HTTP 409`), `AuditEngine.record_event(...)`, and
     `get_platform_outbox().enqueue(app_id="mail_organizer", ...)` dispatch.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import timedelta
import hashlib
import hmac
import re
from typing import Any, Final
import uuid

from sqlalchemy import select

from core_platform.app.auth.models import SecurityContext
from core_platform.app.config import settings
from core_platform.app.entitlements.contracts import (
    Decision,
    DecisionReason,
    EntitlementDeniedError,
)
from core_platform.app.entitlements.dependencies import authorize_mcp_tool
from core_platform.app.outbox.queue import PlatformOutboxQueue, get_platform_outbox
from core_platform.app.telemetry.audit_engine import AuditEngine

from mail_organizer_v1.contracts.clock import ClockPort
from mail_organizer_v1.contracts.enums import (
    BallInCourt,
    CommitmentDirection,
    CommitmentStatus,
    DekScope,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    ExternalProviderKey,
    McpCqrsTier,
    RelationshipTier,
    StaffChaseChannel,
    StaffChaseStatus,
    ThreadWorkflowState,
    UiZone,
    UnsharedLinkAction,
)
from mail_organizer_v1.contracts.envelopes import RedactedStaffAskSpec
from mail_organizer_v1.contracts.errors import (
    BccReplyLeakBlockedError,
    InvalidHandoverPayloadError,
    MissingApprovalSignatureError,
    MissingPromisedAttachmentError,
    PrivacyScopeSealedError,
    UnsharedExternalLinkBlockedError,
)
from mail_organizer_v1.contracts.privacy import is_public_webmail_domain
from mail_organizer_v1.domain.pacing_and_breaker import evaluate_complexity_circuit_breaker
from mail_organizer_v1.drafting.safety_verifier import extract_cloud_drive_urls
from mail_organizer_v1.platform_ext.vault_pool import format_utc_iso
from mail_organizer_v1.storage.ram_search_index import RamHybridSearchIndex
from mail_organizer_v1.storage.repositories import (
    AttachmentAndExtLinkRepo,
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    StaleCardVersionError,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
    canonicalize_handle,
)
from mail_organizer_v1.storage.vault_models import CommitmentModel, StaffChaseModel
from mail_organizer_v1.surfaces.desktop_and_admin_routes import (
    APP_ID,
    DesktopAndAdminSurfaceService,
    resolve_principal_user_id,
)
from mail_organizer_v1.surfaces.mobile_card_routes import (
    format_card_etag,
    has_promised_attachment_cue,
)

MCP_TOOL_NAMES: Final[tuple[str, ...]] = (
    # READ Tier (01–04)
    "mail_get_action_queue",
    "mail_get_contact_360_dossier",
    "mail_search_hybrid_context",
    "mail_list_commitments",
    # STAGE Tier (05–10)
    "mail_stage_guided_reply",
    "mail_stage_staff_one_tap_ask",
    "mail_link_external_work_item",
    "mail_confirm_revocation_checklist",
    "mail_update_screener_rule",
    "mail_provide_context_or_relook",
    # APPROVE Tier (11)
    "mail_dispatch_approved_reply",
)

MCP_TOOL_TIERS: Final[dict[str, McpCqrsTier]] = {
    "mail_get_action_queue": McpCqrsTier.READ,
    "mail_get_contact_360_dossier": McpCqrsTier.READ,
    "mail_search_hybrid_context": McpCqrsTier.READ,
    "mail_list_commitments": McpCqrsTier.READ,
    "mail_stage_guided_reply": McpCqrsTier.STAGE,
    "mail_stage_staff_one_tap_ask": McpCqrsTier.STAGE,
    "mail_link_external_work_item": McpCqrsTier.STAGE,
    "mail_confirm_revocation_checklist": McpCqrsTier.STAGE,
    "mail_update_screener_rule": McpCqrsTier.STAGE,
    "mail_provide_context_or_relook": McpCqrsTier.STAGE,
    "mail_dispatch_approved_reply": McpCqrsTier.APPROVE,
}

MCP_TOOL_ACTIONS: Final[dict[str, str]] = {
    "mail_get_action_queue": "mail:inbox:read",
    "mail_get_contact_360_dossier": "mail:inbox:read",
    "mail_search_hybrid_context": "mail:inbox:read",
    "mail_list_commitments": "mail:inbox:read",
    "mail_stage_guided_reply": "mail:draft:stage",
    "mail_stage_staff_one_tap_ask": "mail:draft:stage",
    "mail_link_external_work_item": "mail:connectors:write",
    "mail_confirm_revocation_checklist": "mail:draft:stage",
    "mail_update_screener_rule": "mail:draft:stage",
    "mail_provide_context_or_relook": "mail:draft:stage",
    "mail_dispatch_approved_reply": "mail:draft:send",
}

_INLINE_BCC_RE: Final[re.Pattern[str]] = re.compile(r"(?im)^\s*bcc\s*:.*$")


class PublicWebmailSweepBlockedError(InvalidHandoverPayloadError):
    """Raised (`HTTP 422`) when `mail_update_screener_rule` attempts a domain sweep on `PublicWebmailDomains`."""


def _approval_secret(override: str | None = None) -> bytes:
    raw = (
        override.strip()
        if override and override.strip()
        else (settings.JWT_SECRET_KEY or "release100_dev_secret_change_in_prod_32bytes").strip()
    )
    return raw.encode("utf-8")


def compute_mcp_human_approval_signature(
    *,
    tenant_id: str,
    user_id: int,
    thread_id: str,
    draft_id: str,
    expected_draft_version: int,
    dispatch_mode: DraftDispatchMode = DraftDispatchMode.SEND_30S_UNDO,
    secret_key: str | None = None,
) -> str:
    """Compute canonical `HMAC-SHA256` `human_approval_signature` for `mail_dispatch_approved_reply`."""
    canonical_msg = (
        f"mo2_mcp_approve|{tenant_id.strip()}|{int(user_id)}|"
        f"{thread_id.strip()}|{draft_id.strip()}|v{int(expected_draft_version)}|{dispatch_mode.value}"
    )
    return hmac.new(
        _approval_secret(secret_key),
        canonical_msg.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def _scrub_bcc_from_text(text: str, bcc_handles: Sequence[str] = ()) -> str:
    cleaned = _INLINE_BCC_RE.sub("[BCC REDACTED]", text or "")
    for bh in bcc_handles:
        norm = canonicalize_handle(bh)
        if norm:
            cleaned = re.sub(re.escape(norm), "[BCC_REDACTED]", cleaned, flags=re.IGNORECASE)
    return cleaned.strip()


# ============================================================================
# Scoped CQRS MCP Server Controller (`11` Tools)
# ============================================================================


class CqrsMcpToolServer:
    """Implements all `11` `PROC-U07` CQRS MCP tools gated by `authorize_mcp_tool`."""

    def __init__(
        self,
        *,
        desktop_service: DesktopAndAdminSurfaceService | None = None,
        outbox: PlatformOutboxQueue | None = None,
        audit_engine: AuditEngine | None = None,
        approval_secret: str | None = None,
    ) -> None:
        self._desktop_service: DesktopAndAdminSurfaceService = (
            desktop_service
            if desktop_service is not None
            else DesktopAndAdminSurfaceService(outbox=outbox, audit_engine=audit_engine)
        )
        self._outbox = outbox
        self._audit_engine = audit_engine
        self._approval_secret = approval_secret

    @property
    def desktop_service(self) -> DesktopAndAdminSurfaceService:
        return self._desktop_service

    @property
    def clock(self) -> ClockPort:
        return self._desktop_service.clock

    def _outbox_queue(self) -> PlatformOutboxQueue:
        return self._outbox if self._outbox is not None else get_platform_outbox()

    def _audit(self) -> AuditEngine:
        return (
            self._audit_engine
            if self._audit_engine is not None
            else AuditEngine.get_instance()
        )

    def _authorize_and_resolve_caller(
        self,
        ctx: SecurityContext,
        tool_name: str,
        *,
        untrusted_tenant_id: str | None = None,
        untrusted_user_id: int | None = None,
    ) -> tuple[str, int]:
        """Enforce `authorize_mcp_tool(ctx, tool_name)` and block any cross-tenant/user IDOR."""
        if not ctx.is_authenticated:
            raise EntitlementDeniedError(
                Decision(
                    allowed=False,
                    reason=DecisionReason.UNAUTHENTICATED,
                    action_id=MCP_TOOL_ACTIONS[tool_name],
                    enforced=True,
                )
            )

        decision = authorize_mcp_tool(ctx, tool_name)

        # When EntitlementGate is in MODE_OFF, still enforce 4-bundle separation-of-duties
        if decision.reason == DecisionReason.MODE_OFF:
            roles = {r.strip().lower() for r in ctx.user_roles if r.strip()}
            if roles and not (roles - {"tenant_admin", "continuity_auditor"}):
                raise EntitlementDeniedError(
                    Decision(
                        allowed=False,
                        reason=DecisionReason.NO_MATCHING_BINDING,
                        action_id=MCP_TOOL_ACTIONS[tool_name],
                        enforced=True,
                    )
                )

        tid = (ctx.tenant_id or "default_tenant").strip()
        uid = resolve_principal_user_id(ctx)

        if (
            untrusted_tenant_id is not None
            and untrusted_tenant_id.strip()
            and untrusted_tenant_id.strip() != tid
        ):
            raise PrivacyScopeSealedError(
                "Cross-tenant MCP IDOR attempt blocked: tenant_id is strictly bound to SecurityContext."
            )
        if untrusted_user_id is not None and int(untrusted_user_id) != uid:
            raise PrivacyScopeSealedError(
                "Cross-user MCP IDOR attempt blocked: user_id is strictly bound to SecurityContext."
            )
        return tid, uid

    # ========================================================================
    # `READ` Tier (`01`–`04`) — Strictly `DekScope.WORK` + `Bcc:` Redacted
    # ========================================================================

    async def mail_get_action_queue(
        self,
        ctx: SecurityContext,
        *,
        ui_zone: str = "ACTION_QUEUE",
        limit: int = 25,
        dek_scope: str | None = None,
        tenant_id: str | None = None,
        user_id: int | None = None,
    ) -> dict[str, Any]:
        """`01` (`READ`): Return `WORK`-only action queue threads with `Bcc:` handles redacted."""
        tid, uid = self._authorize_and_resolve_caller(
            ctx,
            "mail_get_action_queue",
            untrusted_tenant_id=tenant_id,
            untrusted_user_id=user_id,
        )
        if dek_scope is not None and dek_scope.strip().upper() == DekScope.PERSONAL.value:
            raise PrivacyScopeSealedError(
                "MCP tools strictly redact and seal DekScope.PERSONAL threads."
            )

        target_zone = UiZone(ui_zone.strip().upper()) if ui_zone.strip() else UiZone.ACTION_QUEUE
        card_svc = self._desktop_service.card_service
        keys = card_svc.resolve_keys(tid, uid)

        items: list[dict[str, Any]] = []
        async with card_svc.open_vault_session(tid, uid, write=False) as session:
            thr_repo = ThreadAndEventRepo(
                session, self._desktop_service._cipher, keys, clock=self.clock
            )
            draft_repo = DraftAndChaseRepo(
                session, self._desktop_service._cipher, keys, clock=self.clock
            )
            threads = thr_repo.list_threads_by_zone(target_zone)
            for thr in threads:
                # Hard DekScope.PERSONAL exclusion!
                if thr.dek_scope != DekScope.WORK:
                    continue
                ov = card_svc.get_thread_overlay(tid, uid, thr.thread_id)
                draft = card_svc._get_latest_thread_draft(session, draft_repo, thr.thread_id)
                items.append(
                    {
                        "thread_id": thr.thread_id,
                        "dek_scope": DekScope.WORK.value,
                        "ui_zone": thr.ui_zone.value,
                        "workflow_state": thr.workflow_state.value,
                        "urgency_tier": thr.urgency_tier.value,
                        "ball_in_court": thr.ball_in_court.value,
                        "is_bcc_recipient": thr.is_bcc_recipient,
                        "allow_reply_all": not thr.is_bcc_recipient,
                        "subject": _scrub_bcc_from_text(thr.subject, ov.bcc_handles),
                        "card_summary": _scrub_bcc_from_text(
                            thr.card_summary or "", ov.bcc_handles
                        ),
                        "cnt_rev_rows": [r.model_dump(mode="json") for r in thr.cnt_rev_rows],
                        "draft_id": draft.draft_id if draft is not None else None,
                        "draft_version": draft.draft_version if draft is not None else 0,
                        "draft_status": draft.status.value if draft is not None else None,
                    }
                )
                if len(items) >= max(1, min(100, limit)):
                    break

        return {
            "tool": "mail_get_action_queue",
            "cqrs_tier": McpCqrsTier.READ.value,
            "ui_zone": target_zone.value,
            "personal_redacted": True,
            "items": items,
        }

    async def mail_get_contact_360_dossier(
        self,
        ctx: SecurityContext,
        *,
        handle_or_contact_id: str,
        tenant_id: str | None = None,
        user_id: int | None = None,
    ) -> dict[str, Any]:
        """`02` (`READ`): Return 360° `WORK`-scoped counterparty dossier (`0` `PERSONAL` leakage)."""
        tid, uid = self._authorize_and_resolve_caller(
            ctx,
            "mail_get_contact_360_dossier",
            untrusted_tenant_id=tenant_id,
            untrusted_user_id=user_id,
        )
        query = handle_or_contact_id.strip()
        if not query:
            raise ValueError("handle_or_contact_id must not be empty.")

        card_svc = self._desktop_service.card_service
        keys = card_svc.resolve_keys(tid, uid)

        async with card_svc.open_vault_session(tid, uid, write=False) as session:
            contact_repo = ContactAndIdentityRepo(
                session, self._desktop_service._cipher, keys, clock=self.clock
            )
            cmt_repo = CommitmentAndOccasionRepo(
                session, self._desktop_service._cipher, keys, clock=self.clock
            )
            contact = contact_repo.get_by_id(query) or contact_repo.get_by_handle(query)
            if contact is None:
                return {
                    "tool": "mail_get_contact_360_dossier",
                    "cqrs_tier": McpCqrsTier.READ.value,
                    "found": False,
                    "contact": None,
                }

            team_member = contact_repo.get_effective_team_member(contact.contact_id)
            work_cmts = [
                c.model_dump(mode="json")
                for c in cmt_repo.list_commitments_by_filter(dek_scope=DekScope.WORK)
                if contact.contact_id
                in {
                    c.counterparty_contact_id,
                    c.delegate_contact_id,
                    c.creditor_contact_id,
                }
            ]

        return {
            "tool": "mail_get_contact_360_dossier",
            "cqrs_tier": McpCqrsTier.READ.value,
            "found": True,
            "personal_redacted": True,
            "contact": {
                "contact_id": contact.contact_id,
                "primary_handle": contact.primary_handle,
                "display_name": contact.display_name,
                "org_name": contact.org_name,
                "role_title": contact.role_title,
                "relationship_tier": contact.relationship_tier.value,
                "counterparty_tz": contact.counterparty_tz,
                "crm_summary": contact.crm_summary,
                "team_overlay": (
                    team_member.model_dump(mode="json") if team_member is not None else None
                ),
            },
            "work_commitments": work_cmts,
        }

    async def mail_search_hybrid_context(
        self,
        ctx: SecurityContext,
        *,
        query: str,
        situation_id: str | None = None,
        top_k: int = 8,
        dek_scope: str | None = None,
        tenant_id: str | None = None,
        user_id: int | None = None,
    ) -> dict[str, Any]:
        """`03` (`READ`): Run 4-Way RRF + `K1` search strictly constrained to `DekScope.WORK`."""
        tid, uid = self._authorize_and_resolve_caller(
            ctx,
            "mail_search_hybrid_context",
            untrusted_tenant_id=tenant_id,
            untrusted_user_id=user_id,
        )
        if dek_scope is not None and dek_scope.strip().upper() == DekScope.PERSONAL.value:
            raise PrivacyScopeSealedError(
                "MCP hybrid search strictly forbids querying DekScope.PERSONAL."
            )
        clean_q = query.strip()
        if not clean_q:
            return {
                "tool": "mail_search_hybrid_context",
                "cqrs_tier": McpCqrsTier.READ.value,
                "hits": [],
                "k1_chunks": [],
            }

        now_utc = self.clock.now_utc()
        card_svc = self._desktop_service.card_service
        full_keys = card_svc.resolve_keys(tid, uid)
        # Seal dek_personal during MCP index hydration so 0 PERSONAL rows ever enter RAM index!
        work_only_keys = full_keys.model_copy(
            update={"dek_personal": None, "is_break_glass_handover": True}
        )

        async with card_svc.open_vault_session(tid, uid, write=False) as session:
            ram_idx = RamHybridSearchIndex(clock=self.clock)
            try:
                ram_idx.rebuild_from_vault(
                    session,
                    self._desktop_service._cipher,
                    work_only_keys,
                    now_utc=now_utc,
                )
                hits = ram_idx.search(
                    clean_q,
                    anchor_situation_id=situation_id,
                    keys=work_only_keys,
                    allowed_scopes=frozenset({DekScope.WORK}),
                    top_k=max(1, min(25, top_k)),
                    now_utc=now_utc,
                )
            finally:
                ram_idx.clear_and_zero_ram()

        k1_chunks = await self._desktop_service.tenant_service.query_permitted_k1_chunks(
            tid,
            user_dept="General",
            user_role="Staff",
            query_vec=None,
            top_k=4,
        )
        sanitized_hits = [
            {
                **h.model_dump(mode="json"),
                "title_text": _scrub_bcc_from_text(h.title_text),
                "snippet_text": _scrub_bcc_from_text(h.snippet_text),
            }
            for h in hits
        ]

        return {
            "tool": "mail_search_hybrid_context",
            "cqrs_tier": McpCqrsTier.READ.value,
            "personal_redacted": True,
            "hits": sanitized_hits,
            "k1_chunks": [
                {
                    "chunk_id": c.chunk_id,
                    "doc_title": c.doc_title,
                    "doc_url": c.doc_url,
                    "chunk_text": c.chunk_text,
                }
                for c in k1_chunks
            ],
        }

    async def mail_list_commitments(
        self,
        ctx: SecurityContext,
        *,
        direction: str | None = None,
        status: str | None = None,
        situation_id: str | None = None,
        thread_id: str | None = None,
        dek_scope: str | None = None,
        tenant_id: str | None = None,
        user_id: int | None = None,
    ) -> dict[str, Any]:
        """`04` (`READ`): List `WORK`-only commitments (`PrivacyScopeSealedError` on `PERSONAL`)."""
        tid, uid = self._authorize_and_resolve_caller(
            ctx,
            "mail_list_commitments",
            untrusted_tenant_id=tenant_id,
            untrusted_user_id=user_id,
        )
        if dek_scope is not None and dek_scope.strip().upper() == DekScope.PERSONAL.value:
            raise PrivacyScopeSealedError(
                "MCP mail_list_commitments forbids accessing DekScope.PERSONAL commitments."
            )

        dir_enum = (
            CommitmentDirection(direction.strip().upper())
            if direction and direction.strip()
            else None
        )
        st_enum = (
            CommitmentStatus(status.strip().upper())
            if status and status.strip()
            else None
        )
        card_svc = self._desktop_service.card_service
        keys = card_svc.resolve_keys(tid, uid)

        async with card_svc.open_vault_session(tid, uid, write=False) as session:
            cmt_repo = CommitmentAndOccasionRepo(
                session, self._desktop_service._cipher, keys, clock=self.clock
            )
            cmts = cmt_repo.list_commitments_by_filter(
                status=st_enum,
                direction=dir_enum,
                dek_scope=DekScope.WORK,
                situation_id=situation_id,
                thread_id=thread_id,
            )

        return {
            "tool": "mail_list_commitments",
            "cqrs_tier": McpCqrsTier.READ.value,
            "personal_redacted": True,
            "commitments": [
                {
                    **c.model_dump(mode="json"),
                    "evidence_quote": _scrub_bcc_from_text(c.evidence_quote),
                }
                for c in cmts
            ],
        }

    # ========================================================================
    # `STAGE` Tier (`05`–`10`) — Zero Direct Outbound Email Dispatches!
    # ========================================================================

    async def mail_stage_guided_reply(
        self,
        ctx: SecurityContext,
        *,
        thread_id: str,
        raw_voice_gist: str,
        reply_all: bool = False,
        to_handles: Sequence[str] | None = None,
        cc_handles: Sequence[str] = (),
        expected_draft_version: int | None = None,
        tenant_id: str | None = None,
        user_id: int | None = None,
    ) -> dict[str, Any]:
        """`05` (`STAGE`): Stage guided reply (`DraftStatus.STAGED`, `0` outbound sends, `Bcc:` guarded)."""
        tid, uid = self._authorize_and_resolve_caller(
            ctx,
            "mail_stage_guided_reply",
            untrusted_tenant_id=tenant_id,
            untrusted_user_id=user_id,
        )
        card_svc = self._desktop_service.card_service
        keys = card_svc.resolve_keys(tid, uid)
        async with card_svc.open_vault_session(tid, uid, write=False) as session:
            thr_repo = ThreadAndEventRepo(
                session, self._desktop_service._cipher, keys, clock=self.clock
            )
            thr = thr_repo.get_thread_by_id(thread_id)
            if thr is None:
                raise KeyError(f"Unknown thread_id: {thread_id}")
            if thr.dek_scope != DekScope.WORK:
                raise PrivacyScopeSealedError(
                    "MCP mail_stage_guided_reply cannot mutate DekScope.PERSONAL threads."
                )

        staged_out, etag = await self._desktop_service.stage_thread_draft(
            tenant_id=tid,
            user_id=uid,
            thread_id=thread_id,
            raw_voice_gist=raw_voice_gist,
            to_handles=to_handles,
            cc_handles=cc_handles,
            reply_all=reply_all,
            expected_draft_version=expected_draft_version,
        )
        return {
            "tool": "mail_stage_guided_reply",
            "cqrs_tier": McpCqrsTier.STAGE.value,
            "dispatched_externally": False,
            "draft": staged_out["draft"],
            "etag": etag,
        }

    async def mail_stage_staff_one_tap_ask(
        self,
        ctx: SecurityContext,
        *,
        thread_id: str,
        delegate_handle: str,
        redacted_question_1line: str,
        delivery_channel: str = "INTERNAL_EMAIL",
        sla_hours: int = 4,
        forbidden_terms: Sequence[str] = (),
        tenant_id: str | None = None,
        user_id: int | None = None,
    ) -> dict[str, Any]:
        """`06` (`STAGE`): Stage redacted internal `O1` staff chase (`STAGED_AWAITING_TAP`, `0` sends)."""
        tid, uid = self._authorize_and_resolve_caller(
            ctx,
            "mail_stage_staff_one_tap_ask",
            untrusted_tenant_id=tenant_id,
            untrusted_user_id=user_id,
        )
        now_utc = self.clock.now_utc()
        channel = StaffChaseChannel(delivery_channel.strip().upper())
        sanitized_q = _scrub_bcc_from_text(redacted_question_1line)
        stripped_list: list[str] = []
        for term in forbidden_terms:
            clean_t = term.strip()
            if clean_t and re.search(re.escape(clean_t), sanitized_q, flags=re.IGNORECASE):
                sanitized_q = re.sub(
                    re.escape(clean_t), "[REDACTED]", sanitized_q, flags=re.IGNORECASE
                )
                stripped_list.append(clean_t)
        sanitized_q = " ".join(sanitized_q.splitlines()).strip()
        if not sanitized_q:
            raise ValueError("redacted_question_1line must not be empty.")

        card_svc = self._desktop_service.card_service
        keys = card_svc.resolve_keys(tid, uid)

        async with card_svc.open_vault_session(tid, uid, write=True) as session:
            thr_repo = ThreadAndEventRepo(
                session, self._desktop_service._cipher, keys, clock=self.clock
            )
            contact_repo = ContactAndIdentityRepo(
                session, self._desktop_service._cipher, keys, clock=self.clock
            )
            draft_repo = DraftAndChaseRepo(
                session, self._desktop_service._cipher, keys, clock=self.clock
            )
            thr = thr_repo.get_thread_by_id(thread_id)
            if thr is None:
                raise KeyError(f"Unknown thread_id: {thread_id}")
            if thr.dek_scope != DekScope.WORK:
                raise PrivacyScopeSealedError(
                    "MCP mail_stage_staff_one_tap_ask cannot access DekScope.PERSONAL threads."
                )

            delegate = contact_repo.get_by_handle(delegate_handle) or contact_repo.upsert_contact(
                handle=delegate_handle,
                display_name=delegate_handle.split("@", 1)[0],
                relationship_tier=RelationshipTier.STAFF,
                now_utc=now_utc,
            )
            delegate_cid = (
                delegate.contact_id if delegate is not None else canonicalize_handle(delegate_handle)
            )
            spec = RedactedStaffAskSpec(
                chase_id=f"chase_mcp_{uuid.uuid4().hex[:10]}",
                barrier_group_id=f"bg_{thread_id}",
                delegate_contact_id=delegate_cid,
                delivery_channel=channel,
                redacted_question_1line=sanitized_q,
                forbidden_terms_stripped=tuple(stripped_list),
                sla_cutoff_utc=now_utc + timedelta(hours=max(1, sla_hours)),
            )
            created = draft_repo.create_staff_chases(
                thread_id,
                (spec,),
                status=StaffChaseStatus.STAGED_AWAITING_TAP,
                now_utc=now_utc,
            )

        return {
            "tool": "mail_stage_staff_one_tap_ask",
            "cqrs_tier": McpCqrsTier.STAGE.value,
            "dispatched_externally": False,
            "chase": created[0].model_dump(mode="json"),
        }

    async def mail_link_external_work_item(
        self,
        ctx: SecurityContext,
        *,
        thread_id: str,
        provider: str,
        target_key: str,
        title: str = "",
        note_text: str = "",
        commitment_id: str | None = None,
        tenant_id: str | None = None,
        user_id: int | None = None,
    ) -> dict[str, Any]:
        """`07` (`STAGE`): Sanitized link/export to `PM_TRACKER`/`CRM_SYSTEM` (`422` on `PERSONAL` or `Bcc:`)."""
        tid, uid = self._authorize_and_resolve_caller(
            ctx,
            "mail_link_external_work_item",
            untrusted_tenant_id=tenant_id,
            untrusted_user_id=user_id,
        )
        prv = ExternalProviderKey(provider.strip().lower())
        exported = await self._desktop_service.export_thread_work_item(
            tenant_id=tid,
            user_id=uid,
            thread_id=thread_id,
            provider=prv,
            target_key=target_key,
            title=title,
            note_text=note_text,
            commitment_id=commitment_id,
        )
        return {
            "tool": "mail_link_external_work_item",
            "cqrs_tier": McpCqrsTier.STAGE.value,
            **exported,
        }

    async def mail_confirm_revocation_checklist(
        self,
        ctx: SecurityContext,
        *,
        decisions: Sequence[Mapping[str, Any]],
        tenant_id: str | None = None,
        user_id: int | None = None,
    ) -> dict[str, Any]:
        """`08` (`STAGE`): Confirm `CANCEL` vs `KEEP_OPEN` on `WORK` commitments in revocation checklist."""
        tid, uid = self._authorize_and_resolve_caller(
            ctx,
            "mail_confirm_revocation_checklist",
            untrusted_tenant_id=tenant_id,
            untrusted_user_id=user_id,
        )
        card_svc = self._desktop_service.card_service
        keys = card_svc.resolve_keys(tid, uid)
        updated_items: list[dict[str, str]] = []

        async with card_svc.open_vault_session(tid, uid, write=True) as session:
            for item in decisions:
                cid = str(item.get("commitment_id") or "").strip()
                if not cid:
                    continue
                row = session.get(CommitmentModel, cid)
                if row is None:
                    continue
                if row.dek_scope != DekScope.WORK.value:
                    raise PrivacyScopeSealedError(
                        "MCP mail_confirm_revocation_checklist cannot mutate DekScope.PERSONAL commitments."
                    )
                keep_open = bool(item.get("keep_open", False)) or (
                    str(item.get("action") or "").strip().upper() == "KEEP_OPEN"
                )
                new_status = (
                    CommitmentStatus.COMMITTED if keep_open else CommitmentStatus.CANCELLED
                )
                row.status = new_status.value
                updated_items.append(
                    {"commitment_id": cid, "status": new_status.value}
                )
            session.flush()

        return {
            "tool": "mail_confirm_revocation_checklist",
            "cqrs_tier": McpCqrsTier.STAGE.value,
            "updated": updated_items,
        }

    async def mail_update_screener_rule(
        self,
        ctx: SecurityContext,
        *,
        sender_handle_or_domain: str,
        relationship_tier: str = "BULK_SWEEP",
        is_domain_sweep_rule: bool = False,
        display_name: str = "",
        tenant_id: str | None = None,
        user_id: int | None = None,
    ) -> dict[str, Any]:
        """`09` (`STAGE`): Update contact screener tier/sweep rule; strictly rejects `PublicWebmailDomains`."""
        tid, uid = self._authorize_and_resolve_caller(
            ctx,
            "mail_update_screener_rule",
            untrusted_tenant_id=tenant_id,
            untrusted_user_id=user_id,
        )
        raw_target = sender_handle_or_domain.strip().lower()
        if not raw_target:
            raise ValueError("sender_handle_or_domain must not be empty.")

        tier = RelationshipTier(relationship_tier.strip().upper())
        is_bare_domain = "@" not in raw_target and "." in raw_target
        eff_domain_rule = is_domain_sweep_rule or is_bare_domain

        # HARD GUARD (`STEP_05B` § 3): Reject domain-level rules on PublicWebmailDomains!
        if eff_domain_rule and is_public_webmail_domain(raw_target):
            raise PublicWebmailSweepBlockedError(
                f"Domain-wide screener/sweep rules are strictly forbidden on public webmail domain '{raw_target}'.",
                details={"domain_or_handle": raw_target},
            )

        eff_handle = f"screener@{raw_target}" if is_bare_domain else raw_target
        now_utc = self.clock.now_utc()
        card_svc = self._desktop_service.card_service
        keys = card_svc.resolve_keys(tid, uid)

        async with card_svc.open_vault_session(tid, uid, write=True) as session:
            contact_repo = ContactAndIdentityRepo(
                session, self._desktop_service._cipher, keys, clock=self.clock
            )
            rec = contact_repo.upsert_contact(
                handle=eff_handle,
                display_name=display_name.strip() or raw_target,
                relationship_tier=tier,
                is_domain_sweep_rule=eff_domain_rule,
                now_utc=now_utc,
            )
            if rec is None:
                raise ValueError("Cannot apply screener sweep rule to account owner's self_aliases.")

        return {
            "tool": "mail_update_screener_rule",
            "cqrs_tier": McpCqrsTier.STAGE.value,
            "contact_id": rec.contact_id,
            "primary_handle": rec.primary_handle,
            "relationship_tier": rec.relationship_tier.value,
            "is_domain_sweep_rule": rec.is_domain_sweep_rule,
        }

    async def mail_provide_context_or_relook(
        self,
        ctx: SecurityContext,
        *,
        thread_id: str,
        mode: str = "AUTHORITATIVE_MANUAL_NOTE",
        query_or_note: str,
        entity_slot_key: str = "manual_context_note",
        tenant_id: str | None = None,
        user_id: int | None = None,
    ) -> dict[str, Any]:
        """`10` (`STAGE`): Execute `ARCHIVE_RELOOK` or `AUTHORITATIVE_MANUAL_NOTE` & re-stage (`0` sends)."""
        tid, uid = self._authorize_and_resolve_caller(
            ctx,
            "mail_provide_context_or_relook",
            untrusted_tenant_id=tenant_id,
            untrusted_user_id=user_id,
        )
        card_svc = self._desktop_service.card_service
        keys = card_svc.resolve_keys(tid, uid)
        async with card_svc.open_vault_session(tid, uid, write=False) as session:
            thr_repo = ThreadAndEventRepo(
                session, self._desktop_service._cipher, keys, clock=self.clock
            )
            thr = thr_repo.get_thread_by_id(thread_id)
            if thr is None:
                raise KeyError(f"Unknown thread_id: {thread_id}")
            if thr.dek_scope != DekScope.WORK:
                raise PrivacyScopeSealedError(
                    "MCP mail_provide_context_or_relook cannot mutate DekScope.PERSONAL threads."
                )

        res, etag = await self._desktop_service.relook_or_inject_clue(
            tenant_id=tid,
            user_id=uid,
            thread_id=thread_id,
            mode=mode,
            query_or_note=query_or_note,
            entity_slot_key=entity_slot_key,
        )
        return {
            "tool": "mail_provide_context_or_relook",
            "cqrs_tier": McpCqrsTier.STAGE.value,
            "dispatched_externally": False,
            **res,
            "etag": etag,
        }

    # ========================================================================
    # `APPROVE` Tier (`11`) — Cryptographic Signature + CAS + Audit + Outbox
    # ========================================================================

    async def mail_dispatch_approved_reply(
        self,
        ctx: SecurityContext,
        *,
        thread_id: str,
        draft_id: str,
        expected_draft_version: int,
        human_approval_signature: str,
        dispatch_mode: str = "SEND_30S_UNDO",
        unshared_link_action: str = "BLOCK_AWAITING_CHOICE",
        acknowledge_amount_mismatch: bool = False,
        tenant_id: str | None = None,
        user_id: int | None = None,
    ) -> dict[str, Any]:
        """`11` (`APPROVE`): Verify `HMAC-SHA256` signature (`403`), CAS (`409`), Audit & enqueue Outbox."""
        tid, uid = self._authorize_and_resolve_caller(
            ctx,
            "mail_dispatch_approved_reply",
            untrusted_tenant_id=tenant_id,
            untrusted_user_id=user_id,
        )
        disp_enum = DraftDispatchMode(dispatch_mode.strip().upper())
        link_enum = UnsharedLinkAction(unshared_link_action.strip().upper())

        # 1. Verify cryptographic HMAC-SHA256 human_approval_signature FIRST (`HTTP 403` on fail!)
        clean_sig = (human_approval_signature or "").strip().lower()
        expected_sig = compute_mcp_human_approval_signature(
            tenant_id=tid,
            user_id=uid,
            thread_id=thread_id,
            draft_id=draft_id,
            expected_draft_version=expected_draft_version,
            dispatch_mode=disp_enum,
            secret_key=self._approval_secret,
        )
        if not clean_sig or not hmac.compare_digest(clean_sig, expected_sig):
            raise MissingApprovalSignatureError(
                "MCP mail_dispatch_approved_reply requires a valid HMAC-SHA256 human_approval_signature.",
                details={
                    "thread_id": thread_id,
                    "draft_id": draft_id,
                    "expected_draft_version": expected_draft_version,
                },
            )

        now_utc = self.clock.now_utc()
        card_svc = self._desktop_service.card_service
        keys = card_svc.resolve_keys(tid, uid)
        overlay = card_svc.get_thread_overlay(tid, uid, thread_id)

        # 2. Enforce DekScope.WORK + 7-gate outbound safety + atomic draft_version CAS (`422` / `409`)
        async with card_svc.open_vault_session(tid, uid, write=True) as session:
            thr_repo = ThreadAndEventRepo(
                session, self._desktop_service._cipher, keys, clock=self.clock
            )
            draft_repo = DraftAndChaseRepo(
                session, self._desktop_service._cipher, keys, clock=self.clock
            )
            att_repo = AttachmentAndExtLinkRepo(
                session, self._desktop_service._cipher, keys, clock=self.clock
            )
            prof_repo = VaultProfileAndConsentRepo(
                session, self._desktop_service._cipher, keys, clock=self.clock
            )

            thread = thr_repo.get_thread_by_id(thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {thread_id}")
            if thread.dek_scope != DekScope.WORK:
                raise PrivacyScopeSealedError(
                    "MCP mail_dispatch_approved_reply cannot dispatch DekScope.PERSONAL threads."
                )

            draft = draft_repo.get_draft(draft_id)
            if draft is None or draft.thread_id != thread_id:
                raise StaleCardVersionError(
                    f"Draft '{draft_id}' not found on thread '{thread_id}'.",
                    details={"draft_id": draft_id, "expected_version": expected_draft_version},
                )

            if thread.is_bcc_recipient and (
                len(draft.cc_handles) > 0 or len(draft.to_handles) > 1
            ):
                raise BccReplyLeakBlockedError(
                    "BCC confidentiality lock: multi-recipient MCP outbound dispatch blocked."
                )

            if draft.draft_version != expected_draft_version or draft.status in {
                DraftStatus.SENT,
                DraftStatus.SUPERSEDED_BY_EXTERNAL_SEND,
                DraftStatus.QUEUED_OUTBOX,
            }:
                raise StaleCardVersionError(
                    f"Stale draft version {expected_draft_version} (current {draft.draft_version}).",
                    details={
                        "draft_id": draft.draft_id,
                        "expected_version": expected_draft_version,
                        "actual_version": draft.draft_version,
                    },
                )

            chases = session.scalars(
                select(StaffChaseModel).where(StaffChaseModel.thread_id == thread_id)
            ).all()
            has_chase_mm = any(
                c.status == StaffChaseStatus.AMOUNT_MISMATCH_HOLD.value for c in chases
            )
            attachments = card_svc._load_thread_attachments(
                session, att_repo, thread_id, overlay, draft
            )
            comp_eval = evaluate_complexity_circuit_breaker(
                attachments=attachments,
                contradiction_count=overlay.contradiction_count,
                has_amount_mismatch_hold=(overlay.explicit_amount_mismatch_hold or has_chase_mm),
            )
            if (
                overlay.explicit_amount_mismatch_hold
                or has_chase_mm
                or comp_eval.complexity_mode.value == "VISUAL_CROP_REVIEW_REQUIRED"
            ) and not acknowledge_amount_mismatch:
                raise InvalidHandoverPayloadError(
                    "AMOUNT_MISMATCH_HOLD requires explicit acknowledge_amount_mismatch confirmation."
                )

            if (
                draft.draft_mode == DraftMode.OWNER_WORDS_TALKING_POINTS
                and disp_enum == DraftDispatchMode.SEND_30S_UNDO
                and "[Owner-Words Prompt" in draft.body_text
            ):
                raise InvalidHandoverPayloadError(
                    "Sensitive topic requires authoring in owner's own words before sending."
                )

            if len(draft.attached_vault_ids) == 0 and has_promised_attachment_cue(draft.body_text):
                raise MissingPromisedAttachmentError(
                    "Draft prose promises an attachment, but 0 files are attached.",
                    details={"draft_id": draft.draft_id},
                )

            profile = prof_repo.get_user_profile(uid)
            owned_doms = set(profile.owned_domains) if profile is not None else set()
            detected_urls = extract_cloud_drive_urls(draft.body_text)
            unshared_urls = list(draft.unshared_drive_urls)
            if detected_urls and not unshared_urls and draft.unshared_cloud_link_warning:
                unshared_urls = list(detected_urls)
            elif detected_urls and owned_doms:
                ext_rcpts = [
                    canonicalize_handle(h)
                    for h in (*draft.to_handles, *draft.cc_handles)
                    if "@" in h and canonicalize_handle(h).rsplit("@", 1)[1] not in owned_doms
                ]
                if ext_rcpts and draft.unshared_cloud_link_warning:
                    unshared_urls = list(detected_urls)

            if (
                (draft.unshared_cloud_link_warning or len(unshared_urls) > 0)
                and link_enum == UnsharedLinkAction.BLOCK_AWAITING_CHOICE
            ):
                raise UnsharedExternalLinkBlockedError(
                    "External cloud link lacks recipient read ACL clearance.",
                    details={"unshared_urls": unshared_urls},
                )

            target_status = (
                DraftStatus.NATIVE_DRAFT_STAGED
                if disp_enum == DraftDispatchMode.STAGE_NATIVE_DRAFT
                else DraftStatus.QUEUED_OUTBOX
            )
            cas_draft = draft_repo.compare_and_swap_draft_status(
                draft.draft_id,
                expected_version=expected_draft_version,
                new_status=target_status,
                clear_send_after=True,
                now_utc=now_utc,
            )

            outbox_target = (
                "gmail_native_draft"
                if disp_enum == DraftDispatchMode.STAGE_NATIVE_DRAFT
                else "gmail_send"
            )
            outbox_item_id = self._outbox_queue().enqueue(
                app_id=APP_ID,
                target=outbox_target,
                payload={
                    "tenant_id": tid,
                    "user_id": uid,
                    "thread_id": thread_id,
                    "external_thread_id": overlay.external_thread_id,
                    "draft_id": cas_draft.draft_id,
                    "draft_version": cas_draft.draft_version,
                    "dispatch_mode": disp_enum.value,
                    "to_handles": list(cas_draft.to_handles),
                    "cc_handles": list(cas_draft.cc_handles),
                    "subject": cas_draft.subject,
                    "body_text": cas_draft.body_text,
                    "queued_at_utc": format_utc_iso(now_utc),
                },
                item_id=f"mo2_mcp_{cas_draft.draft_id}_v{cas_draft.draft_version}",
            )

            if disp_enum != DraftDispatchMode.STAGE_NATIVE_DRAFT:
                thr_repo.upsert_thread(
                    external_thread_id=overlay.external_thread_id,
                    channel=thread.channel,
                    dek_scope=thread.dek_scope,
                    ui_zone=UiZone.BRIEFING_WAITING,
                    workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
                    recipient_action=thread.recipient_action,
                    urgency_tier=thread.urgency_tier,
                    subject=thread.subject,
                    project_id=thread.project_id,
                    situation_id=thread.situation_id,
                    managerial_mode=thread.managerial_mode,
                    ball_in_court=BallInCourt.COUNTERPARTY,
                    pre_t0_bucket=thread.pre_t0_bucket,
                    is_bcc_recipient=thread.is_bcc_recipient,
                    allow_one_tap_approve=False,
                    sla_due_utc=thread.sla_due_utc,
                    resurface_at_utc=thread.resurface_at_utc,
                    desktop_staged_slot_utc=thread.desktop_staged_slot_utc,
                    card_summary=thread.card_summary,
                    precomputed_diff=thread.precomputed_diff,
                    cnt_rev_rows=thread.cnt_rev_rows,
                    loss_aversion_banner=thread.loss_aversion_banner,
                    thread_id=thread.thread_id,
                    now_utc=now_utc,
                )

        # 3. Record immutable SHA-256 AuditEngine proof (`STEP_05B` § 3)
        audit_rec = self._audit().record_event(
            action_type="MCP_DISPATCH_APPROVED_REPLY",
            payload_summary={
                "tenant_id": tid,
                "user_id": uid,
                "thread_id": thread_id,
                "draft_id": cas_draft.draft_id,
                "draft_version": cas_draft.draft_version,
                "dispatch_mode": disp_enum.value,
                "outbox_item_id": outbox_item_id,
                "signature_sha256": hashlib.sha256(clean_sig.encode("ascii")).hexdigest(),
            },
            operator_id=str(ctx.principal_id),
        )

        etag = format_card_etag(thread_id, cas_draft.draft_version)
        return {
            "tool": "mail_dispatch_approved_reply",
            "cqrs_tier": McpCqrsTier.APPROVE.value,
            "status": cas_draft.status.value,
            "outbox_item_id": outbox_item_id,
            "audit_record_hash": audit_rec.record_hash,
            "draft": cas_draft.model_dump(mode="json"),
            "etag": etag,
        }

    # ========================================================================
    # Manifest Registration Helper (`BaseApplication.get_mcp_tools()`)
    # ========================================================================

    def get_mcp_tools(self) -> list[dict[str, Any]]:
        """Return exact `11` MCP tool descriptors for `BaseApplication.get_mcp_tools()`."""
        specs: list[tuple[str, str, Any, dict[str, Any]]] = [
            (
                "mail_get_action_queue",
                "Read WORK-scoped priority action queue threads with Bcc handles redacted.",
                self.mail_get_action_queue,
                {
                    "type": "object",
                    "properties": {
                        "ui_zone": {"type": "string"},
                        "limit": {"type": "integer"},
                    },
                },
            ),
            (
                "mail_get_contact_360_dossier",
                "Read 360-degree WORK-scoped contact dossier, CRM summary, and open commitments.",
                self.mail_get_contact_360_dossier,
                {
                    "type": "object",
                    "required": ["handle_or_contact_id"],
                    "properties": {"handle_or_contact_id": {"type": "string"}},
                },
            ),
            (
                "mail_search_hybrid_context",
                "Search 4-Way RRF hybrid context and permitted K1 wiki chunks (WORK scope only).",
                self.mail_search_hybrid_context,
                {
                    "type": "object",
                    "required": ["query"],
                    "properties": {
                        "query": {"type": "string"},
                        "situation_id": {"type": "string"},
                        "top_k": {"type": "integer"},
                    },
                },
            ),
            (
                "mail_list_commitments",
                "List WORK-scoped commitments filtered by direction, status, situation, or thread.",
                self.mail_list_commitments,
                {
                    "type": "object",
                    "properties": {
                        "direction": {"type": "string"},
                        "status": {"type": "string"},
                        "situation_id": {"type": "string"},
                        "thread_id": {"type": "string"},
                    },
                },
            ),
            (
                "mail_stage_guided_reply",
                "Stage a safety-verified reply draft in vault without sending external email.",
                self.mail_stage_guided_reply,
                {
                    "type": "object",
                    "required": ["thread_id", "raw_voice_gist"],
                    "properties": {
                        "thread_id": {"type": "string"},
                        "raw_voice_gist": {"type": "string"},
                        "reply_all": {"type": "boolean"},
                    },
                },
            ),
            (
                "mail_stage_staff_one_tap_ask",
                "Stage a redacted 1-line internal O1 staff chase awaiting owner 1-tap approval.",
                self.mail_stage_staff_one_tap_ask,
                {
                    "type": "object",
                    "required": ["thread_id", "delegate_handle", "redacted_question_1line"],
                    "properties": {
                        "thread_id": {"type": "string"},
                        "delegate_handle": {"type": "string"},
                        "redacted_question_1line": {"type": "string"},
                        "delivery_channel": {"type": "string"},
                    },
                },
            ),
            (
                "mail_link_external_work_item",
                "Export/link a sanitized WORK item to Jira, Linear, Asana, ClickUp, or CRM.",
                self.mail_link_external_work_item,
                {
                    "type": "object",
                    "required": ["thread_id", "provider", "target_key"],
                    "properties": {
                        "thread_id": {"type": "string"},
                        "provider": {"type": "string"},
                        "target_key": {"type": "string"},
                        "title": {"type": "string"},
                        "note_text": {"type": "string"},
                    },
                },
            ),
            (
                "mail_confirm_revocation_checklist",
                "Apply owner CANCEL or KEEP_OPEN confirmations on WORK revocation commitments.",
                self.mail_confirm_revocation_checklist,
                {
                    "type": "object",
                    "required": ["decisions"],
                    "properties": {"decisions": {"type": "array"}},
                },
            ),
            (
                "mail_update_screener_rule",
                "Update sender/domain screener rule while blocking PublicWebmailDomains sweeps.",
                self.mail_update_screener_rule,
                {
                    "type": "object",
                    "required": ["sender_handle_or_domain"],
                    "properties": {
                        "sender_handle_or_domain": {"type": "string"},
                        "relationship_tier": {"type": "string"},
                        "is_domain_sweep_rule": {"type": "boolean"},
                    },
                },
            ),
            (
                "mail_provide_context_or_relook",
                "Run >90d archive relook or inject an authoritative MANUAL_NOTE atom and re-stage.",
                self.mail_provide_context_or_relook,
                {
                    "type": "object",
                    "required": ["thread_id", "query_or_note"],
                    "properties": {
                        "thread_id": {"type": "string"},
                        "mode": {"type": "string"},
                        "query_or_note": {"type": "string"},
                        "entity_slot_key": {"type": "string"},
                    },
                },
            ),
            (
                "mail_dispatch_approved_reply",
                "Dispatch an approved reply requiring HMAC-SHA256 human_approval_signature and ETag CAS.",
                self.mail_dispatch_approved_reply,
                {
                    "type": "object",
                    "required": [
                        "thread_id",
                        "draft_id",
                        "expected_draft_version",
                        "human_approval_signature",
                    ],
                    "properties": {
                        "thread_id": {"type": "string"},
                        "draft_id": {"type": "string"},
                        "expected_draft_version": {"type": "integer"},
                        "human_approval_signature": {"type": "string"},
                        "dispatch_mode": {"type": "string"},
                    },
                },
            ),
        ]
        return [
            {
                "name": name,
                "cqrs_tier": MCP_TOOL_TIERS[name].value,
                "action_id": MCP_TOOL_ACTIONS[name],
                "description": desc,
                "input_schema": schema,
                "handler": handler,
            }
            for name, desc, handler, schema in specs
        ]


def build_cqrs_mcp_tools(
    server: CqrsMcpToolServer | None = None,
) -> list[dict[str, Any]]:
    """Return the `11` CQRS MCP tool manifest descriptors."""
    srv = server if server is not None else CqrsMcpToolServer()
    return srv.get_mcp_tools()


__all__ = [
    "MCP_TOOL_NAMES",
    "MCP_TOOL_TIERS",
    "MCP_TOOL_ACTIONS",
    "PublicWebmailSweepBlockedError",
    "compute_mcp_human_approval_signature",
    "CqrsMcpToolServer",
    "build_cqrs_mcp_tools",
]
