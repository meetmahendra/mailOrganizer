# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Thin `UserDecisionOrchestrator` & Host Workflow Adapter (`STEP_06` §§ 1–2).

Zero imports from `mail_organizer_v1.surfaces` (strict Level-5 peer isolation).
Coordinates synchronous owner & continuity-auditor actions inside serialized user vault
write sessions (`acquire_user_session(..., write=True)`):
1. Stage / re-synthesize draft (`stage_draft`: `PROC-C06` + `PROC-C07`).
2. Approve draft (`approve_draft`: safety checks + atomic `draft_version` CAS + `STAGE_NATIVE_DRAFT` or `SEND_30S_UNDO`).
3. Undo hold (`undo_draft`: `UNDO_HOLD -> STAGED` within `30s`, else `HTTP 409`).
4. 1-Tap Staff Ask (`dispatch_one_tap_ask`: `WHATSAPP | INTERNAL_EMAIL` `O1` redacted ask).
5. Revocation Checklist Confirmation (`confirm_revocation_checklist`: `apply_revocation_checklist_to_commitments`
   + `SituationStatus.REVOKED` / `ACTIVE` update).
6. Dual-Path Clue Injection (`inject_clue_or_relook`: `ARCHIVE_RELOOK` vs `AUTHORITATIVE_MANUAL_NOTE`).
7. Sanitized Connector Export (`export_work_item`: `PmTrackerPort` / `CrmProviderPort` / `CalendarProviderPort`).
8. Screener / Domain Sweep Feedback (`update_screener_rule`: `LearningFlywheel` + `PublicWebmailDomains` guard).
9. `Mode B` Continuity Handover (`execute_mode_b_handover`: `422` missing ticket/reason -> `403` `Mode A` /
   `PERSONAL` -> `WORK`-only unwrap + `AuditEngine` + optional commitment reassignment).
10. Host `get_workflow()` adapter (`async def execute(payload, context=None)`).
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import timedelta
import hashlib
import re
from typing import Any, Final, Literal
import uuid

from sqlalchemy import select
from sqlalchemy.orm import Session

from core_platform.app.outbox.queue import PlatformOutboxQueue, get_platform_outbox

from mail_organizer_v1.adapters.crm_context_adapter import ALLOWED_CRM_EXPORT_TIERS
from mail_organizer_v1.adapters.pm_tracker_adapter import (
    sanitize_pm_context_snippet,
    sanitize_title_short,
)
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.domain.triage_decision_policy import is_draft_eligible_for_thread
from mail_organizer_v1.contracts.enums import (
    AtomKind,
    AtomRelationKind,
    ChannelKind,
    DekScope,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EpistemicStatus,
    ExternalCategory,
    ExternalProviderKey,
    FactVolatility,
    LineageRelationType,
    MaxCommitmentTitleWords,
    MemoryTier,
    Polarity,
    RelationshipTier,
    SituationStatus,
    StaffChaseChannel,
    StaffChaseStatus,
    UndoHoldSeconds,
    UnsharedLinkAction,
)
from mail_organizer_v1.contracts.envelopes import (
    CntRevDiffRow,
    RawIngressEnvelope,
    RevocationChecklistItem,
    StagedDraftDto,
    VoiceGistPill,
    canonicalize_slot_family_within_situation,
    extract_decimal_safe_questions,
    extract_topic_slot_facets,
    format_trusted_atoms_xml,
    select_winning_active_atoms,
    slot_matches_facets,
    transcript_has_facet_parameter,
)
from mail_organizer_v1.contracts.errors import (
    BccReplyLeakBlockedError,
    CrmExportPrivacyBlockedError,
    InvalidHandoverPayloadError,
    MissingPromisedAttachmentError,
    PrivacyScopeSealedError,
    StaleDraftVersionConflictError,
    UnsharedExternalLinkBlockedError,
)
from mail_organizer_v1.contracts.ports import (
    CalendarProviderPort,
    CloudDrivePort,
    CrmProviderPort,
    MailProviderPort,
    PmTrackerPort,
    SovereignVaultPort,
    TenantOrgAndKnowledgePort,
    TriEngineInferencePort,
    VaultCipherPort,
    WhatsAppChannelPort,
)
from mail_organizer_v1.contracts.privacy import (
    ContinuityHandoverRequest,
    UnlockedVaultKeys,
    is_public_webmail_domain,
)
from mail_organizer_v1.domain.commitment_machine import (
    TERMINAL_COMMITMENT_STATUSES,
    apply_revocation_checklist_to_commitments,
)
from mail_organizer_v1.domain.gap_one_tap_chase import format_internal_email_o1_subject
from mail_organizer_v1.domain.semantic_atom_graph import (
    CandidateAtomInput,
    mutate_slot_atoms,
)
from mail_organizer_v1.drafting.bayesian_style import resolve_owner_display_name
from mail_organizer_v1.drafting.safety_verifier import (
    verify_bcc_and_hard_send_gates_on_text,
    verify_outbound_draft_safety,
)
from mail_organizer_v1.drafting.voice_gist_composer import compose_voice_gist_draft
from mail_organizer_v1.orchestrator.async_enrichment_worker import AsyncEnrichmentWorker
from mail_organizer_v1.orchestrator.learning_flywheel import LearningFlywheel
from mail_organizer_v1.orchestrator.undo_hold_coordinator import (
    APP_ID,
    UndoHoldCoordinator,
)
from mail_organizer_v1.platform_ext.vault_pool import format_utc_iso
from mail_organizer_v1.storage.ram_search_index import RamHybridSearchIndex
from mail_organizer_v1.storage.repositories import (
    AttachmentAndExtLinkRepo,
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    ProjectAndSituationRepo,
    SemanticAtomAndFactRepo,
    StaleCardVersionError,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
    assemble_four_leg_thread_evidence,
    canonicalize_handle,
    load_four_leg_drafting_bundle,
)
from mail_organizer_v1.storage.vault_models import (
    AttachmentVaultModel,
    StaffChaseModel,
    StagedDraftModel,
)

_CRM_PROVIDERS: Final[frozenset[ExternalProviderKey]] = frozenset(
    {
        ExternalProviderKey.SALESFORCE,
        ExternalProviderKey.HUBSPOT,
        ExternalProviderKey.ZOHO_CRM,
        ExternalProviderKey.PIPEDRIVE,
    }
)
_PM_PROVIDERS: Final[frozenset[ExternalProviderKey]] = frozenset(
    {
        ExternalProviderKey.JIRA,
        ExternalProviderKey.LINEAR,
        ExternalProviderKey.ASANA,
        ExternalProviderKey.CLICKUP,
    }
)


def _format_etag(thread_id: str, version: int) -> str:
    return f'"{thread_id}:v{version}"'


def _has_attachment_promise_cue(body_text: str) -> bool:
    low = (body_text or "").lower()
    return any(
        cue in low
        for cue in (
            "please find attached",
            "see attached",
            "attached herewith",
            "i have attached",
            "we have attached",
        )
    )


class UserDecisionOrchestrator:
    """Thin coordinator for owner decisions, `1-Tap` chases, revocations, exports & `Mode B` handover."""

    def __init__(
        self,
        *,
        vault_pool: SovereignVaultPort,
        tenant_service: TenantOrgAndKnowledgePort | None = None,
        mail_port: MailProviderPort | None = None,
        whatsapp_port: WhatsAppChannelPort | None = None,
        pm_port: PmTrackerPort | None = None,
        crm_port: CrmProviderPort | None = None,
        calendar_port: CalendarProviderPort | None = None,
        cloud_drive_port: CloudDrivePort | None = None,
        inference_port: TriEngineInferencePort | None = None,
        enrichment_worker: AsyncEnrichmentWorker | None = None,
        undo_coordinator: UndoHoldCoordinator | None = None,
        flywheel: LearningFlywheel | None = None,
        outbox: PlatformOutboxQueue | None = None,
        external_thread_id_resolver: Callable[[str, int, str], str] | None = None,
        sender_info_resolver: (
            Callable[[str, int, str], tuple[str, str, RelationshipTier]] | None
        ) = None,
        cipher: VaultCipherPort | None = None,
        clock: ClockPort | None = None,
        undo_window_seconds: int = UndoHoldSeconds,
    ) -> None:
        self._vault_pool = vault_pool
        self._tenant_service = tenant_service
        self._mail_port = mail_port
        self._whatsapp_port = whatsapp_port
        self._pm_port = pm_port
        self._crm_port = crm_port
        self._calendar_port = calendar_port
        self._cloud_drive_port = cloud_drive_port
        self._inference_port = inference_port
        self._worker = enrichment_worker
        self._undo_coordinator = undo_coordinator
        self._flywheel = flywheel
        self._outbox = outbox
        self._external_thread_id_resolver = external_thread_id_resolver
        self._sender_info_resolver = sender_info_resolver
        self._cipher: VaultCipherPort = cipher if cipher is not None else vault_pool
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._undo_window_seconds = max(1, int(undo_window_seconds))

    def _outbox_queue(self) -> PlatformOutboxQueue:
        return self._outbox if self._outbox is not None else get_platform_outbox()

    def _resolve_ext_tid(self, tenant_id: str, user_id: int, thread_id: str) -> str:
        if self._external_thread_id_resolver is not None:
            return self._external_thread_id_resolver(tenant_id, user_id, thread_id)
        return f"ext:{thread_id}"

    def _resolve_sender_info(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> tuple[str, str, RelationshipTier]:
        if self._sender_info_resolver is not None:
            return self._sender_info_resolver(tenant_id, user_id, thread_id)
        return ("counterparty@example.com", "Counterparty", RelationshipTier.CLIENT)

    @staticmethod
    def _latest_draft(
        session: Session,
        draft_repo: DraftAndChaseRepo,
        thread_id: str,
    ) -> StagedDraftDto | None:
        row = session.scalar(
            select(StagedDraftModel)
            .where(StagedDraftModel.thread_id == thread_id)
            .order_by(StagedDraftModel.draft_version.desc())
        )
        return draft_repo.get_draft(row.draft_id) if row is not None else None

    async def stage_draft(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        raw_voice_gist: str = "",
        pills: Sequence[VoiceGistPill] | None = None,
        to_handles: Sequence[str] | None = None,
        cc_handles: Sequence[str] = (),
        reply_all: bool = False,
        attached_vault_ids: Sequence[str] | None = None,
        expected_draft_version: int | None = None,
        if_match: str | None = None,
    ) -> dict[str, Any]:
        """Stage or re-synthesize a reply draft (`PROC-C06` + `PROC-C07`) inside `write_lock`."""
        _ = if_match
        clean_tid = tenant_id.strip()
        now_utc = self._clock.now_utc()
        sender_handle, sender_name, rcpt_tier = self._resolve_sender_info(
            clean_tid, user_id, thread_id
        )

        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=False
        ) as r_handle:
            r_session: Session = r_handle.session
            r_keys: UnlockedVaultKeys = getattr(r_handle, "keys")
            prof_repo = VaultProfileAndConsentRepo(
                r_session, self._cipher, r_keys, clock=self._clock
            )
            thr_repo = ThreadAndEventRepo(
                r_session, self._cipher, r_keys, clock=self._clock
            )
            draft_repo = DraftAndChaseRepo(
                r_session, self._cipher, r_keys, clock=self._clock
            )
            atom_repo = SemanticAtomAndFactRepo(
                r_session, self._cipher, r_keys, clock=self._clock
            )
            contact_repo = ContactAndIdentityRepo(
                r_session, self._cipher, r_keys, clock=self._clock
            )
            cmt_repo = CommitmentAndOccasionRepo(
                r_session, self._cipher, r_keys, clock=self._clock
            )

            thread = thr_repo.get_thread_by_id(thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {thread_id}")

            profile = prof_repo.get_user_profile(user_id)
            owned_domains = profile.owned_domains if profile is not None else ()
            self_aliases = profile.self_aliases if profile is not None else ()

            ov_meta = thread.overlay_meta
            ov_sh = ov_meta.get("sender_handle")
            ov_sn = ov_meta.get("sender_display_name")
            ov_tier_raw = ov_meta.get("recipient_tier")
            if isinstance(ov_sh, str) and ov_sh and ov_sh != "counterparty@example.com":
                sender_handle = ov_sh
                if isinstance(ov_sn, str) and ov_sn:
                    sender_name = ov_sn
                if isinstance(ov_tier_raw, str):
                    try:
                        rcpt_tier = RelationshipTier(ov_tier_raw)
                    except ValueError:
                        pass
            if sender_handle in ("", "counterparty@example.com"):
                resolved_cp = thr_repo.resolve_thread_counterparty(
                    thread.thread_id, self_aliases
                )
                if resolved_cp is not None:
                    sender_handle = resolved_cp.primary_handle
                    sender_name = resolved_cp.display_name
                    rcpt_tier = resolved_cp.relationship_tier

            existing = self._latest_draft(r_session, draft_repo, thread.thread_id)
            curr_ver = existing.draft_version if existing is not None else 0
            if expected_draft_version is not None and expected_draft_version != curr_ver:
                raise StaleCardVersionError(
                    f"expected_draft_version {expected_draft_version} != current {curr_ver}."
                )

            resolved_to = (
                tuple(to_handles)
                if to_handles is not None
                else (existing.to_handles if existing is not None else (sender_handle,))
            )
            resolved_cc = tuple(cc_handles)
            if thread.is_bcc_recipient and (
                reply_all or len(resolved_cc) > 0 or len(resolved_to) > 1
            ):
                raise BccReplyLeakBlockedError(
                    "BCC confidentiality lock: Reply-All and multi-recipient staging are blocked."
                )

            primary_target = resolved_to[0] if resolved_to else sender_handle
            if not is_draft_eligible_for_thread(
                ui_zone=thread.ui_zone,
                recipient_action=thread.recipient_action,
                to_handles=resolved_to,
                sender_handle=sender_handle,
                channel=thread.channel,
                workflow_state=thread.workflow_state,
                allow_sent_waiting_followup=True,
            ):
                raise InvalidHandoverPayloadError(
                    "Reply drafts are disabled for informational, swept, or automated no-reply emails.",
                    details={
                        "ui_zone": thread.ui_zone.value,
                        "workflow_state": thread.workflow_state.value,
                        "recipient_action": thread.recipient_action.value,
                        "sender_handle": sender_handle,
                        "to_handles": list(resolved_to),
                    },
                )
            rcpt_contact = (
                contact_repo.get_by_handle(primary_target) if primary_target else None
            )
            if rcpt_contact is not None:
                if sender_name in ("", "Counterparty"):
                    sender_name = rcpt_contact.display_name
                rcpt_tier = rcpt_contact.relationship_tier
            if rcpt_contact is not None and (
                reply_all or len(resolved_cc) > 0 or len(resolved_to) > 1
            ):
                occ_rows = cmt_repo.list_occasion_events(contact_id=rcpt_contact.contact_id)
                if any(o.private_1to1_only for o in occ_rows):
                    raise InvalidHandoverPayloadError(
                        "Private 1:1 check-in lock: Cc and multi-recipient staging are blocked for sensitive life events."
                    )
            resolved_att = (
                tuple(attached_vault_ids)
                if attached_vault_ids is not None
                else (existing.attached_vault_ids if existing is not None else ())
            )
            is_ext_rcpt = rcpt_tier in {
                RelationshipTier.CLIENT,
                RelationshipTier.VIP,
                RelationshipTier.VENDOR,
                RelationshipTier.OFFICIAL,
                RelationshipTier.UNSCREENED,
            }
            four_leg_bundle = load_four_leg_drafting_bundle(
                r_session,
                self._cipher,
                r_keys,
                thread_id=thread.thread_id,
                self_aliases=self_aliases,
                owned_domains=owned_domains,
                external_recipient=is_ext_rcpt,
                ram_index=getattr(r_handle, "ram_index", None),
                clock=self._clock,
                now_utc=now_utc,
            )
            active_atoms = list(four_leg_bundle.active_atoms)
            atoms_ctx_xml = four_leg_bundle.trusted_context_xml
            corrob_grounding_texts = four_leg_bundle.corroborating_grounding_texts
            thr_evs_draft = thr_repo.list_thread_events(thread.thread_id)
            inb_evs_draft = [e for e in thr_evs_draft if e.direction.value == "INBOUND"]
            latest_inbound_txt = (
                inb_evs_draft[-1].normalized_text
                if inb_evs_draft
                else (thr_evs_draft[-1].normalized_text if thr_evs_draft else "")
            )
            existing_draft_id = existing.draft_id if existing is not None else None
            prior_draft_body = existing.body_text if existing is not None else ""

        explicit_owner_name = ""
        if self._tenant_service is not None:
            for alias in self_aliases:
                if "@" in alias:
                    try:
                        om = await self._tenant_service.lookup_org_member(clean_tid, alias)
                        if om is not None and om.full_name.strip():
                            explicit_owner_name = om.full_name.strip()
                            break
                    except Exception:
                        pass
        if not explicit_owner_name:
            try:
                from core_platform.app.identity.service import get_user_identity_service

                p_user = get_user_identity_service().get_user_by_id(str(user_id))
                if p_user is not None and getattr(p_user, "full_name", None):
                    explicit_owner_name = str(p_user.full_name)
            except Exception:
                pass
        owner_display_name = resolve_owner_display_name(
            explicit_full_name=explicit_owner_name,
            self_aliases=self_aliases,
            current_title=profile.current_title if profile is not None else "",
        )

        style_prof = (
            self._flywheel.get_style_profiler_for_user(clean_tid, user_id)
            if self._flywheel is not None
            else None
        )
        raw_ov_asks = tuple(
            str(x).strip() for x in thread.overlay_meta.get("sender_asks", []) if str(x).strip()
        )
        ov_sender_asks = tuple(
            q for q in dict.fromkeys(raw_ov_asks) if len(q) >= 8 and not re.match(r"^\d+\s+", q)
        )
        if not ov_sender_asks and latest_inbound_txt:
            ov_sender_asks = extract_decimal_safe_questions(latest_inbound_txt, max_questions=5)
        ov_tone_flag = str(thread.overlay_meta.get("tone_flag") or "NEUTRAL")
        # Compose & run 7-Gate Safety Verifier OUTSIDE write_lock so CloudDriveResolver never self-deadlocks
        composed = await compose_voice_gist_draft(
            thread_id=thread.thread_id,
            parent_subject=thread.subject,
            to_handles=resolved_to,
            cc_handles=resolved_cc,
            recipient_tiers=(rcpt_tier,),
            recipient_display_name=sender_name,
            owner_display_name=owner_display_name,
            raw_voice_gist=raw_voice_gist,
            pills=pills,
            sender_asks=ov_sender_asks,
            tone_flag=ov_tone_flag,
            is_bcc_recipient=thread.is_bcc_recipient,
            reply_all_requested=reply_all,
            channel=thread.channel,
            style_profiler=style_prof,
            attached_vault_ids=resolved_att,
            inference_port=self._inference_port,
            trusted_context_xml=atoms_ctx_xml,
            inbound_body_context=latest_inbound_txt,
            previous_body_text=prior_draft_body,
            require_sys2=(
                self._inference_port is not None
                and not bool(raw_voice_gist and raw_voice_gist.strip())
                and pills is None
            ),
            now_utc=now_utc,
            draft_id=existing_draft_id,
            draft_version=curr_ver + 1,
        )
        safety_rep = await verify_outbound_draft_safety(
            composed.staged_draft,
            tenant_id=clean_tid,
            user_id=user_id,
            is_bcc_recipient=thread.is_bcc_recipient,
            allowed_bcc_reply_handle=sender_handle,
            recipient_tier=rcpt_tier,
            target_dek_scope=thread.dek_scope,
            active_atoms=active_atoms,
            source_grounding_texts=(
                latest_inbound_txt,
                raw_voice_gist,
                thread.subject,
                *corrob_grounding_texts,
            ),
            owned_domains=owned_domains,
            cloud_drive_port=self._cloud_drive_port,
            inference_port=self._inference_port,
            trusted_context_xml=atoms_ctx_xml,
            owner_override_text=raw_voice_gist,
            now_utc=now_utc,
        )

        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=True
        ) as w_handle:
            w_sess: Session = w_handle.session
            w_keys: UnlockedVaultKeys = getattr(w_handle, "keys")
            w_draft_repo = DraftAndChaseRepo(
                w_sess, self._cipher, w_keys, clock=self._clock
            )
            recheck = self._latest_draft(w_sess, w_draft_repo, thread.thread_id)
            recheck_ver = recheck.draft_version if recheck is not None else 0
            if expected_draft_version is not None and expected_draft_version != recheck_ver:
                raise StaleCardVersionError(
                    f"expected_draft_version {expected_draft_version} != current {recheck_ver}."
                )
            persisted = w_draft_repo.stage_or_bump_draft(
                safety_rep.verified_draft,
                now_utc=now_utc,
            )

        if self._undo_coordinator is not None:
            self._undo_coordinator.record_initial_ai_body(
                persisted.draft_id, persisted.body_text
            )
        etag = _format_etag(thread_id, persisted.draft_version)
        return {
            "draft": persisted.model_dump(mode="json"),
            "allow_reply_all": not thread.is_bcc_recipient,
            "etag": etag,
        }

    async def approve_draft(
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
        edited_owner_body: str | None = None,
        if_match: str | None = None,
    ) -> dict[str, Any]:
        """Approve a staged draft (`STAGE_NATIVE_DRAFT` or `SEND_30S_UNDO` grace hold)."""
        clean_tid = tenant_id.strip()
        now_utc = self._clock.now_utc()
        ext_tid = self._resolve_ext_tid(clean_tid, user_id, thread_id)

        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=True
        ) as handle:
            session: Session = handle.session
            keys: UnlockedVaultKeys = getattr(handle, "keys")
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            att_repo = AttachmentAndExtLinkRepo(session, self._cipher, keys, clock=self._clock)

            thread = thr_repo.get_thread_by_id(thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {thread_id}")
            if thread.external_thread_id:
                ext_tid = thread.external_thread_id

            draft = draft_repo.get_draft(draft_id)
            if draft is None or draft.thread_id != thread.thread_id:
                raise StaleDraftVersionConflictError(f"Draft '{draft_id}' not found.")
            if if_match is not None and if_match.strip():
                expected_etag = _format_etag(thread_id, draft.draft_version)
                if if_match.strip() != expected_etag:
                    raise StaleDraftVersionConflictError(
                        f"If-Match {if_match!r} conflicts with current ETag {expected_etag!r}."
                    )
            if draft.draft_version != expected_draft_version:
                raise StaleDraftVersionConflictError(
                    f"Expected version {expected_draft_version}, got {draft.draft_version}."
                )

            chases_open = [
                c
                for c in session.scalars(
                    select(StaffChaseModel).where(StaffChaseModel.thread_id == thread.thread_id)
                ).all()
                if c.status == StaffChaseStatus.AMOUNT_MISMATCH_HOLD.value
            ]
            has_att_mismatch = False
            for ev_r in thr_repo.list_thread_events(thread.thread_id):
                for vid_row in session.scalars(
                    select(AttachmentVaultModel.vault_file_id).where(
                        AttachmentVaultModel.source_event_id == ev_r.event_id
                    )
                ).all():
                    att_dto = att_repo.get_attachment(vid_row)
                    if att_dto is not None and not att_dto.arithmetic_verified:
                        has_att_mismatch = True
                        break
                if has_att_mismatch:
                    break
            if (chases_open or has_att_mismatch) and not acknowledge_amount_mismatch:
                raise InvalidHandoverPayloadError(
                    "AMOUNT_MISMATCH_HOLD: explicit acknowledge_amount_mismatch=True required before approval."
                )

            ov_bcc = tuple(str(x) for x in thread.overlay_meta.get("bcc_handles", []) if str(x).strip())
            ov_sh = str(thread.overlay_meta.get("sender_handle") or "").strip() or None
            cand_body = (
                edited_owner_body.strip()
                if edited_owner_body is not None and edited_owner_body.strip()
                else draft.body_text
            )
            verify_bcc_and_hard_send_gates_on_text(
                subject=draft.subject,
                body_text=cand_body,
                to_handles=draft.to_handles,
                cc_handles=draft.cc_handles,
                is_bcc_recipient=thread.is_bcc_recipient,
                allowed_bcc_reply_handle=ov_sh,
                bcc_handles=ov_bcc,
                reply_all_requested=reply_all,
            )

            active_expected = expected_draft_version
            if edited_owner_body is not None and edited_owner_body.strip():
                draft = draft_repo.stage_or_bump_draft(
                    draft.model_copy(
                        update={
                            "body_text": edited_owner_body.strip(),
                            "draft_mode": DraftMode.FULL_PROSE_DRAFT,
                            "status": DraftStatus.STAGED,
                        }
                    ),
                    is_user_edit=True,
                    now_utc=now_utc,
                )
                active_expected = draft.draft_version
            elif draft.status == DraftStatus.DRAFT_GENERATION_FAILED:
                raise InvalidHandoverPayloadError(
                    "Cannot approve a DRAFT_GENERATION_FAILED draft without edited_owner_body or re-staging."
                )

            if (
                len(draft.attached_vault_ids) == 0
                and _has_attachment_promise_cue(draft.body_text)
            ):
                raise MissingPromisedAttachmentError(
                    "Draft promises an attachment with 0 attached files."
                )

            if (
                draft.unshared_cloud_link_warning
                and not exclude_unshared_links
                and unshared_link_action == UnsharedLinkAction.BLOCK_AWAITING_CHOICE
            ):
                raise UnsharedExternalLinkBlockedError(
                    "Unshared external cloud link requires explicit sharing choice."
                )

            if dispatch_mode == DraftDispatchMode.STAGE_NATIVE_DRAFT:
                native_id = (
                    await self._mail_port.create_native_draft(
                        clean_tid,
                        user_id,
                        ext_tid,
                        draft.to_handles,
                        draft.cc_handles,
                        draft.subject,
                        draft.body_text,
                    )
                    if self._mail_port is not None
                    else f"native_{draft.draft_id}"
                )
                upd = draft_repo.compare_and_swap_draft_status(
                    draft.draft_id,
                    expected_version=active_expected,
                    new_status=DraftStatus.NATIVE_DRAFT_STAGED,
                    clear_send_after=True,
                    native_draft_id=native_id,
                    now_utc=now_utc,
                )
                etag = _format_etag(thread.thread_id, upd.draft_version)
                return {
                    "status": upd.status.value,
                    "native_draft_id": native_id,
                    "draft": upd.model_dump(mode="json"),
                    "etag": etag,
                }

            send_after = now_utc + timedelta(seconds=self._undo_window_seconds)
            upd = draft_repo.compare_and_swap_draft_status(
                draft.draft_id,
                expected_version=active_expected,
                new_status=DraftStatus.UNDO_HOLD,
                send_after_utc=send_after,
                now_utc=now_utc,
            )
            etag = _format_etag(thread.thread_id, upd.draft_version)
            return {
                "status": upd.status.value,
                "send_after_utc": send_after.isoformat(),
                "undo_window_seconds": UndoHoldSeconds,
                "draft": upd.model_dump(mode="json"),
                "etag": etag,
            }

    async def undo_draft(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        draft_id: str | None = None,
        expected_draft_version: int | None = None,
    ) -> dict[str, Any]:
        """Revert `UNDO_HOLD -> STAGED` within the `30s` grace window (`HTTP 409` if expired)."""
        clean_tid = tenant_id.strip()
        now_utc = self._clock.now_utc()

        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=True
        ) as handle:
            session: Session = handle.session
            keys: UnlockedVaultKeys = getattr(handle, "keys")
            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            draft = (
                draft_repo.get_draft(draft_id)
                if draft_id is not None
                else self._latest_draft(session, draft_repo, thread_id)
            )
            if draft is None or draft.thread_id != thread_id:
                raise StaleCardVersionError("No active draft found to undo.")
            if (
                expected_draft_version is not None
                and draft.draft_version != expected_draft_version
            ):
                raise StaleCardVersionError("Stale draft version on undo.")
            if (
                draft.status != DraftStatus.UNDO_HOLD
                or draft.send_after_utc is None
                or now_utc >= draft.send_after_utc
            ):
                raise StaleCardVersionError("Undo grace window has already elapsed.")

            reverted = draft_repo.compare_and_swap_draft_status(
                draft.draft_id,
                expected_version=draft.draft_version,
                new_status=DraftStatus.STAGED,
                clear_send_after=True,
                now_utc=now_utc,
            )
            etag = _format_etag(thread_id, reverted.draft_version)
            return {
                "status": reverted.status.value,
                "draft": reverted.model_dump(mode="json"),
                "etag": etag,
            }

    async def dispatch_one_tap_ask(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        chase_ids: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """Dispatch `1-Tap` redacted staff/delegate chases over `WHATSAPP` or `INTERNAL_EMAIL` (`O1`)."""
        clean_tid = tenant_id.strip()
        now_utc = self._clock.now_utc()

        pending_specs: list[tuple[str, StaffChaseChannel, str, str, DekScope]] = []
        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=False
        ) as r_handle:
            r_sess: Session = r_handle.session
            r_keys: UnlockedVaultKeys = getattr(r_handle, "keys")
            thr_repo = ThreadAndEventRepo(r_sess, self._cipher, r_keys, clock=self._clock)
            draft_repo = DraftAndChaseRepo(
                r_sess, self._cipher, r_keys, clock=self._clock
            )
            contact_repo = ContactAndIdentityRepo(
                r_sess, self._cipher, r_keys, clock=self._clock
            )
            prof_repo = VaultProfileAndConsentRepo(
                r_sess, self._cipher, r_keys, clock=self._clock
            )

            thread = thr_repo.get_thread_by_id(thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {thread_id}")

            profile = prof_repo.get_user_profile(user_id)
            last_wa_utc = profile.last_wa_inbound_utc if profile is not None else None
            parent_subject = thread.subject

            stmt = select(StaffChaseModel).where(
                StaffChaseModel.thread_id == thread.thread_id,
                StaffChaseModel.status == StaffChaseStatus.STAGED_AWAITING_TAP.value,
            )
            if chase_ids:
                stmt = stmt.where(StaffChaseModel.chase_id.in_(list(chase_ids)))
            rows = r_sess.scalars(stmt).all()
            scope = draft_repo._resolve_thread_scope(thread.thread_id)
            for row in rows:
                decoded = draft_repo._decode_chase(row, scope)
                contact = contact_repo.get_by_id(decoded.staff_contact_id)
                target_handle = (
                    contact.primary_handle
                    if contact is not None and contact.primary_handle
                    else decoded.staff_contact_id
                )
                pending_specs.append(
                    (
                        decoded.chase_id,
                        decoded.delivery_channel,
                        target_handle,
                        decoded.redacted_question,
                        scope,
                    )
                )

        # Dispatch external WhatsApp / INTERNAL_EMAIL messages OUTSIDE write_lock
        dispatched_pairs: list[tuple[str, StaffChaseChannel, str, DekScope]] = []
        for c_id, deliv_ch, target_handle, red_q, scope in pending_specs:
            if (
                deliv_ch == StaffChaseChannel.WHATSAPP
                and self._whatsapp_port is not None
                and target_handle.startswith("+")
            ):
                outbound_msg_id = await self._whatsapp_port.send_session_or_template_msg(
                    clean_tid,
                    user_id,
                    target_handle,
                    red_q,
                    last_wa_utc,
                    now_utc,
                )
            elif (
                deliv_ch == StaffChaseChannel.INTERNAL_EMAIL
                and self._mail_port is not None
            ):
                o1_subj = format_internal_email_o1_subject(parent_subject)
                outbound_msg_id = await self._mail_port.send_mime_message(
                    clean_tid,
                    user_id,
                    f"o1:{c_id}",
                    (target_handle,),
                    (),
                    o1_subj,
                    red_q,
                )
            else:
                outbound_msg_id = f"o1_msg_{c_id}"
            dispatched_pairs.append((c_id, deliv_ch, outbound_msg_id, scope))

        dispatched: list[dict[str, str]] = []
        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=True
        ) as w_handle:
            w_sess: Session = w_handle.session
            w_keys: UnlockedVaultKeys = getattr(w_handle, "keys")
            w_draft_repo = DraftAndChaseRepo(
                w_sess, self._cipher, w_keys, clock=self._clock
            )
            for c_id, deliv_ch, outbound_msg_id, scope in dispatched_pairs:
                w_row = w_sess.get(StaffChaseModel, c_id)
                if w_row is None:
                    continue
                w_row.status = StaffChaseStatus.PENDING_REPLY.value
                w_row.outbound_msg_id_enc = w_draft_repo._enc(
                    outbound_msg_id,
                    "mo2_staff_chases",
                    c_id,
                    "outbound_msg_id_enc",
                    scope,
                )
                dispatched.append(
                    {
                        "chase_id": c_id,
                        "channel": deliv_ch.value,
                        "status": StaffChaseStatus.PENDING_REPLY.value,
                        "outbound_msg_id": outbound_msg_id,
                    }
                )

        return {
            "status": "ONE_TAP_ASKS_DISPATCHED",
            "dispatched_chases": dispatched,
        }

    async def confirm_revocation_checklist(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        decisions: Sequence[RevocationChecklistItem | Mapping[str, Any]],
        supersede_cancelled: bool = False,
    ) -> dict[str, Any]:
        """Apply owner `RevocationChecklistItem` decisions (`CANCEL` vs `KEEP_OPEN`) in `vault.db`."""
        clean_tid = tenant_id.strip()
        now_utc = self._clock.now_utc()
        parsed_items: list[RevocationChecklistItem] = []
        for raw_item in decisions:
            if isinstance(raw_item, RevocationChecklistItem):
                parsed_items.append(raw_item)
            else:
                cid = str(raw_item.get("commitment_id", "")).strip()
                keep_val = raw_item.get("keep_open")
                if keep_val is None:
                    keep_val = raw_item.get("owner_selected_keep")
                rec_act: Literal["CANCEL", "KEEP_OPEN"] = (
                    "KEEP_OPEN" if bool(keep_val) else "CANCEL"
                )
                parsed_items.append(
                    RevocationChecklistItem(
                        commitment_id=cid,
                        title_short=str(raw_item.get("title_short") or "Commitment"),
                        recommended_action=rec_act,
                        owner_selected_keep=bool(keep_val) if keep_val is not None else None,
                    )
                )

        cancelled_ids: list[str] = []
        kept_ids: list[str] = []

        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=True
        ) as handle:
            keys: UnlockedVaultKeys = getattr(handle, "keys")
            thr_repo = ThreadAndEventRepo(handle.session, self._cipher, keys, clock=self._clock)
            cmt_repo = CommitmentAndOccasionRepo(
                handle.session, self._cipher, keys, clock=self._clock
            )
            proj_repo = ProjectAndSituationRepo(
                handle.session, self._cipher, keys, clock=self._clock
            )

            thread = thr_repo.get_thread_by_id(thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {thread_id}")

            target_revoked_sit_id: str | None = thread.situation_id
            successor_sit_id: str | None = None
            if thread.situation_id is not None:
                in_edges = [
                    e
                    for e in proj_repo.list_lineage_edges(child_situation_id=thread.situation_id)
                    if e.relation_type == LineageRelationType.REVOKES_AND_SUCCEEDS
                ]
                out_edges = [
                    e
                    for e in proj_repo.list_lineage_edges(parent_situation_id=thread.situation_id)
                    if e.relation_type == LineageRelationType.REVOKES_AND_SUCCEEDS
                ]
                if in_edges:
                    target_revoked_sit_id = in_edges[-1].parent_situation_id
                    successor_sit_id = thread.situation_id
                elif out_edges:
                    target_revoked_sit_id = thread.situation_id
                    successor_sit_id = out_edges[-1].child_situation_id

            existing_cmts = (
                cmt_repo.list_commitments_by_filter(situation_id=target_revoked_sit_id)
                if target_revoked_sit_id is not None
                else cmt_repo.list_commitments_by_filter(thread_id=thread.thread_id)
            )
            updated_cmts = apply_revocation_checklist_to_commitments(
                existing_cmts,
                parsed_items,
                supersede_cancelled=supersede_cancelled,
            )
            for upd in updated_cmts:
                if upd.status in TERMINAL_COMMITMENT_STATUSES:
                    cmt_repo.upsert_commitment(upd)
                    cancelled_ids.append(upd.commitment_id)
                else:
                    reparented = (
                        upd.model_copy(update={"situation_id": successor_sit_id})
                        if successor_sit_id is not None
                        else upd
                    )
                    cmt_repo.upsert_commitment(reparented)
                    kept_ids.append(reparented.commitment_id)

            if target_revoked_sit_id is not None:
                sit = proj_repo.get_situation(target_revoked_sit_id)
                if sit is not None:
                    next_sit_status = (
                        SituationStatus.SUPERSEDED_BY_CHAIN
                        if successor_sit_id is not None
                        else (SituationStatus.ACTIVE if kept_ids else SituationStatus.REVOKED)
                    )
                    proj_repo.create_or_update_situation(
                        canonical_title=sit.canonical_title,
                        dek_scope=sit.dek_scope,
                        status=next_sit_status,
                        project_id=sit.project_id,
                        anchor_entities=sit.anchor_entities,
                        indep_corroboration_count=sit.indep_corroboration_count,
                        sources_badge=sit.sources_badge,
                        situation_id=sit.situation_id,
                        last_activity_utc=now_utc,
                    )

        return {
            "status": "REVOCATION_CONFIRMED",
            "thread_id": thread_id,
            "cancelled_commitment_ids": cancelled_ids,
            "kept_open_commitment_ids": kept_ids,
        }

    async def inject_clue_or_relook(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        mode: str = "AUTHORITATIVE_MANUAL_NOTE",
        query_or_note: str = "",
        entity_slot_key: str = "manual_context_note",
        if_match: str | None = None,
    ) -> dict[str, Any]:
        """Execute dual-path Clue Injection (`ARCHIVE_RELOOK` vs `AUTHORITATIVE_MANUAL_NOTE`)."""
        clean_tid = tenant_id.strip()
        now_utc = self._clock.now_utc()
        clean_mode = mode.strip().upper() or "AUTHORITATIVE_MANUAL_NOTE"
        clean_text = query_or_note.strip()
        if not clean_text:
            raise ValueError("query_or_note must not be empty.")
        ext_tid = self._resolve_ext_tid(clean_tid, user_id, thread_id)

        if clean_mode == "ARCHIVE_RELOOK":
            async with self._vault_pool.acquire_user_session(
                clean_tid, user_id, write=True
            ) as handle:
                session: Session = handle.session
                keys: UnlockedVaultKeys = getattr(handle, "keys")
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
                        clean_tid, user_id, clean_text, max_results=10
                    )
                    if self._mail_port is not None
                    else []
                )
            gist_seed = rrf_hits[0].snippet_text if rrf_hits else clean_text
            staged = await self.stage_draft(
                tenant_id=clean_tid,
                user_id=user_id,
                thread_id=thread_id,
                raw_voice_gist=gist_seed,
                if_match=if_match,
            )
            return {
                "mode": "ARCHIVE_RELOOK",
                "rrf_hits": [h.model_dump(mode="json") for h in rrf_hits],
                "archive_messages_found": len(archive_envelopes),
                "draft": staged["draft"],
                "etag": staged["etag"],
            }

        clean_slot = entity_slot_key.strip() or "manual_context_note"
        superseded_ids: list[str] = []
        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=True
        ) as handle:
            session = handle.session
            keys = getattr(handle, "keys")
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            atom_repo = SemanticAtomAndFactRepo(session, self._cipher, keys, clock=self._clock)
            proj_repo = ProjectAndSituationRepo(session, self._cipher, keys, clock=self._clock)

            thread = thr_repo.get_thread_by_id(thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {thread_id}")
            if thread.external_thread_id:
                ext_tid = thread.external_thread_id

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
                clean_slot, situation_id=sit_id
            )
            mut_res = mutate_slot_atoms(
                existing_active,
                CandidateAtomInput(
                    atom_id=f"atom_manual_{uuid.uuid4().hex[:10]}",
                    source_event_id=f"manual_note:{thread_id}:{int(now_utc.timestamp())}",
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
                ),
            )
            inserted_atom = atom_repo.insert_atom(
                mut_res.inserted_atom, recorded_at_utc=now_utc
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
                external_thread_id=ext_tid,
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

        staged = await self.stage_draft(
            tenant_id=clean_tid,
            user_id=user_id,
            thread_id=thread_id,
            raw_voice_gist=clean_text,
            if_match=if_match,
        )
        return {
            "mode": "AUTHORITATIVE_MANUAL_NOTE",
            "inserted_atom": inserted_atom.model_dump(mode="json"),
            "superseded_atom_ids": superseded_ids,
            "draft": staged["draft"],
            "etag": staged["etag"],
        }

    async def export_work_item(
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
        """Export sanitized work item to PM Tracker, Calendar, or CRM (`422` on `PERSONAL` or `Bcc:`)."""
        clean_tid = tenant_id.strip()
        now_utc = self._clock.now_utc()
        _, _, default_rcpt_tier = self._resolve_sender_info(clean_tid, user_id, thread_id)

        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=False
        ) as r_handle:
            r_sess: Session = r_handle.session
            r_keys: UnlockedVaultKeys = getattr(r_handle, "keys")
            thr_repo = ThreadAndEventRepo(r_sess, self._cipher, r_keys, clock=self._clock)
            thread = thr_repo.get_thread_by_id(thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {thread_id}")

        if thread.dek_scope != DekScope.WORK:
            raise CrmExportPrivacyBlockedError(
                "External export blocked: PERSONAL-scoped threads cannot be exported."
            )
        if thread.is_bcc_recipient:
            raise CrmExportPrivacyBlockedError(
                "External export blocked: BCC-received threads cannot be exported."
            )

        eff_title = sanitize_title_short(
            title or thread.subject,
            max_words=MaxCommitmentTitleWords,
        )
        eff_note = sanitize_pm_context_snippet(
            note_text or thread.card_summary or thread.subject
        )
        clean_target = target_key.strip() or f"{provider.value}:{thread_id}"

        # Execute external CRM / Calendar / PM adapter calls OUTSIDE write_lock
        if provider in _CRM_PROVIDERS:
            eff_tier = relationship_tier or default_rcpt_tier
            if eff_tier not in ALLOWED_CRM_EXPORT_TIERS:
                raise CrmExportPrivacyBlockedError(
                    f"CRM export blocked for relationship_tier '{eff_tier.value}'."
                )
            if self._crm_port is not None:
                outbox_id = await self._crm_port.append_approved_deal_note(
                    clean_tid,
                    user_id,
                    provider,
                    clean_target,
                    eff_note,
                    thread.dek_scope.value,
                )
            else:
                digest = hashlib.sha256(
                    f"{clean_tid}|{user_id}|{provider.value}|{clean_target}|{eff_note}".encode(
                        "utf-8"
                    )
                ).hexdigest()[:16]
                outbox_id = self._outbox_queue().enqueue(
                    app_id=APP_ID,
                    target=provider.value,
                    payload={
                        "tenant_id": clean_tid,
                        "user_id": user_id,
                        "provider": provider.value,
                        "deal_id": clean_target,
                        "thread_id": thread_id,
                        "note_text": eff_note,
                        "dek_scope": DekScope.WORK.value,
                    },
                    item_id=f"mo2_crm_{provider.value}_{clean_target}_{digest}",
                )
            async with self._vault_pool.acquire_user_session(
                clean_tid, user_id, write=True
            ) as w_handle:
                ext_repo = AttachmentAndExtLinkRepo(
                    w_handle.session,
                    self._cipher,
                    getattr(w_handle, "keys"),
                    clock=self._clock,
                )
                link = ext_repo.upsert_external_link(
                    local_entity_type="THREAD",
                    local_entity_id=thread_id,
                    provider_key=provider,
                    external_key=clean_target,
                    external_url=f"https://crm.{provider.value}.local/deals/{clean_target}",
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

        if provider == ExternalProviderKey.GOOGLE_CALENDAR:
            slot_utc = (
                await self._calendar_port.find_next_free_desktop_slot(
                    clean_tid, user_id, now_utc
                )
                if self._calendar_port is not None
                else now_utc
            )
            async with self._vault_pool.acquire_user_session(
                clean_tid, user_id, write=True
            ) as w_handle:
                ext_repo = AttachmentAndExtLinkRepo(
                    w_handle.session,
                    self._cipher,
                    getattr(w_handle, "keys"),
                    clock=self._clock,
                )
                link = ext_repo.upsert_external_link(
                    local_entity_type="THREAD",
                    local_entity_id=thread_id,
                    provider_key=provider,
                    external_key=clean_target,
                    external_url=f"https://calendar.google.com/calendar/r/eventedit/{clean_target}",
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

        pm_queued_via_fallback = False
        if self._pm_port is not None:
            try:
                pm_res = await self._pm_port.create_or_comment_issue(
                    clean_tid,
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
                outbox_id = str(
                    pm_res.get("outbox_item_id")
                    or f"mo2_pm_{provider.value}_{commitment_id or ext_key}"
                )
            except Exception:
                pm_queued_via_fallback = True

        if self._pm_port is None or pm_queued_via_fallback:
            ext_key = f"{clean_target.upper()}-{(commitment_id or thread_id)[-4:].upper()}"
            ext_url = f"https://pm.{provider.value}.local/browse/{ext_key}"
            outbox_id = self._outbox_queue().enqueue(
                app_id=APP_ID,
                target=provider.value,
                payload={
                    "tenant_id": clean_tid,
                    "user_id": user_id,
                    "provider": provider.value,
                    "project_or_issue_key": clean_target,
                    "commitment_id": commitment_id,
                    "title_short": eff_title,
                    "sanitized_context_snippet": eff_note,
                },
                item_id=f"mo2_pm_{provider.value}_{commitment_id or thread_id}",
            )

        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=True
        ) as w_handle:
            ext_repo = AttachmentAndExtLinkRepo(
                w_handle.session,
                self._cipher,
                getattr(w_handle, "keys"),
                clock=self._clock,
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

    async def update_screener_rule(
        self,
        *,
        tenant_id: str,
        user_id: int,
        sender_handle: str,
        sweep_entire_domain: bool = False,
        target_tier: RelationshipTier = RelationshipTier.BULK_SWEEP,
    ) -> dict[str, Any]:
        """Update sender/domain screener disposition via `LearningFlywheel`, blocking public webmail domains."""
        canon = canonicalize_handle(sender_handle)
        if not canon:
            raise ValueError("sender_handle must not be empty.")
        domain = canon.rsplit("@", 1)[1] if "@" in canon else ""
        if sweep_entire_domain and (not domain or is_public_webmail_domain(domain)):
            raise InvalidHandoverPayloadError(
                f"Domain-level sweep is prohibited for public webmail domain '{domain}'."
            )

        if self._flywheel is not None:
            outcome = await self._flywheel.record_feedback(
                tenant_id=tenant_id.strip(),
                user_id=user_id,
                sender_handle=canon,
                recipient_tier=target_tier,
                channel=ChannelKind.EMAIL,
                owner_swept_sender=(target_tier == RelationshipTier.BULK_SWEEP),
                owner_swept_entire_domain=sweep_entire_domain,
            )
            return {
                "status": "SCREENER_RULE_UPDATED",
                "sender_handle": canon,
                "domain_sweep_applied": outcome.added_swept_domain is not None,
                "public_domain_sweep_blocked": False,
            }

        return {
            "status": "SCREENER_RULE_UPDATED",
            "sender_handle": canon,
            "domain_sweep_applied": sweep_entire_domain,
            "public_domain_sweep_blocked": False,
        }

    async def execute_mode_b_handover(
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
        new_sponsor_user_id: int | None = None,
    ) -> dict[str, Any]:
        """Execute `Mode B` Continuity Handover (`422` missing ticket -> `403` `Mode A`/`PERSONAL` -> `200`)."""
        clean_tid = tenant_id.strip()
        now_utc = self._clock.now_utc()

        if not dual_control_confirmed:
            raise InvalidHandoverPayloadError(
                "Continuity handover requires explicit dual-control approval confirmation."
            )
        if self._tenant_service is None:
            raise PrivacyScopeSealedError("TenantOrgAndKnowledgePort is not configured.")

        req = ContinuityHandoverRequest(
            tenant_id=clean_tid,
            admin_user_id=admin_user_id,
            target_user_id=target_user_id,
            backup_assignee_email=backup_assignee_email.strip(),
            reason_code=reason_code.strip(),
            ticket_reference=ticket_reference.strip(),
        )
        unlocked_work_keys = await self._tenant_service.open_mode_b_handover_lease(
            req, now_utc
        )

        if requested_scope.strip().upper() == DekScope.PERSONAL.value:
            raise PrivacyScopeSealedError(
                "DekScope.PERSONAL is cryptographically sealed and can never be unwrapped under Mode B handover."
            )

        reassigned_count = 0
        if new_sponsor_user_id is not None:
            async with self._vault_pool.acquire_user_session(
                clean_tid, target_user_id, write=True
            ) as handle:
                keys: UnlockedVaultKeys = getattr(handle, "keys")
                cmt_repo = CommitmentAndOccasionRepo(
                    handle.session, self._cipher, keys, clock=self._clock
                )
                reassigned_count = cmt_repo.reassign_work_commitments(
                    new_sponsor_user_id=new_sponsor_user_id
                )

        return {
            "status": "MODE_B_HANDOVER_ACTIVE",
            "tenant_id": clean_tid,
            "target_user_id": target_user_id,
            "unwrapped_scope": DekScope.WORK.value,
            "personal_scope_sealed": (unlocked_work_keys.dek_personal is None),
            "lease_expires_utc": (
                format_utc_iso(unlocked_work_keys.lease_expires_utc)
                if unlocked_work_keys.lease_expires_utc is not None
                else None
            ),
            "reassigned_work_commitments": reassigned_count,
        }

    async def execute(
        self,
        payload: Mapping[str, Any],
        context: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Host `BaseApplication.get_workflow()` executor entrypoint."""
        _ = context
        action = str(payload.get("action") or "drain_queue").strip().lower()
        tenant_id = str(payload.get("tenant_id") or "default_tenant").strip()
        user_id = int(payload.get("user_id") or 1)

        if action == "ingest_envelope" and self._worker is not None:
            env = RawIngressEnvelope.model_validate(dict(payload["envelope"]))
            return await self._worker.process_omnichannel_envelope(env)

        if action == "drain_queue" and self._worker is not None:
            outcomes = await self._worker.drain_user_queue(tenant_id, user_id)
            return {"status": "OK", "outcomes": outcomes}

        if action == "stage_draft":
            return await self.stage_draft(
                tenant_id=tenant_id,
                user_id=user_id,
                thread_id=str(payload["thread_id"]),
                raw_voice_gist=str(payload.get("raw_voice_gist") or ""),
                reply_all=bool(payload.get("reply_all", False)),
            )

        if action == "approve_draft":
            return await self.approve_draft(
                tenant_id=tenant_id,
                user_id=user_id,
                thread_id=str(payload["thread_id"]),
                draft_id=str(payload["draft_id"]),
                expected_draft_version=int(payload["expected_draft_version"]),
            )

        if action == "undo_draft":
            return await self.undo_draft(
                tenant_id=tenant_id,
                user_id=user_id,
                thread_id=str(payload["thread_id"]),
                draft_id=str(payload["draft_id"]) if payload.get("draft_id") else None,
            )

        if action == "one_tap_ask":
            return await self.dispatch_one_tap_ask(
                tenant_id=tenant_id,
                user_id=user_id,
                thread_id=str(payload["thread_id"]),
            )

        if action == "confirm_revocation":
            raw_dec = payload.get("decisions", [])
            return await self.confirm_revocation_checklist(
                tenant_id=tenant_id,
                user_id=user_id,
                thread_id=str(payload["thread_id"]),
                decisions=raw_dec if isinstance(raw_dec, Sequence) else (),
            )

        if action == "sweep_undo_holds" and self._undo_coordinator is not None:
            return await self._undo_coordinator.sweep_user_undo_holds(tenant_id, user_id)

        raise ValueError(f"Unsupported MailOrganizer workflow action: {action!r}")


__all__ = ["UserDecisionOrchestrator"]
