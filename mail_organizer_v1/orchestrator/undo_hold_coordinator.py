# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Undo-Hold Grace Window Sweeper & Outbox Transmitter Dispatcher (`STEP_06` §§ 1–2).

- `UndoHoldCoordinator`:
  Sweeps expired `UNDO_HOLD` drafts (`send_after_utc <= now_utc`), re-checks native `SENT`
  drift (`MailProviderPort.has_external_sent_reply_since`), enqueues to `PlatformOutboxQueue`
  (`app_id="mail_organizer"`), and invokes `LearningFlywheel` (`PROC-C08`).
- `OutboxTransmitterDispatcher`:
  Async callable `(target, payload) -> (bool, str)` consumed by
  `core_platform.app.outbox.synchronizer.OutboxSynchronizer` to drain Gmail, `INTERNAL_EMAIL`
  `O1` staff chases, WhatsApp, Calendar, PM Tracker, and CRM items.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
import logging
from typing import Any, Final

from sqlalchemy import select
from sqlalchemy.orm import Session

from core_platform.app.outbox.queue import PlatformOutboxQueue, get_platform_outbox

from mail_organizer_v1.adapters.crm_context_adapter import CrmContextAdapter
from mail_organizer_v1.adapters.pm_tracker_adapter import PmTrackerAdapter
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    BallInCourt,
    ChannelKind,
    DekScope,
    DraftStatus,
    EventDirection,
    ExternalProviderKey,
    RelationshipTier,
    ResolutionChannelTag,
    StaffChaseStatus,
    ThreadWorkflowState,
    UiZone,
)
from mail_organizer_v1.contracts.errors import CrmExportPrivacyBlockedError
from mail_organizer_v1.contracts.ports import (
    CalendarProviderPort,
    CrmProviderPort,
    MailProviderPort,
    PmTrackerPort,
    SovereignVaultPort,
    VaultCipherPort,
    WhatsAppChannelPort,
)
from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys
from mail_organizer_v1.domain.commitment_machine import fulfill_commitment_cross_channel
from mail_organizer_v1.domain.gap_one_tap_chase import format_internal_email_o1_subject
from mail_organizer_v1.normalizers.claim_fingerprint import compute_root_claim_hash
from mail_organizer_v1.orchestrator.learning_flywheel import LearningFlywheel
from mail_organizer_v1.platform_ext.vault_pool import SovereignVaultPool, format_utc_iso, parse_utc_iso
from mail_organizer_v1.storage.repositories import (
    AttachmentAndExtLinkRepo,
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    ThreadAndEventRepo,
    canonicalize_handle,
)
from mail_organizer_v1.storage.vault_models import StaffChaseModel, StagedDraftModel

logger = logging.getLogger("mail_organizer_v1.orchestrator.outbox")

APP_ID: Final[str] = "mail_organizer"

_PM_TARGETS: Final[frozenset[str]] = frozenset(
    {
        ExternalProviderKey.JIRA.value,
        ExternalProviderKey.LINEAR.value,
        ExternalProviderKey.ASANA.value,
        ExternalProviderKey.CLICKUP.value,
    }
)
_CRM_TARGETS: Final[frozenset[str]] = frozenset(
    {
        ExternalProviderKey.SALESFORCE.value,
        ExternalProviderKey.HUBSPOT.value,
        ExternalProviderKey.ZOHO_CRM.value,
        ExternalProviderKey.PIPEDRIVE.value,
    }
)


class UndoHoldCoordinator:
    """Sweeps expired `UNDO_HOLD` drafts, checks native `SENT` drift, enqueues to outbox & runs `PROC-C08`."""

    def __init__(
        self,
        *,
        vault_pool: SovereignVaultPort,
        cipher: VaultCipherPort | None = None,
        mail_port: MailProviderPort | None = None,
        outbox: PlatformOutboxQueue | None = None,
        flywheel: LearningFlywheel | None = None,
        external_thread_id_resolver: Callable[[str, int, str], str] | None = None,
        known_users_provider: Callable[[], list[tuple[str, int]]] | None = None,
        clock: ClockPort | None = None,
        sweep_interval_seconds: float = 1.0,
    ) -> None:
        self._vault_pool = vault_pool
        self._cipher: VaultCipherPort = cipher if cipher is not None else vault_pool
        self._mail_port = mail_port
        self._outbox = outbox
        self._flywheel = flywheel
        self._external_thread_id_resolver = external_thread_id_resolver
        self._known_users_provider = known_users_provider
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._sweep_interval_seconds = max(0.05, float(sweep_interval_seconds))
        self._stop_event = asyncio.Event()
        self._baseline_ai_bodies: dict[str, str] = {}

    def record_initial_ai_body(self, draft_id: str, ai_body_text: str) -> None:
        """Record baseline AI-generated prose for `DQ1` edit-distance computation."""
        if draft_id.strip():
            self._baseline_ai_bodies[draft_id.strip()] = ai_body_text

    def _outbox_queue(self) -> PlatformOutboxQueue:
        return self._outbox if self._outbox is not None else get_platform_outbox()

    def _iter_vault_coords(self) -> list[tuple[str, int]]:
        coords: dict[tuple[str, int], None] = {}
        if self._known_users_provider is not None:
            for item in self._known_users_provider():
                coords[item] = None
        if isinstance(self._vault_pool, SovereignVaultPool):
            for known in self._vault_pool.list_known_vault_coords():
                coords[known] = None
        return list(coords.keys())

    async def sweep_user_undo_holds(
        self,
        tenant_id: str,
        user_id: int,
    ) -> dict[str, list[str]]:
        """Sweep expired `UNDO_HOLD` drafts for `(tenant_id, user_id)`.

        Returns:
            Dict with `queued_draft_ids` and `superseded_draft_ids`.
        """
        clean_tid = tenant_id.strip()
        now_utc = self._clock.now_utc()
        outbox = self._outbox_queue()
        queued_ids: list[str] = []
        superseded_ids: list[str] = []

        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=True
        ) as handle:
            session: Session = handle.session
            keys: UnlockedVaultKeys = getattr(handle, "keys")
            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            contact_repo = ContactAndIdentityRepo(session, self._cipher, keys, clock=self._clock)

            rows = session.scalars(
                select(StagedDraftModel).where(
                    StagedDraftModel.status == DraftStatus.UNDO_HOLD.value
                )
            ).all()

            for row in rows:
                draft = draft_repo.get_draft(row.draft_id)
                if (
                    draft is None
                    or draft.send_after_utc is None
                    or now_utc < draft.send_after_utc
                ):
                    continue

                thread = thr_repo.get_thread_by_id(draft.thread_id)
                ext_thread_id = (
                    thread.external_thread_id
                    if thread is not None and thread.external_thread_id
                    else (
                        self._external_thread_id_resolver(
                            clean_tid, user_id, draft.thread_id
                        )
                        if self._external_thread_id_resolver is not None
                        else f"ext:{draft.thread_id}"
                    )
                )

                # 1. Re-check native external SENT drift before enqueuing
                since_dt = (
                    thread.updated_at_utc
                    if thread is not None
                    else draft.send_after_utc
                )
                if self._mail_port is not None:
                    has_drift = await self._mail_port.has_external_sent_reply_since(
                        clean_tid,
                        user_id,
                        ext_thread_id,
                        since_dt,
                    )
                    if has_drift:
                        draft_repo.invalidate_if_external_sent(
                            draft.thread_id, now_utc=now_utc
                        )
                        if thread is not None:
                            thr_repo.upsert_thread(
                                external_thread_id=ext_thread_id,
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
                        superseded_ids.append(draft.draft_id)
                        continue

                # 2. Compute DQ1 & run LearningFlywheel (PROC-C08)
                db_baseline = draft_repo.get_ai_baseline_body(draft.draft_id)
                ai_baseline = (
                    db_baseline
                    if db_baseline is not None
                    else self._baseline_ai_bodies.get(draft.draft_id, draft.body_text)
                )
                dq1_val: float | None = None
                if self._flywheel is not None:
                    primary_to = draft.to_handles[0] if draft.to_handles else ""
                    rcpt_contact = (
                        contact_repo.get_by_handle(primary_to) if primary_to else None
                    )
                    rcpt_tier = (
                        rcpt_contact.relationship_tier
                        if rcpt_contact is not None
                        else RelationshipTier.CLIENT
                    )
                    fw_out = self._flywheel.record_in_session(
                        session,
                        keys,
                        sender_handle=primary_to,
                        recipient_tier=rcpt_tier,
                        channel=thread.channel if thread is not None else ChannelKind.EMAIL,
                        ai_staged_body=ai_baseline,
                        owner_final_sent_body=draft.body_text,
                        chosen_action=thread.recipient_action if thread is not None else None,
                        contact_id=rcpt_contact.contact_id if rcpt_contact is not None else None,
                    )
                    dq1_val = fw_out.dq1_edit_distance

                # 3. Atomic CAS transition UNDO_HOLD -> QUEUED_OUTBOX & Outbox enqueue
                queued = draft_repo.compare_and_swap_draft_status(
                    draft.draft_id,
                    expected_version=draft.draft_version,
                    new_status=DraftStatus.QUEUED_OUTBOX,
                    dq1_edit_distance=dq1_val,
                    now_utc=now_utc,
                )
                outbox.enqueue(
                    app_id=APP_ID,
                    target="gmail_api",
                    payload={
                        "tenant_id": clean_tid,
                        "user_id": user_id,
                        "thread_id": queued.thread_id,
                        "external_thread_id": ext_thread_id,
                        "draft_id": queued.draft_id,
                        "draft_version": queued.draft_version,
                        "to_handles": list(queued.to_handles),
                        "cc_handles": list(queued.cc_handles),
                        "subject": queued.subject,
                        "body_text": queued.body_text,
                        "attached_vault_ids": list(queued.attached_vault_ids),
                    },
                    item_id=f"mo2_send_{queued.draft_id}_v{queued.draft_version}",
                )
                if thread is not None:
                    thr_repo.upsert_thread(
                        external_thread_id=ext_thread_id,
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
                queued_ids.append(queued.draft_id)

        return {
            "queued_draft_ids": queued_ids,
            "superseded_draft_ids": superseded_ids,
        }

    async def sweep_all_once(self) -> dict[str, int]:
        """Sweep expired `UNDO_HOLD` drafts across all unlocked/known user vaults."""
        queued_total = 0
        superseded_total = 0
        for tenant_id, user_id in self._iter_vault_coords():
            if (
                isinstance(self._vault_pool, SovereignVaultPool)
                and not self._vault_pool.can_access_vault_in_background(tenant_id, user_id)
            ):
                continue
            try:
                res = await self.sweep_user_undo_holds(tenant_id, user_id)
                queued_total += len(res["queued_draft_ids"])
                superseded_total += len(res["superseded_draft_ids"])
            except Exception as exc:
                logger.debug(
                    "[UndoHoldCoordinator] Sweep skipped for (%s, %s): %s",
                    tenant_id,
                    user_id,
                    exc,
                )
        return {
            "queued_count": queued_total,
            "superseded_count": superseded_total,
        }

    async def run(self) -> None:
        """Background loop sweeping expired `UNDO_HOLD` drafts until `stop()` is signaled."""
        self._stop_event.clear()
        while not self._stop_event.is_set():
            try:
                await self.sweep_all_once()
            except Exception as exc:
                logger.debug("[UndoHoldCoordinator] Sweep cycle error: %s", exc)
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self._sweep_interval_seconds
                )
            except TimeoutError:
                pass

    def stop(self) -> None:
        """Signal the background sweep loop to exit cleanly."""
        self._stop_event.set()


class OutboxTransmitterDispatcher:
    """Dispatches `mail_organizer` outbox items across Gmail, WA, Calendar, PM & CRM."""

    def __init__(
        self,
        *,
        vault_pool: SovereignVaultPort,
        cipher: VaultCipherPort | None = None,
        mail_port: MailProviderPort | None = None,
        whatsapp_port: WhatsAppChannelPort | None = None,
        calendar_port: CalendarProviderPort | None = None,
        pm_port: PmTrackerPort | None = None,
        crm_port: CrmProviderPort | None = None,
        clock: ClockPort | None = None,
    ) -> None:
        self._vault_pool = vault_pool
        self._cipher: VaultCipherPort = cipher if cipher is not None else vault_pool
        self._mail_port = mail_port
        self._whatsapp_port = whatsapp_port
        self._calendar_port = calendar_port
        self._pm_port = pm_port
        self._crm_port = crm_port
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()

    async def transmit(
        self,
        target: str,
        payload: Mapping[str, Any],
    ) -> tuple[bool, str]:
        """Dispatch a single `PlatformOutboxQueue` item (`(success, message_or_id)`)."""
        norm_target = target.strip().lower()
        try:
            if norm_target in {"gmail_api", "gmail_send", "internal_email", "internal_email_o1"}:
                return await self._transmit_mail(norm_target, payload)
            if norm_target in {"whatsapp", "whatsapp_api", "whatsapp_o1"}:
                return await self._transmit_whatsapp(payload)
            if norm_target in {"google_calendar", "calendar"}:
                return await self._transmit_calendar(payload)
            if norm_target in _PM_TARGETS:
                return await self._transmit_pm(norm_target, payload)
            if norm_target in _CRM_TARGETS:
                return await self._transmit_crm(norm_target, payload)
            return False, f"Unsupported outbox target '{target}'."
        except Exception as exc:
            logger.debug("[OutboxTransmitter] Target '%s' dispatch error: %s", target, exc)
            return False, f"{type(exc).__name__}: {exc}"

    async def _transmit_mail(
        self,
        norm_target: str,
        payload: Mapping[str, Any],
    ) -> tuple[bool, str]:
        if self._mail_port is None:
            return False, "MailProviderPort is not configured."

        tenant_id = str(payload.get("tenant_id", "default_tenant")).strip()
        user_id = int(payload.get("user_id", 1))
        thread_id = str(payload.get("thread_id", "")).strip()
        chase_id = str(payload.get("chase_id", "")).strip()
        draft_id = str(payload.get("draft_id", "")).strip()
        ext_thread_id = str(
            payload.get("external_thread_id")
            or (f"o1:{chase_id}" if chase_id else f"ext:{thread_id}")
        )
        if (
            not chase_id
            and thread_id
            and (not ext_thread_id or ext_thread_id.startswith("ext:"))
        ):
            try:
                async with self._vault_pool.acquire_user_session(
                    tenant_id, user_id, write=False
                ) as t_handle:
                    t_keys: UnlockedVaultKeys = getattr(t_handle, "keys")
                    t_repo = ThreadAndEventRepo(
                        t_handle.session, self._cipher, t_keys, clock=self._clock
                    )
                    t_rec = t_repo.get_thread_by_id(thread_id)
                    if t_rec is not None and t_rec.external_thread_id:
                        ext_thread_id = t_rec.external_thread_id
            except Exception:
                pass
        to_handles = [str(h) for h in payload.get("to_handles", []) if str(h).strip()]
        cc_handles = [str(h) for h in payload.get("cc_handles", []) if str(h).strip()]
        raw_subject = str(payload.get("subject", "(no subject)"))
        body_text = str(payload.get("body_text", ""))
        in_reply_to = (
            str(payload["in_reply_to_msg_id"]).strip()
            if payload.get("in_reply_to_msg_id")
            else None
        )

        if norm_target in {"internal_email", "internal_email_o1"} or chase_id:
            subject = (
                raw_subject
                if raw_subject.lower().startswith("re: [internal check]")
                else format_internal_email_o1_subject(raw_subject)
            )
        else:
            subject = raw_subject

        if draft_id:
            async with self._vault_pool.acquire_user_session(
                tenant_id, user_id, write=False
            ) as pre_handle:
                pre_draft = pre_handle.session.get(StagedDraftModel, draft_id)
                if pre_draft is not None:
                    if pre_draft.status == DraftStatus.SENT.value:
                        return True, "ALREADY_SENT_IDEMPOTENT"
                    if pre_draft.status == DraftStatus.STAGED.value:
                        return True, "CANCELLED_BY_UNDO"

        # Resolve decrypted attachments from vault if requested
        attachments_payload: list[tuple[str, str, bytes]] = []
        raw_vault_ids = payload.get("attached_vault_ids")
        vault_ids = [str(v) for v in raw_vault_ids] if isinstance(raw_vault_ids, list) else []
        if vault_ids:
            async with self._vault_pool.acquire_user_session(
                tenant_id, user_id, write=False
            ) as r_handle:
                r_keys: UnlockedVaultKeys = getattr(r_handle, "keys")
                att_repo = AttachmentAndExtLinkRepo(
                    r_handle.session, self._cipher, r_keys, clock=self._clock
                )
                for vid in vault_ids:
                    meta = att_repo.get_attachment(vid)
                    blob = att_repo.get_attachment_blob(vid)
                    if meta is not None and blob is not None:
                        attachments_payload.append((meta.filename, meta.mime_type, blob))

        sent_msg_id = await self._mail_port.send_mime_message(
            tenant_id,
            user_id,
            ext_thread_id,
            to_handles,
            cc_handles,
            subject,
            body_text,
            in_reply_to_msg_id=in_reply_to,
            attachments=attachments_payload,
        )

        now_utc = self._clock.now_utc()
        async with self._vault_pool.acquire_user_session(
            tenant_id, user_id, write=True
        ) as w_handle:
            session: Session = w_handle.session
            keys: UnlockedVaultKeys = getattr(w_handle, "keys")
            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            cmt_repo = CommitmentAndOccasionRepo(session, self._cipher, keys, clock=self._clock)

            if chase_id:
                chase_row = session.get(StaffChaseModel, chase_id)
                if chase_row is not None:
                    scope = draft_repo._resolve_thread_scope(chase_row.thread_id)
                    chase_row.status = StaffChaseStatus.PENDING_REPLY.value
                    chase_row.outbound_msg_id_enc = draft_repo._enc(
                        sent_msg_id,
                        "mo2_staff_chases",
                        chase_id,
                        "outbound_msg_id_enc",
                        scope,
                    )

            if draft_id:
                draft_row = session.get(StagedDraftModel, draft_id)
                if draft_row is not None and draft_row.status != DraftStatus.SENT.value:
                    draft_repo.compare_and_swap_draft_status(
                        draft_id,
                        expected_version=draft_row.draft_version,
                        new_status=DraftStatus.SENT,
                        clear_send_after=True,
                        now_utc=now_utc,
                    )

            if thread_id:
                thr = thr_repo.get_thread_by_id(thread_id)
                if thr is not None and not thr_repo.exists_event_by_external_id(sent_msg_id):
                    thr_repo.append_event(
                        thread_id=thr.thread_id,
                        external_msg_id=sent_msg_id,
                        root_claim_hash=compute_root_claim_hash(body_text, subject=subject),
                        direction=EventDirection.OUTBOUND,
                        channel=ChannelKind.EMAIL,
                        dek_scope=thr.dek_scope,
                        occurred_at_utc=now_utc,
                        raw_body=body_text,
                        normalized_text=body_text.strip(),
                        situation_id=thr.situation_id,
                        project_id=thr.project_id,
                    )
                    # Fulfill open OWED_BY_ME commitments on this thread when reply dispatches
                    if not chase_id:
                        for cmt in cmt_repo.list_commitments_by_filter(thread_id=thr.thread_id):
                            if (
                                cmt.direction.value == "OWED_BY_ME"
                                and cmt.status.value in {"COMMITTED", "REQUESTED", "PARTIAL_OPEN"}
                            ):
                                fulfilled = fulfill_commitment_cross_channel(
                                    cmt,
                                    channel=ResolutionChannelTag.EMAIL,
                                )
                                cmt_repo.upsert_commitment(fulfilled)

        return True, sent_msg_id

    async def _transmit_whatsapp(self, payload: Mapping[str, Any]) -> tuple[bool, str]:
        if self._whatsapp_port is None:
            return False, "WhatsAppChannelPort is not configured."

        tenant_id = str(payload.get("tenant_id", "default_tenant")).strip()
        user_id = int(payload.get("user_id", 1))
        recipient = canonicalize_handle(str(payload.get("recipient_phone_e164", "")))
        body_text = str(payload.get("body_text", ""))
        chase_id = str(payload.get("chase_id", "")).strip()
        raw_last = payload.get("last_inbound_utc")
        last_dt = parse_utc_iso(str(raw_last)) if isinstance(raw_last, str) and raw_last else None
        template_name = (
            str(payload["template_name"]) if payload.get("template_name") else None
        )
        now_utc = self._clock.now_utc()

        wamid = await self._whatsapp_port.send_session_or_template_msg(
            tenant_id=tenant_id,
            user_id=user_id,
            recipient_phone_e164=recipient,
            body_text=body_text,
            last_inbound_utc=last_dt,
            now_utc=now_utc,
            template_name=template_name,
        )

        if chase_id:
            async with self._vault_pool.acquire_user_session(
                tenant_id, user_id, write=True
            ) as w_handle:
                session: Session = w_handle.session
                keys: UnlockedVaultKeys = getattr(w_handle, "keys")
                draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
                chase_row = session.get(StaffChaseModel, chase_id)
                if chase_row is not None:
                    scope = draft_repo._resolve_thread_scope(chase_row.thread_id)
                    chase_row.status = StaffChaseStatus.PENDING_REPLY.value
                    chase_row.outbound_msg_id_enc = draft_repo._enc(
                        wamid,
                        "mo2_staff_chases",
                        chase_id,
                        "outbound_msg_id_enc",
                        scope,
                    )
        return True, wamid

    async def _transmit_calendar(self, payload: Mapping[str, Any]) -> tuple[bool, str]:
        if self._calendar_port is None:
            return False, "CalendarProviderPort is not configured."

        tenant_id = str(payload.get("tenant_id", "default_tenant")).strip()
        user_id = int(payload.get("user_id", 1))
        now_utc = self._clock.now_utc()

        if payload.get("event_id") and payload.get("notice_text"):
            ok = await self._calendar_port.inject_two_party_notice_if_enabled(
                tenant_id,
                user_id,
                str(payload["event_id"]),
                str(payload["notice_text"]),
            )
            return ok, str(payload["event_id"])

        duration = int(payload.get("duration_minutes", 30))
        slot_utc = await self._calendar_port.find_next_free_desktop_slot(
            tenant_id, user_id, now_utc, duration_minutes=duration
        )
        return True, format_utc_iso(slot_utc)

    async def _transmit_pm(
        self,
        norm_target: str,
        payload: Mapping[str, Any],
    ) -> tuple[bool, str]:
        if self._pm_port is None:
            return False, "PmTrackerPort is not configured."

        if isinstance(self._pm_port, PmTrackerAdapter):
            res = await self._pm_port.transmit_outbox_payload(payload)
            return True, str(res.get("external_key", norm_target))

        tenant_id = str(payload.get("tenant_id", "default_tenant")).strip()
        user_id = int(payload.get("user_id", 1))
        provider = ExternalProviderKey(norm_target)
        target_key = str(payload.get("project_or_issue_key", "PROJ")).strip()
        title = str(payload.get("title_short") or payload.get("title") or "Action item")
        body = str(payload.get("sanitized_context_snippet") or payload.get("body") or "")
        pm_res = await self._pm_port.create_or_comment_issue(
            tenant_id, user_id, provider, target_key, title, body
        )
        return True, str(pm_res.get("external_key", target_key))

    async def _transmit_crm(
        self,
        norm_target: str,
        payload: Mapping[str, Any],
    ) -> tuple[bool, str]:
        if self._crm_port is None:
            return False, "CrmProviderPort is not configured."

        dek_scope_str = str(payload.get("dek_scope", DekScope.WORK.value)).strip().upper()
        if dek_scope_str != DekScope.WORK.value:
            raise CrmExportPrivacyBlockedError(
                "CRM outbox transmission blocked: dek_scope must be WORK."
            )

        if isinstance(self._crm_port, CrmContextAdapter):
            enriched_payload = dict(payload)
            enriched_payload.setdefault("dek_scope", DekScope.WORK.value)
            enriched_payload.setdefault("provider", norm_target)
            note_id = await self._crm_port.transmit_outbox_note(enriched_payload)
            return True, note_id

        tenant_id = str(payload.get("tenant_id", "default_tenant")).strip()
        user_id = int(payload.get("user_id", 1))
        provider = ExternalProviderKey(norm_target)
        deal_id = str(payload.get("deal_id", "deal-1")).strip()
        note_text = str(payload.get("note_text", ""))
        note_id = await self._crm_port.append_approved_deal_note(
            tenant_id, user_id, provider, deal_id, note_text, DekScope.WORK.value
        )
        return True, note_id


__all__ = [
    "APP_ID",
    "UndoHoldCoordinator",
    "OutboxTransmitterDispatcher",
]
