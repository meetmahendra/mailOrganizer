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
from collections.abc import Callable, Collection, Mapping, Sequence
from datetime import datetime, timedelta
import inspect
import logging
import re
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
    PriorityLane,
    RelationshipTier,
    ResolutionChannelTag,
    StaffChaseStatus,
    ThreadWorkflowState,
    UiZone,
)
from mail_organizer_v1.adapters.whatsapp_adapter import WhatsAppAdapter
from mail_organizer_v1.cognition.jev_question_specs import (
    build_jev_sibling_resolution_spec,
    outbound_expects_counterparty_reply,
    parse_jev_sibling_resolution,
)
from mail_organizer_v1.contracts.envelopes import (
    extract_decimal_safe_questions,
    extract_topic_slot_facets,
)
from mail_organizer_v1.contracts.errors import CrmExportPrivacyBlockedError
from mail_organizer_v1.contracts.ports import (
    CalendarProviderPort,
    CrmProviderPort,
    MailProviderPort,
    PmTrackerPort,
    SovereignVaultPort,
    TriEngineInferencePort,
    VaultCipherPort,
    WhatsAppChannelPort,
)
from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys
from mail_organizer_v1.domain.commitment_machine import fulfill_commitment_cross_channel
from mail_organizer_v1.domain.gap_one_tap_chase import format_internal_email_o1_subject
from mail_organizer_v1.domain.thread_state_machine import (
    ThreadFsmSignal,
    advance_thread_workflow_state,
)
from mail_organizer_v1.normalizers.claim_fingerprint import compute_root_claim_hash
from mail_organizer_v1.orchestrator.learning_flywheel import LearningFlywheel
from mail_organizer_v1.platform_ext.vault_pool import SovereignVaultPool, format_utc_iso, parse_utc_iso
from mail_organizer_v1.storage.repositories import (
    AttachmentAndExtLinkRepo,
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
    canonicalize_handle,
)
from mail_organizer_v1.storage.vault_models import (
    AttachmentVaultModel,
    ContactModel,
    SituationModel,
    StaffChaseModel,
    StagedDraftModel,
    ThreadModel,
)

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
                if (
                    self._mail_port is not None
                    and (thread is None or thread.channel == ChannelKind.EMAIL)
                    and not ext_thread_id.startswith(
                        ("wa:", "call:", "mtg:", "meeting:", "tr_thr:", "ext:", "o1:")
                    )
                ):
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
                            resolve_superseded_sibling_threads_on_outbound(
                                session,
                                self._cipher,
                                keys,
                                replied_thread_id=thread.thread_id,
                                outbound_utc=now_utc,
                                recipient_handles=(*draft.to_handles, *draft.cc_handles),
                                clock=self._clock,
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
                in_reply_to_id: str | None = None
                references_ids: list[str] = []
                if thread is not None:
                    raw_irt = thread.overlay_meta.get("last_inbound_rfc_message_id")
                    if isinstance(raw_irt, str) and raw_irt.strip():
                        in_reply_to_id = raw_irt.strip()
                    raw_refs = thread.overlay_meta.get("rfc_references_ids")
                    if isinstance(raw_refs, list):
                        references_ids = [str(r).strip() for r in raw_refs if str(r).strip()]

                outbox_payload: dict[str, Any] = {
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
                }
                if in_reply_to_id:
                    outbox_payload["in_reply_to_msg_id"] = in_reply_to_id
                if references_ids:
                    outbox_payload["references_msg_ids"] = references_ids

                outbox.enqueue(
                    app_id=APP_ID,
                    target="gmail_api",
                    payload=outbox_payload,
                    item_id=f"mo2_send_{queued.draft_id}_v{queued.draft_version}",
                )
                if thread is not None:
                    cmt_repo_sw = CommitmentAndOccasionRepo(
                        session, self._cipher, keys, clock=self._clock
                    )
                    has_open_waiting_cmt = any(
                        c.direction.value in {"OWED_TO_ME", "DELEGATED_WATCHING"}
                        and c.status.value in {"COMMITTED", "REQUESTED", "PARTIAL_OPEN"}
                        for c in cmt_repo_sw.list_commitments_by_filter(thread_id=thread.thread_id)
                    )
                    expects_reply = has_open_waiting_cmt or outbound_expects_counterparty_reply(
                        queued.body_text
                    )
                    pre_disp_state = (
                        thread.workflow_state
                        if thread.workflow_state
                        in {
                            ThreadWorkflowState.READY_TO_SEND,
                            ThreadWorkflowState.NEEDS_DECISION,
                            ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
                        }
                        else ThreadWorkflowState.READY_TO_SEND
                    )
                    fsm_disp = advance_thread_workflow_state(
                        pre_disp_state,
                        ThreadFsmSignal(
                            trigger="DRAFT_DISPATCHED",
                            channel=thread.channel,
                            expects_counterparty_reply_or_delivery=expects_reply,
                            managerial_mode=thread.managerial_mode,
                        ),
                    )
                    thr_repo.upsert_thread(
                        external_thread_id=ext_thread_id,
                        channel=thread.channel,
                        dek_scope=thread.dek_scope,
                        ui_zone=fsm_disp.ui_zone,
                        workflow_state=fsm_disp.next_state,
                        recipient_action=thread.recipient_action,
                        urgency_tier=thread.urgency_tier,
                        subject=thread.subject,
                        project_id=thread.project_id,
                        situation_id=thread.situation_id,
                        managerial_mode=thread.managerial_mode,
                        ball_in_court=fsm_disp.ball_in_court,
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
            if norm_target in {"whatsapp", "whatsapp_api", "whatsapp_o1", "whatsapp_v21"}:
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
        if (
            str(payload.get("operation", "")).strip() == "send_message"
            and isinstance(payload.get("body"), Mapping)
        ):
            raw_req_fn = getattr(self._mail_port, "_request_gmail", None)
            if callable(raw_req_fn):
                resp = await raw_req_fn(
                    str(payload.get("method", "POST")),
                    str(payload.get("path", "/messages/send")),
                    tenant_id=tenant_id,
                    user_id=user_id,
                    json_body=payload["body"],
                )
                resp.raise_for_status()
                raw_data = resp.json()
                sent_raw_id = (
                    str(raw_data.get("id", "sent-ok")).strip()
                    if isinstance(raw_data, Mapping)
                    else "sent-ok"
                )
                return True, sent_raw_id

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
        raw_payload_refs = payload.get("references_msg_ids")
        references_ids: list[str] = (
            [str(r).strip() for r in raw_payload_refs if str(r).strip()]
            if isinstance(raw_payload_refs, list)
            else []
        )
        if not chase_id and thread_id and (in_reply_to is None or not references_ids):
            try:
                async with self._vault_pool.acquire_user_session(
                    tenant_id, user_id, write=False
                ) as hdr_h:
                    hdr_keys: UnlockedVaultKeys = getattr(hdr_h, "keys")
                    hdr_repo = ThreadAndEventRepo(
                        hdr_h.session, self._cipher, hdr_keys, clock=self._clock
                    )
                    hdr_thr = hdr_repo.get_thread_by_id(thread_id)
                    if hdr_thr is not None:
                        if hdr_thr.external_thread_id and (
                            not ext_thread_id or ext_thread_id.startswith("ext:")
                        ):
                            ext_thread_id = hdr_thr.external_thread_id
                        if in_reply_to is None:
                            ov_irt = hdr_thr.overlay_meta.get("last_inbound_rfc_message_id")
                            if isinstance(ov_irt, str) and ov_irt.strip():
                                in_reply_to = ov_irt.strip()
                        if not references_ids:
                            ov_refs = hdr_thr.overlay_meta.get("rfc_references_ids")
                            if isinstance(ov_refs, list):
                                references_ids = [
                                    str(r).strip() for r in ov_refs if str(r).strip()
                                ]
            except Exception:
                pass
        if (
            not chase_id
            and in_reply_to is None
            and ext_thread_id
            and not ext_thread_id.startswith(("ext:", "o1:", "wa:", "call:", "mtg:"))
        ):
            fetch_hdr_fn = getattr(self._mail_port, "fetch_thread_reply_headers", None)
            if callable(fetch_hdr_fn):
                fetched_irt, fetched_refs = await fetch_hdr_fn(
                    tenant_id, user_id, ext_thread_id
                )
                if isinstance(fetched_irt, str) and fetched_irt.strip():
                    in_reply_to = fetched_irt.strip()
                if isinstance(fetched_refs, tuple) and fetched_refs and not references_ids:
                    references_ids = list(fetched_refs)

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

        send_fn = self._mail_port.send_mime_message
        send_kwargs: dict[str, Any] = {
            "in_reply_to_msg_id": in_reply_to,
            "attachments": attachments_payload,
        }
        try:
            sig_params = inspect.signature(send_fn).parameters
            if "enqueue_on_transient_error" in sig_params:
                send_kwargs["enqueue_on_transient_error"] = False
            if references_ids and "references_msg_ids" in sig_params:
                send_kwargs["references_msg_ids"] = tuple(references_ids)
        except (TypeError, ValueError):
            pass

        sent_msg_id = await send_fn(
            tenant_id,
            user_id,
            ext_thread_id,
            to_handles,
            cc_handles,
            subject,
            body_text,
            **send_kwargs,
        )
        if sent_msg_id.startswith("OUTBOX:"):
            return False, f"DEFERRED_IN_OUTBOX:{sent_msg_id}"

        provider_sent_utc: datetime | None = None
        resolve_ts_fn = getattr(self._mail_port, "resolve_message_timestamp_utc", None)
        if callable(resolve_ts_fn):
            maybe_ts = await resolve_ts_fn(tenant_id, user_id, sent_msg_id)
            if isinstance(maybe_ts, datetime):
                provider_sent_utc = maybe_ts

        now_utc = self._clock.now_utc()
        effective_sent_utc = (
            provider_sent_utc if provider_sent_utc is not None else now_utc
        )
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
                        now_utc=effective_sent_utc,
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
                        occurred_at_utc=effective_sent_utc,
                        raw_body=body_text,
                        normalized_text=body_text.strip(),
                        situation_id=thr.situation_id,
                        project_id=thr.project_id,
                    )
                    thr_row_upd = session.get(ThreadModel, thr.thread_id)
                    if thr_row_upd is not None:
                        sent_iso = format_utc_iso(effective_sent_utc)
                        if not chase_id:
                            has_waiting_cmt = any(
                                c.direction.value in {"OWED_TO_ME", "DELEGATED_WATCHING"}
                                and c.status.value in {"COMMITTED", "REQUESTED", "PARTIAL_OPEN"}
                                for c in cmt_repo.list_commitments_by_filter(
                                    thread_id=thr.thread_id
                                )
                            )
                            expects_rep = has_waiting_cmt or outbound_expects_counterparty_reply(
                                body_text
                            )
                            thr_row_upd.workflow_state = (
                                ThreadWorkflowState.SENT_WAITING_THEM.value
                                if expects_rep
                                else ThreadWorkflowState.RESOLVED.value
                            )
                            thr_row_upd.ball_in_court = (
                                BallInCourt.COUNTERPARTY.value
                                if expects_rep
                                else BallInCourt.NONE.value
                            )
                        thr_repo.update_thread_overlay_meta(
                            thr.thread_id,
                            {"event_occurred_at_utc": sent_iso},
                        )
                        thr_row_upd.updated_at_utc = sent_iso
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
                        prof_disp = VaultProfileAndConsentRepo(
                            session, self._cipher, keys, clock=self._clock
                        ).get_user_profile(user_id)
                        resolve_superseded_sibling_threads_on_outbound(
                            session,
                            self._cipher,
                            keys,
                            replied_thread_id=thr.thread_id,
                            outbound_utc=effective_sent_utc,
                            recipient_handles=(*to_handles, *cc_handles),
                            self_aliases=(
                                prof_disp.self_aliases if prof_disp is not None else ()
                            ),
                            owned_domains=(
                                prof_disp.owned_domains if prof_disp is not None else ()
                            ),
                            clock=self._clock,
                        )
                elif thr is not None and provider_sent_utc is not None:
                    thr_repo.reconcile_event_occurred_at_by_external_id(
                        sent_msg_id, provider_sent_utc
                    )

        return True, sent_msg_id

    async def _transmit_whatsapp(self, payload: Mapping[str, Any]) -> tuple[bool, str]:
        if self._whatsapp_port is None:
            return False, "WhatsAppChannelPort is not configured."

        tenant_id = str(payload.get("tenant_id", "default_tenant")).strip()
        user_id = int(payload.get("user_id", 1))
        raw_recipient = str(
            payload.get("recipient_phone_e164") or payload.get("recipient_e164") or ""
        )
        recipient = canonicalize_handle(raw_recipient)
        operation = str(payload.get("operation", "")).strip()
        raw_params = payload.get("body_parameters")
        first_param = (
            str(raw_params[0])
            if isinstance(raw_params, list) and len(raw_params) > 0
            else ""
        )
        body_text = str(
            payload.get("body_text") or payload.get("text") or first_param or ""
        )
        chase_id = str(payload.get("chase_id", "")).strip()
        raw_last = payload.get("last_inbound_utc")
        last_dt = parse_utc_iso(str(raw_last)) if isinstance(raw_last, str) and raw_last else None
        if last_dt is None:
            try:
                from mail_organizer_v1.storage.vault_models import UserProfileModel

                async with self._vault_pool.acquire_user_session(
                    tenant_id, user_id, write=False
                ) as p_handle:
                    p_row = p_handle.session.get(UserProfileModel, user_id)
                    if p_row is not None and p_row.last_wa_inbound_utc:
                        last_dt = parse_utc_iso(p_row.last_wa_inbound_utc)
            except Exception:
                last_dt = None
        template_name = (
            str(payload["template_name"]) if payload.get("template_name") else None
        )
        now_utc = self._clock.now_utc()

        if operation == "send_cta_url" and isinstance(self._whatsapp_port, WhatsAppAdapter):
            eff_last_cta = last_dt if last_dt is not None else now_utc
            wamid_cta = await self._whatsapp_port.send_cta_url_card(
                tenant_id=tenant_id,
                user_id=user_id,
                recipient_phone_e164=recipient,
                prompt_text=body_text,
                display_text=str(payload.get("display_text") or "Open ResQ Deck"),
                url=str(payload.get("url") or ""),
                header_text=(
                    str(payload["header_text"]) if payload.get("header_text") else None
                ),
                footer_text=(
                    str(payload["footer_text"]) if payload.get("footer_text") else None
                ),
                last_inbound_utc=eff_last_cta,
                now_utc=now_utc,
                template_name=template_name,
            )
            if wamid_cta.startswith("OUTBOX:"):
                return False, "Meta CTA URL endpoint unavailable; remains queued in outbox."
            return True, wamid_cta

        if operation in {"send_interactive_buttons", "send_template_buttons"}:
            raw_buttons = payload.get("buttons")
            options: list[tuple[str, str]] = []
            if isinstance(raw_buttons, list):
                for item in raw_buttons:
                    if isinstance(item, Mapping):
                        options.append(
                            (
                                str(item.get("id", "")).strip(),
                                str(item.get("title", "")).strip(),
                            )
                        )
            elif isinstance(payload.get("quick_reply_payloads"), list):
                options = [
                    (str(bid).strip(), str(bid).strip()[:20])
                    for bid in payload["quick_reply_payloads"]
                ]
            eff_last_btn = (
                last_dt
                if last_dt is not None
                else (None if operation == "send_template_buttons" else now_utc)
            )
            if isinstance(self._whatsapp_port, WhatsAppAdapter):
                wamid = await self._whatsapp_port.send_disambiguation_buttons(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    recipient_phone_e164=recipient,
                    prompt_text=body_text,
                    options=options,
                    header_text=(
                        str(payload["header_text"])
                        if isinstance(payload.get("header_text"), str)
                        else None
                    ),
                    footer_text=(
                        str(payload["footer_text"])
                        if isinstance(payload.get("footer_text"), str)
                        else None
                    ),
                    last_inbound_utc=eff_last_btn,
                    now_utc=now_utc,
                    template_name=template_name,
                )
            else:
                wamid = await self._whatsapp_port.send_disambiguation_buttons(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    recipient_phone_e164=recipient,
                    prompt_text=body_text,
                    options=options,
                )
        else:
            eff_last_txt = (
                now_utc
                if operation == "send_session_text" and last_dt is None
                else last_dt
            )
            wamid = await self._whatsapp_port.send_session_or_template_msg(
                tenant_id=tenant_id,
                user_id=user_id,
                recipient_phone_e164=recipient,
                body_text=body_text,
                last_inbound_utc=eff_last_txt,
                now_utc=now_utc,
                template_name=template_name,
            )

        if wamid.startswith("OUTBOX:"):
            return False, f"DEFERRED_IN_OUTBOX:{wamid}"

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


_NUDGE_NUM_TOKEN_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:v\d+(?:\.\d+)+|\d+(?:\.\d+)?)\b",
    re.IGNORECASE,
)
_SIGNOFF_LINE_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:thanks|thank you|regards|best|best regards|cheers|warm regards|--|-\s*\w+|hi\s+\w+|hello\s+\w+|dear\s+\w+)\b.*$",
    re.IGNORECASE,
)
_HOLD_SITUATION_VALUES: Final[frozenset[str]] = frozenset(
    {
        "AMBIGUOUS_DUPLICATE_OR_NEW",
        "UNVERIFIED_THIRD_PARTY_REVOCATION",
        "PENDING_REVOCATION_CONFIRM",
    }
)


def _strip_greeting_and_signoff_words(text: str) -> list[str]:
    kept_lines: list[str] = []
    for raw_ln in (text or "").splitlines():
        ln = raw_ln.strip()
        if not ln:
            continue
        if _SIGNOFF_LINE_RE.match(ln) and len(ln.split()) <= 5:
            continue
        kept_lines.append(ln)
    body = " ".join(kept_lines) if kept_lines else (text or "")
    return re.findall(r"[a-z0-9.]+", body.lower())


_FREEMAIL_DOMAINS: Final[frozenset[str]] = frozenset(
    {
        "gmail.com",
        "googlemail.com",
        "yahoo.com",
        "yahoo.co.in",
        "outlook.com",
        "hotmail.com",
        "live.com",
        "icloud.com",
        "proton.me",
        "protonmail.com",
    }
)


def _normalize_corp_domains(owned_domains: Collection[str], self_set: set[str]) -> set[str]:
    doms = {
        d.strip().lower()
        for d in owned_domains
        if d.strip() and "." in d.strip() and " " not in d.strip()
    }
    for h in self_set:
        if "@" in h:
            hd = h.rsplit("@", 1)[1].lower()
            if hd and hd not in _FREEMAIL_DOMAINS:
                doms.add(hd)
    return doms


def _filter_external_stakeholders(
    raw_handles: Collection[str],
    self_set: set[str],
    corp_doms: set[str],
) -> set[str]:
    out: set[str] = set()
    for raw_h in raw_handles:
        if not str(raw_h).strip():
            continue
        ch = canonicalize_handle(str(raw_h))
        if not ch or ch in self_set or ch == "counterparty@example.com":
            continue
        if "@" in ch and ch.rsplit("@", 1)[1].lower() in corp_doms:
            continue
        out.add(ch)
    return out


def _extract_counterparty_identities(
    session: Session,
    contact_repo: ContactAndIdentityRepo,
    inb_evs: Sequence[Any],
    overlay_meta: Mapping[str, Any],
    corp_doms: set[str],
) -> tuple[set[str], set[str], set[str]]:
    cids: set[str] = {
        e.sender_contact_id for e in inb_evs if getattr(e, "sender_contact_id", None)
    }
    handles: set[str] = set()
    raw_sh = str(overlay_meta.get("sender_handle") or "").strip()
    if raw_sh and raw_sh != "counterparty@example.com":
        ch_sh = canonicalize_handle(raw_sh)
        if ch_sh:
            handles.add(ch_sh)
    for h_str in list(handles):
        c_match = contact_repo.get_by_handle(h_str)
        if c_match is not None:
            cids.add(c_match.contact_id)
    ext_org_hmacs: set[str] = set()
    for cid in list(cids):
        cm_obj = session.get(ContactModel, cid)
        if cm_obj is None:
            continue
        c_dto = contact_repo._decode_contact(cm_obj)
        if c_dto.primary_handle:
            ch_p = canonicalize_handle(c_dto.primary_handle)
            if ch_p:
                handles.add(ch_p)
                if "@" in ch_p:
                    p_dom = ch_p.rsplit("@", 1)[1].lower()
                    if (
                        p_dom
                        and p_dom not in _FREEMAIL_DOMAINS
                        and p_dom not in corp_doms
                        and cm_obj.org_domain_hmac
                    ):
                        ext_org_hmacs.add(cm_obj.org_domain_hmac)
        elif cm_obj.org_domain_hmac:
            ext_org_hmacs.add(cm_obj.org_domain_hmac)
    return cids, handles, ext_org_hmacs


def resolve_superseded_sibling_threads_on_outbound(
    session: Session,
    cipher: VaultCipherPort,
    keys: UnlockedVaultKeys,
    *,
    replied_thread_id: str,
    outbound_utc: datetime,
    recipient_handles: Sequence[str] = (),
    self_aliases: Collection[str] = (),
    owned_domains: Collection[str] = (),
    clock: ClockPort | None = None,
) -> list[str]:
    """Transition older open same-situation, same-counterparty EMAIL siblings via `CONFIRMED_OFF_THREAD`.

    Enforces 4 strict guards so distinct threads are never hidden:
    1. Identical non-null `situation_id` (already faceted by `(Project, Slot Facet)`).
    2. Same inbound counterparty/client org (`sender_contact_id`, corporate `org_domain_hmac`, or `sender_handle`).
    3. `latest_inbound_utc <= latest_rep_inb` and `<= outbound_utc`.
    4. Zero uncovered facets, zero attachments on sibling, zero broader external `CC` recipients, and zero holds/chases.
    """
    clk = clock if clock is not None else SystemUtcClock()
    thr_repo = ThreadAndEventRepo(session, cipher, keys, clock=clk)
    contact_repo = ContactAndIdentityRepo(session, cipher, keys, clock=clk)
    cmt_repo = CommitmentAndOccasionRepo(session, cipher, keys, clock=clk)

    rep_thr = thr_repo.get_thread_by_id(replied_thread_id)
    if rep_thr is None or not rep_thr.situation_id:
        return []
    sit_row = session.get(SituationModel, rep_thr.situation_id)
    if sit_row is not None and sit_row.status in _HOLD_SITUATION_VALUES:
        return []

    self_set = {canonicalize_handle(h) for h in self_aliases if h.strip()}
    corp_doms = _normalize_corp_domains(owned_domains, self_set)
    rep_evs = thr_repo.list_thread_events(rep_thr.thread_id)
    rep_inb_evs = [e for e in rep_evs if e.direction == EventDirection.INBOUND]
    rep_out_evs = [e for e in rep_evs if e.direction == EventDirection.OUTBOUND]
    rep_cids, rep_inb_handles, rep_orgs = _extract_counterparty_identities(
        session, contact_repo, rep_inb_evs, rep_thr.overlay_meta, corp_doms
    )
    covered_handles: set[str] = set(rep_inb_handles) | {
        canonicalize_handle(h) for h in recipient_handles if str(h).strip()
    }
    for ov_list_k in ("to_handles", "cc_handles"):
        raw_l = rep_thr.overlay_meta.get(ov_list_k)
        if isinstance(raw_l, list):
            for item in raw_l:
                if str(item).strip():
                    covered_handles.add(canonicalize_handle(str(item)))

    for h_str in list(covered_handles):
        c_match = contact_repo.get_by_handle(h_str)
        if c_match is not None:
            rep_cids.add(c_match.contact_id)
            cm_h = session.get(ContactModel, c_match.contact_id)
            if cm_h is not None and cm_h.org_domain_hmac and "@" in h_str:
                h_dom = h_str.rsplit("@", 1)[1].lower()
                if h_dom not in _FREEMAIL_DOMAINS and h_dom not in corp_doms:
                    rep_orgs.add(cm_h.org_domain_hmac)
    covered_ext_stakeholders = _filter_external_stakeholders(
        covered_handles, self_set, corp_doms
    )

    latest_rep_inb = (
        max(e.occurred_at_utc for e in rep_inb_evs) if rep_inb_evs else outbound_utc
    )
    rep_inb_txt = " ".join(e.normalized_text for e in rep_inb_evs)
    rep_out_txt = " ".join(e.normalized_text for e in rep_out_evs)
    rep_covered_nums = set(
        _NUDGE_NUM_TOKEN_RE.findall(f"{rep_inb_txt} {rep_out_txt}".lower())
    )
    rep_facets = set(extract_topic_slot_facets(rep_thr.subject, rep_inb_txt)) - {
        "general_alignment"
    }

    cand_rows = session.scalars(
        select(ThreadModel).where(
            ThreadModel.situation_id == rep_thr.situation_id,
            ThreadModel.ui_zone == UiZone.ACTION_QUEUE.value,
            ThreadModel.channel == ChannelKind.EMAIL.value,
            ThreadModel.thread_id != rep_thr.thread_id,
        )
    ).all()

    resolved_ids: list[str] = []
    for sib_row in cand_rows:
        if sib_row.dek_scope == DekScope.PERSONAL.value and keys.dek_personal is None:
            continue
        sib_thr = thr_repo._decode_thread(sib_row)
        # Guard 4: Active holds / chases (unreleased PENDING_BOOTSTRAP_GATE only, NOT historical pre_t0_bucket provenance)
        if sib_thr.workflow_state in {
            ThreadWorkflowState.PENDING_BOOTSTRAP_GATE,
            ThreadWorkflowState.PENDING_CONTACT_DISAMBIGUATION,
            ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
        }:
            continue
        open_chase = session.scalar(
            select(StaffChaseModel.chase_id)
            .where(
                StaffChaseModel.thread_id == sib_thr.thread_id,
                StaffChaseModel.status.in_(
                    [
                        StaffChaseStatus.PENDING_REPLY.value,
                        StaffChaseStatus.AMOUNT_MISMATCH_HOLD.value,
                    ]
                ),
            )
            .limit(1)
        )
        if open_chase is not None:
            continue

        sib_evs = thr_repo.list_thread_events(sib_thr.thread_id)
        sib_inb_evs = [e for e in sib_evs if e.direction == EventDirection.INBOUND]
        if not sib_inb_evs:
            continue

        # Guard 1: Same counterparty or external corporate client org
        sib_cids, sib_handles, sib_orgs = _extract_counterparty_identities(
            session, contact_repo, sib_inb_evs, sib_thr.overlay_meta, corp_doms
        )
        same_cp = (
            bool(sib_cids & rep_cids)
            or bool(sib_handles & covered_handles)
            or bool(sib_orgs & rep_orgs)
        )
        if not same_cp:
            continue

        # Guard 2: Causal inbound precedence (`latest_sib_inb <= latest_rep_inb` and `<= outbound_utc`)
        # Never deterministically auto-resolve a sibling email that arrived AFTER the inbound email that was answered!
        latest_sib_inb = max(e.occurred_at_utc for e in sib_inb_evs)
        if latest_sib_inb > outbound_utc or latest_sib_inb > latest_rep_inb:
            continue

        # Guard 3a: Zero attachments on sibling thread
        sib_eids = [e.event_id for e in sib_evs]
        has_sib_att = (
            session.scalar(
                select(AttachmentVaultModel.vault_file_id)
                .where(AttachmentVaultModel.source_event_id.in_(sib_eids))
                .limit(1)
            )
            is not None
        )
        if has_sib_att:
            continue

        # Guard 3b: Zero uncovered topic facets or objection cues; allow >24h newer answered thread to supersede older <=1-ask parameter
        sib_inb_txt = " ".join(e.normalized_text for e in sib_inb_evs)
        low_sib_inb = sib_inb_txt.lower()
        if any(
            obj_cue in low_sib_inb
            for obj_cue in ("thought we", "actually", "disagree", "incorrect", "wrong")
        ):
            continue
        sib_max_q_per_msg = max(
            (len(extract_decimal_safe_questions(e.normalized_text)) for e in sib_inb_evs),
            default=0,
        )
        is_strictly_older_single_ask = (
            latest_rep_inb >= latest_sib_inb + timedelta(hours=24)
            and sib_max_q_per_msg <= 1
        )
        sib_nums = set(_NUDGE_NUM_TOKEN_RE.findall(low_sib_inb))
        if (
            not is_strictly_older_single_ask
            and sib_nums
            and rep_covered_nums
            and not (sib_nums <= rep_covered_nums)
        ):
            continue
        sib_facets = set(extract_topic_slot_facets(sib_thr.subject, sib_inb_txt)) - {
            "general_alignment"
        }
        if rep_facets and sib_facets and not (sib_facets <= rep_facets):
            continue

        # Guard 3c: Zero extra EXTERNAL CC stakeholders on sibling thread missing from replied thread
        raw_sib_cc = sib_thr.overlay_meta.get("cc_handles")
        sib_ext_cc = (
            _filter_external_stakeholders(raw_sib_cc, self_set, corp_doms)
            if isinstance(raw_sib_cc, list)
            else set()
        )
        allowed_ext = covered_ext_stakeholders | _filter_external_stakeholders(
            sib_handles, self_set, corp_doms
        )
        if sib_ext_cc and not (sib_ext_cc <= allowed_ext):
            continue

        # Apply PROC-D09 `CONFIRMED_OFF_THREAD -> RESOLVED` (`BRIEFING_WAITING`)
        fsm_res = advance_thread_workflow_state(
            sib_thr.workflow_state,
            ThreadFsmSignal(
                trigger="CONFIRMED_OFF_THREAD",
                channel=sib_thr.channel,
            ),
        )
        sib_row.workflow_state = fsm_res.next_state.value
        sib_row.ui_zone = fsm_res.ui_zone.value
        sib_row.ball_in_court = fsm_res.ball_in_court.value
        sib_row.allow_one_tap_approve = 0
        thr_repo.update_thread_overlay_meta(
            sib_thr.thread_id,
            {"resolved_by_sibling_thread_id": rep_thr.thread_id},
            now_utc=latest_sib_inb,
        )
        sib_row.updated_at_utc = format_utc_iso(latest_sib_inb)
        for cmt in cmt_repo.list_commitments_by_filter(thread_id=sib_thr.thread_id):
            if (
                cmt.direction.value == "OWED_BY_ME"
                and cmt.status.value in {"COMMITTED", "REQUESTED", "PARTIAL_OPEN"}
            ):
                cmt_repo.upsert_commitment(
                    fulfill_commitment_cross_channel(cmt, channel=ResolutionChannelTag.EMAIL)
                )
        resolved_ids.append(sib_thr.thread_id)

    session.flush()
    return resolved_ids


def consolidate_duplicate_unanswered_nudges(
    session: Session,
    cipher: VaultCipherPort,
    keys: UnlockedVaultKeys,
    *,
    self_aliases: Collection[str] = (),
    owned_domains: Collection[str] = (),
    clock: ClockPort | None = None,
) -> list[str]:
    """Fold older duplicate or chronologically-superseded unanswered EMAIL asks in `ACTION_QUEUE` to `RESOLVED`.

    Keeps the newest thread in `ACTION_QUEUE` and folds an older thread ONLY when both share:
    - identical non-null `situation_id` and identical counterparty / corporate client org,
    - `0` attachments, `0` uncovered external CC recipients, and `0` active holds/chases/in-flight sends on the older thread, AND
    - near-verbatim overlap (`>= 0.70`), short same-parameter nudge, OR chronological parameter-progression supersession
      (`newest_ts >= old_ts + 12h`, `<= 1` question in older ask, `0` dispute cues, `old_facets <= newest_facets`).
    """
    clk = clock if clock is not None else SystemUtcClock()
    thr_repo = ThreadAndEventRepo(session, cipher, keys, clock=clk)
    contact_repo = ContactAndIdentityRepo(session, cipher, keys, clock=clk)
    cmt_repo = CommitmentAndOccasionRepo(session, cipher, keys, clock=clk)
    self_set = {canonicalize_handle(h) for h in self_aliases if h.strip()}
    corp_doms = _normalize_corp_domains(owned_domains, self_set)

    action_rows = session.scalars(
        select(ThreadModel).where(
            ThreadModel.ui_zone == UiZone.ACTION_QUEUE.value,
            ThreadModel.channel == ChannelKind.EMAIL.value,
            ThreadModel.situation_id.is_not(None),
        )
    ).all()

    grouped: dict[tuple[str, str], list[tuple[ThreadModel, Any, list[Any], datetime, set[str]]]] = {}
    for row in action_rows:
        if row.dek_scope == DekScope.PERSONAL.value and keys.dek_personal is None:
            continue
        assert row.situation_id is not None
        sit_m = session.get(SituationModel, row.situation_id)
        if sit_m is not None and sit_m.status in _HOLD_SITUATION_VALUES:
            continue
        t_dto = thr_repo._decode_thread(row)
        if t_dto.workflow_state in {
            ThreadWorkflowState.PENDING_BOOTSTRAP_GATE,
            ThreadWorkflowState.PENDING_CONTACT_DISAMBIGUATION,
            ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
        }:
            continue
        evs = thr_repo.list_thread_events(t_dto.thread_id)
        inb = [e for e in evs if e.direction == EventDirection.INBOUND]
        if not inb or evs[-1].direction == EventDirection.OUTBOUND:
            continue
        t_cids, t_handles, t_orgs = _extract_counterparty_identities(
            session, contact_repo, inb, t_dto.overlay_meta, corp_doms
        )
        if t_orgs:
            sender_key = f"org:{sorted(t_orgs)[0]}"
        elif t_cids:
            sender_key = f"cid:{sorted(t_cids)[0]}"
        elif t_handles:
            sender_key = f"h:{sorted(t_handles)[0]}"
        else:
            continue
        latest_ts = max(e.occurred_at_utc for e in inb)
        grouped.setdefault((row.situation_id, sender_key), []).append(
            (row, t_dto, evs, latest_ts, t_handles)
        )

    folded_ids: list[str] = []
    for (_sid, _skey), items in grouped.items():
        if len(items) < 2:
            continue
        items.sort(key=lambda x: (x[3], x[0].thread_id))
        newest_row, newest_dto, newest_evs, newest_ts, newest_handles = items[-1]
        newest_inb_txt = " ".join(
            e.normalized_text for e in newest_evs if e.direction == EventDirection.INBOUND
        )
        newest_words = set(_strip_greeting_and_signoff_words(newest_inb_txt))
        newest_nums = set(_NUDGE_NUM_TOKEN_RE.findall(newest_inb_txt.lower()))
        newest_facets = set(extract_topic_slot_facets(newest_dto.subject, newest_inb_txt)) - {
            "general_alignment"
        }
        raw_new_cc = newest_dto.overlay_meta.get("cc_handles")
        new_ext_cc = (
            _filter_external_stakeholders(raw_new_cc, self_set, corp_doms)
            if isinstance(raw_new_cc, list)
            else set()
        )
        raw_new_to = newest_dto.overlay_meta.get("to_handles")
        new_ext_to = (
            _filter_external_stakeholders(raw_new_to, self_set, corp_doms)
            if isinstance(raw_new_to, list)
            else set()
        )
        new_ext_cov = (
            new_ext_cc
            | new_ext_to
            | _filter_external_stakeholders(newest_handles, self_set, corp_doms)
        )

        for old_row, old_dto, old_evs, old_ts, old_handles in items[:-1]:
            inflight_draft = session.scalar(
                select(StagedDraftModel.draft_id)
                .where(
                    StagedDraftModel.thread_id == old_dto.thread_id,
                    StagedDraftModel.status.in_(
                        [
                            DraftStatus.UNDO_HOLD.value,
                            DraftStatus.QUEUED_OUTBOX.value,
                        ]
                    ),
                )
                .limit(1)
            )
            if inflight_draft is not None:
                continue
            open_chase = session.scalar(
                select(StaffChaseModel.chase_id)
                .where(
                    StaffChaseModel.thread_id == old_dto.thread_id,
                    StaffChaseModel.status.in_(
                        [
                            StaffChaseStatus.PENDING_REPLY.value,
                            StaffChaseStatus.AMOUNT_MISMATCH_HOLD.value,
                        ]
                    ),
                )
                .limit(1)
            )
            if open_chase is not None:
                continue
            has_att = (
                session.scalar(
                    select(AttachmentVaultModel.vault_file_id)
                    .where(AttachmentVaultModel.source_event_id.in_([e.event_id for e in old_evs]))
                    .limit(1)
                )
                is not None
            )
            if has_att:
                continue
            raw_old_cc = old_dto.overlay_meta.get("cc_handles")
            old_ext_cc = (
                _filter_external_stakeholders(raw_old_cc, self_set, corp_doms)
                if isinstance(raw_old_cc, list)
                else set()
            )
            allowed_old_ext = new_ext_cov | _filter_external_stakeholders(
                old_handles, self_set, corp_doms
            )
            if old_ext_cc and not (old_ext_cc <= allowed_old_ext):
                continue

            old_inb_evs = [e for e in old_evs if e.direction == EventDirection.INBOUND]
            old_inb_txt = " ".join(e.normalized_text for e in old_inb_evs)
            old_facets = set(extract_topic_slot_facets(old_dto.subject, old_inb_txt)) - {
                "general_alignment"
            }
            if newest_facets and old_facets and not (old_facets <= newest_facets):
                continue

            old_word_list = _strip_greeting_and_signoff_words(old_inb_txt)
            old_words = set(old_word_list)
            union_w = old_words | newest_words
            jacc = (len(old_words & newest_words) / len(union_w)) if union_w else 0.0
            old_nums = set(_NUDGE_NUM_TOKEN_RE.findall(old_inb_txt.lower()))

            is_near_verbatim = jacc >= 0.70 or (bool(old_words) and old_words <= newest_words)
            is_short_same_param_nudge = (
                len(old_word_list) <= 25
                and bool(old_nums)
                and old_nums == newest_nums
                and bool(old_facets)
                and old_facets == newest_facets
            )
            old_max_q_per_msg = max(
                (len(extract_decimal_safe_questions(e.normalized_text)) for e in old_inb_evs),
                default=0,
            )
            low_old_inb = old_inb_txt.lower()
            is_chronological_same_facet_supersession = (
                newest_ts >= old_ts + timedelta(hours=12)
                and old_max_q_per_msg <= 1
                and not any(
                    disp_cue in low_old_inb
                    for disp_cue in ("disagree", "incorrect", "wrong", "unacceptable", "breach")
                )
                and (not old_facets or (bool(newest_facets) and old_facets <= newest_facets))
            )
            if not (
                is_near_verbatim
                or is_short_same_param_nudge
                or is_chronological_same_facet_supersession
            ):
                continue

            fsm_res = advance_thread_workflow_state(
                old_dto.workflow_state,
                ThreadFsmSignal(
                    trigger="CONFIRMED_OFF_THREAD",
                    channel=old_dto.channel,
                ),
            )
            old_row.workflow_state = fsm_res.next_state.value
            old_row.ui_zone = fsm_res.ui_zone.value
            old_row.ball_in_court = fsm_res.ball_in_court.value
            old_row.allow_one_tap_approve = 0
            thr_repo.update_thread_overlay_meta(
                old_dto.thread_id,
                {"superseded_by_thread_id": newest_row.thread_id},
                now_utc=old_ts,
            )
            old_row.updated_at_utc = format_utc_iso(old_ts)
            for cmt in cmt_repo.list_commitments_by_filter(thread_id=old_dto.thread_id):
                if (
                    cmt.direction.value == "OWED_BY_ME"
                    and cmt.status.value in {"COMMITTED", "REQUESTED", "PARTIAL_OPEN"}
                ):
                    cmt_repo.upsert_commitment(
                        fulfill_commitment_cross_channel(cmt, channel=ResolutionChannelTag.EMAIL)
                    )
            folded_ids.append(old_dto.thread_id)

    session.flush()
    return folded_ids


async def resolve_ambiguous_siblings_with_jev(
    session: Session,
    cipher: VaultCipherPort,
    keys: UnlockedVaultKeys,
    *,
    replied_thread_id: str,
    inference_port: TriEngineInferencePort,
    self_aliases: Collection[str] = (),
    clock: ClockPort | None = None,
) -> list[str]:
    """Use `JEV` (`q_sibling_status`, ~350t) to adjudicate ambiguous same-situation/same-sender siblings."""
    clk = clock if clock is not None else SystemUtcClock()
    thr_repo = ThreadAndEventRepo(session, cipher, keys, clock=clk)
    cmt_repo = CommitmentAndOccasionRepo(session, cipher, keys, clock=clk)
    self_set = {canonicalize_handle(h) for h in self_aliases if h.strip()}

    rep_thr = thr_repo.get_thread_by_id(replied_thread_id)
    if rep_thr is None or not rep_thr.situation_id:
        return []
    rep_evs = thr_repo.list_thread_events(rep_thr.thread_id)
    rep_inb = [e for e in rep_evs if e.direction == EventDirection.INBOUND]
    rep_out = [e for e in rep_evs if e.direction == EventDirection.OUTBOUND]
    if not rep_out:
        return []

    rep_cids = {e.sender_contact_id for e in rep_inb if e.sender_contact_id}
    rep_sh = canonicalize_handle(str(rep_thr.overlay_meta.get("sender_handle") or ""))
    rep_summary = (
        f"RepliedThread Subject: {rep_thr.subject}\n"
        f"RepliedThread Inbound: {(rep_inb[-1].normalized_text[:280] if rep_inb else '')}\n"
        f"Outbound Reply Sent: {rep_out[-1].normalized_text[:280]}"
    )

    cand_rows = session.scalars(
        select(ThreadModel).where(
            ThreadModel.situation_id == rep_thr.situation_id,
            ThreadModel.ui_zone == UiZone.ACTION_QUEUE.value,
            ThreadModel.channel == ChannelKind.EMAIL.value,
            ThreadModel.thread_id != rep_thr.thread_id,
        )
    ).all()

    resolved_ids: list[str] = []
    spec = build_jev_sibling_resolution_spec()
    for sib_row in cand_rows:
        if sib_row.dek_scope == DekScope.PERSONAL.value and keys.dek_personal is None:
            continue
        sib_thr = thr_repo._decode_thread(sib_row)
        raw_sib_cc = sib_thr.overlay_meta.get("cc_handles")
        sib_cc = (
            {canonicalize_handle(str(x)) for x in raw_sib_cc if str(x).strip()} - self_set
            if isinstance(raw_sib_cc, list)
            else set()
        )
        if sib_cc:
            continue
        sib_evs = thr_repo.list_thread_events(sib_thr.thread_id)
        sib_inb = [e for e in sib_evs if e.direction == EventDirection.INBOUND]
        if not sib_inb:
            continue
        sib_cids = {e.sender_contact_id for e in sib_inb if e.sender_contact_id}
        sib_sh = canonicalize_handle(str(sib_thr.overlay_meta.get("sender_handle") or ""))
        if not ((sib_cids & rep_cids) or (sib_sh and sib_sh == rep_sh)):
            continue

        raw_jev = await inference_port.classify_jev_heads(
            call_id=f"jev_sib_{sib_thr.thread_id[:8]}",
            lane=PriorityLane.LOW,
            text=f"CandidateSiblingThread Subject: {sib_thr.subject}\nBody: {sib_inb[-1].normalized_text[:320]}",
            context=rep_summary,
            specs=[spec],
        )
        is_superseded, _ = parse_jev_sibling_resolution(raw_jev, min_confidence=0.85)
        if not is_superseded:
            continue

        fsm_res = advance_thread_workflow_state(
            sib_thr.workflow_state,
            ThreadFsmSignal(trigger="CONFIRMED_OFF_THREAD", channel=sib_thr.channel),
        )
        sib_row.workflow_state = fsm_res.next_state.value
        sib_row.ui_zone = fsm_res.ui_zone.value
        sib_row.ball_in_court = fsm_res.ball_in_court.value
        sib_row.allow_one_tap_approve = 0
        thr_repo.update_thread_overlay_meta(
            sib_thr.thread_id,
            {"resolved_by_sibling_thread_id": rep_thr.thread_id},
        )
        for cmt in cmt_repo.list_commitments_by_filter(thread_id=sib_thr.thread_id):
            if (
                cmt.direction.value == "OWED_BY_ME"
                and cmt.status.value in {"COMMITTED", "REQUESTED", "PARTIAL_OPEN"}
            ):
                cmt_repo.upsert_commitment(
                    fulfill_commitment_cross_channel(cmt, channel=ResolutionChannelTag.EMAIL)
                )
        resolved_ids.append(sib_thr.thread_id)

    session.flush()
    return resolved_ids


__all__ = [
    "APP_ID",
    "UndoHoldCoordinator",
    "OutboxTransmitterDispatcher",
    "resolve_superseded_sibling_threads_on_outbound",
    "resolve_ambiguous_siblings_with_jev",
    "consolidate_duplicate_unanswered_nudges",
]
