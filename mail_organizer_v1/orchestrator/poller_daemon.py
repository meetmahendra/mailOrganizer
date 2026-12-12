# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Thin Background Poller Daemon (`STEP_06` § 2).

Coordinates periodic per-user maintenance & delta checks under `PriorityLane.LOW`:
1. Incremental `MailProviderPort.fetch_history_delta` (`PriorityLane.LOW`) -> enqueues `GMAIL_DELTA`
   into `DurableInboundQueuePort` (recording `OAuthHealthStatus.REAUTH_REQUIRED` on OAuth failure).
2. Native `SENT` drift check (`MailProviderPort.has_external_sent_reply_since`) ->
   `DraftAndChaseRepo.invalidate_if_external_sent` (`SUPERSEDED_BY_EXTERNAL_SEND`).
3. `M2` subordinate no-reply SLA check (`ManagerialMode.M1_QUIET_WATCH -> M2_NO_REPLY_SLA`
   when `sla_due_utc <= now_utc`, promoting thread to `ACTION_QUEUE` & `BallInCourt.USER`).
4. `PROC-D06` counterparty-TZ `17:00` chaser staging (`evaluate_owed_to_me_chaser_staging`
   for due `OWED_TO_ME` commitments, staging follow-up draft & surfacing thread).
5. `60m` `O1` staff-chase cutoff escalation (`StaffChaseStatus.PENDING_REPLY` with
   `sla_cutoff_utc <= now_utc` -> `ESCALATED_TIMEOUT`, promoting parent `AWAITING_INTERNAL_INPUT`
   thread to `NEEDS_DECISION` / `BallInCourt.USER`).
6. `30m` idle `:memory:` vault handle eviction (`vault_pool.evict_idle_handles(now_utc)`).
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime, timedelta
import json
import logging
from typing import Any
import uuid

from sqlalchemy import select
from sqlalchemy.orm import Session

from core_platform.app.llm.typesafe_provider import TwoLanePriorityLimiter

from mail_organizer_v1.adapters.gmail_adapter import GmailReauthRequiredError, GmailRestAdapter
from mail_organizer_v1.adapters.transcript_ram_webhooks import EphemeralRamAudioAdapter
from mail_organizer_v1.adapters.whatsapp_adapter import WhatsAppAdapter
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    BallInCourt,
    CommitmentStatus,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    ManagerialMode,
    OAuthHealthStatus,
    PriorityLane,
    QueueJobKind,
    RecipientAction,
    RelationshipTier,
    StaffChaseStatus,
    ThreadWorkflowState,
    TwoLaneMaxLowConcurrency,
    UiZone,
)
from mail_organizer_v1.contracts.envelopes import (
    FestivalRecord,
    StagedDraftDto,
    TelemetryCountersDto,
)
from mail_organizer_v1.contracts.ports import (
    DurableInboundQueuePort,
    MailProviderPort,
    SovereignVaultPort,
    TenantOrgAndKnowledgePort,
    VaultCipherPort,
)
from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys
from mail_organizer_v1.domain.commitment_machine import (
    TERMINAL_COMMITMENT_STATUSES,
    evaluate_owed_to_me_chaser_staging,
)
from mail_organizer_v1.domain.managerial_oversight import NO_CC_REPLY_CHECK_PHRASE
from mail_organizer_v1.domain.triage_decision_policy import evaluate_monotonic_reopen_promotion
from mail_organizer_v1.platform_ext.oauth_webhook_broker import OAuthReauthRequiredError
from mail_organizer_v1.platform_ext.vault_pool import SovereignVaultPool, format_utc_iso, parse_utc_iso
from mail_organizer_v1.storage.repositories import (
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
)
from mail_organizer_v1.storage.vault_models import (
    CommitmentModel,
    StaffChaseModel,
    StagedDraftModel,
    ThreadModel,
)

logger = logging.getLogger("mail_organizer_v1.orchestrator.poller")

_ACTIVE_DRAFT_STATES = (
    DraftStatus.STAGED.value,
    DraftStatus.UNDO_HOLD.value,
)


class PollerDaemon:
    """Periodic low-priority delta poller, SLA escalator, `17:00` chaser stager & idle RAM evictor."""

    def __init__(
        self,
        *,
        vault_pool: SovereignVaultPort,
        inbound_queue: DurableInboundQueuePort,
        cipher: VaultCipherPort | None = None,
        mail_port: MailProviderPort | None = None,
        whatsapp_adapter: WhatsAppAdapter | None = None,
        audio_adapter: EphemeralRamAudioAdapter | None = None,
        sandbox_origin: str | None = None,
        tenant_service: TenantOrgAndKnowledgePort | None = None,
        external_thread_id_resolver: Callable[[str, int, str], str] | None = None,
        sender_handle_resolver: Callable[[str, int, str], str] | None = None,
        pending_synthesis_sweeper: Callable[[str, int], Awaitable[int]] | None = None,
        owner_digest_notifier: Callable[[str, int], Awaitable[int]] | None = None,
        priority_limiter: TwoLanePriorityLimiter | None = None,
        known_users_provider: Callable[[], list[tuple[str, int]]] | None = None,
        default_region_code: str = "IN",
        clock: ClockPort | None = None,
        poll_interval_seconds: float = 30.0,
    ) -> None:
        self._vault_pool = vault_pool
        self._inbound_queue = inbound_queue
        self._cipher: VaultCipherPort = cipher if cipher is not None else vault_pool
        self._mail_port = mail_port
        self._whatsapp_adapter = whatsapp_adapter
        self._audio_adapter = audio_adapter
        self._sandbox_origin = (
            sandbox_origin.strip().rstrip("/")
            if sandbox_origin is not None and sandbox_origin.strip()
            else None
        )
        self._tenant_service = tenant_service
        self._external_thread_id_resolver = external_thread_id_resolver
        self._sender_handle_resolver = sender_handle_resolver
        self._pending_synthesis_sweeper = pending_synthesis_sweeper
        self._owner_digest_notifier = owner_digest_notifier
        self._limiter = (
            priority_limiter
            if priority_limiter is not None
            else TwoLanePriorityLimiter(max_low_concurrency=TwoLaneMaxLowConcurrency)
        )
        self._known_users_provider = known_users_provider
        self._default_region_code = default_region_code.strip() or "IN"
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._poll_interval_seconds = max(0.1, float(poll_interval_seconds))
        self._stop_event = asyncio.Event()
        self._is_running = False
        self._cycles_completed = 0
        self._enqueued_deltas_total = 0
        self._backfilled_ext_tids_users: set[tuple[str, int]] = set()
        self._last_drift_check_by_thread: dict[tuple[str, int, str], datetime] = {}

    @property
    def is_running(self) -> bool:
        return self._is_running

    @property
    def cycles_completed(self) -> int:
        return self._cycles_completed

    def set_owner_digest_notifier(
        self,
        notifier: Callable[[str, int], Awaitable[int]] | None,
    ) -> None:
        """Bind optional Level-5 surface callback pushing paced WhatsApp digests to the owner."""
        self._owner_digest_notifier = notifier

    @property
    def enqueued_deltas_total(self) -> int:
        return self._enqueued_deltas_total

    @property
    def poll_interval_seconds(self) -> float:
        return self._poll_interval_seconds

    def set_poll_interval_seconds(self, value: float) -> None:
        self._poll_interval_seconds = max(0.1, float(value))

    def _iter_vault_coords(self) -> list[tuple[str, int]]:
        coords: dict[tuple[str, int], None] = {}
        if self._known_users_provider is not None:
            for item in self._known_users_provider():
                coords[item] = None
        if isinstance(self._vault_pool, SovereignVaultPool):
            for known in self._vault_pool.list_known_vault_coords():
                coords[known] = None
        return list(coords.keys())

    async def poll_user_once(
        self,
        tenant_id: str,
        user_id: int,
    ) -> dict[str, Any]:
        """Run one complete poller pass for `(tenant_id, user_id)`."""
        clean_tid = tenant_id.strip()
        now_utc = self._clock.now_utc()

        enqueued_deltas = 0
        superseded_drafts = 0
        m2_escalated = 0
        chasers_staged = 0
        o1_timeouts_escalated = 0
        oauth_reauth = False

        # Load company holidays across (UTC-1d .. UTC+1d) for counterparty-TZ 17:00 chaser checks
        holidays: list[FestivalRecord] = []
        if self._tenant_service is not None:
            try:
                seen_hdates: set[Any] = set()
                for day_offset in (-1, 0, 1):
                    cand_date = now_utc.date() + timedelta(days=day_offset)
                    fest_list = await self._tenant_service.list_active_festivals(
                        clean_tid,
                        cand_date,
                        self._default_region_code,
                    )
                    for fest in fest_list:
                        if fest.cal_date not in seen_hdates:
                            holidays.append(fest)
                            seen_hdates.add(fest.cal_date)
                    if (
                        cand_date.weekday() < 5
                        and cand_date not in seen_hdates
                        and await self._tenant_service.is_non_working_date(
                            clean_tid,
                            cand_date,
                            self._default_region_code,
                        )
                    ):
                        holidays.append(
                            FestivalRecord(
                                cal_id=f"hol_{cand_date.isoformat()}",
                                tenant_id=clean_tid,
                                cal_date=cand_date,
                                region_code=self._default_region_code,
                                occasion_name="Company Holiday",
                                is_company_holiday=True,
                                enable_festival_wish=False,
                            )
                        )
                        seen_hdates.add(cand_date)
            except Exception:
                holidays = []

        # ── 1. Incremental Gmail History Delta under PriorityLane.LOW ─────────
        if self._mail_port is not None:
            start_hid: str | None = None
            async with self._vault_pool.acquire_user_session(
                clean_tid, user_id, write=False
            ) as r_handle:
                r_keys: UnlockedVaultKeys = getattr(r_handle, "keys")
                prof_repo = VaultProfileAndConsentRepo(
                    r_handle.session, self._cipher, r_keys, clock=self._clock
                )
                prof = prof_repo.get_user_profile(user_id)
                if prof is not None and prof.bootstrap_completed_utc is not None:
                    start_hid = prof.last_history_id or prof.initial_history_id or "0"

            if start_hid is not None:
                try:
                    async with self._limiter.acquire(PriorityLane.LOW.value):
                        delta_envs, new_hid = await self._mail_port.fetch_history_delta(
                            clean_tid, user_id, start_hid
                        )
                    if delta_envs:
                        payload_json = json.dumps(
                            {
                                "envelopes": [
                                    env.model_dump(mode="json") for env in delta_envs
                                ],
                                "start_history_id": start_hid,
                                "new_history_id": new_hid,
                            },
                            separators=(",", ":"),
                        )
                        idem_key = (
                            f"gmail_delta:{start_hid}:{new_hid}:"
                            f"{delta_envs[0].external_msg_id}:{len(delta_envs)}"
                        )
                        job_id_enq = await self._inbound_queue.enqueue_idempotent(
                            clean_tid,
                            user_id,
                            QueueJobKind.GMAIL_DELTA,
                            idem_key,
                            payload_json,
                        )
                        if job_id_enq:
                            enqueued_deltas += len(delta_envs)
                    if new_hid and new_hid != start_hid:
                        async with self._vault_pool.acquire_user_session(
                            clean_tid, user_id, write=True
                        ) as h_upd:
                            h_keys: UnlockedVaultKeys = getattr(h_upd, "keys")
                            w_prof_repo = VaultProfileAndConsentRepo(
                                h_upd.session, self._cipher, h_keys, clock=self._clock
                            )
                            curr_prof = w_prof_repo.get_user_profile(user_id)
                            if curr_prof is not None:
                                w_prof_repo.upsert_user_profile(
                                    current_title=curr_prof.current_title,
                                    self_aliases=curr_prof.self_aliases,
                                    owned_domains=curr_prof.owned_domains,
                                    cohort_style_priors=curr_prof.cohort_style_priors,
                                    is_solo_operator=curr_prof.is_solo_operator,
                                    last_history_id=new_hid,
                                    user_id=user_id,
                                )
                except (GmailReauthRequiredError, OAuthReauthRequiredError):
                    oauth_reauth = True
                    if self._tenant_service is not None:
                        await self._tenant_service.record_zero_plaintext_telemetry(
                            clean_tid,
                            user_id,
                            TelemetryCountersDto(
                                oauth_status=OAuthHealthStatus.REAUTH_REQUIRED
                            ),
                        )

        # ── 1b. Optional Omnichannel Sandbox Pull-Sync (Auto-Disabled in Production) ──
        if self._sandbox_origin is not None:
            boot_ready = False
            owner_names_hint: list[str] = []
            async with self._vault_pool.acquire_user_session(
                clean_tid, user_id, write=False
            ) as o_handle:
                o_keys: UnlockedVaultKeys = getattr(o_handle, "keys")
                o_prof_repo = VaultProfileAndConsentRepo(
                    o_handle.session, self._cipher, o_keys, clock=self._clock
                )
                o_prof = o_prof_repo.get_user_profile(user_id)
                if o_prof is not None and o_prof.bootstrap_completed_utc is not None:
                    boot_ready = True
                    for al in o_prof.self_aliases:
                        if "@" not in al and al.strip():
                            owner_names_hint.append(al.strip())

            if boot_ready:
                try:
                    async with self._limiter.acquire(PriorityLane.LOW.value):
                        wa_events = (
                            await self._whatsapp_adapter.fetch_sandbox_deliveries(
                                clean_tid, user_id
                            )
                            if self._whatsapp_adapter is not None
                            else []
                        )
                        call_jobs, mtg_jobs = (
                            await self._audio_adapter.fetch_sandbox_calls_and_meetings(
                                self._sandbox_origin,
                                clean_tid,
                                user_id,
                                owner_names=owner_names_hint,
                            )
                            if self._audio_adapter is not None
                            else ([], [])
                        )

                    if wa_events or call_jobs or mtg_jobs:
                        unseen_wa = []
                        unseen_calls = []
                        unseen_mtgs = []
                        async with self._vault_pool.acquire_user_session(
                            clean_tid, user_id, write=False
                        ) as chk_h:
                            chk_keys: UnlockedVaultKeys = getattr(chk_h, "keys")
                            chk_thr_repo = ThreadAndEventRepo(
                                chk_h.session,
                                self._cipher,
                                chk_keys,
                                clock=self._clock,
                            )
                            for wa_ev in wa_events:
                                if not chk_thr_repo.exists_event_by_external_id(
                                    wa_ev.envelope.external_msg_id
                                ):
                                    unseen_wa.append(wa_ev)
                            for c_idem, c_pay in call_jobs:
                                c_ref = str(c_pay.get("external_ref_id") or "")
                                if c_ref and not chk_thr_repo.exists_event_by_external_id(c_ref):
                                    unseen_calls.append((c_idem, c_pay))
                            for m_idem, m_pay in mtg_jobs:
                                m_ref = str(m_pay.get("external_ref_id") or "")
                                if m_ref and not chk_thr_repo.exists_event_by_external_id(m_ref):
                                    unseen_mtgs.append((m_idem, m_pay))

                        for wa_ev in unseen_wa:
                            j_wa = await self._inbound_queue.enqueue_idempotent(
                                clean_tid,
                                user_id,
                                QueueJobKind.WA_INBOUND,
                                wa_ev.idempotency_key,
                                wa_ev.model_dump_json(),
                            )
                            if j_wa:
                                enqueued_deltas += 1
                        for c_idem, c_pay in unseen_calls:
                            j_c = await self._inbound_queue.enqueue_idempotent(
                                clean_tid,
                                user_id,
                                QueueJobKind.CALL_TRANSCRIPT,
                                c_idem,
                                json.dumps(c_pay, separators=(",", ":")),
                            )
                            if j_c:
                                enqueued_deltas += 1
                        for m_idem, m_pay in unseen_mtgs:
                            j_m = await self._inbound_queue.enqueue_idempotent(
                                clean_tid,
                                user_id,
                                QueueJobKind.MEETING_TRANSCRIPT,
                                m_idem,
                                json.dumps(m_pay, separators=(",", ":")),
                            )
                            if j_m:
                                enqueued_deltas += 1
                except Exception as exc:
                    logger.debug(
                        "[PollerDaemon] Sandbox omnichannel pull skipped for (%s, %s): %s",
                        clean_tid,
                        user_id,
                        exc,
                    )

        # ── 1c. One-Time Legacy Vault external_thread_id_enc Backfill ─────────
        user_coord = (clean_tid, user_id)
        if (
            user_coord not in self._backfilled_ext_tids_users
            and isinstance(self._mail_port, GmailRestAdapter)
        ):
            has_null_ext = False
            async with self._vault_pool.acquire_user_session(
                clean_tid, user_id, write=False
            ) as bf_r:
                null_row = bf_r.session.scalar(
                    select(ThreadModel.thread_id)
                    .where(
                        ThreadModel.channel == "EMAIL",
                        ThreadModel.external_thread_id_enc.is_(None),
                    )
                    .limit(1)
                )
                has_null_ext = null_row is not None
            if not has_null_ext:
                self._backfilled_ext_tids_users.add(user_coord)
            else:
                try:
                    provider_tids = await self._mail_port.list_thread_ids(
                        clean_tid, user_id, max_total=1000
                    )
                    remaining_nulls = 0
                    if provider_tids:
                        matched_pairs: list[tuple[str, str]] = []
                        async with self._vault_pool.acquire_user_session(
                            clean_tid, user_id, write=True
                        ) as bf_w:
                            bf_keys: UnlockedVaultKeys = getattr(bf_w, "keys")
                            bf_repo = ThreadAndEventRepo(
                                bf_w.session,
                                self._cipher,
                                bf_keys,
                                clock=self._clock,
                            )
                            hmac_to_ext = {
                                self._cipher.blind_hmac(ptid, bf_keys.k_hmac): ptid
                                for ptid in provider_tids
                            }
                            null_models = bf_w.session.scalars(
                                select(ThreadModel).where(
                                    ThreadModel.channel == "EMAIL",
                                    ThreadModel.external_thread_id_enc.is_(None),
                                )
                            ).all()
                            for n_row in null_models:
                                matched_ext = hmac_to_ext.get(n_row.external_thread_hmac)
                                if matched_ext:
                                    matched_pairs.append((n_row.thread_id, matched_ext))
                                else:
                                    remaining_nulls += 1
                            for n_tid, m_ext in matched_pairs:
                                bf_repo.update_thread_overlay_meta(
                                    n_tid,
                                    {"external_thread_id": m_ext},
                                    external_thread_id=m_ext,
                                    now_utc=now_utc,
                                )
                        # Populate RFC Message-ID & References on backfilled active/waiting threads
                        for n_tid, m_ext in matched_pairs:
                            rfc_mid, rfc_refs = await self._mail_port.fetch_thread_reply_headers(
                                clean_tid, user_id, m_ext
                            )
                            if rfc_mid or rfc_refs:
                                async with self._vault_pool.acquire_user_session(
                                    clean_tid, user_id, write=True
                                ) as bf_h2:
                                    bf_k2: UnlockedVaultKeys = getattr(bf_h2, "keys")
                                    bf_r2 = ThreadAndEventRepo(
                                        bf_h2.session,
                                        self._cipher,
                                        bf_k2,
                                        clock=self._clock,
                                    )
                                    hdr_meta: dict[str, Any] = {}
                                    if rfc_mid:
                                        hdr_meta["last_inbound_rfc_message_id"] = rfc_mid
                                    if rfc_refs:
                                        hdr_meta["rfc_references_ids"] = list(rfc_refs)
                                    bf_r2.update_thread_overlay_meta(
                                        n_tid,
                                        hdr_meta,
                                        now_utc=now_utc,
                                    )
                    if remaining_nulls == 0:
                        self._backfilled_ext_tids_users.add(user_coord)
                except Exception as exc:
                    logger.debug(
                        "[PollerDaemon] Legacy external_thread_id backfill skipped for (%s, %s): %s",
                        clean_tid,
                        user_id,
                        exc,
                    )

        # ── 2. Pre-inspect active draft threads for native SENT drift ─────────
        drift_candidates: list[tuple[str, str, Any]] = []
        if self._mail_port is not None:
            async with self._vault_pool.acquire_user_session(
                clean_tid, user_id, write=False
            ) as d_handle:
                d_keys: UnlockedVaultKeys = getattr(d_handle, "keys")
                thr_repo_r = ThreadAndEventRepo(
                    d_handle.session, self._cipher, d_keys, clock=self._clock
                )
                draft_rows = d_handle.session.scalars(
                    select(StagedDraftModel).where(
                        StagedDraftModel.status.in_(_ACTIVE_DRAFT_STATES)
                    )
                ).all()
                seen_tids: set[str] = set()
                for d_row in draft_rows:
                    if d_row.thread_id in seen_tids:
                        continue
                    seen_tids.add(d_row.thread_id)
                    thr_rec = thr_repo_r.get_thread_by_id(d_row.thread_id)
                    if thr_rec is None or thr_rec.channel.value != "EMAIL":
                        continue
                    if thr_rec.ui_zone != UiZone.ACTION_QUEUE:
                        continue
                    drift_key = (clean_tid, user_id, thr_rec.thread_id)
                    last_chk = self._last_drift_check_by_thread.get(drift_key)
                    if last_chk is not None and (now_utc - last_chk) < timedelta(minutes=5):
                        continue
                    ext_tid = thr_rec.external_thread_id or (
                        self._external_thread_id_resolver(
                            clean_tid, user_id, thr_rec.thread_id
                        )
                        if self._external_thread_id_resolver is not None
                        else f"ext:{thr_rec.thread_id}"
                    )
                    if ext_tid.startswith(("wa:", "call:", "mtg:", "meeting:", "tr_thr:")):
                        continue
                    self._last_drift_check_by_thread[drift_key] = now_utc
                    drift_candidates.append(
                        (thr_rec.thread_id, ext_tid, thr_rec.updated_at_utc)
                    )

        drifted_thread_ids: set[str] = set()
        if self._mail_port is not None:
            for tid_val, ext_tid_val, since_utc in drift_candidates:
                if await self._mail_port.has_external_sent_reply_since(
                    clean_tid, user_id, ext_tid_val, since_utc
                ):
                    drifted_thread_ids.add(tid_val)

        # ── 3. Serialized Vault Write Pass: Drift, M2 SLA, 17:00 Chasers, O1 60m Cutoff ──
        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=True
        ) as w_handle:
            session: Session = w_handle.session
            keys: UnlockedVaultKeys = getattr(w_handle, "keys")
            allow_personal = keys.dek_personal is not None and not keys.is_break_glass_handover

            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            cmt_repo = CommitmentAndOccasionRepo(session, self._cipher, keys, clock=self._clock)
            contact_repo = ContactAndIdentityRepo(session, self._cipher, keys, clock=self._clock)

            # 3a. Apply native SENT drift invalidation
            for drifted_tid in drifted_thread_ids:
                inv_count = draft_repo.invalidate_if_external_sent(
                    drifted_tid, now_utc=now_utc
                )
                superseded_drafts += inv_count
                thr_obj = thr_repo.get_thread_by_id(drifted_tid)
                if thr_obj is not None:
                    ext_tid = thr_obj.external_thread_id or (
                        self._external_thread_id_resolver(
                            clean_tid, user_id, thr_obj.thread_id
                        )
                        if self._external_thread_id_resolver is not None
                        else f"ext:{thr_obj.thread_id}"
                    )
                    thr_repo.upsert_thread(
                        external_thread_id=ext_tid,
                        channel=thr_obj.channel,
                        dek_scope=thr_obj.dek_scope,
                        ui_zone=UiZone.BRIEFING_WAITING,
                        workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
                        recipient_action=thr_obj.recipient_action,
                        urgency_tier=thr_obj.urgency_tier,
                        subject=thr_obj.subject,
                        project_id=thr_obj.project_id,
                        situation_id=thr_obj.situation_id,
                        managerial_mode=thr_obj.managerial_mode,
                        ball_in_court=BallInCourt.COUNTERPARTY,
                        pre_t0_bucket=thr_obj.pre_t0_bucket,
                        is_bcc_recipient=thr_obj.is_bcc_recipient,
                        allow_one_tap_approve=False,
                        sla_due_utc=thr_obj.sla_due_utc,
                        resurface_at_utc=thr_obj.resurface_at_utc,
                        desktop_staged_slot_utc=thr_obj.desktop_staged_slot_utc,
                        card_summary=thr_obj.card_summary,
                        precomputed_diff=thr_obj.precomputed_diff,
                        cnt_rev_rows=thr_obj.cnt_rev_rows,
                        loss_aversion_banner=thr_obj.loss_aversion_banner,
                        thread_id=thr_obj.thread_id,
                        now_utc=now_utc,
                    )

            # 3b. M2 Subordinate No-Reply SLA Check (M1_QUIET_WATCH -> M2_NO_REPLY_SLA)
            m1_rows = session.scalars(
                select(ThreadModel).where(
                    ThreadModel.managerial_mode == ManagerialMode.M1_QUIET_WATCH.value,
                    ThreadModel.sla_due_utc.is_not(None),
                )
            ).all()
            for m1_row in m1_rows:
                if m1_row.dek_scope == "PERSONAL" and not allow_personal:
                    continue
                if m1_row.sla_due_utc is None:
                    continue
                sla_dt = parse_utc_iso(m1_row.sla_due_utc)
                if now_utc < sla_dt:
                    continue
                thr_m1 = thr_repo.get_thread_by_id(m1_row.thread_id)
                if thr_m1 is None:
                    continue
                ext_tid = thr_m1.external_thread_id or (
                    self._external_thread_id_resolver(
                        clean_tid, user_id, thr_m1.thread_id
                    )
                    if self._external_thread_id_resolver is not None
                    else f"ext:{thr_m1.thread_id}"
                )
                banner = (
                    thr_m1.loss_aversion_banner
                    or f"⏰ {NO_CC_REPLY_CHECK_PHRASE} — confirm if handled off-thread or send a gentle check-in."
                )
                thr_repo.upsert_thread(
                    external_thread_id=ext_tid,
                    channel=thr_m1.channel,
                    dek_scope=thr_m1.dek_scope,
                    ui_zone=UiZone.ACTION_QUEUE,
                    workflow_state=ThreadWorkflowState.NEEDS_DECISION,
                    recipient_action=thr_m1.recipient_action,
                    urgency_tier=thr_m1.urgency_tier,
                    subject=thr_m1.subject,
                    project_id=thr_m1.project_id,
                    situation_id=thr_m1.situation_id,
                    managerial_mode=ManagerialMode.M2_NO_REPLY_SLA,
                    ball_in_court=BallInCourt.USER,
                    pre_t0_bucket=thr_m1.pre_t0_bucket,
                    is_bcc_recipient=thr_m1.is_bcc_recipient,
                    allow_one_tap_approve=thr_m1.allow_one_tap_approve,
                    sla_due_utc=thr_m1.sla_due_utc,
                    resurface_at_utc=thr_m1.resurface_at_utc,
                    desktop_staged_slot_utc=thr_m1.desktop_staged_slot_utc,
                    card_summary=thr_m1.card_summary,
                    precomputed_diff=thr_m1.precomputed_diff,
                    cnt_rev_rows=thr_m1.cnt_rev_rows,
                    loss_aversion_banner=banner,
                    thread_id=thr_m1.thread_id,
                    now_utc=now_utc,
                )
                m2_escalated += 1

            # 3c. PROC-D06 Counterparty-TZ >= 17:00 Chaser Staging for OWED_TO_ME Commitments
            owed_to_me = cmt_repo.list_commitments_by_filter()
            for cmt in owed_to_me:
                if cmt.status in TERMINAL_COMMITMENT_STATUSES:
                    continue
                if cmt.direction.value != "OWED_TO_ME":
                    continue

                cmt_row = session.get(CommitmentModel, cmt.commitment_id)
                if cmt_row is not None and cmt_row.last_nudged_utc is not None:
                    last_nudged_dt = parse_utc_iso(cmt_row.last_nudged_utc)
                    if (now_utc - last_nudged_dt).total_seconds() < 43_200.0:
                        continue

                thr_cmt = (
                    thr_repo.get_thread_by_id(cmt.thread_id)
                    if cmt.thread_id is not None
                    else None
                )
                eff_urgency = thr_cmt.urgency_tier if thr_cmt is not None else None
                decision = (
                    evaluate_owed_to_me_chaser_staging(
                        cmt,
                        now_utc=now_utc,
                        urgency_tier=eff_urgency,
                        holidays=holidays,
                        region_code=self._default_region_code,
                    )
                    if eff_urgency is not None
                    else evaluate_owed_to_me_chaser_staging(
                        cmt,
                        now_utc=now_utc,
                        holidays=holidays,
                        region_code=self._default_region_code,
                    )
                )
                if not decision.stage_chaser_now:
                    continue

                if cmt_row is not None:
                    cmt_row.last_nudged_utc = format_utc_iso(now_utc)

                if thr_cmt is not None:
                    cp_handle = ""
                    if cmt.counterparty_contact_id is not None:
                        cp_c = contact_repo.get_by_id(cmt.counterparty_contact_id)
                        if cp_c is not None:
                            cp_handle = cp_c.primary_handle
                    if not cp_handle:
                        ov_sh = thr_cmt.overlay_meta.get("sender_handle")
                        if isinstance(ov_sh, str) and ov_sh and ov_sh != "counterparty@example.com":
                            cp_handle = ov_sh
                    if not cp_handle:
                        resolved_cp = thr_repo.resolve_thread_counterparty(thr_cmt.thread_id)
                        if resolved_cp is not None:
                            cp_handle = resolved_cp.primary_handle
                    if not cp_handle and self._sender_handle_resolver is not None:
                        cp_handle = self._sender_handle_resolver(
                            clean_tid, user_id, thr_cmt.thread_id
                        )
                    to_tuple = (cp_handle,) if cp_handle else ()
                    chaser_subj = (
                        thr_cmt.subject
                        if thr_cmt.subject.lower().startswith("re:")
                        else f"Re: {thr_cmt.subject}"
                    )
                    chaser_body = (
                        f"Following up on '{cmt.title_short}' — please share a quick status update when convenient."
                    )
                    draft_repo.stage_or_bump_draft(
                        StagedDraftDto(
                            draft_id=str(uuid.uuid4()),
                            thread_id=thr_cmt.thread_id,
                            draft_version=1,
                            status=DraftStatus.STAGED,
                            draft_mode=DraftMode.FULL_PROSE_DRAFT,
                            dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
                            to_handles=to_tuple,
                            cc_handles=(),
                            subject=chaser_subj,
                            body_text=chaser_body,
                            voice_gist_pills=(),
                            track_changes_html_tokens=(),
                            readback_chips=(),
                            attached_vault_ids=(),
                            mixed_domain_warning=False,
                            unshared_cloud_link_warning=False,
                            unshared_drive_urls=(),
                        ),
                        now_utc=now_utc,
                    )
                    ext_tid = thr_cmt.external_thread_id or (
                        self._external_thread_id_resolver(
                            clean_tid, user_id, thr_cmt.thread_id
                        )
                        if self._external_thread_id_resolver is not None
                        else f"ext:{thr_cmt.thread_id}"
                    )
                    thr_repo.upsert_thread(
                        external_thread_id=ext_tid,
                        channel=thr_cmt.channel,
                        dek_scope=thr_cmt.dek_scope,
                        ui_zone=UiZone.ACTION_QUEUE,
                        workflow_state=ThreadWorkflowState.READY_TO_SEND,
                        recipient_action=thr_cmt.recipient_action,
                        urgency_tier=thr_cmt.urgency_tier,
                        subject=thr_cmt.subject,
                        project_id=thr_cmt.project_id,
                        situation_id=thr_cmt.situation_id,
                        managerial_mode=thr_cmt.managerial_mode,
                        ball_in_court=BallInCourt.USER,
                        pre_t0_bucket=thr_cmt.pre_t0_bucket,
                        is_bcc_recipient=thr_cmt.is_bcc_recipient,
                        allow_one_tap_approve=(not thr_cmt.is_bcc_recipient),
                        sla_due_utc=thr_cmt.sla_due_utc,
                        resurface_at_utc=thr_cmt.resurface_at_utc,
                        desktop_staged_slot_utc=thr_cmt.desktop_staged_slot_utc,
                        card_summary=thr_cmt.card_summary,
                        precomputed_diff=thr_cmt.precomputed_diff,
                        cnt_rev_rows=thr_cmt.cnt_rev_rows,
                        loss_aversion_banner=f"17:00 follow-up chaser staged: {cmt.title_short}",
                        thread_id=thr_cmt.thread_id,
                        now_utc=now_utc,
                    )
                chasers_staged += 1

            # 3d. 60m O1 Staff-Chase Cutoff Escalation (PENDING_REPLY -> ESCALATED_TIMEOUT)
            pending_chases = session.scalars(
                select(StaffChaseModel).where(
                    StaffChaseModel.status.in_(
                        (
                            StaffChaseStatus.PENDING_REPLY.value,
                            StaffChaseStatus.STAGED_AWAITING_TAP.value,
                        )
                    )
                )
            ).all()
            for ch_row in pending_chases:
                thr_scope = draft_repo._resolve_thread_scope(ch_row.thread_id)
                if thr_scope.value == "PERSONAL" and not allow_personal:
                    continue
                cutoff_dt = parse_utc_iso(ch_row.sla_cutoff_utc)
                if now_utc < cutoff_dt:
                    continue

                ch_row.status = StaffChaseStatus.ESCALATED_TIMEOUT.value
                o1_timeouts_escalated += 1

                p_thr = thr_repo.get_thread_by_id(ch_row.thread_id)
                if p_thr is not None:
                    ext_tid = p_thr.external_thread_id or (
                        self._external_thread_id_resolver(
                            clean_tid, user_id, p_thr.thread_id
                        )
                        if self._external_thread_id_resolver is not None
                        else f"ext:{p_thr.thread_id}"
                    )
                    thr_repo.upsert_thread(
                        external_thread_id=ext_tid,
                        channel=p_thr.channel,
                        dek_scope=p_thr.dek_scope,
                        ui_zone=UiZone.ACTION_QUEUE,
                        workflow_state=ThreadWorkflowState.NEEDS_DECISION,
                        recipient_action=p_thr.recipient_action,
                        urgency_tier=p_thr.urgency_tier,
                        subject=p_thr.subject,
                        project_id=p_thr.project_id,
                        situation_id=p_thr.situation_id,
                        managerial_mode=p_thr.managerial_mode,
                        ball_in_court=BallInCourt.USER,
                        pre_t0_bucket=p_thr.pre_t0_bucket,
                        is_bcc_recipient=p_thr.is_bcc_recipient,
                        allow_one_tap_approve=False,
                        sla_due_utc=p_thr.sla_due_utc,
                        resurface_at_utc=p_thr.resurface_at_utc,
                        desktop_staged_slot_utc=p_thr.desktop_staged_slot_utc,
                        card_summary=p_thr.card_summary,
                        precomputed_diff=p_thr.precomputed_diff,
                        cnt_rev_rows=p_thr.cnt_rev_rows,
                        loss_aversion_banner="Internal O1 staff chase hit 60m SLA cutoff without reply.",
                        thread_id=p_thr.thread_id,
                        now_utc=now_utc,
                    )

            # 3e. Model-free Provisional Reopen Engine (triggers promote swept/digest threads -> ACTION_QUEUE)
            reopened_threads = 0
            all_vault_thrs = thr_repo.list_threads_by_zone(None)
            open_action_sids = {
                t.situation_id
                for t in all_vault_thrs
                if t.ui_zone == UiZone.ACTION_QUEUE and t.situation_id is not None
            }
            active_cmt_tids = {
                c.thread_id
                for c in owed_to_me
                if c.thread_id is not None
                and c.status
                in {
                    CommitmentStatus.COMMITTED,
                    CommitmentStatus.REQUESTED,
                    CommitmentStatus.PARTIAL_OPEN,
                }
            }
            for cand_thr in all_vault_thrs:
                if cand_thr.ui_zone == UiZone.ACTION_QUEUE:
                    continue
                ov = cand_thr.overlay_meta or {}
                if (
                    cand_thr.ui_zone == UiZone.BRIEFING_WAITING
                    and ov.get("snooze_preset")
                    and cand_thr.resurface_at_utc is not None
                    and cand_thr.resurface_at_utc <= now_utc
                ):
                    upd_snooze = {
                        **ov,
                        "reopened_from_zone": cand_thr.ui_zone.value,
                        "reopen_reason": "SNOOZE_RESURFACED",
                        "triage_tier": "TIER_1_NEEDS_YOU",
                    }
                    upd_snooze.pop("snooze_preset", None)
                    upd_snooze.pop("snoozed_until_utc", None)
                    upd_snooze.pop("manual_resolved", None)
                    thr_repo.upsert_thread(
                        external_thread_id=cand_thr.external_thread_id or f"ext:{cand_thr.thread_id}",
                        channel=cand_thr.channel,
                        dek_scope=cand_thr.dek_scope,
                        ui_zone=UiZone.ACTION_QUEUE,
                        workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
                        recipient_action=(
                            cand_thr.recipient_action
                            if cand_thr.recipient_action
                            not in {RecipientAction.READ_KEEP_REF, RecipientAction.ARCHIVE_IGNORE}
                            else RecipientAction.DECIDE_APPROVE
                        ),
                        urgency_tier=cand_thr.urgency_tier,
                        subject=cand_thr.subject,
                        project_id=cand_thr.project_id,
                        situation_id=cand_thr.situation_id,
                        managerial_mode=cand_thr.managerial_mode,
                        ball_in_court=BallInCourt.USER,
                        pre_t0_bucket=cand_thr.pre_t0_bucket,
                        is_bcc_recipient=cand_thr.is_bcc_recipient,
                        allow_one_tap_approve=False,
                        sla_due_utc=cand_thr.sla_due_utc,
                        resurface_at_utc=None,
                        desktop_staged_slot_utc=cand_thr.desktop_staged_slot_utc,
                        card_summary=cand_thr.card_summary,
                        precomputed_diff=cand_thr.precomputed_diff,
                        cnt_rev_rows=cand_thr.cnt_rev_rows,
                        loss_aversion_banner=cand_thr.loss_aversion_banner,
                        overlay_meta=upd_snooze,
                        thread_id=cand_thr.thread_id,
                        now_utc=now_utc,
                    )
                    reopened_threads += 1
                    continue
                if ov.get("manual_resolved") or ov.get("cleared_by_owner") or ov.get("series_superseded_by"):
                    continue
                sh = str(ov.get("sender_handle") or "").strip()
                cp_c = contact_repo.get_by_handle(sh) if sh else None
                tier_upgraded = bool(
                    cand_thr.ui_zone == UiZone.AUTO_SWEPT
                    and cp_c is not None
                    and cp_c.relationship_tier in {RelationshipTier.VIP, RelationshipTier.CLIENT}
                )
                deadline_near = bool(
                    cand_thr.sla_due_utc is not None
                    and now_utc <= cand_thr.sla_due_utc <= (now_utc + timedelta(hours=48))
                )
                should_reopen, reopen_why = evaluate_monotonic_reopen_promotion(
                    current_ui_zone=cand_thr.ui_zone,
                    tier_upgraded_to_active=tier_upgraded,
                    related_situation_open=bool(
                        cand_thr.ui_zone == UiZone.AUTO_SWEPT
                        and cand_thr.situation_id is not None
                        and cand_thr.situation_id in open_action_sids
                        and cand_thr.recipient_action != RecipientAction.ARCHIVE_IGNORE
                    ),
                    deadline_approaching=deadline_near,
                    commitment_linked=(cand_thr.thread_id in active_cmt_tids),
                )
                if should_reopen and reopen_why:
                    upd_ov = {
                        **ov,
                        "reopened_from_zone": cand_thr.ui_zone.value,
                        "reopen_reason": reopen_why,
                        "triage_tier": "TIER_1_NEEDS_YOU",
                    }
                    thr_repo.upsert_thread(
                        external_thread_id=cand_thr.external_thread_id or f"ext:{cand_thr.thread_id}",
                        channel=cand_thr.channel,
                        dek_scope=cand_thr.dek_scope,
                        ui_zone=UiZone.ACTION_QUEUE,
                        workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
                        recipient_action=RecipientAction.DECIDE_APPROVE,
                        urgency_tier=cand_thr.urgency_tier,
                        subject=cand_thr.subject,
                        project_id=cand_thr.project_id,
                        situation_id=cand_thr.situation_id,
                        managerial_mode=cand_thr.managerial_mode,
                        ball_in_court=BallInCourt.USER,
                        pre_t0_bucket=cand_thr.pre_t0_bucket,
                        is_bcc_recipient=cand_thr.is_bcc_recipient,
                        allow_one_tap_approve=False,
                        sla_due_utc=cand_thr.sla_due_utc,
                        resurface_at_utc=cand_thr.resurface_at_utc,
                        desktop_staged_slot_utc=cand_thr.desktop_staged_slot_utc,
                        card_summary=cand_thr.card_summary,
                        precomputed_diff=cand_thr.precomputed_diff,
                        cnt_rev_rows=cand_thr.cnt_rev_rows,
                        loss_aversion_banner=cand_thr.loss_aversion_banner,
                        overlay_meta=upd_ov,
                        thread_id=cand_thr.thread_id,
                        now_utc=now_utc,
                    )
                    reopened_threads += 1

        if self._pending_synthesis_sweeper is not None:
            try:
                enqueued_deltas += await self._pending_synthesis_sweeper(
                    clean_tid, user_id
                )
            except Exception as exc:
                logger.debug(
                    "[PollerDaemon] Capped synthesis sweep skipped for (%s, %s): %s",
                    clean_tid,
                    user_id,
                    exc,
                )

        owner_digest_pushes = 0
        if self._owner_digest_notifier is not None:
            try:
                owner_digest_pushes = int(
                    await self._owner_digest_notifier(clean_tid, user_id)
                )
            except Exception as exc:
                logger.debug(
                    "[PollerDaemon] Owner digest push skipped for (%s, %s): %s",
                    clean_tid,
                    user_id,
                    exc,
                )

        return {
            "enqueued_deltas": enqueued_deltas,
            "superseded_drafts": superseded_drafts,
            "m2_escalated": m2_escalated,
            "chasers_staged": chasers_staged,
            "o1_timeouts_escalated": o1_timeouts_escalated,
            "reopened_threads": reopened_threads,
            "owner_digest_pushes": owner_digest_pushes,
            "oauth_reauth_required": oauth_reauth,
        }

    async def poll_all_once(self) -> dict[str, Any]:
        """Evict `>= 30m` idle `:memory:` handles FIRST, then run one poller pass across unlocked vaults."""
        evicted_idle = await self._vault_pool.evict_idle_handles(self._clock.now_utc())
        enqueued_total = 0
        superseded_total = 0
        m2_total = 0
        chasers_total = 0
        o1_total = 0
        digest_pushes_total = 0

        for tenant_id, user_id in self._iter_vault_coords():
            if (
                isinstance(self._vault_pool, SovereignVaultPool)
                and not self._vault_pool.can_access_vault_in_background(tenant_id, user_id)
            ):
                continue
            was_active_in_ram = (
                isinstance(self._vault_pool, SovereignVaultPool)
                and self._vault_pool.get_active_entry(tenant_id, user_id) is not None
            )
            try:
                user_res = await self.poll_user_once(tenant_id, user_id)
                u_enq = int(user_res["enqueued_deltas"])
                u_sup = int(user_res["superseded_drafts"])
                u_m2 = int(user_res["m2_escalated"])
                u_ch = int(user_res["chasers_staged"])
                u_o1 = int(user_res["o1_timeouts_escalated"])
                u_dig = int(user_res.get("owner_digest_pushes", 0))
                enqueued_total += u_enq
                superseded_total += u_sup
                m2_total += u_m2
                chasers_total += u_ch
                o1_total += u_o1
                digest_pushes_total += u_dig
                # Do not keep idle user `:memory:` indexes pinned in RAM on quiet background checks
                if (
                    not was_active_in_ram
                    and (u_enq + u_sup + u_m2 + u_ch + u_o1 + u_dig) == 0
                    and isinstance(self._vault_pool, SovereignVaultPool)
                ):
                    await self._vault_pool.evict_handle_if_unpinned(tenant_id, user_id)
            except Exception as exc:
                logger.debug(
                    "[PollerDaemon] User (%s, %s) poll error: %s",
                    tenant_id,
                    user_id,
                    exc,
                )

        self._cycles_completed += 1
        self._enqueued_deltas_total += enqueued_total
        return {
            "enqueued_deltas": enqueued_total,
            "superseded_drafts": superseded_total,
            "m2_escalated": m2_total,
            "chasers_staged": chasers_total,
            "o1_timeouts_escalated": o1_total,
            "owner_digest_pushes": digest_pushes_total,
            "evicted_idle_handles": evicted_idle,
        }

    async def run(self) -> None:
        """Background loop executing `poll_all_once()` until `stop()` is signaled."""
        self._stop_event.clear()
        self._is_running = True
        try:
            while not self._stop_event.is_set():
                try:
                    await self.poll_all_once()
                except Exception as exc:
                    logger.debug("[PollerDaemon] Cycle error: %s", exc)
                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(), timeout=self._poll_interval_seconds
                    )
                except TimeoutError:
                    pass
        finally:
            self._is_running = False

    def stop(self) -> None:
        """Signal the background poller loop to exit cleanly."""
        self._stop_event.set()
        self._is_running = False


__all__ = ["PollerDaemon"]
