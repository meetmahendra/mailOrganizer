# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""`INTERNAL_EMAIL` & `WHATSAPP` `O1` Staff-Chase Reply Correlator & Barrier Fan-In (`STEP_06` § 2).

Extracted from `AsyncEnrichmentWorker` to isolate `PROC-D07` `O1` staff-chase reply matching,
`JEV-04` answer classification, figure-discrepancy hold detection, authoritative atom insertion,
and barrier-complete parent draft re-staging.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
import re
from typing import Any, Final
import uuid

from sqlalchemy.orm import Session

from mail_organizer_v1.cognition.jev_question_specs import (
    Jev04WaChaseDecision,
    build_jev04_wa_and_chase_guard_specs,
    parse_jev04_wa_chase_result,
)
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    AtomKind,
    ChannelKind,
    DekScope,
    EpistemicStatus,
    EventDirection,
    FactVolatility,
    Polarity,
    PriorityLane,
    RelationshipTier,
    StaffChaseChannel,
    StaffChaseStatus,
    ThreadWorkflowState,
)
from mail_organizer_v1.contracts.envelopes import (
    RawIngressEnvelope,
    RedactedStaffAskSpec,
    SemanticAtomDto,
)
from mail_organizer_v1.contracts.ports import (
    CloudDrivePort,
    MailProviderPort,
    SovereignVaultPort,
    TriEngineInferencePort,
    VaultCipherPort,
    WhatsAppChannelPort,
)
from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys
from mail_organizer_v1.domain.gap_one_tap_chase import (
    StaffChaseItemState,
    correlate_inbound_staff_chase_reply,
    extract_subject_reference_ids,
    format_internal_email_o1_subject,
)
from mail_organizer_v1.domain.semantic_atom_graph import (
    CandidateAtomInput,
    mutate_slot_atoms,
)
from mail_organizer_v1.domain.thread_state_machine import (
    ThreadFsmSignal,
    advance_thread_workflow_state,
)
from mail_organizer_v1.drafting.bayesian_style import BayesianCohortStyleProfiler
from mail_organizer_v1.drafting.safety_verifier import verify_outbound_draft_safety
from mail_organizer_v1.drafting.voice_gist_composer import compose_voice_gist_draft
from mail_organizer_v1.normalizers.claim_fingerprint import compute_root_claim_hash
from mail_organizer_v1.normalizers.quote_stripper import strip_quotes_and_boilerplate
from mail_organizer_v1.orchestrator.learning_flywheel import LearningFlywheel
from mail_organizer_v1.orchestrator.undo_hold_coordinator import UndoHoldCoordinator
from mail_organizer_v1.storage.ram_search_index import extract_sparse_tokens
from mail_organizer_v1.storage.repositories import (
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    SemanticAtomAndFactRepo,
    StaffChaseRecord,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
    canonicalize_handle,
)

_AMOUNT_NUM_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:₹|\bINR\b|\bRs\.?|\bUSD\b|\bEUR\b|\bGBP\b|\$)\s*(?P<num>\d[\d,]*(?:\.\d+)?)"
    r"(?:\s*(?P<unit>cr|crores?|l|lakhs?|lacs?|k)\b)?",
    re.IGNORECASE,
)


def extract_first_amount(text: str) -> float | None:
    """Extract first positive currency figure (normalized to base units for `Cr`/`L`/`K`)."""
    for m in _AMOUNT_NUM_RE.finditer(text or ""):
        raw_num = m.group("num").replace(",", "")
        unit = (m.group("unit") or "").strip().lower()
        try:
            val = float(raw_num)
            if unit.startswith("cr"):
                val *= 10_000_000.0
            elif unit.startswith("l"):
                val *= 100_000.0
            elif unit == "k":
                val *= 1_000.0
            if val > 0:
                return val
        except ValueError:
            continue
    return None


class StaffChaseReplyCorrelator:
    """Correlates inbound `INTERNAL_EMAIL` / `WHATSAPP` `O1` staff replies and updates barrier state."""

    def __init__(
        self,
        *,
        vault_pool: SovereignVaultPort,
        cipher: VaultCipherPort,
        inference_port: TriEngineInferencePort,
        mail_port: MailProviderPort | None = None,
        whatsapp_port: WhatsAppChannelPort | None = None,
        cloud_drive_port: CloudDrivePort | None = None,
        flywheel: LearningFlywheel | None = None,
        undo_coordinator: UndoHoldCoordinator | None = None,
        external_thread_id_resolver: Callable[[str, int, str], str] | None = None,
        sender_info_resolver: (
            Callable[[str, int, str], tuple[str, RelationshipTier]] | None
        ) = None,
        overlay_callback: Callable[[str, int, str, dict[str, Any]], None] | None = None,
        owner_full_name_resolver: (
            Callable[[str, int, Sequence[str] | frozenset[str], str], Awaitable[str]] | None
        ) = None,
        clock: ClockPort | None = None,
    ) -> None:
        self._vault_pool = vault_pool
        self._cipher = cipher
        self._inference_port = inference_port
        self._mail_port = mail_port
        self._whatsapp_port = whatsapp_port
        self._cloud_drive_port = cloud_drive_port
        self._flywheel = flywheel
        self._undo_coordinator = undo_coordinator
        self._external_thread_id_resolver = external_thread_id_resolver
        self._sender_info_resolver = sender_info_resolver
        self._overlay_callback = overlay_callback
        self._owner_full_name_resolver = owner_full_name_resolver
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()

    async def try_correlate_reply(
        self,
        env: RawIngressEnvelope,
    ) -> dict[str, Any] | None:
        """Correlate an inbound `INTERNAL_EMAIL` or `WHATSAPP` `O1` staff reply via `PROC-D07` + `PROC-D09`."""
        if env.direction != EventDirection.INBOUND:
            return None
        if env.channel not in {ChannelKind.EMAIL, ChannelKind.WHATSAPP}:
            return None

        clean_tid = env.tenant_id.strip()
        uid = env.user_id
        now_utc = self._clock.now_utc()
        sender_canon = canonicalize_handle(env.sender_handle)
        if not sender_canon:
            return None

        open_records: list[StaffChaseRecord] = []
        parent_subjects: dict[str, str] = {}
        expected_amounts: dict[str, float | None] = {}
        staff_contact_id: str | None = None

        async with self._vault_pool.acquire_user_session(
            clean_tid, uid, write=False
        ) as r_handle:
            r_keys: UnlockedVaultKeys = getattr(r_handle, "keys")
            draft_repo = DraftAndChaseRepo(
                r_handle.session, self._cipher, r_keys, clock=self._clock
            )
            contact_repo = ContactAndIdentityRepo(
                r_handle.session, self._cipher, r_keys, clock=self._clock
            )
            thr_repo = ThreadAndEventRepo(
                r_handle.session, self._cipher, r_keys, clock=self._clock
            )
            atom_repo = SemanticAtomAndFactRepo(
                r_handle.session, self._cipher, r_keys, clock=self._clock
            )

            contact = contact_repo.get_by_handle(sender_canon)
            if contact is None:
                return None
            staff_contact_id = contact.contact_id
            candidates = draft_repo.find_open_chase_by_thread_or_handle(
                staff_handle=sender_canon
            )
            target_ch = (
                StaffChaseChannel.INTERNAL_EMAIL
                if env.channel == ChannelKind.EMAIL
                else StaffChaseChannel.WHATSAPP
            )
            open_records = [
                c
                for c in candidates
                if c.delivery_channel == target_ch
                and c.status
                in {
                    StaffChaseStatus.PENDING_REPLY,
                    StaffChaseStatus.AMBIGUOUS_DISAMBIG,
                    StaffChaseStatus.STAGED_AWAITING_TAP,
                }
            ]
            if not open_records:
                return None

            for rec in open_records:
                p_thr = thr_repo.get_thread_by_id(rec.thread_id)
                q_amt = extract_first_amount(rec.redacted_question)
                if q_amt is not None:
                    expected_amounts[rec.chase_id] = q_amt
                if p_thr is not None:
                    parent_subjects[rec.chase_id] = p_thr.subject
                    if (
                        rec.chase_id not in expected_amounts
                        and p_thr.situation_id is not None
                        and any(
                            kw in rec.redacted_question.lower()
                            for kw in (
                                "neft",
                                "payment",
                                "invoice",
                                "remit",
                                "credited",
                                "amount",
                            )
                        )
                    ):
                        atoms = atom_repo.list_situation_hot_atoms(p_thr.situation_id)
                        for at in atoms:
                            amt = extract_first_amount(at.rev_current_value)
                            if amt is not None:
                                expected_amounts[rec.chase_id] = amt
                                break
                if rec.chase_id not in expected_amounts:
                    expected_amounts[rec.chase_id] = None

        assert staff_contact_id is not None
        quote_res = strip_quotes_and_boilerplate(env.body_text)
        clean_reply = (quote_res.authored_body_clean or env.body_text).strip()

        chase_states: list[StaffChaseItemState] = []
        for rec in open_records:
            p_subj = parent_subjects.get(rec.chase_id, "")
            o1_subj = (
                format_internal_email_o1_subject(p_subj)
                if rec.delivery_channel == StaffChaseChannel.INTERNAL_EMAIL and p_subj
                else None
            )
            refs = extract_subject_reference_ids(f"{p_subj} {rec.redacted_question}")
            eff_status = (
                StaffChaseStatus.PENDING_REPLY
                if rec.status == StaffChaseStatus.STAGED_AWAITING_TAP
                else rec.status
            )
            chase_states.append(
                StaffChaseItemState(
                    spec=RedactedStaffAskSpec(
                        chase_id=rec.chase_id,
                        barrier_group_id=rec.barrier_group_id,
                        delegate_contact_id=staff_contact_id,
                        delivery_channel=rec.delivery_channel,
                        redacted_question_1line=rec.redacted_question,
                        forbidden_terms_stripped=(),
                        sla_cutoff_utc=rec.sla_cutoff_utc,
                    ),
                    status=eff_status,
                    outbound_subject=o1_subj,
                    outbound_msg_id=rec.outbound_msg_id,
                    reference_ids=refs,
                    expected_amount=expected_amounts.get(rec.chase_id),
                )
            )

        arc_hdr = (
            env.headers_map.get("References")
            or env.headers_map.get("X-ARC-Ref")
            or env.headers_map.get("In-Reply-To")
        )
        matched_state, is_ambiguous = correlate_inbound_staff_chase_reply(
            chase_states,
            sender_contact_id=staff_contact_id,
            inbound_subject=env.subject,
            inbound_body=clean_reply,
            in_reply_to_msg_id=env.in_reply_to_msg_id,
            arc_or_ref_header=arc_hdr,
        )

        if is_ambiguous and matched_state is None:
            async with self._vault_pool.acquire_user_session(
                clean_tid, uid, write=True
            ) as w_handle:
                w_keys: UnlockedVaultKeys = getattr(w_handle, "keys")
                w_draft_repo = DraftAndChaseRepo(
                    w_handle.session, self._cipher, w_keys, clock=self._clock
                )
                for rec in open_records:
                    w_draft_repo.record_chase_reply_and_check_barrier(
                        rec.chase_id,
                        clean_reply,
                        new_status=StaffChaseStatus.AMBIGUOUS_DISAMBIG,
                        now_utc=now_utc,
                    )
            disambig_msg_id: str | None = None
            if (
                env.channel == ChannelKind.WHATSAPP
                and self._whatsapp_port is not None
                and sender_canon.startswith("+")
            ):
                btn_options = tuple(
                    (
                        rec.chase_id,
                        (parent_subjects.get(rec.chase_id) or rec.redacted_question)[:24],
                    )
                    for rec in open_records[:3]
                )
                disambig_msg_id = await self._whatsapp_port.send_disambiguation_buttons(
                    clean_tid,
                    uid,
                    sender_canon,
                    f"Thanks — which item is '{clean_reply[:60]}' for?",
                    btn_options,
                )
            return {
                "correlated_o1_chase": True,
                "chase_answer_kind": "AMBIGUOUS_TARGET",
                "chase_status": StaffChaseStatus.AMBIGUOUS_DISAMBIG.value,
                "workflow_state": ThreadWorkflowState.AWAITING_INTERNAL_INPUT.value,
                "disambiguation_msg_id": disambig_msg_id,
                "barrier_complete": False,
            }

        if matched_state is None:
            return None

        chase_id = matched_state.spec.chase_id
        expected_amt = matched_state.expected_amount

        jev04_specs = build_jev04_wa_and_chase_guard_specs()
        decision: Jev04WaChaseDecision
        try:
            raw_jev = await self._inference_port.classify_jev_heads(
                call_id=f"jev04_{chase_id}_{env.external_msg_id}",
                lane=PriorityLane.HIGH,
                text=clean_reply,
                context=f"channel={env.channel.value}; expected_amount={expected_amt}",
                specs=jev04_specs,
            )
            decision = parse_jev04_wa_chase_result(raw_jev)
        except Exception:
            low = clean_reply.lower()
            reply_amt = extract_first_amount(clean_reply)
            if any(
                p in low for p in ("checking", "will get back", "looking into", "give me 10")
            ):
                fb_ans = "PARTIAL_ACK"
            elif (
                expected_amt is not None
                and reply_amt is not None
                and abs(reply_amt - expected_amt) > 1e-3
            ):
                fb_ans = "AMOUNT_MISMATCH"
            else:
                fb_ans = "COMPLETE_ANSWER"
            decision = parse_jev04_wa_chase_result(
                {"q1_policy": "BUSINESS_IN_SCOPE", "q2_chase_ans": fb_ans}
            )

        reply_num = extract_first_amount(clean_reply)
        if (
            decision.chase_answer_kind == "COMPLETE_ANSWER"
            and expected_amt is not None
            and reply_num is not None
            and abs(reply_num - expected_amt) > 1e-3
        ):
            decision = parse_jev04_wa_chase_result(
                {"q1_policy": "BUSINESS_IN_SCOPE", "q2_chase_ans": "AMOUNT_MISMATCH"}
            )

        if decision.policy_verdict == "OFF_TOPIC_REFUSE":
            return {
                "correlated_o1_chase": True,
                "chase_id": chase_id,
                "policy_verdict": "OFF_TOPIC_REFUSE",
                "mutated": False,
            }

        parent_thread_id: str | None = None
        parent_ready_for_restage = False
        parent_subj_for_restage = ""
        parent_to_handles: tuple[str, ...] = ()
        parent_recipient_display_name = ""
        parent_owner_title = ""
        parent_tier = RelationshipTier.CLIENT
        parent_is_bcc = False
        parent_scope = DekScope.WORK
        parent_self_aliases: tuple[str, ...] = ()
        active_atoms_for_restage: list[SemanticAtomDto] = []

        async with self._vault_pool.acquire_user_session(
            clean_tid, uid, write=True
        ) as w_handle:
            session: Session = w_handle.session
            keys: UnlockedVaultKeys = getattr(w_handle, "keys")
            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            atom_repo = SemanticAtomAndFactRepo(
                session, self._cipher, keys, clock=self._clock
            )
            c_repo = ContactAndIdentityRepo(session, self._cipher, keys, clock=self._clock)
            prof_repo = VaultProfileAndConsentRepo(
                session, self._cipher, keys, clock=self._clock
            )
            u_prof = prof_repo.get_user_profile(uid)
            parent_self_aliases = u_prof.self_aliases if u_prof is not None else ()
            if u_prof is not None and u_prof.current_title:
                parent_owner_title = u_prof.current_title

            if decision.chase_answer_kind == "PARTIAL_ACK":
                upd_chase, _ = draft_repo.record_chase_reply_and_check_barrier(
                    chase_id,
                    clean_reply,
                    new_status=StaffChaseStatus.PENDING_REPLY,
                    now_utc=now_utc,
                )
                return {
                    "correlated_o1_chase": True,
                    "chase_id": chase_id,
                    "delivery_channel": upd_chase.delivery_channel.value,
                    "chase_answer_kind": "PARTIAL_ACK",
                    "chase_status": upd_chase.status.value,
                    "workflow_state": ThreadWorkflowState.AWAITING_INTERNAL_INPUT.value,
                    "barrier_complete": False,
                }

            if decision.chase_answer_kind == "AMOUNT_MISMATCH":
                upd_chase, _ = draft_repo.record_chase_reply_and_check_barrier(
                    chase_id,
                    clean_reply,
                    new_status=StaffChaseStatus.AMOUNT_MISMATCH_HOLD,
                    now_utc=now_utc,
                )
                p_thr = thr_repo.get_thread_by_id(upd_chase.thread_id)
                ext_tid = (
                    p_thr.external_thread_id
                    if p_thr is not None and p_thr.external_thread_id
                    else (
                        self._external_thread_id_resolver(
                            clean_tid, uid, upd_chase.thread_id
                        )
                        if self._external_thread_id_resolver is not None
                        else f"ext:{upd_chase.thread_id}"
                    )
                )
                mismatch_overlay = {
                    "explicit_amount_mismatch_hold": True,
                    "amount_mismatch_summary": (
                        f"Staff reply '{clean_reply}' differs from baseline {expected_amt}."
                    ),
                }
                if self._overlay_callback is not None:
                    self._overlay_callback(
                        clean_tid,
                        uid,
                        upd_chase.thread_id,
                        mismatch_overlay,
                    )
                if p_thr is not None:
                    fsm_mismatch = advance_thread_workflow_state(
                        ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
                        ThreadFsmSignal(
                            trigger="STAFF_CHASE_DISPATCHED",
                            channel=p_thr.channel,
                            has_pending_staff_chase=True,
                            staff_chase_status=StaffChaseStatus.AMOUNT_MISMATCH_HOLD,
                        ),
                    )
                    thr_repo.upsert_thread(
                        external_thread_id=ext_tid,
                        channel=p_thr.channel,
                        dek_scope=p_thr.dek_scope,
                        ui_zone=fsm_mismatch.ui_zone,
                        workflow_state=fsm_mismatch.next_state,
                        recipient_action=p_thr.recipient_action,
                        urgency_tier=p_thr.urgency_tier,
                        subject=p_thr.subject,
                        project_id=p_thr.project_id,
                        situation_id=p_thr.situation_id,
                        managerial_mode=p_thr.managerial_mode,
                        ball_in_court=fsm_mismatch.ball_in_court,
                        pre_t0_bucket=p_thr.pre_t0_bucket,
                        is_bcc_recipient=p_thr.is_bcc_recipient,
                        allow_one_tap_approve=False,
                        sla_due_utc=p_thr.sla_due_utc,
                        resurface_at_utc=p_thr.resurface_at_utc,
                        desktop_staged_slot_utc=p_thr.desktop_staged_slot_utc,
                        card_summary=p_thr.card_summary,
                        precomputed_diff=p_thr.precomputed_diff,
                        cnt_rev_rows=p_thr.cnt_rev_rows,
                        loss_aversion_banner=p_thr.loss_aversion_banner,
                        overlay_meta={**p_thr.overlay_meta, **mismatch_overlay},
                        thread_id=p_thr.thread_id,
                        now_utc=now_utc,
                    )

                clarification = (
                    "Quick check: the figure you shared differs from our thread baseline — "
                    "please confirm which exact amount is authoritative."
                )
                if (
                    upd_chase.delivery_channel == StaffChaseChannel.INTERNAL_EMAIL
                    and self._mail_port is not None
                ):
                    clar_subj = format_internal_email_o1_subject(
                        p_thr.subject if p_thr is not None else env.subject
                    )
                    await self._mail_port.send_mime_message(
                        clean_tid,
                        uid,
                        env.external_thread_id,
                        (sender_canon,),
                        (),
                        clar_subj,
                        clarification,
                        in_reply_to_msg_id=env.external_msg_id,
                    )
                elif (
                    upd_chase.delivery_channel == StaffChaseChannel.WHATSAPP
                    and self._whatsapp_port is not None
                    and sender_canon.startswith("+")
                ):
                    await self._whatsapp_port.send_session_or_template_msg(
                        clean_tid,
                        uid,
                        sender_canon,
                        clarification,
                        now_utc,
                        now_utc,
                    )
                return {
                    "correlated_o1_chase": True,
                    "chase_id": chase_id,
                    "delivery_channel": upd_chase.delivery_channel.value,
                    "chase_answer_kind": "AMOUNT_MISMATCH",
                    "chase_status": StaffChaseStatus.AMOUNT_MISMATCH_HOLD.value,
                    "workflow_state": ThreadWorkflowState.AWAITING_INTERNAL_INPUT.value,
                    "clarification_sent": clarification,
                    "barrier_complete": False,
                }

            upd_chase, barrier_complete = draft_repo.record_chase_reply_and_check_barrier(
                chase_id,
                clean_reply,
                new_status=StaffChaseStatus.ANSWERED,
                now_utc=now_utc,
            )
            p_thr = thr_repo.get_thread_by_id(upd_chase.thread_id)
            parent_thread_id = upd_chase.thread_id
            scope = p_thr.dek_scope if p_thr is not None else DekScope.WORK
            parent_scope = scope

            ev_id = f"ev_o1_{chase_id}_{uuid.uuid4().hex[:8]}"
            if p_thr is not None and not thr_repo.exists_event_by_external_id(env.external_msg_id):
                ev_rec = thr_repo.append_event(
                    thread_id=p_thr.thread_id,
                    external_msg_id=env.external_msg_id,
                    root_claim_hash=compute_root_claim_hash(clean_reply, subject=env.subject),
                    direction=EventDirection.INBOUND,
                    channel=env.channel,
                    dek_scope=scope,
                    occurred_at_utc=env.occurred_at_utc,
                    raw_body=env.body_text,
                    normalized_text=clean_reply,
                    sparse_terms=extract_sparse_tokens(clean_reply),
                    project_id=p_thr.project_id,
                    situation_id=p_thr.situation_id,
                    sender_contact_id=upd_chase.staff_contact_id,
                    spf_dkim_status=env.spf_dkim_status,
                    event_id=ev_id,
                )
                ev_id = ev_rec.event_id

            slot_key = f"o1_verified:{chase_id}"
            existing_slot_atoms = atom_repo.get_active_atoms_for_slot(
                slot_key,
                situation_id=p_thr.situation_id if p_thr is not None else None,
            )
            mut_res = mutate_slot_atoms(
                existing_slot_atoms,
                CandidateAtomInput(
                    atom_id=f"atom_o1_{chase_id}",
                    source_event_id=ev_id,
                    entity_slot_key=slot_key,
                    value=clean_reply,
                    valid_from_utc=now_utc,
                    channel=env.channel,
                    speaker_contact_id=upd_chase.staff_contact_id,
                    speaker_label=env.sender_display_name or sender_canon,
                    project_id=p_thr.project_id if p_thr is not None else None,
                    situation_id=p_thr.situation_id if p_thr is not None else None,
                    dek_scope=scope,
                    atom_kind=AtomKind.FACT,
                    polarity=Polarity.AFFIRMED,
                    epistemic_status=EpistemicStatus.AUTHORITATIVE,
                    volatility_class=FactVolatility.DURABLE_CONTRACT,
                    evidence_quote_span=clean_reply[:240],
                ),
            )
            atom_repo.insert_atom(mut_res.inserted_atom, recorded_at_utc=now_utc)
            for edge in mut_res.emitted_edges:
                atom_repo.link_atom_relation(
                    edge.source_atom_id,
                    edge.target_atom_id,
                    edge.relation_kind,
                    now_utc=now_utc,
                )

            if p_thr is not None:
                fsm_barrier = advance_thread_workflow_state(
                    ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
                    ThreadFsmSignal(
                        trigger="STAFF_BARRIER_UPDATED",
                        channel=p_thr.channel,
                        is_bcc_recipient=p_thr.is_bcc_recipient,
                        has_pending_staff_chase=not barrier_complete,
                        staff_chase_status=(
                            StaffChaseStatus.ANSWERED
                            if barrier_complete
                            else StaffChaseStatus.PENDING_REPLY
                        ),
                        all_barrier_chases_answered=barrier_complete,
                        has_staged_draft=barrier_complete,
                    ),
                )
                ext_tid = p_thr.external_thread_id or (
                    self._external_thread_id_resolver(
                        clean_tid, uid, p_thr.thread_id
                    )
                    if self._external_thread_id_resolver is not None
                    else f"ext:{p_thr.thread_id}"
                )
                ov_sh = p_thr.overlay_meta.get("sender_handle")
                ov_sn = p_thr.overlay_meta.get("sender_display_name")
                ov_tier_raw = p_thr.overlay_meta.get("recipient_tier")
                if isinstance(ov_sh, str) and ov_sh and ov_sh != "counterparty@example.com":
                    parent_to_handles = (ov_sh,)
                    if isinstance(ov_sn, str) and ov_sn:
                        parent_recipient_display_name = ov_sn
                    if isinstance(ov_tier_raw, str):
                        try:
                            parent_tier = RelationshipTier(ov_tier_raw)
                        except ValueError:
                            pass
                if not parent_to_handles:
                    resolved_cp = thr_repo.resolve_thread_counterparty(
                        p_thr.thread_id, parent_self_aliases
                    )
                    if resolved_cp is not None:
                        parent_to_handles = (resolved_cp.primary_handle,)
                        parent_recipient_display_name = resolved_cp.display_name
                        parent_tier = resolved_cp.relationship_tier
                if not parent_to_handles and self._sender_info_resolver is not None:
                    s_h, s_tier = self._sender_info_resolver(
                        clean_tid, uid, p_thr.thread_id
                    )
                    parent_to_handles = (s_h,) if s_h else ()
                    parent_tier = s_tier
                    if s_h:
                        rcpt_c = c_repo.get_by_handle(s_h)
                        if rcpt_c is not None:
                            parent_recipient_display_name = rcpt_c.display_name
                thr_repo.upsert_thread(
                    external_thread_id=ext_tid,
                    channel=p_thr.channel,
                    dek_scope=p_thr.dek_scope,
                    ui_zone=fsm_barrier.ui_zone,
                    workflow_state=fsm_barrier.next_state,
                    recipient_action=p_thr.recipient_action,
                    urgency_tier=p_thr.urgency_tier,
                    subject=p_thr.subject,
                    project_id=p_thr.project_id,
                    situation_id=p_thr.situation_id,
                    managerial_mode=p_thr.managerial_mode,
                    ball_in_court=fsm_barrier.ball_in_court,
                    pre_t0_bucket=p_thr.pre_t0_bucket,
                    is_bcc_recipient=p_thr.is_bcc_recipient,
                    allow_one_tap_approve=fsm_barrier.allow_one_tap_approve,
                    sla_due_utc=p_thr.sla_due_utc,
                    resurface_at_utc=p_thr.resurface_at_utc,
                    desktop_staged_slot_utc=p_thr.desktop_staged_slot_utc,
                    card_summary=p_thr.card_summary,
                    precomputed_diff=p_thr.precomputed_diff,
                    cnt_rev_rows=p_thr.cnt_rev_rows,
                    loss_aversion_banner=p_thr.loss_aversion_banner,
                    overlay_meta=p_thr.overlay_meta,
                    thread_id=p_thr.thread_id,
                    now_utc=now_utc,
                )
                parent_subj_for_restage = p_thr.subject
                parent_is_bcc = p_thr.is_bcc_recipient
                parent_ready_for_restage = barrier_complete
                if p_thr.situation_id is not None:
                    active_atoms_for_restage = atom_repo.list_situation_hot_atoms(
                        p_thr.situation_id
                    )
                else:
                    active_atoms_for_restage = [mut_res.inserted_atom]

        restaged_draft_id: str | None = None
        if parent_ready_for_restage and parent_thread_id is not None:
            rcpts = parent_to_handles if parent_to_handles else ("counterparty@example.com",)
            style_prof = (
                self._flywheel.get_style_profiler_for_user(clean_tid, uid)
                if self._flywheel is not None
                else BayesianCohortStyleProfiler()
            )
            parent_owner_name = (
                await self._owner_full_name_resolver(
                    clean_tid, uid, parent_self_aliases, parent_owner_title
                )
                if self._owner_full_name_resolver is not None
                else (parent_owner_title or "Account Owner")
            )
            atoms_xml = "\n".join(
                f"<atom slot='{a.entity_slot_key}'>{a.rev_current_value}</atom>"
                for a in active_atoms_for_restage
                if a.valid_until_utc is None
            )
            compose_out = await compose_voice_gist_draft(
                thread_id=parent_thread_id,
                parent_subject=parent_subj_for_restage,
                to_handles=rcpts,
                recipient_tiers=(parent_tier,),
                recipient_display_name=parent_recipient_display_name,
                owner_display_name=parent_owner_name,
                raw_voice_gist=clean_reply,
                is_bcc_recipient=parent_is_bcc,
                style_profiler=style_prof,
                inference_port=self._inference_port,
                trusted_context_xml=atoms_xml,
                require_sys2=True,
                now_utc=now_utc,
            )
            safety_rep = await verify_outbound_draft_safety(
                compose_out.staged_draft,
                tenant_id=clean_tid,
                user_id=uid,
                is_bcc_recipient=parent_is_bcc,
                recipient_tier=parent_tier,
                target_dek_scope=parent_scope,
                active_atoms=active_atoms_for_restage,
                source_grounding_texts=(clean_reply,),
                cloud_drive_port=self._cloud_drive_port,
                now_utc=now_utc,
            )
            async with self._vault_pool.acquire_user_session(
                clean_tid, uid, write=True
            ) as st_handle:
                st_keys: UnlockedVaultKeys = getattr(st_handle, "keys")
                st_draft_repo = DraftAndChaseRepo(
                    st_handle.session, self._cipher, st_keys, clock=self._clock
                )
                persisted_draft = st_draft_repo.stage_or_bump_draft(
                    safety_rep.verified_draft,
                    now_utc=now_utc,
                )
                restaged_draft_id = persisted_draft.draft_id
                if self._undo_coordinator is not None:
                    self._undo_coordinator.record_initial_ai_body(
                        persisted_draft.draft_id,
                        persisted_draft.body_text,
                    )

        return {
            "kind": "STAFF_CHASE_REPLY",
            "correlated_o1_chase": True,
            "chase_id": chase_id,
            "delivery_channel": matched_state.spec.delivery_channel.value,
            "chase_answer_kind": "COMPLETE_ANSWER",
            "chase_status": StaffChaseStatus.ANSWERED.value,
            "barrier_complete": parent_ready_for_restage,
            "workflow_state": (
                ThreadWorkflowState.READY_TO_SEND.value
                if parent_ready_for_restage
                else ThreadWorkflowState.AWAITING_INTERNAL_INPUT.value
            ),
            "restaged_draft_id": restaged_draft_id,
        }


__all__ = ["StaffChaseReplyCorrelator", "extract_first_amount"]
