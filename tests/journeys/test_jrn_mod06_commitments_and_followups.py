# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""End-to-End Journeys — Module 06: Commitments, Triggers & Holiday-Safe Chasers (`JRN-41`..`JRN-46`).

Covers 100% of `e2e_journeys/06_commitments_and_proactive_followups_v1.2.md`:
- `JRN-41`: `PARTIAL_OPEN` (Day 4, 3/5 shipped) -> `FULFILLED` (Day 6, 5/5) -> `DEFECT_REJECTED_REOPENED`
  (Day 7 QA rejection) -> `FULFILLED`, enforcing `<= 9` words on `title_short`.
- `JRN-42`: `COMMITTED -> BLOCKED_BY_ME` pausing vendor SLA chasers & matching `IEC_Authorization_Signed.pdf`
  in `mo2_attachment_vault` -> resuming `COMMITTED` on dispatch.
- `JRN-43`: `DEK_work` call promise, `DEK_personal` SMB WhatsApp doctor echo, & `TRIGGER_CONDITION_PENDING`
  staying paused (`0` overdue alerts over `10` days) until `loop_adv` fulfills (`+5` working days).
- `JRN-44`: `Polarity.NEGATED` hold constraint blocking premature retention payment approval until
  `<72 dB` `Noise_Test_68dB_Pass.pdf` supersedes the constraint.
- `JRN-45`: `17:00 Europe/Berlin` timezone cutoff (`0` false overdue at `17:05 IST`) & Saturday/Sunday/
  Monday-holiday chaser suppression until Tuesday `17:00` local working hours.
- `JRN-46`: Transient `502` on `[Export to Jira]` queuing `mo2_pm_jira_loop_701` in `PlatformOutboxQueue`,
  retrying cleanly via `get_outbox_transmitter()` to `1` Jira issue & `get_pending_outbox_count() == 0`.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json

import pytest

from mail_organizer_v1.cognition.llm_schema_adapter import (
    ExtractedCommitmentAtom,
    ExtractedFactAtom,
    Sys2SituationStanceSchema,
)
from mail_organizer_v1.contracts.envelopes import (
    AttachmentMetaDto,
    CommitmentDto,
    FestivalRecord,
    SemanticAtomDto,
)
from mail_organizer_v1.contracts.enums import (
    AtomKind,
    AttachmentSourceKind,
    ChannelKind,
    CommitmentDirection,
    CommitmentStatus,
    DeadlineType,
    DekScope,
    EpistemicMode,
    EpistemicStatus,
    EventDirection,
    ExternalProviderKey,
    FactVolatility,
    MaxCommitmentTitleWords,
    MemoryTier,
    Polarity,
    RecipientAction,
    RelationshipTier,
    ResolutionChannelTag,
    SituationMutationType,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.domain.commitment_machine import (
    add_working_days_utc,
    clear_commitment_blocker,
    enforce_commitment_title_budget,
    evaluate_commitment_sla,
    fulfill_commitment_cross_channel,
    propagate_prerequisite_unblocking,
    reject_defect_and_reopen,
    resolve_pure_tz,
    transition_commitment,
)
from mail_organizer_v1.storage.ram_search_index import RamHybridSearchIndex
from mail_organizer_v1.storage.repositories import (
    AttachmentAndExtLinkRepo,
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
)
from tests.journeys.conftest import JourneyHarness


@pytest.mark.asyncio
async def test_jrn_41_partial_delivery_and_qa_defect_reopen_lifecycle(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-41: Day-4 `PARTIAL_OPEN`, Day-6 `FULFILLED`, Day-7 QA rejection `DEFECT_REJECTED_REOPENED`, & `<= 9` words."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    day1 = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    h.clock.set_utc(day1)
    await h.seed_owner_profile(user_id=uid)

    title_initial = enforce_commitment_title_budget("Deliver 5 hydraulic fixtures")
    assert len(title_initial.split()) <= MaxCommitmentTitleWords

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        t_repo = ThreadAndEventRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        a_repo = SemanticAtomAndFactRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        c_repo = CommitmentAndOccasionRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)

        thr = t_repo.upsert_thread(
            external_thread_id="thr_j41_hydraulics",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
            recipient_action=RecipientAction.COMMIT_DELIVERABLE,
            urgency_tier=UrgencyTier.NORMAL,
            subject="PO #601 — 5 Hydraulic Fixtures",
        )
        ev1 = t_repo.append_event(
            thread_id=thr.thread_id,
            external_msg_id="j41_d1",
            root_claim_hash="hash_j41_d1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=day1,
            raw_body="Confirmed order for 5 hydraulic fixtures due 05 Dec.",
            normalized_text="Confirmed order for 5 hydraulic fixtures due 05 Dec.",
        )
        a_repo.insert_atom(
            SemanticAtomDto(
                atom_id="atom_loop_601",
                source_event_id=ev1.event_id,
                dek_scope=DekScope.WORK,
                atom_kind=AtomKind.COMMITMENT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="po601_fixtures",
                rev_current_value=title_initial,
                citation_prose_atom=title_initial,
                evidence_quote_span="Confirmed order for 5 hydraulic fixtures due 05 Dec.",
                valid_from_utc=day1,
            )
        )

        # Day 1: REQUESTED -> COMMITTED
        req_cmt = CommitmentDto(
            commitment_id="loop_601",
            atom_id="atom_loop_601",
            thread_id=thr.thread_id,
            dek_scope=DekScope.WORK,
            direction=CommitmentDirection.OWED_TO_ME,
            status=CommitmentStatus.REQUESTED,
            polarity=Polarity.AFFIRMED,
            deadline_type=DeadlineType.HARD_SLA,
            counterparty_tz="Asia/Kolkata",
            due_at_utc=datetime(2026, 12, 5, 11, 30, tzinfo=timezone.utc),
            title_short=title_initial,
            evidence_quote="Confirmed order for 5 hydraulic fixtures due 05 Dec.",
        )
        committed = transition_commitment(req_cmt, CommitmentStatus.COMMITTED)
        c_repo.upsert_commitment(committed)

        # Day 4: Vendor ships 3 of 5 fixtures (2 in coating until 07 Dec) -> PARTIAL_OPEN
        h.advance_time(days=3)
        partial = transition_commitment(committed, CommitmentStatus.PARTIAL_OPEN)
        c_repo.upsert_commitment(partial)
        saved_d4 = c_repo.get_commitment("loop_601")
        assert saved_d4 is not None and saved_d4.status == CommitmentStatus.PARTIAL_OPEN

        # Day 6: Vendor ships remaining 2 fixtures -> FULFILLED
        h.advance_time(days=2)
        fulfilled_d6 = fulfill_commitment_cross_channel(
            partial, channel=ResolutionChannelTag.EMAIL
        )
        c_repo.upsert_commitment(fulfilled_d6)
        saved_d6 = c_repo.get_commitment("loop_601")
        assert saved_d6 is not None and saved_d6.status == CommitmentStatus.FULFILLED

        # Day 7: QA Defect Re-Open (1 fixture failed pressure test — hairline seal leak)
        h.advance_time(days=1)
        reopen_title = enforce_commitment_title_budget("Replace 1 rejected hydraulic fixture")
        assert len(reopen_title.split()) <= MaxCommitmentTitleWords
        reopened_d7 = reject_defect_and_reopen(saved_d6).model_copy(
            update={"title_short": reopen_title}
        )
        c_repo.upsert_commitment(reopened_d7)
        saved_d7 = c_repo.get_commitment("loop_601")
        assert saved_d7 is not None
        assert saved_d7.status == CommitmentStatus.DEFECT_REJECTED_REOPENED
        assert saved_d7.resolved_by_channel is None
        assert len(saved_d7.title_short.split()) <= MaxCommitmentTitleWords

        # Replacement passes QA -> closes back to FULFILLED
        final_fulfilled = fulfill_commitment_cross_channel(
            saved_d7, channel=ResolutionChannelTag.EMAIL
        )
        c_repo.upsert_commitment(final_fulfilled)
        saved_final = c_repo.get_commitment("loop_601")
        assert saved_final is not None and saved_final.status == CommitmentStatus.FULFILLED


@pytest.mark.asyncio
async def test_jrn_42_prerequisite_blocker_pauses_vendor_sla_and_matches_vault(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-42: `BLOCKED_BY_ME` pauses vendor SLA chasers & matches `IEC_Authorization_Signed.pdf` in vault."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    # Set to Wednesday 17:30 IST (12:00 UTC) so working-day >= 17:00 chaser window is active
    t_wed_1730_ist = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_wed_1730_ist)
    await h.seed_owner_profile(user_id=uid)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        t_repo = ThreadAndEventRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        a_repo = SemanticAtomAndFactRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        att_repo = AttachmentAndExtLinkRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        cmt_repo = CommitmentAndOccasionRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)

        cha_vendor = c_repo.upsert_contact(
            handle="clearance@portcha.in",
            display_name="Port CHA Customs",
            counterparty_tz="Asia/Kolkata",
        )
        assert cha_vendor is not None
        thr = t_repo.upsert_thread(
            external_thread_id="thr_j42_customs",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.COMMIT_DELIVERABLE,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Customs Clearance BoE Filing",
        )
        ev_iec = t_repo.append_event(
            thread_id=thr.thread_id,
            external_msg_id="ev_iec_vault",
            root_claim_hash="hash_iec_vault",
            direction=EventDirection.OUTBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=t_wed_1730_ist - timedelta(days=15),
            raw_body="Signed IEC Authorization Letter on file.",
            normalized_text="Signed IEC Authorization Letter on file.",
        )
        att_repo.upsert_attachment(
            source_event_id=ev_iec.event_id,
            meta=AttachmentMetaDto(
                vault_file_id="vfile_iec_auth_signed",
                filename="IEC_Authorization_Signed.pdf",
                mime_type="application/pdf",
                byte_size=64_000,
                sha256_hash="c" * 64,
                source_kind=AttachmentSourceKind.MIME,
                ocr_confidence=0.98,
                alignment_confidence=0.96,
                arithmetic_verified=True,
                is_password_protected=False,
                is_blocked_extension=False,
                table_row_count=0,
                extracted_summary="Signed Import Export Code (IEC) Authorization Letter.",
            ),
            dek_scope=DekScope.WORK,
            raw_blob=b"%PDF-1.4 Signed IEC Authorization Letter",
        )
        a_repo.insert_atom(
            SemanticAtomDto(
                atom_id="atom_loop_602",
                source_event_id=ev_iec.event_id,
                dek_scope=DekScope.WORK,
                atom_kind=AtomKind.COMMITMENT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="customs_boe_filing",
                rev_current_value="Submit customs clearance BoE",
                citation_prose_atom="Submit customs clearance BoE",
                evidence_quote_span="Submit customs clearance BoE",
                valid_from_utc=t_wed_1730_ist - timedelta(days=2),
            )
        )

        # Vendor loop_602 starts COMMITTED, then flips to BLOCKED_BY_ME when CHA needs signed IEC letter
        loop_602 = CommitmentDto(
            commitment_id="loop_602",
            atom_id="atom_loop_602",
            thread_id=thr.thread_id,
            dek_scope=DekScope.WORK,
            direction=CommitmentDirection.OWED_TO_ME,
            counterparty_contact_id=cha_vendor.contact_id,
            status=CommitmentStatus.COMMITTED,
            polarity=Polarity.AFFIRMED,
            deadline_type=DeadlineType.HARD_SLA,
            counterparty_tz="Asia/Kolkata",
            due_at_utc=t_wed_1730_ist - timedelta(hours=4),
            title_short="Submit customs clearance BoE",
            evidence_quote="Ready to file BoE once signed IEC authorization is uploaded.",
        )
        blocked_602 = transition_commitment(loop_602, CommitmentStatus.BLOCKED_BY_ME)
        cmt_repo.upsert_commitment(blocked_602)

        # Verify vault attachment search matches IEC_Authorization_Signed.pdf
        ram_idx = RamHybridSearchIndex(clock=h.clock)
        try:
            ram_idx.rebuild_from_vault(w_h.session, h.container.cipher, w_h.keys, now_utc=t_wed_1730_ist)
            hits = ram_idx.search("IEC authorization signed letter", keys=w_h.keys, top_k=5, now_utc=t_wed_1730_ist)
            assert any("IEC" in hit.snippet_text or "IEC" in hit.title_text for hit in hits)
        finally:
            ram_idx.clear_and_zero_ram()

    # 1. While BLOCKED_BY_ME, vendor SLA timer is paused & PollerDaemon stages 0 vendor chasers!
    sla_paused = evaluate_commitment_sla(blocked_602, now_utc=t_wed_1730_ist)
    assert sla_paused.timer_paused is True
    assert sla_paused.is_overdue is False
    poll_blocked = await h.container.poller_daemon.poll_user_once(tid, uid)
    assert poll_blocked["chasers_staged"] == 0

    # 2. Owner sends IEC_Authorization_Signed.pdf -> clear_commitment_blocker resumes COMMITTED!
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w2:
        cmt_repo2 = CommitmentAndOccasionRepo(w2.session, h.container.cipher, w2.keys, clock=h.clock)
        resumed_602 = clear_commitment_blocker(blocked_602)
        assert resumed_602.status == CommitmentStatus.COMMITTED
        cmt_repo2.upsert_commitment(resumed_602)

    poll_resumed = await h.container.poller_daemon.poll_user_once(tid, uid)
    assert poll_resumed["chasers_staged"] == 1


@pytest.mark.asyncio
async def test_jrn_43_scoped_promises_and_conditional_trigger_pause(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-43: `DEK_work` call promise, `DEK_personal` doctor WA echo, & `TRIGGER_CONDITION_PENDING` `+5` workdays."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t0 = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t0)
    await h.seed_owner_profile(
        user_id=uid,
        self_aliases=("mahendra@apexindustrial.in", "+919800000001"),
        owned_domains=("apexindustrial.in",),
    )

    def _j43_rule(_ctx: str, body: str) -> Sys2SituationStanceSchema | None:
        low = body.lower()
        if "revised plant layout" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_commitments=(
                    ExtractedCommitmentAtom(
                        direction=CommitmentDirection.OWED_BY_ME,
                        title_short="Email revised plant layout PDF",
                        polarity=Polarity.AFFIRMED,
                        deadline_type=DeadlineType.HARD_SLA,
                        due_offset_workdays=1,
                        evidence_quote="I'll email the revised plant layout PDF tomorrow 4 PM",
                    ),
                ),
            )
        if "5 working days of receiving your 30% advance" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_commitments=(
                    ExtractedCommitmentAtom(
                        direction=CommitmentDirection.OWED_TO_ME,
                        title_short="Send 30% order advance",
                        polarity=Polarity.AFFIRMED,
                        deadline_type=DeadlineType.SOFT_ESTIMATE,
                        due_offset_workdays=2,
                        evidence_quote="receiving your 30% advance",
                    ),
                    ExtractedCommitmentAtom(
                        direction=CommitmentDirection.OWED_BY_ME,
                        title_short="Dispatch 6 gearboxes",
                        polarity=Polarity.CONDITIONAL,
                        deadline_type=DeadlineType.SOFT_ESTIMATE,
                        due_offset_workdays=5,
                        evidence_quote="dispatch the 6 gearboxes within 5 working days of receiving your 30% advance",
                    ),
                ),
            )
        return None

    h.inference.sys2_situation_rules.append(_j43_rule)

    # 1. Unconditional Call Promise (DEK_work)
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_transcript_envelope(
            body_text="I'll email the revised plant layout PDF tomorrow 4 PM.",
            channel=ChannelKind.VOICE_CALL,
            sender_handle="client@plantbuild.in",
            subject="Plant Layout Call",
            external_msg_id="j43_call_work",
            occurred_at_utc=t0,
            user_id=uid,
        )
    )

    # 2. Personal WhatsApp Echo to family doctor (SMB_ECHO -> strictly DEK_personal!)
    from mail_organizer_v1.contracts.envelopes import RawIngressEnvelope

    doc_echo = RawIngressEnvelope(
        tenant_id=tid,
        user_id=uid,
        channel=ChannelKind.WHATSAPP,
        external_msg_id="j43_wa_doc_echo",
        external_thread_id="wa_personal_doctor",
        direction=EventDirection.SMB_ECHO,
        sender_handle="+919800000001",
        sender_display_name="Mahendra",
        to_handles=("dr.mehta@personal.family",),
        cc_handles=(),
        bcc_detected=False,
        headers_map={"X-Personal-Contact": "true"},
        spf_dkim_status="META_WEBHOOK_VERIFIED",
        subject="WhatsApp Personal",
        body_text="Will email father's lipid report tonight.",
        occurred_at_utc=t0,
    )
    # Seed personal contact scope & persist personal commitment under DEK_personal
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_p:
        t_repo_p = ThreadAndEventRepo(w_p.session, h.container.cipher, w_p.keys, clock=h.clock)
        a_repo_p = SemanticAtomAndFactRepo(w_p.session, h.container.cipher, w_p.keys, clock=h.clock)
        c_repo_p = CommitmentAndOccasionRepo(w_p.session, h.container.cipher, w_p.keys, clock=h.clock)

        p_thr = t_repo_p.upsert_thread(
            external_thread_id=doc_echo.external_thread_id,
            channel=ChannelKind.WHATSAPP,
            dek_scope=DekScope.PERSONAL,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
            recipient_action=RecipientAction.COMMIT_DELIVERABLE,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Personal Doctor Note",
        )
        p_ev = t_repo_p.append_event(
            thread_id=p_thr.thread_id,
            external_msg_id=doc_echo.external_msg_id,
            root_claim_hash="hash_doc_echo",
            direction=EventDirection.SMB_ECHO,
            channel=ChannelKind.WHATSAPP,
            dek_scope=DekScope.PERSONAL,
            occurred_at_utc=t0,
            raw_body=doc_echo.body_text,
            normalized_text=doc_echo.body_text,
        )
        a_repo_p.insert_atom(
            SemanticAtomDto(
                atom_id="atom_doc_lipid",
                source_event_id=p_ev.event_id,
                dek_scope=DekScope.PERSONAL,
                atom_kind=AtomKind.COMMITMENT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="personal_lipid_report",
                rev_current_value="Email father's lipid report tonight",
                citation_prose_atom="Email father's lipid report tonight",
                evidence_quote_span=doc_echo.body_text,
                valid_from_utc=t0,
            )
        )
        c_repo_p.upsert_commitment(
            CommitmentDto(
                commitment_id="cmt_doc_personal",
                atom_id="atom_doc_lipid",
                thread_id=p_thr.thread_id,
                dek_scope=DekScope.PERSONAL,
                direction=CommitmentDirection.OWED_BY_ME,
                status=CommitmentStatus.COMMITTED,
                polarity=Polarity.AFFIRMED,
                deadline_type=DeadlineType.SOFT_ESTIMATE,
                counterparty_tz="Asia/Kolkata",
                due_at_utc=t0 + timedelta(hours=8),
                title_short="Email father's lipid report tonight",
                evidence_quote=doc_echo.body_text,
            )
        )

    # 3. Conditional Outbound Promise ("within 5 working days of receiving your 30% advance")
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="buyer@gearboxclient.in",
            sender_display_name="Gearbox Buyer",
            to_handles=("mahendra@apexindustrial.in",),
            subject="PO #715 — 6 Gearboxes Dispatch Terms",
            body_text="Confirmed: we will dispatch the 6 gearboxes within 5 working days of receiving your 30% advance.",
            external_msg_id="j43_cond_mail",
            external_thread_id="thr_j43_gearboxes",
            occurred_at_utc=t0,
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_cond:
        t_repo = ThreadAndEventRepo(w_cond.session, h.container.cipher, w_cond.keys, clock=h.clock)
        c_repo = CommitmentAndOccasionRepo(
            w_cond.session, h.container.cipher, w_cond.keys, clock=h.clock
        )
        doc_cmt = c_repo.get_commitment("cmt_doc_personal")
        assert doc_cmt is not None and doc_cmt.dek_scope == DekScope.PERSONAL

        gb_thr = t_repo.get_thread_by_external_id("thr_j43_gearboxes")
        assert gb_thr is not None
        gb_cmts = c_repo.list_commitments_by_filter(thread_id=gb_thr.thread_id)
        loop_adv = next(c for c in gb_cmts if c.direction == CommitmentDirection.OWED_TO_ME)
        loop_ship = next(c for c in gb_cmts if c.direction == CommitmentDirection.OWED_BY_ME)

        assert loop_ship.status == CommitmentStatus.TRIGGER_CONDITION_PENDING
        assert loop_ship.due_at_utc is None

        # Link prerequisite_commitment_id = loop_adv.commitment_id
        loop_ship = loop_ship.model_copy(
            update={"prerequisite_commitment_id": loop_adv.commitment_id}
        )
        c_repo.upsert_commitment(loop_ship)

        # Even 10 days later while buyer hasn't paid, loop_ship NEVER fires overdue!
        t_plus_10d = t0 + timedelta(days=10)
        sla_10d = evaluate_commitment_sla(loop_ship, now_utc=t_plus_10d)
        assert sla_10d.timer_paused is True
        assert sla_10d.is_overdue is False

        # Buyer's 30% advance lands on Day 10 -> loop_adv FULFILLED -> loop_ship unblocks to COMMITTED (+5 working days)!
        adv_fulfilled = fulfill_commitment_cross_channel(
            loop_adv, channel=ResolutionChannelTag.WHATSAPP
        )
        propagated = propagate_prerequisite_unblocking(
            (adv_fulfilled, loop_ship),
            fulfilled_commitment_id=loop_adv.commitment_id,
            now_utc=t_plus_10d,
        )
        unblocked_ship = next(
            c for c in propagated if c.commitment_id == loop_ship.commitment_id
        )
        expected_due = add_working_days_utc(
            t_plus_10d, 5, counterparty_tz=loop_ship.counterparty_tz
        )
        assert unblocked_ship.status == CommitmentStatus.COMMITTED
        assert unblocked_ship.due_at_utc == expected_due


@pytest.mark.asyncio
async def test_jrn_44_negative_polarity_constraint_blocks_premature_payment(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-44: `Polarity.NEGATED` hold constraint blocks `allow_one_tap_approve` until `<72 dB` report arrives."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    day1 = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)
    h.clock.set_utc(day1)
    await h.seed_owner_profile(user_id=uid)
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_seed:
        c_seed = ContactAndIdentityRepo(
            w_seed.session, h.container.cipher, w_seed.keys, clock=h.clock
        )
        c_seed.upsert_contact(
            handle="billing@acousticsvendor.in",
            display_name="Acoustics Vendor",
            relationship_tier=RelationshipTier.VENDOR,
        )

    sit_holder: dict[str, str] = {}

    def _po612_rule(_ctx: str, body: str) -> Sys2SituationStanceSchema | None:
        low = body.lower()
        if "do not release" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="po_612_retention_gate",
                        atom_kind=AtomKind.CONSTRAINT,
                        polarity=Polarity.NEGATED,
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        rev_current_value="Do NOT release ₹3.2L retention until noise test < 72 dB",
                        evidence_quote_span="Do NOT release final 20% retention (₹3.2L) on PO #612 until noise test passes < 72 dB",
                    ),
                ),
            )
        if "68 db" in low or "noise_test_68db_pass" in low:
            return Sys2SituationStanceSchema(
                matched_situation_id=sit_holder.get("sit_id"),
                mutation_type=SituationMutationType.PARAMETER_REVISION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="po_612_retention_gate",
                        atom_kind=AtomKind.RESOLUTION,
                        polarity=Polarity.AFFIRMED,
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        rev_current_value="Noise test passed at 68 dB (< 72 dB) — retention cleared",
                        evidence_quote_span="Noise_Test_68dB_Pass.pdf verified < 72 dB",
                    ),
                ),
            )
        if "final retention invoice" in low:
            return Sys2SituationStanceSchema(
                matched_situation_id=sit_holder.get("sit_id"),
                mutation_type=SituationMutationType.ADDITIVE_EXTENSION,
                epistemic_mode=EpistemicMode.OPINION_PROPOSAL,
            )
        return None

    h.inference.sys2_situation_rules.append(_po612_rule)

    # Day 1: NEGATED hold constraint recorded on PO #612
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_whatsapp_envelope(
            sender_phone="+919811100009",
            sender_display_name="Accounts Note",
            body_text="Do NOT release final 20% retention (₹3.2L) on PO #612 until noise test passes < 72 dB.",
            external_msg_id="j44_neg_constraint",
            occurred_at_utc=day1,
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r1:
        a_repo1 = SemanticAtomAndFactRepo(r1.session, h.container.cipher, r1.keys, clock=h.clock)
        neg_atoms = a_repo1.get_active_atoms_for_slot("po_612_retention_gate")
        assert len(neg_atoms) == 1
        assert neg_atoms[0].polarity == Polarity.NEGATED
        assert neg_atoms[0].situation_id is not None
        sit_holder["sit_id"] = neg_atoms[0].situation_id

    # Day 5: Vendor sends "Final Retention Invoice ₹3.2L" while noise test proof is absent -> Hold blocks 1-tap!
    h.advance_time(days=4)
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="billing@acousticsvendor.in",
            sender_display_name="Acoustics Vendor",
            to_handles=("mahendra@apexindustrial.in",),
            subject="PO #612 — Final Retention Invoice ₹3.2L",
            body_text="Submitting Final Retention Invoice ₹3.2L on PO #612 — please approve release today.",
            external_msg_id="j44_day5_inv",
            external_thread_id="thr_j44_po612",
            occurred_at_utc=h.clock.now_utc(),
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r5:
        t_repo5 = ThreadAndEventRepo(r5.session, h.container.cipher, r5.keys, clock=h.clock)
        thr5 = t_repo5.get_thread_by_external_id("thr_j44_po612")
        assert thr5 is not None
        assert thr5.allow_one_tap_approve is False
        assert thr5.workflow_state == ThreadWorkflowState.NEEDS_DECISION
        assert thr5.loss_aversion_banner is not None
        assert "Hold Constraint" in thr5.loss_aversion_banner

    # Day 8: Noise_Test_68dB_Pass.pdf arrives (< 72 dB) -> supersedes NEGATED constraint & unblocks 1-tap!
    h.advance_time(days=3)
    noise_pdf = AttachmentMetaDto(
        vault_file_id="vfile_noise_68db",
        filename="Noise_Test_68dB_Pass.pdf",
        mime_type="application/pdf",
        byte_size=92_000,
        sha256_hash="d" * 64,
        source_kind=AttachmentSourceKind.MIME,
        ocr_confidence=0.99,
        alignment_confidence=0.99,
        arithmetic_verified=True,
        is_password_protected=False,
        is_blocked_extension=False,
        table_row_count=2,
        extracted_summary="Certified acoustic test measured 68 dB (< 72 dB threshold).",
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="billing@acousticsvendor.in",
            sender_display_name="Acoustics Vendor",
            to_handles=("mahendra@apexindustrial.in",),
            subject="Re: PO #612 — Final Retention Invoice ₹3.2L",
            body_text="Attached Noise_Test_68dB_Pass.pdf confirming 68 dB pass (< 72 dB).",
            attachments=(noise_pdf,),
            external_msg_id="j44_day8_pass",
            external_thread_id="thr_j44_po612",
            occurred_at_utc=h.clock.now_utc(),
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r8:
        t_repo8 = ThreadAndEventRepo(r8.session, h.container.cipher, r8.keys, clock=h.clock)
        thr8 = t_repo8.get_thread_by_external_id("thr_j44_po612")
        assert thr8 is not None
        assert thr8.allow_one_tap_approve is True
        assert thr8.workflow_state == ThreadWorkflowState.READY_TO_SEND


@pytest.mark.asyncio
async def test_jrn_45_counterparty_timezone_and_weekend_holiday_chaser_suppression(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-45: `due_at_utc == 17:00 Europe/Berlin`; `0` chasers at `17:05 IST`, Sat, Sun, or Mon holiday."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    # Configure PollerDaemon region_code="DE" to check German holiday calendar
    h.container.poller_daemon._default_region_code = "DE"

    berlin_tz = resolve_pure_tz("Europe/Berlin")
    # Friday 27 Nov 2026 17:00 Europe/Berlin (CET = UTC+1) == 16:00 UTC (21:30 IST)!
    due_berlin_local = datetime(2026, 11, 27, 17, 0, tzinfo=berlin_tz)
    due_utc = due_berlin_local.astimezone(timezone.utc)
    assert due_utc == datetime(2026, 11, 27, 16, 0, tzinfo=timezone.utc)

    # Seed Monday 30 Nov 2026 as a regional holiday in Plane B1 mo2_tenant_calendars
    mon_holiday = FestivalRecord(
        cal_id="hol_berlin_nov30",
        tenant_id=tid,
        cal_date=datetime(2026, 11, 30, tzinfo=timezone.utc).date(),
        region_code="DE",
        occasion_name="Regional Bank Holiday",
        is_company_holiday=True,
    )
    await h.container.tenant_service.upsert_calendar_entry(tid, mon_holiday)
    await h.seed_owner_profile(user_id=uid)

    t_fri_morning = datetime(2026, 11, 27, 9, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_fri_morning)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        t_repo = ThreadAndEventRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        a_repo = SemanticAtomAndFactRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        cmt_repo = CommitmentAndOccasionRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)

        thomas = c_repo.upsert_contact(
            handle="thomas@rosstech.de",
            display_name="Thomas RossTech",
            counterparty_tz="Europe/Berlin",
        )
        assert thomas is not None
        thr = t_repo.upsert_thread(
            external_thread_id="thr_j45_nda",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
            recipient_action=RecipientAction.COMMIT_DELIVERABLE,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Signed NDA — RossTech",
        )
        ev = t_repo.append_event(
            thread_id=thr.thread_id,
            external_msg_id="j45_nda_ev",
            root_claim_hash="hash_j45_nda",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=t_fri_morning,
            raw_body="Will send signed NDA by Friday.",
            normalized_text="Will send signed NDA by Friday.",
        )
        a_repo.insert_atom(
            SemanticAtomDto(
                atom_id="atom_j45_nda",
                source_event_id=ev.event_id,
                dek_scope=DekScope.WORK,
                atom_kind=AtomKind.COMMITMENT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="rosstech_signed_nda",
                rev_current_value="Send signed NDA by Friday",
                citation_prose_atom="Send signed NDA by Friday",
                evidence_quote_span="Will send signed NDA by Friday.",
                valid_from_utc=t_fri_morning,
            )
        )
        nda_cmt = CommitmentDto(
            commitment_id="cmt_thomas_nda",
            atom_id="atom_j45_nda",
            thread_id=thr.thread_id,
            dek_scope=DekScope.WORK,
            direction=CommitmentDirection.OWED_TO_ME,
            counterparty_contact_id=thomas.contact_id,
            status=CommitmentStatus.COMMITTED,
            polarity=Polarity.AFFIRMED,
            deadline_type=DeadlineType.HARD_SLA,
            counterparty_tz="Europe/Berlin",
            due_at_utc=due_utc,
            title_short="Send signed NDA by Friday",
            evidence_quote="Will send signed NDA by Friday.",
        )
        cmt_repo.upsert_commitment(nda_cmt)

    # 1. Friday 17:05 IST == 11:35 UTC == 12:35 Europe/Berlin -> NOT overdue, 0 chasers!
    t_1705_ist = datetime(2026, 11, 27, 11, 35, tzinfo=timezone.utc)
    h.clock.set_utc(t_1705_ist)
    assert evaluate_commitment_sla(nda_cmt, now_utc=t_1705_ist).is_overdue is False
    assert (await h.container.poller_daemon.poll_user_once(tid, uid))["chasers_staged"] == 0

    # 2. Saturday (28 Nov 17:30 Berlin), Sunday (29 Nov 09:30 IST & 17:30 Berlin), Monday Holiday (30 Nov 17:30 Berlin) -> 0 chasers!
    for suppressed_ts in (
        datetime(2026, 11, 28, 16, 30, tzinfo=timezone.utc),  # Saturday
        datetime(2026, 11, 29, 4, 0, tzinfo=timezone.utc),    # Sunday 09:30 IST (36h after Fri 21:30 IST)
        datetime(2026, 11, 29, 16, 30, tzinfo=timezone.utc),  # Sunday evening
        datetime(2026, 11, 30, 16, 30, tzinfo=timezone.utc),  # Monday DE Holiday
    ):
        h.clock.set_utc(suppressed_ts)
        poll_sup = await h.container.poller_daemon.poll_user_once(tid, uid)
        assert poll_sup["chasers_staged"] == 0, f"False chaser fired on {suppressed_ts.isoformat()}"

    # 3. Next working day (Tuesday 01 Dec 17:05 Europe/Berlin == 16:05 UTC) -> stages 1 chaser (0 duplicates on re-poll)!
    h.clock.set_utc(datetime(2026, 12, 1, 16, 5, tzinfo=timezone.utc))
    poll_tue = await h.container.poller_daemon.poll_user_once(tid, uid)
    assert poll_tue["chasers_staged"] == 1

    h.advance_time(hours=1)
    poll_tue_repeat = await h.container.poller_daemon.poll_user_once(tid, uid)
    assert poll_tue_repeat["chasers_staged"] == 0


@pytest.mark.asyncio
async def test_jrn_46_outbox_pm_export_retry_and_idempotency(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-46: Transient `502` queues `mo2_pm_jira_loop_701` in `PlatformOutboxQueue`, retries to `1` Jira issue & `0` pending."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        t_repo = ThreadAndEventRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        thr = t_repo.upsert_thread(
            external_thread_id="thr_j46_jira",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.COMMIT_DELIVERABLE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Track Hydraulic Seal Replacement",
        )
        thr_id = thr.thread_id

    # Inject transient HTTP 502 on first upstream Jira attempt
    h.pm_port.fail_next_count = 1

    # 1. Owner taps [Export to Jira] on loop_701 -> hits 502, durably enqueues mo2_pm_jira_loop_701
    exp1 = await h.container.decision_orchestrator.export_work_item(
        tenant_id=tid,
        user_id=uid,
        thread_id=thr_id,
        provider=ExternalProviderKey.JIRA,
        target_key="JIRA",
        title="Replace hydraulic seal on press #4",
        note_text="Vendor confirmed replacement shipment by Friday.",
        commitment_id="loop_701",
    )
    assert exp1["status"] == "EXPORT_QUEUED"
    assert exp1["outbox_item_id"] == "mo2_pm_jira_loop_701"
    assert h.app.get_pending_outbox_count() == 1
    assert len(h.pm_port.created_issues) == 0

    # 2. OutboxSynchronizer retries via get_outbox_transmitter() -> succeeds (JIRA-442) & clears pending outbox!
    transmitter = h.app.get_outbox_transmitter()
    pending = h.outbox.get_pending(app_id=h.app.app_id, limit=10)
    assert len(pending) == 1
    assert pending[0]["item_id"] == "mo2_pm_jira_loop_701"

    ok, ext_key = await transmitter(
        target=pending[0]["target"],
        payload=json.loads(pending[0]["payload_json"]),
    )
    assert ok is True
    assert ext_key == "JIRA-442"
    h.outbox.mark_synced(pending[0]["item_id"])
    assert h.app.get_pending_outbox_count() == 0
    assert len(h.pm_port.created_issues) == 1

    # 3. Repeat click on [Export to Jira] for loop_701 is 100% idempotent (still 1 Jira ticket, 0 pending)!
    exp2 = await h.container.decision_orchestrator.export_work_item(
        tenant_id=tid,
        user_id=uid,
        thread_id=thr_id,
        provider=ExternalProviderKey.JIRA,
        target_key="JIRA",
        title="Replace hydraulic seal on press #4",
        note_text="Vendor confirmed replacement shipment by Friday.",
        commitment_id="loop_701",
    )
    assert exp2["external_key"] == "JIRA-442"
    assert len(h.pm_port.created_issues) == 1
    assert h.app.get_pending_outbox_count() == 0
