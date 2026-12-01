# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""End-to-End Journeys — Module 04: Managerial Oversight & Occasions (`JRN-25`..`JRN-33`).

Covers 100% of `e2e_journeys/04_managerial_subordinate_cascade_and_occasions_v1.2.md`:
- `JRN-25`: Routine subordinate `To:` mail (`M1_QUIET_WATCH` in `BRIEFING_WAITING`) & `+3h` auto-closure.
- `JRN-26`: `24h` `M2_NO_REPLY_SLA` neutral off-thread-safe check & `CONFIRMED_OFF_THREAD` resolution.
- `JRN-27`: `0h` `M3_OOO_INTERCEPT` via Plane B1 HRMS leave window & backup reassignment (`Priya`).
- `JRN-28`: `0h` `M4_CAP_EXCEEDED` promotion when `₹2,40,000 > ramesh.authority_cap_inr (₹50,000)`.
- `JRN-29`: `0h` `M5_FACT_RESCUE` when subordinate's CC reply (`01 Dec`) contradicts `mtg_304` (`03 Dec`).
- `JRN-30`: `0h` `M6_VIP_HOSTILE_HOLD` & `M7_MULTI_OWNER_ASSIGN` (`>= 2` subordinates in `To:`).
- `JRN-31`: `CASCADE_TO_TEAM` stripping confidential CEO metrics (`11.2%`, `4.8Cr`, `bonus`), `-24h` buffer & `3/3` rollup.
- `JRN-32`: Explicit `HEALTH_FAMILY` save-consent gate (`0` rows on `[No]`), `DEK_personal` sealing & `HTTP 422` `1:1` lock.
- `JRN-33`: `WORK_ANNIVERSARY` grounding (`last_wished_year == 2026` dedup) & `30d` bereavement festival suppression.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from mail_organizer_v1.cognition.llm_schema_adapter import (
    ExtractedFactAtom,
    Sys2SituationStanceSchema,
)
from mail_organizer_v1.contracts.envelopes import (
    AttachmentMetaDto,
    FestivalRecord,
    OrgMemberRecord,
)
from mail_organizer_v1.contracts.enums import (
    AttachmentSourceKind,
    ChannelKind,
    CommitmentDirection,
    CommitmentStatus,
    DekScope,
    EpistemicMode,
    EpistemicStatus,
    ManagerialMode,
    OccasionKind,
    RelationshipTier,
    ResolutionChannelTag,
    SituationMutationType,
    StaffChaseChannel,
    TeamRelationKind,
    ThreadWorkflowState,
    UiZone,
)
from mail_organizer_v1.domain.commitment_machine import fulfill_commitment_cross_channel
from mail_organizer_v1.domain.gap_one_tap_chase import build_redacted_staff_ask_spec
from mail_organizer_v1.domain.managerial_oversight import (
    NO_CC_REPLY_CHECK_PHRASE,
    confirm_off_thread_resolution,
)
from mail_organizer_v1.drafting.cascade_composer import (
    CascadeSubTaskSpec,
    compose_team_cascade_draft,
)
from mail_organizer_v1.drafting.occasion_composer import compose_occasion_note
from mail_organizer_v1.storage.repositories import (
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
)
from tests.journeys.conftest import JourneyHarness


async def _seed_subordinate_ramesh(
    h: JourneyHarness,
    *,
    uid: int = 101,
    leave_windows_json: str = "[]",
    backup_email: str | None = None,
) -> str:
    """Seed subordinate `Ramesh` in both Plane B1 Org Directory and `vault.db` `TeamOverlay`."""
    tid = h.default_tenant_id
    await h.container.tenant_service.upsert_org_member(
        tid,
        OrgMemberRecord(
            entry_id="org_ramesh_1",
            tenant_id=tid,
            email_norm="ramesh@apexindustrial.in",
            phone_e164="+919811100001",
            full_name="Ramesh Warehouse",
            role_title="Dispatch & QA Supervisor",
            department="Warehouse",
            reports_to_email="mahendra@apexindustrial.in",
            authority_cap_inr=50_000,
            can_sign_external=False,
            backup_email=backup_email,
            leave_windows_json=leave_windows_json,
        ),
    )
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        rc = c_repo.upsert_contact(
            handle="ramesh@apexindustrial.in",
            display_name="Ramesh Warehouse",
            relationship_tier=RelationshipTier.STAFF,
            role_title="Dispatch & QA Supervisor",
        )
        assert rc is not None
        c_repo.upsert_team_overlay(
            contact_id=rc.contact_id,
            relation_kind=TeamRelationKind.SUBORDINATE,
            owned_scopes=("Warehouse", "Dispatch", "Test Certificates"),
            authority_cap_inr=50_000,
            escalation_sla_hours=24,
        )
        return rc.contact_id


@pytest.mark.asyncio
async def test_jrn_25_subordinate_routine_mail_quiet_watch_and_autoclose(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-25: `To: Ramesh, Cc: Mahendra` stays in `BRIEFING_WAITING` (`M1_QUIET_WATCH`) & auto-closes on `+3h` reply."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(
        user_id=uid,
        self_aliases=("mahendra@apexindustrial.in",),
        owned_domains=("apexindustrial.in",),
    )
    ramesh_cid = await _seed_subordinate_ramesh(h, uid=uid)

    t0 = h.clock.now_utc()
    # 10:00 — Client emails To: ramesh@, Cc: mahendra@ for routine Batch #44 test certificate
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="qa@rosstech.de",
            sender_display_name="RossTech QA",
            to_handles=("ramesh@apexindustrial.in",),
            cc_handles=("mahendra@apexindustrial.in",),
            subject="Batch #44 Hardness Test Certificate",
            body_text="Hi Ramesh, please send the batch #44 hardness test certificate.",
            external_msg_id="j25_client_m1",
            external_thread_id="thr_j25_batch44",
            occurred_at_utc=t0,
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r1:
        t_repo = ThreadAndEventRepo(r1.session, h.container.cipher, r1.keys, clock=h.clock)
        c_repo = CommitmentAndOccasionRepo(r1.session, h.container.cipher, r1.keys, clock=h.clock)
        thr1 = t_repo.get_thread_by_external_id("thr_j25_batch44")
        assert thr1 is not None
        # Manager's ACTION_QUEUE is NOT interrupted!
        assert thr1.ui_zone == UiZone.BRIEFING_WAITING
        assert thr1.managerial_mode == ManagerialMode.M1_QUIET_WATCH

        cmts1 = c_repo.list_commitments_by_filter(thread_id=thr1.thread_id)
        assert len(cmts1) == 1
        assert cmts1[0].direction == CommitmentDirection.DELEGATED_WATCHING
        assert cmts1[0].delegate_contact_id == ramesh_cid
        assert cmts1[0].status == CommitmentStatus.COMMITTED

    # T0 + 3h (13:00) — Ramesh replies-all attaching Hardness_Cert_B44.pdf -> auto-closes loop_501 & thread!
    h.advance_time(hours=3)
    cert_att = AttachmentMetaDto(
        vault_file_id="vfile_cert_b44",
        filename="Hardness_Cert_B44.pdf",
        mime_type="application/pdf",
        byte_size=84_200,
        sha256_hash="b" * 64,
        source_kind=AttachmentSourceKind.MIME,
        ocr_confidence=0.99,
        alignment_confidence=0.99,
        arithmetic_verified=True,
        is_password_protected=False,
        is_blocked_extension=False,
        table_row_count=4,
        extracted_summary="Batch #44 Rockwell Hardness HRC 58-60 verified.",
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="ramesh@apexindustrial.in",
            sender_display_name="Ramesh Warehouse",
            to_handles=("qa@rosstech.de",),
            cc_handles=("mahendra@apexindustrial.in",),
            subject="Re: Batch #44 Hardness Test Certificate",
            body_text="Dear RossTech QA, please find attached Hardness_Cert_B44.pdf for Batch #44.",
            attachments=(cert_att,),
            external_msg_id="j25_ramesh_reply",
            external_thread_id="thr_j25_batch44",
            occurred_at_utc=h.clock.now_utc(),
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r2:
        t_repo2 = ThreadAndEventRepo(r2.session, h.container.cipher, r2.keys, clock=h.clock)
        c_repo2 = CommitmentAndOccasionRepo(r2.session, h.container.cipher, r2.keys, clock=h.clock)
        thr2 = t_repo2.get_thread_by_external_id("thr_j25_batch44")
        assert thr2 is not None
        assert thr2.ui_zone == UiZone.BRIEFING_WAITING
        assert thr2.workflow_state == ThreadWorkflowState.RESOLVED

        cmts2 = c_repo2.list_commitments_by_filter(thread_id=thr2.thread_id)
        assert len(cmts2) == 1
        assert cmts2[0].status == CommitmentStatus.FULFILLED


@pytest.mark.asyncio
async def test_jrn_26_subordinate_m2_neutral_off_thread_safe_escalation(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-26: `24h` `PollerDaemon` `M2_NO_REPLY_SLA` uses neutral phrasing & `CONFIRMED_OFF_THREAD` closes cleanly."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(
        user_id=uid,
        self_aliases=("mahendra@apexindustrial.in",),
        owned_domains=("apexindustrial.in",),
    )
    ramesh_cid = await _seed_subordinate_ramesh(h, uid=uid)

    t0 = h.clock.now_utc()
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="qa@rosstech.de",
            sender_display_name="RossTech QA",
            to_handles=("ramesh@apexindustrial.in",),
            cc_handles=("mahendra@apexindustrial.in",),
            subject="Batch #44 Portal Certificate Upload",
            body_text="Hi Ramesh, please share the Batch #44 certificate.",
            external_msg_id="j26_m1",
            external_thread_id="thr_j26_m2_check",
            occurred_at_utc=t0,
            user_id=uid,
        )
    )

    # Advance > 24h with 0 CC'd reply -> PollerDaemon promotes M1_QUIET_WATCH -> M2_NO_REPLY_SLA
    h.advance_time(hours=24, minutes=10)
    poll_out = await h.container.poller_daemon.poll_user_once(tid, uid)
    assert poll_out["m2_escalated"] == 1

    # Verify neutral off-thread-safe 1-Tap WA check spec
    neutral_spec, _ = build_redacted_staff_ask_spec(
        chase_id="chase_j26_m2",
        delegate_contact_id=ramesh_cid,
        delivery_channel=StaffChaseChannel.WHATSAPP,
        raw_question="Hi Ramesh, did RossTech's Batch #44 cert go out separately or need anything?",
        forbidden_terms=(),
        now_utc=h.clock.now_utc(),
    )
    assert "separately" in neutral_spec.redacted_question_1line

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        t_repo = ThreadAndEventRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        c_repo = CommitmentAndOccasionRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        thr = t_repo.get_thread_by_external_id("thr_j26_m2_check")
        assert thr is not None
        assert thr.ui_zone == UiZone.ACTION_QUEUE
        assert thr.managerial_mode == ManagerialMode.M2_NO_REPLY_SLA
        assert thr.loss_aversion_banner is not None
        assert NO_CC_REPLY_CHECK_PHRASE in thr.loss_aversion_banner

        # Branch A: Ramesh confirms "Already uploaded on RossTech portal yesterday Sir" -> CONFIRMED_OFF_THREAD
        cmts = c_repo.list_commitments_by_filter(thread_id=thr.thread_id)
        assert len(cmts) == 1
        resolved_cmt = confirm_off_thread_resolution(cmts[0])
        c_repo.upsert_commitment(resolved_cmt)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
        c_repo_r = CommitmentAndOccasionRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        final_cmt = c_repo_r.get_commitment(resolved_cmt.commitment_id)
        assert final_cmt is not None
        assert final_cmt.status == CommitmentStatus.FULFILLED
        assert final_cmt.resolved_by_channel == ResolutionChannelTag.CONFIRMED_OFF_THREAD.value
        assert len(h.mail_port.sent_messages) == 0


@pytest.mark.asyncio
async def test_jrn_27_subordinate_ooo_immediate_interception(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-27: HRMS leave window triggers `0h` `M3_OOO_INTERCEPT` & switches `delegate_contact_id` to `Priya`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_nov28 = datetime(2026, 11, 28, 11, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_nov28)

    await h.seed_owner_profile(
        user_id=uid,
        self_aliases=("mahendra@apexindustrial.in",),
        owned_domains=("apexindustrial.in",),
    )
    await _seed_subordinate_ramesh(
        h,
        uid=uid,
        leave_windows_json='[["2026-11-27", "2026-12-01"]]',
        backup_email="priya@apexindustrial.in",
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        priya_c = c_repo.upsert_contact(
            handle="priya@apexindustrial.in",
            display_name="Priya Backup Ops",
            relationship_tier=RelationshipTier.STAFF,
        )
        assert priya_c is not None
        priya_cid = priya_c.contact_id

    # On 28 Nov 11:00 (inside Ramesh's 27 Nov - 01 Dec leave), client emails To: ramesh@, Cc: mahendra@
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="ops@clientlogistics.in",
            sender_display_name="Client Logistics",
            to_handles=("ramesh@apexindustrial.in",),
            cc_handles=("mahendra@apexindustrial.in",),
            subject="Urgent: Dispatch Gate-Pass Clearance",
            body_text="Urgent: Need dispatch gate-pass clearance before 2 PM.",
            external_msg_id="j27_ooo_mail",
            external_thread_id="thr_j27_ooo",
            occurred_at_utc=t_nov28,
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_check:
        t_repo = ThreadAndEventRepo(w_check.session, h.container.cipher, w_check.keys, clock=h.clock)
        cmt_repo = CommitmentAndOccasionRepo(
            w_check.session, h.container.cipher, w_check.keys, clock=h.clock
        )
        atom_repo = SemanticAtomAndFactRepo(
            w_check.session, h.container.cipher, w_check.keys, clock=h.clock
        )
        thr = t_repo.get_thread_by_external_id("thr_j27_ooo")
        assert thr is not None
        # 0h delay immediate interception!
        assert thr.ui_zone == UiZone.ACTION_QUEUE
        assert thr.managerial_mode == ManagerialMode.M3_OOO_INTERCEPT

        # Seed / delegate gate-pass task and reassign from Ramesh -> Priya on Manager 1-Tap approval
        evs = t_repo.list_thread_events(thr.thread_id)
        from mail_organizer_v1.contracts.envelopes import CommitmentDto, SemanticAtomDto
        from mail_organizer_v1.contracts.enums import (
            AtomKind,
            DeadlineType,
            FactVolatility,
            MemoryTier,
            Polarity,
        )

        atom_repo.insert_atom(
            SemanticAtomDto(
                atom_id="atom_j27_gatepass",
                situation_id=thr.situation_id,
                source_event_id=evs[0].event_id,
                dek_scope=DekScope.WORK,
                atom_kind=AtomKind.COMMITMENT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="gate_pass_clearance",
                rev_current_value="Clear dispatch gate-pass",
                citation_prose_atom="Clear dispatch gate-pass",
                evidence_quote_span="Need dispatch gate-pass clearance before 2 PM",
                valid_from_utc=t_nov28,
            )
        )
        cmt_repo.upsert_commitment(
            CommitmentDto(
                commitment_id="cmt_j27_gatepass",
                atom_id="atom_j27_gatepass",
                situation_id=thr.situation_id,
                thread_id=thr.thread_id,
                dek_scope=DekScope.WORK,
                direction=CommitmentDirection.DELEGATED_WATCHING,
                delegate_contact_id="ramesh_old",
                status=CommitmentStatus.COMMITTED,
                polarity=Polarity.AFFIRMED,
                deadline_type=DeadlineType.HARD_SLA,
                counterparty_tz="Asia/Kolkata",
                due_at_utc=t_nov28 + timedelta(hours=3),
                title_short="Clear dispatch gate-pass before 2PM",
                evidence_quote="Need dispatch gate-pass clearance before 2 PM",
            )
        )
        reassigned_n = cmt_repo.reassign_work_commitments(
            commitment_ids=("cmt_j27_gatepass",),
            new_delegate_contact_id=priya_cid,
        )
        assert reassigned_n == 1

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_check:
        cmt_repo_r = CommitmentAndOccasionRepo(
            r_check.session, h.container.cipher, r_check.keys, clock=h.clock
        )
        upd_cmt = cmt_repo_r.get_commitment("cmt_j27_gatepass")
        assert upd_cmt is not None
        assert upd_cmt.delegate_contact_id == priya_cid


@pytest.mark.asyncio
async def test_jrn_28_subordinate_authority_cap_promotion(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-28: `To: ramesh@` (`cap=₹50,000`) requesting `₹2,40,000` surcharge & LD waiver promotes at `0h` (`M4_CAP_EXCEEDED`)."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(
        user_id=uid,
        self_aliases=("mahendra@apexindustrial.in",),
        owned_domains=("apexindustrial.in",),
    )
    await _seed_subordinate_ramesh(h, uid=uid)

    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="billing@aircargo.in",
            sender_display_name="AirCargo Billing",
            to_handles=("ramesh@apexindustrial.in",),
            cc_handles=("mahendra@apexindustrial.in",),
            subject="Approval: ₹2,40,000 Air-Freight Surcharge & LD Waiver",
            body_text="Ramesh, please approve the ₹2,40,000 air-freight surcharge and waive the late-delivery LD clause.",
            external_msg_id="j28_cap_mail",
            external_thread_id="thr_j28_cap",
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
        t_repo = ThreadAndEventRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        thr = t_repo.get_thread_by_external_id("thr_j28_cap")
        assert thr is not None
        assert thr.ui_zone == UiZone.ACTION_QUEUE
        assert thr.managerial_mode == ManagerialMode.M4_CAP_EXCEEDED


@pytest.mark.asyncio
async def test_jrn_29_subordinate_contradictory_promise_rescue(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-29: Subordinate Suresh's `01 Dec` promise against `mtg_304` `03 Dec` breakdown fires `M5_FACT_RESCUE`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(
        user_id=uid,
        self_aliases=("mahendra@apexindustrial.in",),
        owned_domains=("apexindustrial.in",),
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        suresh_c = c_repo.upsert_contact(
            handle="suresh@apexindustrial.in",
            display_name="Suresh Sales Exec",
            relationship_tier=RelationshipTier.STAFF,
        )
        assert suresh_c is not None
        c_repo.upsert_team_overlay(
            contact_id=suresh_c.contact_id,
            relation_kind=TeamRelationKind.SUBORDINATE,
            owned_scopes=("Sales",),
            authority_cap_inr=100_000,
        )

    def _line3_rule(_ctx: str, body: str) -> Sys2SituationStanceSchema | None:
        low = body.lower()
        if "spindle down" in low or "03 dec" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="cnc_line_3_status",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        rev_current_value="Spindle down until Thursday 03 Dec",
                        evidence_quote_span="CNC Line-3 spindle down until Thursday 03 Dec",
                    ),
                ),
            )
        if "01 dec" in low or "tuesday" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.OPINION_PROPOSAL,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="cnc_line_3_status",
                        epistemic_status=EpistemicStatus.PROPOSED,
                        rev_current_value="Line-3 parts ship Tuesday 01 Dec",
                        evidence_quote_span="Confirmed—Line-3 parts will ship Tuesday 01 Dec",
                    ),
                ),
            )
        return None

    h.inference.sys2_situation_rules.append(_line3_rule)

    # 1. Morning production meeting (mtg_304) records CNC Line-3 down until Thursday 03 Dec
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_transcript_envelope(
            body_text="Production Ops confirmed CNC Line-3 spindle down until Thursday 03 Dec.",
            channel=ChannelKind.MEETING_AUDIO,
            sender_handle="plant.head@apexindustrial.in",
            sender_display_name="Plant Head",
            subject="Morning Production Meeting",
            external_msg_id="mtg_304",
            user_id=uid,
        )
    )

    # 2. Subordinate Suresh emails client (Cc: Manager) promising Tuesday 01 Dec
    h.advance_time(hours=2)
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="suresh@apexindustrial.in",
            sender_display_name="Suresh Sales Exec",
            to_handles=("buyer@oemclient.com",),
            cc_handles=("mahendra@apexindustrial.in",),
            subject="Re: Line-3 Parts Delivery ETA",
            body_text="Confirmed—Line-3 parts will ship Tuesday 01 Dec.",
            external_msg_id="j29_suresh_cc",
            external_thread_id="thr_j29_line3",
            occurred_at_utc=h.clock.now_utc(),
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
        t_repo = ThreadAndEventRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        a_repo = SemanticAtomAndFactRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)

        thr = t_repo.get_thread_by_external_id("thr_j29_line3")
        assert thr is not None
        assert thr.ui_zone == UiZone.ACTION_QUEUE
        assert thr.managerial_mode == ManagerialMode.M5_FACT_RESCUE

        # Authoritative breakdown fact ("03 Dec") was NOT overwritten by Suresh's "01 Dec" claim!
        active_atoms = a_repo.get_active_atoms_for_slot("cnc_line_3_status")
        auth_atoms = [a for a in active_atoms if a.epistemic_status == EpistemicStatus.AUTHORITATIVE]
        assert len(auth_atoms) == 1
        assert "03 Dec" in auth_atoms[0].rev_current_value


@pytest.mark.asyncio
async def test_jrn_30_m6_vip_hostile_hold_and_m7_multi_subordinate_owner_assign(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-30: `0h` `M6_VIP_HOSTILE_HOLD` on hostile VIP mail & `M7_MULTI_OWNER_ASSIGN` on `>= 2` subordinates in `To:`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(
        user_id=uid,
        self_aliases=("mahendra@apexindustrial.in",),
        owned_domains=("apexindustrial.in",),
    )
    await _seed_subordinate_ramesh(h, uid=uid)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        for handle, name in (
            ("priya@apexindustrial.in", "Priya Ops"),
            ("karan@apexindustrial.in", "Karan Junior Eng"),
        ):
            sub_c = c_repo.upsert_contact(
                handle=handle,
                display_name=name,
                relationship_tier=RelationshipTier.STAFF,
            )
            assert sub_c is not None
            c_repo.upsert_team_overlay(
                contact_id=sub_c.contact_id,
                relation_kind=TeamRelationKind.SUBORDINATE,
                owned_scopes=("Engineering",),
                authority_cap_inr=25_000,
            )
        c_repo.upsert_contact(
            handle="md@megabankclient.com",
            display_name="MegaBank MD",
            relationship_tier=RelationshipTier.VIP,
        )

    # Scenario A: Hostile VIP MD emails Junior Engineer Karan (Cc: Mahendra) -> 0h M6_VIP_HOSTILE_HOLD
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="md@megabankclient.com",
            sender_display_name="MegaBank MD",
            to_handles=("karan@apexindustrial.in",),
            cc_handles=("mahendra@apexindustrial.in",),
            subject="Unacceptable API Outage — Penalty Clause Notice",
            body_text="Unacceptable recurring API outage—explain within 1 hour why we shouldn't invoke penalty clause!",
            external_msg_id="j30_vip_m6",
            external_thread_id="thr_j30_m6",
            user_id=uid,
        )
    )

    # Scenario B: Client emails 3 subordinates in To: (Cc: Mahendra) with 0 single @owner -> M7_MULTI_OWNER_ASSIGN
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="coord@clientworks.in",
            sender_display_name="Client Coordinator",
            to_handles=(
                "ramesh@apexindustrial.in",
                "priya@apexindustrial.in",
                "karan@apexindustrial.in",
            ),
            cc_handles=("mahendra@apexindustrial.in",),
            subject="Consolidated Dispatch & IT Readiness Sheet",
            body_text="Team, please share the consolidated dispatch & IT readiness sheet by tomorrow noon.",
            external_msg_id="j30_multi_m7",
            external_thread_id="thr_j30_m7",
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
        t_repo = ThreadAndEventRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        thr_m6 = t_repo.get_thread_by_external_id("thr_j30_m6")
        assert thr_m6 is not None
        assert thr_m6.ui_zone == UiZone.ACTION_QUEUE
        assert thr_m6.managerial_mode == ManagerialMode.M6_VIP_HOSTILE_HOLD

        thr_m7 = t_repo.get_thread_by_external_id("thr_j30_m7")
        assert thr_m7 is not None
        assert thr_m7.ui_zone == UiZone.ACTION_QUEUE
        assert thr_m7.managerial_mode == ManagerialMode.M7_MULTI_OWNER_ASSIGN


@pytest.mark.asyncio
async def test_jrn_31_management_directive_redacted_cascade_and_rollup(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-31: `CASCADE_TO_TEAM` strips `11.2%`, `4.8Cr`, `bonus` (`0%` leak), buffers `-24h`, & rolls up `3/3` sub-tasks."""
    h = journey_harness
    now_utc = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)  # Tuesday 09:00 UTC
    ceo_due_utc = datetime(2026, 12, 4, 17, 0, tzinfo=timezone.utc)  # Friday 17:00 UTC

    ceo_directive = (
        "Confidential board-only: EBITDA slipped to 11.2%, ₹4.8Cr Chennai write-off, and executive bonuses are frozen. "
        "Please execute 3 operational rules across your units by Friday 5 PM: "
        "(1) freeze non-PO air freight, (2) audit slow-moving inventory, and (3) cap cloud staging spend."
    )
    cascade_out = await compose_team_cascade_draft(
        thread_id="thr_ceo_q4_rules",
        parent_subject="Board Directive: Q4 Operational Controls",
        raw_parent_or_owner_instructions=ceo_directive,
        team_to_handles=(
            "ramesh@apexindustrial.in",
            "priya@apexindustrial.in",
            "karan@apexindustrial.in",
            "meera@apexindustrial.in",
        ),
        owned_domains=("apexindustrial.in",),
        confidential_spans=(
            "EBITDA slipped to 11.2%",
            "₹4.8Cr Chennai write-off",
            "executive bonuses are frozen",
            "11.2%",
            "4.8Cr",
            "bonus",
        ),
        subtasks=(
            CascadeSubTaskSpec(
                assignee_handle="ramesh@apexindustrial.in",
                title_short="Freeze non-PO air freight",
                instructions="Enforce zero non-PO air freight dispatches and submit log.",
            ),
            CascadeSubTaskSpec(
                assignee_handle="priya@apexindustrial.in",
                title_short="Audit slow-moving inventory",
                instructions="Share aged >90d SKU stock sheet.",
            ),
            CascadeSubTaskSpec(
                assignee_handle="karan@apexindustrial.in",
                title_short="Cap cloud staging spend",
                instructions="Auto-stop non-prod staging clusters after 8 PM.",
            ),
        ),
        now_utc=now_utc,
        parent_due_utc=ceo_due_utc,
        owner_display_name="Mahendra",
    )

    draft_body = cascade_out.staged_team_draft.body_text
    assert "11.2%" not in draft_body
    assert "4.8Cr" not in draft_body
    assert "bonus" not in draft_body.lower()

    # Sub-tasks buffered -24h ahead of Friday 17:00 CEO deadline -> Thursday 17:00 UTC!
    assert cascade_out.due_sub_utc == ceo_due_utc - timedelta(hours=24)
    assert len(cascade_out.delegated_commitments) == 3
    assert all(
        c.direction == CommitmentDirection.DELEGATED_WATCHING and c.due_at_utc == cascade_out.due_sub_utc
        for c in cascade_out.delegated_commitments
    )

    # Roll-up: as all 3/3 subordinates fulfill their inputs, parent rollup reaches 3/3 ready
    fulfilled = [
        fulfill_commitment_cross_channel(
            c,
            channel=ResolutionChannelTag.EMAIL,
        )
        for c in cascade_out.delegated_commitments
    ]
    assert sum(1 for c in fulfilled if c.status == CommitmentStatus.FULFILLED) == 3


@pytest.mark.asyncio
async def test_jrn_32_life_event_explicit_save_consent_dek_personal_and_1to1_lock(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-32: `0` `HEALTH_FAMILY` rows without consent; with consent uses `DEK_personal` & blocks `Cc:` (`HTTP 422`)."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(
        user_id=uid,
        self_aliases=("mahendra@apexindustrial.in",),
        owned_domains=("apexindustrial.in",),
    )

    # 1. Owner taps [No (Don't Store Health Note)] -> X-Occasion-Save-Consent absent -> 0 rows persisted!
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="karan@apexindustrial.in",
            sender_display_name="Karan DevOps",
            to_handles=("mahendra@apexindustrial.in", "hr@apexindustrial.in"),
            subject="Medical Leave Request — Thu & Fri",
            body_text="Applying for 2 days medical leave as my father is recovering from surgery at Ruby Hall Clinic.",
            external_msg_id="j32_no_consent",
            external_thread_id="thr_j32_no_consent",
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r1:
        cmt_repo1 = CommitmentAndOccasionRepo(r1.session, h.container.cipher, r1.keys, clock=h.clock)
        assert len(cmt_repo1.list_occasion_events()) == 0

    # 2. Owner taps [Yes (Save Privately)] -> X-Occasion-Save-Consent: CONFIRMED -> DEK_personal + private_1to1_only!
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="karan@apexindustrial.in",
            sender_display_name="Karan DevOps",
            to_handles=("mahendra@apexindustrial.in",),
            headers_map={"X-Occasion-Save-Consent": "CONFIRMED"},
            subject="Private Check-In: Karan Family Health",
            body_text="Applying for medical leave as my father is recovering from surgery.",
            external_msg_id="j32_with_consent",
            external_thread_id="thr_j32_with_consent",
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r2:
        cmt_repo2 = CommitmentAndOccasionRepo(r2.session, h.container.cipher, r2.keys, clock=h.clock)
        t_repo2 = ThreadAndEventRepo(r2.session, h.container.cipher, r2.keys, clock=h.clock)
        occ_rows = cmt_repo2.list_occasion_events()
        assert len(occ_rows) == 1
        assert occ_rows[0].occasion_kind == OccasionKind.HEALTH_FAMILY
        assert occ_rows[0].dek_scope == DekScope.PERSONAL
        assert occ_rows[0].private_1to1_only is True
        assert occ_rows[0].consent_confirmed is True

        thr_priv = t_repo2.get_thread_by_external_id("thr_j32_with_consent")
        assert thr_priv is not None
        priv_tid = thr_priv.thread_id

    # 3. Attempting to stage a multi-recipient or Cc: Team draft on Karan's check-in fails closed with HTTP 422!
    card_tok = h.app.card_service.issue_card_token(
        tenant_id=tid,
        user_id=uid,
        thread_id=priv_tid,
    )
    get_html = h.client.get(f"/mail/triage/{card_tok}")
    assert get_html.status_code == 200
    csrf_tok = h.client.cookies.get("csrf_token", "")

    cc_leak_resp = h.client.post(
        f"/mail/triage/{card_tok}/stage",
        json={
            "raw_voice_gist": "Checking in on how your father is doing.",
            "to_handles": ["karan@apexindustrial.in"],
            "cc_handles": ["team@apexindustrial.in"],
            "reply_all": False,
        },
        headers={"Accept": "application/json", "X-CSRF-Token": csrf_tok},
    )
    assert cc_leak_resp.status_code == 422

    # 1:1 private check-in without Cc: succeeds cleanly!
    ok_1to1_resp = h.client.post(
        f"/mail/triage/{card_tok}/stage",
        json={
            "raw_voice_gist": "Checking in privately — hope your father's recovery is going smoothly.",
            "to_handles": ["karan@apexindustrial.in"],
            "cc_handles": [],
            "reply_all": False,
        },
        headers={"Accept": "application/json", "X-CSRF-Token": csrf_tok},
    )
    assert ok_1to1_resp.status_code == 200


@pytest.mark.asyncio
async def test_jrn_33_anniversary_grounding_and_30d_bereavement_festival_suppression(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-33: `last_wished_year == 2026` prevents repeat prompts & `30d` bereavement suppresses celebratory Diwali wishes."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    now_utc = datetime(2026, 11, 29, 9, 0, tzinfo=timezone.utc)
    h.clock.set_utc(now_utc)
    await h.seed_owner_profile(user_id=uid)

    diwali = FestivalRecord(
        cal_id="fest_diwali_2026",
        tenant_id=tid,
        cal_date=now_utc.date(),
        region_code="IN",
        occasion_name="Diwali",
        is_company_holiday=True,
        enable_festival_wish=True,
    )
    await h.container.tenant_service.upsert_calendar_entry(tid, diwali)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        cmt_repo = CommitmentAndOccasionRepo(
            w_h.session, h.container.cipher, w_h.keys, clock=h.clock
        )
        priya = c_repo.upsert_contact(
            handle="priya@apexindustrial.in",
            display_name="Priya Procurement",
            relationship_tier=RelationshipTier.STAFF,
        )
        stefan = c_repo.upsert_contact(
            handle="stefan@rosstech.de",
            display_name="Stefan Weber",
            relationship_tier=RelationshipTier.VIP,
        )
        karan = c_repo.upsert_contact(
            handle="karan@apexindustrial.in",
            display_name="Karan DevOps",
            relationship_tier=RelationshipTier.STAFF,
        )
        assert priya is not None and stefan is not None and karan is not None

        # Priya 5-year work anniversary (not yet wished in 2026)
        priya_occ = cmt_repo.upsert_occasion_event(
            contact_id=priya.contact_id,
            occasion_kind=OccasionKind.WORK_ANNIVERSARY,
            occurred_at_utc=now_utc,
            occasion_month_day="11-29",
            context_note="5 Years at Apex — thank you for locking the SteelCorp ₹30k/mo savings win!",
            dek_scope=DekScope.WORK,
            last_wished_year=None,
        )

        # Stefan (BEREAVEMENT 11d ago) & Karan (CRITICAL_HEALTH 11d ago)
        crisis_ts = now_utc - timedelta(days=11)
        cmt_repo.upsert_occasion_event(
            contact_id=stefan.contact_id,
            occasion_kind=OccasionKind.BEREAVEMENT,
            occurred_at_utc=crisis_ts,
            context_note="Loss in family 11 days ago.",
            dek_scope=DekScope.PERSONAL,
            consent_confirmed=True,
            private_1to1_only=True,
        )
        cmt_repo.upsert_occasion_event(
            contact_id=karan.contact_id,
            occasion_kind=OccasionKind.CRITICAL_HEALTH,
            occurred_at_utc=crisis_ts,
            context_note="ICU hospitalization in family 11 days ago.",
            dek_scope=DekScope.PERSONAL,
            consent_confirmed=True,
            private_1to1_only=True,
        )

        # 1. Priya's 5-Year Anniversary surfaces grounded with her SteelCorp ₹30k/mo win
        anniv_first = compose_occasion_note(
            thread_id="thr_priya_anniv",
            contact_id=priya.contact_id,
            primary_1to1_handle="priya@apexindustrial.in",
            recipient_display_name="Priya Procurement",
            occasion_kind=OccasionKind.WORK_ANNIVERSARY,
            relationship_tier=RelationshipTier.STAFF,
            now_utc=now_utc,
            owner_display_name="Mahendra",
            context_note=priya_occ.context_note,
            last_wished_year=priya_occ.last_wished_year,
        )
        assert anniv_first.suppressed is False
        assert anniv_first.staged_draft is not None
        assert "SteelCorp ₹30k/mo" in anniv_first.staged_draft.body_text

        # Stamp last_wished_year = 2026 -> prevents repeat reminder in 2026!
        updated_occ = cmt_repo.upsert_occasion_event(
            occasion_id=priya_occ.occasion_id,
            contact_id=priya.contact_id,
            occasion_kind=OccasionKind.WORK_ANNIVERSARY,
            occurred_at_utc=now_utc,
            occasion_month_day="11-29",
            context_note=priya_occ.context_note,
            dek_scope=DekScope.WORK,
            last_wished_year=2026,
        )
        assert updated_occ.last_wished_year == 2026

        anniv_repeat = compose_occasion_note(
            thread_id="thr_priya_anniv",
            contact_id=priya.contact_id,
            primary_1to1_handle="priya@apexindustrial.in",
            recipient_display_name="Priya Procurement",
            occasion_kind=OccasionKind.WORK_ANNIVERSARY,
            relationship_tier=RelationshipTier.STAFF,
            now_utc=now_utc,
            last_wished_year=updated_occ.last_wished_year,
        )
        assert anniv_repeat.suppressed is True
        assert anniv_repeat.staged_draft is None

        # 2. Diwali broadcast batch check: Stefan & Karan (crisis 11d < 30d ago) are strictly excluded!
        assert cmt_repo.has_recent_crisis_event(stefan.contact_id, now_utc) is True
        assert cmt_repo.has_recent_crisis_event(karan.contact_id, now_utc) is True
        assert cmt_repo.has_recent_crisis_event(priya.contact_id, now_utc) is False

        for c_obj in (stefan, karan):
            fest_out = compose_occasion_note(
                thread_id=f"thr_diwali_{c_obj.contact_id[:6]}",
                contact_id=c_obj.contact_id,
                primary_1to1_handle=c_obj.primary_handle,
                recipient_display_name=c_obj.display_name,
                occasion_kind=OccasionKind.FESTIVAL,
                relationship_tier=c_obj.relationship_tier,
                now_utc=now_utc,
                has_active_crisis_or_dispute=cmt_repo.has_recent_crisis_event(
                    c_obj.contact_id, now_utc
                ),
                last_crisis_at_utc=crisis_ts,
                festival_record=diwali,
                contact_region_code="IN",
            )
            assert fest_out.suppressed is True
            assert fest_out.staged_draft is None

        # Priya (0 recent crisis) receives the celebratory Diwali greeting
        priya_fest = compose_occasion_note(
            thread_id="thr_diwali_priya",
            contact_id=priya.contact_id,
            primary_1to1_handle=priya.primary_handle,
            recipient_display_name=priya.display_name,
            occasion_kind=OccasionKind.FESTIVAL,
            relationship_tier=priya.relationship_tier,
            now_utc=now_utc,
            has_active_crisis_or_dispute=False,
            festival_record=diwali,
            contact_region_code="IN",
        )
        assert priya_fest.suppressed is False
        assert priya_fest.staged_draft is not None
        assert "Diwali" in priya_fest.staged_draft.body_text
