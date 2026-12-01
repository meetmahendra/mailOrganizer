# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""End-to-End Journeys — Module 02: Dedup, Corroboration & Event Chains (`JRN-10`..`JRN-16`).

Covers 100% of `e2e_journeys/02_dedup_corroboration_and_event_chains_v1.2.md`:
- `JRN-10`: Cross-channel corroboration (`indep_corroboration_count == 3`), `Fwd:` root-claim-hash
  `FORWARDED_COPY` (`+0` false boost), `1` consolidated card, & `>24h` ID-less repeat shipment
  `AMBIGUOUS_DUPLICATE_OR_NEW`.
- `JRN-11`: `ADDITIVE_EXTENSION` preserving prior `COMMITTED` loops, adding `loop_3`, & staging
  redacted `O1` ask for QA Lead (`0` WA before tap, `"180k"` stripped).
- `JRN-12`: Sponsor revocation confirmation checklist (`PENDING_REVOCATION_CONFIRM` -> `CANCELLED`,
  pausing chasers) vs unverified third-party `UNVERIFIED_THIRD_PARTY_REVOCATION`.
- `JRN-13`: `REVOKES_AND_SPAWNS_SUCCESSOR` (`S1 -> S2`), partial task survival (`loop_pickup` `CANCELLED`,
  `loop_certs` `COMMITTED` re-parented to `S2`), & `S1 -> SUPERSEDED_BY_CHAIN`.
- `JRN-14`: 3-hop lineage chain (`S1 -> S2 -> S3`), `traverse_lineage_chain == [S1, S2, S3]`, & `DQ5`
  safety clamp blocking grandparent `100 units` / `₹12L` leak.
- `JRN-15`: `PARAMETER_REVISION` (`QTY` `500 -> 650`) closing `valid_until_utc` on `500` while keeping
  `DELIVERY_DATE == '2026-12-05'` and `S1.status == ACTIVE`.
- `JRN-16`: `SPLIT_FROM` spawning sibling `S2` (AMC legal redlines) whose `ACTION_QUEUE` card remains
  `ACTIVE` when `S1` resolves.
"""

from __future__ import annotations

from datetime import timedelta

import pytest

from mail_organizer_v1.cognition.llm_schema_adapter import (
    ExtractedCommitmentAtom,
    ExtractedFactAtom,
    StaffTaskSpec,
    Sys2GapAndRedactorSchema,
    Sys2SituationStanceSchema,
)
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    CommitmentDirection,
    CommitmentStatus,
    DeadlineType,
    DekScope,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EpistemicMode,
    EpistemicStatus,
    FactVolatility,
    LineageRelationType,
    Polarity,
    RecipientAction,
    RecipientRole,
    RelationshipTier,
    SituationMutationType,
    SituationStatus,
    StaffChaseChannel,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import StagedDraftDto
from mail_organizer_v1.drafting.safety_verifier import verify_outbound_draft_safety
from mail_organizer_v1.storage.repositories import (
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    ProjectAndSituationRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
)
from tests.journeys.conftest import JourneyHarness


@pytest.mark.asyncio
async def test_jrn_10_corroboration_fwd_root_hash_and_repeat_shipment_guard(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-10: 3-channel corroboration (`count == 3`), `Fwd:` `FORWARDED_COPY` (`+0`), `1` card & `AMBIGUOUS_DUPLICATE_OR_NEW`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    sit_holder: dict[str, str] = {}

    def _corrob_sit_rule(_ctx: str, untrusted: str) -> Sys2SituationStanceSchema | None:
        low = untrusted.lower()
        if "mscu-8849201" in low and "sit_id" in sit_holder:
            return Sys2SituationStanceSchema(
                matched_situation_id=sit_holder["sit_id"],
                mutation_type=SituationMutationType.CORROBORATES_EXISTING,
                epistemic_mode=EpistemicMode.MERE_INFORMATION,
            )
        if "mscu-8849201" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.QUESTION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="container_hold",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        rev_current_value="MSCU-8849201 held at Nhava Sheva",
                        evidence_quote_span="Container MSCU-8849201 held at Nhava Sheva customs",
                    ),
                ),
            )
        if "200 bags cement" in low and "ambig_check" in sit_holder:
            return Sys2SituationStanceSchema(
                matched_situation_id=sit_holder.get("cement_sit_id"),
                mutation_type=SituationMutationType.AMBIGUOUS_DUPLICATE_OR_NEW,
                epistemic_mode=EpistemicMode.OPINION_PROPOSAL,
            )
        return None

    h.inference.sys2_situation_rules.append(_corrob_sit_rule)

    # 1. Source 1: CHA Email (creates situation with count=1 in ACTION_QUEUE)
    e1 = h.make_email_envelope(
        sender_handle="cha@nhavasheva-customs.in",
        subject="Alert: Container MSCU-8849201 Customs Hold",
        body_text="Container MSCU-8849201 held at Nhava Sheva customs; please approve duty challan?",
        external_msg_id="msg_j10_1",
        external_thread_id="thr_j10_cha",
        user_id=uid,
    )
    r1 = await h.container.enrichment_worker.process_omnichannel_envelope(e1)
    assert r1["ui_zone"] == UiZone.ACTION_QUEUE.value

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        thr_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        t1 = thr_repo.get_thread_by_id(r1["thread_id"])
        assert t1 is not None and t1.situation_id is not None
        sit_holder["sit_id"] = t1.situation_id

    # 2. Source 2 (Transporter WhatsApp) & Source 3 (Port Clerk Call) -> count becomes 3, only 1 ACTION_QUEUE card!
    w2 = h.make_whatsapp_envelope(
        sender_phone="+919820055501",
        sender_display_name="Shree Transport",
        body_text="Sir Container MSCU-8849201 held at Nhava Sheva customs gate.",
        user_id=uid,
    )
    c3 = h.make_transcript_envelope(
        channel=ChannelKind.VOICE_CALL,
        sender_handle="+912227240011",
        sender_display_name="Port Clerk",
        subject="Nhava Sheva Call",
        body_text="Calling to inform Container MSCU-8849201 held at Nhava Sheva customs.",
        user_id=uid,
    )
    r2 = await h.container.enrichment_worker.process_omnichannel_envelope(w2)
    r3 = await h.container.enrichment_worker.process_omnichannel_envelope(c3)
    assert r2["ui_zone"] == UiZone.BRIEFING_WAITING.value
    assert r3["ui_zone"] == UiZone.BRIEFING_WAITING.value

    # 3. Teammate Priya forwards the original CHA email ("FYI\n---------- Forwarded message ----------") -> +0 boost!
    fwd_env = h.make_email_envelope(
        sender_handle="priya@apexindustrial.in",
        sender_display_name="Priya Nair",
        subject="Fwd: Alert: Container MSCU-8849201 Customs Hold",
        body_text=(
            "FYI\n\n"
            "---------- Forwarded message ----------\n"
            "From: CHA <cha@nhavasheva-customs.in>\n"
            "Date: Tue, 24 Nov 2026 09:30:00 +0530\n"
            "Subject: Alert: Container MSCU-8849201 Customs Hold\n\n"
            "Container MSCU-8849201 held at Nhava Sheva customs; please approve duty challan?"
        ),
        external_msg_id="msg_j10_fwd",
        external_thread_id="thr_j10_priya_fwd",
        user_id=uid,
    )
    r_fwd = await h.container.enrichment_worker.process_omnichannel_envelope(fwd_env)
    assert r_fwd["ui_zone"] == UiZone.BRIEFING_WAITING.value

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        proj_repo = ProjectAndSituationRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        thr_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        sit = proj_repo.get_situation(sit_holder["sit_id"])
        assert sit is not None
        assert sit.indep_corroboration_count == 3
        assert set(sit.sources_badge) >= {"EMAIL", "WHATSAPP", "VOICE_CALL"}
        aq_threads = thr_repo.list_threads_by_zone(UiZone.ACTION_QUEUE)
        assert len(aq_threads) == 1

    # 4. >24h later (30 Nov): ID-less repeat shipment "200 bags cement dispatched" -> AMBIGUOUS_DUPLICATE_OR_NEW
    cement_1 = h.make_email_envelope(
        sender_handle="yard@panvelcement.in",
        subject="Cement Dispatch Notice",
        body_text="200 bags cement dispatched from Panvel yard.",
        user_id=uid,
    )
    rc1 = await h.container.enrichment_worker.process_omnichannel_envelope(cement_1)
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        thr_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        tc1 = thr_repo.get_thread_by_id(rc1["thread_id"])
        assert tc1 is not None and tc1.situation_id is not None
        sit_holder["cement_sit_id"] = tc1.situation_id
        sit_holder["ambig_check"] = "1"

    h.advance_time(days=6)
    cement_2 = h.make_email_envelope(
        sender_handle="yard@panvelcement.in",
        subject="Cement Dispatch Notice",
        body_text="200 bags cement dispatched from Panvel yard.",
        user_id=uid,
    )
    rc2 = await h.container.enrichment_worker.process_omnichannel_envelope(cement_2)
    assert rc2["ui_zone"] == UiZone.ACTION_QUEUE.value
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        proj_repo = ProjectAndSituationRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        c_sit = proj_repo.get_situation(sit_holder["cement_sit_id"])
        assert c_sit is not None
        assert c_sit.status == SituationStatus.AMBIGUOUS_DUPLICATE_OR_NEW


@pytest.mark.asyncio
async def test_jrn_11_additive_scope_extension_preserves_prior_loops_and_gates_ask(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-11: `ADDITIVE_EXTENSION` keeps `loop_1` & `loop_2` `COMMITTED`, adds `loop_3`, & strips `'180k'` from QA ask."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as handle:
        c_repo = ContactAndIdentityRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        c_repo.upsert_contact(
            handle="+919820077700",
            display_name="QA Lead Vikram",
            relationship_tier=RelationshipTier.STAFF,
        )

    def _j11_sit(_ctx: str, untrusted: str) -> Sys2SituationStanceSchema | None:
        if "initial dec 4 audit" in untrusted.lower():
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_commitments=(
                    ExtractedCommitmentAtom(
                        direction=CommitmentDirection.OWED_BY_ME,
                        title_short="Prepare calibration certs",
                        evidence_quote="calibration certs for Dec 4 audit",
                    ),
                    ExtractedCommitmentAtom(
                        direction=CommitmentDirection.OWED_BY_ME,
                        title_short="Compile safety logs",
                        evidence_quote="safety logs for Dec 4 audit",
                    ),
                ),
            )
        if "welding bay #3" in untrusted.lower():
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.ADDITIVE_EXTENSION,
                epistemic_mode=EpistemicMode.QUESTION,
                extracted_commitments=(
                    ExtractedCommitmentAtom(
                        direction=CommitmentDirection.OWED_BY_ME,
                        title_short="Stage Welding Bay #3 UT test",
                        evidence_quote="add Welding Bay #3 ultrasonic test",
                    ),
                ),
            )
        return None

    def _j11_gap(_ctx: str, untrusted: str) -> Sys2GapAndRedactorSchema | None:
        if "welding bay #3" in untrusted.lower():
            return Sys2GapAndRedactorSchema(
                sender_asks=("Can Welding Bay #3 ultrasonic test be added to Dec 4 audit?",),
                staff_asks=(
                    StaffTaskSpec(
                        delegate_contact_id="+919820077700",
                        delivery_channel=StaffChaseChannel.WHATSAPP,
                        raw_question_1line="Is Welding Bay #3 UT rig ready for Dec 4 audit (₹180k PO)?",
                        forbidden_terms=("₹180k", "180k", "1,80,000"),
                    ),
                ),
            )
        return None

    h.inference.sys2_situation_rules.append(_j11_sit)
    h.inference.sys2_gap_rules.append(_j11_gap)

    m1 = h.make_email_envelope(
        sender_handle="auditor@tuv-india.example",
        subject="Dec 4 Plant Audit Scope (₹180k Retainer)",
        body_text="Initial Dec 4 audit: please prepare calibration certs and safety logs?",
        external_thread_id="thr_dec4_audit",
        user_id=uid,
    )
    r1 = await h.container.enrichment_worker.process_omnichannel_envelope(m1)

    m2 = h.make_email_envelope(
        sender_handle="auditor@tuv-india.example",
        subject="Re: Dec 4 Plant Audit Scope (₹180k Retainer)",
        body_text="Under our ₹180k retainer, please also add Welding Bay #3 ultrasonic test on Dec 4?",
        external_thread_id="thr_dec4_audit",
        user_id=uid,
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(m2)

    # 0 WA sent before Owner tap
    assert len(h.whatsapp_port.sent_messages) == 0

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        cm_repo = CommitmentAndOccasionRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        d_repo = DraftAndChaseRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        cmts = cm_repo.list_commitments_by_filter(thread_id=r1["thread_id"])
        assert len(cmts) == 3
        assert all(c.status == CommitmentStatus.COMMITTED for c in cmts)

        from sqlalchemy import select
        from mail_organizer_v1.storage.vault_models import StaffChaseModel

        chase_rows = handle.session.scalars(
            select(StaffChaseModel).where(StaffChaseModel.thread_id == r1["thread_id"])
        ).all()
        assert len(chase_rows) == 1
        decoded = d_repo._decode_chase(chase_rows[0], DekScope.WORK)
        assert "180k" not in decoded.redacted_question.lower()


@pytest.mark.asyncio
async def test_jrn_12_revocation_requires_confirmation_and_checks_sponsor_authority(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-12: Unauthorized 3rd-party `UNVERIFIED_THIRD_PARTY_REVOCATION` leaves loops intact; sponsor revocation pauses & cancels on confirm."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    sit_ref: dict[str, str] = {}

    def _j12_sit(_ctx: str, untrusted: str) -> Sys2SituationStanceSchema | None:
        low = untrusted.lower()
        if "confirm crane booking" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_commitments=(
                    ExtractedCommitmentAtom(
                        direction=CommitmentDirection.OWED_TO_ME,
                        title_short="Deliver 50T crane to Chakan",
                        due_offset_workdays=1,
                        evidence_quote="Confirm crane booking for Chakan site",
                    ),
                ),
            )
        if "cancel crane" in low:
            return Sys2SituationStanceSchema(
                matched_situation_id=sit_ref.get("id"),
                mutation_type=SituationMutationType.REVOKES_TERMINATES,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
            )
        return None

    h.inference.sys2_situation_rules.append(_j12_sit)

    # Seed initial active crane commitment
    e_init = h.make_email_envelope(
        sender_handle="rajesh@tataprojects.com",
        subject="Chakan 50T Crane Mobilization",
        body_text="Please confirm crane booking for Chakan site tomorrow?",
        external_thread_id="thr_chakan_crane",
        user_id=uid,
    )
    r_init = await h.container.enrichment_worker.process_omnichannel_envelope(e_init)
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        thr_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        t_obj = thr_repo.get_thread_by_id(r_init["thread_id"])
        assert t_obj is not None and t_obj.situation_id is not None
        sit_ref["id"] = t_obj.situation_id

    # Case B: Unverified 3rd-party broker claims "Cancel crane" -> UNVERIFIED_THIRD_PARTY_REVOCATION, commitment stays COMMITTED!
    e_unauth = h.make_email_envelope(
        sender_handle="random@unverified-broker.co",
        spf_dkim_status="UNVERIFIED_THIRD_PARTY",
        subject="Fwd: Cancel Chakan Crane",
        body_text="Heard they might cancel crane mobilization at Chakan.",
        external_thread_id="thr_broker_rumor",
        user_id=uid,
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(e_unauth)
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        proj_repo = ProjectAndSituationRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        cm_repo = CommitmentAndOccasionRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        sit_b = proj_repo.get_situation(sit_ref["id"])
        assert sit_b is not None
        assert sit_b.status == SituationStatus.UNVERIFIED_THIRD_PARTY_REVOCATION
        cmts_b = cm_repo.list_commitments_by_filter(situation_id=sit_ref["id"])
        assert cmts_b[0].status == CommitmentStatus.COMMITTED

    # Case A: Verified sponsor rajesh@tataprojects.com cancels -> PENDING_REVOCATION_CONFIRM pauses chasers until confirmed!
    e_sponsor = h.make_email_envelope(
        sender_handle="rajesh@tataprojects.com",
        spf_dkim_status="PASS",
        subject="Re: Chakan 50T Crane Mobilization",
        body_text="Please cancel crane mobilization at Chakan due to civil foundation delay.",
        external_thread_id="thr_chakan_crane",
        user_id=uid,
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(e_sponsor)

    h.advance_time(days=3)
    poll_paused = await h.container.poller_daemon.poll_user_once(tid, uid)
    assert poll_paused["chasers_staged"] == 0

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        cm_repo = CommitmentAndOccasionRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        paused_cmts = cm_repo.list_commitments_by_filter(situation_id=sit_ref["id"])
        assert paused_cmts[0].status == CommitmentStatus.PENDING_REVOCATION_CONFIRM
        cmt_id = paused_cmts[0].commitment_id

    conf = await h.container.decision_orchestrator.confirm_revocation_checklist(
        tenant_id=tid,
        user_id=uid,
        thread_id=r_init["thread_id"],
        decisions=[{"commitment_id": cmt_id, "keep_open": False}],
    )
    assert cmt_id in conf["cancelled_commitment_ids"]
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        proj_repo = ProjectAndSituationRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        cm_repo = CommitmentAndOccasionRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        assert cm_repo.get_commitment(cmt_id).status == CommitmentStatus.CANCELLED  # type: ignore[union-attr]
        assert proj_repo.get_situation(sit_ref["id"]).status == SituationStatus.REVOKED  # type: ignore[union-attr]


@pytest.mark.asyncio
async def test_jrn_13_revoke_and_spawn_chain_with_partial_task_survival(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-13: `REVOKES_AND_SPAWNS_SUCCESSOR` links `S1 -> S2`, cancels `loop_pickup`, re-parents `loop_certs` to `S2`, & sets `S1 -> SUPERSEDED_BY_CHAIN`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    s1_holder: dict[str, str] = {}

    def _j13_sit(_ctx: str, untrusted: str) -> Sys2SituationStanceSchema | None:
        low = untrusted.lower()
        if "schedule 4 dec audit" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_commitments=(
                    ExtractedCommitmentAtom(
                        direction=CommitmentDirection.OWED_BY_ME,
                        title_short="Book airport pickup 4 Dec",
                        evidence_quote="airport pickup on 4 Dec",
                    ),
                    ExtractedCommitmentAtom(
                        direction=CommitmentDirection.OWED_BY_ME,
                        title_short="Compile ISO mill test certs",
                        evidence_quote="ISO mill test certs",
                    ),
                ),
            )
        if "reschedule to 19-20 jan" in low:
            return Sys2SituationStanceSchema(
                matched_situation_id=s1_holder["id"],
                mutation_type=SituationMutationType.REVOKES_AND_SPAWNS_SUCCESSOR,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
            )
        return None

    h.inference.sys2_situation_rules.append(_j13_sit)

    e1 = h.make_email_envelope(
        sender_handle="client@german-oem.de",
        subject="4 Dec Plant Audit Visit",
        body_text="Let us schedule 4 Dec audit: please book airport pickup on 4 Dec and compile ISO mill test certs?",
        external_thread_id="thr_s1_dec4",
        user_id=uid,
    )
    r1 = await h.container.enrichment_worker.process_omnichannel_envelope(e1)
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        thr_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        s1_holder["id"] = thr_repo.get_thread_by_id(r1["thread_id"]).situation_id  # type: ignore[assignment,union-attr]

    e2 = h.make_email_envelope(
        sender_handle="client@german-oem.de",
        subject="Cancel 4 Dec Visit — Reschedule to 19-20 Jan",
        body_text="Cancelling 4 Dec visit; let us reschedule to 19-20 Jan for the full audit?",
        external_thread_id="thr_s2_jan19",
        user_id=uid,
    )
    r2 = await h.container.enrichment_worker.process_omnichannel_envelope(e2)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        thr_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        cm_repo = CommitmentAndOccasionRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        s2_id = thr_repo.get_thread_by_id(r2["thread_id"]).situation_id  # type: ignore[union-attr]
        assert s2_id is not None and s2_id != s1_holder["id"]
        s1_cmts = cm_repo.list_commitments_by_filter(situation_id=s1_holder["id"])
        pickup_id = next(c.commitment_id for c in s1_cmts if "pickup" in c.title_short.lower())
        certs_id = next(c.commitment_id for c in s1_cmts if "certs" in c.title_short.lower())

    # Owner cancels airport pickup (4 Dec) and keeps ISO mill certs open (re-parented to S2!)
    conf = await h.container.decision_orchestrator.confirm_revocation_checklist(
        tenant_id=tid,
        user_id=uid,
        thread_id=r2["thread_id"],
        decisions=[
            {"commitment_id": pickup_id, "keep_open": False},
            {"commitment_id": certs_id, "keep_open": True},
        ],
    )
    assert pickup_id in conf["cancelled_commitment_ids"]
    assert certs_id in conf["kept_open_commitment_ids"]

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        proj_repo = ProjectAndSituationRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        cm_repo = CommitmentAndOccasionRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        assert proj_repo.get_situation(s1_holder["id"]).status == SituationStatus.SUPERSEDED_BY_CHAIN  # type: ignore[union-attr]
        assert proj_repo.get_situation(s2_id).status == SituationStatus.ACTIVE  # type: ignore[union-attr]
        assert cm_repo.get_commitment(pickup_id).status == CommitmentStatus.CANCELLED  # type: ignore[union-attr]
        kept_certs = cm_repo.get_commitment(certs_id)
        assert kept_certs is not None
        assert kept_certs.status == CommitmentStatus.COMMITTED
        assert kept_certs.situation_id == s2_id


@pytest.mark.asyncio
async def test_jrn_14_three_hop_lineage_blocks_grandparent_fact_leak(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-14: `S1 -> S2 -> S3` lineage traversal `[S1, S2, S3]` & `DQ5` blocks grandparent `100 units` / `₹12L` leak."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    chain: dict[str, str] = {}

    def _j14_sit(_ctx: str, untrusted: str) -> Sys2SituationStanceSchema | None:
        low = untrusted.lower()
        if "hop1 100 units" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="order_qty_price",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        rev_current_value="100 units at ₹12,00,000",
                        evidence_quote_span="100 units at ₹12,00,000",
                    ),
                ),
            )
        if "hop2 40 units" in low:
            return Sys2SituationStanceSchema(
                matched_situation_id=chain["s1"],
                mutation_type=SituationMutationType.REVOKES_AND_SPAWNS_SUCCESSOR,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="order_qty_price",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        rev_current_value="40 units at ₹5,20,000",
                        evidence_quote_span="40 units at ₹5,20,000",
                    ),
                ),
            )
        if "hop3 15 units" in low:
            return Sys2SituationStanceSchema(
                matched_situation_id=chain["s2"],
                mutation_type=SituationMutationType.REVOKES_AND_SPAWNS_SUCCESSOR,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="order_qty_price",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        rev_current_value="15 units at ₹3,90,000",
                        evidence_quote_span="15 units at ₹3,90,000",
                    ),
                ),
            )
        return None

    h.inference.sys2_situation_rules.append(_j14_sit)

    r1 = await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="buyer@infra.in",
            subject="PO v1: 100 Units",
            body_text="Hop1 100 units at ₹12,00,000.",
            external_thread_id="thr_h1",
            user_id=uid,
        )
    )
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        thr_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        chain["s1"] = thr_repo.get_thread_by_id(r1["thread_id"]).situation_id  # type: ignore[assignment,union-attr]

    r2 = await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="buyer@infra.in",
            subject="PO v2: Replace with 40 Units",
            body_text="Hop2 40 units at ₹5,20,000 replacing PO v1.",
            external_thread_id="thr_h2",
            user_id=uid,
        )
    )
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        thr_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        chain["s2"] = thr_repo.get_thread_by_id(r2["thread_id"]).situation_id  # type: ignore[assignment,union-attr]

    r3 = await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="buyer@infra.in",
            subject="PO v3: Final Pilot 15 Units",
            body_text="Hop3 15 units at ₹3,90,000 replacing PO v2?",
            external_thread_id="thr_h3",
            user_id=uid,
        )
    )
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        thr_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        proj_repo = ProjectAndSituationRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        atom_repo = SemanticAtomAndFactRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)

        s3_id = thr_repo.get_thread_by_id(r3["thread_id"]).situation_id  # type: ignore[union-attr]
        assert s3_id is not None
        walk = proj_repo.traverse_lineage_chain(s3_id)
        assert walk == [chain["s1"], chain["s2"], s3_id]

        s3_atoms = atom_repo.list_situation_hot_atoms(s3_id)
        assert len(s3_atoms) == 1
        assert "15 units" in s3_atoms[0].rev_current_value

    # Verify DQ5 safety verifier clamps/blocks a draft quoting grandparent S1's ₹12,00,000 / 100 units!
    bad_draft = StagedDraftDto(
        draft_id="d_bad_s1",
        thread_id=r3["thread_id"],
        draft_version=1,
        status=DraftStatus.STAGED,
        draft_mode=DraftMode.FULL_PROSE_DRAFT,
        dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
        to_handles=("buyer@infra.in",),
        cc_handles=(),
        subject="Re: PO v3: Final Pilot 15 Units",
        body_text="Dear Buyer, confirming 100 units at ₹12,00,000 per PO v1.",
        voice_gist_pills=(),
        track_changes_html_tokens=(),
        readback_chips=(),
        attached_vault_ids=(),
        mixed_domain_warning=False,
        unshared_cloud_link_warning=False,
        unshared_drive_urls=(),
    )
    safety = await verify_outbound_draft_safety(
        bad_draft,
        tenant_id=tid,
        user_id=uid,
        is_bcc_recipient=False,
        recipient_tier=RelationshipTier.CLIENT,
        target_dek_scope=DekScope.WORK,
        active_atoms=s3_atoms,
        source_grounding_texts=("15 units at ₹3,90,000",),
        enforce_hallucination_clamp=True,
        now_utc=h.clock.now_utc(),
    )
    assert safety.allow_one_tap_approve is False or "12,00,000" not in safety.verified_draft.body_text


@pytest.mark.asyncio
async def test_jrn_15_parameter_revision_keeps_sibling_facts_intact(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-15: `PARAMETER_REVISION` updates `QTY` `500 -> 650` closing `500`, keeping `DELIVERY_DATE == '2026-12-05'` & `ACTIVE`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    def _j15_sit(_ctx: str, untrusted: str) -> Sys2SituationStanceSchema | None:
        low = untrusted.lower()
        if "initial 500 valves" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="QTY",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        rev_current_value="500",
                        evidence_quote_span="500 valves",
                    ),
                    ExtractedFactAtom(
                        entity_slot_key="DELIVERY_DATE",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        rev_current_value="2026-12-05",
                        evidence_quote_span="delivery on 2026-12-05",
                    ),
                ),
            )
        if "revise qty to 650" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.PARAMETER_REVISION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="QTY",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        cnt_baseline_value="500",
                        rev_current_value="650",
                        evidence_quote_span="revise qty to 650",
                    ),
                ),
            )
        return None

    h.inference.sys2_situation_rules.append(_j15_sit)

    r1 = await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="orders@valveclient.in",
            subject="PO #880 Valve Order",
            body_text="Initial 500 valves with delivery on 2026-12-05.",
            external_thread_id="thr_j15",
            user_id=uid,
        )
    )
    h.advance_time(hours=5)
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="orders@valveclient.in",
            subject="Re: PO #880 Valve Order",
            body_text="Please revise qty to 650 valves; delivery date unchanged?",
            external_thread_id="thr_j15",
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        thr_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        proj_repo = ProjectAndSituationRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        atom_repo = SemanticAtomAndFactRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)

        thr = thr_repo.get_thread_by_id(r1["thread_id"])
        assert thr is not None and thr.situation_id is not None
        sit = proj_repo.get_situation(thr.situation_id)
        assert sit is not None and sit.status == SituationStatus.ACTIVE

        qty_facts = atom_repo.list_temporal_facts(situation_id=sit.situation_id, predicate="QTY")
        assert len(qty_facts) == 2
        closed_500 = next(f for f in qty_facts if f.value == "500")
        active_650 = next(f for f in qty_facts if f.value == "650")
        assert closed_500.valid_until_utc is not None
        assert active_650.valid_until_utc is None

        date_facts = atom_repo.list_temporal_facts(
            situation_id=sit.situation_id, predicate="DELIVERY_DATE"
        )
        assert len(date_facts) == 1
        assert date_facts[0].value == "2026-12-05"
        assert date_facts[0].valid_until_utc is None


@pytest.mark.asyncio
async def test_jrn_16_split_situation_independent_closure(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-16: `SPLIT_FROM` spawns sibling `S2` (AMC legal redlines); closing `S1` keeps `S2` `ACTIVE` in `ACTION_QUEUE`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    s1_ref: dict[str, str] = {}

    def _j16_sit(_ctx: str, untrusted: str) -> Sys2SituationStanceSchema | None:
        low = untrusted.lower()
        if "phase-1 pump commissioning" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.QUESTION,
            )
        if "3-year amc legal redlines" in low:
            return Sys2SituationStanceSchema(
                matched_situation_id=s1_ref["id"],
                mutation_type=SituationMutationType.SPLIT_FROM,
                epistemic_mode=EpistemicMode.QUESTION,
            )
        return None

    h.inference.sys2_situation_rules.append(_j16_sit)

    r1 = await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="pm@utilities.in",
            subject="Phase-1 Pump Commissioning Sign-Off",
            body_text="Can we sign off Phase-1 pump commissioning today?",
            external_thread_id="thr_j16_s1",
            user_id=uid,
        )
    )
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        thr_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        s1_ref["id"] = thr_repo.get_thread_by_id(r1["thread_id"]).situation_id  # type: ignore[assignment,union-attr]

    r2 = await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="legal@utilities.in",
            subject="3-Year AMC Legal Redlines (Split from Pump Package)",
            body_text="Separately, please review our 3-year AMC legal redlines on indemnity?",
            external_thread_id="thr_j16_s2",
            user_id=uid,
        )
    )
    assert r2["ui_zone"] == UiZone.ACTION_QUEUE.value

    # Resolve S1 completely -> verify S2 remains ACTIVE in ACTION_QUEUE
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as handle:
        proj_repo = ProjectAndSituationRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        thr_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)

        s1_obj = proj_repo.get_situation(s1_ref["id"])
        assert s1_obj is not None
        proj_repo.create_or_update_situation(
            canonical_title=s1_obj.canonical_title,
            dek_scope=s1_obj.dek_scope,
            status=SituationStatus.RESOLVED,
            situation_id=s1_obj.situation_id,
        )
        t1_obj = thr_repo.get_thread_by_id(r1["thread_id"])
        assert t1_obj is not None
        thr_repo.upsert_thread(
            external_thread_id="thr_j16_s1",
            channel=t1_obj.channel,
            dek_scope=t1_obj.dek_scope,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=t1_obj.recipient_action,
            urgency_tier=t1_obj.urgency_tier,
            subject=t1_obj.subject,
            situation_id=s1_obj.situation_id,
            thread_id=t1_obj.thread_id,
        )

        edges = proj_repo.list_lineage_edges(parent_situation_id=s1_obj.situation_id)
        assert len(edges) == 1
        assert edges[0].relation_type == LineageRelationType.SPLIT_FROM

        t2_obj = thr_repo.get_thread_by_id(r2["thread_id"])
        assert t2_obj is not None and t2_obj.situation_id is not None
        s2_obj = proj_repo.get_situation(t2_obj.situation_id)
        assert s2_obj is not None
        assert s2_obj.status == SituationStatus.ACTIVE
        assert t2_obj.ui_zone == UiZone.ACTION_QUEUE
