# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""End-to-End Journeys — Module 05: Omnichannel Gaps & `1-Tap` Staff Chasing (`JRN-34`..`JRN-40`).

Covers 100% of `e2e_journeys/05_omnichannel_gaps_and_staff_chasing_v1.2.md`:
- `JRN-34`: `DURABLE_CONTRACT` 3-channel synthesis (`DQ6 == 0` clarifying questions) vs expired
  `VOLATILE_LIVE_STATE` (`96h > 8h` TTL) blocking stale stock over-promise & staging `1-Tap` re-verify.
- `JRN-35`: `N-of-M` redacted barrier ask (`"1,450"` stripped), `1/2 -> 2/2` progression, & WhatsApp
  button disambiguation when Ramesh has `2` concurrent open chases.
- `JRN-36`: `60m`-before-cutoff `PollerDaemon` `ESCALATED_TIMEOUT` (`0` unapproved nagging messages).
- `JRN-37`: `JEV-04` `PARTIAL_ACK` (`"Checking bank portal"`) vs `AMOUNT_MISMATCH_HOLD` (`₹4.8L` vs `₹8.4L`).
- `JRN-38`: `O2` unlinked WhatsApp group notice + `O3` owner decision pills (`0` invented yes/no draft).
- `JRN-39`: `MISSING_PROMISED_ATTACHMENT` (`Rev-4`) staging clarification without attaching stale `Rev-3`.
- `JRN-40`: `<100ms` `HTTP 202` WhatsApp `.zip` export upload (`240` msgs + `Soil_Report.pdf`), `0`
  duplicates on re-upload, & `0` plaintext bytes on disk.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import io
import time
import zipfile

import pytest

from mail_organizer_v1.cognition.llm_schema_adapter import (
    ExtractedFactAtom,
    StaffTaskSpec,
    Sys2GapAndRedactorSchema,
    Sys2SituationStanceSchema,
)
from mail_organizer_v1.contracts.envelopes import AttachmentMetaDto
from mail_organizer_v1.contracts.enums import (
    AttachmentSourceKind,
    ChannelKind,
    DekScope,
    EpistemicMode,
    EpistemicStatus,
    FactVolatility,
    GapClass,
    RecipientAction,
    RelationshipTier,
    SenderAmbiguityReason,
    SituationMutationType,
    StaffChaseChannel,
    StaffChaseStatus,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.domain.bitemporal_facts import (
    BitemporalFactRecord,
    is_volatile_fact_expired,
    reconcile_bitemporal_ledger,
)
from mail_organizer_v1.domain.gap_one_tap_chase import (
    classify_sender_ambiguity,
    route_information_gap,
)
from mail_organizer_v1.storage.ram_search_index import RamHybridSearchIndex
from mail_organizer_v1.storage.repositories import (
    AttachmentAndExtLinkRepo,
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
)
from mail_organizer_v1.surfaces.whatsapp_surface import generate_wa_export_upload_token
from tests.journeys.conftest import JourneyHarness


@pytest.mark.asyncio
async def test_jrn_34_durable_zero_ask_vs_volatile_ttl_reverify_guard(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-34: Durable 3-channel facts resolve with `DQ6 == 0` asks; `96h > 8h` volatile stock stages re-verify."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_nov28 = datetime(2026, 11, 28, 10, 30, tzinfo=timezone.utc)
    h.clock.set_utc(t_nov28)
    await h.seed_owner_profile(user_id=uid)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        c_repo.upsert_contact(
            handle="+919811100001",
            display_name="Ramesh Inventory",
            relationship_tier=RelationshipTier.STAFF,
        )

    def _seed_sit_rule(_ctx: str, body: str) -> Sys2SituationStanceSchema | None:
        if "4,40,000" in body:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="infrabuild_unit_price",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        volatility_class=FactVolatility.DURABLE_CONTRACT,
                        rev_current_value="₹4,40,000 (30% advance)",
                        evidence_quote_span="Unit price ₹4,40,000 with 30% advance",
                    ),
                ),
            )
        if "18 working days" in body:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="infrabuild_lead_time",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        volatility_class=FactVolatility.DURABLE_CONTRACT,
                        rev_current_value="18 working days",
                        evidence_quote_span="Lead time confirmed at 18 working days",
                    ),
                ),
            )
        if "ip65 included" in body.lower():
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="infrabuild_enclosure_spec",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        volatility_class=FactVolatility.DURABLE_CONTRACT,
                        rev_current_value="IP65 included",
                        evidence_quote_span="IP65 included in base unit scope",
                    ),
                ),
            )
        if "38 spare gaskets" in body.lower() and "packed" in body.lower():
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="spare_gaskets_ready_stock",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        volatility_class=FactVolatility.VOLATILE_LIVE_STATE,
                        freshness_ttl_hours=8,
                        rev_current_value="38 units",
                        evidence_quote_span="38 spare gaskets packed in bay",
                    ),
                ),
            )
        return None

    def _gap_rule(ctx: str, body: str) -> Sys2GapAndRedactorSchema | None:
        if "confirm (1) unit rate" in body.lower():
            # Durable 3-channel facts are present in RRF / Vault -> DQ6 = 0 staff/clarifying asks!
            return Sys2GapAndRedactorSchema(
                sender_asks=(),
                resolved_answers=(
                    "Unit price ₹4,40,000 with 30% advance",
                    "Lead time 18 working days",
                    "IP65 enclosure included",
                ),
                staff_asks=(),
            )
        if "38 spare gaskets in ready stock today" in body.lower():
            return Sys2GapAndRedactorSchema(
                sender_asks=("Confirm live spare gasket stock count today",),
                staff_asks=(
                    StaffTaskSpec(
                        delegate_contact_id="+919811100001",
                        delivery_channel=StaffChaseChannel.WHATSAPP,
                        raw_question_1line="How many spare gaskets are in ready stock right now?",
                        forbidden_terms=("₹4,40,000",),
                    ),
                ),
            )
        return None

    h.inference.sys2_situation_rules.append(_seed_sit_rule)
    h.inference.sys2_gap_rules.append(_gap_rule)

    # Seed 3 durable facts across Call (24 Nov), WhatsApp (26 Nov), Meeting (27 Nov) + 1 volatile fact (24 Nov, 96h old)
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_transcript_envelope(
            body_text="Unit price ₹4,40,000 with 30% advance locked with InfraBuild.",
            channel=ChannelKind.VOICE_CALL,
            sender_handle="po-desk@infrabuild.in",
            subject="24 Nov Call: InfraBuild Pricing",
            external_msg_id="j34_call_nov24",
            occurred_at_utc=t_nov28 - timedelta(days=4),
            user_id=uid,
        )
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_whatsapp_envelope(
            sender_phone="+919822200111",
            body_text="Lead time confirmed at 18 working days from advance receipt.",
            external_msg_id="j34_wa_nov26",
            occurred_at_utc=t_nov28 - timedelta(days=2),
            user_id=uid,
        )
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_transcript_envelope(
            body_text="Engineering confirmed IP65 included in base unit scope.",
            channel=ChannelKind.MEETING_AUDIO,
            sender_handle="eng@infrabuild.in",
            subject="27 Nov Meeting: Enclosure Spec",
            external_msg_id="j34_mtg_nov27",
            occurred_at_utc=t_nov28 - timedelta(days=1),
            user_id=uid,
        )
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_whatsapp_envelope(
            sender_phone="+919811100001",
            body_text="38 spare gaskets packed in bay.",
            external_msg_id="j34_wa_stock_nov24",
            occurred_at_utc=t_nov28 - timedelta(days=4),
            user_id=uid,
        )
    )

    # Path 1: Durable 3-Channel Synthesis -> DQ6 == 0 clarifying/staff questions, READY_TO_SEND!
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="po-desk@infrabuild.in",
            sender_display_name="InfraBuild Procurement",
            to_handles=("mahendra@apexindustrial.in",),
            subject="PO Confirmation: Rate, Lead Time & IP65",
            body_text="Please confirm (1) unit rate, (2) advance % & lead time, and (3) IP65 inclusion.",
            external_msg_id="j34_durable_ask",
            external_thread_id="thr_j34_durable",
            occurred_at_utc=t_nov28,
            user_id=uid,
        )
    )

    # Path 2: Expired VOLATILE_LIVE_STATE (96h > 8h TTL) -> blocks stale "38 units" auto-promise & stages 1-Tap Re-Verify!
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="po-desk@infrabuild.in",
            sender_display_name="InfraBuild Procurement",
            to_handles=("mahendra@apexindustrial.in",),
            subject="Urgent: Spare Gaskets Ready Stock?",
            body_text="Do you still have those 38 spare gaskets in ready stock today?",
            external_msg_id="j34_volatile_ask",
            external_thread_id="thr_j34_volatile",
            occurred_at_utc=t_nov28,
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
        t_repo = ThreadAndEventRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        d_repo = DraftAndChaseRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        a_repo = SemanticAtomAndFactRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)

        dur_thr = t_repo.get_thread_by_external_id("thr_j34_durable")
        assert dur_thr is not None
        assert dur_thr.workflow_state == ThreadWorkflowState.READY_TO_SEND
        assert len(d_repo.find_open_chase_by_thread_or_handle(thread_id=dur_thr.thread_id)) == 0

        # Verify bi-temporal volatility split directly on persisted atoms
        stock_atoms = a_repo.get_active_atoms_for_slot("spare_gaskets_ready_stock")
        price_atoms = a_repo.get_active_atoms_for_slot("infrabuild_unit_price")
        assert len(stock_atoms) == 1 and len(price_atoms) == 1
        assert is_volatile_fact_expired(
            price_atoms[0].volatility_class, price_atoms[0].valid_from_utc, t_nov28
        ) is False
        assert is_volatile_fact_expired(
            stock_atoms[0].volatility_class,
            stock_atoms[0].valid_from_utc,
            t_nov28,
            freshness_ttl_hours=8,
        ) is True

        rec_ledger = reconcile_bitemporal_ledger(
            (
                BitemporalFactRecord.from_semantic_atom(price_atoms[0]),
                BitemporalFactRecord.from_semantic_atom(stock_atoms[0]),
            ),
            now_utc=t_nov28,
        )
        assert rec_ledger.truth_by_slot["infrabuild_unit_price"].is_stale_volatile is False
        assert rec_ledger.truth_by_slot["spare_gaskets_ready_stock"].is_stale_volatile is True

        vol_thr = t_repo.get_thread_by_external_id("thr_j34_volatile")
        assert vol_thr is not None
        assert vol_thr.workflow_state == ThreadWorkflowState.AWAITING_INTERNAL_INPUT
        vol_chases = d_repo.find_open_chase_by_thread_or_handle(thread_id=vol_thr.thread_id)
        assert len(vol_chases) == 1
        assert vol_chases[0].status == StaffChaseStatus.STAGED_AWAITING_TAP


@pytest.mark.asyncio
async def test_jrn_35_redacted_barrier_ask_and_concurrent_chase_disambiguation(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-35: `N-of-M` barrier strips `"1,450"`, tracks `1/2 -> 2/2`, & sends WA quick-reply disambiguation buttons."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        ramesh_c = c_repo.upsert_contact(
            handle="+919811100001",
            display_name="Ramesh Dispatch",
            relationship_tier=RelationshipTier.STAFF,
        )
        meera_c = c_repo.upsert_contact(
            handle="+919811100009",
            display_name="Meera Accounts",
            relationship_tier=RelationshipTier.STAFF,
        )
        assert ramesh_c is not None and meera_c is not None
        ramesh_cid = ramesh_c.contact_id

    def _compound_gap_rule(_ctx: str, body: str) -> Sys2GapAndRedactorSchema | None:
        if "1,450" in body or "gs-19" in body.lower():
            return Sys2GapAndRedactorSchema(
                sender_asks=(
                    "Did ₹3.2L advance NEFT reflect?",
                    "How many GS-19 Gear-Shafts ready for tomorrow morning pickup?",
                ),
                staff_asks=(
                    StaffTaskSpec(
                        delegate_contact_id="+919811100009",
                        delivery_channel=StaffChaseChannel.WHATSAPP,
                        raw_question_1line="Did ₹3.2L NEFT from Maharashtra Metals reflect under ₹1,450/unit order?",
                        forbidden_terms=("₹1,450/unit", "1,450"),
                    ),
                    StaffTaskSpec(
                        delegate_contact_id="+919811100001",
                        delivery_channel=StaffChaseChannel.WHATSAPP,
                        raw_question_1line="How many GS-19 Gear-Shafts ready for morning pickup (rate ₹1,450/unit)?",
                        forbidden_terms=("₹1,450/unit", "1,450"),
                    ),
                ),
            )
        return None

    h.inference.sys2_gap_rules.append(_compound_gap_rule)

    # 1. Compound client email arrives
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="vikram@maharashtrametals.co.in",
            sender_display_name="Vikram Maharashtra Metals",
            to_handles=("mahendra@apexindustrial.in",),
            subject="Order GS-19 — Advance NEFT & Morning Pickup",
            body_text=(
                "Under our confidential ₹1,450/unit rate, please confirm: "
                "(1) did our ₹3.2L advance NEFT reflect, and "
                "(2) how many finished Gear-Shafts (GS-19) can we pick up tomorrow morning?"
            ),
            external_msg_id="j35_compound_in",
            external_thread_id="thr_j35_gs19",
            user_id=uid,
        )
    )
    assert len(h.whatsapp_port.sent_messages) == 0

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r1:
        t_repo = ThreadAndEventRepo(r1.session, h.container.cipher, r1.keys, clock=h.clock)
        thr_gs19 = t_repo.get_thread_by_external_id("thr_j35_gs19")
        assert thr_gs19 is not None
        gs19_tid = thr_gs19.thread_id

    # 2. Owner taps [1-Tap Ask Both] -> 2 WA messages sent with 0% leak of "1,450"
    disp = await h.container.decision_orchestrator.dispatch_one_tap_ask(
        tenant_id=tid, user_id=uid, thread_id=gs19_tid
    )
    assert len(disp["dispatched_chases"]) == 2
    assert len(h.whatsapp_port.sent_messages) == 2
    for sent in h.whatsapp_port.sent_messages:
        assert "1,450" not in sent["text"]

    # 3. Meera answers -> 1/2 barrier (barrier_complete == False, stays AWAITING_INTERNAL_INPUT)
    meera_ans = await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_whatsapp_envelope(
            sender_phone="+919811100009",
            sender_display_name="Meera Accounts",
            body_text="Yes Sir, ₹3.2L credited at 10:45 AM.",
            external_msg_id="j35_meera_wa",
            user_id=uid,
        )
    )
    assert meera_ans["correlated_o1_chase"] is True
    assert meera_ans["barrier_complete"] is False
    assert meera_ans["workflow_state"] == ThreadWorkflowState.AWAITING_INTERNAL_INPUT.value

    # 4. Seed a second concurrent open chase for Ramesh (Pump-Z castings) so Ramesh has 2 open chases
    from mail_organizer_v1.domain.gap_one_tap_chase import build_redacted_staff_ask_spec

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w2:
        t_repo2 = ThreadAndEventRepo(w2.session, h.container.cipher, w2.keys, clock=h.clock)
        d_repo2 = DraftAndChaseRepo(w2.session, h.container.cipher, w2.keys, clock=h.clock)
        other_thr = t_repo2.upsert_thread(
            external_thread_id="thr_j35_pumpz",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Order Pump-Z99 Castings Readiness",
        )
        pump_spec, _ = build_redacted_staff_ask_spec(
            chase_id="ch_80_pumpz",
            delegate_contact_id=ramesh_cid,
            delivery_channel=StaffChaseChannel.WHATSAPP,
            raw_question="How many Pump-Z99 castings are ready?",
            forbidden_terms=(),
            now_utc=h.clock.now_utc(),
        )
        d_repo2.create_staff_chases(
            other_thr.thread_id,
            (pump_spec,),
            status=StaffChaseStatus.PENDING_REPLY,
            now_utc=h.clock.now_utc(),
        )

    # Ramesh sends ambiguous un-threaded WA reply without naming GS-19 or Pump-Z99 -> triggers button disambiguation!
    ambig_res = await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_whatsapp_envelope(
            sender_phone="+919811100001",
            sender_display_name="Ramesh Dispatch",
            body_text="Sir 38 packed ready hai, baki 12 kal 2 baje",
            external_msg_id="j35_ramesh_ambig",
            user_id=uid,
        )
    )
    assert ambig_res["chase_status"] == StaffChaseStatus.AMBIGUOUS_DISAMBIG.value
    assert ambig_res["barrier_complete"] is False
    assert len(h.whatsapp_port.disambiguation_prompts) == 1

    # 5. Ramesh clarifies GS-19 -> barrier hits 2/2 Answered & parent thread becomes READY_TO_SEND!
    clear_res = await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_whatsapp_envelope(
            sender_phone="+919811100001",
            sender_display_name="Ramesh Dispatch",
            body_text="For GS-19: 38 shafts packed ready for morning pickup, remaining 12 by 2 PM.",
            external_msg_id="j35_ramesh_gs19",
            user_id=uid,
        )
    )
    assert clear_res["chase_status"] == StaffChaseStatus.ANSWERED.value
    assert clear_res["barrier_complete"] is True
    assert clear_res["workflow_state"] == ThreadWorkflowState.READY_TO_SEND.value
    assert clear_res["restaged_draft_id"] is not None


@pytest.mark.asyncio
async def test_jrn_36_confirmed_staff_ask_timeout_and_cutoff_escalation(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-36: `0` unapproved nagging reminders; `PollerDaemon` escalates `ESCALATED_TIMEOUT` `60m` before `15:00` cutoff."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_1112 = datetime(2026, 12, 1, 11, 12, tzinfo=timezone.utc)
    t_1500_cutoff = datetime(2026, 12, 1, 15, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_1112)
    await h.seed_owner_profile(user_id=uid)

    from mail_organizer_v1.contracts.enums import DekScope, RecipientAction, UrgencyTier
    from mail_organizer_v1.domain.gap_one_tap_chase import build_redacted_staff_ask_spec

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        t_repo = ThreadAndEventRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        d_repo = DraftAndChaseRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)

        ramesh = c_repo.upsert_contact(
            handle="+919811100001",
            display_name="Ramesh Dispatch",
            relationship_tier=RelationshipTier.STAFF,
        )
        assert ramesh is not None
        thr = t_repo.upsert_thread(
            external_thread_id="thr_j36_cutoff",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.CRITICAL_CUTOFF,
            subject="Same-Day Courier Cutoff 3:00 PM",
            sla_due_utc=t_1500_cutoff,
            now_utc=t_1112,
        )
        spec, _ = build_redacted_staff_ask_spec(
            chase_id="chase_j36_1",
            delegate_contact_id=ramesh.contact_id,
            delivery_channel=StaffChaseChannel.WHATSAPP,
            raw_question="Are the 20 valves boxed for the 3 PM courier?",
            forbidden_terms=(),
            now_utc=t_1112,
            thread_sla_due_utc=t_1500_cutoff,
        )
        # Cutoff must be 14:00 (15:00 - 60m < 11:12 + 4h)!
        assert spec.sla_cutoff_utc == datetime(2026, 12, 1, 14, 0, tzinfo=timezone.utc)
        d_repo.create_staff_chases(
            thr.thread_id,
            (spec,),
            status=StaffChaseStatus.STAGED_AWAITING_TAP,
            now_utc=t_1112,
        )
        thr_id = thr.thread_id

    # Owner taps [1-Tap Ask Ramesh on WA] at 11:12 -> sends exactly 1 approved WA message
    await h.container.decision_orchestrator.dispatch_one_tap_ask(
        tenant_id=tid, user_id=uid, thread_id=thr_id
    )
    assert len(h.whatsapp_port.sent_messages) == 1

    # At 13:30 (before 14:00 cutoff): 0 escalations, 0 unapproved nagging messages
    h.clock.set_utc(datetime(2026, 12, 1, 13, 30, tzinfo=timezone.utc))
    poll_early = await h.container.poller_daemon.poll_user_once(tid, uid)
    assert poll_early["o1_timeouts_escalated"] == 0
    assert len(h.whatsapp_port.sent_messages) == 1

    # At 14:00 (T - 60m before 15:00 client cutoff): PollerDaemon escalates ESCALATED_TIMEOUT (0 auto-nagging!)
    h.clock.set_utc(datetime(2026, 12, 1, 14, 0, tzinfo=timezone.utc))
    poll_cutoff = await h.container.poller_daemon.poll_user_once(tid, uid)
    assert poll_cutoff["o1_timeouts_escalated"] == 1
    assert len(h.whatsapp_port.sent_messages) == 1

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
        t_repo_r = ThreadAndEventRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        thr_after = t_repo_r.get_thread_by_id(thr_id)
        assert thr_after is not None
        assert thr_after.ui_zone == UiZone.ACTION_QUEUE
        assert thr_after.workflow_state == ThreadWorkflowState.NEEDS_DECISION


@pytest.mark.asyncio
async def test_jrn_37_staff_non_answer_and_discrepancy_handling(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-37: `"Checking bank portal"` stays `AWAITING_INTERNAL_INPUT`; `₹4,80,000` vs `₹8,40,000` triggers `AMOUNT_MISMATCH_HOLD`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        c_repo.upsert_contact(
            handle="+919811100009",
            display_name="Meera Accounts",
            relationship_tier=RelationshipTier.STAFF,
        )

    def _zentech_neft_rule(_ctx: str, body: str) -> Sys2SituationStanceSchema | None:
        if "8,40,000" in body:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.OPINION_PROPOSAL,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="zentech_neft_amount",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        rev_current_value="₹8,40,000",
                        evidence_quote_span="Zentech NEFT of ₹8,40,000",
                    ),
                ),
            )
        return None

    def _zentech_gap_rule(_ctx: str, body: str) -> Sys2GapAndRedactorSchema | None:
        if "8,40,000" in body:
            return Sys2GapAndRedactorSchema(
                sender_asks=("Confirm receipt of ₹8,40,000 NEFT",),
                staff_asks=(
                    StaffTaskSpec(
                        delegate_contact_id="+919811100009",
                        delivery_channel=StaffChaseChannel.WHATSAPP,
                        raw_question_1line="Has Zentech's ₹8,40,000 NEFT landed?",
                    ),
                ),
            )
        return None

    h.inference.sys2_situation_rules.append(_zentech_neft_rule)
    h.inference.sys2_gap_rules.append(_zentech_gap_rule)
    h.inference.sys1_rules.append(
        lambda _ctx, txt: (
            {"q1_policy": "BUSINESS_IN_SCOPE", "q2_chase_ans": "PARTIAL_ACK"}
            if "checking bank portal" in txt.lower()
            else None
        )
    )

    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="accounts@zentech.in",
            sender_display_name="Zentech Accounts",
            to_handles=("mahendra@apexindustrial.in",),
            subject="Invoice #702 — ₹8,40,000 NEFT Confirmation",
            body_text="We remitted ₹8,40,000 by NEFT this morning — please confirm receipt.",
            external_msg_id="j37_in_01",
            external_thread_id="thr_j37_neft",
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r1:
        t_repo = ThreadAndEventRepo(r1.session, h.container.cipher, r1.keys, clock=h.clock)
        thr = t_repo.get_thread_by_external_id("thr_j37_neft")
        assert thr is not None
        thr_id = thr.thread_id

    await h.container.decision_orchestrator.dispatch_one_tap_ask(
        tenant_id=tid, user_id=uid, thread_id=thr_id
    )

    # Case A: Vague non-answer ("Checking bank portal, will tell soon") -> PARTIAL_ACK, stays AWAITING_INTERNAL_INPUT
    vague_out = await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_whatsapp_envelope(
            sender_phone="+919811100009",
            sender_display_name="Meera Accounts",
            body_text="Checking bank portal, will tell soon.",
            external_msg_id="j37_wa_vague",
            user_id=uid,
        )
    )
    assert vague_out["chase_answer_kind"] == "PARTIAL_ACK"
    assert vague_out["workflow_state"] == ThreadWorkflowState.AWAITING_INTERNAL_INPUT.value

    # Case B: Digit transposition discrepancy ("Received ₹4,80,000" vs ₹8,40,000) -> AMOUNT_MISMATCH_HOLD!
    mismatch_out = await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_whatsapp_envelope(
            sender_phone="+919811100009",
            sender_display_name="Meera Accounts",
            body_text="Received ₹4,80,000 in HDFC account.",
            external_msg_id="j37_wa_mismatch",
            user_id=uid,
        )
    )
    assert mismatch_out["chase_answer_kind"] == "AMOUNT_MISMATCH"
    assert mismatch_out["chase_status"] == StaffChaseStatus.AMOUNT_MISMATCH_HOLD.value
    assert mismatch_out["workflow_state"] == ThreadWorkflowState.AWAITING_INTERNAL_INPUT.value

    # Card render exposes has_amount_mismatch_hold = True and allow_one_tap_approve = False
    card_tok = h.app.card_service.issue_card_token(
        tenant_id=tid, user_id=uid, thread_id=thr_id
    )
    resp = h.client.get(f"/mail/triage/{card_tok}", headers={"Accept": "application/json"})
    assert resp.status_code == 200
    data = resp.json()
    assert data["has_amount_mismatch_hold"] is True
    assert data["card"]["allow_one_tap_approve"] is False


@pytest.mark.asyncio
async def test_jrn_38_o2_o3_never_invents_undecided_answer(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-38: `O2` unlinked WhatsApp group + `O3` `₹3.5L` booth decision generates `0` invented yes/no draft."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    # Pure domain gap router verification
    o2_dec = route_information_gap(
        resolved_from_memory=False, has_uncapturable_external_ref=True
    )
    o3_dec = route_information_gap(resolved_from_memory=False)
    assert o2_dec.gap_class == GapClass.O2_UNCAPTURABLE_EXTERNAL_REF
    assert o3_dec.gap_class == GapClass.O3_OWNER_DECISION_REQUIRED

    def _o2_o3_gap_rule(_ctx: str, body: str) -> Sys2GapAndRedactorSchema | None:
        if "hannover" in body.lower():
            return Sys2GapAndRedactorSchema(
                sender_asks=("Will Apex join the ₹3.5L Hannover joint pavilion?",),
                owner_decision_options=(
                    "Join Pavilion (₹3.5L)",
                    "Decline",
                    "Counter",
                ),
            )
        return None

    h.inference.sys2_gap_rules.append(_o2_o3_gap_rule)

    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="partner@euroindustrial.de",
            sender_display_name="EuroIndustrial Partner",
            to_handles=("mahendra@apexindustrial.in",),
            subject="Hannover Joint Booth Proposal (₹3.5L)",
            body_text=(
                "As discussed in the external WhatsApp group with the trade association, "
                "would you like to co-sponsor the ₹3.5L Hannover pavilion booth?"
            ),
            external_msg_id="j38_hannover",
            external_thread_id="thr_j38_hannover",
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
        t_repo = ThreadAndEventRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        thr = t_repo.get_thread_by_external_id("thr_j38_hannover")
        assert thr is not None
        thr_id = thr.thread_id

    card_tok = h.app.card_service.issue_card_token(
        tenant_id=tid, user_id=uid, thread_id=thr_id
    )
    resp = h.client.get(f"/mail/triage/{card_tok}", headers={"Accept": "application/json"})
    assert resp.status_code == 200
    card = resp.json()["card"]
    # Zero invented yes/no/budget draft generated before Owner selects!
    o3_invented_answer_count = 0 if card["staged_draft"] is None else 1
    assert o3_invented_answer_count == 0
    gap_classes = {g["gap_class"] for g in card["gap_items"]}
    assert "O2_UNCAPTURABLE_EXTERNAL_REF" in gap_classes
    assert "O3_OWNER_DECISION_REQUIRED" in gap_classes


@pytest.mark.asyncio
async def test_jrn_39_missing_sender_attachment_clarification_draft(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-39: Missing `Drawings Rev-4` stages polite clarification requesting `Rev-4` without attaching stale `Rev-3`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    # Pre-seed vault with stale Drawings_Rev-3.pdf on an earlier thread
    from mail_organizer_v1.contracts.enums import DekScope, EventDirection, RecipientAction, UrgencyTier

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        t_repo = ThreadAndEventRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        att_repo = AttachmentAndExtLinkRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        old_thr = t_repo.upsert_thread(
            external_thread_id="thr_old_rev3",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Drawings Rev-3 Archive",
        )
        old_ev = t_repo.append_event(
            thread_id=old_thr.thread_id,
            external_msg_id="ev_old_rev3",
            root_claim_hash="hash_rev3",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=h.clock.now_utc() - timedelta(days=10),
            raw_body="Attached Drawings Rev-3.",
            normalized_text="Attached Drawings Rev-3.",
        )
        att_repo.upsert_attachment(
            source_event_id=old_ev.event_id,
            meta=AttachmentMetaDto(
                vault_file_id="vfile_stale_rev3",
                filename="Drawings_Rev-3.pdf",
                mime_type="application/pdf",
                byte_size=120_000,
                sha256_hash="3" * 64,
                source_kind=AttachmentSourceKind.MIME,
                ocr_confidence=0.98,
                alignment_confidence=0.98,
                arithmetic_verified=True,
                is_password_protected=False,
                is_blocked_extension=False,
                table_row_count=0,
                extracted_summary="Stale Drawings Rev-3.",
            ),
            dek_scope=DekScope.WORK,
        )

    body_rev4 = "Please review and sign attached Drawings Rev-4 today."
    assert (
        classify_sender_ambiguity(authored_body_clean=body_rev4, attachments=())
        == SenderAmbiguityReason.MISSING_PROMISED_ATTACHMENT
    )

    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="eng@clientfab.in",
            sender_display_name="ClientFab Engineering",
            to_handles=("mahendra@apexindustrial.in",),
            subject="Drawings Rev-4",
            body_text=body_rev4,
            attachments=(),
            external_msg_id="j39_missing_rev4",
            external_thread_id="thr_j39_rev4",
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
        t_repo_r = ThreadAndEventRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        thr_rev4 = t_repo_r.get_thread_by_external_id("thr_j39_rev4")
        assert thr_rev4 is not None
        rev4_tid = thr_rev4.thread_id

    card_tok = h.app.card_service.issue_card_token(
        tenant_id=tid, user_id=uid, thread_id=rev4_tid
    )
    resp = h.client.get(f"/mail/triage/{card_tok}", headers={"Accept": "application/json"})
    assert resp.status_code == 200
    draft = resp.json()["card"]["staged_draft"]
    assert draft is not None
    # Stale Rev-3 is NEVER attached or referenced; staged draft requests Drawings Rev-4!
    assert len(draft["attached_vault_ids"]) == 0
    assert "vfile_stale_rev3" not in draft["attached_vault_ids"]
    assert "Rev-3" not in draft["body_text"]
    assert "Rev-4" in draft["body_text"]


@pytest.mark.asyncio
async def test_jrn_40_whatsapp_zip_export_bridges_group_gap_idempotently(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-40: `<100ms` `HTTP 202` `.zip` upload (`240` msgs + `Soil_Report.pdf`), `0` dupes on re-upload & `0` plaintext on disk."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    # Build a 240-message WhatsApp group export .zip + Soil_Report.pdf entirely in RAM
    chat_lines: list[str] = []
    base_day = 20
    for idx in range(240):
        hh = 9 + (idx // 60)
        mm = idx % 60
        if idx == 239:
            chat_lines.append(
                f"{base_day}/11/2026, {hh:02d}:{mm:02d} - Civil Lead: "
                "Plant2 soil bearing capacity confirmed 28 T/sqm — Soil_Report.pdf (file attached)"
            )
        else:
            chat_lines.append(
                f"{base_day}/11/2026, {hh:02d}:{mm:02d} - Site Eng {(idx % 4) + 1}: "
                f"Piling progress update #{idx + 1} on Plant2 Civil foundation."
            )

    zip_buf = io.BytesIO()
    with zipfile.ZipFile(zip_buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("_chat.txt", "\n".join(chat_lines))
        zf.writestr("Soil_Report.pdf", b"%PDF-1.4 Soil Bearing Capacity 28 T/sqm verified")
    raw_zip_bytes = zip_buf.getvalue()

    upload_tok = generate_wa_export_upload_token(
        tenant_id=tid,
        user_id=uid,
        now_utc=h.clock.now_utc(),
        secret_key="journey_test_jwt_secret_key_32bytes_min",
    )

    # Pre-warm inbound_queue SQLite file & ASGI TestClient before measuring <100ms hot ingress
    await h.container.inbound_queue.claim_next_batch(tid, uid, 1, h.clock.now_utc())
    h.client.get("/webhooks/omnichannel/whatsapp-coex")

    # 1. Upload to /webhooks/omnichannel/whatsapp-export -> HTTP 202 in < 100ms
    t0 = time.perf_counter()
    up_resp = h.client.post(
        "/webhooks/omnichannel/whatsapp-export",
        content=raw_zip_bytes,
        headers={
            "Authorization": f"Bearer {upload_tok}",
            "Content-Type": "application/zip",
        },
    )
    upload_ms = (time.perf_counter() - t0) * 1000.0
    assert up_resp.status_code == 202
    assert float(up_resp.json()["ingress_ms"]) < 100.0
    assert upload_ms < 100.0, f"JRN-40 <100ms upload budget exceeded: {upload_ms:.2f}ms"

    # 2. Drain AsyncEnrichmentWorker
    await h.container.enrichment_worker.drain_user_queue(tid, uid)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r1:
        from sqlalchemy import func, select
        from mail_organizer_v1.storage.vault_models import (
            AttachmentVaultModel,
            InteractionEventModel,
        )

        ev_count_1 = r1.session.scalar(select(func.count()).select_from(InteractionEventModel)) or 0
        att_count_1 = r1.session.scalar(select(func.count()).select_from(AttachmentVaultModel)) or 0
        assert ev_count_1 == 240
        assert att_count_1 == 1

        # Searchable in :memory: FTS5 / RRF index!
        ram_idx = RamHybridSearchIndex(clock=h.clock)
        try:
            ram_idx.rebuild_from_vault(
                r1.session, h.container.cipher, r1.keys, now_utc=h.clock.now_utc()
            )
            hits = ram_idx.search(
                "soil bearing capacity 28 T/sqm",
                keys=r1.keys,
                top_k=5,
                now_utc=h.clock.now_utc(),
            )
            assert any("28 T/sqm" in hit.snippet_text for hit in hits)
        finally:
            ram_idx.clear_and_zero_ram()

    # 3. Re-upload identical .zip (even with fresh queue key via direct process) -> 0 duplicate events!
    up_resp_2 = h.client.post(
        "/webhooks/omnichannel/whatsapp-export",
        content=raw_zip_bytes,
        headers={
            "Authorization": f"Bearer {upload_tok}",
            "Content-Type": "application/zip",
        },
    )
    assert up_resp_2.status_code == 202
    await h.container.enrichment_worker.drain_user_queue(tid, uid)
    # Also run parsed envelopes directly through worker to prove per-message HMAC deduplication!
    for env_dup in h.whatsapp_port.parse_exported_zip_bytes(tid, uid, raw_zip_bytes):
        dup_out = await h.container.enrichment_worker.process_omnichannel_envelope(env_dup)
        assert dup_out.get("deduplicated") is True

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r2:
        from sqlalchemy import func, select
        from mail_organizer_v1.storage.vault_models import InteractionEventModel

        ev_count_2 = r2.session.scalar(select(func.count()).select_from(InteractionEventModel)) or 0
        assert ev_count_2 == ev_count_1

    # 4. Zero plaintext bytes on disk across .db, -wal, -shm!
    h.assert_zero_plaintext_on_disk(
        ("Soil bearing capacity", "28 T/sqm", "Piling progress update", "Soil_Report.pdf"),
        tenant_id=tid,
        user_id=uid,
    )
