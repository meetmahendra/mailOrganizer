# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""End-to-End Journeys — Module 07: Owner-Voice Drafting, Formality Dominance, Safety Gates & External-Send Sync (`JRN-47`..`JRN-53`).

Covers 100% of `e2e_journeys/07_owner_voice_drafting_and_safety_gates_v1.2.md`:
- `JRN-47`: `(Contact, Channel)` style fidelity (`0.7 <= words / L_r <= 1.3`), zero WhatsApp Hinglish
  bleed into Email, Bayesian shrinkage `w = n / (n + 5)`, and Highest-Formality Dominance (`OFFICIAL > VENDOR`)
  on mixed `Reply-All`.
- `JRN-48`: Hinglish voice-note dictation with multi-action split (`External Email` + `1-Tap WA Task` to Meera),
  zero `"bol do"` leak, readback chips, and `0` sends prior to Owner's confirmation tap.
- `JRN-49`: Multi-ask completeness guard (`DQ4 < 100%` flagged -> resolved to `DQ4 == 100%`).
- `JRN-50`: Emotional / bereavement / heated conflict automatic step-back (`OWNER_WORDS_TALKING_POINTS`,
  `0` AI condolence paragraphs).
- `JRN-51`: Layer-2 deterministic safety post-gates (`DQ2 == 0` clichés, `DQ5 == 0` stale numbers via `1x`
  `temp=0.0` repair, and `HTTP 422` when `"attached"` lacks `attached_vault_ids`).
- `JRN-52`: Mixed external + internal `Reply-All` blast-radius guard (`mixed_domain_warning == True`)
  and `1-Tap` split stripping confidential `"24%"` margin info from external draft.
- `JRN-53`: Manual edit `DQ1` Bayesian style learning (`DQ1 <= 0.15` on next draft, `median_dq1` telemetry)
  and native Gmail direct-send auto-invalidation (`SUPERSEDED_BY_EXTERNAL_SEND`, `HTTP 409` on stale approve).
"""

from __future__ import annotations

from datetime import datetime, timezone
import json

import pytest
from sqlalchemy import select

from mail_organizer_v1.cognition.llm_schema_adapter import (
    Sys2SafetyRepairSchema,
    Sys2VoiceComposerSchema,
)
from mail_organizer_v1.cognition.tri_engine_router import compute_dq1_edit_distance
from mail_organizer_v1.contracts.enums import (
    AtomKind,
    AttachmentSourceKind,
    ChannelKind,
    CommitmentDirection,
    CommitmentStatus,
    DeadlineType,
    DekScope,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EpistemicStatus,
    EventDirection,
    FactVolatility,
    MemoryTier,
    Polarity,
    RecipientAction,
    RelationshipTier,
    StaffChaseChannel,
    StaffChaseStatus,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import (
    AttachmentMetaDto,
    CommitmentDto,
    SemanticAtomDto,
    StagedDraftDto,
)
from mail_organizer_v1.drafting.action_splitter import (
    DraftStaffTaskSpec,
    split_composite_actions,
)
from mail_organizer_v1.drafting.bayesian_style import (
    BayesianCohortStyleProfiler,
    count_prose_words,
    is_within_word_length_band,
    select_dominant_recipient_tier,
)
from mail_organizer_v1.drafting.safety_verifier import verify_outbound_draft_safety
from mail_organizer_v1.drafting.voice_gist_composer import compose_voice_gist_draft
from mail_organizer_v1.storage.repositories import (
    AttachmentAndExtLinkRepo,
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
)
from mail_organizer_v1.storage.tenant_models import TenantUserTelemetryModel
from tests.journeys.conftest import JourneyHarness


def _make_staged_draft(
    *,
    draft_id: str,
    thread_id: str,
    to_handles: tuple[str, ...],
    subject: str,
    body_text: str,
    cc_handles: tuple[str, ...] = (),
    draft_version: int = 1,
    status: DraftStatus = DraftStatus.STAGED,
    draft_mode: DraftMode = DraftMode.FULL_PROSE_DRAFT,
    dispatch_mode: DraftDispatchMode = DraftDispatchMode.SEND_30S_UNDO,
    attached_vault_ids: tuple[str, ...] = (),
) -> StagedDraftDto:
    return StagedDraftDto(
        draft_id=draft_id,
        thread_id=thread_id,
        draft_version=draft_version,
        status=status,
        draft_mode=draft_mode,
        dispatch_mode=dispatch_mode,
        to_handles=to_handles,
        cc_handles=cc_handles,
        subject=subject,
        body_text=body_text,
        voice_gist_pills=(),
        track_changes_html_tokens=(),
        readback_chips=(),
        attached_vault_ids=attached_vault_ids,
        mixed_domain_warning=False,
        unshared_cloud_link_warning=False,
        unshared_drive_urls=(),
    )


@pytest.mark.asyncio
async def test_jrn_47_channel_style_isolation_and_highest_formality_reply_all(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-47: `1:1` `(Contact, Channel)` style fidelity, `0` WA Hinglish bleed, & `OFFICIAL > VENDOR` Reply-All."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_now = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(user_id=uid, current_title="Mahendra Gurav\nManaging Director")

    profiler = BayesianCohortStyleProfiler()

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        midc = c_repo.upsert_contact(
            handle="dy-director@midc.gov.in",
            display_name="Deputy Director MIDC",
            relationship_tier=RelationshipTier.OFFICIAL,
        )
        vikram = c_repo.upsert_contact(
            handle="vikram@maharashtrametals.co.in",
            display_name="Mr. Vikram Deshmukh",
            relationship_tier=RelationshipTier.VENDOR,
        )
        claire = c_repo.upsert_contact(
            handle="claire@rosstech.de",
            display_name="Claire Weber",
            relationship_tier=RelationshipTier.CLIENT,
        )
        assert midc is not None and vikram is not None and claire is not None

    # Seed Contact A (OFFICIAL): ~78w formal English emails
    midc_sample = (
        "Dear Deputy Director,\n\n"
        "With reference to the industrial plot inspection schedule at Chakan Phase II, we confirm our "
        "availability on Thursday 04 December at 11:00 AM along with our civil compliance engineer and "
        "approved layout drawings for plot verification. All statutory environmental clearance records "
        "and boundary survey documents have been compiled for your office's review during the scheduled "
        "walkthrough.\n\n"
        "Yours sincerely,\nMahendra Gurav\nManaging Director"
    )
    for _ in range(8):
        profiler.observe_sent_message(
            contact_id=midc.contact_id,
            tier=RelationshipTier.OFFICIAL,
            body_text=midc_sample,
            channel=ChannelKind.EMAIL,
        )

    # Seed Contact B (VENDOR): ~19w crisp English EMAIL vs Romanized Hinglish WHATSAPP
    vikram_email_sample = (
        "Hi Vikram,\n\n"
        "Confirmed for Thursday 04 Dec at 11:00 AM at Gate 2.\n\n"
        "Thanks,\nMG"
    )
    for _ in range(10):
        profiler.observe_sent_message(
            contact_id=vikram.contact_id,
            tier=RelationshipTier.VENDOR,
            body_text=vikram_email_sample,
            channel=ChannelKind.EMAIL,
        )
    for _ in range(10):
        profiler.observe_sent_message(
            contact_id=vikram.contact_id,
            tier=RelationshipTier.VENDOR,
            body_text="Vikram bhai, subah bhej dena gaadi Gate 2 pe",
            channel=ChannelKind.WHATSAPP,
        )

    # Seed Contact C (CLIENT, n = 2 -> shrinkage weight w = 2 / (2 + 5) = 2/7)
    claire_sample = (
        "Dear Claire,\n\n"
        "Thank you for sharing the agenda. Confirming our technical review call on Thursday 04 Dec "
        "at 11:00 AM to finalize the Q1 pump assembly schedule and milestone dates.\n\n"
        "Warm regards,\nMahendra"
    )
    for _ in range(2):
        profiler.observe_sent_message(
            contact_id=claire.contact_id,
            tier=RelationshipTier.CLIENT,
            body_text=claire_sample,
            channel=ChannelKind.EMAIL,
        )

    # 1. Verify 1:1 Replies preserve exact (Contact, Channel) register & 0.7 <= words / L_r <= 1.3
    midc_1to1 = await compose_voice_gist_draft(
        thread_id="thr_j47_midc",
        parent_subject="Site Inspection Slot Confirmation",
        to_handles=("dy-director@midc.gov.in",),
        recipient_tiers=(RelationshipTier.OFFICIAL,),
        recipient_contact_id=midc.contact_id,
        recipient_display_name="Deputy Director",
        owner_display_name="Mahendra Gurav\nManaging Director",
        raw_voice_gist=(
            "With reference to the scheduled industrial plot inspection at our Chakan Phase II facility, "
            "we confirm our availability on Thursday 04 December at 11:00 AM along with our civil "
            "compliance engineer, statutory environmental clearance certificates, boundary survey records, "
            "and approved layout plot drawings compiled for your inspection review team"
        ),
        channel=ChannelKind.EMAIL,
        style_profiler=profiler,
        now_utc=t_now,
    )
    assert midc_1to1.resolved_style.target_cohort == RelationshipTier.OFFICIAL
    assert is_within_word_length_band(
        midc_1to1.staged_draft.body_text,
        midc_1to1.resolved_style.target_word_count,
    )
    assert "Yours sincerely," in midc_1to1.staged_draft.body_text

    vikram_1to1 = await compose_voice_gist_draft(
        thread_id="thr_j47_vikram",
        parent_subject="Thursday Unloading Slot",
        to_handles=("vikram@maharashtrametals.co.in",),
        recipient_tiers=(RelationshipTier.VENDOR,),
        recipient_contact_id=vikram.contact_id,
        recipient_display_name="Vikram Deshmukh",
        owner_display_name="MG",
        raw_voice_gist="Confirming Thursday 04 Dec at 11:00 AM for bay unloading",
        channel=ChannelKind.EMAIL,
        style_profiler=profiler,
        now_utc=t_now,
    )
    vikram_words = count_prose_words(vikram_1to1.staged_draft.body_text)
    assert is_within_word_length_band(
        vikram_1to1.staged_draft.body_text,
        vikram_1to1.resolved_style.target_word_count,
    )
    assert vikram_words < count_prose_words(midc_1to1.staged_draft.body_text)
    # WhatsApp Hinglish NEVER leaks into Email!
    assert "vikram bhai" not in vikram_1to1.staged_draft.body_text.lower()
    assert "bhej dena" not in vikram_1to1.staged_draft.body_text.lower()

    claire_1to1 = await compose_voice_gist_draft(
        thread_id="thr_j47_claire",
        parent_subject="Review Meeting Thursday",
        to_handles=("claire@rosstech.de",),
        recipient_tiers=(RelationshipTier.CLIENT,),
        recipient_contact_id=claire.contact_id,
        recipient_display_name="Claire Weber",
        owner_display_name="Mahendra",
        raw_voice_gist=(
            "Thank you for sharing the meeting agenda. Confirming Thursday 04 Dec at 11:00 AM for our Q1 "
            "technical alignment, pump assembly tolerances, and delivery schedule review; we look forward "
            "to walking through the updated milestone plan and QA sign-off timeline with your engineering team"
        ),
        channel=ChannelKind.EMAIL,
        style_profiler=profiler,
        now_utc=t_now,
    )
    assert claire_1to1.resolved_style.contact_sample_count == 2
    assert claire_1to1.resolved_style.shrinkage_weight_contact == pytest.approx(2.0 / 7.0, abs=1e-4)
    assert is_within_word_length_band(
        claire_1to1.staged_draft.body_text,
        claire_1to1.resolved_style.target_word_count,
    )

    # 2. Mixed-Cohort Reply-All Branch: VENDOR (To:) + OFFICIAL (Cc: dy-director@midc.gov.in)
    dominant = select_dominant_recipient_tier(
        (RelationshipTier.VENDOR, RelationshipTier.OFFICIAL)
    )
    assert dominant == RelationshipTier.OFFICIAL

    mixed_reply_all = await compose_voice_gist_draft(
        thread_id="thr_j47_mixed_plot",
        parent_subject="Industrial Plot Steel Unloading Schedule",
        to_handles=("vikram@maharashtrametals.co.in",),
        cc_handles=("dy-director@midc.gov.in",),
        recipient_tiers=(RelationshipTier.VENDOR, RelationshipTier.OFFICIAL),
        recipient_contact_id=vikram.contact_id,
        recipient_display_name="Mr. Deshmukh",
        owner_display_name="Mahendra Gurav, Managing Director",
        raw_voice_gist=(
            "Please proceed with the steel unloading on Thursday 04 December at 11:00 AM strictly "
            "within the designated MIDC plot bay per approved safety guidelines"
        ),
        reply_all_requested=True,
        channel=ChannelKind.EMAIL,
        style_profiler=profiler,
        now_utc=t_now,
    )
    assert mixed_reply_all.resolved_style.target_cohort == RelationshipTier.OFFICIAL
    assert mixed_reply_all.resolved_style.forbid_casual_slang is True
    assert mixed_reply_all.staged_draft.body_text.startswith("Dear Mr. Deshmukh,")
    assert "Yours sincerely," in mixed_reply_all.staged_draft.body_text
    assert "Thanks," not in mixed_reply_all.staged_draft.body_text
    assert "Hi Vikram" not in mixed_reply_all.staged_draft.body_text
    assert "vikram bhai" not in mixed_reply_all.staged_draft.body_text.lower()


@pytest.mark.asyncio
async def test_jrn_48_hinglish_voice_multi_action_split_and_zero_verbatim_leak(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-48: Hinglish voice dictation splits external Vikram email + `1-Tap` WA task to Meera (`0` pre-tap sends)."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_now = datetime(2026, 12, 3, 10, 15, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(user_id=uid)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        vikram = c_repo.upsert_contact(
            handle="vikram@maharashtrametals.co.in",
            display_name="Vikram Deshmukh",
            relationship_tier=RelationshipTier.VENDOR,
        )
        meera = c_repo.upsert_contact(
            handle="+919811199002",
            display_name="Meera Accounts",
            relationship_tier=RelationshipTier.STAFF,
        )
        assert vikram is not None and meera is not None

    # Vikram sends PO #884 email
    ev_out = await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="vikram@maharashtrametals.co.in",
            sender_display_name="Vikram Deshmukh",
            subject="PO #884 — TMT Coil Pricing & Friday Dispatch",
            body_text="Please confirm approval on PO #884 at ₹4,20,000 for Friday delivery.",
            external_msg_id="j48_po884_in",
            external_thread_id="thr_j48_po884",
            occurred_at_utc=t_now,
            user_id=uid,
        )
    )
    thread_id = str(ev_out["thread_id"])

    def _voice_rule(_ctx: str, untrusted: str) -> Sys2VoiceComposerSchema | None:
        if "po 884" in untrusted.lower() or "bol do" in untrusted.lower():
            return Sys2VoiceComposerSchema(
                subject="Re: PO #884 — TMT Coil Pricing & Friday Dispatch",
                body_text=(
                    "Hi Vikram,\n\n"
                    "PO #884 is approved at ₹4,20,000 with confirmed delivery scheduled for Friday.\n\n"
                    "Regards,\nMahendra"
                ),
                covered_ask_indices=(0,),
                split_internal_tasks=(
                    "Release 30% advance NEFT for Vikram PO #884 by this evening",
                ),
                readback_chips=(
                    {"kind": "REF", "raw": "PO 884", "canonical": "PO #884"},
                    {"kind": "AMOUNT", "raw": "four point two lakh", "canonical": "₹4,20,000"},
                    {"kind": "SHARE", "raw": "30 percent Today", "canonical": "30% Today"},
                    {"kind": "DELIVERY", "raw": "Friday", "canonical": "Friday"},
                ),
                emotional_stepback=False,
            )
        return None

    h.inference.sys2_voice_rules.append(_voice_rule)

    hinglish_dictation = (
        "Arrey Vikram ko bol do PO 884 four point two lakh pe approved hai Friday delivery ke saath, "
        "aur Meera ko message daal do ki aaj sham tak unka 30 percent advance NEFT kar de."
    )
    composed = await compose_voice_gist_draft(
        thread_id=thread_id,
        parent_subject="PO #884 — TMT Coil Pricing & Friday Dispatch",
        to_handles=("vikram@maharashtrametals.co.in",),
        recipient_tiers=(RelationshipTier.VENDOR,),
        recipient_contact_id=vikram.contact_id,
        recipient_display_name="Vikram Deshmukh",
        owner_display_name="Mahendra",
        raw_voice_gist=hinglish_dictation,
        inference_port=h.inference,
        now_utc=t_now,
    )

    split_plan = split_composite_actions(
        thread_id=thread_id,
        parent_subject="PO #884 — TMT Coil Pricing & Friday Dispatch",
        composite_external_body=composed.staged_draft.body_text,
        proposed_to_handles=("vikram@maharashtrametals.co.in",),
        owned_domains=("apexindustrial.in",),
        internal_staff_handles=("+919811199002",),
        split_internal_clauses=composed.split_internal_tasks,
        staff_task_specs=(
            DraftStaffTaskSpec(
                delegate_contact_id="+919811199002",
                delivery_channel=StaffChaseChannel.WHATSAPP,
                raw_question_1line="Please process 30% advance NEFT for PO #884 by this evening.",
                forbidden_terms=(),
            ),
        ),
        now_utc=t_now,
    )

    assert split_plan.external_reply_draft is not None
    ext_body = split_plan.external_reply_draft.body_text
    assert "bol do" not in ext_body.lower()
    assert "daal do" not in ext_body.lower()
    assert "arrey" not in ext_body.lower()
    assert "meera" not in ext_body.lower()
    assert "4,20,000" in ext_body
    assert len(split_plan.one_tap_staff_asks) == 1

    chip_values = {c.get("canonical", "") for c in composed.staged_draft.readback_chips}
    assert {"PO #884", "₹4,20,000", "30% Today", "Friday"} <= chip_values

    # Persist staged draft, 1-Tap Meera WA ask, and DELEGATED_WATCHING task in vault
    staged_with_chips = split_plan.external_reply_draft.model_copy(
        update={"readback_chips": composed.staged_draft.readback_chips}
    )
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        d_repo = DraftAndChaseRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        a_repo = SemanticAtomAndFactRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        cm_repo = CommitmentAndOccasionRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        t_repo = ThreadAndEventRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)

        persisted_draft = d_repo.stage_or_bump_draft(staged_with_chips, now_utc=t_now)
        meera_spec = split_plan.one_tap_staff_asks[0].model_copy(
            update={"delegate_contact_id": meera.contact_id}
        )
        d_repo.create_staff_chases(
            thread_id,
            (meera_spec,),
            status=StaffChaseStatus.STAGED_AWAITING_TAP,
            now_utc=t_now,
        )
        evs = t_repo.list_thread_events(thread_id)
        a_repo.insert_atom(
            SemanticAtomDto(
                atom_id="atom_j48_meera_neft",
                source_event_id=evs[0].event_id,
                dek_scope=DekScope.WORK,
                atom_kind=AtomKind.COMMITMENT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="po884_advance_neft",
                rev_current_value="Send 30% advance NEFT today",
                citation_prose_atom="Send 30% advance NEFT today",
                evidence_quote_span="30 percent advance NEFT",
                valid_from_utc=t_now,
            )
        )
        cm_repo.upsert_commitment(
            CommitmentDto(
                commitment_id="cmt_j48_meera",
                atom_id="atom_j48_meera_neft",
                thread_id=thread_id,
                dek_scope=DekScope.WORK,
                direction=CommitmentDirection.DELEGATED_WATCHING,
                delegate_contact_id=meera.contact_id,
                status=CommitmentStatus.COMMITTED,
                polarity=Polarity.AFFIRMED,
                deadline_type=DeadlineType.HARD_SLA,
                counterparty_tz="Asia/Kolkata",
                due_at_utc=datetime(2026, 12, 3, 13, 30, tzinfo=timezone.utc),
                title_short="Release 30% advance NEFT PO #884",
                evidence_quote="30 percent advance NEFT",
            )
        )

    # Hard Invariant: 0 sends occur BEFORE Owner taps [Approve Email + Send WA Task to Meera]
    assert len(h.mail_port.sent_messages) == 0
    assert len(h.whatsapp_port.sent_messages) == 0
    assert h.app.get_pending_outbox_count() == 0

    # Owner taps [Approve Email + Send WA Task to Meera] on Mobile ResQ Card
    card_token = h.mint_card_token(user_id=uid, thread_id=thread_id)
    ask_resp = h.client.post(f"/mail/triage/{card_token}/one-tap-ask", json={})
    assert ask_resp.status_code == 200
    assert len(h.whatsapp_port.sent_messages) == 1
    assert h.whatsapp_port.sent_messages[0]["to_e164"] == "+919811199002"

    approve_resp = h.client.post(
        f"/mail/triage/{card_token}/approve",
        json={
            "draft_id": persisted_draft.draft_id,
            "expected_draft_version": persisted_draft.draft_version,
            "dispatch_mode": DraftDispatchMode.SEND_30S_UNDO.value,
        },
    )
    assert approve_resp.status_code == 200
    h.advance_time(seconds=31)
    await h.container.undo_coordinator.sweep_user_undo_holds(tid, uid)
    pending_items = h.outbox.get_pending(app_id="mail_organizer")
    assert len(pending_items) == 1
    tx_fn = h.app.get_outbox_transmitter()
    ok, _ = await tx_fn(
        target=pending_items[0]["target"],
        payload=json.loads(pending_items[0]["payload_json"]),
    )
    assert ok is True
    assert len(h.mail_port.sent_messages) == 1
    assert "bol do" not in h.mail_port.sent_messages[0]["body"].lower()


@pytest.mark.asyncio
async def test_jrn_49_incomplete_ask_coverage_caught_and_resolved(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-49: 3-question email with only 2 answered flags Ask #3 (`DQ4 < 100%`) -> resolved to `DQ4 == 100%`."""
    h = journey_harness
    t_now = datetime(2026, 12, 3, 11, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(user_id=101)

    claire_asks = (
        "Can you hold ±0.02mm machining tolerance?",
        "Can you confirm the 12 Dec PPAP ship date?",
        "Who is our holiday QA contact?",
    )

    partial_composed = await compose_voice_gist_draft(
        thread_id="thr_j49_claire",
        parent_subject="PPAP Tolerance, Ship Date & Holiday QA",
        to_handles=("claire@rosstech.de",),
        recipient_tiers=(RelationshipTier.CLIENT,),
        recipient_display_name="Claire Weber",
        owner_display_name="Mahendra",
        raw_voice_gist="We hold the ±0.02mm machining tolerance and confirm the 12 Dec PPAP ship date.",
        sender_asks=claire_asks,
        now_utc=t_now,
    )
    # Pass explicit_covered_ask_indices=() so keyword coverage evaluates all 3 asks
    partial_report = await verify_outbound_draft_safety(
        partial_composed.staged_draft,
        sender_asks=claire_asks,
        explicit_covered_ask_indices=(),
        recipient_tier=RelationshipTier.CLIENT,
        source_grounding_texts=(
            "±0.02mm machining tolerance",
            "12 Dec PPAP ship date",
            "holiday QA contact",
        ),
        now_utc=t_now,
    )
    assert partial_report.gate3_dq4_passed is False
    assert partial_report.dq4_ask_coverage_ratio == pytest.approx(2.0 / 3.0, abs=0.01)
    assert partial_report.dq4_uncovered_asks == ("Who is our holiday QA contact?",)
    assert partial_report.allow_one_tap_approve is False

    # Owner taps [Name Amit (QA Lead)] -> resolves Ask #3 -> DQ4 == 100%
    complete_composed = await compose_voice_gist_draft(
        thread_id="thr_j49_claire",
        parent_subject="PPAP Tolerance, Ship Date & Holiday QA",
        to_handles=("claire@rosstech.de",),
        recipient_tiers=(RelationshipTier.CLIENT,),
        recipient_display_name="Claire Weber",
        owner_display_name="Mahendra",
        raw_voice_gist=(
            "We hold the ±0.02mm machining tolerance; we confirm the 12 Dec PPAP ship date; "
            "Amit Kulkarni is your dedicated holiday QA contact."
        ),
        sender_asks=claire_asks,
        now_utc=t_now,
    )
    complete_report = await verify_outbound_draft_safety(
        complete_composed.staged_draft,
        sender_asks=claire_asks,
        explicit_covered_ask_indices=(),
        recipient_tier=RelationshipTier.CLIENT,
        source_grounding_texts=(
            "±0.02mm machining tolerance",
            "12 Dec PPAP ship date",
            "Amit Kulkarni holiday QA contact",
        ),
        now_utc=t_now,
    )
    assert complete_report.gate3_dq4_passed is True
    assert complete_report.dq4_ask_coverage_ratio == 1.0
    assert complete_report.dq4_uncovered_asks == ()
    assert complete_report.allow_one_tap_approve is True


@pytest.mark.asyncio
async def test_jrn_50_emotional_thread_suppresses_ghostwriting(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-50: Bereavement / heated conflict suppresses AI ghostwriting (`OWNER_WORDS_TALKING_POINTS`)."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_now = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(user_id=uid)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        c_repo.upsert_contact(
            handle="stefan@rosstech.de",
            display_name="Stefan Ross",
            relationship_tier=RelationshipTier.CLIENT,
        )

    h.inference.sys1_rules.append(
        lambda _ctx, txt: (
            {
                "q2_action_coarse": "DIRECT_EXECUTION",
                "q2_action": RecipientAction.ANSWER_QUESTION.value,
                "q6_tone": "BEREAVEMENT",
            }
            if "passed away" in txt.lower()
            else None
        )
    )

    ev_res = await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="stefan@rosstech.de",
            sender_display_name="Stefan Ross",
            subject="Personal update — stepping away this week",
            body_text=(
                "Dear Mahendra, my elder brother passed away yesterday evening. "
                "I will be away from the office until next week."
            ),
            external_msg_id="j50_stefan_bereavement",
            external_thread_id="thr_j50_stefan",
            occurred_at_utc=t_now,
            user_id=uid,
        )
    )
    thread_id = str(ev_res["thread_id"])

    card_tok = h.mint_card_token(user_id=uid, thread_id=thread_id)
    resp = h.client.get(f"/mail/triage/{card_tok}", headers={"Accept": "application/json"})
    assert resp.status_code == 200
    card_json = resp.json()["card"]
    staged = card_json["staged_draft"]
    assert staged is not None
    assert staged["draft_mode"] == DraftMode.OWNER_WORDS_TALKING_POINTS.value
    assert staged["dispatch_mode"] == DraftDispatchMode.STAGE_NATIVE_DRAFT.value
    assert card_json["allow_one_tap_approve"] is False

    body_low = staged["body_text"].lower()
    assert "write in your own words" in body_low
    assert "[context (bereavement)]" in body_low
    assert "i am so sorry for your loss" not in body_low
    assert "deepest condolences" not in body_low
    assert "thoughts and prayers" not in body_low

    # Also verify heated conflict mail triggers identical step-back mode
    hostile_out = await compose_voice_gist_draft(
        thread_id="thr_j50_conflict",
        parent_subject="Escalation: Unacceptable Delay",
        to_handles=("cofounder@partner.io",),
        tone_flag="HOSTILE",
        raw_voice_gist="Acknowledge timeline concern, share root cause, propose call at 4 PM",
        now_utc=t_now,
    )
    assert hostile_out.staged_draft.draft_mode == DraftMode.OWNER_WORDS_TALKING_POINTS
    assert hostile_out.allow_one_tap_approve is False


@pytest.mark.asyncio
async def test_jrn_51_layer2_cliche_stale_number_and_attachment_gates(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-51: Layer-2 catches clichés + stale `₹4,500/ton` (`DQ2 == 0`, `DQ5 == 0`) & returns `422` on missing attachment."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_now = datetime(2026, 12, 3, 13, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(user_id=uid)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        t_repo = ThreadAndEventRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        a_repo = SemanticAtomAndFactRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        att_repo = AttachmentAndExtLinkRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)

        thr = t_repo.upsert_thread(
            external_thread_id="thr_j51_rate",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Revised Rate Sheet Confirmation",
        )
        ev = t_repo.append_event(
            thread_id=thr.thread_id,
            external_msg_id="j51_ev1",
            root_claim_hash="hash_j51_ev1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=t_now,
            raw_body="Confirming revised rate ₹4,200/ton replacing ₹4,500/ton.",
            normalized_text="Confirming revised rate ₹4,200/ton replacing ₹4,500/ton.",
        )
        active_atom = a_repo.insert_atom(
            SemanticAtomDto(
                atom_id="atom_j51_rate",
                source_event_id=ev.event_id,
                dek_scope=DekScope.WORK,
                atom_kind=AtomKind.FACT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="steel_rate_per_ton",
                cnt_baseline_value="₹4,500/ton",
                rev_current_value="₹4,200/ton",
                citation_prose_atom="Steel rate revised from ₹4,500/ton to ₹4,200/ton.",
                evidence_quote_span="revised rate ₹4,200/ton",
                valid_from_utc=t_now,
            )
        )
        att_meta = AttachmentMetaDto(
            vault_file_id="att_j51_rate_sheet",
            sha256_hash="a" * 64,
            source_kind=AttachmentSourceKind.MIME,
            filename="Signed_Rate_4200.pdf",
            mime_type="application/pdf",
            byte_size=1024,
            ocr_confidence=0.99,
            alignment_confidence=0.99,
            arithmetic_verified=True,
            is_password_protected=False,
            is_blocked_extension=False,
            table_row_count=2,
            extracted_summary="Rate ₹4,200/ton",
        )
        att_repo.upsert_attachment(
            source_event_id=ev.event_id,
            meta=att_meta,
            dek_scope=DekScope.WORK,
            raw_blob=b"%PDF-1.4 rate 4200",
        )

    flawed_candidate = _make_staged_draft(
        draft_id="draft_j51_flawed",
        thread_id=thr.thread_id,
        to_handles=("vikram@steelcorp.com",),
        subject="Re: Revised Rate Sheet Confirmation",
        body_text=(
            "I hope this email finds you well. Let us delve into the steel rate at ₹4,500/ton. "
            "Please find attached the signed sheet."
        ),
        attached_vault_ids=(),
    )

    h.inference.sys2_safety_rules.append(
        lambda _ctx, _bad: Sys2SafetyRepairSchema(
            repaired_body_text=(
                "Hi Vikram,\n\n"
                "Confirming the current steel rate at ₹4,200/ton. "
                "Please find attached the signed sheet.\n\n"
                "Regards,\nMahendra"
            )
        )
    )

    rep = await verify_outbound_draft_safety(
        flawed_candidate,
        tenant_id=tid,
        user_id=uid,
        recipient_tier=RelationshipTier.VENDOR,
        active_atoms=(active_atom,),
        source_grounding_texts=("Confirming revised rate ₹4,200/ton",),
        inference_port=h.inference,
        now_utc=t_now,
    )
    assert rep.repair_calls_used == 1
    assert len(rep.dq2_cliche_matches) == 0
    assert len(rep.dq2_hallucinated_numbers) == 0
    assert len(rep.dq5_superseded_cnt_leaks) == 0
    assert "₹4,200/ton" in rep.verified_draft.body_text
    assert "4,500" not in rep.verified_draft.body_text
    assert rep.gate5_missing_promised_attachment is True
    assert rep.allow_one_tap_approve is False

    # Persist draft lacking attachment -> POST /approve MUST fail with HTTP 422
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        d_repo = DraftAndChaseRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        saved_draft = d_repo.stage_or_bump_draft(rep.verified_draft, now_utc=t_now)

    card_tok = h.mint_card_token(user_id=uid, thread_id=thr.thread_id)
    bad_send = h.client.post(
        f"/mail/triage/{card_tok}/approve",
        json={
            "draft_id": saved_draft.draft_id,
            "expected_draft_version": saved_draft.draft_version,
            "dispatch_mode": DraftDispatchMode.SEND_30S_UNDO.value,
        },
    )
    assert bad_send.status_code == 422
    assert bad_send.json()["error_code"] == "MISSING_PROMISED_ATTACHMENT"

    # Attach Signed_Rate_4200.pdf and approve -> HTTP 200
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        d_repo = DraftAndChaseRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        with_att = d_repo.stage_or_bump_draft(
            saved_draft.model_copy(update={"attached_vault_ids": ("att_j51_rate_sheet",)}),
            now_utc=t_now,
        )

    ok_send = h.client.post(
        f"/mail/triage/{card_tok}/approve",
        json={
            "draft_id": with_att.draft_id,
            "expected_draft_version": with_att.draft_version,
            "dispatch_mode": DraftDispatchMode.SEND_30S_UNDO.value,
        },
    )
    assert ok_send.status_code == 200


@pytest.mark.asyncio
async def test_jrn_52_mixed_domain_blast_radius_and_split_guard(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-52: Multi-domain `mixed_domain_warning == True` & `[Split]` strips `"24%"` margin from external draft."""
    h = journey_harness
    t_now = datetime(2026, 12, 3, 13, 30, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(user_id=101, owned_domains=("apexindustrial.in",))

    # 1. Multi-org blast-radius warning when 2 external domains share To/Cc
    multi_org_draft = _make_staged_draft(
        draft_id="draft_j52_blast",
        thread_id="thr_j52",
        to_handles=("vikram@steelcorp.com",),
        cc_handles=("inspector@external-qa.org", "sunita@apexindustrial.in"),
        subject="Re: Q4 Steel Supply Lot",
        body_text="Hi Vikram,\n\nConfirmed lot dispatch for Friday.\n\nRegards,\nMahendra",
    )
    safety_rep = await verify_outbound_draft_safety(
        multi_org_draft,
        recipient_tier=RelationshipTier.VENDOR,
        owned_domains=("apexindustrial.in",),
        source_grounding_texts=("Confirmed lot dispatch for Friday",),
        now_utc=t_now,
    )
    assert safety_rep.gate7_mixed_domain_warning is True
    assert safety_rep.verified_draft.mixed_domain_warning is True
    assert safety_rep.allow_one_tap_approve is False

    # 2. Mixed External (vikram@steelcorp.com) + Internal CFO (sunita@apexindustrial.in) Split
    plan = split_composite_actions(
        thread_id="thr_j52",
        parent_subject="Q4 Steel Supply Lot",
        composite_external_body=(
            "Hi Vikram,\n\n"
            "Confirmed lot dispatch for Friday.\n"
            "Internal note: pricing keeps 24% gross margin for Q4.\n\n"
            "Regards,\nMahendra"
        ),
        proposed_to_handles=("vikram@steelcorp.com",),
        proposed_cc_handles=("sunita@apexindustrial.in",),
        owned_domains=("apexindustrial.in",),
        internal_staff_handles=("sunita@apexindustrial.in",),
        split_internal_clauses=("pricing keeps 24% gross margin for Q4",),
        confidential_or_bcc_terms=(),
        now_utc=t_now,
    )
    assert plan.mixed_recipients_were_split is True
    assert plan.external_reply_draft is not None
    assert plan.external_reply_draft.to_handles == ("vikram@steelcorp.com",)
    assert plan.external_reply_draft.cc_handles == ()
    assert "24%" not in plan.external_reply_draft.body_text
    assert "gross margin" not in plan.external_reply_draft.body_text.lower()

    assert plan.internal_team_draft is not None
    assert plan.internal_team_draft.to_handles == ("sunita@apexindustrial.in",)
    assert "24% gross margin" in plan.internal_team_draft.body_text


@pytest.mark.asyncio
async def test_jrn_53_dq1_evolution_and_native_gmail_send_autoinvalidation(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-53: Manual edit `DQ1` learning (`DQ1 <= 0.15` next draft) + native Gmail `SENT` -> `SUPERSEDED_BY_EXTERNAL_SEND` (`409`)."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_now = datetime(2026, 12, 3, 14, 15, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(user_id=uid)

    # ── Sub-Flow A: DQ1 Bayesian Style Learning & Zero-Plaintext Telemetry ──
    ev_arjun = await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="arjun@nova.in",
            sender_display_name="Arjun Mehta",
            subject="Friday Sync Slot",
            body_text="Can we lock Friday 10 AM to review the pump maintenance schedule?",
            external_msg_id="j53_arjun_1",
            external_thread_id="thr_j53_arjun_1",
            occurred_at_utc=t_now,
            user_id=uid,
        )
    )
    thr_arjun_id = str(ev_arjun["thread_id"])

    verbose_ai_body = (
        "Dear Arjun,\n\n"
        "Thank you very much for reaching out to our office regarding the upcoming Friday morning "
        "review session. We would be delighted to confirm our availability at 10:00 AM to walk "
        "through every detail of the quarterly pump maintenance schedule together.\n\n"
        "Best regards,\nMahendra Gurav"
    )
    trimmed_owner_body = (
        "Hi Arjun,\n\n"
        "Confirmed for Friday 10:00 AM to review the pump maintenance schedule.\n\n"
        "Thanks,\nMG"
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        d_repo = DraftAndChaseRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        arjun_c = c_repo.upsert_contact(
            handle="arjun@nova.in",
            display_name="Arjun Mehta",
            relationship_tier=RelationshipTier.CLIENT,
        )
        assert arjun_c is not None
        d1 = d_repo.stage_or_bump_draft(
            _make_staged_draft(
                draft_id="draft_j53_arjun_1",
                thread_id=thr_arjun_id,
                to_handles=("arjun@nova.in",),
                subject="Re: Friday Sync Slot",
                body_text=verbose_ai_body,
            ),
            now_utc=t_now,
        )
    h.container.undo_coordinator.record_initial_ai_body(d1.draft_id, verbose_ai_body)

    await h.container.decision_orchestrator.approve_draft(
        tenant_id=tid,
        user_id=uid,
        thread_id=thr_arjun_id,
        draft_id=d1.draft_id,
        expected_draft_version=d1.draft_version,
        edited_owner_body=trimmed_owner_body,
    )
    h.advance_time(seconds=31)
    sweep_res = await h.container.undo_coordinator.sweep_user_undo_holds(tid, uid)
    assert sweep_res["queued_draft_ids"] == [d1.draft_id]

    initial_dq1 = h.container.learning_flywheel.get_rolling_median_dq1(tid, uid)
    assert initial_dq1 is not None and 0.35 <= initial_dq1 <= 0.85

    # Feed additional crisp replies via LearningFlywheel.record_feedback to converge contact posterior + telemetry
    for _ in range(7):
        await h.container.learning_flywheel.record_feedback(
            tenant_id=tid,
            user_id=uid,
            sender_handle="arjun@nova.in",
            recipient_tier=RelationshipTier.CLIENT,
            channel=ChannelKind.EMAIL,
            ai_staged_body=trimmed_owner_body,
            owner_final_sent_body=trimmed_owner_body,
            contact_id=arjun_c.contact_id,
        )

    with h.container.tenant_session_scope(tid) as b1_sess:
        telem_row = b1_sess.scalar(
            select(TenantUserTelemetryModel).where(
                TenantUserTelemetryModel.tenant_id == tid,
                TenantUserTelemetryModel.user_id == uid,
            )
        )
        assert telem_row is not None and telem_row.median_dq1 is not None

    user_profiler = h.container.learning_flywheel.get_style_profiler_for_user(tid, uid)
    next_composed = await compose_voice_gist_draft(
        thread_id=thr_arjun_id,
        parent_subject="Friday Sync Slot",
        to_handles=("arjun@nova.in",),
        recipient_tiers=(RelationshipTier.CLIENT,),
        recipient_contact_id=arjun_c.contact_id,
        recipient_display_name="Arjun Mehta",
        owner_display_name="MG",
        raw_voice_gist="Confirmed for Friday 10:00 AM to review the pump maintenance schedule",
        style_profiler=user_profiler,
        now_utc=h.clock.now_utc(),
    )
    next_dq1 = compute_dq1_edit_distance(next_composed.staged_draft.body_text, trimmed_owner_body)
    assert next_dq1 <= 0.15

    # ── Sub-Flow B: Native Gmail Direct-Send Auto-Invalidation (`SUPERSEDED_BY_EXTERNAL_SEND`) ──
    t_1420 = datetime(2026, 12, 3, 14, 20, tzinfo=timezone.utc)
    h.clock.set_utc(t_1420)
    ev_505 = await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="buyer@client505.in",
            sender_display_name="Buyer 505",
            subject="Dispatch ETA on Order #505",
            body_text="Please share dispatch ETA for Order #505.",
            external_msg_id="j53_in_505",
            external_thread_id="thread_505",
            occurred_at_utc=t_1420,
            user_id=uid,
        )
    )
    thr_505_id = str(ev_505["thread_id"])

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        d_repo = DraftAndChaseRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        draft_99 = d_repo.stage_or_bump_draft(
            _make_staged_draft(
                draft_id="draft_99",
                thread_id=thr_505_id,
                to_handles=("buyer@client505.in",),
                subject="Re: Dispatch ETA on Order #505",
                body_text="Hi,\n\nOrder #505 dispatches tomorrow morning.\n\nRegards,\nMahendra",
            ),
            now_utc=t_1420,
        )
    assert draft_99.status == DraftStatus.STAGED

    card_tok_505 = h.mint_card_token(user_id=uid, thread_id=thr_505_id)

    # Owner replies directly inside native Gmail on thread_505 at 14:20; Poller runs at 14:21
    h.advance_time(minutes=1)
    h.mail_port.external_sent_threads.add("thread_505")
    h.mail_port.history_deltas.append(
        h.make_email_envelope(
            sender_handle="mahendra@apexindustrial.in",
            sender_display_name="Mahendra Gurav",
            to_handles=("buyer@client505.in",),
            subject="Re: Dispatch ETA on Order #505",
            body_text="Hi,\n\nDispatched via BlueDart AWB #99102 today.\n\nThanks,\nMG",
            external_msg_id="j53_gmail_native_sent_505",
            external_thread_id="thread_505",
            direction=EventDirection.OUTBOUND,
            occurred_at_utc=t_1420,
            user_id=uid,
        )
    )
    poll_out = await h.container.poller_daemon.poll_user_once(tid, uid)
    assert poll_out["superseded_drafts"] >= 1
    await h.container.enrichment_worker.drain_user_queue(tid, uid)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
        d_repo = DraftAndChaseRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        c_repo = ContactAndIdentityRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        refreshed_99 = d_repo.get_draft(draft_99.draft_id)
        assert refreshed_99 is not None
        assert refreshed_99.status == DraftStatus.SUPERSEDED_BY_EXTERNAL_SEND
        buyer_c = c_repo.get_by_handle("buyer@client505.in")
        assert buyer_c is not None and buyer_c.email_style is not None
        assert int(buyer_c.email_style.get("sample_count", 0)) >= 1

    # Card reflects superseded state and rejects late [Approve & Send] tap with HTTP 409 (`0` duplicate send!)
    card_state_resp = h.client.get(
        f"/mail/triage/{card_tok_505}", headers={"Accept": "application/json"}
    )
    assert card_state_resp.status_code == 200
    assert card_state_resp.json()["superseded_by_external_send"] is True
    csrf_505 = card_state_resp.cookies.get("csrf_token") or ""

    late_approve = h.client.post(
        f"/mail/triage/{card_tok_505}/approve",
        json={
            "draft_id": draft_99.draft_id,
            "expected_draft_version": draft_99.draft_version,
            "dispatch_mode": DraftDispatchMode.SEND_30S_UNDO.value,
            "csrf_token": csrf_505,
        },
        headers={"X-CSRF-Token": csrf_505},
    )
    assert late_approve.status_code == 409
    assert len(h.mail_port.sent_messages) == 0
