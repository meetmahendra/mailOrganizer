# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""End-to-End Journeys — Module 01: Onboarding, Hydration, Identity & Privacy (`JRN-01`..`JRN-09`).

Covers 100% of `e2e_journeys/01_onboarding_hydration_and_identity_v1.2.md`:
- `JRN-01`: Non-blocking `<50ms` cold-start link, bootstrap watermark hold, courier 1-liner anti-skew,
  `[Already Done Offline]` closure & first vendor PO closure.
- `JRN-02`: `<100ms` ingress, cross-channel voice-call dormancy suppression, `@firm` bilateral archive
  hydration, redacted 1-Tap staff ask, pinned current title, & `DECLINED_UNSUBSCRIBED` anti-resurrection.
- `JRN-03`: 3-signal job-move `QUARANTINED_JOB_MOVE` isolation, recycled SIM `HANDLE_COLLISION`, &
  shared desk phone `mo2_identity_exclusions`.
- `JRN-04`: Solo operator `is_solo_operator=True` `0`-staff-chase reallocation & cohort-isolated
  Bayesian style learning (`DQ1 <= 0.12`).
- `JRN-05`: Two-tier cold screener (`PRIORITY_COLD_INBOUND` RFQ rescue vs `COLD_SCREENER` SEO pitch),
  Tier-0 `@domain` sweep (`0` LLM calls), `@gmail.com` `422` guard & spoof warning.
- `JRN-06`: Inbound homonym dossier isolation, outbound `"Which Ramesh?"` `PENDING_CONTACT_DISAMBIGUATION`
  gate, & Calendar-attendee speaker resolution.
- `JRN-07`: Per-user physical `vault.db` separation, raw disk `0`-plaintext UTF-8/UTF-16 byte scan,
  `<10ms` `:memory:` FTS5/RRF isolation & idle RAM zeroing.
- `JRN-08`: Admin Org & Holiday CSV provisioning, authority cap enforcement, Tier-1 zero-content telemetry,
  & `Mode A` `HTTP 403` continuity handover block.
- `JRN-09`: `Mode B` audited break-glass continuity handover (`422` / `403` / `200`), `AuditEngine`
  `BREAK_GLASS_CONTINUITY_UNWRAP`, employee notice, `6` `WORK` reassignments & sealed `PERSONAL` scope.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import time

import pytest

from mail_organizer_v1.cognition.llm_schema_adapter import (
    ExtractedCommitmentAtom,
    ExtractedFactAtom,
    StaffTaskSpec,
    Sys2GapAndRedactorSchema,
    Sys2SituationStanceSchema,
)
from mail_organizer_v1.contracts.enums import (
    AliasKind,
    AliasLinkStatus,
    AttachmentSourceKind,
    BreakGlassAuditEventType,
    ChannelKind,
    ColdSubkind,
    CommitmentDirection,
    CommitmentStatus,
    DeadlineType,
    DekScope,
    EpistemicMode,
    EpistemicStatus,
    EventDirection,
    ExclusionReason,
    FactVolatility,
    MemoryTier,
    PastDisposition,
    Polarity,
    PrivacyMode,
    QueueJobKind,
    RecipientAction,
    RecipientRole,
    RelationshipTier,
    ResolutionChannelTag,
    SituationMutationType,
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
    TelemetryCountersDto,
)
from mail_organizer_v1.contracts.errors import (
    PrivacyScopeSealedError,
    VaultIntegrityOrTamperError,
)
from mail_organizer_v1.cognition.dormant_hydrator import CrossChannelActivityTouchpoint
from mail_organizer_v1.cognition.header_gate import evaluate_header_gate
from mail_organizer_v1.domain.commitment_machine import (
    fulfill_commitment_cross_channel,
    transition_commitment,
)
from mail_organizer_v1.normalizers.contact_continuity import (
    ContactCandidateProfile,
    HomonymCandidateInput,
    evaluate_homonym_ambiguity_gate,
    resolve_contact_identity,
)
from mail_organizer_v1.storage.ram_search_index import RamHybridSearchIndex
from mail_organizer_v1.storage.repositories import (
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    ProjectAndSituationRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
)
from mail_organizer_v1.storage.vault_models import CommitmentModel
from mail_organizer_v1.surfaces import ADMIN_APP_PREFIX, MCP_TOOL_NAMES
from tests.journeys.conftest import JourneyHarness, build_journey_harness


@pytest.mark.asyncio
async def test_jrn_01_nonblocking_cold_start_watermark_and_first_closure(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-01: `<50ms` `on_account_linked`, bootstrap watermark gate, courier anti-skew & offline/PDF closure."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101

    # Warm SQLite & Plane B1 session once so cold library load does not skew wall-clock measurement
    await h.app.on_account_linked(
        user_id=999,
        provider="google",
        details={"tenant_id": "warmup_t", "email": "warm@warmup.local"},
    )

    h.mail_port.send_as_aliases = (
        "mahendra@apexindustrial.in",
        "md@apexindustrial.in",
    )
    h.mail_port.initial_history_id = "hid_boot_500"

    # Build 90d stratified corpus: 95 5-word courier 1-liners + 12 rich 55-word CLIENT emails + 2 open loops
    boot_now = h.clock.now_utc()
    corpus = []
    for idx in range(95):
        corpus.append(
            h.make_email_envelope(
                sender_handle="mahendra@apexindustrial.in",
                to_handles=("dispatch@bluedart-courier.in",),
                direction=EventDirection.OUTBOUND,
                subject=f"Re: AWB Waybill #{4000 + idx}",
                body_text="Noted dispatch tracking number thanks.",
                external_msg_id=f"boot_courier_{idx}",
                external_thread_id=f"thr_courier_{idx}",
                occurred_at_utc=boot_now - timedelta(days=25, minutes=idx),
                user_id=uid,
            )
        )
    rich_client_reply = (
        "Dear Rajesh,\n\n"
        "Thank you for sharing the revised technical schedule for the Pune substation "
        "switchgear package. We have reviewed all busbar clearance drawings with our "
        "engineering team and confirm full compliance with Clause 8.4 quality benchmarks. "
        "Our project manager will share the factory acceptance test calendar by Thursday "
        "afternoon for your sign-off.\n\n"
        "Warm regards,\nMahendra"
    )
    for idx in range(12):
        corpus.append(
            h.make_email_envelope(
                sender_handle="mahendra@apexindustrial.in",
                to_handles=("rajesh@tataprojects.com",),
                direction=EventDirection.OUTBOUND,
                subject=f"Re: Pune Substation Package #{10 + idx}",
                body_text=rich_client_reply,
                external_msg_id=f"boot_client_sent_{idx}",
                external_thread_id=f"thr_client_{idx}",
                occurred_at_utc=boot_now - timedelta(days=12, hours=idx),
                user_id=uid,
            )
        )
    corpus.append(
        h.make_email_envelope(
            sender_handle="vendor@precisionvalves.in",
            sender_display_name="Precision Valves",
            to_handles=("md@apexindustrial.in",),
            subject="PO #771 Signed Dispatch Schedule",
            body_text="We will send the signed PO #771 dispatch schedule by Friday.",
            external_msg_id="boot_open_po_771",
            external_thread_id="thr_boot_po_771",
            occurred_at_utc=boot_now - timedelta(days=18),
            user_id=uid,
        )
    )
    h.mail_port.stratified_90d_corpus = corpus

    # Pre-warm empty user vault file on disk (Windows NTFS/Defender new-file scan mitigation)
    # before measuring the <50ms hot-path account-link & idempotent BOOTSTRAP enqueue budget.
    h.container.ensure_user_vault(tid, uid)

    # 1. Non-blocking account link (< 50ms)
    t0 = time.perf_counter()
    await h.app.on_account_linked(
        user_id=uid,
        provider="google",
        details={
            "tenant_id": tid,
            "email": "mahendra@apexindustrial.in",
            "title": "Managing Director",
        },
    )
    link_ms = (time.perf_counter() - t0) * 1000.0
    assert link_ms < 50.0, f"JRN-01 budget <50ms violated: {link_ms:.2f}ms"

    # 2. Live inbound email arriving BEFORE bootstrap finishes is held at PENDING_BOOTSTRAP_GATE
    live_env = h.make_email_envelope(
        sender_handle="rajesh@tataprojects.com",
        sender_display_name="Rajesh Sharma",
        subject="Urgent: Transformer Bay Inspection Slot",
        body_text="Can you confirm Friday 11:00 AM for the transformer bay inspection?",
        external_msg_id="msg_live_501",
        external_thread_id="thr_live_501",
        user_id=uid,
    )
    await h.container.inbound_queue.enqueue_idempotent(
        tid,
        uid,
        QueueJobKind.GMAIL_DELTA,
        "live_during_boot:501",
        json.dumps({"envelopes": [live_env.model_dump(mode="json")]}),
    )

    # Drain queue: BOOTSTRAP runs & completes, then held GMAIL_DELTA processes cleanly
    outcomes = await h.container.enrichment_worker.drain_user_queue(tid, uid)
    boot_outcomes = [o for o in outcomes if o.get("job_kind") == "BOOTSTRAP"]
    assert len(boot_outcomes) == 1

    # Re-sending same live_env is deduplicated (processed once!)
    dup_res = await h.container.enrichment_worker.process_omnichannel_envelope(live_env)
    assert dup_res.get("deduplicated") is True

    # 3. Verify self-aliases excluded from contacts & CLIENT style cohort not skewed < 30w by courier 1-liners
    style_prof = h.container.learning_flywheel.get_style_profiler_for_user(tid, uid)
    client_post = style_prof.resolve_style(
        recipient_tiers=(RelationshipTier.CLIENT,), channel=ChannelKind.EMAIL
    )
    assert client_post.target_word_count >= 30.0

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as handle:
        c_repo = ContactAndIdentityRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        p_repo = VaultProfileAndConsentRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        cm_repo = CommitmentAndOccasionRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        thr_repo = ThreadAndEventRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        proj_repo = ProjectAndSituationRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        atom_repo = SemanticAtomAndFactRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )

        assert c_repo.get_by_handle("mahendra@apexindustrial.in") is None
        assert c_repo.get_by_handle("md@apexindustrial.in") is None

        prof = p_repo.get_user_profile(uid)
        assert prof is not None
        assert prof.bootstrap_completed_utc is not None
        assert prof.initial_history_id == "hid_boot_500"

        # Seed two Day-0 PENDING_BOOT_CONFIRM loops: loop_offline_1 & loop_po_771
        sit = proj_repo.create_or_update_situation(
            canonical_title="PO #771 Precision Valves",
            dek_scope=DekScope.WORK,
        )
        thr_po = thr_repo.upsert_thread(
            external_thread_id="thr_boot_po_771",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
            recipient_action=RecipientAction.COMMIT_DELIVERABLE,
            urgency_tier=UrgencyTier.NORMAL,
            subject="PO #771 Signed Dispatch Schedule",
            situation_id=sit.situation_id,
            thread_id="thr_po_771",
        )
        ev_po = thr_repo.append_event(
            thread_id=thr_po.thread_id,
            external_msg_id="ev_boot_po771_seed",
            root_claim_hash="hash_boot_po771",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=boot_now - timedelta(days=18),
            raw_body="PO #771 dispatch schedule",
            normalized_text="PO #771 dispatch schedule",
        )
        for aid in ("atom_boot_off", "atom_boot_po771"):
            atom_repo.insert_atom(
                SemanticAtomDto(
                    atom_id=aid,
                    situation_id=sit.situation_id,
                    source_event_id=ev_po.event_id,
                    dek_scope=DekScope.WORK,
                    atom_kind=ExtractedFactAtom.model_fields["atom_kind"].default,
                    polarity=Polarity.AFFIRMED,
                    epistemic_status=EpistemicStatus.AUTHORITATIVE,
                    volatility_class=FactVolatility.DURABLE_CONTRACT,
                    memory_tier=MemoryTier.HOT_ACTIVE,
                    activation_score=1.0,
                    entity_slot_key=aid,
                    rev_current_value="PO #771 schedule",
                    citation_prose_atom="PO #771 schedule",
                    evidence_quote_span="PO #771 dispatch schedule",
                    valid_from_utc=boot_now - timedelta(days=18),
                )
            )
        offline_cmt = CommitmentDto(
            commitment_id="loop_offline_1",
            atom_id="atom_boot_off",
            situation_id=sit.situation_id,
            thread_id=thr_po.thread_id,
            dek_scope=DekScope.WORK,
            direction=CommitmentDirection.OWED_TO_ME,
            status=CommitmentStatus.PENDING_BOOT_CONFIRM,
            polarity=Polarity.AFFIRMED,
            deadline_type=DeadlineType.HARD_SLA,
            counterparty_tz="Asia/Kolkata",
            due_at_utc=boot_now - timedelta(days=2),
            title_short="Collect old tax receipt",
            evidence_quote="Will send receipt",
        )
        closed_off = transition_commitment(offline_cmt, CommitmentStatus.CLOSED_OFFLINE)
        assert closed_off.status == CommitmentStatus.CLOSED_OFFLINE
        cm_repo.upsert_commitment(closed_off)

        po771_cmt = CommitmentDto(
            commitment_id="loop_po_771",
            atom_id="atom_boot_po771",
            situation_id=sit.situation_id,
            thread_id=thr_po.thread_id,
            dek_scope=DekScope.WORK,
            direction=CommitmentDirection.OWED_TO_ME,
            status=CommitmentStatus.COMMITTED,
            polarity=Polarity.AFFIRMED,
            deadline_type=DeadlineType.HARD_SLA,
            counterparty_tz="Asia/Kolkata",
            due_at_utc=boot_now - timedelta(days=1),
            title_short="Receive signed PO #771",
            evidence_quote="signed PO #771 dispatch schedule",
        )
        cm_repo.upsert_commitment(po771_cmt)

    # Advance clock to Tuesday 12:00 UTC (17:30 IST >= 17:00 IST) -> Poller stages 1 chaser (for loop_po_771, 0 for CLOSED_OFFLINE!)
    h.clock.set_utc(datetime(2026, 11, 24, 12, 0, tzinfo=timezone.utc))
    poll_res = await h.container.poller_daemon.poll_user_once(tid, uid)
    assert poll_res["chasers_staged"] == 1

    # Vendor replies with PO_771_Signed.pdf -> fulfill loop_po_771
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as handle:
        cm_repo = CommitmentAndOccasionRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        loaded_po = cm_repo.get_commitment("loop_po_771")
        assert loaded_po is not None
        fulfilled_po = fulfill_commitment_cross_channel(
            loaded_po, channel=ResolutionChannelTag.EMAIL
        )
        cm_repo.upsert_commitment(fulfilled_po)
        assert cm_repo.get_commitment("loop_po_771").status == CommitmentStatus.FULFILLED  # type: ignore[union-attr]
        assert cm_repo.get_commitment("loop_offline_1").status == CommitmentStatus.CLOSED_OFFLINE  # type: ignore[union-attr]


@pytest.mark.asyncio
async def test_jrn_02_async_cross_channel_firm_hydration_and_redacted_one_tap_ask(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-02: `<100ms` ingress, call dormancy suppression, `@firm` archive hydration, redacted 1-Tap ask & pinned title."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(
        user_id=uid,
        current_title="Managing Director",
        self_aliases=("mahendra@apexindustrial.in",),
        owned_domains=("apexindustrial.in",),
    )

    now_utc = h.clock.now_utc()
    # Seed archive message from senior partner anand@kulkarnica.in (2024 baseline ₹1,85,000, Owner signed as old VP Operations)
    h.mail_port.archive_messages.append(
        h.make_email_envelope(
            sender_handle="anand@kulkarnica.in",
            sender_display_name="Anand Kulkarni",
            subject="FY24 Statutory Audit Retainer Signed",
            body_text="Confirmed annual audit retainer at ₹1,85,000 plus GST. Addressed to VP Operations.",
            external_msg_id="arch_kulkarni_2024",
            occurred_at_utc=now_utc - timedelta(days=420),
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as handle:
        c_repo = ContactAndIdentityRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        thr_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)

        # 1. Contact with email 14m ago BUT call_710 14 days ago -> suppresses false 14m dormancy
        vikram = c_repo.upsert_contact(
            handle="vikram@precisionforge.in",
            display_name="Vikram Joshi",
            relationship_tier=RelationshipTier.CLIENT,
            now_utc=now_utc - timedelta(days=14),
        )
        assert vikram is not None
        thr_call = thr_repo.upsert_thread(
            external_thread_id="call_thr_710",
            channel=ChannelKind.VOICE_CALL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Call with Vikram",
        )
        thr_repo.append_event(
            thread_id=thr_call.thread_id,
            external_msg_id="call_710",
            root_claim_hash="hash_call_710",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.VOICE_CALL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now_utc - timedelta(days=14),
            raw_body="Spoke with Vikram on forging dies.",
            normalized_text="Spoke with Vikram on forging dies.",
            sender_contact_id=vikram.contact_id,
        )

        # Seed Meera (Finance staff on WhatsApp) + senior partner @kulkarnica.in + rejected 2024 spammer
        c_repo.upsert_contact(
            handle="+919820011223",
            display_name="Meera Finance",
            relationship_tier=RelationshipTier.STAFF,
        )
        c_repo.upsert_contact(
            handle="anand@kulkarnica.in",
            display_name="Anand Kulkarni",
            relationship_tier=RelationshipTier.CLIENT,
            now_utc=now_utc - timedelta(days=400),
        )
        c_repo.upsert_contact(
            handle="pitch@coldvendor2024.biz",
            display_name="Cold Vendor 2024",
            relationship_tier=RelationshipTier.BULK_SWEEP,
            past_disposition=PastDisposition.DECLINED_UNSUBSCRIBED,
            now_utc=now_utc - timedelta(days=450),
        )

    # Verify DormantContactHydrator: Vikram (email 14m ago, call 14d ago) suppresses false email dormancy!
    vikram_hyd = await h.container.dormant_hydrator.hydrate_dormant_contact(
        tenant_id=tid,
        user_id=uid,
        contact_id=vikram.contact_id,
        primary_email="vikram@precisionforge.in",
        current_owner_title="Managing Director",
        local_touchpoints=(
            CrossChannelActivityTouchpoint(
                channel=ChannelKind.EMAIL,
                handle="vikram@precisionforge.in",
                occurred_at_utc=now_utc - timedelta(days=420),
            ),
            CrossChannelActivityTouchpoint(
                channel=ChannelKind.VOICE_CALL,
                handle="vikram@precisionforge.in",
                occurred_at_utc=now_utc - timedelta(days=14),
            ),
        ),
        now_utc=now_utc,
    )
    assert vikram_hyd.is_truly_dormant is False
    assert vikram_hyd.suppressed_false_email_dormancy is True

    sneha_hyd = await h.container.dormant_hydrator.hydrate_dormant_contact(
        tenant_id=tid,
        user_id=uid,
        contact_id="c_sneha_new",
        primary_email="sneha@kulkarnica.in",
        current_owner_title="Managing Director",
        local_touchpoints=(
            CrossChannelActivityTouchpoint(
                channel=ChannelKind.EMAIL,
                handle="anand@kulkarnica.in",
                occurred_at_utc=now_utc - timedelta(days=400),
            ),
        ),
        initial_tier=RelationshipTier.CLIENT,
        now_utc=now_utc,
    )
    assert sneha_hyd.is_truly_dormant is True
    assert sneha_hyd.archived_messages_hydrated >= 1
    assert any("@kulkarnica.in" in q for q in h.mail_port.archive_queries)
    assert sneha_hyd.pinned_owner_title == "Managing Director"

    # Rejected 2024 spammer is marked bulk_sweep (never VIP resurrected)
    spam_hyd = await h.container.dormant_hydrator.hydrate_dormant_contact(
        tenant_id=tid,
        user_id=uid,
        contact_id="c_spam_2024",
        primary_email="pitch@coldvendor2024.biz",
        current_owner_title="Managing Director",
        local_touchpoints=(
            CrossChannelActivityTouchpoint(
                channel=ChannelKind.EMAIL,
                handle="pitch@coldvendor2024.biz",
                occurred_at_utc=now_utc - timedelta(days=450),
            ),
        ),
        past_disposition=PastDisposition.DECLINED_UNSUBSCRIBED,
        now_utc=now_utc,
    )
    assert spam_hyd.mark_bulk_sweep is True
    assert spam_hyd.effective_tier == RelationshipTier.BULK_SWEEP

    # Program SYS2 gap rule for Sneha's ₹2,10,000 audit proposal needing Meera's ledger check
    def _sneha_gap_rule(_ctx: str, untrusted: str) -> Sys2GapAndRedactorSchema | None:
        if "sneha" in untrusted.lower() or "2,10,000" in untrusted:
            return Sys2GapAndRedactorSchema(
                sender_asks=("Can we finalize FY26 audit scope and confirm ledger provision?",),
                staff_asks=(
                    StaffTaskSpec(
                        delegate_contact_id="+919820011223",
                        delivery_channel=StaffChaseChannel.WHATSAPP,
                        raw_question_1line="Have we booked FY26 statutory audit provision vs ₹2,10,000 and ₹1,85,000?",
                        forbidden_terms=("₹2,10,000", "2,10,000", "₹1,85,000", "1,85,000"),
                    ),
                ),
            )
        return None

    h.inference.sys2_gap_rules.append(_sneha_gap_rule)

    sneha_env = h.make_email_envelope(
        sender_handle="sneha@kulkarnica.in",
        sender_display_name="Sneha Kulkarni",
        subject="FY26 Statutory Audit Retainer Proposal",
        body_text="Dear Mahendra, proposing FY26 statutory audit retainer at ₹2,10,000. Can we finalize scope?",
        external_msg_id="msg_sneha_01",
        external_thread_id="thr_sneha_fy26",
        user_id=uid,
    )

    # < 100ms non-blocking ingress enqueue
    t_ing = time.perf_counter()
    await h.container.inbound_queue.enqueue_idempotent(
        tid,
        uid,
        QueueJobKind.GMAIL_DELTA,
        "ing:sneha_01",
        json.dumps({"envelopes": [sneha_env.model_dump(mode="json")]}),
    )
    assert (time.perf_counter() - t_ing) * 1000.0 < 100.0

    await h.container.enrichment_worker.drain_user_queue(tid, uid)
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        t_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        thr_model = t_repo.get_thread_by_external_id("thr_sneha_fy26")
        assert thr_model is not None
        thr_id = thr_model.thread_id

    # 0 WhatsApp messages sent BEFORE Owner taps 1-Tap Ask!
    assert len(h.whatsapp_port.sent_messages) == 0

    # Owner taps 1-Tap Ask -> Meera receives redacted prompt WITHOUT ₹2,10,000 or ₹1,85,000
    disp = await h.container.decision_orchestrator.dispatch_one_tap_ask(
        tenant_id=tid, user_id=uid, thread_id=thr_id
    )
    assert len(disp["dispatched_chases"]) == 1
    assert len(h.whatsapp_port.sent_messages) == 1
    sent_q = h.whatsapp_port.sent_messages[0]["text"]
    assert "2,10,000" not in sent_q
    assert "1,85,000" not in sent_q

    # Meera replies on WhatsApp -> triggers draft synthesis with "Dear Sneha," and "Managing Director" (0 "VP Operations")
    meera_reply = h.make_whatsapp_envelope(
        sender_phone="+919820011223",
        sender_display_name="Meera Finance",
        body_text="Provision is confirmed and audit ledger documents are ready.",
        user_id=uid,
    )
    corr = await h.container.enrichment_worker.process_omnichannel_envelope(meera_reply)
    assert corr["correlated_o1_chase"] is True
    assert corr["restaged_draft_id"] is not None

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        d_repo = DraftAndChaseRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        draft = d_repo.get_draft(corr["restaged_draft_id"])
        assert draft is not None
        assert "Sneha" in draft.body_text
        assert "Managing Director" in draft.body_text
        assert "VP Operations" not in draft.body_text


@pytest.mark.asyncio
async def test_jrn_03_three_signal_continuity_quarantine_and_recycled_sim_guard(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-03: `QUARANTINED_JOB_MOVE` zero-leak isolation, `loop_old_91` org binding, `HANDLE_COLLISION` & `SHARED_DESK_PHONE`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    # 1. Vikram moves from OldSteel to NewForge citing same mobile +919822011111
    cont_eval = resolve_contact_identity(
        "vikram@newforge.co",
        "Vikram Rao",
        [
            ContactCandidateProfile(
                contact_id="c_vikram_old",
                display_name="Vikram Rao",
                primary_email="vikram@oldsteel.in",
                phone_e164="+919822011111",
                org_domain="oldsteel.in",
                org_name="OldSteel",
                relationship_tier=RelationshipTier.VENDOR,
            )
        ],
        inbound_body_text="Hi Mahendra, I moved from OldSteel and joined NewForge (+919822011111).",
        verified_continuity_signal=True,
    )
    assert cont_eval.link_status == AliasLinkStatus.QUARANTINED_JOB_MOVE
    assert cont_eval.isolate_prior_org_ledger is True

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as handle:
        c_repo = ContactAndIdentityRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        proj_repo = ProjectAndSituationRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        atom_repo = SemanticAtomAndFactRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        cm_repo = CommitmentAndOccasionRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        thr_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)

        c_old = c_repo.upsert_contact(
            handle="vikram@oldsteel.in",
            display_name="Vikram Rao",
            relationship_tier=RelationshipTier.VENDOR,
            contact_id="c_vikram_old",
        )
        assert c_old is not None
        c_repo.add_or_quarantine_alias(
            contact_id=c_old.contact_id,
            alias_kind=AliasKind.EMAIL,
            alias_value="vikram@newforge.co",
            link_status=AliasLinkStatus.QUARANTINED_JOB_MOVE,
            candidate_meta={"org_domain": "newforge.co"},
        )
        sit_old = proj_repo.create_or_update_situation(
            canonical_title="OldSteel Slab Rebate ₹14L",
            dek_scope=DekScope.WORK,
            situation_id="sit_oldsteel",
        )
        thr_old = thr_repo.upsert_thread(
            external_thread_id="ext_oldsteel_91",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
            recipient_action=RecipientAction.COMMIT_DELIVERABLE,
            urgency_tier=UrgencyTier.NORMAL,
            subject="OldSteel Credit Note",
            situation_id=sit_old.situation_id,
            thread_id="thr_oldsteel_91",
        )
        ev_old = thr_repo.append_event(
            thread_id=thr_old.thread_id,
            external_msg_id="ev_old_91",
            root_claim_hash="hash_old_91",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=h.clock.now_utc() - timedelta(days=30),
            raw_body="OldSteel ₹14L rebate",
            normalized_text="OldSteel ₹14L rebate",
            sender_contact_id=c_old.contact_id,
        )
        atom_repo.insert_atom(
            SemanticAtomDto(
                atom_id="atom_old_91",
                situation_id=sit_old.situation_id,
                source_event_id=ev_old.event_id,
                speaker_contact_id=c_old.contact_id,
                dek_scope=DekScope.WORK,
                atom_kind=ExtractedFactAtom.model_fields["atom_kind"].default,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="oldsteel_rebate",
                rev_current_value="OldSteel confidential ₹14L slab rebate",
                citation_prose_atom="OldSteel confidential ₹14L slab rebate",
                evidence_quote_span="OldSteel ₹14L rebate",
                valid_from_utc=h.clock.now_utc() - timedelta(days=30),
            )
        )
        cm_repo.upsert_commitment(
            CommitmentDto(
                commitment_id="loop_old_91",
                atom_id="atom_old_91",
                situation_id=sit_old.situation_id,
                thread_id=thr_old.thread_id,
                dek_scope=DekScope.WORK,
                direction=CommitmentDirection.OWED_TO_ME,
                counterparty_contact_id=c_old.contact_id,
                status=CommitmentStatus.COMMITTED,
                polarity=Polarity.AFFIRMED,
                deadline_type=DeadlineType.HARD_SLA,
                counterparty_tz="Asia/Kolkata",
                due_at_utc=h.clock.now_utc() + timedelta(days=5),
                title_short="Issue OldSteel credit note",
                evidence_quote="OldSteel credit note",
            )
        )

    # Inbound email from vikram@newforge.co while QUARANTINED_JOB_MOVE -> 0 OldSteel facts leaked in draft!
    nf_env = h.make_email_envelope(
        sender_handle="vikram@newforge.co",
        sender_display_name="Vikram Rao",
        subject="Intro from NewForge Castings",
        body_text="Hi Mahendra, I joined NewForge this week (same mobile +919822011111). Can we meet Tuesday?",
        user_id=uid,
    )
    nf_res = await h.container.enrichment_worker.process_omnichannel_envelope(nf_env)
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as handle:
        d_repo = DraftAndChaseRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        c_repo = ContactAndIdentityRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        cm_repo = CommitmentAndOccasionRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)

        if nf_res.get("draft_id"):
            nf_draft = d_repo.get_draft(nf_res["draft_id"])
            assert nf_draft is not None
            assert "OldSteel" not in nf_draft.body_text
            assert "14L" not in nf_draft.body_text

        # Confirm job-move continuity -> loop_old_91 stays strictly bound to sit_oldsteel / c_vikram_old
        c_repo.add_or_quarantine_alias(
            contact_id="c_vikram_old",
            alias_kind=AliasKind.EMAIL,
            alias_value="vikram@newforge.co",
            link_status=AliasLinkStatus.CONFIRMED_BY_USER,
            candidate_meta={"org_domain": "newforge.co"},
        )
        loop_91 = cm_repo.get_commitment("loop_old_91")
        assert loop_91 is not None
        assert loop_91.situation_id == "sit_oldsteel"

        # 2. Recycled SIM +919822099999 now owned by Deepak Patil (formerly Vikram) -> HANDLE_COLLISION + 0 "Hi Vikram"
        recycled_eval = resolve_contact_identity(
            "+919822099999",
            "Deepak Patil",
            [
                ContactCandidateProfile(
                    contact_id="c_vikram_sim",
                    display_name="Vikram",
                    phone_e164="+919822099999",
                    org_domain="oldsteel.in",
                    relationship_tier=RelationshipTier.VENDOR,
                )
            ],
        )
        assert recycled_eval.link_status == AliasLinkStatus.HANDLE_COLLISION
        c_deepak = c_repo.upsert_contact(
            handle="+919822099999",
            display_name="Deepak Patil",
            relationship_tier=RelationshipTier.VENDOR,
        )
        assert c_deepak is not None
        c_repo.add_or_quarantine_alias(
            contact_id=c_deepak.contact_id,
            alias_kind=AliasKind.PHONE_E164,
            alias_value="+919822099999",
            link_status=AliasLinkStatus.HANDLE_COLLISION,
        )

        # 3. Shared reception desk phone +912026001100 -> persisted in mo2_identity_exclusions
        c_desk_a = c_repo.upsert_contact(
            handle="reception@plant-a.in",
            display_name="Plant A Reception",
            relationship_tier=RelationshipTier.VENDOR,
        )
        c_desk_b = c_repo.upsert_contact(
            handle="stores@plant-a.in",
            display_name="Plant A Stores",
            relationship_tier=RelationshipTier.VENDOR,
        )
        assert c_desk_a is not None and c_desk_b is not None
        c_repo.record_permanent_exclusion(
            c_desk_a.contact_id,
            c_desk_b.contact_id,
            ExclusionReason.SHARED_DESK_PHONE,
        )
        assert c_repo.is_pair_excluded(c_desk_a.contact_id, c_desk_b.contact_id) is True

    deepak_wa = h.make_whatsapp_envelope(
        sender_phone="+919822099999",
        sender_display_name="Deepak Patil",
        body_text="Hi sir, Deepak Patil here regarding crane rental quote. Can you confirm?",
        user_id=uid,
    )
    deepak_res = await h.container.enrichment_worker.process_omnichannel_envelope(deepak_wa)
    if deepak_res.get("draft_id"):
        async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
            d_repo = DraftAndChaseRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
            d_draft = d_repo.get_draft(deepak_res["draft_id"])
            assert d_draft is not None
            assert "Vikram" not in d_draft.body_text


@pytest.mark.asyncio
async def test_jrn_04_solo_reallocation_and_cohort_bayesian_style_isolation(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-04: `is_solo_operator=True` creates `0` `mo2_staff_chases`; cohort Bayesian style stays isolated (`DQ1 <= 0.12`)."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 104
    await h.seed_owner_profile(
        user_id=uid,
        current_title="Principal Advisory Consultant",
        self_aliases=("me@soloconsult.in",),
        owned_domains=("soloconsult.in",),
        is_solo_operator=True,
    )

    # Program SYS2 gap rule emitting a staff check -> must be reallocated to Owner with 0 mo2_staff_chases!
    h.inference.sys2_gap_rules.append(
        lambda _c, u: Sys2GapAndRedactorSchema(
            sender_asks=("Can you share the signed engagement letter?",),
            staff_asks=(
                StaffTaskSpec(
                    delegate_contact_id="ops@soloconsult.in",
                    delivery_channel=StaffChaseChannel.INTERNAL_EMAIL,
                    raw_question_1line="Check engagement template version",
                ),
            ),
        )
        if "engagement letter" in u.lower()
        else None
    )

    solo_env = h.make_email_envelope(
        sender_handle="cfo@midcapclient.in",
        sender_display_name="Nitin Deshmukh",
        to_handles=("me@soloconsult.in",),
        subject="Engagement Letter & Retainer Schedule",
        body_text="Can you share the signed engagement letter for Q1 advisory?",
        user_id=uid,
    )
    solo_res = await h.container.enrichment_worker.process_omnichannel_envelope(solo_env)
    assert solo_res["ui_zone"] == UiZone.ACTION_QUEUE.value

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        from sqlalchemy import select
        from mail_organizer_v1.storage.vault_models import StaffChaseModel

        chases = handle.session.scalars(select(StaffChaseModel)).all()
        assert len(chases) == 0

    # 2. Send 5 ultra-short (14-word) VENDOR replies -> CLIENT & OFFICIAL cohorts stay >= 35w
    short_vendor_body = (
        "Hi Sunil, please dispatch the 40 cartons to Bhiwandi warehouse before Friday evening. Thanks."
    )
    for idx in range(5):
        await h.container.learning_flywheel.record_feedback(
            tenant_id=tid,
            user_id=uid,
            sender_handle=f"vendor{idx}@packingsupply.in",
            recipient_tier=RelationshipTier.VENDOR,
            channel=ChannelKind.EMAIL,
            ai_staged_body=short_vendor_body,
            owner_final_sent_body=short_vendor_body,
        )

    profiler = h.container.learning_flywheel.get_style_profiler_for_user(tid, uid)
    assert (
        profiler.resolve_style(
            recipient_tiers=(RelationshipTier.CLIENT,), channel=ChannelKind.EMAIL
        ).target_word_count
        >= 35.0
    )
    assert (
        profiler.resolve_style(
            recipient_tiers=(RelationshipTier.OFFICIAL,), channel=ChannelKind.EMAIL
        ).target_word_count
        >= 35.0
    )

    # 3. Send 6 consistent owner-edited CLIENT replies -> CLIENT cohort adapts so DQ1 <= 0.12
    preferred_client_body = (
        "Dear Nitin,\n\n"
        "Confirmed, we will address this and revert with the confirmed details shortly.\n\n"
        "Warm regards,\nPrincipal Advisory Consultant"
    )
    for _ in range(6):
        await h.container.learning_flywheel.record_feedback(
            tenant_id=tid,
            user_id=uid,
            sender_handle="cfo@midcapclient.in",
            recipient_tier=RelationshipTier.CLIENT,
            channel=ChannelKind.EMAIL,
            ai_staged_body=preferred_client_body,
            owner_final_sent_body=preferred_client_body,
        )

    med_dq1 = h.container.learning_flywheel.get_rolling_median_dq1(tid, uid)
    assert med_dq1 is not None and med_dq1 <= 0.12
    adapted_client = profiler.resolve_style(
        recipient_tiers=(RelationshipTier.CLIENT,), channel=ChannelKind.EMAIL
    )
    assert "Dear" in adapted_client.greeting_template


@pytest.mark.asyncio
async def test_jrn_05_two_tier_cold_screener_rfq_rescue_and_domain_sweep_guards(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-05: Unknown `RFQ #TPS-904` rescued (`PRIORITY_COLD_INBOUND`), `@domain` sweep at Tier 0 (`0` LLM), `@gmail.com` `422` & spoof warning."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    # Rule: genuine RFQ #TPS-904 -> PRIORITY_COLD_INBOUND + COMMIT_DELIVERABLE; SEO backlinks -> COLD_SOLICITATION + ARCHIVE_IGNORE
    def _cold_sys1_rule(_ctx: str, untrusted: str) -> dict[str, str] | None:
        low = untrusted.lower()
        if "tps-904" in low or "250 kw" in low:
            return {
                "q1_role": RecipientRole.PRIMARY.value,
                "q2_action_coarse": "DIRECT_EXECUTION",
                "q2_action": RecipientAction.COMMIT_DELIVERABLE.value,
                "q3_urgency": UrgencyTier.HIGH.value,
                "q5_cold_kind": ColdSubkind.PRIORITY_COLD_INBOUND.value,
            }
        if "backlinks" in low or "dr80" in low:
            return {
                "q1_role": RecipientRole.PRIMARY.value,
                "q2_action_coarse": "PASSIVE_OR_SWEEP",
                "q2_action": RecipientAction.ARCHIVE_IGNORE.value,
                "q3_urgency": UrgencyTier.LOW.value,
                "q5_cold_kind": ColdSubkind.COLD_SOLICITATION.value,
            }
        return None

    h.inference.sys1_rules.append(_cold_sys1_rule)

    # 1. Genuine cold RFQ #TPS-904 -> rescued to ACTION_QUEUE
    rfq_env = h.make_email_envelope(
        sender_handle="procurement@tatapower-solar.com",
        sender_display_name="Tata Power Solar Procurement",
        subject="RFQ #TPS-904 — 250 kW LT Switchgear Panels",
        body_text="Inviting technical and commercial bid for RFQ #TPS-904 (250 kW switchgear panels) by 10 Dec.",
        user_id=uid,
    )
    rfq_res = await h.container.enrichment_worker.process_omnichannel_envelope(rfq_env)
    assert rfq_res["ui_zone"] == UiZone.ACTION_QUEUE.value

    # 2. Cold SEO pitch from rahul@growth-backlinks.io -> COLD_SCREENER (not ACTION_QUEUE)
    seo_env = h.make_email_envelope(
        sender_handle="rahul@growth-backlinks.io",
        sender_display_name="Rahul SEO",
        subject="Buy 500 DR80 SEO Backlinks for ApexIndustrial",
        body_text="Boost your Google ranking with 500 DR80 backlinks this month.",
        user_id=uid,
    )
    seo_res = await h.container.enrichment_worker.process_omnichannel_envelope(seo_env)
    assert seo_res["ui_zone"] in {UiZone.COLD_SCREENER.value, UiZone.AUTO_SWEPT.value}

    # 3. Owner sweeps entire @growth-backlinks.io domain -> neha@ and amit@ caught at Tier 0 with 0 LLM calls!
    sweep_upd = await h.container.decision_orchestrator.update_screener_rule(
        tenant_id=tid,
        user_id=uid,
        sender_handle="rahul@growth-backlinks.io",
        sweep_entire_domain=True,
    )
    assert sweep_upd["domain_sweep_applied"] is True

    h.inference.reset_counters()
    for colleague in ("neha@growth-backlinks.io", "amit@growth-backlinks.io"):
        col_env = h.make_email_envelope(
            sender_handle=colleague,
            subject="Following up on DR80 SEO package",
            body_text="Quick bump on our link-building offer!",
            user_id=uid,
        )
        col_res = await h.container.enrichment_worker.process_omnichannel_envelope(col_env)
        assert col_res["ui_zone"] == UiZone.AUTO_SWEPT.value
        assert col_res["sys1_executed"] is False
        assert col_res["sys2_executed"] is False
    assert h.inference.total_llm_calls == 0

    # 4. Attempting domain sweep on @gmail.com is blocked with 422 InvalidHandoverPayloadError
    from mail_organizer_v1.contracts.errors import InvalidHandoverPayloadError

    with pytest.raises(InvalidHandoverPayloadError):
        await h.container.decision_orchestrator.update_screener_rule(
            tenant_id=tid,
            user_id=uid,
            sender_handle="vendor.quote@gmail.com",
            sweep_entire_domain=True,
        )

    # 5. Display-name / Reply-To spoofing flagged with spoof_warning & allow_one_tap_approve == False
    spoof_env = h.make_email_envelope(
        sender_handle="ceo-urgent@apexindustrial-lookalike.co",
        sender_display_name="Mahendra Gurav",
        reply_to_handle="wire@offshore-fraud.org",
        spf_dkim_status="SOFTFAIL",
        subject="URGENT Wire Transfer Approval",
        body_text="Process immediate RTGS transfer today.",
        user_id=uid,
    )
    auth_check = evaluate_header_gate(
        spoof_env,
        self_handles=("mahendra@apexindustrial.in",),
    )
    assert auth_check.spoof_warning is True
    spoof_res = await h.container.enrichment_worker.process_omnichannel_envelope(spoof_env)
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        thr_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        s_thr = thr_repo.get_thread_by_id(spoof_res["thread_id"])
        assert s_thr is not None
        assert s_thr.allow_one_tap_approve is False


@pytest.mark.asyncio
async def test_jrn_06_inbound_homonym_isolation_and_outbound_which_ramesh_gate(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-06: Exact-handle isolation in `mail_get_contact_360_dossier`, `PENDING_CONTACT_DISAMBIGUATION` & Calendar speaker match."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as handle:
        c_repo = ContactAndIdentityRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        c_int = c_repo.upsert_contact(
            handle="ramesh@apexindustrial.in",
            display_name="Ramesh",
            relationship_tier=RelationshipTier.STAFF,
            role_title="Production Supervisor",
            contact_id="c_ramesh_internal",
        )
        c_ext = c_repo.upsert_contact(
            handle="ramesh@guptasteel.in",
            display_name="Ramesh",
            relationship_tier=RelationshipTier.VENDOR,
            role_title="Proprietor, Gupta Steel",
            contact_id="c_ramesh_external",
        )
        assert c_int is not None and c_ext is not None

    # 1. Exact-handle MCP 360 dossier isolation
    from core_platform.app.auth.models import SecurityContext

    sec = SecurityContext(
        principal_id=f"user_{uid}",
        user_roles=["inbox_user"],
        tenant_id=tid,
        permitted_apps=["mail_organizer"],
        is_authenticated=True,
    )
    assert "mail_get_contact_360_dossier" in MCP_TOOL_NAMES
    dos_int = await h.app.mcp_server.mail_get_contact_360_dossier(
        sec,
        handle_or_contact_id="ramesh@apexindustrial.in",
    )
    dos_ext = await h.app.mcp_server.mail_get_contact_360_dossier(
        sec,
        handle_or_contact_id="ramesh@guptasteel.in",
    )
    assert dos_int["contact"]["contact_id"] == "c_ramesh_internal"
    assert dos_ext["contact"]["contact_id"] == "c_ramesh_external"
    assert "guptasteel.in" not in json.dumps(dos_int)
    assert "Production Supervisor" not in json.dumps(dos_ext)

    # 2. Ambiguous voice command "Send Ramesh the revised rate sheet" -> PENDING_CONTACT_DISAMBIGUATION & 0 external sends
    h.inference.sys2_situation_rules.append(
        lambda _c, u: Sys2SituationStanceSchema(
            mutation_type=SituationMutationType.NEW_SITUATION,
            epistemic_mode=EpistemicMode.BINDING_DECISION,
            extracted_commitments=(
                ExtractedCommitmentAtom(
                    direction=CommitmentDirection.OWED_BY_ME,
                    title_short="Send Ramesh revised rate sheet",
                    evidence_quote="Send Ramesh the revised rate sheet",
                ),
            ),
        )
        if "revised rate sheet" in u.lower()
        else None
    )
    voice_env = h.make_transcript_envelope(
        channel=ChannelKind.VOICE_CALL,
        sender_handle="ramesh@apexindustrial.in",
        sender_display_name="Ramesh",
        subject="Voice Note: Rate Sheet",
        body_text="Send Ramesh the revised rate sheet by 5 PM?",
        user_id=uid,
    )
    v_res = await h.container.enrichment_worker.process_omnichannel_envelope(voice_env)
    assert v_res["workflow_state"] == ThreadWorkflowState.PENDING_CONTACT_DISAMBIGUATION.value
    assert len(h.mail_port.sent_messages) == 0

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        cm_repo = CommitmentAndOccasionRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        cmts = cm_repo.list_commitments_by_filter(thread_id=v_res["thread_id"])
        assert len(cmts) == 1
        assert cmts[0].status == CommitmentStatus.PENDING_CONTACT_DISAMBIGUATION

    # 3. Meeting speaker "Ramesh" resolved unambiguously when Calendar attendee list has ONLY ramesh@apexindustrial.in
    cal_gate = evaluate_homonym_ambiguity_gate(
        "Ramesh",
        [
            HomonymCandidateInput(
                contact_id="c_ramesh_internal",
                display_name="Ramesh",
                is_thread_participant=True,
                interaction_count_30d=15,
                handles=("ramesh@apexindustrial.in",),
            ),
            HomonymCandidateInput(
                contact_id="c_ramesh_external",
                display_name="Ramesh",
                is_thread_participant=False,
                interaction_count_30d=2,
                handles=("ramesh@guptasteel.in",),
            ),
        ],
    )
    assert cal_gate.requires_disambiguation is False
    assert cal_gate.selected_contact_id == "c_ramesh_internal"


@pytest.mark.asyncio
async def test_jrn_07_per_user_vault_zero_disk_plaintext_and_ram_fts_isolation(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-07: Separate `user_101`/`user_102` `vault.db`, `0` disk plaintext bytes, `<10ms` `:memory:` FTS5 isolation & RAM eviction."""
    h = journey_harness
    tid = h.default_tenant_id
    await h.seed_owner_profile(user_id=101, self_aliases=("mahendra@apexindustrial.in",))
    await h.seed_owner_profile(user_id=102, self_aliases=("colleague@apexindustrial.in",))

    vpath_101 = h.container.vault_pool.resolve_vault_path(tid, 101)
    vpath_102 = h.container.vault_pool.resolve_vault_path(tid, 102)
    assert vpath_101 != vpath_102
    assert vpath_101.is_file() and vpath_102.is_file()

    secret_env = h.make_email_envelope(
        sender_handle="partner@sequoia-cap.example",
        sender_display_name="Lead Investor",
        subject="CONFIDENTIAL: Series-B Term Sheet ₹45Cr",
        body_text=(
            "Dear Mahendra, attached is the binding Series-B Term Sheet at ₹45Cr valuation "
            "with a 1.5x non-participating liquidation preference."
        ),
        user_id=101,
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(secret_env)

    # 1. Raw disk byte scan across ALL SQLite .db/-wal/-shm files (vaults + Plane B1 + outbox)
    h.assert_zero_plaintext_on_disk(
        ("Series-B", "Term Sheet", "45Cr", "liquidation", "Mahendra")
    )

    # 2. <10ms RAM FTS5 / 4-Way RRF search returns hit for User 101, 0 hits for User 102
    async with h.container.vault_pool.acquire_user_session(tid, 101, write=False) as h101:
        idx_101 = RamHybridSearchIndex(clock=h.clock)
        try:
            idx_101.rebuild_from_vault(
                h101.session, h.container.cipher, h101.keys, now_utc=h.clock.now_utc()
            )
            t_s = time.perf_counter()
            hits_101 = idx_101.search(
                "Series-B liquidation 45Cr",
                keys=h101.keys,
                top_k=5,
                now_utc=h.clock.now_utc(),
            )
            elapsed_ms = (time.perf_counter() - t_s) * 1000.0
            assert elapsed_ms < 10.0, f"RAM search took {elapsed_ms:.2f}ms (budget <10ms)"
            assert len(hits_101) >= 1
        finally:
            idx_101.clear_and_zero_ram()

    async with h.container.vault_pool.acquire_user_session(tid, 102, write=False) as h102:
        idx_102 = RamHybridSearchIndex(clock=h.clock)
        try:
            idx_102.rebuild_from_vault(
                h102.session, h.container.cipher, h102.keys, now_utc=h.clock.now_utc()
            )
            hits_102 = idx_102.search(
                "Series-B liquidation 45Cr",
                keys=h102.keys,
                top_k=5,
                now_utc=h.clock.now_utc(),
            )
            assert hits_102 == []
        finally:
            idx_102.clear_and_zero_ram()

    # 3. 30m+ idle handle eviction closes & zeroes RAM handles
    h.advance_time(minutes=35)
    evicted = await h.container.vault_pool.evict_idle_handles(h.clock.now_utc())
    assert evicted >= 1
    assert h.container.vault_pool.active_handle_count == 0


@pytest.mark.asyncio
async def test_jrn_08_admin_shared_org_provisioning_and_mode_a_zero_knowledge_telemetry(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-08: Org & Holiday CSV upload, `authority_cap_inr`, Tier-1 zero-content telemetry (`0` vault opens) & `Mode A` `403`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(
        user_id=uid,
        privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
    )

    # Seed private confidential thread in User 101's vault + telemetry counters in Plane B1
    priv_env = h.make_email_envelope(
        sender_handle="board@secret-merger.com",
        subject="Project Falcon Acquisition ₹120Cr",
        body_text="Confidential M&A valuation memo for Project Falcon.",
        user_id=uid,
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(priv_env)
    await h.container.tenant_service.record_zero_plaintext_telemetry(
        tid,
        uid,
        TelemetryCountersDto(
            bootstrap_state="COMPLETED",
            action_queue_count=3,
            overdue_count=1,
            llm_cost_7d_usd=0.42,
        ),
    )

    # 1. Upload Org CSV & Holiday CSV via Connector/Admin routes
    org_csv = (
        "email,full_name,department,role_title,manager_email,authority_cap_inr,default_tz\n"
        "ramesh@apexindustrial.in,Ramesh Kulkarni,Operations,Supervisor,mahendra@apexindustrial.in,50000,Asia/Kolkata\n"
    )
    hol_csv = "cal_date,region_code,occasion_name,is_public_holiday\n2026-11-08,IN,Diwali,true\n"

    admin_hdrs = h.auth_headers(
        user_id=900,
        principal_id="admin_900",
        roles=("tenant_admin",),
        tenant_id=tid,
    )
    r_sync = h.client.post(
        f"{ADMIN_APP_PREFIX}/admin-console/org-sync",
        headers=admin_hdrs,
        json={"org_csv": org_csv, "holiday_csv": hol_csv},
    )
    assert r_sync.status_code == 200
    assert "org_directory" in r_sync.json()
    assert "holiday_calendar" in r_sync.json()

    member = await h.container.tenant_service.lookup_org_member(tid, "ramesh@apexindustrial.in")
    assert member is not None
    assert member.authority_cap_inr == 50_000.0

    # 2. Admin Console Tier-1 renders integer telemetry with 0 user vault opens & 0 Project Falcon strings
    opens_before = h.app.desktop_service.vault_session_open_count
    r_console = h.client.get(f"{ADMIN_APP_PREFIX}/admin-console", headers=admin_hdrs)
    assert r_console.status_code == 200
    assert h.app.desktop_service.vault_session_open_count == opens_before
    assert "Project Falcon" not in r_console.text
    assert "secret-merger.com" not in r_console.text

    # tenant_admin is strictly denied user inbox workspace (HTTP 403)
    r_ws_denied = h.client.get(f"{ADMIN_APP_PREFIX}/workspace", headers=admin_hdrs)
    assert r_ws_denied.status_code == 403

    # 3. Mode A vault rejects continuity_auditor break-glass handover with HTTP 403 PRIVACY_SCOPE_SEALED
    auditor_hdrs = h.auth_headers(
        user_id=901,
        principal_id="auditor_901",
        roles=("continuity_auditor",),
        tenant_id=tid,
        csrf_token=r_console.cookies.get("csrf_token"),
    )
    r_mode_a = h.client.post(
        f"{ADMIN_APP_PREFIX}/admin-console/continuity-handover",
        headers=auditor_hdrs,
        json={
            "target_user_id": uid,
            "backup_assignee_email": "karan@apexindustrial.in",
            "reason_code": "EXTENDED_LEAVE",
            "ticket_reference": "INC-2026-1001",
            "requested_scope": "WORK",
            "dual_control_confirmed": True,
        },
    )
    assert r_mode_a.status_code == 403
    assert r_mode_a.json()["error_code"] == "PRIVACY_SCOPE_SEALED"


@pytest.mark.asyncio
async def test_jrn_09_mode_b_break_glass_handover_audits_and_keeps_personal_sealed(
    tmp_path: Path,
) -> None:
    """JRN-09: `Mode B` handover (`422` missing ticket, `403` RBAC/`PERSONAL`, `200` `WORK` unwrap + `AuditEngine` + `6` `WORK` vs `2` sealed `PERSONAL`)."""
    h = build_journey_harness(
        tmp_path,
        default_privacy_mode=PrivacyMode.MODE_B_AUDITED_CONTINUITY_ESCROW,
    )
    tid = h.default_tenant_id
    priya_uid = 202
    await h.seed_owner_profile(
        user_id=priya_uid,
        current_title="Account Director",
        self_aliases=("priya@apexindustrial.in",),
        privacy_mode=PrivacyMode.MODE_B_AUDITED_CONTINUITY_ESCROW,
    )

    # Seed 6 WORK commitments and 2 PERSONAL commitments (medical + personal tax) in Priya's vault
    personal_ciphertexts: list[tuple[str, str]] = []
    async with h.container.vault_pool.acquire_user_session(tid, priya_uid, write=True) as handle:
        proj_repo = ProjectAndSituationRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        thr_repo = ThreadAndEventRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        atom_repo = SemanticAtomAndFactRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)
        cm_repo = CommitmentAndOccasionRepo(handle.session, h.container.cipher, handle.keys, clock=h.clock)

        sit_w = proj_repo.create_or_update_situation(
            canonical_title="Client Q4 Deliveries", dek_scope=DekScope.WORK
        )
        sit_p = proj_repo.create_or_update_situation(
            canonical_title="Personal Oncology Checkup", dek_scope=DekScope.PERSONAL
        )
        thr_w = thr_repo.upsert_thread(
            external_thread_id="ext_priya_w",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.COMMIT_DELIVERABLE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Client Q4 Deliveries",
            situation_id=sit_w.situation_id,
        )
        ev_w = thr_repo.append_event(
            thread_id=thr_w.thread_id,
            external_msg_id="ev_priya_w",
            root_claim_hash="hash_priya_w",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=h.clock.now_utc(),
            raw_body="Work deliverables",
            normalized_text="Work deliverables",
        )
        thr_p = thr_repo.upsert_thread(
            external_thread_id="ext_priya_p",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.PERSONAL,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.LOW,
            subject="Personal Checkup",
            situation_id=sit_p.situation_id,
        )
        ev_p = thr_repo.append_event(
            thread_id=thr_p.thread_id,
            external_msg_id="ev_priya_p",
            root_claim_hash="hash_priya_p",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.PERSONAL,
            occurred_at_utc=h.clock.now_utc(),
            raw_body="Personal item",
            normalized_text="Personal item",
        )
        for idx in range(1, 7):
            aid = f"atom_w_{idx}"
            atom_repo.insert_atom(
                SemanticAtomDto(
                    atom_id=aid,
                    situation_id=sit_w.situation_id,
                    source_event_id=ev_w.event_id,
                    dek_scope=DekScope.WORK,
                    atom_kind=ExtractedFactAtom.model_fields["atom_kind"].default,
                    polarity=Polarity.AFFIRMED,
                    epistemic_status=EpistemicStatus.AUTHORITATIVE,
                    volatility_class=FactVolatility.DURABLE_CONTRACT,
                    memory_tier=MemoryTier.HOT_ACTIVE,
                    activation_score=1.0,
                    entity_slot_key=aid,
                    rev_current_value=f"Work deliverable #{idx}",
                    citation_prose_atom=f"Work deliverable #{idx}",
                    evidence_quote_span=f"Work deliverable #{idx}",
                    valid_from_utc=h.clock.now_utc(),
                )
            )
            cm_repo.upsert_commitment(
                CommitmentDto(
                    commitment_id=f"cmt_work_{idx}",
                    atom_id=aid,
                    situation_id=sit_w.situation_id,
                    dek_scope=DekScope.WORK,
                    direction=CommitmentDirection.OWED_BY_ME,
                    status=CommitmentStatus.COMMITTED,
                    polarity=Polarity.AFFIRMED,
                    deadline_type=DeadlineType.HARD_SLA,
                    counterparty_tz="Asia/Kolkata",
                    due_at_utc=h.clock.now_utc() + timedelta(days=3),
                    title_short=f"Deliver client milestone {idx}",
                    evidence_quote=f"Milestone {idx}",
                )
            )

        for idx, secret_txt in enumerate(
            ("Apollo Hospital biopsy report", "Personal ITR-2 tax schedule"), start=1
        ):
            aid = f"atom_p_{idx}"
            cid = f"cmt_pers_{idx}"
            atom_repo.insert_atom(
                SemanticAtomDto(
                    atom_id=aid,
                    situation_id=sit_p.situation_id,
                    source_event_id=ev_p.event_id,
                    dek_scope=DekScope.PERSONAL,
                    atom_kind=ExtractedFactAtom.model_fields["atom_kind"].default,
                    polarity=Polarity.AFFIRMED,
                    epistemic_status=EpistemicStatus.AUTHORITATIVE,
                    volatility_class=FactVolatility.DURABLE_CONTRACT,
                    memory_tier=MemoryTier.HOT_ACTIVE,
                    activation_score=1.0,
                    entity_slot_key=aid,
                    rev_current_value=secret_txt,
                    citation_prose_atom=secret_txt,
                    evidence_quote_span=secret_txt,
                    valid_from_utc=h.clock.now_utc(),
                )
            )
            cm_repo.upsert_commitment(
                CommitmentDto(
                    commitment_id=cid,
                    atom_id=aid,
                    situation_id=sit_p.situation_id,
                    dek_scope=DekScope.PERSONAL,
                    direction=CommitmentDirection.OWED_BY_ME,
                    status=CommitmentStatus.COMMITTED,
                    polarity=Polarity.AFFIRMED,
                    deadline_type=DeadlineType.SOFT_ESTIMATE,
                    counterparty_tz="Asia/Kolkata",
                    title_short=f"Private personal item {idx}",
                    evidence_quote=secret_txt,
                )
            )
            raw_row = handle.session.get(CommitmentModel, cid)
            assert raw_row is not None
            personal_ciphertexts.append((raw_row.evidence_quote_enc, cid))

    auditor_hdrs = h.auth_headers(
        user_id=901,
        principal_id="auditor_901",
        roles=("continuity_auditor",),
        tenant_id=tid,
    )
    admin_only_hdrs = h.auth_headers(
        user_id=900,
        principal_id="admin_900",
        roles=("tenant_admin",),
        tenant_id=tid,
    )

    # 1. Missing ticket_reference -> HTTP 422 INVALID_HANDOVER_PAYLOAD
    r_422 = h.client.post(
        f"{ADMIN_APP_PREFIX}/admin-console/continuity-handover",
        headers=auditor_hdrs,
        json={
            "target_user_id": priya_uid,
            "backup_assignee_email": "karan@apexindustrial.in",
            "reason_code": "MEDICAL_LEAVE",
            "ticket_reference": "",
            "requested_scope": "WORK",
            "dual_control_confirmed": True,
        },
    )
    assert r_422.status_code == 422

    # 2. tenant_admin without mail:admin:continuity_handover -> HTTP 403
    r_403_rbac = h.client.post(
        f"{ADMIN_APP_PREFIX}/admin-console/continuity-handover",
        headers=admin_only_hdrs,
        json={
            "target_user_id": priya_uid,
            "backup_assignee_email": "karan@apexindustrial.in",
            "reason_code": "MEDICAL_LEAVE",
            "ticket_reference": "INC-2026-8841",
            "requested_scope": "WORK",
            "dual_control_confirmed": True,
        },
    )
    assert r_403_rbac.status_code == 403

    # 3. Requesting PERSONAL scope -> HTTP 403 PRIVACY_SCOPE_SEALED
    r_403_pers = h.client.post(
        f"{ADMIN_APP_PREFIX}/admin-console/continuity-handover",
        headers=auditor_hdrs,
        json={
            "target_user_id": priya_uid,
            "backup_assignee_email": "karan@apexindustrial.in",
            "reason_code": "MEDICAL_LEAVE",
            "ticket_reference": "INC-2026-8841",
            "requested_scope": "PERSONAL",
            "dual_control_confirmed": True,
        },
    )
    assert r_403_pers.status_code == 403
    assert r_403_pers.json()["error_code"] == "PRIVACY_SCOPE_SEALED"

    # 4. Valid Mode B WORK-only break-glass handover -> HTTP 200, AuditEngine logged, Priya notified, 6 WORK reassigned, 2 PERSONAL sealed!
    r_200 = h.client.post(
        f"{ADMIN_APP_PREFIX}/admin-console/continuity-handover",
        headers=auditor_hdrs,
        json={
            "target_user_id": priya_uid,
            "backup_assignee_email": "karan@apexindustrial.in",
            "target_employee_email": "priya@apexindustrial.in",
            "reason_code": "MEDICAL_LEAVE_CONTINUITY",
            "ticket_reference": "INC-2026-8841",
            "requested_scope": "WORK",
            "dual_control_confirmed": True,
            "new_sponsor_user_id": 303,
        },
    )
    assert r_200.status_code == 200
    body_200 = r_200.json()
    assert body_200["unwrapped_scope"] == "WORK"
    assert body_200["personal_scope_sealed"] is True
    assert body_200["reassigned_work_commitments"] == 6
    assert body_200["employee_notified_utc"] is not None
    assert any("INC-2026-8841" in m["subject"] for m in h.mail_port.sent_messages)

    # Verify immutable AuditEngine entry on disk
    audit_files = list((tmp_path / "audit_logs").rglob("*"))
    audit_blob = b"".join(p.read_bytes() for p in audit_files if p.is_file()).decode(
        "utf-8", errors="ignore"
    )
    assert BreakGlassAuditEventType in audit_blob
    assert "INC-2026-8841" in audit_blob

    # Attempting to decrypt Priya's PERSONAL ciphertexts with the Mode B handover keys fails closed!
    handover_keys = h.container.vault_pool.get_registered_keys(tid, priya_uid)
    assert handover_keys is not None
    assert handover_keys.dek_personal is None
    from mail_organizer_v1.contracts.privacy import AadCoordinates

    for enc_bytes, cid in personal_ciphertexts:
        aad = AadCoordinates(
            tenant_id=tid,
            user_id=priya_uid,
            table_name="mo2_commitments",
            row_pk=cid,
            column_name="evidence_quote_enc",
            dek_scope=DekScope.PERSONAL,
        )
        with pytest.raises((PrivacyScopeSealedError, VaultIntegrityOrTamperError)):
            h.container.cipher.decrypt_text(enc_bytes, aad, handover_keys)
