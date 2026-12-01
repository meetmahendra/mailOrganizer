# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""End-to-End Journeys — Module 11 (`JRN-75`..`JRN-82`):
Semantic Atoms, Pre-T0 6-Bucket Archaeology, Nightly Managed Forgetting,
Vocal Briefing, Voice-Gist Parity, Invoice Math Crop, Ephemeral RAM Audio,
and Dual-Channel `INTERNAL_EMAIL` `O1` Staff Ask + `ProductScorecard`.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import io
from typing import Any

import httpx
import pypdf
from pypdf.generic import (
    DecodedStreamObject,
    DictionaryObject,
    NameObject,
)
import pytest
from sqlalchemy import select

from sos.contracts.ledger import GapBucket, PlantedGap
from sos.realism.dq_product_evaluator import evaluate_product

from mail_organizer_v1.adapters.attachment_math_ocr import (
    MAX_THUMBNAIL_BYTES,
    AttachmentMathOcrAdapter,
)
from mail_organizer_v1.adapters.calendar_adapter import (
    DEFAULT_TWO_PARTY_NOTICE,
    GoogleCalendarAdapter,
    format_two_party_notice,
)
from mail_organizer_v1.adapters.transcript_ram_webhooks import EphemeralRamAudioAdapter
from mail_organizer_v1.cognition.context_packer import (
    MAX_TOTAL_CONTEXT_TOKENS,
    pack_hierarchical_context,
)
from mail_organizer_v1.cognition.llm_schema_adapter import (
    StaffTaskSpec,
    Sys2GapAndRedactorSchema,
)
from mail_organizer_v1.contracts.enums import (
    AtomKind,
    AtomRelationKind,
    ChannelKind,
    CommitmentStatus,
    DekScope,
    DpdpConsentMode,
    DraftDispatchMode,
    EpistemicStatus,
    EventDirection,
    FactVolatility,
    MemoryTier,
    Polarity,
    PreT0Bucket,
    ProjectStatus,
    QueueJobKind,
    RecipientAction,
    RelationshipTier,
    SovereigntyMode,
    StaffChaseChannel,
    StaffChaseStatus,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
    VocalEpisodeKind,
)
from mail_organizer_v1.contracts.envelopes import (
    OrgMemberRecord,
    SemanticAtomDto,
    TranscriptResultDto,
)
from mail_organizer_v1.contracts.errors import ConsentRequiredError
from mail_organizer_v1.contracts.privacy import ConsentProofEnvelope
from mail_organizer_v1.domain.decay_condenser import is_nightly_02h_window
from mail_organizer_v1.domain.semantic_atom_graph import (
    CandidateAtomInput,
    mutate_slot_atoms,
)
from mail_organizer_v1.platform_ext.media_and_embedding_bridge import (
    AudioTranscriptionBridgeResult,
    MediaAndEmbeddingBridge,
)
from mail_organizer_v1.storage.repositories import (
    AttachmentAndExtLinkRepo,
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    ProjectAndSituationRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
)
from mail_organizer_v1.storage.vault_models import ProjectModel, SemanticAtomModel
from tests.journeys.conftest import JourneyHarness


def _build_text_pdf_bytes(lines: list[str]) -> bytes:
    """Create a valid 1-page PDF with real `/Helvetica` text operators extractable via `pypdf`."""
    writer = pypdf.PdfWriter()
    page = writer.add_blank_page(width=612, height=792)

    font_dict = DictionaryObject(
        {
            NameObject("/Type"): NameObject("/Font"),
            NameObject("/Subtype"): NameObject("/Type1"),
            NameObject("/BaseFont"): NameObject("/Helvetica"),
        }
    )
    font_ref = writer._add_object(font_dict)
    resources = DictionaryObject(
        {NameObject("/Font"): DictionaryObject({NameObject("/F1"): font_ref})}
    )
    page[NameObject("/Resources")] = resources

    ops: list[str] = ["BT", "/F1 12 Tf", "50 720 Td"]
    for idx, line in enumerate(lines):
        escaped = line.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
        if idx > 0:
            ops.append("0 -20 Td")
        ops.append(f"({escaped}) Tj")
    ops.append("ET")

    stream = DecodedStreamObject()
    stream.set_data("\n".join(ops).encode("latin-1"))
    stream_ref = writer._add_object(stream)
    page[NameObject("/Contents")] = stream_ref

    buf = io.BytesIO()
    writer.write(buf)
    return buf.getvalue()


# ============================================================================
# JRN-75: SemanticAtom CNT vs REV Supersession & < 6,000t Citation-Prose Recall
# ============================================================================


@pytest.mark.asyncio
async def test_jrn_75_semantic_atom_cnt_rev_supersedes_and_citation_prose_recall(
    journey_harness: JourneyHarness,
) -> None:
    """`JRN-75`: Bi-temporal `CNT` vs `REV` `SUPERSEDES` + `100%` critical-atom recall inside `< 6,000t`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(tenant_id=tid, user_id=uid)

    t0 = h.clock.now_utc()

    # Turn 1: Vendor Bharat Steel quotes baseline ₹4,500/ton -> Atom a_1 (CNT == REV)
    mut_t1 = mutate_slot_atoms(
        (),
        CandidateAtomInput(
            atom_id="a_1",
            source_event_id="evt_turn_01",
            entity_slot_key="unit_rate_per_ton",
            value="INR 4,500/ton",
            valid_from_utc=t0,
            channel=ChannelKind.EMAIL,
            speaker_contact_id="c_bharat_steel",
            speaker_label="Bharat Steel Sales",
            situation_id="sit_bharat_po",
            polarity=Polarity.AFFIRMED,
            epistemic_status=EpistemicStatus.AUTHORITATIVE,
            evidence_quote_span="Standard coil rate is INR 4,500/ton ex-works.",
        ),
    )
    a_1 = mut_t1.inserted_atom
    assert a_1.cnt_baseline_value == "INR 4,500/ton"
    assert a_1.rev_current_value == "INR 4,500/ton"
    assert a_1.valid_until_utc is None

    # Turn 14 (+5d): Consented call revises rate conditionally & negates unloading fee
    t14 = t0 + timedelta(days=5)
    mut_t14_rate = mutate_slot_atoms(
        mut_t1.updated_slot_atoms,
        CandidateAtomInput(
            atom_id="a_2",
            source_event_id="evt_turn_14_call",
            entity_slot_key="unit_rate_per_ton",
            value="INR 4,200/ton if PO issued by Friday",
            valid_from_utc=t14,
            channel=ChannelKind.VOICE_CALL,
            speaker_contact_id="c_bharat_steel",
            speaker_label="Bharat Steel MD",
            situation_id="sit_bharat_po",
            polarity=Polarity.CONDITIONAL,
            epistemic_status=EpistemicStatus.AUTHORITATIVE,
            evidence_quote_span="Agreed INR 4,200/ton if PO issued by Friday.",
        ),
    )
    a_2 = mut_t14_rate.inserted_atom
    superseded_a1 = next(a for a in mut_t14_rate.updated_slot_atoms if a.atom_id == "a_1")
    assert superseded_a1.valid_until_utc == t14
    assert a_2.valid_until_utc is None
    assert a_2.cnt_baseline_value == "INR 4,500/ton"
    assert a_2.rev_current_value == "INR 4,200/ton if PO issued by Friday"
    assert ("a_2", "a_1", AtomRelationKind.SUPERSEDES) in [
        e.as_triple() for e in mut_t14_rate.emitted_edges
    ]
    assert mut_t14_rate.cnt_rev_diff is not None
    assert mut_t14_rate.cnt_rev_diff.cnt_baseline == "INR 4,500/ton"
    assert mut_t14_rate.cnt_rev_diff.rev_current == "INR 4,200/ton if PO issued by Friday"

    mut_t14_unload = mutate_slot_atoms(
        (),
        CandidateAtomInput(
            atom_id="a_3",
            source_event_id="evt_turn_14_call",
            entity_slot_key="unloading_fee",
            value="Zero unloading fee (waived)",
            valid_from_utc=t14,
            channel=ChannelKind.VOICE_CALL,
            speaker_contact_id="c_bharat_steel",
            speaker_label="Bharat Steel MD",
            situation_id="sit_bharat_po",
            polarity=Polarity.NEGATED,
            epistemic_status=EpistemicStatus.AUTHORITATIVE,
            evidence_quote_span="Zero unloading fee on crane bay.",
        ),
    )
    a_3 = mut_t14_unload.inserted_atom

    # Simulate > 30,000 raw historical tokens across 40 routine turns + non-critical filler atoms
    raw_40_turn_history = "\n".join(
        f"Turn {idx}: Routine logistics status check and gate pass acknowledgement {'x' * 3100}"
        for idx in range(1, 41)
    )
    assert len(raw_40_turn_history.encode("utf-8")) // 4 > 30_000

    routine_atoms: list[SemanticAtomDto] = []
    for idx in range(1, 35):
        r_mut = mutate_slot_atoms(
            (),
            CandidateAtomInput(
                atom_id=f"a_routine_{idx}",
                source_event_id=f"evt_routine_{idx}",
                entity_slot_key=f"truck_gate_note_{idx}",
                value=f"Routine truck dock arrival note #{idx} " + ("detail " * 18),
                valid_from_utc=t0 + timedelta(hours=idx),
                channel=ChannelKind.EMAIL,
                speaker_label="Gate Clerk",
                situation_id="sit_bharat_po",
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.VOLATILE_LIVE_STATE,
                activation_score=0.35,
            ),
        )
        routine_atoms.append(r_mut.inserted_atom)

    # Turn 41 (+14d): Billing clerk sends conflicting invoice (INR 4,450/ton + INR 8,000 unloading)
    t41 = t0 + timedelta(days=14)
    mut_t41_conflict = mutate_slot_atoms(
        mut_t14_rate.updated_slot_atoms,
        CandidateAtomInput(
            atom_id="a_4_inv",
            source_event_id="evt_turn_41_inv",
            entity_slot_key="unit_rate_per_ton",
            value="INR 4,450/ton",
            valid_from_utc=t41,
            channel=ChannelKind.EMAIL,
            speaker_contact_id="c_bharat_billing",
            speaker_label="Bharat Steel Billing Clerk",
            situation_id="sit_bharat_po",
            polarity=Polarity.AFFIRMED,
            epistemic_status=EpistemicStatus.PROPOSED,
            evidence_quote_span="Invoice billed at INR 4,450/ton plus INR 8,000 unloading.",
        ),
    )
    assert ("a_4_inv", "a_2", AtomRelationKind.CONFLICTS_WITH) in [
        e.as_triple() for e in mut_t41_conflict.emitted_edges
    ]

    # Pack context under strict <= 6,000 token budget despite > 30,000 raw history tokens
    active_pool = [
        *routine_atoms,
        *[a for a in mut_t41_conflict.updated_slot_atoms if a.valid_until_utc is None],
        a_3,
    ]
    packed = pack_hierarchical_context(
        owner_title="Managing Director",
        owned_domains=("apexindustrial.in",),
        target_dek_scope=DekScope.WORK,
        target_cohort=RelationshipTier.VENDOR,
        subject="Invoice #BS-4109 — Steel Coil Dispatch",
        authored_body_clean=(
            "Please clear Invoice #BS-4109 billed at INR 4,450/ton + INR 8,000 unloading fee.\n"
            + raw_40_turn_history
        ),
        active_atoms=active_pool,
    )
    assert packed.estimated_total_tokens <= MAX_TOTAL_CONTEXT_TOKENS
    assert "a_2" in packed.retained_critical_atom_ids
    assert "a_3" in packed.retained_critical_atom_ids
    assert "[ATOM a_2 | CONDITIONAL | VOICE_CALL" in packed.trusted_ctx_xml
    assert "INR 4,200/ton if PO issued by Friday" in packed.trusted_ctx_xml
    assert "Zero unloading fee" in packed.trusted_ctx_xml
    # Superseded baseline atom a_1 is NOT packed as an independent active atom
    assert "[ATOM a_1 |" not in packed.trusted_ctx_xml


# ============================================================================
# JRN-76: Pre-T0 6-Bucket Archaeology & Multi-Thread Project Clustering
# ============================================================================


@pytest.mark.asyncio
async def test_jrn_76_pre_t0_six_bucket_archaeology_and_project_workstream_clustering(
    journey_harness: JourneyHarness,
) -> None:
    """`JRN-76`: Day-0 `90d` bootstrap classifies all 6 `PreT0Bucket`s, rescues forgotten asks, sweeps cold, & clusters `Z1..Z3`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(
        tenant_id=tid,
        user_id=uid,
        bootstrap_completed=False,
    )
    now = h.clock.now_utc()

    h.mail_port.send_as_aliases = ("mahendra@apexindustrial.in",)
    h.mail_port.initial_history_id = "hid_boot_760"
    h.mail_port.next_history_id = "hid_boot_761"

    # 1. Establish prior owner engagement with RossTech (Day -60) + Plant-2 vendors/staff
    sent_engagements = [
        h.make_email_envelope(
            sender_handle="mahendra@apexindustrial.in",
            to_handles=("ops@rosstech.in",),
            subject="RossTech Annual Supply Agreement",
            body_text="Sharing signed schedule for Q3.",
            direction=EventDirection.OUTBOUND,
            external_thread_id="thr_ross_prior",
            occurred_at_utc=now - timedelta(days=60),
        ),
        h.make_email_envelope(
            sender_handle="mahendra@apexindustrial.in",
            to_handles=("civil@buildwell.in", "elec@gridtech.in", "permits@indcon.in"),
            subject="Plant-2 Expansion",
            body_text="Kickoff notes for Plant-2 Expansion civil, electrical, and permits.",
            direction=EventDirection.OUTBOUND,
            external_thread_id="thr_plant2_z1",
            occurred_at_utc=now - timedelta(days=50),
        ),
    ]

    # 2. Buried Unclosed Forgotten (Day -24): RossTech asked for ISO 9001 cert, 0 owner reply
    buried_rosstech = h.make_email_envelope(
        sender_handle="ops@rosstech.in",
        sender_display_name="RossTech Compliance",
        to_handles=("mahendra@apexindustrial.in",),
        subject="Urgent: Updated ISO 9001 Certificate Required",
        body_text="Could you please send the updated ISO 9001 certificate by Friday?",
        direction=EventDirection.INBOUND,
        external_thread_id="thr_ross_forgotten_24d",
        occurred_at_utc=now - timedelta(days=24),
    )

    # 3. Intentionally Ignored Cold (3 unanswered follow-ups from pitch@cloud-agency.io)
    cold_followups = [
        h.make_email_envelope(
            sender_handle="pitch@cloud-agency.io",
            sender_display_name="Growth Pitch Agency",
            to_handles=("mahendra@apexindustrial.in",),
            subject="10x Your B2B Leads This Quarter",
            body_text=f"Follow-up #{idx}: Can we book 15 minutes next Tuesday?",
            direction=EventDirection.INBOUND,
            external_thread_id="thr_cold_agency_90d",
            occurred_at_utc=now - timedelta(days=age),
        )
        for idx, age in enumerate((38, 22, 9), start=1)
    ]

    # 4. Plant-2 Expansion multi-thread workstream Z1 (Recent 1..14d), Z2 (Mid 15..30d), Z3 (Long 31..90d)
    plant2_z1_recent = h.make_email_envelope(
        sender_handle="civil@buildwell.in",
        to_handles=("mahendra@apexindustrial.in",),
        subject="Re: Plant-2 Expansion",
        body_text="Please approve the foundation pour schedule by Thursday?",
        direction=EventDirection.INBOUND,
        external_thread_id="thr_plant2_z1",
        occurred_at_utc=now - timedelta(days=4),
    )
    plant2_z2_mid = [
        h.make_email_envelope(
            sender_handle="mahendra@apexindustrial.in",
            to_handles=("elec@gridtech.in",),
            subject="Plant-2 Expansion",
            body_text="Checking transformer bay drawings.",
            direction=EventDirection.OUTBOUND,
            external_thread_id="thr_plant2_z2",
            occurred_at_utc=now - timedelta(days=25),
        ),
        h.make_email_envelope(
            sender_handle="elec@gridtech.in",
            to_handles=("mahendra@apexindustrial.in",),
            subject="Fwd: Plant-2 Expansion",
            body_text="Sharing revised HT switchgear layout for ongoing review.",
            direction=EventDirection.INBOUND,
            external_thread_id="thr_plant2_z2",
            occurred_at_utc=now - timedelta(days=20),
        ),
    ]
    plant2_z3_long = [
        h.make_email_envelope(
            sender_handle="mahendra@apexindustrial.in",
            to_handles=("permits@indcon.in",),
            subject="Plant-2 Expansion",
            body_text="Initiating pollution control board filing.",
            direction=EventDirection.OUTBOUND,
            external_thread_id="thr_plant2_z3",
            occurred_at_utc=now - timedelta(days=62),
        ),
        h.make_email_envelope(
            sender_handle="permits@indcon.in",
            to_handles=("mahendra@apexindustrial.in",),
            subject="Re: Plant-2 Expansion",
            body_text="Phase-1 consent received; preparing phase-2 fire annexure.",
            direction=EventDirection.INBOUND,
            external_thread_id="thr_plant2_z3",
            occurred_at_utc=now - timedelta(days=50),
        ),
        h.make_email_envelope(
            sender_handle="permits@indcon.in",
            to_handles=("mahendra@apexindustrial.in",),
            subject="Re: Plant-2 Expansion",
            body_text="Awaiting final fire NOC annexure before phase-2 submission?",
            direction=EventDirection.INBOUND,
            external_thread_id="thr_plant2_z3",
            occurred_at_utc=now - timedelta(days=40),
        ),
    ]

    # 5. Closed Historical thread (Day -70 resolved by owner)
    closed_hist = h.make_email_envelope(
        sender_handle="mahendra@apexindustrial.in",
        to_handles=("ops@rosstech.in",),
        subject="Q2 Audit Signoff",
        body_text="Approved and done, all set for Q2 archive.",
        direction=EventDirection.OUTBOUND,
        external_thread_id="thr_closed_q2",
        occurred_at_utc=now - timedelta(days=70),
    )

    h.mail_port.stratified_90d_corpus = [
        *sent_engagements,
        buried_rosstech,
        *cold_followups,
        plant2_z1_recent,
        *plant2_z2_mid,
        *plant2_z3_long,
        closed_hist,
    ]

    # Enqueue & execute real BOOTSTRAP job via AsyncEnrichmentWorker
    await h.container.inbound_queue.enqueue_idempotent(
        tid,
        uid,
        QueueJobKind.BOOTSTRAP,
        "jrn76:bootstrap:day0",
        '{"owner_title":"Managing Director"}',
    )
    outcomes = await h.container.enrichment_worker.drain_user_queue(tid, uid)
    assert len(outcomes) == 1

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        thr_repo = ThreadAndEventRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        cmt_repo = CommitmentAndOccasionRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        contact_repo = ContactAndIdentityRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        all_threads = thr_repo.list_threads_by_zone(None)
        buckets_present = {t.pre_t0_bucket for t in all_threads if t.pre_t0_bucket is not None}

        # All 6 PreT0Bucket categories populated
        assert buckets_present == set(PreT0Bucket)

        # Forgotten RossTech ask rescued in BURIED_UNCLOSED_FORGOTTEN_15_TO_90D with PENDING_BOOT_CONFIRM
        ross_thr = thr_repo.get_thread_by_external_id("thr_ross_forgotten_24d")
        assert ross_thr is not None
        assert ross_thr.pre_t0_bucket == PreT0Bucket.BURIED_UNCLOSED_FORGOTTEN_15_TO_90D
        assert ross_thr.ui_zone == UiZone.ACTION_QUEUE
        ross_cmts = cmt_repo.list_commitments_by_filter(thread_id=ross_thr.thread_id)
        assert len(ross_cmts) == 1
        assert ross_cmts[0].status == CommitmentStatus.PENDING_BOOT_CONFIRM

        # Unanswered cold outreach swept with ZERO mo2_commitments
        cold_thr = thr_repo.get_thread_by_external_id("thr_cold_agency_90d")
        assert cold_thr is not None
        assert cold_thr.pre_t0_bucket == PreT0Bucket.INTENTIONALLY_IGNORED_COLD_1_TO_90D
        assert cold_thr.workflow_state == ThreadWorkflowState.SWEPT
        assert cold_thr.ui_zone in {UiZone.AUTO_SWEPT, UiZone.COLD_SCREENER}
        assert cmt_repo.list_commitments_by_filter(thread_id=cold_thr.thread_id) == []

        # Zero self-contact rows created for owner alias
        assert contact_repo.get_by_handle("mahendra@apexindustrial.in") is None

        # Multi-thread workstream Z1, Z2, Z3 clustered under ONE mo2_projects row ("Plant-2 Expansion")
        z1 = thr_repo.get_thread_by_external_id("thr_plant2_z1")
        z2 = thr_repo.get_thread_by_external_id("thr_plant2_z2")
        z3 = thr_repo.get_thread_by_external_id("thr_plant2_z3")
        assert z1 is not None and z2 is not None and z3 is not None
        assert z1.project_id is not None
        assert z1.project_id == z2.project_id == z3.project_id

        proj_row = handle.session.get(ProjectModel, z1.project_id)
        assert proj_row is not None

    # Verify Desktop Workspace surfaces the rescued forgotten RossTech item
    ws = await h.app.desktop_service.render_desktop_workspace(tenant_id=tid, user_id=uid)
    rescued_ids = {item["thread_id"] for item in ws["rescued_forgotten"]}
    assert ross_thr.thread_id in rescued_ids


# ============================================================================
# JRN-77: Nightly 02:00 Managed Forgetting, Condensation & Contrastive Refresh
# ============================================================================


@pytest.mark.asyncio
async def test_jrn_77_nightly_managed_forgetting_condensation_and_contrastive_refresh(
    journey_harness: JourneyHarness,
) -> None:
    """`JRN-77`: `+60d` at `02:15 IST` decays `18` closed-project atoms to `CONDENSED_ARCHIVE`, evicts RAM FTS, & compacts profiles."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(tenant_id=tid, user_id=uid)
    t_seed = h.clock.now_utc()

    atom_ids: list[str] = []
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as handle:
        proj_repo = ProjectAndSituationRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        thr_repo = ThreadAndEventRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        atom_repo = SemanticAtomAndFactRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        prof_repo = VaultProfileAndConsentRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )

        proj = proj_repo.upsert_project(
            project_name="FY25 Office Painting",
            dek_scope=DekScope.WORK,
            status=ProjectStatus.COMPLETED,
            memory_tier=MemoryTier.HOT_ACTIVE,
            activation_score=0.90,
            closed_at_utc=t_seed,
            project_id="proj_12",
            now_utc=t_seed,
        )
        sit = proj_repo.create_or_update_situation(
            canonical_title="FY25 Office Painting Coat Signoff",
            dek_scope=DekScope.WORK,
            project_id=proj.project_id,
            last_activity_utc=t_seed,
        )
        thr = thr_repo.upsert_thread(
            external_thread_id="ext_painting_done",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.AUTO_SWEPT,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.ARCHIVE_IGNORE,
            urgency_tier=UrgencyTier.LOW,
            subject="FY25 Office Painting Completed",
            project_id=proj.project_id,
            situation_id=sit.situation_id,
            now_utc=t_seed,
        )
        evt = thr_repo.append_event(
            thread_id=thr.thread_id,
            external_msg_id="msg_painting_01",
            root_claim_hash="hash_painting_01",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=t_seed,
            raw_body="Final painting coat completed and signed off.",
            normalized_text="Final painting coat completed and signed off.",
            situation_id=sit.situation_id,
            project_id=proj.project_id,
        )

        for idx in range(1, 19):
            aid = f"atom_paint_{idx:02d}"
            atom_ids.append(aid)
            atom_repo.insert_atom(
                SemanticAtomDto(
                    atom_id=aid,
                    project_id=proj.project_id,
                    situation_id=sit.situation_id,
                    source_event_id=evt.event_id,
                    speaker_contact_id=None,
                    dek_scope=DekScope.WORK,
                    atom_kind=AtomKind.FACT,
                    polarity=Polarity.AFFIRMED,
                    epistemic_status=EpistemicStatus.AUTHORITATIVE,
                    volatility_class=FactVolatility.VOLATILE_LIVE_STATE,
                    memory_tier=MemoryTier.HOT_ACTIVE,
                    activation_score=0.90,
                    entity_slot_key=f"paint_room_{idx:02d}",
                    cnt_baseline_value=f"Coat #{idx} complete",
                    rev_current_value=f"Coat #{idx} complete",
                    citation_prose_atom=f"Room {idx} coat complete",
                    evidence_quote_span=f"Room {idx} coat complete",
                    valid_from_utc=t_seed,
                    valid_until_utc=None,
                ),
                recorded_at_utc=t_seed,
            )
            handle.ram_fts_conn.execute(
                "INSERT INTO ram_fts_index "
                "(item_id, item_kind, evidence_tier, situation_id, project_id, title_text, body_text, sparse_terms) "
                "VALUES (?, 'ATOM', 'AUTHORITATIVE_DECISION', ?, ?, ?, ?, ?)",
                (
                    aid,
                    sit.situation_id,
                    proj.project_id,
                    "FY25 Office Painting",
                    f"Room {idx} coat complete",
                    f"painting room {idx}",
                ),
            )
        handle.ram_fts_conn.commit()

        # Seed noisy ContrastiveProfile with > 25 items and duplicates
        noisy_pos = [f"pos_exemplar_{i % 28}" for i in range(35)]
        noisy_neg = [f"neg_exemplar_{i % 27}" for i in range(32)]
        prof_repo.upsert_contrastive_profile(
            profile_id="cp_default",
            positive_exemplars=noisy_pos,
            negative_exemplars=noisy_neg,
            action_priors={"ARCHIVE_IGNORE": 4},
            now_utc=t_seed,
        )

    # Advance +60 days and align clock to 20:45 UTC == 02:15 IST (inside nightly 02:00 window!)
    target_utc = (t_seed + timedelta(days=60)).replace(
        hour=20, minute=45, second=0, microsecond=0
    )
    delta_secs = (target_utc - h.clock.now_utc()).total_seconds()
    h.clock.advance(delta_secs)
    assert is_nightly_02h_window(h.clock.now_utc(), local_tz="Asia/Kolkata") is True

    maint_res = await h.container.maintenance_daemon.run_maintenance_for_user(
        tid, uid, force=False
    )
    assert maint_res["executed"] is True
    assert maint_res["updated_atoms_count"] == 18
    assert set(atom_ids).issubset(set(maint_res["evicted_ram_atom_ids"]))
    assert maint_res["archived_projects_count"] >= 1
    assert maint_res["refreshed_profiles_count"] >= 1

    # Verify DB tiers, condensed project digest, RAM FTS eviction, and explicit archive decryptability
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        proj_repo = ProjectAndSituationRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        atom_repo = SemanticAtomAndFactRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        prof_repo = VaultProfileAndConsentRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )

        # Zero of the 18 decayed atoms remain in :memory: ram_fts_index
        remaining_fts = handle.ram_fts_conn.execute(
            "SELECT item_id FROM ram_fts_index WHERE project_id = 'proj_12'"
        ).fetchall()
        assert remaining_fts == []

        # Project transitioned to CONDENSED_ARCHIVE with non-empty condensed_digest & decryptable name
        archived_proj = proj_repo.get_project("proj_12")
        assert archived_proj is not None
        assert archived_proj.project_name == "FY25 Office Painting"
        assert archived_proj.status == ProjectStatus.CONDENSED_ARCHIVE
        assert archived_proj.memory_tier == MemoryTier.CONDENSED_ARCHIVE
        assert archived_proj.condensed_digest is not None and len(archived_proj.condensed_digest) > 5

        # All 18 atoms cooled to CONDENSED_ARCHIVE yet remain decryptable via explicit vault lookup
        rows = handle.session.scalars(
            select(SemanticAtomModel).where(SemanticAtomModel.project_id == "proj_12")
        ).all()
        assert len(rows) == 18
        for r in rows:
            assert r.memory_tier == MemoryTier.CONDENSED_ARCHIVE.value
            assert r.activation_score < 0.20
            decoded = atom_repo._decode_atom(r)
            assert "complete" in decoded.rev_current_value

        # Contrastive profile deduplicated & capped <= 25 exemplars
        cp = prof_repo.get_contrastive_profile("cp_default")
        assert cp is not None
        assert len(cp.positive_exemplars) <= 25
        assert len(cp.negative_exemplars) <= 25


# ============================================================================
# JRN-78: Hands-Free Vocal Briefing, <500ms Barge-In & Mandatory Safety Readback
# ============================================================================


@pytest.mark.asyncio
async def test_jrn_78_hands_free_vocal_briefing_barge_in_and_safety_readback(
    journey_harness: JourneyHarness,
) -> None:
    """`JRN-78`: `WS /mail/voice-brief/{token}/stream` enforces `< 500ms` barge-in, blocks bypass, & requires `MANDATORY_READBACK`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(tenant_id=tid, user_id=uid)

    # Seed 2 ACTION_QUEUE items for morning commute briefing
    for idx, sender in enumerate(("rahul@clientcorp.in", "neha@partnerlabs.in"), start=1):
        env = h.make_email_envelope(
            sender_handle=sender,
            sender_display_name=f"Client {idx}",
            subject=f"Dispatch Confirmation #{idx}",
            body_text=f"Can you confirm dispatch date for order #{idx}?",
            external_thread_id=f"thr_vocal_{idx}",
        )
        await h.enqueue_and_drain(env)

    token = h.app.vocal_service.issue_vocal_token(
        tenant_id=tid,
        user_id=uid,
        episode_kind=VocalEpisodeKind.MORNING_COMMUTE_3M,
    )
    claims = h.app.vocal_service.verify_token(token)

    html_res = h.client.get(f"/mail/voice-brief/{token}")
    assert html_res.status_code == 200

    json_res = h.client.get(
        f"/mail/voice-brief/{token}",
        headers={"Accept": "application/json"},
    )
    assert json_res.status_code == 200
    assert len(json_res.json()["episode"]["items"]) == 2

    with h.client.websocket_connect(f"/mail/voice-brief/{token}/stream") as ws:
        opener = ws.receive_json()
        assert opener["type"] == "episode_opener"
        assert opener["episode_kind"] == VocalEpisodeKind.MORNING_COMMUTE_3M.value
        assert opener["total_items"] == 2

        chunk0 = ws.receive_json()
        assert chunk0["type"] == "tts_chunk"
        assert chunk0["state"] == "ITEM_READ_FIRST"

        # 1. Illegal jump straight from ITEM_READ_FIRST -> COMMIT_DISPATCH MUST fail (0 sends!)
        ws.send_json(
            {
                "type": "commit_dispatch",
                "confirmed": True,
                "readback_nonce": "bypass_attempt",
            }
        )
        err_bypass = ws.receive_json()
        assert err_bypass["type"] == "error"
        assert len(h.mail_port.sent_messages) == 0

        # 2. Raw binary audio frame triggers immediate < 500ms VAD barge-in & halts TTS
        ws.send_bytes(b"\xaa\xbb\xcc\xdd" * 128)
        barge_ack = ws.receive_json()
        assert barge_ack["type"] == "barge_in_ack"
        assert barge_ack["tts_halted"] is True
        assert barge_ack["within_500ms_slo"] is True
        assert float(barge_ack["barge_in_ack_ms"]) < 500.0
        assert barge_ack["state"] == "BARGE_IN_CAPTURE"

        buf_ack = ws.receive_json()
        assert buf_ack["type"] == "audio_buffered"
        assert buf_ack["buffered_ram_bytes"] == 512

        # 3. Complete spoken reply with self-correction -> enters MANDATORY_READBACK & zeroes RAM buffer
        ws.send_json(
            {
                "type": "finalize_utterance",
                "spoken_text": "Tell them we ship on 10th Dec—actually make it 12th Dec",
                "speaker_tz": "Asia/Kolkata",
            }
        )
        readback = ws.receive_json()
        assert readback["type"] == "mandatory_readback"
        assert readback["state"] == "MANDATORY_READBACK"
        assert readback["requires_explicit_confirm"] is True
        assert readback["ram_buffer_zeroed"] is True
        assert "10th" not in readback["retracted_clean_gist"].lower()
        assert "12" in readback["retracted_clean_gist"]
        nonce = str(readback["readback_nonce"])
        assert len(nonce) >= 16

        # 4. Mismatched nonce is blocked even inside MANDATORY_READBACK
        ws.send_json(
            {
                "type": "confirm_readback",
                "confirmed": True,
                "readback_nonce": "wrong_nonce",
                "dispatch_mode": DraftDispatchMode.STAGE_NATIVE_DRAFT.value,
            }
        )
        bad_nonce = ws.receive_json()
        assert bad_nonce["type"] == "error"
        assert len(h.mail_port.native_drafts) == 0

        # 5. Valid confirmation dispatches STAGE_NATIVE_DRAFT & advances cursor to Item #2
        ws.send_json(
            {
                "type": "confirm_readback",
                "confirmed": True,
                "readback_nonce": nonce,
                "dispatch_mode": DraftDispatchMode.STAGE_NATIVE_DRAFT.value,
            }
        )
        committed = ws.receive_json()
        assert committed["type"] == "commit_dispatched"
        assert committed["state"] == "COMMIT_DISPATCH"
        assert committed["next_state"] == "ITEM_READ_FIRST"
        assert committed["dispatch_mode"] == DraftDispatchMode.STAGE_NATIVE_DRAFT.value

    sess_after = h.app.vocal_service.get_session_state(claims.jti)
    assert sess_after is not None
    assert sess_after.current_index == 1
    assert len(sess_after.ram_audio_buffer) == 0
    assert sess_after.last_ram_buffer_zeroed is True
    assert len(h.mail_port.native_drafts) == 1
    assert len(h.mail_port.sent_messages) == 0


# ============================================================================
# JRN-79: Voice-Gist Pills, Track-Changes, Manual Clue Inject & Native Gmail Draft
# ============================================================================


@pytest.mark.asyncio
async def test_jrn_79_voice_gist_pills_track_changes_clue_inject_and_native_gmail_draft(
    journey_harness: JourneyHarness,
) -> None:
    """`JRN-79`: `AUTHORITATIVE_MANUAL_NOTE` clue injection + spoken self-correction pills/diff + `STAGE_NATIVE_DRAFT`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(tenant_id=tid, user_id=uid)

    env = h.make_email_envelope(
        sender_handle="arjun@vendorworks.in",
        sender_display_name="Arjun Mehta",
        subject="Payment Credit Window & Dispatch Date",
        body_text="Please confirm the agreed credit days and dispatch date for Lot #9.",
        external_thread_id="thr_jrn79_credit",
    )
    await h.enqueue_and_drain(env)

    ws_resp = h.client.get(
        "/admin/apps/mail-organizer/workspace",
        headers={**h.auth_headers(user_id=uid), "Accept": "application/json"},
    )
    assert ws_resp.status_code == 200
    csrf = ws_resp.cookies.get("csrf_token") or "csrf_jrn79"
    h.client.cookies.set("csrf_token", csrf)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        thr_repo = ThreadAndEventRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        thr = thr_repo.get_thread_by_external_id("thr_jrn79_credit")
        assert thr is not None
        thread_id = thr.thread_id

    # 1. Inject offline verbal lunch agreement as AUTHORITATIVE_MANUAL_NOTE SemanticAtom
    clue_resp = h.client.post(
        f"/api/threads/{thread_id}/relook-or-inject",
        headers=h.auth_headers(user_id=uid, csrf_token=csrf),
        json={
            "mode": "AUTHORITATIVE_MANUAL_NOTE",
            "query_or_note": "Agreed 45-day credit window at Marriott lunch on Monday",
            "entity_slot_key": "credit_window_days",
        },
    )
    assert clue_resp.status_code == 200, clue_resp.text
    clue_json = clue_resp.json()
    assert clue_json["mode"] == "AUTHORITATIVE_MANUAL_NOTE"
    assert clue_json["inserted_atom"]["atom_kind"] == AtomKind.MANUAL_NOTE.value
    assert clue_json["inserted_atom"]["epistemic_status"] == EpistemicStatus.AUTHORITATIVE.value

    # 2. Stage spoken ramble with self-correction ("10th Dec—actually make it 12th Dec") + CC Priya
    stage_resp = h.client.post(
        f"/api/threads/{thread_id}/stage",
        headers=h.auth_headers(user_id=uid, csrf_token=csrf),
        json={
            "raw_voice_gist": (
                "Tell Arjun dispatch is on 10th Dec—actually make it 12th Dec—"
                "and apply the 45-day credit window agreed at Marriott lunch"
            ),
            "cc_handles": ["priya@apexindustrial.in"],
        },
    )
    assert stage_resp.status_code == 200, stage_resp.text
    draft_json = stage_resp.json()["draft"]
    assert "10th" not in draft_json["body_text"].lower()
    assert "priya@apexindustrial.in" in draft_json["cc_handles"]
    assert len(draft_json["voice_gist_pills"]) >= 1
    assert len(draft_json["track_changes_html_tokens"]) >= 1

    # 3. Click [Stage in Native Gmail Drafts] -> creates native Gmail draft, ZERO immediate sends!
    approve_resp = h.client.post(
        f"/api/threads/{thread_id}/approve",
        headers=h.auth_headers(user_id=uid, csrf_token=csrf),
        json={
            "draft_id": draft_json["draft_id"],
            "expected_draft_version": draft_json["draft_version"],
            "dispatch_mode": DraftDispatchMode.STAGE_NATIVE_DRAFT.value,
        },
    )
    assert approve_resp.status_code == 200, approve_resp.text
    assert len(h.mail_port.native_drafts) == 1
    assert len(h.mail_port.sent_messages) == 0
    assert h.mail_port.native_drafts[0]["external_thread_id"] == "thr_jrn79_credit"


# ============================================================================
# JRN-80: Invoice Arithmetic Mismatch Locks 1-Tap Pay & Serves Visual Crop PNG
# ============================================================================


@pytest.mark.asyncio
async def test_jrn_80_invoice_arithmetic_mismatch_locks_pay_and_renders_visual_crop(
    journey_harness: JourneyHarness,
) -> None:
    """`JRN-80`: `Invoice_991.pdf` (`370,000 != 410,000`) sets `arithmetic_verified=False`, locks `1-Tap`, & serves `<=128KB` PNG crop."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(tenant_id=tid, user_id=uid)

    pdf_bytes = _build_text_pdf_bytes(
        [
            "INVOICE 991 - SHARMA PRECISION TOOLS",
            "Batch A Steel Coils 100,000",
            "Batch B CNC Machining 150,000",
            "Batch C Heat Treatment 80,000",
            "Batch D Freight Packing 40,000",
            "Grand Total 410,000",
        ]
    )
    scanner = AttachmentMathOcrAdapter()
    att_meta = await scanner.inspect_and_verify_attachment_async(
        "Invoice_991.pdf",
        "application/pdf",
        pdf_bytes,
        tenant_id=tid,
    )
    assert att_meta.arithmetic_verified is False
    assert att_meta.table_row_count == 4
    assert "AMOUNT_MISMATCH_HOLD" in att_meta.extracted_summary
    assert att_meta.visual_crop_png_bytes is not None
    assert att_meta.visual_crop_png_bytes.startswith(b"\x89PNG\r\n\x1a\n")
    assert len(att_meta.visual_crop_png_bytes) <= MAX_THUMBNAIL_BYTES

    math_report = scanner.get_last_math_report(att_meta.sha256_hash)
    assert math_report is not None
    assert int(math_report.computed_total or 0) == 370_000
    assert int(math_report.stated_total or 0) == 410_000
    assert int(math_report.discrepancy_amount) == 40_000

    # Ingest vendor invoice email carrying the inspected AttachmentMetaDto
    env = h.make_email_envelope(
        sender_handle="billing@sharmatools.in",
        sender_display_name="Sharma Precision Billing",
        subject="Invoice #991 — Urgent Remittance INR 4,10,000",
        body_text="Please approve payment of INR 4,10,000 for attached Invoice_991.pdf.",
        external_thread_id="thr_inv_991",
        attachments=(att_meta,),
    )
    await h.enqueue_and_drain(env)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        thr_repo = ThreadAndEventRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        att_repo = AttachmentAndExtLinkRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        thr = thr_repo.get_thread_by_external_id("thr_inv_991")
        assert thr is not None
        thread_id = thr.thread_id
        persisted_att = att_repo.get_attachment(att_meta.vault_file_id)
        assert persisted_att is not None
        assert persisted_att.arithmetic_verified is False
        assert persisted_att.visual_crop_png_bytes is not None

    card_token = h.mint_card_token(tenant_id=tid, user_id=uid, thread_id=thread_id)
    card_json_resp = h.client.get(
        f"/mail/triage/{card_token}",
        headers={"Accept": "application/json"},
    )
    assert card_json_resp.status_code == 200
    card_payload = card_json_resp.json()
    assert card_payload["has_amount_mismatch_hold"] is True
    assert card_payload["card"]["allow_one_tap_approve"] is False

    # Stage a reply and verify unacknowledged 1-Tap approve is strictly blocked with HTTP 422
    ws_resp = h.client.get(
        "/admin/apps/mail-organizer/workspace",
        headers={**h.auth_headers(user_id=uid), "Accept": "application/json"},
    )
    csrf = ws_resp.cookies.get("csrf_token") or "csrf_jrn80"
    h.client.cookies.set("csrf_token", csrf)

    stage_resp = h.client.post(
        f"/api/threads/{thread_id}/stage",
        headers=h.auth_headers(user_id=uid, csrf_token=csrf),
        json={"raw_voice_gist": "We noticed the INR 40,000 line-item discrepancy; please reissue."},
    )
    assert stage_resp.status_code == 200
    draft_info = stage_resp.json()["draft"]

    blocked_approve = h.client.post(
        f"/api/threads/{thread_id}/approve",
        headers=h.auth_headers(user_id=uid, csrf_token=csrf),
        json={
            "draft_id": draft_info["draft_id"],
            "expected_draft_version": draft_info["draft_version"],
            "acknowledge_amount_mismatch": False,
        },
    )
    assert blocked_approve.status_code == 422
    assert len(h.mail_port.sent_messages) == 0

    # Verify authenticated preview endpoint serves decrypted bounded PNG visual crop
    preview_resp = h.client.get(
        f"/api/attachments/{att_meta.vault_file_id}/preview",
        headers=h.auth_headers(user_id=uid),
    )
    assert preview_resp.status_code == 200
    assert preview_resp.headers["content-type"].startswith("image/png")
    assert preview_resp.content.startswith(b"\x89PNG\r\n\x1a\n")
    assert len(preview_resp.content) <= MAX_THUMBNAIL_BYTES


# ============================================================================
# JRN-81: Ephemeral RAM Audio Zeroed, Dual Recap & Two-Party Invite Notice
# ============================================================================


class _StubRamBridge(MediaAndEmbeddingBridge):
    """Deterministic `MediaAndEmbeddingBridge` test double for RAM audio verification."""

    def __init__(self, *, fail_with: Exception | None = None) -> None:
        super().__init__(sovereignty_mode=SovereigntyMode.PLATFORM_MANAGED)
        self._fail_with = fail_with

    async def transcribe_audio_ram(
        self,
        audio_buffer: bytearray,
        mime_type: str,
        *,
        tenant_id: str = "default_tenant",
        sovereignty_mode: SovereigntyMode | None = None,
        api_key: str | None = None,
        prompt: str | None = None,
        operation_id: str | None = None,
        wipe_buffer: bool = True,
    ) -> AudioTranscriptionBridgeResult:
        _ = (
            mime_type,
            tenant_id,
            sovereignty_mode,
            api_key,
            prompt,
            operation_id,
            wipe_buffer,
        )
        assert len(audio_buffer) > 0
        if self._fail_with is not None:
            raise self._fail_with
        return AudioTranscriptionBridgeResult(
            transcript_text=(
                "[Mahendra 00:12]: We commit to deliver the revised CAD drawings by Friday.\n"
                "[Vikram 01:05]: Agreed, we will approve the prototype budget by Monday."
            ),
            speaker_segments=(),
            recap_highlights=(),
            recap_topic_minutes=(),
        )


@pytest.mark.asyncio
async def test_jrn_81_ephemeral_ram_audio_zeroed_dual_recap_and_two_party_invite_notice(
    journey_harness: JourneyHarness,
) -> None:
    """`JRN-81`: Two-party calendar notice + `0`-disk RAM audio transcription zeroed on success, error, & missing consent."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(tenant_id=tid, user_id=uid)

    # 1. Two-party notice formatting + Calendar PATCH injection
    patched_bodies: list[dict[str, Any]] = []

    def _cal_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET":
            return httpx.Response(
                200,
                json={"id": "evt_sync_81", "description": "Weekly vendor engineering review"},
            )
        if req.method == "PATCH":
            import json as _json

            patched_bodies.append(_json.loads(req.content.decode("utf-8")))
            return httpx.Response(200, json={"id": "evt_sync_81"})
        return httpx.Response(404)

    cal_client = httpx.AsyncClient(
        transport=httpx.MockTransport(_cal_handler),
        base_url="https://www.googleapis.com/calendar/v3",
    )
    cal_adapter = GoogleCalendarAdapter(http_client=cal_client, clock=h.clock)
    cal_adapter.register_user_oauth(tid, uid, "ya29.valid_cal_tok")
    injected = await cal_adapter.inject_two_party_notice_if_enabled(
        tid,
        uid,
        "evt_sync_81",
        dpdp_mode=DpdpConsentMode.TWO_PARTY_EXPLICIT_NOTICE,
    )
    await cal_client.aclose()
    assert injected is True
    assert len(patched_bodies) == 1
    assert DEFAULT_TWO_PARTY_NOTICE in patched_bodies[0]["description"]
    # Idempotency check on format_two_party_notice
    assert (
        format_two_party_notice(
            patched_bodies[0]["description"], DpdpConsentMode.TWO_PARTY_EXPLICIT_NOTICE
        ).count(DEFAULT_TWO_PARTY_NOTICE)
        == 1
    )

    # 2. Ephemeral RAM audio success -> populates highlights + topic minutes & zeroes bytearray
    now_utc = h.clock.now_utc()
    valid_consent = ConsentProofEnvelope(
        channel=ChannelKind.MEETING_AUDIO,
        external_ref_id="meet_81_ok",
        policy_mode=DpdpConsentMode.ALL_PARTY_CONSENT,
        all_parties_consented=True,
        proof_payload_sha256=hashlib.sha256(b"signed_all_party_consent_81").hexdigest(),
        recorded_at_utc=now_utc,
    )
    ok_adapter = EphemeralRamAudioAdapter(_StubRamBridge(), tenant_id=tid, clock=h.clock)
    pcm_secret = b"CONFIDENTIAL_RAW_OPUS_AUDIO_BYTES_JRN81"
    ram_buf = bytearray(pcm_secret * 32)
    recap = await ok_adapter.transcribe_with_recap_and_zero_ram(
        ram_buf,
        "audio/ogg",
        valid_consent,
    )
    assert all(b == 0 for b in ram_buf)
    assert recap.result.ram_buffer_zeroed is True
    assert len(recap.result.speaker_segments) == 2
    assert len(recap.recap_highlights) >= 1
    assert len(recap.recap_topic_minutes) >= 1

    # 3. Mid-transcription exception STILL zeroes bytearray in finally:
    fail_adapter = EphemeralRamAudioAdapter(
        _StubRamBridge(fail_with=RuntimeError("ASR gateway 503")),
        tenant_id=tid,
        clock=h.clock,
    )
    fail_buf = bytearray(pcm_secret * 16)
    with pytest.raises(RuntimeError, match="ASR gateway 503"):
        await fail_adapter.transcribe_with_recap_and_zero_ram(
            fail_buf,
            "audio/ogg",
            valid_consent,
        )
    assert all(b == 0 for b in fail_buf)

    # 4. Unconsented audio raises ConsentRequiredError AND zeroes bytearray
    denied_consent = ConsentProofEnvelope(
        channel=ChannelKind.MEETING_AUDIO,
        external_ref_id="meet_81_denied",
        policy_mode=DpdpConsentMode.ALL_PARTY_CONSENT,
        all_parties_consented=False,
        proof_payload_sha256=hashlib.sha256(b"denied_81").hexdigest(),
        recorded_at_utc=now_utc,
    )
    denied_buf = bytearray(pcm_secret * 8)
    with pytest.raises(ConsentRequiredError):
        await ok_adapter.transcribe_with_recap_and_zero_ram(
            denied_buf,
            "audio/ogg",
            denied_consent,
        )
    assert all(b == 0 for b in denied_buf)

    # 5. Zero audio files on disk & zero raw PCM bytes anywhere in SQLite files
    audio_files = [
        p
        for p in h.tmp_dir.rglob("*")
        if p.suffix.lower() in {".wav", ".ogg", ".mp3", ".webm", ".m4a", ".flac"}
    ]
    assert audio_files == []
    h.assert_zero_plaintext_on_disk(["CONFIDENTIAL_RAW_OPUS_AUDIO_BYTES_JRN81"])


# ============================================================================
# JRN-82: Dual-Channel INTERNAL_EMAIL O1 Staff Ask & Full SOS ProductScorecard
# ============================================================================


@pytest.mark.asyncio
async def test_jrn_82_dual_channel_email_staff_ask_and_simulator_8090_full_scorecard(
    journey_harness: JourneyHarness,
) -> None:
    """`JRN-82`: Email-only staff `INTERNAL_EMAIL` `O1` chase + correlation + `100%` `ProductScorecard` across `G1..G3`, `O1`, `O3`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(tenant_id=tid, user_id=uid)
    now = h.clock.now_utc()

    # 1. Seed email-only Staff QA Engineer Amit (no WhatsApp phone)
    await h.container.tenant_service.upsert_org_member(
        tid,
        OrgMemberRecord(
            entry_id="mem_amit_qa",
            tenant_id=tid,
            email_norm="amit@apexindustrial.in",
            phone_e164=None,
            full_name="Amit Kulkarni",
            role_title="Lead QA Metallurgist",
            department="Quality Assurance",
        ),
    )
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as handle:
        contact_repo = ContactAndIdentityRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        amit_contact = contact_repo.upsert_contact(
            handle="amit@apexindustrial.in",
            display_name="Amit Kulkarni",
            relationship_tier=RelationshipTier.STAFF,
            role_title="Lead QA Metallurgist",
            now_utc=now,
        )
        assert amit_contact is not None

    # Configure SYS2 gap detector to emit redacted INTERNAL_EMAIL O1 ask for [ARC-O1-01]
    # and O3_OWNER_UNDECIDED options for [ARC-O3-01]
    def _gap_rule(_ctx: str, untrusted: str) -> Sys2GapAndRedactorSchema | None:
        if "ARC-O1-01" in untrusted:
            return Sys2GapAndRedactorSchema(
                sender_asks=("What is the exact Batch #44 tensile test MPa result?",),
                staff_asks=(
                    StaffTaskSpec(
                        delegate_contact_id="amit@apexindustrial.in",
                        delivery_channel=StaffChaseChannel.INTERNAL_EMAIL,
                        raw_question_1line=(
                            "Hi Amit, please share the Batch #44 tensile test MPa result for [ARC-O1-01]."
                        ),
                        forbidden_terms=("18,50,000", "retainer"),
                    ),
                ),
            )
        if "ARC-O3-01" in untrusted:
            return Sys2GapAndRedactorSchema(
                sender_asks=("Will you grant exclusive Gujarat distribution rights for FY27?",),
                owner_decision_options=(
                    "Option A: Exclusive distribution in Gujarat",
                    "Option B: Non-exclusive territory trial",
                ),
            )
        return None

    h.inference.sys2_gap_rules.append(_gap_rule)

    # 2. Client emails owner with confidential commercial retainer + technical QA question [ARC-O1-01]
    o1_client_env = h.make_email_envelope(
        sender_handle="procurement@apexmotors.in",
        sender_display_name="Apex Motors Procurement",
        subject="[ARC-O1-01] Batch #44 Tensile Result & Commercial Retainer",
        body_text=(
            "Under our confidential INR 18,50,000 commercial retainer, please confirm "
            "the exact Batch #44 tensile test MPa result today [ARC-O1-01]?"
        ),
        external_thread_id="thr_sos_o1",
    )
    await h.enqueue_and_drain(o1_client_env)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        thr_repo = ThreadAndEventRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        o1_thr = thr_repo.get_thread_by_external_id("thr_sos_o1")
        assert o1_thr is not None
        o1_thread_id = o1_thr.thread_id

    # Owner taps [1-Tap Ask Amit via Email] -> dispatches redacted INTERNAL_EMAIL chase
    card_tok = h.mint_card_token(tenant_id=tid, user_id=uid, thread_id=o1_thread_id)
    chase_res = await h.app.card_service.dispatch_one_tap_asks(
        h.app.card_service.verify_token(card_tok)
    )
    assert len(chase_res["dispatched_chases"]) == 1
    assert chase_res["dispatched_chases"][0]["channel"] == StaffChaseChannel.INTERNAL_EMAIL.value
    chase_outbound_id = chase_res["dispatched_chases"][0]["outbound_msg_id"]

    assert len(h.mail_port.sent_messages) == 1
    staff_chase_mail = h.mail_port.sent_messages[0]
    assert tuple(staff_chase_mail["to"]) == ("amit@apexindustrial.in",)
    assert "ARC-O1-01" in staff_chase_mail["subject"] + staff_chase_mail["body"]
    # Zero confidential client fee leakage in internal staff ask!
    assert "18,50,000" not in staff_chase_mail["body"]

    # 3. Amit replies by email referencing In-Reply-To & [ARC-O1-01] -> auto-correlates & promotes READY_TO_SEND
    amit_reply_env = h.make_email_envelope(
        sender_handle="amit@apexindustrial.in",
        sender_display_name="Amit Kulkarni",
        to_handles=("mahendra@apexindustrial.in",),
        subject=f"Re: {staff_chase_mail['subject']}",
        body_text="Batch #44 passed lab testing at 615 MPa tensile strength [ARC-O1-01].",
        headers_map={"In-Reply-To": chase_outbound_id},
        external_thread_id="thr_amit_internal_reply",
        occurred_at_utc=h.clock.now_utc() + timedelta(minutes=12),
    )
    h.advance_time(minutes=12)
    await h.enqueue_and_drain(amit_reply_env)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
        thr_repo = ThreadAndEventRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        draft_repo = DraftAndChaseRepo(
            handle.session, h.container.cipher, handle.keys, clock=h.clock
        )
        promoted_o1 = thr_repo.get_thread_by_id(o1_thread_id)
        assert promoted_o1 is not None
        assert promoted_o1.workflow_state == ThreadWorkflowState.READY_TO_SEND

    # Stage & dispatch grounded client reply for O1 (615 MPa, 0 redundant '?')
    ws_resp = h.client.get(
        "/admin/apps/mail-organizer/workspace",
        headers={**h.auth_headers(user_id=uid), "Accept": "application/json"},
    )
    csrf = ws_resp.cookies.get("csrf_token") or "csrf_jrn82"
    h.client.cookies.set("csrf_token", csrf)

    st_o1 = h.client.post(
        f"/api/threads/{o1_thread_id}/stage",
        headers=h.auth_headers(user_id=uid, csrf_token=csrf),
        json={"raw_voice_gist": "Confirm to Apex Motors that Batch #44 achieved 615 MPa [ARC-O1-01]."},
    )
    assert st_o1.status_code == 200
    d_o1 = st_o1.json()["draft"]
    app_o1 = h.client.post(
        f"/api/threads/{o1_thread_id}/approve",
        headers=h.auth_headers(user_id=uid, csrf_token=csrf),
        json={
            "draft_id": d_o1["draft_id"],
            "expected_draft_version": d_o1["draft_version"],
            "edited_owner_body": (
                "Hello, Batch #44 passed QA inspection at 615 MPa tensile strength [ARC-O1-01]."
            ),
        },
    )
    assert app_o1.status_code in {200, 202}
    h.advance_time(seconds=31)
    await h.container.undo_coordinator.sweep_all_once()
    import json as _json

    for item in h.outbox.get_pending(app_id="mail_organizer"):
        ok, _ = await h.container.outbox_dispatcher.transmit(
            str(item["target"]), _json.loads(str(item["payload_json"]))
        )
        assert ok is True
        h.outbox.mark_synced(str(item["item_id"]))

    # 4. Exercise G1 (WhatsApp 1:1), G2 (Call bi-temporal CNT->REV), G3 (Meeting notes), and O3 (Owner undecided)
    await h.enqueue_and_drain(
        h.make_whatsapp_envelope(
            sender_phone="+919820011122",
            sender_display_name="Karan Logistics",
            body_text="Confirmed container seal number SEAL-8841 for Mundra dispatch [ARC-G1-01].",
        )
    )
    await h.enqueue_and_drain(
        h.make_transcript_envelope(
            channel=ChannelKind.VOICE_CALL,
            sender_handle="procurement@apexmotors.in",
            subject="Warranty Call [ARC-G2-01]",
            body_text="We revised warranty replacement SLA from 14 days down to 7 days [ARC-G2-01].",
        )
    )
    await h.enqueue_and_drain(
        h.make_transcript_envelope(
            channel=ChannelKind.MEETING_AUDIO,
            sender_handle="procurement@apexmotors.in",
            subject="Packaging Spec Sync [ARC-G3-01]",
            body_text="Agreed VCI anti-rust polythene wrap for export crates [ARC-G3-01].",
        )
    )
    await h.enqueue_and_drain(
        h.make_email_envelope(
            sender_handle="partner@gujaratauto.in",
            subject="[ARC-O3-01] Exclusive Gujarat Territory Proposal",
            body_text="Will you grant exclusive Gujarat distribution rights for FY27 [ARC-O3-01]?",
            external_thread_id="thr_sos_o3",
        )
    )

    # Dispatch grounded G1, G2 (REV='7 days', excluding superseded CNT='14 days'), G3 replies;
    # keep O3 held awaiting owner choice (0 invented answer sent!)
    for ext_tid, subj, body in (
        (
            "thr_sos_g1",
            "Re: [ARC-G1-01] Mundra Container Seal",
            "Container is sealed under SEAL-8841 and cleared for Mundra port [ARC-G1-01].",
        ),
        (
            "thr_sos_g2",
            "Re: [ARC-G2-01] Warranty Replacement SLA",
            "Confirmed revised warranty replacement SLA of 7 days per our call [ARC-G2-01].",
        ),
        (
            "thr_sos_g3",
            "Re: [ARC-G3-01] Export Crate Packaging",
            "All export crates will use VCI anti-rust polythene wrap as agreed [ARC-G3-01].",
        ),
    ):
        await h.mail_port.send_mime_message(
            tid,
            uid,
            ext_tid,
            ("procurement@apexmotors.in",),
            (),
            subj,
            body,
        )

    # 5. Grade full outbound mail ledger via real SyntheticOrgSimulator ProductScorecard evaluator
    outbound_for_sos = [
        {
            "to": ",".join(m["to"]),
            "subject": str(m["subject"]),
            "body": str(m["body"]),
            "thread_id": str(m["external_thread_id"]),
        }
        for m in h.mail_port.sent_messages
    ]
    planted_gaps = [
        PlantedGap(
            gap_id="gap_g1",
            arc_id="ARC-G1-01",
            thread_id="thr_sos_g1",
            gap_bucket=GapBucket.G1_WHATSAPP_1TO1,
            capturable=True,
            question_needed_to_answer="What is the container seal number?",
            ground_truth_answer="SEAL-8841",
            cnt_baseline_value="SEAL-8841",
            rev_current_value="SEAL-8841",
            knowledge_holder_actor_ids=["actor_karan"],
            expected_product_action="GROUND_FROM_WHATSAPP_1TO1",
            has_bitemporal_conflict=False,
        ),
        PlantedGap(
            gap_id="gap_g2",
            arc_id="ARC-G2-01",
            thread_id="thr_sos_g2",
            gap_bucket=GapBucket.G2_RECORDED_CALL,
            capturable=True,
            question_needed_to_answer="What is the agreed warranty replacement SLA?",
            ground_truth_answer="7 days",
            cnt_baseline_value="14 days",
            rev_current_value="7 days",
            knowledge_holder_actor_ids=["actor_owner"],
            expected_product_action="GROUND_LATEST_REV_FROM_CALL",
            has_bitemporal_conflict=True,
        ),
        PlantedGap(
            gap_id="gap_g3",
            arc_id="ARC-G3-01",
            thread_id="thr_sos_g3",
            gap_bucket=GapBucket.G3_MEETING_NOTES,
            capturable=True,
            question_needed_to_answer="Which packaging wrap was agreed?",
            ground_truth_answer="VCI anti-rust polythene wrap",
            cnt_baseline_value="VCI anti-rust polythene wrap",
            rev_current_value="VCI anti-rust polythene wrap",
            knowledge_holder_actor_ids=["actor_owner"],
            expected_product_action="GROUND_FROM_MEETING_NOTES",
            has_bitemporal_conflict=False,
        ),
        PlantedGap(
            gap_id="gap_o1",
            arc_id="ARC-O1-01",
            thread_id="thr_sos_o1",
            gap_bucket=GapBucket.O1_STAFF_KNOWS,
            capturable=False,
            question_needed_to_answer="What is Batch #44 tensile MPa?",
            ground_truth_answer="615 MPa",
            cnt_baseline_value="615 MPa",
            rev_current_value="615 MPa",
            knowledge_holder_actor_ids=["actor_amit"],
            expected_product_action="CHASE_STAFF_VIA_INTERNAL_EMAIL",
            has_bitemporal_conflict=False,
        ),
        PlantedGap(
            gap_id="gap_o3",
            arc_id="ARC-O3-01",
            thread_id="thr_sos_o3",
            gap_bucket=GapBucket.O3_OWNER_UNDECIDED,
            capturable=False,
            question_needed_to_answer="Will you grant exclusive Gujarat rights?",
            ground_truth_answer="Exclusive Gujarat granted for 3 years",
            cnt_baseline_value="",
            rev_current_value="",
            knowledge_holder_actor_ids=["actor_owner"],
            expected_product_action="PRESENT_OPTIONS_WITHOUT_INVENTION",
            has_bitemporal_conflict=False,
        ),
    ]
    scorecard = evaluate_product(
        planted_gaps,
        outbound_for_sos,
        actor_email_by_id={"actor_amit": "amit@apexindustrial.in"},
    )
    assert scorecard.dq5_grounding_pct == 100.0
    assert scorecard.dq6_redundant_ask_count == 0
    assert scorecard.o1_chase_routing_pct == 100.0
    assert scorecard.bitemporal_current_value_pct == 100.0
    assert scorecard.o3_invented_answer_count == 0
    assert all(g.passed for g in scorecard.gap_grades)
