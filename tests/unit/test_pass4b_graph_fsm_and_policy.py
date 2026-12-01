# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Pass 4B Verification Gate — Pure Graph, State-Machine & Policy Algorithms (`STEP_04B` v1.3).

Covers:
1. `semantic_atom_graph` (`PROC-D01`): `CNT` vs `REV` `SUPERSEDES`, out-of-order historical
   protection, `CONFLICTS_WITH`, `believed_by` epistemic propagation, spreading activation,
   and cross-channel reconciliation.
2. `situation_lineage` (`PROC-D02`): `FORWARDED_COPY`, cross-channel merge, subject hijack
   `SPLIT_FROM` fork, `AMBIGUOUS_DUPLICATE_OR_NEW`, `UNVERIFIED_THIRD_PARTY_REVOCATION`,
   and authorized revocation checklist + `REVOKES_AND_SUCCEEDS` lineage DAG.
3. `multi_actor_stance` (`PROC-D03`): `DIRECT` vs `QUOTED_UNVERIFIED` / `MERE_INFORMATION`,
   `UNAUTHORIZED_PENDING_RATIFICATION`, `UNVERIFIED_THIRD_PARTY_REVOCATION`, multi-actor
   split-consensus (`W2_PEER_DEADLOCK`), `OBSERVER_CC` `@mention` override, and `reverify_on_open`.
4. `managerial_oversight` (`PROC-D04`): `PRIMARY` vs `OBSERVER_CC` vs `SUBORDINATE_OWNED`,
   `M1..M7` exact priority chain, `"No CC'd reply observed"` SLA check, `CONFIRMED_OFF_THREAD`,
   and `CASCADE_TO_TEAM` confidential span stripping + `max(T_now + 2h, T_parent_due - 24h)`.
5. `occasion_engine` & `gap_one_tap_chase` (`PROC-D04` & `PROC-D07`): 30-day crisis suppression,
   `consent_confirmed` (`0` rows persisted if declined), `RelationshipTier.formality_rank`,
   `INTERNAL_EMAIL` `O1` reference-ID (`[ARC-...]`, `PO-...`) subject preservation & `:8090`
   reply correlation, `AMOUNT_MISMATCH_HOLD`, and multi-staff barrier fan-in.
6. `bitemporal_facts`, `commitment_machine`, `decay_condenser`, and `thread_state_machine`
   (`PROC-D05`, `PROC-D06`, `PROC-D08`, `PROC-D09`).
7. Strict AST purity, zero-I/O, allowed-imports-only, zero `.now()`/`.utcnow()`, and 6-level DAG.
"""

from __future__ import annotations

import ast
from datetime import date, datetime, timedelta, timezone
import math
from pathlib import Path

import pytest

from mail_organizer_v1.contracts import (
    AttachmentMetaDto,
    AttachmentSourceKind,
    AtomKind,
    AtomRelationKind,
    BallInCourt,
    ChannelKind,
    ColdSubkind,
    CommitmentDirection,
    CommitmentDto,
    CommitmentStatus,
    ComplexityMode,
    DeadlineType,
    DekScope,
    DraftDispatchMode,
    DraftMode,
    EpistemicMode,
    EpistemicStatus,
    EvidenceTier,
    ExternalCategory,
    ExternalProviderKey,
    FactVolatility,
    FestivalRecord,
    FrozenTestClock,
    GapClass,
    HybridSearchHit,
    KnowledgeChunkDto,
    LineageRelationType,
    ManagerialMode,
    MemoryTier,
    OccasionKind,
    OrgMemberRecord,
    Polarity,
    PreT0Bucket,
    ProjectStatus,
    RecipientAction,
    RecipientRole,
    RelationshipTier,
    ResolutionChannelTag,
    RevocationChecklistItem,
    SenderAmbiguityReason,
    SituationMutationType,
    SituationStatus,
    StaffChaseChannel,
    StaffChaseStatus,
    StanceProvenance,
    TeamRelationKind,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
    WeighInTrigger,
)
from mail_organizer_v1.domain import (
    ActorStanceInput,
    AtomDecayContext,
    BitemporalFactRecord,
    CandidateAtomInput,
    DIRECT_VERIFIED_PROVENANCE,
    IncomingSituationSignal,
    InvalidCommitmentTransitionError,
    InvalidThreadStateTransitionError,
    ManagerialOversightInput,
    NO_CC_REPLY_CHECK_PHRASE,
    OccasionCandidateInput,
    SemanticAtomGraph,
    SituationLineageDag,
    StaffChaseItemState,
    SubordinateProfile,
    ThreadCondensationCandidate,
    ThreadFsmSignal,
    advance_thread_workflow_state,
    annotate_and_rank_search_hits,
    apply_revocation_checklist_confirmation,
    apply_revocation_checklist_to_commitments,
    build_cascade_to_team_spec,
    build_redacted_staff_ask_spec,
    build_revocation_checklist_items,
    classify_sender_ambiguity,
    clear_commitment_blocker,
    compute_decayed_activation,
    condense_resolved_routine_threads,
    confirm_off_thread_resolution,
    correlate_inbound_staff_chase_reply,
    detect_occasions_in_text,
    enforce_commitment_title_budget,
    evaluate_barrier_group,
    evaluate_commitment_sla,
    evaluate_k1_chunk_approval_guard,
    evaluate_managerial_oversight,
    evaluate_multi_actor_stances,
    evaluate_occasion_policy,
    evaluate_owed_to_me_chaser_staging,
    evaluate_situation_mutation,
    extract_cnt_rev_diff_rows,
    extract_subject_reference_ids,
    format_citation_prose_atom,
    format_internal_email_o1_subject,
    fulfill_commitment_cross_channel,
    ingest_candidate_atom,
    is_ack_storm_non_reentry,
    is_commitment_timer_paused,
    is_nightly_02h_window,
    link_signal_to_best_situation,
    mark_staff_chase_dispatched,
    propagate_epistemic_beliefs,
    propagate_prerequisite_unblocking,
    query_facts_as_of,
    reconcile_bitemporal_ledger,
    reconcile_cross_channel_atoms,
    record_staff_chase_reply,
    reject_defect_and_reopen,
    renegotiate_commitment,
    resolve_project_archive_status,
    reverify_on_open,
    route_information_gap,
    run_nightly_decay_pass,
    satisfy_trigger_condition,
    spread_activation,
    subordinate_profile_from_org_member,
    transition_commitment,
    traverse_atom_subgraph,
    validate_thread_workflow_transition,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGE_ROOT = REPO_ROOT / "mail_organizer_v1"
DOMAIN_ROOT = PACKAGE_ROOT / "domain"


def _make_commitment(
    commitment_id: str = "cmt_1",
    *,
    status: CommitmentStatus = CommitmentStatus.COMMITTED,
    direction: CommitmentDirection = CommitmentDirection.OWED_BY_ME,
    polarity: Polarity = Polarity.AFFIRMED,
    due_at_utc: datetime | None = None,
    counterparty_tz: str = "Asia/Kolkata",
    title_short: str = "Deliver signed MSA by Friday",
    situation_id: str | None = "sit_1",
    prerequisite_commitment_id: str | None = None,
    due_offset_workdays: int | None = None,
) -> CommitmentDto:
    return CommitmentDto(
        commitment_id=commitment_id,
        atom_id=f"atom_{commitment_id}",
        situation_id=situation_id,
        project_id="proj_1",
        thread_id="thr_1",
        dek_scope=DekScope.WORK,
        direction=direction,
        counterparty_contact_id="c_client",
        status=status,
        polarity=polarity,
        deadline_type=DeadlineType.HARD_SLA,
        prerequisite_commitment_id=prerequisite_commitment_id,
        due_offset_workdays=due_offset_workdays,
        counterparty_tz=counterparty_tz,
        due_at_utc=due_at_utc,
        title_short=title_short,
        evidence_quote="Will deliver signed MSA by Friday.",
    )


# ============================================================================
# 1. PROC-D01: SemanticAtom Graph, CNT/REV, Believed-By & Spreading Activation
# ============================================================================


class TestSemanticAtomGraph:
    def test_cnt_rev_supersedes_out_of_order_upload_and_conflicts_with(self) -> None:
        t1 = datetime(2026, 5, 10, 9, 0, tzinfo=timezone.utc)
        t2 = datetime(2026, 5, 12, 14, 0, tzinfo=timezone.utc)
        t0_historical = datetime(2026, 5, 8, 11, 0, tzinfo=timezone.utc)
        t3_dispute = datetime(2026, 5, 13, 10, 0, tzinfo=timezone.utc)

        graph = SemanticAtomGraph.empty()

        # 1. Baseline creation (A_active == empty): CNT == REV, no supersedes suffix
        graph, r1 = ingest_candidate_atom(
            graph,
            CandidateAtomInput(
                atom_id="a_base",
                source_event_id="ev_1",
                entity_slot_key="unit_price",
                value="INR 500",
                valid_from_utc=t1,
                channel=ChannelKind.EMAIL,
                speaker_contact_id="c_vendor",
                speaker_label="Vendor A",
                situation_id="sit_po",
            ),
        )
        assert r1.inserted_atom.cnt_baseline_value == "INR 500"
        assert r1.inserted_atom.rev_current_value == "INR 500"
        assert r1.inserted_atom.believed_by_contact_ids == ("c_vendor",)
        assert r1.inserted_atom.valid_until_utc is None
        assert r1.cnt_rev_diff is None
        assert (
            r1.inserted_atom.citation_prose_atom
            == "[ATOM a_base | AFFIRMED | EMAIL 2026-05-10 | Vendor A]: unit_price = INR 500"
        )

        # 2. Authoritative revision (valid_from >= a_curr.valid_from): preserves CNT, closes a_base, emits SUPERSEDES
        graph, r2 = ingest_candidate_atom(
            graph,
            CandidateAtomInput(
                atom_id="a_rev1",
                source_event_id="ev_2",
                entity_slot_key="unit_price",
                value="INR 450",
                valid_from_utc=t2,
                channel=ChannelKind.WHATSAPP,
                speaker_contact_id="c_owner",
                speaker_label="Owner",
                situation_id="sit_po",
            ),
        )
        assert r2.inserted_atom.cnt_baseline_value == "INR 500"
        assert r2.inserted_atom.rev_current_value == "INR 450"
        assert graph.atoms_by_id["a_base"].valid_until_utc == t2
        assert ("a_rev1", "a_base", AtomRelationKind.SUPERSEDES) in {
            e.as_triple() for e in r2.emitted_edges
        }
        assert r2.inserted_atom.citation_prose_atom.endswith("(supersedes baseline INR 500)")
        assert r2.cnt_rev_diff is not None
        assert r2.cnt_rev_diff.cnt_baseline == "INR 500"
        assert r2.cnt_rev_diff.rev_current == "INR 450"

        # 3. Late out-of-order upload (t0 < t2): inserts closed at t2 and NEVER overwrites INR 450
        graph, r_ooo = ingest_candidate_atom(
            graph,
            CandidateAtomInput(
                atom_id="a_zip_old",
                source_event_id="ev_zip",
                entity_slot_key="unit_price",
                value="INR 520",
                valid_from_utc=t0_historical,
                channel=ChannelKind.WHATSAPP_ZIP,
                speaker_contact_id="c_vendor",
                speaker_label="Vendor A",
                situation_id="sit_po",
            ),
        )
        assert r_ooo.was_out_of_order_historical is True
        assert r_ooo.inserted_atom.valid_until_utc == t2
        assert graph.atoms_by_id["a_rev1"].rev_current_value == "INR 450"
        assert graph.atoms_by_id["a_rev1"].valid_until_utc is None
        assert ("a_rev1", "a_zip_old", AtomRelationKind.SUPERSEDES) in {
            e.as_triple() for e in r_ooo.emitted_edges
        }

        # 4. Non-authoritative DISPUTED claim: keeps a_rev1 active and emits CONFLICTS_WITH
        graph, r_disp = ingest_candidate_atom(
            graph,
            CandidateAtomInput(
                atom_id="a_disp",
                source_event_id="ev_3",
                entity_slot_key="unit_price",
                value="INR 480",
                valid_from_utc=t3_dispute,
                channel=ChannelKind.EMAIL,
                speaker_contact_id="c_junior",
                speaker_label="Junior Rep",
                epistemic_status=EpistemicStatus.DISPUTED,
                situation_id="sit_po",
            ),
        )
        assert graph.atoms_by_id["a_rev1"].valid_until_utc is None
        assert r_disp.inserted_atom.believed_by_contact_ids == ("c_junior",)
        assert ("a_disp", "a_rev1", AtomRelationKind.CONFLICTS_WITH) in {
            e.as_triple() for e in r_disp.emitted_edges
        }

        diff_rows = extract_cnt_rev_diff_rows(graph, situation_id="sit_po")
        assert len(diff_rows) == 1
        assert diff_rows[0].rev_current == "INR 450"

    def test_cross_channel_corroboration_belief_propagation_and_spreading_activation(self) -> None:
        t1 = datetime(2026, 5, 10, 9, 0, tzinfo=timezone.utc)
        t2 = datetime(2026, 5, 10, 10, 0, tzinfo=timezone.utc)
        t3 = datetime(2026, 5, 11, 12, 0, tzinfo=timezone.utc)

        candidates = [
            CandidateAtomInput(
                atom_id="a_issue",
                source_event_id="e1",
                entity_slot_key="gateway_health",
                value="502_TIMEOUT",
                valid_from_utc=t1,
                atom_kind=AtomKind.ISSUE,
                speaker_contact_id="c_ops",
                speaker_label="Ops",
            ),
            CandidateAtomInput(
                atom_id="a_ship_1",
                source_event_id="e2",
                entity_slot_key="ship_date",
                value="2026-05-20",
                valid_from_utc=t1,
                channel=ChannelKind.EMAIL,
                speaker_contact_id="c_alice",
                speaker_label="Alice",
            ),
            # Same value corroborated on WhatsApp by Bob -> SUPPORTS + merged believed_by
            CandidateAtomInput(
                atom_id="a_ship_wa",
                source_event_id="e3",
                entity_slot_key="ship_date",
                value="2026-05-20",
                valid_from_utc=t2,
                channel=ChannelKind.WHATSAPP,
                speaker_contact_id="c_bob",
                speaker_label="Bob",
            ),
            # Later Alice revises ship_date to 2026-05-25 -> Bob still holds stale belief!
            CandidateAtomInput(
                atom_id="a_ship_rev",
                source_event_id="e4",
                entity_slot_key="ship_date",
                value="2026-05-25",
                valid_from_utc=t3,
                channel=ChannelKind.EMAIL,
                speaker_contact_id="c_alice",
                speaker_label="Alice",
                prerequisite_atom_ids=("a_issue",),
                resolves_issue_atom_ids=("a_issue",),
            ),
        ]

        graph, results = reconcile_cross_channel_atoms(SemanticAtomGraph.empty(), candidates)
        assert results[2].was_cross_channel_corroboration is True
        assert graph.atoms_by_id["a_issue"].valid_until_utc == t3

        belief_report = propagate_epistemic_beliefs(graph)
        assert belief_report.active_slot_atom_by_slot["ship_date"] == "a_ship_rev"
        assert belief_report.stale_believers_by_slot["ship_date"] == ("c_bob",)

        act = spread_activation(graph, {"a_ship_rev": 1.0}, max_hops=2)
        assert act.scores_by_atom_id["a_ship_rev"] == 1.0
        assert act.scores_by_atom_id["a_issue"] > 0.25
        assert act.ranked_atom_ids[0] == "a_ship_rev"

        sub_atoms, sub_edges = traverse_atom_subgraph(graph, ["a_ship_rev"], max_hops=1)
        assert {a.atom_id for a in sub_atoms} >= {"a_ship_rev", "a_issue", "a_ship_1"}
        assert len(sub_edges) >= 2

        direct_prose = format_citation_prose_atom(
            atom_id="x1",
            polarity=Polarity.NEGATED,
            channel=ChannelKind.VOICE_CALL,
            valid_from_utc=t1,
            speaker_label="CFO",
            slot_key="discount",
            rev_current_value="0%",
            cnt_baseline_value="10%",
        )
        assert (
            direct_prose
            == "[ATOM x1 | NEGATED | VOICE_CALL 2026-05-10 | CFO]: discount = 0% (supersedes baseline 10%)"
        )


# ============================================================================
# 2. PROC-D02: Situation Lineage, Hijack Split, Duplicate Hold & Revocation
# ============================================================================


class TestSituationLineage:
    def test_cross_channel_merge_vs_subject_hijack_split_and_ambiguous_duplicate_hold(self) -> None:
        t0 = datetime(2026, 6, 1, 10, 0, tzinfo=timezone.utc)

        # Create initial situation on Email
        init_dec = evaluate_situation_mutation(
            None,
            IncomingSituationSignal(
                event_id="ev_100",
                thread_id="thr_email_1",
                channel=ChannelKind.EMAIL,
                occurred_at_utc=t0,
                actor_contact_id="c_buyer",
                actor_org_rank=3,
                counterparty_contact_ids=("c_buyer",),
                root_claim_hash="hash_po_1",
                hard_identifiers=("po-500",),
                entity_tokens=("po-500", "valves", "mumbai", "warehouse"),
                deliverable_slot_key="valve_order",
                numeric_quantity=100.0,
                recipient_action=RecipientAction.COMMIT_DELIVERABLE,
                proposed_new_situation_id="sit_valves",
            ),
        )
        sit = init_dec.primary_situation
        assert init_dec.mutation_type == SituationMutationType.NEW_SITUATION
        assert sit.status == SituationStatus.ACTIVE

        # 1. Exact root_claim_hash forwarded copy -> indep_corroboration_count unchanged
        fwd_dec = evaluate_situation_mutation(
            sit,
            IncomingSituationSignal(
                event_id="ev_101",
                thread_id="thr_fwd",
                channel=ChannelKind.EMAIL,
                occurred_at_utc=t0 + timedelta(hours=1),
                actor_contact_id="c_colleague",
                root_claim_hash="hash_po_1",
            ),
        )
        assert fwd_dec.mutation_type == SituationMutationType.FORWARDED_COPY
        assert fwd_dec.primary_situation.indep_corroboration_count == sit.indep_corroboration_count

        # 2. Cross-channel WhatsApp ping within 24h referencing PO-500 -> CORROBORATES_EXISTING
        wa_merge = link_signal_to_best_situation(
            [sit],
            IncomingSituationSignal(
                event_id="ev_102",
                thread_id="thr_wa_1",
                channel=ChannelKind.WHATSAPP,
                occurred_at_utc=t0 + timedelta(hours=3),
                actor_contact_id="c_buyer",
                counterparty_contact_ids=("c_buyer",),
                root_claim_hash="hash_wa_ping",
                hard_identifiers=("po-500",),
                entity_tokens=("po-500", "valves", "urgent"),
                deliverable_slot_key="valve_order",
                numeric_quantity=100.0,
                recipient_action=RecipientAction.COMMIT_DELIVERABLE,
            ),
        )
        assert wa_merge.mutation_type == SituationMutationType.CORROBORATES_EXISTING
        assert wa_merge.primary_situation.indep_corroboration_count == 2
        assert ChannelKind.WHATSAPP in wa_merge.primary_situation.channels_seen

        # 3. Subject hijack on same email thread (entity_jaccard < 0.15 + distinct RecipientAction) -> SPLIT_FROM
        hijack_dec = evaluate_situation_mutation(
            wa_merge.primary_situation,
            IncomingSituationSignal(
                event_id="ev_103",
                thread_id="thr_email_1",
                channel=ChannelKind.EMAIL,
                occurred_at_utc=t0 + timedelta(hours=5),
                actor_contact_id="c_buyer",
                root_claim_hash="hash_hijack",
                hard_identifiers=(),
                entity_tokens=("annual", "security", "questionnaire", "soc2"),
                deliverable_slot_key="soc2_review",
                recipient_action=RecipientAction.REVIEW_DOCUMENT,
                proposed_new_situation_id="sit_soc2_fork",
            ),
        )
        assert hijack_dec.mutation_type == SituationMutationType.SPLIT_FROM
        assert hijack_dec.spawned_situation is not None
        assert hijack_dec.spawned_situation.situation_id == "sit_soc2_fork"
        assert hijack_dec.lineage_edge is not None
        assert hijack_dec.lineage_edge.relation_type == LineageRelationType.SPLIT_FROM

        # 4. Same counterparty + same deliverable WITHOUT hard ID > 24h -> AMBIGUOUS_DUPLICATE_OR_NEW
        no_id_sit = evaluate_situation_mutation(
            None,
            IncomingSituationSignal(
                event_id="ev_200",
                thread_id="thr_order_a",
                channel=ChannelKind.EMAIL,
                occurred_at_utc=t0,
                actor_contact_id="c_buyer",
                counterparty_contact_ids=("c_buyer",),
                deliverable_slot_key="copper_coils",
                numeric_quantity=50.0,
                entity_tokens=("copper", "coils", "dispatch"),
                proposed_new_situation_id="sit_coils",
            ),
        ).primary_situation

        ambig_dec = evaluate_situation_mutation(
            no_id_sit,
            IncomingSituationSignal(
                event_id="ev_201",
                thread_id="thr_wa_order",
                channel=ChannelKind.WHATSAPP,
                occurred_at_utc=t0 + timedelta(hours=36),
                actor_contact_id="c_buyer",
                counterparty_contact_ids=("c_buyer",),
                deliverable_slot_key="copper_coils",
                numeric_quantity=50.0,
                entity_tokens=("copper", "coils", "send"),
            ),
        )
        assert ambig_dec.mutation_type == SituationMutationType.AMBIGUOUS_DUPLICATE_OR_NEW
        assert ambig_dec.primary_situation.status == SituationStatus.AMBIGUOUS_DUPLICATE_OR_NEW

    def test_revocation_authority_gate_checklist_and_lineage_dag(self) -> None:
        t0 = datetime(2026, 6, 2, 9, 0, tzinfo=timezone.utc)
        base_sit = evaluate_situation_mutation(
            None,
            IncomingSituationSignal(
                event_id="ev_base",
                thread_id="thr_1",
                channel=ChannelKind.EMAIL,
                occurred_at_utc=t0,
                actor_contact_id="c_vp_client",
                actor_org_rank=5,
                hard_identifiers=("msa-9",),
                proposed_new_situation_id="sit_msa_v1",
            ),
        ).primary_situation
        cmt_deliver = _make_commitment("cmt_deliver", situation_id="sit_msa_v1")
        cmt_audit = _make_commitment(
            "cmt_audit",
            situation_id="sit_msa_v1",
            title_short="Retain compliance audit log",
        )

        # 1. Unauthorized 3rd party claims cancellation -> UNVERIFIED_THIRD_PARTY_REVOCATION + W3
        unauth_rev = evaluate_situation_mutation(
            base_sit,
            IncomingSituationSignal(
                event_id="ev_unauth_rev",
                thread_id="thr_wa",
                channel=ChannelKind.WHATSAPP,
                occurred_at_utc=t0 + timedelta(hours=2),
                actor_contact_id="c_random_broker",
                is_unverified_third_party=True,
                hard_identifiers=("msa-9",),
                is_revocation=True,
            ),
            open_commitments=(cmt_deliver, cmt_audit),
        )
        assert (
            unauth_rev.primary_situation.status
            == SituationStatus.UNVERIFIED_THIRD_PARTY_REVOCATION
        )
        assert unauth_rev.weigh_in_trigger == WeighInTrigger.W3_AUTHORITY_BREACH
        assert all(c.status == CommitmentStatus.COMMITTED for c in unauth_rev.updated_commitments)

        # 2. Authorized initiator revokes & spawns successor -> PENDING_REVOCATION_CONFIRM + checklist
        auth_rev = evaluate_situation_mutation(
            base_sit,
            IncomingSituationSignal(
                event_id="ev_auth_rev",
                thread_id="thr_1",
                channel=ChannelKind.EMAIL,
                occurred_at_utc=t0 + timedelta(hours=4),
                actor_contact_id="c_vp_client",
                actor_org_rank=5,
                hard_identifiers=("msa-10",),
                is_revocation=True,
                spawns_successor_on_revoke=True,
                proposed_new_situation_id="sit_msa_v2",
            ),
            open_commitments=(cmt_deliver, cmt_audit),
            keep_open_commitment_ids=frozenset({"cmt_audit"}),
        )
        assert auth_rev.primary_situation.status == SituationStatus.PENDING_REVOCATION_CONFIRM
        assert auth_rev.spawned_situation is not None
        assert auth_rev.spawned_situation.situation_id == "sit_msa_v2"
        assert auth_rev.lineage_edge is not None
        assert auth_rev.lineage_edge.relation_type == LineageRelationType.REVOKES_AND_SUCCEEDS
        assert all(
            c.status == CommitmentStatus.PENDING_REVOCATION_CONFIRM
            for c in auth_rev.updated_commitments
        )
        assert len(auth_rev.revocation_checklist) == 2

        # Confirm checklist -> parent SUPERSEDED_BY_CHAIN, cmt_deliver SUPERSEDED, cmt_audit COMMITTED
        final_sit, final_cmts = apply_revocation_checklist_confirmation(
            auth_rev.primary_situation,
            auth_rev.updated_commitments,
            auth_rev.revocation_checklist,
            has_successor=True,
        )
        assert final_sit.status == SituationStatus.SUPERSEDED_BY_CHAIN
        cmt_by_id = {c.commitment_id: c for c in final_cmts}
        assert cmt_by_id["cmt_deliver"].status == CommitmentStatus.SUPERSEDED
        assert cmt_by_id["cmt_audit"].status == CommitmentStatus.COMMITTED

        # DAG cycle check & successor resolution
        dag = SituationLineageDag(
            situations_by_id={
                final_sit.situation_id: final_sit,
                auth_rev.spawned_situation.situation_id: auth_rev.spawned_situation,
            }
        ).with_edge(auth_rev.lineage_edge)
        assert dag.resolve_active_successor("sit_msa_v1") == auth_rev.spawned_situation
        with pytest.raises(ValueError, match="cycle"):
            dag.with_edge(
                auth_rev.lineage_edge.__class__(
                    parent_situation_id="sit_msa_v2",
                    child_situation_id="sit_msa_v1",
                    relation_type=LineageRelationType.EXTENDS,
                    created_at_utc=t0,
                )
            )


# ============================================================================
# 3. PROC-D03: Multi-Actor Stance, Ratification, Dissent & Reverify-On-Open
# ============================================================================


class TestMultiActorStance:
    def test_provenance_zero_mutation_authority_breach_dissent_and_cc_promotion(self) -> None:
        assert DIRECT_VERIFIED_PROVENANCE is StanceProvenance.DIRECT

        # 1. QUOTED_UNVERIFIED and MERE_INFORMATION produce 0 mutations
        res_zero = evaluate_multi_actor_stances(
            [
                ActorStanceInput(
                    actor_contact_id="c_quoted",
                    actor_display_name="Quoted CFO",
                    epistemic_mode=EpistemicMode.BINDING_DECISION,
                    provenance=StanceProvenance.QUOTED_UNVERIFIED,
                    slot_key="budget",
                    proposed_value="INR 9,000,000",
                ),
                ActorStanceInput(
                    actor_contact_id="c_fyi",
                    actor_display_name="FYI Analyst",
                    epistemic_mode=EpistemicMode.MERE_INFORMATION,
                    provenance=StanceProvenance.DIRECT,
                    slot_key="budget",
                    proposed_value="INR 9,000,000",
                ),
            ],
            initial_recipient_role=RecipientRole.OBSERVER_CC,
        )
        assert all(
            not ev.allow_fact_mutation and not ev.allow_commitment_mutation
            for ev in res_zero.per_actor_evaluations
        )
        assert res_zero.target_ui_zone == UiZone.BRIEFING_WAITING

        # 2. Junior internal cap breach & TECHNICAL_ONLY commercial commitment -> UNAUTHORIZED_PENDING_RATIFICATION + W3
        res_unauth = evaluate_multi_actor_stances(
            [
                ActorStanceInput(
                    actor_contact_id="c_junior_pm",
                    actor_display_name="Junior PM",
                    epistemic_mode=EpistemicMode.BINDING_DECISION,
                    provenance=StanceProvenance.DIRECT,
                    slot_key="discount_pct",
                    proposed_value="25%",
                    exposure_amount=500_000.0,
                    authority_cap=100_000.0,
                    is_internal_actor=True,
                ),
                ActorStanceInput(
                    actor_contact_id="c_ext_eng",
                    actor_display_name="Vendor Dev",
                    epistemic_mode=EpistemicMode.BINDING_DECISION,
                    provenance=StanceProvenance.DIRECT,
                    slot_key="penalty_waiver",
                    proposed_value="WAIVED",
                    is_internal_actor=False,
                    is_commercial_term=True,
                    external_role="TECHNICAL_ONLY",
                ),
            ],
            initial_recipient_role=RecipientRole.OBSERVER_CC,
        )
        assert all(
            ev.resulting_epistemic_status == EpistemicStatus.UNAUTHORIZED_PENDING_RATIFICATION
            for ev in res_unauth.per_actor_evaluations
        )
        assert res_unauth.primary_weigh_in_trigger == WeighInTrigger.W3_AUTHORITY_BREACH
        assert res_unauth.target_ui_zone == UiZone.ACTION_QUEUE

        # 3. Unverified third-party revocation claim -> UNVERIFIED_THIRD_PARTY_REVOCATION
        res_rev_hold = evaluate_multi_actor_stances(
            [
                ActorStanceInput(
                    actor_contact_id="c_3p",
                    actor_display_name="External Broker",
                    epistemic_mode=EpistemicMode.BINDING_DECISION,
                    provenance=StanceProvenance.DIRECT,
                    is_revocation_claim=True,
                    is_authorized_revoker=False,
                )
            ]
        )
        assert (
            res_rev_hold.hold_situation_status
            == SituationStatus.UNVERIFIED_THIRD_PARTY_REVOCATION
        )
        assert res_rev_hold.primary_weigh_in_trigger == WeighInTrigger.W3_AUTHORITY_BREACH

        # 4. Multi-actor peer dissent + direct @owner_alias override on OBSERVER_CC -> PRIMARY
        res_dissent = evaluate_multi_actor_stances(
            [
                ActorStanceInput(
                    actor_contact_id="c_peer_1",
                    actor_display_name="Lead A",
                    epistemic_mode=EpistemicMode.OPINION_PROPOSAL,
                    provenance=StanceProvenance.DIRECT,
                    slot_key="launch_region",
                    proposed_value="APAC_FIRST",
                    org_rank=3,
                ),
                ActorStanceInput(
                    actor_contact_id="c_peer_2",
                    actor_display_name="Lead B",
                    epistemic_mode=EpistemicMode.OBJECTION,
                    provenance=StanceProvenance.DIRECT,
                    slot_key="launch_region",
                    proposed_value="EU_FIRST",
                    org_rank=3,
                    authored_text="We cannot ship APAC first. @mahendra please weigh in to decide.",
                ),
            ],
            initial_recipient_role=RecipientRole.OBSERVER_CC,
            owner_aliases=("mahendra@acme.in",),
            learned_nicknames=("Mahi",),
        )
        assert res_dissent.has_split_consensus_or_dissent is True
        assert "launch_region" in res_dissent.contested_slot_keys
        assert WeighInTrigger.W2_PEER_DEADLOCK in res_dissent.active_weigh_in_triggers
        assert res_dissent.owner_directly_tasked is True
        assert res_dissent.effective_recipient_role == RecipientRole.PRIMARY
        assert res_dissent.target_ui_zone == UiZone.ACTION_QUEUE

    def test_reverify_on_open_detects_newer_authoritative_resolution(self) -> None:
        t_event = datetime(2026, 6, 5, 10, 0, tzinfo=timezone.utc)
        t_later = datetime(2026, 6, 5, 10, 30, tzinfo=timezone.utc)
        _, mut = ingest_candidate_atom(
            SemanticAtomGraph.empty(),
            CandidateAtomInput(
                atom_id="a_resolved",
                source_event_id="ev_lat",
                entity_slot_key="launch_region",
                value="EU_FIRST",
                valid_from_utc=t_later,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
            ),
        )
        check = reverify_on_open(
            t_event,
            ("launch_region",),
            (mut.inserted_atom,),
        )
        assert check.all_contested_resolved is True
        assert check.resolved_slots["launch_region"].rev_current_value == "EU_FIRST"


# ============================================================================
# 4. PROC-D04: Managerial Oversight (M1-M7), Off-Thread & Cascade-To-Team
# ============================================================================


class TestManagerialOversight:
    def test_m1_to_m7_priority_silent_cc_vs_sla_breach_mention_and_cascade(self) -> None:
        clock = FrozenTestClock(datetime(2026, 7, 10, 9, 0, tzinfo=timezone.utc))
        inbound_t = clock.now_utc()

        org_sub_1 = OrgMemberRecord(
            entry_id="org_1",
            tenant_id="acme",
            email_norm="ananya@acme.in",
            full_name="Ananya Rao",
            role_title="Account Manager",
            department="Sales",
            reports_to_email="owner@acme.in",
            authority_cap_inr=100_000,
            can_sign_external=False,
            backup_email="vikram@acme.in",
            leave_windows_json='[{"start": "2026-07-20", "end": "2026-07-22"}]',
        )
        sub_ananya = subordinate_profile_from_org_member(org_sub_1, contact_id="c_ananya")
        sub_vikram = SubordinateProfile(
            contact_id="c_vikram",
            handle="vikram@acme.in",
            full_name="Vikram Sen",
            authority_cap_inr=150_000.0,
            can_sign_external=True,
        )

        # 1. M1_QUIET_WATCH within 4h SLA -> BRIEFING_WAITING, BallInCourt.DELEGATEE
        m1 = evaluate_managerial_oversight(
            ManagerialOversightInput(
                thread_id="thr_sub",
                inbound_at_utc=inbound_t,
                now_utc=inbound_t + timedelta(hours=1),
                owner_handles=("owner@acme.in",),
                to_handles=("ananya@acme.in",),
                cc_handles=("owner@acme.in",),
                subordinates=(sub_ananya,),
                exposure_inr=50_000.0,
            )
        )
        assert m1.managerial_mode == ManagerialMode.M1_QUIET_WATCH
        assert m1.ui_zone == UiZone.BRIEFING_WAITING
        assert m1.ball_in_court == BallInCourt.DELEGATEE
        assert m1.promote_to_action_queue is False

        # 2. M2_NO_REPLY_SLA once 4h SLA elapses -> ACTION_QUEUE + "No CC'd reply observed"
        clock.advance(4 * 3600)
        m2 = evaluate_managerial_oversight(
            ManagerialOversightInput(
                thread_id="thr_sub",
                inbound_at_utc=inbound_t,
                now_utc=clock.now_utc(),
                owner_handles=("owner@acme.in",),
                to_handles=("ananya@acme.in",),
                cc_handles=("owner@acme.in",),
                subordinates=(sub_ananya,),
                exposure_inr=50_000.0,
            )
        )
        assert m2.managerial_mode == ManagerialMode.M2_NO_REPLY_SLA
        assert m2.ui_zone == UiZone.ACTION_QUEUE
        assert m2.status_banner is not None and NO_CC_REPLY_CHECK_PHRASE in m2.status_banner

        # 3. Off-thread confirmation resolves commitment with CONFIRMED_OFF_THREAD
        delegated_cmt = _make_commitment(
            "cmt_del",
            direction=CommitmentDirection.DELEGATED_WATCHING,
        )
        fulfilled_off = confirm_off_thread_resolution(delegated_cmt)
        assert fulfilled_off.status == CommitmentStatus.FULFILLED
        assert fulfilled_off.resolved_by_channel == "CONFIRMED_OFF_THREAD"

        # 4. Priority check: M6 > M3 > M4 > M5 > M7
        ooo_date_utc = datetime(2026, 7, 21, 10, 0, tzinfo=timezone.utc)
        m3 = evaluate_managerial_oversight(
            ManagerialOversightInput(
                thread_id="thr_ooo",
                inbound_at_utc=ooo_date_utc,
                now_utc=ooo_date_utc,
                owner_handles=("owner@acme.in",),
                to_handles=("ananya@acme.in",),
                cc_handles=("owner@acme.in",),
                subordinates=(sub_ananya,),
            )
        )
        assert m3.managerial_mode == ManagerialMode.M3_OOO_INTERCEPT
        assert m3.suggested_backup_handle == "vikram@acme.in"

        # M6 outranks M3 even when subordinate is OOO
        m6 = evaluate_managerial_oversight(
            ManagerialOversightInput(
                thread_id="thr_vip_hostile",
                inbound_at_utc=ooo_date_utc,
                now_utc=ooo_date_utc,
                owner_handles=("owner@acme.in",),
                to_handles=("ananya@acme.in",),
                cc_handles=("owner@acme.in",),
                subordinates=(sub_ananya,),
                counterparty_tier=RelationshipTier.VIP,
                is_hostile_tone=True,
            )
        )
        assert m6.managerial_mode == ManagerialMode.M6_VIP_HOSTILE_HOLD
        assert m6.hold_subordinate_auto_reply is True

        # M4 cap breach (exposure 250k > 100k cap)
        m4 = evaluate_managerial_oversight(
            ManagerialOversightInput(
                thread_id="thr_cap",
                inbound_at_utc=inbound_t,
                now_utc=inbound_t,
                owner_handles=("owner@acme.in",),
                to_handles=("ananya@acme.in",),
                cc_handles=("owner@acme.in",),
                subordinates=(sub_ananya,),
                exposure_inr=250_000.0,
            )
        )
        assert m4.managerial_mode == ManagerialMode.M4_CAP_EXCEEDED

        # M5 fact contradiction rescue
        m5 = evaluate_managerial_oversight(
            ManagerialOversightInput(
                thread_id="thr_fact",
                inbound_at_utc=inbound_t,
                now_utc=inbound_t,
                owner_handles=("owner@acme.in",),
                to_handles=("ananya@acme.in",),
                cc_handles=("owner@acme.in",),
                subordinates=(sub_ananya,),
                has_fact_contradiction=True,
            )
        )
        assert m5.managerial_mode == ManagerialMode.M5_FACT_RESCUE

        # M7 >= 2 subordinates in To: without single assigned owner
        m7 = evaluate_managerial_oversight(
            ManagerialOversightInput(
                thread_id="thr_multi",
                inbound_at_utc=inbound_t,
                now_utc=inbound_t,
                owner_handles=("owner@acme.in",),
                to_handles=("ananya@acme.in", "vikram@acme.in"),
                cc_handles=("owner@acme.in",),
                subordinates=(sub_ananya, sub_vikram),
            )
        )
        assert m7.managerial_mode == ManagerialMode.M7_MULTI_OWNER_ASSIGN
        assert m7.ui_zone == UiZone.ACTION_QUEUE

        # Explicit @mention on silent Cc: promotes owner to PRIMARY
        mention_promo = evaluate_managerial_oversight(
            ManagerialOversightInput(
                thread_id="thr_cc",
                inbound_at_utc=inbound_t,
                now_utc=inbound_t,
                owner_handles=("owner@acme.in",),
                to_handles=("peer@acme.in",),
                cc_handles=("owner@acme.in",),
                authored_body_text="Looping in @owner — please approve the exception.",
            )
        )
        assert mention_promo.effective_recipient_role == RecipientRole.PRIMARY
        assert mention_promo.ui_zone == UiZone.ACTION_QUEUE

        # CASCADE_TO_TEAM: 0 confidential overlap + max(T_now + 2h, T_parent_due - 24h)
        cascade = build_cascade_to_team_spec(
            "Prepare technical slides (Board M&A Valuation $40M) for client review.",
            redacted_confidential_spans=("Board M&A Valuation $40M",),
            now_utc=inbound_t,
            parent_due_utc=inbound_t + timedelta(hours=10),  # T_parent - 24h < T_now + 2h -> clamps to T_now + 2h!
        )
        assert "40m" not in cascade.sanitized_instructions_text.casefold()
        assert "valuation" not in cascade.sanitized_instructions_text.casefold()
        assert cascade.due_sub_utc == inbound_t + timedelta(hours=2)
        assert cascade.draft_mode == DraftMode.TEAM_CASCADE_REWORD


# ============================================================================
# 5. Occasion Engine & Gap 1-Tap Chase (Crisis Suppression, O1 Ref-ID, Barrier)
# ============================================================================


class TestOccasionAndGapChaseEngines:
    def test_occasion_consent_gate_30d_crisis_suppression_and_formality_rank(self) -> None:
        t0 = datetime(2026, 10, 20, 9, 0, tzinfo=timezone.utc)
        diwali = FestivalRecord(
            cal_id="cal_diwali",
            tenant_id="acme",
            cal_date=date(2026, 10, 20),
            region_code="IN",
            occasion_name="Diwali",
            is_company_holiday=True,
            enable_festival_wish=True,
        )

        found = detect_occasions_in_text(
            "Congratulations on your promotion and 5 years at Acme! Happy Diwali!",
            now_utc=t0,
            festivals=(diwali,),
            contact_region_code="IN",
        )
        assert OccasionKind.WORK_ANNIVERSARY in found
        assert OccasionKind.FESTIVAL in found

        # 1. Bereavement WITHOUT consent -> 0 rows persisted, DEK_personal, private_1to1_only
        bereave_declined = evaluate_occasion_policy(
            OccasionCandidateInput(
                contact_id="c_vip",
                occasion_kind=OccasionKind.BEREAVEMENT,
                relationship_tier=RelationshipTier.VIP,
                now_utc=t0,
                consent_confirmed=False,
            )
        )
        assert bereave_declined.persist_allowed is False
        assert bereave_declined.persisted_rows_budget == 0
        assert bereave_declined.dek_scope == DekScope.PERSONAL
        assert bereave_declined.private_1to1_only is True
        assert bereave_declined.allow_reply_all is False
        assert bereave_declined.creates_30d_crisis_suppression is True

        # Bereavement WITH consent -> 1 row persisted under PERSONAL DEK
        bereave_consented = evaluate_occasion_policy(
            OccasionCandidateInput(
                contact_id="c_vip",
                occasion_kind=OccasionKind.BEREAVEMENT,
                relationship_tier=RelationshipTier.VIP,
                now_utc=t0,
                consent_confirmed=True,
            )
        )
        assert bereave_consented.persist_allowed is True
        assert bereave_consented.persisted_rows_budget == 1

        # 2. Festival greeting suppressed within 30 days of crisis/bereavement (Day 15 -> suppressed)
        suppressed_15d = evaluate_occasion_policy(
            OccasionCandidateInput(
                contact_id="c_vip",
                occasion_kind=OccasionKind.FESTIVAL,
                relationship_tier=RelationshipTier.VIP,
                now_utc=t0,
                last_crisis_at_utc=t0 - timedelta(days=15),
                festival_record=diwali,
                contact_region_code="IN",
            )
        )
        assert suppressed_15d.suppressed is True
        assert suppressed_15d.suppression_reason == "WITHIN_30D_CRISIS_SUPPRESSION_WINDOW"

        # Active dispute also suppresses celebratory greetings
        suppressed_dispute = evaluate_occasion_policy(
            OccasionCandidateInput(
                contact_id="c_vip",
                occasion_kind=OccasionKind.WORK_ANNIVERSARY,
                relationship_tier=RelationshipTier.VIP,
                now_utc=t0,
                has_active_crisis_or_dispute=True,
            )
        )
        assert suppressed_dispute.suppressed is True

        # Day 31 after crisis with no active dispute -> allowed, matching formality_rank!
        allowed_31d = evaluate_occasion_policy(
            OccasionCandidateInput(
                contact_id="c_official",
                occasion_kind=OccasionKind.WORK_ANNIVERSARY,
                relationship_tier=RelationshipTier.OFFICIAL,
                now_utc=t0,
                last_crisis_at_utc=t0 - timedelta(days=31),
                parent_subject="Re: [ARC-7701] Confidential Pricing Milestone",
                forbidden_terms_stripped=("Confidential Pricing",),
                is_internal_email_o1_check=True,
            )
        )
        assert allowed_31d.suppressed is False
        assert allowed_31d.formality_rank == 5
        assert allowed_31d.tone_posture == "STRICT_FORMAL_PROTOCOL"
        assert allowed_31d.dispatch_mode == DraftDispatchMode.STAGE_NATIVE_DRAFT
        assert allowed_31d.formatted_subject == "Re: [Internal Check] [ARC-7701] Milestone"

        # Annual deduplication blocks second wish in same year
        dup_year = evaluate_occasion_policy(
            OccasionCandidateInput(
                contact_id="c_client",
                occasion_kind=OccasionKind.BIRTHDAY,
                relationship_tier=RelationshipTier.CLIENT,
                now_utc=t0,
                last_wished_year=2026,
            )
        )
        assert dup_year.suppressed is True
        assert dup_year.suppression_reason == "ALREADY_WISHED_THIS_YEAR"

    def test_internal_email_o1_ref_id_preservation_reply_correlation_and_barrier_fan_in(
        self,
    ) -> None:
        t_now = datetime(2026, 8, 3, 10, 0, tzinfo=timezone.utc)
        thread_sla = t_now + timedelta(hours=3)  # thread_sla - 60m = t_now + 2h < t_now + 4h!

        parent_subj = "Re: Fwd: [ARC-8090-42] VIP Rebate 18% on PO-9921 (Project Stealth)"
        forbidden = ("VIP Rebate 18%", "Project Stealth")

        refs = extract_subject_reference_ids(parent_subj, forbidden_terms=forbidden)
        assert "[ARC-8090-42]" in refs
        assert "PO-9921" in refs

        spec_wh, subj_wh = build_redacted_staff_ask_spec(
            chase_id="ch_wh",
            barrier_group_id="bg_1",
            delegate_contact_id="c_warehouse",
            delivery_channel=StaffChaseChannel.INTERNAL_EMAIL,
            raw_question="Can we dispatch 200 units for PO-9921 (VIP Rebate 18% Project Stealth) today?",
            forbidden_terms=forbidden,
            now_utc=t_now,
            thread_sla_due_utc=thread_sla,
            parent_subject=parent_subj,
        )
        assert subj_wh == "Re: [Internal Check] [ARC-8090-42] on PO-9921"
        assert format_internal_email_o1_subject(parent_subj, forbidden) == subj_wh
        assert spec_wh.sla_cutoff_utc == t_now + timedelta(hours=2)
        for fb in forbidden:
            assert fb.casefold() not in spec_wh.redacted_question_1line.casefold()
            assert fb.casefold() not in subj_wh.casefold()

        spec_fin, _ = build_redacted_staff_ask_spec(
            chase_id="ch_fin",
            barrier_group_id="bg_1",
            delegate_contact_id="c_finance",
            delivery_channel=StaffChaseChannel.WHATSAPP,
            raw_question="Has wire for INV-551 cleared?",
            forbidden_terms=(),
            now_utc=t_now,
            thread_sla_due_utc=thread_sla,
        )

        ch1 = mark_staff_chase_dispatched(
            StaffChaseItemState(
                spec=spec_wh,
                outbound_subject=subj_wh,
                reference_ids=("[ARC-8090-42]", "PO-9921"),
            ),
            outbound_msg_id="<chase-wh@acme.local:8090>",
            dispatched_at_utc=t_now,
        )
        ch2 = mark_staff_chase_dispatched(
            StaffChaseItemState(
                spec=spec_fin,
                reference_ids=("INV-551",),
                expected_amount=50_000.0,
            ),
            outbound_msg_id="wamid.fin_1",
            dispatched_at_utc=t_now,
        )

        # Partial state: 0 of 2 answered -> blocks draft completion, no fan-in trigger
        b_init = evaluate_barrier_group((ch1, ch2), barrier_group_id="bg_1", now_utc=t_now)
        assert b_init.block_draft_completion is True
        assert b_init.trigger_fan_in_synthesis is False

        # Correlate :8090 INTERNAL_EMAIL reply via preserved [ARC-8090-42] reference ID!
        matched_ch, is_ambig = correlate_inbound_staff_chase_reply(
            (ch1, ch2),
            sender_contact_id="c_warehouse",
            inbound_subject="Re: [Internal Check] [ARC-8090-42] on PO-9921",
            inbound_body="Yes, 200 units packed and ready at dock.",
        )
        assert is_ambig is False
        assert matched_ch is not None and matched_ch.spec.chase_id == "ch_wh"
        ch1_ans = record_staff_chase_reply(
            ch1,
            reply_text="Yes, 200 units packed and ready at dock.",
            received_at_utc=t_now + timedelta(minutes=20),
        )

        # Partial state: 1 of 2 answered -> STILL blocks draft completion!
        b_partial = evaluate_barrier_group((ch1_ans, ch2), barrier_group_id="bg_1", now_utc=t_now + timedelta(minutes=20))
        assert b_partial.answered_count == 1
        assert b_partial.pending_count == 1
        assert b_partial.block_draft_completion is True
        assert b_partial.trigger_fan_in_synthesis is False

        # Finance replies with mismatched amount (₹42,000 vs ₹50,000) -> AMOUNT_MISMATCH_HOLD
        ch2_mismatch = record_staff_chase_reply(
            ch2,
            reply_text="Only ₹42,000 received so far.",
            received_at_utc=t_now + timedelta(minutes=30),
            reply_amount=42_000.0,
        )
        assert ch2_mismatch.status == StaffChaseStatus.AMOUNT_MISMATCH_HOLD
        b_hold = evaluate_barrier_group(
            (ch1_ans, ch2_mismatch),
            barrier_group_id="bg_1",
            now_utc=t_now + timedelta(minutes=30),
        )
        assert b_hold.requires_owner_hold_review is True
        assert b_hold.trigger_fan_in_synthesis is False

        # Finance confirms exact ₹50,000 -> all 2 answered -> triggers fan-in synthesis!
        ch2_ans = record_staff_chase_reply(
            ch2,
            reply_text="Full ₹50,000 wire confirmed.",
            received_at_utc=t_now + timedelta(minutes=35),
            reply_amount=50_000.0,
        )
        b_ready = evaluate_barrier_group(
            (ch1_ans, ch2_ans),
            barrier_group_id="bg_1",
            now_utc=t_now + timedelta(minutes=35),
        )
        assert b_ready.all_received_and_verified is True
        assert b_ready.block_draft_completion is False
        assert b_ready.trigger_fan_in_synthesis is True

        # Sender ambiguity detector check (promised attachment missing)
        ambig_reason = classify_sender_ambiguity(
            authored_body_clean="Hi team, please find attached the signed PO sheet for review.",
            attachments=(),
        )
        assert ambig_reason == SenderAmbiguityReason.MISSING_PROMISED_ATTACHMENT
        gap_dec = route_information_gap(
            resolved_from_memory=False,
            sender_ambiguity_reason=ambig_reason,
        )
        assert gap_dec.gap_class == GapClass.SENDER_AMBIGUITY
        assert gap_dec.blocks_counterparty_draft is True

        # Attachment math/alignment failure -> ATTACHMENT_REVISION_MISMATCH
        bad_att = AttachmentMetaDto(
            vault_file_id="vf_bad",
            sha256_hash="b" * 64,
            source_kind=AttachmentSourceKind.MIME,
            filename="inv.pdf",
            mime_type="application/pdf",
            byte_size=1024,
            ocr_confidence=0.95,
            alignment_confidence=0.95,
            arithmetic_verified=False,
            is_password_protected=False,
            is_blocked_extension=False,
            table_row_count=3,
            extracted_summary="Line items sum mismatch",
        )
        assert (
            classify_sender_ambiguity(authored_body_clean="Invoice", attachments=(bad_att,))
            == SenderAmbiguityReason.ATTACHMENT_REVISION_MISMATCH
        )


# ============================================================================
# 6. PROC-D05, PROC-D06, PROC-D08 & PROC-D09: Facts, Commitments, Decay & FSM
# ============================================================================


class TestBitemporalCommitmentsDecayAndThreadFsm:
    def test_bitemporal_contract_precedence_point_in_time_queries_and_k1_staleness(self) -> None:
        t_day1 = datetime(2026, 1, 10, 9, 0, tzinfo=timezone.utc)
        t_day3 = datetime(2026, 1, 12, 11, 0, tzinfo=timezone.utc)
        t_day5 = datetime(2026, 1, 14, 15, 0, tzinfo=timezone.utc)
        t_now = datetime(2026, 1, 15, 10, 0, tzinfo=timezone.utc)

        signed_contract = BitemporalFactRecord(
            fact_id="f_pdf",
            slot_key="payment_terms",
            value="NET_30",
            evidence_tier=EvidenceTier.G1_WRITTEN_THREAD,
            epistemic_status=EpistemicStatus.AUTHORITATIVE,
            volatility_class=FactVolatility.DURABLE_CONTRACT,
            valid_from_utc=t_day1,
            observed_at_utc=t_day1,
            is_signed_contract_or_pdf=True,
        )
        casual_wa = BitemporalFactRecord(
            fact_id="f_wa_casual",
            slot_key="payment_terms",
            value="NET_90",
            evidence_tier=EvidenceTier.G3_WHATSAPP_OR_ZIP,
            epistemic_status=EpistemicStatus.AUTHORITATIVE,
            valid_from_utc=t_day3,
            observed_at_utc=t_day3,
            is_explicitly_ratified=False,
        )

        # Casual WhatsApp WITHOUT explicit ratification cannot override signed PDF contract!
        unratified_res = reconcile_bitemporal_ledger(
            (signed_contract, casual_wa),
            now_utc=t_now,
        )
        slot_truth = unratified_res.truth_by_slot["payment_terms"]
        assert slot_truth.winning_fact is not None and slot_truth.winning_fact.value == "NET_30"
        assert len(slot_truth.conflicts) >= 1
        assert unratified_res.allow_one_tap_approve is False

        # Explicit signed addendum / ratification on Day 5 DOES supersede Day 1 contract!
        ratified_addendum = BitemporalFactRecord(
            fact_id="f_addendum",
            slot_key="payment_terms",
            value="NET_45",
            evidence_tier=EvidenceTier.G1_WRITTEN_THREAD,
            epistemic_status=EpistemicStatus.AUTHORITATIVE,
            valid_from_utc=t_day5,
            observed_at_utc=t_day5,
            is_explicitly_ratified=True,
        )
        ratified_res = reconcile_bitemporal_ledger(
            (signed_contract, ratified_addendum),
            now_utc=t_now,
        )
        assert ratified_res.truth_by_slot["payment_terms"].winning_fact is not None
        assert ratified_res.truth_by_slot["payment_terms"].winning_fact.value == "NET_45"
        assert ratified_res.allow_one_tap_approve is True

        # Point-in-time historical truth query at Day 2 reproduces NET_30, while Day 5 gives NET_45!
        hist_day2 = query_facts_as_of(
            ratified_res.ledger_records,
            valid_at_utc=t_day1 + timedelta(days=1),
            observed_as_of_utc=t_now,
        )
        assert hist_day2["payment_terms"].value == "NET_30"
        hist_day5 = query_facts_as_of(
            ratified_res.ledger_records,
            valid_at_utc=t_day5 + timedelta(hours=1),
            observed_as_of_utc=t_now,
        )
        assert hist_day5["payment_terms"].value == "NET_45"

        # Stale K1 (> 365d) and expired VOLATILE_LIVE_STATE (> 8h) disable allow_one_tap_approve
        stale_k1_chunk = KnowledgeChunkDto(
            chunk_id="chk_old",
            tenant_id="acme",
            provider_key=ExternalProviderKey.CONFLUENCE,
            external_doc_id="doc_1",
            doc_title="Refund SOP 2023",
            doc_url="https://wiki.acme.in/refund",
            chunk_text="Standard refund window is 14 days.",
            doc_updated_at_utc=t_now - timedelta(days=400),
            synced_at_utc=t_now,
        )
        is_stale, one_tap_ok = evaluate_k1_chunk_approval_guard(stale_k1_chunk, t_now)
        assert is_stale is True
        assert one_tap_ok is False

        hits = (
            HybridSearchHit(
                item_id="k1_old",
                item_kind="WIKI",
                evidence_tier=EvidenceTier.K1_APPROVED_WIKI_SOP,
                rrf_score=0.04,
                title_text="Old SOP",
                snippet_text="14 days",
                valid_from_utc=t_now - timedelta(days=400),
                is_stale_volatile=False,
                is_stale_wiki=False,
            ),
            HybridSearchHit(
                item_id="g1_fresh",
                item_kind="EVENT",
                evidence_tier=EvidenceTier.G1_WRITTEN_THREAD,
                rrf_score=0.03,
                title_text="Signed Thread",
                snippet_text="30 days",
                valid_from_utc=t_now - timedelta(hours=2),
                is_stale_volatile=False,
                is_stale_wiki=False,
            ),
        )
        ranked_hits, hits_1tap = annotate_and_rank_search_hits(hits, now_utc=t_now)
        assert ranked_hits[0].item_id == "g1_fresh"
        assert ranked_hits[1].is_stale_wiki is True
        assert hits_1tap is False

    def test_commitment_automaton_9w_cap_pause_timers_weekend_sla_and_17h_chaser(self) -> None:
        # 1. <= 9 word title enforcement
        short = enforce_commitment_title_budget(
            "Please kindly send the revised enterprise security architecture document immediately today"
        )
        assert len(short.split()) <= 9
        with pytest.raises(ValueError):
            enforce_commitment_title_budget(
                "one two three four five six seven eight nine ten",
                strict=True,
            )

        # 2. Blocker pause -> clear -> cross-channel fulfill -> defect reopen -> renegotiate
        t_friday_15h_ist = datetime(2026, 8, 7, 9, 30, tzinfo=timezone.utc)  # 15:00 IST Friday
        t_monday_11h_ist = datetime(2026, 8, 10, 5, 30, tzinfo=timezone.utc)  # 11:00 IST Monday (4 working hrs away!)

        cmt = _make_commitment(
            "c1",
            status=CommitmentStatus.COMMITTED,
            due_at_utc=t_monday_11h_ist,
            counterparty_tz="Asia/Kolkata",
        )
        # Weekend-aware SLA: only 4 business hours left (Fri 15:00->17:00 + Mon 09:00->11:00) -> AT_RISK!
        sla_risk = evaluate_commitment_sla(cmt, now_utc=t_friday_15h_ist)
        assert sla_risk.posture == "AT_RISK"
        assert sla_risk.is_at_risk is True

        # Blocking pauses timer even past due_at_utc!
        blocked = transition_commitment(cmt, CommitmentStatus.BLOCKED_BY_THEM)
        assert is_commitment_timer_paused(blocked) is True
        sla_paused = evaluate_commitment_sla(
            blocked,
            now_utc=t_monday_11h_ist + timedelta(days=3),
        )
        assert sla_paused.posture == "PAUSED"
        assert sla_paused.is_overdue is False

        # Negated polarity also pauses overdue timer
        neg_cmt = cmt.model_copy(update={"polarity": Polarity.NEGATED})
        assert is_commitment_timer_paused(neg_cmt) is True

        # Clear blocker -> COMMITTED, then prerequisite unblocking
        unblocked = clear_commitment_blocker(blocked)
        assert unblocked.status == CommitmentStatus.COMMITTED

        dependent = _make_commitment(
            "c_dep",
            status=CommitmentStatus.TRIGGER_CONDITION_PENDING,
            prerequisite_commitment_id="c1",
            due_offset_workdays=2,
            due_at_utc=None,
        )
        fulfilled = fulfill_commitment_cross_channel(
            unblocked,
            channel=ResolutionChannelTag.WHATSAPP,
        )
        assert fulfilled.status == CommitmentStatus.FULFILLED
        assert fulfilled.resolved_by_channel == "WHATSAPP"

        propagated = propagate_prerequisite_unblocking(
            (fulfilled, dependent),
            fulfilled_commitment_id="c1",
            now_utc=t_friday_15h_ist,
        )
        assert propagated[1].status == CommitmentStatus.COMMITTED
        assert propagated[1].due_at_utc is not None
        # Friday + 2 working days -> Tuesday 17:00 IST (11:30 UTC)
        assert propagated[1].due_at_utc == datetime(2026, 8, 11, 11, 30, tzinfo=timezone.utc)

        # Defect rejection reopens FULFILLED -> DEFECT_REJECTED_REOPENED
        reopened = reject_defect_and_reopen(fulfilled)
        assert reopened.status == CommitmentStatus.DEFECT_REJECTED_REOPENED
        assert reopened.resolved_by_channel is None

        # Renegotiate -> SUPERSEDED + new COMMITTED commitment
        superseded, successor = renegotiate_commitment(
            reopened,
            new_commitment_id="c1_v2",
            new_atom_id="atom_v2",
            new_title_short="Deliver patched build by Wednesday",
            new_due_at_utc=t_monday_11h_ist + timedelta(days=2),
            new_evidence_quote="Will ship patched build Wednesday.",
        )
        assert superseded.status == CommitmentStatus.SUPERSEDED
        assert successor.status == CommitmentStatus.COMMITTED

        # Illegal transition (CANCELLED -> PARTIAL_OPEN) rejected
        cancelled = transition_commitment(successor, CommitmentStatus.CANCELLED)
        with pytest.raises(InvalidCommitmentTransitionError):
            transition_commitment(cancelled, CommitmentStatus.PARTIAL_OPEN)

        # Revocation checklist helper
        open_a = _make_commitment("ca", status=CommitmentStatus.PENDING_REVOCATION_CONFIRM)
        open_b = _make_commitment("cb", status=CommitmentStatus.PENDING_REVOCATION_CONFIRM)
        chk = build_revocation_checklist_items((open_a, open_b), keep_open_commitment_ids=frozenset({"cb"}))
        override_chk = (
            RevocationChecklistItem(
                commitment_id="ca",
                title_short=open_a.title_short,
                recommended_action="CANCEL",
                owner_selected_keep=False,
            ),
            chk[1],
        )
        applied = apply_revocation_checklist_to_commitments((open_a, open_b), override_chk)
        assert applied[0].status == CommitmentStatus.CANCELLED
        assert applied[1].status == CommitmentStatus.COMMITTED

        # 3. OWED_TO_ME counterparty >= 17:00 local working-day chaser gate
        owed_to_me = _make_commitment(
            "c_owed",
            direction=CommitmentDirection.OWED_TO_ME,
            due_at_utc=t_friday_15h_ist,
            counterparty_tz="Asia/Kolkata",
        )
        # At 15:00 IST Friday (< 17:00 local) -> blocked!
        early = evaluate_owed_to_me_chaser_staging(owed_to_me, now_utc=t_friday_15h_ist)
        assert early.stage_chaser_now is False
        assert early.reason == "BEFORE_17H_COUNTERPARTY_LOCAL"

        # CRITICAL_CUTOFF overrides 17:00 wait!
        crit = evaluate_owed_to_me_chaser_staging(
            owed_to_me,
            now_utc=t_friday_15h_ist,
            urgency_tier=UrgencyTier.CRITICAL_CUTOFF,
        )
        assert crit.stage_chaser_now is True

        # At 17:30 IST Friday (12:00 UTC) -> allowed!
        at_1730_ist = datetime(2026, 8, 7, 12, 0, tzinfo=timezone.utc)
        ok_chaser = evaluate_owed_to_me_chaser_staging(owed_to_me, now_utc=at_1730_ist)
        assert ok_chaser.stage_chaser_now is True

        # At 18:00 IST Saturday -> blocked (weekend), next_eligible is Monday 17:00 IST!
        sat_1800_ist = datetime(2026, 8, 8, 12, 30, tzinfo=timezone.utc)
        wknd = evaluate_owed_to_me_chaser_staging(owed_to_me, now_utc=sat_1800_ist)
        assert wknd.stage_chaser_now is False
        assert wknd.next_eligible_utc == datetime(2026, 8, 10, 11, 30, tzinfo=timezone.utc)

        # Trigger satisfaction on empty due_at_utc computes workday offset
        trig_cmt = _make_commitment(
            "c_trig",
            status=CommitmentStatus.TRIGGER_CONDITION_PENDING,
            due_offset_workdays=1,
            due_at_utc=None,
        )
        sat_cmt = satisfy_trigger_condition(trig_cmt, triggered_at_utc=t_friday_15h_ist)
        assert sat_cmt.status == CommitmentStatus.COMMITTED
        assert sat_cmt.due_at_utc == datetime(2026, 8, 10, 11, 30, tzinfo=timezone.utc)

    def test_nightly_02h_decay_equation_anchor_protection_and_routine_condensation(self) -> None:
        t0 = datetime(2026, 4, 1, 20, 30, tzinfo=timezone.utc)  # 02:00 IST on 2026-04-02!
        assert is_nightly_02h_window(t0, local_tz="Asia/Kolkata") is True

        # Verify exact math: A_{t+1} = min(1.0, 0.8 * exp(-0.05 * 10) + 0.25)
        expected = round(min(1.0, 0.8 * math.exp(-0.05 * 10.0) + 0.25), 6)
        assert compute_decayed_activation(0.8, 10.0, was_referenced=True) == expected

        _, routine_mut = ingest_candidate_atom(
            SemanticAtomGraph.empty(),
            CandidateAtomInput(
                atom_id="a_routine_closed",
                source_event_id="e_r",
                entity_slot_key="lunch_venue",
                value="Cafe 9",
                valid_from_utc=t0 - timedelta(days=60),
                volatility_class=FactVolatility.VOLATILE_LIVE_STATE,
                activation_score=0.40,
            ),
        )
        _, contract_mut = ingest_candidate_atom(
            SemanticAtomGraph.empty(),
            CandidateAtomInput(
                atom_id="a_contract_anchor",
                source_event_id="e_c",
                entity_slot_key="indemnity_cap",
                value="$2M",
                valid_from_utc=t0 - timedelta(days=90),
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                activation_score=0.30,
            ),
        )
        _, open_cmt_mut = ingest_candidate_atom(
            SemanticAtomGraph.empty(),
            CandidateAtomInput(
                atom_id="atom_c_open",
                source_event_id="e_o",
                entity_slot_key="deliverable_x",
                value="Pending",
                valid_from_utc=t0 - timedelta(days=50),
                volatility_class=FactVolatility.VOLATILE_LIVE_STATE,
                activation_score=0.25,
                situation_id="sit_open",
            ),
        )
        open_cmt = _make_commitment("c_open", situation_id="sit_open")

        decay_res = run_nightly_decay_pass(
            (
                AtomDecayContext(
                    atom=routine_mut.inserted_atom,
                    last_evaluated_utc=t0 - timedelta(days=45),
                ),
                AtomDecayContext(
                    atom=contract_mut.inserted_atom,
                    last_evaluated_utc=t0 - timedelta(days=60),
                    is_legal_or_financial_anchor=True,
                ),
                AtomDecayContext(
                    atom=open_cmt_mut.inserted_atom,
                    last_evaluated_utc=t0 - timedelta(days=45),
                ),
            ),
            now_utc=t0,
            commitments=(open_cmt,),
        )
        by_id = {a.atom_id: a for a in decay_res.updated_atoms}
        # Routine volatile atom decays to CONDENSED_ARCHIVE and is evicted from RAM
        assert by_id["a_routine_closed"].memory_tier == MemoryTier.CONDENSED_ARCHIVE
        assert "a_routine_closed" in decay_res.evicted_ram_atom_ids

        # Legal/contract anchor is protected at WARM_RECENT (never condensed/evicted)
        assert by_id["a_contract_anchor"].memory_tier == MemoryTier.WARM_RECENT
        assert "a_contract_anchor" not in decay_res.evicted_ram_atom_ids

        # Open commitment keeps atom pinned in HOT_ACTIVE
        assert by_id["atom_c_open"].memory_tier == MemoryTier.HOT_ACTIVE
        assert "atom_c_open" not in decay_res.evicted_ram_atom_ids

        digests, evicted_threads = condense_resolved_routine_threads(
            (
                ThreadCondensationCandidate(
                    thread_id="thr_routine",
                    situation_id=None,
                    is_resolved=True,
                    has_open_commitment=False,
                    has_active_dispute=False,
                    is_pinned_vip=False,
                    atoms=(by_id["a_routine_closed"],),
                ),
                ThreadCondensationCandidate(
                    thread_id="thr_vip_pinned",
                    situation_id=None,
                    is_resolved=True,
                    has_open_commitment=False,
                    has_active_dispute=False,
                    is_pinned_vip=True,
                    atoms=(by_id["a_routine_closed"],),
                ),
            ),
            now_utc=t0,
        )
        assert evicted_threads == ("thr_routine",)
        assert len(digests) == 1
        assert (
            resolve_project_archive_status(
                ProjectStatus.COMPLETED,
                has_open_commitments=False,
                all_atoms_condensed=True,
            )
            == ProjectStatus.CONDENSED_ARCHIVE
        )

    def test_thread_workflow_fsm_buried_resurrection_ack_storm_guard_and_illegal_transitions(
        self,
    ) -> None:
        # 1. Buried unclosed forgotten thread resurrection from PENDING_BOOTSTRAP_GATE
        resurrected = advance_thread_workflow_state(
            ThreadWorkflowState.PENDING_BOOTSTRAP_GATE,
            ThreadFsmSignal(
                trigger="BOOTSTRAP_CLASSIFIED",
                pre_t0_bucket=PreT0Bucket.BURIED_UNCLOSED_FORGOTTEN_15_TO_90D,
                has_owner_decision_gap=True,
            ),
        )
        assert resurrected.is_buried_resurrected is True
        assert resurrected.next_state == ThreadWorkflowState.NEEDS_DECISION
        assert resurrected.ui_zone == UiZone.ACTION_QUEUE
        assert resurrected.ball_in_court == BallInCourt.USER

        # 2. Staff chase -> AWAITING_INTERNAL_INPUT -> all answered + draft -> READY_TO_SEND -> SENT_WAITING_THEM
        awaiting = advance_thread_workflow_state(
            resurrected.next_state,
            ThreadFsmSignal(
                trigger="STAFF_CHASE_DISPATCHED",
                has_pending_staff_chase=True,
                staff_chase_status=StaffChaseStatus.PENDING_REPLY,
            ),
        )
        assert awaiting.next_state == ThreadWorkflowState.AWAITING_INTERNAL_INPUT
        assert awaiting.ui_zone == UiZone.BRIEFING_WAITING
        assert awaiting.ball_in_court == BallInCourt.DELEGATEE

        ready = advance_thread_workflow_state(
            awaiting.next_state,
            ThreadFsmSignal(
                trigger="STAFF_BARRIER_UPDATED",
                all_barrier_chases_answered=True,
                has_staged_draft=True,
                is_bcc_recipient=True,
            ),
        )
        assert ready.next_state == ThreadWorkflowState.READY_TO_SEND
        assert ready.allow_one_tap_approve is True
        assert ready.allow_reply_all is False  # BCC leak guard!

        sent = advance_thread_workflow_state(
            ready.next_state,
            ThreadFsmSignal(
                trigger="DRAFT_DISPATCHED",
                expects_counterparty_reply_or_delivery=True,
            ),
        )
        assert sent.next_state == ThreadWorkflowState.SENT_WAITING_THEM
        assert sent.ui_zone == UiZone.BRIEFING_WAITING
        assert sent.ball_in_court == BallInCourt.COUNTERPARTY

        # 3. Ack-Storm Non-Reentry: "Thanks, received!" (ACKNOWLEDGE_RECEIPT, 0 asks/atoms/objections)
        # MUST NOT re-promote SENT_WAITING_THEM or RESOLVED to ACTION_QUEUE!
        assert (
            is_ack_storm_non_reentry(
                ThreadWorkflowState.SENT_WAITING_THEM,
                recipient_action=RecipientAction.ACKNOWLEDGE_RECEIPT,
            )
            is True
        )
        ack_on_sent = advance_thread_workflow_state(
            sent.next_state,
            ThreadFsmSignal(
                trigger="INBOUND_MESSAGE",
                recipient_action=RecipientAction.ACKNOWLEDGE_RECEIPT,
                new_asks_count=0,
                new_substantive_atoms_count=0,
                has_objection_or_defect=False,
            ),
        )
        assert ack_on_sent.ack_storm_suppressed is True
        assert ack_on_sent.next_state == ThreadWorkflowState.SENT_WAITING_THEM
        assert ack_on_sent.ui_zone == UiZone.BRIEFING_WAITING

        # Counterparty fulfills obligation -> RESOLVED, followed by another "Thank you!" -> stays RESOLVED
        resolved = advance_thread_workflow_state(
            ack_on_sent.next_state,
            ThreadFsmSignal(
                trigger="INBOUND_MESSAGE",
                inbound_fulfills_open_obligation=True,
                new_asks_count=0,
            ),
        )
        assert resolved.next_state == ThreadWorkflowState.RESOLVED

        ack_on_resolved = advance_thread_workflow_state(
            resolved.next_state,
            ThreadFsmSignal(
                trigger="INBOUND_MESSAGE",
                recipient_action=RecipientAction.ACKNOWLEDGE_RECEIPT,
            ),
        )
        assert ack_on_resolved.ack_storm_suppressed is True
        assert ack_on_resolved.next_state == ThreadWorkflowState.RESOLVED
        assert ack_on_resolved.ui_zone == UiZone.BRIEFING_WAITING

        # 4. Cross-channel WhatsApp inbound defect/ask on RESOLVED thread DOES reopen to ACTION_QUEUE!
        reopened_wa = advance_thread_workflow_state(
            resolved.next_state,
            ThreadFsmSignal(
                trigger="INBOUND_MESSAGE",
                channel=ChannelKind.WHATSAPP,
                recipient_action=RecipientAction.COMMIT_DELIVERABLE,
                new_asks_count=1,
                has_objection_or_defect=True,
            ),
        )
        assert reopened_wa.next_state == ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
        assert reopened_wa.ui_zone == UiZone.ACTION_QUEUE

        # 5. Invalid direct transitions rejected
        with pytest.raises(InvalidThreadStateTransitionError):
            validate_thread_workflow_transition(
                ThreadWorkflowState.RESOLVED,
                ThreadWorkflowState.PENDING_BOOTSTRAP_GATE,
            )
        with pytest.raises(InvalidThreadStateTransitionError):
            validate_thread_workflow_transition(
                ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
                ThreadWorkflowState.SENT_WAITING_THEM,
            )
        with pytest.raises(InvalidThreadStateTransitionError):
            validate_thread_workflow_transition(
                ThreadWorkflowState.SWEPT,
                ThreadWorkflowState.READY_TO_SEND,
            )


# ============================================================================
# 7. Mandatory AST Purity, Zero-I/O & 6-Level Import DAG Gate
# ============================================================================


def test_pass4b_domain_ast_zero_io_allowed_imports_only_and_package_dag() -> None:
    expected_domain_files = [
        DOMAIN_ROOT / "__init__.py",
        DOMAIN_ROOT / "semantic_atom_graph.py",
        DOMAIN_ROOT / "situation_lineage.py",
        DOMAIN_ROOT / "multi_actor_stance.py",
        DOMAIN_ROOT / "managerial_oversight.py",
        DOMAIN_ROOT / "occasion_engine.py",
        DOMAIN_ROOT / "bitemporal_facts.py",
        DOMAIN_ROOT / "commitment_machine.py",
        DOMAIN_ROOT / "gap_one_tap_chase.py",
        DOMAIN_ROOT / "decay_condenser.py",
        DOMAIN_ROOT / "thread_state_machine.py",
    ]
    for req_file in expected_domain_files:
        assert req_file.is_file(), f"Missing required Pass 4B domain module: {req_file}"

    allowed_domain_external_roots = {
        "__future__",
        "re",
        "hashlib",
        "hmac",
        "math",
        "datetime",
        "decimal",
        "collections",
        "dataclasses",
        "typing",
        "itertools",
        "uuid",
        "numpy",
    }
    forbidden_io_or_layer_modules = {
        "sqlite3",
        "sqlalchemy",
        "httpx",
        "asyncio",
        "os",
        "sys",
        "pathlib",
        "io",
        "socket",
        "subprocess",
        "tempfile",
        "shutil",
        "zoneinfo",
        "core_platform",
        "google",
        "anthropic",
        "openai",
        "ollama",
    }

    for dom_file in sorted(DOMAIN_ROOT.rglob("*.py")):
        tree = ast.parse(dom_file.read_text(encoding="utf-8"), filename=str(dom_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name) and node.func.id in {"open", "eval", "exec"}:
                    raise AssertionError(
                        f"Forbidden builtin call {node.func.id}() in {dom_file}:{node.lineno}"
                    )
                if isinstance(node.func, ast.Attribute) and node.func.attr in {"now", "utcnow"}:
                    raise AssertionError(
                        f"Forbidden .{node.func.attr}() call in {dom_file}:{node.lineno}"
                    )

            imported: list[str] = []
            if isinstance(node, ast.Import):
                imported.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                imported.append(node.module)

            for mod in imported:
                top = mod.split(".")[0]
                assert top not in forbidden_io_or_layer_modules, (
                    f"Forbidden I/O, vendor, or host import '{mod}' in {dom_file}"
                )
                if top == "mail_organizer_v1":
                    parts = mod.split(".")
                    assert len(parts) >= 2 and parts[1] in {"contracts", "domain"}, (
                        f"domain/ may only import mail_organizer_v1.contracts or intra-domain "
                        f"(got '{mod}' in {dom_file})"
                    )
                else:
                    assert top in allowed_domain_external_roots, (
                        f"Disallowed non-pure or unlisted import '{mod}' in {dom_file}"
                    )

    # Full-package 6-level import DAG & zero .now()/.utcnow() outside contracts/clock.py
    layer_levels: dict[str, int] = {
        "contracts": 0,
        "platform_ext": 1,
        "storage": 2,
        "normalizers": 2,
        "domain": 2,
        "cognition": 3,
        "drafting": 3,
        "adapters": 4,
        "orchestrator": 5,
        "surfaces": 5,
    }
    clock_file = (PACKAGE_ROOT / "contracts" / "clock.py").resolve()

    for py_file in sorted(PACKAGE_ROOT.rglob("*.py")):
        resolved = py_file.resolve()
        rel_parts = resolved.relative_to(PACKAGE_ROOT.resolve()).parts
        subpkg = rel_parts[0] if len(rel_parts) > 1 else ""
        src_level = layer_levels.get(subpkg)

        tree = ast.parse(resolved.read_text(encoding="utf-8"), filename=str(resolved))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                if node.func.attr in {"now", "utcnow"} and resolved != clock_file:
                    raise AssertionError(
                        f"Forbidden .{node.func.attr}() call in {resolved}:{node.lineno}"
                    )
            mods: list[str] = []
            if isinstance(node, ast.Import):
                mods.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                mods.append(node.module)
            for mod in mods:
                if src_level is not None and mod.startswith("mail_organizer_v1."):
                    parts = mod.split(".")
                    if len(parts) >= 2 and parts[1] in layer_levels:
                        target_pkg = parts[1]
                        if target_pkg != subpkg:
                            assert layer_levels[target_pkg] < src_level, (
                                f"DAG violation in {resolved}: {subpkg} -> {target_pkg}"
                            )
