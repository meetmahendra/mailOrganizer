# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Regression tests for Situation causal coverage policy & consolidated `AsyncEnrichmentWorker`."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from mail_organizer_v1.cognition.llm_schema_adapter import (
    DeterministicOfflineInferenceAdapter,
)
from mail_organizer_v1.config import MailOrganizerSettings
from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    BallInCourt,
    ChannelKind,
    DekScope,
    EpistemicMode,
    EventDirection,
    ManagerialMode,
    RecipientAction,
    RelationshipTier,
    SituationMutationType,
    SituationStatus,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.domain.situation_coverage_policy import (
    SiblingEmailCoverageSnapshot,
    SituationCorroborationFoldInput,
    evaluate_situation_corroboration_fold,
)
from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
from mail_organizer_v1.storage.repositories import (
    ContactAndIdentityRepo,
    ProjectAndSituationRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
)


def test_historical_internal_forward_never_folds_external_client_question() -> None:
    """May 2026 internal forward (`frozenset()`) must never cover an August 2026 external client ask."""
    may_internal_fwd = SiblingEmailCoverageSnapshot(
        thread_id="thr_may_fwd",
        ui_zone=UiZone.BRIEFING_WAITING,
        workflow_state=ThreadWorkflowState.RESOLVED,
        counterparty_keys=frozenset(),
        latest_inbound_utc=None,
        latest_external_outbound_utc=None,
    )
    decision = evaluate_situation_corroboration_fold(
        SituationCorroborationFoldInput(
            current_thread_id="thr_aug_suresh",
            channel=ChannelKind.EMAIL,
            mutation_type=SituationMutationType.CORROBORATES_EXISTING,
            epistemic_mode=EpistemicMode.QUESTION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            managerial_mode=ManagerialMode.NONE,
            current_inbound_utc=datetime(2026, 8, 7, 8, 12, tzinfo=timezone.utc),
            current_counterparty_keys=frozenset(
                {"org:finbridgebank.com", "h:suresh.verma@finbridgebank.com"}
            ),
            sender_asks_count=1,
            owner_decision_options_count=1,
            has_question_mark_in_body=True,
            sibling_emails=(may_internal_fwd,),
        )
    )
    assert decision.should_fold is False
    assert decision.reason == "KEEP_OPEN_ASK_UNCOVERED"


def test_earlier_outbound_reply_never_folds_newer_followup_20m_later() -> None:
    """An `08:18` reply on thread A must never close Sneha's `08:38` follow-up on thread B."""
    earlier_answered_sibling = SiblingEmailCoverageSnapshot(
        thread_id="b704bdbb",
        ui_zone=UiZone.BRIEFING_WAITING,
        workflow_state=ThreadWorkflowState.RESOLVED,
        counterparty_keys=frozenset({"org:finbridgebank.com", "h:sneha@finbridgebank.com"}),
        latest_inbound_utc=datetime(2026, 8, 17, 11, 35, tzinfo=timezone.utc),
        latest_external_outbound_utc=datetime(2026, 8, 18, 8, 18, tzinfo=timezone.utc),
    )
    dec_followup = evaluate_situation_corroboration_fold(
        SituationCorroborationFoldInput(
            current_thread_id="a037e03c",
            channel=ChannelKind.EMAIL,
            mutation_type=SituationMutationType.CORROBORATES_EXISTING,
            epistemic_mode=EpistemicMode.QUESTION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            managerial_mode=ManagerialMode.NONE,
            current_inbound_utc=datetime(2026, 8, 18, 8, 38, tzinfo=timezone.utc),
            current_counterparty_keys=frozenset(
                {"org:finbridgebank.com", "h:sneha@finbridgebank.com"}
            ),
            sender_asks_count=1,
            has_question_mark_in_body=True,
            sibling_emails=(earlier_answered_sibling,),
        )
    )
    assert dec_followup.should_fold is False
    assert dec_followup.reason == "KEEP_OPEN_ASK_UNCOVERED"

    # Once a newer outbound reply (`09:05 >= 08:38`) is sent to the same client org, causal fold succeeds
    newer_answered_sibling = SiblingEmailCoverageSnapshot(
        thread_id="b704bdbb_2",
        ui_zone=UiZone.BRIEFING_WAITING,
        workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
        counterparty_keys=frozenset({"org:finbridgebank.com"}),
        latest_inbound_utc=datetime(2026, 8, 18, 8, 45, tzinfo=timezone.utc),
        latest_external_outbound_utc=datetime(2026, 8, 18, 9, 5, tzinfo=timezone.utc),
    )
    dec_covered = evaluate_situation_corroboration_fold(
        SituationCorroborationFoldInput(
            current_thread_id="a037e03c",
            channel=ChannelKind.EMAIL,
            mutation_type=SituationMutationType.CORROBORATES_EXISTING,
            epistemic_mode=EpistemicMode.QUESTION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            managerial_mode=ManagerialMode.NONE,
            current_inbound_utc=datetime(2026, 8, 18, 8, 38, tzinfo=timezone.utc),
            current_counterparty_keys=frozenset({"org:finbridgebank.com"}),
            sender_asks_count=1,
            has_question_mark_in_body=True,
            sibling_emails=(newer_answered_sibling,),
        )
    )
    assert dec_covered.should_fold is True
    assert dec_covered.reason == "FOLD_CAUSAL_EXTERNAL_OUTBOUND"


def test_mere_information_with_open_sender_asks_never_self_folds() -> None:
    """Gaurav's `28267462` with `2` `sender_asks` must stay open even if `SYS2` labels `MERE_INFORMATION`."""
    dec = evaluate_situation_corroboration_fold(
        SituationCorroborationFoldInput(
            current_thread_id="28267462",
            channel=ChannelKind.EMAIL,
            mutation_type=SituationMutationType.CORROBORATES_EXISTING,
            epistemic_mode=EpistemicMode.MERE_INFORMATION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            managerial_mode=ManagerialMode.NONE,
            current_inbound_utc=datetime(2026, 7, 27, 5, 17, tzinfo=timezone.utc),
            current_counterparty_keys=frozenset({"org:kiranraodata.in"}),
            sender_asks_count=2,
            has_question_mark_in_body=True,
            sibling_emails=(),
        )
    )
    assert dec.should_fold is False
    assert dec.reason == "KEEP_OPEN_ASK_UNCOVERED"


def test_designated_keeper_card_and_separate_companies_never_mask_each_other() -> None:
    """Keeper cards (`superseded_by_thread_id` target) and separate external orgs never fold each other."""
    folded_older_nudge = SiblingEmailCoverageSnapshot(
        thread_id="e0b66009",
        ui_zone=UiZone.BRIEFING_WAITING,
        workflow_state=ThreadWorkflowState.RESOLVED,
        counterparty_keys=frozenset({"org:kiranraodata.in"}),
        latest_inbound_utc=datetime(2026, 8, 7, 4, 20, tzinfo=timezone.utc),
        superseded_by_thread_id="622f3348",
    )
    gaurav_keeper = SiblingEmailCoverageSnapshot(
        thread_id="622f3348",
        ui_zone=UiZone.ACTION_QUEUE,
        workflow_state=ThreadWorkflowState.NEEDS_DECISION,
        counterparty_keys=frozenset({"org:kiranraodata.in"}),
        latest_inbound_utc=datetime(2026, 8, 12, 3, 49, tzinfo=timezone.utc),
    )

    # 1. Gaurav's keeper card `622f3348` cannot self-fold during re-synthesis
    keeper_dec = evaluate_situation_corroboration_fold(
        SituationCorroborationFoldInput(
            current_thread_id="622f3348",
            channel=ChannelKind.EMAIL,
            mutation_type=SituationMutationType.CORROBORATES_EXISTING,
            epistemic_mode=EpistemicMode.MERE_INFORMATION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            managerial_mode=ManagerialMode.NONE,
            current_inbound_utc=datetime(2026, 8, 12, 3, 49, tzinfo=timezone.utc),
            current_counterparty_keys=frozenset({"org:kiranraodata.in"}),
            sender_asks_count=1,
            has_question_mark_in_body=True,
            sibling_emails=(folded_older_nudge, gaurav_keeper),
        )
    )
    assert keeper_dec.should_fold is False
    assert keeper_dec.reason == "KEEP_DESIGNATED_KEEPER_CARD"

    # 2. Markus (`nordiccloud.se`) in the same Situation is NOT covered by Gaurav (`kiranraodata.in`)
    markus_dec = evaluate_situation_corroboration_fold(
        SituationCorroborationFoldInput(
            current_thread_id="549ee0fc",
            channel=ChannelKind.EMAIL,
            mutation_type=SituationMutationType.CORROBORATES_EXISTING,
            epistemic_mode=EpistemicMode.QUESTION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            managerial_mode=ManagerialMode.NONE,
            current_inbound_utc=datetime(2026, 7, 29, 4, 43, tzinfo=timezone.utc),
            current_counterparty_keys=frozenset({"org:nordiccloud.se"}),
            sender_asks_count=1,
            has_question_mark_in_body=True,
            sibling_emails=(folded_older_nudge, gaurav_keeper),
        )
    )
    assert markus_dec.should_fold is False
    assert markus_dec.reason == "KEEP_OPEN_ASK_UNCOVERED"


def test_closing_courtesy_ack_on_answered_thread_folds_cleanly() -> None:
    """Suresh's 'Nothing else needed, processing 57,000 USD' (`0` asks after outbound) folds cleanly."""
    dec = evaluate_situation_corroboration_fold(
        SituationCorroborationFoldInput(
            current_thread_id="1e54eb25",
            channel=ChannelKind.EMAIL,
            mutation_type=SituationMutationType.CORROBORATES_EXISTING,
            epistemic_mode=EpistemicMode.MERE_INFORMATION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            managerial_mode=ManagerialMode.NONE,
            current_inbound_utc=datetime(2026, 8, 21, 3, 44, tzinfo=timezone.utc),
            current_counterparty_keys=frozenset({"org:finbridgebank.com"}),
            sender_asks_count=0,
            has_question_mark_in_body=False,
            has_prior_outbound_on_same_thread=True,
            sibling_emails=(),
        )
    )
    assert dec.should_fold is True
    assert dec.reason == "FOLD_PASSIVE_INFO_COVERED"


@pytest.mark.asyncio
async def test_worker_reconciler_promotes_unanswered_ask_and_preserves_cc_on_resynthesis(
    tmp_path: Path,
) -> None:
    """End-to-end consolidated worker test: May internal outbound does not poison August ask, and CC survives re-synthesis."""
    clock = ManualSteppingClock(datetime(2026, 8, 25, 10, 0, tzinfo=timezone.utc))
    settings = MailOrganizerSettings(
        default_tenant_id="meridian_global_advisory",
        vaults_root_dir=tmp_path / "vaults",
        inbound_queue_db_path=tmp_path / "inbound_q.db",
        platform_master_key_hex="ab" * 32,
        enable_background_daemons=False,
    )
    container = MailOrganizerContainer(
        settings=settings,
        inference_port=DeterministicOfflineInferenceAdapter(),
        clock=clock,
    )
    container.ensure_user_vault("meridian_global_advisory", 4)
    vault_pool = container.vault_pool
    cipher = container.cipher
    worker = container.enrichment_worker

    # Seed user profile + May internal outbound thread + August unanswered client ask mis-parked in SENT_WAITING_THEM
    async with vault_pool.acquire_user_session(
        "meridian_global_advisory", 4, write=True
    ) as h:
        s = h.session
        keys = h.keys
        prof_repo = VaultProfileAndConsentRepo(s, cipher, keys, clock=clock)
        prof_repo.upsert_user_profile(
            current_title="Managing Partner",
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            owned_domains=("meridianadvisory.in",),
            user_id=4,
        )
        c_repo = ContactAndIdentityRepo(s, cipher, keys, clock=clock)
        pravin = c_repo.upsert_contact(
            display_name="Pravin Kulkarni",
            handle="pravin@meridianadvisory.in",
            relationship_tier=RelationshipTier.STAFF,
        )
        suresh = c_repo.upsert_contact(
            display_name="Suresh Verma",
            handle="suresh.verma@finbridgebank.com",
            relationship_tier=RelationshipTier.CLIENT,
        )
        assert pravin is not None and suresh is not None
        p_repo = ProjectAndSituationRepo(s, cipher, keys, clock=clock)
        proj = p_repo.upsert_project(
            project_name="Core Banking GenAI Triage Transformation",
            dek_scope=DekScope.WORK,
            now_utc=clock.now_utc(),
        )
        sit = p_repo.create_or_update_situation(
            canonical_title="Core Banking GenAI Triage Transformation — Billable Effort",
            dek_scope=DekScope.WORK,
            status=SituationStatus.ACTIVE,
            project_id=proj.project_id,
            anchor_entities=("billable_hours",),
            sources_badge=("EMAIL",),
            last_activity_utc=clock.now_utc(),
        )
        t_repo = ThreadAndEventRepo(s, cipher, keys, clock=clock)
        may_thr = t_repo.upsert_thread(
            external_thread_id="ext_may_internal",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Fwd: Core Banking GenAI Triage Transformation billable hours",
            project_id=proj.project_id,
            situation_id=sit.situation_id,
            ball_in_court=BallInCourt.NONE,
            overlay_meta={
                "sender_handle": "pravin@meridianadvisory.in",
                "to_handles": ["pravin@meridianadvisory.in"],
                "cc_handles": [],
            },
            now_utc=datetime(2026, 5, 28, 13, 4, tzinfo=timezone.utc),
        )
        t_repo.append_event(
            thread_id=may_thr.thread_id,
            external_msg_id="msg_may_1",
            root_claim_hash="h_may",
            direction=EventDirection.OUTBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=datetime(2026, 5, 28, 13, 4, tzinfo=timezone.utc),
            raw_body="Pravin, please check the planned advisory hours.",
            normalized_text="Pravin, please check the planned advisory hours.",
            sparse_terms=("pravin", "hours"),
            project_id=proj.project_id,
            situation_id=sit.situation_id,
            sender_contact_id=pravin.contact_id,
        )

        aug_thr = t_repo.upsert_thread(
            external_thread_id="ext_aug_suresh",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Core Banking GenAI Triage Transformation billable hours",
            project_id=proj.project_id,
            situation_id=sit.situation_id,
            ball_in_court=BallInCourt.COUNTERPARTY,
            overlay_meta={
                "external_thread_id": "ext_aug_suresh",
                "sender_handle": "suresh.verma@finbridgebank.com",
                "sender_display_name": "Suresh Verma",
                "to_handles": ["priya.kulkarni@meridianadvisory.in"],
                "cc_handles": ["pravin@meridianadvisory.in"],
                "sender_asks": [
                    "Did the new governance requirements alter the planned 560 hours?"
                ],
                "last_inbound_rfc_message_id": "<aug-suresh-1@finbridgebank.com>",
            },
            now_utc=datetime(2026, 8, 10, 4, 0, tzinfo=timezone.utc),
        )
        t_repo.append_event(
            thread_id=aug_thr.thread_id,
            external_msg_id="msg_aug_1",
            root_claim_hash="h_aug",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=datetime(2026, 8, 10, 4, 0, tzinfo=timezone.utc),
            raw_body="Hi Priya, Did the new governance requirements alter the planned 560 hours?",
            normalized_text="Hi Priya, Did the new governance requirements alter the planned 560 hours?",
            sparse_terms=("governance", "560", "hours"),
            project_id=proj.project_id,
            situation_id=sit.situation_id,
            sender_contact_id=suresh.contact_id,
        )
        aug_tid = aug_thr.thread_id

    # 1. Zero-LLM reconciliation must NOT let May internal forward close August client ask; it must promote to ACTION_QUEUE!
    await worker.reconcile_deterministic_situations_zero_llm(
        "meridian_global_advisory", 4
    )
    async with vault_pool.acquire_user_session(
        "meridian_global_advisory", 4, write=False
    ) as rh:
        rt_repo = ThreadAndEventRepo(rh.session, cipher, rh.keys, clock=clock)
        promoted = rt_repo.get_thread_by_id(aug_tid)
        assert promoted is not None
        assert promoted.ui_zone == UiZone.ACTION_QUEUE
        assert promoted.workflow_state == ThreadWorkflowState.NEEDS_DECISION
        assert promoted.ball_in_court == BallInCourt.USER

    # 2. Lossless single-thread re-synthesis must keep `aug_tid` in ACTION_QUEUE AND preserve `cc_handles`!
    await worker._resynthesize_single_thread_from_vault(
        "meridian_global_advisory", 4, aug_tid
    )
    async with vault_pool.acquire_user_session(
        "meridian_global_advisory", 4, write=False
    ) as rh2:
        rt_repo2 = ThreadAndEventRepo(rh2.session, cipher, rh2.keys, clock=clock)
        after_resync = rt_repo2.get_thread_by_id(aug_tid)
        assert after_resync is not None
        assert after_resync.ui_zone == UiZone.ACTION_QUEUE
        assert after_resync.workflow_state in {
            ThreadWorkflowState.NEEDS_DECISION,
            ThreadWorkflowState.READY_TO_SEND,
            ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
        }
        assert after_resync.overlay_meta.get("cc_handles") == [
            "pravin@meridianadvisory.in"
        ]
        assert after_resync.overlay_meta.get("to_handles") == [
            "priya.kulkarni@meridianadvisory.in"
        ]

    await container.vault_pool.close_all_and_zero_ram()
