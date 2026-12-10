# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Pure deterministic Situation-corroboration & causal sibling-coverage policy (`STEP_04B` / `PROC-D09`).

Zero I/O, zero SQL, zero HTTP, zero vendor SDKs, and zero `datetime.now()` calls.
Enforces four hard laws across both live omnichannel ingestion and background reconciliation:
1. **Causal External Outbound Precedence:** An outbound message on a sibling thread covers an
   inbound client ask iff `latest_external_outbound_utc >= current_inbound_utc` AND shares at
   least one external counterparty/org key (historical internal team forwards never mark an
   external client question answered).
2. **Open-Ask & Gap Protection:** An `EMAIL` carrying `sender_asks`, `O1`/`O3` gaps, or an
   active reply/decision `RecipientAction` with an interrogative question never folds behind
   `EpistemicMode.MERE_INFORMATION` unless covered by a causal external outbound reply or a
   newer/equal active `ACTION_QUEUE` keeper card for the same counterparty.
3. **Designated Keeper-Card Anti-Suicide:** Any thread targeted by `superseded_by_thread_id`
   from an older folded nudge is a designated Keeper Card and never self-folds as corroboration
   during re-synthesis unless causally answered by a newer external outbound reply.
4. **FSM-Only Closure Transitions:** All off-thread / sweep / outbound closures compute their
   `(workflow_state, ui_zone, ball_in_court)` via `advance_thread_workflow_state()`.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Final, Literal

from mail_organizer_v1.contracts import (
    ChannelKind,
    ColdSubkind,
    EpistemicMode,
    ManagerialMode,
    RecipientAction,
    SituationMutationType,
    ThreadWorkflowState,
    UiZone,
)
from mail_organizer_v1.domain.thread_state_machine import (
    ThreadFsmSignal,
    ThreadFsmTransitionResult,
    advance_thread_workflow_state,
)

CorroborationFoldReason = Literal[
    "KEEP_NOT_CORROBORATION_MUTATION",
    "KEEP_DESIGNATED_KEEPER_CARD",
    "KEEP_OPEN_ASK_UNCOVERED",
    "KEEP_PASSIVE_EMAIL_UNCOVERED",
    "FOLD_PURE_FORWARDED_COPY",
    "FOLD_NON_EMAIL_360_EVIDENCE",
    "FOLD_CAUSAL_EXTERNAL_OUTBOUND",
    "FOLD_NEWER_ACTIVE_KEEPER_CARD",
    "FOLD_PASSIVE_INFO_COVERED",
]

_ACTIVE_DECISION_ACTIONS: Final[frozenset[RecipientAction]] = frozenset(
    {
        RecipientAction.ANSWER_QUESTION,
        RecipientAction.DECIDE_APPROVE,
        RecipientAction.COMMIT_DELIVERABLE,
        RecipientAction.DELEGATE_OR_CHASE,
        RecipientAction.CASCADE_TO_TEAM,
        RecipientAction.WEIGH_IN_TIEBREAK,
        RecipientAction.REVIEW_DOCUMENT,
    }
)


@dataclass(frozen=True, slots=True)
class SiblingEmailCoverageSnapshot:
    """Pure snapshot of a sibling `EMAIL` thread inside the same `Situation`."""

    thread_id: str
    ui_zone: UiZone
    workflow_state: ThreadWorkflowState
    counterparty_keys: frozenset[str]
    latest_inbound_utc: datetime | None = None
    latest_external_outbound_utc: datetime | None = None
    superseded_by_thread_id: str | None = None


@dataclass(frozen=True, slots=True)
class SituationCorroborationFoldInput:
    """Pure input signals for evaluating whether a thread may fold into its `Situation`."""

    current_thread_id: str | None
    channel: ChannelKind
    mutation_type: SituationMutationType
    epistemic_mode: EpistemicMode
    recipient_action: RecipientAction
    managerial_mode: ManagerialMode
    current_inbound_utc: datetime
    current_counterparty_keys: frozenset[str]
    sender_asks_count: int = 0
    owner_decision_options_count: int = 0
    staff_asks_count: int = 0
    has_question_mark_in_body: bool = False
    is_pure_forward: bool = False
    has_prior_outbound_on_same_thread: bool = False
    has_pending_staff_chase: bool = False
    new_extracted_facts_count: int = 0
    sibling_emails: tuple[SiblingEmailCoverageSnapshot, ...] = ()


@dataclass(frozen=True, slots=True)
class SituationCorroborationFoldDecision:
    """Deterministic verdict on whether a thread folds to `BRIEFING_WAITING` or stays active."""

    should_fold: bool
    reason: CorroborationFoldReason
    covering_thread_id: str | None = None


def _shares_counterparty_scope(
    current_keys: frozenset[str],
    sibling_keys: frozenset[str],
) -> bool:
    """Return `True` iff two threads represent the same external counterparty/org scope.

    When `current_keys` is non-empty (external client/vendor), `sibling_keys` must intersect it.
    Internal-only threads (`frozenset()`) only match other internal-only threads.
    """
    if current_keys:
        return bool(current_keys & sibling_keys)
    return not sibling_keys


def has_actionable_inbound_ask(inp: SituationCorroborationFoldInput) -> bool:
    """Return `True` when an inbound email asks for a reply, decision, deliverable, or gap resolution."""
    if (
        inp.sender_asks_count > 0
        or inp.owner_decision_options_count > 0
        or inp.staff_asks_count > 0
        or inp.has_pending_staff_chase
    ):
        return True
    if inp.has_question_mark_in_body:
        return True
    if inp.recipient_action in _ACTIVE_DECISION_ACTIONS:
        # Allow a closing zero-ask acknowledgement on an already-answered thread
        # (e.g. "Nothing else needed, processing 57,000 USD") to avoid false re-open
        if (
            inp.has_prior_outbound_on_same_thread
            and inp.epistemic_mode == EpistemicMode.MERE_INFORMATION
        ):
            return False
        return True
    return False


def find_causal_covering_sibling(
    *,
    current_thread_id: str | None,
    current_inbound_utc: datetime,
    current_counterparty_keys: frozenset[str],
    sibling_emails: tuple[SiblingEmailCoverageSnapshot, ...],
    new_extracted_facts_count: int = 0,
) -> tuple[CorroborationFoldReason | None, str | None]:
    """Locate a sibling `EMAIL` thread that causally covers `(current_counterparty_keys, current_inbound_utc)`."""
    # Pass 1: Causal external outbound reply (`outbound_utc >= current_inbound_utc`) to same counterparty
    for sib in sibling_emails:
        if current_thread_id is not None and sib.thread_id == current_thread_id:
            continue
        if not _shares_counterparty_scope(current_counterparty_keys, sib.counterparty_keys):
            continue
        if (
            sib.latest_external_outbound_utc is not None
            and sib.latest_external_outbound_utc >= current_inbound_utc
        ):
            return "FOLD_CAUSAL_EXTERNAL_OUTBOUND", sib.thread_id

    # Pass 2: Active open `ACTION_QUEUE` keeper card for same counterparty
    # (either newer/equal timestamp, OR a pure zero-new-fact bump on an already-open card)
    for sib in sibling_emails:
        if current_thread_id is not None and sib.thread_id == current_thread_id:
            continue
        if (
            current_thread_id is not None
            and sib.superseded_by_thread_id == current_thread_id
        ):
            continue
        if not _shares_counterparty_scope(current_counterparty_keys, sib.counterparty_keys):
            continue
        if sib.ui_zone == UiZone.ACTION_QUEUE and sib.workflow_state not in {
            ThreadWorkflowState.RESOLVED,
            ThreadWorkflowState.SWEPT,
        }:
            if (
                sib.latest_inbound_utc is None
                or sib.latest_inbound_utc >= current_inbound_utc
                or new_extracted_facts_count == 0
            ):
                return "FOLD_NEWER_ACTIVE_KEEPER_CARD", sib.thread_id

    return None, None


def is_designated_keeper_card(
    current_thread_id: str | None,
    sibling_emails: tuple[SiblingEmailCoverageSnapshot, ...],
) -> bool:
    """Return `True` if any folded sibling thread points `superseded_by_thread_id` at `current_thread_id`."""
    if not current_thread_id:
        return False
    return any(
        sib.thread_id != current_thread_id
        and sib.superseded_by_thread_id == current_thread_id
        for sib in sibling_emails
    )


def evaluate_situation_corroboration_fold(
    inp: SituationCorroborationFoldInput,
) -> SituationCorroborationFoldDecision:
    """Evaluate whether a `FORWARDED_COPY` or `CORROBORATES_EXISTING` thread may fold to `BRIEFING_WAITING`."""
    if inp.mutation_type not in {
        SituationMutationType.FORWARDED_COPY,
        SituationMutationType.CORROBORATES_EXISTING,
    }:
        return SituationCorroborationFoldDecision(
            should_fold=False,
            reason="KEEP_NOT_CORROBORATION_MUTATION",
        )

    # 1. Non-email 360 transcripts (Calls / Meetings / WhatsApp) without open staff chases fold as evidence
    if inp.channel != ChannelKind.EMAIL:
        if inp.has_pending_staff_chase:
            return SituationCorroborationFoldDecision(
                should_fold=False,
                reason="KEEP_OPEN_ASK_UNCOVERED",
            )
        return SituationCorroborationFoldDecision(
            should_fold=True,
            reason="FOLD_NON_EMAIL_360_EVIDENCE",
        )

    # 2. Pure forwarded archival copy without direct asks
    if (
        inp.mutation_type == SituationMutationType.FORWARDED_COPY
        and inp.is_pure_forward
        and inp.sender_asks_count == 0
        and inp.owner_decision_options_count == 0
        and inp.staff_asks_count == 0
    ):
        return SituationCorroborationFoldDecision(
            should_fold=True,
            reason="FOLD_PURE_FORWARDED_COPY",
        )

    # 3. Check causal sibling coverage for this exact counterparty & timestamp
    cov_reason, cov_tid = find_causal_covering_sibling(
        current_thread_id=inp.current_thread_id,
        current_inbound_utc=inp.current_inbound_utc,
        current_counterparty_keys=inp.current_counterparty_keys,
        sibling_emails=inp.sibling_emails,
        new_extracted_facts_count=inp.new_extracted_facts_count,
    )

    # 4. Designated Keeper-Card anti-suicide guard: only a causal external outbound reply can close it
    if is_designated_keeper_card(inp.current_thread_id, inp.sibling_emails):
        if cov_reason == "FOLD_CAUSAL_EXTERNAL_OUTBOUND":
            return SituationCorroborationFoldDecision(
                should_fold=True,
                reason="FOLD_CAUSAL_EXTERNAL_OUTBOUND",
                covering_thread_id=cov_tid,
            )
        return SituationCorroborationFoldDecision(
            should_fold=False,
            reason="KEEP_DESIGNATED_KEEPER_CARD",
        )

    # 5. Actionable inbound asks / gaps NEVER fold behind MERE_INFORMATION without causal coverage
    if has_actionable_inbound_ask(inp):
        if cov_reason is not None:
            return SituationCorroborationFoldDecision(
                should_fold=True,
                reason=cov_reason,
                covering_thread_id=cov_tid,
            )
        return SituationCorroborationFoldDecision(
            should_fold=False,
            reason="KEEP_OPEN_ASK_UNCOVERED",
        )

    # 6. Zero-ask informational email (`FYI_ONLY`, `READ_KEEP_REF`, closing ack, or covered status note)
    if cov_reason is not None:
        return SituationCorroborationFoldDecision(
            should_fold=True,
            reason=cov_reason,
            covering_thread_id=cov_tid,
        )
    if inp.epistemic_mode == EpistemicMode.MERE_INFORMATION and (
        inp.has_prior_outbound_on_same_thread
        or inp.recipient_action
        in {
            RecipientAction.READ_KEEP_REF,
            RecipientAction.ACKNOWLEDGE_RECEIPT,
            RecipientAction.ARCHIVE_IGNORE,
        }
    ):
        return SituationCorroborationFoldDecision(
            should_fold=True,
            reason="FOLD_PASSIVE_INFO_COVERED",
        )

    return SituationCorroborationFoldDecision(
        should_fold=False,
        reason="KEEP_PASSIVE_EMAIL_UNCOVERED",
    )


def resolve_fsm_corroboration_fold_state(
    prior_state: ThreadWorkflowState,
    *,
    channel: ChannelKind,
    managerial_mode: ManagerialMode,
) -> ThreadFsmTransitionResult:
    """Compute canonical `PROC-D09` FSM state when a thread folds into an existing `Situation`."""
    if managerial_mode == ManagerialMode.M1_QUIET_WATCH:
        eff_prior = (
            ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
            if prior_state in {ThreadWorkflowState.RESOLVED, ThreadWorkflowState.SWEPT}
            else prior_state
        )
        return advance_thread_workflow_state(
            eff_prior,
            ThreadFsmSignal(
                trigger="SYS2_SYNTHESIZED",
                channel=channel,
                managerial_mode=ManagerialMode.M1_QUIET_WATCH,
            ),
        )
    return advance_thread_workflow_state(
        prior_state,
        ThreadFsmSignal(
            trigger="CONFIRMED_OFF_THREAD",
            channel=channel,
            managerial_mode=managerial_mode,
        ),
    )


def resolve_fsm_automated_sweep_state(
    prior_state: ThreadWorkflowState,
    *,
    channel: ChannelKind = ChannelKind.EMAIL,
) -> ThreadFsmTransitionResult:
    """Compute canonical `PROC-D09` FSM state when sweeping an automated system notification."""
    return advance_thread_workflow_state(
        prior_state,
        ThreadFsmSignal(
            trigger="MANUAL_SWEEP",
            channel=channel,
            cold_subkind=ColdSubkind.KNOWN,
            recipient_action=RecipientAction.ARCHIVE_IGNORE,
        ),
    )


def resolve_fsm_outbound_posture_state(
    prior_state: ThreadWorkflowState,
    *,
    channel: ChannelKind,
    expects_counterparty_reply: bool,
) -> ThreadFsmTransitionResult:
    """Compute canonical `PROC-D09` FSM state for an owner-last-sent (`OUTBOUND` / `SMB_ECHO`) thread."""
    if expects_counterparty_reply:
        eff_prior = (
            prior_state
            if prior_state
            in {
                ThreadWorkflowState.PENDING_BOOTSTRAP_GATE,
                ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
                ThreadWorkflowState.NEEDS_DECISION,
                ThreadWorkflowState.READY_TO_SEND,
                ThreadWorkflowState.SENT_WAITING_THEM,
            }
            else ThreadWorkflowState.READY_TO_SEND
        )
        return advance_thread_workflow_state(
            eff_prior,
            ThreadFsmSignal(
                trigger="DRAFT_DISPATCHED",
                channel=channel,
                expects_counterparty_reply_or_delivery=True,
            ),
        )
    return advance_thread_workflow_state(
        prior_state,
        ThreadFsmSignal(
            trigger="CONFIRMED_OFF_THREAD",
            channel=channel,
            expects_counterparty_reply_or_delivery=False,
        ),
    )


__all__ = [
    "CorroborationFoldReason",
    "SiblingEmailCoverageSnapshot",
    "SituationCorroborationFoldDecision",
    "SituationCorroborationFoldInput",
    "evaluate_situation_corroboration_fold",
    "find_causal_covering_sibling",
    "has_actionable_inbound_ask",
    "is_designated_keeper_card",
    "resolve_fsm_automated_sweep_state",
    "resolve_fsm_corroboration_fold_state",
    "resolve_fsm_outbound_posture_state",
]
