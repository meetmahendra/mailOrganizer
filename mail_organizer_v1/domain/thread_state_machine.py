# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""`ThreadWorkflowState` deterministic finite state machine & Ack-Storm guard (`STEP_04B` § 7 `PROC-D09`).

Transitions deterministically across canonical `ThreadWorkflowState` enums:
`PENDING_BOOTSTRAP_GATE`, `TRIAGED_PENDING_DEEP_SYNTHESIS`, `SWEPT`,
`PENDING_CONTACT_DISAMBIGUATION`, `AWAITING_INTERNAL_INPUT`, `NEEDS_DECISION`,
`READY_TO_SEND`, `SENT_WAITING_THEM`, and `RESOLVED`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final, Literal

from mail_organizer_v1.contracts import (
    BallInCourt,
    ChannelKind,
    ColdSubkind,
    ComplexityMode,
    ManagerialMode,
    PreT0Bucket,
    RecipientAction,
    SituationStatus,
    StaffChaseStatus,
    ThreadWorkflowState,
    UiZone,
)

ThreadHoldReason = Literal[
    "NONE",
    "HOLD_CONTACT_DISAMBIGUATION",
    "HOLD_AMBIGUOUS_DUPLICATE_OR_NEW",
    "HOLD_UNVERIFIED_THIRD_PARTY_REVOCATION",
    "HOLD_UNAUTHORIZED_PENDING_RATIFICATION",
    "HOLD_PENDING_REVOCATION_CONFIRM",
    "HOLD_AMOUNT_MISMATCH",
    "HOLD_AMBIGUOUS_STAFF_REPLY",
    "HOLD_STAFF_CHASE_TIMEOUT",
    "HOLD_SENDER_AMBIGUITY",
    "HOLD_UNSHARED_CLOUD_LINK",
    "HOLD_MISSING_PROMISED_ATTACHMENT",
    "HOLD_OWNER_DECISION_REQUIRED",
]

ThreadFsmTriggerKind = Literal[
    "BOOTSTRAP_CLASSIFIED",
    "SYS1_TRIAGED",
    "SYS2_SYNTHESIZED",
    "CONTACT_DISAMBIGUATED",
    "STAFF_CHASE_DISPATCHED",
    "STAFF_BARRIER_UPDATED",
    "OWNER_DECISION_APPLIED",
    "DRAFT_STAGED",
    "DRAFT_DISPATCHED",
    "INBOUND_MESSAGE",
    "SLA_OR_CHASER_ESCALATED",
    "CONFIRMED_OFF_THREAD",
    "MANUAL_RESOLVE",
    "MANUAL_SWEEP",
    "MANUAL_UNSWEEP",
]


class InvalidThreadStateTransitionError(ValueError):
    """Raised when a `ThreadWorkflowState` transition violates `PROC-D09` invariants."""


ALLOWED_THREAD_WORKFLOW_TRANSITIONS: Final[
    dict[ThreadWorkflowState, frozenset[ThreadWorkflowState]]
] = {
    ThreadWorkflowState.PENDING_BOOTSTRAP_GATE: frozenset(
        {
            ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            ThreadWorkflowState.NEEDS_DECISION,
            ThreadWorkflowState.PENDING_CONTACT_DISAMBIGUATION,
            ThreadWorkflowState.SENT_WAITING_THEM,
            ThreadWorkflowState.RESOLVED,
            ThreadWorkflowState.SWEPT,
        }
    ),
    ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS: frozenset(
        {
            ThreadWorkflowState.SWEPT,
            ThreadWorkflowState.PENDING_CONTACT_DISAMBIGUATION,
            ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
            ThreadWorkflowState.NEEDS_DECISION,
            ThreadWorkflowState.READY_TO_SEND,
            ThreadWorkflowState.SENT_WAITING_THEM,
            ThreadWorkflowState.RESOLVED,
        }
    ),
    ThreadWorkflowState.SWEPT: frozenset(
        {
            ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            ThreadWorkflowState.NEEDS_DECISION,
            ThreadWorkflowState.RESOLVED,
        }
    ),
    ThreadWorkflowState.PENDING_CONTACT_DISAMBIGUATION: frozenset(
        {
            ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
            ThreadWorkflowState.NEEDS_DECISION,
            ThreadWorkflowState.READY_TO_SEND,
            ThreadWorkflowState.RESOLVED,
            ThreadWorkflowState.SWEPT,
        }
    ),
    ThreadWorkflowState.AWAITING_INTERNAL_INPUT: frozenset(
        {
            ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            ThreadWorkflowState.NEEDS_DECISION,
            ThreadWorkflowState.READY_TO_SEND,
            ThreadWorkflowState.RESOLVED,
            ThreadWorkflowState.SWEPT,
        }
    ),
    ThreadWorkflowState.NEEDS_DECISION: frozenset(
        {
            ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            ThreadWorkflowState.PENDING_CONTACT_DISAMBIGUATION,
            ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
            ThreadWorkflowState.READY_TO_SEND,
            ThreadWorkflowState.SENT_WAITING_THEM,
            ThreadWorkflowState.RESOLVED,
            ThreadWorkflowState.SWEPT,
        }
    ),
    ThreadWorkflowState.READY_TO_SEND: frozenset(
        {
            ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
            ThreadWorkflowState.NEEDS_DECISION,
            ThreadWorkflowState.SENT_WAITING_THEM,
            ThreadWorkflowState.RESOLVED,
            ThreadWorkflowState.SWEPT,
        }
    ),
    ThreadWorkflowState.SENT_WAITING_THEM: frozenset(
        {
            ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            ThreadWorkflowState.NEEDS_DECISION,
            ThreadWorkflowState.READY_TO_SEND,
            ThreadWorkflowState.RESOLVED,
            ThreadWorkflowState.SWEPT,
        }
    ),
    ThreadWorkflowState.RESOLVED: frozenset(
        {
            ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            ThreadWorkflowState.NEEDS_DECISION,
            ThreadWorkflowState.SWEPT,
        }
    ),
}

_HOLD_SITUATION_STATUSES: Final[dict[SituationStatus, ThreadHoldReason]] = {
    SituationStatus.AMBIGUOUS_DUPLICATE_OR_NEW: "HOLD_AMBIGUOUS_DUPLICATE_OR_NEW",
    SituationStatus.UNVERIFIED_THIRD_PARTY_REVOCATION: "HOLD_UNVERIFIED_THIRD_PARTY_REVOCATION",
    SituationStatus.PENDING_REVOCATION_CONFIRM: "HOLD_PENDING_REVOCATION_CONFIRM",
}


def validate_thread_workflow_transition(
    from_state: ThreadWorkflowState,
    to_state: ThreadWorkflowState,
) -> None:
    """Validate `(from_state -> to_state)` against `ALLOWED_THREAD_WORKFLOW_TRANSITIONS`."""
    if from_state == to_state:
        return
    allowed = ALLOWED_THREAD_WORKFLOW_TRANSITIONS.get(from_state, frozenset())
    if to_state not in allowed:
        raise InvalidThreadStateTransitionError(
            f"Illegal ThreadWorkflowState transition: {from_state.value} -> {to_state.value}"
        )


def is_ack_storm_non_reentry(
    current_state: ThreadWorkflowState,
    *,
    recipient_action: RecipientAction,
    new_asks_count: int = 0,
    new_substantive_atoms_count: int = 0,
    has_objection_or_defect: bool = False,
) -> bool:
    """`PROC-D09` Ack-Storm Non-Reentry guard.

    `ACKNOWLEDGE_RECEIPT` with `0` new asks/atoms/objections NEVER re-promotes
    `SENT_WAITING_THEM` or `RESOLVED` to `ACTION_QUEUE`.
    """
    if current_state not in {
        ThreadWorkflowState.SENT_WAITING_THEM,
        ThreadWorkflowState.RESOLVED,
    }:
        return False
    return (
        recipient_action == RecipientAction.ACKNOWLEDGE_RECEIPT
        and new_asks_count <= 0
        and new_substantive_atoms_count <= 0
        and not has_objection_or_defect
    )


@dataclass(frozen=True, slots=True)
class ThreadFsmSignal:
    """Input signal driving `PROC-D09` `ThreadWorkflowState` transitions."""

    trigger: ThreadFsmTriggerKind
    channel: ChannelKind = ChannelKind.EMAIL
    pre_t0_bucket: PreT0Bucket | None = None
    recipient_action: RecipientAction = RecipientAction.DECIDE_APPROVE
    cold_subkind: ColdSubkind = ColdSubkind.KNOWN
    managerial_mode: ManagerialMode = ManagerialMode.NONE
    situation_status: SituationStatus = SituationStatus.ACTIVE
    complexity_mode: ComplexityMode = ComplexityMode.MOBILE_1TAP_SAFE
    has_contact_disambiguation_hold: bool = False
    has_unauthorized_pending_ratification: bool = False
    has_sender_ambiguity: bool = False
    has_missing_promised_attachment: bool = False
    has_unshared_cloud_link: bool = False
    has_stale_k1_wiki: bool = False
    has_stale_volatile_fact: bool = False
    is_bcc_recipient: bool = False
    has_pending_staff_chase: bool = False
    staff_chase_status: StaffChaseStatus | None = None
    all_barrier_chases_answered: bool = False
    has_owner_decision_gap: bool = False
    has_staged_draft: bool = False
    expects_counterparty_reply_or_delivery: bool = True
    new_asks_count: int = 0
    new_substantive_atoms_count: int = 0
    has_objection_or_defect: bool = False
    inbound_fulfills_open_obligation: bool = False


@dataclass(frozen=True, slots=True)
class ThreadFsmTransitionResult:
    """Deterministic `PROC-D09` state, `UiZone`, `BallInCourt` & 1-tap safety output."""

    previous_state: ThreadWorkflowState
    next_state: ThreadWorkflowState
    ui_zone: UiZone
    ball_in_court: BallInCourt
    hold_reason: ThreadHoldReason
    allow_one_tap_approve: bool
    allow_reply_all: bool
    ack_storm_suppressed: bool
    is_buried_resurrected: bool


def _compute_one_tap_and_reply_all(
    next_state: ThreadWorkflowState,
    hold_reason: ThreadHoldReason,
    sig: ThreadFsmSignal,
) -> tuple[bool, bool]:
    allow_reply_all = not sig.is_bcc_recipient
    if next_state != ThreadWorkflowState.READY_TO_SEND or hold_reason != "NONE":
        return False, allow_reply_all

    blocked_by_safety = (
        sig.has_stale_k1_wiki
        or sig.has_stale_volatile_fact
        or sig.has_unshared_cloud_link
        or sig.has_missing_promised_attachment
        or sig.complexity_mode
        in {
            ComplexityMode.VISUAL_CROP_REVIEW_REQUIRED,
            ComplexityMode.LAPTOP_HANDOFF_REQUIRED,
        }
    )
    return (not blocked_by_safety), allow_reply_all


def _resolve_hold_reason(sig: ThreadFsmSignal) -> ThreadHoldReason:
    if sig.has_contact_disambiguation_hold:
        return "HOLD_CONTACT_DISAMBIGUATION"
    if sig.situation_status in _HOLD_SITUATION_STATUSES:
        return _HOLD_SITUATION_STATUSES[sig.situation_status]
    if sig.has_unauthorized_pending_ratification:
        return "HOLD_UNAUTHORIZED_PENDING_RATIFICATION"
    if sig.staff_chase_status == StaffChaseStatus.AMOUNT_MISMATCH_HOLD:
        return "HOLD_AMOUNT_MISMATCH"
    if sig.staff_chase_status == StaffChaseStatus.AMBIGUOUS_DISAMBIG:
        return "HOLD_AMBIGUOUS_STAFF_REPLY"
    if sig.staff_chase_status == StaffChaseStatus.ESCALATED_TIMEOUT:
        return "HOLD_STAFF_CHASE_TIMEOUT"
    if sig.has_missing_promised_attachment:
        return "HOLD_MISSING_PROMISED_ATTACHMENT"
    if sig.has_unshared_cloud_link:
        return "HOLD_UNSHARED_CLOUD_LINK"
    if sig.has_sender_ambiguity:
        return "HOLD_SENDER_AMBIGUITY"
    if sig.has_owner_decision_gap:
        return "HOLD_OWNER_DECISION_REQUIRED"
    return "NONE"


def _zone_and_ball_for_state(
    state: ThreadWorkflowState,
    sig: ThreadFsmSignal,
) -> tuple[UiZone, BallInCourt]:
    if state == ThreadWorkflowState.SWEPT:
        zone = (
            UiZone.COLD_SCREENER
            if sig.cold_subkind in {ColdSubkind.PRIORITY_COLD_INBOUND, ColdSubkind.COLD_SOLICITATION}
            else UiZone.AUTO_SWEPT
        )
        return zone, BallInCourt.NONE

    if state == ThreadWorkflowState.RESOLVED:
        return UiZone.BRIEFING_WAITING, BallInCourt.NONE

    if state == ThreadWorkflowState.SENT_WAITING_THEM:
        ball = (
            BallInCourt.DELEGATEE
            if sig.managerial_mode == ManagerialMode.M1_QUIET_WATCH
            else BallInCourt.COUNTERPARTY
        )
        return UiZone.BRIEFING_WAITING, ball

    if state == ThreadWorkflowState.AWAITING_INTERNAL_INPUT:
        if sig.staff_chase_status == StaffChaseStatus.STAGED_AWAITING_TAP:
            return UiZone.ACTION_QUEUE, BallInCourt.USER
        return UiZone.BRIEFING_WAITING, BallInCourt.DELEGATEE

    if state == ThreadWorkflowState.PENDING_BOOTSTRAP_GATE:
        return UiZone.BRIEFING_WAITING, BallInCourt.NONE

    return UiZone.ACTION_QUEUE, BallInCourt.USER


def advance_thread_workflow_state(
    current_state: ThreadWorkflowState,
    sig: ThreadFsmSignal,
) -> ThreadFsmTransitionResult:
    """`PROC-D09` deterministic `ThreadWorkflowState` transition evaluator."""
    hold_reason = _resolve_hold_reason(sig)
    buried_resurrected = False
    ack_suppressed = False

    # 1. Pre-T0 Bootstrap Gate classification
    if sig.trigger == "BOOTSTRAP_CLASSIFIED":
        bucket = sig.pre_t0_bucket or PreT0Bucket.RECENT_HIGH_INFLOW_ACTIVE_1_TO_14D
        if bucket == PreT0Bucket.CLOSED_HISTORICAL:
            next_state = ThreadWorkflowState.RESOLVED
        elif bucket == PreT0Bucket.INTENTIONALLY_IGNORED_COLD_1_TO_90D:
            next_state = ThreadWorkflowState.SWEPT
        elif bucket == PreT0Bucket.BURIED_UNCLOSED_FORGOTTEN_15_TO_90D:
            buried_resurrected = True
            next_state = (
                ThreadWorkflowState.NEEDS_DECISION
                if current_state == ThreadWorkflowState.PENDING_BOOTSTRAP_GATE
                and (hold_reason != "NONE" or sig.has_owner_decision_gap)
                else ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
            )
        elif not sig.expects_counterparty_reply_or_delivery and sig.new_asks_count == 0:
            next_state = ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
        else:
            next_state = ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS

    # 2. System-1 Jev Triage
    elif sig.trigger == "SYS1_TRIAGED":
        if (
            sig.recipient_action == RecipientAction.ARCHIVE_IGNORE
            or sig.cold_subkind == ColdSubkind.COLD_SOLICITATION
        ):
            next_state = ThreadWorkflowState.SWEPT
        elif sig.has_contact_disambiguation_hold:
            next_state = ThreadWorkflowState.PENDING_CONTACT_DISAMBIGUATION
        elif sig.managerial_mode == ManagerialMode.M1_QUIET_WATCH:
            next_state = ThreadWorkflowState.SENT_WAITING_THEM
        elif (
            sig.recipient_action == RecipientAction.READ_KEEP_REF
            and sig.new_asks_count == 0
            and hold_reason == "NONE"
        ):
            next_state = ThreadWorkflowState.RESOLVED
        else:
            next_state = ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS

    # 3. System-2 Deep Synthesis
    elif sig.trigger == "SYS2_SYNTHESIZED":
        if sig.has_contact_disambiguation_hold:
            next_state = ThreadWorkflowState.PENDING_CONTACT_DISAMBIGUATION
        elif sig.managerial_mode == ManagerialMode.M1_QUIET_WATCH and hold_reason == "NONE":
            next_state = ThreadWorkflowState.SENT_WAITING_THEM
        elif sig.has_pending_staff_chase and hold_reason == "NONE":
            next_state = ThreadWorkflowState.AWAITING_INTERNAL_INPUT
        elif hold_reason != "NONE":
            next_state = ThreadWorkflowState.NEEDS_DECISION
        elif sig.has_staged_draft:
            next_state = ThreadWorkflowState.READY_TO_SEND
        elif sig.recipient_action in {RecipientAction.ARCHIVE_IGNORE}:
            next_state = ThreadWorkflowState.SWEPT
        elif sig.recipient_action == RecipientAction.READ_KEEP_REF and sig.new_asks_count == 0:
            next_state = ThreadWorkflowState.RESOLVED
        else:
            next_state = ThreadWorkflowState.NEEDS_DECISION

    # 4. Contact Disambiguation Resolved
    elif sig.trigger == "CONTACT_DISAMBIGUATED":
        if sig.has_pending_staff_chase:
            next_state = ThreadWorkflowState.AWAITING_INTERNAL_INPUT
        elif hold_reason != "NONE":
            next_state = ThreadWorkflowState.NEEDS_DECISION
        elif sig.has_staged_draft:
            next_state = ThreadWorkflowState.READY_TO_SEND
        else:
            next_state = ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS

    # 5. Staff Chase Dispatched or Barrier Updated
    elif sig.trigger == "STAFF_CHASE_DISPATCHED":
        next_state = ThreadWorkflowState.AWAITING_INTERNAL_INPUT

    elif sig.trigger == "STAFF_BARRIER_UPDATED":
        if hold_reason in {
            "HOLD_AMOUNT_MISMATCH",
            "HOLD_AMBIGUOUS_STAFF_REPLY",
            "HOLD_STAFF_CHASE_TIMEOUT",
        }:
            next_state = ThreadWorkflowState.NEEDS_DECISION
        elif sig.all_barrier_chases_answered:
            next_state = (
                ThreadWorkflowState.READY_TO_SEND
                if sig.has_staged_draft and hold_reason == "NONE"
                else ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
            )
        else:
            next_state = ThreadWorkflowState.AWAITING_INTERNAL_INPUT

    # 6. Owner Decision / Ratification / Draft Staged / Draft Dispatched
    elif sig.trigger == "OWNER_DECISION_APPLIED":
        if sig.has_pending_staff_chase:
            next_state = ThreadWorkflowState.AWAITING_INTERNAL_INPUT
        elif sig.has_staged_draft and hold_reason == "NONE":
            next_state = ThreadWorkflowState.READY_TO_SEND
        elif not sig.expects_counterparty_reply_or_delivery and not sig.has_staged_draft:
            next_state = ThreadWorkflowState.RESOLVED
        else:
            next_state = ThreadWorkflowState.NEEDS_DECISION

    elif sig.trigger == "DRAFT_STAGED":
        if hold_reason != "NONE":
            next_state = ThreadWorkflowState.NEEDS_DECISION
        else:
            next_state = ThreadWorkflowState.READY_TO_SEND

    elif sig.trigger == "DRAFT_DISPATCHED":
        next_state = (
            ThreadWorkflowState.SENT_WAITING_THEM
            if sig.expects_counterparty_reply_or_delivery
            else ThreadWorkflowState.RESOLVED
        )

    # 7. Inbound Message (Same-Thread or Cross-Channel Reopen vs Ack-Storm Non-Reentry)
    elif sig.trigger == "INBOUND_MESSAGE":
        if is_ack_storm_non_reentry(
            current_state,
            recipient_action=sig.recipient_action,
            new_asks_count=sig.new_asks_count,
            new_substantive_atoms_count=sig.new_substantive_atoms_count,
            has_objection_or_defect=sig.has_objection_or_defect,
        ):
            ack_suppressed = True
            next_state = current_state
        elif (
            current_state == ThreadWorkflowState.SENT_WAITING_THEM
            and sig.inbound_fulfills_open_obligation
            and sig.new_asks_count == 0
            and not sig.has_objection_or_defect
            and hold_reason == "NONE"
        ):
            next_state = ThreadWorkflowState.RESOLVED
        elif hold_reason == "HOLD_CONTACT_DISAMBIGUATION" and current_state in {
            ThreadWorkflowState.PENDING_BOOTSTRAP_GATE,
            ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            ThreadWorkflowState.NEEDS_DECISION,
        }:
            next_state = ThreadWorkflowState.PENDING_CONTACT_DISAMBIGUATION
        elif hold_reason != "NONE":
            next_state = ThreadWorkflowState.NEEDS_DECISION
        else:
            next_state = ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS

    # 8. SLA Breach / Overdue Chaser Promotion
    elif sig.trigger == "SLA_OR_CHASER_ESCALATED":
        next_state = (
            ThreadWorkflowState.READY_TO_SEND
            if sig.has_staged_draft and hold_reason == "NONE"
            else ThreadWorkflowState.NEEDS_DECISION
        )

    # 9. Off-Thread Resolution / Manual Actions
    elif sig.trigger in {"CONFIRMED_OFF_THREAD", "MANUAL_RESOLVE"}:
        next_state = ThreadWorkflowState.RESOLVED

    elif sig.trigger == "MANUAL_SWEEP":
        next_state = ThreadWorkflowState.SWEPT

    elif sig.trigger == "MANUAL_UNSWEEP":
        next_state = (
            ThreadWorkflowState.NEEDS_DECISION
            if hold_reason != "NONE"
            else ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
        )

    else:  # pragma: no cover - exhaustive literal guard
        raise ValueError(f"Unsupported ThreadFsmTriggerKind: {sig.trigger!r}")

    validate_thread_workflow_transition(current_state, next_state)
    ui_zone, ball = _zone_and_ball_for_state(next_state, sig)
    if buried_resurrected:
        ui_zone = UiZone.ACTION_QUEUE
        ball = BallInCourt.USER

    allow_1tap, allow_ra = _compute_one_tap_and_reply_all(next_state, hold_reason, sig)
    return ThreadFsmTransitionResult(
        previous_state=current_state,
        next_state=next_state,
        ui_zone=ui_zone,
        ball_in_court=ball,
        hold_reason=hold_reason,
        allow_one_tap_approve=allow_1tap,
        allow_reply_all=allow_ra,
        ack_storm_suppressed=ack_suppressed,
        is_buried_resurrected=buried_resurrected,
    )


proc_d09_advance_thread_state = advance_thread_workflow_state


__all__ = [
    "ThreadHoldReason",
    "ThreadFsmTriggerKind",
    "InvalidThreadStateTransitionError",
    "ALLOWED_THREAD_WORKFLOW_TRANSITIONS",
    "ThreadFsmSignal",
    "ThreadFsmTransitionResult",
    "validate_thread_workflow_transition",
    "is_ack_storm_non_reentry",
    "advance_thread_workflow_state",
    "proc_d09_advance_thread_state",
]
