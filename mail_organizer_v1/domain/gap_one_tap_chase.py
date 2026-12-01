# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Missing-information gap router, `INTERNAL_EMAIL` Ref-ID correlator & 1-Tap chase barrier (`STEP_04B` § 6 `PROC-D07`).

100% pure deterministic functions & immutable records (zero I/O, zero SQL, zero `datetime.now()`).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
import re
from typing import Final

from mail_organizer_v1.contracts import (
    AttachmentMetaDto,
    GapClass,
    InvoiceAlignMinConfidence,
    OcrMinConfidence,
    RedactedStaffAskSpec,
    SenderAmbiguityReason,
    StaffChaseChannel,
    StaffChaseCutoffBufferMinutes,
    StaffChaseStatus,
)

DEFAULT_STAFF_CHASE_MAX_HOURS: Final[float] = 4.0
INTERNAL_CHECK_SUBJECT_PREFIX: Final[str] = "Re: [Internal Check]"

_LEADING_SUBJECT_WRAPPERS_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:\s*(?:(?:re|fw|fwd|rv|aw|wg)\s*(?:\[\d+\])?\s*:\s*"
    r"|\[\s*internal\s+check\s*\]\s*|\[\s*external\s*\]\s*))+",
    re.IGNORECASE,
)

_BRACKETED_REF_RE: Final[re.Pattern[str]] = re.compile(
    r"\[(?=[A-Za-z0-9#_\-:/]*\d)[A-Za-z0-9#_\-:/]{2,40}\]"
)
_BARE_REF_ID_RE: Final[re.Pattern[str]] = re.compile(
    r"(?<![A-Za-z0-9])(?:"
    r"[A-Za-z]{2,10}[-_/#]\d[A-Za-z0-9\-_/#]*"
    r"|#\d{3,12}"
    r"|arc[_-]?[A-Za-z0-9_\-]*\d[A-Za-z0-9_\-]*"
    r")(?![A-Za-z0-9])",
    re.IGNORECASE,
)

_PROMISED_ATTACHMENT_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:"
    r"please\s+find\s+attached"
    r"|see\s+(?:the\s+)?attached"
    r"|attached\s+herewith"
    r"|enclosed\s+herewith"
    r"|i\s+have\s+attached"
    r"|i['’]ve\s+attached"
    r"|we\s+have\s+attached"
    r"|attaching\s+(?:the|our|my|a|an|revised|updated|signed)"
    r"|attached\s+(?:is|are)\s+(?:the|our|my|a|an)"
    r"|(?:review|sign|check|approve)\s+(?:and\s+\w+\s+)?(?:the\s+)?attached\b"
    r"|attached\s+(?:pdf|xlsx?|csv|docx?|invoice|contract|quote|po|sheet|report|deck|drawings?|spec\w*)"
    r")\b",
    re.IGNORECASE,
)

_WHITESPACE_RE: Final[re.Pattern[str]] = re.compile(r"\s+")


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Gap & staff chase timestamps must be timezone-aware.")
    return dt.astimezone(timezone.utc)


def _strip_subject_prefixes(subject: str) -> str:
    cleaned = _WHITESPACE_RE.sub(" ", (subject or "").strip())
    return _LEADING_SUBJECT_WRAPPERS_RE.sub("", cleaned).strip()


def extract_subject_reference_ids(
    subject: str,
    *,
    forbidden_terms: Sequence[str] = (),
) -> tuple[str, ...]:
    """Extract non-confidential bracketed (`[ARC-...]`, `[REF-...]`) & bare (`PO-104`, `#8812`) ref IDs."""
    unwrapped = _strip_subject_prefixes(subject)
    forbidden_lower = tuple(t.strip().casefold() for t in forbidden_terms if t.strip())

    def _is_forbidden(token: str) -> bool:
        tok_low = token.casefold()
        return any(fb in tok_low or tok_low in fb for fb in forbidden_lower)

    found: list[str] = []
    seen_low: set[str] = set()

    for m in _BRACKETED_REF_RE.finditer(unwrapped):
        tok = m.group(0)
        inner = tok[1:-1].casefold()
        if not _is_forbidden(tok) and inner not in seen_low:
            seen_low.add(inner)
            found.append(tok)

    for m in _BARE_REF_ID_RE.finditer(unwrapped):
        tok = m.group(0)
        low = tok.casefold()
        if not _is_forbidden(tok) and low not in seen_low:
            seen_low.add(low)
            found.append(tok)

    return tuple(found)


def sanitize_subject_preserving_ref_ids(
    parent_subject: str,
    forbidden_terms_stripped: Sequence[str] = (),
) -> str:
    """Strip confidential terms from `parent_subject` while preserving all non-confidential ref IDs."""
    unwrapped = _strip_subject_prefixes(parent_subject)
    preserved_refs = extract_subject_reference_ids(
        unwrapped,
        forbidden_terms=forbidden_terms_stripped,
    )
    non_empty_forbidden = tuple(
        dict.fromkeys(t.strip() for t in forbidden_terms_stripped if t.strip())
    )

    sanitized = unwrapped
    for term in sorted(non_empty_forbidden, key=len, reverse=True):
        sanitized = re.sub(re.escape(term), "", sanitized, flags=re.IGNORECASE)

    # Clean empty brackets/parens and collapse stray punctuation/whitespace
    sanitized = re.sub(r"\(\s*\)|\[\s*\]|\{\s*\}", "", sanitized)
    sanitized = re.sub(r"(?:^\s*[-:;,|]+\s*|\s*[-:;,|]+\s*$)", "", sanitized)
    sanitized = _WHITESPACE_RE.sub(" ", sanitized).strip()

    # Guarantee every non-confidential reference ID survived sanitization
    missing_refs = [
        ref for ref in preserved_refs if ref.casefold() not in sanitized.casefold()
    ]
    if missing_refs:
        prefix_refs = " ".join(missing_refs)
        sanitized = f"{prefix_refs} {sanitized}".strip() if sanitized else prefix_refs

    if not sanitized:
        sanitized = "Thread Reference"

    # Hard 0-overlap assertion
    low_sanitized = sanitized.casefold()
    for term in non_empty_forbidden:
        if term.casefold() in low_sanitized:
            raise ValueError(
                f"Forbidden confidential term {term!r} leaked into sanitized subject."
            )

    return sanitized


def format_internal_email_o1_subject(
    parent_subject: str,
    forbidden_terms_stripped: Sequence[str] = (),
) -> str:
    """`PROC-D07` Outbound `INTERNAL_EMAIL` `O1` Subject & Reference Correlation formatter.

    Formats outbound subject as `f"Re: [Internal Check] {sanitized_parent_subject_preserving_ref_ids}"`.
    """
    sanitized_parent = sanitize_subject_preserving_ref_ids(
        parent_subject,
        forbidden_terms_stripped=forbidden_terms_stripped,
    )
    return f"{INTERNAL_CHECK_SUBJECT_PREFIX} {sanitized_parent}"


def compute_staff_chase_sla_cutoff_utc(
    now_utc: datetime,
    thread_sla_due_utc: datetime | None = None,
    *,
    max_chase_hours: float = DEFAULT_STAFF_CHASE_MAX_HOURS,
    cutoff_buffer_minutes: int = StaffChaseCutoffBufferMinutes,
) -> datetime:
    """`PROC-D07` `sla_cutoff_utc = min(T_now + 4h, thread.sla_due_utc - 60m)`."""
    t_now = _ensure_utc(now_utc)
    four_hour_cap = t_now + timedelta(hours=max_chase_hours)
    if thread_sla_due_utc is None:
        return four_hour_cap
    buffered_thread_sla = _ensure_utc(thread_sla_due_utc) - timedelta(
        minutes=cutoff_buffer_minutes
    )
    return min(four_hour_cap, buffered_thread_sla)


def build_redacted_staff_ask_spec(
    *,
    chase_id: str,
    delegate_contact_id: str,
    delivery_channel: StaffChaseChannel,
    raw_question: str,
    forbidden_terms: Sequence[str],
    now_utc: datetime,
    thread_sla_due_utc: datetime | None = None,
    barrier_group_id: str | None = None,
    parent_subject: str = "",
) -> tuple[RedactedStaffAskSpec, str | None]:
    """Build `RedactedStaffAskSpec` (enforcing `0` forbidden-term overlap) and optional email subject."""
    non_empty_forbidden = tuple(
        dict.fromkeys(t.strip() for t in forbidden_terms if t.strip())
    )
    cleaned_q = raw_question
    for term in sorted(non_empty_forbidden, key=len, reverse=True):
        cleaned_q = re.sub(re.escape(term), "[REDACTED]", cleaned_q, flags=re.IGNORECASE)
    # Remove literal [REDACTED] markers cleanly so delegate sees natural 1-line operational question
    cleaned_q = re.sub(r"\s*\[REDACTED\]\s*", " ", cleaned_q)
    cleaned_q = re.sub(r"\(\s*\)|\[\s*\]", "", cleaned_q)
    one_line_q = _WHITESPACE_RE.sub(" ", cleaned_q).strip()
    if not one_line_q:
        raise ValueError("redacted_question_1line must not be empty after sanitization.")

    # PROC-D07 Hard Law: assert 0 overlap between forbidden_terms_stripped and redacted_question_1line
    q_lower = one_line_q.casefold()
    for term in non_empty_forbidden:
        if term.casefold() in q_lower:
            raise ValueError(
                f"Forbidden confidential term {term!r} overlaps redacted_question_1line."
            )

    sla_cutoff = compute_staff_chase_sla_cutoff_utc(now_utc, thread_sla_due_utc)
    spec = RedactedStaffAskSpec(
        chase_id=chase_id,
        barrier_group_id=barrier_group_id,
        delegate_contact_id=delegate_contact_id,
        delivery_channel=delivery_channel,
        redacted_question_1line=one_line_q,
        forbidden_terms_stripped=non_empty_forbidden,
        sla_cutoff_utc=sla_cutoff,
    )

    outbound_subject: str | None = None
    if delivery_channel == StaffChaseChannel.INTERNAL_EMAIL:
        outbound_subject = format_internal_email_o1_subject(
            parent_subject,
            forbidden_terms_stripped=non_empty_forbidden,
        )
    return spec, outbound_subject


def classify_sender_ambiguity(
    *,
    authored_body_clean: str,
    attachments: Sequence[AttachmentMetaDto] = (),
    has_cloud_links_in_body: bool = False,
    unaccessible_cloud_urls: Sequence[str] = (),
    has_revision_mismatch: bool = False,
    is_underspecified_ask: bool = False,
) -> SenderAmbiguityReason | None:
    """`PROC-D07` § 6.1 classify `SenderAmbiguityReason` on inbound messages."""
    if unaccessible_cloud_urls:
        return SenderAmbiguityReason.CLOUD_LINK_NO_ACCESS

    if (
        not attachments
        and not has_cloud_links_in_body
        and _PROMISED_ATTACHMENT_RE.search(authored_body_clean or "") is not None
    ):
        return SenderAmbiguityReason.MISSING_PROMISED_ATTACHMENT

    for att in attachments:
        if (
            not att.arithmetic_verified
            or att.alignment_confidence < InvoiceAlignMinConfidence
            or att.ocr_confidence < OcrMinConfidence
        ):
            return SenderAmbiguityReason.ATTACHMENT_REVISION_MISMATCH

    if has_revision_mismatch:
        return SenderAmbiguityReason.ATTACHMENT_REVISION_MISMATCH

    if is_underspecified_ask:
        return SenderAmbiguityReason.UNDERSPECIFIED_ASK

    return None


@dataclass(frozen=True, slots=True)
class GapClassificationDecision:
    """Routed gap classification (`GapClass` + optional `SenderAmbiguityReason`)."""

    gap_class: GapClass
    sender_ambiguity_reason: SenderAmbiguityReason | None
    blocks_counterparty_draft: bool
    requires_owner_decision: bool


def route_information_gap(
    *,
    resolved_from_memory: bool,
    sender_ambiguity_reason: SenderAmbiguityReason | None = None,
    can_ask_internal_staff: bool = False,
    has_uncapturable_external_ref: bool = False,
) -> GapClassificationDecision:
    """Route a missing-information item into canonical `GapClass` (`PROC-D07`)."""
    if sender_ambiguity_reason is not None:
        return GapClassificationDecision(
            gap_class=GapClass.SENDER_AMBIGUITY,
            sender_ambiguity_reason=sender_ambiguity_reason,
            blocks_counterparty_draft=True,
            requires_owner_decision=True,
        )
    if resolved_from_memory:
        return GapClassificationDecision(
            gap_class=GapClass.RESOLVED_FROM_MEMORY,
            sender_ambiguity_reason=None,
            blocks_counterparty_draft=False,
            requires_owner_decision=False,
        )
    if can_ask_internal_staff:
        return GapClassificationDecision(
            gap_class=GapClass.O1_STAFF_DELEGATE_GAP,
            sender_ambiguity_reason=None,
            blocks_counterparty_draft=True,
            requires_owner_decision=False,
        )
    if has_uncapturable_external_ref:
        return GapClassificationDecision(
            gap_class=GapClass.O2_UNCAPTURABLE_EXTERNAL_REF,
            sender_ambiguity_reason=None,
            blocks_counterparty_draft=True,
            requires_owner_decision=True,
        )
    return GapClassificationDecision(
        gap_class=GapClass.O3_OWNER_DECISION_REQUIRED,
        sender_ambiguity_reason=None,
        blocks_counterparty_draft=True,
        requires_owner_decision=True,
    )


@dataclass(frozen=True, slots=True)
class StaffChaseItemState:
    """Stateful tracker for an individual `1-Tap` staff/delegate chase (`PROC-D07`)."""

    spec: RedactedStaffAskSpec
    status: StaffChaseStatus = StaffChaseStatus.STAGED_AWAITING_TAP
    outbound_subject: str | None = None
    outbound_msg_id: str | None = None
    reference_ids: tuple[str, ...] = ()
    expected_amount: float | None = None
    reply_text: str | None = None
    reply_amount: float | None = None
    dispatched_at_utc: datetime | None = None
    answered_at_utc: datetime | None = None


@dataclass(frozen=True, slots=True)
class BarrierGroupStatus:
    """Fan-in barrier status across one or more `1-Tap` staff chases (`PROC-D07`)."""

    barrier_group_id: str
    total_active_chases: int
    answered_count: int
    pending_count: int
    held_or_escalated_count: int
    all_received_and_verified: bool
    block_draft_completion: bool
    trigger_fan_in_synthesis: bool
    requires_owner_hold_review: bool
    chases: tuple[StaffChaseItemState, ...]


def mark_staff_chase_dispatched(
    chase: StaffChaseItemState,
    *,
    outbound_msg_id: str,
    dispatched_at_utc: datetime,
) -> StaffChaseItemState:
    """Transition `STAGED_AWAITING_TAP -> PENDING_REPLY` when owner taps 1-Tap Ask."""
    if chase.status != StaffChaseStatus.STAGED_AWAITING_TAP:
        raise ValueError(
            f"Cannot dispatch staff chase from status {chase.status.value}."
        )
    return replace(
        chase,
        status=StaffChaseStatus.PENDING_REPLY,
        outbound_msg_id=outbound_msg_id,
        dispatched_at_utc=_ensure_utc(dispatched_at_utc),
    )


def record_staff_chase_reply(
    chase: StaffChaseItemState,
    *,
    reply_text: str,
    received_at_utc: datetime,
    reply_amount: float | None = None,
    amount_tolerance: float = 1e-6,
    is_ambiguous_disambig: bool = False,
) -> StaffChaseItemState:
    """Apply delegate reply to `chase`, enforcing `AMBIGUOUS_DISAMBIG` & `AMOUNT_MISMATCH_HOLD`."""
    t_recv = _ensure_utc(received_at_utc)
    if is_ambiguous_disambig:
        return replace(
            chase,
            status=StaffChaseStatus.AMBIGUOUS_DISAMBIG,
            reply_text=reply_text,
            reply_amount=reply_amount,
        )

    if (
        chase.expected_amount is not None
        and reply_amount is not None
        and abs(reply_amount - chase.expected_amount) > amount_tolerance
    ):
        return replace(
            chase,
            status=StaffChaseStatus.AMOUNT_MISMATCH_HOLD,
            reply_text=reply_text,
            reply_amount=reply_amount,
            answered_at_utc=t_recv,
        )

    return replace(
        chase,
        status=StaffChaseStatus.ANSWERED,
        reply_text=reply_text,
        reply_amount=reply_amount,
        answered_at_utc=t_recv,
    )


def expire_overdue_staff_chases(
    chases: Sequence[StaffChaseItemState],
    *,
    now_utc: datetime,
) -> tuple[StaffChaseItemState, ...]:
    """Transition `PENDING_REPLY -> ESCALATED_TIMEOUT` once `now_utc >= sla_cutoff_utc`."""
    t_now = _ensure_utc(now_utc)
    updated: list[StaffChaseItemState] = []
    for ch in chases:
        if (
            ch.status == StaffChaseStatus.PENDING_REPLY
            and t_now >= _ensure_utc(ch.spec.sla_cutoff_utc)
        ):
            updated.append(replace(ch, status=StaffChaseStatus.ESCALATED_TIMEOUT))
        else:
            updated.append(ch)
    return tuple(updated)


def correlate_inbound_staff_chase_reply(
    open_chases: Sequence[StaffChaseItemState],
    *,
    sender_contact_id: str,
    inbound_subject: str = "",
    inbound_body: str = "",
    in_reply_to_msg_id: str | None = None,
    arc_or_ref_header: str | None = None,
) -> tuple[StaffChaseItemState | None, bool]:
    """Correlate an inbound `:8090` / `INTERNAL_EMAIL` or `WHATSAPP` reply to an open chase.

    Returns `(matched_chase_or_None, is_ambiguous_disambig)`.
    """
    pending_for_sender = [
        ch
        for ch in open_chases
        if ch.spec.delegate_contact_id == sender_contact_id
        and ch.status in {StaffChaseStatus.PENDING_REPLY, StaffChaseStatus.AMBIGUOUS_DISAMBIG}
    ]
    if not pending_for_sender:
        return None, False

    # 1. Exact In-Reply-To / outbound_msg_id match
    if in_reply_to_msg_id:
        for ch in pending_for_sender:
            if ch.outbound_msg_id and ch.outbound_msg_id == in_reply_to_msg_id:
                return ch, False

    # 2. Subject / header / body reference-ID correlation ([ARC-...], [REF-...], PO-..., etc.)
    combined_ref_source = f"{inbound_subject} {arc_or_ref_header or ''} {inbound_body}"
    inbound_refs = {
        r.strip("[]").casefold() for r in extract_subject_reference_ids(combined_ref_source)
    }
    if inbound_refs:
        ref_matches: list[StaffChaseItemState] = []
        for ch in pending_for_sender:
            chase_refs = {r.strip("[]").casefold() for r in ch.reference_ids}
            if ch.outbound_subject:
                chase_refs |= {
                    r.strip("[]").casefold()
                    for r in extract_subject_reference_ids(ch.outbound_subject)
                }
            chase_refs |= {
                r.strip("[]").casefold()
                for r in extract_subject_reference_ids(ch.spec.redacted_question_1line)
            }
            if inbound_refs & chase_refs:
                ref_matches.append(ch)
        if len(ref_matches) == 1:
            return ref_matches[0], False
        if len(ref_matches) > 1:
            return None, True

    # 3. Single open chase for delegate correlates unambiguously; >= 2 without ref ID -> AMBIGUOUS_DISAMBIG
    if len(pending_for_sender) == 1:
        return pending_for_sender[0], False
    return None, True


def evaluate_barrier_group(
    chases: Sequence[StaffChaseItemState],
    *,
    barrier_group_id: str,
    now_utc: datetime,
) -> BarrierGroupStatus:
    """Evaluate multi-staff barrier fan-in readiness & draft-completion blocking (`PROC-D07`)."""
    checked = expire_overdue_staff_chases(chases, now_utc=now_utc)
    group_chases = tuple(
        ch for ch in checked if ch.spec.barrier_group_id == barrier_group_id
    )
    active = [ch for ch in group_chases if ch.status != StaffChaseStatus.CANCELLED]

    answered = sum(1 for ch in active if ch.status == StaffChaseStatus.ANSWERED)
    pending = sum(
        1
        for ch in active
        if ch.status in {StaffChaseStatus.STAGED_AWAITING_TAP, StaffChaseStatus.PENDING_REPLY}
    )
    held_or_escalated = sum(
        1
        for ch in active
        if ch.status
        in {
            StaffChaseStatus.AMBIGUOUS_DISAMBIG,
            StaffChaseStatus.AMOUNT_MISMATCH_HOLD,
            StaffChaseStatus.ESCALATED_TIMEOUT,
        }
    )

    all_ready = len(active) > 0 and answered == len(active)
    blocks_draft = len(active) > 0 and not all_ready

    return BarrierGroupStatus(
        barrier_group_id=barrier_group_id,
        total_active_chases=len(active),
        answered_count=answered,
        pending_count=pending,
        held_or_escalated_count=held_or_escalated,
        all_received_and_verified=all_ready,
        block_draft_completion=blocks_draft,
        trigger_fan_in_synthesis=all_ready,
        requires_owner_hold_review=held_or_escalated > 0,
        chases=group_chases,
    )


proc_d07_build_staff_ask = build_redacted_staff_ask_spec
proc_d07_evaluate_barrier = evaluate_barrier_group


__all__ = [
    "DEFAULT_STAFF_CHASE_MAX_HOURS",
    "INTERNAL_CHECK_SUBJECT_PREFIX",
    "GapClassificationDecision",
    "StaffChaseItemState",
    "BarrierGroupStatus",
    "extract_subject_reference_ids",
    "sanitize_subject_preserving_ref_ids",
    "format_internal_email_o1_subject",
    "compute_staff_chase_sla_cutoff_utc",
    "build_redacted_staff_ask_spec",
    "classify_sender_ambiguity",
    "route_information_gap",
    "mark_staff_chase_dispatched",
    "record_staff_chase_reply",
    "expire_overdue_staff_chases",
    "correlate_inbound_staff_chase_reply",
    "evaluate_barrier_group",
    "proc_d07_build_staff_ask",
    "proc_d07_evaluate_barrier",
]
