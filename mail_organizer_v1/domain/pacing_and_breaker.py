# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Calendar-aware notification pacing, marathon preemption, DND/VIP break-through & complexity circuit-breaker.

Implements `STEP_05A` § 1 (`PROC-U01`):
1. `compute_delivery_disposition` / `evaluate_notification_pacing`:
   - `0 < (T_next_mtg - T_now) <= 10m` with participant overlap -> `PRE_MEETING_DOSSIER` (`90s`).
   - `in_active_meeting == True`:
     * If `sla_due_utc` satisfies `(T_sla - T_now) <= 45m` and `continuous_busy_until_utc >= T_sla - 15m`
       -> `IMMEDIATE_MASKED_PREEMPT` (masks all sender names, subjects, and numeric amounts in push payload).
     * Else -> `HOLD_FOR_GAP_DIGEST` (unless `allow_vip_meeting_breakthrough` + VIP/OFFICIAL `CRITICAL_CUTOFF`
       -> `IMMEDIATE_CRITICAL`).
   - Quiet-hours / focus / vacation DND gate:
     * Suppresses standard notifications to `HOLD_FOR_GAP_DIGEST`.
     * Breaks through as `IMMEDIATE_CRITICAL` for `VIP` / `OFFICIAL` + `CRITICAL_CUTOFF` urgency
       (during vacation DND, statutory `OFFICIAL` + `CRITICAL_CUTOFF` or explicit `allow_vip_vacation_breakthrough`).
   - Burst coalescing:
     * When queued/burst card count meets or exceeds `burst_rollup_threshold` -> `HIGH_DELTA_ROLLUP`.
   - `in_active_meeting == False` (and outside DND / burst rollup):
     * Releases top `k <= 3` queued `ACTION_QUEUE` cards (`IMMEDIATE_FULL`).
2. `evaluate_complexity_mode` / `evaluate_complexity_circuit_breaker`:
   - Password PDF, `ocr_confidence < 0.85`, `(not arithmetic_verified)`, or `alignment_confidence < 0.90`
     -> `(ComplexityMode.VISUAL_CROP_REVIEW_REQUIRED, allow_one_tap_approve = False)`.
   - `table_row_count > 15` or `contradiction_count >= 4`
     -> `(ComplexityMode.HIGH_DELTA_ROLLUP, allow_one_tap_approve = False)`
     (and flags `LAPTOP_HANDOFF_REQUIRED` for `desktop_staged_slot_utc` booking via `find_next_free_desktop_slot`).
   - Otherwise -> `(ComplexityMode.MOBILE_1TAP_SAFE, allow_one_tap_approve = True)`.
3. `select_delivery_channel`:
   - Pure channel delivery selector (`VOCAL_BRIEF`, `WHATSAPP_INTERACTIVE`, `WHATSAPP_UTILITY_TEMPLATE`,
     `MOBILE_PUSH_RESQ_LINK`, `DESKTOP_DEFERRED`, `SUPPRESSED_HOLD`).

100% pure Level-2 `domain/` module: zero I/O, zero SQL/HTTP, zero host/SDK imports, zero `datetime.now()`.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import re
from typing import Final, Literal

from mail_organizer_v1.contracts import (
    AttachmentMetaDto,
    ComplexityMode,
    InvoiceAlignMinConfidence,
    OcrMinConfidence,
    RelationshipTier,
    UiZone,
    UrgencyTier,
    VocalEpisodeKind,
)
from mail_organizer_v1.domain.commitment_machine import resolve_pure_tz

# ============================================================================
# Deterministic Thresholds & Literal Taxonomies (`STEP_05A` § 1)
# ============================================================================

PRE_MEETING_WINDOW_MINUTES: Final[int] = 10
PRE_MEETING_DOSSIER_SECONDS: Final[int] = 90
MARATHON_SLA_PREEMPT_MINUTES: Final[int] = 45
MARATHON_BUSY_BUFFER_MINUTES: Final[int] = 15
MAX_IMMEDIATE_ACTION_CARDS: Final[int] = 3
DEFAULT_BURST_ROLLUP_THRESHOLD: Final[int] = 5
MAX_MOBILE_TABLE_ROWS: Final[int] = 15
MIN_HIGH_DELTA_CONTRADICTIONS: Final[int] = 4
WA_SESSION_WINDOW_HOURS: Final[int] = 24

DeliveryDispositionLiteral = Literal[
    "PRE_MEETING_DOSSIER",
    "IMMEDIATE_MASKED_PREEMPT",
    "IMMEDIATE_CRITICAL",
    "IMMEDIATE_FULL",
    "HIGH_DELTA_ROLLUP",
    "HOLD_FOR_GAP_DIGEST",
]


class DeliveryDisposition:
    """Namespace of canonical `PROC-U01` delivery disposition string constants."""

    PRE_MEETING_DOSSIER: Final[DeliveryDispositionLiteral] = "PRE_MEETING_DOSSIER"
    IMMEDIATE_MASKED_PREEMPT: Final[DeliveryDispositionLiteral] = "IMMEDIATE_MASKED_PREEMPT"
    IMMEDIATE_CRITICAL: Final[DeliveryDispositionLiteral] = "IMMEDIATE_CRITICAL"
    IMMEDIATE_FULL: Final[DeliveryDispositionLiteral] = "IMMEDIATE_FULL"
    HIGH_DELTA_ROLLUP: Final[DeliveryDispositionLiteral] = "HIGH_DELTA_ROLLUP"
    HOLD_FOR_GAP_DIGEST: Final[DeliveryDispositionLiteral] = "HOLD_FOR_GAP_DIGEST"


DeliveryChannelLiteral = Literal[
    "VOCAL_BRIEF",
    "WHATSAPP_INTERACTIVE",
    "WHATSAPP_UTILITY_TEMPLATE",
    "MOBILE_PUSH_RESQ_LINK",
    "DESKTOP_DEFERRED",
    "SUPPRESSED_HOLD",
]


class DeliveryChannelTarget:
    """Namespace of pure outbound notification surface channel targets."""

    VOCAL_BRIEF: Final[DeliveryChannelLiteral] = "VOCAL_BRIEF"
    WHATSAPP_INTERACTIVE: Final[DeliveryChannelLiteral] = "WHATSAPP_INTERACTIVE"
    WHATSAPP_UTILITY_TEMPLATE: Final[DeliveryChannelLiteral] = "WHATSAPP_UTILITY_TEMPLATE"
    MOBILE_PUSH_RESQ_LINK: Final[DeliveryChannelLiteral] = "MOBILE_PUSH_RESQ_LINK"
    DESKTOP_DEFERRED: Final[DeliveryChannelLiteral] = "DESKTOP_DEFERRED"
    SUPPRESSED_HOLD: Final[DeliveryChannelLiteral] = "SUPPRESSED_HOLD"


_URGENCY_SORT_RANK: Final[dict[UrgencyTier, int]] = {
    UrgencyTier.CRITICAL_CUTOFF: 4,
    UrgencyTier.HIGH: 3,
    UrgencyTier.NORMAL: 2,
    UrgencyTier.LOW: 1,
}

_AMOUNT_OR_DIGIT_MASK_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:(?:₹|INR|Rs\.?|USD|\$|EUR|€|GBP|£)\s*\d[\d,]*(?:\.\d+)?|\b\d[\d,.]*\b)",
    re.IGNORECASE,
)


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Timestamp must be timezone-aware UTC.")
    return dt.astimezone(timezone.utc)


def _normalize_handle_pure(raw: str) -> str:
    cleaned = raw.strip()
    if "<" in cleaned and ">" in cleaned:
        start = cleaned.rfind("<") + 1
        end = cleaned.rfind(">")
        if end > start:
            cleaned = cleaned[start:end].strip()
    if "@" in cleaned:
        return cleaned.lower()
    digits = re.sub(r"[\s\-()]", "", cleaned)
    return digits.lower()


# ============================================================================
# Pure Value Envelopes (`@dataclass(frozen=True, slots=True)`)
# ============================================================================


@dataclass(frozen=True, slots=True)
class QueuedNotificationCandidate:
    """Candidate card in the user's triage queue evaluated by `PROC-U01`."""

    thread_id: str
    ui_zone: UiZone = UiZone.ACTION_QUEUE
    urgency_tier: UrgencyTier = UrgencyTier.NORMAL
    relationship_tier: RelationshipTier = RelationshipTier.CLIENT
    sla_due_utc: datetime | None = None
    participant_handles: tuple[str, ...] = ()
    sender_display_name: str = ""
    subject: str = ""
    snippet_text: str = ""
    complexity_mode: ComplexityMode = ComplexityMode.MOBILE_1TAP_SAFE


@dataclass(frozen=True, slots=True)
class MaskedPushPayload:
    """Zero-plaintext/zero-amount push notification payload for `IMMEDIATE_MASKED_PREEMPT`."""

    title: str
    body: str
    sender_masked: bool = True
    subject_masked: bool = True
    amounts_masked: bool = True


@dataclass(frozen=True, slots=True)
class DeliveryPacingDecision:
    """Full deterministic output of `PROC-U01` notification pacing & burst coalescing."""

    disposition: DeliveryDispositionLiteral
    released_card_ids: tuple[str, ...]
    held_card_ids: tuple[str, ...]
    coalesced_rollup_card_ids: tuple[str, ...]
    masked_push_payload: MaskedPushPayload | None = None
    vocal_episode_kind: VocalEpisodeKind | None = None
    dossier_duration_seconds: int | None = None
    suppressed_by_dnd: bool = False
    vip_breakthrough_applied: bool = False
    reason: str = ""


@dataclass(frozen=True, slots=True)
class ComplexityEvaluationResult:
    """Full deterministic output of `PROC-U01` complexity circuit-breaker."""

    complexity_mode: ComplexityMode
    allow_one_tap_approve: bool
    requires_laptop_handoff: bool
    handoff_mode: ComplexityMode | None
    desktop_staged_slot_utc: datetime | None
    reasons: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class ChannelDeliverySelection:
    """Selected notification surface channel and session-window status."""

    channel: DeliveryChannelLiteral
    within_wa_24h_window: bool
    use_rollup_digest_card: bool
    reason: str


# ============================================================================
# 1. Notification Pacing, Quiet-Hours/DND, VIP Break-Through & Burst Coalescer
# ============================================================================


def is_local_quiet_hours(
    now_utc: datetime,
    *,
    owner_tz: str = "Asia/Kolkata",
    quiet_start_hour: int = 22,
    quiet_end_hour: int = 7,
) -> bool:
    """Return True if `now_utc` falls inside `[quiet_start_hour, quiet_end_hour)` in `owner_tz`."""
    if not (0 <= quiet_start_hour <= 23 and 0 <= quiet_end_hour <= 23):
        raise ValueError("quiet_start_hour and quiet_end_hour must be in 0..23.")
    if quiet_start_hour == quiet_end_hour:
        return False

    tz = resolve_pure_tz(owner_tz)
    local_dt = _ensure_utc(now_utc).astimezone(tz)
    hour = local_dt.hour
    if quiet_start_hour < quiet_end_hour:
        return quiet_start_hour <= hour < quiet_end_hour
    # Overnight window (e.g. 22:00 -> 07:00)
    return hour >= quiet_start_hour or hour < quiet_end_hour


def mask_preempt_push_payload(
    *,
    sender_display_name: str = "",
    subject: str = "",
    body_or_snippet: str = "",
    urgency_tier: UrgencyTier = UrgencyTier.CRITICAL_CUTOFF,
) -> MaskedPushPayload:
    """Build a masked marathon-preemption push payload (`0` sender names, `0` subjects, `0` amounts)."""
    # Intentionally omit raw sender_display_name, subject, and any numeric spans from push text.
    _ = (sender_display_name, subject, urgency_tier)
    sanitized_hint = _AMOUNT_OR_DIGIT_MASK_RE.sub("[REDACTED]", body_or_snippet)
    _ = sanitized_hint  # Never include raw message prose in lock-screen marathon preemption push
    return MaskedPushPayload(
        title="Time-Sensitive SLA Action Required",
        body="Confidential priority decision requires review before upcoming SLA cutoff. Tap to unlock card.",
        sender_masked=True,
        subject_masked=True,
        amounts_masked=True,
    )


def rank_action_queue_candidates(
    candidates: Sequence[QueuedNotificationCandidate],
) -> tuple[QueuedNotificationCandidate, ...]:
    """Filter to `ACTION_QUEUE` and sort by `(urgency DESC, formality DESC, sla_due_utc ASC, thread_id ASC)`."""
    far_future = datetime(9999, 12, 31, 23, 59, 59, tzinfo=timezone.utc)
    actionable = [c for c in candidates if c.ui_zone == UiZone.ACTION_QUEUE]
    actionable.sort(
        key=lambda c: (
            -_URGENCY_SORT_RANK[c.urgency_tier],
            -c.relationship_tier.formality_rank,
            _ensure_utc(c.sla_due_utc) if c.sla_due_utc is not None else far_future,
            c.thread_id,
        )
    )
    return tuple(actionable)


def evaluate_notification_pacing(
    now_utc: datetime,
    *,
    queued_cards: Sequence[QueuedNotificationCandidate] = (),
    in_active_meeting: bool = False,
    continuous_busy_until_utc: datetime | None = None,
    next_meeting_start_utc: datetime | None = None,
    next_meeting_participants: Sequence[str] = (),
    card_participants: Sequence[str] = (),
    sla_due_utc: datetime | None = None,
    urgency_tier: UrgencyTier | None = None,
    relationship_tier: RelationshipTier | None = None,
    sender_display_name: str = "",
    subject: str = "",
    in_quiet_hours: bool = False,
    quiet_window_local: tuple[int, int] | None = None,
    owner_tz: str = "Asia/Kolkata",
    in_focus_dnd: bool = False,
    on_vacation_dnd: bool = False,
    allow_vip_meeting_breakthrough: bool = False,
    allow_vip_vacation_breakthrough: bool = False,
    burst_count_in_window: int | None = None,
    burst_rollup_threshold: int = DEFAULT_BURST_ROLLUP_THRESHOLD,
    max_immediate_cards: int = MAX_IMMEDIATE_ACTION_CARDS,
) -> DeliveryPacingDecision:
    """`PROC-U01` full calendar-aware notification pacing, DND/VIP break-through & burst coalescer."""
    t_now = _ensure_utc(now_utc)
    ranked_cards = rank_action_queue_candidates(queued_cards)
    all_ids = tuple(c.thread_id for c in ranked_cards)

    # Derive effective top-priority urgency, relationship tier, SLA & participant set
    eff_urgency = (
        urgency_tier
        if urgency_tier is not None
        else (ranked_cards[0].urgency_tier if ranked_cards else UrgencyTier.NORMAL)
    )
    eff_rel_tier = (
        relationship_tier
        if relationship_tier is not None
        else (ranked_cards[0].relationship_tier if ranked_cards else RelationshipTier.CLIENT)
    )
    eff_sla = sla_due_utc
    if eff_sla is None:
        sla_candidates = [
            _ensure_utc(c.sla_due_utc) for c in ranked_cards if c.sla_due_utc is not None
        ]
        if sla_candidates:
            eff_sla = min(sla_candidates)

    combined_card_participants: set[str] = {
        _normalize_handle_pure(p) for p in card_participants if p.strip()
    }
    for card in ranked_cards:
        for handle in card.participant_handles:
            if handle.strip():
                combined_card_participants.add(_normalize_handle_pure(handle))

    # 1. Pre-Meeting 90s Dossier: 0 < (T_next_mtg - T_now) <= 10m with participant overlap
    if next_meeting_start_utc is not None:
        t_next = _ensure_utc(next_meeting_start_utc)
        delta_to_mtg = t_next - t_now
        if timedelta(0) < delta_to_mtg <= timedelta(minutes=PRE_MEETING_WINDOW_MINUTES):
            mtg_participants = {
                _normalize_handle_pure(p) for p in next_meeting_participants if p.strip()
            }
            overlap = combined_card_participants & mtg_participants
            if overlap:
                overlapping_ids = tuple(
                    c.thread_id
                    for c in ranked_cards
                    if {
                        _normalize_handle_pure(h)
                        for h in c.participant_handles
                        if h.strip()
                    }
                    & mtg_participants
                )
                released = overlapping_ids or all_ids[: max(1, max_immediate_cards)]
                held = tuple(cid for cid in all_ids if cid not in set(released))
                return DeliveryPacingDecision(
                    disposition=DeliveryDisposition.PRE_MEETING_DOSSIER,
                    released_card_ids=released,
                    held_card_ids=held,
                    coalesced_rollup_card_ids=(),
                    vocal_episode_kind=VocalEpisodeKind.PRE_MEETING_90S,
                    dossier_duration_seconds=PRE_MEETING_DOSSIER_SECONDS,
                    reason="PRE_MEETING_10M_PARTICIPANT_OVERLAP",
                )

    is_vip_or_official_critical = (
        eff_urgency == UrgencyTier.CRITICAL_CUTOFF
        and eff_rel_tier in {RelationshipTier.VIP, RelationshipTier.OFFICIAL}
    )
    if not is_vip_or_official_critical and ranked_cards:
        is_vip_or_official_critical = any(
            c.urgency_tier == UrgencyTier.CRITICAL_CUTOFF
            and c.relationship_tier in {RelationshipTier.VIP, RelationshipTier.OFFICIAL}
            for c in ranked_cards
        )

    # 2. Active Meeting Gate & Marathon SLA Preemption (`STEP_05A` § 1.1 bullet 2)
    if in_active_meeting:
        if eff_sla is not None:
            t_sla = _ensure_utc(eff_sla)
            if (t_sla - t_now) <= timedelta(minutes=MARATHON_SLA_PREEMPT_MINUTES):
                if continuous_busy_until_utc is not None and _ensure_utc(
                    continuous_busy_until_utc
                ) >= t_sla - timedelta(minutes=MARATHON_BUSY_BUFFER_MINUTES):
                    top_id = (ranked_cards[0].thread_id,) if ranked_cards else ()
                    held = tuple(cid for cid in all_ids if cid not in set(top_id))
                    return DeliveryPacingDecision(
                        disposition=DeliveryDisposition.IMMEDIATE_MASKED_PREEMPT,
                        released_card_ids=top_id,
                        held_card_ids=held,
                        coalesced_rollup_card_ids=(),
                        masked_push_payload=mask_preempt_push_payload(
                            sender_display_name=sender_display_name,
                            subject=subject,
                            urgency_tier=eff_urgency,
                        ),
                        reason="MARATHON_MEETING_SLA_PREEMPT_MASKED",
                    )

        if allow_vip_meeting_breakthrough and is_vip_or_official_critical:
            crit_ids = tuple(
                c.thread_id
                for c in ranked_cards
                if c.urgency_tier == UrgencyTier.CRITICAL_CUTOFF
                and c.relationship_tier in {RelationshipTier.VIP, RelationshipTier.OFFICIAL}
            )
            released = crit_ids[:1] if crit_ids else all_ids[:1]
            held = tuple(cid for cid in all_ids if cid not in set(released))
            return DeliveryPacingDecision(
                disposition=DeliveryDisposition.IMMEDIATE_CRITICAL,
                released_card_ids=released,
                held_card_ids=held,
                coalesced_rollup_card_ids=(),
                vip_breakthrough_applied=True,
                reason="VIP_CRITICAL_MEETING_BREAKTHROUGH",
            )

        return DeliveryPacingDecision(
            disposition=DeliveryDisposition.HOLD_FOR_GAP_DIGEST,
            released_card_ids=(),
            held_card_ids=all_ids,
            coalesced_rollup_card_ids=(),
            suppressed_by_dnd=True,
            reason="ACTIVE_MEETING_HOLD_FOR_GAP",
        )

    # 3. Quiet-Hours / Focus / Vacation DND Gate vs VIP `IMMEDIATE_CRITICAL` Break-Through
    computed_quiet = in_quiet_hours
    if not computed_quiet and quiet_window_local is not None:
        computed_quiet = is_local_quiet_hours(
            t_now,
            owner_tz=owner_tz,
            quiet_start_hour=quiet_window_local[0],
            quiet_end_hour=quiet_window_local[1],
        )

    if computed_quiet or in_focus_dnd or on_vacation_dnd:
        can_break_through = False
        if is_vip_or_official_critical:
            if on_vacation_dnd:
                can_break_through = (
                    eff_rel_tier == RelationshipTier.OFFICIAL or allow_vip_vacation_breakthrough
                )
            else:
                can_break_through = True

        if can_break_through:
            crit_ids = tuple(
                c.thread_id
                for c in ranked_cards
                if c.urgency_tier == UrgencyTier.CRITICAL_CUTOFF
                and c.relationship_tier in {RelationshipTier.VIP, RelationshipTier.OFFICIAL}
            )
            released = crit_ids[:1] if crit_ids else all_ids[:1]
            held = tuple(cid for cid in all_ids if cid not in set(released))
            return DeliveryPacingDecision(
                disposition=DeliveryDisposition.IMMEDIATE_CRITICAL,
                released_card_ids=released,
                held_card_ids=held,
                coalesced_rollup_card_ids=(),
                vip_breakthrough_applied=True,
                reason="VIP_CRITICAL_DND_BREAKTHROUGH",
            )

        return DeliveryPacingDecision(
            disposition=DeliveryDisposition.HOLD_FOR_GAP_DIGEST,
            released_card_ids=(),
            held_card_ids=all_ids,
            coalesced_rollup_card_ids=(),
            suppressed_by_dnd=True,
            reason="DND_OR_QUIET_HOURS_SUPPRESSED",
        )

    # 4. Burst Coalescing (`HIGH_DELTA_ROLLUP`) when burst/queue exceeds threshold
    effective_burst = (
        burst_count_in_window if burst_count_in_window is not None else len(ranked_cards)
    )
    if burst_rollup_threshold > 0 and effective_burst >= burst_rollup_threshold:
        cap = max(1, min(MAX_IMMEDIATE_ACTION_CARDS, max_immediate_cards))
        top_preview = all_ids[:cap]
        return DeliveryPacingDecision(
            disposition=DeliveryDisposition.HIGH_DELTA_ROLLUP,
            released_card_ids=top_preview,
            held_card_ids=all_ids[cap:],
            coalesced_rollup_card_ids=all_ids,
            reason=f"BURST_COALESCED_COUNT_{effective_burst}",
        )

    # 5. Outside meeting & DND: release top k <= 3 queued ACTION_QUEUE cards (`IMMEDIATE_FULL`)
    cap_k = max(0, min(MAX_IMMEDIATE_ACTION_CARDS, max_immediate_cards))
    released_full = all_ids[:cap_k]
    held_full = all_ids[cap_k:]
    return DeliveryPacingDecision(
        disposition=DeliveryDisposition.IMMEDIATE_FULL,
        released_card_ids=released_full,
        held_card_ids=held_full,
        coalesced_rollup_card_ids=(),
        reason="IMMEDIATE_TOP_K_RELEASE",
    )


def compute_delivery_disposition(
    now_utc: datetime,
    *,
    queued_cards: Sequence[QueuedNotificationCandidate] = (),
    in_active_meeting: bool = False,
    continuous_busy_until_utc: datetime | None = None,
    next_meeting_start_utc: datetime | None = None,
    next_meeting_participants: Sequence[str] = (),
    card_participants: Sequence[str] = (),
    sla_due_utc: datetime | None = None,
    urgency_tier: UrgencyTier | None = None,
    relationship_tier: RelationshipTier | None = None,
    in_quiet_hours: bool = False,
    quiet_window_local: tuple[int, int] | None = None,
    owner_tz: str = "Asia/Kolkata",
    in_focus_dnd: bool = False,
    on_vacation_dnd: bool = False,
    allow_vip_meeting_breakthrough: bool = False,
    allow_vip_vacation_breakthrough: bool = False,
    burst_count_in_window: int | None = None,
    burst_rollup_threshold: int = DEFAULT_BURST_ROLLUP_THRESHOLD,
    max_immediate_cards: int = MAX_IMMEDIATE_ACTION_CARDS,
) -> DeliveryDispositionLiteral:
    """`STEP_05A` § 1.1 `compute_delivery_disposition` returning canonical disposition literal."""
    decision = evaluate_notification_pacing(
        now_utc,
        queued_cards=queued_cards,
        in_active_meeting=in_active_meeting,
        continuous_busy_until_utc=continuous_busy_until_utc,
        next_meeting_start_utc=next_meeting_start_utc,
        next_meeting_participants=next_meeting_participants,
        card_participants=card_participants,
        sla_due_utc=sla_due_utc,
        urgency_tier=urgency_tier,
        relationship_tier=relationship_tier,
        in_quiet_hours=in_quiet_hours,
        quiet_window_local=quiet_window_local,
        owner_tz=owner_tz,
        in_focus_dnd=in_focus_dnd,
        on_vacation_dnd=on_vacation_dnd,
        allow_vip_meeting_breakthrough=allow_vip_meeting_breakthrough,
        allow_vip_vacation_breakthrough=allow_vip_vacation_breakthrough,
        burst_count_in_window=burst_count_in_window,
        burst_rollup_threshold=burst_rollup_threshold,
        max_immediate_cards=max_immediate_cards,
    )
    return decision.disposition


# ============================================================================
# 2. Complexity Circuit-Breaker (`STEP_05A` § 1.2 `evaluate_complexity_mode`)
# ============================================================================


def evaluate_complexity_circuit_breaker(
    *,
    attachments: Sequence[AttachmentMetaDto] = (),
    is_password_protected: bool = False,
    ocr_confidence: float = 1.0,
    arithmetic_verified: bool = True,
    alignment_confidence: float = 1.0,
    table_row_count: int = 0,
    contradiction_count: int = 0,
    has_amount_mismatch_hold: bool = False,
    prefer_laptop_handoff: bool = False,
    candidate_desktop_slot_utc: datetime | None = None,
) -> ComplexityEvaluationResult:
    """Evaluate `PROC-U01` attachment math/OCR & high-delta complexity circuit-breaker."""
    reasons: list[str] = []

    pw_protected = is_password_protected or any(a.is_password_protected for a in attachments)
    min_ocr = min([ocr_confidence, *(a.ocr_confidence for a in attachments)])
    all_arith_ok = arithmetic_verified and all(a.arithmetic_verified for a in attachments)
    min_align = min([alignment_confidence, *(a.alignment_confidence for a in attachments)])
    max_rows = max([table_row_count, *(a.table_row_count for a in attachments)])

    if pw_protected:
        reasons.append("PASSWORD_PROTECTED_PDF")
    if min_ocr < OcrMinConfidence:
        reasons.append(f"LOW_OCR_CONFIDENCE:{min_ocr:.3f}")
    if not all_arith_ok:
        reasons.append("ARITHMETIC_MISMATCH")
    if min_align < InvoiceAlignMinConfidence:
        reasons.append(f"LOW_ALIGNMENT_CONFIDENCE:{min_align:.3f}")
    if has_amount_mismatch_hold:
        reasons.append("STAFF_CHASE_AMOUNT_MISMATCH_HOLD")

    if reasons:
        return ComplexityEvaluationResult(
            complexity_mode=ComplexityMode.VISUAL_CROP_REVIEW_REQUIRED,
            allow_one_tap_approve=False,
            requires_laptop_handoff=False,
            handoff_mode=None,
            desktop_staged_slot_utc=(
                _ensure_utc(candidate_desktop_slot_utc)
                if candidate_desktop_slot_utc is not None
                else None
            ),
            reasons=tuple(reasons),
        )

    high_delta_reasons: list[str] = []
    if max_rows > MAX_MOBILE_TABLE_ROWS:
        high_delta_reasons.append(f"TABLE_ROW_COUNT_EXCEEDED:{max_rows}")
    if contradiction_count >= MIN_HIGH_DELTA_CONTRADICTIONS:
        high_delta_reasons.append(f"CONTRADICTION_COUNT_EXCEEDED:{contradiction_count}")

    if high_delta_reasons:
        slot_utc = (
            _ensure_utc(candidate_desktop_slot_utc)
            if candidate_desktop_slot_utc is not None
            else None
        )
        primary_mode = (
            ComplexityMode.LAPTOP_HANDOFF_REQUIRED
            if prefer_laptop_handoff
            else ComplexityMode.HIGH_DELTA_ROLLUP
        )
        return ComplexityEvaluationResult(
            complexity_mode=primary_mode,
            allow_one_tap_approve=False,
            requires_laptop_handoff=True,
            handoff_mode=ComplexityMode.LAPTOP_HANDOFF_REQUIRED,
            desktop_staged_slot_utc=slot_utc,
            reasons=tuple(high_delta_reasons),
        )

    if prefer_laptop_handoff:
        return ComplexityEvaluationResult(
            complexity_mode=ComplexityMode.LAPTOP_HANDOFF_REQUIRED,
            allow_one_tap_approve=False,
            requires_laptop_handoff=True,
            handoff_mode=ComplexityMode.LAPTOP_HANDOFF_REQUIRED,
            desktop_staged_slot_utc=(
                _ensure_utc(candidate_desktop_slot_utc)
                if candidate_desktop_slot_utc is not None
                else None
            ),
            reasons=("EXPLICIT_LAPTOP_HANDOFF",),
        )

    return ComplexityEvaluationResult(
        complexity_mode=ComplexityMode.MOBILE_1TAP_SAFE,
        allow_one_tap_approve=True,
        requires_laptop_handoff=False,
        handoff_mode=None,
        desktop_staged_slot_utc=None,
        reasons=(),
    )


def evaluate_complexity_mode(
    *,
    attachments: Sequence[AttachmentMetaDto] = (),
    is_password_protected: bool = False,
    ocr_confidence: float = 1.0,
    arithmetic_verified: bool = True,
    alignment_confidence: float = 1.0,
    table_row_count: int = 0,
    contradiction_count: int = 0,
    has_amount_mismatch_hold: bool = False,
    prefer_laptop_handoff: bool = False,
) -> tuple[ComplexityMode, bool]:
    """`STEP_05A` § 1.2 `evaluate_complexity_mode` returning `(ComplexityMode, allow_one_tap_approve)`."""
    res = evaluate_complexity_circuit_breaker(
        attachments=attachments,
        is_password_protected=is_password_protected,
        ocr_confidence=ocr_confidence,
        arithmetic_verified=arithmetic_verified,
        alignment_confidence=alignment_confidence,
        table_row_count=table_row_count,
        contradiction_count=contradiction_count,
        has_amount_mismatch_hold=has_amount_mismatch_hold,
        prefer_laptop_handoff=prefer_laptop_handoff,
    )
    return res.complexity_mode, res.allow_one_tap_approve


# ============================================================================
# 3. Pure Outbound Channel Delivery Selector
# ============================================================================


def select_delivery_channel(
    *,
    disposition: DeliveryDispositionLiteral,
    complexity_mode: ComplexityMode = ComplexityMode.MOBILE_1TAP_SAFE,
    now_utc: datetime,
    last_wa_inbound_utc: datetime | None = None,
    wa_opted_in: bool = True,
    owner_phone_e164: str | None = None,
    in_commute_eyes_free: bool = False,
) -> ChannelDeliverySelection:
    """Select optimal surface channel (`VOCAL_BRIEF`, `WHATSAPP_*`, `MOBILE_PUSH_RESQ_LINK`, `DESKTOP_DEFERRED`)."""
    t_now = _ensure_utc(now_utc)
    within_wa_24h = False
    if last_wa_inbound_utc is not None:
        delta = t_now - _ensure_utc(last_wa_inbound_utc)
        within_wa_24h = timedelta(0) <= delta < timedelta(hours=WA_SESSION_WINDOW_HOURS)

    if disposition == DeliveryDisposition.HOLD_FOR_GAP_DIGEST:
        return ChannelDeliverySelection(
            channel=DeliveryChannelTarget.SUPPRESSED_HOLD,
            within_wa_24h_window=within_wa_24h,
            use_rollup_digest_card=False,
            reason="HELD_FOR_GAP_DIGEST",
        )

    if disposition == DeliveryDisposition.PRE_MEETING_DOSSIER or in_commute_eyes_free:
        return ChannelDeliverySelection(
            channel=DeliveryChannelTarget.VOCAL_BRIEF,
            within_wa_24h_window=within_wa_24h,
            use_rollup_digest_card=disposition == DeliveryDisposition.HIGH_DELTA_ROLLUP,
            reason="EYES_FREE_OR_PRE_MEETING_VOCAL",
        )

    if complexity_mode == ComplexityMode.LAPTOP_HANDOFF_REQUIRED:
        return ChannelDeliverySelection(
            channel=DeliveryChannelTarget.DESKTOP_DEFERRED,
            within_wa_24h_window=within_wa_24h,
            use_rollup_digest_card=True,
            reason="LAPTOP_HANDOFF_STAGED_SLOT",
        )

    is_rollup = (
        disposition == DeliveryDisposition.HIGH_DELTA_ROLLUP
        or complexity_mode == ComplexityMode.HIGH_DELTA_ROLLUP
    )

    if wa_opted_in and owner_phone_e164 and owner_phone_e164.strip():
        if within_wa_24h:
            return ChannelDeliverySelection(
                channel=DeliveryChannelTarget.WHATSAPP_INTERACTIVE,
                within_wa_24h_window=True,
                use_rollup_digest_card=is_rollup,
                reason="WA_ACTIVE_24H_SESSION",
            )
        return ChannelDeliverySelection(
            channel=DeliveryChannelTarget.WHATSAPP_UTILITY_TEMPLATE,
            within_wa_24h_window=False,
            use_rollup_digest_card=is_rollup,
            reason="WA_OUTSIDE_24H_UTILITY_TEMPLATE",
        )

    return ChannelDeliverySelection(
        channel=DeliveryChannelTarget.MOBILE_PUSH_RESQ_LINK,
        within_wa_24h_window=within_wa_24h,
        use_rollup_digest_card=is_rollup,
        reason="MOBILE_RESQ_MAGIC_LINK",
    )


proc_u01_compute_delivery_disposition = compute_delivery_disposition
proc_u01_evaluate_complexity_mode = evaluate_complexity_mode

__all__ = [
    "PRE_MEETING_WINDOW_MINUTES",
    "PRE_MEETING_DOSSIER_SECONDS",
    "MARATHON_SLA_PREEMPT_MINUTES",
    "MARATHON_BUSY_BUFFER_MINUTES",
    "MAX_IMMEDIATE_ACTION_CARDS",
    "DEFAULT_BURST_ROLLUP_THRESHOLD",
    "MAX_MOBILE_TABLE_ROWS",
    "MIN_HIGH_DELTA_CONTRADICTIONS",
    "WA_SESSION_WINDOW_HOURS",
    "DeliveryDispositionLiteral",
    "DeliveryDisposition",
    "DeliveryChannelLiteral",
    "DeliveryChannelTarget",
    "QueuedNotificationCandidate",
    "MaskedPushPayload",
    "DeliveryPacingDecision",
    "ComplexityEvaluationResult",
    "ChannelDeliverySelection",
    "is_local_quiet_hours",
    "mask_preempt_push_payload",
    "rank_action_queue_candidates",
    "evaluate_notification_pacing",
    "compute_delivery_disposition",
    "evaluate_complexity_circuit_breaker",
    "evaluate_complexity_mode",
    "select_delivery_channel",
    "proc_u01_compute_delivery_disposition",
    "proc_u01_evaluate_complexity_mode",
]
