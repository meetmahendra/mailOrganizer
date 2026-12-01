# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Relational occasion, festival, milestone & 30-day crisis-suppression engine (`STEP_04B` § 4 `PROC-D04`).

Includes `RelationshipTier.formality_rank` posture matching, DPDP/personal consent gating
(`0` rows persisted if declined on `HEALTH_FAMILY | CRITICAL_HEALTH | BEREAVEMENT`),
`CrisisSuppressionDays = 30` celebratory suppression, and `INTERNAL_EMAIL` `O1` reference-ID
subject preservation parity.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import re
from typing import Final

from mail_organizer_v1.contracts import (
    CrisisSuppressionDays,
    DekScope,
    DraftDispatchMode,
    DraftMode,
    FestivalRecord,
    OccasionKind,
    RelationshipTier,
)
from mail_organizer_v1.domain.gap_one_tap_chase import (
    extract_subject_reference_ids,
    format_internal_email_o1_subject,
    sanitize_subject_preserving_ref_ids,
)

SENSITIVE_PERSONAL_OCCASIONS: Final[frozenset[OccasionKind]] = frozenset(
    {
        OccasionKind.HEALTH_FAMILY,
        OccasionKind.CRITICAL_HEALTH,
        OccasionKind.BEREAVEMENT,
    }
)

CELEBRATORY_OCCASIONS: Final[frozenset[OccasionKind]] = frozenset(
    {
        OccasionKind.BIRTHDAY,
        OccasionKind.WORK_ANNIVERSARY,
        OccasionKind.WEDDING,
        OccasionKind.NEW_CHILD,
        OccasionKind.FESTIVAL,
    }
)

FORMALITY_POSTURE_BY_RANK: Final[dict[int, str]] = {
    5: "STRICT_FORMAL_PROTOCOL",
    4: "EXECUTIVE_WARM_FORMAL",
    3: "PROFESSIONAL_WARM",
    2: "CORDIAL_CONCISE",
    1: "WARM_COLLEAGUE",
    0: "SUPPRESSED_UNSCREENED",
}

_OCCASION_PATTERNS: Final[tuple[tuple[OccasionKind, re.Pattern[str]], ...]] = (
    (
        OccasionKind.BEREAVEMENT,
        re.compile(
            r"\b(?:passed\s+away|bereavement|condolences?|funeral|demise|loss\s+of\s+(?:his|her|my|your|their)\s+\w+)\b",
            re.IGNORECASE,
        ),
    ),
    (
        OccasionKind.CRITICAL_HEALTH,
        re.compile(
            r"\b(?:icu|hospitali[sz]ed|emergency\s+surgery|critical\s+condition|medical\s+emergency|heart\s+attack)\b",
            re.IGNORECASE,
        ),
    ),
    (
        OccasionKind.HEALTH_FAMILY,
        re.compile(
            r"\b(?:recovering\s+from\s+surgery|medical\s+leave|sick\s+leave|family\s+health|unwell\s+at\s+home)\b",
            re.IGNORECASE,
        ),
    ),
    (
        OccasionKind.NEW_CHILD,
        re.compile(
            r"\b(?:newborn|baby\s+(?:boy|girl)|parental\s+leave|maternity\s+leave|paternity\s+leave|welcomed\s+a\s+(?:baby|child|son|daughter))\b",
            re.IGNORECASE,
        ),
    ),
    (
        OccasionKind.WEDDING,
        re.compile(
            r"\b(?:getting\s+married|wedding|marriage\s+ceremony|tying\s+the\s+knot|engaged\s+to\s+be\s+married)\b",
            re.IGNORECASE,
        ),
    ),
    (
        OccasionKind.WORK_ANNIVERSARY,
        re.compile(
            r"\b(?:work\s+anniversary|years?\s+at\s+\w+|promoted\s+to|congratulations\s+on\s+(?:your|the)\s+promotion|milestone\s+anniversary)\b",
            re.IGNORECASE,
        ),
    ),
    (
        OccasionKind.BIRTHDAY,
        re.compile(
            r"\b(?:happy\s+birthday|birthday\s+today|turning\s+\d{2}\s+today)\b",
            re.IGNORECASE,
        ),
    ),
)


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Occasion timestamps must be timezone-aware.")
    return dt.astimezone(timezone.utc)


def resolve_formality_posture(tier: RelationshipTier) -> tuple[int, str]:
    """Map `RelationshipTier.formality_rank` (`5..0`) to canonical tone posture."""
    rank = tier.formality_rank
    return rank, FORMALITY_POSTURE_BY_RANK.get(rank, "SUPPRESSED_UNSCREENED")


def is_within_crisis_suppression_window(
    now_utc: datetime,
    last_crisis_at_utc: datetime | None,
    *,
    suppression_days: int = CrisisSuppressionDays,
) -> bool:
    """Return True if `last_crisis_at_utc` occurred within the preceding `30` days (`CrisisSuppressionDays`)."""
    if last_crisis_at_utc is None:
        return False
    t_now = _ensure_utc(now_utc)
    t_crisis = _ensure_utc(last_crisis_at_utc)
    delta = t_now - t_crisis
    return timedelta(0) <= delta <= timedelta(days=suppression_days)


def detect_occasions_in_text(
    text: str,
    *,
    now_utc: datetime,
    festivals: Sequence[FestivalRecord] = (),
    contact_region_code: str = "ALL",
) -> tuple[OccasionKind, ...]:
    """Detect relational milestones, empathetic health/bereavement cues & calendar festivals."""
    t_now = _ensure_utc(now_utc)
    cleaned = text or ""
    detected: list[OccasionKind] = []

    for kind, pattern in _OCCASION_PATTERNS:
        if pattern.search(cleaned) is not None and kind not in detected:
            detected.append(kind)

    today = t_now.date()
    for fest in festivals:
        region_ok = fest.region_code in {"ALL", contact_region_code}
        if region_ok and (
            fest.cal_date == today
            or (fest.occasion_name and fest.occasion_name.casefold() in cleaned.casefold())
        ):
            if OccasionKind.FESTIVAL not in detected:
                detected.append(OccasionKind.FESTIVAL)
            break

    return tuple(detected)


@dataclass(frozen=True, slots=True)
class OccasionCandidateInput:
    """Input signal for `PROC-D04` relational occasion & crisis-suppression policy."""

    contact_id: str
    occasion_kind: OccasionKind
    relationship_tier: RelationshipTier
    now_utc: datetime
    consent_confirmed: bool = False
    has_active_crisis_or_dispute: bool = False
    last_crisis_at_utc: datetime | None = None
    last_wished_year: int | None = None
    festival_record: FestivalRecord | None = None
    contact_region_code: str = "ALL"
    parent_subject: str = ""
    forbidden_terms_stripped: tuple[str, ...] = ()
    is_internal_email_o1_check: bool = False


@dataclass(frozen=True, slots=True)
class OccasionPolicyDecision:
    """Deterministic privacy, persistence, crisis-suppression & tone decision for an occasion."""

    contact_id: str
    occasion_kind: OccasionKind
    is_sensitive_personal: bool
    persist_allowed: bool
    persisted_rows_budget: int
    dek_scope: DekScope
    private_1to1_only: bool
    allow_reply_all: bool
    suppressed: bool
    suppression_reason: str | None
    creates_30d_crisis_suppression: bool
    crisis_suppression_until_utc: datetime | None
    formality_rank: int
    tone_posture: str
    draft_mode: DraftMode
    dispatch_mode: DraftDispatchMode
    formatted_subject: str | None


def evaluate_occasion_policy(inp: OccasionCandidateInput) -> OccasionPolicyDecision:
    """Evaluate `PROC-D04` occasion privacy, 30-day crisis suppression, and formality matching."""
    t_now = _ensure_utc(inp.now_utc)
    rank, base_posture = resolve_formality_posture(inp.relationship_tier)

    # Preserve reference IDs on outbound subjects (including INTERNAL_EMAIL O1 parity)
    formatted_subj: str | None = None
    if inp.is_internal_email_o1_check:
        formatted_subj = format_internal_email_o1_subject(
            inp.parent_subject,
            forbidden_terms_stripped=inp.forbidden_terms_stripped,
        )
    elif inp.parent_subject.strip():
        sanitized = sanitize_subject_preserving_ref_ids(
            inp.parent_subject,
            forbidden_terms_stripped=inp.forbidden_terms_stripped,
        )
        formatted_subj = f"Re: {sanitized}"

    # Branch 1: HEALTH_FAMILY | CRITICAL_HEALTH | BEREAVEMENT
    if inp.occasion_kind in SENSITIVE_PERSONAL_OCCASIONS:
        suppression_until = t_now + timedelta(days=CrisisSuppressionDays)
        if not inp.consent_confirmed:
            # 0 rows persisted when explicit consent is declined/unconfirmed
            return OccasionPolicyDecision(
                contact_id=inp.contact_id,
                occasion_kind=inp.occasion_kind,
                is_sensitive_personal=True,
                persist_allowed=False,
                persisted_rows_budget=0,
                dek_scope=DekScope.PERSONAL,
                private_1to1_only=True,
                allow_reply_all=False,
                suppressed=False if rank > 0 else True,
                suppression_reason=None if rank > 0 else "UNSCREENED_OR_BULK_TIER",
                creates_30d_crisis_suppression=True,
                crisis_suppression_until_utc=suppression_until,
                formality_rank=rank,
                tone_posture="EMPATHETIC_PRIVATE_1TO1" if rank > 0 else base_posture,
                draft_mode=DraftMode.OCCASION_PERSONAL_NOTE,
                dispatch_mode=DraftDispatchMode.STAGE_NATIVE_DRAFT,
                formatted_subject=formatted_subj,
            )

        return OccasionPolicyDecision(
            contact_id=inp.contact_id,
            occasion_kind=inp.occasion_kind,
            is_sensitive_personal=True,
            persist_allowed=rank > 0,
            persisted_rows_budget=1 if rank > 0 else 0,
            dek_scope=DekScope.PERSONAL,
            private_1to1_only=True,
            allow_reply_all=False,
            suppressed=rank == 0,
            suppression_reason="UNSCREENED_OR_BULK_TIER" if rank == 0 else None,
            creates_30d_crisis_suppression=True,
            crisis_suppression_until_utc=suppression_until,
            formality_rank=rank,
            tone_posture="EMPATHETIC_PRIVATE_1TO1" if rank > 0 else base_posture,
            draft_mode=DraftMode.OCCASION_PERSONAL_NOTE,
            dispatch_mode=DraftDispatchMode.STAGE_NATIVE_DRAFT,
            formatted_subject=formatted_subj,
        )

    # Branch 2: Celebratory / Milestone / Festival Occasions
    suppressed = False
    reason: str | None = None

    if rank == 0:
        suppressed = True
        reason = "UNSCREENED_OR_BULK_TIER"
    elif inp.last_wished_year is not None and inp.last_wished_year == t_now.year:
        suppressed = True
        reason = "ALREADY_WISHED_THIS_YEAR"
    elif inp.has_active_crisis_or_dispute:
        suppressed = True
        reason = "ACTIVE_CRISIS_OR_DISPUTE_SUPPRESSION"
    elif is_within_crisis_suppression_window(t_now, inp.last_crisis_at_utc):
        suppressed = True
        reason = "WITHIN_30D_CRISIS_SUPPRESSION_WINDOW"
    elif inp.occasion_kind == OccasionKind.FESTIVAL and inp.festival_record is not None:
        if not inp.festival_record.enable_festival_wish:
            suppressed = True
            reason = "FESTIVAL_WISH_DISABLED"
        elif inp.festival_record.region_code not in {"ALL", inp.contact_region_code}:
            suppressed = True
            reason = "FESTIVAL_REGION_MISMATCH"

    dispatch = (
        DraftDispatchMode.STAGE_NATIVE_DRAFT
        if rank >= RelationshipTier.VIP.formality_rank
        else DraftDispatchMode.SEND_30S_UNDO
    )
    dek = (
        DekScope.PERSONAL
        if inp.occasion_kind in {OccasionKind.WEDDING, OccasionKind.NEW_CHILD}
        else DekScope.WORK
    )

    return OccasionPolicyDecision(
        contact_id=inp.contact_id,
        occasion_kind=inp.occasion_kind,
        is_sensitive_personal=False,
        persist_allowed=rank > 0,
        persisted_rows_budget=1 if rank > 0 else 0,
        dek_scope=dek,
        private_1to1_only=True,
        allow_reply_all=False,
        suppressed=suppressed,
        suppression_reason=reason,
        creates_30d_crisis_suppression=False,
        crisis_suppression_until_utc=None,
        formality_rank=rank,
        tone_posture=base_posture,
        draft_mode=DraftMode.OCCASION_PERSONAL_NOTE,
        dispatch_mode=dispatch,
        formatted_subject=formatted_subj,
    )


proc_d04_evaluate_occasion = evaluate_occasion_policy


__all__ = [
    "SENSITIVE_PERSONAL_OCCASIONS",
    "CELEBRATORY_OCCASIONS",
    "FORMALITY_POSTURE_BY_RANK",
    "OccasionCandidateInput",
    "OccasionPolicyDecision",
    "resolve_formality_posture",
    "is_within_crisis_suppression_window",
    "detect_occasions_in_text",
    "evaluate_occasion_policy",
    "proc_d04_evaluate_occasion",
    "extract_subject_reference_ids",
    "sanitize_subject_preserving_ref_ids",
    "format_internal_email_o1_subject",
]
