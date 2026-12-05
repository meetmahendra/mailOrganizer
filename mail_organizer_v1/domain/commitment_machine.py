# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""14-state `CommitmentStatus` automaton, `<= 9w` cap & counterparty `>= 17:00` chaser (`STEP_04B` § 5 `PROC-D06`).

100% pure deterministic functions & in-memory timezone math (zero I/O, zero disk tzdata, zero `datetime.now()`).
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone, tzinfo
import re
from typing import Final, Literal

from mail_organizer_v1.contracts import (
    CommitmentDirection,
    CommitmentDto,
    CommitmentStatus,
    DeadlineType,
    DefaultBusinessCutoffHour,
    FestivalRecord,
    MaxCommitmentTitleWords,
    Polarity,
    ResolutionChannelTag,
    RevocationChecklistItem,
    UrgencyTier,
)

CommitmentSlaPosture = Literal[
    "CANDIDATE",
    "PAUSED",
    "ON_TRACK",
    "AT_RISK",
    "OVERDUE",
    "CLOSED",
]

PAUSED_COMMITMENT_STATUSES: Final[frozenset[CommitmentStatus]] = frozenset(
    {
        CommitmentStatus.TRIGGER_CONDITION_PENDING,
        CommitmentStatus.BLOCKED_BY_ME,
        CommitmentStatus.BLOCKED_BY_THEM,
        CommitmentStatus.PENDING_REVOCATION_CONFIRM,
    }
)

TERMINAL_COMMITMENT_STATUSES: Final[frozenset[CommitmentStatus]] = frozenset(
    {
        CommitmentStatus.FULFILLED,
        CommitmentStatus.SUPERSEDED,
        CommitmentStatus.CANCELLED,
        CommitmentStatus.CLOSED_OFFLINE,
    }
)

CANDIDATE_COMMITMENT_STATUSES: Final[frozenset[CommitmentStatus]] = frozenset(
    {
        CommitmentStatus.PENDING_BOOT_CONFIRM,
        CommitmentStatus.PENDING_CONTACT_DISAMBIGUATION,
    }
)

ALLOWED_COMMITMENT_TRANSITIONS: Final[dict[CommitmentStatus, frozenset[CommitmentStatus]]] = {
    CommitmentStatus.PENDING_BOOT_CONFIRM: frozenset(
        {
            CommitmentStatus.REQUESTED,
            CommitmentStatus.COMMITTED,
            CommitmentStatus.TRIGGER_CONDITION_PENDING,
            CommitmentStatus.CANCELLED,
            CommitmentStatus.CLOSED_OFFLINE,
        }
    ),
    CommitmentStatus.PENDING_CONTACT_DISAMBIGUATION: frozenset(
        {
            CommitmentStatus.REQUESTED,
            CommitmentStatus.COMMITTED,
            CommitmentStatus.TRIGGER_CONDITION_PENDING,
            CommitmentStatus.CANCELLED,
            CommitmentStatus.CLOSED_OFFLINE,
        }
    ),
    CommitmentStatus.REQUESTED: frozenset(
        {
            CommitmentStatus.COMMITTED,
            CommitmentStatus.TRIGGER_CONDITION_PENDING,
            CommitmentStatus.BLOCKED_BY_ME,
            CommitmentStatus.BLOCKED_BY_THEM,
            CommitmentStatus.PENDING_REVOCATION_CONFIRM,
            CommitmentStatus.FULFILLED,
            CommitmentStatus.SUPERSEDED,
            CommitmentStatus.CANCELLED,
            CommitmentStatus.CLOSED_OFFLINE,
        }
    ),
    CommitmentStatus.TRIGGER_CONDITION_PENDING: frozenset(
        {
            CommitmentStatus.COMMITTED,
            CommitmentStatus.BLOCKED_BY_ME,
            CommitmentStatus.BLOCKED_BY_THEM,
            CommitmentStatus.PENDING_REVOCATION_CONFIRM,
            CommitmentStatus.SUPERSEDED,
            CommitmentStatus.CANCELLED,
            CommitmentStatus.CLOSED_OFFLINE,
        }
    ),
    CommitmentStatus.COMMITTED: frozenset(
        {
            CommitmentStatus.PARTIAL_OPEN,
            CommitmentStatus.TRIGGER_CONDITION_PENDING,
            CommitmentStatus.BLOCKED_BY_ME,
            CommitmentStatus.BLOCKED_BY_THEM,
            CommitmentStatus.PENDING_REVOCATION_CONFIRM,
            CommitmentStatus.FULFILLED,
            CommitmentStatus.SUPERSEDED,
            CommitmentStatus.CANCELLED,
            CommitmentStatus.CLOSED_OFFLINE,
        }
    ),
    CommitmentStatus.PARTIAL_OPEN: frozenset(
        {
            CommitmentStatus.COMMITTED,
            CommitmentStatus.BLOCKED_BY_ME,
            CommitmentStatus.BLOCKED_BY_THEM,
            CommitmentStatus.DEFECT_REJECTED_REOPENED,
            CommitmentStatus.PENDING_REVOCATION_CONFIRM,
            CommitmentStatus.FULFILLED,
            CommitmentStatus.SUPERSEDED,
            CommitmentStatus.CANCELLED,
            CommitmentStatus.CLOSED_OFFLINE,
        }
    ),
    CommitmentStatus.BLOCKED_BY_ME: frozenset(
        {
            CommitmentStatus.COMMITTED,
            CommitmentStatus.PARTIAL_OPEN,
            CommitmentStatus.PENDING_REVOCATION_CONFIRM,
            CommitmentStatus.FULFILLED,
            CommitmentStatus.SUPERSEDED,
            CommitmentStatus.CANCELLED,
            CommitmentStatus.CLOSED_OFFLINE,
        }
    ),
    CommitmentStatus.BLOCKED_BY_THEM: frozenset(
        {
            CommitmentStatus.COMMITTED,
            CommitmentStatus.PARTIAL_OPEN,
            CommitmentStatus.PENDING_REVOCATION_CONFIRM,
            CommitmentStatus.FULFILLED,
            CommitmentStatus.SUPERSEDED,
            CommitmentStatus.CANCELLED,
            CommitmentStatus.CLOSED_OFFLINE,
        }
    ),
    CommitmentStatus.DEFECT_REJECTED_REOPENED: frozenset(
        {
            CommitmentStatus.COMMITTED,
            CommitmentStatus.PARTIAL_OPEN,
            CommitmentStatus.BLOCKED_BY_ME,
            CommitmentStatus.BLOCKED_BY_THEM,
            CommitmentStatus.PENDING_REVOCATION_CONFIRM,
            CommitmentStatus.FULFILLED,
            CommitmentStatus.SUPERSEDED,
            CommitmentStatus.CANCELLED,
            CommitmentStatus.CLOSED_OFFLINE,
        }
    ),
    CommitmentStatus.PENDING_REVOCATION_CONFIRM: frozenset(
        {
            CommitmentStatus.COMMITTED,
            CommitmentStatus.PARTIAL_OPEN,
            CommitmentStatus.CANCELLED,
            CommitmentStatus.SUPERSEDED,
            CommitmentStatus.CLOSED_OFFLINE,
        }
    ),
    CommitmentStatus.FULFILLED: frozenset(
        {
            CommitmentStatus.DEFECT_REJECTED_REOPENED,
        }
    ),
    CommitmentStatus.SUPERSEDED: frozenset(),
    CommitmentStatus.CANCELLED: frozenset(),
    CommitmentStatus.CLOSED_OFFLINE: frozenset(
        {
            CommitmentStatus.DEFECT_REJECTED_REOPENED,
        }
    ),
}

_DROPPABLE_TITLE_FILLERS: Final[frozenset[str]] = frozenset(
    {
        "please",
        "kindly",
        "the",
        "a",
        "an",
        "our",
        "your",
        "that",
        "this",
    }
)

_ISO_OFFSET_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:utc|gmt)?([+-])(\d{1,2})(?::?(\d{2}))?$",
    re.IGNORECASE,
)


class InvalidCommitmentTransitionError(ValueError):
    """Raised when a `CommitmentStatus` state-machine transition violates `PROC-D06`."""


# ============================================================================
# Pure In-Memory Timezone Resolver (Zero Disk I/O)
# ============================================================================


def _nth_weekday(year: int, month: int, weekday: int, n: int) -> date:
    first = date(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    return first + timedelta(days=offset + 7 * (n - 1))


def _last_weekday(year: int, month: int, weekday: int) -> date:
    next_first = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
    last_day = next_first - timedelta(days=1)
    back = (last_day.weekday() - weekday) % 7
    return last_day - timedelta(days=back)


class _PureTzInfo(tzinfo):
    """Zero-I/O `datetime.tzinfo` supporting fixed offsets and US/EU/AU DST transitions."""

    def __init__(self, name: str, std_minutes: int, dst_rule: str | None = None) -> None:
        self._name = name
        self._std_delta = timedelta(minutes=std_minutes)
        self._dst_rule = dst_rule

    def _is_dst(self, dt: datetime | None) -> bool:
        if dt is None or self._dst_rule is None:
            return False
        naive = dt.replace(tzinfo=None)
        yr = naive.year
        if self._dst_rule == "US":
            start = datetime.combine(_nth_weekday(yr, 3, 6, 2), time(2, 0))
            end = datetime.combine(_nth_weekday(yr, 11, 6, 1), time(2, 0))
            return start <= naive < end
        if self._dst_rule == "EU":
            start_u = datetime.combine(_last_weekday(yr, 3, 6), time(1, 0))
            end_u = datetime.combine(_last_weekday(yr, 10, 6), time(1, 0))
            approx_u = naive - self._std_delta
            return start_u <= approx_u < end_u
        if self._dst_rule == "AU":
            apr_end = datetime.combine(_nth_weekday(yr, 4, 6, 1), time(3, 0))
            oct_start = datetime.combine(_nth_weekday(yr, 10, 6, 1), time(2, 0))
            return naive < apr_end or naive >= oct_start
        return False

    def utcoffset(self, dt: datetime | None) -> timedelta:
        return self._std_delta + self.dst(dt)

    def dst(self, dt: datetime | None) -> timedelta:
        return timedelta(hours=1) if self._is_dst(dt) else timedelta(0)

    def tzname(self, dt: datetime | None) -> str:
        return self._name


_IANA_ZONES: Final[dict[str, tuple[int, str | None]]] = {
    "utc": (0, None),
    "gmt": (0, None),
    "etc/utc": (0, None),
    "z": (0, None),
    "asia/kolkata": (330, None),
    "asia/calcutta": (330, None),
    "ist": (330, None),
    "asia/dubai": (240, None),
    "asia/singapore": (480, None),
    "asia/hong_kong": (480, None),
    "asia/shanghai": (480, None),
    "asia/tokyo": (540, None),
    "europe/london": (0, "EU"),
    "europe/dublin": (0, "EU"),
    "europe/berlin": (60, "EU"),
    "europe/paris": (60, "EU"),
    "europe/amsterdam": (60, "EU"),
    "europe/zurich": (60, "EU"),
    "america/new_york": (-300, "US"),
    "us/eastern": (-300, "US"),
    "america/chicago": (-360, "US"),
    "us/central": (-360, "US"),
    "america/denver": (-420, "US"),
    "us/mountain": (-420, "US"),
    "america/phoenix": (-420, None),
    "america/los_angeles": (-480, "US"),
    "us/pacific": (-480, "US"),
    "america/toronto": (-300, "US"),
    "america/vancouver": (-480, "US"),
    "america/sao_paulo": (-180, None),
    "america/mexico_city": (-360, None),
    "america/bogota": (-300, None),
    "america/lima": (-300, None),
    "america/santiago": (-240, None),
    "america/argentina/buenos_aires": (-180, None),
    "america/buenos_aires": (-180, None),
    "asia/riyadh": (180, None),
    "asia/kuwait": (180, None),
    "asia/qatar": (180, None),
    "asia/jerusalem": (120, None),
    "asia/bangkok": (420, None),
    "asia/jakarta": (420, None),
    "asia/seoul": (540, None),
    "asia/taipei": (480, None),
    "asia/manila": (480, None),
    "asia/kuala_lumpur": (480, None),
    "europe/stockholm": (60, "EU"),
    "europe/oslo": (60, "EU"),
    "europe/copenhagen": (60, "EU"),
    "europe/madrid": (60, "EU"),
    "europe/rome": (60, "EU"),
    "europe/warsaw": (60, "EU"),
    "europe/helsinki": (120, "EU"),
    "europe/athens": (120, "EU"),
    "europe/istanbul": (180, None),
    "africa/johannesburg": (120, None),
    "africa/nairobi": (180, None),
    "africa/cairo": (120, None),
    "africa/lagos": (60, None),
    "australia/perth": (480, None),
    "australia/sydney": (600, "AU"),
    "australia/melbourne": (600, "AU"),
    "pacific/auckland": (720, "AU"),
}


def resolve_pure_tz(tz_name: str) -> tzinfo:
    """Resolve an IANA timezone name or ISO offset string into a pure zero-I/O `tzinfo`."""
    cleaned = (tz_name or "UTC").strip()
    key = cleaned.lower()
    if key in _IANA_ZONES:
        mins, rule = _IANA_ZONES[key]
        if mins == 0 and rule is None:
            return timezone.utc
        return _PureTzInfo(cleaned, mins, rule)

    m = _ISO_OFFSET_RE.match(cleaned)
    if m is not None:
        sign = 1 if m.group(1) == "+" else -1
        hh = int(m.group(2))
        mm = int(m.group(3) or "0")
        return timezone(sign * timedelta(hours=hh, minutes=mm))

    raise ValueError(f"Unsupported timezone identifier: {tz_name!r}")


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Commitment timestamps must be timezone-aware.")
    return dt.astimezone(timezone.utc)


def _holiday_date_set(
    holidays: Sequence[FestivalRecord],
    *,
    region_code: str = "ALL",
) -> frozenset[date]:
    return frozenset(
        h.cal_date
        for h in holidays
        if h.is_company_holiday and h.region_code in {"ALL", region_code}
    )


def is_working_day(
    target_date: date,
    *,
    holidays: Sequence[FestivalRecord] = (),
    region_code: str = "ALL",
) -> bool:
    """Return True if `target_date` is Monday..Friday and not a configured company holiday."""
    if target_date.weekday() >= 5:
        return False
    return target_date not in _holiday_date_set(holidays, region_code=region_code)


def add_working_days_utc(
    anchor_utc: datetime,
    workdays: int,
    *,
    counterparty_tz: str = "UTC",
    holidays: Sequence[FestivalRecord] = (),
    region_code: str = "ALL",
    cutoff_hour_local: int = DefaultBusinessCutoffHour,
) -> datetime:
    """Advance `anchor_utc` by `workdays` working days in `counterparty_tz`, due at `17:00` local."""
    tz_obj = resolve_pure_tz(counterparty_tz)
    local_anchor = _ensure_utc(anchor_utc).astimezone(tz_obj)
    curr_date = local_anchor.date()
    remaining = max(0, workdays)

    if remaining == 0:
        while not is_working_day(curr_date, holidays=holidays, region_code=region_code):
            curr_date = curr_date + timedelta(days=1)
    else:
        while remaining > 0:
            curr_date = curr_date + timedelta(days=1)
            if is_working_day(curr_date, holidays=holidays, region_code=region_code):
                remaining -= 1

    local_due = datetime.combine(curr_date, time(cutoff_hour_local, 0, 0), tzinfo=tz_obj)
    return local_due.astimezone(timezone.utc)


def enforce_commitment_title_budget(
    raw_title: str,
    *,
    strict: bool = False,
) -> str:
    """`PROC-D06` enforce `len(title_short.split()) <= 9` (`MaxCommitmentTitleWords = 9`)."""
    words = raw_title.strip().split()
    if not words:
        raise ValueError("Commitment title_short must not be empty.")
    if len(words) <= MaxCommitmentTitleWords:
        return " ".join(words)
    if strict:
        raise ValueError(
            f"title_short exceeds {MaxCommitmentTitleWords} words ({len(words)} words)."
        )

    filtered: list[str] = []
    for w in words:
        bare = w.strip(",.;:!?").casefold()
        if bare in _DROPPABLE_TITLE_FILLERS and (
            len(filtered) + (len(words) - len(filtered)) > MaxCommitmentTitleWords
        ):
            continue
        filtered.append(w)
    if not filtered:
        filtered = words
    capped = filtered[:MaxCommitmentTitleWords]
    # Strip trailing dangling punctuation on final word
    capped[-1] = capped[-1].rstrip(",;:")
    return " ".join(capped)


def is_commitment_timer_paused(commitment: CommitmentDto) -> bool:
    """`PROC-D06` overdue timer pause predicate.

    Pauses while `status in {TRIGGER_CONDITION_PENDING, BLOCKED_BY_ME, BLOCKED_BY_THEM,
    PENDING_REVOCATION_CONFIRM}` or `polarity == Polarity.NEGATED`.
    """
    return (
        commitment.status in PAUSED_COMMITMENT_STATUSES
        or commitment.polarity == Polarity.NEGATED
    )


def compute_remaining_working_hours(
    now_utc: datetime,
    due_at_utc: datetime,
    *,
    counterparty_tz: str = "UTC",
    holidays: Sequence[FestivalRecord] = (),
    region_code: str = "ALL",
    business_start_hour: int = 9,
    business_end_hour: int = DefaultBusinessCutoffHour,
) -> float:
    """Compute weekend- & holiday-aware remaining business hours between `now_utc` and `due_at_utc`."""
    t_now = _ensure_utc(now_utc)
    t_due = _ensure_utc(due_at_utc)
    if t_now >= t_due:
        return 0.0

    tz_obj = resolve_pure_tz(counterparty_tz)
    local_now = t_now.astimezone(tz_obj)
    local_due = t_due.astimezone(tz_obj)
    hol_set = _holiday_date_set(holidays, region_code=region_code)

    total_seconds = 0.0
    curr_date = local_now.date()
    end_date = local_due.date()

    # Cap day scan if due date is far in the future (> 30d is clearly ON_TRACK)
    max_scan_date = curr_date + timedelta(days=30)
    if end_date > max_scan_date:
        return 240.0

    while curr_date <= end_date:
        if curr_date.weekday() < 5 and curr_date not in hol_set:
            win_start = datetime.combine(curr_date, time(business_start_hour, 0), tzinfo=tz_obj)
            win_end = datetime.combine(curr_date, time(business_end_hour, 0), tzinfo=tz_obj)
            seg_start = max(local_now, win_start)
            seg_end = min(local_due, win_end)
            if seg_end > seg_start:
                total_seconds += (seg_end - seg_start).total_seconds()
        curr_date = curr_date + timedelta(days=1)

    return round(total_seconds / 3600.0, 4)


@dataclass(frozen=True, slots=True)
class CommitmentSlaEvaluation:
    """Weekend/holiday-aware SLA risk & timer evaluation for a `CommitmentDto`."""

    commitment_id: str
    posture: CommitmentSlaPosture
    timer_paused: bool
    is_at_risk: bool
    is_overdue: bool
    remaining_working_hours: float | None


@dataclass(frozen=True, slots=True)
class ChaserStagingDecision:
    """`PROC-D06` `OWED_TO_ME` counterparty `>= 17:00` working-day chaser decision."""

    commitment_id: str
    stage_chaser_now: bool
    reason: str
    counterparty_local_iso: str
    next_eligible_utc: datetime | None


def evaluate_commitment_sla(
    commitment: CommitmentDto,
    *,
    now_utc: datetime,
    holidays: Sequence[FestivalRecord] = (),
    region_code: str = "ALL",
    at_risk_working_hours: float = 8.0,
) -> CommitmentSlaEvaluation:
    """Evaluate `CANDIDATE | PAUSED | ON_TRACK | AT_RISK | OVERDUE | CLOSED` posture (`PROC-D06`)."""
    t_now = _ensure_utc(now_utc)

    if commitment.status in TERMINAL_COMMITMENT_STATUSES:
        return CommitmentSlaEvaluation(
            commitment_id=commitment.commitment_id,
            posture="CLOSED",
            timer_paused=False,
            is_at_risk=False,
            is_overdue=False,
            remaining_working_hours=None,
        )

    if is_commitment_timer_paused(commitment):
        return CommitmentSlaEvaluation(
            commitment_id=commitment.commitment_id,
            posture="PAUSED",
            timer_paused=True,
            is_at_risk=False,
            is_overdue=False,
            remaining_working_hours=None,
        )

    if commitment.status in CANDIDATE_COMMITMENT_STATUSES:
        return CommitmentSlaEvaluation(
            commitment_id=commitment.commitment_id,
            posture="CANDIDATE",
            timer_paused=False,
            is_at_risk=False,
            is_overdue=False,
            remaining_working_hours=None,
        )

    if commitment.due_at_utc is None:
        return CommitmentSlaEvaluation(
            commitment_id=commitment.commitment_id,
            posture="ON_TRACK",
            timer_paused=False,
            is_at_risk=False,
            is_overdue=False,
            remaining_working_hours=None,
        )

    due_utc = _ensure_utc(commitment.due_at_utc)
    if t_now > due_utc:
        return CommitmentSlaEvaluation(
            commitment_id=commitment.commitment_id,
            posture="OVERDUE",
            timer_paused=False,
            is_at_risk=False,
            is_overdue=True,
            remaining_working_hours=0.0,
        )

    rem_hours = compute_remaining_working_hours(
        t_now,
        due_utc,
        counterparty_tz=commitment.counterparty_tz,
        holidays=holidays,
        region_code=region_code,
    )
    if rem_hours <= at_risk_working_hours:
        return CommitmentSlaEvaluation(
            commitment_id=commitment.commitment_id,
            posture="AT_RISK",
            timer_paused=False,
            is_at_risk=True,
            is_overdue=False,
            remaining_working_hours=rem_hours,
        )

    return CommitmentSlaEvaluation(
        commitment_id=commitment.commitment_id,
        posture="ON_TRACK",
        timer_paused=False,
        is_at_risk=False,
        is_overdue=False,
        remaining_working_hours=rem_hours,
    )


def validate_commitment_transition(
    from_status: CommitmentStatus,
    to_status: CommitmentStatus,
) -> None:
    """Validate `(from_status -> to_status)` against `ALLOWED_COMMITMENT_TRANSITIONS`."""
    if from_status == to_status:
        return
    allowed = ALLOWED_COMMITMENT_TRANSITIONS.get(from_status, frozenset())
    if to_status not in allowed:
        raise InvalidCommitmentTransitionError(
            f"Illegal CommitmentStatus transition: {from_status.value} -> {to_status.value}"
        )


def transition_commitment(
    commitment: CommitmentDto,
    to_status: CommitmentStatus,
    *,
    resolved_by_channel: ResolutionChannelTag | None = None,
    due_at_utc: datetime | None = None,
) -> CommitmentDto:
    """Deterministically transition `commitment` to `to_status` enforcing `PROC-D06` rules."""
    validate_commitment_transition(commitment.status, to_status)

    updates: dict[str, object] = {"status": to_status}
    if due_at_utc is not None:
        updates["due_at_utc"] = _ensure_utc(due_at_utc)

    if to_status == CommitmentStatus.FULFILLED:
        if resolved_by_channel is not None:
            updates["resolved_by_channel"] = resolved_by_channel.value
    elif to_status == CommitmentStatus.CLOSED_OFFLINE:
        updates["resolved_by_channel"] = (
            resolved_by_channel.value
            if resolved_by_channel is not None
            else ResolutionChannelTag.CONFIRMED_OFF_THREAD.value
        )
    elif to_status == CommitmentStatus.DEFECT_REJECTED_REOPENED:
        updates["resolved_by_channel"] = None

    return commitment.model_copy(update=updates)


proc_d06_transition_commitment = transition_commitment


def clear_commitment_blocker(commitment: CommitmentDto) -> CommitmentDto:
    """`PROC-D06` return `BLOCKED_BY_ME | BLOCKED_BY_THEM -> COMMITTED` when blocker clears."""
    if commitment.status not in {CommitmentStatus.BLOCKED_BY_ME, CommitmentStatus.BLOCKED_BY_THEM}:
        raise InvalidCommitmentTransitionError(
            f"clear_commitment_blocker requires BLOCKED_* status (got {commitment.status.value})."
        )
    return transition_commitment(commitment, CommitmentStatus.COMMITTED)


def satisfy_trigger_condition(
    commitment: CommitmentDto,
    *,
    triggered_at_utc: datetime,
    holidays: Sequence[FestivalRecord] = (),
    region_code: str = "ALL",
) -> CommitmentDto:
    """Transition `TRIGGER_CONDITION_PENDING -> COMMITTED` and compute workday-offset deadline."""
    if commitment.status != CommitmentStatus.TRIGGER_CONDITION_PENDING:
        raise InvalidCommitmentTransitionError(
            f"satisfy_trigger_condition requires TRIGGER_CONDITION_PENDING "
            f"(got {commitment.status.value})."
        )
    computed_due = commitment.due_at_utc
    if computed_due is None and commitment.due_offset_workdays is not None:
        computed_due = add_working_days_utc(
            triggered_at_utc,
            commitment.due_offset_workdays,
            counterparty_tz=commitment.counterparty_tz,
            holidays=holidays,
            region_code=region_code,
        )
    return transition_commitment(
        commitment,
        CommitmentStatus.COMMITTED,
        due_at_utc=computed_due,
    )


def fulfill_commitment_cross_channel(
    commitment: CommitmentDto,
    *,
    channel: ResolutionChannelTag,
) -> CommitmentDto:
    """Mark `commitment` `FULFILLED` across Email/WhatsApp/Voice/Jira/Linear/etc."""
    return transition_commitment(
        commitment,
        CommitmentStatus.FULFILLED,
        resolved_by_channel=channel,
    )


def propagate_prerequisite_unblocking(
    commitments: Sequence[CommitmentDto],
    *,
    fulfilled_commitment_id: str,
    now_utc: datetime,
    holidays: Sequence[FestivalRecord] = (),
    region_code: str = "ALL",
) -> tuple[CommitmentDto, ...]:
    """Unblock downstream commitments whose `prerequisite_commitment_id` was fulfilled."""
    out: list[CommitmentDto] = []
    for cmt in commitments:
        if cmt.prerequisite_commitment_id == fulfilled_commitment_id:
            if cmt.status in {CommitmentStatus.BLOCKED_BY_ME, CommitmentStatus.BLOCKED_BY_THEM}:
                out.append(clear_commitment_blocker(cmt))
                continue
            if cmt.status == CommitmentStatus.TRIGGER_CONDITION_PENDING:
                out.append(
                    satisfy_trigger_condition(
                        cmt,
                        triggered_at_utc=now_utc,
                        holidays=holidays,
                        region_code=region_code,
                    )
                )
                continue
        out.append(cmt)
    return tuple(out)


def reject_defect_and_reopen(commitment: CommitmentDto) -> CommitmentDto:
    """`PROC-D06` transition `FULFILLED | PARTIAL_OPEN -> DEFECT_REJECTED_REOPENED` on defect rejection."""
    return transition_commitment(commitment, CommitmentStatus.DEFECT_REJECTED_REOPENED)


def renegotiate_commitment(
    existing: CommitmentDto,
    *,
    new_commitment_id: str,
    new_atom_id: str,
    new_title_short: str,
    new_due_at_utc: datetime | None,
    new_evidence_quote: str,
    new_deadline_type: DeadlineType | None = None,
) -> tuple[CommitmentDto, CommitmentDto]:
    """Supersede `existing` (`SUPERSEDED`) and spawn a renegotiated `COMMITTED` successor."""
    superseded = transition_commitment(existing, CommitmentStatus.SUPERSEDED)
    bounded_title = enforce_commitment_title_budget(new_title_short, strict=False)
    successor = existing.model_copy(
        update={
            "commitment_id": new_commitment_id,
            "atom_id": new_atom_id,
            "status": CommitmentStatus.COMMITTED,
            "deadline_type": new_deadline_type or existing.deadline_type,
            "due_at_utc": _ensure_utc(new_due_at_utc) if new_due_at_utc is not None else None,
            "title_short": bounded_title,
            "evidence_quote": new_evidence_quote,
            "resolved_by_channel": None,
        }
    )
    return superseded, successor


def build_revocation_checklist_items(
    commitments: Iterable[CommitmentDto],
    *,
    keep_open_commitment_ids: frozenset[str] = frozenset(),
) -> tuple[RevocationChecklistItem, ...]:
    """Build `RevocationChecklistItem`s (`"CANCEL" | "KEEP_OPEN"`) for non-terminal commitments."""
    items: list[RevocationChecklistItem] = []
    for cmt in commitments:
        if cmt.status in TERMINAL_COMMITMENT_STATUSES:
            continue
        rec: Literal["CANCEL", "KEEP_OPEN"] = (
            "KEEP_OPEN" if cmt.commitment_id in keep_open_commitment_ids else "CANCEL"
        )
        items.append(
            RevocationChecklistItem(
                commitment_id=cmt.commitment_id,
                title_short=cmt.title_short,
                recommended_action=rec,
                owner_selected_keep=None,
            )
        )
    return tuple(items)


def apply_revocation_checklist_to_commitments(
    commitments: Sequence[CommitmentDto],
    checklist: Sequence[RevocationChecklistItem],
    *,
    supersede_cancelled: bool = False,
) -> tuple[CommitmentDto, ...]:
    """Apply owner's `RevocationChecklistItem` choices (`KEEP_OPEN -> COMMITTED`, `CANCEL -> CANCELLED/SUPERSEDED`)."""
    keep_by_id: dict[str, bool] = {}
    for item in checklist:
        keep_by_id[item.commitment_id] = (
            item.owner_selected_keep
            if item.owner_selected_keep is not None
            else (item.recommended_action == "KEEP_OPEN")
        )

    updated: list[CommitmentDto] = []
    for cmt in commitments:
        if cmt.commitment_id not in keep_by_id or cmt.status in TERMINAL_COMMITMENT_STATUSES:
            updated.append(cmt)
            continue
        if keep_by_id[cmt.commitment_id]:
            target = (
                CommitmentStatus.COMMITTED
                if cmt.status == CommitmentStatus.PENDING_REVOCATION_CONFIRM
                else cmt.status
            )
            updated.append(transition_commitment(cmt, target))
        else:
            closed_state = (
                CommitmentStatus.SUPERSEDED
                if supersede_cancelled
                else CommitmentStatus.CANCELLED
            )
            updated.append(transition_commitment(cmt, closed_state))
    return tuple(updated)


def evaluate_owed_to_me_chaser_staging(
    commitment: CommitmentDto,
    *,
    now_utc: datetime,
    urgency_tier: UrgencyTier = UrgencyTier.NORMAL,
    holidays: Sequence[FestivalRecord] = (),
    region_code: str = "ALL",
    cutoff_hour_local: int = DefaultBusinessCutoffHour,
) -> ChaserStagingDecision:
    """`PROC-D06` stage `OWED_TO_ME` chasers ONLY at `>= 17:00` counterparty local time on working days (unless `CRITICAL_CUTOFF`)."""
    t_now = _ensure_utc(now_utc)
    tz_obj = resolve_pure_tz(commitment.counterparty_tz)
    local_now = t_now.astimezone(tz_obj)
    local_iso = local_now.isoformat()

    if commitment.direction != CommitmentDirection.OWED_TO_ME:
        return ChaserStagingDecision(
            commitment_id=commitment.commitment_id,
            stage_chaser_now=False,
            reason="NOT_OWED_TO_ME",
            counterparty_local_iso=local_iso,
            next_eligible_utc=None,
        )

    if commitment.status in TERMINAL_COMMITMENT_STATUSES:
        return ChaserStagingDecision(
            commitment_id=commitment.commitment_id,
            stage_chaser_now=False,
            reason="COMMITMENT_ALREADY_CLOSED",
            counterparty_local_iso=local_iso,
            next_eligible_utc=None,
        )

    if is_commitment_timer_paused(commitment):
        return ChaserStagingDecision(
            commitment_id=commitment.commitment_id,
            stage_chaser_now=False,
            reason="TIMER_PAUSED",
            counterparty_local_iso=local_iso,
            next_eligible_utc=None,
        )

    if commitment.status in CANDIDATE_COMMITMENT_STATUSES:
        return ChaserStagingDecision(
            commitment_id=commitment.commitment_id,
            stage_chaser_now=False,
            reason="UNCONFIRMED_CANDIDATE",
            counterparty_local_iso=local_iso,
            next_eligible_utc=None,
        )

    # Check if commitment is not yet due on a future calendar day (unless CRITICAL_CUTOFF and due)
    if commitment.due_at_utc is not None:
        due_utc = _ensure_utc(commitment.due_at_utc)
        local_due = due_utc.astimezone(tz_obj)
        if local_now.date() < local_due.date() and t_now < due_utc:
            if urgency_tier == UrgencyTier.CRITICAL_CUTOFF and t_now >= due_utc:
                pass
            elif urgency_tier != UrgencyTier.CRITICAL_CUTOFF:
                eligible_date = local_due.date()
                while not is_working_day(
                    eligible_date, holidays=holidays, region_code=region_code
                ):
                    eligible_date = eligible_date + timedelta(days=1)
                next_elig = datetime.combine(
                    eligible_date, time(cutoff_hour_local, 0), tzinfo=tz_obj
                ).astimezone(timezone.utc)
                return ChaserStagingDecision(
                    commitment_id=commitment.commitment_id,
                    stage_chaser_now=False,
                    reason="NOT_YET_DUE",
                    counterparty_local_iso=local_iso,
                    next_eligible_utc=next_elig,
                )

    if urgency_tier == UrgencyTier.CRITICAL_CUTOFF:
        return ChaserStagingDecision(
            commitment_id=commitment.commitment_id,
            stage_chaser_now=True,
            reason="CRITICAL_CUTOFF_IMMEDIATE_CHASER",
            counterparty_local_iso=local_iso,
            next_eligible_utc=t_now,
        )

    working_today = is_working_day(
        local_now.date(),
        holidays=holidays,
        region_code=region_code,
    )
    if working_today and local_now.hour >= cutoff_hour_local:
        return ChaserStagingDecision(
            commitment_id=commitment.commitment_id,
            stage_chaser_now=True,
            reason="WORKING_DAY_AT_OR_AFTER_17H_LOCAL",
            counterparty_local_iso=local_iso,
            next_eligible_utc=t_now,
        )

    # Compute next eligible >= 17:00 local on a working day
    cand_date = local_now.date()
    if not working_today or local_now.hour >= cutoff_hour_local:
        cand_date = cand_date + timedelta(days=1)
    while not is_working_day(cand_date, holidays=holidays, region_code=region_code):
        cand_date = cand_date + timedelta(days=1)

    next_eligible = datetime.combine(
        cand_date, time(cutoff_hour_local, 0, 0), tzinfo=tz_obj
    ).astimezone(timezone.utc)
    block_reason = (
        "NON_WORKING_DAY_WEEKEND_OR_HOLIDAY"
        if not working_today
        else "BEFORE_17H_COUNTERPARTY_LOCAL"
    )
    return ChaserStagingDecision(
        commitment_id=commitment.commitment_id,
        stage_chaser_now=False,
        reason=block_reason,
        counterparty_local_iso=local_iso,
        next_eligible_utc=next_eligible,
    )


__all__ = [
    "CommitmentSlaPosture",
    "PAUSED_COMMITMENT_STATUSES",
    "TERMINAL_COMMITMENT_STATUSES",
    "CANDIDATE_COMMITMENT_STATUSES",
    "ALLOWED_COMMITMENT_TRANSITIONS",
    "InvalidCommitmentTransitionError",
    "CommitmentSlaEvaluation",
    "ChaserStagingDecision",
    "resolve_pure_tz",
    "is_working_day",
    "add_working_days_utc",
    "enforce_commitment_title_budget",
    "is_commitment_timer_paused",
    "compute_remaining_working_hours",
    "evaluate_commitment_sla",
    "validate_commitment_transition",
    "transition_commitment",
    "proc_d06_transition_commitment",
    "clear_commitment_blocker",
    "satisfy_trigger_condition",
    "fulfill_commitment_cross_channel",
    "propagate_prerequisite_unblocking",
    "reject_defect_and_reopen",
    "renegotiate_commitment",
    "build_revocation_checklist_items",
    "apply_revocation_checklist_to_commitments",
    "evaluate_owed_to_me_chaser_staging",
]
