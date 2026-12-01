# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Managerial `Cc:` oversight (`M1-M7`), `CONFIRMED_OFF_THREAD` & `CASCADE_TO_TEAM` (`STEP_04B` § 4 `PROC-D04`).

100% pure deterministic functions & immutable records (zero I/O, zero SQL, zero `datetime.now()`).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
import re
from typing import Final

from mail_organizer_v1.contracts import (
    BallInCourt,
    CommitmentDirection,
    CommitmentDto,
    CommitmentStatus,
    DraftMode,
    ManagerialMode,
    OrgMemberRecord,
    PastDisposition,
    RecipientAction,
    RecipientRole,
    RelationshipTier,
    ResolutionChannelTag,
    UiZone,
    WeighInTrigger,
)
from mail_organizer_v1.domain.multi_actor_stance import detect_owner_direct_tasking

DEFAULT_ESCALATION_SLA_HOURS: Final[float] = 4.0
CASCADE_MIN_LEAD_HOURS: Final[float] = 2.0
CASCADE_PARENT_BUFFER_HOURS: Final[float] = 24.0
NO_CC_REPLY_CHECK_PHRASE: Final[str] = "No CC'd reply observed"

_ISO_WINDOW_PAIR_RE: Final[re.Pattern[str]] = re.compile(
    r"(20\d{2}-\d{2}-\d{2}(?:[T ][0-9:.+\-Z]+)?)"
)
_WHITESPACE_RE: Final[re.Pattern[str]] = re.compile(r"[ \t]{2,}")


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Managerial oversight timestamps must be timezone-aware.")
    return dt.astimezone(timezone.utc)


def _norm_handle(handle: str) -> str:
    cleaned = handle.strip().lower()
    if "<" in cleaned and ">" in cleaned:
        cleaned = cleaned.split("<", 1)[1].split(">", 1)[0].strip()
    return cleaned


def _parse_iso_point_utc(raw: str, *, is_end: bool) -> datetime | None:
    token = raw.strip()
    if "T" not in token and " " not in token:
        try:
            parsed_date = date.fromisoformat(token)
        except ValueError:
            return None
        boundary = time(23, 59, 59) if is_end else time(0, 0, 0)
        return datetime.combine(parsed_date, boundary, tzinfo=timezone.utc)
    iso_norm = token.replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(iso_norm)
    except ValueError:
        return None
    if dt.tzinfo is None or dt.utcoffset() is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def parse_leave_windows_utc(leave_windows_json: str) -> tuple[tuple[datetime, datetime], ...]:
    """Pure zero-I/O parser extracting `(start_utc, end_utc)` pairs from `leave_windows_json`."""
    matches = _ISO_WINDOW_PAIR_RE.findall(leave_windows_json or "")
    windows: list[tuple[datetime, datetime]] = []
    for idx in range(0, len(matches) - 1, 2):
        start_dt = _parse_iso_point_utc(matches[idx], is_end=False)
        end_dt = _parse_iso_point_utc(matches[idx + 1], is_end=True)
        if start_dt is not None and end_dt is not None and start_dt <= end_dt:
            windows.append((start_dt, end_dt))
    return tuple(windows)


@dataclass(frozen=True, slots=True)
class SubordinateProfile:
    """In-memory subordinate authority, leave & backup profile (`PROC-D04`)."""

    contact_id: str
    handle: str
    full_name: str
    authority_cap_inr: float = 0.0
    can_sign_external: bool = False
    backup_handle: str | None = None
    is_currently_ooo: bool = False
    leave_windows_utc: tuple[tuple[datetime, datetime], ...] = ()
    past_disposition: PastDisposition = PastDisposition.UNKNOWN

    def is_on_leave_at(self, now_utc: datetime) -> bool:
        target = _ensure_utc(now_utc)
        if self.is_currently_ooo or self.past_disposition == PastDisposition.AUTO_OOO:
            return True
        return any(start <= target <= end for start, end in self.leave_windows_utc)


def subordinate_profile_from_org_member(
    member: OrgMemberRecord,
    *,
    contact_id: str,
    is_currently_ooo: bool = False,
) -> SubordinateProfile:
    """Construct `SubordinateProfile` from a shared-directory `OrgMemberRecord`."""
    return SubordinateProfile(
        contact_id=contact_id,
        handle=_norm_handle(member.email_norm),
        full_name=member.full_name,
        authority_cap_inr=float(member.authority_cap_inr),
        can_sign_external=member.can_sign_external,
        backup_handle=_norm_handle(member.backup_email) if member.backup_email else None,
        is_currently_ooo=is_currently_ooo,
        leave_windows_utc=parse_leave_windows_utc(member.leave_windows_json),
    )


@dataclass(frozen=True, slots=True)
class ManagerialOversightInput:
    """Input envelope for `PROC-D04` managerial `Cc:` / escalation / delegation posture."""

    thread_id: str
    inbound_at_utc: datetime
    now_utc: datetime
    owner_handles: tuple[str, ...]
    to_handles: tuple[str, ...]
    cc_handles: tuple[str, ...]
    subordinates: tuple[SubordinateProfile, ...] = ()
    owner_aliases: tuple[str, ...] = ()
    learned_nicknames: tuple[str, ...] = ()
    authored_body_text: str = ""
    counterparty_tier: RelationshipTier = RelationshipTier.CLIENT
    is_hostile_tone: bool = False
    is_skip_level_escalation: bool = False
    exposure_inr: float | None = None
    requires_external_signature: bool = False
    has_fact_contradiction: bool = False
    assigned_single_owner_contact_id: str | None = None
    subordinate_replied_on_cc: bool = False
    confirmed_off_thread: bool = False
    escalation_sla_hours: float = DEFAULT_ESCALATION_SLA_HOURS
    weigh_in_trigger: WeighInTrigger = WeighInTrigger.NONE


@dataclass(frozen=True, slots=True)
class ManagerialOversightDecision:
    """Deterministic `PROC-D04` managerial posture, UI routing & delegation outcome."""

    managerial_mode: ManagerialMode
    effective_recipient_role: RecipientRole
    recommended_action: RecipientAction
    ui_zone: UiZone
    ball_in_court: BallInCourt
    promote_to_action_queue: bool
    hold_subordinate_auto_reply: bool
    subordinate_actionee_ids: tuple[str, ...]
    suggested_backup_handle: str | None
    sla_deadline_utc: datetime | None
    status_banner: str | None


@dataclass(frozen=True, slots=True)
class CascadeToTeamSpec:
    """`PROC-D04` `CASCADE_TO_TEAM` sanitized handoff & deadline calculation."""

    sanitized_instructions_text: str
    stripped_confidential_spans: tuple[str, ...]
    due_sub_utc: datetime
    draft_mode: DraftMode
    commitment_direction: CommitmentDirection


def evaluate_managerial_oversight(
    inp: ManagerialOversightInput,
) -> ManagerialOversightDecision:
    """`PROC-D04` evaluate `PRIMARY` vs `SUBORDINATE_OWNED` vs `OBSERVER_CC` and `M1-M7` priority.

    Exact priority chain (`STEP_04B` § 4):
    `M6` (`0h` VIP+Hostile / skip-level hold) > `M3` (`0h` OOO/leave intercept)
    > `M4` (`0h` cap breach) > `M5` (`0h` fact contradiction rescue)
    > `M7` (`>= 2` subordinates in `To:` owner-assign)
    > `M2` (`escalation_sla_hours` elapsed with neutral `"No CC'd reply observed"` check)
    > `M1` (`BRIEFING_WAITING` quiet watch).
    """
    inbound_utc = _ensure_utc(inp.inbound_at_utc)
    now_utc = _ensure_utc(inp.now_utc)

    owner_set = {_norm_handle(h) for h in inp.owner_handles if h.strip()}
    to_set = {_norm_handle(h) for h in inp.to_handles if h.strip()}
    cc_set = {_norm_handle(h) for h in inp.cc_handles if h.strip()}

    sub_by_handle = {_norm_handle(s.handle): s for s in inp.subordinates if s.handle.strip()}
    subs_in_to = tuple(
        sub_by_handle[h]
        for h in (_norm_handle(raw) for raw in inp.to_handles)
        if h in sub_by_handle
    )
    # Deduplicate preserving order
    seen_sub_ids: set[str] = set()
    unique_subs_in_to: list[SubordinateProfile] = []
    for sub in subs_in_to:
        if sub.contact_id not in seen_sub_ids:
            seen_sub_ids.add(sub.contact_id)
            unique_subs_in_to.append(sub)

    sub_ids_in_to = tuple(s.contact_id for s in unique_subs_in_to)
    owner_in_to = bool(owner_set & to_set)
    owner_in_cc = bool(owner_set & cc_set) and not owner_in_to

    owner_explicitly_tasked = detect_owner_direct_tasking(
        inp.authored_body_text,
        owner_aliases=(*inp.owner_handles, *inp.owner_aliases),
        learned_nicknames=inp.learned_nicknames,
    )

    # Case A: No subordinates in To: -> distinguish PRIMARY actionee vs peer OBSERVER_CC
    if not unique_subs_in_to:
        if owner_in_to or owner_explicitly_tasked:
            return ManagerialOversightDecision(
                managerial_mode=ManagerialMode.NONE,
                effective_recipient_role=RecipientRole.PRIMARY,
                recommended_action=RecipientAction.DECIDE_APPROVE,
                ui_zone=UiZone.ACTION_QUEUE,
                ball_in_court=BallInCourt.USER,
                promote_to_action_queue=True,
                hold_subordinate_auto_reply=False,
                subordinate_actionee_ids=(),
                suggested_backup_handle=None,
                sla_deadline_utc=None,
                status_banner=None,
            )

        # Pure peer/external Cc: observer
        sla_deadline = inbound_utc + timedelta(hours=max(0.0, inp.escalation_sla_hours))
        is_vip_escalation = (
            inp.counterparty_tier in {RelationshipTier.VIP, RelationshipTier.OFFICIAL}
            and inp.is_hostile_tone
        ) or inp.is_skip_level_escalation
        should_promote_cc = (
            inp.weigh_in_trigger != WeighInTrigger.NONE or is_vip_escalation
        )
        return ManagerialOversightDecision(
            managerial_mode=(
                ManagerialMode.M6_VIP_HOSTILE_HOLD
                if is_vip_escalation
                else ManagerialMode.NONE
            ),
            effective_recipient_role=RecipientRole.OBSERVER_CC,
            recommended_action=(
                RecipientAction.WEIGH_IN_TIEBREAK
                if should_promote_cc
                else RecipientAction.READ_KEEP_REF
            ),
            ui_zone=UiZone.ACTION_QUEUE if should_promote_cc else UiZone.BRIEFING_WAITING,
            ball_in_court=BallInCourt.USER if should_promote_cc else BallInCourt.COUNTERPARTY,
            promote_to_action_queue=should_promote_cc,
            hold_subordinate_auto_reply=is_vip_escalation,
            subordinate_actionee_ids=(),
            suggested_backup_handle=None,
            sla_deadline_utc=sla_deadline if owner_in_cc else None,
            status_banner=(
                "VIP/hostile escalation promoted to Action Queue"
                if is_vip_escalation
                else None
            ),
        )

    # Off-thread confirmation short-circuits watch when no higher-severity emergency fires
    sla_deadline = inbound_utc + timedelta(hours=max(0.0, inp.escalation_sla_hours))

    # Priority 1: M6_VIP_HOSTILE_HOLD (0h VIP+Hostile or skip-level escalation)
    is_vip_or_official = inp.counterparty_tier in {
        RelationshipTier.VIP,
        RelationshipTier.OFFICIAL,
    }
    if (is_vip_or_official and inp.is_hostile_tone) or inp.is_skip_level_escalation:
        return ManagerialOversightDecision(
            managerial_mode=ManagerialMode.M6_VIP_HOSTILE_HOLD,
            effective_recipient_role=RecipientRole.SUBORDINATE_OWNED,
            recommended_action=RecipientAction.WEIGH_IN_TIEBREAK,
            ui_zone=UiZone.ACTION_QUEUE,
            ball_in_court=BallInCourt.USER,
            promote_to_action_queue=True,
            hold_subordinate_auto_reply=True,
            subordinate_actionee_ids=sub_ids_in_to,
            suggested_backup_handle=None,
            sla_deadline_utc=inbound_utc,
            status_banner="VIP/skip-level escalation hold — managerial review required",
        )

    # Priority 2: M3_OOO_INTERCEPT (0h OOO/leave intercept on primary subordinate actionee)
    ooo_subs = [s for s in unique_subs_in_to if s.is_on_leave_at(now_utc)]
    if len(ooo_subs) == len(unique_subs_in_to) or (
        len(unique_subs_in_to) == 1 and bool(ooo_subs)
    ):
        backup = next((s.backup_handle for s in ooo_subs if s.backup_handle), None)
        return ManagerialOversightDecision(
            managerial_mode=ManagerialMode.M3_OOO_INTERCEPT,
            effective_recipient_role=RecipientRole.SUBORDINATE_OWNED,
            recommended_action=RecipientAction.DELEGATE_OR_CHASE,
            ui_zone=UiZone.ACTION_QUEUE,
            ball_in_court=BallInCourt.USER,
            promote_to_action_queue=True,
            hold_subordinate_auto_reply=False,
            subordinate_actionee_ids=sub_ids_in_to,
            suggested_backup_handle=backup,
            sla_deadline_utc=inbound_utc,
            status_banner="Actionee is Out-Of-Office — reassign or respond directly",
        )

    # Priority 3: M4_CAP_EXCEEDED (0h financial authority cap or external signing breach)
    cap_breached = any(
        (inp.exposure_inr is not None and inp.exposure_inr > sub.authority_cap_inr)
        or (inp.requires_external_signature and not sub.can_sign_external)
        for sub in unique_subs_in_to
    )
    if cap_breached:
        return ManagerialOversightDecision(
            managerial_mode=ManagerialMode.M4_CAP_EXCEEDED,
            effective_recipient_role=RecipientRole.SUBORDINATE_OWNED,
            recommended_action=RecipientAction.DECIDE_APPROVE,
            ui_zone=UiZone.ACTION_QUEUE,
            ball_in_court=BallInCourt.USER,
            promote_to_action_queue=True,
            hold_subordinate_auto_reply=True,
            subordinate_actionee_ids=sub_ids_in_to,
            suggested_backup_handle=None,
            sla_deadline_utc=inbound_utc,
            status_banner="Exposure exceeds subordinate authority cap — approval required",
        )

    # Priority 4: M5_FACT_RESCUE (0h fact contradiction rescue)
    if inp.has_fact_contradiction:
        return ManagerialOversightDecision(
            managerial_mode=ManagerialMode.M5_FACT_RESCUE,
            effective_recipient_role=RecipientRole.SUBORDINATE_OWNED,
            recommended_action=RecipientAction.WEIGH_IN_TIEBREAK,
            ui_zone=UiZone.ACTION_QUEUE,
            ball_in_court=BallInCourt.USER,
            promote_to_action_queue=True,
            hold_subordinate_auto_reply=True,
            subordinate_actionee_ids=sub_ids_in_to,
            suggested_backup_handle=None,
            sla_deadline_utc=inbound_utc,
            status_banner="Fact contradiction against authoritative baseline — rescue required",
        )

    # Priority 5: M7_MULTI_OWNER_ASSIGN (>= 2 subordinates in To: without single assigned owner)
    if len(unique_subs_in_to) >= 2 and inp.assigned_single_owner_contact_id is None:
        return ManagerialOversightDecision(
            managerial_mode=ManagerialMode.M7_MULTI_OWNER_ASSIGN,
            effective_recipient_role=RecipientRole.SUBORDINATE_OWNED,
            recommended_action=RecipientAction.DELEGATE_OR_CHASE,
            ui_zone=UiZone.ACTION_QUEUE,
            ball_in_court=BallInCourt.USER,
            promote_to_action_queue=True,
            hold_subordinate_auto_reply=False,
            subordinate_actionee_ids=sub_ids_in_to,
            suggested_backup_handle=None,
            sla_deadline_utc=inbound_utc,
            status_banner="Multiple subordinates in To: — assign a single accountable owner",
        )

    # Explicit @owner_alias / nickname tasking promotes owner to PRIMARY immediately
    if owner_explicitly_tasked:
        return ManagerialOversightDecision(
            managerial_mode=ManagerialMode.NONE,
            effective_recipient_role=RecipientRole.PRIMARY,
            recommended_action=RecipientAction.DECIDE_APPROVE,
            ui_zone=UiZone.ACTION_QUEUE,
            ball_in_court=BallInCourt.USER,
            promote_to_action_queue=True,
            hold_subordinate_auto_reply=False,
            subordinate_actionee_ids=sub_ids_in_to,
            suggested_backup_handle=None,
            sla_deadline_utc=sla_deadline,
            status_banner="Direct @mention / tasking addressed to owner",
        )

    # Off-thread confirmation resolves watch cleanly
    if inp.confirmed_off_thread or inp.subordinate_replied_on_cc:
        return ManagerialOversightDecision(
            managerial_mode=ManagerialMode.NONE,
            effective_recipient_role=RecipientRole.SUBORDINATE_OWNED,
            recommended_action=RecipientAction.READ_KEEP_REF,
            ui_zone=UiZone.BRIEFING_WAITING,
            ball_in_court=BallInCourt.NONE,
            promote_to_action_queue=False,
            hold_subordinate_auto_reply=False,
            subordinate_actionee_ids=sub_ids_in_to,
            suggested_backup_handle=None,
            sla_deadline_utc=sla_deadline,
            status_banner=None,
        )

    # Priority 6: M2_NO_REPLY_SLA (escalation_sla_hours elapsed with neutral check)
    if now_utc >= sla_deadline:
        return ManagerialOversightDecision(
            managerial_mode=ManagerialMode.M2_NO_REPLY_SLA,
            effective_recipient_role=RecipientRole.SUBORDINATE_OWNED,
            recommended_action=RecipientAction.DELEGATE_OR_CHASE,
            ui_zone=UiZone.ACTION_QUEUE,
            ball_in_court=BallInCourt.USER,
            promote_to_action_queue=True,
            hold_subordinate_auto_reply=False,
            subordinate_actionee_ids=sub_ids_in_to,
            suggested_backup_handle=None,
            sla_deadline_utc=sla_deadline,
            status_banner=f"{NO_CC_REPLY_CHECK_PHRASE} — confirm off-thread or send gentle check-in",
        )

    # Priority 7: M1_QUIET_WATCH (within silent Cc: wait window -> BRIEFING_WAITING)
    return ManagerialOversightDecision(
        managerial_mode=ManagerialMode.M1_QUIET_WATCH,
        effective_recipient_role=RecipientRole.SUBORDINATE_OWNED,
        recommended_action=RecipientAction.READ_KEEP_REF,
        ui_zone=UiZone.BRIEFING_WAITING,
        ball_in_court=BallInCourt.DELEGATEE,
        promote_to_action_queue=False,
        hold_subordinate_auto_reply=False,
        subordinate_actionee_ids=sub_ids_in_to,
        suggested_backup_handle=None,
        sla_deadline_utc=sla_deadline,
        status_banner=None,
    )


proc_d04_evaluate_managerial_oversight = evaluate_managerial_oversight


def confirm_off_thread_resolution(commitment: CommitmentDto) -> CommitmentDto:
    """`PROC-D04` mark a delegated commitment `FULFILLED` via `CONFIRMED_OFF_THREAD`."""
    return commitment.model_copy(
        update={
            "status": CommitmentStatus.FULFILLED,
            "resolved_by_channel": ResolutionChannelTag.CONFIRMED_OFF_THREAD.value,
        }
    )


def build_cascade_to_team_spec(
    raw_instructions: str,
    *,
    redacted_confidential_spans: Sequence[str],
    now_utc: datetime,
    parent_due_utc: datetime | None,
) -> CascadeToTeamSpec:
    """`PROC-D04` `CASCADE_TO_TEAM` sanitizer & deadline buffer calculator.

    Strips `redacted_confidential_spans` (`0` overlap guaranteed) and sets:
    `due_sub = max(T_now + 2h, T_parent_due - 24h)`.
    """
    t_now = _ensure_utc(now_utc)
    sanitized = raw_instructions
    non_empty_spans = tuple(
        dict.fromkeys(s.strip() for s in redacted_confidential_spans if s.strip())
    )

    # Strip longer spans first so nested confidential phrases cannot leave fragments
    for span in sorted(non_empty_spans, key=len, reverse=True):
        pattern = re.compile(re.escape(span), re.IGNORECASE)
        sanitized = pattern.sub("", sanitized)

    sanitized = re.sub(r"\(\s*\)|\[\s*\]", "", sanitized)
    sanitized = _WHITESPACE_RE.sub(" ", sanitized).strip()

    # Enforce hard invariant: 0 overlap between stripped spans and output prose
    lowered_out = sanitized.casefold()
    for span in non_empty_spans:
        if span.casefold() in lowered_out:
            raise ValueError(f"Confidential span leak detected in CASCADE_TO_TEAM output: {span!r}")

    min_lead_due = t_now + timedelta(hours=CASCADE_MIN_LEAD_HOURS)
    if parent_due_utc is not None:
        buffered_due = _ensure_utc(parent_due_utc) - timedelta(hours=CASCADE_PARENT_BUFFER_HOURS)
        due_sub = max(min_lead_due, buffered_due)
    else:
        due_sub = t_now + timedelta(hours=CASCADE_PARENT_BUFFER_HOURS)

    return CascadeToTeamSpec(
        sanitized_instructions_text=sanitized,
        stripped_confidential_spans=non_empty_spans,
        due_sub_utc=due_sub,
        draft_mode=DraftMode.TEAM_CASCADE_REWORD,
        commitment_direction=CommitmentDirection.DELEGATED_WATCHING,
    )


__all__ = [
    "DEFAULT_ESCALATION_SLA_HOURS",
    "CASCADE_MIN_LEAD_HOURS",
    "CASCADE_PARENT_BUFFER_HOURS",
    "NO_CC_REPLY_CHECK_PHRASE",
    "SubordinateProfile",
    "ManagerialOversightInput",
    "ManagerialOversightDecision",
    "CascadeToTeamSpec",
    "parse_leave_windows_utc",
    "subordinate_profile_from_org_member",
    "evaluate_managerial_oversight",
    "proc_d04_evaluate_managerial_oversight",
    "confirm_off_thread_resolution",
    "build_cascade_to_team_spec",
]
