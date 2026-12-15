# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Pure Decision-Gate Triage Policy, Hard Invariants, Consolidation & Reopen Rules (`v2.0.4` `PROC-C09`).

Zero I/O, zero direct clock calls, strict level-2 `domain/` imports (`contracts/` only).
Shared identically by bootstrap (`cold_start_profiler`) and polling/webhook (`async_enrichment_worker`).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import re
from typing import Any, Final, Literal

from mail_organizer_v1.contracts import (
    BallInCourt,
    CardKind,
    ChannelKind,
    ColdSubkind,
    RecipientAction,
    RelationshipTier,
    SnoozePreset,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
    is_automated_or_noreply_handle,
)

NeedsOwnerVerdict = Literal["YES", "NO", "UNCERTAIN"]
TriageTierLabel = Literal[
    "TIER_1_NEEDS_YOU",
    "TIER_2_HANDLED_FOR_YOU",
    "TIER_3_CLEARED",
]

_REPLY_NEEDED_ACTIONS: Final[frozenset[RecipientAction]] = frozenset(
    {
        RecipientAction.DECIDE_APPROVE,
        RecipientAction.ANSWER_QUESTION,
        RecipientAction.COMMIT_DELIVERABLE,
        RecipientAction.DELEGATE_OR_CHASE,
        RecipientAction.CASCADE_TO_TEAM,
        RecipientAction.WEIGH_IN_TIEBREAK,
        RecipientAction.REVIEW_DOCUMENT,
        RecipientAction.ACKNOWLEDGE_RECEIPT,
    }
)
_PASSIVE_ACTIONS: Final[frozenset[RecipientAction]] = frozenset(
    {
        RecipientAction.READ_KEEP_REF,
        RecipientAction.ARCHIVE_IGNORE,
    }
)

_RE_SUBJECT_PREFIX = re.compile(r"^(?:(?:re|fwd|fw)\s*:\s*)+", re.IGNORECASE)
_RE_WHITESPACE = re.compile(r"\s+")
_RE_SPEND_CAP_PCT = re.compile(r"(\d{1,3})\s*%\s+of\s+(?:spend\s+cap|budget)", re.IGNORECASE)

_RISK_MONEY_RE = re.compile(
    r"(?:\b(?:inr|rs\.?|usd|\$|eur|spend\s+cap|budget|invoice|payment\s+(?:due|failed|overdue)|"
    r"unauthorized\s+(?:charge|adjustment|debit)|dispute|billing\s+(?:account|hold|paused))\b)",
    re.IGNORECASE,
)
_RISK_DEADLINE_RE = re.compile(
    r"(?:\b(?:by\s+(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)\w*\s+\d{1,2}|"
    r"due\s+(?:by|on|date)|deadline|cutoff|cut-off|last\s+date|expires?\s+(?:on|in|today))\b)",
    re.IGNORECASE,
)
_RISK_ACCESS_RE = re.compile(
    r"(?:\b(?:verify\s+your\s+(?:account|billing|identity|contact|email|mobile|phone|details)|service\s+paused|"
    r"account\s+(?:suspended|locked|deactivated|verification\s+required)|oauth\s+clients?|unauthorized\s+login|"
    r"security\s+alert)\b)",
    re.IGNORECASE,
)
_RISK_LEGAL_RE = re.compile(
    r"(?:\b(?:show\s+cause|summons|subpoena|legal\s+notice|demand\s+notice|contract\s+amendment|"
    r"agreement\s+signature|compliance\s+audit)\b)",
    re.IGNORECASE,
)
_RISK_CRITICAL_STATE_RE = re.compile(
    r"(?:\b(?:service\s+paused|100%\s+of\s+spend\s+cap|account\s+suspended|payment\s+failed|"
    r"action\s+required|action\s+advised|access\s+has\s+been\s+paused|verify\s+your\s+account|"
    r"unauthorized|fraudulent\s+(?:charge|transaction|debit)|transaction\s+declined)\b)",
    re.IGNORECASE,
)
_RISK_DIRECT_ASK_RE = re.compile(
    r"(?:\?|"
    r"(?:^|[.!\n]\s*)(?:are|is|do|did|does|can|could|will|would|shall|should|have|has|when|where|what|who|which|how)\s+"
    r"(?:you|we|u|i|there|it|they|this|that)\b|"
    r"\b(?:please\s+(?:confirm|approve|review|sign|send|share|reply|advise|respond|revert|update)|"
    r"can\s+(?:you|we)\s+(?:confirm|approve|share|send|meet|talk|go)|"
    r"could\s+you\s+(?:please|confirm|send|share|check)|"
    r"let\s+(?:me|us)\s+know|"
    r"waiting\s+for\s+your\s+(?:reply|confirmation|decision|response))\b)",
    re.IGNORECASE,
)
_FYI_CALENDAR_OR_STATEMENT_RE = re.compile(
    r"(?:^(?:canceled|cancelled|accepted|declined|updated invitation)(?:\s+event)?(?:\s+with\s+note)?\s*:|"
    r"\b(?:consolidated\s+account\s+statement|smart\s+account\s+statement|"
    r"credit\s+card\s+statement|automated\s+statement|account\s+statement\s+for|"
    r"we['’]?ve\s+received\s+your\s+payment|payment\s+received|receipt\s+for|"
    r"transaction\s+alert\s+for\s+your|transaction\s+with\s+bank|"
    r"imps\s+transaction|upi\s+transaction|reversal\s+processed|"
    r"quarterly\s+(?:reminder|notice)|monthly\s+portfolio\s+disclosure|"
    r"systematic\s+investment\s+plan|confirmation\s+of\s+purchase|"
    r"order\s+was\s+successfully\s+delivered|your\s+tickets|"
    r"service\s+has\s+been\s+completed|you\s+shared\s+some\s+google\s+account\s+data)\b)",
    re.IGNORECASE,
)
_MARKETING_BULK_RE = re.compile(
    r"(?:\b(?:unsubscribe|flash\s+sale|mega\s+sale|limited\s+time\s+offer|flat\s+\d+%\s+off|"
    r"promo\s+code|shop\s+now|newsletter|digest\s+offers|dear\s+investor|nfo\s+open|"
    r"lifetime\s+free|joining\s+fee|annual\s+fee|wealthier\s+tomorrow)\b)",
    re.IGNORECASE,
)


@dataclass(frozen=True, slots=True)
class TriagePolicyDecision:
    """Unified immutable triage verdict emitted by `evaluate_triage_policy` (`PROC-C09`)."""

    needs_owner: NeedsOwnerVerdict
    risk_flags: tuple[str, ...]
    tier_label: TriageTierLabel
    ui_zone: UiZone
    recipient_action: RecipientAction
    workflow_state: ThreadWorkflowState
    urgency_tier: UrgencyTier
    ball_in_court: BallInCourt
    draft_eligible: bool
    sender_is_automated: bool
    reason: str
    fingerprint: str
    series_key: str | None = None
    series_severity: int = 0


def _canon_email(raw: str) -> str:
    txt = (raw or "").strip().lower()
    if "<" in txt and ">" in txt:
        txt = txt.split("<", 1)[1].split(">", 1)[0].strip()
    return txt


_ALLOWLISTED_SOURCE_CONSOLE_HOSTS: Final[frozenset[str]] = frozenset(
    {
        "console.cloud.google.com",
        "myaccount.google.com",
        "payments.google.com",
        "admin.google.com",
        "play.google.com",
        "developers.facebook.com",
        "business.facebook.com",
        "bimacentral.camsrepository.com",
    }
)


def is_allowlisted_portal_console_sender(
    sender_handle: str,
    subject: str = "",
    body_text: str = "",
) -> bool:
    """Return True when `sender_handle` belongs to an allowlisted portal console host (`PROC-C16`)."""
    _ = (subject, body_text)
    sender_c = _canon_email(sender_handle)
    if not sender_c or "@" not in sender_c:
        return False
    dom = sender_c.rsplit("@", 1)[1].strip().lower()
    if not dom:
        return False
    if dom in _ALLOWLISTED_SOURCE_CONSOLE_HOSTS:
        return True
    return any(dom.endswith(f".{host}") for host in _ALLOWLISTED_SOURCE_CONSOLE_HOSTS)


def extract_triage_risk_flags(
    subject: str,
    body_text: str,
    *,
    contact_tier: RelationshipTier = RelationshipTier.UNSCREENED,
) -> tuple[str, ...]:
    """Extract deterministic risk signals fed *into* the decision gate (never as sweep shortcuts)."""
    combined = f"{subject or ''}\n{body_text or ''}"
    flags: list[str] = []
    if _RISK_MONEY_RE.search(combined) is not None:
        flags.append("money")
    if _RISK_DEADLINE_RE.search(combined) is not None:
        flags.append("deadline")
    if _RISK_ACCESS_RE.search(combined) is not None:
        flags.append("account_access")
    if _RISK_LEGAL_RE.search(combined) is not None:
        flags.append("legal")
    if contact_tier == RelationshipTier.VIP:
        flags.append("vip")
    if _RISK_DIRECT_ASK_RE.search(combined) is not None:
        flags.append("direct_ask")
    if _RISK_CRITICAL_STATE_RE.search(combined) is not None:
        flags.append("critical_state_change")
    return tuple(flags)


def compute_triage_fingerprint(
    sender_handle: str,
    subject: str,
    body_text: str = "",
) -> str:
    """Compute canonical deduplication fingerprint for repeated notifications/alerts."""
    sender_c = _canon_email(sender_handle)
    subj_norm = _RE_WHITESPACE.sub(" ", _RE_SUBJECT_PREFIX.sub("", subject or "").strip().lower())
    body_norm = _RE_WHITESPACE.sub(" ", (body_text or "").strip().lower())[:180]
    raw_sig = f"{sender_c}||{subj_norm}||{body_norm}"
    return hashlib.sha256(raw_sig.encode("utf-8")).hexdigest()[:24]


def extract_alert_series_info(
    sender_handle: str,
    subject: str,
) -> tuple[str, int] | None:
    """Group recurring automated billing/threshold/statement notices into `(series_key, severity)`."""
    sender_c = _canon_email(sender_handle)
    subj = (subject or "").strip()
    low_subj = subj.lower()
    if not sender_c:
        return None
    is_auto = is_automated_or_noreply_handle(sender_c) or is_allowlisted_portal_console_sender(
        sender_c, subj
    )
    spend_match = _RE_SPEND_CAP_PCT.search(subj)
    if spend_match is not None or "spend cap" in low_subj or "budget reached" in low_subj:
        pct = int(spend_match.group(1)) if spend_match is not None else 0
        if "service paused" in low_subj or pct >= 100:
            pct = max(pct, 100)
        dom = sender_c.rsplit("@", 1)[-1] if "@" in sender_c else sender_c
        return (f"series:{dom}:spend_cap", pct)
    if is_auto and (
        "account verification" in low_subj
        or "verify your" in low_subj
        or "unused oauth" in low_subj
    ):
        dom = sender_c.rsplit("@", 1)[-1] if "@" in sender_c else sender_c
        sev = 90 if ("action required" in low_subj or "action advised" in low_subj) else 30
        return (f"series:{dom}:account_verification", sev)
    if is_auto and (
        "account statement" in low_subj
        or "received your payment" in low_subj
        or "quarterly reminder" in low_subj
    ):
        return (f"series:{sender_c}:periodic_notice", 10)
    return None


def is_critical_actionable_alert(
    subject: str,
    body_text: str = "",
    *,
    sender_handle: str = "",
) -> bool:
    """`PROC-C17`: return True for critical actionable alerts that must stay in `ACTION_QUEUE` (`0` I/O)."""
    flags = extract_triage_risk_flags(subject, body_text)
    if any(flag in flags for flag in ("critical_state_change", "account_access", "legal")):
        return True
    series_info = extract_alert_series_info(sender_handle, subject) if sender_handle else None
    if series_info is not None and series_info[1] >= 80:
        return True
    spend_match = _RE_SPEND_CAP_PCT.search(subject or "")
    if spend_match is not None and int(spend_match.group(1)) >= 80:
        return True
    low_subj = (subject or "").lower()
    if (
        "verify your" in low_subj
        or "action required" in low_subj
        or "action advised" in low_subj
    ):
        return True
    return False


_RE_SERIES_TERMINAL: Final = re.compile(
    r"(?:\b(?:is|are|was|has\s+been|have\s+been|now)\s+(?:complete|completed|resolved|restored|verified|approved|reinstated)\b"
    r"|\bsuccessfully\s+(?:verified|completed|resolved|restored)\b"
    r"|\bback\s+to\s+normal\b|\blimit\s+(?:has\s+been\s+)?reset\b|\bno\s+further\s+action\b)",
    re.IGNORECASE,
)
_RE_SERIES_TERMINAL_BLOCK: Final = re.compile(
    r"(?:\bnot\s+(?:yet\s+)?(?:complete|completed|resolved|verified|approved)\b|\baction\s+(?:required|advised)\b"
    r"|\bfailed\b|\bunable\b|\bunsuccessful\b|\bpaused\b|\bsuspended\b|\bin\s+progress\b)",
    re.IGNORECASE,
)


def is_series_terminal_notice(sender_handle: str, subject: str) -> bool:
    """`PROC-C11`: automated-sender subject that closes an alert series (`verification is complete`)."""
    sender_c = _canon_email(sender_handle)
    if not sender_c or not (
        is_automated_or_noreply_handle(sender_c)
        or is_allowlisted_portal_console_sender(sender_c, subject)
    ):
        return False
    subj = subject or ""
    if _RE_SERIES_TERMINAL_BLOCK.search(subj) is not None:
        return False
    return _RE_SERIES_TERMINAL.search(subj) is not None


@dataclass(frozen=True, slots=True)
class SeriesLeadChoice:
    """Deterministic lead selection for one alert series (`PROC-C11`)."""

    lead_index: int
    resolved: bool
    closed_indices: tuple[int, ...]


def choose_series_lead(members: Sequence[tuple[int, datetime, bool]]) -> SeriesLeadChoice:
    """Pick lead among `(severity, event_utc, is_terminal)` members.

    The latest terminal member closes every member at or before its timestamp. If nothing is newer the
    series is `resolved` with the terminal member as lead; otherwise the lead is the max `(severity, ts)`
    among members newer than the terminal. With no terminal member the v1.2 `max severity` rule applies.
    """
    if not members:
        raise ValueError("choose_series_lead requires >= 1 member")
    term_idx = [i for i, m in enumerate(members) if m[2]]
    if not term_idx:
        lead = max(range(len(members)), key=lambda i: (members[i][0], members[i][1]))
        return SeriesLeadChoice(lead_index=lead, resolved=False, closed_indices=())
    t_idx = max(term_idx, key=lambda i: members[i][1])
    t_ts = members[t_idx][1]
    open_idx = [i for i, m in enumerate(members) if m[1] > t_ts]
    closed = tuple(i for i, m in enumerate(members) if m[1] <= t_ts)
    if not open_idx:
        return SeriesLeadChoice(lead_index=t_idx, resolved=True, closed_indices=closed)
    lead = max(open_idx, key=lambda i: (members[i][0], members[i][1]))
    return SeriesLeadChoice(lead_index=lead, resolved=False, closed_indices=closed)


def is_draft_eligible_for_thread(
    *,
    ui_zone: UiZone,
    recipient_action: RecipientAction,
    to_handles: Sequence[str],
    sender_handle: str = "",
    channel: ChannelKind = ChannelKind.EMAIL,
    series_escalated_non_reply: bool = False,
    workflow_state: ThreadWorkflowState | None = None,
    allow_sent_waiting_followup: bool = False,
) -> bool:
    """True iff the thread requires owner action, expects a reply, and targets a reply-able mailbox."""
    is_explicit_sent_followup = bool(
        allow_sent_waiting_followup
        and ui_zone == UiZone.BRIEFING_WAITING
        and workflow_state == ThreadWorkflowState.SENT_WAITING_THEM
    )
    if ui_zone != UiZone.ACTION_QUEUE and not is_explicit_sent_followup:
        return False
    if recipient_action not in _REPLY_NEEDED_ACTIONS and not is_explicit_sent_followup:
        return False
    if series_escalated_non_reply:
        return False
    if channel == ChannelKind.EMAIL:
        if sender_handle and (
            is_automated_or_noreply_handle(sender_handle)
            or is_allowlisted_portal_console_sender(sender_handle)
        ):
            return False
        reply_targets = [h for h in to_handles if _canon_email(h)]
        if reply_targets and all(
            is_automated_or_noreply_handle(h) or is_allowlisted_portal_console_sender(h)
            for h in reply_targets
        ):
            return False
    return True


def enforce_zone_action_state_invariants(
    *,
    ui_zone: UiZone,
    recipient_action: RecipientAction,
    workflow_state: ThreadWorkflowState,
    owner_sent_last: bool = False,
    allow_needs_decision_review: bool = False,
) -> tuple[UiZone, RecipientAction, ThreadWorkflowState, BallInCourt]:
    """Clamp `(ui_zone, recipient_action, workflow_state, ball_in_court)` so contradictions cannot occur."""
    if workflow_state == ThreadWorkflowState.PENDING_BOOTSTRAP_GATE:
        return (
            ui_zone,
            recipient_action,
            workflow_state,
            BallInCourt.COUNTERPARTY if owner_sent_last else BallInCourt.NONE,
        )

    if recipient_action == RecipientAction.ARCHIVE_IGNORE and not allow_needs_decision_review:
        eff_zone = (
            UiZone.COLD_SCREENER if ui_zone == UiZone.COLD_SCREENER else UiZone.AUTO_SWEPT
        )
        return (eff_zone, RecipientAction.ARCHIVE_IGNORE, ThreadWorkflowState.SWEPT, BallInCourt.NONE)

    if recipient_action == RecipientAction.READ_KEEP_REF and not allow_needs_decision_review:
        eff_wf = (
            ThreadWorkflowState.SENT_WAITING_THEM
            if owner_sent_last or workflow_state == ThreadWorkflowState.SENT_WAITING_THEM
            else ThreadWorkflowState.RESOLVED
        )
        eff_ball = (
            BallInCourt.COUNTERPARTY
            if eff_wf == ThreadWorkflowState.SENT_WAITING_THEM
            else BallInCourt.NONE
        )
        return (UiZone.BRIEFING_WAITING, RecipientAction.READ_KEEP_REF, eff_wf, eff_ball)

    if ui_zone in {UiZone.AUTO_SWEPT, UiZone.COLD_SCREENER}:
        return (ui_zone, RecipientAction.ARCHIVE_IGNORE, ThreadWorkflowState.SWEPT, BallInCourt.NONE)

    if ui_zone == UiZone.BRIEFING_WAITING:
        eff_wf = (
            ThreadWorkflowState.SENT_WAITING_THEM
            if owner_sent_last or workflow_state == ThreadWorkflowState.SENT_WAITING_THEM
            else ThreadWorkflowState.RESOLVED
        )
        eff_ball = (
            BallInCourt.COUNTERPARTY
            if eff_wf == ThreadWorkflowState.SENT_WAITING_THEM
            else BallInCourt.NONE
        )
        safe_act = (
            recipient_action
            if recipient_action in {RecipientAction.READ_KEEP_REF, RecipientAction.ACKNOWLEDGE_RECEIPT}
            else RecipientAction.READ_KEEP_REF
        )
        return (UiZone.BRIEFING_WAITING, safe_act, eff_wf, eff_ball)

    # ACTION_QUEUE
    eff_wf = workflow_state
    if eff_wf in {ThreadWorkflowState.SWEPT, ThreadWorkflowState.RESOLVED}:
        eff_wf = ThreadWorkflowState.NEEDS_DECISION
    return (UiZone.ACTION_QUEUE, recipient_action, eff_wf, BallInCourt.USER)


def evaluate_triage_policy(
    *,
    subject: str,
    body_text: str,
    sender_handle: str,
    contact_tier: RelationshipTier = RelationshipTier.UNSCREENED,
    channel: ChannelKind = ChannelKind.EMAIL,
    jev_action: RecipientAction | None = None,
    jev_zone: UiZone | None = None,
    jev_confidence: float = 1.0,
    jev_margin: float = 1.0,
    jev_short_circuit: bool = False,
    cold_subkind: ColdSubkind = ColdSubkind.KNOWN,
    urgency_tier: UrgencyTier = UrgencyTier.NORMAL,
    is_bulk_or_sweep: bool = False,
    is_rfc_auto_responder: bool = False,
    owner_sent_last: bool = False,
    is_cold_multi_followup: bool = False,
    workflow_state_hint: ThreadWorkflowState | None = None,
    series_escalated: bool = False,
    to_handles: Sequence[str] = (),
    owner_ask_detected: bool = False,
) -> TriagePolicyDecision:
    """Evaluate single shared Decision Gate + Invariant Enforcement for both bootstrap & polling."""
    risk_flags = extract_triage_risk_flags(subject, body_text, contact_tier=contact_tier)
    sender_is_auto = bool(
        is_automated_or_noreply_handle(sender_handle)
        or is_allowlisted_portal_console_sender(sender_handle, subject, body_text)
    )
    fingerprint = compute_triage_fingerprint(sender_handle, subject, body_text)
    series_info = extract_alert_series_info(sender_handle, subject)
    series_key = series_info[0] if series_info is not None else None
    series_severity = series_info[1] if series_info is not None else 0
    is_critical_alert = series_escalated or ("critical_state_change" in risk_flags) or (series_severity >= 90)

    has_material_risk = bool(
        {"money", "deadline", "account_access", "legal", "vip", "critical_state_change"} & set(risk_flags)
    )
    low_subj_body = f"{subject or ''}\n{body_text or ''}"
    is_pure_fyi_notice = bool(_FYI_CALENDAR_OR_STATEMENT_RE.search(subject or "") or (
        _FYI_CALENDAR_OR_STATEMENT_RE.search(low_subj_body) and not is_critical_alert and "direct_ask" not in risk_flags
    ))
    is_true_marketing_bulk = bool(
        is_bulk_or_sweep
        or (cold_subkind == ColdSubkind.COLD_SOLICITATION and not is_critical_alert)
        or (_MARKETING_BULK_RE.search(low_subj_body) is not None and not is_critical_alert)
    )

    if owner_sent_last:
        raw_zone, raw_act, raw_wf, raw_ball = enforce_zone_action_state_invariants(
            ui_zone=UiZone.BRIEFING_WAITING,
            recipient_action=RecipientAction.READ_KEEP_REF,
            workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
            owner_sent_last=True,
        )
        return TriagePolicyDecision(
            needs_owner="NO",
            risk_flags=risk_flags,
            tier_label="TIER_2_HANDLED_FOR_YOU",
            ui_zone=raw_zone,
            recipient_action=raw_act,
            workflow_state=raw_wf,
            urgency_tier=urgency_tier,
            ball_in_court=raw_ball,
            draft_eligible=False,
            sender_is_automated=sender_is_auto,
            reason="OWNER_SENT_LAST_WAITING_THEM",
            fingerprint=fingerprint,
            series_key=series_key,
            series_severity=series_severity,
        )

    if is_rfc_auto_responder and not is_critical_alert:
        raw_zone, raw_act, raw_wf, raw_ball = enforce_zone_action_state_invariants(
            ui_zone=UiZone.BRIEFING_WAITING,
            recipient_action=RecipientAction.READ_KEEP_REF,
            workflow_state=ThreadWorkflowState.RESOLVED,
        )
        return TriagePolicyDecision(
            needs_owner="NO",
            risk_flags=risk_flags,
            tier_label="TIER_2_HANDLED_FOR_YOU",
            ui_zone=raw_zone,
            recipient_action=raw_act,
            workflow_state=raw_wf,
            urgency_tier=UrgencyTier.LOW,
            ball_in_court=raw_ball,
            draft_eligible=False,
            sender_is_automated=True,
            reason="RFC_AUTO_RESPONDER_DIGEST",
            fingerprint=fingerprint,
            series_key=series_key,
            series_severity=series_severity,
        )

    if (is_cold_multi_followup or is_true_marketing_bulk) and not is_critical_alert:
        eff_zone = UiZone.COLD_SCREENER if jev_zone == UiZone.COLD_SCREENER else UiZone.AUTO_SWEPT
        raw_zone, raw_act, raw_wf, raw_ball = enforce_zone_action_state_invariants(
            ui_zone=eff_zone,
            recipient_action=RecipientAction.ARCHIVE_IGNORE,
            workflow_state=ThreadWorkflowState.SWEPT,
        )
        return TriagePolicyDecision(
            needs_owner="NO",
            risk_flags=risk_flags,
            tier_label="TIER_3_CLEARED",
            ui_zone=raw_zone,
            recipient_action=raw_act,
            workflow_state=raw_wf,
            urgency_tier=UrgencyTier.LOW,
            ball_in_court=raw_ball,
            draft_eligible=False,
            sender_is_automated=sender_is_auto,
            reason="BULK_OR_REPEATED_COLD_CLEARED",
            fingerprint=fingerprint,
            series_key=series_key,
            series_severity=series_severity,
        )

    # Calendar cancellations & pure periodic statements go to Tier 2 digest unless escalated
    if is_pure_fyi_notice and not is_critical_alert and contact_tier != RelationshipTier.VIP:
        raw_zone, raw_act, raw_wf, raw_ball = enforce_zone_action_state_invariants(
            ui_zone=UiZone.BRIEFING_WAITING,
            recipient_action=RecipientAction.READ_KEEP_REF,
            workflow_state=ThreadWorkflowState.RESOLVED,
        )
        return TriagePolicyDecision(
            needs_owner="NO",
            risk_flags=risk_flags,
            tier_label="TIER_2_HANDLED_FOR_YOU",
            ui_zone=raw_zone,
            recipient_action=raw_act,
            workflow_state=raw_wf,
            urgency_tier=urgency_tier,
            ball_in_court=raw_ball,
            draft_eligible=False,
            sender_is_automated=sender_is_auto,
            reason="FYI_NOTICE_DIGEST",
            fingerprint=fingerprint,
            series_key=series_key,
            series_severity=series_severity,
        )

    # Decision Gate: YES / NO / UNCERTAIN
    is_uncertain = (
        jev_action is None
        or jev_confidence < 0.85
        or jev_margin < 0.15
    )
    has_human_direct_ask = bool(
        ("direct_ask" in risk_flags)
        or (owner_ask_detected and not sender_is_auto)
    )
    has_human_reply_intent = bool(
        not sender_is_auto
        and jev_action in _REPLY_NEEDED_ACTIONS
        and contact_tier != RelationshipTier.UNSCREENED
    )

    if is_critical_alert:
        needs_owner: NeedsOwnerVerdict = "YES"
        cand_zone = UiZone.ACTION_QUEUE
        cand_act = (
            jev_action
            if jev_action in _REPLY_NEEDED_ACTIONS
            else RecipientAction.DECIDE_APPROVE
        )
        cand_wf = workflow_state_hint or ThreadWorkflowState.NEEDS_DECISION
        reason = "CRITICAL_STATE_OR_THRESHOLD_ESCALATION"
    elif is_uncertain:
        if has_material_risk or has_human_direct_ask or has_human_reply_intent:
            needs_owner = "UNCERTAIN"
            cand_zone = UiZone.ACTION_QUEUE
            cand_act = (
                jev_action
                if jev_action in _REPLY_NEEDED_ACTIONS
                else RecipientAction.DECIDE_APPROVE
            )
            cand_wf = workflow_state_hint or (
                ThreadWorkflowState.NEEDS_DECISION
                if has_human_direct_ask
                else ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
            )
            reason = (
                "UNCERTAIN_WITH_RISK_ESCALATED_TO_TIER1"
                if has_material_risk
                else "UNCERTAIN_DIRECT_ASK_ESCALATED_TO_TIER1"
            )
        else:
            needs_owner = "UNCERTAIN"
            cand_zone = UiZone.BRIEFING_WAITING
            cand_act = RecipientAction.READ_KEEP_REF
            cand_wf = ThreadWorkflowState.RESOLVED
            reason = "UNCERTAIN_LOW_RISK_TO_DIGEST"
    elif jev_action == RecipientAction.ARCHIVE_IGNORE:
        if has_material_risk and not sender_is_auto:
            needs_owner = "UNCERTAIN"
            cand_zone = UiZone.ACTION_QUEUE
            cand_act = RecipientAction.DECIDE_APPROVE
            cand_wf = ThreadWorkflowState.NEEDS_DECISION
            reason = "ASYMMETRIC_RISK_BLOCKED_SILENT_SWEEP"
        else:
            needs_owner = "NO"
            cand_zone = UiZone.COLD_SCREENER if jev_zone == UiZone.COLD_SCREENER else UiZone.AUTO_SWEPT
            cand_act = RecipientAction.ARCHIVE_IGNORE
            cand_wf = ThreadWorkflowState.SWEPT
            reason = "HIGH_CONF_ARCHIVE_CLEARED"
    elif jev_action == RecipientAction.READ_KEEP_REF:
        if owner_ask_detected and not sender_is_auto:
            needs_owner = "YES"
            cand_zone = UiZone.ACTION_QUEUE
            cand_act = RecipientAction.ANSWER_QUESTION
            cand_wf = ThreadWorkflowState.NEEDS_DECISION
            reason = "OWNER_ASK_ESCALATED_FROM_READ_REF"
        elif sender_is_auto or jev_short_circuit or jev_zone == UiZone.BRIEFING_WAITING:
            needs_owner = "NO"
            cand_zone = UiZone.BRIEFING_WAITING
            cand_act = RecipientAction.READ_KEEP_REF
            cand_wf = ThreadWorkflowState.RESOLVED
            reason = "HIGH_CONF_READ_KEEP_REF_DIGEST"
        elif has_material_risk and contact_tier == RelationshipTier.VIP:
            needs_owner = "UNCERTAIN"
            cand_zone = UiZone.ACTION_QUEUE
            cand_act = RecipientAction.DECIDE_APPROVE
            cand_wf = ThreadWorkflowState.NEEDS_DECISION
            reason = "VIP_RISK_ESCALATED_FROM_READ_REF"
        else:
            needs_owner = "NO"
            cand_zone = UiZone.BRIEFING_WAITING
            cand_act = RecipientAction.READ_KEEP_REF
            cand_wf = ThreadWorkflowState.RESOLVED
            reason = "READ_KEEP_REF_DIGEST"
    else:
        # JEV action in _REPLY_NEEDED_ACTIONS
        if sender_is_auto and not is_critical_alert and "direct_ask" not in risk_flags:
            needs_owner = "NO"
            cand_zone = UiZone.BRIEFING_WAITING
            cand_act = RecipientAction.READ_KEEP_REF
            cand_wf = ThreadWorkflowState.RESOLVED
            reason = "AUTOMATED_NON_CRITICAL_TO_DIGEST"
        else:
            needs_owner = "YES"
            cand_zone = UiZone.ACTION_QUEUE
            cand_act = jev_action or RecipientAction.DECIDE_APPROVE
            cand_wf = workflow_state_hint or ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
            reason = "OWNER_ACTION_REQUIRED"

    eff_zone, eff_act, eff_wf, eff_ball = enforce_zone_action_state_invariants(
        ui_zone=cand_zone,
        recipient_action=cand_act,
        workflow_state=cand_wf,
        owner_sent_last=owner_sent_last,
    )
    eff_tier: TriageTierLabel = (
        "TIER_1_NEEDS_YOU"
        if eff_zone == UiZone.ACTION_QUEUE
        else (
            "TIER_3_CLEARED"
            if eff_zone in {UiZone.AUTO_SWEPT, UiZone.COLD_SCREENER}
            else "TIER_2_HANDLED_FOR_YOU"
        )
    )
    draft_ok = is_draft_eligible_for_thread(
        ui_zone=eff_zone,
        recipient_action=eff_act,
        to_handles=to_handles or ((sender_handle,) if sender_handle else ()),
        sender_handle=sender_handle,
        channel=channel,
        series_escalated_non_reply=(sender_is_auto and is_critical_alert),
    )
    if eff_zone == UiZone.ACTION_QUEUE and not draft_ok and eff_wf == ThreadWorkflowState.READY_TO_SEND:
        eff_wf = ThreadWorkflowState.NEEDS_DECISION

    return TriagePolicyDecision(
        needs_owner=needs_owner,
        risk_flags=risk_flags,
        tier_label=eff_tier,
        ui_zone=eff_zone,
        recipient_action=eff_act,
        workflow_state=eff_wf,
        urgency_tier=UrgencyTier.HIGH if is_critical_alert or contact_tier == RelationshipTier.VIP else urgency_tier,
        ball_in_court=eff_ball,
        draft_eligible=draft_ok,
        sender_is_automated=sender_is_auto,
        reason=reason,
        fingerprint=fingerprint,
        series_key=series_key,
        series_severity=series_severity,
    )


def evaluate_monotonic_reopen_promotion(
    *,
    current_ui_zone: UiZone,
    new_inbound_reply: bool = False,
    tier_upgraded_to_active: bool = False,
    related_situation_open: bool = False,
    deadline_approaching: bool = False,
    commitment_linked: bool = False,
    manual_this_needed_me: bool = False,
) -> tuple[bool, str | None]:
    """Check model-free reopen triggers; promotions move monotonically toward ACTION_QUEUE."""
    if current_ui_zone == UiZone.ACTION_QUEUE:
        return (False, None)
    triggers: list[str] = []
    if manual_this_needed_me:
        triggers.append("MANUAL_THIS_NEEDED_ME")
    if new_inbound_reply:
        triggers.append("REOPEN_NEW_INBOUND_REPLY")
    if tier_upgraded_to_active:
        triggers.append("REOPEN_TIER_UPGRADED")
    if related_situation_open:
        triggers.append("REOPEN_RELATED_SITUATION_OPEN")
    if deadline_approaching:
        triggers.append("REOPEN_DEADLINE_APPROACHING")
    if commitment_linked:
        triggers.append("REOPEN_COMMITMENT_LINKED")
    if not triggers:
        return (False, None)
    return (True, "+".join(triggers))


_SOURCE_HOST_LABELS: Final[dict[str, str]] = {
    "console.cloud.google.com": "Open Google Cloud",
    "myaccount.google.com": "Open Google Account",
    "payments.google.com": "Open Google Payments",
    "admin.google.com": "Open Google Admin",
    "play.google.com": "Open Google Play",
    "developers.facebook.com": "Open Meta Developers",
    "business.facebook.com": "Open Meta Business",
    "bimacentral.camsrepository.com": "Open Bima Central",
}
_URL_CANDIDATE_RE = re.compile(r"https://[^\s<>\"'\]\)]+", re.IGNORECASE)
_HOST_EXTRACT_RE = re.compile(r"^https://([a-z0-9.-]+)(?::\d+)?(?:/|$)", re.IGNORECASE)


def classify_card_kind(
    *,
    ui_zone: UiZone,
    draft_eligible: bool,
    sender_is_automated: bool = False,
    series_key: str | None = None,
    risk_flags: Sequence[str] = (),
) -> CardKind:
    """Classify a thread into `REPLY`, `ALERT`, or `INFO` for type-aware UI surfaces (`PROC-U06`)."""
    if ui_zone in {UiZone.BRIEFING_WAITING, UiZone.AUTO_SWEPT, UiZone.COLD_SCREENER}:
        return CardKind.INFO
    if draft_eligible and not sender_is_automated:
        return CardKind.REPLY
    if sender_is_automated or series_key or "critical_state_change" in risk_flags or not draft_eligible:
        return CardKind.ALERT
    return CardKind.REPLY


def series_group_key_for_thread(
    *,
    thread_id: str,
    subject: str,
    sender_handle: str,
    overlay_meta: Mapping[str, Any],
) -> str:
    """Return canonical grouping key (`series_key`, `triage_fingerprint`, or normalized subject+sender)."""
    sk = str(overlay_meta.get("series_key") or "").strip()
    if sk:
        return sk
    fp = str(overlay_meta.get("triage_fingerprint") or "").strip()
    if fp:
        return f"fp:{fp}"
    subj_norm = _RE_WHITESPACE.sub(" ", _RE_SUBJECT_PREFIX.sub("", subject or "").strip().lower())
    dom = _canon_email(sender_handle).rsplit("@", 1)[-1]
    if subj_norm:
        return f"subj:{dom}:{subj_norm[:80]}"
    return f"thr:{thread_id}"


@dataclass(frozen=True, slots=True)
class ThreadSeriesGroup:
    """Grouped lead + similar member threads sorted newest-first (`PROC-U07`)."""

    group_key: str
    lead: Any
    members: tuple[Any, ...]
    member_count: int


def group_similar_threads(threads: Sequence[Any]) -> tuple[ThreadSeriesGroup, ...]:
    """Group threads sharing `series_key` or normalized subject/sender, keeping non-superseded lead first."""
    buckets: dict[str, list[Any]] = {}
    for thr in threads:
        ov = getattr(thr, "overlay_meta", {}) or {}
        gk = series_group_key_for_thread(
            thread_id=str(getattr(thr, "thread_id", "")),
            subject=str(getattr(thr, "subject", "") or ""),
            sender_handle=str(ov.get("sender_handle") or ""),
            overlay_meta=ov,
        )
        buckets.setdefault(gk, []).append(thr)

    groups: list[ThreadSeriesGroup] = []
    for gk, items in buckets.items():
        items_sorted = sorted(
            items,
            key=lambda x: (
                0 if not (getattr(x, "overlay_meta", {}) or {}).get("series_superseded_by") else 1,
                -float(
                    getattr(x, "updated_at_utc").timestamp()
                    if isinstance(getattr(x, "updated_at_utc", None), datetime)
                    else 0.0
                ),
            ),
        )
        lead = items_sorted[0]
        # Display order inside "Similar emails": newest first
        members_newest = tuple(
            sorted(
                items_sorted,
                key=lambda x: (
                    getattr(x, "updated_at_utc").timestamp()
                    if isinstance(getattr(x, "updated_at_utc", None), datetime)
                    else 0.0
                ),
                reverse=True,
            )
        )
        declared = int((getattr(lead, "overlay_meta", {}) or {}).get("series_member_count") or 0)
        groups.append(
            ThreadSeriesGroup(
                group_key=gk,
                lead=lead,
                members=members_newest,
                member_count=max(len(members_newest), declared),
            )
        )

    groups.sort(
        key=lambda g: (
            getattr(g.lead, "updated_at_utc").timestamp()
            if isinstance(getattr(g.lead, "updated_at_utc", None), datetime)
            else 0.0
        ),
        reverse=True,
    )
    return tuple(groups)


def compute_snooze_resurface_utc(
    now_utc: datetime,
    preset: SnoozePreset,
    *,
    utc_offset_minutes: int = 330,
) -> datetime:
    """Compute next UTC resurface timestamp for a validated `SnoozePreset` (`ClockPort`-safe)."""
    tz = timezone(timedelta(minutes=utc_offset_minutes))
    local_now = now_utc.astimezone(tz)
    if preset == SnoozePreset.TODAY_1800:
        cand = local_now.replace(hour=18, minute=0, second=0, microsecond=0)
        if cand <= local_now:
            cand = cand + timedelta(days=1)
        return cand.astimezone(timezone.utc)
    if preset == SnoozePreset.TOMORROW_0900:
        cand = (local_now + timedelta(days=1)).replace(hour=9, minute=0, second=0, microsecond=0)
        return cand.astimezone(timezone.utc)
    # SnoozePreset.NEXT_MONDAY_0900
    days_ahead = (7 - local_now.weekday()) % 7
    if days_ahead == 0:
        days_ahead = 7
    cand = (local_now + timedelta(days=days_ahead)).replace(hour=9, minute=0, second=0, microsecond=0)
    return cand.astimezone(timezone.utc)


def _is_host_allowed_for_sender(host_low: str, sender_dom: str) -> bool:
    if not host_low or "@" in host_low:
        return False
    if host_low in _ALLOWLISTED_SOURCE_CONSOLE_HOSTS:
        return True
    if not sender_dom or "." not in sender_dom:
        return False
    base_parts = sender_dom.split(".")
    reg_dom = ".".join(base_parts[-2:]) if len(base_parts) >= 2 else sender_dom
    if host_low == sender_dom or host_low.endswith(f".{reg_dom}") or host_low == reg_dom:
        # Exclude unsubscribe / tracking / redirector subdomains
        if any(bad in host_low for bad in ("unsubscribe", "track.", "click.", "links.")):
            return False
        return True
    return False


def extract_safe_source_url(
    body_text: str,
    *,
    sender_handle: str = "",
    external_thread_id: str | None = None,
) -> tuple[str, str]:
    """Extract an allowlisted `https://` action URL or fall back cleanly to Gmail thread link."""
    sender_c = _canon_email(sender_handle)
    sender_dom = sender_c.rsplit("@", 1)[1] if "@" in sender_c else ""
    fallback_tid = (external_thread_id or "").strip()
    gmail_fallback = (
        f"https://mail.google.com/mail/u/0/#all/{fallback_tid}"
        if fallback_tid and not fallback_tid.startswith(("thr:", "ext:"))
        else "https://mail.google.com/mail/u/0/#inbox"
    )
    fallback_label = "Open Gmail thread"

    candidates = _URL_CANDIDATE_RE.findall(body_text or "")
    for raw_url in candidates:
        cleaned = raw_url.rstrip(".,;:!?)")
        if "@" in cleaned.split("/", 3)[2] if len(cleaned.split("/")) > 2 else False:
            continue
        m = _HOST_EXTRACT_RE.match(cleaned)
        if m is None:
            continue
        host_low = m.group(1).lower()
        low_url = cleaned.lower()
        if any(skip in low_url for skip in ("unsubscribe", "optout", "privacy-policy", "terms-of-service")):
            continue
        if _is_host_allowed_for_sender(host_low, sender_dom):
            label = _SOURCE_HOST_LABELS.get(host_low) or f"Open {host_low}"
            return (cleaned, label)
    return (gmail_fallback, fallback_label)


def extract_alert_timeline_steps(subjects: Sequence[str]) -> tuple[str, ...]:
    """Build compact monotonic progress chips (e.g. `50% -> 80% -> 100% paused`) for an alert series."""
    steps: list[tuple[int, str]] = []
    seen_labels: set[str] = set()
    for subj in subjects:
        low = (subj or "").lower()
        m = _RE_SPEND_CAP_PCT.search(subj or "")
        if "service paused" in low or ("100%" in low and "spend cap" in low):
            lbl = "100% paused"
            sev = 100
        elif m is not None:
            pct = int(m.group(1))
            lbl = f"{pct}% spend cap"
            sev = pct
        elif "verification is in progress" in low or "in progress" in low:
            lbl = "In progress"
            sev = 95
        elif "verification is complete" in low or "is complete" in low or "has been completed" in low:
            lbl = "Complete"
            sev = 110
        elif "action required" in low or "action advised" in low:
            lbl = "Action required"
            sev = 90
        else:
            continue
        if lbl not in seen_labels:
            seen_labels.add(lbl)
            steps.append((sev, lbl))
    steps.sort(key=lambda item: item[0])
    return tuple(lbl for _, lbl in steps)


_RE_DSN_BOUNCE_SENDER: Final = re.compile(
    r"^(?:mailer-daemon|postmaster)(?:[+._-][a-z0-9._-]*)?@",
    re.IGNORECASE,
)
_RE_DSN_BOUNCE_SUBJECT: Final = re.compile(
    r"(?:^(?:undeliverable|undelivered\s+mail|delivery\s+status\s+notification|mail\s+delivery\s+failed|"
    r"returned\s+mail|failure\s+notice)\b|\bdelivery\s+status\s+notification\s*\((?:failure|delay)\))",
    re.IGNORECASE,
)
_RE_DSN_BOUNCE_BODY: Final = re.compile(
    r"(?:\baddress\s+not\s+found\b.*?\b550\s+5\.1\.1\b|\byour\s+message\s+wasn['’]?t\s+delivered\s+to\b|"
    r"\bfinal-recipient:\s*rfc822;)",
    re.IGNORECASE | re.DOTALL,
)
_RE_BOUNCED_EMAIL_EXTRACT: Final = re.compile(
    r"(?:wasn['’]?t\s+delivered\s+to\s+|delivery\s+to\s+the\s+following\s+recipient(?:s)?\s+failed[:\s]+|"
    r"final-recipient:\s*rfc822;\s*)([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})",
    re.IGNORECASE,
)
_RE_QUOTE_TRAILER: Final = re.compile(
    r"(?:\n\s*On\s+.{8,140}?\s+wrote:\s*\n.*|\n\s*-{3,}\s*Original\s+Message\s*-{3,}.*|"
    r"\n\s*From:\s+.+\n\s*Sent:\s+.+)",
    re.IGNORECASE | re.DOTALL,
)


def is_delivery_bounce_notice(
    sender_handle: str,
    subject: str,
    body_text: str = "",
    headers_map: Mapping[str, str] | None = None,
) -> bool:
    """`PROC-C13`: detect automated RFC 3464 / `mailer-daemon@` DSN delivery bounce notices."""
    sender_c = _canon_email(sender_handle)
    if sender_c and _RE_DSN_BOUNCE_SENDER.search(sender_c) is not None:
        return True
    if headers_map:
        for hk, hv in headers_map.items():
            hkl = hk.strip().lower()
            hvl = (hv or "").lower()
            if hkl == "x-failed-recipients" and "@" in hvl:
                return True
            if hkl == "content-type" and ("delivery-status" in hvl or "report-type=delivery-status" in hvl):
                return True
    if (not sender_c or is_automated_or_noreply_handle(sender_c)) and (
        _RE_DSN_BOUNCE_SUBJECT.search(subject or "") is not None
        or _RE_DSN_BOUNCE_BODY.search(body_text or "") is not None
    ):
        return True
    return False


def extract_bounced_recipient_handles(
    body_text: str,
    headers_map: Mapping[str, str] | None = None,
) -> tuple[str, ...]:
    """Extract canonicalized recipient handles that failed delivery from a DSN bounce notice."""
    found: list[str] = []
    if headers_map:
        for hk, hv in headers_map.items():
            if hk.strip().lower() == "x-failed-recipients":
                for tok in re.findall(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", hv or ""):
                    c = tok.strip().lower()
                    if c and c not in found:
                        found.append(c)
    for m in _RE_BOUNCED_EMAIL_EXTRACT.finditer(body_text or ""):
        c = m.group(1).strip().lower()
        if c and c not in found:
            found.append(c)
    return tuple(found)


def extract_clean_delta_and_reference(raw_text: str, *, max_delta_chars: int = 140) -> tuple[str, str]:
    """Return `(one_line_delta, clean_reference_text)` with quoted reply chains stripped (`0` I/O)."""
    txt = (raw_text or "").replace("\r\n", "\n").strip()
    if not txt:
        return ("", "")
    unquoted = _RE_QUOTE_TRAILER.sub("", txt)
    lines = [ln.strip() for ln in unquoted.split("\n") if not ln.lstrip().startswith(">")]
    ref_clean = "\n".join(ln for ln in lines if ln).strip() or txt[:1200]
    if len(ref_clean) > 2200:
        ref_clean = ref_clean[:2197].rstrip() + "..."
    body_lines: list[str] = []
    for ln in lines:
        if not ln:
            continue
        low = ln.lower().rstrip(",:!")
        if len(body_lines) == 0 and re.match(r"^(?:hi|hello|dear|good\s+(?:morning|afternoon|evening))\b", low) and len(ln) < 42:
            continue
        if low in {"thanks", "thank you", "regards", "best regards", "warm regards", "sincerely"}:
            break
        body_lines.append(ln)
    joined = _RE_WHITESPACE.sub(" ", " ".join(body_lines) if body_lines else ref_clean).strip()
    if len(joined) > max_delta_chars:
        delta = joined[: max_delta_chars - 1].rstrip() + "…"
    else:
        delta = joined
    return (delta, ref_clean)


@dataclass(frozen=True, slots=True)
class ProgressiveMilestoneItem:
    """Shared Mobile & Desktop 3-layer progressive disclosure row (`PROC-C13` / `PROC-U09` / `PROC-U10`)."""

    milestone_id: str
    thread_id: str
    date_label: str
    badge_label: str
    sender_label: str
    delta_line: str
    reference_text: str
    source_url: str = ""
    card_url: str = ""
    reopen_url: str = ""
    repeat_count: int = 1
    collapsed_items: tuple[str, ...] = ()
    bounced_handles: tuple[str, ...] = ()
    is_current: bool = False
    can_reopen: bool = False


def _fmt_short_date(dt_val: Any) -> str:
    if isinstance(dt_val, datetime):
        return dt_val.strftime("%b %d")
    s = str(dt_val or "").strip()
    return s[:10] if s else ""


def build_progressive_series_milestones(
    members: Sequence[Mapping[str, Any]],
    *,
    active_thread_id: str = "",
) -> tuple[ProgressiveMilestoneItem, ...]:
    """Collapse `×N` identical repeated alert/notice threads into scannable Layer-2 milestones (newest-first)."""
    if not members:
        return ()
    buckets: list[list[Mapping[str, Any]]] = []
    bucket_keys: list[str] = []
    index_by_stem: dict[str, int] = {}

    for idx, item in enumerate(members):
        tid = str(item.get("thread_id") or f"m_{idx}")
        subj = str(item.get("subject") or "").strip()
        stem = _RE_WHITESPACE.sub(" ", _RE_SUBJECT_PREFIX.sub("", subj).strip().lower())
        is_lead_or_cur = (idx == 0) or (tid == active_thread_id)
        if is_lead_or_cur or not stem:
            buckets.append([item])
            bucket_keys.append(f"lead:{tid}")
            continue
        existing_idx = index_by_stem.get(stem)
        if existing_idx is not None:
            buckets[existing_idx].append(item)
        else:
            index_by_stem[stem] = len(buckets)
            buckets.append([item])
            bucket_keys.append(stem)

    out: list[ProgressiveMilestoneItem] = []
    for b_idx, grp in enumerate(buckets):
        head = grp[0]
        tid = str(head.get("thread_id") or f"ms_{b_idx}")
        subj = str(head.get("subject") or tid)
        raw_body = str(head.get("raw_body") or "")
        delta, ref_txt = extract_clean_delta_and_reference(raw_body or subj)
        if not delta:
            delta = subj[:140]
        if subj and subj.lower() not in ref_txt.lower()[:160]:
            ref_full = f"Subject: {subj}\n\n{ref_txt}" if ref_txt else f"Subject: {subj}"
        else:
            ref_full = ref_txt or subj
        if len(grp) == 1:
            d_lbl = str(head.get("occurred_short") or _fmt_short_date(head.get("occurred_at_utc")))
            b_lbl = str(head.get("state_label") or "Related")
            collapsed: tuple[str, ...] = ()
        else:
            newest_d = str(grp[0].get("occurred_short") or _fmt_short_date(grp[0].get("occurred_at_utc")))
            oldest_d = str(grp[-1].get("occurred_short") or _fmt_short_date(grp[-1].get("occurred_at_utc")))
            d_lbl = f"{oldest_d} – {newest_d}" if oldest_d and oldest_d != newest_d else newest_d
            b_lbl = "Repeated reminder"
            collapsed = tuple(
                f"{str(g.get('occurred_short') or _fmt_short_date(g.get('occurred_at_utc')))} · {str(g.get('subject') or '')}"
                for g in grp
            )
        is_cur = any(str(g.get("thread_id") or "") == active_thread_id for g in grp)
        out.append(
            ProgressiveMilestoneItem(
                milestone_id=f"ser_{b_idx}_{tid[:10]}",
                thread_id=tid,
                date_label=d_lbl,
                badge_label=b_lbl,
                sender_label=str(head.get("sender_label") or ""),
                delta_line=delta,
                reference_text=ref_full,
                source_url=str(head.get("source_url") or ""),
                card_url=str(head.get("card_url") or ""),
                reopen_url=str(head.get("reopen_url") or ""),
                repeat_count=len(grp),
                collapsed_items=collapsed,
                is_current=is_cur,
                can_reopen=bool(head.get("can_reopen", not is_cur)),
            )
        )
    return tuple(out)


def build_progressive_conversation_milestones(
    events: Sequence[Mapping[str, Any]],
    *,
    thread_id: str,
    source_url: str = "",
) -> tuple[tuple[str, ...], tuple[ProgressiveMilestoneItem, ...], tuple[str, ...]]:
    """Build `(story_steps, milestones_newest_first, all_bounced_handles)` for a conversation thread (`PROC-C13`)."""
    if not events:
        return ((), (), ())

    turns: list[dict[str, Any]] = []
    all_bounced: list[str] = []

    for idx, ev in enumerate(events):
        s_handle = str(ev.get("sender_handle") or "")
        subj = str(ev.get("subject") or "")
        body = str(ev.get("body_text") or "")
        hdrs = ev.get("headers_map")
        hdr_map = hdrs if isinstance(hdrs, Mapping) else None
        if is_delivery_bounce_notice(s_handle, subj, body, hdr_map):
            b_addrs = extract_bounced_recipient_handles(body, hdr_map)
            for ba in b_addrs:
                if ba not in all_bounced:
                    all_bounced.append(ba)
            for prev in reversed(turns):
                if prev["is_outbound"]:
                    existing_b = list(prev["bounced_handles"])
                    for ba in b_addrs:
                        if ba not in existing_b:
                            existing_b.append(ba)
                    if not b_addrs and "undelivered recipient" not in existing_b:
                        existing_b.append("undelivered recipient")
                    prev["bounced_handles"] = existing_b
                    break
            continue

        dir_str = str(ev.get("direction") or "INBOUND").upper()
        is_out = dir_str in {"OUTBOUND", "SMB_ECHO"} or bool(ev.get("is_owner"))
        delta, ref_txt = extract_clean_delta_and_reference(body or subj)
        d_short = str(ev.get("occurred_short") or _fmt_short_date(ev.get("occurred_at_utc")))
        speaker = str(ev.get("sender_label") or s_handle or ("You" if is_out else "Sender"))
        turns.append(
            {
                "idx": idx,
                "event_id": str(ev.get("event_id") or f"ev_{idx}"),
                "is_outbound": is_out,
                "date_short": d_short,
                "speaker": "You" if is_out else speaker,
                "delta": delta or subj[:140] or "(no text)",
                "ref_txt": ref_txt or body or subj,
                "bounced_handles": [],
            }
        )

    if not turns:
        # Pure DSN thread fallback
        last_ev = events[-1]
        delta_fb, ref_fb = extract_clean_delta_and_reference(str(last_ev.get("body_text") or ""))
        ms_fb = ProgressiveMilestoneItem(
            milestone_id=f"dsn_{thread_id[:10]}",
            thread_id=thread_id,
            date_label=_fmt_short_date(last_ev.get("occurred_at_utc")),
            badge_label="Delivery Bounce",
            sender_label=str(last_ev.get("sender_label") or "mailer-daemon"),
            delta_line=delta_fb or "Delivery failure notice",
            reference_text=ref_fb,
            source_url=source_url,
            bounced_handles=tuple(all_bounced),
            is_current=True,
        )
        return (("Delivery failed",), (ms_fb,), tuple(all_bounced))

    # Layer 1: Story-so-far progression chips (chronological: First -> Last Outbound -> Latest Turn)
    story: list[str] = []
    first_t = turns[0]
    story.append(f"{first_t['date_short']} Opened".strip())
    last_out = next((t for t in reversed(turns) if t["is_outbound"]), None)
    if last_out is not None and last_out is not first_t:
        b_cnt = len(last_out["bounced_handles"])
        b_tag = f" (⚠ {b_cnt} bounced)" if b_cnt else ""
        story.append(f"{last_out['date_short']} You replied{b_tag}".strip())
    elif last_out is first_t and last_out["bounced_handles"]:
        story[-1] = f"{first_t['date_short']} You sent (⚠ {len(last_out['bounced_handles'])} bounced)".strip()
    newest_t = turns[-1]
    if newest_t is not first_t and newest_t is not last_out:
        spk_short = str(newest_t["speaker"]).split("<")[0].strip().split("@")[0][:22]
        story.append(f"{newest_t['date_short']} {spk_short} replied".strip())

    def _to_item(t_obj: Mapping[str, Any], badge: str) -> ProgressiveMilestoneItem:
        b_list = tuple(str(x) for x in t_obj["bounced_handles"])
        ref = str(t_obj["ref_txt"])
        if b_list:
            ref = f"[Delivery Warning — Undelivered to: {', '.join(b_list)}]\n\n{ref}"
        return ProgressiveMilestoneItem(
            milestone_id=f"turn_{t_obj['event_id']}",
            thread_id=thread_id,
            date_label=str(t_obj["date_short"]),
            badge_label=badge,
            sender_label=str(t_obj["speaker"]),
            delta_line=str(t_obj["delta"]),
            reference_text=ref,
            source_url=source_url,
            bounced_handles=b_list,
            is_current=(t_obj is newest_t),
        )

    # Layer 2: Newest-first scannable milestones (collapse middle turns if > 4)
    if len(turns) <= 4:
        ms_list: list[ProgressiveMilestoneItem] = []
        for pos, t_obj in enumerate(reversed(turns)):
            if pos == 0:
                b_lbl = "You sent last" if t_obj["is_outbound"] else "Latest reply"
            elif t_obj is first_t:
                b_lbl = "Thread opened"
            else:
                b_lbl = "Your turn" if t_obj["is_outbound"] else "Reply"
            ms_list.append(_to_item(t_obj, b_lbl))
        return (tuple(story), tuple(ms_list), tuple(all_bounced))

    keep_indices: set[int] = {0, len(turns) - 1}
    last_out_pos = next((i for i in range(len(turns) - 1, -1, -1) if turns[i]["is_outbound"]), None)
    last_inb_pos = next((i for i in range(len(turns) - 1, -1, -1) if not turns[i]["is_outbound"]), None)
    if last_out_pos is not None:
        keep_indices.add(last_out_pos)
    if last_inb_pos is not None:
        keep_indices.add(last_inb_pos)

    ordered_kept = sorted(keep_indices, reverse=True)
    middle_turns = [turns[i] for i in range(len(turns) - 1, -1, -1) if i not in keep_indices]

    ms_out: list[ProgressiveMilestoneItem] = []
    inserted_middle = False
    for k_idx in ordered_kept:
        if k_idx == 0 and middle_turns and not inserted_middle:
            newest_m = middle_turns[0]["date_short"]
            oldest_m = middle_turns[-1]["date_short"]
            span_lbl = f"{oldest_m} – {newest_m}" if oldest_m and oldest_m != newest_m else newest_m
            ms_out.append(
                ProgressiveMilestoneItem(
                    milestone_id=f"mid_{thread_id[:10]}",
                    thread_id=thread_id,
                    date_label=span_lbl,
                    badge_label="Earlier turns",
                    sender_label="Conversation history",
                    delta_line=f"{len(middle_turns)} intermediate message(s) collapsed",
                    reference_text="\n\n---\n\n".join(
                        f"[{m['date_short']} · {m['speaker']}]\n{m['ref_txt']}" for m in middle_turns[:8]
                    ),
                    source_url=source_url,
                    repeat_count=len(middle_turns),
                    collapsed_items=tuple(
                        f"{m['date_short']} · {m['speaker']}: {m['delta']}" for m in middle_turns
                    ),
                )
            )
            inserted_middle = True
        t_obj = turns[k_idx]
        if k_idx == len(turns) - 1:
            b_lbl = "You sent last" if t_obj["is_outbound"] else "Latest reply"
        elif k_idx == 0:
            b_lbl = "Thread opened"
        elif t_obj["is_outbound"]:
            b_lbl = "Your last turn"
        else:
            b_lbl = "Latest inbound"
        ms_out.append(_to_item(t_obj, b_lbl))

    return (tuple(story), tuple(ms_out), tuple(all_bounced))


@dataclass(frozen=True, slots=True)
class DefaultReplyRecipients:
    """Pure recipient derivation result for `PROC-C15` Default Reply-All (`v2.0.15`)."""

    to_handles: tuple[str, ...]
    cc_handles: tuple[str, ...]
    is_reply_all: bool
    total_eligible_count: int


def compute_default_reply_all_recipients(
    *,
    sender_handle: str,
    thread_to_handles: Sequence[str] = (),
    thread_cc_handles: Sequence[str] = (),
    self_aliases: Sequence[str] = (),
    bounced_recipients: Sequence[str] = (),
    excluded_handles: Sequence[str] = (),
    is_bcc_recipient: bool = False,
    is_private_1to1: bool = False,
    reply_all_requested: bool = True,
) -> DefaultReplyRecipients:
    """Derive default Reply-All `To`/`Cc` handles while enforcing BCC, 1:1, self-alias, bounce & exclusion locks (`PROC-C15` / `PROC-C16`)."""
    self_set = {_canon_email(a) for a in self_aliases if _canon_email(a)}
    bounce_set = {_canon_email(b) for b in bounced_recipients if _canon_email(b)}
    excluded_set = {_canon_email(e) for e in excluded_handles if _canon_email(e)}

    def _eligible_email(
        raw: str,
        *,
        allow_placeholder: bool = False,
        ignore_excluded: bool = False,
    ) -> str:
        c = _canon_email(raw)
        if not c:
            return ""
        if not allow_placeholder and c == "counterparty@example.com":
            return ""
        if c in self_set or c in bounce_set:
            return ""
        if not ignore_excluded and c in excluded_set:
            return ""
        if is_automated_or_noreply_handle(c) or is_allowlisted_portal_console_sender(c):
            return ""
        local_part = c.partition("@")[0]
        if local_part in {"mailer-daemon", "postmaster"}:
            return ""
        return c

    primary_to = _eligible_email(sender_handle)
    if not primary_to:
        for cand_to in thread_to_handles:
            primary_to = _eligible_email(cand_to)
            if primary_to:
                break
    if not primary_to:
        # Keep primary sender (or sole To recipient) when excluding it would leave to_handles empty
        primary_to = _eligible_email(sender_handle, ignore_excluded=True)
        if not primary_to:
            for cand_to in thread_to_handles:
                primary_to = _eligible_email(cand_to, ignore_excluded=True)
                if primary_to:
                    break
    if not primary_to:
        fallback_sender = _canon_email(sender_handle)
        if (
            fallback_sender
            and fallback_sender != "counterparty@example.com"
            and fallback_sender not in self_set
        ):
            primary_to = fallback_sender
        else:
            for cand_to in thread_to_handles:
                fb_to = _canon_email(cand_to)
                if fb_to and fb_to not in self_set and fb_to not in excluded_set:
                    primary_to = fb_to
                    break
            if not primary_to:
                for cand_to in thread_to_handles:
                    fb_to = _canon_email(cand_to)
                    if fb_to and fb_to not in self_set:
                        primary_to = fb_to
                        break
            if not primary_to and fallback_sender:
                primary_to = fallback_sender

    full_to: list[str] = []
    seen: set[str] = set()
    if primary_to:
        full_to.append(primary_to)
        seen.add(primary_to)
    for raw_to in thread_to_handles:
        eh = _eligible_email(raw_to)
        if eh and eh not in seen:
            full_to.append(eh)
            seen.add(eh)

    full_cc: list[str] = []
    for raw_cc in thread_cc_handles:
        eh = _eligible_email(raw_cc)
        if eh and eh not in seen:
            full_cc.append(eh)
            seen.add(eh)

    if is_bcc_recipient or is_private_1to1:
        locked_to = (primary_to,) if primary_to else ()
        return DefaultReplyRecipients(
            to_handles=locked_to,
            cc_handles=(),
            is_reply_all=False,
            total_eligible_count=len(locked_to),
        )

    total_eligible = len(full_to) + len(full_cc)
    if not reply_all_requested:
        only_to = (primary_to,) if primary_to else ()
        return DefaultReplyRecipients(
            to_handles=only_to,
            cc_handles=(),
            is_reply_all=False,
            total_eligible_count=max(len(only_to), total_eligible),
        )

    is_ra = (len(full_to) + len(full_cc)) > 1 or len(full_cc) > 0
    return DefaultReplyRecipients(
        to_handles=tuple(full_to),
        cc_handles=tuple(full_cc),
        is_reply_all=is_ra,
        total_eligible_count=total_eligible,
    )


__all__ = [
    "NeedsOwnerVerdict",
    "TriageTierLabel",
    "TriagePolicyDecision",
    "DefaultReplyRecipients",
    "ThreadSeriesGroup",
    "ProgressiveMilestoneItem",
    "extract_triage_risk_flags",
    "compute_triage_fingerprint",
    "compute_default_reply_all_recipients",
    "extract_alert_series_info",
    "is_series_terminal_notice",
    "choose_series_lead",
    "SeriesLeadChoice",
    "is_automated_or_noreply_handle",
    "is_allowlisted_portal_console_sender",
    "is_critical_actionable_alert",
    "is_delivery_bounce_notice",
    "extract_bounced_recipient_handles",
    "extract_clean_delta_and_reference",
    "build_progressive_series_milestones",
    "build_progressive_conversation_milestones",
    "is_draft_eligible_for_thread",
    "enforce_zone_action_state_invariants",
    "evaluate_triage_policy",
    "evaluate_monotonic_reopen_promotion",
    "classify_card_kind",
    "series_group_key_for_thread",
    "group_similar_threads",
    "compute_snooze_resurface_utc",
    "extract_safe_source_url",
    "extract_alert_timeline_steps",
]
