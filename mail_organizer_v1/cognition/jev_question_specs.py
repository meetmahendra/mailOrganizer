# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Complete `JEV-01..04` (`QuestionSpec`) catalogue, Coarse-to-Fine builder & response parsers (`STEP_04C` § 2 `PROC-C02`)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import re
from typing import Any, Final, Literal

from pydantic import BaseModel, ConfigDict

from core_platform.app.llm.base import DecisionResult, MultiQuestionDecisionResult
from core_platform.app.llm.gateway import QuestionSpec

from mail_organizer_v1.contracts.enums import (
    ColdSubkind,
    DekScope,
    EpistemicMode,
    JevEscalateConfMin,
    JevMarginMin,
    JevShortCircuitConfMin,
    PastDisposition,
    PriorityLane,
    RecipientAction,
    RecipientRole,
    RelationshipTier,
    SituationMutationType,
    StaffChaseStatus,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import JevTriageResult

ToneFlagLiteral = Literal["NEUTRAL", "HOSTILE", "BEREAVEMENT"]
WaPolicyLiteral = Literal["BUSINESS_IN_SCOPE", "OFF_TOPIC_REFUSE"]
ChaseAnsLiteral = Literal["COMPLETE_ANSWER", "PARTIAL_ACK", "AMOUNT_MISMATCH", "AMBIGUOUS_TARGET"]

JEV02_CORROBORATION_CONF_MIN: Final[float] = 0.90
JEV03_UNSUBSCRIBED_CONF_MIN: Final[float] = 0.80
MAX_SINGLE_STEP_ACTION_CHOICES: Final[int] = 12

_OBLIGATION_OR_QUESTION_CUE_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:\?|"
    r"(?:^|[.!\n]\s*)(?:are|is|do|did|does|can|could|will|would|shall|should|have|has|when|where|what|who|which|how)\s+"
    r"(?:you|we|u|i|there|it|they|this|that)\b|"
    r"\b(?:please\s+(?:confirm|approve|send|share|review|advise|respond|revert|reply|let\s+me\s+know)"
    r"|let\s+(?:me|us)\s+know"
    r"|can\s+you|can\s+we|could\s+you|would\s+you|by\s+(?:eod|cob|tomorrow|friday|monday)"
    r"|action\s+required|approval\s+needed|need\s+your\s+sign[- ]?off)\b)",
    re.IGNORECASE,
)

# ============================================================================
# Canonical JEV-01..04 Choice Dictionaries
# ============================================================================

JEV01_ROLE_CHOICES: Final[dict[str, str]] = {
    RecipientRole.PRIMARY.value: "Account owner is the primary decision-maker or direct actionee.",
    RecipientRole.COLLABORATOR.value: "Peer collaborator co-owning part of the thread.",
    RecipientRole.SUBORDINATE_OWNED.value: "Subordinate is in To: while owner supervises on Cc:/To:.",
    RecipientRole.OBSERVER_CC.value: "Informational observer on Cc: with no direct action.",
}

JEV01_ACTION_CHOICES: Final[dict[str, str]] = {
    RecipientAction.DECIDE_APPROVE.value: "Approve, reject, or make an authoritative decision.",
    RecipientAction.ANSWER_QUESTION.value: "Answer a factual, commercial, or operational question.",
    RecipientAction.COMMIT_DELIVERABLE.value: "Commit to delivering an artifact, action, or milestone.",
    RecipientAction.DELEGATE_OR_CHASE.value: "Delegate to staff or chase a missing internal update.",
    RecipientAction.CASCADE_TO_TEAM.value: "Reword and cascade executive/client direction to team.",
    RecipientAction.WEIGH_IN_TIEBREAK.value: "Resolve peer deadlock, fact conflict, or escalation.",
    RecipientAction.REVIEW_DOCUMENT.value: "Review attached document, contract, or spreadsheet.",
    RecipientAction.ACKNOWLEDGE_RECEIPT.value: "Simple receipt acknowledgment with zero new asks.",
    RecipientAction.READ_KEEP_REF.value: "Informational reference update requiring no reply.",
    RecipientAction.ARCHIVE_IGNORE.value: "Noise, solicitation, or irrelevant message to sweep.",
}

JEV01_COARSE_ACTION_FAMILIES: Final[dict[str, tuple[str, ...]]] = {
    "DIRECT_EXECUTION": (
        RecipientAction.DECIDE_APPROVE.value,
        RecipientAction.ANSWER_QUESTION.value,
        RecipientAction.COMMIT_DELIVERABLE.value,
        RecipientAction.REVIEW_DOCUMENT.value,
    ),
    "MANAGERIAL_TEAM": (
        RecipientAction.DELEGATE_OR_CHASE.value,
        RecipientAction.CASCADE_TO_TEAM.value,
        RecipientAction.WEIGH_IN_TIEBREAK.value,
    ),
    "PASSIVE_OR_SWEEP": (
        RecipientAction.ACKNOWLEDGE_RECEIPT.value,
        RecipientAction.READ_KEEP_REF.value,
        RecipientAction.ARCHIVE_IGNORE.value,
    ),
}

JEV01_URGENCY_CHOICES: Final[dict[str, str]] = {
    UrgencyTier.CRITICAL_CUTOFF.value: "Hard SLA, statutory, or today business-cutoff deadline.",
    UrgencyTier.HIGH.value: "High business priority, VIP, or near-term blocker.",
    UrgencyTier.NORMAL.value: "Standard business turnaround.",
    UrgencyTier.LOW.value: "Low-urgency informational or background item.",
}

JEV01_DEK_SCOPE_CHOICES: Final[dict[str, str]] = {
    DekScope.WORK.value: "Organizational, professional, client, vendor, or team matter.",
    DekScope.PERSONAL.value: "Strictly private personal, family, medical, or household matter.",
}

JEV01_COLD_KIND_CHOICES: Final[dict[str, str]] = {
    ColdSubkind.KNOWN.value: "Existing or verified counterparty relationship.",
    ColdSubkind.PRIORITY_COLD_INBOUND.value: "Legitimate high-value new customer, partner, or official inquiry.",
    ColdSubkind.COLD_SOLICITATION.value: "Unsolicited cold sales pitch, recruiting spam, or promo.",
}

JEV01_TONE_CHOICES: Final[dict[str, str]] = {
    "NEUTRAL": "Standard professional, cordial, or neutral tone.",
    "HOSTILE": "Angry, legal-threat, escalatory, or hostile conflict tone.",
    "BEREAVEMENT": "Bereavement, condolence, critical illness, or personal tragedy.",
}

JEV02_MUTATION_CHOICES: Final[dict[str, str]] = {
    SituationMutationType.NEW_SITUATION.value: "Starts a brand-new situation unrelated to open clusters.",
    SituationMutationType.CORROBORATES_EXISTING.value: "Confirms or repeats an active situation without changing parameters.",
    SituationMutationType.AMBIGUOUS_DUPLICATE_OR_NEW.value: "Unclear whether duplicate of active situation or separate new order.",
    SituationMutationType.ADDITIVE_EXTENSION.value: "Adds scope, items, or follow-on asks to an existing situation.",
    SituationMutationType.PARAMETER_REVISION.value: "Revises price, quantity, date, or terms of an existing situation.",
    SituationMutationType.REVOKES_TERMINATES.value: "Cancels, revokes, or terminates an existing situation.",
    SituationMutationType.REVOKES_AND_SPAWNS_SUCCESSOR.value: "Cancels prior situation and replaces it with a successor.",
    SituationMutationType.SPLIT_FROM.value: "Forks a sub-topic into an independent situation.",
    SituationMutationType.FORWARDED_COPY.value: "Pure forwarded copy of an already-ingested message.",
}

JEV02_STANCE_CHOICES: Final[dict[str, str]] = {
    EpistemicMode.MERE_INFORMATION.value: "Factual status report or informational note.",
    EpistemicMode.OPINION_PROPOSAL.value: "Non-binding suggestion, proposal, or option.",
    EpistemicMode.QUESTION.value: "Open question requesting information or confirmation.",
    EpistemicMode.OBJECTION.value: "Disagreement, defect rejection, or pushback.",
    EpistemicMode.TENTATIVE_CONSENSUS.value: "Provisional alignment pending final sign-off.",
    EpistemicMode.BINDING_DECISION.value: "Authoritative commitment, approval, or final decision.",
}

JEV03_DISPOSITION_CHOICES: Final[dict[str, str]] = {
    PastDisposition.UNKNOWN.value: "Insufficient prior signal to determine disposition.",
    PastDisposition.ENGAGED_CONSTRUCTIVE.value: "Constructive historical two-way engagement.",
    PastDisposition.DECLINED_UNSUBSCRIBED.value: "Owner previously declined, rejected, or unsubscribed.",
    PastDisposition.AUTO_OOO.value: "Counterparty previously responded only with automated OOO.",
}

JEV03_COHORT_CHOICES: Final[dict[str, str]] = {
    RelationshipTier.OFFICIAL.value: "Statutory, regulatory, tax, court, or government authority.",
    RelationshipTier.VIP.value: "Board member, C-suite executive, investor, or key account.",
    RelationshipTier.CLIENT.value: "External customer or prospective client.",
    RelationshipTier.VENDOR.value: "External supplier, contractor, or service vendor.",
    RelationshipTier.STAFF.value: "Internal colleague, subordinate, peer, or manager.",
    RelationshipTier.UNSCREENED.value: "Unscreened external sender.",
    RelationshipTier.BULK_SWEEP.value: "Automated newsletter, marketing list, or bulk sender.",
}

JEV04_POLICY_CHOICES: Final[dict[str, str]] = {
    "BUSINESS_IN_SCOPE": "Valid work/triage/commitment/briefing query or staff chase reply.",
    "OFF_TOPIC_REFUSE": "Off-topic general trivia, coding, or non-workspace prompt abuse.",
}

JEV04_CHASE_ANS_CHOICES: Final[dict[str, str]] = {
    "COMPLETE_ANSWER": "Provides concrete, complete answer to the asked operational question.",
    "PARTIAL_ACK": "Acknowledges the ask ('checking now') without providing the final answer yet.",
    "AMOUNT_MISMATCH": "Provides figures/quantities contradicting the expected baseline.",
    "AMBIGUOUS_TARGET": "Ambiguous reply that could apply to multiple open questions.",
}


# ============================================================================
# QuestionSpec Catalogue Builders (`JEV-01` .. `JEV-04`)
# ============================================================================


def build_jev_situation_match_spec(
    candidate_situations: Sequence[tuple[str, str]],
) -> QuestionSpec | None:
    """Build closed-set `q7_situation_match` over open project situations (`<= 10`) + `NEW_SUBTOPIC`."""
    choices: dict[str, str] = {}
    for sid, title in candidate_situations[:10]:
        clean_sid = sid.strip()
        clean_title = " ".join((title or "").split())
        if clean_sid and clean_title:
            choices[clean_sid] = (
                f"Matches existing project sub-topic situation: {clean_title[:120]}"
            )
    if not choices:
        return None
    choices["NEW_SUBTOPIC"] = (
        "Starts a distinct new sub-topic, deliverable, or parameter not covered by the listed situations."
    )
    return QuestionSpec(
        question_id="q7_situation_match",
        instructions=(
            "Select the existing project situation that matches the PRIMARY ask/intent of Subject + Body "
            "(ignore passing conversational framing words if the core question is about another sub-topic), "
            "or NEW_SUBTOPIC if none match."
        ),
        choices=choices,
    )


def build_jev_sibling_resolution_spec() -> QuestionSpec:
    """Build `q_sibling_status` checking whether an older/sibling thread is answered by an outbound reply."""
    return QuestionSpec(
        question_id="q_sibling_status",
        instructions=(
            "Given RepliedThread (inbound ask + outbound reply) and CandidateSiblingThread, decide whether "
            "the outbound reply already resolves/supersedes CandidateSiblingThread or if CandidateSiblingThread "
            "raises an open objection, contradicting number, or unanswered point."
        ),
        choices={
            "SUPERSEDED_BY_REPLY": (
                "Already answered or superseded by the outbound reply on the sibling thread."
            ),
            "OPEN_OBJECTION_OR_NEW_ASK": (
                "Challenges/contradicts the reply, introduces an unaddressed parameter, or asks an open question."
            ),
        },
    )


def build_jev01_inbound_triage_specs(
    custom_action_labels: Mapping[str, str] | None = None,
    *,
    candidate_situations: Sequence[tuple[str, str]] = (),
) -> list[QuestionSpec]:
    """Build `JEV-01 (INBOUND_TRIAGE)` 6-head `QuestionSpec` list (+ optional bundled `q7_situation_match`)."""
    merged_actions = dict(JEV01_ACTION_CHOICES)
    if custom_action_labels:
        for k, desc in custom_action_labels.items():
            if k.strip():
                merged_actions[k.strip()] = desc.strip() or f"Custom action {k.strip()}"

    if len(merged_actions) > MAX_SINGLE_STEP_ACTION_CHOICES:
        q2_spec = QuestionSpec(
            question_id="q2_action_coarse",
            instructions="Classify the coarse action family required from the account owner.",
            choices={
                "DIRECT_EXECUTION": "Owner must directly decide, answer, commit, or review.",
                "MANAGERIAL_TEAM": "Owner must delegate, cascade to team, or break a tie.",
                "PASSIVE_OR_SWEEP": "Acknowledge receipt, read for reference, or sweep/ignore.",
                "CUSTOM_WORKFLOW": "Matches a tenant/user custom workflow label.",
            },
        )
    else:
        q2_spec = QuestionSpec(
            question_id="q2_action",
            instructions="Select the primary action required from the account owner.",
            choices=merged_actions,
        )

    out_specs_placeholder = [
        QuestionSpec(
            question_id="q1_role",
            instructions="Determine the account owner's structural recipient role on this message.",
            choices=dict(JEV01_ROLE_CHOICES),
        ),
        q2_spec,
        QuestionSpec(
            question_id="q3_urgency",
            instructions="Classify true deadline urgency tier.",
            choices=dict(JEV01_URGENCY_CHOICES),
        ),
        QuestionSpec(
            question_id="q4_dek_scope",
            instructions="Classify privacy compartment (WORK vs PERSONAL).",
            choices=dict(JEV01_DEK_SCOPE_CHOICES),
        ),
        QuestionSpec(
            question_id="q5_cold_kind",
            instructions="Classify sender familiarity vs priority cold inbound vs solicitation.",
            choices=dict(JEV01_COLD_KIND_CHOICES),
        ),
        QuestionSpec(
            question_id="q6_tone",
            instructions="Detect emotional, hostile, or bereavement tone requiring sensitivity.",
            choices=dict(JEV01_TONE_CHOICES),
        ),
    ]
    sit_spec = build_jev_situation_match_spec(candidate_situations)
    if sit_spec is not None:
        base_specs = [*out_specs_placeholder, sit_spec]
        return base_specs
    return out_specs_placeholder


def build_jev01_fine_action_spec(
    coarse_family: str,
    custom_action_labels: Mapping[str, str] | None = None,
) -> QuestionSpec:
    """Step-2 Fine `QuestionSpec` for `JEV-01` Coarse-to-Fine routing when `> 12` action labels exist."""
    family_keys = JEV01_COARSE_ACTION_FAMILIES.get(coarse_family)
    if family_keys is not None:
        fine_choices = {k: JEV01_ACTION_CHOICES[k] for k in family_keys}
    elif custom_action_labels:
        # Map custom labels back to canonical actions or expose bounded subset
        fine_choices = {
            k.strip(): (v.strip() or k.strip())
            for k, v in list(custom_action_labels.items())[:MAX_SINGLE_STEP_ACTION_CHOICES]
            if k.strip()
        }
    else:
        fine_choices = dict(JEV01_ACTION_CHOICES)

    return QuestionSpec(
        question_id="q2_action",
        instructions=f"Select the exact fine-grained action within coarse family '{coarse_family}'.",
        choices=fine_choices,
    )


def build_jev02_situation_mutation_specs() -> list[QuestionSpec]:
    """Build `JEV-02 (SITUATION_MUTATION)` `QuestionSpec` list (`q1_mutation`, `q2_stance`)."""
    return [
        QuestionSpec(
            question_id="q1_mutation",
            instructions="Classify how this event mutates or corroborates the candidate situation.",
            choices=dict(JEV02_MUTATION_CHOICES),
        ),
        QuestionSpec(
            question_id="q2_stance",
            instructions="Classify the speaker's epistemic mode on this turn.",
            choices=dict(JEV02_STANCE_CHOICES),
        ),
    ]


def build_jev03_dormant_disposition_specs() -> list[QuestionSpec]:
    """Build `JEV-03 (DORMANT_DISPOSITION)` `QuestionSpec` list (`q1_disp`, `q2_cohort`)."""
    return [
        QuestionSpec(
            question_id="q1_disp",
            instructions="Classify historical disposition between owner and dormant counterparty.",
            choices=dict(JEV03_DISPOSITION_CHOICES),
        ),
        QuestionSpec(
            question_id="q2_cohort",
            instructions="Classify counterparty relationship tier cohort.",
            choices=dict(JEV03_COHORT_CHOICES),
        ),
    ]


def build_jev04_wa_and_chase_guard_specs() -> list[QuestionSpec]:
    """Build `JEV-04 (WA_AND_CHASE_GUARD)` `QuestionSpec` list (`PriorityLane.HIGH`)."""
    return [
        QuestionSpec(
            question_id="q1_policy",
            instructions="Verify whether the live WhatsApp turn is in-scope business/triage communication.",
            choices=dict(JEV04_POLICY_CHOICES),
        ),
        QuestionSpec(
            question_id="q2_chase_ans",
            instructions="Classify whether a staff reply resolves, partially acknowledges, or mismatches an open O1 ask.",
            choices=dict(JEV04_CHASE_ANS_CHOICES),
        ),
    ]


JEV_CATALOGUE: Final[dict[str, tuple[PriorityLane, list[QuestionSpec]]]] = {
    "JEV-01": (PriorityLane.LOW, build_jev01_inbound_triage_specs()),
    "JEV-02": (PriorityLane.LOW, build_jev02_situation_mutation_specs()),
    "JEV-03": (PriorityLane.LOW, build_jev03_dormant_disposition_specs()),
    "JEV-04": (PriorityLane.HIGH, build_jev04_wa_and_chase_guard_specs()),
}


# ============================================================================
# Structured Decision Envelopes & Deterministic Post-Clamp Parsers
# ============================================================================


class Jev02SituationDecision(BaseModel):
    """Parsed `JEV-02` situation mutation & stance decision (`PROC-C02`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    mutation_type: SituationMutationType
    epistemic_mode: EpistemicMode
    min_confidence: float
    min_top2_margin: float
    short_circuit_corroboration: bool
    escalate_to_sys2: bool


class Jev03DormantDecision(BaseModel):
    """Parsed `JEV-03` dormant disposition & cohort decision (`PROC-C02`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    past_disposition: PastDisposition
    inferred_cohort: RelationshipTier
    effective_cohort: RelationshipTier
    mark_bulk_sweep: bool
    disposition_confidence: float


class Jev04WaChaseDecision(BaseModel):
    """Parsed `JEV-04` live WhatsApp policy & `O1` chase reply classification (`PROC-C02`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    policy_verdict: WaPolicyLiteral
    chase_answer_kind: ChaseAnsLiteral
    mapped_chase_status: StaffChaseStatus
    priority_lane: PriorityLane = PriorityLane.HIGH
    min_confidence: float


def _normalize_answers_map(
    raw: MultiQuestionDecisionResult | Mapping[str, Any],
) -> dict[str, DecisionResult]:
    if isinstance(raw, MultiQuestionDecisionResult):
        return dict(raw.answers)

    normalized: dict[str, DecisionResult] = {}
    source_map: Mapping[str, Any] = (
        raw["answers"] if "answers" in raw and isinstance(raw["answers"], Mapping) else raw
    )
    for q_id, val in source_map.items():
        if isinstance(val, DecisionResult):
            normalized[str(q_id)] = val
        elif isinstance(val, Mapping):
            choice = str(
                val.get("selected_choice")
                or val.get("choice")
                or val.get("selection")
                or ""
            )
            conf = float(val.get("confidence", val.get("probability", 0.90)))
            raw_scores = val.get("raw_scores") or val.get("probabilities") or val.get("scores")
            scores_dict = (
                {str(k): float(v) for k, v in raw_scores.items()}
                if isinstance(raw_scores, Mapping)
                else None
            )
            normalized[str(q_id)] = DecisionResult(
                selected_choice=choice,
                confidence=max(0.0, min(1.0, conf)),
                reasoning=str(val.get("reasoning", "")),
                latency_ms=float(val.get("latency_ms", 0.0)),
                raw_scores=scores_dict,
            )
        elif isinstance(val, str):
            normalized[str(q_id)] = DecisionResult(selected_choice=val, confidence=0.90)
    return normalized


def _head_conf_and_margin(res: DecisionResult | None, default_conf: float = 0.0) -> tuple[float, float]:
    if res is None:
        return default_conf, 0.0
    conf = max(0.0, min(1.0, float(res.confidence)))
    if res.raw_scores and len(res.raw_scores) >= 2:
        sorted_probs = sorted((float(v) for v in res.raw_scores.values()), reverse=True)
        margin = max(0.0, sorted_probs[0] - sorted_probs[1])
    elif res.raw_scores and len(res.raw_scores) == 1:
        margin = max(0.0, float(next(iter(res.raw_scores.values()))))
    else:
        # Exact probability simplex lower-bound: p2 <= 1 - p1 => p1 - p2 >= 2*p1 - 1
        margin = max(0.0, round(2.0 * conf - 1.0, 6))
    return conf, margin


def _coerce_enum_or_default(enum_cls: type[Any], raw_val: str | None, default_member: Any) -> Any:
    if not raw_val:
        return default_member
    try:
        return enum_cls(raw_val.strip())
    except ValueError:
        return default_member


_OUTBOUND_WAITING_CUE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:awaiting|waiting\s+(?:for|on)|let\s+(?:me|us)\s+know|look(?:ing)?\s+forward\s+to\s+hearing|"
    r"please\s+(?:advise|confirm|revert|review|share|send|provide|update|let)|"
    r"kindly\s+(?:advise|confirm|revert|review|share|send|provide|update))\b",
    re.IGNORECASE,
)


def has_obligation_or_question_signal(text: str) -> bool:
    """Detect direct question marks or explicit obligation/approval cues (`PROC-C02`)."""
    return _OBLIGATION_OR_QUESTION_CUE_RE.search(text or "") is not None


def outbound_expects_counterparty_reply(text: str) -> bool:
    """Return True if an owner outbound message asks a question or explicitly awaits counterparty feedback."""
    cleaned = (text or "").strip()
    if not cleaned:
        return False
    return has_obligation_or_question_signal(cleaned) or (
        _OUTBOUND_WAITING_CUE_RE.search(cleaned) is not None
    )


def parse_jev01_triage_result(
    raw: MultiQuestionDecisionResult | Mapping[str, Any],
    *,
    authored_text: str = "",
    contact_tier: RelationshipTier = RelationshipTier.CLIENT,
    vip_deal_boost: bool = False,
    has_obligation_or_question_cue: bool | None = None,
    custom_label_mapping: Mapping[str, RecipientAction] | None = None,
) -> tuple[JevTriageResult, UiZone]:
    """Parse `JEV-01` multi-head output and enforce `STEP_04C` § 2 clamps & escalation rules."""
    ans = _normalize_answers_map(raw)

    role = _coerce_enum_or_default(
        RecipientRole,
        ans["q1_role"].selected_choice if "q1_role" in ans else None,
        RecipientRole.PRIMARY,
    )

    raw_action_str = ans["q2_action"].selected_choice if "q2_action" in ans else ""
    if custom_label_mapping and raw_action_str in custom_label_mapping:
        action = custom_label_mapping[raw_action_str]
    else:
        action = _coerce_enum_or_default(
            RecipientAction, raw_action_str, RecipientAction.DECIDE_APPROVE
        )

    urgency = _coerce_enum_or_default(
        UrgencyTier,
        ans["q3_urgency"].selected_choice if "q3_urgency" in ans else None,
        UrgencyTier.NORMAL,
    )
    dek_scope = _coerce_enum_or_default(
        DekScope,
        ans["q4_dek_scope"].selected_choice if "q4_dek_scope" in ans else None,
        DekScope.WORK,
    )
    cold_subkind = _coerce_enum_or_default(
        ColdSubkind,
        ans["q5_cold_kind"].selected_choice if "q5_cold_kind" in ans else None,
        ColdSubkind.KNOWN if contact_tier != RelationshipTier.UNSCREENED else ColdSubkind.PRIORITY_COLD_INBOUND,
    )
    raw_tone = (ans["q6_tone"].selected_choice if "q6_tone" in ans else "NEUTRAL").strip().upper()
    tone_flag: str = raw_tone if raw_tone in {"NEUTRAL", "HOSTILE", "BEREAVEMENT"} else "NEUTRAL"

    evaluated_heads = [
        ans.get(k) for k in ("q1_role", "q2_action", "q3_urgency", "q4_dek_scope", "q5_cold_kind", "q6_tone")
        if k in ans
    ]
    if evaluated_heads:
        metrics = [_head_conf_and_margin(h) for h in evaluated_heads]
        min_conf = min(m[0] for m in metrics)
        min_margin = min(m[1] for m in metrics)
    else:
        min_conf = 0.0
        min_margin = 0.0

    # Clamp 1: VIP / OFFICIAL / vip_deal_boost -> >= HIGH urgency
    if (
        contact_tier in {RelationshipTier.VIP, RelationshipTier.OFFICIAL} or vip_deal_boost
    ) and urgency in {UrgencyTier.LOW, UrgencyTier.NORMAL}:
        urgency = UrgencyTier.HIGH

    # Clamp 2: UNSCREENED + ARCHIVE_IGNORE -> COLD_SCREENER / ACTION_QUEUE (never silent AUTO_SWEPT)
    ui_zone: UiZone
    if contact_tier == RelationshipTier.UNSCREENED:
        if cold_subkind == ColdSubkind.KNOWN:
            cold_subkind = (
                ColdSubkind.COLD_SOLICITATION
                if action == RecipientAction.ARCHIVE_IGNORE
                else ColdSubkind.PRIORITY_COLD_INBOUND
            )
        if cold_subkind == ColdSubkind.PRIORITY_COLD_INBOUND:
            if action == RecipientAction.ARCHIVE_IGNORE:
                action = RecipientAction.DECIDE_APPROVE
            ui_zone = UiZone.ACTION_QUEUE
        else:
            ui_zone = UiZone.COLD_SCREENER
    elif action == RecipientAction.ARCHIVE_IGNORE or cold_subkind == ColdSubkind.COLD_SOLICITATION:
        ui_zone = (
            UiZone.COLD_SCREENER
            if cold_subkind == ColdSubkind.COLD_SOLICITATION
            else UiZone.AUTO_SWEPT
        )
    elif action in {RecipientAction.READ_KEEP_REF, RecipientAction.ACKNOWLEDGE_RECEIPT} and role == RecipientRole.OBSERVER_CC:
        ui_zone = UiZone.BRIEFING_WAITING
    else:
        ui_zone = UiZone.ACTION_QUEUE

    cue_flag = (
        has_obligation_or_question_cue
        if has_obligation_or_question_cue is not None
        else has_obligation_or_question_signal(authored_text)
    )

    short_circuit = (
        action in {RecipientAction.ARCHIVE_IGNORE, RecipientAction.READ_KEEP_REF}
        and min_conf >= JevShortCircuitConfMin
        and min_margin >= JevMarginMin
        and not cue_flag
        and tone_flag == "NEUTRAL"
    )
    if short_circuit and action == RecipientAction.READ_KEEP_REF and ui_zone == UiZone.ACTION_QUEUE:
        ui_zone = UiZone.BRIEFING_WAITING

    escalate = (
        (not short_circuit)
        or (min_conf < JevEscalateConfMin)
        or (min_margin < JevMarginMin)
    )

    return (
        JevTriageResult(
            recipient_role=role,
            recipient_action=action,
            urgency_tier=urgency,
            dek_scope=dek_scope,
            cold_subkind=cold_subkind,
            tone_flag=tone_flag,
            min_confidence=round(min_conf, 6),
            min_top2_margin=round(min_margin, 6),
            escalate_to_sys2=escalate,
            short_circuit_sys2=short_circuit,
        ),
        ui_zone,
    )


def parse_jev02_situation_result(
    raw: MultiQuestionDecisionResult | Mapping[str, Any],
    *,
    hard_id_or_24h_corroborated: bool = False,
) -> Jev02SituationDecision:
    """Parse `JEV-02` output; short-circuit `CORROBORATES_EXISTING` at `conf >= 0.90` when `PROC-D02` hard-ID/`±24h` passes."""
    ans = _normalize_answers_map(raw)
    mutation = _coerce_enum_or_default(
        SituationMutationType,
        ans["q1_mutation"].selected_choice if "q1_mutation" in ans else None,
        SituationMutationType.NEW_SITUATION,
    )
    stance = _coerce_enum_or_default(
        EpistemicMode,
        ans["q2_stance"].selected_choice if "q2_stance" in ans else None,
        EpistemicMode.MERE_INFORMATION,
    )
    m_conf, m_margin = _head_conf_and_margin(ans.get("q1_mutation"))
    s_conf, s_margin = _head_conf_and_margin(ans.get("q2_stance"))
    min_conf = min(m_conf, s_conf) if ("q1_mutation" in ans and "q2_stance" in ans) else max(m_conf, s_conf)
    min_margin = min(m_margin, s_margin) if ("q1_mutation" in ans and "q2_stance" in ans) else max(m_margin, s_margin)

    short_circuit = (
        mutation == SituationMutationType.CORROBORATES_EXISTING
        and m_conf >= JEV02_CORROBORATION_CONF_MIN
        and hard_id_or_24h_corroborated
    )
    escalate = (not short_circuit) or min_conf < JevEscalateConfMin or min_margin < JevMarginMin
    return Jev02SituationDecision(
        mutation_type=mutation,
        epistemic_mode=stance,
        min_confidence=round(min_conf, 6),
        min_top2_margin=round(min_margin, 6),
        short_circuit_corroboration=short_circuit,
        escalate_to_sys2=escalate,
    )


def parse_jev03_dormant_result(
    raw: MultiQuestionDecisionResult | Mapping[str, Any],
) -> Jev03DormantDecision:
    """Parse `JEV-03`; `DECLINED_UNSUBSCRIBED` (`conf >= 0.80`) marks `BULK_SWEEP`."""
    ans = _normalize_answers_map(raw)
    disp = _coerce_enum_or_default(
        PastDisposition,
        ans["q1_disp"].selected_choice if "q1_disp" in ans else None,
        PastDisposition.UNKNOWN,
    )
    cohort = _coerce_enum_or_default(
        RelationshipTier,
        ans["q2_cohort"].selected_choice if "q2_cohort" in ans else None,
        RelationshipTier.UNSCREENED,
    )
    disp_conf, _ = _head_conf_and_margin(ans.get("q1_disp"))
    mark_sweep = disp == PastDisposition.DECLINED_UNSUBSCRIBED and disp_conf >= JEV03_UNSUBSCRIBED_CONF_MIN
    eff_cohort = RelationshipTier.BULK_SWEEP if mark_sweep else cohort
    return Jev03DormantDecision(
        past_disposition=disp,
        inferred_cohort=cohort,
        effective_cohort=eff_cohort,
        mark_bulk_sweep=mark_sweep,
        disposition_confidence=round(disp_conf, 6),
    )


def parse_jev04_wa_chase_result(
    raw: MultiQuestionDecisionResult | Mapping[str, Any],
) -> Jev04WaChaseDecision:
    """Parse `JEV-04` (`HIGH` lane) policy guard and `O1` staff chase answer classification."""
    ans = _normalize_answers_map(raw)
    pol_raw = (ans["q1_policy"].selected_choice if "q1_policy" in ans else "BUSINESS_IN_SCOPE").strip().upper()
    policy: WaPolicyLiteral = "OFF_TOPIC_REFUSE" if pol_raw == "OFF_TOPIC_REFUSE" else "BUSINESS_IN_SCOPE"

    chase_raw = (ans["q2_chase_ans"].selected_choice if "q2_chase_ans" in ans else "COMPLETE_ANSWER").strip().upper()
    chase_kind: ChaseAnsLiteral = (
        chase_raw  # type: ignore[assignment]
        if chase_raw in {"COMPLETE_ANSWER", "PARTIAL_ACK", "AMOUNT_MISMATCH", "AMBIGUOUS_TARGET"}
        else "COMPLETE_ANSWER"
    )
    status_map: dict[ChaseAnsLiteral, StaffChaseStatus] = {
        "COMPLETE_ANSWER": StaffChaseStatus.ANSWERED,
        "PARTIAL_ACK": StaffChaseStatus.PENDING_REPLY,
        "AMOUNT_MISMATCH": StaffChaseStatus.AMOUNT_MISMATCH_HOLD,
        "AMBIGUOUS_TARGET": StaffChaseStatus.AMBIGUOUS_DISAMBIG,
    }
    p_conf, _ = _head_conf_and_margin(ans.get("q1_policy"), default_conf=0.95)
    c_conf, _ = _head_conf_and_margin(ans.get("q2_chase_ans"), default_conf=0.95)
    return Jev04WaChaseDecision(
        policy_verdict=policy,
        chase_answer_kind=chase_kind,
        mapped_chase_status=status_map[chase_kind],
        priority_lane=PriorityLane.HIGH,
        min_confidence=round(min(p_conf, c_conf), 6),
    )


def parse_jev_situation_match(
    raw_output: Mapping[str, Any] | MultiQuestionDecisionResult,
    valid_situation_ids: Sequence[str],
    *,
    min_confidence: float = 0.75,
) -> tuple[str | None, bool, float]:
    """Parse `q7_situation_match` -> `(matched_situation_id | None, is_new_subtopic, confidence)`."""
    valid_set = {s.strip() for s in valid_situation_ids if s.strip()}
    if isinstance(raw_output, MultiQuestionDecisionResult):
        ans_map: Mapping[str, Any] = raw_output.answers
    elif isinstance(raw_output, Mapping):
        inner = raw_output.get("answers", raw_output)
        ans_map = inner if isinstance(inner, Mapping) else {}
    else:
        return None, False, 0.0

    entry = ans_map.get("q7_situation_match")
    if entry is None:
        return None, False, 0.0
    if isinstance(entry, DecisionResult):
        choice = str(entry.selected_choice or "").strip()
        conf = float(entry.confidence)
    elif isinstance(entry, Mapping):
        choice = str(entry.get("selected_choice") or "").strip()
        conf = float(entry.get("confidence", 0.0))
    else:
        return None, False, 0.0

    if conf < min_confidence:
        return None, False, conf
    if choice == "NEW_SUBTOPIC":
        return None, True, conf
    if choice in valid_set:
        return choice, False, conf
    return None, False, conf


def parse_jev_sibling_resolution(
    raw_output: Mapping[str, Any] | MultiQuestionDecisionResult,
    *,
    min_confidence: float = 0.80,
) -> tuple[bool, float]:
    """Parse `q_sibling_status` -> `(is_superseded_by_reply, confidence)`."""
    if isinstance(raw_output, MultiQuestionDecisionResult):
        ans_map: Mapping[str, Any] = raw_output.answers
    elif isinstance(raw_output, Mapping):
        inner = raw_output.get("answers", raw_output)
        ans_map = inner if isinstance(inner, Mapping) else {}
    else:
        return False, 0.0

    entry = ans_map.get("q_sibling_status")
    if entry is None:
        return False, 0.0
    if isinstance(entry, DecisionResult):
        choice = str(entry.selected_choice or "").strip()
        conf = float(entry.confidence)
    elif isinstance(entry, Mapping):
        choice = str(entry.get("selected_choice") or "").strip()
        conf = float(entry.get("confidence", 0.0))
    else:
        return False, 0.0
    return (choice == "SUPERSEDED_BY_REPLY" and conf >= min_confidence), conf


def format_multi_question_fallback_prompt(
    text: str,
    specs: Sequence[QuestionSpec],
    context: str = "",
) -> str:
    """Deterministic prompt formatter for multi-head classification testing & audit."""
    lines = [f"Context: {context or 'None'}", f"Input:\n{text[:1500]}", "Questions:"]
    for spec in specs:
        choices_str = ", ".join(spec.choices.keys())
        lines.append(f"- {spec.question_id}: {spec.instructions} [{choices_str}]")
    return "\n".join(lines)


__all__ = [
    "ToneFlagLiteral",
    "WaPolicyLiteral",
    "ChaseAnsLiteral",
    "JEV02_CORROBORATION_CONF_MIN",
    "JEV03_UNSUBSCRIBED_CONF_MIN",
    "MAX_SINGLE_STEP_ACTION_CHOICES",
    "JEV01_ROLE_CHOICES",
    "JEV01_ACTION_CHOICES",
    "JEV01_COARSE_ACTION_FAMILIES",
    "JEV01_URGENCY_CHOICES",
    "JEV01_DEK_SCOPE_CHOICES",
    "JEV01_COLD_KIND_CHOICES",
    "JEV01_TONE_CHOICES",
    "JEV02_MUTATION_CHOICES",
    "JEV02_STANCE_CHOICES",
    "JEV03_DISPOSITION_CHOICES",
    "JEV03_COHORT_CHOICES",
    "JEV04_POLICY_CHOICES",
    "JEV04_CHASE_ANS_CHOICES",
    "JEV_CATALOGUE",
    "Jev02SituationDecision",
    "Jev03DormantDecision",
    "Jev04WaChaseDecision",
    "build_jev01_inbound_triage_specs",
    "build_jev01_fine_action_spec",
    "build_jev02_situation_mutation_specs",
    "build_jev03_dormant_disposition_specs",
    "build_jev04_wa_and_chase_guard_specs",
    "build_jev_situation_match_spec",
    "build_jev_sibling_resolution_spec",
    "has_obligation_or_question_signal",
    "outbound_expects_counterparty_reply",
    "parse_jev01_triage_result",
    "parse_jev02_situation_result",
    "parse_jev03_dormant_result",
    "parse_jev04_wa_chase_result",
    "parse_jev_situation_match",
    "parse_jev_sibling_resolution",
    "format_multi_question_fallback_prompt",
]
