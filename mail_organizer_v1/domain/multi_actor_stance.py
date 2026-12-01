# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Multi-actor stance, authority ratification & `W1-W5` weigh-in engine (`STEP_04B` § 3 `PROC-D03`).

100% pure deterministic functions & immutable records (zero I/O, zero SQL, zero `datetime.now()`).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
import re
from typing import Final

from mail_organizer_v1.contracts import (
    EpistemicMode,
    EpistemicStatus,
    RecipientRole,
    RelationshipTier,
    SemanticAtomDto,
    SituationStatus,
    StanceProvenance,
    TeamRelationKind,
    UiZone,
    WeighInTrigger,
)

# Canonical alias highlighting that StanceProvenance.DIRECT represents direct verified authorship
DIRECT_VERIFIED_PROVENANCE: Final[StanceProvenance] = StanceProvenance.DIRECT

_ZERO_MUTATION_MODES: Final[frozenset[EpistemicMode]] = frozenset(
    {
        EpistemicMode.MERE_INFORMATION,
        EpistemicMode.QUESTION,
    }
)

_WEIGH_IN_PRIORITY: Final[dict[WeighInTrigger, int]] = {
    WeighInTrigger.W3_AUTHORITY_BREACH: 5,
    WeighInTrigger.W5_EXEC_ESCALATION: 4,
    WeighInTrigger.W4_FACT_CONTRADICTION: 3,
    WeighInTrigger.W2_PEER_DEADLOCK: 2,
    WeighInTrigger.W1_OWNED_SCOPE: 1,
    WeighInTrigger.NONE: 0,
}

_TASKING_VERB_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:please|pls|kindly|can\s+you|could\s+you|need\s+you\s+to|approve|sign|confirm|"
    r"review|decide|handle|take\s+over|send|share|advise|weigh\s+in)\b",
    re.IGNORECASE,
)


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Stance timestamps must be timezone-aware.")
    return dt.astimezone(timezone.utc)


def _norm_slot_val(val: str) -> str:
    return re.sub(r"\s+", " ", val.strip()).casefold()


@dataclass(frozen=True, slots=True)
class ActorStanceInput:
    """Single actor's stance turn in a multi-party thread (`PROC-D03`)."""

    actor_contact_id: str
    actor_display_name: str
    epistemic_mode: EpistemicMode
    provenance: StanceProvenance = StanceProvenance.DIRECT
    slot_key: str | None = None
    proposed_value: str | None = None
    exposure_amount: float | None = None
    authority_cap: float | None = None
    is_internal_actor: bool = True
    can_sign_external: bool = True
    is_external_commitment: bool = False
    is_commercial_term: bool = False
    external_role: str = "COMMERCIAL_AUTHORIZED"
    team_relation: TeamRelationKind | None = None
    relationship_tier: RelationshipTier = RelationshipTier.CLIENT
    org_rank: int = 0
    is_revocation_claim: bool = False
    is_authorized_revoker: bool = True
    is_hostile_or_exec_escalation: bool = False
    touches_owner_owned_scope: bool = False
    authored_text: str = ""


@dataclass(frozen=True, slots=True)
class SingleStanceEvaluation:
    """Per-actor mutation & authority decision (`PROC-D03` §§ 3.1-3.2)."""

    actor_contact_id: str
    allow_fact_mutation: bool
    allow_commitment_mutation: bool
    resulting_epistemic_status: EpistemicStatus | None
    authority_breach: bool
    unverified_third_party_revocation: bool
    contradicts_authoritative_fact: bool
    reason: str


@dataclass(frozen=True, slots=True)
class MultiActorConsensusResult:
    """Aggregated multi-actor consensus, dissent, role override & `W1-W5` weigh-in decision."""

    per_actor_evaluations: tuple[SingleStanceEvaluation, ...]
    has_split_consensus_or_dissent: bool
    dissenting_actor_ids: tuple[str, ...]
    consensus_value_by_slot: dict[str, str]
    contested_slot_keys: tuple[str, ...]
    primary_weigh_in_trigger: WeighInTrigger
    active_weigh_in_triggers: tuple[WeighInTrigger, ...]
    effective_recipient_role: RecipientRole
    target_ui_zone: UiZone
    owner_directly_tasked: bool
    hold_situation_status: SituationStatus | None


@dataclass(frozen=True, slots=True)
class ReverifyOnOpenResult:
    """Result of `PROC-D03` § 3.4 `reverify_on_open` check for newer authoritative atoms."""

    resolved_slots: dict[str, SemanticAtomDto]
    unresolved_slot_keys: tuple[str, ...]
    all_contested_resolved: bool


def detect_owner_direct_tasking(
    authored_text: str,
    *,
    owner_aliases: Sequence[str] = (),
    learned_nicknames: Sequence[str] = (),
) -> bool:
    """Detect `@owner_alias` or direct `learned_nickname` tasking in `authored_text` (`PROC-D03` § 3.3)."""
    text = authored_text.strip()
    if not text:
        return False

    candidates: list[str] = []
    for raw in (*owner_aliases, *learned_nicknames):
        cleaned = raw.strip().lstrip("@")
        if not cleaned:
            continue
        candidates.append(cleaned)
        if "@" in cleaned:
            local_part = cleaned.split("@", 1)[0].strip()
            if local_part:
                candidates.append(local_part)

    for token in candidates:
        esc = re.escape(token)
        # Explicit @mention always overrides OBSERVER_CC -> PRIMARY
        if re.search(rf"(?<!\w)@{esc}\b", text, re.IGNORECASE):
            return True
        # Direct vocative address ("Name, ..." / "Hi Name - ...") or name paired with tasking verb
        if re.search(
            rf"(?:^\s*(?:hi|hey|dear|hello)?\s*{esc}\s*[,:\-—])"
            rf"|(?:\b{esc}\b[^\n.!?]{{0,48}}{_TASKING_VERB_RE.pattern})"
            rf"|(?:{_TASKING_VERB_RE.pattern}[^\n.!?]{{0,32}}\b{esc}\b)",
            text,
            re.IGNORECASE,
        ):
            return True
    return False


def evaluate_single_actor_stance(
    stance: ActorStanceInput,
    *,
    active_authoritative_by_slot: dict[str, SemanticAtomDto] | None = None,
) -> SingleStanceEvaluation:
    """`PROC-D03` §§ 3.1-3.2 single-stance mutation & authority ratification evaluator."""
    auth_map = active_authoritative_by_slot or {}

    # Rule 1: MERE_INFORMATION or QUOTED_UNVERIFIED (or QUESTION) -> 0 fact/commitment mutation
    if stance.provenance == StanceProvenance.QUOTED_UNVERIFIED:
        return SingleStanceEvaluation(
            actor_contact_id=stance.actor_contact_id,
            allow_fact_mutation=False,
            allow_commitment_mutation=False,
            resulting_epistemic_status=None,
            authority_breach=False,
            unverified_third_party_revocation=False,
            contradicts_authoritative_fact=False,
            reason="QUOTED_UNVERIFIED_ZERO_MUTATION",
        )

    if stance.epistemic_mode in _ZERO_MUTATION_MODES:
        return SingleStanceEvaluation(
            actor_contact_id=stance.actor_contact_id,
            allow_fact_mutation=False,
            allow_commitment_mutation=False,
            resulting_epistemic_status=None,
            authority_breach=False,
            unverified_third_party_revocation=False,
            contradicts_authoritative_fact=False,
            reason=f"{stance.epistemic_mode.value}_ZERO_MUTATION",
        )

    # Unverified third-party revocation check -> UNVERIFIED_THIRD_PARTY_REVOCATION + W3
    if stance.is_revocation_claim and not stance.is_authorized_revoker:
        return SingleStanceEvaluation(
            actor_contact_id=stance.actor_contact_id,
            allow_fact_mutation=False,
            allow_commitment_mutation=False,
            resulting_epistemic_status=EpistemicStatus.DISPUTED,
            authority_breach=True,
            unverified_third_party_revocation=True,
            contradicts_authoritative_fact=True,
            reason="UNVERIFIED_THIRD_PARTY_REVOCATION",
        )

    contradicts_auth = False
    if stance.slot_key and stance.proposed_value is not None and stance.slot_key in auth_map:
        curr_auth = auth_map[stance.slot_key]
        if _norm_slot_val(stance.proposed_value) != _norm_slot_val(curr_auth.rev_current_value):
            contradicts_auth = True

    # Rule 2: Attempted BINDING_DECISION failing internal cap or external commercial scope
    if stance.epistemic_mode == EpistemicMode.BINDING_DECISION:
        internal_cap_failed = (
            stance.is_internal_actor
            and stance.authority_cap is not None
            and stance.exposure_amount is not None
            and stance.exposure_amount > stance.authority_cap
        )
        external_sign_failed = (
            stance.is_internal_actor
            and stance.is_external_commitment
            and not stance.can_sign_external
        )
        external_tech_scope_failed = (
            stance.is_commercial_term
            and stance.external_role.strip().upper() == "TECHNICAL_ONLY"
        )
        if internal_cap_failed or external_sign_failed or external_tech_scope_failed:
            return SingleStanceEvaluation(
                actor_contact_id=stance.actor_contact_id,
                allow_fact_mutation=True,
                allow_commitment_mutation=False,
                resulting_epistemic_status=EpistemicStatus.UNAUTHORIZED_PENDING_RATIFICATION,
                authority_breach=True,
                unverified_third_party_revocation=False,
                contradicts_authoritative_fact=contradicts_auth,
                reason="UNAUTHORIZED_PENDING_RATIFICATION",
            )

        return SingleStanceEvaluation(
            actor_contact_id=stance.actor_contact_id,
            allow_fact_mutation=True,
            allow_commitment_mutation=True,
            resulting_epistemic_status=EpistemicStatus.AUTHORITATIVE,
            authority_breach=False,
            unverified_third_party_revocation=False,
            contradicts_authoritative_fact=contradicts_auth,
            reason="AUTHORIZED_BINDING_DECISION",
        )

    if stance.epistemic_mode == EpistemicMode.OBJECTION:
        return SingleStanceEvaluation(
            actor_contact_id=stance.actor_contact_id,
            allow_fact_mutation=True,
            allow_commitment_mutation=False,
            resulting_epistemic_status=EpistemicStatus.DISPUTED,
            authority_breach=False,
            unverified_third_party_revocation=False,
            contradicts_authoritative_fact=True if stance.slot_key in auth_map else contradicts_auth,
            reason="ACTOR_OBJECTION_DISPUTED",
        )

    # OPINION_PROPOSAL or TENTATIVE_CONSENSUS
    return SingleStanceEvaluation(
        actor_contact_id=stance.actor_contact_id,
        allow_fact_mutation=True,
        allow_commitment_mutation=stance.epistemic_mode == EpistemicMode.TENTATIVE_CONSENSUS,
        resulting_epistemic_status=EpistemicStatus.PROPOSED,
        authority_breach=False,
        unverified_third_party_revocation=False,
        contradicts_authoritative_fact=contradicts_auth,
        reason=f"{stance.epistemic_mode.value}_PROPOSED",
    )


def evaluate_multi_actor_stances(
    stances: Sequence[ActorStanceInput],
    *,
    initial_recipient_role: RecipientRole = RecipientRole.PRIMARY,
    owner_aliases: Sequence[str] = (),
    learned_nicknames: Sequence[str] = (),
    active_authoritative_atoms: Sequence[SemanticAtomDto] = (),
) -> MultiActorConsensusResult:
    """`PROC-D03` full multi-actor consensus, dissent, `OBSERVER_CC` promotion & `W1-W5` engine."""
    auth_by_slot: dict[str, SemanticAtomDto] = {}
    for atom in active_authoritative_atoms:
        if atom.valid_until_utc is None and atom.epistemic_status == EpistemicStatus.AUTHORITATIVE:
            prev = auth_by_slot.get(atom.entity_slot_key)
            if prev is None or atom.valid_from_utc >= prev.valid_from_utc:
                auth_by_slot[atom.entity_slot_key] = atom

    evaluations = tuple(
        evaluate_single_actor_stance(st, active_authoritative_by_slot=auth_by_slot)
        for st in stances
    )

    triggers: set[WeighInTrigger] = set()
    dissenters: list[str] = []
    hold_status: SituationStatus | None = None

    # Group direct substantive stances by slot to detect consensus vs peer deadlock/split-consensus
    proposals_by_slot: dict[str, dict[str, list[tuple[ActorStanceInput, SingleStanceEvaluation]]]] = {}
    objections_by_slot: dict[str, list[str]] = {}
    ratified_value_by_slot: dict[str, tuple[int, str]] = {}

    owner_tasked = False
    for st, ev in zip(stances, evaluations, strict=True):
        if st.provenance == StanceProvenance.DIRECT and detect_owner_direct_tasking(
            st.authored_text,
            owner_aliases=owner_aliases,
            learned_nicknames=learned_nicknames,
        ):
            owner_tasked = True

        if ev.unverified_third_party_revocation:
            triggers.add(WeighInTrigger.W3_AUTHORITY_BREACH)
            hold_status = SituationStatus.UNVERIFIED_THIRD_PARTY_REVOCATION
            dissenters.append(st.actor_contact_id)
        elif ev.authority_breach:
            triggers.add(WeighInTrigger.W3_AUTHORITY_BREACH)

        if st.provenance == StanceProvenance.DIRECT and st.touches_owner_owned_scope:
            triggers.add(WeighInTrigger.W1_OWNED_SCOPE)

        if st.provenance == StanceProvenance.DIRECT and (
            st.is_hostile_or_exec_escalation
            or (
                st.relationship_tier in {RelationshipTier.OFFICIAL, RelationshipTier.VIP}
                and st.epistemic_mode == EpistemicMode.OBJECTION
            )
            or (
                st.team_relation == TeamRelationKind.MANAGER
                and st.epistemic_mode in {EpistemicMode.OBJECTION, EpistemicMode.QUESTION}
            )
        ):
            triggers.add(WeighInTrigger.W5_EXEC_ESCALATION)

        if ev.contradicts_authoritative_fact and ev.resulting_epistemic_status != EpistemicStatus.AUTHORITATIVE:
            triggers.add(WeighInTrigger.W4_FACT_CONTRADICTION)

        if st.provenance != StanceProvenance.DIRECT:
            continue

        slot = st.slot_key or "__general__"
        if st.epistemic_mode == EpistemicMode.OBJECTION:
            objections_by_slot.setdefault(slot, []).append(st.actor_contact_id)
            dissenters.append(st.actor_contact_id)
        elif (
            ev.resulting_epistemic_status == EpistemicStatus.AUTHORITATIVE
            and st.proposed_value is not None
        ):
            cur_rat = ratified_value_by_slot.get(slot)
            if cur_rat is None or st.org_rank >= cur_rat[0]:
                ratified_value_by_slot[slot] = (st.org_rank, st.proposed_value)
            norm_v = _norm_slot_val(st.proposed_value)
            proposals_by_slot.setdefault(slot, {}).setdefault(norm_v, []).append((st, ev))
        elif (
            st.epistemic_mode
            in {
                EpistemicMode.OPINION_PROPOSAL,
                EpistemicMode.TENTATIVE_CONSENSUS,
                EpistemicMode.BINDING_DECISION,
            }
            and st.proposed_value is not None
        ):
            norm_v = _norm_slot_val(st.proposed_value)
            proposals_by_slot.setdefault(slot, {}).setdefault(norm_v, []).append((st, ev))

    consensus_by_slot: dict[str, str] = {}
    contested_slots: list[str] = []
    has_split_or_dissent = False

    all_slots = sorted(set(proposals_by_slot) | set(objections_by_slot))
    for slot in all_slots:
        val_buckets = proposals_by_slot.get(slot, {})
        slot_objections = objections_by_slot.get(slot, [])
        ratified = ratified_value_by_slot.get(slot)

        # Check if multiple distinct values were proposed or an objection blocks unratified proposal
        has_competing_values = len(val_buckets) >= 2
        has_unratified_objection = bool(slot_objections) and ratified is None

        if has_competing_values and ratified is None:
            has_split_or_dissent = True
            triggers.add(WeighInTrigger.W2_PEER_DEADLOCK)
            if slot != "__general__":
                contested_slots.append(slot)
            for pairs in val_buckets.values():
                for st_item, _ in pairs:
                    dissenters.append(st_item.actor_contact_id)
        elif has_unratified_objection:
            has_split_or_dissent = True
            triggers.add(WeighInTrigger.W2_PEER_DEADLOCK)
            if slot != "__general__":
                contested_slots.append(slot)
        elif ratified is not None:
            if slot != "__general__":
                consensus_by_slot[slot] = ratified[1]
            # Even if one actor ratified, if another peer of >= rank objected/proposed differently -> dissent
            higher_or_equal_conflict = False
            for norm_v, pairs in val_buckets.items():
                if norm_v != _norm_slot_val(ratified[1]):
                    for st_item, _ in pairs:
                        if st_item.org_rank >= ratified[0]:
                            higher_or_equal_conflict = True
                            dissenters.append(st_item.actor_contact_id)
            if higher_or_equal_conflict:
                has_split_or_dissent = True
                triggers.add(WeighInTrigger.W2_PEER_DEADLOCK)
                if slot != "__general__":
                    contested_slots.append(slot)
                consensus_by_slot.pop(slot, None)
        elif len(val_buckets) == 1 and not slot_objections:
            only_pairs = next(iter(val_buckets.values()))
            sample_val = only_pairs[0][0].proposed_value
            if slot != "__general__" and sample_val is not None:
                consensus_by_slot[slot] = sample_val

    if hold_status is None and contested_slots:
        hold_status = SituationStatus.CONTESTED

    ordered_triggers = tuple(
        sorted(triggers, key=lambda t: (-_WEIGH_IN_PRIORITY[t], t.value))
    )
    primary_trigger = ordered_triggers[0] if ordered_triggers else WeighInTrigger.NONE

    # Rule 3: OBSERVER_CC promotion rules
    effective_role = initial_recipient_role
    if owner_tasked and initial_recipient_role == RecipientRole.OBSERVER_CC:
        effective_role = RecipientRole.PRIMARY

    if effective_role in {RecipientRole.PRIMARY, RecipientRole.COLLABORATOR}:
        ui_zone = UiZone.ACTION_QUEUE
    elif effective_role == RecipientRole.OBSERVER_CC:
        ui_zone = (
            UiZone.ACTION_QUEUE
            if primary_trigger != WeighInTrigger.NONE
            else UiZone.BRIEFING_WAITING
        )
    else:
        # SUBORDINATE_OWNED promotes when W1-W5 fires, else BRIEFING_WAITING
        ui_zone = (
            UiZone.ACTION_QUEUE
            if primary_trigger != WeighInTrigger.NONE
            else UiZone.BRIEFING_WAITING
        )

    dedup_dissenters = tuple(dict.fromkeys(dissenters))
    return MultiActorConsensusResult(
        per_actor_evaluations=evaluations,
        has_split_consensus_or_dissent=has_split_or_dissent,
        dissenting_actor_ids=dedup_dissenters,
        consensus_value_by_slot=consensus_by_slot,
        contested_slot_keys=tuple(sorted(set(contested_slots))),
        primary_weigh_in_trigger=primary_trigger,
        active_weigh_in_triggers=ordered_triggers,
        effective_recipient_role=effective_role,
        target_ui_zone=ui_zone,
        owner_directly_tasked=owner_tasked,
        hold_situation_status=hold_status,
    )


proc_d03_evaluate_stances = evaluate_multi_actor_stances


def reverify_on_open(
    event_occurred_at_utc: datetime,
    contested_slot_keys: Sequence[str],
    atoms: Sequence[SemanticAtomDto],
) -> ReverifyOnOpenResult:
    """`PROC-D03` § 3.4 `reverify_on_open`: find newer `AUTHORITATIVE` atoms resolving contested slots."""
    event_utc = _ensure_utc(event_occurred_at_utc)
    resolved: dict[str, SemanticAtomDto] = {}
    target_slots = set(contested_slot_keys)

    for atom in atoms:
        if (
            atom.entity_slot_key in target_slots
            and atom.epistemic_status == EpistemicStatus.AUTHORITATIVE
            and atom.valid_until_utc is None
            and _ensure_utc(atom.valid_from_utc) > event_utc
        ):
            prev = resolved.get(atom.entity_slot_key)
            if prev is None or _ensure_utc(atom.valid_from_utc) >= _ensure_utc(
                prev.valid_from_utc
            ):
                resolved[atom.entity_slot_key] = atom

    unresolved = tuple(sorted(slot for slot in target_slots if slot not in resolved))
    return ReverifyOnOpenResult(
        resolved_slots=resolved,
        unresolved_slot_keys=unresolved,
        all_contested_resolved=len(unresolved) == 0,
    )


__all__ = [
    "DIRECT_VERIFIED_PROVENANCE",
    "ActorStanceInput",
    "SingleStanceEvaluation",
    "MultiActorConsensusResult",
    "ReverifyOnOpenResult",
    "detect_owner_direct_tasking",
    "evaluate_single_actor_stance",
    "evaluate_multi_actor_stances",
    "proc_d03_evaluate_stances",
    "reverify_on_open",
]
