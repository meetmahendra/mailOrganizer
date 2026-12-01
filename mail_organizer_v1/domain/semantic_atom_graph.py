# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Typed `SemanticAtom` graph mutator, belief propagation & spreading activation (`STEP_04B` § 1 `PROC-D01`).

100% pure deterministic functions & immutable graph structures (zero I/O, zero SQL, zero `datetime.now()`).
"""

from __future__ import annotations

from collections import deque
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
import re
from typing import Final

import numpy as np

from mail_organizer_v1.contracts import (
    AtomKind,
    AtomRelationKind,
    ChannelKind,
    CntRevDiffRow,
    DekScope,
    EpistemicStatus,
    FactVolatility,
    MemoryTier,
    Polarity,
    SemanticAtomDto,
)

EDGE_TRANSMISSION_WEIGHTS: Final[dict[AtomRelationKind, float]] = {
    AtomRelationKind.SUPPORTS: 0.85,
    AtomRelationKind.PREREQUISITE_FOR: 0.80,
    AtomRelationKind.CONFLICTS_WITH: 0.75,
    AtomRelationKind.RESOLVES_ISSUE: 0.70,
    AtomRelationKind.SUPERSEDES: 0.55,
}

_NON_AUTH_CONFLICT_STATUSES: Final[frozenset[EpistemicStatus]] = frozenset(
    {
        EpistemicStatus.PROPOSED,
        EpistemicStatus.DISPUTED,
        EpistemicStatus.UNAUTHORIZED_PENDING_RATIFICATION,
    }
)

_WHITESPACE_RE: Final[re.Pattern[str]] = re.compile(r"\s+")


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("SemanticAtom timestamps must be timezone-aware.")
    return dt.astimezone(timezone.utc)


def _normalize_slot_value(value: str) -> str:
    return _WHITESPACE_RE.sub(" ", value.strip()).casefold()


def _merge_contact_ids(*groups: Iterable[str]) -> tuple[str, ...]:
    seen: set[str] = set()
    ordered: list[str] = []
    for grp in groups:
        for cid in grp:
            cleaned = cid.strip()
            if cleaned and cleaned not in seen:
                seen.add(cleaned)
                ordered.append(cleaned)
    return tuple(ordered)


@dataclass(frozen=True, slots=True)
class AtomGraphEdge:
    """Directed typed edge `(source_atom_id, target_atom_id, relation_kind)` in the atom graph."""

    source_atom_id: str
    target_atom_id: str
    relation_kind: AtomRelationKind
    weight: float = 1.0
    created_at_utc: datetime | None = None

    def as_triple(self) -> tuple[str, str, AtomRelationKind]:
        """Return canonical `(source_id, target_id, relation_kind)` tuple (`PROC-D01`)."""
        return (self.source_atom_id, self.target_atom_id, self.relation_kind)


@dataclass(frozen=True, slots=True)
class CandidateAtomInput:
    """Normalized candidate claim to mutate into the typed `SemanticAtom` graph (`PROC-D01`)."""

    atom_id: str
    source_event_id: str
    entity_slot_key: str
    value: str
    valid_from_utc: datetime
    channel: ChannelKind = ChannelKind.EMAIL
    speaker_contact_id: str | None = None
    speaker_label: str = "UNKNOWN"
    project_id: str | None = None
    situation_id: str | None = None
    dek_scope: DekScope = DekScope.WORK
    atom_kind: AtomKind = AtomKind.FACT
    polarity: Polarity = Polarity.AFFIRMED
    epistemic_status: EpistemicStatus = EpistemicStatus.AUTHORITATIVE
    volatility_class: FactVolatility = FactVolatility.DURABLE_CONTRACT
    freshness_ttl_hours: int | None = None
    memory_tier: MemoryTier = MemoryTier.HOT_ACTIVE
    activation_score: float = 1.0
    evidence_quote_span: str = ""
    prerequisite_atom_ids: tuple[str, ...] = ()
    resolves_issue_atom_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class SlotAtomMutationResult:
    """Deterministic output of `PROC-D01` slot mutation."""

    inserted_atom: SemanticAtomDto
    updated_slot_atoms: tuple[SemanticAtomDto, ...]
    emitted_edges: tuple[AtomGraphEdge, ...]
    cnt_rev_diff: CntRevDiffRow | None
    was_out_of_order_historical: bool
    was_cross_channel_corroboration: bool


@dataclass(frozen=True, slots=True)
class EpistemicBeliefReport:
    """Propagated epistemic belief report across contacts and slot atoms."""

    atoms_with_propagated_beliefs: tuple[SemanticAtomDto, ...]
    active_slot_atom_by_slot: dict[str, str]
    contact_slot_beliefs: dict[tuple[str, str], str]
    stale_believers_by_slot: dict[str, tuple[str, ...]]


@dataclass(frozen=True, slots=True)
class SpreadingActivationResult:
    """Output of spreading activation across the typed `SemanticAtomGraph`."""

    scores_by_atom_id: dict[str, float]
    ranked_atom_ids: tuple[str, ...]
    updated_atoms: tuple[SemanticAtomDto, ...]


@dataclass(frozen=True, slots=True)
class SemanticAtomGraph:
    """Immutable in-memory typed `SemanticAtom` property graph."""

    atoms_by_id: dict[str, SemanticAtomDto]
    edges: tuple[AtomGraphEdge, ...] = ()

    @classmethod
    def empty(cls) -> SemanticAtomGraph:
        return cls(atoms_by_id={}, edges=())

    @classmethod
    def from_atoms(
        cls,
        atoms: Sequence[SemanticAtomDto],
        edges: Sequence[AtomGraphEdge] = (),
    ) -> SemanticAtomGraph:
        return cls(
            atoms_by_id={a.atom_id: a for a in atoms},
            edges=tuple(edges),
        )

    def active_atoms_for_slot(
        self,
        entity_slot_key: str,
        *,
        situation_id: str | None = None,
    ) -> tuple[SemanticAtomDto, ...]:
        """Return $A_{\\text{active}} = \\{a \\mid a.\\text{valid\\_until\\_utc is None}\\}$ for a slot."""
        matched = [
            atom
            for atom in self.atoms_by_id.values()
            if atom.entity_slot_key == entity_slot_key
            and atom.valid_until_utc is None
            and (situation_id is None or atom.situation_id == situation_id)
        ]
        matched.sort(key=lambda a: (a.valid_from_utc, a.atom_id))
        return tuple(matched)

    def all_atoms_for_slot(
        self,
        entity_slot_key: str,
        *,
        situation_id: str | None = None,
    ) -> tuple[SemanticAtomDto, ...]:
        matched = [
            atom
            for atom in self.atoms_by_id.values()
            if atom.entity_slot_key == entity_slot_key
            and (situation_id is None or atom.situation_id == situation_id)
        ]
        matched.sort(key=lambda a: (a.valid_from_utc, a.atom_id))
        return tuple(matched)


def format_citation_prose_atom(
    *,
    atom_id: str,
    polarity: Polarity,
    channel: ChannelKind,
    valid_from_utc: datetime,
    speaker_label: str,
    slot_key: str,
    rev_current_value: str,
    cnt_baseline_value: str | None = None,
) -> str:
    """`PROC-D01` § 1.3 exact 1-sentence citation-prose serializer."""
    valid_from_iso_date = _ensure_utc(valid_from_utc).date().isoformat()
    speaker_clean = speaker_label.strip() or "UNKNOWN"
    base = (
        f"[ATOM {atom_id} | {polarity.value} | {channel.value} {valid_from_iso_date} "
        f"| {speaker_clean}]: {slot_key} = {rev_current_value}"
    )
    if cnt_baseline_value and cnt_baseline_value != rev_current_value:
        return f"{base} (supersedes baseline {cnt_baseline_value})"
    return base


def _select_primary_active_atom(active_atoms: Sequence[SemanticAtomDto]) -> SemanticAtomDto:
    auth_atoms = [a for a in active_atoms if a.epistemic_status == EpistemicStatus.AUTHORITATIVE]
    pool = auth_atoms if auth_atoms else list(active_atoms)
    return max(pool, key=lambda a: (a.valid_from_utc, a.atom_id))


def mutate_slot_atoms(
    existing_slot_atoms: Sequence[SemanticAtomDto],
    candidate: CandidateAtomInput,
    *,
    corroborate_identical_authoritative: bool = False,
) -> SlotAtomMutationResult:
    """`PROC-D01` Bi-Temporal `CNT` vs `REV`, `SUPERSEDES` / `CONFLICTS_WITH` & `believed_by` mutator."""
    valid_from = _ensure_utc(candidate.valid_from_utc)
    speaker_tuple = (
        _merge_contact_ids((candidate.speaker_contact_id,))
        if candidate.speaker_contact_id
        else ()
    )
    quote_span = candidate.evidence_quote_span or candidate.value

    atoms_map: dict[str, SemanticAtomDto] = {a.atom_id: a for a in existing_slot_atoms}
    active_atoms = [a for a in existing_slot_atoms if a.valid_until_utc is None]
    emitted: list[AtomGraphEdge] = []
    cnt_rev_diff: CntRevDiffRow | None = None
    was_ooo = False
    was_corroboration = False

    # Case 1: A_active is empty -> establish slot baseline (CNT == REV)
    if not active_atoms:
        prose = format_citation_prose_atom(
            atom_id=candidate.atom_id,
            polarity=candidate.polarity,
            channel=candidate.channel,
            valid_from_utc=valid_from,
            speaker_label=candidate.speaker_label,
            slot_key=candidate.entity_slot_key,
            rev_current_value=candidate.value,
            cnt_baseline_value=candidate.value,
        )
        new_atom = SemanticAtomDto(
            atom_id=candidate.atom_id,
            project_id=candidate.project_id,
            situation_id=candidate.situation_id,
            source_event_id=candidate.source_event_id,
            speaker_contact_id=candidate.speaker_contact_id,
            dek_scope=candidate.dek_scope,
            atom_kind=candidate.atom_kind,
            polarity=candidate.polarity,
            epistemic_status=candidate.epistemic_status,
            volatility_class=candidate.volatility_class,
            freshness_ttl_hours=candidate.freshness_ttl_hours,
            memory_tier=candidate.memory_tier,
            activation_score=candidate.activation_score,
            entity_slot_key=candidate.entity_slot_key,
            cnt_baseline_value=candidate.value,
            rev_current_value=candidate.value,
            citation_prose_atom=prose,
            evidence_quote_span=quote_span,
            believed_by_contact_ids=speaker_tuple,
            valid_from_utc=valid_from,
            valid_until_utc=None,
        )
        atoms_map[new_atom.atom_id] = new_atom
    else:
        a_curr = _select_primary_active_atom(active_atoms)

        # Case 2: Candidate is AUTHORITATIVE
        if candidate.epistemic_status == EpistemicStatus.AUTHORITATIVE:
            if valid_from >= a_curr.valid_from_utc:
                same_val_and_pol = (
                    _normalize_slot_value(candidate.value)
                    == _normalize_slot_value(a_curr.rev_current_value)
                    and candidate.polarity == a_curr.polarity
                    and a_curr.epistemic_status == EpistemicStatus.AUTHORITATIVE
                )
                if corroborate_identical_authoritative and same_val_and_pol:
                    was_corroboration = True
                    merged_believers = _merge_contact_ids(
                        a_curr.believed_by_contact_ids,
                        speaker_tuple,
                    )
                    boosted_score = min(1.0, max(a_curr.activation_score, candidate.activation_score))
                    a_curr_updated = a_curr.model_copy(
                        update={
                            "believed_by_contact_ids": merged_believers,
                            "activation_score": boosted_score,
                        }
                    )
                    atoms_map[a_curr.atom_id] = a_curr_updated
                    prose = format_citation_prose_atom(
                        atom_id=candidate.atom_id,
                        polarity=candidate.polarity,
                        channel=candidate.channel,
                        valid_from_utc=valid_from,
                        speaker_label=candidate.speaker_label,
                        slot_key=candidate.entity_slot_key,
                        rev_current_value=candidate.value,
                        cnt_baseline_value=a_curr.cnt_baseline_value or a_curr.rev_current_value,
                    )
                    new_atom = SemanticAtomDto(
                        atom_id=candidate.atom_id,
                        project_id=candidate.project_id,
                        situation_id=candidate.situation_id,
                        source_event_id=candidate.source_event_id,
                        speaker_contact_id=candidate.speaker_contact_id,
                        dek_scope=candidate.dek_scope,
                        atom_kind=candidate.atom_kind,
                        polarity=candidate.polarity,
                        epistemic_status=candidate.epistemic_status,
                        volatility_class=candidate.volatility_class,
                        freshness_ttl_hours=candidate.freshness_ttl_hours,
                        memory_tier=candidate.memory_tier,
                        activation_score=candidate.activation_score,
                        entity_slot_key=candidate.entity_slot_key,
                        cnt_baseline_value=a_curr.cnt_baseline_value or a_curr.rev_current_value,
                        rev_current_value=candidate.value,
                        citation_prose_atom=prose,
                        evidence_quote_span=quote_span,
                        believed_by_contact_ids=speaker_tuple,
                        valid_from_utc=valid_from,
                        valid_until_utc=valid_from,
                    )
                    atoms_map[new_atom.atom_id] = new_atom
                    emitted.append(
                        AtomGraphEdge(
                            source_atom_id=new_atom.atom_id,
                            target_atom_id=a_curr.atom_id,
                            relation_kind=AtomRelationKind.SUPPORTS,
                            created_at_utc=valid_from,
                        )
                    )
                else:
                    preserved_cnt = (
                        a_curr.cnt_baseline_value
                        if a_curr.cnt_baseline_value is not None
                        else a_curr.rev_current_value
                    )
                    endorsed_believers: list[tuple[str, ...]] = [speaker_tuple]

                    # Close a_curr and reconcile any prior active atoms on this slot
                    for act in active_atoms:
                        if act.atom_id == a_curr.atom_id:
                            atoms_map[act.atom_id] = act.model_copy(
                                update={"valid_until_utc": valid_from}
                            )
                            emitted.append(
                                AtomGraphEdge(
                                    source_atom_id=candidate.atom_id,
                                    target_atom_id=act.atom_id,
                                    relation_kind=AtomRelationKind.SUPERSEDES,
                                    created_at_utc=valid_from,
                                )
                            )
                        elif (
                            _normalize_slot_value(act.rev_current_value)
                            == _normalize_slot_value(candidate.value)
                            and act.polarity == candidate.polarity
                        ):
                            endorsed_believers.append(act.believed_by_contact_ids)
                            atoms_map[act.atom_id] = act.model_copy(
                                update={"valid_until_utc": valid_from}
                            )
                            emitted.append(
                                AtomGraphEdge(
                                    source_atom_id=candidate.atom_id,
                                    target_atom_id=act.atom_id,
                                    relation_kind=AtomRelationKind.SUPERSEDES,
                                    created_at_utc=valid_from,
                                )
                            )
                        elif act.epistemic_status == EpistemicStatus.AUTHORITATIVE:
                            atoms_map[act.atom_id] = act.model_copy(
                                update={"valid_until_utc": valid_from}
                            )
                            emitted.append(
                                AtomGraphEdge(
                                    source_atom_id=candidate.atom_id,
                                    target_atom_id=act.atom_id,
                                    relation_kind=AtomRelationKind.SUPERSEDES,
                                    created_at_utc=valid_from,
                                )
                            )
                        elif valid_from > act.valid_from_utc:
                            # Newer AUTHORITATIVE atom resolves older contested proposal/dispute
                            atoms_map[act.atom_id] = act.model_copy(
                                update={"valid_until_utc": valid_from}
                            )
                            emitted.append(
                                AtomGraphEdge(
                                    source_atom_id=candidate.atom_id,
                                    target_atom_id=act.atom_id,
                                    relation_kind=AtomRelationKind.SUPERSEDES,
                                    created_at_utc=valid_from,
                                )
                            )

                    prose = format_citation_prose_atom(
                        atom_id=candidate.atom_id,
                        polarity=candidate.polarity,
                        channel=candidate.channel,
                        valid_from_utc=valid_from,
                        speaker_label=candidate.speaker_label,
                        slot_key=candidate.entity_slot_key,
                        rev_current_value=candidate.value,
                        cnt_baseline_value=preserved_cnt,
                    )
                    new_atom = SemanticAtomDto(
                        atom_id=candidate.atom_id,
                        project_id=candidate.project_id,
                        situation_id=candidate.situation_id,
                        source_event_id=candidate.source_event_id,
                        speaker_contact_id=candidate.speaker_contact_id,
                        dek_scope=candidate.dek_scope,
                        atom_kind=candidate.atom_kind,
                        polarity=candidate.polarity,
                        epistemic_status=candidate.epistemic_status,
                        volatility_class=candidate.volatility_class,
                        freshness_ttl_hours=candidate.freshness_ttl_hours,
                        memory_tier=candidate.memory_tier,
                        activation_score=candidate.activation_score,
                        entity_slot_key=candidate.entity_slot_key,
                        cnt_baseline_value=preserved_cnt,
                        rev_current_value=candidate.value,
                        citation_prose_atom=prose,
                        evidence_quote_span=quote_span,
                        believed_by_contact_ids=_merge_contact_ids(*endorsed_believers),
                        valid_from_utc=valid_from,
                        valid_until_utc=None,
                    )
                    atoms_map[new_atom.atom_id] = new_atom

                    if preserved_cnt != candidate.value:
                        cnt_rev_diff = CntRevDiffRow(
                            slot_label=candidate.entity_slot_key,
                            cnt_baseline=preserved_cnt,
                            rev_current=candidate.value,
                            delta_summary=f"{preserved_cnt} -> {candidate.value}",
                            source_citation=prose,
                        )
            else:
                # Late out-of-order upload: valid_from < a_curr.valid_from_utc
                # Insert closed at a_curr.valid_from_utc and NEVER overwrite a_curr.rev_current_value
                was_ooo = True
                prose = format_citation_prose_atom(
                    atom_id=candidate.atom_id,
                    polarity=candidate.polarity,
                    channel=candidate.channel,
                    valid_from_utc=valid_from,
                    speaker_label=candidate.speaker_label,
                    slot_key=candidate.entity_slot_key,
                    rev_current_value=candidate.value,
                    cnt_baseline_value=candidate.value,
                )
                new_atom = SemanticAtomDto(
                    atom_id=candidate.atom_id,
                    project_id=candidate.project_id,
                    situation_id=candidate.situation_id,
                    source_event_id=candidate.source_event_id,
                    speaker_contact_id=candidate.speaker_contact_id,
                    dek_scope=candidate.dek_scope,
                    atom_kind=candidate.atom_kind,
                    polarity=candidate.polarity,
                    epistemic_status=candidate.epistemic_status,
                    volatility_class=candidate.volatility_class,
                    freshness_ttl_hours=candidate.freshness_ttl_hours,
                    memory_tier=candidate.memory_tier,
                    activation_score=candidate.activation_score,
                    entity_slot_key=candidate.entity_slot_key,
                    cnt_baseline_value=candidate.value,
                    rev_current_value=candidate.value,
                    citation_prose_atom=prose,
                    evidence_quote_span=quote_span,
                    believed_by_contact_ids=speaker_tuple,
                    valid_from_utc=valid_from,
                    valid_until_utc=a_curr.valid_from_utc,
                )
                atoms_map[new_atom.atom_id] = new_atom
                emitted.append(
                    AtomGraphEdge(
                        source_atom_id=a_curr.atom_id,
                        target_atom_id=new_atom.atom_id,
                        relation_kind=AtomRelationKind.SUPERSEDES,
                        created_at_utc=a_curr.valid_from_utc,
                    )
                )

        # Case 3: Candidate is PROPOSED / DISPUTED / UNAUTHORIZED_PENDING_RATIFICATION
        elif candidate.epistemic_status in _NON_AUTH_CONFLICT_STATUSES:
            baseline_ref = a_curr.cnt_baseline_value or a_curr.rev_current_value
            is_conflicting = (
                _normalize_slot_value(candidate.value)
                != _normalize_slot_value(a_curr.rev_current_value)
                or candidate.polarity != a_curr.polarity
            )
            prose = format_citation_prose_atom(
                atom_id=candidate.atom_id,
                polarity=candidate.polarity,
                channel=candidate.channel,
                valid_from_utc=valid_from,
                speaker_label=candidate.speaker_label,
                slot_key=candidate.entity_slot_key,
                rev_current_value=candidate.value,
                cnt_baseline_value=None,
            )
            if is_conflicting:
                # Keep a_curr active, record believed_by on new_atom, emit CONFLICTS_WITH
                new_atom = SemanticAtomDto(
                    atom_id=candidate.atom_id,
                    project_id=candidate.project_id,
                    situation_id=candidate.situation_id,
                    source_event_id=candidate.source_event_id,
                    speaker_contact_id=candidate.speaker_contact_id,
                    dek_scope=candidate.dek_scope,
                    atom_kind=candidate.atom_kind,
                    polarity=candidate.polarity,
                    epistemic_status=candidate.epistemic_status,
                    volatility_class=candidate.volatility_class,
                    freshness_ttl_hours=candidate.freshness_ttl_hours,
                    memory_tier=candidate.memory_tier,
                    activation_score=candidate.activation_score,
                    entity_slot_key=candidate.entity_slot_key,
                    cnt_baseline_value=baseline_ref,
                    rev_current_value=candidate.value,
                    citation_prose_atom=prose,
                    evidence_quote_span=quote_span,
                    believed_by_contact_ids=speaker_tuple,
                    valid_from_utc=valid_from,
                    valid_until_utc=None,
                )
                atoms_map[new_atom.atom_id] = new_atom
                emitted.append(
                    AtomGraphEdge(
                        source_atom_id=new_atom.atom_id,
                        target_atom_id=a_curr.atom_id,
                        relation_kind=AtomRelationKind.CONFLICTS_WITH,
                        created_at_utc=valid_from,
                    )
                )
            else:
                # Non-authoritative agreement endorses a_curr via SUPPORTS
                was_corroboration = True
                atoms_map[a_curr.atom_id] = a_curr.model_copy(
                    update={
                        "believed_by_contact_ids": _merge_contact_ids(
                            a_curr.believed_by_contact_ids,
                            speaker_tuple,
                        )
                    }
                )
                new_atom = SemanticAtomDto(
                    atom_id=candidate.atom_id,
                    project_id=candidate.project_id,
                    situation_id=candidate.situation_id,
                    source_event_id=candidate.source_event_id,
                    speaker_contact_id=candidate.speaker_contact_id,
                    dek_scope=candidate.dek_scope,
                    atom_kind=candidate.atom_kind,
                    polarity=candidate.polarity,
                    epistemic_status=candidate.epistemic_status,
                    volatility_class=candidate.volatility_class,
                    freshness_ttl_hours=candidate.freshness_ttl_hours,
                    memory_tier=candidate.memory_tier,
                    activation_score=candidate.activation_score,
                    entity_slot_key=candidate.entity_slot_key,
                    cnt_baseline_value=baseline_ref,
                    rev_current_value=candidate.value,
                    citation_prose_atom=prose,
                    evidence_quote_span=quote_span,
                    believed_by_contact_ids=speaker_tuple,
                    valid_from_utc=valid_from,
                    valid_until_utc=valid_from,
                )
                atoms_map[new_atom.atom_id] = new_atom
                emitted.append(
                    AtomGraphEdge(
                        source_atom_id=new_atom.atom_id,
                        target_atom_id=a_curr.atom_id,
                        relation_kind=AtomRelationKind.SUPPORTS,
                        created_at_utc=valid_from,
                    )
                )
        else:  # pragma: no cover - exhaustive enum guard
            raise ValueError(f"Unsupported epistemic_status: {candidate.epistemic_status}")

    for prereq_id in candidate.prerequisite_atom_ids:
        emitted.append(
            AtomGraphEdge(
                source_atom_id=prereq_id,
                target_atom_id=new_atom.atom_id,
                relation_kind=AtomRelationKind.PREREQUISITE_FOR,
                created_at_utc=valid_from,
            )
        )
    for issue_id in candidate.resolves_issue_atom_ids:
        emitted.append(
            AtomGraphEdge(
                source_atom_id=new_atom.atom_id,
                target_atom_id=issue_id,
                relation_kind=AtomRelationKind.RESOLVES_ISSUE,
                created_at_utc=valid_from,
            )
        )
        if (
            issue_id in atoms_map
            and candidate.epistemic_status == EpistemicStatus.AUTHORITATIVE
            and atoms_map[issue_id].valid_until_utc is None
        ):
            atoms_map[issue_id] = atoms_map[issue_id].model_copy(
                update={"valid_until_utc": valid_from}
            )

    ordered_atoms = tuple(sorted(atoms_map.values(), key=lambda a: (a.valid_from_utc, a.atom_id)))
    return SlotAtomMutationResult(
        inserted_atom=new_atom,
        updated_slot_atoms=ordered_atoms,
        emitted_edges=tuple(emitted),
        cnt_rev_diff=cnt_rev_diff,
        was_out_of_order_historical=was_ooo,
        was_cross_channel_corroboration=was_corroboration,
    )


proc_d01_mutate_slot_atoms = mutate_slot_atoms


def ingest_candidate_atom(
    graph: SemanticAtomGraph,
    candidate: CandidateAtomInput,
    *,
    corroborate_identical_authoritative: bool = False,
) -> tuple[SemanticAtomGraph, SlotAtomMutationResult]:
    """Mutate a `SemanticAtomGraph` with `candidate` and return `(new_graph, mutation_result)`."""
    slot_atoms = graph.all_atoms_for_slot(
        candidate.entity_slot_key,
        situation_id=candidate.situation_id,
    )
    res = mutate_slot_atoms(
        slot_atoms,
        candidate,
        corroborate_identical_authoritative=corroborate_identical_authoritative,
    )
    new_atoms_by_id = dict(graph.atoms_by_id)
    for atom in res.updated_slot_atoms:
        new_atoms_by_id[atom.atom_id] = atom

    # Close cross-slot resolved ISSUE atoms when AUTHORITATIVE RESOLUTION arrives
    valid_from = _ensure_utc(candidate.valid_from_utc)
    if candidate.epistemic_status == EpistemicStatus.AUTHORITATIVE:
        for issue_id in candidate.resolves_issue_atom_ids:
            issue_atom = new_atoms_by_id.get(issue_id)
            if issue_atom is not None and issue_atom.valid_until_utc is None:
                new_atoms_by_id[issue_id] = issue_atom.model_copy(
                    update={"valid_until_utc": valid_from}
                )

    existing_triples = {e.as_triple() for e in graph.edges}
    merged_edges = list(graph.edges)
    for edge in res.emitted_edges:
        if edge.as_triple() not in existing_triples:
            existing_triples.add(edge.as_triple())
            merged_edges.append(edge)

    return SemanticAtomGraph(atoms_by_id=new_atoms_by_id, edges=tuple(merged_edges)), res


def reconcile_cross_channel_atoms(
    graph: SemanticAtomGraph,
    candidates: Sequence[CandidateAtomInput],
) -> tuple[SemanticAtomGraph, tuple[SlotAtomMutationResult, ...]]:
    """Reconcile omnichannel atom candidates (Email, WhatsApp, Voice, Meeting) into `graph`.

    Corroborates identical authoritative values across channels (`SUPPORTS` + merged `believed_by`),
    applies `CNT -> REV` `SUPERSEDES` on authoritative revisions, handles out-of-order historical
    uploads without overwriting active truth, and emits `CONFLICTS_WITH` on disputed claims.
    """
    current_graph = graph
    results: list[SlotAtomMutationResult] = []
    for cand in candidates:
        current_graph, step_res = ingest_candidate_atom(
            current_graph,
            cand,
            corroborate_identical_authoritative=True,
        )
        results.append(step_res)
    return current_graph, tuple(results)


def propagate_epistemic_beliefs(graph: SemanticAtomGraph) -> EpistemicBeliefReport:
    """Propagate `believed_by_contact_ids` over `SUPPORTS` edges and detect stale slot beliefs."""
    believers_map: dict[str, list[str]] = {
        atom_id: list(atom.believed_by_contact_ids)
        for atom_id, atom in graph.atoms_by_id.items()
    }

    # Propagate endorsements along SUPPORTS edges to fixed point
    changed = True
    while changed:
        changed = False
        for edge in graph.edges:
            if edge.relation_kind == AtomRelationKind.SUPPORTS:
                src_believers = believers_map.get(edge.source_atom_id, [])
                tgt_believers = believers_map.get(edge.target_atom_id)
                if tgt_believers is None:
                    continue
                merged = list(_merge_contact_ids(tgt_believers, src_believers))
                if merged != tgt_believers:
                    believers_map[edge.target_atom_id] = merged
                    changed = True

    updated_atoms: list[SemanticAtomDto] = []
    for atom_id in sorted(graph.atoms_by_id):
        atom = graph.atoms_by_id[atom_id]
        updated_atoms.append(
            atom.model_copy(
                update={"believed_by_contact_ids": tuple(believers_map[atom_id])}
            )
        )

    # Determine each contact's latest belief per entity_slot_key
    contact_latest: dict[tuple[str, str], tuple[datetime, str]] = {}
    active_auth_by_slot: dict[str, SemanticAtomDto] = {}

    for atom in updated_atoms:
        slot = atom.entity_slot_key
        if atom.valid_until_utc is None and atom.epistemic_status == EpistemicStatus.AUTHORITATIVE:
            prev = active_auth_by_slot.get(slot)
            if prev is None or (atom.valid_from_utc, atom.atom_id) > (
                prev.valid_from_utc,
                prev.atom_id,
            ):
                active_auth_by_slot[slot] = atom
        for cid in atom.believed_by_contact_ids:
            key = (cid, slot)
            cur = contact_latest.get(key)
            if cur is None or atom.valid_from_utc >= cur[0]:
                contact_latest[key] = (atom.valid_from_utc, atom.atom_id)

    contact_slot_beliefs = {k: v[1] for k, v in contact_latest.items()}
    active_slot_atom_by_slot = {
        slot: atom.atom_id for slot, atom in sorted(active_auth_by_slot.items())
    }

    stale_by_slot: dict[str, tuple[str, ...]] = {}
    for slot, active_atom in sorted(active_auth_by_slot.items()):
        stale_contacts = sorted(
            cid
            for (cid, s_key), believed_atom_id in contact_slot_beliefs.items()
            if s_key == slot
            and believed_atom_id != active_atom.atom_id
            and cid not in active_atom.believed_by_contact_ids
        )
        if stale_contacts:
            stale_by_slot[slot] = tuple(stale_contacts)

    return EpistemicBeliefReport(
        atoms_with_propagated_beliefs=tuple(updated_atoms),
        active_slot_atom_by_slot=active_slot_atom_by_slot,
        contact_slot_beliefs=contact_slot_beliefs,
        stale_believers_by_slot=stale_by_slot,
    )


def spread_activation(
    graph: SemanticAtomGraph,
    seed_activations: Mapping[str, float],
    *,
    decay_factor: float = 0.65,
    max_hops: int = 3,
    min_activation: float = 0.01,
) -> SpreadingActivationResult:
    """Deterministic matrix spreading activation over `SemanticAtomGraph` using `numpy`."""
    if not graph.atoms_by_id:
        return SpreadingActivationResult(
            scores_by_atom_id={},
            ranked_atom_ids=(),
            updated_atoms=(),
        )

    ordered_ids = sorted(graph.atoms_by_id)
    idx_by_id = {aid: i for i, aid in enumerate(ordered_ids)}
    n = len(ordered_ids)

    seed_vec = np.zeros(n, dtype=np.float64)
    for aid, score in seed_activations.items():
        if aid in idx_by_id:
            seed_vec[idx_by_id[aid]] = float(np.clip(score, 0.0, 1.0))

    adj = np.zeros((n, n), dtype=np.float64)
    for edge in graph.edges:
        u = idx_by_id.get(edge.source_atom_id)
        v = idx_by_id.get(edge.target_atom_id)
        if u is None or v is None or u == v:
            continue
        rel_w = EDGE_TRANSMISSION_WEIGHTS.get(edge.relation_kind, 0.5) * max(0.0, edge.weight)
        # Bidirectional semantic association (slightly attenuated in reverse direction)
        adj[u, v] = max(adj[u, v], rel_w)
        adj[v, u] = max(adj[v, u], rel_w * 0.75)

    act = seed_vec.copy()
    frontier = seed_vec.copy()
    clamped_decay = float(np.clip(decay_factor, 0.0, 0.99))

    for _ in range(max(0, max_hops)):
        frontier = clamped_decay * (adj.T @ frontier)
        frontier = np.where(frontier >= min_activation, frontier, 0.0)
        if not np.any(frontier > 0.0):
            break
        act = np.clip(np.maximum(act, act + frontier), 0.0, 1.0)

    scores: dict[str, float] = {}
    updated_atoms: list[SemanticAtomDto] = []
    for i, aid in enumerate(ordered_ids):
        val = round(float(act[i]), 6)
        if val >= min_activation:
            scores[aid] = val
        else:
            scores[aid] = 0.0
        atom = graph.atoms_by_id[aid]
        updated_atoms.append(atom.model_copy(update={"activation_score": scores[aid]}))

    ranked = tuple(
        aid
        for aid, sc in sorted(scores.items(), key=lambda kv: (-kv[1], kv[0]))
        if sc >= min_activation
    )
    return SpreadingActivationResult(
        scores_by_atom_id=scores,
        ranked_atom_ids=ranked,
        updated_atoms=tuple(updated_atoms),
    )


def traverse_atom_subgraph(
    graph: SemanticAtomGraph,
    seed_atom_ids: Sequence[str],
    *,
    max_hops: int = 2,
    relation_filter: frozenset[AtomRelationKind] | None = None,
) -> tuple[tuple[SemanticAtomDto, ...], tuple[AtomGraphEdge, ...]]:
    """Deterministic BFS subgraph traversal around `seed_atom_ids`."""
    visited: set[str] = set()
    queue: deque[tuple[str, int]] = deque()
    for sid in seed_atom_ids:
        if sid in graph.atoms_by_id and sid not in visited:
            visited.add(sid)
            queue.append((sid, 0))

    collected_edges: list[AtomGraphEdge] = []
    seen_triples: set[tuple[str, str, AtomRelationKind]] = set()

    while queue:
        curr_id, depth = queue.popleft()
        if depth >= max_hops:
            continue
        for edge in graph.edges:
            if relation_filter is not None and edge.relation_kind not in relation_filter:
                continue
            neighbor_id: str | None = None
            if edge.source_atom_id == curr_id:
                neighbor_id = edge.target_atom_id
            elif edge.target_atom_id == curr_id:
                neighbor_id = edge.source_atom_id
            if neighbor_id is not None and neighbor_id in graph.atoms_by_id:
                triple = edge.as_triple()
                if triple not in seen_triples:
                    seen_triples.add(triple)
                    collected_edges.append(edge)
                if neighbor_id not in visited:
                    visited.add(neighbor_id)
                    queue.append((neighbor_id, depth + 1))

    sub_atoms = tuple(
        graph.atoms_by_id[aid]
        for aid in sorted(visited, key=lambda k: (graph.atoms_by_id[k].valid_from_utc, k))
    )
    return sub_atoms, tuple(collected_edges)


def extract_cnt_rev_diff_rows(
    graph: SemanticAtomGraph,
    *,
    situation_id: str | None = None,
) -> tuple[CntRevDiffRow, ...]:
    """Build `CntRevDiffRow` list for all active revised slots in `graph`."""
    rows: list[CntRevDiffRow] = []
    for atom in sorted(
        graph.atoms_by_id.values(),
        key=lambda a: (a.entity_slot_key, a.valid_from_utc, a.atom_id),
    ):
        if atom.valid_until_utc is not None:
            continue
        if situation_id is not None and atom.situation_id != situation_id:
            continue
        if (
            atom.epistemic_status == EpistemicStatus.AUTHORITATIVE
            and atom.cnt_baseline_value is not None
            and atom.cnt_baseline_value != atom.rev_current_value
        ):
            rows.append(
                CntRevDiffRow(
                    slot_label=atom.entity_slot_key,
                    cnt_baseline=atom.cnt_baseline_value,
                    rev_current=atom.rev_current_value,
                    delta_summary=f"{atom.cnt_baseline_value} -> {atom.rev_current_value}",
                    source_citation=atom.citation_prose_atom,
                )
            )
    return tuple(rows)


__all__ = [
    "EDGE_TRANSMISSION_WEIGHTS",
    "AtomGraphEdge",
    "CandidateAtomInput",
    "SlotAtomMutationResult",
    "EpistemicBeliefReport",
    "SpreadingActivationResult",
    "SemanticAtomGraph",
    "format_citation_prose_atom",
    "mutate_slot_atoms",
    "proc_d01_mutate_slot_atoms",
    "ingest_candidate_atom",
    "reconcile_cross_channel_atoms",
    "propagate_epistemic_beliefs",
    "spread_activation",
    "traverse_atom_subgraph",
    "extract_cnt_rev_diff_rows",
]
