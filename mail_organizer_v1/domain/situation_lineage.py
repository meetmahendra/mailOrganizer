# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Situation lineage DAG, subject-hijack splitter & revocation authority FSM (`STEP_04B` § 2 `PROC-D02`).

100% pure deterministic functions & immutable records (zero I/O, zero SQL, zero `datetime.now()`).
"""

from __future__ import annotations

from collections import deque
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Final, Literal

from mail_organizer_v1.contracts import (
    ChannelKind,
    CommitmentDto,
    CommitmentStatus,
    LineageRelationType,
    RecipientAction,
    RevocationChecklistItem,
    SituationMutationType,
    SituationStatus,
    WeighInTrigger,
)

SPLIT_ENTITY_JACCARD_MAX: Final[float] = 0.15
CORROBORATION_WINDOW_HOURS: Final[float] = 24.0
DEFAULT_AFFINITY_MERGE_THRESHOLD: Final[float] = 0.55

_OPEN_COMMITMENT_STATUSES_FOR_REVOCATION: Final[frozenset[CommitmentStatus]] = frozenset(
    {
        CommitmentStatus.PENDING_BOOT_CONFIRM,
        CommitmentStatus.PENDING_CONTACT_DISAMBIGUATION,
        CommitmentStatus.REQUESTED,
        CommitmentStatus.TRIGGER_CONDITION_PENDING,
        CommitmentStatus.COMMITTED,
        CommitmentStatus.PARTIAL_OPEN,
        CommitmentStatus.BLOCKED_BY_ME,
        CommitmentStatus.BLOCKED_BY_THEM,
        CommitmentStatus.DEFECT_REJECTED_REOPENED,
    }
)


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Situation timestamps must be timezone-aware.")
    return dt.astimezone(timezone.utc)


def _norm_tokens(items: Iterable[str]) -> frozenset[str]:
    return frozenset(tok.strip().casefold() for tok in items if tok.strip())


def compute_entity_jaccard(entities_a: Iterable[str], entities_b: Iterable[str]) -> float:
    """Compute set Jaccard similarity $|A \\cap B| / |A \\cup B| \\in [0.0, 1.0]$."""
    set_a = _norm_tokens(entities_a)
    set_b = _norm_tokens(entities_b)
    if not set_a and not set_b:
        return 1.0
    if not set_a or not set_b:
        return 0.0
    return len(set_a & set_b) / len(set_a | set_b)


@dataclass(frozen=True, slots=True)
class SituationRecord:
    """Pure domain representation of a tracked situation node (`PROC-D02`)."""

    situation_id: str
    project_id: str | None
    status: SituationStatus
    initiator_contact_id: str
    initiator_org_rank: int = 0
    sponsor_contact_id: str | None = None
    counterparty_contact_ids: tuple[str, ...] = ()
    deliverable_slot_key: str | None = None
    numeric_quantity: float | None = None
    hard_identifiers: tuple[str, ...] = ()
    entity_tokens: tuple[str, ...] = ()
    primary_recipient_action: RecipientAction = RecipientAction.COMMIT_DELIVERABLE
    seen_root_claim_hashes: tuple[str, ...] = ()
    indep_corroboration_count: int = 1
    thread_ids: tuple[str, ...] = ()
    channels_seen: tuple[ChannelKind, ...] = (ChannelKind.EMAIL,)
    last_activity_utc: datetime = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)


@dataclass(frozen=True, slots=True)
class LineageEdge:
    """Directed parent -> child lineage edge (`EXTENDS | REVOKES_AND_SUCCEEDS | SPLIT_FROM`)."""

    parent_situation_id: str
    child_situation_id: str
    relation_type: LineageRelationType
    created_at_utc: datetime


@dataclass(frozen=True, slots=True)
class IncomingSituationSignal:
    """Normalized incoming event features evaluated by `PROC-D02`."""

    event_id: str
    thread_id: str
    channel: ChannelKind
    occurred_at_utc: datetime
    actor_contact_id: str
    actor_org_rank: int | None = None
    is_same_org_hierarchy: bool = False
    is_unverified_third_party: bool = False
    counterparty_contact_ids: tuple[str, ...] = ()
    root_claim_hash: str = ""
    hard_identifiers: tuple[str, ...] = ()
    entity_tokens: tuple[str, ...] = ()
    deliverable_slot_key: str | None = None
    numeric_quantity: float | None = None
    recipient_action: RecipientAction = RecipientAction.COMMIT_DELIVERABLE
    is_revocation: bool = False
    spawns_successor_on_revoke: bool = False
    has_explicit_parameter_revision: bool = False
    has_additive_extension: bool = False
    proposed_new_situation_id: str | None = None


@dataclass(frozen=True, slots=True)
class SituationAffinityScore:
    """Multi-signal situation affinity breakdown for cross-channel linking vs splitting."""

    situation_id: str
    total_affinity: float
    shared_hard_identifiers: tuple[str, ...]
    entity_jaccard: float
    same_counterparty: bool
    same_deliverable_slot: bool
    same_thread: bool
    is_subject_hijack_split: bool


@dataclass(frozen=True, slots=True)
class SituationMutationDecision:
    """Deterministic `PROC-D02` evaluation result."""

    mutation_type: SituationMutationType
    primary_situation: SituationRecord
    spawned_situation: SituationRecord | None
    lineage_edge: LineageEdge | None
    weigh_in_trigger: WeighInTrigger
    updated_commitments: tuple[CommitmentDto, ...]
    revocation_checklist: tuple[RevocationChecklistItem, ...]
    affinity: SituationAffinityScore | None


@dataclass(frozen=True, slots=True)
class SituationLineageDag:
    """Cycle-free parent-child `SituationRecord` lineage DAG."""

    situations_by_id: dict[str, SituationRecord]
    edges: tuple[LineageEdge, ...] = ()

    @classmethod
    def empty(cls) -> SituationLineageDag:
        return cls(situations_by_id={}, edges=())

    def with_edge(self, edge: LineageEdge) -> SituationLineageDag:
        """Return a new DAG with `edge` added, enforcing acyclicity."""
        if edge.parent_situation_id == edge.child_situation_id:
            raise ValueError("Lineage self-loop is forbidden.")
        if edge.parent_situation_id in self.descendants_of(edge.child_situation_id):
            raise ValueError(
                f"Lineage cycle detected: {edge.parent_situation_id} is already a "
                f"descendant of {edge.child_situation_id}."
            )
        existing = {
            (e.parent_situation_id, e.child_situation_id, e.relation_type) for e in self.edges
        }
        key = (edge.parent_situation_id, edge.child_situation_id, edge.relation_type)
        new_edges = self.edges if key in existing else (*self.edges, edge)
        return SituationLineageDag(situations_by_id=dict(self.situations_by_id), edges=new_edges)

    def children_of(
        self,
        situation_id: str,
        *,
        relation_filter: frozenset[LineageRelationType] | None = None,
    ) -> tuple[str, ...]:
        return tuple(
            e.child_situation_id
            for e in self.edges
            if e.parent_situation_id == situation_id
            and (relation_filter is None or e.relation_type in relation_filter)
        )

    def parents_of(self, situation_id: str) -> tuple[str, ...]:
        return tuple(
            e.parent_situation_id
            for e in self.edges
            if e.child_situation_id == situation_id
        )

    def descendants_of(self, situation_id: str) -> tuple[str, ...]:
        visited: list[str] = []
        seen: set[str] = set()
        queue: deque[str] = deque(self.children_of(situation_id))
        while queue:
            curr = queue.popleft()
            if curr not in seen:
                seen.add(curr)
                visited.append(curr)
                queue.extend(self.children_of(curr))
        return tuple(visited)

    def ancestors_of(self, situation_id: str) -> tuple[str, ...]:
        visited: list[str] = []
        seen: set[str] = set()
        queue: deque[str] = deque(self.parents_of(situation_id))
        while queue:
            curr = queue.popleft()
            if curr not in seen:
                seen.add(curr)
                visited.append(curr)
                queue.extend(self.parents_of(curr))
        return tuple(visited)

    def resolve_active_successor(self, situation_id: str) -> SituationRecord | None:
        """Follow `REVOKES_AND_SUCCEEDS` chain to the latest active successor situation."""
        curr_id = situation_id
        visited: set[str] = {curr_id}
        while True:
            succ_ids = self.children_of(
                curr_id,
                relation_filter=frozenset({LineageRelationType.REVOKES_AND_SUCCEEDS}),
            )
            if not succ_ids:
                break
            next_id = succ_ids[-1]
            if next_id in visited:
                break
            visited.add(next_id)
            curr_id = next_id
        return self.situations_by_id.get(curr_id)


def is_revocation_authorized(
    situation: SituationRecord,
    signal: IncomingSituationSignal,
) -> bool:
    """`PROC-D02` § 2.4 revocation authority gate.

    `authorized = (actor_id == initiator_id) or (actor_org_rank >= initiator_rank) or (actor_id == sponsor_id)`
    Unverified third parties (`is_unverified_third_party == True`) never satisfy org-rank parity.
    """
    actor = signal.actor_contact_id.strip()
    if not actor or signal.is_unverified_third_party:
        return False
    if actor == situation.initiator_contact_id.strip():
        return True
    if (
        situation.sponsor_contact_id is not None
        and actor == situation.sponsor_contact_id.strip()
    ):
        return True
    if (
        signal.is_same_org_hierarchy
        and signal.actor_org_rank is not None
        and signal.actor_org_rank >= situation.initiator_org_rank
    ):
        return True
    return False


def compute_situation_affinity(
    existing: SituationRecord,
    signal: IncomingSituationSignal,
) -> SituationAffinityScore:
    """Compute multi-signal situation affinity and detect subject-hijack thread splits."""
    event_utc = _ensure_utc(signal.occurred_at_utc)
    last_utc = _ensure_utc(existing.last_activity_utc)

    hard_existing = _norm_tokens(existing.hard_identifiers)
    hard_incoming = _norm_tokens(signal.hard_identifiers)
    shared_hard = tuple(sorted(hard_existing & hard_incoming))
    conflicting_hard = bool(hard_existing and hard_incoming and not shared_hard)

    jaccard = compute_entity_jaccard(existing.entity_tokens, signal.entity_tokens)
    same_thread = signal.thread_id in existing.thread_ids

    existing_cps = frozenset(
        tok
        for tok in (
            *_norm_tokens(existing.counterparty_contact_ids),
            existing.initiator_contact_id.strip().casefold(),
        )
        if tok
    )
    incoming_cps = frozenset(
        tok
        for tok in (
            *_norm_tokens(signal.counterparty_contact_ids),
            signal.actor_contact_id.strip().casefold(),
        )
        if tok
    )
    same_counterparty = bool(existing_cps & incoming_cps)

    same_slot = bool(
        existing.deliverable_slot_key
        and signal.deliverable_slot_key
        and existing.deliverable_slot_key.strip().casefold()
        == signal.deliverable_slot_key.strip().casefold()
    )

    # PROC-D02 Rule 5: entity_jaccard < 0.15 and distinct RecipientAction on one thread -> SPLIT_FROM
    is_hijack_split = (
        same_thread
        and not shared_hard
        and jaccard < SPLIT_ENTITY_JACCARD_MAX
        and signal.recipient_action != existing.primary_recipient_action
    )

    delta_hours = abs((event_utc - last_utc).total_seconds()) / 3600.0
    recency_bonus = 0.15 if delta_hours <= CORROBORATION_WINDOW_HOURS else (0.05 if delta_hours <= 168.0 else 0.0)

    if is_hijack_split:
        affinity = jaccard * 0.25
    elif shared_hard:
        affinity = min(1.0, 0.75 + 0.15 * jaccard + (0.10 if same_counterparty else 0.0))
    elif conflicting_hard:
        affinity = max(0.0, 0.20 * jaccard)
    else:
        affinity = min(
            1.0,
            (0.35 * jaccard)
            + (0.30 if same_slot else 0.0)
            + (0.20 if same_counterparty else 0.0)
            + recency_bonus,
        )

    return SituationAffinityScore(
        situation_id=existing.situation_id,
        total_affinity=round(affinity, 6),
        shared_hard_identifiers=shared_hard,
        entity_jaccard=round(jaccard, 6),
        same_counterparty=same_counterparty,
        same_deliverable_slot=same_slot,
        same_thread=same_thread,
        is_subject_hijack_split=is_hijack_split,
    )


def _merge_tuple_str(existing: Sequence[str], extra: Iterable[str]) -> tuple[str, ...]:
    seen: set[str] = set()
    out: list[str] = []
    for item in (*existing, *extra):
        cleaned = item.strip()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            out.append(cleaned)
    return tuple(out)


def _merge_channels(
    existing: Sequence[ChannelKind],
    channel: ChannelKind,
) -> tuple[ChannelKind, ...]:
    if channel in existing:
        return tuple(existing)
    return (*existing, channel)


def evaluate_situation_mutation(
    existing: SituationRecord | None,
    signal: IncomingSituationSignal,
    *,
    open_commitments: Sequence[CommitmentDto] = (),
    keep_open_commitment_ids: frozenset[str] = frozenset(),
) -> SituationMutationDecision:
    """`PROC-D02` deterministic situation mutation, corroboration, split & revocation FSM."""
    event_utc = _ensure_utc(signal.occurred_at_utc)
    new_sit_id = signal.proposed_new_situation_id or f"sit_{signal.event_id}"

    if existing is None:
        fresh = SituationRecord(
            situation_id=new_sit_id,
            project_id=None,
            status=SituationStatus.ACTIVE,
            initiator_contact_id=signal.actor_contact_id,
            initiator_org_rank=signal.actor_org_rank or 0,
            sponsor_contact_id=None,
            counterparty_contact_ids=signal.counterparty_contact_ids,
            deliverable_slot_key=signal.deliverable_slot_key,
            numeric_quantity=signal.numeric_quantity,
            hard_identifiers=signal.hard_identifiers,
            entity_tokens=signal.entity_tokens,
            primary_recipient_action=signal.recipient_action,
            seen_root_claim_hashes=(signal.root_claim_hash,) if signal.root_claim_hash else (),
            indep_corroboration_count=1,
            thread_ids=(signal.thread_id,) if signal.thread_id else (),
            channels_seen=(signal.channel,),
            last_activity_utc=event_utc,
        )
        return SituationMutationDecision(
            mutation_type=SituationMutationType.NEW_SITUATION,
            primary_situation=fresh,
            spawned_situation=None,
            lineage_edge=None,
            weigh_in_trigger=WeighInTrigger.NONE,
            updated_commitments=tuple(open_commitments),
            revocation_checklist=(),
            affinity=None,
        )

    affinity = compute_situation_affinity(existing, signal)

    # Rule 1: root_claim_hash in seen_root_hashes -> FORWARDED_COPY (indep_corroboration_count += 0)
    if signal.root_claim_hash and signal.root_claim_hash in existing.seen_root_claim_hashes:
        updated_existing = replace(
            existing,
            thread_ids=_merge_tuple_str(existing.thread_ids, (signal.thread_id,)),
            channels_seen=_merge_channels(existing.channels_seen, signal.channel),
        )
        return SituationMutationDecision(
            mutation_type=SituationMutationType.FORWARDED_COPY,
            primary_situation=updated_existing,
            spawned_situation=None,
            lineage_edge=None,
            weigh_in_trigger=WeighInTrigger.NONE,
            updated_commitments=tuple(open_commitments),
            revocation_checklist=(),
            affinity=affinity,
        )

    # Rule 5: Subject hijack / topic drift on same thread -> SPLIT_FROM sibling situation
    if affinity.is_subject_hijack_split and not signal.is_revocation:
        sibling = SituationRecord(
            situation_id=new_sit_id,
            project_id=existing.project_id,
            status=SituationStatus.ACTIVE,
            initiator_contact_id=signal.actor_contact_id,
            initiator_org_rank=signal.actor_org_rank or 0,
            sponsor_contact_id=existing.sponsor_contact_id,
            counterparty_contact_ids=signal.counterparty_contact_ids or existing.counterparty_contact_ids,
            deliverable_slot_key=signal.deliverable_slot_key,
            numeric_quantity=signal.numeric_quantity,
            hard_identifiers=signal.hard_identifiers,
            entity_tokens=signal.entity_tokens,
            primary_recipient_action=signal.recipient_action,
            seen_root_claim_hashes=(signal.root_claim_hash,) if signal.root_claim_hash else (),
            indep_corroboration_count=1,
            thread_ids=(signal.thread_id,) if signal.thread_id else (),
            channels_seen=(signal.channel,),
            last_activity_utc=event_utc,
        )
        edge = LineageEdge(
            parent_situation_id=existing.situation_id,
            child_situation_id=sibling.situation_id,
            relation_type=LineageRelationType.SPLIT_FROM,
            created_at_utc=event_utc,
        )
        return SituationMutationDecision(
            mutation_type=SituationMutationType.SPLIT_FROM,
            primary_situation=existing,
            spawned_situation=sibling,
            lineage_edge=edge,
            weigh_in_trigger=WeighInTrigger.NONE,
            updated_commitments=tuple(open_commitments),
            revocation_checklist=(),
            affinity=affinity,
        )

    # Rule 4: Revocation Authority Gate (REVOKES_TERMINATES | REVOKES_AND_SPAWNS_SUCCESSOR)
    if signal.is_revocation:
        mut_type = (
            SituationMutationType.REVOKES_AND_SPAWNS_SUCCESSOR
            if signal.spawns_successor_on_revoke
            else SituationMutationType.REVOKES_TERMINATES
        )
        if not is_revocation_authorized(existing, signal):
            held_sit = replace(
                existing,
                status=SituationStatus.UNVERIFIED_THIRD_PARTY_REVOCATION,
                seen_root_claim_hashes=_merge_tuple_str(
                    existing.seen_root_claim_hashes,
                    (signal.root_claim_hash,),
                ),
                channels_seen=_merge_channels(existing.channels_seen, signal.channel),
                last_activity_utc=max(_ensure_utc(existing.last_activity_utc), event_utc),
            )
            return SituationMutationDecision(
                mutation_type=mut_type,
                primary_situation=held_sit,
                spawned_situation=None,
                lineage_edge=None,
                weigh_in_trigger=WeighInTrigger.W3_AUTHORITY_BREACH,
                updated_commitments=tuple(open_commitments),
                revocation_checklist=(),
                affinity=affinity,
            )

        # Authorized revocation -> PENDING_REVOCATION_CONFIRM + checklist + optional successor
        paused_commitments: list[CommitmentDto] = []
        checklist: list[RevocationChecklistItem] = []
        for cmt in open_commitments:
            if (
                cmt.situation_id in {None, existing.situation_id}
                and cmt.status in _OPEN_COMMITMENT_STATUSES_FOR_REVOCATION
            ):
                paused_commitments.append(
                    cmt.model_copy(update={"status": CommitmentStatus.PENDING_REVOCATION_CONFIRM})
                )
                rec_action: Literal["CANCEL", "KEEP_OPEN"] = (
                    "KEEP_OPEN" if cmt.commitment_id in keep_open_commitment_ids else "CANCEL"
                )
                checklist.append(
                    RevocationChecklistItem(
                        commitment_id=cmt.commitment_id,
                        title_short=cmt.title_short,
                        recommended_action=rec_action,
                        owner_selected_keep=None,
                    )
                )
            else:
                paused_commitments.append(cmt)

        pending_parent = replace(
            existing,
            status=SituationStatus.PENDING_REVOCATION_CONFIRM,
            seen_root_claim_hashes=_merge_tuple_str(
                existing.seen_root_claim_hashes,
                (signal.root_claim_hash,),
            ),
            thread_ids=_merge_tuple_str(existing.thread_ids, (signal.thread_id,)),
            channels_seen=_merge_channels(existing.channels_seen, signal.channel),
            last_activity_utc=max(_ensure_utc(existing.last_activity_utc), event_utc),
        )

        successor: SituationRecord | None = None
        rev_edge: LineageEdge | None = None
        if signal.spawns_successor_on_revoke:
            successor = SituationRecord(
                situation_id=new_sit_id,
                project_id=existing.project_id,
                status=SituationStatus.ACTIVE,
                initiator_contact_id=signal.actor_contact_id,
                initiator_org_rank=signal.actor_org_rank or existing.initiator_org_rank,
                sponsor_contact_id=existing.sponsor_contact_id,
                counterparty_contact_ids=signal.counterparty_contact_ids
                or existing.counterparty_contact_ids,
                deliverable_slot_key=signal.deliverable_slot_key or existing.deliverable_slot_key,
                numeric_quantity=signal.numeric_quantity,
                hard_identifiers=signal.hard_identifiers,
                entity_tokens=signal.entity_tokens or existing.entity_tokens,
                primary_recipient_action=signal.recipient_action,
                seen_root_claim_hashes=(signal.root_claim_hash,) if signal.root_claim_hash else (),
                indep_corroboration_count=1,
                thread_ids=(signal.thread_id,) if signal.thread_id else (),
                channels_seen=(signal.channel,),
                last_activity_utc=event_utc,
            )
            rev_edge = LineageEdge(
                parent_situation_id=pending_parent.situation_id,
                child_situation_id=successor.situation_id,
                relation_type=LineageRelationType.REVOKES_AND_SUCCEEDS,
                created_at_utc=event_utc,
            )

        return SituationMutationDecision(
            mutation_type=mut_type,
            primary_situation=pending_parent,
            spawned_situation=successor,
            lineage_edge=rev_edge,
            weigh_in_trigger=WeighInTrigger.NONE,
            updated_commitments=tuple(paused_commitments),
            revocation_checklist=tuple(checklist),
            affinity=affinity,
        )

    # Compute numeric equality & elapsed hours for Rules 2 & 3
    qty_equal = (
        existing.numeric_quantity is not None
        and signal.numeric_quantity is not None
        and abs(existing.numeric_quantity - signal.numeric_quantity) <= 1e-6
    ) or (existing.numeric_quantity is None and signal.numeric_quantity is None)
    qty_changed = (
        existing.numeric_quantity is not None
        and signal.numeric_quantity is not None
        and abs(existing.numeric_quantity - signal.numeric_quantity) > 1e-6
    )
    delta_t = abs(event_utc - _ensure_utc(existing.last_activity_utc))

    merged_hashes = _merge_tuple_str(existing.seen_root_claim_hashes, (signal.root_claim_hash,))
    merged_threads = _merge_tuple_str(existing.thread_ids, (signal.thread_id,))
    merged_channels = _merge_channels(existing.channels_seen, signal.channel)
    merged_entities = _merge_tuple_str(existing.entity_tokens, signal.entity_tokens)
    merged_ids = _merge_tuple_str(existing.hard_identifiers, signal.hard_identifiers)
    latest_utc = max(_ensure_utc(existing.last_activity_utc), event_utc)

    # Explicit additive extension (optionally spawning an EXTENDS child when proposed_new_situation_id set)
    if signal.has_additive_extension and (affinity.shared_hard_identifiers or affinity.same_deliverable_slot):
        updated_sit = replace(
            existing,
            hard_identifiers=merged_ids,
            entity_tokens=merged_entities,
            seen_root_claim_hashes=merged_hashes,
            thread_ids=merged_threads,
            channels_seen=merged_channels,
            last_activity_utc=latest_utc,
        )
        ext_child: SituationRecord | None = None
        ext_edge: LineageEdge | None = None
        if signal.proposed_new_situation_id:
            ext_child = SituationRecord(
                situation_id=signal.proposed_new_situation_id,
                project_id=existing.project_id,
                status=SituationStatus.ACTIVE,
                initiator_contact_id=signal.actor_contact_id,
                initiator_org_rank=signal.actor_org_rank or 0,
                sponsor_contact_id=existing.sponsor_contact_id,
                counterparty_contact_ids=signal.counterparty_contact_ids
                or existing.counterparty_contact_ids,
                deliverable_slot_key=signal.deliverable_slot_key or existing.deliverable_slot_key,
                numeric_quantity=signal.numeric_quantity,
                hard_identifiers=signal.hard_identifiers,
                entity_tokens=signal.entity_tokens,
                primary_recipient_action=signal.recipient_action,
                seen_root_claim_hashes=(signal.root_claim_hash,) if signal.root_claim_hash else (),
                indep_corroboration_count=1,
                thread_ids=(signal.thread_id,) if signal.thread_id else (),
                channels_seen=(signal.channel,),
                last_activity_utc=event_utc,
            )
            ext_edge = LineageEdge(
                parent_situation_id=existing.situation_id,
                child_situation_id=ext_child.situation_id,
                relation_type=LineageRelationType.EXTENDS,
                created_at_utc=event_utc,
            )
        return SituationMutationDecision(
            mutation_type=SituationMutationType.ADDITIVE_EXTENSION,
            primary_situation=updated_sit,
            spawned_situation=ext_child,
            lineage_edge=ext_edge,
            weigh_in_trigger=WeighInTrigger.NONE,
            updated_commitments=tuple(open_commitments),
            revocation_checklist=(),
            affinity=affinity,
        )

    # Parameter revision on shared hard ID or explicit revision cue
    if (affinity.shared_hard_identifiers and (qty_changed or signal.has_explicit_parameter_revision)) or (
        affinity.same_deliverable_slot
        and affinity.same_counterparty
        and signal.has_explicit_parameter_revision
    ):
        revised = replace(
            existing,
            numeric_quantity=(
                signal.numeric_quantity
                if signal.numeric_quantity is not None
                else existing.numeric_quantity
            ),
            hard_identifiers=merged_ids,
            entity_tokens=merged_entities,
            seen_root_claim_hashes=merged_hashes,
            thread_ids=merged_threads,
            channels_seen=merged_channels,
            last_activity_utc=latest_utc,
        )
        return SituationMutationDecision(
            mutation_type=SituationMutationType.PARAMETER_REVISION,
            primary_situation=revised,
            spawned_situation=None,
            lineage_edge=None,
            weigh_in_trigger=WeighInTrigger.NONE,
            updated_commitments=tuple(open_commitments),
            revocation_checklist=(),
            affinity=affinity,
        )

    # Rule 2: (shared_hard_identifiers != empty) OR
    # (same_deliverable_slot and numeric_qty_equal and abs(T_event - last_activity_utc) <= 24h)
    # -> CORROBORATES_EXISTING (indep_corroboration_count += 1)
    if affinity.shared_hard_identifiers or (
        affinity.same_deliverable_slot
        and qty_equal
        and delta_t <= timedelta(hours=CORROBORATION_WINDOW_HOURS)
    ):
        corroborated = replace(
            existing,
            hard_identifiers=merged_ids,
            entity_tokens=merged_entities,
            seen_root_claim_hashes=merged_hashes,
            indep_corroboration_count=existing.indep_corroboration_count + 1,
            thread_ids=merged_threads,
            channels_seen=merged_channels,
            last_activity_utc=latest_utc,
        )
        return SituationMutationDecision(
            mutation_type=SituationMutationType.CORROBORATES_EXISTING,
            primary_situation=corroborated,
            spawned_situation=None,
            lineage_edge=None,
            weigh_in_trigger=WeighInTrigger.NONE,
            updated_commitments=tuple(open_commitments),
            revocation_checklist=(),
            affinity=affinity,
        )

    # Rule 3: Same counterparty + same deliverable without hard ID and
    # abs(T_event - last_activity_utc) > 24h (or colliding duplicate vs repeat-order signals)
    # -> AMBIGUOUS_DUPLICATE_OR_NEW
    if (
        affinity.same_counterparty
        and affinity.same_deliverable_slot
        and not affinity.shared_hard_identifiers
        and (delta_t > timedelta(hours=CORROBORATION_WINDOW_HOURS) or not qty_equal)
    ):
        ambiguous = replace(
            existing,
            status=SituationStatus.AMBIGUOUS_DUPLICATE_OR_NEW,
            entity_tokens=merged_entities,
            seen_root_claim_hashes=merged_hashes,
            thread_ids=merged_threads,
            channels_seen=merged_channels,
            last_activity_utc=latest_utc,
        )
        return SituationMutationDecision(
            mutation_type=SituationMutationType.AMBIGUOUS_DUPLICATE_OR_NEW,
            primary_situation=ambiguous,
            spawned_situation=None,
            lineage_edge=None,
            weigh_in_trigger=WeighInTrigger.NONE,
            updated_commitments=tuple(open_commitments),
            revocation_checklist=(),
            affinity=affinity,
        )

    # High multi-signal affinity cross-channel continuation merge
    if affinity.total_affinity >= DEFAULT_AFFINITY_MERGE_THRESHOLD:
        merged_cont = replace(
            existing,
            hard_identifiers=merged_ids,
            entity_tokens=merged_entities,
            seen_root_claim_hashes=merged_hashes,
            indep_corroboration_count=existing.indep_corroboration_count + 1,
            thread_ids=merged_threads,
            channels_seen=merged_channels,
            last_activity_utc=latest_utc,
        )
        return SituationMutationDecision(
            mutation_type=SituationMutationType.CORROBORATES_EXISTING,
            primary_situation=merged_cont,
            spawned_situation=None,
            lineage_edge=None,
            weigh_in_trigger=WeighInTrigger.NONE,
            updated_commitments=tuple(open_commitments),
            revocation_checklist=(),
            affinity=affinity,
        )

    # Otherwise distinct new situation
    distinct_new = SituationRecord(
        situation_id=new_sit_id,
        project_id=existing.project_id,
        status=SituationStatus.ACTIVE,
        initiator_contact_id=signal.actor_contact_id,
        initiator_org_rank=signal.actor_org_rank or 0,
        sponsor_contact_id=None,
        counterparty_contact_ids=signal.counterparty_contact_ids,
        deliverable_slot_key=signal.deliverable_slot_key,
        numeric_quantity=signal.numeric_quantity,
        hard_identifiers=signal.hard_identifiers,
        entity_tokens=signal.entity_tokens,
        primary_recipient_action=signal.recipient_action,
        seen_root_claim_hashes=(signal.root_claim_hash,) if signal.root_claim_hash else (),
        indep_corroboration_count=1,
        thread_ids=(signal.thread_id,) if signal.thread_id else (),
        channels_seen=(signal.channel,),
        last_activity_utc=event_utc,
    )
    return SituationMutationDecision(
        mutation_type=SituationMutationType.NEW_SITUATION,
        primary_situation=distinct_new,
        spawned_situation=None,
        lineage_edge=None,
        weigh_in_trigger=WeighInTrigger.NONE,
        updated_commitments=tuple(open_commitments),
        revocation_checklist=(),
        affinity=affinity,
    )


proc_d02_evaluate_situation = evaluate_situation_mutation


def link_signal_to_best_situation(
    candidates: Sequence[SituationRecord],
    signal: IncomingSituationSignal,
    *,
    open_commitments: Sequence[CommitmentDto] = (),
    keep_open_commitment_ids: frozenset[str] = frozenset(),
) -> SituationMutationDecision:
    """Select the highest-affinity candidate situation (or same-thread parent) and run `PROC-D02`."""
    if not candidates:
        return evaluate_situation_mutation(
            None,
            signal,
            open_commitments=open_commitments,
            keep_open_commitment_ids=keep_open_commitment_ids,
        )

    scored = [(sit, compute_situation_affinity(sit, signal)) for sit in candidates]
    # Prefer exact root-hash match first, then shared hard IDs, then same-thread hijack check, then max affinity
    for sit, _aff in scored:
        if signal.root_claim_hash and signal.root_claim_hash in sit.seen_root_claim_hashes:
            return evaluate_situation_mutation(
                sit,
                signal,
                open_commitments=open_commitments,
                keep_open_commitment_ids=keep_open_commitment_ids,
            )

    best_sit, best_aff = max(
        scored,
        key=lambda item: (
            1 if item[1].shared_hard_identifiers else 0,
            1 if (item[1].same_counterparty and item[1].same_deliverable_slot) else 0,
            1 if item[1].same_thread else 0,
            item[1].total_affinity,
        ),
    )
    if (
        best_aff.shared_hard_identifiers
        or (best_aff.same_counterparty and best_aff.same_deliverable_slot)
        or best_aff.same_thread
        or best_aff.total_affinity >= DEFAULT_AFFINITY_MERGE_THRESHOLD
    ):
        return evaluate_situation_mutation(
            best_sit,
            signal,
            open_commitments=open_commitments,
            keep_open_commitment_ids=keep_open_commitment_ids,
        )

    return evaluate_situation_mutation(
        None,
        signal,
        open_commitments=open_commitments,
        keep_open_commitment_ids=keep_open_commitment_ids,
    )


def apply_revocation_checklist_confirmation(
    situation: SituationRecord,
    commitments: Sequence[CommitmentDto],
    checklist_items: Sequence[RevocationChecklistItem],
    *,
    has_successor: bool = False,
) -> tuple[SituationRecord, tuple[CommitmentDto, ...]]:
    """Finalize `PENDING_REVOCATION_CONFIRM` after owner confirms `RevocationChecklistItem` choices."""
    decision_by_id: dict[str, bool] = {}
    for item in checklist_items:
        keep = (
            item.owner_selected_keep
            if item.owner_selected_keep is not None
            else (item.recommended_action == "KEEP_OPEN")
        )
        decision_by_id[item.commitment_id] = keep

    final_commitments: list[CommitmentDto] = []
    for cmt in commitments:
        if cmt.commitment_id in decision_by_id and cmt.status == CommitmentStatus.PENDING_REVOCATION_CONFIRM:
            if decision_by_id[cmt.commitment_id]:
                final_commitments.append(cmt.model_copy(update={"status": CommitmentStatus.COMMITTED}))
            else:
                target_closed = (
                    CommitmentStatus.SUPERSEDED if has_successor else CommitmentStatus.CANCELLED
                )
                final_commitments.append(cmt.model_copy(update={"status": target_closed}))
        else:
            final_commitments.append(cmt)

    final_sit_status = (
        SituationStatus.SUPERSEDED_BY_CHAIN if has_successor else SituationStatus.REVOKED
    )
    return replace(situation, status=final_sit_status), tuple(final_commitments)


def select_best_faceted_situation_id(
    candidates: Sequence[SituationRecord],
    signal: IncomingSituationSignal,
    *,
    target_project_id: str | None = None,
) -> str | None:
    """Select the matching `(Project, Facet)` situation without merging distinct topic facets."""
    if not candidates:
        return None
    sig_slot = (signal.deliverable_slot_key or "").strip().casefold()
    best_id: str | None = None
    best_rank: tuple[int, int, float] = (-1, -1, -1.0)
    for cand in candidates:
        if (
            target_project_id is not None
            and cand.project_id is not None
            and cand.project_id != target_project_id
        ):
            continue
        cand_slot = (cand.deliverable_slot_key or "").strip().casefold()
        # Never collapse two distinct explicit facets (e.g. sow_version vs billable_hours)
        if (
            sig_slot
            and cand_slot
            and sig_slot != "general_alignment"
            and cand_slot != "general_alignment"
            and sig_slot != cand_slot
        ):
            continue
        aff = compute_situation_affinity(cand, signal)
        same_proj = int(
            target_project_id is not None and cand.project_id == target_project_id
        )
        facet_match = int(bool(sig_slot and cand_slot and sig_slot == cand_slot))
        if (
            (same_proj and (facet_match or cand_slot == "general_alignment"))
            or (aff.same_counterparty and facet_match)
            or aff.shared_hard_identifiers
            or aff.total_affinity >= DEFAULT_AFFINITY_MERGE_THRESHOLD
        ):
            rank = (same_proj + facet_match, int(aff.same_counterparty), aff.total_affinity)
            if rank > best_rank:
                best_rank = rank
                best_id = cand.situation_id
    return best_id


__all__ = [
    "SPLIT_ENTITY_JACCARD_MAX",
    "CORROBORATION_WINDOW_HOURS",
    "DEFAULT_AFFINITY_MERGE_THRESHOLD",
    "SituationRecord",
    "LineageEdge",
    "IncomingSituationSignal",
    "SituationAffinityScore",
    "SituationMutationDecision",
    "SituationLineageDag",
    "compute_entity_jaccard",
    "is_revocation_authorized",
    "compute_situation_affinity",
    "evaluate_situation_mutation",
    "proc_d02_evaluate_situation",
    "link_signal_to_best_situation",
    "apply_revocation_checklist_confirmation",
    "select_best_faceted_situation_id",
]
