# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Nightly `02:00` Ebbinghaus/ACT-R activation decay & memory tier condenser (`STEP_04B` § 6 `PROC-D08`).

Equation: $A_{t+1} = \\min(1.0, A_t e^{-0.05 \\Delta t} + 0.25 \\mathbb{I}(\\text{ref}))$.
Transitions `HOT_ACTIVE -> WARM_RECENT -> CONDENSED_ARCHIVE` + `:memory:` RAM eviction while
protecting open commitments, active disputes, legal/financial anchors, and pinned VIP facts.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
import math
from typing import Final

from mail_organizer_v1.contracts import (
    AtomKind,
    CommitmentDto,
    DecayLambdaPerDay,
    DecayRefBoost,
    EpistemicStatus,
    FactVolatility,
    MemoryTier,
    ProjectStatus,
    SemanticAtomDto,
    SituationStatus,
)
from mail_organizer_v1.domain.commitment_machine import (
    TERMINAL_COMMITMENT_STATUSES,
    resolve_pure_tz,
)

HOT_TIER_MIN_SCORE: Final[float] = 0.50
WARM_TIER_MIN_SCORE: Final[float] = 0.20
NIGHTLY_MAINTENANCE_HOUR_LOCAL: Final[int] = 2

_CONTESTED_SITUATION_STATUSES: Final[frozenset[SituationStatus]] = frozenset(
    {
        SituationStatus.CONTESTED,
        SituationStatus.AMBIGUOUS_DUPLICATE_OR_NEW,
        SituationStatus.PENDING_REVOCATION_CONFIRM,
        SituationStatus.UNVERIFIED_THIRD_PARTY_REVOCATION,
    }
)

_CONTESTED_EPISTEMIC_STATUSES: Final[frozenset[EpistemicStatus]] = frozenset(
    {
        EpistemicStatus.DISPUTED,
        EpistemicStatus.UNAUTHORIZED_PENDING_RATIFICATION,
    }
)


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Decay condenser timestamps must be timezone-aware.")
    return dt.astimezone(timezone.utc)


def is_nightly_02h_window(now_utc: datetime, *, local_tz: str = "UTC") -> bool:
    """Return True when `now_utc` falls inside the `02:00–02:59` local maintenance window."""
    tz_obj = resolve_pure_tz(local_tz)
    local_dt = _ensure_utc(now_utc).astimezone(tz_obj)
    return local_dt.hour == NIGHTLY_MAINTENANCE_HOUR_LOCAL


def compute_decayed_activation(
    current_activation: float,
    elapsed_days: float,
    *,
    was_referenced: bool = False,
    decay_lambda: float = DecayLambdaPerDay,
    ref_boost: float = DecayRefBoost,
) -> float:
    """`PROC-D08` exact activation decay equation:
    $A_{t+1} = \\min(1.0, A_t e^{-0.05 \\Delta t} + 0.25 \\mathbb{I}(\\text{ref}))$.
    """
    clamped_a = max(0.0, min(1.0, float(current_activation)))
    dt_days = max(0.0, float(elapsed_days))
    decayed = clamped_a * math.exp(-decay_lambda * dt_days)
    boost = ref_boost if was_referenced else 0.0
    return round(min(1.0, decayed + boost), 6)


def resolve_memory_tier(
    activation_score: float,
    *,
    has_open_commitment: bool = False,
    has_active_dispute: bool = False,
    is_legal_or_financial_anchor: bool = False,
    is_pinned_vip: bool = False,
    hot_threshold: float = HOT_TIER_MIN_SCORE,
    warm_threshold: float = WARM_TIER_MIN_SCORE,
) -> tuple[MemoryTier, bool]:
    """Determine `(MemoryTier, evict_from_ram_index)` with protection guards against condensation."""
    if has_open_commitment or has_active_dispute or is_pinned_vip:
        return MemoryTier.HOT_ACTIVE, False

    if activation_score >= hot_threshold:
        return MemoryTier.HOT_ACTIVE, False

    if activation_score >= warm_threshold or is_legal_or_financial_anchor:
        return MemoryTier.WARM_RECENT, False

    return MemoryTier.CONDENSED_ARCHIVE, True


@dataclass(frozen=True, slots=True)
class AtomDecayContext:
    """Per-atom context signals evaluated during the `02:00` nightly decay & condensation pass."""

    atom: SemanticAtomDto
    last_evaluated_utc: datetime
    was_referenced: bool = False
    situation_status: SituationStatus | None = None
    is_legal_or_financial_anchor: bool = False
    is_pinned_vip: bool = False


@dataclass(frozen=True, slots=True)
class CondensedThreadDigest:
    """Compacted archive digest for a resolved routine thread evicted from `:memory:` RAM FTS."""

    thread_id: str
    situation_id: str | None
    condensed_at_utc: datetime
    preserved_atom_ids: tuple[str, ...]
    digest_summary: str


@dataclass(frozen=True, slots=True)
class NightlyDecayPassResult:
    """Deterministic output of `PROC-D08` nightly `02:00` decay & condensation pass."""

    updated_atoms: tuple[SemanticAtomDto, ...]
    evicted_ram_atom_ids: tuple[str, ...]
    protected_atom_ids: tuple[str, ...]
    condensed_thread_digests: tuple[CondensedThreadDigest, ...]


def run_nightly_decay_pass(
    atom_contexts: Sequence[AtomDecayContext],
    *,
    now_utc: datetime,
    commitments: Sequence[CommitmentDto] = (),
    hot_threshold: float = HOT_TIER_MIN_SCORE,
    warm_threshold: float = WARM_TIER_MIN_SCORE,
) -> NightlyDecayPassResult:
    """Execute `PROC-D08` activation decay, tier demotion/promotion, and `:memory:` eviction."""
    t_now = _ensure_utc(now_utc)

    open_cmt_atom_ids: set[str] = set()
    open_cmt_situation_ids: set[str] = set()
    for cmt in commitments:
        if cmt.status not in TERMINAL_COMMITMENT_STATUSES:
            open_cmt_atom_ids.add(cmt.atom_id)
            if cmt.situation_id is not None:
                open_cmt_situation_ids.add(cmt.situation_id)

    updated_atoms: list[SemanticAtomDto] = []
    evicted_ids: list[str] = []
    protected_ids: list[str] = []

    for ctx in atom_contexts:
        atom = ctx.atom
        last_utc = _ensure_utc(ctx.last_evaluated_utc)
        elapsed_days = max(0.0, (t_now - last_utc).total_seconds() / 86400.0)

        new_score = compute_decayed_activation(
            atom.activation_score,
            elapsed_days,
            was_referenced=ctx.was_referenced,
        )

        has_open_cmt = (atom.atom_id in open_cmt_atom_ids) or (
            atom.situation_id is not None and atom.situation_id in open_cmt_situation_ids
        )
        has_dispute = (
            (ctx.situation_status in _CONTESTED_SITUATION_STATUSES)
            if ctx.situation_status is not None
            else False
        ) or (atom.epistemic_status in _CONTESTED_EPISTEMIC_STATUSES and atom.valid_until_utc is None)

        is_anchor = ctx.is_legal_or_financial_anchor or (
            atom.volatility_class == FactVolatility.DURABLE_CONTRACT
            and atom.valid_until_utc is None
        )
        is_vip_or_manual = ctx.is_pinned_vip or (
            atom.atom_kind == AtomKind.MANUAL_NOTE and atom.valid_until_utc is None
        )

        new_tier, evict_ram = resolve_memory_tier(
            new_score,
            has_open_commitment=has_open_cmt,
            has_active_dispute=has_dispute,
            is_legal_or_financial_anchor=is_anchor,
            is_pinned_vip=is_vip_or_manual,
            hot_threshold=hot_threshold,
            warm_threshold=warm_threshold,
        )

        if has_open_cmt or has_dispute or is_anchor or is_vip_or_manual:
            protected_ids.append(atom.atom_id)
        if evict_ram:
            evicted_ids.append(atom.atom_id)

        updated_atoms.append(
            atom.model_copy(
                update={
                    "activation_score": new_score,
                    "memory_tier": new_tier,
                }
            )
        )

    return NightlyDecayPassResult(
        updated_atoms=tuple(updated_atoms),
        evicted_ram_atom_ids=tuple(evicted_ids),
        protected_atom_ids=tuple(protected_ids),
        condensed_thread_digests=(),
    )


proc_d08_run_nightly_decay = run_nightly_decay_pass


@dataclass(frozen=True, slots=True)
class ThreadCondensationCandidate:
    """Candidate thread evaluated for routine condensation."""

    thread_id: str
    situation_id: str | None
    is_resolved: bool
    has_open_commitment: bool
    has_active_dispute: bool
    is_pinned_vip: bool
    atoms: tuple[SemanticAtomDto, ...]


def condense_resolved_routine_threads(
    threads: Sequence[ThreadCondensationCandidate],
    *,
    now_utc: datetime,
) -> tuple[tuple[CondensedThreadDigest, ...], tuple[str, ...]]:
    """Compact resolved routine threads whose atoms have cooled to `CONDENSED_ARCHIVE`.

    Returns `(digests, evicted_thread_ids)` while preserving any thread with open commitments,
    active disputes, durable active anchors, or pinned VIP flags.
    """
    t_now = _ensure_utc(now_utc)
    digests: list[CondensedThreadDigest] = []
    evicted_threads: list[str] = []

    for thr in threads:
        if (
            not thr.is_resolved
            or thr.has_open_commitment
            or thr.has_active_dispute
            or thr.is_pinned_vip
        ):
            continue
        if any(a.memory_tier != MemoryTier.CONDENSED_ARCHIVE for a in thr.atoms):
            continue

        atom_ids = tuple(a.atom_id for a in thr.atoms)
        citations = "; ".join(a.citation_prose_atom for a in thr.atoms[:5])
        summary = (
            f"Condensed thread {thr.thread_id} ({len(thr.atoms)} atoms): {citations}"
            if citations
            else f"Condensed routine resolved thread {thr.thread_id} (0 active obligations)."
        )
        digests.append(
            CondensedThreadDigest(
                thread_id=thr.thread_id,
                situation_id=thr.situation_id,
                condensed_at_utc=t_now,
                preserved_atom_ids=atom_ids,
                digest_summary=summary,
            )
        )
        evicted_threads.append(thr.thread_id)

    return tuple(digests), tuple(evicted_threads)


def resolve_project_archive_status(
    current_status: ProjectStatus,
    *,
    has_open_commitments: bool,
    all_atoms_condensed: bool,
) -> ProjectStatus:
    """Transition a `COMPLETED` project with `0` open commitments and all-condensed atoms to `CONDENSED_ARCHIVE`."""
    if has_open_commitments:
        return ProjectStatus.ACTIVE if current_status == ProjectStatus.CONDENSED_ARCHIVE else current_status
    if current_status == ProjectStatus.COMPLETED and all_atoms_condensed:
        return ProjectStatus.CONDENSED_ARCHIVE
    return current_status


__all__ = [
    "HOT_TIER_MIN_SCORE",
    "WARM_TIER_MIN_SCORE",
    "NIGHTLY_MAINTENANCE_HOUR_LOCAL",
    "AtomDecayContext",
    "CondensedThreadDigest",
    "NightlyDecayPassResult",
    "ThreadCondensationCandidate",
    "is_nightly_02h_window",
    "compute_decayed_activation",
    "resolve_memory_tier",
    "run_nightly_decay_pass",
    "proc_d08_run_nightly_decay",
    "condense_resolved_routine_threads",
    "resolve_project_archive_status",
]
