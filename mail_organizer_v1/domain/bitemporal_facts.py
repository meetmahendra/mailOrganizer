# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Bi-temporal fact ledger reconciler, volatility TTL & `EvidenceTier` precedence (`STEP_04B` § 5 `PROC-D05`).

100% pure deterministic functions & immutable records (zero I/O, zero SQL, zero `datetime.now()`).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
import re
from typing import Final

from mail_organizer_v1.contracts import (
    DefaultVolatileTtlHours,
    EpistemicStatus,
    EvidenceTier,
    FactVolatility,
    HybridSearchHit,
    KnowledgeChunkDto,
    SemanticAtomDto,
    WikiStaleDays,
)

_WHITESPACE_RE: Final[re.Pattern[str]] = re.compile(r"\s+")


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Bi-temporal timestamps must be timezone-aware.")
    return dt.astimezone(timezone.utc)


def _norm_value(val: str) -> str:
    return _WHITESPACE_RE.sub(" ", val.strip()).casefold()


@dataclass(frozen=True, slots=True)
class BitemporalFactRecord:
    """Bi-temporal fact entry tracking both Valid Time and Transaction/Observation Time (`PROC-D05`)."""

    fact_id: str
    slot_key: str
    value: str
    evidence_tier: EvidenceTier
    epistemic_status: EpistemicStatus
    volatility_class: FactVolatility = FactVolatility.DURABLE_CONTRACT
    freshness_ttl_hours: int | None = None
    valid_from_utc: datetime = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    valid_until_utc: datetime | None = None
    observed_at_utc: datetime = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    superseded_at_utc: datetime | None = None
    is_signed_contract_or_pdf: bool = False
    is_explicitly_ratified: bool = False
    is_archived_or_draft_wiki: bool = False
    situation_id: str | None = None
    source_citation: str = ""

    @classmethod
    def from_semantic_atom(
        cls,
        atom: SemanticAtomDto,
        *,
        evidence_tier: EvidenceTier = EvidenceTier.G1_WRITTEN_THREAD,
        observed_at_utc: datetime | None = None,
        is_signed_contract_or_pdf: bool = False,
        is_explicitly_ratified: bool = False,
    ) -> BitemporalFactRecord:
        v_from = _ensure_utc(atom.valid_from_utc)
        obs = _ensure_utc(observed_at_utc) if observed_at_utc is not None else v_from
        v_until = _ensure_utc(atom.valid_until_utc) if atom.valid_until_utc is not None else None
        return cls(
            fact_id=atom.atom_id,
            slot_key=atom.entity_slot_key,
            value=atom.rev_current_value,
            evidence_tier=evidence_tier,
            epistemic_status=atom.epistemic_status,
            volatility_class=atom.volatility_class,
            freshness_ttl_hours=atom.freshness_ttl_hours,
            valid_from_utc=v_from,
            valid_until_utc=v_until,
            observed_at_utc=obs,
            superseded_at_utc=v_until,
            is_signed_contract_or_pdf=is_signed_contract_or_pdf,
            is_explicitly_ratified=is_explicitly_ratified,
            situation_id=atom.situation_id,
            source_citation=atom.citation_prose_atom,
        )


@dataclass(frozen=True, slots=True)
class FactConflictNotice:
    """Surfaced conflict when a lower-precedence or unratified claim collides with active truth."""

    slot_key: str
    winning_fact_id: str
    winning_value: str
    challenger_fact_id: str
    challenger_value: str
    reason: str


@dataclass(frozen=True, slots=True)
class ReconciledSlotTruth:
    """Active truth, staleness flags, conflict notices & 1-tap approval eligibility for a slot."""

    slot_key: str
    winning_fact: BitemporalFactRecord | None
    is_stale_volatile: bool
    is_stale_wiki: bool
    conflicts: tuple[FactConflictNotice, ...]
    allow_one_tap_approve: bool


@dataclass(frozen=True, slots=True)
class BitemporalLedgerResult:
    """Result of reconciling a bi-temporal fact ledger across slots (`PROC-D05`)."""

    ledger_records: tuple[BitemporalFactRecord, ...]
    truth_by_slot: dict[str, ReconciledSlotTruth]
    allow_one_tap_approve: bool


def is_volatile_fact_expired(
    volatility_class: FactVolatility,
    valid_from_utc: datetime,
    now_utc: datetime,
    *,
    freshness_ttl_hours: int | None = None,
) -> bool:
    """`PROC-D05` check if `VOLATILE_LIVE_STATE` has expired (`default 8h`)."""
    if volatility_class != FactVolatility.VOLATILE_LIVE_STATE:
        return False
    ttl = freshness_ttl_hours if freshness_ttl_hours is not None else DefaultVolatileTtlHours
    elapsed = _ensure_utc(now_utc) - _ensure_utc(valid_from_utc)
    return elapsed >= timedelta(hours=max(0, ttl))


def is_k1_wiki_stale(
    doc_updated_at_utc: datetime,
    now_utc: datetime,
    *,
    is_archived_or_draft: bool = False,
) -> bool:
    """`PROC-D05` check if a `K1` wiki/SOP source is archived/draft or older than `365d`."""
    if is_archived_or_draft:
        return True
    age = _ensure_utc(now_utc) - _ensure_utc(doc_updated_at_utc)
    return age > timedelta(days=WikiStaleDays)


def evaluate_k1_chunk_approval_guard(
    chunk: KnowledgeChunkDto,
    now_utc: datetime,
) -> tuple[bool, bool]:
    """Return `(is_stale_wiki, allow_one_tap_approve)` for a `KnowledgeChunkDto` (`PROC-D05`)."""
    stale = is_k1_wiki_stale(
        chunk.doc_updated_at_utc,
        now_utc,
        is_archived_or_draft=chunk.is_archived_or_draft,
    )
    return stale, (not stale)


def _effective_authority_tuple(
    rec: BitemporalFactRecord,
    now_utc: datetime,
) -> tuple[int, int, int, datetime, str]:
    """Rank candidate facts by:
    1. Non-expired status (fresh > expired volatile)
    2. `EvidenceTier.precedence_rank` (`{G1..G3}=3 > K1=2 > QUOTED_UNVERIFIED=1`)
    3. Signed contract / explicit ratification rank (`signed/ratified=2 > ordinary authoritative=1 > non-auth=0`)
    4. `valid_from_utc`
    5. `fact_id`
    """
    expired_vol = is_volatile_fact_expired(
        rec.volatility_class,
        rec.valid_from_utc,
        now_utc,
        freshness_ttl_hours=rec.freshness_ttl_hours,
    )
    fresh_rank = 0 if expired_vol else 1
    tier_rank = rec.evidence_tier.precedence_rank
    if rec.epistemic_status != EpistemicStatus.AUTHORITATIVE:
        contract_rank = 0
    elif rec.is_signed_contract_or_pdf or rec.is_explicitly_ratified:
        contract_rank = 2
    else:
        contract_rank = 1
    return (fresh_rank, tier_rank, contract_rank, _ensure_utc(rec.valid_from_utc), rec.fact_id)


def ingest_bitemporal_fact(
    existing_ledger: Sequence[BitemporalFactRecord],
    incoming: BitemporalFactRecord,
) -> tuple[tuple[BitemporalFactRecord, ...], FactConflictNotice | None]:
    """Insert `incoming` into `existing_ledger` enforcing bi-temporal & contract-authority laws.

    - `QUOTED_UNVERIFIED` never supersedes `K1` or `G1..G3`.
    - Casual chat/call (`G2`/`G3`) without `is_explicitly_ratified=True` cannot overwrite an active
      signed contract/PDF (`G1` with `is_signed_contract_or_pdf=True`), surfacing a conflict instead.
    - Late out-of-order observations (`incoming.valid_from_utc < current.valid_from_utc`) insert
      historically closed at `current.valid_from_utc` without clobbering active truth.
    """
    inc_valid = _ensure_utc(incoming.valid_from_utc)
    inc_obs = _ensure_utc(incoming.observed_at_utc)
    incoming_norm = replace(incoming, valid_from_utc=inc_valid, observed_at_utc=inc_obs)

    slot_active = [
        r
        for r in existing_ledger
        if r.slot_key == incoming.slot_key
        and r.valid_until_utc is None
        and r.superseded_at_utc is None
    ]
    if not slot_active:
        return (*existing_ledger, incoming_norm), None

    curr = max(
        slot_active,
        key=lambda r: _effective_authority_tuple(r, max(inc_valid, inc_obs)),
    )

    # 1. Lower EvidenceTier (e.g. QUOTED_UNVERIFIED or K1 vs G1..G3) cannot overwrite higher tier
    if incoming_norm.evidence_tier.precedence_rank < curr.evidence_tier.precedence_rank:
        conflict = None
        if _norm_value(incoming_norm.value) != _norm_value(curr.value):
            conflict = FactConflictNotice(
                slot_key=incoming_norm.slot_key,
                winning_fact_id=curr.fact_id,
                winning_value=curr.value,
                challenger_fact_id=incoming_norm.fact_id,
                challenger_value=incoming_norm.value,
                reason="LOWER_EVIDENCE_TIER_BLOCKED",
            )
        closed_challenger = replace(
            incoming_norm,
            valid_until_utc=inc_valid,
            superseded_at_utc=inc_obs,
        )
        return (*existing_ledger, closed_challenger), conflict

    # 2. Signed PDF / durable G1 contract outranks casual chat/call unless explicitly ratified
    casual_vs_signed = (
        curr.is_signed_contract_or_pdf
        and curr.epistemic_status == EpistemicStatus.AUTHORITATIVE
        and incoming_norm.evidence_tier in {EvidenceTier.G2_CALL_OR_MEETING, EvidenceTier.G3_WHATSAPP_OR_ZIP}
        and not incoming_norm.is_explicitly_ratified
        and not incoming_norm.is_signed_contract_or_pdf
    )
    if casual_vs_signed and _norm_value(incoming_norm.value) != _norm_value(curr.value):
        conflict = FactConflictNotice(
            slot_key=incoming_norm.slot_key,
            winning_fact_id=curr.fact_id,
            winning_value=curr.value,
            challenger_fact_id=incoming_norm.fact_id,
            challenger_value=incoming_norm.value,
            reason="UNRATIFIED_CHAT_CANNOT_OVERRIDE_SIGNED_CONTRACT",
        )
        held_challenger = replace(
            incoming_norm,
            epistemic_status=EpistemicStatus.DISPUTED,
        )
        return (*existing_ledger, held_challenger), conflict

    # 3. Non-authoritative incoming fact cannot close authoritative active truth
    if (
        curr.epistemic_status == EpistemicStatus.AUTHORITATIVE
        and incoming_norm.epistemic_status != EpistemicStatus.AUTHORITATIVE
    ):
        conflict = None
        if _norm_value(incoming_norm.value) != _norm_value(curr.value):
            conflict = FactConflictNotice(
                slot_key=incoming_norm.slot_key,
                winning_fact_id=curr.fact_id,
                winning_value=curr.value,
                challenger_fact_id=incoming_norm.fact_id,
                challenger_value=incoming_norm.value,
                reason="NON_AUTHORITATIVE_CONTENDS_WITH_ACTIVE",
            )
        return (*existing_ledger, incoming_norm), conflict

    # 4. Out-of-order historical observation: valid_from < curr.valid_from
    curr_valid = _ensure_utc(curr.valid_from_utc)
    if inc_valid < curr_valid and incoming_norm.evidence_tier.precedence_rank <= curr.evidence_tier.precedence_rank:
        historical = replace(
            incoming_norm,
            valid_until_utc=curr_valid,
            superseded_at_utc=None,
        )
        return (*existing_ledger, historical), None

    # 5. Authoritative supersession -> Snodgrass bi-temporal split in valid & transaction time
    updated: list[BitemporalFactRecord] = []
    for rec in existing_ledger:
        if (
            rec.slot_key == incoming_norm.slot_key
            and rec.valid_until_utc is None
            and rec.superseded_at_utc is None
        ):
            rec_valid_from = _ensure_utc(rec.valid_from_utc)
            # Close prior open-ended belief in transaction time at inc_obs
            updated.append(
                replace(
                    rec,
                    superseded_at_utc=inc_obs,
                )
            )
            # If rec had a non-empty valid interval [rec_valid_from, inc_valid), retain closed valid slice
            if rec_valid_from < inc_valid:
                updated.append(
                    replace(
                        rec,
                        fact_id=f"{rec.fact_id}__hist",
                        valid_until_utc=inc_valid,
                        observed_at_utc=inc_obs,
                        superseded_at_utc=None,
                    )
                )
        else:
            updated.append(rec)
    updated.append(incoming_norm)
    return tuple(updated), None


def query_facts_as_of(
    ledger: Sequence[BitemporalFactRecord],
    *,
    valid_at_utc: datetime,
    observed_as_of_utc: datetime,
    slot_key: str | None = None,
) -> dict[str, BitemporalFactRecord]:
    """Point-in-time bi-temporal query over `(valid_at_utc, observed_as_of_utc)`.

    Returns the highest-precedence authoritative fact per slot that was valid at `valid_at_utc`
    AND already observed (and not yet superseded) as of `observed_as_of_utc`.
    """
    v_at = _ensure_utc(valid_at_utc)
    o_at = _ensure_utc(observed_as_of_utc)
    candidates_by_slot: dict[str, list[BitemporalFactRecord]] = {}

    for rec in ledger:
        if slot_key is not None and rec.slot_key != slot_key:
            continue
        v_from = _ensure_utc(rec.valid_from_utc)
        v_until = _ensure_utc(rec.valid_until_utc) if rec.valid_until_utc is not None else None
        o_from = _ensure_utc(rec.observed_at_utc)
        o_until = (
            _ensure_utc(rec.superseded_at_utc) if rec.superseded_at_utc is not None else None
        )

        valid_match = v_from <= v_at and (v_until is None or v_at < v_until)
        observed_match = o_from <= o_at and (o_until is None or o_at < o_until)
        if valid_match and observed_match:
            candidates_by_slot.setdefault(rec.slot_key, []).append(rec)

    winners: dict[str, BitemporalFactRecord] = {}
    for s_key, recs in sorted(candidates_by_slot.items()):
        auth_recs = [r for r in recs if r.epistemic_status == EpistemicStatus.AUTHORITATIVE]
        pool = auth_recs if auth_recs else recs
        winners[s_key] = max(pool, key=lambda r: _effective_authority_tuple(r, v_at))
    return winners


def reconcile_bitemporal_ledger(
    candidates: Sequence[BitemporalFactRecord],
    *,
    now_utc: datetime,
) -> BitemporalLedgerResult:
    """`PROC-D05` reconcile fact candidates, surface conflicts/staleness & gate 1-tap approval."""
    t_now = _ensure_utc(now_utc)
    ledger: tuple[BitemporalFactRecord, ...] = ()
    conflicts_by_slot: dict[str, list[FactConflictNotice]] = {}

    for cand in candidates:
        ledger, conflict = ingest_bitemporal_fact(ledger, cand)
        if conflict is not None:
            conflicts_by_slot.setdefault(cand.slot_key, []).append(conflict)

    active_by_slot: dict[str, list[BitemporalFactRecord]] = {}
    for rec in ledger:
        if rec.valid_until_utc is None and rec.superseded_at_utc is None:
            active_by_slot.setdefault(rec.slot_key, []).append(rec)

    truth_by_slot: dict[str, ReconciledSlotTruth] = {}
    global_one_tap_ok = True

    all_slots = sorted({r.slot_key for r in ledger})
    for s_key in all_slots:
        active_list = active_by_slot.get(s_key, [])
        slot_conflicts = list(conflicts_by_slot.get(s_key, []))

        if not active_list:
            truth_by_slot[s_key] = ReconciledSlotTruth(
                slot_key=s_key,
                winning_fact=None,
                is_stale_volatile=False,
                is_stale_wiki=False,
                conflicts=tuple(slot_conflicts),
                allow_one_tap_approve=len(slot_conflicts) == 0,
            )
            if slot_conflicts:
                global_one_tap_ok = False
            continue

        winner = max(active_list, key=lambda r: _effective_authority_tuple(r, t_now))
        for other in active_list:
            if other.fact_id != winner.fact_id and _norm_value(other.value) != _norm_value(
                winner.value
            ):
                already_logged = any(
                    c.challenger_fact_id == other.fact_id for c in slot_conflicts
                )
                if not already_logged:
                    slot_conflicts.append(
                        FactConflictNotice(
                            slot_key=s_key,
                            winning_fact_id=winner.fact_id,
                            winning_value=winner.value,
                            challenger_fact_id=other.fact_id,
                            challenger_value=other.value,
                            reason="ACTIVE_DISPUTED_CONTENDER",
                        )
                    )

        stale_vol = is_volatile_fact_expired(
            winner.volatility_class,
            winner.valid_from_utc,
            t_now,
            freshness_ttl_hours=winner.freshness_ttl_hours,
        )
        stale_wiki = (
            winner.evidence_tier == EvidenceTier.K1_APPROVED_WIKI_SOP
            and is_k1_wiki_stale(
                winner.valid_from_utc,
                t_now,
                is_archived_or_draft=winner.is_archived_or_draft_wiki,
            )
        )
        unverified_only = winner.evidence_tier == EvidenceTier.QUOTED_UNVERIFIED
        non_auth = winner.epistemic_status != EpistemicStatus.AUTHORITATIVE

        slot_one_tap = not (
            stale_vol or stale_wiki or unverified_only or non_auth or bool(slot_conflicts)
        )
        if not slot_one_tap:
            global_one_tap_ok = False

        truth_by_slot[s_key] = ReconciledSlotTruth(
            slot_key=s_key,
            winning_fact=winner,
            is_stale_volatile=stale_vol,
            is_stale_wiki=stale_wiki,
            conflicts=tuple(slot_conflicts),
            allow_one_tap_approve=slot_one_tap,
        )

    return BitemporalLedgerResult(
        ledger_records=ledger,
        truth_by_slot=truth_by_slot,
        allow_one_tap_approve=global_one_tap_ok,
    )


proc_d05_reconcile_facts = reconcile_bitemporal_ledger


def annotate_and_rank_search_hits(
    hits: Sequence[HybridSearchHit],
    *,
    now_utc: datetime,
    volatility_by_item_id: dict[str, tuple[FactVolatility, int | None]] | None = None,
    archived_wiki_item_ids: frozenset[str] = frozenset(),
) -> tuple[tuple[HybridSearchHit, ...], bool]:
    """Annotate `HybridSearchHit` staleness flags, rank with `EvidenceTier.precedence_rank` & compute `allow_one_tap_approve`."""
    t_now = _ensure_utc(now_utc)
    vol_map = volatility_by_item_id or {}
    annotated: list[HybridSearchHit] = []
    allow_one_tap = True

    for hit in hits:
        vol_info = vol_map.get(hit.item_id)
        if vol_info is not None:
            stale_vol = is_volatile_fact_expired(
                vol_info[0],
                hit.valid_from_utc,
                t_now,
                freshness_ttl_hours=vol_info[1],
            )
        else:
            stale_vol = hit.is_stale_volatile

        stale_wiki = hit.is_stale_wiki or (
            hit.evidence_tier == EvidenceTier.K1_APPROVED_WIKI_SOP
            and is_k1_wiki_stale(
                hit.valid_from_utc,
                t_now,
                is_archived_or_draft=(hit.item_id in archived_wiki_item_ids),
            )
        )
        if stale_wiki or stale_vol or hit.evidence_tier == EvidenceTier.QUOTED_UNVERIFIED:
            allow_one_tap = False

        annotated.append(
            hit.model_copy(
                update={
                    "is_stale_volatile": stale_vol,
                    "is_stale_wiki": stale_wiki,
                }
            )
        )

    ranked = sorted(
        annotated,
        key=lambda h: (
            0 if (h.is_stale_volatile or h.is_stale_wiki) else 1,
            h.evidence_tier.precedence_rank,
            h.rrf_score,
            _ensure_utc(h.valid_from_utc),
        ),
        reverse=True,
    )
    return tuple(ranked), allow_one_tap


__all__ = [
    "BitemporalFactRecord",
    "FactConflictNotice",
    "ReconciledSlotTruth",
    "BitemporalLedgerResult",
    "is_volatile_fact_expired",
    "is_k1_wiki_stale",
    "evaluate_k1_chunk_approval_guard",
    "ingest_bitemporal_fact",
    "query_facts_as_of",
    "reconcile_bitemporal_ledger",
    "proc_d05_reconcile_facts",
    "annotate_and_rank_search_hits",
]
