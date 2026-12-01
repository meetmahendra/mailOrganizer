# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Unified Omnichannel `360°` Situation Briefing & `DecisionCardViewModel` Synthesizer (`STEP_04C` & `SHARED_02` § 5)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timezone

from pydantic import BaseModel, ConfigDict

from mail_organizer_v1.contracts.enums import (
    BallInCourt,
    ChannelKind,
    ComplexityMode,
    DekScope,
    DraftMode,
    DraftStatus,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import (
    CntRevDiffRow,
    CommitmentDto,
    DecisionCardViewModel,
    KnowledgeChunkDto,
    RedactedStaffAskSpec,
    RevocationChecklistItem,
    SemanticAtomDto,
    StagedDraftDto,
)
from mail_organizer_v1.domain.bitemporal_facts import (
    BitemporalFactRecord,
    is_k1_wiki_stale,
    is_volatile_fact_expired,
    reconcile_bitemporal_ledger,
)
from mail_organizer_v1.domain.semantic_atom_graph import (
    SemanticAtomGraph,
    extract_cnt_rev_diff_rows,
)
from mail_organizer_v1.normalizers.chat_bundler import ChatSubthreadBundle
from mail_organizer_v1.storage.repositories import ExternalLinkRecord, InteractionEventRecord


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Context synthesizer timestamps must be timezone-aware.")
    return dt.astimezone(timezone.utc)


class EcosystemBadgeDto(BaseModel):
    """Unified badge for linked CRM, PM tracker, Cloud Drive, or K1 Wiki artifacts."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    category: str
    provider: str
    label: str
    status_or_delta: str
    url: str = ""
    is_stale: bool = False


class OmnichannelBriefing360Dto(BaseModel):
    """Unified `360°` omnichannel situation context card & briefing model."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    thread_id: str
    situation_id: str | None
    dek_scope: DekScope
    channels_present: tuple[ChannelKind, ...]
    email_turn_summaries: tuple[str, ...]
    whatsapp_bundle_summaries: tuple[str, ...]
    transcript_highlights: tuple[str, ...]
    ecosystem_badges: tuple[EcosystemBadgeDto, ...]
    cnt_rev_rows: tuple[CntRevDiffRow, ...]
    conflict_banners: tuple[str, ...]
    hold_and_risk_banners: tuple[str, ...]
    open_commitments: tuple[CommitmentDto, ...]
    decision_card: DecisionCardViewModel


def synthesize_360_situation_briefing(
    *,
    thread_id: str,
    situation_id: str | None,
    dek_scope: DekScope,
    ui_zone: UiZone,
    workflow_state: ThreadWorkflowState,
    urgency_tier: UrgencyTier,
    now_utc: datetime,
    complexity_mode: ComplexityMode = ComplexityMode.MOBILE_1TAP_SAFE,
    is_bcc_recipient: bool = False,
    spoof_warning: bool = False,
    force_private_1to1: bool = False,
    ball_in_court: BallInCourt = BallInCourt.USER,
    sla_due_utc: datetime | None = None,
    crm_context_strip: str | None = None,
    dormant_banner: str | None = None,
    extra_hold_banners: Sequence[str] = (),
    events: Sequence[InteractionEventRecord] = (),
    whatsapp_bundles: Sequence[ChatSubthreadBundle] = (),
    atoms: Sequence[SemanticAtomDto] = (),
    open_commitments: Sequence[CommitmentDto] = (),
    external_links: Sequence[ExternalLinkRecord] = (),
    k1_wiki_chunks: Sequence[KnowledgeChunkDto] = (),
    gap_items: Sequence[dict[str, str]] = (),
    one_tap_staff_asks: Sequence[RedactedStaffAskSpec] = (),
    revocation_checklist: Sequence[RevocationChecklistItem] = (),
    staged_draft: StagedDraftDto | None = None,
    allow_personal_scope: bool = True,
) -> OmnichannelBriefing360Dto:
    """Synthesize omnichannel `360°` context briefing and `DecisionCardViewModel` (`STEP_04C`)."""
    t_now = _ensure_utc(now_utc)
    permit_personal = allow_personal_scope and dek_scope == DekScope.PERSONAL

    # Filter compartment-safe events, atoms, and commitments
    safe_events = [
        e for e in events if (e.dek_scope == DekScope.WORK or permit_personal)
    ]
    safe_atoms = [
        a for a in atoms if (a.dek_scope == DekScope.WORK or permit_personal)
    ]
    safe_commitments = tuple(
        c for c in open_commitments if (c.dek_scope == DekScope.WORK or permit_personal)
    )

    channels_seen: list[ChannelKind] = []
    email_turns: list[str] = []
    transcript_highlights: list[str] = []

    for evt in safe_events:
        if evt.channel not in channels_seen:
            channels_seen.append(evt.channel)
        if evt.channel == ChannelKind.EMAIL:
            email_turns.append(evt.normalized_text[:280])
        elif evt.channel in {ChannelKind.VOICE_CALL, ChannelKind.MEETING_AUDIO}:
            if evt.recap_highlights:
                transcript_highlights.append(evt.recap_highlights[:280])
            else:
                transcript_highlights.append(evt.normalized_text[:280])

    wa_summaries: list[str] = []
    for bundle in whatsapp_bundles:
        if ChannelKind.WHATSAPP not in channels_seen:
            channels_seen.append(ChannelKind.WHATSAPP)
        wa_summaries.append(bundle.combined_text[:280])

    # Bi-temporal CNT vs REV diff table + conflict & staleness detection
    atom_graph = SemanticAtomGraph(
        atoms_by_id={a.atom_id: a for a in safe_atoms},
        edges=(),
    )
    cnt_rev_rows = list(extract_cnt_rev_diff_rows(atom_graph, situation_id=situation_id))
    # Also surface proposed/disputed CNT != REV rows so reviewers see unratified revisions
    existing_slots = {r.slot_label for r in cnt_rev_rows}
    for atom in safe_atoms:
        if (
            atom.valid_until_utc is None
            and atom.cnt_baseline_value is not None
            and atom.cnt_baseline_value != atom.rev_current_value
            and atom.entity_slot_key not in existing_slots
        ):
            cnt_rev_rows.append(
                CntRevDiffRow(
                    slot_label=atom.entity_slot_key,
                    cnt_baseline=atom.cnt_baseline_value,
                    rev_current=atom.rev_current_value,
                    delta_summary=(
                        f"{atom.cnt_baseline_value} -> {atom.rev_current_value} "
                        f"({atom.epistemic_status.value})"
                    ),
                    source_citation=atom.citation_prose_atom,
                )
            )
            existing_slots.add(atom.entity_slot_key)

    fact_records = [BitemporalFactRecord.from_semantic_atom(a) for a in safe_atoms]
    ledger_res = reconcile_bitemporal_ledger(fact_records, now_utc=t_now)

    conflict_banners: list[str] = [
        f"Fact conflict on '{c.slot_key}': '{c.winning_value}' vs '{c.challenger_value}' ({c.reason})"
        for slot_truth in ledger_res.truth_by_slot.values()
        for c in slot_truth.conflicts
    ]
    has_stale_volatile = any(
        is_volatile_fact_expired(
            f.volatility_class,
            f.valid_from_utc,
            t_now,
            freshness_ttl_hours=f.freshness_ttl_hours,
        )
        for f in fact_records
        if f.valid_until_utc is None
    )

    # Ecosystem badges (PM, CRM, Cloud Drive, K1 Wiki)
    badges: list[EcosystemBadgeDto] = []
    if crm_context_strip:
        badges.append(
            EcosystemBadgeDto(
                category="CRM_SYSTEM",
                provider="crm",
                label="CRM Account",
                status_or_delta=crm_context_strip,
            )
        )
    for ext in external_links:
        badges.append(
            EcosystemBadgeDto(
                category=ext.local_entity_type,
                provider=ext.provider_key.value,
                label=ext.external_key,
                status_or_delta=ext.external_status or "LINKED",
                url=ext.external_url,
            )
        )

    has_stale_wiki = False
    for chunk in k1_wiki_chunks:
        stale_w = is_k1_wiki_stale(chunk.doc_updated_at_utc, now_utc=t_now)
        if stale_w:
            has_stale_wiki = True
        badges.append(
            EcosystemBadgeDto(
                category="KNOWLEDGE_WIKI",
                provider=chunk.provider_key.value,
                label=chunk.doc_title,
                status_or_delta="STALE_WIKI_OVER_365D" if stale_w else "APPROVED_K1",
                url=chunk.doc_url,
                is_stale=stale_w,
            )
        )

    # Hold & Loss-Aversion Banners
    banners: list[str] = []
    if is_bcc_recipient:
        banners.append("BCC confidentiality lock active: Reply-All disabled.")
    if spoof_warning:
        banners.append("Sender authentication/Reply-To spoof warning — verify before replying.")
    if urgency_tier == UrgencyTier.CRITICAL_CUTOFF and sla_due_utc is not None:
        rem_mins = int(max(0.0, (_ensure_utc(sla_due_utc) - t_now).total_seconds() / 60.0))
        banners.append(f"Critical cutoff SLA due in {rem_mins} min ({_ensure_utc(sla_due_utc).isoformat()}).")
    elif urgency_tier == UrgencyTier.CRITICAL_CUTOFF:
        banners.append("Critical business cutoff deadline active.")
    if dormant_banner:
        banners.append(dormant_banner)
    if has_stale_volatile:
        banners.append("Volatile live-state fact exceeded TTL — refresh before 1-tap send.")
    if has_stale_wiki:
        banners.append("K1 Wiki SOP exceeds 365-day freshness threshold — owner review required.")
    banners.extend(conflict_banners)
    banners.extend(b for b in extra_hold_banners if b.strip())

    allow_reply_all = (not is_bcc_recipient) and (not force_private_1to1)
    draft_blocks_one_tap = (
        staged_draft is None
        or staged_draft.status != DraftStatus.STAGED
        or staged_draft.draft_mode == DraftMode.OWNER_WORDS_TALKING_POINTS
        or staged_draft.unshared_cloud_link_warning
        or staged_draft.mixed_domain_warning
    )
    allow_one_tap = (
        workflow_state == ThreadWorkflowState.READY_TO_SEND
        and not draft_blocks_one_tap
        and not spoof_warning
        and not has_stale_volatile
        and not has_stale_wiki
        and len(conflict_banners) == 0
        and len(revocation_checklist) == 0
        and complexity_mode
        not in {
            ComplexityMode.VISUAL_CROP_REVIEW_REQUIRED,
            ComplexityMode.LAPTOP_HANDOFF_REQUIRED,
        }
    )

    loss_banner = " | ".join(dict.fromkeys(banners)) if banners else None
    card = DecisionCardViewModel(
        thread_id=thread_id,
        situation_id=situation_id,
        ui_zone=ui_zone,
        workflow_state=workflow_state,
        urgency_tier=urgency_tier,
        complexity_mode=complexity_mode,
        is_bcc_recipient=is_bcc_recipient,
        allow_reply_all=allow_reply_all,
        allow_one_tap_approve=allow_one_tap,
        ball_in_court=ball_in_court,
        loss_aversion_banner=loss_banner,
        crm_context_strip=crm_context_strip,
        cnt_rev_rows=tuple(cnt_rev_rows),
        gap_items=tuple({str(k): str(v) for k, v in g.items()} for g in gap_items),
        one_tap_staff_asks=tuple(one_tap_staff_asks),
        revocation_checklist=tuple(revocation_checklist),
        staged_draft=staged_draft,
    )

    return OmnichannelBriefing360Dto(
        thread_id=thread_id,
        situation_id=situation_id,
        dek_scope=dek_scope,
        channels_present=tuple(channels_seen),
        email_turn_summaries=tuple(email_turns),
        whatsapp_bundle_summaries=tuple(wa_summaries),
        transcript_highlights=tuple(transcript_highlights),
        ecosystem_badges=tuple(badges),
        cnt_rev_rows=tuple(cnt_rev_rows),
        conflict_banners=tuple(conflict_banners),
        hold_and_risk_banners=tuple(dict.fromkeys(banners)),
        open_commitments=safe_commitments,
        decision_card=card,
    )


def build_decision_card_view_model(**kwargs: object) -> DecisionCardViewModel:
    """Convenience builder returning the canonical `DecisionCardViewModel` (`SHARED_02` § 5)."""
    briefing = synthesize_360_situation_briefing(**kwargs)  # type: ignore[arg-type]
    return briefing.decision_card


__all__ = [
    "EcosystemBadgeDto",
    "OmnichannelBriefing360Dto",
    "synthesize_360_situation_briefing",
    "build_decision_card_view_model",
]
