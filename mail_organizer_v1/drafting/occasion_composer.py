# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Warm/Formal Occasion & Milestone Note Composer (`STEP_04C` § 5.1 & `PROC-D04`).

Enforces:
1. `30`-day crisis suppression (`CrisisSuppressionDays = 30`): `0` celebratory drafts generated
   when contact experienced a crisis/bereavement/dispute within 30 days.
2. Strict `1:1` private channel routing (`cc_handles = ()`, single `to_handle`, `allow_reply_all = False`)
   for sensitive personal / bereavement / milestone notes.
3. `DraftMode.OWNER_WORDS_TALKING_POINTS` (`allow_one_tap_approve = False`, `0` AI-ghostwritten condolence prose)
   on `BEREAVEMENT` / `CRITICAL_HEALTH`, and cohort-formality-aligned `DraftMode.OCCASION_PERSONAL_NOTE`
   on celebratory milestones!
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timezone
import uuid

from pydantic import BaseModel, ConfigDict

from mail_organizer_v1.contracts.enums import (
    DekScope,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    OccasionKind,
    RelationshipTier,
)
from mail_organizer_v1.contracts.envelopes import FestivalRecord, StagedDraftDto
from mail_organizer_v1.domain.occasion_engine import (
    OccasionCandidateInput,
    OccasionPolicyDecision,
    evaluate_occasion_policy,
)
from mail_organizer_v1.storage.repositories import canonicalize_handle


class OccasionComposeOutcome(BaseModel):
    """Deterministic policy & staged-draft outcome for an occasion/milestone note."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    policy: OccasionPolicyDecision
    suppressed: bool
    suppression_reason: str | None
    staged_draft: StagedDraftDto | None
    allow_one_tap_approve: bool
    allow_reply_all: bool
    private_1to1_enforced: bool


def _default_occasion_subject(kind: OccasionKind, festival_name: str = "") -> str:
    if kind == OccasionKind.BIRTHDAY:
        return "Warm birthday wishes"
    if kind == OccasionKind.WORK_ANNIVERSARY:
        return "Congratulations on your milestone"
    if kind == OccasionKind.WEDDING:
        return "Warm wishes on your wedding"
    if kind == OccasionKind.NEW_CHILD:
        return "Warm congratulations to you and your family"
    if kind == OccasionKind.FESTIVAL:
        return f"Season's greetings — {festival_name}".strip(" —") if festival_name else "Warm festival wishes"
    return "Thinking of you"


def _render_cohort_aligned_occasion_prose(
    *,
    kind: OccasionKind,
    formality_rank: int,
    recipient_display_name: str,
    owner_display_name: str,
    context_note: str,
    festival_name: str,
) -> str:
    clean_rcpt = " ".join((recipient_display_name or "").strip().split()) or "there"
    first_name = clean_rcpt.split()[0] if "@" not in clean_rcpt else "there"

    if formality_rank >= 5:
        salutation = f"Dear {clean_rcpt},"
        signoff = "Yours sincerely,"
    elif formality_rank == 4:
        salutation = f"Dear {clean_rcpt},"
        signoff = "Warm regards,"
    elif formality_rank == 3:
        salutation = f"Hello {first_name},"
        signoff = "Best regards,"
    elif formality_rank == 2:
        salutation = f"Hi {first_name},"
        signoff = "Regards,"
    else:
        salutation = f"Hi {first_name},"
        signoff = "Warmly,"

    if kind == OccasionKind.BIRTHDAY:
        wish = (
            "Wishing you a wonderful birthday and continued success in the year ahead."
            if formality_rank >= 3
            else "Wishing you a very happy birthday and a great year ahead."
        )
    elif kind == OccasionKind.WORK_ANNIVERSARY:
        wish = (
            "Congratulations on this professional milestone and thank you for the continued partnership."
            if formality_rank >= 3
            else "Congratulations on your work anniversary and thank you for everything you bring to the team."
        )
    elif kind == OccasionKind.WEDDING:
        wish = "Warmest congratulations on your wedding and best wishes for the chapter ahead."
    elif kind == OccasionKind.NEW_CHILD:
        wish = "Warmest congratulations to you and your family on welcoming your new arrival."
    elif kind == OccasionKind.FESTIVAL:
        fest_label = festival_name or "the festive season"
        wish = f"Wishing you and your team a joyful and prosperous {fest_label}."
    else:
        # HEALTH_FAMILY (non-critical recovery/check-in)
        wish = "Wishing you and your family a smooth and speedy recovery. Please take all the time you need."

    note_suffix = f" {context_note.strip()}" if context_note.strip() else ""
    closing = f"{signoff}\n{owner_display_name.strip()}" if owner_display_name.strip() else signoff
    return f"{salutation}\n\n{wish}{note_suffix}\n\n{closing}"


def compose_occasion_note(
    *,
    thread_id: str,
    contact_id: str,
    primary_1to1_handle: str,
    recipient_display_name: str,
    occasion_kind: OccasionKind,
    relationship_tier: RelationshipTier,
    now_utc: datetime,
    owner_display_name: str = "",
    context_note: str = "",
    consent_confirmed: bool = False,
    has_active_crisis_or_dispute: bool = False,
    last_crisis_at_utc: datetime | None = None,
    last_wished_year: int | None = None,
    festival_record: FestivalRecord | None = None,
    contact_region_code: str = "ALL",
    parent_subject: str = "",
    forbidden_terms_stripped: Sequence[str] = (),
    ignored_group_cc_handles: Sequence[str] = (),
    draft_id: str | None = None,
) -> OccasionComposeOutcome:
    """Evaluate `PROC-D04` & `PROC-C06` occasion policy and stage a `1:1` private note or talking points."""
    t_now = now_utc.astimezone(timezone.utc)
    _ = ignored_group_cc_handles  # Explicitly dropped to guarantee strict 1:1 private routing!

    policy = evaluate_occasion_policy(
        OccasionCandidateInput(
            contact_id=contact_id,
            occasion_kind=occasion_kind,
            relationship_tier=relationship_tier,
            now_utc=t_now,
            consent_confirmed=consent_confirmed,
            has_active_crisis_or_dispute=has_active_crisis_or_dispute,
            last_crisis_at_utc=last_crisis_at_utc,
            last_wished_year=last_wished_year,
            festival_record=festival_record,
            contact_region_code=contact_region_code,
            parent_subject=parent_subject,
            forbidden_terms_stripped=tuple(forbidden_terms_stripped),
        )
    )

    if policy.suppressed:
        return OccasionComposeOutcome(
            policy=policy,
            suppressed=True,
            suppression_reason=policy.suppression_reason,
            staged_draft=None,
            allow_one_tap_approve=False,
            allow_reply_all=False,
            private_1to1_enforced=True,
        )

    single_to = (canonicalize_handle(primary_1to1_handle),)
    if not single_to[0]:
        raise ValueError("Occasion note requires a valid 1:1 recipient handle.")

    fest_name = festival_record.occasion_name if festival_record is not None else ""
    subject = policy.formatted_subject or _default_occasion_subject(occasion_kind, fest_name)

    # STEP_04C § 5.1 Emotional / Bereavement Step-Back Law:
    # BEREAVEMENT & CRITICAL_HEALTH stage 0 AI-ghostwritten condolence paragraphs!
    if occasion_kind in {OccasionKind.BEREAVEMENT, OccasionKind.CRITICAL_HEALTH}:
        draft_mode = DraftMode.OWNER_WORDS_TALKING_POINTS
        dispatch_mode = DraftDispatchMode.STAGE_NATIVE_DRAFT
        allow_1tap = False
        body_text = "\n".join(
            [
                f"- [Private 1:1 Note to {recipient_display_name or single_to[0]}]: Write in your own words (no group Cc).",
                f"- [Context ({occasion_kind.value})]: {context_note.strip() or 'Express personal support and remove work deadline pressure.'}",
                "- [Reassurance]: Confirm team coverage so they do not need to reply.",
            ]
        )
    else:
        draft_mode = DraftMode.OCCASION_PERSONAL_NOTE
        dispatch_mode = policy.dispatch_mode
        allow_1tap = (
            dispatch_mode == DraftDispatchMode.SEND_30S_UNDO
            and not policy.is_sensitive_personal
        )
        body_text = _render_cohort_aligned_occasion_prose(
            kind=occasion_kind,
            formality_rank=policy.formality_rank,
            recipient_display_name=recipient_display_name,
            owner_display_name=owner_display_name,
            context_note=context_note,
            festival_name=fest_name,
        )

    staged = StagedDraftDto(
        draft_id=draft_id or f"occ_{uuid.uuid4().hex[:12]}",
        thread_id=thread_id,
        draft_version=1,
        status=DraftStatus.STAGED,
        draft_mode=draft_mode,
        dispatch_mode=dispatch_mode,
        to_handles=single_to,
        cc_handles=(),  # Hard 1:1 privacy invariant: 0 group/Cc recipients
        subject=subject,
        body_text=body_text,
        voice_gist_pills=(),
        track_changes_html_tokens=(),
        readback_chips=(
            {"kind": "OCCASION_KIND", "canonical": occasion_kind.value},
            {"kind": "DEK_SCOPE", "canonical": policy.dek_scope.value},
        ),
        attached_vault_ids=(),
        mixed_domain_warning=False,
        unshared_cloud_link_warning=False,
        unshared_drive_urls=(),
        send_after_utc=None,
    )

    _ = DekScope
    return OccasionComposeOutcome(
        policy=policy,
        suppressed=False,
        suppression_reason=None,
        staged_draft=staged,
        allow_one_tap_approve=allow_1tap,
        allow_reply_all=False,
        private_1to1_enforced=True,
    )


__all__ = [
    "OccasionComposeOutcome",
    "compose_occasion_note",
]
