# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Multi-Recipient / Multi-Channel Composite Action Splitter (`STEP_04C` §§ 3.3, 5.2).

Splits a composite reply into isolated, zero-leakage actions across audiences & channels:
1. External counterparty `StagedDraftDto` (purged of internal asks, `@staff` queries, and internal notes).
2. Internal staff `1-Tap` `RedactedStaffAskSpec` chases (`WHATSAPP` or `INTERNAL_EMAIL`).
3. Optional separate internal team `StagedDraftDto` when recipient list mixes internal + external domains.
4. Sanitized `PmTicketActionSpec` payloads for `PM_TRACKER` (`jira`/`linear`/`asana`/`clickup`),
   blocking `DekScope.PERSONAL` data from leaving the personal compartment (`CrmExportPrivacyBlockedError`).
"""

from __future__ import annotations

from collections.abc import Collection, Sequence
from datetime import datetime, timezone
import re
from typing import Final, Protocol, runtime_checkable
import uuid

from pydantic import BaseModel, ConfigDict

from mail_organizer_v1.contracts.enums import (
    DekScope,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    ExternalProviderKey,
    StaffChaseChannel,
)
from mail_organizer_v1.contracts.envelopes import RedactedStaffAskSpec, StagedDraftDto
from mail_organizer_v1.contracts.errors import (
    BccReplyLeakBlockedError,
    CrmExportPrivacyBlockedError,
)
from mail_organizer_v1.domain.gap_one_tap_chase import (
    build_redacted_staff_ask_spec,
    format_internal_email_o1_subject,
    sanitize_subject_preserving_ref_ids,
)
from mail_organizer_v1.drafting.bayesian_style import domain_of
from mail_organizer_v1.storage.repositories import canonicalize_handle


@runtime_checkable
class StaffTaskLike(Protocol):
    """Structural `O1` staff ask input (accepts `cognition.StaffTaskSpec` or `DraftStaffTaskSpec`)."""

    @property
    def delegate_contact_id(self) -> str: ...

    @property
    def delivery_channel(self) -> StaffChaseChannel: ...

    @property
    def raw_question_1line(self) -> str: ...

    @property
    def forbidden_terms(self) -> tuple[str, ...]: ...


class DraftStaffTaskSpec(BaseModel):
    """Internal `O1` staff ask specification for `action_splitter` (`0` sibling L3 coupling)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    delegate_contact_id: str
    delivery_channel: StaffChaseChannel = StaffChaseChannel.WHATSAPP
    raw_question_1line: str
    forbidden_terms: tuple[str, ...] = ()

_INTERNAL_ONLY_LINE_RE: Final[re.Pattern[str]] = re.compile(
    r"^\s*(?:\[\s*internal[^\]]*\]|internal\s+note\s*:|@staff\b|todo\s*\(internal\)\s*:).*$",
    re.IGNORECASE | re.MULTILINE,
)


class PmTicketActionSpec(BaseModel):
    """Sanitized outbound PM tracker (`jira`/`linear`/`asana`/`clickup`) create/comment action."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    action_id: str
    provider: ExternalProviderKey
    project_or_issue_key: str
    title: str
    body: str
    dek_scope: DekScope


class SplitActionPlan(BaseModel):
    """Audience-isolated multi-channel action plan produced by `split_composite_actions`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    external_reply_draft: StagedDraftDto | None
    internal_team_draft: StagedDraftDto | None
    one_tap_staff_asks: tuple[RedactedStaffAskSpec, ...]
    pm_ticket_actions: tuple[PmTicketActionSpec, ...]
    stripped_internal_clauses: tuple[str, ...]
    mixed_recipients_were_split: bool


def _strip_internal_clauses_from_external_body(
    external_body: str,
    internal_clauses: Sequence[str],
    staff_handles: Collection[str],
) -> tuple[str, tuple[str, ...]]:
    stripped_records: list[str] = []
    cleaned = external_body or ""

    for m in _INTERNAL_ONLY_LINE_RE.finditer(cleaned):
        stripped_records.append(m.group(0).strip())
    cleaned = _INTERNAL_ONLY_LINE_RE.sub("", cleaned)

    for clause in sorted((c.strip() for c in internal_clauses if c.strip()), key=len, reverse=True):
        if re.search(re.escape(clause), cleaned, flags=re.IGNORECASE):
            cleaned = re.sub(re.escape(clause), "", cleaned, flags=re.IGNORECASE)
            stripped_records.append(clause)

    # Strip sentences directly addressing internal @staff handles inside external prose
    for sh in staff_handles:
        canon_sh = canonicalize_handle(sh)
        local_part = canon_sh.split("@", 1)[0] if "@" in canon_sh else canon_sh
        if not local_part:
            continue
        mention_re = re.compile(
            rf"[^.!?\n]*(?:@{re.escape(local_part)}\b|{re.escape(canon_sh)})[^.!?\n]*[.!?]?",
            re.IGNORECASE,
        )
        for m in mention_re.finditer(cleaned):
            stripped_records.append(m.group(0).strip())
        cleaned = mention_re.sub("", cleaned)

    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    cleaned = "\n".join(line.rstrip() for line in cleaned.splitlines()).strip()

    # Hard assertion: 0 internal clause overlap in external_body
    low_ext = cleaned.casefold()
    for clause in internal_clauses:
        c_clean = clause.strip()
        if c_clean and c_clean.casefold() in low_ext:
            raise ValueError(f"Internal query leaked into external draft: {c_clean!r}")

    return cleaned, tuple(dict.fromkeys(s for s in stripped_records if s))


def split_composite_actions(
    *,
    thread_id: str,
    parent_subject: str,
    composite_external_body: str,
    proposed_to_handles: Sequence[str],
    proposed_cc_handles: Sequence[str] = (),
    owned_domains: Collection[str] = (),
    internal_staff_handles: Collection[str] = (),
    split_internal_clauses: Sequence[str] = (),
    staff_task_specs: Sequence[StaffTaskLike] = (),
    pm_ticket_requests: Sequence[tuple[ExternalProviderKey, str, str, str]] = (),
    confidential_or_bcc_terms: Sequence[str] = (),
    is_bcc_recipient: bool = False,
    dek_scope: DekScope = DekScope.WORK,
    now_utc: datetime,
    thread_sla_due_utc: datetime | None = None,
) -> SplitActionPlan:
    """Split a composite turn into isolated external draft, internal `1-Tap` asks & PM ticket specs."""
    t_now = now_utc.astimezone(timezone.utc)
    owned_dom_set = {d.strip().lower() for d in owned_domains if d.strip()}
    staff_norm_set = {canonicalize_handle(h) for h in internal_staff_handles if h.strip()}

    all_to = [canonicalize_handle(h) for h in proposed_to_handles if h.strip()]
    all_cc = [canonicalize_handle(h) for h in proposed_cc_handles if h.strip()]

    if is_bcc_recipient and (len(all_cc) > 0 or len(all_to) > 1):
        raise BccReplyLeakBlockedError(
            "Cannot address multiple recipients or Cc on a BCC-locked thread."
        )

    def _is_internal_handle(h: str) -> bool:
        return h in staff_norm_set or (bool(owned_dom_set) and domain_of(h) in owned_dom_set)

    ext_to = [h for h in all_to if not _is_internal_handle(h)]
    ext_cc = [h for h in all_cc if not _is_internal_handle(h)]
    int_handles = list(
        dict.fromkeys(h for h in (*all_to, *all_cc) if _is_internal_handle(h))
    )

    mixed_split = bool(ext_to or ext_cc) and bool(int_handles)

    # 1. Purge all internal clauses/questions from external counterparty body
    all_internal_texts = [
        *split_internal_clauses,
        *(st.raw_question_1line for st in staff_task_specs),
    ]
    purged_ext_body, stripped_clauses = _strip_internal_clauses_from_external_body(
        composite_external_body,
        internal_clauses=all_internal_texts,
        staff_handles=staff_norm_set | set(int_handles),
    )

    clean_subj = sanitize_subject_preserving_ref_ids(
        parent_subject,
        forbidden_terms_stripped=confidential_or_bcc_terms,
    )
    ext_subject = clean_subj if clean_subj.lower().startswith("re:") else f"Re: {clean_subj}"

    external_draft: StagedDraftDto | None = None
    if (ext_to or ext_cc) and purged_ext_body:
        final_ext_to = tuple(ext_to) if ext_to else tuple(ext_cc[:1])
        final_ext_cc = tuple(ext_cc) if ext_to else tuple(ext_cc[1:])
        external_draft = StagedDraftDto(
            draft_id=f"ext_{uuid.uuid4().hex[:12]}",
            thread_id=thread_id,
            draft_version=1,
            status=DraftStatus.STAGED,
            draft_mode=DraftMode.FULL_PROSE_DRAFT,
            dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
            to_handles=final_ext_to,
            cc_handles=() if is_bcc_recipient else final_ext_cc,
            subject=ext_subject,
            body_text=purged_ext_body,
            voice_gist_pills=(),
            track_changes_html_tokens=(),
            readback_chips=(),
            attached_vault_ids=(),
            mixed_domain_warning=False,
            unshared_cloud_link_warning=False,
            unshared_drive_urls=(),
            send_after_utc=None,
        )

    # 2. Build 1-Tap RedactedStaffAskSpec chases for internal staff gaps
    barrier_id = f"bg_split_{thread_id}" if len(staff_task_specs) > 1 else None
    built_asks: list[RedactedStaffAskSpec] = []
    for idx, st in enumerate(staff_task_specs, start=1):
        merged_forbidden = (*st.forbidden_terms, *confidential_or_bcc_terms)
        spec, _ = build_redacted_staff_ask_spec(
            chase_id=f"split_chase_{thread_id}_{idx}",
            delegate_contact_id=st.delegate_contact_id,
            delivery_channel=st.delivery_channel,
            raw_question=st.raw_question_1line,
            forbidden_terms=merged_forbidden,
            now_utc=t_now,
            thread_sla_due_utc=thread_sla_due_utc,
            barrier_group_id=barrier_id,
            parent_subject=parent_subject,
        )
        built_asks.append(spec)

    # 3. Optional internal team email draft when internal clauses + internal recipients were split out
    internal_draft: StagedDraftDto | None = None
    internal_notes_for_team = [c for c in (*split_internal_clauses, *stripped_clauses) if c.strip()]
    if int_handles and internal_notes_for_team:
        int_subj = format_internal_email_o1_subject(
            parent_subject,
            forbidden_terms_stripped=confidential_or_bcc_terms,
        )
        int_body_raw = "\n".join(f"- {item}" for item in dict.fromkeys(internal_notes_for_team))
        for term in confidential_or_bcc_terms:
            if term.strip():
                int_body_raw = re.sub(re.escape(term.strip()), "", int_body_raw, flags=re.IGNORECASE)
        internal_draft = StagedDraftDto(
            draft_id=f"int_{uuid.uuid4().hex[:12]}",
            thread_id=thread_id,
            draft_version=1,
            status=DraftStatus.STAGED,
            draft_mode=DraftMode.TEAM_CASCADE_REWORD,
            dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
            to_handles=tuple(int_handles),
            cc_handles=(),
            subject=int_subj,
            body_text=f"Hi Team,\n\nInternal follow-up items:\n{int_body_raw.strip()}\n\nThanks,",
            voice_gist_pills=(),
            track_changes_html_tokens=(),
            readback_chips=(),
            attached_vault_ids=(),
            mixed_domain_warning=False,
            unshared_cloud_link_warning=False,
            unshared_drive_urls=(),
            send_after_utc=None,
        )

    # 4. Sanitized PM Tracker Ticket Actions (strictly blocking PERSONAL compartment export!)
    pm_actions: list[PmTicketActionSpec] = []
    if pm_ticket_requests:
        if dek_scope == DekScope.PERSONAL:
            raise CrmExportPrivacyBlockedError(
                "PERSONAL compartment data cannot be exported to shared PM/CRM trackers."
            )
        for idx, (provider, proj_key, raw_title, raw_desc) in enumerate(pm_ticket_requests, start=1):
            clean_t = raw_title
            clean_d = raw_desc
            for term in confidential_or_bcc_terms:
                if term.strip():
                    clean_t = re.sub(re.escape(term.strip()), "", clean_t, flags=re.IGNORECASE)
                    clean_d = re.sub(re.escape(term.strip()), "", clean_d, flags=re.IGNORECASE)
            pm_actions.append(
                PmTicketActionSpec(
                    action_id=f"pm_{thread_id}_{idx}",
                    provider=provider,
                    project_or_issue_key=proj_key,
                    title=" ".join(clean_t.split()) or "Follow-up Task",
                    body=clean_d.strip(),
                    dek_scope=dek_scope,
                )
            )

    return SplitActionPlan(
        external_reply_draft=external_draft,
        internal_team_draft=internal_draft,
        one_tap_staff_asks=tuple(built_asks),
        pm_ticket_actions=tuple(pm_actions),
        stripped_internal_clauses=stripped_clauses,
        mixed_recipients_were_split=mixed_split,
    )


__all__ = [
    "PmTicketActionSpec",
    "SplitActionPlan",
    "split_composite_actions",
]
