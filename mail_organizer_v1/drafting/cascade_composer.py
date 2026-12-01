# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Managerial `CASCADE_TO_TEAM` & `1-Tap` Delegation / Staff-Chase Composer (`STEP_04C` §§ 3.3, 5.1 & `PROC-D04`/`PROC-D07`).

Enforces:
1. 100% stripping of confidential, executive, financial-margin, and `Bcc:` spans (`0` overlap).
2. Buffered sub-deadlines (`due_sub_utc = max(T_now + 2h, T_parent_due - 24h)` for cascades;
   `sla_cutoff_utc = min(T_now + 4h, thread_sla_due_utc - 60m)` for `O1` chases).
3. Preservation of non-confidential `INTERNAL_EMAIL` `O1` reference IDs (`[ARC-...]`, `PO-...`, `#...`).
4. Exclusion of all external counterparties & `Bcc:` handles from team cascade recipient lists.
"""

from __future__ import annotations

from collections.abc import Collection, Sequence
from datetime import datetime, timedelta, timezone
import re
from typing import Final, Protocol, runtime_checkable
import uuid

from pydantic import BaseModel, ConfigDict

from mail_organizer_v1.contracts.enums import (
    CommitmentDirection,
    CommitmentStatus,
    DeadlineType,
    DekScope,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    Polarity,
    StaffChaseChannel,
)
from mail_organizer_v1.contracts.envelopes import (
    CommitmentDto,
    RedactedStaffAskSpec,
    StagedDraftDto,
)
from mail_organizer_v1.contracts.ports import TriEngineInferencePort
from mail_organizer_v1.domain.commitment_machine import enforce_commitment_title_budget
from mail_organizer_v1.domain.gap_one_tap_chase import (
    build_redacted_staff_ask_spec,
    format_internal_email_o1_subject,
    sanitize_subject_preserving_ref_ids,
)
from mail_organizer_v1.domain.managerial_oversight import (
    CascadeToTeamSpec,
    build_cascade_to_team_spec,
)
from mail_organizer_v1.drafting.bayesian_style import domain_of
from mail_organizer_v1.storage.repositories import canonicalize_handle


@runtime_checkable
class SubTaskLike(Protocol):
    """Structural subtask interface (accepts `cognition.SubTaskSpec` or `CascadeSubTaskSpec`)."""

    @property
    def assignee_handle(self) -> str: ...

    @property
    def title_short(self) -> str: ...

    @property
    def instructions(self) -> str: ...

    @property
    def due_offset_hours(self) -> float | None: ...


class CascadeSubTaskSpec(BaseModel):
    """Team cascade sub-task specification (`SYS2_CASCADE_REWORDER`, zero sibling L3 coupling)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    assignee_handle: str
    title_short: str
    instructions: str
    due_offset_hours: float | None = None


class CascadeReworderLlmSchema(BaseModel):
    """Frozen schema matching `SYS2_CASCADE_REWORDER` (`<= 4,000t, temp=0.15`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    redacted_confidential_spans: tuple[str, ...] = ()
    team_subject: str
    team_body: str
    delegated_subtasks: tuple[CascadeSubTaskSpec, ...] = ()

_EXEC_CONFIDENTIAL_SENTENCE_RE: Final[re.Pattern[str]] = re.compile(
    r"[^.!?\n]*\b(?:confidential|board[- ]only|m&a|acquisition\s+target|gross\s+margin|"
    r"salary|compensation\s+band|bcc['’]?d|blind[- ]copied|off\s+the\s+record)\b[^.!?\n]*[.!?]?",
    re.IGNORECASE,
)


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Cascade composer timestamps must be timezone-aware.")
    return dt.astimezone(timezone.utc)


def extract_auto_confidential_spans(raw_text: str) -> tuple[str, ...]:
    """Deterministically detect confidential/executive/Bcc sentences in `raw_text`."""
    found = [m.group(0).strip() for m in _EXEC_CONFIDENTIAL_SENTENCE_RE.finditer(raw_text or "")]
    return tuple(dict.fromkeys(s for s in found if s))


class CascadeDraftOutcome(BaseModel):
    """Output of managerial `CASCADE_TO_TEAM` & `1-Tap` delegation composition."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    staged_team_draft: StagedDraftDto
    cascade_spec: CascadeToTeamSpec
    delegated_commitments: tuple[CommitmentDto, ...]
    one_tap_staff_asks: tuple[RedactedStaffAskSpec, ...]
    due_sub_utc: datetime


async def compose_team_cascade_draft(
    *,
    thread_id: str,
    parent_subject: str,
    raw_parent_or_owner_instructions: str,
    team_to_handles: Sequence[str],
    owned_domains: Collection[str] = (),
    confidential_spans: Sequence[str] = (),
    bcc_handles: Sequence[str] = (),
    subtasks: Sequence[SubTaskLike] = (),
    staff_chase_requests: Sequence[tuple[str, StaffChaseChannel, str]] = (),
    now_utc: datetime,
    parent_due_utc: datetime | None = None,
    situation_id: str | None = None,
    project_id: str | None = None,
    dek_scope: DekScope = DekScope.WORK,
    owner_display_name: str = "",
    is_internal_o1_check: bool = False,
    inference_port: TriEngineInferencePort | None = None,
    trusted_context_xml: str = "",
    draft_id: str | None = None,
) -> CascadeDraftOutcome:
    """Compose a sanitized `TEAM_CASCADE_REWORD` draft + buffered `DELEGATED_WATCHING` commitments."""
    t_now = _ensure_utc(now_utc)
    owned_dom_set = {d.strip().lower() for d in owned_domains if d.strip()}
    bcc_norm_set = {canonicalize_handle(b) for b in bcc_handles if b.strip()}

    # Filter recipients: never include Bcc handles, and if owned_domains provided, enforce internal-only
    internal_to: list[str] = []
    for raw_h in team_to_handles:
        canon_h = canonicalize_handle(raw_h)
        if not canon_h or canon_h in bcc_norm_set:
            continue
        if owned_dom_set and "@" in canon_h and domain_of(canon_h) not in owned_dom_set:
            continue
        if canon_h not in internal_to:
            internal_to.append(canon_h)
    if not internal_to:
        raise ValueError("CASCADE_TO_TEAM requires at least one non-BCC internal team recipient.")

    auto_spans = extract_auto_confidential_spans(raw_parent_or_owner_instructions)
    merged_spans: list[str] = list(
        dict.fromkeys([*confidential_spans, *bcc_handles, *auto_spans])
    )
    resolved_subtasks: list[SubTaskLike] = list(subtasks)
    raw_team_body = raw_parent_or_owner_instructions

    if inference_port is not None:
        sys2_cascade = await inference_port.run_structured_sys2(
            call_id=f"sys2_cascade_{thread_id}",
            schema_cls=CascadeReworderLlmSchema,
            temp=0.15,
            max_in_tokens=4_000,
            trusted_ctx=trusted_context_xml or "Role=ManagerialCascade",
            untrusted_data=f"Subject: {parent_subject}\nSource:\n{raw_parent_or_owner_instructions}",
        )
        merged_spans = list(
            dict.fromkeys([*merged_spans, *sys2_cascade.redacted_confidential_spans])
        )
        raw_team_body = sys2_cascade.team_body
        if sys2_cascade.delegated_subtasks:
            resolved_subtasks = list(sys2_cascade.delegated_subtasks)

    cascade_spec = build_cascade_to_team_spec(
        raw_team_body,
        redacted_confidential_spans=merged_spans,
        now_utc=t_now,
        parent_due_utc=parent_due_utc,
    )

    # Preserve non-confidential reference IDs ([ARC-...], PO-..., #...) in outbound subject
    if is_internal_o1_check:
        team_subject = format_internal_email_o1_subject(
            parent_subject,
            forbidden_terms_stripped=cascade_spec.stripped_confidential_spans,
        )
    else:
        clean_subj = sanitize_subject_preserving_ref_ids(
            parent_subject,
            forbidden_terms_stripped=cascade_spec.stripped_confidential_spans,
        )
        team_subject = f"[Action Cascade] {clean_subj}"

    # Build sanitized subtask lines & DELEGATED_WATCHING commitments
    subtask_lines: list[str] = []
    delegated_commitments: list[CommitmentDto] = []

    for idx, st in enumerate(resolved_subtasks, start=1):
        st_spec = build_cascade_to_team_spec(
            st.instructions,
            redacted_confidential_spans=merged_spans,
            now_utc=t_now,
            parent_due_utc=parent_due_utc,
        )
        item_due = cascade_spec.due_sub_utc
        if st.due_offset_hours is not None and st.due_offset_hours > 0:
            item_due = min(item_due, t_now + timedelta(hours=float(st.due_offset_hours)))

        assignee_c = canonicalize_handle(st.assignee_handle)
        short_title = enforce_commitment_title_budget(st.title_short)
        subtask_lines.append(
            f"- @{assignee_c}: {st_spec.sanitized_instructions_text} "
            f"(Target due: {item_due.strftime('%Y-%m-%d %H:%M UTC')})"
        )
        delegated_commitments.append(
            CommitmentDto(
                commitment_id=f"c_sub_{uuid.uuid4().hex[:10]}",
                atom_id=f"a_sub_{uuid.uuid4().hex[:10]}",
                situation_id=situation_id,
                project_id=project_id,
                thread_id=thread_id,
                dek_scope=dek_scope,
                direction=CommitmentDirection.DELEGATED_WATCHING,
                delegate_contact_id=assignee_c,
                status=CommitmentStatus.REQUESTED,
                polarity=Polarity.AFFIRMED,
                deadline_type=DeadlineType.HARD_SLA,
                counterparty_tz="Asia/Kolkata",
                due_at_utc=item_due,
                title_short=short_title,
                evidence_quote=st_spec.sanitized_instructions_text[:200] or short_title,
            )
        )

    body_sections: list[str] = ["Hi Team,"]
    if cascade_spec.sanitized_instructions_text:
        body_sections.append(cascade_spec.sanitized_instructions_text)
    if subtask_lines:
        body_sections.append("Action items:\n" + "\n".join(subtask_lines))
    else:
        body_sections.append(
            f"Please share the consolidated update by {cascade_spec.due_sub_utc.strftime('%Y-%m-%d %H:%M UTC')}."
        )
    if owner_display_name.strip():
        body_sections.append(f"Thanks,\n{owner_display_name.strip()}")
    else:
        body_sections.append("Thanks,")
    assembled_body = "\n\n".join(body_sections)

    # Build optional 1-Tap O1 staff chase specs
    barrier_id = f"bg_cascade_{thread_id}" if len(staff_chase_requests) > 1 else None
    built_asks: list[RedactedStaffAskSpec] = []
    for idx, (delegate_id, ch, raw_q) in enumerate(staff_chase_requests, start=1):
        ask_spec, _ = build_redacted_staff_ask_spec(
            chase_id=f"chase_{thread_id}_{idx}",
            delegate_contact_id=delegate_id,
            delivery_channel=ch,
            raw_question=raw_q,
            forbidden_terms=cascade_spec.stripped_confidential_spans,
            now_utc=t_now,
            thread_sla_due_utc=parent_due_utc,
            barrier_group_id=barrier_id,
            parent_subject=parent_subject,
        )
        built_asks.append(ask_spec)

    staged = StagedDraftDto(
        draft_id=draft_id or f"cascade_{uuid.uuid4().hex[:12]}",
        thread_id=thread_id,
        draft_version=1,
        status=DraftStatus.STAGED,
        draft_mode=DraftMode.TEAM_CASCADE_REWORD,
        dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
        to_handles=tuple(internal_to),
        cc_handles=(),
        subject=team_subject,
        body_text=assembled_body,
        voice_gist_pills=(),
        track_changes_html_tokens=(),
        readback_chips=(
            {"kind": "SUB_DEADLINE_UTC", "canonical": cascade_spec.due_sub_utc.isoformat()},
        ),
        attached_vault_ids=(),
        mixed_domain_warning=False,
        unshared_cloud_link_warning=False,
        unshared_drive_urls=(),
        send_after_utc=None,
    )

    return CascadeDraftOutcome(
        staged_team_draft=staged,
        cascade_spec=cascade_spec,
        delegated_commitments=tuple(delegated_commitments),
        one_tap_staff_asks=tuple(built_asks),
        due_sub_utc=cascade_spec.due_sub_utc,
    )


__all__ = [
    "CascadeDraftOutcome",
    "extract_auto_confidential_spans",
    "compose_team_cascade_draft",
]
