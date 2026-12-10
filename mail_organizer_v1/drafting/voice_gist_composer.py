# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Spoken Voice-Gist / Bullet Intent -> Polished `DraftMode` Composer (`STEP_04C` § 5.1 `PROC-C06`).

Strictly enforces **`DraftMode.OWNER_WORDS_TALKING_POINTS`** (`allow_one_tap_approve = False`,
`dispatch_mode = STAGE_NATIVE_DRAFT`, `0` AI-ghostwritten condolence/apology/HR/legal prose)
whenever `tone_flag in {"HOSTILE", "BEREAVEMENT"}`, `emotional_stepback == True`, or sensitive
HR / legal / bereavement / executive-apology policy triggers fire!
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timezone
import difflib
import re
from typing import Final
import uuid

from pydantic import BaseModel, ConfigDict

from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    OccasionKind,
    RelationshipTier,
)
from mail_organizer_v1.contracts.envelopes import StagedDraftDto, VoiceGistPill
from mail_organizer_v1.contracts.errors import BccReplyLeakBlockedError
from mail_organizer_v1.contracts.ports import TriEngineInferencePort
from mail_organizer_v1.domain.gap_one_tap_chase import sanitize_subject_preserving_ref_ids
from mail_organizer_v1.drafting.bayesian_style import (
    BayesianCohortStyleProfiler,
    ResolvedStyleProfile,
    contains_casual_or_slang_markers,
    format_greeting_line,
)
from mail_organizer_v1.normalizers.spoken_normalizer import normalize_spoken_transcript
from mail_organizer_v1.storage.repositories import canonicalize_handle


class VoiceComposerLlmSchema(BaseModel):
    """Frozen schema matching `SYS2_VOICE_COMPOSER` (`<= 4,000t, temp=0.2`, zero sibling L3 import)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    subject: str
    body_text: str
    covered_ask_indices: tuple[int, ...] = ()
    split_internal_tasks: tuple[str, ...] = ()
    readback_chips: tuple[dict[str, str], ...] = ()
    emotional_stepback: bool = False

# Friendly alias alongside canonical DraftMode.FULL_PROSE_DRAFT (`SHARED_01`)
FULL_POLISHED_DRAFT: Final[DraftMode] = DraftMode.FULL_PROSE_DRAFT

_SENSITIVE_OWNER_WORDS_POLICY_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:"
    r"termination\s+of\s+employment|performance\s+improvement\s+plan|disciplinary\s+action"
    r"|harassment\s+complaint|hr\s+investigation|severance\s+package|layoff"
    r"|breach\s+of\s+contract|legal\s+liability|litigation\s+hold|cease\s+and\s+desist|regulatory\s+violation|lawsuit"
    r"|passed\s+away|bereavement|deepest\s+condolences|funeral|demise|critical\s+icu"
    r"|executive\s+apology|formal\s+apology\s+for\s+(?:outage|breach|incident)|personally\s+apologi[sz]e\s+for\s+our\s+failure"
    r")\b",
    re.IGNORECASE,
)

_CASUAL_REPLACEMENTS_FORMAL: Final[tuple[tuple[re.Pattern[str], str], ...]] = (
    (re.compile(r"\bthx\b|\bty\b", re.IGNORECASE), "thank you"),
    (re.compile(r"\bpls\b|\bplz\b", re.IGNORECASE), "please"),
    (re.compile(r"\blgtm\b", re.IGNORECASE), "looks good"),
    (re.compile(r"\bgonna\b", re.IGNORECASE), "going to"),
    (re.compile(r"\bwanna\b", re.IGNORECASE), "would like to"),
    (re.compile(r"^\s*(?:hey|yo|hiya)\b[,!]?\s*", re.IGNORECASE), ""),
)


class VoiceGistComposeOutcome(BaseModel):
    """Output of `compose_voice_gist_draft` including `allow_one_tap_approve` & split internal tasks."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    staged_draft: StagedDraftDto
    resolved_style: ResolvedStyleProfile
    allow_one_tap_approve: bool
    allow_reply_all: bool
    triggered_owner_words_stepback: bool
    stepback_reason: str | None = None
    split_internal_tasks: tuple[str, ...] = ()
    covered_ask_indices: tuple[int, ...] = ()


_META_CRITIQUE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:"
    r"you\s+(?:considered|used|wrote|missed|ignored|took|picked)"
    r"|re-?check\b"
    r"|re-?synthesize\b"
    r"|re-?generate\b"
    r"|whereas\s+i\s+see\b"
    r"|look\s+at\s+what\s+[a-z0-9_]+\s+(?:mentioned|said|wrote)"
    r"|check\s+(?:again|what)\b"
    r")",
    re.IGNORECASE,
)


def is_meta_critique_or_recheck_directive(text: str) -> bool:
    """Return True when owner input critiques a prior draft or asks the AI to recheck vault evidence."""
    if not text or not text.strip():
        return False
    return _META_CRITIQUE_RE.search(text) is not None


def requires_owner_words_talking_points(
    *,
    tone_flag: str = "NEUTRAL",
    emotional_stepback: bool = False,
    occasion_kind: OccasionKind | None = None,
    topic_or_gist_text: str = "",
) -> tuple[bool, str | None]:
    """Determine if policy mandates `DraftMode.OWNER_WORDS_TALKING_POINTS` (`STEP_04C` § 5.1)."""
    clean_tone = (tone_flag or "NEUTRAL").strip().upper()
    if clean_tone in {"HOSTILE", "BEREAVEMENT"}:
        return True, f"TONE_FLAG_{clean_tone}"
    if emotional_stepback:
        return True, "SYS2_EMOTIONAL_STEPBACK"
    if occasion_kind in {OccasionKind.BEREAVEMENT, OccasionKind.CRITICAL_HEALTH}:
        return True, f"SENSITIVE_OCCASION_{occasion_kind.value}"
    match = _SENSITIVE_OWNER_WORDS_POLICY_RE.search(topic_or_gist_text or "")
    if match is not None:
        return True, f"SENSITIVE_POLICY_TOPIC:{match.group(0).lower()}"
    return False, None


def build_pills_from_spoken_gist(
    raw_spoken_or_bullet_text: str,
    *,
    reference_utc: datetime,
    speaker_tz: str = "Asia/Kolkata",
) -> tuple[tuple[VoiceGistPill, ...], tuple[dict[str, str], ...]]:
    """Normalize spoken voice gist (`PROC-N02`) into toggleable `VoiceGistPill`s & readback chips."""
    ref_utc = reference_utc.astimezone(timezone.utc)
    norm_res = normalize_spoken_transcript(
        [raw_spoken_or_bullet_text or ""],
        anchor_utc=ref_utc,
        actor_tz=speaker_tz,
    )
    cleaned = "\n".join(norm_res.retracted_clean_utterances).strip()
    raw_clauses = [
        c.strip(" -*•\t")
        for c in re.split(r"(?:\n+|;\s+|\.\s+)", cleaned)
        if c.strip(" -*•\t")
    ]
    pills: list[VoiceGistPill] = []
    for idx, clause in enumerate(raw_clauses, start=1):
        short_words = clause.split()[:5]
        label = " ".join(short_words) + ("..." if len(clause.split()) > 5 else "")
        pills.append(
            VoiceGistPill(
                pill_id=f"pill_{idx}",
                label_short=label or f"Point {idx}",
                clause_directive=clause,
                enabled=True,
            )
        )

    chips: list[dict[str, str]] = []
    for q_span in norm_res.canonical_quantities:
        unit_prefix = f"{q_span.currency_or_unit} " if q_span.currency_or_unit else ""
        chips.append(
            {
                "kind": "QUANTITY",
                "raw": q_span.raw_span,
                "canonical": f"{unit_prefix}{q_span.numeric_value:g}".strip(),
            }
        )
    for d_span in norm_res.canonical_dates:
        chips.append(
            {
                "kind": "DATE_UTC",
                "raw": d_span.raw_span,
                "canonical": d_span.resolved_utc.isoformat(),
            }
        )
    return tuple(pills), tuple(chips)


def _sanitize_clause_for_formality(clause: str, forbid_casual: bool) -> str:
    out = clause.strip()
    if forbid_casual and contains_casual_or_slang_markers(out):
        for pat, repl in _CASUAL_REPLACEMENTS_FORMAL:
            out = pat.sub(repl, out)
    out = " ".join(out.split())
    if out and out[0].islower():
        out = out[0].upper() + out[1:]
    if out and out[-1] not in ".!?":
        out = f"{out}."
    return out


def _render_owner_talking_points_markdown(
    enabled_clauses: Sequence[str],
    *,
    sender_asks: Sequence[str],
    stepback_reason: str,
) -> str:
    """Format strictly bulleted owner talking-point prompts (`0` ghostwritten prose paragraphs!)."""
    bullets: list[str] = [
        f"- [Owner-Words Prompt ({stepback_reason})]: Draft in your own words before sending.",
    ]
    if enabled_clauses:
        for idx, cl in enumerate(enabled_clauses, start=1):
            clean_pt = cl.strip().rstrip(".")
            bullets.append(f"- [Talking Point {idx}]: {clean_pt}")
    elif sender_asks:
        for idx, ask in enumerate(sender_asks, start=1):
            bullets.append(f"- [Address Point {idx}]: {ask.strip()}")
    else:
        bullets.append("- [Key Message]: State your personal position, context, and next step clearly.")
    return "\n".join(bullets)


def _render_polished_prose(
    enabled_clauses: Sequence[str],
    *,
    style: ResolvedStyleProfile,
    recipient_display_name: str,
    owner_display_name: str,
) -> str:
    greeting = format_greeting_line(style.greeting_template, recipient_display_name)
    formatted_clauses = [
        _sanitize_clause_for_formality(c, style.forbid_casual_slang)
        for c in enabled_clauses
        if c.strip()
    ]
    if not formatted_clauses:
        formatted_clauses = ["Thank you for the update; we have noted the details."]

    if style.prefer_bullets and len(formatted_clauses) >= 2:
        middle_body = "\n".join(f"- {cl}" for cl in formatted_clauses)
    else:
        middle_body = " ".join(formatted_clauses)

    signoff_block = ""
    if style.signoff_template != "NONE" and style.signoff_template.strip():
        signoff_block = (
            f"{style.signoff_template}\n{owner_display_name}".strip()
            if owner_display_name.strip()
            else style.signoff_template
        )

    parts = [p for p in (greeting, middle_body, signoff_block) if p]
    separator = "\n\n" if style.channel == ChannelKind.EMAIL else "\n"
    return separator.join(parts)


def compute_word_diff_tokens(
    previous_body: str,
    current_body: str,
) -> tuple[dict[str, str], ...]:
    """Compute word-level `keep` / `ins` / `del` diff tokens between `previous_body` (`v(N-1)`) and `current_body` (`vN`)."""
    prev_words = (previous_body or "").strip().split()
    curr_words = (current_body or "").strip().split()
    if not prev_words or not curr_words or prev_words == curr_words:
        return ()
    matcher = difflib.SequenceMatcher(a=prev_words, b=curr_words, autojunk=False)
    tokens: list[dict[str, str]] = []
    for tag, i1, i2, j1, j2 in matcher.get_opcodes():
        if tag == "equal" and i2 > i1:
            tokens.append({"op": "keep", "text": " ".join(prev_words[i1:i2])})
        elif tag == "delete" and i2 > i1:
            tokens.append({"op": "del", "text": " ".join(prev_words[i1:i2])})
        elif tag == "insert" and j2 > j1:
            tokens.append({"op": "ins", "text": " ".join(curr_words[j1:j2])})
        elif tag == "replace":
            if i2 > i1:
                tokens.append({"op": "del", "text": " ".join(prev_words[i1:i2])})
            if j2 > j1:
                tokens.append({"op": "ins", "text": " ".join(curr_words[j1:j2])})
    return tuple(tokens)


async def compose_voice_gist_draft(
    *,
    thread_id: str,
    parent_subject: str,
    to_handles: Sequence[str],
    cc_handles: Sequence[str] = (),
    recipient_tiers: Sequence[RelationshipTier] = (RelationshipTier.CLIENT,),
    recipient_contact_id: str | None = None,
    recipient_display_name: str = "",
    owner_display_name: str = "",
    raw_voice_gist: str = "",
    pills: Sequence[VoiceGistPill] | None = None,
    sender_asks: Sequence[str] = (),
    tone_flag: str = "NEUTRAL",
    occasion_kind: OccasionKind | None = None,
    emotional_stepback: bool = False,
    is_bcc_recipient: bool = False,
    reply_all_requested: bool = False,
    channel: ChannelKind = ChannelKind.EMAIL,
    inbound_reference_words: int | None = None,
    attached_vault_ids: Sequence[str] = (),
    style_profiler: BayesianCohortStyleProfiler | None = None,
    inference_port: TriEngineInferencePort | None = None,
    trusted_context_xml: str = "",
    inbound_body_context: str = "",
    previous_body_text: str = "",
    require_sys2: bool = False,
    now_utc: datetime,
    speaker_tz: str = "Asia/Kolkata",
    draft_id: str | None = None,
    draft_version: int = 1,
) -> VoiceGistComposeOutcome:
    """Compose `StagedDraftDto` from spoken voice gist / pills, enforcing `OWNER_WORDS_TALKING_POINTS`."""
    if is_bcc_recipient and (reply_all_requested or len(cc_handles) > 0 or len(to_handles) > 1):
        raise BccReplyLeakBlockedError(
            "Reply-All or multi-recipient expansion is forbidden on a BCC-received thread."
        )

    clean_to = tuple(canonicalize_handle(h) for h in to_handles if h.strip())
    clean_cc = () if is_bcc_recipient else tuple(canonicalize_handle(h) for h in cc_handles if h.strip())

    profiler = style_profiler if style_profiler is not None else BayesianCohortStyleProfiler()
    style = profiler.resolve_style(
        contact_id=recipient_contact_id,
        recipient_tiers=recipient_tiers,
        channel=channel,
        inbound_reference_words=inbound_reference_words,
    )

    built_pills, chips = (
        (tuple(pills), ())
        if pills is not None
        else build_pills_from_spoken_gist(
            raw_voice_gist, reference_utc=now_utc, speaker_tz=speaker_tz
        )
    )
    if pills is not None and raw_voice_gist.strip():
        _, extra_chips = build_pills_from_spoken_gist(
            raw_voice_gist, reference_utc=now_utc, speaker_tz=speaker_tz
        )
        chips = extra_chips

    enabled_clauses = [p.clause_directive for p in built_pills if p.enabled and p.clause_directive.strip()]
    disabled_clauses = [p.clause_directive for p in built_pills if not p.enabled]

    sanitized_subj = sanitize_subject_preserving_ref_ids(parent_subject)
    reply_subject = (
        sanitized_subj
        if sanitized_subj.lower().startswith("re:")
        else f"Re: {sanitized_subj}"
    )

    combined_signal_text = " ".join([parent_subject, raw_voice_gist, *enabled_clauses, *sender_asks])
    stepback_needed, stepback_reason = requires_owner_words_talking_points(
        tone_flag=tone_flag,
        emotional_stepback=emotional_stepback,
        occasion_kind=occasion_kind,
        topic_or_gist_text=combined_signal_text,
    )

    sys2_split_tasks: tuple[str, ...] = ()
    covered_indices: tuple[int, ...] = tuple(range(len(sender_asks)))

    rendered_greeting = format_greeting_line(style.greeting_template, recipient_display_name)
    rendered_signoff = (
        ""
        if style.signoff_template == "NONE" or not style.signoff_template.strip()
        else (
            f"{style.signoff_template}\n{owner_display_name}".strip()
            if owner_display_name.strip()
            else style.signoff_template
        )
    )
    clean_rcpt_name = " ".join((recipient_display_name or "").strip().split())
    first_tok = (
        clean_rcpt_name.split("@", 1)[0].replace(".", " ").title().split()[0]
        if (clean_rcpt_name and "@" in clean_rcpt_name and clean_rcpt_name.split("@", 1)[0].strip())
        else (clean_rcpt_name.split()[0] if clean_rcpt_name else "")
    )

    is_external_cohort = style.target_cohort in {
        RelationshipTier.CLIENT,
        RelationshipTier.VIP,
        RelationshipTier.VENDOR,
        RelationshipTier.OFFICIAL,
        RelationshipTier.UNSCREENED,
    }
    redaction_rule = (
        "\nExternalRecipientPolicy: NEVER disclose internal-only colleague names or internal back-channel "
        "chats with third-party staff. HOWEVER, direct calls, meetings, or chats where the recipient "
        f"({clean_rcpt_name or 'the recipient'}) personally participated ARE shared 1:1 history: preserve "
        "exact speaker roles and who owes what — if the recipient reported a schedule slip/delay or promised "
        "to send a revised schedule, timesheet, or deliverable on that call, write a concise follow-up asking "
        "THEM to share the promised items rather than claiming the delay or follow-up obligation as our own."
        if is_external_cohort
        else ""
    )
    is_critique_mode = is_meta_critique_or_recheck_directive(raw_voice_gist)
    dictation_clauses = [
        cl for cl in enabled_clauses if not is_meta_critique_or_recheck_directive(cl)
    ]
    if is_critique_mode:
        dictation_clauses = []

    prior_draft_xml = (
        f"\n<previous_draft_to_revise>\n{previous_body_text.strip()[:1200]}\n</previous_draft_to_revise>"
        if previous_body_text.strip()
        else ""
    )
    owner_dir_xml = ""
    if raw_voice_gist.strip() or enabled_clauses:
        mode_tag = "CRITIQUE_RECHECK" if is_critique_mode else "DIRECT_DICTATION"
        clean_gist_xml = " ".join(raw_voice_gist.strip().split())[:900]
        owner_dir_xml = (
            f"\n<owner_directives priority='HIGHEST' mode='{mode_tag}'>\n"
            f"RawOwnerDirective: {clean_gist_xml}\n"
            f"ParsedClauses: {enabled_clauses}\n"
            "Rule: Owner directives OVERRIDE any older or conflicting <atom> values. "
            "If mode='CRITIQUE_RECHECK', inspect <corroborating_timeline> and <atom> entries to verify the "
            "updated figure referenced by the owner, and rewrite body_text stating that verified updated figure "
            "directly as our team's position (NEVER copy meta-instructions like 'recheck'/'resynthesize' or "
            "internal colleague/WhatsApp attributions into body_text).\n"
            "</owner_directives>"
        )
    eff_trusted_ctx = (
        f"Cohort={style.target_cohort.value}{redaction_rule}\n{trusted_context_xml}{prior_draft_xml}{owner_dir_xml}".strip()
    )

    body_text = ""
    sys2_failed = False
    if not stepback_needed:
        if inference_port is not None:
            clean_inbound_ctx = " ".join((inbound_body_context or "").strip().split())[:1400]
            inbound_line = (
                f"LatestInboundMessage: {clean_inbound_ctx}\n" if clean_inbound_ctx else ""
            )
            untrusted_payload = (
                f"Subject: {reply_subject}\n"
                f"{inbound_line}"
                f"EnabledOwnerClauses: {dictation_clauses}\n"
                f"SenderAsks: {list(sender_asks)}\n"
                f"TargetGreeting: {rendered_greeting or 'NONE'} | TargetSignoff: {rendered_signoff or 'NONE'}"
            )
            try:
                sys2_voice = await inference_port.run_structured_sys2(
                    call_id=f"sys2_voice_{thread_id}",
                    schema_cls=VoiceComposerLlmSchema,
                    temp=0.2,
                    max_in_tokens=4_000,
                    trusted_ctx=eff_trusted_ctx,
                    untrusted_data=untrusted_payload,
                )
                sys2_split_tasks = sys2_voice.split_internal_tasks
                if sys2_voice.covered_ask_indices:
                    covered_indices = sys2_voice.covered_ask_indices
                if sys2_voice.readback_chips:
                    chips = (*chips, *sys2_voice.readback_chips)
                if sys2_voice.emotional_stepback:
                    stepback_needed = True
                    stepback_reason = "SYS2_EMOTIONAL_STEPBACK"
                else:
                    raw_llm_body = sys2_voice.body_text.strip()
                    if first_tok:
                        raw_llm_body = raw_llm_body.replace("{First}", first_tok).replace(
                            "{Name}", clean_rcpt_name or first_tok
                        )
                    else:
                        raw_llm_body = re.sub(r"\s*\{(?:First|Name|Last)\}", "", raw_llm_body)
                    body_text = raw_llm_body.strip()
                    if not body_text:
                        sys2_failed = True
                    if sys2_voice.subject.strip():
                        reply_subject = sys2_voice.subject.strip()
            except PermissionError:
                raise
            except Exception:
                body_text = ""
                sys2_failed = True
        elif require_sys2:
            sys2_failed = True

    draft_status = DraftStatus.STAGED
    if stepback_needed:
        draft_mode = DraftMode.OWNER_WORDS_TALKING_POINTS
        dispatch_mode = DraftDispatchMode.STAGE_NATIVE_DRAFT
        allow_1tap = False
        body_text = _render_owner_talking_points_markdown(
            enabled_clauses,
            sender_asks=sender_asks,
            stepback_reason=stepback_reason or "SENSITIVE_TOPIC",
        )
    elif (
        (require_sys2 or inference_port is not None)
        and sys2_failed
        and (require_sys2 or (not bool(raw_voice_gist and raw_voice_gist.strip()) and pills is None))
    ):
        # Fail-closed per STEP_04C § 3.4: zero canned/echoed fallback prose when auto-stage SYS2 fails!
        draft_status = DraftStatus.DRAFT_GENERATION_FAILED
        draft_mode = DraftMode.FULL_PROSE_DRAFT
        dispatch_mode = DraftDispatchMode.STAGE_NATIVE_DRAFT
        body_text = ""
        allow_1tap = False
    else:
        draft_mode = DraftMode.FULL_PROSE_DRAFT
        dispatch_mode = (
            DraftDispatchMode.STAGE_NATIVE_DRAFT
            if style.formality_rank >= RelationshipTier.VIP.formality_rank
            else DraftDispatchMode.SEND_30S_UNDO
        )
        if not body_text:
            body_text = _render_polished_prose(
                dictation_clauses,
                style=style,
                recipient_display_name=recipient_display_name,
                owner_display_name=owner_display_name,
            )
        allow_1tap = True

    if pills is not None:
        track_tokens = [
            {"op": "keep", "pill_id": p.pill_id, "text": p.clause_directive}
            if p.enabled
            else {"op": "omit", "pill_id": p.pill_id, "text": p.clause_directive}
            for p in built_pills
        ]
    elif previous_body_text.strip() and body_text.strip() and previous_body_text.strip() != body_text.strip():
        track_tokens = list(compute_word_diff_tokens(previous_body_text, body_text))
    elif built_pills:
        track_tokens = [
            {"op": "keep", "pill_id": p.pill_id, "text": p.clause_directive}
            if p.enabled
            else {"op": "omit", "pill_id": p.pill_id, "text": p.clause_directive}
            for p in built_pills
        ]
    else:
        track_tokens = []
    _ = disabled_clauses

    staged = StagedDraftDto(
        draft_id=draft_id or f"draft_{uuid.uuid4().hex[:12]}",
        thread_id=thread_id,
        draft_version=max(1, draft_version),
        status=draft_status,
        draft_mode=draft_mode,
        dispatch_mode=dispatch_mode,
        to_handles=clean_to,
        cc_handles=clean_cc,
        subject=reply_subject,
        body_text=body_text,
        voice_gist_pills=built_pills,
        track_changes_html_tokens=tuple(track_tokens),
        readback_chips=chips,
        attached_vault_ids=tuple(attached_vault_ids),
        mixed_domain_warning=False,
        unshared_cloud_link_warning=False,
        unshared_drive_urls=(),
        send_after_utc=None,
    )

    return VoiceGistComposeOutcome(
        staged_draft=staged,
        resolved_style=style,
        allow_one_tap_approve=allow_1tap,
        allow_reply_all=not is_bcc_recipient,
        triggered_owner_words_stepback=stepback_needed,
        stepback_reason=stepback_reason,
        split_internal_tasks=sys2_split_tasks,
        covered_ask_indices=covered_indices,
    )


__all__ = [
    "FULL_POLISHED_DRAFT",
    "VoiceGistComposeOutcome",
    "compute_word_diff_tokens",
    "is_meta_critique_or_recheck_directive",
    "requires_owner_words_talking_points",
    "build_pills_from_spoken_gist",
    "compose_voice_gist_draft",
]
