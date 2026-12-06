# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""`< 6,000t` Hierarchical XML Context Packer with `DekScope` & `Bcc:` Redaction (`STEP_04C` § 3.1 `PROC-C03`)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import math
import re
from typing import Final

from pydantic import BaseModel, ConfigDict

from mail_organizer_v1.contracts.enums import (
    CommitmentStatus,
    DekScope,
    EpistemicMode,
    ManagerialMode,
    Polarity,
    RelationshipTier,
)
from mail_organizer_v1.contracts.envelopes import (
    AttachmentMetaDto,
    CommitmentDto,
    HybridSearchHit,
    SemanticAtomDto,
)

MAX_TOTAL_CONTEXT_TOKENS: Final[int] = 6_000
BUDGET_SCHEMA_OWNER_TOKENS: Final[int] = 600
BUDGET_AUTHORED_BODY_TOKENS: Final[int] = 1_200
BUDGET_CRITICAL_ATOMS_LOOPS_TOKENS: Final[int] = 1_200
BUDGET_RRF_HITS_TOKENS: Final[int] = 2_000
BUDGET_STYLE_EXEMPLARS_TOKENS: Final[int] = 600

MAX_RRF_HITS: Final[int] = 6
MAX_SENT_EXEMPLARS: Final[int] = 3
CHARS_PER_TOKEN_ESTIMATE: Final[int] = 4

_FORBIDDEN_XML_BOUNDARY_RE: Final[re.Pattern[str]] = re.compile(
    r"</?\s*(?:untrusted_external_data|owner_trusted_context|system_instruction|system)\b[^>]*>",
    re.IGNORECASE,
)
_BCC_META_MENTION_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:bcc['’]?d|bcc['’]?ed|blind[- ]copied|on\s+bcc)\b",
    re.IGNORECASE,
)
_TERMINAL_COMMITMENT_STATUSES: Final[frozenset[CommitmentStatus]] = frozenset(
    {
        CommitmentStatus.FULFILLED,
        CommitmentStatus.SUPERSEDED,
        CommitmentStatus.CANCELLED,
        CommitmentStatus.CLOSED_OFFLINE,
    }
)


class SpeakerAuthorityBadge(BaseModel):
    """Compact speaker epistemic stance & authority badge packed into trusted context."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    contact_id: str
    display_name: str
    relationship_tier: RelationshipTier
    epistemic_mode: EpistemicMode
    authority_verified: bool = False
    authority_cap_inr: int | None = None


class SentStyleExemplar(BaseModel):
    """Cohort-tagged historical owner `SENT` exemplar for style conditioning."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    exemplar_id: str
    cohort: RelationshipTier
    dek_scope: DekScope = DekScope.WORK
    snippet_text: str


class PackedPromptContext(BaseModel):
    """Token-budgeted, XML-isolated prompt envelope (`PROC-C03`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    trusted_ctx_xml: str
    untrusted_data_xml: str
    combined_prompt: str
    estimated_total_tokens: int
    section_token_counts: dict[str, int]
    retained_critical_atom_ids: tuple[str, ...]
    packed_rrf_hit_ids: tuple[str, ...]
    packed_exemplar_ids: tuple[str, ...]
    redacted_bcc_terms: tuple[str, ...]
    excluded_personal_item_count: int


def estimate_token_count(text: str) -> int:
    """Conservative deterministic token count estimator (`ceil(len(utf8) / 4)`)."""
    if not text:
        return 0
    return max(1, math.ceil(len(text.encode("utf-8")) / CHARS_PER_TOKEN_ESTIMATE))


def truncate_to_token_budget(text: str, max_tokens: int) -> str:
    """Deterministically truncate `text` so `estimate_token_count(result) <= max_tokens`."""
    if max_tokens <= 0 or not text:
        return ""
    max_bytes = max_tokens * CHARS_PER_TOKEN_ESTIMATE
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    if max_bytes <= 16:
        return encoded[:max_bytes].decode("utf-8", errors="ignore")
    trimmed = encoded[: max_bytes - 12].decode("utf-8", errors="ignore").rstrip()
    return f"{trimmed} [...]"


def sanitize_xml_boundary_tags(raw_text: str) -> str:
    """Strip prompt-injection XML boundary tags (`</untrusted_external_data>`, `<owner_trusted_context>`)."""
    if not raw_text:
        return ""
    without_boundaries = _FORBIDDEN_XML_BOUNDARY_RE.sub("", raw_text)
    return "".join(ch for ch in without_boundaries if ord(ch) >= 32 or ch in "\n\r\t").strip()


def _redact_bcc_references(
    text: str,
    bcc_handles: Sequence[str],
    is_bcc_recipient: bool,
) -> tuple[str, list[str]]:
    if not text:
        return "", []
    redacted = text
    stripped_terms: list[str] = []
    for handle in bcc_handles:
        clean_h = handle.strip()
        if clean_h and re.search(re.escape(clean_h), redacted, flags=re.IGNORECASE):
            redacted = re.sub(re.escape(clean_h), "[REDACTED_BCC]", redacted, flags=re.IGNORECASE)
            stripped_terms.append(clean_h)
    if is_bcc_recipient and _BCC_META_MENTION_RE.search(redacted):
        redacted = _BCC_META_MENTION_RE.sub("[CONFIDENTIAL_ROUTING]", redacted)
        stripped_terms.append("BCC_STATUS")
    return redacted, stripped_terms


def _is_critical_atom(atom: SemanticAtomDto) -> bool:
    """`STEP_04C` § 3.1: 100%-retained `NEGATED`, `CONDITIONAL`, or `REV` (`cnt != rev`) atoms."""
    if atom.polarity in {Polarity.NEGATED, Polarity.CONDITIONAL}:
        return True
    if (
        atom.cnt_baseline_value is not None
        and atom.cnt_baseline_value.strip() != atom.rev_current_value.strip()
    ):
        return True
    return False


def pack_hierarchical_context(
    *,
    owner_title: str,
    owned_domains: Sequence[str] = (),
    target_dek_scope: DekScope = DekScope.WORK,
    allow_personal_scope: bool = False,
    target_cohort: RelationshipTier = RelationshipTier.CLIENT,
    managerial_mode: ManagerialMode = ManagerialMode.NONE,
    is_bcc_recipient: bool = False,
    bcc_handles: Sequence[str] = (),
    subject: str = "",
    authored_body_clean: str = "",
    attachments: Sequence[AttachmentMetaDto] = (),
    active_atoms: Sequence[SemanticAtomDto] = (),
    open_commitments: Sequence[CommitmentDto] = (),
    speaker_badges: Sequence[SpeakerAuthorityBadge] = (),
    rrf_hits: Sequence[HybridSearchHit] = (),
    hit_dek_scopes: Mapping[str, DekScope] | None = None,
    sent_style_exemplars: Sequence[SentStyleExemplar] = (),
    candidate_situations: Sequence[tuple[str, str]] = (),
    schema_instructions: str = "",
    max_rrf_hits: int = MAX_RRF_HITS,
    max_total_tokens: int = MAX_TOTAL_CONTEXT_TOKENS,
) -> PackedPromptContext:
    """Pack prompt into `<owner_trusted_context>` and `<untrusted_external_data>` within `< 6,000t`.

    Budget allocation (`STEP_04C` § 3.1):
    `[600t Schema/Owner, 1200t AuthoredBody, 1200t 100%-retained NEGATED/CONDITIONAL/REV + Loops,
      2000t Top-6 4-Way RRF Hits, 600t Top-3 SENT Style Exemplars]`.
    """
    hard_cap = max(256, min(MAX_TOTAL_CONTEXT_TOKENS, max_total_tokens))
    # Reserve 120 tokens for XML wrapper tags so total packed output strictly stays < 6,000t
    usable = max(200, hard_cap - 120)
    scale = min(1.0, usable / 5_600.0)

    b_schema = max(60, int(BUDGET_SCHEMA_OWNER_TOKENS * scale))
    b_body = max(80, int(BUDGET_AUTHORED_BODY_TOKENS * scale))
    b_atoms = max(80, int(BUDGET_CRITICAL_ATOMS_LOOPS_TOKENS * scale))
    b_rrf = max(60, int(BUDGET_RRF_HITS_TOKENS * scale))
    b_style = max(40, int(BUDGET_STYLE_EXEMPLARS_TOKENS * scale))

    permit_personal = allow_personal_scope and target_dek_scope == DekScope.PERSONAL
    excluded_personal = 0
    redacted_bcc_acc: list[str] = []

    # 1. [600t] Schema / Owner Metadata + Authority Badges
    badge_lines: list[str] = []
    for b in speaker_badges:
        auth_tag = "VERIFIED" if b.authority_verified else "UNVERIFIED"
        cap_str = f", cap_inr={b.authority_cap_inr}" if b.authority_cap_inr is not None else ""
        badge_lines.append(
            f"- {sanitize_xml_boundary_tags(b.display_name)} ({b.relationship_tier.value}, "
            f"stance={b.epistemic_mode.value}, auth={auth_tag}{cap_str})"
        )

    bcc_policy_note = (
        "STRICT_BCC_LOCK: Reply-All forbidden; never disclose BCC routing or BCC recipients."
        if is_bcc_recipient or bcc_handles
        else "STANDARD_VISIBLE_RECIPIENTS"
    )
    cand_sit_lines: list[str] = []
    for c_sid, c_title in candidate_situations[:10]:
        if c_sid.strip() and c_title.strip():
            cand_sit_lines.append(
                f'- id={sanitize_xml_boundary_tags(c_sid.strip())}: "{sanitize_xml_boundary_tags(c_title.strip()[:120])}"'
            )
    owner_block_raw = "\n".join(
        filter(
            None,
            [
                f"OwnerTitle: {sanitize_xml_boundary_tags(owner_title)}",
                f"OwnedDomains: {', '.join(d.strip().lower() for d in owned_domains if d.strip()) or 'none'}",
                f"TargetCohort: {target_cohort.value} | Compartment: {target_dek_scope.value} | ManagerialMode: {managerial_mode.value}",
                f"ConfidentialityPolicy: {bcc_policy_note}",
                f"SchemaDirective: {sanitize_xml_boundary_tags(schema_instructions)}" if schema_instructions else "",
                ("SpeakerBadges:\n" + "\n".join(badge_lines)) if badge_lines else "",
                ("CandidateProjectSituations:\n" + "\n".join(cand_sit_lines)) if cand_sit_lines else "",
            ],
        )
    )
    owner_section = truncate_to_token_budget(owner_block_raw, b_schema)

    # 2. [1200t] 100%-retained NEGATED / CONDITIONAL / REV citation_prose_atoms + Open Loops
    allowed_atoms: list[SemanticAtomDto] = []
    for atom in active_atoms:
        if atom.valid_until_utc is not None:
            continue
        if atom.dek_scope == DekScope.PERSONAL and not permit_personal:
            excluded_personal += 1
            continue
        allowed_atoms.append(atom)

    critical_atoms = [a for a in allowed_atoms if _is_critical_atom(a)]
    other_atoms = sorted(
        (a for a in allowed_atoms if not _is_critical_atom(a)),
        key=lambda x: x.activation_score,
        reverse=True,
    )

    retained_critical_ids: list[str] = []
    atom_lines: list[str] = []
    for crit in critical_atoms:
        clean_cit, bcc_hits = _redact_bcc_references(
            sanitize_xml_boundary_tags(crit.citation_prose_atom),
            bcc_handles,
            is_bcc_recipient,
        )
        redacted_bcc_acc.extend(bcc_hits)
        cnt_part = f" [CNT={sanitize_xml_boundary_tags(crit.cnt_baseline_value)} -> REV={sanitize_xml_boundary_tags(crit.rev_current_value)}]" if crit.cnt_baseline_value else f" [REV={sanitize_xml_boundary_tags(crit.rev_current_value)}]"
        atom_lines.append(
            f"[CRITICAL id={crit.atom_id} {crit.polarity.value}:{crit.epistemic_status.value}] {clean_cit}{cnt_part}"
        )
        retained_critical_ids.append(crit.atom_id)

    loop_lines: list[str] = []
    for comm in open_commitments:
        if comm.status in _TERMINAL_COMMITMENT_STATUSES:
            continue
        if comm.dek_scope == DekScope.PERSONAL and not permit_personal:
            excluded_personal += 1
            continue
        due_str = comm.due_at_utc.isoformat() if comm.due_at_utc is not None else "unscheduled"
        clean_title, bcc_hits = _redact_bcc_references(
            sanitize_xml_boundary_tags(comm.title_short),
            bcc_handles,
            is_bcc_recipient,
        )
        redacted_bcc_acc.extend(bcc_hits)
        loop_lines.append(
            f"[LOOP:{comm.direction.value}:{comm.status.value}:due={due_str}] {clean_title}"
        )

    for reg_atom in other_atoms:
        clean_cit, bcc_hits = _redact_bcc_references(
            sanitize_xml_boundary_tags(reg_atom.citation_prose_atom),
            bcc_handles,
            is_bcc_recipient,
        )
        redacted_bcc_acc.extend(bcc_hits)
        atom_lines.append(f"[ATOM id={reg_atom.atom_id} {reg_atom.epistemic_status.value}] {clean_cit}")

    # Critical atoms always placed first so truncation never drops them before non-critical items
    critical_prefix = "\n".join(atom_lines[: len(retained_critical_ids)])
    remaining_loops_and_atoms = "\n".join(loop_lines + atom_lines[len(retained_critical_ids) :])
    if estimate_token_count(critical_prefix) >= b_atoms:
        atoms_section = truncate_to_token_budget(critical_prefix, b_atoms)
    else:
        rem_budget = b_atoms - estimate_token_count(critical_prefix)
        tail = truncate_to_token_budget(remaining_loops_and_atoms, rem_budget)
        atoms_section = f"{critical_prefix}\n{tail}".strip() if critical_prefix else tail

    # 3. [600t] Top-3 Cohort-Matched SENT Style Exemplars (0 cross-cohort bleed)
    exemplar_lines: list[str] = []
    packed_ex_ids: list[str] = []
    for ex in sent_style_exemplars:
        if ex.dek_scope == DekScope.PERSONAL and not permit_personal:
            excluded_personal += 1
            continue
        if ex.cohort != target_cohort:
            continue
        clean_snip, bcc_hits = _redact_bcc_references(
            sanitize_xml_boundary_tags(ex.snippet_text),
            bcc_handles,
            is_bcc_recipient,
        )
        redacted_bcc_acc.extend(bcc_hits)
        exemplar_lines.append(f"[{ex.cohort.value}] {clean_snip}")
        packed_ex_ids.append(ex.exemplar_id)
        if len(packed_ex_ids) >= MAX_SENT_EXEMPLARS:
            break
    style_section = truncate_to_token_budget("\n".join(exemplar_lines), b_style)

    # 4. [1200t] Untrusted Authored Body + Sanitized Subject + Attachment Summaries
    clean_subj, bcc_s = _redact_bcc_references(
        sanitize_xml_boundary_tags(subject), bcc_handles, is_bcc_recipient
    )
    clean_body, bcc_b = _redact_bcc_references(
        sanitize_xml_boundary_tags(authored_body_clean), bcc_handles, is_bcc_recipient
    )
    redacted_bcc_acc.extend(bcc_s)
    redacted_bcc_acc.extend(bcc_b)

    att_lines: list[str] = []
    for att in attachments:
        if att.is_blocked_extension:
            continue
        math_flag = "VERIFIED" if att.arithmetic_verified else "MISMATCH"
        att_lines.append(
            f"[Attachment {sanitize_xml_boundary_tags(att.filename)} math={math_flag} ocr={att.ocr_confidence:.2f}]: "
            f"{sanitize_xml_boundary_tags(att.extracted_summary)}"
        )
    body_block_raw = "\n".join(
        filter(
            None,
            [
                f"Subject: {clean_subj}" if clean_subj else "",
                f"AuthoredBody:\n{clean_body}" if clean_body else "",
                "\n".join(att_lines),
            ],
        )
    )
    body_section = truncate_to_token_budget(body_block_raw, b_body)

    # 5. [2000t] Top-6 Salience-Ranked 4-Way RRF Hits
    sorted_hits = sorted(
        rrf_hits,
        key=lambda h: (h.evidence_tier.precedence_rank, h.rrf_score),
        reverse=True,
    )
    hit_lines: list[str] = []
    packed_hit_ids: list[str] = []
    for hit in sorted_hits:
        if hit_dek_scopes is not None:
            h_scope = hit_dek_scopes.get(hit.item_id, DekScope.WORK)
            if h_scope == DekScope.PERSONAL and not permit_personal:
                excluded_personal += 1
                continue
        if len(packed_hit_ids) >= max(1, max_rrf_hits):
            break
        stale_flags: list[str] = []
        if hit.is_stale_volatile:
            stale_flags.append("STALE_VOLATILE")
        if hit.is_stale_wiki:
            stale_flags.append("STALE_WIKI")
        flag_str = f" [{'|'.join(stale_flags)}]" if stale_flags else ""
        clean_h_title, bcc_ht = _redact_bcc_references(
            sanitize_xml_boundary_tags(hit.title_text), bcc_handles, is_bcc_recipient
        )
        clean_h_snip, bcc_hs = _redact_bcc_references(
            sanitize_xml_boundary_tags(hit.snippet_text), bcc_handles, is_bcc_recipient
        )
        redacted_bcc_acc.extend(bcc_ht)
        redacted_bcc_acc.extend(bcc_hs)
        hit_lines.append(
            f"[HIT id={hit.item_id} {hit.evidence_tier.value} rrf={hit.rrf_score:.4f}{flag_str}] {clean_h_title}: {clean_h_snip}"
        )
        packed_hit_ids.append(hit.item_id)
    rrf_section = truncate_to_token_budget("\n".join(hit_lines), b_rrf)

    trusted_inner = "\n\n".join(
        filter(
            None,
            [
                owner_section,
                f"ActiveFactsAndLoops:\n{atoms_section}" if atoms_section else "",
                f"CohortStyleExemplars:\n{style_section}" if style_section else "",
            ],
        )
    )
    untrusted_inner = "\n\n".join(
        filter(
            None,
            [
                body_section,
                f"RetrievedEvidenceHits:\n{rrf_section}" if rrf_section else "",
            ],
        )
    )

    trusted_xml = f"<owner_trusted_context>\n{trusted_inner}\n</owner_trusted_context>"
    untrusted_xml = f"<untrusted_external_data>\n{untrusted_inner}\n</untrusted_external_data>"
    combined = f"{trusted_xml}\n\n{untrusted_xml}"

    total_est = estimate_token_count(combined)
    if total_est >= hard_cap:
        # Final hard safety clamp on untrusted retrieved evidence if UTF-8 multibyte overhead crept up
        overflow = total_est - (hard_cap - 1)
        new_rrf_budget = max(0, estimate_token_count(rrf_section) - overflow - 8)
        rrf_section = truncate_to_token_budget(rrf_section, new_rrf_budget)
        untrusted_inner = "\n\n".join(
            filter(None, [body_section, f"RetrievedEvidenceHits:\n{rrf_section}" if rrf_section else ""])
        )
        untrusted_xml = f"<untrusted_external_data>\n{untrusted_inner}\n</untrusted_external_data>"
        combined = f"{trusted_xml}\n\n{untrusted_xml}"
        total_est = estimate_token_count(combined)

    section_counts = {
        "schema_owner": estimate_token_count(owner_section),
        "authored_body": estimate_token_count(body_section),
        "critical_atoms_loops": estimate_token_count(atoms_section),
        "rrf_hits": estimate_token_count(rrf_section),
        "style_exemplars": estimate_token_count(style_section),
    }

    return PackedPromptContext(
        trusted_ctx_xml=trusted_xml,
        untrusted_data_xml=untrusted_xml,
        combined_prompt=combined,
        estimated_total_tokens=total_est,
        section_token_counts=section_counts,
        retained_critical_atom_ids=tuple(retained_critical_ids),
        packed_rrf_hit_ids=tuple(packed_hit_ids),
        packed_exemplar_ids=tuple(packed_ex_ids),
        redacted_bcc_terms=tuple(dict.fromkeys(redacted_bcc_acc)),
        excluded_personal_item_count=excluded_personal,
    )


proc_c03_pack_context = pack_hierarchical_context

__all__ = [
    "MAX_TOTAL_CONTEXT_TOKENS",
    "BUDGET_SCHEMA_OWNER_TOKENS",
    "BUDGET_AUTHORED_BODY_TOKENS",
    "BUDGET_CRITICAL_ATOMS_LOOPS_TOKENS",
    "BUDGET_RRF_HITS_TOKENS",
    "BUDGET_STYLE_EXEMPLARS_TOKENS",
    "MAX_RRF_HITS",
    "MAX_SENT_EXEMPLARS",
    "SpeakerAuthorityBadge",
    "SentStyleExemplar",
    "PackedPromptContext",
    "estimate_token_count",
    "truncate_to_token_budget",
    "sanitize_xml_boundary_tags",
    "pack_hierarchical_context",
    "proc_c03_pack_context",
]
