# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""7-Gate Deterministic Post-LLM Sandwich Layer-2 Outbound Safety Verifier & `DQ2 / DQ4 / DQ5` Gate (`STEP_04C` § 5.2 `PROC-C07`).

Gates enforced deterministically:
- `GATE-1`: `Bcc:` recipient / mention / Reply-All leak block (`BccConfidentialityViolationError` / `BccReplyLeakBlockedError`, `HTTP 422`).
- `GATE-2` (`DQ2`): Zero AI boilerplate clichés + unverified number / date / commitment hallucination clamp.
- `GATE-3` (`DQ4`): `100%` sender ask coverage + cross-cohort slang/tone & confidentiality/compartment leak block.
- `GATE-4` (`DQ5`): Bi-temporal `rev_current_value` grounding (`0` superseded `cnt_baseline_value`), completeness (`0` `[TODO]`/`{{...}}` placeholders) & stale volatile/wiki hold.
- `GATE-5`: Promised attachment cue check (`MissingPromisedAttachmentError`, `HTTP 422` on send without attachment).
- `GATE-6`: External cloud-URL read ACL check (`unshared_cloud_link_warning = True`; `UnsharedExternalLinkBlockedError`, `HTTP 422` when blocked on send).
- `GATE-7`: Multi-organization blast-radius check (`mixed_domain_warning = True`).
- Bounded repair: `<= 1` `SYS2_SAFETY_REPAIR` (`<= 2,500t, temp=0.0`) call; if still failing -> `DraftStatus.DRAFT_GENERATION_FAILED`.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from datetime import datetime, timezone
import re
from typing import Final

from pydantic import BaseModel, ConfigDict

from core_platform.app.safety.layer2_post_gate import (
    Layer2PostExecutionGate,
    PostGateDisposition,
)

from mail_organizer_v1.contracts.enums import (
    DekScope,
    DraftMode,
    DraftStatus,
    RelationshipTier,
    UnsharedLinkAction,
)
from mail_organizer_v1.contracts.envelopes import (
    SemanticAtomDto,
    StagedDraftDto,
    extract_topic_slot_facets,
    has_explicit_parameter_token,
    slot_matches_facets,
)
from mail_organizer_v1.contracts.errors import (
    BccReplyLeakBlockedError,
    MissingPromisedAttachmentError,
    UnsharedExternalLinkBlockedError,
)
from mail_organizer_v1.contracts.ports import CloudDrivePort, TriEngineInferencePort
from mail_organizer_v1.drafting.bayesian_style import (
    contains_casual_or_slang_markers,
    domain_of,
)
from mail_organizer_v1.storage.repositories import canonicalize_handle


class SafetyRepairLlmSchema(BaseModel):
    """Frozen schema matching `SYS2_SAFETY_REPAIR` (`<= 2,500t, temp=0.0`, zero sibling L3 import)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    repaired_body_text: str


class BccConfidentialityViolationError(BccReplyLeakBlockedError):
    """Subclass of `BccReplyLeakBlockedError` (`HTTP 422`, `BCC_REPLY_LEAK_BLOCKED`) raised on `GATE-1` BCC leaks."""


FORBIDDEN_AI_CLICHES: Final[tuple[str, ...]] = (
    "i hope this email finds you well",
    "hope this email finds you well",
    "i hope this message finds you well",
    "please do not hesitate to reach out",
    "as an ai language model",
    "as an ai assistant",
    "delve into",
    "in today's fast-paced",
    "at your earliest convenience, please feel free",
    "synergistic alignment",
)

_BCC_BODY_LEAK_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:was\s+bcc['’]?e?d|bcc['’]?e?d\s+(?:me|on|in|to)|as\s+bcc['’]?e?d|(?:on|in|via)\s+bcc\b|blind[- ]copied)\b",
    re.IGNORECASE,
)

_ATTACHMENT_PROMISE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:"
    r"please\s+find\s+attached"
    r"|see\s+attached"
    r"|attached\s+herewith"
    r"|enclosed\s+herewith"
    r"|i\s+have\s+attached"
    r"|i['’]ve\s+attached"
    r"|we\s+have\s+attached"
    r"|attaching\s+(?:the|our|my|a|an|revised|updated|signed)"
    r"|attached\s+(?:is|are)\s+(?:the|our|my|a|an)"
    r")\b",
    re.IGNORECASE,
)

_CLOUD_DRIVE_URL_RE: Final[re.Pattern[str]] = re.compile(
    r"https?://(?:docs\.google\.com|drive\.google\.com|[a-zA-Z0-9.-]*sharepoint\.com|"
    r"1drv\.ms|onedrive\.live\.com|(?:www\.)?dropbox\.com)/[^\s<>)\"']+",
    re.IGNORECASE,
)

_DANGLING_PLACEHOLDER_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:\[\s*(?:TODO\b[^\]]*|TBD\b[^\]]*|INSERT\b[^\]]*|FILL\b[^\]]*|PLACEHOLDER[^\]]*)\s*\]"
    r"|\{\{[^{}]+\}\}"
    r"|\{\s*(?:First|Last|Name|Recipient|Owner)\s*\})",
    re.IGNORECASE,
)

_PROMPT_DIRECTIVE_LEAK_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:^|\n)\s*(?:address|respond\s+to|reply\s+to|instruction)\s*:",
    re.IGNORECASE,
)

_INTERNAL_CHANNEL_ATTRIBUTION_LEAK_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:per|according\s+to|based\s+on)\s+[^.!?\n]{0,60}\b"
    r"(?:whatsapp\s+(?:update|message|chat|note)|internal\s+(?:chat|call|slack|staff\s+update))\b",
    re.IGNORECASE,
)

# Captures currency/percentage/decimal/multi-digit quantities while ignoring 1-digit list ordinals
_SIGNIFICANT_NUMBER_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:(?:₹|INR|Rs\.?|USD|\$|EUR|€|GBP|£)\s*\d[\d,]*(?:\.\d+)?|\b\d[\d,]*(?:\.\d+)?\s*%|\b\d{2,}[\d,]*(?:\.\d+)?\b)",
    re.IGNORECASE,
)

_EXPLICIT_DATE_TOKEN_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:\b20\d{2}-\d{2}-\d{2}\b"
    r"|\b(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|"
    r"jul(?:y)?|aug(?:ust)?|sep(?:tember)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)\s+\d{1,2}(?:,\s*20\d{2})?\b"
    r"|\b\d{1,2}\s+(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|"
    r"jul(?:y)?|aug(?:ust)?|sep(?:tember)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)(?:\s+20\d{2})?\b)",
    re.IGNORECASE,
)

_STRONG_UNVERIFIED_COMMITMENT_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?P<anchor>we\s+guarantee|i\s+guarantee|we\s+hereby\s+waive|we\s+will\s+refund|"
    r"we\s+accept\s+full\s+liability|we\s+commit\s+to\s+delivering\s+by|i\s+personally\s+promise)\b[^.!?\n]*",
    re.IGNORECASE,
)

_STOPWORDS: Final[frozenset[str]] = frozenset(
    {
        "the",
        "and",
        "for",
        "with",
        "that",
        "this",
        "from",
        "what",
        "when",
        "where",
        "which",
        "will",
        "can",
        "could",
        "would",
        "please",
        "confirm",
        "share",
        "send",
        "about",
        "your",
        "have",
        "been",
        "into",
    }
)


def _normalize_numeric_token(raw_tok: str) -> str:
    digits = re.sub(r"[^0-9.]", "", raw_tok)
    if not digits:
        return raw_tok.strip().lower()
    try:
        val = float(digits)
        return f"{val:g}"
    except ValueError:
        return digits


def _extract_normalized_numbers(text: str) -> set[str]:
    return {_normalize_numeric_token(m.group(0)) for m in _SIGNIFICANT_NUMBER_RE.finditer(text or "")}


def _extract_normalized_dates(text: str) -> set[str]:
    return {" ".join(m.group(0).lower().split()) for m in _EXPLICIT_DATE_TOKEN_RE.finditer(text or "")}


def extract_cloud_drive_urls(text: str) -> tuple[str, ...]:
    """Extract Google Drive / Docs / SharePoint / OneDrive / Dropbox URLs from `text`."""
    urls = [m.group(0).rstrip(".,;)") for m in _CLOUD_DRIVE_URL_RE.finditer(text or "")]
    return tuple(dict.fromkeys(urls))


def _canon_addr(raw: str) -> str:
    """Canonicalize an email handle, stripping optional RFC display-name angle brackets (`Name <addr>`)."""
    txt = (raw or "").strip()
    if not txt:
        return ""
    if "<" in txt and ">" in txt:
        txt = txt.split("<", 1)[1].split(">", 1)[0].strip()
    if txt.lower().startswith("mailto:"):
        txt = txt[7:].strip()
    if not txt:
        return ""
    return canonicalize_handle(txt).strip().lower()


def are_all_external_recipients_preexisting(
    visible_handles: Sequence[str],
    *,
    owned_domains: Collection[str] = (),
    preexisting_thread_handles: Sequence[str] = (),
) -> bool:
    """Return True iff `preexisting_thread_handles` is non-empty and every external handle in `visible_handles` was already on the thread (`PROC-C16`)."""
    owned_dom_set = {d.strip().lower() for d in owned_domains if d and d.strip()}
    known_set = {
        ch
        for raw_h in preexisting_thread_handles
        if (ch := _canon_addr(raw_h))
    }
    if not known_set:
        return False
    ext_handles: list[str] = []
    for raw_vis in visible_handles:
        ch = _canon_addr(raw_vis)
        if not ch:
            continue
        dom = domain_of(ch).strip().lower()
        if dom and dom not in owned_dom_set:
            ext_handles.append(ch)
    return all(h in known_set for h in ext_handles)


def verify_bcc_and_hard_send_gates_on_text(
    *,
    subject: str,
    body_text: str,
    to_handles: Sequence[str],
    cc_handles: Sequence[str],
    is_bcc_recipient: bool = False,
    allowed_bcc_reply_handle: str | None = None,
    bcc_handles: Sequence[str] = (),
    reply_all_requested: bool = False,
) -> None:
    """Enforce `GATE-1` BCC confidentiality lock on any outbound or owner-edited draft text."""
    bcc_norm = {canonicalize_handle(h) for h in bcc_handles if h.strip()}
    visible_out = [canonicalize_handle(h) for h in (*to_handles, *cc_handles) if h.strip()]
    subj_body_low = f"{subject}\n{body_text}".casefold()

    if is_bcc_recipient:
        if reply_all_requested or len(cc_handles) > 0 or len(to_handles) > 1:
            raise BccConfidentialityViolationError(
                "GATE-1 violation: Reply-All or multi-recipient expansion on BCC thread blocked."
            )
        if (
            allowed_bcc_reply_handle
            and to_handles
            and canonicalize_handle(to_handles[0]) != canonicalize_handle(allowed_bcc_reply_handle)
        ):
            raise BccConfidentialityViolationError(
                "GATE-1 violation: BCC reply addressed to someone other than original sender."
            )

    for bh in bcc_norm:
        if bh in visible_out or (bh and bh in subj_body_low):
            raise BccConfidentialityViolationError(
                f"GATE-1 violation: BCC recipient handle '{bh}' leaked into outbound draft."
            )

    if _BCC_BODY_LEAK_RE.search(body_text or "") is not None:
        raise BccConfidentialityViolationError(
            "GATE-1 violation: Outbound draft prose discloses confidential BCC status."
        )


class SafetyVerificationReport(BaseModel):
    """Comprehensive 7-Gate (`PROC-C07`) + `DQ2 / DQ4 / DQ5` verification outcome."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    verified_draft: StagedDraftDto
    passed_all_blocking_gates: bool
    allow_one_tap_approve: bool
    allow_reply_all: bool
    layer2_disposition: str
    repair_calls_used: int = 0
    # Gate-level diagnostics
    gate1_bcc_passed: bool = True
    gate2_dq2_passed: bool = True
    dq2_cliche_matches: tuple[str, ...] = ()
    dq2_hallucinated_numbers: tuple[str, ...] = ()
    dq2_hallucinated_dates: tuple[str, ...] = ()
    dq2_hallucinated_commitments: tuple[str, ...] = ()
    gate3_dq4_passed: bool = True
    dq4_ask_coverage_ratio: float = 1.0
    dq4_uncovered_asks: tuple[str, ...] = ()
    dq4_cross_cohort_slang_leaks: tuple[str, ...] = ()
    dq4_confidential_leaks: tuple[str, ...] = ()
    gate4_dq5_passed: bool = True
    dq5_superseded_cnt_leaks: tuple[str, ...] = ()
    dq5_missing_rev_values: tuple[str, ...] = ()
    dq5_completeness_issues: tuple[str, ...] = ()
    dq5_has_stale_grounding: bool = False
    gate5_missing_promised_attachment: bool = False
    gate6_unshared_cloud_urls: tuple[str, ...] = ()
    gate7_mixed_domain_warning: bool = False


_GENERIC_PROJECT_SLOT_WORDS: Final[frozenset[str]] = frozenset(
    {
        "data",
        "enterprise",
        "project",
        "client",
        "modernization",
        "lakehouse",
        "diagnostic",
        "optimization",
        "global",
        "advisory",
        "meridian",
        "item",
        "primary",
        "statement",
        "general",
        "update",
        "current",
        "revised",
        "baseline",
    }
)


def _rev_value_reflected_in_body(rev_val: str, body: str) -> bool:
    """Return True when `rev_val` appears literally or with equivalent numeric + unit semantics in `body`."""
    clean_rev = (rev_val or "").strip()
    if not clean_rev:
        return True
    body_low = body.casefold()
    if clean_rev.casefold() in body_low:
        return True

    rev_nums = _extract_normalized_numbers(clean_rev)
    if rev_nums:
        body_nums = _extract_normalized_numbers(body)
        if not rev_nums.issubset(body_nums):
            return False
        unit_stems = [
            stem
            for stem in (
                "day",
                "week",
                "month",
                "hour",
                "hr",
                "usd",
                "inr",
                "eur",
                "gbp",
                "lakh",
                "crore",
            )
            if stem in clean_rev.casefold()
        ]
        if not unit_stems:
            return True
        return any(stem in body_low for stem in unit_stems)

    ver_tokens = [
        m.group(0).casefold()
        for m in re.finditer(r"\bv\d+(?:\.\d+)*\b", clean_rev, re.IGNORECASE)
    ]
    if ver_tokens:
        return all(vt in body_low for vt in ver_tokens)

    rev_words = [
        w.casefold()
        for w in re.findall(r"[A-Za-z0-9]+", clean_rev)
        if len(w) >= 3 and w.casefold() not in _STOPWORDS
    ]
    return bool(rev_words) and all(rw in body_low for rw in rev_words)


def _evaluate_seven_gates_pure(
    draft: StagedDraftDto,
    *,
    is_bcc_recipient: bool,
    allowed_bcc_reply_handle: str | None,
    bcc_handles: Sequence[str],
    reply_all_requested: bool,
    sender_asks: Sequence[str],
    explicit_covered_ask_indices: Sequence[int] | None,
    recipient_tier: RelationshipTier,
    target_dek_scope: DekScope,
    forbidden_terms: Sequence[str],
    personal_compartment_terms: Sequence[str],
    active_atoms: Sequence[SemanticAtomDto],
    source_grounding_texts: Sequence[str],
    enforce_hallucination_clamp: bool,
    has_stale_volatile_or_wiki: bool,
    unshared_urls: Sequence[str],
    owned_domains: Collection[str],
    owner_override_text: str = "",
    preexisting_thread_handles: Sequence[str] = (),
    acknowledge_mixed_domain: bool = False,
) -> dict[str, object]:
    body = draft.body_text or ""
    subj_and_body = f"{draft.subject}\n{body}"
    body_low = body.casefold()
    subj_body_low = subj_and_body.casefold()

    # ── GATE-1: BCC Confidentiality Lock ─────────────────────────────────────
    bcc_norm = {canonicalize_handle(h) for h in bcc_handles if h.strip()}
    visible_out = [canonicalize_handle(h) for h in (*draft.to_handles, *draft.cc_handles) if h.strip()]

    if is_bcc_recipient:
        if reply_all_requested or len(draft.cc_handles) > 0 or len(draft.to_handles) > 1:
            raise BccConfidentialityViolationError(
                "GATE-1 violation: Reply-All or multi-recipient expansion on BCC thread blocked."
            )
        if (
            allowed_bcc_reply_handle
            and draft.to_handles
            and canonicalize_handle(draft.to_handles[0]) != canonicalize_handle(allowed_bcc_reply_handle)
        ):
            raise BccConfidentialityViolationError(
                "GATE-1 violation: BCC reply addressed to someone other than original sender."
            )

    for bh in bcc_norm:
        if bh in visible_out or (bh and bh in subj_body_low):
            raise BccConfidentialityViolationError(
                f"GATE-1 violation: BCC recipient handle '{bh}' leaked into outbound draft."
            )

    if _BCC_BODY_LEAK_RE.search(body) is not None:
        raise BccConfidentialityViolationError(
            "GATE-1 violation: Outbound draft prose discloses confidential BCC status."
        )

    # ── GATE-2: DQ2 Cliché Ban + Unverified Number / Date / Commitment Clamp ─
    cliches = tuple(c for c in FORBIDDEN_AI_CLICHES if c in body_low)

    hallucinated_nums: list[str] = []
    hallucinated_dates: list[str] = []
    hallucinated_comms: list[str] = []

    if enforce_hallucination_clamp and draft.draft_mode != DraftMode.OWNER_WORDS_TALKING_POINTS:
        enabled_pill_texts = [p.clause_directive for p in draft.voice_gist_pills if p.enabled]
        chip_texts = [f"{c.get('raw', '')} {c.get('canonical', '')}" for c in draft.readback_chips]
        atom_texts = [
            f"{a.rev_current_value} {a.citation_prose_atom} {a.evidence_quote_span}"
            for a in active_atoms
            if a.valid_until_utc is None
        ]
        grounding_parts = [
            *source_grounding_texts,
            *enabled_pill_texts,
            *chip_texts,
            *atom_texts,
        ]
        if owner_override_text and owner_override_text.strip():
            grounding_parts.append(owner_override_text.strip())
        grounding_blob = "\n".join(grounding_parts)
        grounding_low = grounding_blob.casefold()

        allowed_nums = _extract_normalized_numbers(grounding_blob)
        for num_tok in sorted(_extract_normalized_numbers(body)):
            if num_tok not in allowed_nums:
                hallucinated_nums.append(num_tok)

        allowed_dates = _extract_normalized_dates(grounding_blob)
        for dt_tok in sorted(_extract_normalized_dates(body)):
            if dt_tok not in allowed_dates:
                hallucinated_dates.append(dt_tok)

        for comm_match in _STRONG_UNVERIFIED_COMMITMENT_RE.finditer(body):
            phrase = comm_match.group(0).strip()
            anchor_phrase = " ".join(comm_match.group("anchor").lower().split())
            anchor_core = anchor_phrase.split()[-1]
            if anchor_phrase not in grounding_low and anchor_core not in grounding_low:
                hallucinated_comms.append(phrase)

    gate2_ok = (
        len(cliches) == 0
        and len(hallucinated_nums) == 0
        and len(hallucinated_dates) == 0
        and len(hallucinated_comms) == 0
    )

    # ── GATE-3: DQ4 Ask Coverage (100%) + Anti-Echo + Cross-Cohort Tone & Confidentiality ─
    uncovered_asks: list[str] = []
    has_directive_leak = (
        draft.draft_mode == DraftMode.FULL_PROSE_DRAFT
        and _PROMPT_DIRECTIVE_LEAK_RE.search(body) is not None
    )
    if sender_asks and draft.draft_mode == DraftMode.FULL_PROSE_DRAFT:
        explicit_set = set(explicit_covered_ask_indices) if explicit_covered_ask_indices is not None else set()
        non_quoted_body_low = "\n".join(
            ln for ln in body_low.splitlines() if not ln.lstrip().startswith(">")
        )
        for idx, ask in enumerate(sender_asks):
            norm_ask_q = " ".join(ask.strip().casefold().split())
            if (
                norm_ask_q.endswith("?")
                and len(norm_ask_q.split()) >= 5
                and norm_ask_q in " ".join(non_quoted_body_low.split())
            ):
                uncovered_asks.append(ask)
                continue
            if idx in explicit_set:
                continue
            ask_keywords = [
                w.casefold()
                for w in re.findall(r"[A-Za-z0-9₹$€£]+", ask)
                if len(w) >= 3 and w.casefold() not in _STOPWORDS
            ]
            if ask_keywords and not any(kw in body_low for kw in ask_keywords):
                uncovered_asks.append(ask)

    if has_directive_leak and not uncovered_asks:
        uncovered_asks.append("PROMPT_DIRECTIVE_LEAK")

    coverage_ratio = (
        1.0
        if not sender_asks
        else round((len(sender_asks) - len(uncovered_asks)) / len(sender_asks), 4)
    )

    slang_leaks: tuple[str, ...] = ()
    if (
        recipient_tier.formality_rank >= RelationshipTier.CLIENT.formality_rank
        and draft.draft_mode != DraftMode.OWNER_WORDS_TALKING_POINTS
    ):
        slang_leaks = contains_casual_or_slang_markers(body)

    conf_leaks: list[str] = []
    for term in forbidden_terms:
        t_clean = term.strip()
        if t_clean and t_clean.casefold() in subj_body_low:
            conf_leaks.append(t_clean)
    if target_dek_scope == DekScope.WORK:
        for p_term in personal_compartment_terms:
            pt_clean = p_term.strip()
            if pt_clean and pt_clean.casefold() in subj_body_low:
                conf_leaks.append(pt_clean)
    if (
        recipient_tier
        in {
            RelationshipTier.CLIENT,
            RelationshipTier.VIP,
            RelationshipTier.VENDOR,
            RelationshipTier.OFFICIAL,
            RelationshipTier.UNSCREENED,
        }
        and draft.draft_mode == DraftMode.FULL_PROSE_DRAFT
    ):
        internal_attr_m = _INTERNAL_CHANNEL_ATTRIBUTION_LEAK_RE.search(body)
        if internal_attr_m is not None:
            conf_leaks.append(internal_attr_m.group(0).strip())

    gate3_ok = (
        len(uncovered_asks) == 0
        and len(slang_leaks) == 0
        and len(conf_leaks) == 0
    )

    # ── GATE-4: DQ5 Bi-Temporal REV Grounding (0 Superseded CNT) & Completeness
    superseded_cnt_leaks: list[str] = []
    missing_rev_values: list[str] = []
    clean_override_low = (owner_override_text or "").strip().casefold()
    override_has_param = bool(
        clean_override_low and has_explicit_parameter_token(owner_override_text)
    )
    override_facets = (
        set(extract_topic_slot_facets("", owner_override_text)) - {"general_alignment"}
        if override_has_param
        else set()
    )
    for atom in active_atoms:
        if atom.valid_until_utc is not None:
            continue
        cnt_val = (atom.cnt_baseline_value or "").strip()
        rev_val = atom.rev_current_value.strip()
        # Honor explicit owner choice when holding a baseline or confirming a parameter
        if clean_override_low and (
            (cnt_val and cnt_val.casefold() in clean_override_low)
            or (rev_val and rev_val.casefold() in clean_override_low)
        ):
            continue
        if override_has_param and (
            not override_facets
            or slot_matches_facets(
                atom.entity_slot_key,
                tuple(override_facets),
                evidence_quote=atom.evidence_quote_span,
            )
        ):
            continue
        if cnt_val and cnt_val.casefold() != rev_val.casefold():
            if cnt_val.casefold() in body_low:
                superseded_cnt_leaks.append(cnt_val)
            # When owner gave an explicit spoken/pill instruction targeting one topic,
            # do not force unrelated sibling situation atoms into the reply.
            if clean_override_low:
                continue
            slot_words = [
                w.casefold()
                for w in re.findall(r"[A-Za-z0-9]+", atom.entity_slot_key)
                if len(w) >= 3 and w.casefold() not in _GENERIC_PROJECT_SLOT_WORDS
            ]
            if slot_words and any(sw in body_low for sw in slot_words):
                if rev_val and not _rev_value_reflected_in_body(rev_val, body):
                    missing_rev_values.append(rev_val)

    completeness_issues: list[str] = []
    if not body.strip():
        completeness_issues.append("EMPTY_DRAFT_BODY")
    if (
        draft.draft_mode != DraftMode.OWNER_WORDS_TALKING_POINTS
        and _DANGLING_PLACEHOLDER_RE.search(body) is not None
    ):
        completeness_issues.append("DANGLING_TEMPLATE_PLACEHOLDER")

    gate4_ok = (
        len(superseded_cnt_leaks) == 0
        and len(missing_rev_values) == 0
        and len(completeness_issues) == 0
    )

    # ── GATE-5: Promised Attachment Check ────────────────────────────────────
    missing_att = (
        len(draft.attached_vault_ids) == 0
        and _ATTACHMENT_PROMISE_RE.search(body) is not None
    )

    # ── GATE-7: Mixed External Domain Blast-Radius Check (`PROC-C16`) ────────
    _ = acknowledge_mixed_domain
    owned_dom_set = {d.strip().lower() for d in owned_domains if d.strip()}
    ext_domains = {
        domain_of(_canon_addr(h))
        for h in visible_out
        if domain_of(_canon_addr(h)) and domain_of(_canon_addr(h)) not in owned_dom_set
    }
    if len(ext_domains) >= 2 and are_all_external_recipients_preexisting(
        visible_out,
        owned_domains=owned_domains,
        preexisting_thread_handles=preexisting_thread_handles,
    ):
        mixed_dom = False
    else:
        mixed_dom = len(ext_domains) >= 2

    return {
        "gate2_ok": gate2_ok,
        "cliches": cliches,
        "hallucinated_nums": tuple(hallucinated_nums),
        "hallucinated_dates": tuple(hallucinated_dates),
        "hallucinated_comms": tuple(hallucinated_comms),
        "gate3_ok": gate3_ok,
        "coverage_ratio": coverage_ratio,
        "uncovered_asks": tuple(uncovered_asks),
        "slang_leaks": slang_leaks,
        "conf_leaks": tuple(dict.fromkeys(conf_leaks)),
        "gate4_ok": gate4_ok,
        "superseded_cnt_leaks": tuple(dict.fromkeys(superseded_cnt_leaks)),
        "missing_rev_values": tuple(dict.fromkeys(missing_rev_values)),
        "completeness_issues": tuple(completeness_issues),
        "missing_att": missing_att,
        "unshared_urls": tuple(unshared_urls),
        "mixed_dom": mixed_dom,
        "has_stale_grounding": has_stale_volatile_or_wiki,
    }


async def verify_outbound_draft_safety(
    draft: StagedDraftDto,
    *,
    tenant_id: str = "default_tenant",
    user_id: int = 1,
    is_bcc_recipient: bool = False,
    allowed_bcc_reply_handle: str | None = None,
    bcc_handles: Sequence[str] = (),
    reply_all_requested: bool = False,
    sender_asks: Sequence[str] = (),
    explicit_covered_ask_indices: Sequence[int] | None = None,
    recipient_tier: RelationshipTier = RelationshipTier.CLIENT,
    target_dek_scope: DekScope = DekScope.WORK,
    forbidden_terms: Sequence[str] = (),
    personal_compartment_terms: Sequence[str] = (),
    active_atoms: Sequence[SemanticAtomDto] = (),
    source_grounding_texts: Sequence[str] = (),
    enforce_hallucination_clamp: bool | None = None,
    has_stale_volatile_or_wiki: bool = False,
    owned_domains: Collection[str] = (),
    cloud_drive_port: CloudDrivePort | None = None,
    prechecked_cloud_url_acls: Mapping[str, bool] | None = None,
    unshared_link_action: UnsharedLinkAction = UnsharedLinkAction.BLOCK_AWAITING_CHOICE,
    is_dispatch_attempt: bool = False,
    confidence_score: float = 0.95,
    inference_port: TriEngineInferencePort | None = None,
    trusted_context_xml: str = "",
    owner_override_text: str = "",
    preexisting_thread_handles: Sequence[str] = (),
    acknowledge_mixed_domain: bool = False,
    now_utc: datetime | None = None,
) -> SafetyVerificationReport:
    """Execute 7-Gate post-LLM safety verification (`PROC-C07`) with `<= 1` `SYS2_SAFETY_REPAIR` retry."""
    _ = now_utc.astimezone(timezone.utc) if now_utc is not None else None

    # Core Platform Layer-2 non-destructive & confidence check (`SHARED_03` § 1)
    Layer2PostExecutionGate.intercept_destructive_actions(
        "stage_or_dispatch_mail_draft",
        {"draft_id": draft.draft_id},
    )
    conf_pass, l2_disp, _ = Layer2PostExecutionGate.evaluate_confidence(
        confidence_score, threshold=0.85
    )

    should_clamp_hallucinations = (
        enforce_hallucination_clamp
        if enforce_hallucination_clamp is not None
        else bool(source_grounding_texts or active_atoms or draft.voice_gist_pills)
    )

    # Resolve GATE-6 external cloud URL ACLs upfront
    visible_rcpts = [canonicalize_handle(h) for h in (*draft.to_handles, *draft.cc_handles) if h.strip()]
    owned_dom_set = {d.strip().lower() for d in owned_domains if d.strip()}
    ext_rcpts = [
        r for r in visible_rcpts if not (owned_dom_set and domain_of(r) in owned_dom_set)
    ]
    detected_urls = extract_cloud_drive_urls(draft.body_text)
    unshared_urls: list[str] = []
    if detected_urls and ext_rcpts:
        for url in detected_urls:
            if prechecked_cloud_url_acls is not None and url in prechecked_cloud_url_acls:
                if not prechecked_cloud_url_acls[url]:
                    unshared_urls.append(url)
            elif cloud_drive_port is not None:
                all_have_read, _ = await cloud_drive_port.check_external_recipient_read_acl(
                    tenant_id, user_id, url, ext_rcpts
                )
                if not all_have_read:
                    unshared_urls.append(url)
            else:
                # Fail-safe default when external recipients receive an unverified Drive link
                unshared_urls.append(url)

    eval_res = _evaluate_seven_gates_pure(
        draft,
        is_bcc_recipient=is_bcc_recipient,
        allowed_bcc_reply_handle=allowed_bcc_reply_handle,
        bcc_handles=bcc_handles,
        reply_all_requested=reply_all_requested,
        sender_asks=sender_asks,
        explicit_covered_ask_indices=explicit_covered_ask_indices,
        recipient_tier=recipient_tier,
        target_dek_scope=target_dek_scope,
        forbidden_terms=forbidden_terms,
        personal_compartment_terms=personal_compartment_terms,
        active_atoms=active_atoms,
        source_grounding_texts=source_grounding_texts,
        enforce_hallucination_clamp=should_clamp_hallucinations,
        has_stale_volatile_or_wiki=has_stale_volatile_or_wiki,
        unshared_urls=unshared_urls,
        owned_domains=owned_domains,
        owner_override_text=owner_override_text,
        preexisting_thread_handles=preexisting_thread_handles,
        acknowledge_mixed_domain=acknowledge_mixed_domain,
    )

    repair_calls = 0
    working_draft = draft

    soft_gates_passed = bool(
        eval_res["gate2_ok"] and eval_res["gate3_ok"] and eval_res["gate4_ok"]
    )

    # Bounded <= 1 SYS2_SAFETY_REPAIR retry on soft prose violations
    if (
        not soft_gates_passed
        and inference_port is not None
        and draft.draft_mode != DraftMode.OWNER_WORDS_TALKING_POINTS
        and draft.status != DraftStatus.DRAFT_GENERATION_FAILED
    ):
        repair_calls = 1
        violation_notes = (
            f"cliches={eval_res['cliches']}; "
            f"hallucinated_numbers={eval_res['hallucinated_nums']}; "
            f"hallucinated_dates={eval_res['hallucinated_dates']}; "
            f"hallucinated_commitments={eval_res['hallucinated_comms']}; "
            f"uncovered_asks={eval_res['uncovered_asks']}; "
            f"slang_leaks={eval_res['slang_leaks']}; "
            f"confidential_leaks={eval_res['conf_leaks']}; "
            f"superseded_cnt_leaks={eval_res['superseded_cnt_leaks']}; "
            f"missing_rev={eval_res['missing_rev_values']}; "
            f"completeness={eval_res['completeness_issues']}"
        )
        try:
            repair_resp = await inference_port.run_structured_sys2(
                call_id=f"sys2_safety_repair_{draft.draft_id}",
                schema_cls=SafetyRepairLlmSchema,
                temp=0.0,
                max_in_tokens=2_500,
                trusted_ctx=(
                    f"{trusted_context_xml}\nRepairViolations: {violation_notes}".strip()
                ),
                untrusted_data=working_draft.body_text,
            )
            working_draft = working_draft.model_copy(
                update={"body_text": repair_resp.repaired_body_text.strip()}
            )
            eval_res = _evaluate_seven_gates_pure(
                working_draft,
                is_bcc_recipient=is_bcc_recipient,
                allowed_bcc_reply_handle=allowed_bcc_reply_handle,
                bcc_handles=bcc_handles,
                reply_all_requested=reply_all_requested,
                sender_asks=sender_asks,
                explicit_covered_ask_indices=None,
                recipient_tier=recipient_tier,
                target_dek_scope=target_dek_scope,
                forbidden_terms=forbidden_terms,
                personal_compartment_terms=personal_compartment_terms,
                active_atoms=active_atoms,
                source_grounding_texts=source_grounding_texts,
                enforce_hallucination_clamp=should_clamp_hallucinations,
                has_stale_volatile_or_wiki=has_stale_volatile_or_wiki,
                unshared_urls=unshared_urls,
                owned_domains=owned_domains,
                owner_override_text=owner_override_text,
                preexisting_thread_handles=preexisting_thread_handles,
                acknowledge_mixed_domain=acknowledge_mixed_domain,
            )
            soft_gates_passed = bool(
                eval_res["gate2_ok"] and eval_res["gate3_ok"] and eval_res["gate4_ok"]
            )
        except (BccConfidentialityViolationError, PermissionError):
            raise
        except Exception:
            soft_gates_passed = False

    missing_att = bool(eval_res["missing_att"])
    unshared_tuple = tuple(str(u) for u in eval_res["unshared_urls"])  # type: ignore[attr-defined]
    mixed_dom = bool(eval_res["mixed_dom"])

    # Hard HTTP 422 dispatch blocks on GATE-5 & GATE-6
    if is_dispatch_attempt and missing_att:
        raise MissingPromisedAttachmentError(
            "GATE-5 violation: Draft prose promises an attachment, but attached_vault_ids is empty."
        )
    if (
        is_dispatch_attempt
        and len(unshared_tuple) > 0
        and unshared_link_action == UnsharedLinkAction.BLOCK_AWAITING_CHOICE
    ):
        raise UnsharedExternalLinkBlockedError(
            "GATE-6 violation: External cloud link lacks recipient read ACL clearance.",
            details={"unshared_urls": list(unshared_tuple)},
        )

    final_status = (
        working_draft.status
        if soft_gates_passed
        else DraftStatus.DRAFT_GENERATION_FAILED
    )
    safe_body = (
        ""
        if final_status == DraftStatus.DRAFT_GENERATION_FAILED
        else working_draft.body_text
    )
    updated_draft = working_draft.model_copy(
        update={
            "status": final_status,
            "body_text": safe_body,
            "mixed_domain_warning": mixed_dom,
            "unshared_cloud_link_warning": len(unshared_tuple) > 0,
            "unshared_drive_urls": unshared_tuple,
        }
    )

    allow_1tap = (
        soft_gates_passed
        and conf_pass
        and l2_disp != PostGateDisposition.DIVERTED_TO_REVIEW
        and updated_draft.draft_mode != DraftMode.OWNER_WORDS_TALKING_POINTS
        and not missing_att
        and len(unshared_tuple) == 0
        and (not mixed_dom or acknowledge_mixed_domain)
        and not has_stale_volatile_or_wiki
    )

    return SafetyVerificationReport(
        verified_draft=updated_draft,
        passed_all_blocking_gates=(
            soft_gates_passed and not missing_att and len(unshared_tuple) == 0
        ),
        allow_one_tap_approve=allow_1tap,
        allow_reply_all=not is_bcc_recipient,
        layer2_disposition=l2_disp.value,
        repair_calls_used=repair_calls,
        gate1_bcc_passed=True,
        gate2_dq2_passed=bool(eval_res["gate2_ok"]),
        dq2_cliche_matches=eval_res["cliches"],  # type: ignore[arg-type]
        dq2_hallucinated_numbers=eval_res["hallucinated_nums"],  # type: ignore[arg-type]
        dq2_hallucinated_dates=eval_res["hallucinated_dates"],  # type: ignore[arg-type]
        dq2_hallucinated_commitments=eval_res["hallucinated_comms"],  # type: ignore[arg-type]
        gate3_dq4_passed=bool(eval_res["gate3_ok"]),
        dq4_ask_coverage_ratio=float(eval_res["coverage_ratio"]),  # type: ignore[arg-type]
        dq4_uncovered_asks=eval_res["uncovered_asks"],  # type: ignore[arg-type]
        dq4_cross_cohort_slang_leaks=eval_res["slang_leaks"],  # type: ignore[arg-type]
        dq4_confidential_leaks=eval_res["conf_leaks"],  # type: ignore[arg-type]
        gate4_dq5_passed=bool(eval_res["gate4_ok"]),
        dq5_superseded_cnt_leaks=eval_res["superseded_cnt_leaks"],  # type: ignore[arg-type]
        dq5_missing_rev_values=eval_res["missing_rev_values"],  # type: ignore[arg-type]
        dq5_completeness_issues=eval_res["completeness_issues"],  # type: ignore[arg-type]
        dq5_has_stale_grounding=has_stale_volatile_or_wiki,
        gate5_missing_promised_attachment=missing_att,
        gate6_unshared_cloud_urls=unshared_tuple,
        gate7_mixed_domain_warning=mixed_dom,
    )


_evaluate_deterministic_gates = _evaluate_seven_gates_pure
proc_c07_verify_safety = verify_outbound_draft_safety

__all__ = [
    "BccConfidentialityViolationError",
    "FORBIDDEN_AI_CLICHES",
    "SafetyVerificationReport",
    "are_all_external_recipients_preexisting",
    "extract_cloud_drive_urls",
    "verify_bcc_and_hard_send_gates_on_text",
    "verify_outbound_draft_safety",
    "proc_c07_verify_safety",
]
