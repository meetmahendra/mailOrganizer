# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Omnichannel identity resolution, 3-signal quarantine & homonym ambiguity gate (`STEP_04A` §§ 5–6).

Implements:
- `PROC-N05`:
  - Step 0: `self_aliases` owner counterparty exclusion (`SELF_OWNER_SKIP`).
  - Step 1: `excluded_pair_hmacs` filter (`RECYCLED_SIM`, `SHARED_DESK_PHONE`, `HOMONYM`).
  - Step 2: Three-signal `(Name, Handle, Domain)` Jaro-Winkler evaluation:
    - `VERIFIED_EXACT` on exact handle + compatible name (`inbound_name == ""` or `sim >= 0.65`).
    - `HANDLE_COLLISION` (`HANDLE_COLLISION_CONFLICT`, `isolate_prior_org_ledger = True`) on exact
      handle with divergent display name (`sim < 0.65`), shared-inbox role swap, or SPF/DKIM spoof.
    - `PublicWebmailDomains` guard blocking `@gmail.com` / `@yahoo.com` auto-merging onto corporate
      profiles unless verified/textual continuity signals are present.
    - `QUARANTINED_JOB_MOVE` (`TEXTUAL_CONTINUITY_CANDIDATE`, `isolate_prior_org_ledger = True`)
      on cross-domain job moves (`sim >= 0.92`) or explicit textual continuity migrations.
    - Fallback to new `RelationshipTier.UNSCREENED` contact.
- `PROC-N06`:
  - Softmax posterior gate `P(c_i) proportional to exp(2.5*I_part + 1.5*exact_name + 0.4*ln(1+count_30d))`
    triggering `PENDING_CONTACT_DISAMBIGUATION` when `len(candidates) >= 2` and `max P(c_i) < 0.95`.

100% pure deterministic functions (zero I/O, zero SQL, zero network, zero LLM calls).
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
import hashlib
import hmac
import math
import re
from typing import Final, Literal
import unicodedata

from mail_organizer_v1.contracts import (
    AliasKind,
    AliasLinkStatus,
    CommitmentStatus,
    ExclusionReason,
    RelationshipTier,
    ThreadWorkflowState,
    is_public_webmail_domain,
)

SELF_OWNER_SKIP_CONTACT_ID: Final[str] = "SELF_OWNER_SKIP"
HANDLE_COLLISION_NAME_SIM_MIN: Final[float] = 0.65
JOB_MOVE_NAME_SIM_MIN: Final[float] = 0.92
HOMONYM_POSTERIOR_CONF_MIN: Final[float] = 0.95

ContinuityOutcomeTag = Literal[
    "SELF_OWNER_SKIP",
    "VERIFIED_EXACT_MATCH",
    "HANDLE_COLLISION_CONFLICT",
    "TEXTUAL_CONTINUITY_CANDIDATE",
    "PUBLIC_WEBMAIL_GUARD_BLOCKED",
    "PENDING_CONTACT_DISAMBIGUATION",
    "NEW_UNSCREENED_CONTACT",
]

_ANGLE_BRACKET_RE: Final[re.Pattern[str]] = re.compile(r"<([^<>]+)>")
_HONORIFIC_RE: Final[re.Pattern[str]] = re.compile(
    r"^\s*(?:mr|mrs|ms|miss|dr|prof|sir|madam|shri|smt|er)\.?\s+",
    re.IGNORECASE,
)
_PAREN_NOISE_RE: Final[re.Pattern[str]] = re.compile(r"[\(\[][^\)\]]*[\)\]]")
_CORP_SUFFIX_SET: Final[frozenset[str]] = frozenset(
    {"jr", "sr", "ii", "iii", "iv", "phd", "md", "esq", "inc", "llc", "ltd", "corp", "cpa"}
)
_SHARED_ROLE_LOCALPARTS: Final[frozenset[str]] = frozenset(
    {
        "accounts",
        "accounting",
        "admin",
        "ap",
        "ar",
        "billing",
        "careers",
        "compliance",
        "contact",
        "customercare",
        "desk",
        "enquiries",
        "finance",
        "frontdesk",
        "hello",
        "help",
        "helpdesk",
        "hr",
        "info",
        "inquiries",
        "invoices",
        "it",
        "legal",
        "noreply",
        "no-reply",
        "office",
        "operations",
        "ops",
        "orders",
        "payroll",
        "procurement",
        "reception",
        "sales",
        "security",
        "service",
        "support",
        "team",
        "vendor",
    }
)

_TEXTUAL_CONTINUITY_PHRASE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:"
    r"moved\s+(?:over\s+)?(?:from|to)|"
    r"switched\s+(?:companies|jobs|roles|over)|"
    r"left\s+[a-z0-9][a-z0-9.\-& ]{1,30}|"
    r"formerly\s+(?:at|with)|"
    r"used\s+to\s+(?:be|work)\s+(?:at|with)|"
    r"(?:my\s+)?new\s+(?:email|address|role|company|number|cell|mobile)|"
    r"reaching\s+out\s+from\s+my\s+(?:personal|new)|"
    r"writing\s+from\s+my\s+(?:personal|new)|"
    r"personal\s+(?:email|gmail|yahoo|outlook|inbox|number)|"
    r"joined\s+[a-z0-9][a-z0-9.\-& ]{1,30}"
    r")\b",
    re.IGNORECASE,
)


# ============================================================================
# Data Structures
# ============================================================================


@dataclass(frozen=True, slots=True)
class ContactCandidateProfile:
    """In-memory snapshot of a known vault contact for `PROC-N05` & `PROC-N06`."""

    contact_id: str
    display_name: str
    primary_email: str | None = None
    phone_e164: str | None = None
    additional_handles: tuple[str, ...] = ()
    org_domain: str | None = None
    org_name: str | None = None
    relationship_tier: RelationshipTier = RelationshipTier.CLIENT
    interaction_count_30d: int = 0


@dataclass(frozen=True, slots=True)
class IdentityResolutionDecision:
    """`PROC-N05` omnichannel identity & continuity state-machine decision."""

    link_status: AliasLinkStatus | None
    matched_contact_id: str | None
    isolate_prior_org_ledger: bool
    outcome_tag: ContinuityOutcomeTag = "NEW_UNSCREENED_CONTACT"
    canonical_handle: str = ""
    alias_kind: AliasKind = AliasKind.EMAIL
    inbound_domain: str | None = None
    name_similarity: float = 0.0
    conflicting_contact_id: str | None = None
    is_self_owner: bool = False
    is_textual_continuity_candidate: bool = False
    public_webmail_blocked: bool = False
    suggested_tier: RelationshipTier = RelationshipTier.UNSCREENED
    suggested_exclusion_reason: ExclusionReason | None = None
    ambiguous_candidate_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class HomonymCandidateInput:
    """Candidate contact entry for `PROC-N06` homonym disambiguation."""

    contact_id: str
    display_name: str
    is_thread_participant: bool = False
    interaction_count_30d: int = 0
    handles: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class HomonymDisambiguationResult:
    """`PROC-N06` softmax homonym disambiguation outcome (`STEP_04A` § 6)."""

    requires_disambiguation: bool
    selected_contact_id: str | None
    max_posterior: float
    posteriors: dict[str, float]
    candidate_contact_ids: tuple[str, ...]
    thread_workflow_state: ThreadWorkflowState | None
    commitment_status: CommitmentStatus | None


# ============================================================================
# Handle, Domain & Jaro-Winkler Name Normalization
# ============================================================================


def normalize_contact_handle(raw_handle: str) -> tuple[AliasKind, str, str | None]:
    """Normalize an email, E.164 phone, or CRM handle into `(AliasKind, canonical_handle, domain)`."""
    cleaned = (raw_handle or "").strip()
    angle_m = _ANGLE_BRACKET_RE.search(cleaned)
    if angle_m:
        cleaned = angle_m.group(1).strip()

    low = cleaned.lower()
    for prefix in ("mailto:", "whatsapp:", "tel:", "phone:"):
        if low.startswith(prefix):
            cleaned = cleaned[len(prefix) :].strip()
            low = cleaned.lower()

    if low.startswith("crm:"):
        return AliasKind.CRM_ID, cleaned[4:].strip(), None

    if "@" in cleaned:
        local_part, domain_part = cleaned.rsplit("@", 1)
        local_clean = local_part.strip().strip("\"'").lower()
        domain_clean = domain_part.strip().strip(">\"'").lower()
        return AliasKind.EMAIL, f"{local_clean}@{domain_clean}", (domain_clean or None)

    # Check phone number candidate
    digits_and_plus = re.sub(r"[\s\-\(\)\.]", "", cleaned)
    if digits_and_plus.startswith("00") and digits_and_plus[2:].isdigit():
        digits_and_plus = f"+{digits_and_plus[2:]}"
    if digits_and_plus.startswith("+") and digits_and_plus[1:].isdigit() and len(digits_and_plus) >= 8:
        return AliasKind.PHONE_E164, digits_and_plus, None
    if digits_and_plus.isdigit() and len(digits_and_plus) >= 10:
        return AliasKind.PHONE_E164, f"+{digits_and_plus}", None

    return AliasKind.CRM_ID, cleaned.lower(), None


def is_shared_role_email_handle(canonical_handle: str) -> bool:
    """Return True if `canonical_handle` is a shared role inbox (`info@`, `accounts@`, `support@`)."""
    if "@" not in canonical_handle:
        return False
    local_part = canonical_handle.split("@", 1)[0].lower()
    base_local = re.split(r"[+._\-]", local_part)[0]
    return local_part in _SHARED_ROLE_LOCALPARTS or base_local in _SHARED_ROLE_LOCALPARTS


def normalize_person_name(raw_name: str) -> str:
    """Canonicalize person display name (`Last, First` flip, honorific & accent removal)."""
    if not raw_name or not raw_name.strip():
        return ""
    unquoted = raw_name.strip().strip("\"'")
    # If display name is literally an email address, treat display name as empty
    if "@" in unquoted and " " not in unquoted:
        return ""
    no_parens = _PAREN_NOISE_RE.sub(" ", unquoted)
    # Fold accents to ASCII base letters
    decomposed = unicodedata.normalize("NFKD", no_parens)
    ascii_folded = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    no_honorific = _HONORIFIC_RE.sub("", ascii_folded.strip())

    # Flip "Last, First" -> "First Last" when comma separates two name parts (not ", PhD" / ", Inc")
    if no_honorific.count(",") == 1:
        left, right = [part.strip() for part in no_honorific.split(",", 1)]
        right_stripped = _HONORIFIC_RE.sub("", right).strip()
        right_clean = re.sub(r"[^a-zA-Z ]", "", right_stripped).strip().lower()
        left_clean = re.sub(r"[^a-zA-Z \-']", "", left).strip()
        if (
            left_clean
            and right_clean
            and right_clean not in _CORP_SUFFIX_SET
            and len(left_clean.split()) <= 2
            and len(right_clean.split()) <= 2
        ):
            no_honorific = f"{right_stripped} {left}"

    no_honorific = _HONORIFIC_RE.sub("", no_honorific.strip())

    alpha_tokens = re.findall(r"[a-zA-Z0-9]+", no_honorific.lower())
    filtered_tokens = [tok for tok in alpha_tokens if tok not in _CORP_SUFFIX_SET]
    return " ".join(filtered_tokens if filtered_tokens else alpha_tokens)


def jaro_similarity(s1: str, s2: str) -> float:
    """Exact deterministic Jaro string similarity in `[0.0, 1.0]`."""
    if s1 == s2:
        return 1.0
    len1, len2 = len(s1), len(s2)
    if len1 == 0 or len2 == 0:
        return 0.0

    match_distance = max(0, (max(len1, len2) // 2) - 1)
    s1_matches = [False] * len1
    s2_matches = [False] * len2

    matches = 0
    for i in range(len1):
        start = max(0, i - match_distance)
        end = min(i + match_distance + 1, len2)
        for j in range(start, end):
            if s2_matches[j] or s1[i] != s2[j]:
                continue
            s1_matches[i] = True
            s2_matches[j] = True
            matches += 1
            break

    if matches == 0:
        return 0.0

    transpositions = 0
    k = 0
    for i in range(len1):
        if not s1_matches[i]:
            continue
        while not s2_matches[k]:
            k += 1
        if s1[i] != s2[k]:
            transpositions += 1
        k += 1

    m_float = float(matches)
    return (
        (m_float / len1)
        + (m_float / len2)
        + ((m_float - (transpositions / 2.0)) / m_float)
    ) / 3.0


def jaro_winkler_similarity(s1: str, s2: str, *, prefix_weight: float = 0.1) -> float:
    """Exact deterministic Jaro-Winkler similarity (`sim_name` in `STEP_04A` § 5)."""
    n1 = normalize_person_name(s1)
    n2 = normalize_person_name(s2)
    if not n1 or not n2:
        return 0.0
    if n1 == n2:
        return 1.0
    j_sim = jaro_similarity(n1, n2)
    prefix_len = 0
    for c1, c2 in zip(n1[:4], n2[:4]):
        if c1 == c2:
            prefix_len += 1
        else:
            break
    return min(1.0, j_sim + prefix_len * prefix_weight * (1.0 - j_sim))


def compute_contact_pair_hmac(
    contact_id: str,
    raw_or_canonical_handle: str,
    *,
    k_hmac: bytes | None = None,
) -> str:
    """Compute canonical pair digest for `excluded_pair_hmacs` (`STEP_04A` § 5 Step 1)."""
    _, canon_handle, _ = normalize_contact_handle(raw_or_canonical_handle)
    payload = f"{contact_id.strip()}|{canon_handle}".encode("utf-8")
    if k_hmac is not None:
        return hmac.new(k_hmac, payload, hashlib.sha256).hexdigest()
    return hashlib.sha256(payload).hexdigest()


def _is_pair_excluded(
    contact_id: str,
    canonical_handle: str,
    excluded_set: frozenset[str],
    k_hmac: bytes | None,
) -> bool:
    if not excluded_set:
        return False
    raw_key = f"{contact_id.strip()}|{canonical_handle}"
    sha_key = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()
    if raw_key in excluded_set or sha_key in excluded_set:
        return True
    if k_hmac is not None:
        mac_key = hmac.new(k_hmac, raw_key.encode("utf-8"), hashlib.sha256).hexdigest()
        if mac_key in excluded_set:
            return True
    return False


def _contact_canonical_handles(contact: ContactCandidateProfile) -> frozenset[str]:
    handles: set[str] = set()
    if contact.primary_email:
        _, ch, _ = normalize_contact_handle(contact.primary_email)
        if ch:
            handles.add(ch)
    if contact.phone_e164:
        _, ch, _ = normalize_contact_handle(contact.phone_e164)
        if ch:
            handles.add(ch)
    for extra in contact.additional_handles:
        _, ch, _ = normalize_contact_handle(extra)
        if ch:
            handles.add(ch)
    return frozenset(handles)


def _contact_effective_org_domain(contact: ContactCandidateProfile) -> str | None:
    if contact.org_domain and contact.org_domain.strip():
        dom = contact.org_domain.strip().lower()
        return dom
    if contact.primary_email and "@" in contact.primary_email:
        _, _, email_dom = normalize_contact_handle(contact.primary_email)
        if email_dom and not is_public_webmail_domain(email_dom):
            return email_dom
    return None


def detect_textual_continuity_signals(
    body_text: str,
    *,
    prior_org_domain: str | None = None,
    prior_org_name: str | None = None,
    require_org_match: bool = False,
) -> bool:
    """Detect explicit job-move / personal-email / new-number textual continuity cues."""
    if not body_text or not body_text.strip():
        return False
    lowered = body_text.lower()
    has_phrase = bool(_TEXTUAL_CONTINUITY_PHRASE_RE.search(lowered))
    if not has_phrase:
        return False

    if prior_org_domain:
        dom_stem = prior_org_domain.lower().split(".", 1)[0]
        if prior_org_domain.lower() in lowered or (len(dom_stem) >= 3 and dom_stem in lowered):
            return True
    if prior_org_name and len(prior_org_name.strip()) >= 3 and prior_org_name.strip().lower() in lowered:
        return True

    if require_org_match:
        return False

    # Strong standalone continuity phrases ("reaching out from my personal gmail", "my new email is")
    return bool(
        re.search(
            r"\b(?:my\s+new\s+(?:email|number|role|company)|"
            r"(?:reaching\s+out|writing)\s+from\s+my\s+(?:personal|new)|"
            r"moved\s+(?:over\s+)?from)\b",
            lowered,
        )
    )


# ============================================================================
# `PROC-N05`: Omnichannel Identity Resolution & 3-Signal Quarantine
# ============================================================================


def resolve_contact_identity(
    inbound_handle: str,
    inbound_display_name: str = "",
    existing_contacts: Sequence[ContactCandidateProfile] = (),
    *,
    owner_self_aliases: Iterable[str] = (),
    excluded_pair_hmacs: Iterable[str] = (),
    inbound_body_text: str = "",
    verified_continuity_signal: bool = False,
    spf_dkim_status: str = "PASS",
    k_hmac: bytes | None = None,
) -> IdentityResolutionDecision:
    """Execute `PROC-N05`: `self_aliases` exclusion, `PublicWebmailDomains` guard & 3-signal quarantine."""
    alias_kind, canon_handle, inbound_dom = normalize_contact_handle(inbound_handle)

    # Step 0: `self_aliases` Counterparty Exclusion (`STEP_04A` § 5)
    norm_self_aliases = {
        normalize_contact_handle(sa)[1] for sa in owner_self_aliases if sa and sa.strip()
    }
    if canon_handle and canon_handle in norm_self_aliases:
        return IdentityResolutionDecision(
            link_status=AliasLinkStatus.VERIFIED_EXACT,
            matched_contact_id=SELF_OWNER_SKIP_CONTACT_ID,
            isolate_prior_org_ledger=False,
            outcome_tag="SELF_OWNER_SKIP",
            canonical_handle=canon_handle,
            alias_kind=alias_kind,
            inbound_domain=inbound_dom,
            name_similarity=1.0,
            is_self_owner=True,
            suggested_tier=RelationshipTier.STAFF,
        )

    excluded_set = frozenset(h.strip() for h in excluded_pair_hmacs if h and h.strip())
    norm_inbound_name = normalize_person_name(inbound_display_name)
    auth_failed = spf_dkim_status.strip().upper() in {"FAIL", "HARDFAIL", "SPOOF"}

    # Step 1: Filter out excluded pairs
    eligible_contacts = [
        c
        for c in existing_contacts
        if not _is_pair_excluded(c.contact_id, canon_handle, excluded_set, k_hmac)
    ]

    # Step 2A: Evaluate exact handle matches (`eq_handle == True`)
    exact_handle_matches = [
        c for c in eligible_contacts if canon_handle in _contact_canonical_handles(c)
    ]
    if exact_handle_matches:
        # Check if multiple distinct contacts somehow share the same handle
        best_c = exact_handle_matches[0]
        best_sim = (
            jaro_winkler_similarity(norm_inbound_name, best_c.display_name)
            if norm_inbound_name
            else 1.0
        )
        for cand in exact_handle_matches[1:]:
            cand_sim = (
                jaro_winkler_similarity(norm_inbound_name, cand.display_name)
                if norm_inbound_name
                else 1.0
            )
            if cand_sim > best_sim:
                best_c, best_sim = cand, cand_sim

        is_shared_inbox = is_shared_role_email_handle(canon_handle)

        # Spoofed SPF/DKIM or divergent person name on shared inbox / recycled phone -> HANDLE_COLLISION
        if auth_failed or (norm_inbound_name != "" and best_sim < HANDLE_COLLISION_NAME_SIM_MIN):
            excl_reason = (
                ExclusionReason.RECYCLED_SIM
                if alias_kind == AliasKind.PHONE_E164
                else ExclusionReason.SHARED_DESK_PHONE
            )
            return IdentityResolutionDecision(
                link_status=AliasLinkStatus.HANDLE_COLLISION,
                matched_contact_id=None,
                isolate_prior_org_ledger=True,
                outcome_tag="HANDLE_COLLISION_CONFLICT",
                canonical_handle=canon_handle,
                alias_kind=alias_kind,
                inbound_domain=inbound_dom,
                name_similarity=round(best_sim, 6),
                conflicting_contact_id=best_c.contact_id,
                suggested_tier=RelationshipTier.UNSCREENED,
                suggested_exclusion_reason=excl_reason,
            )

        # Shared inbox with empty display name when multiple contacts exist -> quarantine
        if is_shared_inbox and len(exact_handle_matches) >= 2 and norm_inbound_name == "":
            return IdentityResolutionDecision(
                link_status=AliasLinkStatus.HANDLE_COLLISION,
                matched_contact_id=None,
                isolate_prior_org_ledger=True,
                outcome_tag="HANDLE_COLLISION_CONFLICT",
                canonical_handle=canon_handle,
                alias_kind=alias_kind,
                inbound_domain=inbound_dom,
                name_similarity=0.0,
                conflicting_contact_id=best_c.contact_id,
                suggested_tier=RelationshipTier.UNSCREENED,
                suggested_exclusion_reason=ExclusionReason.SHARED_DESK_PHONE,
                ambiguous_candidate_ids=tuple(c.contact_id for c in exact_handle_matches),
            )

        return IdentityResolutionDecision(
            link_status=AliasLinkStatus.VERIFIED_EXACT,
            matched_contact_id=best_c.contact_id,
            isolate_prior_org_ledger=False,
            outcome_tag="VERIFIED_EXACT_MATCH",
            canonical_handle=canon_handle,
            alias_kind=alias_kind,
            inbound_domain=inbound_dom,
            name_similarity=round(best_sim, 6),
            suggested_tier=best_c.relationship_tier,
        )

    # Step 2B: `not eq_handle` — evaluate high-similarity name matches (`sim_name >= 0.92`)
    if norm_inbound_name:
        high_name_matches: list[tuple[ContactCandidateProfile, float]] = []
        for cand in eligible_contacts:
            sim = jaro_winkler_similarity(norm_inbound_name, cand.display_name)
            if sim >= JOB_MOVE_NAME_SIM_MIN:
                high_name_matches.append((cand, sim))

        high_name_matches.sort(key=lambda item: (-item[1], -item[0].interaction_count_30d, item[0].contact_id))

        # Homonym collision on an unrecognized handle when >= 2 contacts share the exact/near-exact name
        if len(high_name_matches) >= 2:
            # Check if textual continuity uniquely names one prior org
            unique_continuity = [
                (cand, sim)
                for cand, sim in high_name_matches
                if detect_textual_continuity_signals(
                    inbound_body_text,
                    prior_org_domain=_contact_effective_org_domain(cand),
                    prior_org_name=cand.org_name,
                    require_org_match=True,
                )
            ]
            if len(unique_continuity) == 1:
                high_name_matches = unique_continuity
            else:
                return IdentityResolutionDecision(
                    link_status=None,
                    matched_contact_id=None,
                    isolate_prior_org_ledger=True,
                    outcome_tag="PENDING_CONTACT_DISAMBIGUATION",
                    canonical_handle=canon_handle,
                    alias_kind=alias_kind,
                    inbound_domain=inbound_dom,
                    name_similarity=round(high_name_matches[0][1], 6),
                    suggested_tier=RelationshipTier.UNSCREENED,
                    suggested_exclusion_reason=ExclusionReason.HOMONYM,
                    ambiguous_candidate_ids=tuple(c.contact_id for c, _ in high_name_matches),
                )

        if len(high_name_matches) == 1:
            cand, sim = high_name_matches[0]
            c_org_dom = _contact_effective_org_domain(cand)
            has_text_cont = detect_textual_continuity_signals(
                inbound_body_text,
                prior_org_domain=c_org_dom,
                prior_org_name=cand.org_name,
            )
            inbound_is_public = bool(inbound_dom and is_public_webmail_domain(inbound_dom))

            # `PublicWebmailDomains` safety guard: NEVER auto-merge @gmail.com / @yahoo.com onto a
            # corporate contact unless verified continuity or explicit textual continuity exists.
            if inbound_is_public and c_org_dom is not None:
                if not verified_continuity_signal and not has_text_cont:
                    return IdentityResolutionDecision(
                        link_status=None,
                        matched_contact_id=None,
                        isolate_prior_org_ledger=True,
                        outcome_tag="PUBLIC_WEBMAIL_GUARD_BLOCKED",
                        canonical_handle=canon_handle,
                        alias_kind=alias_kind,
                        inbound_domain=inbound_dom,
                        name_similarity=round(sim, 6),
                        conflicting_contact_id=cand.contact_id,
                        public_webmail_blocked=True,
                        suggested_tier=RelationshipTier.UNSCREENED,
                        suggested_exclusion_reason=ExclusionReason.HOMONYM,
                    )
                return IdentityResolutionDecision(
                    link_status=AliasLinkStatus.QUARANTINED_JOB_MOVE,
                    matched_contact_id=cand.contact_id,
                    isolate_prior_org_ledger=True,
                    outcome_tag="TEXTUAL_CONTINUITY_CANDIDATE",
                    canonical_handle=canon_handle,
                    alias_kind=alias_kind,
                    inbound_domain=inbound_dom,
                    name_similarity=round(sim, 6),
                    conflicting_contact_id=cand.contact_id,
                    is_textual_continuity_candidate=True,
                    suggested_tier=cand.relationship_tier,
                )

            # Corporate domain migration (`c.org_domain is not None and inbound_domain != c.org_domain`)
            if c_org_dom is not None and inbound_dom != c_org_dom:
                # For E.164 phone (`inbound_dom is None`), require continuity signal or treat per STEP_04A § 5
                if inbound_dom is not None or has_text_cont or verified_continuity_signal:
                    return IdentityResolutionDecision(
                        link_status=AliasLinkStatus.QUARANTINED_JOB_MOVE,
                        matched_contact_id=cand.contact_id,
                        isolate_prior_org_ledger=True,
                        outcome_tag="TEXTUAL_CONTINUITY_CANDIDATE",
                        canonical_handle=canon_handle,
                        alias_kind=alias_kind,
                        inbound_domain=inbound_dom,
                        name_similarity=round(sim, 6),
                        conflicting_contact_id=cand.contact_id,
                        is_textual_continuity_candidate=True,
                        suggested_tier=cand.relationship_tier,
                    )

            # Textual continuity candidate even when prior contact had no corporate domain recorded
            if has_text_cont or verified_continuity_signal:
                return IdentityResolutionDecision(
                    link_status=AliasLinkStatus.QUARANTINED_JOB_MOVE,
                    matched_contact_id=cand.contact_id,
                    isolate_prior_org_ledger=True,
                    outcome_tag="TEXTUAL_CONTINUITY_CANDIDATE",
                    canonical_handle=canon_handle,
                    alias_kind=alias_kind,
                    inbound_domain=inbound_dom,
                    name_similarity=round(sim, 6),
                    conflicting_contact_id=cand.contact_id,
                    is_textual_continuity_candidate=True,
                    suggested_tier=cand.relationship_tier,
                )

    # Step 2 Fallback: New `UNSCREENED` contact (`STEP_04A` § 5)
    return IdentityResolutionDecision(
        link_status=None,
        matched_contact_id=None,
        isolate_prior_org_ledger=False,
        outcome_tag="NEW_UNSCREENED_CONTACT",
        canonical_handle=canon_handle,
        alias_kind=alias_kind,
        inbound_domain=inbound_dom,
        name_similarity=0.0,
        suggested_tier=RelationshipTier.UNSCREENED,
    )


# ============================================================================
# `PROC-N06`: Entity & Recipient Homonym Ambiguity Softmax Gate (`STEP_04A` § 6)
# ============================================================================


def find_matching_homonym_candidates(
    mentioned_name: str,
    directory: Sequence[ContactCandidateProfile],
    *,
    participant_contact_ids: Iterable[str] = (),
    participant_handles: Iterable[str] = (),
) -> list[HomonymCandidateInput]:
    """Filter `directory` for contacts matching `mentioned_name` (exact full name or given/surname token)."""
    norm_mention = normalize_person_name(mentioned_name)
    if not norm_mention:
        return []
    mention_tokens = norm_mention.split()
    part_ids = {cid.strip() for cid in participant_contact_ids if cid.strip()}
    part_handles = {
        normalize_contact_handle(h)[1] for h in participant_handles if h and h.strip()
    }

    matches: list[HomonymCandidateInput] = []
    for contact in directory:
        norm_c_name = normalize_person_name(contact.display_name)
        if not norm_c_name:
            continue
        c_tokens = norm_c_name.split()
        is_match = False
        if norm_mention == norm_c_name:
            is_match = True
        elif len(mention_tokens) == 1 and mention_tokens[0] in c_tokens:
            is_match = True
        elif jaro_winkler_similarity(norm_mention, norm_c_name) >= 0.90:
            is_match = True

        if not is_match:
            continue

        c_handles = tuple(sorted(_contact_canonical_handles(contact)))
        in_participants = contact.contact_id in part_ids or bool(set(c_handles) & part_handles)
        matches.append(
            HomonymCandidateInput(
                contact_id=contact.contact_id,
                display_name=contact.display_name,
                is_thread_participant=in_participants,
                interaction_count_30d=contact.interaction_count_30d,
                handles=c_handles,
            )
        )
    return matches


def evaluate_homonym_ambiguity_gate(
    mentioned_name: str,
    candidates: Sequence[HomonymCandidateInput | ContactCandidateProfile],
    *,
    participant_contact_ids: Iterable[str] = (),
    participant_handles: Iterable[str] = (),
) -> HomonymDisambiguationResult:
    """Execute `PROC-N06` (`STEP_04A` § 6): Softmax posterior homonym disambiguation gate.

    `P(c_i) proportional to exp(2.5 * I(c_i in participants) + 1.5 * exact_name(c_i) + 0.4 * ln(1 + count_30d(c_i)))`
    When `len(candidates) >= 2` and `max_i P(c_i) < 0.95`, sets `PENDING_CONTACT_DISAMBIGUATION`.
    """
    if not candidates:
        return HomonymDisambiguationResult(
            requires_disambiguation=False,
            selected_contact_id=None,
            max_posterior=0.0,
            posteriors={},
            candidate_contact_ids=(),
            thread_workflow_state=None,
            commitment_status=None,
        )

    part_ids = {cid.strip() for cid in participant_contact_ids if cid.strip()}
    part_handles = {
        normalize_contact_handle(h)[1] for h in participant_handles if h and h.strip()
    }
    norm_mention = normalize_person_name(mentioned_name)

    coerced: list[HomonymCandidateInput] = []
    for item in candidates:
        if isinstance(item, HomonymCandidateInput):
            in_part = (
                item.is_thread_participant
                or item.contact_id in part_ids
                or bool(set(item.handles) & part_handles)
            )
            coerced.append(
                HomonymCandidateInput(
                    contact_id=item.contact_id,
                    display_name=item.display_name,
                    is_thread_participant=in_part,
                    interaction_count_30d=item.interaction_count_30d,
                    handles=item.handles,
                )
            )
        else:
            c_handles = tuple(sorted(_contact_canonical_handles(item)))
            in_part = item.contact_id in part_ids or bool(set(c_handles) & part_handles)
            coerced.append(
                HomonymCandidateInput(
                    contact_id=item.contact_id,
                    display_name=item.display_name,
                    is_thread_participant=in_part,
                    interaction_count_30d=item.interaction_count_30d,
                    handles=c_handles,
                )
            )

    if len(coerced) == 1:
        only_id = coerced[0].contact_id
        return HomonymDisambiguationResult(
            requires_disambiguation=False,
            selected_contact_id=only_id,
            max_posterior=1.0,
            posteriors={only_id: 1.0},
            candidate_contact_ids=(only_id,),
            thread_workflow_state=None,
            commitment_status=None,
        )

    logits: list[tuple[str, float]] = []
    for cand in coerced:
        i_part = 1.0 if cand.is_thread_participant else 0.0
        norm_c = normalize_person_name(cand.display_name)
        exact_n = 1.0 if (norm_mention != "" and norm_mention == norm_c) else 0.0
        cnt_30d = max(0, cand.interaction_count_30d)
        logit = 2.5 * i_part + 1.5 * exact_n + 0.4 * math.log(1.0 + float(cnt_30d))
        logits.append((cand.contact_id, logit))

    max_logit = max(z for _, z in logits)
    exp_scores = [(cid, math.exp(z - max_logit)) for cid, z in logits]
    denom = sum(val for _, val in exp_scores)

    ranked_posteriors = sorted(
        ((cid, val / denom) for cid, val in exp_scores),
        key=lambda item: (-item[1], item[0]),
    )
    posterior_map = {cid: round(prob, 6) for cid, prob in ranked_posteriors}
    top_id, top_prob = ranked_posteriors[0]
    ordered_ids = tuple(cid for cid, _ in ranked_posteriors)

    if top_prob < HOMONYM_POSTERIOR_CONF_MIN:
        return HomonymDisambiguationResult(
            requires_disambiguation=True,
            selected_contact_id=None,
            max_posterior=round(top_prob, 6),
            posteriors=posterior_map,
            candidate_contact_ids=ordered_ids,
            thread_workflow_state=ThreadWorkflowState.PENDING_CONTACT_DISAMBIGUATION,
            commitment_status=CommitmentStatus.PENDING_CONTACT_DISAMBIGUATION,
        )

    return HomonymDisambiguationResult(
        requires_disambiguation=False,
        selected_contact_id=top_id,
        max_posterior=round(top_prob, 6),
        posteriors=posterior_map,
        candidate_contact_ids=ordered_ids,
        thread_workflow_state=None,
        commitment_status=None,
    )


proc_n05_resolve_identity = resolve_contact_identity
proc_n06_homonym_gate = evaluate_homonym_ambiguity_gate

__all__ = [
    "HANDLE_COLLISION_NAME_SIM_MIN",
    "HOMONYM_POSTERIOR_CONF_MIN",
    "JOB_MOVE_NAME_SIM_MIN",
    "SELF_OWNER_SKIP_CONTACT_ID",
    "ContactCandidateProfile",
    "ContinuityOutcomeTag",
    "HomonymCandidateInput",
    "HomonymDisambiguationResult",
    "IdentityResolutionDecision",
    "compute_contact_pair_hmac",
    "detect_textual_continuity_signals",
    "evaluate_homonym_ambiguity_gate",
    "find_matching_homonym_candidates",
    "is_shared_role_email_handle",
    "jaro_similarity",
    "jaro_winkler_similarity",
    "normalize_contact_handle",
    "normalize_person_name",
    "proc_n05_resolve_identity",
    "proc_n06_homonym_gate",
    "resolve_contact_identity",
]
