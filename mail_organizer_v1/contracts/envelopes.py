# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Canonical frozen Pydantic v2 DTO envelopes (`SHARED_02` v1.2 & `SHARED_03` v1.1)."""

from __future__ import annotations

import base64
from collections.abc import Mapping, Sequence
from datetime import date, datetime
import re
from typing import Literal

from pydantic import BaseModel, ConfigDict, field_serializer, field_validator

from mail_organizer_v1.contracts.enums import (
    AtomKind,
    AttachmentSourceKind,
    BallInCourt,
    ChannelKind,
    ColdSubkind,
    CommitmentDirection,
    CommitmentStatus,
    ComplexityMode,
    ConnectorAuthMode,
    DeadlineType,
    DekScope,
    DpdpConsentMode,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EpistemicStatus,
    EventDirection,
    EvidenceTier,
    ExternalCategory,
    ExternalProviderKey,
    FactVolatility,
    MaxCommitmentTitleWords,
    MemoryTier,
    OAuthHealthStatus,
    Polarity,
    QueueJobKind,
    QueueJobStatus,
    RecipientAction,
    RecipientRole,
    SovereigntyMode,
    StaffChaseChannel,
    StanceProvenance,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)

# ============================================================================
# SHARED_02 § 3: Normalized Ingress, Quote & Attachment DTOs
# ============================================================================


class AttachmentMetaDto(BaseModel):
    """Normalized attachment & math/OCR verification metadata (`SHARED_02` § 3)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    vault_file_id: str
    sha256_hash: str
    source_kind: AttachmentSourceKind
    filename: str
    mime_type: str
    byte_size: int
    cloud_url: str | None = None
    ocr_confidence: float
    alignment_confidence: float
    arithmetic_verified: bool
    is_password_protected: bool
    is_blocked_extension: bool
    table_row_count: int
    extracted_summary: str
    visual_crop_png_bytes: bytes | None = None

    @field_validator("visual_crop_png_bytes", mode="before")
    @classmethod
    def _decode_visual_crop_png_bytes(cls, v: object) -> object:
        if isinstance(v, str) and v.startswith("b64:"):
            return base64.b64decode(v[4:].encode("ascii"))
        return v

    @field_serializer("visual_crop_png_bytes", when_used="json")
    def _serialize_visual_crop_png_bytes(self, v: bytes | None) -> str | None:
        if v is None:
            return None
        return "b64:" + base64.b64encode(v).decode("ascii")


class RawIngressEnvelope(BaseModel):
    """Canonical omnichannel raw ingress envelope (`SHARED_02` § 3)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    tenant_id: str
    user_id: int
    channel: ChannelKind
    external_msg_id: str
    external_thread_id: str
    direction: EventDirection
    sender_handle: str
    sender_display_name: str
    to_handles: tuple[str, ...]
    cc_handles: tuple[str, ...]
    bcc_detected: bool
    reply_to_handle: str | None = None
    in_reply_to_msg_id: str | None = None
    headers_map: dict[str, str]
    spf_dkim_status: str
    subject: str
    body_text: str
    occurred_at_utc: datetime
    attachments: tuple[AttachmentMetaDto, ...] = ()


class HistoricalQuoteSegment(BaseModel):
    """Recovered prior-turn quote segment (`SHARED_02` § 3)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    turn_index: int
    speaker_handle: str | None = None
    speaker_name: str | None = None
    quoted_timestamp_raw: str | None = None
    body_clean: str
    provenance: StanceProvenance = StanceProvenance.QUOTED_UNVERIFIED


class QuoteStripResult(BaseModel):
    """Deterministic quote-stripping & root-claim hash output (`SHARED_02` § 3)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    authored_body_clean: str
    boilerplate_weight: float
    recovered_prior_segments: tuple[HistoricalQuoteSegment, ...]
    root_claim_hash: str
    is_pure_forward: bool


class CanonicalQuantitySpan(BaseModel):
    """Extracted quantity/currency span (`SHARED_02` § 3)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    raw_span: str
    numeric_value: float
    currency_or_unit: str | None = None
    char_start: int
    char_end: int


class CanonicalDateSpan(BaseModel):
    """Extracted and timezone-resolved date/time span (`SHARED_02` § 3)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    raw_span: str
    resolved_utc: datetime
    local_tz: str
    is_time_defaulted_17h: bool


# ============================================================================
# SHARED_02 § 4: Semantic Atom, Graph, Fact, Commitment & Search DTOs
# ============================================================================


class SemanticAtomDto(BaseModel):
    """Atomic bi-temporal semantic claim (`SHARED_02` § 4)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    atom_id: str
    project_id: str | None = None
    situation_id: str | None = None
    source_event_id: str
    speaker_contact_id: str | None = None
    dek_scope: DekScope
    atom_kind: AtomKind
    polarity: Polarity
    epistemic_status: EpistemicStatus
    volatility_class: FactVolatility
    freshness_ttl_hours: int | None = None
    memory_tier: MemoryTier
    activation_score: float
    entity_slot_key: str
    cnt_baseline_value: str | None = None
    rev_current_value: str
    citation_prose_atom: str
    evidence_quote_span: str
    believed_by_contact_ids: tuple[str, ...] = ()
    valid_from_utc: datetime
    valid_until_utc: datetime | None = None


class CntRevDiffRow(BaseModel):
    """Baseline vs revised comparison row (`SHARED_02` § 4)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    slot_label: str
    cnt_baseline: str
    rev_current: str
    delta_summary: str
    source_citation: str


class HybridSearchHit(BaseModel):
    """RRF-fused RAM FTS5 + dense vector hit (`SHARED_02` § 4)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    item_id: str
    item_kind: str
    evidence_tier: EvidenceTier
    situation_id: str | None = None
    rrf_score: float
    title_text: str
    snippet_text: str
    valid_from_utc: datetime
    is_stale_volatile: bool
    is_stale_wiki: bool


class CommitmentDto(BaseModel):
    """Actionable ledger commitment (`SHARED_02` § 4)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    commitment_id: str
    atom_id: str
    situation_id: str | None = None
    project_id: str | None = None
    thread_id: str | None = None
    dek_scope: DekScope
    direction: CommitmentDirection
    counterparty_contact_id: str | None = None
    delegate_contact_id: str | None = None
    creditor_contact_id: str | None = None
    sponsor_user_id: int | None = None
    status: CommitmentStatus
    polarity: Polarity
    deadline_type: DeadlineType
    prerequisite_commitment_id: str | None = None
    due_offset_workdays: int | None = None
    counterparty_tz: str
    due_at_utc: datetime | None = None
    title_short: str
    evidence_quote: str
    resolved_by_channel: str | None = None

    @field_validator("title_short")
    @classmethod
    def _validate_title_word_budget(cls, v: str) -> str:
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("title_short must not be empty.")
        word_count = len(cleaned.split())
        if word_count > MaxCommitmentTitleWords:
            raise ValueError(
                f"title_short must contain at most {MaxCommitmentTitleWords} words "
                f"(got {word_count})."
            )
        return cleaned


class RevocationChecklistItem(BaseModel):
    """Checklist item surfaced on revocation confirmation (`SHARED_02` § 4)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    commitment_id: str
    title_short: str
    recommended_action: Literal["CANCEL", "KEEP_OPEN"]
    owner_selected_keep: bool | None = None


# ============================================================================
# SHARED_02 § 5: Tri-Engine Cognition, Gap, Drafting & Surface Card DTOs
# ============================================================================


class JevTriageResult(BaseModel):
    """System-1 Jev multi-head triage decision (`SHARED_02` § 5)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    recipient_role: RecipientRole
    recipient_action: RecipientAction
    urgency_tier: UrgencyTier
    dek_scope: DekScope
    cold_subkind: ColdSubkind
    tone_flag: str
    min_confidence: float
    min_top2_margin: float
    escalate_to_sys2: bool
    short_circuit_sys2: bool


class RedactedStaffAskSpec(BaseModel):
    """Redacted 1-tap staff delegate question specification (`SHARED_02` § 5)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    chase_id: str
    barrier_group_id: str | None = None
    delegate_contact_id: str
    delivery_channel: StaffChaseChannel
    redacted_question_1line: str
    forbidden_terms_stripped: tuple[str, ...]
    sla_cutoff_utc: datetime


class VoiceGistPill(BaseModel):
    """Toggleable clause pill for voice-preserving draft assembly (`SHARED_02` § 5)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    pill_id: str
    label_short: str
    clause_directive: str
    enabled: bool = True


class StagedDraftDto(BaseModel):
    """Versioned staged outbound reply draft (`SHARED_02` § 5)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    draft_id: str
    thread_id: str
    draft_version: int
    status: DraftStatus
    draft_mode: DraftMode
    dispatch_mode: DraftDispatchMode
    to_handles: tuple[str, ...]
    cc_handles: tuple[str, ...]
    subject: str
    body_text: str
    voice_gist_pills: tuple[VoiceGistPill, ...]
    track_changes_html_tokens: tuple[dict[str, str], ...]
    readback_chips: tuple[dict[str, str], ...]
    attached_vault_ids: tuple[str, ...]
    mixed_domain_warning: bool
    unshared_cloud_link_warning: bool
    unshared_drive_urls: tuple[str, ...]
    send_after_utc: datetime | None = None


class DecisionCardViewModel(BaseModel):
    """Surface decision card view model (`SHARED_02` § 5)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    thread_id: str
    situation_id: str | None = None
    ui_zone: UiZone
    workflow_state: ThreadWorkflowState
    urgency_tier: UrgencyTier
    complexity_mode: ComplexityMode
    is_bcc_recipient: bool
    allow_reply_all: bool
    allow_one_tap_approve: bool
    ball_in_court: BallInCourt
    loss_aversion_banner: str | None = None
    crm_context_strip: str | None = None
    cnt_rev_rows: tuple[CntRevDiffRow, ...]
    gap_items: tuple[dict[str, str], ...]
    one_tap_staff_asks: tuple[RedactedStaffAskSpec, ...]
    revocation_checklist: tuple[RevocationChecklistItem, ...]
    staged_draft: StagedDraftDto | None = None


# ============================================================================
# SHARED_03 §§ 2–3: Horizontal & Adapter Port Boundary DTOs
# ============================================================================


class ClaimedQueueJob(BaseModel):
    """Leased durable inbound queue item (`SHARED_03` § 2 & `STEP_01` Table 2)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    job_id: str
    tenant_id: str
    user_id: int
    job_kind: QueueJobKind
    status: QueueJobStatus
    priority: int = 5
    attempt_count: int = 1
    idempotency_hmac: str = ""
    payload_json: str
    next_run_utc: datetime | None = None
    lease_expires_utc: datetime | None = None
    created_at_utc: datetime | None = None


class OrgMemberRecord(BaseModel):
    """Tenant directory entry (`SHARED_03` § 2 & `STEP_01` Shared Table 1)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    entry_id: str
    tenant_id: str
    email_norm: str
    phone_e164: str | None = None
    full_name: str
    role_title: str
    department: str
    reports_to_email: str | None = None
    authority_cap_inr: int = 0
    can_sign_external: bool = False
    backup_email: str | None = None
    default_tz: str = "Asia/Kolkata"
    leave_windows_json: str = "[]"
    source_system: str = "CSV"
    updated_at_utc: datetime | None = None


class FestivalRecord(BaseModel):
    """Tenant holiday/festival entry (`SHARED_03` § 2 & `STEP_01` Shared Table 2)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    cal_id: str
    tenant_id: str
    cal_date: date
    region_code: str = "ALL"
    occasion_name: str
    is_company_holiday: bool = True
    enable_festival_wish: bool = False


class TenantConnectorConfigDto(BaseModel):
    """Decrypted tenant connector configuration (`SHARED_03` § 2 & `STEP_01` Shared Table 3)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    config_id: str
    tenant_id: str
    provider_key: ExternalProviderKey
    category: ExternalCategory
    base_url: str | None = None
    auth_mode: ConnectorAuthMode
    client_id: str | None = None
    client_secret: str | None = None
    webhook_secret: str | None = None
    allow_shared_system1: bool = True
    sovereignty_mode: SovereigntyMode = SovereigntyMode.PLATFORM_MANAGED
    sync_policy_json: str = "{}"
    is_enabled: bool = True


class KnowledgeChunkDto(BaseModel):
    """Shared K1 wiki/SOP chunk (`SHARED_03` § 2 & `STEP_01` Shared Table 4)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    chunk_id: str
    tenant_id: str
    provider_key: ExternalProviderKey
    external_doc_id: str
    allowed_depts: tuple[str, ...] = ("*",)
    allowed_roles: tuple[str, ...] = ("*",)
    is_archived_or_draft: bool = False
    doc_title: str
    doc_url: str
    chunk_text: str
    embedding_bytes: bytes = b""
    doc_updated_at_utc: datetime
    synced_at_utc: datetime


class TelemetryCountersDto(BaseModel):
    """Zero-plaintext admin telemetry counters (`SHARED_03` § 2 & `STEP_01` Shared Table 5)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    oauth_status: OAuthHealthStatus = OAuthHealthStatus.UNLINKED
    wa_coex_status: OAuthHealthStatus = OAuthHealthStatus.UNLINKED
    connector_health_json: str = "{}"
    bootstrap_state: str = "PENDING"
    last_poll_utc: datetime | None = None
    triaged_7d_count: int = 0
    action_queue_count: int = 0
    overdue_count: int = 0
    llm_cost_7d_usd: float = 0.0
    median_dq1: float | None = None
    dpdp_consent_mode: DpdpConsentMode = DpdpConsentMode.ALL_PARTY_CONSENT


class TranscriptResultDto(BaseModel):
    """RAM-only ephemeral audio transcription output (`SHARED_03` § 3)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    transcript_text: str
    language_code: str = "en"
    duration_seconds: float = 0.0
    confidence: float = 1.0
    speaker_segments: tuple[dict[str, str], ...] = ()
    ram_buffer_zeroed: bool = True


_CITATION_ATOM_HEADER_RE = re.compile(
    r"^\[ATOM\s+(?P<atom_id>[^|]+)\|\s*(?P<polarity>[^|]+)\|\s*"
    r"(?P<channel>[A-Z0-9_]+)\s+(?P<date>\d{4}-\d{2}-\d{2})\s*\|\s*(?P<speaker>[^\]]+)\]",
)


_SENTENCE_SPLIT_DECIMAL_SAFE_RE = re.compile(
    r"(?:(?<=[!?])\s+|(?<!\bv\d)(?<!\d)(?<!\bRs)(?<!\bMr)(?<!\bMs)(?<!\bDr)\.(?!\d)\s+|\n+)"
)


def extract_decimal_safe_questions(text: str, *, max_questions: int = 5) -> tuple[str, ...]:
    """Extract deduplicated `?` questions without splitting on decimals/versions (`v2.1`, `Rs. 22.5L`)."""
    cleaned = dedup_repeated_text_block(text or "")
    if "?" not in cleaned:
        return ()
    out: list[str] = []
    seen_low: set[str] = set()
    for seg in _SENTENCE_SPLIT_DECIMAL_SAFE_RE.split(cleaned):
        cand = " ".join(seg.strip().split())
        if not cand.endswith("?") or len(cand) < 4:
            continue
        low = cand.casefold()
        if low not in seen_low:
            seen_low.add(low)
            out.append(cand)
            if len(out) >= max_questions:
                break
    return tuple(out)


def dedup_repeated_text_block(raw_text: str) -> str:
    """Collapse exact or prefix-truncated doubled message bodies (e.g. root+part MIME duplication)."""
    if not raw_text:
        return ""
    cleaned = raw_text.strip()
    if len(cleaned) < 32:
        return cleaned

    lines = cleaned.splitlines()
    if len(lines) >= 2:
        half_n = len(lines) // 2
        if len(lines) % 2 == 0:
            left_norm = [ln.strip() for ln in lines[:half_n]]
            right_norm = [ln.strip() for ln in lines[half_n:]]
            if left_norm == right_norm:
                return "\n".join(lines[:half_n]).strip()

        for k in range(1, len(lines)):
            head = "\n".join(lines[:k]).strip()
            tail = "\n".join(lines[k:]).strip()
            if len(head) >= 20 and len(tail) >= 15:
                head_flat = " ".join(head.split())
                tail_flat = " ".join(tail.split())
                if len(tail_flat) >= 15 and (
                    tail_flat == head_flat or head_flat.startswith(tail_flat)
                ):
                    return head

    flat = " ".join(cleaned.split())
    if len(flat) >= 32 and len(flat) % 2 == 1:
        mid = len(flat) // 2
        if flat[mid] == " " and flat[:mid] == flat[mid + 1 :]:
            return flat[:mid].strip()
    return cleaned


def humanize_slot_label(slot_key: str) -> str:
    """Convert `snake_case.slot_key` into an executive-friendly human label."""
    raw = (slot_key or "").strip()
    if not raw:
        return "Parameter"
    segments = [seg.strip(" _-") for seg in raw.split(".") if seg.strip(" _-")]
    if not segments:
        return raw
    formatted_parts: list[str] = []
    for seg in segments:
        words = [w for w in re.split(r"[_\-]+", seg) if w]
        titled = " ".join(
            w.upper() if w.lower() in {"sla", "po", "id", "usd", "inr", "eur", "eta", "tat", "sop"} else w.capitalize()
            for w in words
        )
        if titled and titled not in formatted_parts:
            formatted_parts.append(titled)
    return " · ".join(formatted_parts[-2:]) if len(formatted_parts) >= 2 else formatted_parts[0]


def parse_atom_citation_meta(citation_prose: str) -> dict[str, str]:
    """Extract `{channel, date, speaker, polarity}` from a canonical `[ATOM ...]` citation string."""
    m = _CITATION_ATOM_HEADER_RE.match((citation_prose or "").strip())
    if m is None:
        return {"channel": "", "date": "", "speaker": "", "polarity": ""}
    return {
        "channel": m.group("channel").strip(),
        "date": m.group("date").strip(),
        "speaker": m.group("speaker").strip(),
        "polarity": m.group("polarity").strip(),
    }


def canonicalize_slot_family_within_situation(slot_key: str) -> str:
    """Normalize LLM-drifted dotted slot keys (`project_x.billable_hours` vs `proj.effort_hours`) within a single Situation."""
    raw = (slot_key or "").strip()
    if not raw or ":" in raw:
        return raw.casefold()
    # Preserve non-dotted domain/test slot keys verbatim (e.g. QTY, DELIVERY_DATE, tmt_contract_rate)
    if "." not in raw:
        return raw.casefold()
    leaf = raw.rsplit(".", 1)[-1].strip().casefold()
    if any(k in leaf for k in ("billable_hour", "effort_hour", "committed_hour")) or leaf == "hours":
        return "canonical.billable_hours"
    if any(
        k in leaf
        for k in (
            "delivery_delay",
            "milestone_delay",
            "schedule_delay",
            "delay_day",
            "slip_day",
        )
    ):
        return "canonical.delivery_delay_days"
    if "sow_version" in leaf or "statement_of_work_version" in leaf or leaf == "version":
        return "canonical.sow_version"
    if any(k in leaf for k in ("milestone_fee", "po_amount", "contract_value", "milestone_amount")):
        return "canonical.milestone_fee"
    if "finalization_date" in leaf or "target_date" in leaf:
        return "canonical.target_finalization_date"
    return f"canonical.{leaf}"


_FACET_SOW_RE: re.Pattern[str] = re.compile(
    r"\b(?:sow\b|statement\s+of\s+work|v\d+(?:\.\d+)+|draft\s+version|which\s+draft|"
    r"contractual\s+commitments?|agreement\s+draft|redline|clause\s+review)\b",
    re.IGNORECASE,
)
_FACET_HOURS_RE: re.Pattern[str] = re.compile(
    r"\b(?:\d+\s*(?:hours?|hrs?)\b|billable\s+(?:hours?|effort|work)|committed\s+effort|"
    r"effort\s+commitment|timesheet|scoped\s+this\s+at|\beffort\b|\bhours\b)",
    re.IGNORECASE,
)
_FACET_DELAY_RE: re.Pattern[str] = re.compile(
    r"\b(?:\d+[-\s]*days?\s*(?:delay(?:ed)?|late|slip)|(?:delay(?:ed)?|slip(?:ping|ped)?)\b|"
    r"push\s+the\s+(?:delivery\s+)?schedule|delivery\s+(?:timeline|schedule)|"
    r"milestone\s+(?:delay|schedule)|schedule\s+(?:update|adjustment|question|check)|"
    r"timeline\s+(?:update|shifted|question)|\bschedule\b|\btimeline\b)",
    re.IGNORECASE,
)
_FACET_FEE_RE: re.Pattern[str] = re.compile(
    r"\b(?:milestone\s+fee|raise\s+the\s+po\b|purchase\s+order|\bpo\s+for\b|"
    r"\d[\d,]*(?:\.\d+)?\s*(?:inr|usd|eur|gbp|lakhs?|crores?)\b|"
    r"(?:rs\.?|inr|usd|eur)\s*\d[\d,]*|fee\s+review)\b",
    re.IGNORECASE,
)
_EXPLICIT_PARAM_TOKEN_RE: re.Pattern[str] = re.compile(
    r"(?:\bv\d+(?:\.\d+)+\b|\b\d+(?:\.\d+)?\s*(?:hours?|hrs?|days?|weeks?|inr|usd|eur|gbp|lakhs?|crores?)\b|"
    r"\b(?:rs\.?|inr|usd|eur)\s*\d[\d,]*(?:\.\d+)?\b|\b\d{1,2}[,/]\d{2}[,/]\d{3}\b)",
    re.IGNORECASE,
)

FACET_LABELS: dict[str, str] = {
    "sow_version": "SOW & Contract Terms",
    "billable_hours": "Billable Effort",
    "delivery_delay_days": "Delivery Schedule",
    "milestone_fee": "Milestone Commercials",
    "general_alignment": "General Alignment",
}


_FACET_PARAM_SOW_RE: re.Pattern[str] = re.compile(
    r"(?:\bv\d+(?:\.\d+)+\b|\bclause\s+\d|\bredline\b)",
    re.IGNORECASE,
)
_FACET_PARAM_HOURS_RE: re.Pattern[str] = re.compile(
    r"\b(?:\d+(?:\.\d+)?|hundred|fifty|twenty|thirty|forty|sixty|seventy|eighty|ninety)\s*(?:hours?|hrs?)\b",
    re.IGNORECASE,
)
_FACET_PARAM_DELAY_RE: re.Pattern[str] = re.compile(
    r"(?:\b(?:\d+|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|fifteen|eighteen|twenty(?:[- ](?:one|five|six|nine))?|thirty(?:[- ]three)?)\s*(?:days?|weeks?)\b|"
    r"\b(?:delay(?:ed)?|slip(?:ped)?|late)\s+by\s+\w+|\b(?:january|february|march|april|may|june|july|august|september|october|november|december)\s+(?:\d{1,2}|first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth)\b)",
    re.IGNORECASE,
)
_FACET_PARAM_FEE_RE: re.Pattern[str] = re.compile(
    r"(?:\b\d[\d,]*(?:\.\d+)?\s*(?:inr|usd|eur|gbp|lakhs?|crores?)\b|\b(?:rs\.?|inr|usd|eur)\s*\d[\d,]*|\bpo[- #\d])",
    re.IGNORECASE,
)


def transcript_has_facet_parameter(text: str, facet: str) -> bool:
    """Return True if `text` carries a concrete parameter/unit for `facet` (ignoring bare idioms like 'on schedule')."""
    if not text or not text.strip():
        return False
    if facet == "sow_version":
        return _FACET_PARAM_SOW_RE.search(text) is not None
    if facet == "billable_hours":
        return _FACET_PARAM_HOURS_RE.search(text) is not None
    if facet == "delivery_delay_days":
        return _FACET_PARAM_DELAY_RE.search(text) is not None
    if facet == "milestone_fee":
        return _FACET_PARAM_FEE_RE.search(text) is not None
    return True


def extract_topic_slot_facets(subject: str, body: str = "") -> tuple[str, ...]:
    """Deterministically extract ordered canonical topic/slot facets, prioritizing subject + interrogative asks over framing."""
    patterns: tuple[tuple[str, re.Pattern[str]], ...] = (
        ("sow_version", _FACET_SOW_RE),
        ("billable_hours", _FACET_HOURS_RE),
        ("delivery_delay_days", _FACET_DELAY_RE),
        ("milestone_fee", _FACET_FEE_RE),
    )
    subj_str = (subject or "").strip()
    body_str = (body or "").strip()

    # Check subject + explicit question sentences (`?`) first so conversational framing ("before we lock the schedule")
    # or multi-topic subject headers ("schedule and timesheet" when asking only about 48 days) never misroute `[0]`.
    q_sentences = " ".join(
        sent.strip()
        for sent in re.split(r"(?<=[.!?])\s+|\n+", body_str)
        if "?" in sent
    )
    subj_facets = [
        facet_name for facet_name, pat in patterns if subj_str and pat.search(subj_str) is not None
    ]
    q_facets = [
        facet_name
        for facet_name, pat in patterns
        if q_sentences and pat.search(q_sentences) is not None
    ]
    focus_facets: list[str] = []
    # 1. Facets present in BOTH subject and interrogative `?` sentence(s) win primary slot `[0]`
    for facet_name in q_facets:
        if facet_name in subj_facets and facet_name not in focus_facets:
            focus_facets.append(facet_name)
    # 2. Facets in `?` sentence(s) carrying an explicit parameter token
    for facet_name in q_facets:
        if facet_name not in focus_facets and transcript_has_facet_parameter(q_sentences, facet_name):
            focus_facets.append(facet_name)
    # 3. Remaining `?` facets (when no subject+question intersection already locked primary)
    for facet_name in q_facets:
        if facet_name not in focus_facets and not subj_facets:
            focus_facets.append(facet_name)
    # 4. Subject facets (skip secondary subject words absent from body when `?` already locked a subset of a multi-facet subject)
    pat_map = dict(patterns)
    for facet_name in subj_facets:
        if facet_name in focus_facets:
            continue
        if (
            len(subj_facets) >= 2
            and bool(q_facets)
            and pat_map[facet_name].search(body_str) is None
        ):
            continue
        focus_facets.append(facet_name)
    # 5. Any remaining `?` facets (secondary framing inside question)
    for facet_name in q_facets:
        if facet_name not in focus_facets:
            focus_facets.append(facet_name)

    if focus_facets:
        for facet_name, pat in patterns:
            if (
                facet_name not in focus_facets
                and pat.search(body_str) is not None
                and transcript_has_facet_parameter(body_str, facet_name)
            ):
                focus_facets.append(facet_name)
        return tuple(focus_facets)

    found: list[str] = []
    for segment in (subj_str, body_str):
        if not segment:
            continue
        for facet_name, pat in patterns:
            if facet_name not in found and pat.search(segment) is not None:
                found.append(facet_name)
    if not found:
        return ("general_alignment",)
    return tuple(found)


def has_explicit_parameter_token(text: str) -> bool:
    """Return True if `text` states an explicit numeric/currency/version parameter token."""
    if not text or not text.strip():
        return False
    return _EXPLICIT_PARAM_TOKEN_RE.search(text) is not None


def format_faceted_situation_title(project_title: str, primary_facet: str) -> str:
    """Format canonical `(Project, Facet)` situation title without losing project identity."""
    clean_proj = (project_title or "").strip() or "General Workspace"
    if primary_facet == "general_alignment" or primary_facet not in FACET_LABELS:
        return clean_proj
    suffix = FACET_LABELS[primary_facet]
    if suffix.casefold() in clean_proj.casefold():
        return clean_proj
    return f"{clean_proj} — {suffix}"


def slot_matches_facets(
    slot_key: str,
    facets: Sequence[str],
    *,
    evidence_quote: str = "",
) -> bool:
    """Return True when `slot_key` (or its quote context) belongs to any requested topic facet."""
    facet_set = {f.strip().casefold() for f in facets if f.strip()}
    if not facet_set or "general_alignment" in facet_set:
        return True
    fam = canonicalize_slot_family_within_situation(slot_key)
    if fam == "canonical.sow_version":
        return "sow_version" in facet_set
    if fam == "canonical.billable_hours":
        return "billable_hours" in facet_set
    if fam == "canonical.delivery_delay_days":
        return "delivery_delay_days" in facet_set
    if fam == "canonical.milestone_fee":
        return "milestone_fee" in facet_set
    if fam == "canonical.target_finalization_date":
        if "sow_version" in facet_set:
            return True
        if "delivery_delay_days" in facet_set:
            return _FACET_DELAY_RE.search(evidence_quote) is not None
        return False
    extracted = extract_topic_slot_facets(slot_key.replace("_", " ").replace(".", " "), evidence_quote)
    if extracted == ("general_alignment",):
        return True
    return bool(facet_set & set(extracted))


def select_winning_active_atoms(
    atoms: Sequence[SemanticAtomDto],
) -> tuple[SemanticAtomDto, ...]:
    """Select at most 1 winning active `FACT` atom per canonical slot (`AUTHORITATIVE` > latest `valid_from_utc`)."""
    status_rank = {
        EpistemicStatus.AUTHORITATIVE: 3,
        EpistemicStatus.PROPOSED: 2,
        EpistemicStatus.DISPUTED: 1,
        EpistemicStatus.UNAUTHORIZED_PENDING_RATIFICATION: 0,
    }
    candidates = [
        a
        for a in atoms
        if a.valid_until_utc is None
        and not a.entity_slot_key.startswith("cmt_slot:")
        and not a.entity_slot_key.startswith("boot:")
    ]
    grouped: dict[str, list[SemanticAtomDto]] = {}
    for atom in candidates:
        fam = canonicalize_slot_family_within_situation(atom.entity_slot_key)
        grouped.setdefault(fam, []).append(atom)

    winners: list[SemanticAtomDto] = []
    for fam_atoms in grouped.values():
        fam_sorted_time = sorted(fam_atoms, key=lambda x: (x.valid_from_utc, x.atom_id))
        earliest_baseline = (
            fam_sorted_time[0].cnt_baseline_value or fam_sorted_time[0].rev_current_value
        )
        winner = max(
            fam_atoms,
            key=lambda x: (
                status_rank.get(x.epistemic_status, -1),
                x.valid_from_utc.timestamp(),
                x.activation_score,
                x.atom_id,
            ),
        )
        if (
            len(fam_atoms) > 1
            and earliest_baseline
            and earliest_baseline.strip().casefold() != winner.rev_current_value.strip().casefold()
            and (
                winner.cnt_baseline_value is None
                or winner.cnt_baseline_value.strip().casefold()
                == winner.rev_current_value.strip().casefold()
            )
        ):
            winner = winner.model_copy(update={"cnt_baseline_value": earliest_baseline})
        winners.append(winner)

    winners.sort(
        key=lambda a: (
            -status_rank.get(a.epistemic_status, -1),
            -a.valid_from_utc.timestamp(),
            a.atom_id,
        )
    )
    return tuple(winners)


_AUTOMATED_SYSTEM_SUBJECT_RE: re.Pattern[str] = re.compile(
    r"(?:\bgstr-[123][ab]?\b.*(?:filed|return|summary|acknowledg|confirmation|submission|pending\s+filing)|"
    r"\b(?:validity\s+of\s+)?e-?way\s+bill\s+number\s+\d+\s+is\s+expiring\b|"
    r"\bsubscription\s+renewal\s+reminder\b|"
    r"\bstorage\s+quota\s+alert\s+for\s+your\s+organization\b|"
    r"\bsecurity\s+alert:\s*new\s+device\s+login\b|"
    r"\bnew\s+device\s+login\s+detected\b|"
    r"\bautomated\s+notification\s+from\s+the\s+e-?way\s+bill\b|"
    r"^(?:status\s+alert:\s*your\s+delhivery\s+package|delhivery\s+shipment\s+update:\s*waybill)\b|"
    r"^(?:instaalert:\s*update\s+on\s+your\s+hdfc\s+bank\s+account|hdfc\s+bank\s+credit\s+advice:\s*inward\s+remittance|account\s+alert:\s*inr\s+[\d,]+\s+credited\s+to\s+your\s+current\s+account)\b)",
    re.IGNORECASE,
)
_AUTOMATED_NOREPLY_HANDLE_RE: re.Pattern[str] = re.compile(
    r"(?:^|[._+-])(?:no[-_]?reply|donotreply|do[-_]?not[-_]?reply|notifications?|alerts?|intimation|automated|system[-_]?alert|mailer[-_]?daemon|postmaster)@",
    re.IGNORECASE,
)


def is_automated_or_noreply_handle(sender_handle: str) -> bool:
    """Return True if an email handle is an automated, no-reply, or do-not-reply mailbox."""
    sender_c = (sender_handle or "").strip().lower()
    if "<" in sender_c and ">" in sender_c:
        sender_c = sender_c.split("<", 1)[1].split(">", 1)[0].strip()
    if not sender_c or "@" not in sender_c:
        return False
    return _AUTOMATED_NOREPLY_HANDLE_RE.search(sender_c) is not None
_TRIVIAL_CHAT_ACK_WORDS: frozenset[str] = frozenset(
    {
        "ok",
        "okay",
        "k",
        "kk",
        "yes",
        "yep",
        "sure",
        "thanks",
        "thank",
        "you",
        "thx",
        "ty",
        "noted",
        "ack",
        "acknowledged",
        "got",
        "it",
        "great",
        "cool",
        "fine",
        "done",
        "haan",
        "ji",
        "acha",
        "accha",
        "theek",
        "thik",
        "hai",
    }
)


def is_automated_system_notice_text(
    subject: str,
    sender_handle: str = "",
    headers_map: Mapping[str, str] | None = None,
) -> bool:
    """Pure L0 check for automated SaaS/portal/courier/bank system alerts (exempting legal notices)."""
    subj = (subject or "").strip()
    low_subj = subj.lower()
    if any(
        kw in low_subj
        for kw in ("show cause", "summons", "subpoena", "assessment order", "demand notice")
    ):
        return False
    sender_c = (sender_handle or "").strip().lower()
    if "<" in sender_c and ">" in sender_c:
        sender_c = sender_c.split("<", 1)[1].split(">", 1)[0].strip()
    hdrs = {k.strip().lower(): v.strip().lower() for k, v in (headers_map or {}).items()}
    is_noreply = is_automated_or_noreply_handle(sender_c)
    if _AUTOMATED_SYSTEM_SUBJECT_RE.search(subj) is not None:
        return True
    if is_noreply and (
        low_subj.startswith(
            (
                "notice:",
                "alert:",
                "security alert:",
                "status alert:",
                "account alert:",
                "instaalert:",
            )
        )
        or "auto-submitted" in hdrs
    ):
        return True
    return False


def is_trivial_chat_ack_noise(text: str) -> bool:
    """Return True for standalone 1-2 word chat acks or typo-corrections (`'Ok.'`, `'*blueprint'`) with zero parameters."""
    stripped = (text or "").strip()
    if not stripped:
        return True
    if has_explicit_parameter_token(stripped):
        return False
    # Typo-correction star token (`*blueprint`, `*schedule`)
    if stripped.startswith("*") and len(stripped.split()) <= 2:
        return True
    words = re.findall(r"[a-z0-9]+", stripped.lower())
    if not words:
        return True
    if len(words) <= 2 and all(w in _TRIVIAL_CHAT_ACK_WORDS for w in words):
        return True
    return False


class CorroboratingTimelineItemDto(BaseModel):
    """Chronological Leg-2 omnichannel corroborating event entry for unified drafting context."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: str
    occurred_at_utc: datetime
    channel: str
    speaker_name: str
    is_internal_speaker: bool
    text_excerpt: str


def format_trusted_atoms_xml(
    atoms: Sequence[SemanticAtomDto],
    *,
    external_recipient: bool = False,
) -> str:
    """Render `<atom>` XML context with 1 reconciled truth per slot while redacting internal staff/channels for external drafts."""
    return format_unified_drafting_context_xml(
        atoms,
        corroborating_items=(),
        external_recipient=external_recipient,
    )


def format_unified_drafting_context_xml(
    atoms: Sequence[SemanticAtomDto],
    *,
    corroborating_items: Sequence[CorroboratingTimelineItemDto] = (),
    external_recipient: bool = False,
) -> str:
    """Render unified `<atom>` + chronological `<corroborating_timeline>` XML with strict internal/external provenance."""
    ordered = select_winning_active_atoms(atoms)
    lines: list[str] = []
    if external_recipient:
        lines.append(
            "<outbound_redaction_policy>"
            "EXTERNAL RECIPIENT RULE: State verified company facts directly as unified team positions "
            "(e.g., 'Our current expected delivery timeline is ...'). "
            "NEVER cite internal staff/colleague names, internal WhatsApp chats, or internal voice calls "
            "(NEVER write 'Per <Colleague>'s WhatsApp update...' or 'According to internal call...')."
            "</outbound_redaction_policy>"
        )
    for atom in ordered:
        meta = parse_atom_citation_meta(atom.citation_prose_atom)
        ch = meta["channel"] or "OMNICHANNEL"
        dt = meta["date"] or atom.valid_from_utc.date().isoformat()
        spk = meta["speaker"] or "Verified Source"
        cnt_attr = (
            f" prior_baseline='{atom.cnt_baseline_value}'"
            if atom.cnt_baseline_value and atom.cnt_baseline_value != atom.rev_current_value
            else ""
        )
        if external_recipient:
            lines.append(
                f"<atom slot='{atom.entity_slot_key}' status='{atom.epistemic_status.value}' "
                f"polarity='{atom.polarity.value}' verified_date='{dt}'{cnt_attr}>"
                f"{atom.rev_current_value}</atom>"
            )
        else:
            lines.append(
                f"<atom slot='{atom.entity_slot_key}' status='{atom.epistemic_status.value}' "
                f"polarity='{atom.polarity.value}' channel='{ch}' speaker='{spk}' "
                f"date='{dt}'{cnt_attr}>{atom.rev_current_value}</atom>"
            )

    if corroborating_items:
        ordered_ev = sorted(corroborating_items, key=lambda item: (item.occurred_at_utc, item.event_id))
        lines.append(
            "<corroborating_timeline rule='Chronologically newer INTERNAL_TEAM_FACT entries supersede older <atom> dates on the same metric; NEVER treat EXTERNAL_COUNTERPARTY_CONTEXT questions/claims as confirmed internal facts unless corroborated by AUTHORITATIVE atoms or INTERNAL_TEAM_FACT.'>"
        )
        for item in ordered_ev[-10:]:
            ev_dt = item.occurred_at_utc.date().isoformat()
            role_tag = (
                "INTERNAL_TEAM_FACT"
                if item.is_internal_speaker
                else "EXTERNAL_COUNTERPARTY_CONTEXT"
            )
            clean_excerpt = " ".join((item.text_excerpt or "").split())[:320]
            if not clean_excerpt:
                continue
            if external_recipient:
                spk_attr = (
                    f" internal_ref_do_not_cite_name='{item.speaker_name}'"
                    if item.is_internal_speaker
                    else f" counterparty='{item.speaker_name}'"
                )
                lines.append(
                    f"<timeline_event role='{role_tag}' verified_date='{ev_dt}'{spk_attr}>"
                    f"{clean_excerpt}</timeline_event>"
                )
            else:
                lines.append(
                    f"<timeline_event role='{role_tag}' channel='{item.channel}' "
                    f"speaker='{item.speaker_name}' date='{ev_dt}'>"
                    f"{clean_excerpt}</timeline_event>"
                )
        lines.append("</corroborating_timeline>")
    return "\n".join(lines)


def extract_rfc_reply_headers(
    headers_map: Mapping[str, str] | None,
    *,
    in_reply_to_msg_id: str | None = None,
    prior_references: Sequence[str] = (),
) -> tuple[str | None, tuple[str, ...]]:
    """Extract RFC-5322 `(message_id_header, references_chain)` for compliant email reply threading."""
    lower_map = {str(k).strip().lower(): str(v).strip() for k, v in (headers_map or {}).items() if str(k).strip()}
    raw_msg_id = lower_map.get("message-id", "")
    raw_refs = lower_map.get("references", "")
    raw_irt = (in_reply_to_msg_id or lower_map.get("in-reply-to", "")).strip()

    def _norm_id(val: str) -> str:
        c = val.strip().strip("<>").strip()
        return f"<{c}>" if c else ""

    msg_id_fmt = _norm_id(raw_msg_id) if raw_msg_id else None
    refs: list[str] = []
    for p_ref in prior_references:
        n_ref = _norm_id(str(p_ref))
        if n_ref and n_ref not in refs:
            refs.append(n_ref)
    if raw_refs:
        for tok in re.findall(r"<[^>]+>|[^\s<>]+", raw_refs):
            n_tok = _norm_id(tok)
            if n_tok and n_tok not in refs:
                refs.append(n_tok)
    if raw_irt:
        for tok in re.findall(r"<[^>]+>|[^\s<>]+", raw_irt):
            n_irt = _norm_id(tok)
            if n_irt and n_irt not in refs:
                refs.append(n_irt)
    if msg_id_fmt and msg_id_fmt not in refs:
        refs.append(msg_id_fmt)
    return msg_id_fmt, tuple(refs[-20:])


__all__ = [
    "AttachmentMetaDto",
    "RawIngressEnvelope",
    "HistoricalQuoteSegment",
    "QuoteStripResult",
    "CanonicalQuantitySpan",
    "CanonicalDateSpan",
    "SemanticAtomDto",
    "CntRevDiffRow",
    "HybridSearchHit",
    "CommitmentDto",
    "RevocationChecklistItem",
    "JevTriageResult",
    "RedactedStaffAskSpec",
    "VoiceGistPill",
    "StagedDraftDto",
    "DecisionCardViewModel",
    "ClaimedQueueJob",
    "OrgMemberRecord",
    "FestivalRecord",
    "TenantConnectorConfigDto",
    "KnowledgeChunkDto",
    "TelemetryCountersDto",
    "TranscriptResultDto",
    "dedup_repeated_text_block",
    "extract_decimal_safe_questions",
    "humanize_slot_label",
    "parse_atom_citation_meta",
    "canonicalize_slot_family_within_situation",
    "FACET_LABELS",
    "extract_topic_slot_facets",
    "transcript_has_facet_parameter",
    "has_explicit_parameter_token",
    "format_faceted_situation_title",
    "slot_matches_facets",
    "is_automated_or_noreply_handle",
    "is_automated_system_notice_text",
    "is_trivial_chat_ack_noise",
    "select_winning_active_atoms",
    "CorroboratingTimelineItemDto",
    "format_trusted_atoms_xml",
    "format_unified_drafting_context_xml",
    "extract_rfc_reply_headers",
]
