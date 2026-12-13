# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Canonical frozen StrEnums and system-wide deterministic constants (SHARED_01 v1.3)."""

from __future__ import annotations

from enum import StrEnum
from typing import Final

# ============================================================================
# 1. Privacy, Crypto, Connector Auth, Health, Channel & Queue Enums
# ============================================================================


class PrivacyMode(StrEnum):
    MODE_A_STRICT_ZERO_KNOWLEDGE = "MODE_A_STRICT_ZERO_KNOWLEDGE"
    MODE_B_AUDITED_CONTINUITY_ESCROW = "MODE_B_AUDITED_CONTINUITY_ESCROW"


class DekScope(StrEnum):
    WORK = "WORK"
    PERSONAL = "PERSONAL"


class TenantKeyScope(StrEnum):
    TENANT_SECRET = "TENANT_SECRET"
    TENANT_KNOWLEDGE = "TENANT_KNOWLEDGE"


class ConnectorAuthMode(StrEnum):
    USER_OAUTH = "USER_OAUTH"
    SERVICE_PAT = "SERVICE_PAT"


class OAuthHealthStatus(StrEnum):
    UNLINKED = "UNLINKED"
    LINKED = "LINKED"
    TOKEN_EXPIRED = "TOKEN_EXPIRED"
    REAUTH_REQUIRED = "REAUTH_REQUIRED"


class DpdpConsentMode(StrEnum):
    ALL_PARTY_CONSENT = "ALL_PARTY_CONSENT"
    TWO_PARTY_EXPLICIT_NOTICE = "TWO_PARTY_EXPLICIT_NOTICE"


class ChannelKind(StrEnum):
    EMAIL = "EMAIL"
    WHATSAPP = "WHATSAPP"
    VOICE_CALL = "VOICE_CALL"
    MEETING_AUDIO = "MEETING_AUDIO"
    CALENDAR = "CALENDAR"
    WHATSAPP_ZIP = "WHATSAPP_ZIP"
    EXTERNAL_APP = "EXTERNAL_APP"


class EventDirection(StrEnum):
    INBOUND = "INBOUND"
    OUTBOUND = "OUTBOUND"
    SMB_ECHO = "SMB_ECHO"


class QueueJobKind(StrEnum):
    BOOTSTRAP = "BOOTSTRAP"
    GMAIL_DELTA = "GMAIL_DELTA"
    WA_INBOUND = "WA_INBOUND"
    CALL_TRANSCRIPT = "CALL_TRANSCRIPT"
    MEETING_TRANSCRIPT = "MEETING_TRANSCRIPT"
    WA_ZIP_IMPORT = "WA_ZIP_IMPORT"
    EXT_WEBHOOK = "EXT_WEBHOOK"


class QueueJobStatus(StrEnum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    RETRY_BACKOFF = "RETRY_BACKOFF"
    DONE = "DONE"
    DEAD_LETTER = "DEAD_LETTER"


class PriorityLane(StrEnum):
    HIGH = "HIGH"
    LOW = "LOW"


class SovereigntyMode(StrEnum):
    PLATFORM_MANAGED = "PLATFORM_MANAGED"
    CUSTOMER_BYOK = "CUSTOMER_BYOK"
    LOCAL_AIRGAPPED = "LOCAL_AIRGAPPED"


# ============================================================================
# 2. Contact, Identity, Role, Triage & Thread Workflow Enums
# ============================================================================


class RelationshipTier(StrEnum):
    OFFICIAL = "OFFICIAL"
    VIP = "VIP"
    CLIENT = "CLIENT"
    VENDOR = "VENDOR"
    STAFF = "STAFF"
    UNSCREENED = "UNSCREENED"
    BULK_SWEEP = "BULK_SWEEP"

    @property
    def formality_rank(self) -> int:
        """Formality Rank: OFFICIAL=5 > VIP=4 > CLIENT=3 > VENDOR=2 > STAFF=1 (else 0)."""
        return RELATIONSHIP_TIER_FORMALITY_RANK.get(self, 0)


RELATIONSHIP_TIER_FORMALITY_RANK: Final[dict[RelationshipTier, int]] = {
    RelationshipTier.OFFICIAL: 5,
    RelationshipTier.VIP: 4,
    RelationshipTier.CLIENT: 3,
    RelationshipTier.VENDOR: 2,
    RelationshipTier.STAFF: 1,
    RelationshipTier.UNSCREENED: 0,
    RelationshipTier.BULK_SWEEP: 0,
}


class PastDisposition(StrEnum):
    UNKNOWN = "UNKNOWN"
    ENGAGED_CONSTRUCTIVE = "ENGAGED_CONSTRUCTIVE"
    DECLINED_UNSUBSCRIBED = "DECLINED_UNSUBSCRIBED"
    AUTO_OOO = "AUTO_OOO"


class AliasKind(StrEnum):
    EMAIL = "EMAIL"
    PHONE_E164 = "PHONE_E164"
    CRM_ID = "CRM_ID"


class AliasLinkStatus(StrEnum):
    VERIFIED_EXACT = "VERIFIED_EXACT"
    CONFIRMED_BY_USER = "CONFIRMED_BY_USER"
    QUARANTINED_JOB_MOVE = "QUARANTINED_JOB_MOVE"
    HANDLE_COLLISION = "HANDLE_COLLISION"


class ExclusionReason(StrEnum):
    RECYCLED_SIM = "RECYCLED_SIM"
    SHARED_DESK_PHONE = "SHARED_DESK_PHONE"
    HOMONYM = "HOMONYM"


class TeamRelationKind(StrEnum):
    SUBORDINATE = "SUBORDINATE"
    PEER = "PEER"
    MANAGER = "MANAGER"


class UiZone(StrEnum):
    ACTION_QUEUE = "ACTION_QUEUE"
    BRIEFING_WAITING = "BRIEFING_WAITING"
    AUTO_SWEPT = "AUTO_SWEPT"
    COLD_SCREENER = "COLD_SCREENER"


class ThreadWorkflowState(StrEnum):
    PENDING_BOOTSTRAP_GATE = "PENDING_BOOTSTRAP_GATE"
    TRIAGED_PENDING_DEEP_SYNTHESIS = "TRIAGED_PENDING_DEEP_SYNTHESIS"
    NEEDS_DECISION = "NEEDS_DECISION"
    AWAITING_INTERNAL_INPUT = "AWAITING_INTERNAL_INPUT"
    PENDING_CONTACT_DISAMBIGUATION = "PENDING_CONTACT_DISAMBIGUATION"
    READY_TO_SEND = "READY_TO_SEND"
    SENT_WAITING_THEM = "SENT_WAITING_THEM"
    RESOLVED = "RESOLVED"
    SWEPT = "SWEPT"


class ColdSubkind(StrEnum):
    KNOWN = "KNOWN"
    PRIORITY_COLD_INBOUND = "PRIORITY_COLD_INBOUND"
    COLD_SOLICITATION = "COLD_SOLICITATION"


class RecipientRole(StrEnum):
    PRIMARY = "PRIMARY"
    COLLABORATOR = "COLLABORATOR"
    SUBORDINATE_OWNED = "SUBORDINATE_OWNED"
    OBSERVER_CC = "OBSERVER_CC"


class RecipientAction(StrEnum):
    DECIDE_APPROVE = "DECIDE_APPROVE"
    ANSWER_QUESTION = "ANSWER_QUESTION"
    COMMIT_DELIVERABLE = "COMMIT_DELIVERABLE"
    DELEGATE_OR_CHASE = "DELEGATE_OR_CHASE"
    CASCADE_TO_TEAM = "CASCADE_TO_TEAM"
    WEIGH_IN_TIEBREAK = "WEIGH_IN_TIEBREAK"
    REVIEW_DOCUMENT = "REVIEW_DOCUMENT"
    ACKNOWLEDGE_RECEIPT = "ACKNOWLEDGE_RECEIPT"
    READ_KEEP_REF = "READ_KEEP_REF"
    ARCHIVE_IGNORE = "ARCHIVE_IGNORE"


class UrgencyTier(StrEnum):
    CRITICAL_CUTOFF = "CRITICAL_CUTOFF"
    HIGH = "HIGH"
    NORMAL = "NORMAL"
    LOW = "LOW"


class BallInCourt(StrEnum):
    USER = "USER"
    COUNTERPARTY = "COUNTERPARTY"
    DELEGATEE = "DELEGATEE"
    NONE = "NONE"


class PreT0Bucket(StrEnum):
    CLOSED_HISTORICAL = "CLOSED_HISTORICAL"
    RECENT_HIGH_INFLOW_ACTIVE_1_TO_14D = "RECENT_HIGH_INFLOW_ACTIVE_1_TO_14D"
    MID_WINDOW_ONGOING_FOLLOWUP_15_TO_30D = "MID_WINDOW_ONGOING_FOLLOWUP_15_TO_30D"
    LONG_RUNNING_MULTIPHASE_OPEN_31_TO_90D = "LONG_RUNNING_MULTIPHASE_OPEN_31_TO_90D"
    BURIED_UNCLOSED_FORGOTTEN_15_TO_90D = "BURIED_UNCLOSED_FORGOTTEN_15_TO_90D"
    INTENTIONALLY_IGNORED_COLD_1_TO_90D = "INTENTIONALLY_IGNORED_COLD_1_TO_90D"


# ============================================================================
# 3. Semantic Atom, Situation, Stance, Fact & Commitment Enums
# ============================================================================


class AtomKind(StrEnum):
    COMMITMENT = "COMMITMENT"
    FACT = "FACT"
    DECISION = "DECISION"
    CONSTRAINT = "CONSTRAINT"
    ISSUE = "ISSUE"
    RESOLUTION = "RESOLUTION"
    MANUAL_NOTE = "MANUAL_NOTE"


class Polarity(StrEnum):
    AFFIRMED = "AFFIRMED"
    NEGATED = "NEGATED"
    CONDITIONAL = "CONDITIONAL"


class EpistemicStatus(StrEnum):
    AUTHORITATIVE = "AUTHORITATIVE"
    PROPOSED = "PROPOSED"
    DISPUTED = "DISPUTED"
    UNAUTHORIZED_PENDING_RATIFICATION = "UNAUTHORIZED_PENDING_RATIFICATION"

    @classmethod
    def _missing_(cls, value: object) -> EpistemicStatus | None:
        if isinstance(value, str):
            return TEMPORAL_FACT_EPISTEMIC_ALIASES.get(value)
        return None

    @classmethod
    def from_temporal_fact_alias(cls, raw: str | EpistemicStatus) -> EpistemicStatus:
        if isinstance(raw, cls):
            return raw
        return cls(raw)


TEMPORAL_FACT_EPISTEMIC_ALIASES: Final[dict[str, EpistemicStatus]] = {
    "AUTHORITATIVE_DECISION": EpistemicStatus.AUTHORITATIVE,
    "PROPOSED_UNDECIDED": EpistemicStatus.PROPOSED,
    "DISPUTED_CLAIM": EpistemicStatus.DISPUTED,
}


class AtomRelationKind(StrEnum):
    SUPERSEDES = "SUPERSEDES"
    CONFLICTS_WITH = "CONFLICTS_WITH"
    SUPPORTS = "SUPPORTS"
    RESOLVES_ISSUE = "RESOLVES_ISSUE"
    PREREQUISITE_FOR = "PREREQUISITE_FOR"


class FactVolatility(StrEnum):
    DURABLE_CONTRACT = "DURABLE_CONTRACT"
    VOLATILE_LIVE_STATE = "VOLATILE_LIVE_STATE"


class MemoryTier(StrEnum):
    HOT_ACTIVE = "HOT_ACTIVE"
    WARM_RECENT = "WARM_RECENT"
    CONDENSED_ARCHIVE = "CONDENSED_ARCHIVE"


class ProjectStatus(StrEnum):
    ACTIVE = "ACTIVE"
    ON_HOLD = "ON_HOLD"
    COMPLETED = "COMPLETED"
    CONDENSED_ARCHIVE = "CONDENSED_ARCHIVE"


class SituationStatus(StrEnum):
    ACTIVE = "ACTIVE"
    CONTESTED = "CONTESTED"
    AMBIGUOUS_DUPLICATE_OR_NEW = "AMBIGUOUS_DUPLICATE_OR_NEW"
    PENDING_REVOCATION_CONFIRM = "PENDING_REVOCATION_CONFIRM"
    UNVERIFIED_THIRD_PARTY_REVOCATION = "UNVERIFIED_THIRD_PARTY_REVOCATION"
    RESOLVED = "RESOLVED"
    REVOKED = "REVOKED"
    SUPERSEDED_BY_CHAIN = "SUPERSEDED_BY_CHAIN"


class SituationMutationType(StrEnum):
    NEW_SITUATION = "NEW_SITUATION"
    CORROBORATES_EXISTING = "CORROBORATES_EXISTING"
    AMBIGUOUS_DUPLICATE_OR_NEW = "AMBIGUOUS_DUPLICATE_OR_NEW"
    ADDITIVE_EXTENSION = "ADDITIVE_EXTENSION"
    PARAMETER_REVISION = "PARAMETER_REVISION"
    REVOKES_TERMINATES = "REVOKES_TERMINATES"
    REVOKES_AND_SPAWNS_SUCCESSOR = "REVOKES_AND_SPAWNS_SUCCESSOR"
    SPLIT_FROM = "SPLIT_FROM"
    FORWARDED_COPY = "FORWARDED_COPY"


class LineageRelationType(StrEnum):
    EXTENDS = "EXTENDS"
    REVOKES_AND_SUCCEEDS = "REVOKES_AND_SUCCEEDS"
    SPLIT_FROM = "SPLIT_FROM"


class EpistemicMode(StrEnum):
    MERE_INFORMATION = "MERE_INFORMATION"
    OPINION_PROPOSAL = "OPINION_PROPOSAL"
    QUESTION = "QUESTION"
    OBJECTION = "OBJECTION"
    TENTATIVE_CONSENSUS = "TENTATIVE_CONSENSUS"
    BINDING_DECISION = "BINDING_DECISION"


class StanceProvenance(StrEnum):
    DIRECT = "DIRECT"
    QUOTED_UNVERIFIED = "QUOTED_UNVERIFIED"


class WeighInTrigger(StrEnum):
    NONE = "NONE"
    W1_OWNED_SCOPE = "W1_OWNED_SCOPE"
    W2_PEER_DEADLOCK = "W2_PEER_DEADLOCK"
    W3_AUTHORITY_BREACH = "W3_AUTHORITY_BREACH"
    W4_FACT_CONTRADICTION = "W4_FACT_CONTRADICTION"
    W5_EXEC_ESCALATION = "W5_EXEC_ESCALATION"


class ManagerialMode(StrEnum):
    NONE = "NONE"
    M1_QUIET_WATCH = "M1_QUIET_WATCH"
    M2_NO_REPLY_SLA = "M2_NO_REPLY_SLA"
    M3_OOO_INTERCEPT = "M3_OOO_INTERCEPT"
    M4_CAP_EXCEEDED = "M4_CAP_EXCEEDED"
    M5_FACT_RESCUE = "M5_FACT_RESCUE"
    M6_VIP_HOSTILE_HOLD = "M6_VIP_HOSTILE_HOLD"
    M7_MULTI_OWNER_ASSIGN = "M7_MULTI_OWNER_ASSIGN"


class CommitmentDirection(StrEnum):
    OWED_BY_ME = "OWED_BY_ME"
    OWED_TO_ME = "OWED_TO_ME"
    DELEGATED_WATCHING = "DELEGATED_WATCHING"


class CommitmentStatus(StrEnum):
    PENDING_BOOT_CONFIRM = "PENDING_BOOT_CONFIRM"
    PENDING_CONTACT_DISAMBIGUATION = "PENDING_CONTACT_DISAMBIGUATION"
    REQUESTED = "REQUESTED"
    TRIGGER_CONDITION_PENDING = "TRIGGER_CONDITION_PENDING"
    COMMITTED = "COMMITTED"
    PARTIAL_OPEN = "PARTIAL_OPEN"
    BLOCKED_BY_ME = "BLOCKED_BY_ME"
    BLOCKED_BY_THEM = "BLOCKED_BY_THEM"
    DEFECT_REJECTED_REOPENED = "DEFECT_REJECTED_REOPENED"
    PENDING_REVOCATION_CONFIRM = "PENDING_REVOCATION_CONFIRM"
    FULFILLED = "FULFILLED"
    SUPERSEDED = "SUPERSEDED"
    CANCELLED = "CANCELLED"
    CLOSED_OFFLINE = "CLOSED_OFFLINE"


class ResolutionChannelTag(StrEnum):
    EMAIL = "EMAIL"
    WHATSAPP = "WHATSAPP"
    VOICE_CALL = "VOICE_CALL"
    MEETING_AUDIO = "MEETING_AUDIO"
    CONFIRMED_OFF_THREAD = "CONFIRMED_OFF_THREAD"
    JIRA = "JIRA"
    LINEAR = "LINEAR"
    ASANA = "ASANA"
    CLICKUP = "CLICKUP"


class DeadlineType(StrEnum):
    HARD_SLA = "HARD_SLA"
    SOFT_ESTIMATE = "SOFT_ESTIMATE"
    IMPLICIT_STALE = "IMPLICIT_STALE"


# ============================================================================
# 4. Gap, Drafting, Connectors, Occasion, Vocal, Admin & MCP Enums
# ============================================================================


class EvidenceTier(StrEnum):
    G1_WRITTEN_THREAD = "G1_WRITTEN_THREAD"
    G2_CALL_OR_MEETING = "G2_CALL_OR_MEETING"
    G3_WHATSAPP_OR_ZIP = "G3_WHATSAPP_OR_ZIP"
    K1_APPROVED_WIKI_SOP = "K1_APPROVED_WIKI_SOP"
    QUOTED_UNVERIFIED = "QUOTED_UNVERIFIED"

    @property
    def precedence_rank(self) -> int:
        """Precedence: G1..G3 (3) > K1 (2) > QUOTED_UNVERIFIED (1)."""
        return EVIDENCE_TIER_PRECEDENCE_RANK[self]


EVIDENCE_TIER_PRECEDENCE_RANK: Final[dict[EvidenceTier, int]] = {
    EvidenceTier.G1_WRITTEN_THREAD: 3,
    EvidenceTier.G2_CALL_OR_MEETING: 3,
    EvidenceTier.G3_WHATSAPP_OR_ZIP: 3,
    EvidenceTier.K1_APPROVED_WIKI_SOP: 2,
    EvidenceTier.QUOTED_UNVERIFIED: 1,
}


class GapClass(StrEnum):
    RESOLVED_FROM_MEMORY = "RESOLVED_FROM_MEMORY"
    O1_STAFF_DELEGATE_GAP = "O1_STAFF_DELEGATE_GAP"
    O2_UNCAPTURABLE_EXTERNAL_REF = "O2_UNCAPTURABLE_EXTERNAL_REF"
    O3_OWNER_DECISION_REQUIRED = "O3_OWNER_DECISION_REQUIRED"
    SENDER_AMBIGUITY = "SENDER_AMBIGUITY"


class SenderAmbiguityReason(StrEnum):
    MISSING_PROMISED_ATTACHMENT = "MISSING_PROMISED_ATTACHMENT"
    CLOUD_LINK_NO_ACCESS = "CLOUD_LINK_NO_ACCESS"
    ATTACHMENT_REVISION_MISMATCH = "ATTACHMENT_REVISION_MISMATCH"
    UNDERSPECIFIED_ASK = "UNDERSPECIFIED_ASK"


class StaffChaseChannel(StrEnum):
    WHATSAPP = "WHATSAPP"
    INTERNAL_EMAIL = "INTERNAL_EMAIL"


class StaffChaseStatus(StrEnum):
    STAGED_AWAITING_TAP = "STAGED_AWAITING_TAP"
    PENDING_REPLY = "PENDING_REPLY"
    AMBIGUOUS_DISAMBIG = "AMBIGUOUS_DISAMBIG"
    AMOUNT_MISMATCH_HOLD = "AMOUNT_MISMATCH_HOLD"
    ANSWERED = "ANSWERED"
    ESCALATED_TIMEOUT = "ESCALATED_TIMEOUT"
    CANCELLED = "CANCELLED"


class DraftStatus(StrEnum):
    STAGED = "STAGED"
    UNDO_HOLD = "UNDO_HOLD"
    QUEUED_OUTBOX = "QUEUED_OUTBOX"
    SENT = "SENT"
    NATIVE_DRAFT_STAGED = "NATIVE_DRAFT_STAGED"
    SUPERSEDED_BY_EXTERNAL_SEND = "SUPERSEDED_BY_EXTERNAL_SEND"
    DRAFT_GENERATION_FAILED = "DRAFT_GENERATION_FAILED"


class DraftMode(StrEnum):
    FULL_PROSE_DRAFT = "FULL_PROSE_DRAFT"
    OWNER_WORDS_TALKING_POINTS = "OWNER_WORDS_TALKING_POINTS"
    TEAM_CASCADE_REWORD = "TEAM_CASCADE_REWORD"
    OCCASION_PERSONAL_NOTE = "OCCASION_PERSONAL_NOTE"


class DraftDispatchMode(StrEnum):
    SEND_30S_UNDO = "SEND_30S_UNDO"
    STAGE_NATIVE_DRAFT = "STAGE_NATIVE_DRAFT"


class UnsharedLinkAction(StrEnum):
    BLOCK_AWAITING_CHOICE = "BLOCK_AWAITING_CHOICE"
    OPEN_DRIVE_SHARING_SETTINGS = "OPEN_DRIVE_SHARING_SETTINGS"
    ATTACH_EXPORTED_PDF_COPY = "ATTACH_EXPORTED_PDF_COPY"
    SEND_LINK_ANYWAY = "SEND_LINK_ANYWAY"


class ComplexityMode(StrEnum):
    MOBILE_1TAP_SAFE = "MOBILE_1TAP_SAFE"
    VISUAL_CROP_REVIEW_REQUIRED = "VISUAL_CROP_REVIEW_REQUIRED"
    HIGH_DELTA_ROLLUP = "HIGH_DELTA_ROLLUP"
    LAPTOP_HANDOFF_REQUIRED = "LAPTOP_HANDOFF_REQUIRED"


class AttachmentSourceKind(StrEnum):
    MIME = "MIME"
    GDRIVE = "GDRIVE"
    ONEDRIVE = "ONEDRIVE"
    SHAREPOINT = "SHAREPOINT"
    DROPBOX = "DROPBOX"
    ZIP_MEMBER = "ZIP_MEMBER"


class ExternalCategory(StrEnum):
    PM_TRACKER = "PM_TRACKER"
    CRM_SYSTEM = "CRM_SYSTEM"
    CLOUD_DRIVE = "CLOUD_DRIVE"
    KNOWLEDGE_WIKI = "KNOWLEDGE_WIKI"


class ExternalProviderKey(StrEnum):
    JIRA = "jira"
    LINEAR = "linear"
    ASANA = "asana"
    CLICKUP = "clickup"
    SALESFORCE = "salesforce"
    HUBSPOT = "hubspot"
    ZOHO_CRM = "zoho_crm"
    PIPEDRIVE = "pipedrive"
    GOOGLE_DRIVE = "google_drive"
    ONEDRIVE = "onedrive"
    SHAREPOINT = "sharepoint"
    DROPBOX = "dropbox"
    CONFLUENCE = "confluence"
    NOTION = "notion"
    GOOGLE_CALENDAR = "google_calendar"


class OccasionKind(StrEnum):
    BIRTHDAY = "BIRTHDAY"
    WORK_ANNIVERSARY = "WORK_ANNIVERSARY"
    WEDDING = "WEDDING"
    NEW_CHILD = "NEW_CHILD"
    HEALTH_FAMILY = "HEALTH_FAMILY"
    CRITICAL_HEALTH = "CRITICAL_HEALTH"
    BEREAVEMENT = "BEREAVEMENT"
    FESTIVAL = "FESTIVAL"


class VocalEpisodeKind(StrEnum):
    MORNING_COMMUTE_3M = "MORNING_COMMUTE_3M"
    WEEKLY_COMMITMENT_RADAR = "WEEKLY_COMMITMENT_RADAR"
    PRE_MEETING_90S = "PRE_MEETING_90S"
    ADHOC_CATCHUP = "ADHOC_CATCHUP"


class AdminOpsAction(StrEnum):
    SEND_REAUTH_LINK = "SEND_REAUTH_LINK"
    RESTART_USER_POLLER = "RESTART_USER_POLLER"


class McpCqrsTier(StrEnum):
    READ = "READ"
    STAGE = "STAGE"
    APPROVE = "APPROVE"


class CardKind(StrEnum):
    REPLY = "REPLY"
    ALERT = "ALERT"
    INFO = "INFO"


class SnoozePreset(StrEnum):
    TODAY_1800 = "TODAY_1800"
    TOMORROW_0900 = "TOMORROW_0900"
    NEXT_MONDAY_0900 = "NEXT_MONDAY_0900"


class OwnerActionKind(StrEnum):
    OPEN = "OPEN"
    DONE = "DONE"
    SNOOZE = "SNOOZE"
    NOT_NEEDED = "NOT_NEEDED"
    THIS_NEEDED_ME = "THIS_NEEDED_ME"
    RELOOK_TRIAGE = "RELOOK_TRIAGE"
    OPEN_SOURCE = "OPEN_SOURCE"
    REPLY_STAGED = "REPLY_STAGED"
    APPROVED = "APPROVED"
    SKIPPED = "SKIPPED"
    STAGE_DESKTOP = "STAGE_DESKTOP"
    HOLDING_REPLY = "HOLDING_REPLY"
    MANUAL_RESOLVE = "MANUAL_RESOLVE"
    MANUAL_SWEEP = "MANUAL_SWEEP"


class LearningMode(StrEnum):
    OFF = "OFF"
    SHADOW = "SHADOW"
    ACTIVE = "ACTIVE"


# ============================================================================
# 5. System-Wide Deterministic Constants (SHARED_01 § 5 & STEP_01 § 2)
# ============================================================================

AadVersionPrefix: Final[str] = "MO2:v1:"
BlobMagicPrefix: Final[bytes] = b"MO2B\x01"
TenantCipherPrefix: Final[str] = "MO2T:v1:"
TenantBlobMagicPrefix: Final[bytes] = b"MO2TB\x01"

BreakGlassAuditEventType: Final[str] = "BREAK_GLASS_CONTINUITY_UNWRAP"

MaxRamFtsChunks: Final[int] = 15_000
MaxRamIndexBytes: Final[int] = 67_108_864
MaxActiveVaultHandles: Final[int] = 25
VaultIdleEvictSeconds: Final[int] = 1_800

QueueLeaseSeconds: Final[int] = 90
QueueMaxAttempts: Final[int] = 5
UndoHoldSeconds: Final[int] = 30
ChatBurstQuietSeconds: Final[int] = 45

TwoLaneMaxLowConcurrency: Final[int] = 2
TwoLanePreemptMs: Final[int] = 15
StaffChaseCutoffBufferMinutes: Final[int] = 60
MaxCommitmentTitleWords: Final[int] = 9

DefaultVolatileTtlHours: Final[int] = 8
CrisisSuppressionDays: Final[int] = 30
WikiStaleDays: Final[int] = 365
DefaultBusinessCutoffHour: Final[int] = 17

BayesianPriorStrengthK: Final[float] = 5.0
StyleLengthMinRatio: Final[float] = 0.70
StyleLengthMaxRatio: Final[float] = 1.30
RrfConstantK: Final[int] = 60
DecayLambdaPerDay: Final[float] = 0.05
DecayRefBoost: Final[float] = 0.25

JevEscalateConfMin: Final[float] = 0.85
JevShortCircuitConfMin: Final[float] = 0.88
JevMarginMin: Final[float] = 0.15
OcrMinConfidence: Final[float] = 0.85
InvoiceAlignMinConfidence: Final[float] = 0.90

PublicWebmailDomains: Final[frozenset[str]] = frozenset(
    {
        "gmail.com",
        "googlemail.com",
        "outlook.com",
        "hotmail.com",
        "live.com",
        "yahoo.com",
        "yahoo.co.in",
        "icloud.com",
        "proton.me",
        "protonmail.com",
        "rediffmail.com",
    }
)

BlockedArchiveExtensions: Final[frozenset[str]] = frozenset(
    {
        ".exe",
        ".bat",
        ".cmd",
        ".com",
        ".scr",
        ".pif",
        ".vbs",
        ".js",
        ".jse",
        ".wsf",
        ".msi",
        ".ps1",
        ".dll",
        ".jar",
        ".hta",
    }
)

__all__ = [
    # Enums
    "PrivacyMode",
    "DekScope",
    "TenantKeyScope",
    "ConnectorAuthMode",
    "OAuthHealthStatus",
    "DpdpConsentMode",
    "ChannelKind",
    "EventDirection",
    "QueueJobKind",
    "QueueJobStatus",
    "PriorityLane",
    "SovereigntyMode",
    "RelationshipTier",
    "RELATIONSHIP_TIER_FORMALITY_RANK",
    "PastDisposition",
    "AliasKind",
    "AliasLinkStatus",
    "ExclusionReason",
    "TeamRelationKind",
    "UiZone",
    "ThreadWorkflowState",
    "ColdSubkind",
    "RecipientRole",
    "RecipientAction",
    "UrgencyTier",
    "BallInCourt",
    "PreT0Bucket",
    "AtomKind",
    "Polarity",
    "EpistemicStatus",
    "TEMPORAL_FACT_EPISTEMIC_ALIASES",
    "AtomRelationKind",
    "FactVolatility",
    "MemoryTier",
    "ProjectStatus",
    "SituationStatus",
    "SituationMutationType",
    "LineageRelationType",
    "EpistemicMode",
    "StanceProvenance",
    "WeighInTrigger",
    "ManagerialMode",
    "CommitmentDirection",
    "CommitmentStatus",
    "ResolutionChannelTag",
    "DeadlineType",
    "EvidenceTier",
    "EVIDENCE_TIER_PRECEDENCE_RANK",
    "GapClass",
    "SenderAmbiguityReason",
    "StaffChaseChannel",
    "StaffChaseStatus",
    "DraftStatus",
    "DraftMode",
    "DraftDispatchMode",
    "UnsharedLinkAction",
    "ComplexityMode",
    "AttachmentSourceKind",
    "ExternalCategory",
    "ExternalProviderKey",
    "OccasionKind",
    "VocalEpisodeKind",
    "AdminOpsAction",
    "McpCqrsTier",
    "CardKind",
    "SnoozePreset",
    "OwnerActionKind",
    "LearningMode",
    # Constants
    "AadVersionPrefix",
    "BlobMagicPrefix",
    "TenantCipherPrefix",
    "TenantBlobMagicPrefix",
    "BreakGlassAuditEventType",
    "MaxRamFtsChunks",
    "MaxRamIndexBytes",
    "MaxActiveVaultHandles",
    "VaultIdleEvictSeconds",
    "QueueLeaseSeconds",
    "QueueMaxAttempts",
    "UndoHoldSeconds",
    "ChatBurstQuietSeconds",
    "TwoLaneMaxLowConcurrency",
    "TwoLanePreemptMs",
    "StaffChaseCutoffBufferMinutes",
    "MaxCommitmentTitleWords",
    "DefaultVolatileTtlHours",
    "CrisisSuppressionDays",
    "WikiStaleDays",
    "DefaultBusinessCutoffHour",
    "BayesianPriorStrengthK",
    "StyleLengthMinRatio",
    "StyleLengthMaxRatio",
    "RrfConstantK",
    "DecayLambdaPerDay",
    "DecayRefBoost",
    "JevEscalateConfMin",
    "JevShortCircuitConfMin",
    "JevMarginMin",
    "OcrMinConfidence",
    "InvoiceAlignMinConfidence",
    "PublicWebmailDomains",
    "BlockedArchiveExtensions",
]
