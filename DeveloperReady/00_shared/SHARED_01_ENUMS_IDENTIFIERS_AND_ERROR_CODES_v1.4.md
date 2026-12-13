# Reusable Shared Spec 01 — Canonical Enums, Constants & Error Codes (`v1.4`)

```text
Document ID : DEV-SHARED-01-ENUMS-ERRORS-V1
Version     : 1.4.0 (v2.0.9: pins CardKind, SnoozePreset, LearningMode & OwnerActionKind incl. RELOOK_TRIAGE; prev 1.3.0: Canonical frozen enums, constants & error codes; pins OAuthHealthStatus & BreakGlassAuditEventType)
Reused In   : Passes 1, 2, 3A, 3B, 4A, 4B, 4C, 5A, 5B
Target Code : mail_organizer_v1/contracts/enums.py , mail_organizer_v1/contracts/errors.py
Rule        : Every database column, DTO, algorithm, and UI route MUST use these exact StrEnum literals.
```

---

## 1. Privacy, Crypto, Connector Auth, Health, Channel & Queue Enums (`contracts/enums.py`)

| Enum Class (`StrEnum`) | Exact Allowed String Literals |
| :--- | :--- |
| `PrivacyMode` | `"MODE_A_STRICT_ZERO_KNOWLEDGE"`, `"MODE_B_AUDITED_CONTINUITY_ESCROW"` |
| `DekScope` | `"WORK"`, `"PERSONAL"` |
| `TenantKeyScope` | `"TENANT_SECRET"`, `"TENANT_KNOWLEDGE"` |
| `ConnectorAuthMode` | `"USER_OAUTH"`, `"SERVICE_PAT"` |
| `OAuthHealthStatus` | `"UNLINKED"`, `"LINKED"`, `"TOKEN_EXPIRED"`, `"REAUTH_REQUIRED"` |
| `DpdpConsentMode` | `"ALL_PARTY_CONSENT"`, `"TWO_PARTY_EXPLICIT_NOTICE"` |
| `ChannelKind` | `"EMAIL"`, `"WHATSAPP"`, `"VOICE_CALL"`, `"MEETING_AUDIO"`, `"CALENDAR"`, `"WHATSAPP_ZIP"`, `"EXTERNAL_APP"` |
| `EventDirection` | `"INBOUND"`, `"OUTBOUND"`, `"SMB_ECHO"` |
| `QueueJobKind` | `"BOOTSTRAP"`, `"GMAIL_DELTA"`, `"WA_INBOUND"`, `"CALL_TRANSCRIPT"`, `"MEETING_TRANSCRIPT"`, `"WA_ZIP_IMPORT"`, `"EXT_WEBHOOK"` |
| `QueueJobStatus` | `"PENDING"`, `"RUNNING"`, `"RETRY_BACKOFF"`, `"DONE"`, `"DEAD_LETTER"` |
| `PriorityLane` | `"HIGH"`, `"LOW"` |
| `SovereigntyMode` | `"PLATFORM_MANAGED"`, `"CUSTOMER_BYOK"`, `"LOCAL_AIRGAPPED"` |

---

## 2. Contact, Identity, Role, Triage & Thread Workflow Enums

| Enum Class (`StrEnum`) | Exact Allowed String Literals |
| :--- | :--- |
| `RelationshipTier` | `"OFFICIAL"`, `"VIP"`, `"CLIENT"`, `"VENDOR"`, `"STAFF"`, `"UNSCREENED"`, `"BULK_SWEEP"` *(Formality Rank: `OFFICIAL=5 > VIP=4 > CLIENT=3 > VENDOR=2 > STAFF=1`)* |
| `PastDisposition` | `"UNKNOWN"`, `"ENGAGED_CONSTRUCTIVE"`, `"DECLINED_UNSUBSCRIBED"`, `"AUTO_OOO"` |
| `AliasKind` | `"EMAIL"`, `"PHONE_E164"`, `"CRM_ID"` |
| `AliasLinkStatus` | `"VERIFIED_EXACT"`, `"CONFIRMED_BY_USER"`, `"QUARANTINED_JOB_MOVE"`, `"HANDLE_COLLISION"` |
| `ExclusionReason` | `"RECYCLED_SIM"`, `"SHARED_DESK_PHONE"`, `"HOMONYM"` |
| `TeamRelationKind` | `"SUBORDINATE"`, `"PEER"`, `"MANAGER"` |
| `UiZone` | `"ACTION_QUEUE"`, `"BRIEFING_WAITING"`, `"AUTO_SWEPT"`, `"COLD_SCREENER"` |
| `ThreadWorkflowState` | `"PENDING_BOOTSTRAP_GATE"`, `"TRIAGED_PENDING_DEEP_SYNTHESIS"`, `"NEEDS_DECISION"`, `"AWAITING_INTERNAL_INPUT"`, `"PENDING_CONTACT_DISAMBIGUATION"`, `"READY_TO_SEND"`, `"SENT_WAITING_THEM"`, `"RESOLVED"`, `"SWEPT"` |
| `ColdSubkind` | `"KNOWN"`, `"PRIORITY_COLD_INBOUND"`, `"COLD_SOLICITATION"` |
| `RecipientRole` | `"PRIMARY"`, `"COLLABORATOR"`, `"SUBORDINATE_OWNED"`, `"OBSERVER_CC"` |
| `RecipientAction` | `"DECIDE_APPROVE"`, `"ANSWER_QUESTION"`, `"COMMIT_DELIVERABLE"`, `"DELEGATE_OR_CHASE"`, `"CASCADE_TO_TEAM"`, `"WEIGH_IN_TIEBREAK"`, `"REVIEW_DOCUMENT"`, `"ACKNOWLEDGE_RECEIPT"`, `"READ_KEEP_REF"`, `"ARCHIVE_IGNORE"` |
| `UrgencyTier` | `"CRITICAL_CUTOFF"`, `"HIGH"`, `"NORMAL"`, `"LOW"` |
| `BallInCourt` | `"USER"`, `"COUNTERPARTY"`, `"DELEGATEE"`, `"NONE"` |
| `PreT0Bucket` | `"CLOSED_HISTORICAL"`, `"RECENT_HIGH_INFLOW_ACTIVE_1_TO_14D"`, `"MID_WINDOW_ONGOING_FOLLOWUP_15_TO_30D"`, `"LONG_RUNNING_MULTIPHASE_OPEN_31_TO_90D"`, `"BURIED_UNCLOSED_FORGOTTEN_15_TO_90D"`, `"INTENTIONALLY_IGNORED_COLD_1_TO_90D"` |

---

## 3. Semantic Atom, Situation, Stance, Fact & Commitment Enums

| Enum Class (`StrEnum`) | Exact Allowed String Literals |
| :--- | :--- |
| `AtomKind` | `"COMMITMENT"`, `"FACT"`, `"DECISION"`, `"CONSTRAINT"`, `"ISSUE"`, `"RESOLUTION"`, `"MANUAL_NOTE"` |
| `Polarity` | `"AFFIRMED"`, `"NEGATED"`, `"CONDITIONAL"` |
| `EpistemicStatus` | `"AUTHORITATIVE"`, `"PROPOSED"`, `"DISPUTED"`, `"UNAUTHORIZED_PENDING_RATIFICATION"` *(Maps `TemporalFact` aliases `AUTHORITATIVE_DECISION -> AUTHORITATIVE`, `PROPOSED_UNDECIDED -> PROPOSED`, `DISPUTED_CLAIM -> DISPUTED`)* |
| `AtomRelationKind` | `"SUPERSEDES"`, `"CONFLICTS_WITH"`, `"SUPPORTS"`, `"RESOLVES_ISSUE"`, `"PREREQUISITE_FOR"` |
| `FactVolatility` | `"DURABLE_CONTRACT"`, `"VOLATILE_LIVE_STATE"` |
| `MemoryTier` | `"HOT_ACTIVE"`, `"WARM_RECENT"`, `"CONDENSED_ARCHIVE"` |
| `ProjectStatus` | `"ACTIVE"`, `"ON_HOLD"`, `"COMPLETED"`, `"CONDENSED_ARCHIVE"` |
| `SituationStatus` | `"ACTIVE"`, `"CONTESTED"`, `"AMBIGUOUS_DUPLICATE_OR_NEW"`, `"PENDING_REVOCATION_CONFIRM"`, `"UNVERIFIED_THIRD_PARTY_REVOCATION"`, `"RESOLVED"`, `"REVOKED"`, `"SUPERSEDED_BY_CHAIN"` |
| `SituationMutationType` | `"NEW_SITUATION"`, `"CORROBORATES_EXISTING"`, `"AMBIGUOUS_DUPLICATE_OR_NEW"`, `"ADDITIVE_EXTENSION"`, `"PARAMETER_REVISION"`, `"REVOKES_TERMINATES"`, `"REVOKES_AND_SPAWNS_SUCCESSOR"`, `"SPLIT_FROM"`, `"FORWARDED_COPY"` |
| `LineageRelationType` | `"EXTENDS"`, `"REVOKES_AND_SUCCEEDS"`, `"SPLIT_FROM"` |
| `EpistemicMode` | `"MERE_INFORMATION"`, `"OPINION_PROPOSAL"`, `"QUESTION"`, `"OBJECTION"`, `"TENTATIVE_CONSENSUS"`, `"BINDING_DECISION"` |
| `StanceProvenance` | `"DIRECT"`, `"QUOTED_UNVERIFIED"` |
| `WeighInTrigger` | `"NONE"`, `"W1_OWNED_SCOPE"`, `"W2_PEER_DEADLOCK"`, `"W3_AUTHORITY_BREACH"`, `"W4_FACT_CONTRADICTION"`, `"W5_EXEC_ESCALATION"` |
| `ManagerialMode` | `"NONE"`, `"M1_QUIET_WATCH"`, `"M2_NO_REPLY_SLA"`, `"M3_OOO_INTERCEPT"`, `"M4_CAP_EXCEEDED"`, `"M5_FACT_RESCUE"`, `"M6_VIP_HOSTILE_HOLD"`, `"M7_MULTI_OWNER_ASSIGN"` |
| `CommitmentDirection` | `"OWED_BY_ME"`, `"OWED_TO_ME"`, `"DELEGATED_WATCHING"` |
| `CommitmentStatus` | `"PENDING_BOOT_CONFIRM"`, `"PENDING_CONTACT_DISAMBIGUATION"`, `"REQUESTED"`, `"TRIGGER_CONDITION_PENDING"`, `"COMMITTED"`, `"PARTIAL_OPEN"`, `"BLOCKED_BY_ME"`, `"BLOCKED_BY_THEM"`, `"DEFECT_REJECTED_REOPENED"`, `"PENDING_REVOCATION_CONFIRM"`, `"FULFILLED"`, `"SUPERSEDED"`, `"CANCELLED"`, `"CLOSED_OFFLINE"` |
| `ResolutionChannelTag` | `"EMAIL"`, `"WHATSAPP"`, `"VOICE_CALL"`, `"MEETING_AUDIO"`, `"CONFIRMED_OFF_THREAD"`, `"JIRA"`, `"LINEAR"`, `"ASANA"`, `"CLICKUP"` |
| `DeadlineType` | `"HARD_SLA"`, `"SOFT_ESTIMATE"`, `"IMPLICIT_STALE"` |

---

## 4. Gap, Drafting, Connectors, Occasion, Vocal, Admin & MCP Enums

| Enum Class (`StrEnum`) | Exact Allowed String Literals |
| :--- | :--- |
| `EvidenceTier` | `"G1_WRITTEN_THREAD"`, `"G2_CALL_OR_MEETING"`, `"G3_WHATSAPP_OR_ZIP"`, `"K1_APPROVED_WIKI_SOP"`, `"QUOTED_UNVERIFIED"` *(Precedence: `G1..G3 > K1 > QUOTED_UNVERIFIED`)* |
| `GapClass` | `"RESOLVED_FROM_MEMORY"`, `"O1_STAFF_DELEGATE_GAP"`, `"O2_UNCAPTURABLE_EXTERNAL_REF"`, `"O3_OWNER_DECISION_REQUIRED"`, `"SENDER_AMBIGUITY"` |
| `SenderAmbiguityReason` | `"MISSING_PROMISED_ATTACHMENT"`, `"CLOUD_LINK_NO_ACCESS"`, `"ATTACHMENT_REVISION_MISMATCH"`, `"UNDERSPECIFIED_ASK"` |
| `StaffChaseChannel` | `"WHATSAPP"`, `"INTERNAL_EMAIL"` |
| `StaffChaseStatus` | `"STAGED_AWAITING_TAP"`, `"PENDING_REPLY"`, `"AMBIGUOUS_DISAMBIG"`, `"AMOUNT_MISMATCH_HOLD"`, `"ANSWERED"`, `"ESCALATED_TIMEOUT"`, `"CANCELLED"` |
| `DraftStatus` | `"STAGED"`, `"UNDO_HOLD"`, `"QUEUED_OUTBOX"`, `"SENT"`, `"NATIVE_DRAFT_STAGED"`, `"SUPERSEDED_BY_EXTERNAL_SEND"`, `"DRAFT_GENERATION_FAILED"` |
| `DraftMode` | `"FULL_PROSE_DRAFT"`, `"OWNER_WORDS_TALKING_POINTS"`, `"TEAM_CASCADE_REWORD"`, `"OCCASION_PERSONAL_NOTE"` |
| `DraftDispatchMode` | `"SEND_30S_UNDO"`, `"STAGE_NATIVE_DRAFT"` |
| `UnsharedLinkAction` | `"BLOCK_AWAITING_CHOICE"`, `"OPEN_DRIVE_SHARING_SETTINGS"`, `"ATTACH_EXPORTED_PDF_COPY"`, `"SEND_LINK_ANYWAY"` |
| `ComplexityMode` | `"MOBILE_1TAP_SAFE"`, `"VISUAL_CROP_REVIEW_REQUIRED"`, `"HIGH_DELTA_ROLLUP"`, `"LAPTOP_HANDOFF_REQUIRED"` |
| `AttachmentSourceKind` | `"MIME"`, `"GDRIVE"`, `"ONEDRIVE"`, `"SHAREPOINT"`, `"DROPBOX"`, `"ZIP_MEMBER"` |
| `ExternalCategory` | `"PM_TRACKER"`, `"CRM_SYSTEM"`, `"CLOUD_DRIVE"`, `"KNOWLEDGE_WIKI"` |
| `ExternalProviderKey` | `"jira"`, `"linear"`, `"asana"`, `"clickup"`, `"salesforce"`, `"hubspot"`, `"zoho_crm"`, `"pipedrive"`, `"google_drive"`, `"onedrive"`, `"sharepoint"`, `"dropbox"`, `"confluence"`, `"notion"`, `"google_calendar"` |
| `OccasionKind` | `"BIRTHDAY"`, `"WORK_ANNIVERSARY"`, `"WEDDING"`, `"NEW_CHILD"`, `"HEALTH_FAMILY"`, `"CRITICAL_HEALTH"`, `"BEREAVEMENT"`, `"FESTIVAL"` |
| `VocalEpisodeKind` | `"MORNING_COMMUTE_3M"`, `"WEEKLY_COMMITMENT_RADAR"`, `"PRE_MEETING_90S"`, `"ADHOC_CATCHUP"` |
| `AdminOpsAction` | `"SEND_REAUTH_LINK"`, `"RESTART_USER_POLLER"` |
| `McpCqrsTier` | `"READ"`, `"STAGE"`, `"APPROVE"` |
| `CardKind` | `"REPLY"`, `"ALERT"`, `"INFO"` |
| `SnoozePreset` | `"TODAY_1800"`, `"TOMORROW_0900"`, `"NEXT_MONDAY_0900"` |
| `LearningMode` | `"OFF"`, `"SHADOW"`, `"ACTIVE"` |
| `OwnerActionKind` | `"OPEN"`, `"DONE"`, `"SNOOZE"`, `"NOT_NEEDED"`, `"THIS_NEEDED_ME"`, `"RELOOK_TRIAGE"`, `"OPEN_SOURCE"`, `"REPLY_STAGED"`, `"APPROVED"`, `"SKIPPED"`, `"STAGE_DESKTOP"`, `"HOLDING_REPLY"`, `"MANUAL_RESOLVE"`, `"MANUAL_SWEEP"` |

---

## 5. System-Wide Deterministic Constants & Typed HTTP Exceptions (`contracts/errors.py`)

- **Frozen String & Numeric Constants:**
  - `AadVersionPrefix = "MO2:v1:"`, `BlobMagicPrefix = b"MO2B\x01"`, `TenantCipherPrefix = "MO2T:v1:"`
  - `BreakGlassAuditEventType = "BREAK_GLASS_CONTINUITY_UNWRAP"`
  - `MaxRamFtsChunks = 15_000`, `MaxRamIndexBytes = 67_108_864` (`64 MB`), `MaxActiveVaultHandles = 25`, `VaultIdleEvictSeconds = 1_800`
  - `QueueLeaseSeconds = 90`, `QueueMaxAttempts = 5`, `UndoHoldSeconds = 30`, `ChatBurstQuietSeconds = 45`
  - `TwoLaneMaxLowConcurrency = 2`, `TwoLanePreemptMs = 15`, `StaffChaseCutoffBufferMinutes = 60`, `MaxCommitmentTitleWords = 9`
  - `DefaultVolatileTtlHours = 8`, `CrisisSuppressionDays = 30`, `WikiStaleDays = 365`, `DefaultBusinessCutoffHour = 17`
  - `BayesianPriorStrengthK = 5.0`, `StyleLengthMinRatio = 0.70`, `StyleLengthMaxRatio = 1.30`, `RrfConstantK = 60`, `DecayLambdaPerDay = 0.05`, `DecayRefBoost = 0.25`
  - `JevEscalateConfMin = 0.85`, `JevShortCircuitConfMin = 0.88`, `JevMarginMin = 0.15`, `OcrMinConfidence = 0.85`, `InvoiceAlignMinConfidence = 0.90`
  - `PublicWebmailDomains = frozenset({"gmail.com", "googlemail.com", "outlook.com", "hotmail.com", "live.com", "yahoo.com", "yahoo.co.in", "icloud.com", "proton.me", "protonmail.com", "rediffmail.com"})`
  - `BlockedArchiveExtensions = frozenset({".exe", ".bat", ".cmd", ".com", ".scr", ".pif", ".vbs", ".js", ".jse", ".wsf", ".msi", ".ps1", ".dll", ".jar", ".hta"})`
- **Typed Exceptions & Exact HTTP Status Mapping:**
  - `VaultIntegrityOrTamperError` $\to$ `HTTP 500`
  - `PrivacyScopeSealedError`, `ConsentRequiredError`, `MissingApprovalSignatureError` $\to$ **`HTTP 403`**
  - `InvalidHandoverPayloadError`, `BccReplyLeakBlockedError`, `MissingPromisedAttachmentError`, `UnsharedExternalLinkBlockedError`, `CrmExportPrivacyBlockedError` $\to$ **`HTTP 422`**
  - `StaleDraftVersionConflictError` $\to$ **`HTTP 409`**
  - `ConnectorCircuitOpenError` $\to$ Non-blocking degraded fallback.
