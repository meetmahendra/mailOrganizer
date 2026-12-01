# Reusable Shared Spec 02 — Frozen DTO Envelopes & Deterministic Clock (`v1.2`)

```text
Document ID : DEV-SHARED-02-DTOS-CLOCK-V1
Version     : 1.2.0 (Canonical frozen DTOs: includes draft_mode, workflow_state, allow_reply_all,
              unshared_cloud_link_warning, & believed_by_contact_ids for 100% JRN assertion parity)
Reused In   : Passes 1, 2, 3A, 3B, 4A, 4B, 4C, 5A, 5B
Target Code : mail_organizer_v1/contracts/{envelopes.py, privacy.py, clock.py}
Rule        : Every DTO inherits BaseModel with model_config = ConfigDict(frozen=True, extra="forbid").
```

---

## 1. Deterministic Time Seam (`contracts/clock.py`)

| Symbol | Signature & Contract |
| :--- | :--- |
| `ClockPort` (`Protocol`) | `def now_utc(self) -> datetime: ...` *(Always timezone-aware `timezone.utc`; `0` direct `datetime.now()` calls permitted anywhere in `domain/`, `cognition/`, `drafting/`, `orchestrator/`, or `surfaces/`.)* |
| `SystemUtcClock` | Production implementation returning `datetime.now(timezone.utc)`. |
| `ManualSteppingClock` | Test implementation with `advance(seconds: float) -> datetime` and `set_utc(dt: datetime) -> None`. |

---

## 2. Privacy, Vault Header & Handover Envelopes (`contracts/privacy.py`)

| Frozen Pydantic Model | Exact Fields (`name: type`) |
| :--- | :--- |
| `AadCoordinates` | `tenant_id: str`, `user_id: int`, `table_name: str`, `row_pk: str`, `column_name: str`, `dek_scope: DekScope` |
| `TenantAadCoordinates` | `tenant_id: str`, `table_name: str`, `row_pk: str`, `column_name: str`, `key_scope: TenantKeyScope` |
| `UnlockedVaultKeys` | `tenant_id: str`, `user_id: int`, `privacy_mode: PrivacyMode`, `dek_work: bytes`, `dek_personal: bytes \| None`, `k_hmac: bytes`, `is_break_glass_handover: bool = False`, `lease_expires_utc: datetime \| None = None` |
| `ContinuityHandoverRequest` | `tenant_id: str`, `admin_user_id: int`, `target_user_id: int`, `backup_assignee_email: str`, `reason_code: str`, `ticket_reference: str` |
| `ConsentProofEnvelope` | `channel: ChannelKind`, `external_ref_id: str`, `policy_mode: DpdpConsentMode`, `all_parties_consented: bool`, `proof_payload_sha256: str`, `recorded_at_utc: datetime` |

---

## 3. Normalized Ingress, Quote & Attachment DTOs (`contracts/envelopes.py`)

| Frozen Pydantic Model | Exact Fields (`name: type`) |
| :--- | :--- |
| `RawIngressEnvelope` | `tenant_id: str`, `user_id: int`, `channel: ChannelKind`, `external_msg_id: str`, `external_thread_id: str`, `direction: EventDirection`, `sender_handle: str`, `sender_display_name: str`, `to_handles: tuple[str, ...]`, `cc_handles: tuple[str, ...]`, `bcc_detected: bool`, `reply_to_handle: str \| None`, `in_reply_to_msg_id: str \| None`, `headers_map: dict[str, str]`, `spf_dkim_status: str`, `subject: str`, `body_text: str`, `occurred_at_utc: datetime`, `attachments: tuple[AttachmentMetaDto, ...] = ()` |
| `HistoricalQuoteSegment` | `turn_index: int`, `speaker_handle: str \| None`, `speaker_name: str \| None`, `quoted_timestamp_raw: str \| None`, `body_clean: str`, `provenance: StanceProvenance = StanceProvenance.QUOTED_UNVERIFIED` |
| `QuoteStripResult` | `authored_body_clean: str`, `boilerplate_weight: float`, `recovered_prior_segments: tuple[HistoricalQuoteSegment, ...]`, `root_claim_hash: str`, `is_pure_forward: bool` |
| `CanonicalQuantitySpan` | `raw_span: str`, `numeric_value: float`, `currency_or_unit: str \| None`, `char_start: int`, `char_end: int` |
| `CanonicalDateSpan` | `raw_span: str`, `resolved_utc: datetime`, `local_tz: str`, `is_time_defaulted_17h: bool` |
| `AttachmentMetaDto` | `vault_file_id: str`, `sha256_hash: str`, `source_kind: AttachmentSourceKind`, `filename: str`, `mime_type: str`, `byte_size: int`, `cloud_url: str \| None`, `ocr_confidence: float`, `alignment_confidence: float`, `arithmetic_verified: bool`, `is_password_protected: bool`, `is_blocked_extension: bool`, `table_row_count: int`, `extracted_summary: str`, `visual_crop_png_bytes: bytes \| None = None` |

---

## 4. Semantic Atom, Graph, Fact, Commitment & Search DTOs

| Frozen Pydantic Model | Exact Fields (`name: type`) |
| :--- | :--- |
| `SemanticAtomDto` | `atom_id: str`, `project_id: str \| None`, `situation_id: str \| None`, `source_event_id: str`, `speaker_contact_id: str \| None`, `dek_scope: DekScope`, `atom_kind: AtomKind`, `polarity: Polarity`, `epistemic_status: EpistemicStatus`, `volatility_class: FactVolatility`, `freshness_ttl_hours: int \| None`, `memory_tier: MemoryTier`, `activation_score: float`, `entity_slot_key: str`, `cnt_baseline_value: str \| None`, `rev_current_value: str`, `citation_prose_atom: str`, `evidence_quote_span: str`, `believed_by_contact_ids: tuple[str, ...] = ()`, `valid_from_utc: datetime`, `valid_until_utc: datetime \| None` |
| `CntRevDiffRow` | `slot_label: str`, `cnt_baseline: str`, `rev_current: str`, `delta_summary: str`, `source_citation: str` |
| `HybridSearchHit` | `item_id: str`, `item_kind: str`, `evidence_tier: EvidenceTier`, `situation_id: str \| None`, `rrf_score: float`, `title_text: str`, `snippet_text: str`, `valid_from_utc: datetime`, `is_stale_volatile: bool`, `is_stale_wiki: bool` |
| `CommitmentDto` | `commitment_id: str`, `atom_id: str`, `situation_id: str \| None`, `project_id: str \| None`, `thread_id: str \| None`, `dek_scope: DekScope`, `direction: CommitmentDirection`, `counterparty_contact_id: str \| None`, `delegate_contact_id: str \| None`, `creditor_contact_id: str \| None`, `sponsor_user_id: int \| None`, `status: CommitmentStatus`, `polarity: Polarity`, `deadline_type: DeadlineType`, `prerequisite_commitment_id: str \| None`, `due_offset_workdays: int \| None`, `counterparty_tz: str`, `due_at_utc: datetime \| None`, `title_short: str` *(`<= 9` words enforced)*, `evidence_quote: str`, `resolved_by_channel: str \| None = None` |
| `RevocationChecklistItem` | `commitment_id: str`, `title_short: str`, `recommended_action: str` (`"CANCEL" \| "KEEP_OPEN"`), `owner_selected_keep: bool \| None = None` |

---

## 5. Tri-Engine Cognition, Gap, Drafting & Surface Card DTOs

| Frozen Pydantic Model | Exact Fields (`name: type`) |
| :--- | :--- |
| `JevTriageResult` | `recipient_role: RecipientRole`, `recipient_action: RecipientAction`, `urgency_tier: UrgencyTier`, `dek_scope: DekScope`, `cold_subkind: ColdSubkind`, `tone_flag: str`, `min_confidence: float`, `min_top2_margin: float`, `escalate_to_sys2: bool`, `short_circuit_sys2: bool` |
| `RedactedStaffAskSpec` | `chase_id: str`, `barrier_group_id: str \| None`, `delegate_contact_id: str`, `delivery_channel: StaffChaseChannel`, `redacted_question_1line: str`, `forbidden_terms_stripped: tuple[str, ...]`, `sla_cutoff_utc: datetime` |
| `VoiceGistPill` | `pill_id: str`, `label_short: str`, `clause_directive: str`, `enabled: bool = True` |
| `StagedDraftDto` | `draft_id: str`, `thread_id: str`, `draft_version: int`, `status: DraftStatus`, `draft_mode: DraftMode`, `dispatch_mode: DraftDispatchMode`, `to_handles: tuple[str, ...]`, `cc_handles: tuple[str, ...]`, `subject: str`, `body_text: str`, `voice_gist_pills: tuple[VoiceGistPill, ...]`, `track_changes_html_tokens: tuple[dict[str, str], ...]`, `readback_chips: tuple[dict[str, str], ...]`, `attached_vault_ids: tuple[str, ...]`, `mixed_domain_warning: bool`, `unshared_cloud_link_warning: bool`, `unshared_drive_urls: tuple[str, ...]`, `send_after_utc: datetime \| None` |
| `DecisionCardViewModel` | `thread_id: str`, `situation_id: str \| None`, `ui_zone: UiZone`, `workflow_state: ThreadWorkflowState`, `urgency_tier: UrgencyTier`, `complexity_mode: ComplexityMode`, `is_bcc_recipient: bool`, `allow_reply_all: bool`, `allow_one_tap_approve: bool`, `ball_in_court: BallInCourt`, `loss_aversion_banner: str \| None`, `crm_context_strip: str \| None`, `cnt_rev_rows: tuple[CntRevDiffRow, ...]`, `gap_items: tuple[dict[str, str], ...]`, `one_tap_staff_asks: tuple[RedactedStaffAskSpec, ...]`, `revocation_checklist: tuple[RevocationChecklistItem, ...]`, `staged_draft: StagedDraftDto \| None` |
