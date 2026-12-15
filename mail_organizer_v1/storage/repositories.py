# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Typed Zero-Plaintext Encrypted Vault Repositories (`STEP_02` § 5).

Covers all 26 per-user `vault.db` SQLite tables under `MO2:v1:` / `MO2B\\x01` AES-256-GCM AAD:
- `VaultProfileAndConsentRepo` (`mo2_vault_header`, `mo2_user_profiles`, `mo2_user_connector_accounts`,
  `mo2_contrastive_profiles`, `mo2_consent_audit`)
- `ContactAndIdentityRepo` (`self_aliases` owner exclusion guard, aliases, negative exclusions,
  team overlay, homonym candidate lookup)
- `ProjectAndSituationRepo` (projects, situations, lineage edges, chronological actor stances)
- `ThreadAndEventRepo` (threads, omnichannel interaction events, root-claim deduplication)
- `SemanticAtomAndFactRepo` (bi-temporal atoms, `believed_by_enc`, `SUPERSEDES` closing,
  temporal facts, activation decay)
- `CommitmentAndOccasionRepo` (`<= 9` word title guard, Mode B `WORK`-only hard filter,
  continuity reassignment, occasion & 30-day crisis suppression)
- `AttachmentAndExtLinkRepo` (encrypted blobs/crops, external Jira/CRM/Drive links, personal K1 chunks)
- `DraftAndChaseRepo` (versioned staged drafts, atomic SQL ETag CAS raising `409`
  `StaleDraftVersionConflictError`, external-send invalidation, staff chase barrier groups)
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from datetime import datetime, timedelta
import json
import math
from typing import Any, Final
import uuid

import numpy as np
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.orm import Session

from core_platform.app.common.phone_validator import (
    is_valid_phone_number,
    normalize_phone_number,
)

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    AliasKind,
    AliasLinkStatus,
    AtomKind,
    AtomRelationKind,
    AttachmentSourceKind,
    BallInCourt,
    CardKind,
    ChannelKind,
    CommitmentDirection,
    CommitmentStatus,
    CrisisSuppressionDays,
    DeadlineType,
    DecayLambdaPerDay,
    DecayRefBoost,
    DekScope,
    DpdpConsentMode,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EpistemicMode,
    EpistemicStatus,
    EventDirection,
    EvidenceTier,
    ExclusionReason,
    ExternalProviderKey,
    FactVolatility,
    LineageRelationType,
    ManagerialMode,
    MaxCommitmentTitleWords,
    MemoryTier,
    OAuthHealthStatus,
    OccasionKind,
    OwnerActionKind,
    PastDisposition,
    Polarity,
    PreT0Bucket,
    PrivacyMode,
    ProjectStatus,
    RecipientAction,
    RecipientRole,
    RelationshipTier,
    SituationStatus,
    SnoozePreset,
    StaffChaseChannel,
    StaffChaseStatus,
    StanceProvenance,
    TeamRelationKind,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import (
    AttachmentMetaDto,
    CntRevDiffRow,
    CommitmentDto,
    CorroboratingTimelineItemDto,
    HybridSearchHit,
    KnowledgeChunkDto,
    RedactedStaffAskSpec,
    SemanticAtomDto,
    StagedDraftDto,
    VoiceGistPill,
    dedup_repeated_text_block,
    extract_topic_slot_facets,
    format_unified_drafting_context_xml,
    is_automated_system_notice_text,
    is_trivial_chat_ack_noise,
    select_winning_active_atoms,
    slot_matches_facets,
    transcript_has_facet_parameter,
)
from mail_organizer_v1.contracts.errors import (
    PrivacyScopeSealedError,
    StaleDraftVersionConflictError,
    VaultIntegrityOrTamperError,
)
from mail_organizer_v1.contracts.ports import VaultCipherPort
from mail_organizer_v1.contracts.privacy import (
    AadCoordinates,
    ConsentProofEnvelope,
    UnlockedVaultKeys,
    enforce_dpdp_consent,
    is_public_webmail_domain,
)
from mail_organizer_v1.platform_ext.vault_pool import format_utc_iso, parse_utc_iso
from mail_organizer_v1.storage.ram_search_index import (
    RamHybridSearchIndex,
    RamIndexDocument,
    extract_sparse_tokens,
)
from mail_organizer_v1.storage.vault_models import (
    ActorStanceModel,
    AtomRelationModel,
    AttachmentVaultModel,
    CommitmentModel,
    ConsentAuditModel,
    ContactAliasModel,
    ContactModel,
    ContrastiveProfileModel,
    ExternalLinkModel,
    IdentityExclusionModel,
    InteractionEventModel,
    OccasionEventModel,
    OwnerActionEventModel,
    PersonalKnowledgeChunkModel,
    ProjectModel,
    SemanticAtomModel,
    SituationLineageModel,
    SituationModel,
    StaffChaseModel,
    StagedDraftModel,
    TeamOverlayModel,
    TemporalFactModel,
    ThreadModel,
    UserConnectorAccountModel,
    UserProfileModel,
    VaultHeaderModel,
)

# Backward-compatible alias for HTTP 409 optimistic concurrency conflict
StaleCardVersionError = StaleDraftVersionConflictError

_OPEN_CHASE_STATUSES: Final[tuple[str, ...]] = (
    StaffChaseStatus.STAGED_AWAITING_TAP.value,
    StaffChaseStatus.PENDING_REPLY.value,
    StaffChaseStatus.AMBIGUOUS_DISAMBIG.value,
    StaffChaseStatus.AMOUNT_MISMATCH_HOLD.value,
)

_ACTIVE_DRAFT_STATUSES: Final[tuple[str, ...]] = (
    DraftStatus.STAGED.value,
    DraftStatus.UNDO_HOLD.value,
    DraftStatus.NATIVE_DRAFT_STAGED.value,
    DraftStatus.QUEUED_OUTBOX.value,
)

_CRISIS_OCCASION_KINDS: Final[tuple[str, ...]] = (
    OccasionKind.CRITICAL_HEALTH.value,
    OccasionKind.BEREAVEMENT.value,
    OccasionKind.HEALTH_FAMILY.value,
)


def canonicalize_handle(raw_handle: str) -> str:
    """Canonicalize an email address, E.164 phone number, or external handle."""
    cleaned = raw_handle.strip()
    if "<" in cleaned and ">" in cleaned:
        start = cleaned.rfind("<") + 1
        end = cleaned.rfind(">")
        if end > start:
            cleaned = cleaned[start:end].strip()
    if "@" in cleaned:
        return cleaned.lower()
    if is_valid_phone_number(cleaned):
        return str(normalize_phone_number(cleaned))
    return cleaned.lower()


def _opt_iso(dt: datetime | None) -> str | None:
    return format_utc_iso(dt) if dt is not None else None


def _opt_parse_iso(raw: str | None) -> datetime | None:
    return parse_utc_iso(raw) if raw is not None else None


# ============================================================================
# Frozen Decrypted Repository Record Envelopes
# ============================================================================


class VaultUserProfileRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    user_id: int
    current_title: str
    self_aliases: tuple[str, ...]
    owned_domains: tuple[str, ...]
    cohort_style_priors: dict[str, Any]
    is_solo_operator: bool
    initial_history_id: str | None = None
    last_history_id: str | None = None
    last_wa_inbound_utc: datetime | None = None
    bootstrap_completed_utc: datetime | None = None
    day0_confirmed_utc: datetime | None = None


class UserConnectorAccountRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    account_id: str
    provider_key: ExternalProviderKey
    account_label: str
    oauth_tokens: dict[str, Any]
    granted_scopes: tuple[str, ...]
    token_expires_utc: datetime | None = None
    sync_cursor: str | None = None
    status: OAuthHealthStatus
    updated_at_utc: datetime


class ContrastiveProfileRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    profile_id: str
    positive_exemplars: tuple[str, ...]
    negative_exemplars: tuple[str, ...]
    action_priors: dict[str, Any]
    updated_at_utc: datetime


class ConsentAuditRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    audit_id: str
    channel: ChannelKind
    external_ref_hmac: str
    policy_mode: DpdpConsentMode
    consent_granted: bool
    proof_sha256: str
    recorded_at_utc: datetime


class OwnerActionEventRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: str
    thread_id: str
    action_kind: OwnerActionKind
    card_kind: CardKind
    surface: str
    sender_hmac: str
    domain_hmac: str
    series_key_hmac: str | None = None
    snooze_preset: SnoozePreset | None = None
    time_to_action_ms: int | None = None
    feature_snapshot: dict[str, Any]
    occurred_at_utc: datetime


class ContactAliasRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    alias_id: str
    contact_id: str
    alias_kind: AliasKind
    alias_hmac: str
    alias_value: str
    link_status: AliasLinkStatus
    candidate_meta: dict[str, Any] | None = None
    created_at_utc: datetime


class ContactRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    contact_id: str
    primary_handle: str
    primary_handle_hmac: str
    org_domain_hmac: str | None = None
    display_name: str
    org_name: str | None = None
    role_title: str | None = None
    relationship_tier: RelationshipTier
    is_domain_sweep_rule: bool = False
    past_disposition: PastDisposition = PastDisposition.UNKNOWN
    email_style: dict[str, Any] | None = None
    wa_style: dict[str, Any] | None = None
    learned_nicknames_for_user: tuple[str, ...] = ()
    prev_orgs: tuple[str, ...] = ()
    crm_summary: str | None = None
    crm_cached_at_utc: datetime | None = None
    counterparty_tz: str = "Asia/Kolkata"
    deep_history_checked_utc: datetime | None = None
    aliases: tuple[ContactAliasRecord, ...] = ()


class EffectiveTeamMemberRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    contact_id: str
    display_name: str
    relation_kind: TeamRelationKind
    owned_scopes: tuple[str, ...]
    authority_cap_inr: int | None = None
    escalation_sla_hours: int = 24
    backup_contact_id: str | None = None
    custom_leave: tuple[dict[str, str], ...] = ()


class ProjectRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    project_id: str
    dek_scope: DekScope
    status: ProjectStatus
    memory_tier: MemoryTier
    activation_score: float
    project_name: str
    condensed_digest: str | None = None
    closed_at_utc: datetime | None = None
    updated_at_utc: datetime


class SituationRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    situation_id: str
    project_id: str | None = None
    dek_scope: DekScope
    status: SituationStatus
    canonical_title: str
    anchor_entities: tuple[str, ...]
    indep_corroboration_count: int = 1
    sources_badge: tuple[str, ...]
    last_activity_utc: datetime


class SituationLineageRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    edge_id: str
    parent_situation_id: str
    child_situation_id: str
    relation_type: LineageRelationType
    carryover_summary: str
    created_at_utc: datetime


class ActorStanceRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    stance_id: str
    situation_id: str
    actor_contact_id: str | None = None
    epistemic_mode: EpistemicMode
    provenance: StanceProvenance
    authority_verified: bool = False
    contradicts_stance_id: str | None = None
    stance_summary: str
    asserted_at_utc: datetime


class ThreadRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    thread_id: str
    external_thread_hmac: str
    external_thread_id: str | None = None
    channel: ChannelKind
    project_id: str | None = None
    situation_id: str | None = None
    dek_scope: DekScope
    ui_zone: UiZone
    workflow_state: ThreadWorkflowState
    recipient_action: RecipientAction
    urgency_tier: UrgencyTier
    managerial_mode: ManagerialMode = ManagerialMode.NONE
    ball_in_court: BallInCourt = BallInCourt.USER
    pre_t0_bucket: PreT0Bucket | None = None
    is_bcc_recipient: bool = False
    allow_one_tap_approve: bool = True
    sla_due_utc: datetime | None = None
    resurface_at_utc: datetime | None = None
    desktop_staged_slot_utc: datetime | None = None
    subject: str
    card_summary: str | None = None
    precomputed_diff: str | None = None
    cnt_rev_rows: tuple[CntRevDiffRow, ...] = ()
    loss_aversion_banner: str | None = None
    overlay_meta: dict[str, Any] = Field(default_factory=dict)
    updated_at_utc: datetime


class InteractionEventRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: str
    thread_id: str
    project_id: str | None = None
    situation_id: str | None = None
    external_msg_hmac: str
    root_claim_hash: str
    subthread_bundle_id: str | None = None
    issue_resolution_pair_id: str | None = None
    sender_contact_id: str | None = None
    direction: EventDirection
    channel: ChannelKind
    dek_scope: DekScope
    recipient_role_prior: RecipientRole = RecipientRole.PRIMARY
    tier1_overridden_by_tier2: bool = False
    is_forwarded_copy: bool = False
    spf_dkim_status: str = "PASS"
    occurred_at_utc: datetime
    raw_body: str
    normalized_text: str
    sparse_terms: tuple[str, ...]
    recap_highlights: str | None = None
    recap_topic_minutes: str | None = None
    dense_embedding: tuple[float, ...] | None = None


class TemporalFactRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    fact_id: str
    situation_id: str | None = None
    contact_id: str | None = None
    source_event_id: str
    dek_scope: DekScope
    entity_predicate_hmac: str
    epistemic_status: EpistemicStatus
    volatility_class: FactVolatility
    freshness_ttl_hours: int | None = None
    subject: str
    predicate: str
    value: str
    valid_from_utc: datetime
    valid_until_utc: datetime | None = None
    recorded_at_utc: datetime
    superseded_by_fact_id: str | None = None


class OccasionEventRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    occasion_id: str
    contact_id: str
    dek_scope: DekScope
    occasion_kind: OccasionKind
    consent_confirmed: bool = True
    private_1to1_only: bool = False
    occasion_month_day: str | None = None
    follow_up_at_utc: datetime | None = None
    occurred_at_utc: datetime
    last_wished_year: int | None = None
    context_note: str


class ExternalLinkRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    link_id: str
    local_entity_type: str
    local_entity_id: str
    provider_key: ExternalProviderKey
    external_id_hmac: str
    external_key: str
    external_url: str
    external_status: str | None = None
    sync_etag: str | None = None
    last_synced_utc: datetime


class StaffChaseRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    chase_id: str
    thread_id: str
    barrier_group_id: str | None = None
    staff_contact_id: str
    delivery_channel: StaffChaseChannel
    status: StaffChaseStatus
    redacted_question: str
    answer: str | None = None
    outbound_msg_id: str | None = None
    sla_cutoff_utc: datetime
    created_at_utc: datetime


# ============================================================================
# Shared Base Encrypted Vault Repository
# ============================================================================


class _BaseEncryptedRepo:
    """Common AAD cell encryption, blind-HMAC & Mode B privacy-scope helper."""

    def __init__(
        self,
        session: Session,
        cipher: VaultCipherPort,
        keys: UnlockedVaultKeys,
        *,
        clock: ClockPort | None = None,
        ram_index: RamHybridSearchIndex | None = None,
    ) -> None:
        self._session: Session = session
        self._cipher: VaultCipherPort = cipher
        self._keys: UnlockedVaultKeys = keys
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._ram_index: RamHybridSearchIndex | None = ram_index

    def _now_utc(self) -> datetime:
        now = self._clock.now_utc()
        if self._keys.lease_expires_utc is not None and now >= self._keys.lease_expires_utc:
            raise PrivacyScopeSealedError("Continuity handover lease has expired.")
        return now

    @property
    def _personal_unlocked(self) -> bool:
        return (
            self._keys.dek_personal is not None and not self._keys.is_break_glass_handover
        )

    def _aad(
        self,
        table_name: str,
        row_pk: str,
        column_name: str,
        dek_scope: DekScope = DekScope.WORK,
    ) -> AadCoordinates:
        return AadCoordinates(
            tenant_id=self._keys.tenant_id,
            user_id=self._keys.user_id,
            table_name=table_name,
            row_pk=row_pk,
            column_name=column_name,
            dek_scope=dek_scope,
        )

    def _enc(
        self,
        plaintext: str,
        table_name: str,
        row_pk: str,
        column_name: str,
        dek_scope: DekScope = DekScope.WORK,
    ) -> str:
        _ = self._now_utc()
        return self._cipher.encrypt_text(
            plaintext,
            self._aad(table_name, row_pk, column_name, dek_scope),
            self._keys,
        )

    def _enc_opt(
        self,
        plaintext: str | None,
        table_name: str,
        row_pk: str,
        column_name: str,
        dek_scope: DekScope = DekScope.WORK,
    ) -> str | None:
        if plaintext is None:
            return None
        return self._enc(plaintext, table_name, row_pk, column_name, dek_scope)

    def _dec(
        self,
        ciphertext: str,
        table_name: str,
        row_pk: str,
        column_name: str,
        dek_scope: DekScope = DekScope.WORK,
    ) -> str:
        _ = self._now_utc()
        return self._cipher.decrypt_text(
            ciphertext,
            self._aad(table_name, row_pk, column_name, dek_scope),
            self._keys,
        )

    def _dec_opt(
        self,
        ciphertext: str | None,
        table_name: str,
        row_pk: str,
        column_name: str,
        dek_scope: DekScope = DekScope.WORK,
    ) -> str | None:
        if ciphertext is None:
            return None
        return self._dec(ciphertext, table_name, row_pk, column_name, dek_scope)

    def _enc_blob(
        self,
        raw: bytes,
        table_name: str,
        row_pk: str,
        column_name: str,
        dek_scope: DekScope = DekScope.WORK,
    ) -> bytes:
        _ = self._now_utc()
        return self._cipher.encrypt_blob(
            raw,
            self._aad(table_name, row_pk, column_name, dek_scope),
            self._keys,
        )

    def _dec_blob(
        self,
        cipher_bytes: bytes,
        table_name: str,
        row_pk: str,
        column_name: str,
        dek_scope: DekScope = DekScope.WORK,
    ) -> bytes:
        _ = self._now_utc()
        return self._cipher.decrypt_blob(
            cipher_bytes,
            self._aad(table_name, row_pk, column_name, dek_scope),
            self._keys,
        )

    def _hmac(self, canonical_value: str) -> str:
        return self._cipher.blind_hmac(canonical_value, self._keys.k_hmac)


# ============================================================================
# 0. Vault Profile, Header, Connector Account & Consent Audit Repository
# ============================================================================


class VaultProfileAndConsentRepo(_BaseEncryptedRepo):
    """Encrypted repository for `mo2_vault_header`, `mo2_user_profiles`, connectors & consent."""

    def get_vault_header(self) -> VaultHeaderModel | None:
        return self._session.get(VaultHeaderModel, 1)

    def upsert_vault_header(
        self,
        *,
        privacy_mode: PrivacyMode,
        wrapped_dek_work: bytes,
        wrapped_dek_personal: bytes,
        hmac_salt: bytes,
        created_at_utc: datetime,
        wrapped_dek_work_escrow: bytes | None = None,
        rotated_at_utc: datetime | None = None,
        schema_version: int = 1,
    ) -> VaultHeaderModel:
        if (
            privacy_mode == PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE
            and wrapped_dek_work_escrow is not None
        ):
            raise PrivacyScopeSealedError(
                "MODE_A_STRICT_ZERO_KNOWLEDGE forbids storing wrapped_dek_work_escrow."
            )
        row = self._session.get(VaultHeaderModel, 1)
        if row is None:
            row = VaultHeaderModel(
                singleton_id=1,
                schema_version=schema_version,
                privacy_mode=privacy_mode.value,
                wrapped_dek_work=wrapped_dek_work,
                wrapped_dek_personal=wrapped_dek_personal,
                wrapped_dek_work_escrow=wrapped_dek_work_escrow,
                hmac_salt=hmac_salt,
                created_at_utc=format_utc_iso(created_at_utc),
                rotated_at_utc=_opt_iso(rotated_at_utc),
            )
            self._session.add(row)
        else:
            row.schema_version = schema_version
            row.privacy_mode = privacy_mode.value
            row.wrapped_dek_work = wrapped_dek_work
            row.wrapped_dek_personal = wrapped_dek_personal
            row.wrapped_dek_work_escrow = wrapped_dek_work_escrow
            row.hmac_salt = hmac_salt
            row.rotated_at_utc = _opt_iso(rotated_at_utc)
        self._session.flush()
        return row

    def upsert_user_profile(
        self,
        *,
        current_title: str,
        self_aliases: Sequence[str],
        owned_domains: Sequence[str] = (),
        cohort_style_priors: Mapping[str, Any] | None = None,
        is_solo_operator: bool = False,
        initial_history_id: str | None = None,
        last_history_id: str | None = None,
        last_wa_inbound_utc: datetime | None = None,
        bootstrap_completed_utc: datetime | None = None,
        day0_confirmed_utc: datetime | None = None,
        user_id: int | None = None,
    ) -> VaultUserProfileRecord:
        uid = user_id if user_id is not None else self._keys.user_id
        pk = str(uid)
        norm_aliases = tuple(
            dict.fromkeys(canonicalize_handle(a) for a in self_aliases if a.strip())
        )
        norm_domains = tuple(
            dict.fromkeys(d.strip().lower() for d in owned_domains if d.strip())
        )
        priors_dict = dict(cohort_style_priors) if cohort_style_priors is not None else {}

        title_enc = self._enc(current_title, "mo2_user_profiles", pk, "current_title_enc")
        aliases_enc = self._enc(
            json.dumps(list(norm_aliases)), "mo2_user_profiles", pk, "self_aliases_enc"
        )
        domains_enc = self._enc(
            json.dumps(list(norm_domains)), "mo2_user_profiles", pk, "owned_domains_enc"
        )
        priors_enc = self._enc(
            json.dumps(priors_dict), "mo2_user_profiles", pk, "cohort_style_priors_enc"
        )

        row = self._session.get(UserProfileModel, uid)
        if row is None:
            row = UserProfileModel(
                user_id=uid,
                current_title_enc=title_enc,
                self_aliases_enc=aliases_enc,
                owned_domains_enc=domains_enc,
                cohort_style_priors_enc=priors_enc,
                is_solo_operator=1 if is_solo_operator else 0,
                initial_history_id=initial_history_id,
                last_history_id=last_history_id,
                last_wa_inbound_utc=_opt_iso(last_wa_inbound_utc),
                bootstrap_completed_utc=_opt_iso(bootstrap_completed_utc),
                day0_confirmed_utc=_opt_iso(day0_confirmed_utc),
            )
            self._session.add(row)
        else:
            row.current_title_enc = title_enc
            row.self_aliases_enc = aliases_enc
            row.owned_domains_enc = domains_enc
            row.cohort_style_priors_enc = priors_enc
            row.is_solo_operator = 1 if is_solo_operator else 0
            if initial_history_id is not None:
                row.initial_history_id = initial_history_id
            if last_history_id is not None:
                row.last_history_id = last_history_id
            if last_wa_inbound_utc is not None:
                row.last_wa_inbound_utc = format_utc_iso(last_wa_inbound_utc)
            if bootstrap_completed_utc is not None:
                row.bootstrap_completed_utc = format_utc_iso(bootstrap_completed_utc)
            if day0_confirmed_utc is not None:
                row.day0_confirmed_utc = format_utc_iso(day0_confirmed_utc)
        self._session.flush()
        return self._decode_profile(row)

    def get_user_profile(self, user_id: int | None = None) -> VaultUserProfileRecord | None:
        uid = user_id if user_id is not None else self._keys.user_id
        row = self._session.get(UserProfileModel, uid)
        if row is None:
            return None
        return self._decode_profile(row)

    def get_self_aliases(self) -> frozenset[str]:
        prof = self.get_user_profile(self._keys.user_id)
        if prof is None:
            return frozenset()
        return frozenset(canonicalize_handle(a) for a in prof.self_aliases if a.strip())

    def _decode_profile(self, row: UserProfileModel) -> VaultUserProfileRecord:
        pk = str(row.user_id)
        title = self._dec(row.current_title_enc, "mo2_user_profiles", pk, "current_title_enc")
        aliases_raw = json.loads(
            self._dec(row.self_aliases_enc, "mo2_user_profiles", pk, "self_aliases_enc")
        )
        domains_raw = json.loads(
            self._dec(row.owned_domains_enc, "mo2_user_profiles", pk, "owned_domains_enc")
        )
        priors_raw = json.loads(
            self._dec(
                row.cohort_style_priors_enc, "mo2_user_profiles", pk, "cohort_style_priors_enc"
            )
        )
        return VaultUserProfileRecord(
            user_id=row.user_id,
            current_title=title,
            self_aliases=tuple(str(x) for x in aliases_raw),
            owned_domains=tuple(str(x) for x in domains_raw),
            cohort_style_priors=dict(priors_raw) if isinstance(priors_raw, dict) else {},
            is_solo_operator=bool(row.is_solo_operator),
            initial_history_id=row.initial_history_id,
            last_history_id=row.last_history_id,
            last_wa_inbound_utc=_opt_parse_iso(row.last_wa_inbound_utc),
            bootstrap_completed_utc=_opt_parse_iso(row.bootstrap_completed_utc),
            day0_confirmed_utc=_opt_parse_iso(row.day0_confirmed_utc),
        )

    def upsert_user_connector_account(
        self,
        *,
        provider_key: ExternalProviderKey,
        account_label: str,
        oauth_tokens: Mapping[str, Any],
        granted_scopes: Sequence[str],
        status: OAuthHealthStatus,
        token_expires_utc: datetime | None = None,
        sync_cursor: str | None = None,
        account_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> UserConnectorAccountRecord:
        ts = now_utc if now_utc is not None else self._now_utc()
        existing = self._session.scalar(
            select(UserConnectorAccountModel).where(
                UserConnectorAccountModel.provider_key == provider_key.value
            )
        )
        acc_id = existing.account_id if existing is not None else (account_id or str(uuid.uuid4()))
        label_enc = self._enc(
            account_label, "mo2_user_connector_accounts", acc_id, "account_label_enc"
        )
        tokens_enc = self._enc(
            json.dumps(dict(oauth_tokens)),
            "mo2_user_connector_accounts",
            acc_id,
            "oauth_tokens_enc",
        )
        scopes_enc = self._enc(
            json.dumps(list(granted_scopes)),
            "mo2_user_connector_accounts",
            acc_id,
            "granted_scopes_enc",
        )
        cursor_enc = self._enc_opt(
            sync_cursor, "mo2_user_connector_accounts", acc_id, "sync_cursor_enc"
        )
        if existing is None:
            existing = UserConnectorAccountModel(
                account_id=acc_id,
                provider_key=provider_key.value,
                account_label_enc=label_enc,
                oauth_tokens_enc=tokens_enc,
                granted_scopes_enc=scopes_enc,
                token_expires_utc=_opt_iso(token_expires_utc),
                sync_cursor_enc=cursor_enc,
                status=status.value,
                updated_at_utc=format_utc_iso(ts),
            )
            self._session.add(existing)
        else:
            existing.account_label_enc = label_enc
            existing.oauth_tokens_enc = tokens_enc
            existing.granted_scopes_enc = scopes_enc
            existing.token_expires_utc = _opt_iso(token_expires_utc)
            existing.sync_cursor_enc = cursor_enc
            existing.status = status.value
            existing.updated_at_utc = format_utc_iso(ts)
        self._session.flush()
        return self._decode_connector_account(existing)

    def get_user_connector_account(
        self,
        provider_key: ExternalProviderKey,
    ) -> UserConnectorAccountRecord | None:
        row = self._session.scalar(
            select(UserConnectorAccountModel).where(
                UserConnectorAccountModel.provider_key == provider_key.value
            )
        )
        return self._decode_connector_account(row) if row is not None else None

    def _decode_connector_account(
        self,
        row: UserConnectorAccountModel,
    ) -> UserConnectorAccountRecord:
        aid = row.account_id
        return UserConnectorAccountRecord(
            account_id=aid,
            provider_key=ExternalProviderKey(row.provider_key),
            account_label=self._dec(
                row.account_label_enc, "mo2_user_connector_accounts", aid, "account_label_enc"
            ),
            oauth_tokens=dict(
                json.loads(
                    self._dec(
                        row.oauth_tokens_enc,
                        "mo2_user_connector_accounts",
                        aid,
                        "oauth_tokens_enc",
                    )
                )
            ),
            granted_scopes=tuple(
                str(s)
                for s in json.loads(
                    self._dec(
                        row.granted_scopes_enc,
                        "mo2_user_connector_accounts",
                        aid,
                        "granted_scopes_enc",
                    )
                )
            ),
            token_expires_utc=_opt_parse_iso(row.token_expires_utc),
            sync_cursor=self._dec_opt(
                row.sync_cursor_enc, "mo2_user_connector_accounts", aid, "sync_cursor_enc"
            ),
            status=OAuthHealthStatus(row.status),
            updated_at_utc=parse_utc_iso(row.updated_at_utc),
        )

    def upsert_contrastive_profile(
        self,
        *,
        profile_id: str,
        positive_exemplars: Sequence[str],
        negative_exemplars: Sequence[str],
        action_priors: Mapping[str, Any],
        now_utc: datetime | None = None,
    ) -> ContrastiveProfileRecord:
        ts = now_utc if now_utc is not None else self._now_utc()
        pos_enc = self._enc(
            json.dumps(list(positive_exemplars)),
            "mo2_contrastive_profiles",
            profile_id,
            "positive_exemplars_enc",
        )
        neg_enc = self._enc(
            json.dumps(list(negative_exemplars)),
            "mo2_contrastive_profiles",
            profile_id,
            "negative_exemplars_enc",
        )
        act_enc = self._enc(
            json.dumps(dict(action_priors)),
            "mo2_contrastive_profiles",
            profile_id,
            "action_priors_enc",
        )
        row = self._session.get(ContrastiveProfileModel, profile_id)
        if row is None:
            row = ContrastiveProfileModel(
                profile_id=profile_id,
                positive_exemplars_enc=pos_enc,
                negative_exemplars_enc=neg_enc,
                action_priors_enc=act_enc,
                updated_at_utc=format_utc_iso(ts),
            )
            self._session.add(row)
        else:
            row.positive_exemplars_enc = pos_enc
            row.negative_exemplars_enc = neg_enc
            row.action_priors_enc = act_enc
            row.updated_at_utc = format_utc_iso(ts)
        self._session.flush()
        return self._decode_contrastive(row)

    def get_contrastive_profile(self, profile_id: str) -> ContrastiveProfileRecord | None:
        row = self._session.get(ContrastiveProfileModel, profile_id)
        return self._decode_contrastive(row) if row is not None else None

    def _decode_contrastive(self, row: ContrastiveProfileModel) -> ContrastiveProfileRecord:
        pid = row.profile_id
        return ContrastiveProfileRecord(
            profile_id=pid,
            positive_exemplars=tuple(
                str(x)
                for x in json.loads(
                    self._dec(
                        row.positive_exemplars_enc,
                        "mo2_contrastive_profiles",
                        pid,
                        "positive_exemplars_enc",
                    )
                )
            ),
            negative_exemplars=tuple(
                str(x)
                for x in json.loads(
                    self._dec(
                        row.negative_exemplars_enc,
                        "mo2_contrastive_profiles",
                        pid,
                        "negative_exemplars_enc",
                    )
                )
            ),
            action_priors=dict(
                json.loads(
                    self._dec(
                        row.action_priors_enc,
                        "mo2_contrastive_profiles",
                        pid,
                        "action_priors_enc",
                    )
                )
            ),
            updated_at_utc=parse_utc_iso(row.updated_at_utc),
        )

    def record_consent_audit(
        self,
        consent: ConsentProofEnvelope,
        *,
        audit_id: str | None = None,
    ) -> ConsentAuditRecord:
        """Verify DPDP consent envelope and persist zero-plaintext proof SHA-256."""
        enforce_dpdp_consent(consent)
        aid = audit_id or str(uuid.uuid4())
        ext_hmac = self._hmac(consent.external_ref_id)
        row = ConsentAuditModel(
            audit_id=aid,
            channel=consent.channel.value,
            external_ref_hmac=ext_hmac,
            policy_mode=consent.policy_mode.value,
            consent_granted=1 if consent.all_parties_consented else 0,
            proof_sha256=consent.proof_payload_sha256.strip().lower(),
            recorded_at_utc=format_utc_iso(consent.recorded_at_utc),
        )
        self._session.add(row)
        self._session.flush()
        return ConsentAuditRecord(
            audit_id=row.audit_id,
            channel=ChannelKind(row.channel),
            external_ref_hmac=row.external_ref_hmac,
            policy_mode=DpdpConsentMode(row.policy_mode),
            consent_granted=bool(row.consent_granted),
            proof_sha256=row.proof_sha256,
            recorded_at_utc=parse_utc_iso(row.recorded_at_utc),
        )

    def get_consent_audit_by_ref(self, external_ref_id: str) -> ConsentAuditRecord | None:
        ext_hmac = self._hmac(external_ref_id)
        row = self._session.scalar(
            select(ConsentAuditModel)
            .where(ConsentAuditModel.external_ref_hmac == ext_hmac)
            .order_by(ConsentAuditModel.recorded_at_utc.desc())
        )
        if row is None:
            return None
        return ConsentAuditRecord(
            audit_id=row.audit_id,
            channel=ChannelKind(row.channel),
            external_ref_hmac=row.external_ref_hmac,
            policy_mode=DpdpConsentMode(row.policy_mode),
            consent_granted=bool(row.consent_granted),
            proof_sha256=row.proof_sha256,
            recorded_at_utc=parse_utc_iso(row.recorded_at_utc),
        )


class OwnerActionEventRepo(_BaseEncryptedRepo):
    """Encrypted repository for per-user `mo2_owner_action_events` (`PROC-C10`)."""

    def record_action(
        self,
        *,
        thread_id: str,
        action_kind: OwnerActionKind,
        card_kind: CardKind,
        surface: str,
        sender_handle: str,
        series_key: str | None = None,
        snooze_preset: SnoozePreset | None = None,
        time_to_action_ms: int | None = None,
        feature_snapshot: Mapping[str, Any] | None = None,
        occurred_at_utc: datetime | None = None,
        event_id: str | None = None,
    ) -> OwnerActionEventRecord:
        eid = (event_id or "").strip() or f"oa_{uuid.uuid4().hex[:16]}"
        now_utc = occurred_at_utc if occurred_at_utc is not None else self._clock.now_utc()
        canon_sender = canonicalize_handle(sender_handle or "")
        dom = canon_sender.rsplit("@", 1)[1] if "@" in canon_sender else ""
        s_hmac = self._hmac(canon_sender) if canon_sender else self._hmac("__unknown_sender__")
        d_hmac = self._hmac(dom) if dom else self._hmac("__unknown_domain__")
        sk_hmac = self._hmac(series_key.strip()) if series_key and series_key.strip() else None
        snap = dict(feature_snapshot or {})
        snap_enc = self._enc(
            json.dumps(snap, sort_keys=True, separators=(",", ":")),
            "mo2_owner_action_events",
            eid,
            "feature_snapshot_enc",
            DekScope.WORK,
        )
        row = OwnerActionEventModel(
            event_id=eid,
            thread_id=thread_id,
            action_kind=action_kind.value,
            card_kind=card_kind.value,
            surface=(surface or "mobile").strip().lower()[:32],
            sender_hmac=s_hmac,
            domain_hmac=d_hmac,
            series_key_hmac=sk_hmac,
            snooze_preset=snooze_preset.value if snooze_preset is not None else None,
            time_to_action_ms=int(time_to_action_ms) if time_to_action_ms is not None else None,
            feature_snapshot_enc=snap_enc,
            occurred_at_utc=format_utc_iso(now_utc),
        )
        self._session.add(row)
        self._session.flush()
        return self._decode_event(row)

    def _decode_event(self, row: OwnerActionEventModel) -> OwnerActionEventRecord:
        raw_snap = self._dec(
            row.feature_snapshot_enc,
            "mo2_owner_action_events",
            row.event_id,
            "feature_snapshot_enc",
            DekScope.WORK,
        )
        snap = json.loads(raw_snap) if raw_snap else {}
        return OwnerActionEventRecord(
            event_id=row.event_id,
            thread_id=row.thread_id,
            action_kind=OwnerActionKind(row.action_kind),
            card_kind=CardKind(row.card_kind),
            surface=row.surface,
            sender_hmac=row.sender_hmac,
            domain_hmac=row.domain_hmac,
            series_key_hmac=row.series_key_hmac,
            snooze_preset=SnoozePreset(row.snooze_preset) if row.snooze_preset else None,
            time_to_action_ms=row.time_to_action_ms,
            feature_snapshot=snap if isinstance(snap, dict) else {},
            occurred_at_utc=parse_utc_iso(row.occurred_at_utc),
        )

    def list_events(self, *, thread_id: str | None = None, limit: int = 500) -> list[OwnerActionEventRecord]:
        stmt = select(OwnerActionEventModel)
        if thread_id is not None:
            stmt = stmt.where(OwnerActionEventModel.thread_id == thread_id)
        stmt = stmt.order_by(OwnerActionEventModel.occurred_at_utc.desc()).limit(limit)
        return [self._decode_event(r) for r in self._session.scalars(stmt).all()]

    def count_events(self) -> int:
        from sqlalchemy import func
        val = self._session.scalar(select(func.count(OwnerActionEventModel.event_id)))
        return int(val or 0)


# ============================================================================
# 1. ContactAndIdentityRepo (`STEP_02` § 5)
# ============================================================================


class ContactAndIdentityRepo(_BaseEncryptedRepo):
    """Counterparty contact, multi-channel alias, exclusion & team overlay repository."""

    def _load_owner_self_aliases(self) -> frozenset[str]:
        prof_row = self._session.get(UserProfileModel, self._keys.user_id)
        if prof_row is None:
            return frozenset()
        raw_json = self._dec(
            prof_row.self_aliases_enc,
            "mo2_user_profiles",
            str(prof_row.user_id),
            "self_aliases_enc",
        )
        parsed = json.loads(raw_json)
        if not isinstance(parsed, list):
            return frozenset()
        return frozenset(canonicalize_handle(str(a)) for a in parsed if str(a).strip())

    def upsert_contact(
        self,
        *,
        handle: str,
        display_name: str,
        relationship_tier: RelationshipTier = RelationshipTier.UNSCREENED,
        org_name: str | None = None,
        role_title: str | None = None,
        is_domain_sweep_rule: bool = False,
        past_disposition: PastDisposition = PastDisposition.UNKNOWN,
        email_style: Mapping[str, Any] | None = None,
        wa_style: Mapping[str, Any] | None = None,
        learned_nicknames_for_user: Sequence[str] = (),
        prev_orgs: Sequence[str] = (),
        crm_summary: str | None = None,
        crm_cached_at_utc: datetime | None = None,
        counterparty_tz: str = "Asia/Kolkata",
        deep_history_checked_utc: datetime | None = None,
        contact_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> ContactRecord | None:
        """Upsert counterparty contact, strictly excluding any handle in `self_aliases`."""
        canonical = canonicalize_handle(handle)
        if not canonical:
            raise ValueError("Contact handle must not be empty.")

        # HARD GUARD (`STEP_02` § 5): NEVER insert account owner's self_aliases into mo2_contacts!
        if canonical in self._load_owner_self_aliases():
            return None

        ts = now_utc if now_utc is not None else self._now_utc()
        handle_hmac = self._hmac(canonical)

        org_dom_hmac: str | None = None
        if "@" in canonical and not is_public_webmail_domain(canonical):
            domain = canonical.rsplit("@", 1)[1]
            org_dom_hmac = self._hmac(domain)

        row = self._session.scalar(
            select(ContactModel).where(ContactModel.primary_handle_hmac == handle_hmac)
        )
        if row is None:
            alias_match = self._session.scalar(
                select(ContactAliasModel).where(
                    ContactAliasModel.alias_hmac == handle_hmac,
                    ContactAliasModel.link_status.in_(
                        [
                            AliasLinkStatus.VERIFIED_EXACT.value,
                            AliasLinkStatus.CONFIRMED_BY_USER.value,
                        ]
                    ),
                )
            )
            if alias_match is not None:
                row = self._session.get(ContactModel, alias_match.contact_id)

        cid = row.contact_id if row is not None else (contact_id or str(uuid.uuid4()))

        disp_enc = self._enc(display_name, "mo2_contacts", cid, "display_name_enc")
        org_enc = self._enc_opt(org_name, "mo2_contacts", cid, "org_name_enc")
        role_enc = self._enc_opt(role_title, "mo2_contacts", cid, "role_title_enc")
        estyle_enc = (
            self._enc(json.dumps(dict(email_style)), "mo2_contacts", cid, "email_style_enc")
            if email_style is not None
            else None
        )
        wstyle_enc = (
            self._enc(json.dumps(dict(wa_style)), "mo2_contacts", cid, "wa_style_enc")
            if wa_style is not None
            else None
        )
        nicks_enc = (
            self._enc(
                json.dumps(list(learned_nicknames_for_user)),
                "mo2_contacts",
                cid,
                "learned_nicknames_for_user_enc",
            )
            if learned_nicknames_for_user
            else None
        )
        porgs_enc = (
            self._enc(json.dumps(list(prev_orgs)), "mo2_contacts", cid, "prev_orgs_enc")
            if prev_orgs
            else None
        )
        crm_enc = self._enc_opt(crm_summary, "mo2_contacts", cid, "crm_summary_enc")

        if row is None:
            row = ContactModel(
                contact_id=cid,
                primary_handle_hmac=handle_hmac,
                org_domain_hmac=org_dom_hmac,
                display_name_enc=disp_enc,
                org_name_enc=org_enc,
                role_title_enc=role_enc,
                relationship_tier=relationship_tier.value,
                is_domain_sweep_rule=1 if is_domain_sweep_rule else 0,
                past_disposition=past_disposition.value,
                email_style_enc=estyle_enc,
                wa_style_enc=wstyle_enc,
                learned_nicknames_for_user_enc=nicks_enc,
                prev_orgs_enc=porgs_enc,
                crm_summary_enc=crm_enc,
                crm_cached_at_utc=_opt_iso(crm_cached_at_utc),
                counterparty_tz=counterparty_tz,
                deep_history_checked_utc=_opt_iso(deep_history_checked_utc),
            )
            self._session.add(row)
            self._session.flush()
        else:
            row.display_name_enc = disp_enc
            if org_name is not None:
                row.org_name_enc = org_enc
            if role_title is not None:
                row.role_title_enc = role_enc
            row.relationship_tier = relationship_tier.value
            row.is_domain_sweep_rule = 1 if is_domain_sweep_rule else 0
            row.past_disposition = past_disposition.value
            if estyle_enc is not None:
                row.email_style_enc = estyle_enc
            if wstyle_enc is not None:
                row.wa_style_enc = wstyle_enc
            if nicks_enc is not None:
                row.learned_nicknames_for_user_enc = nicks_enc
            if porgs_enc is not None:
                row.prev_orgs_enc = porgs_enc
            if crm_summary is not None:
                row.crm_summary_enc = crm_enc
            if crm_cached_at_utc is not None:
                row.crm_cached_at_utc = format_utc_iso(crm_cached_at_utc)
            row.counterparty_tz = counterparty_tz
            if deep_history_checked_utc is not None:
                row.deep_history_checked_utc = format_utc_iso(deep_history_checked_utc)
            self._session.flush()

        # Ensure primary alias record exists so canonical handle value round-trips encrypted
        inferred_kind = (
            AliasKind.EMAIL
            if "@" in canonical
            else AliasKind.PHONE_E164
            if canonical.startswith("+")
            else AliasKind.CRM_ID
        )
        existing_alias = self._session.scalar(
            select(ContactAliasModel).where(
                ContactAliasModel.contact_id == cid,
                ContactAliasModel.alias_hmac == handle_hmac,
            )
        )
        if existing_alias is None:
            aid = str(uuid.uuid4())
            self._session.add(
                ContactAliasModel(
                    alias_id=aid,
                    contact_id=cid,
                    alias_kind=inferred_kind.value,
                    alias_hmac=handle_hmac,
                    alias_value_enc=self._enc(
                        canonical, "mo2_contact_aliases", aid, "alias_value_enc"
                    ),
                    link_status=AliasLinkStatus.VERIFIED_EXACT.value,
                    candidate_meta_enc=None,
                    created_at_utc=format_utc_iso(ts),
                )
            )
            self._session.flush()

        return self._decode_contact(row)

    def get_by_id(self, contact_id: str) -> ContactRecord | None:
        row = self._session.get(ContactModel, contact_id)
        return self._decode_contact(row) if row is not None else None

    def get_by_handle(self, handle: str) -> ContactRecord | None:
        canonical = canonicalize_handle(handle)
        if not canonical or canonical in self._load_owner_self_aliases():
            return None
        h_hmac = self._hmac(canonical)
        row = self._session.scalar(
            select(ContactModel).where(ContactModel.primary_handle_hmac == h_hmac)
        )
        if row is not None:
            return self._decode_contact(row)

        alias_row = self._session.scalar(
            select(ContactAliasModel).where(
                ContactAliasModel.alias_hmac == h_hmac,
                ContactAliasModel.link_status.in_(
                    [
                        AliasLinkStatus.VERIFIED_EXACT.value,
                        AliasLinkStatus.CONFIRMED_BY_USER.value,
                    ]
                ),
            )
        )
        if alias_row is None:
            return None
        target = self._session.get(ContactModel, alias_row.contact_id)
        return self._decode_contact(target) if target is not None else None

    def find_by_domain(self, domain_or_email: str) -> list[ContactRecord]:
        cleaned = domain_or_email.strip().lower()
        domain = cleaned.rsplit("@", 1)[1] if "@" in cleaned else cleaned
        if not domain or is_public_webmail_domain(domain):
            return []
        dom_hmac = self._hmac(domain)
        rows = self._session.scalars(
            select(ContactModel).where(ContactModel.org_domain_hmac == dom_hmac)
        ).all()
        return [self._decode_contact(r) for r in rows]

    def add_or_quarantine_alias(
        self,
        *,
        contact_id: str,
        alias_kind: AliasKind,
        alias_value: str,
        link_status: AliasLinkStatus = AliasLinkStatus.VERIFIED_EXACT,
        candidate_meta: Mapping[str, Any] | None = None,
        now_utc: datetime | None = None,
    ) -> ContactAliasRecord | None:
        canonical = canonicalize_handle(alias_value)
        if not canonical or canonical in self._load_owner_self_aliases():
            return None

        ts = now_utc if now_utc is not None else self._now_utc()
        a_hmac = self._hmac(canonical)

        # Collision / permanent-exclusion guard
        effective_status = link_status
        active_other = self._session.scalar(
            select(ContactAliasModel).where(
                ContactAliasModel.alias_hmac == a_hmac,
                ContactAliasModel.contact_id != contact_id,
                ContactAliasModel.link_status.in_(
                    [
                        AliasLinkStatus.VERIFIED_EXACT.value,
                        AliasLinkStatus.CONFIRMED_BY_USER.value,
                    ]
                ),
            )
        )
        if active_other is not None or self.is_pair_excluded(contact_id, canonical):
            if effective_status in {
                AliasLinkStatus.VERIFIED_EXACT,
                AliasLinkStatus.CONFIRMED_BY_USER,
            }:
                effective_status = AliasLinkStatus.HANDLE_COLLISION

        existing = self._session.scalar(
            select(ContactAliasModel).where(
                ContactAliasModel.alias_hmac == a_hmac,
                ContactAliasModel.link_status == effective_status.value,
            )
        )
        if existing is not None:
            return self._decode_alias(existing)

        aid = str(uuid.uuid4())
        meta_enc = (
            self._enc(
                json.dumps(dict(candidate_meta)),
                "mo2_contact_aliases",
                aid,
                "candidate_meta_enc",
            )
            if candidate_meta is not None
            else None
        )
        row = ContactAliasModel(
            alias_id=aid,
            contact_id=contact_id,
            alias_kind=alias_kind.value,
            alias_hmac=a_hmac,
            alias_value_enc=self._enc(canonical, "mo2_contact_aliases", aid, "alias_value_enc"),
            link_status=effective_status.value,
            candidate_meta_enc=meta_enc,
            created_at_utc=format_utc_iso(ts),
        )
        self._session.add(row)
        self._session.flush()
        return self._decode_alias(row)

    def _canonical_pair_hmac(self, left: str, right: str) -> str:
        norm_a = canonicalize_handle(left)
        norm_b = canonicalize_handle(right)
        first, second = sorted((norm_a, norm_b))
        return self._hmac(f"{first}||{second}")

    def is_pair_excluded(self, left_id_or_handle: str, right_id_or_handle: str) -> bool:
        pair_hmac = self._canonical_pair_hmac(left_id_or_handle, right_id_or_handle)
        found = self._session.scalar(
            select(IdentityExclusionModel.excl_id).where(
                IdentityExclusionModel.pair_hmac == pair_hmac
            )
        )
        return found is not None

    def record_permanent_exclusion(
        self,
        left_id_or_handle: str,
        right_id_or_handle: str,
        reason: ExclusionReason,
        *,
        now_utc: datetime | None = None,
    ) -> str:
        ts = now_utc if now_utc is not None else self._now_utc()
        pair_hmac = self._canonical_pair_hmac(left_id_or_handle, right_id_or_handle)
        existing = self._session.scalar(
            select(IdentityExclusionModel).where(IdentityExclusionModel.pair_hmac == pair_hmac)
        )
        if existing is not None:
            existing.reason = reason.value
            self._session.flush()
            return existing.excl_id
        excl_id = str(uuid.uuid4())
        self._session.add(
            IdentityExclusionModel(
                excl_id=excl_id,
                pair_hmac=pair_hmac,
                reason=reason.value,
                created_at_utc=format_utc_iso(ts),
            )
        )
        self._session.flush()
        return excl_id

    def upsert_team_overlay(
        self,
        *,
        contact_id: str,
        relation_kind: TeamRelationKind,
        owned_scopes: Sequence[str],
        authority_cap_inr: int | None = None,
        escalation_sla_hours: int = 24,
        backup_contact_id: str | None = None,
        custom_leave: Sequence[Mapping[str, str]] = (),
    ) -> EffectiveTeamMemberRecord:
        scopes_enc = self._enc(
            json.dumps(list(owned_scopes)),
            "mo2_team_overlay",
            contact_id,
            "owned_scopes_enc",
        )
        leave_enc = (
            self._enc(
                json.dumps([dict(w) for w in custom_leave]),
                "mo2_team_overlay",
                contact_id,
                "custom_leave_enc",
            )
            if custom_leave
            else None
        )
        row = self._session.get(TeamOverlayModel, contact_id)
        if row is None:
            row = TeamOverlayModel(
                contact_id=contact_id,
                relation_kind=relation_kind.value,
                owned_scopes_enc=scopes_enc,
                authority_cap_inr=authority_cap_inr,
                escalation_sla_hours=escalation_sla_hours,
                backup_contact_id=backup_contact_id,
                custom_leave_enc=leave_enc,
            )
            self._session.add(row)
        else:
            row.relation_kind = relation_kind.value
            row.owned_scopes_enc = scopes_enc
            row.authority_cap_inr = authority_cap_inr
            row.escalation_sla_hours = escalation_sla_hours
            row.backup_contact_id = backup_contact_id
            row.custom_leave_enc = leave_enc
        self._session.flush()
        res = self.get_effective_team_member(contact_id)
        assert res is not None
        return res

    def get_effective_team_member(self, contact_id: str) -> EffectiveTeamMemberRecord | None:
        overlay = self._session.get(TeamOverlayModel, contact_id)
        if overlay is None:
            return None
        contact = self._session.get(ContactModel, contact_id)
        if contact is None:
            return None
        disp_name = self._dec(
            contact.display_name_enc, "mo2_contacts", contact_id, "display_name_enc"
        )
        scopes = tuple(
            str(s)
            for s in json.loads(
                self._dec(
                    overlay.owned_scopes_enc,
                    "mo2_team_overlay",
                    contact_id,
                    "owned_scopes_enc",
                )
            )
        )
        leave_raw = (
            json.loads(
                self._dec(
                    overlay.custom_leave_enc,
                    "mo2_team_overlay",
                    contact_id,
                    "custom_leave_enc",
                )
            )
            if overlay.custom_leave_enc is not None
            else []
        )
        return EffectiveTeamMemberRecord(
            contact_id=contact_id,
            display_name=disp_name,
            relation_kind=TeamRelationKind(overlay.relation_kind),
            owned_scopes=scopes,
            authority_cap_inr=overlay.authority_cap_inr,
            escalation_sla_hours=overlay.escalation_sla_hours,
            backup_contact_id=overlay.backup_contact_id,
            custom_leave=tuple({str(k): str(v) for k, v in item.items()} for item in leave_raw),
        )

    def find_homonym_candidates(
        self,
        display_name: str,
        *,
        exclude_contact_id: str | None = None,
    ) -> list[ContactRecord]:
        target_full = " ".join(display_name.strip().lower().split())
        if not target_full:
            return []
        target_first = target_full.split(" ", 1)[0]
        matches: list[ContactRecord] = []
        for row in self._session.scalars(select(ContactModel)).all():
            if exclude_contact_id is not None and row.contact_id == exclude_contact_id:
                continue
            if exclude_contact_id is not None and self.is_pair_excluded(
                exclude_contact_id, row.contact_id
            ):
                continue
            cand = self._decode_contact(row)
            cand_full = " ".join(cand.display_name.strip().lower().split())
            if not cand_full:
                continue
            cand_first = cand_full.split(" ", 1)[0]
            if cand_full == target_full or (len(target_first) >= 3 and cand_first == target_first):
                matches.append(cand)
        return matches

    def _decode_alias(self, row: ContactAliasModel) -> ContactAliasRecord:
        aid = row.alias_id
        val = self._dec(row.alias_value_enc, "mo2_contact_aliases", aid, "alias_value_enc")
        meta = (
            dict(
                json.loads(
                    self._dec(
                        row.candidate_meta_enc,
                        "mo2_contact_aliases",
                        aid,
                        "candidate_meta_enc",
                    )
                )
            )
            if row.candidate_meta_enc is not None
            else None
        )
        return ContactAliasRecord(
            alias_id=aid,
            contact_id=row.contact_id,
            alias_kind=AliasKind(row.alias_kind),
            alias_hmac=row.alias_hmac,
            alias_value=val,
            link_status=AliasLinkStatus(row.link_status),
            candidate_meta=meta,
            created_at_utc=parse_utc_iso(row.created_at_utc),
        )

    def _decode_contact(self, row: ContactModel) -> ContactRecord:
        cid = row.contact_id
        alias_rows = self._session.scalars(
            select(ContactAliasModel).where(ContactAliasModel.contact_id == cid)
        ).all()
        decoded_aliases = tuple(self._decode_alias(a) for a in alias_rows)
        primary_val = ""
        for al in decoded_aliases:
            if al.alias_hmac == row.primary_handle_hmac:
                primary_val = al.alias_value
                break
        if not primary_val and decoded_aliases:
            primary_val = decoded_aliases[0].alias_value

        return ContactRecord(
            contact_id=cid,
            primary_handle=primary_val,
            primary_handle_hmac=row.primary_handle_hmac,
            org_domain_hmac=row.org_domain_hmac,
            display_name=self._dec(row.display_name_enc, "mo2_contacts", cid, "display_name_enc"),
            org_name=self._dec_opt(row.org_name_enc, "mo2_contacts", cid, "org_name_enc"),
            role_title=self._dec_opt(row.role_title_enc, "mo2_contacts", cid, "role_title_enc"),
            relationship_tier=RelationshipTier(row.relationship_tier),
            is_domain_sweep_rule=bool(row.is_domain_sweep_rule),
            past_disposition=PastDisposition(row.past_disposition),
            email_style=(
                dict(
                    json.loads(
                        self._dec(row.email_style_enc, "mo2_contacts", cid, "email_style_enc")
                    )
                )
                if row.email_style_enc is not None
                else None
            ),
            wa_style=(
                dict(
                    json.loads(self._dec(row.wa_style_enc, "mo2_contacts", cid, "wa_style_enc"))
                )
                if row.wa_style_enc is not None
                else None
            ),
            learned_nicknames_for_user=(
                tuple(
                    str(x)
                    for x in json.loads(
                        self._dec(
                            row.learned_nicknames_for_user_enc,
                            "mo2_contacts",
                            cid,
                            "learned_nicknames_for_user_enc",
                        )
                    )
                )
                if row.learned_nicknames_for_user_enc is not None
                else ()
            ),
            prev_orgs=(
                tuple(
                    str(x)
                    for x in json.loads(
                        self._dec(row.prev_orgs_enc, "mo2_contacts", cid, "prev_orgs_enc")
                    )
                )
                if row.prev_orgs_enc is not None
                else ()
            ),
            crm_summary=self._dec_opt(row.crm_summary_enc, "mo2_contacts", cid, "crm_summary_enc"),
            crm_cached_at_utc=_opt_parse_iso(row.crm_cached_at_utc),
            counterparty_tz=row.counterparty_tz,
            deep_history_checked_utc=_opt_parse_iso(row.deep_history_checked_utc),
            aliases=decoded_aliases,
        )


# ============================================================================
# 2. ProjectAndSituationRepo (`STEP_02` § 5)
# ============================================================================


class ProjectAndSituationRepo(_BaseEncryptedRepo):
    """Encrypted repository for projects, situations, lineage DAG edges & actor stances."""

    def upsert_project(
        self,
        *,
        project_name: str,
        dek_scope: DekScope = DekScope.WORK,
        status: ProjectStatus = ProjectStatus.ACTIVE,
        memory_tier: MemoryTier = MemoryTier.HOT_ACTIVE,
        activation_score: float = 1.0,
        condensed_digest: str | None = None,
        closed_at_utc: datetime | None = None,
        project_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> ProjectRecord:
        pid = project_id or str(uuid.uuid4())
        ts = now_utc if now_utc is not None else self._now_utc()
        name_enc = self._enc(
            project_name, "mo2_projects", pid, "project_name_enc", dek_scope
        )
        digest_enc = self._enc_opt(
            condensed_digest, "mo2_projects", pid, "condensed_digest_enc", dek_scope
        )
        row = self._session.get(ProjectModel, pid)
        if row is None:
            row = ProjectModel(
                project_id=pid,
                dek_scope=dek_scope.value,
                status=status.value,
                memory_tier=memory_tier.value,
                activation_score=activation_score,
                project_name_enc=name_enc,
                condensed_digest_enc=digest_enc,
                closed_at_utc=_opt_iso(closed_at_utc),
                updated_at_utc=format_utc_iso(ts),
            )
            self._session.add(row)
        else:
            row.dek_scope = dek_scope.value
            row.status = status.value
            row.memory_tier = memory_tier.value
            row.activation_score = activation_score
            row.project_name_enc = name_enc
            row.condensed_digest_enc = digest_enc
            row.closed_at_utc = _opt_iso(closed_at_utc)
            row.updated_at_utc = format_utc_iso(ts)
        self._session.flush()
        return self._decode_project(row)

    def get_project(self, project_id: str) -> ProjectRecord | None:
        row = self._session.get(ProjectModel, project_id)
        if row is None:
            return None
        return self._decode_project(row)

    def _decode_project(self, row: ProjectModel) -> ProjectRecord:
        scope = DekScope(row.dek_scope)
        pid = row.project_id
        return ProjectRecord(
            project_id=pid,
            dek_scope=scope,
            status=ProjectStatus(row.status),
            memory_tier=MemoryTier(row.memory_tier),
            activation_score=float(row.activation_score),
            project_name=self._dec(
                row.project_name_enc, "mo2_projects", pid, "project_name_enc", scope
            ),
            condensed_digest=self._dec_opt(
                row.condensed_digest_enc,
                "mo2_projects",
                pid,
                "condensed_digest_enc",
                scope,
            ),
            closed_at_utc=_opt_parse_iso(row.closed_at_utc),
            updated_at_utc=parse_utc_iso(row.updated_at_utc),
        )

    def create_or_update_situation(
        self,
        *,
        canonical_title: str,
        dek_scope: DekScope = DekScope.WORK,
        status: SituationStatus = SituationStatus.ACTIVE,
        project_id: str | None = None,
        anchor_entities: Sequence[str] = (),
        indep_corroboration_count: int = 1,
        sources_badge: Sequence[str] = (),
        situation_id: str | None = None,
        last_activity_utc: datetime | None = None,
    ) -> SituationRecord:
        sid = situation_id or str(uuid.uuid4())
        ts = last_activity_utc if last_activity_utc is not None else self._now_utc()
        title_enc = self._enc(
            canonical_title, "mo2_situations", sid, "canonical_title_enc", dek_scope
        )
        anchors_enc = self._enc(
            json.dumps(list(anchor_entities)),
            "mo2_situations",
            sid,
            "anchor_entities_enc",
            dek_scope,
        )
        badges_enc = self._enc(
            json.dumps(list(sources_badge)),
            "mo2_situations",
            sid,
            "sources_badge_enc",
            dek_scope,
        )
        row = self._session.get(SituationModel, sid)
        if row is None:
            row = SituationModel(
                situation_id=sid,
                project_id=project_id,
                dek_scope=dek_scope.value,
                status=status.value,
                canonical_title_enc=title_enc,
                anchor_entities_enc=anchors_enc,
                indep_corroboration_count=indep_corroboration_count,
                sources_badge_enc=badges_enc,
                last_activity_utc=format_utc_iso(ts),
            )
            self._session.add(row)
        else:
            row.project_id = project_id
            row.dek_scope = dek_scope.value
            row.status = status.value
            row.canonical_title_enc = title_enc
            row.anchor_entities_enc = anchors_enc
            row.indep_corroboration_count = indep_corroboration_count
            row.sources_badge_enc = badges_enc
            row.last_activity_utc = format_utc_iso(ts)
        self._session.flush()
        return self._decode_situation(row)

    def get_situation(self, situation_id: str) -> SituationRecord | None:
        row = self._session.get(SituationModel, situation_id)
        return self._decode_situation(row) if row is not None else None

    def _decode_situation(self, row: SituationModel) -> SituationRecord:
        scope = DekScope(row.dek_scope)
        sid = row.situation_id
        return SituationRecord(
            situation_id=sid,
            project_id=row.project_id,
            dek_scope=scope,
            status=SituationStatus(row.status),
            canonical_title=self._dec(
                row.canonical_title_enc,
                "mo2_situations",
                sid,
                "canonical_title_enc",
                scope,
            ),
            anchor_entities=tuple(
                str(x)
                for x in json.loads(
                    self._dec(
                        row.anchor_entities_enc,
                        "mo2_situations",
                        sid,
                        "anchor_entities_enc",
                        scope,
                    )
                )
            ),
            indep_corroboration_count=row.indep_corroboration_count,
            sources_badge=tuple(
                str(x)
                for x in json.loads(
                    self._dec(
                        row.sources_badge_enc,
                        "mo2_situations",
                        sid,
                        "sources_badge_enc",
                        scope,
                    )
                )
            ),
            last_activity_utc=parse_utc_iso(row.last_activity_utc),
        )

    def link_lineage_edge(
        self,
        *,
        parent_situation_id: str,
        child_situation_id: str,
        relation_type: LineageRelationType,
        carryover_summary: str,
        edge_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> SituationLineageRecord:
        parent = self._session.get(SituationModel, parent_situation_id)
        scope = DekScope(parent.dek_scope) if parent is not None else DekScope.WORK
        ts = now_utc if now_utc is not None else self._now_utc()

        existing = self._session.scalar(
            select(SituationLineageModel).where(
                SituationLineageModel.parent_situation_id == parent_situation_id,
                SituationLineageModel.child_situation_id == child_situation_id,
            )
        )
        eid = existing.edge_id if existing is not None else (edge_id or str(uuid.uuid4()))
        summary_enc = self._enc(
            carryover_summary,
            "mo2_situation_lineage",
            eid,
            "carryover_summary_enc",
            scope,
        )
        if existing is None:
            existing = SituationLineageModel(
                edge_id=eid,
                parent_situation_id=parent_situation_id,
                child_situation_id=child_situation_id,
                relation_type=relation_type.value,
                carryover_summary_enc=summary_enc,
                created_at_utc=format_utc_iso(ts),
            )
            self._session.add(existing)
        else:
            existing.relation_type = relation_type.value
            existing.carryover_summary_enc = summary_enc
        self._session.flush()
        return SituationLineageRecord(
            edge_id=eid,
            parent_situation_id=parent_situation_id,
            child_situation_id=child_situation_id,
            relation_type=relation_type,
            carryover_summary=carryover_summary,
            created_at_utc=parse_utc_iso(existing.created_at_utc),
        )

    def list_lineage_edges(
        self,
        *,
        parent_situation_id: str | None = None,
        child_situation_id: str | None = None,
    ) -> list[SituationLineageRecord]:
        stmt = select(SituationLineageModel)
        if parent_situation_id is not None:
            stmt = stmt.where(SituationLineageModel.parent_situation_id == parent_situation_id)
        if child_situation_id is not None:
            stmt = stmt.where(SituationLineageModel.child_situation_id == child_situation_id)
        stmt = stmt.order_by(SituationLineageModel.created_at_utc.asc())
        out: list[SituationLineageRecord] = []
        for row in self._session.scalars(stmt).all():
            parent = self._session.get(SituationModel, row.parent_situation_id)
            scope = DekScope(parent.dek_scope) if parent is not None else DekScope.WORK
            if scope == DekScope.PERSONAL and not self._personal_unlocked:
                continue
            out.append(
                SituationLineageRecord(
                    edge_id=row.edge_id,
                    parent_situation_id=row.parent_situation_id,
                    child_situation_id=row.child_situation_id,
                    relation_type=LineageRelationType(row.relation_type),
                    carryover_summary=self._dec(
                        row.carryover_summary_enc,
                        "mo2_situation_lineage",
                        row.edge_id,
                        "carryover_summary_enc",
                        scope,
                    ),
                    created_at_utc=parse_utc_iso(row.created_at_utc),
                )
            )
        return out

    def traverse_lineage_chain(self, situation_id: str) -> list[str]:
        """Walk ancestors -> `situation_id` -> `REVOKES_AND_SUCCEEDS` / `EXTENDS` descendants."""
        ancestors: list[str] = []
        curr = situation_id
        visited: set[str] = {curr}
        while True:
            in_edges = self.list_lineage_edges(child_situation_id=curr)
            if not in_edges:
                break
            p_id = in_edges[0].parent_situation_id
            if p_id in visited:
                break
            visited.add(p_id)
            ancestors.append(p_id)
            curr = p_id
        ancestors.reverse()

        descendants: list[str] = []
        curr_d = situation_id
        while True:
            out_edges = [
                e
                for e in self.list_lineage_edges(parent_situation_id=curr_d)
                if e.relation_type
                in {LineageRelationType.REVOKES_AND_SUCCEEDS, LineageRelationType.EXTENDS}
            ]
            if not out_edges:
                break
            c_id = out_edges[-1].child_situation_id
            if c_id in visited:
                break
            visited.add(c_id)
            descendants.append(c_id)
            curr_d = c_id
        return [*ancestors, situation_id, *descendants]

    def append_actor_stance(
        self,
        *,
        situation_id: str,
        epistemic_mode: EpistemicMode,
        provenance: StanceProvenance,
        stance_summary: str,
        actor_contact_id: str | None = None,
        authority_verified: bool = False,
        contradicts_stance_id: str | None = None,
        stance_id: str | None = None,
        asserted_at_utc: datetime | None = None,
    ) -> ActorStanceRecord:
        sit = self._session.get(SituationModel, situation_id)
        if sit is None:
            raise KeyError(f"Unknown situation_id: {situation_id}")
        scope = DekScope(sit.dek_scope)
        clean_summary = dedup_repeated_text_block(stance_summary)
        norm_key = " ".join(clean_summary.split()).casefold()
        ts = asserted_at_utc if asserted_at_utc is not None else self._now_utc()

        if stance_id is None and norm_key:
            existing_rows = self._session.scalars(
                select(ActorStanceModel)
                .where(ActorStanceModel.situation_id == situation_id)
                .order_by(ActorStanceModel.asserted_at_utc.asc(), ActorStanceModel.stance_id.asc())
            ).all()
            for ex_row in existing_rows:
                if ex_row.actor_contact_id != actor_contact_id or ex_row.provenance != provenance.value:
                    continue
                ex_summary = dedup_repeated_text_block(
                    self._dec(
                        ex_row.stance_summary_enc,
                        "mo2_actor_stances",
                        ex_row.stance_id,
                        "stance_summary_enc",
                        scope,
                    )
                )
                same_timestamp_turn = (
                    asserted_at_utc is not None
                    and actor_contact_id is not None
                    and provenance == StanceProvenance.DIRECT
                    and parse_utc_iso(ex_row.asserted_at_utc) == ts
                )
                if " ".join(ex_summary.split()).casefold() == norm_key or same_timestamp_turn:
                    ex_row.epistemic_mode = epistemic_mode.value
                    ex_row.authority_verified = 1 if (authority_verified or bool(ex_row.authority_verified)) else 0
                    if contradicts_stance_id is not None:
                        ex_row.contradicts_stance_id = contradicts_stance_id
                    ex_row.stance_summary_enc = self._enc(
                        clean_summary,
                        "mo2_actor_stances",
                        ex_row.stance_id,
                        "stance_summary_enc",
                        scope,
                    )
                    self._session.flush()
                    return self._decode_stance(ex_row, scope)

        stid = stance_id or str(uuid.uuid4())
        summary_enc = self._enc(
            clean_summary, "mo2_actor_stances", stid, "stance_summary_enc", scope
        )
        row = ActorStanceModel(
            stance_id=stid,
            situation_id=situation_id,
            actor_contact_id=actor_contact_id,
            epistemic_mode=epistemic_mode.value,
            provenance=provenance.value,
            authority_verified=1 if authority_verified else 0,
            contradicts_stance_id=contradicts_stance_id,
            stance_summary_enc=summary_enc,
            asserted_at_utc=format_utc_iso(ts),
        )
        self._session.add(row)
        self._session.flush()
        return self._decode_stance(row, scope)

    def list_chronological_stances(self, situation_id: str) -> list[ActorStanceRecord]:
        sit = self._session.get(SituationModel, situation_id)
        if sit is None:
            return []
        scope = DekScope(sit.dek_scope)
        if scope == DekScope.PERSONAL and not self._personal_unlocked:
            raise PrivacyScopeSealedError("Cannot read stances for sealed PERSONAL situation.")
        rows = self._session.scalars(
            select(ActorStanceModel)
            .where(ActorStanceModel.situation_id == situation_id)
            .order_by(ActorStanceModel.asserted_at_utc.asc(), ActorStanceModel.stance_id.asc())
        ).all()
        decoded = [self._decode_stance(r, scope) for r in rows]
        deduped: list[ActorStanceRecord] = []
        seen_idx_by_key: dict[tuple[str, str, str], int] = {}
        for item in decoded:
            norm_summary = " ".join(item.stance_summary.split()).casefold()
            dedup_key = (item.actor_contact_id or "", item.provenance.value, norm_summary)
            prev_idx = seen_idx_by_key.get(dedup_key)
            if prev_idx is None:
                seen_idx_by_key[dedup_key] = len(deduped)
                deduped.append(item)
            else:
                prev_item = deduped[prev_idx]
                if item.authority_verified and not prev_item.authority_verified:
                    deduped[prev_idx] = item
                elif (
                    prev_item.epistemic_mode == EpistemicMode.MERE_INFORMATION
                    and item.epistemic_mode != EpistemicMode.MERE_INFORMATION
                ):
                    deduped[prev_idx] = item
        return deduped

    def _decode_stance(self, row: ActorStanceModel, scope: DekScope) -> ActorStanceRecord:
        return ActorStanceRecord(
            stance_id=row.stance_id,
            situation_id=row.situation_id,
            actor_contact_id=row.actor_contact_id,
            epistemic_mode=EpistemicMode(row.epistemic_mode),
            provenance=StanceProvenance(row.provenance),
            authority_verified=bool(row.authority_verified),
            contradicts_stance_id=row.contradicts_stance_id,
            stance_summary=dedup_repeated_text_block(
                self._dec(
                    row.stance_summary_enc,
                    "mo2_actor_stances",
                    row.stance_id,
                    "stance_summary_enc",
                    scope,
                )
            ),
            asserted_at_utc=parse_utc_iso(row.asserted_at_utc),
        )


# ============================================================================
# 3. ThreadAndEventRepo (`STEP_02` § 5)
# ============================================================================


class ThreadAndEventRepo(_BaseEncryptedRepo):
    """Encrypted repository for omnichannel threads and interaction events."""

    def get_thread_by_external_id(self, external_thread_id: str) -> ThreadRecord | None:
        ext_hmac = self._hmac(external_thread_id)
        row = self._session.scalar(
            select(ThreadModel).where(ThreadModel.external_thread_hmac == ext_hmac)
        )
        return self._decode_thread(row) if row is not None else None

    def get_thread_by_id(self, thread_id: str) -> ThreadRecord | None:
        row = self._session.get(ThreadModel, thread_id)
        return self._decode_thread(row) if row is not None else None

    @staticmethod
    def _is_synthetic_ext_id(raw_ext_id: str | None) -> bool:
        if raw_ext_id is None:
            return True
        cleaned = raw_ext_id.strip()
        return not cleaned or cleaned.startswith("ext:")

    def upsert_thread(
        self,
        *,
        external_thread_id: str,
        channel: ChannelKind,
        dek_scope: DekScope,
        ui_zone: UiZone,
        workflow_state: ThreadWorkflowState,
        recipient_action: RecipientAction,
        urgency_tier: UrgencyTier,
        subject: str,
        project_id: str | None = None,
        situation_id: str | None = None,
        managerial_mode: ManagerialMode = ManagerialMode.NONE,
        ball_in_court: BallInCourt = BallInCourt.USER,
        pre_t0_bucket: PreT0Bucket | None = None,
        is_bcc_recipient: bool = False,
        allow_one_tap_approve: bool = True,
        sla_due_utc: datetime | None = None,
        resurface_at_utc: datetime | None = None,
        desktop_staged_slot_utc: datetime | None = None,
        card_summary: str | None = None,
        precomputed_diff: str | None = None,
        cnt_rev_rows: Sequence[CntRevDiffRow] = (),
        loss_aversion_banner: str | None = None,
        overlay_meta: Mapping[str, Any] | None = None,
        thread_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> ThreadRecord:
        ts = now_utc if now_utc is not None else self._now_utc()
        clean_ext = external_thread_id.strip()
        ext_hmac = self._hmac(clean_ext)
        row = self._session.scalar(
            select(ThreadModel).where(ThreadModel.external_thread_hmac == ext_hmac)
        )
        if row is None and thread_id is not None:
            row = self._session.get(ThreadModel, thread_id)
        tid = row.thread_id if row is not None else (thread_id or str(uuid.uuid4()))

        existing_ext_id: str | None = None
        existing_meta: dict[str, Any] = {}
        if row is not None:
            prev_scope = DekScope(row.dek_scope)
            existing_ext_id = self._dec_opt(
                row.external_thread_id_enc,
                "mo2_threads",
                tid,
                "external_thread_id_enc",
                prev_scope,
            )
            if row.overlay_meta_enc is not None:
                raw_meta = self._dec(
                    row.overlay_meta_enc,
                    "mo2_threads",
                    tid,
                    "overlay_meta_enc",
                    prev_scope,
                )
                parsed_meta = json.loads(raw_meta)
                if isinstance(parsed_meta, dict):
                    existing_meta = parsed_meta

        if not self._is_synthetic_ext_id(clean_ext) and (
            row is None or clean_ext != tid or existing_ext_id is None
        ):
            eff_ext_id: str | None = clean_ext
        else:
            eff_ext_id = (
                existing_ext_id if not self._is_synthetic_ext_id(existing_ext_id) else None
            )

        ext_id_enc = self._enc_opt(
            eff_ext_id, "mo2_threads", tid, "external_thread_id_enc", dek_scope
        )

        merged_meta = dict(existing_meta)
        if overlay_meta is not None:
            for k, v in overlay_meta.items():
                if (
                    k == "sender_handle"
                    and v in ("", "counterparty@example.com")
                    and existing_meta.get("sender_handle")
                    not in (None, "", "counterparty@example.com")
                ):
                    continue
                merged_meta[str(k)] = v
        if eff_ext_id and merged_meta.get("external_thread_id") in (
            None,
            "",
            f"ext:{tid}",
        ):
            merged_meta["external_thread_id"] = eff_ext_id

        overlay_enc = (
            self._enc(
                json.dumps(merged_meta, separators=(",", ":")),
                "mo2_threads",
                tid,
                "overlay_meta_enc",
                dek_scope,
            )
            if merged_meta
            else None
        )

        subj_enc = self._enc(subject, "mo2_threads", tid, "subject_enc", dek_scope)
        summary_enc = self._enc_opt(
            card_summary, "mo2_threads", tid, "card_summary_enc", dek_scope
        )
        diff_enc = self._enc_opt(
            precomputed_diff, "mo2_threads", tid, "precomputed_diff_enc", dek_scope
        )
        cnt_rev_enc = (
            self._enc(
                json.dumps([r.model_dump(mode="json") for r in cnt_rev_rows]),
                "mo2_threads",
                tid,
                "cnt_rev_table_enc",
                dek_scope,
            )
            if cnt_rev_rows
            else None
        )
        banner_enc = self._enc_opt(
            loss_aversion_banner,
            "mo2_threads",
            tid,
            "loss_aversion_banner_enc",
            dek_scope,
        )

        if row is None:
            row = ThreadModel(
                thread_id=tid,
                external_thread_hmac=ext_hmac,
                external_thread_id_enc=ext_id_enc,
                channel=channel.value,
                project_id=project_id,
                situation_id=situation_id,
                dek_scope=dek_scope.value,
                ui_zone=ui_zone.value,
                workflow_state=workflow_state.value,
                recipient_action=recipient_action.value,
                urgency_tier=urgency_tier.value,
                managerial_mode=managerial_mode.value,
                ball_in_court=ball_in_court.value,
                pre_t0_bucket=pre_t0_bucket.value if pre_t0_bucket is not None else None,
                is_bcc_recipient=1 if is_bcc_recipient else 0,
                allow_one_tap_approve=1 if allow_one_tap_approve else 0,
                sla_due_utc=_opt_iso(sla_due_utc),
                resurface_at_utc=_opt_iso(resurface_at_utc),
                desktop_staged_slot_utc=_opt_iso(desktop_staged_slot_utc),
                subject_enc=subj_enc,
                card_summary_enc=summary_enc,
                precomputed_diff_enc=diff_enc,
                cnt_rev_table_enc=cnt_rev_enc,
                loss_aversion_banner_enc=banner_enc,
                overlay_meta_enc=overlay_enc,
                updated_at_utc=format_utc_iso(ts),
            )
            self._session.add(row)
        else:
            if eff_ext_id is not None:
                target_hmac = self._hmac(eff_ext_id)
                if row.external_thread_hmac != target_hmac:
                    collision = self._session.scalar(
                        select(ThreadModel.thread_id).where(
                            ThreadModel.external_thread_hmac == target_hmac,
                            ThreadModel.thread_id != tid,
                        )
                    )
                    if collision is None:
                        row.external_thread_hmac = target_hmac
            row.external_thread_id_enc = ext_id_enc
            row.project_id = project_id
            row.situation_id = situation_id
            row.dek_scope = dek_scope.value
            row.ui_zone = ui_zone.value
            row.workflow_state = workflow_state.value
            row.recipient_action = recipient_action.value
            row.urgency_tier = urgency_tier.value
            row.managerial_mode = managerial_mode.value
            row.ball_in_court = ball_in_court.value
            row.pre_t0_bucket = pre_t0_bucket.value if pre_t0_bucket is not None else None
            row.is_bcc_recipient = 1 if is_bcc_recipient else 0
            row.allow_one_tap_approve = 1 if allow_one_tap_approve else 0
            row.sla_due_utc = _opt_iso(sla_due_utc)
            row.resurface_at_utc = _opt_iso(resurface_at_utc)
            row.desktop_staged_slot_utc = _opt_iso(desktop_staged_slot_utc)
            row.subject_enc = subj_enc
            row.card_summary_enc = summary_enc
            row.precomputed_diff_enc = diff_enc
            row.cnt_rev_table_enc = cnt_rev_enc
            row.loss_aversion_banner_enc = banner_enc
            row.overlay_meta_enc = overlay_enc
            row.updated_at_utc = format_utc_iso(ts)
        self._session.flush()
        return self._decode_thread(row)

    def update_thread_overlay_meta(
        self,
        thread_id: str,
        overlay_patch: Mapping[str, Any],
        *,
        external_thread_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> ThreadRecord | None:
        """Merge and persist encrypted `overlay_meta_enc` (and optional `external_thread_id`) on `thread_id`."""
        row = self._session.get(ThreadModel, thread_id)
        if row is None:
            return None
        scope = DekScope(row.dek_scope)
        if scope == DekScope.PERSONAL and not self._personal_unlocked:
            raise PrivacyScopeSealedError("Cannot modify overlay metadata on sealed PERSONAL thread.")
        ts = now_utc if now_utc is not None else self._now_utc()
        existing_meta: dict[str, Any] = {}
        if row.overlay_meta_enc is not None:
            parsed = json.loads(
                self._dec(row.overlay_meta_enc, "mo2_threads", thread_id, "overlay_meta_enc", scope)
            )
            if isinstance(parsed, dict):
                existing_meta = parsed
        for k, v in overlay_patch.items():
            if (
                k == "sender_handle"
                and v in ("", "counterparty@example.com")
                and existing_meta.get("sender_handle")
                not in (None, "", "counterparty@example.com")
            ):
                continue
            existing_meta[str(k)] = v
        if external_thread_id is not None and not self._is_synthetic_ext_id(external_thread_id):
            clean_ext = external_thread_id.strip()
            row.external_thread_id_enc = self._enc(
                clean_ext, "mo2_threads", thread_id, "external_thread_id_enc", scope
            )
            existing_meta["external_thread_id"] = clean_ext
        row.overlay_meta_enc = (
            self._enc(
                json.dumps(existing_meta, separators=(",", ":")),
                "mo2_threads",
                thread_id,
                "overlay_meta_enc",
                scope,
            )
            if existing_meta
            else None
        )
        row.updated_at_utc = format_utc_iso(ts)
        self._session.flush()
        return self._decode_thread(row)

    def resolve_thread_counterparty(
        self,
        thread_id: str,
        self_aliases: Collection[str] = (),
    ) -> ContactRecord | None:
        """Resolve primary non-self counterparty `ContactRecord` for `thread_id` from `mo2_interaction_events`."""
        stmt = select(InteractionEventModel).where(InteractionEventModel.thread_id == thread_id)
        if not self._personal_unlocked:
            stmt = stmt.where(InteractionEventModel.dek_scope == DekScope.WORK.value)
        stmt = stmt.order_by(
            InteractionEventModel.occurred_at_utc.desc(),
            InteractionEventModel.event_id.desc(),
        )
        events = self._session.scalars(stmt).all()
        if not events:
            return None
        self_set = {canonicalize_handle(a) for a in self_aliases if a.strip()}
        contact_repo = ContactAndIdentityRepo(
            self._session,
            self._cipher,
            self._keys,
            ram_index=self._ram_index,
            clock=self._clock,
        )
        fallback_contact: ContactRecord | None = None
        for ev in events:
            if not ev.sender_contact_id:
                continue
            contact = contact_repo.get_by_id(ev.sender_contact_id)
            if contact is None:
                continue
            if canonicalize_handle(contact.primary_handle) in self_set:
                continue
            if ev.direction == EventDirection.INBOUND:
                return contact
            if fallback_contact is None:
                fallback_contact = contact
        return fallback_contact

    def list_threads_by_zone(self, ui_zone: UiZone | None = None) -> list[ThreadRecord]:
        stmt = select(ThreadModel)
        if ui_zone is not None:
            stmt = stmt.where(ThreadModel.ui_zone == ui_zone.value)
        if not self._personal_unlocked:
            stmt = stmt.where(ThreadModel.dek_scope == DekScope.WORK.value)
        stmt = stmt.order_by(ThreadModel.updated_at_utc.desc())
        return [self._decode_thread(r) for r in self._session.scalars(stmt).all()]

    def exists_event_by_external_id(self, external_msg_id: str) -> bool:
        msg_hmac = self._hmac(external_msg_id)
        found = self._session.scalar(
            select(InteractionEventModel.event_id).where(
                InteractionEventModel.external_msg_hmac == msg_hmac
            )
        )
        return found is not None

    def reconcile_event_occurred_at_by_external_id(
        self,
        external_msg_id: str,
        authoritative_occurred_at_utc: datetime,
        *,
        tolerance_seconds: float = 2.0,
    ) -> bool:
        """Update `InteractionEventModel.occurred_at_utc` & parent thread clock from provider `internalDate`."""
        msg_hmac = self._hmac(external_msg_id)
        row = self._session.scalar(
            select(InteractionEventModel).where(
                InteractionEventModel.external_msg_hmac == msg_hmac
            )
        )
        if row is None:
            return False
        scope = DekScope(row.dek_scope)
        if scope == DekScope.PERSONAL and not self._personal_unlocked:
            return False
        auth_utc = parse_utc_iso(format_utc_iso(authoritative_occurred_at_utc))
        curr_utc = parse_utc_iso(row.occurred_at_utc)
        if abs((auth_utc - curr_utc).total_seconds()) <= tolerance_seconds:
            return False
        row.occurred_at_utc = format_utc_iso(auth_utc)
        thr_row = self._session.get(ThreadModel, row.thread_id)
        if thr_row is not None:
            all_ev_ts = [
                parse_utc_iso(ts_str)
                for ts_str in self._session.scalars(
                    select(InteractionEventModel.occurred_at_utc).where(
                        InteractionEventModel.thread_id == row.thread_id
                    )
                ).all()
            ]
            latest_ev_utc = max(all_ev_ts) if all_ev_ts else auth_utc
            latest_iso = format_utc_iso(latest_ev_utc)
            self.update_thread_overlay_meta(
                row.thread_id,
                {"event_occurred_at_utc": latest_iso},
            )
            thr_row.updated_at_utc = latest_iso
        self._session.flush()
        return True

    def get_persisted_embedding_by_external_id(
        self, external_msg_id: str
    ) -> tuple[float, ...] | None:
        """Return persisted `dense_embedding_enc` vector if already stored for `external_msg_id` (`0` API re-calls)."""
        msg_hmac = self._hmac(external_msg_id)
        row = self._session.scalar(
            select(InteractionEventModel).where(
                InteractionEventModel.external_msg_hmac == msg_hmac
            )
        )
        if row is None or row.dense_embedding_enc is None:
            return None
        scope = DekScope(row.dek_scope)
        if scope == DekScope.PERSONAL and not self._personal_unlocked:
            return None
        raw_b = self._dec_blob(
            row.dense_embedding_enc,
            "mo2_interaction_events",
            row.event_id,
            "dense_embedding_enc",
            scope,
        )
        if len(raw_b) < 4 or len(raw_b) % 4 != 0:
            return None
        return tuple(float(x) for x in np.frombuffer(raw_b, dtype=np.float32))

    def set_event_embedding(
        self,
        event_id: str,
        dense_embedding: Sequence[float] | bytes,
    ) -> None:
        """Persist `dense_embedding` on an existing `InteractionEventModel` once."""
        row = self._session.get(InteractionEventModel, event_id)
        if row is None:
            return
        scope = DekScope(row.dek_scope)
        if scope == DekScope.PERSONAL and not self._personal_unlocked:
            return
        raw_vec_bytes = (
            dense_embedding
            if isinstance(dense_embedding, bytes)
            else np.asarray(dense_embedding, dtype=np.float32).tobytes()
        )
        row.dense_embedding_enc = self._enc_blob(
            raw_vec_bytes,
            "mo2_interaction_events",
            row.event_id,
            "dense_embedding_enc",
            scope,
        )
        self._session.flush()

    def find_by_root_claim_hash(self, root_claim_hash: str) -> list[InteractionEventRecord]:
        stmt = select(InteractionEventModel).where(
            InteractionEventModel.root_claim_hash == root_claim_hash
        )
        if not self._personal_unlocked:
            stmt = stmt.where(InteractionEventModel.dek_scope == DekScope.WORK.value)
        stmt = stmt.order_by(InteractionEventModel.occurred_at_utc.asc())
        return [self._decode_event(r) for r in self._session.scalars(stmt).all()]

    def append_event(
        self,
        *,
        thread_id: str,
        external_msg_id: str,
        root_claim_hash: str,
        direction: EventDirection,
        channel: ChannelKind,
        dek_scope: DekScope,
        occurred_at_utc: datetime,
        raw_body: str,
        normalized_text: str,
        sparse_terms: Sequence[str] = (),
        project_id: str | None = None,
        situation_id: str | None = None,
        subthread_bundle_id: str | None = None,
        issue_resolution_pair_id: str | None = None,
        sender_contact_id: str | None = None,
        recipient_role_prior: RecipientRole = RecipientRole.PRIMARY,
        tier1_overridden_by_tier2: bool = False,
        is_forwarded_copy: bool = False,
        spf_dkim_status: str = "PASS",
        recap_highlights: str | None = None,
        recap_topic_minutes: str | None = None,
        dense_embedding: Sequence[float] | bytes | None = None,
        event_id: str | None = None,
    ) -> InteractionEventRecord:
        eid = event_id or str(uuid.uuid4())
        msg_hmac = self._hmac(external_msg_id)

        emb_enc: bytes | None = None
        raw_vec_bytes: bytes | None = None
        if dense_embedding is not None:
            raw_vec_bytes = (
                dense_embedding
                if isinstance(dense_embedding, bytes)
                else np.asarray(dense_embedding, dtype=np.float32).tobytes()
            )
            emb_enc = self._enc_blob(
                raw_vec_bytes,
                "mo2_interaction_events",
                eid,
                "dense_embedding_enc",
                dek_scope,
            )

        clean_raw_body = dedup_repeated_text_block(raw_body)
        clean_norm_text = dedup_repeated_text_block(normalized_text)
        row = InteractionEventModel(
            event_id=eid,
            thread_id=thread_id,
            project_id=project_id,
            situation_id=situation_id,
            external_msg_hmac=msg_hmac,
            root_claim_hash=root_claim_hash,
            subthread_bundle_id=subthread_bundle_id,
            issue_resolution_pair_id=issue_resolution_pair_id,
            sender_contact_id=sender_contact_id,
            direction=direction.value,
            channel=channel.value,
            dek_scope=dek_scope.value,
            recipient_role_prior=recipient_role_prior.value,
            tier1_overridden_by_tier2=1 if tier1_overridden_by_tier2 else 0,
            is_forwarded_copy=1 if is_forwarded_copy else 0,
            spf_dkim_status=spf_dkim_status,
            occurred_at_utc=format_utc_iso(occurred_at_utc),
            raw_body_enc=self._enc(
                clean_raw_body, "mo2_interaction_events", eid, "raw_body_enc", dek_scope
            ),
            normalized_text_enc=self._enc(
                clean_norm_text,
                "mo2_interaction_events",
                eid,
                "normalized_text_enc",
                dek_scope,
            ),
            sparse_terms_enc=self._enc(
                json.dumps(list(sparse_terms)),
                "mo2_interaction_events",
                eid,
                "sparse_terms_enc",
                dek_scope,
            ),
            recap_highlights_enc=self._enc_opt(
                recap_highlights,
                "mo2_interaction_events",
                eid,
                "recap_highlights_enc",
                dek_scope,
            ),
            recap_topic_minutes_enc=self._enc_opt(
                recap_topic_minutes,
                "mo2_interaction_events",
                eid,
                "recap_topic_minutes_enc",
                dek_scope,
            ),
            dense_embedding_enc=emb_enc,
        )
        self._session.add(row)
        self._session.flush()

        if self._ram_index is not None and (
            dek_scope == DekScope.WORK or self._personal_unlocked
        ):
            ev_tier = (
                EvidenceTier.G2_CALL_OR_MEETING
                if channel in {ChannelKind.VOICE_CALL, ChannelKind.MEETING_AUDIO}
                else EvidenceTier.G3_WHATSAPP_OR_ZIP
                if channel in {ChannelKind.WHATSAPP, ChannelKind.WHATSAPP_ZIP}
                else EvidenceTier.G1_WRITTEN_THREAD
            )
            self._ram_index.upsert_document(
                RamIndexDocument(
                    item_id=eid,
                    item_kind="EVENT",
                    dek_scope=dek_scope,
                    evidence_tier=ev_tier,
                    title_text=normalized_text[:100],
                    body_text=normalized_text,
                    valid_from_utc=occurred_at_utc,
                    situation_id=situation_id,
                    project_id=project_id,
                    contact_ids=(sender_contact_id,) if sender_contact_id else (),
                    sparse_terms=tuple(sparse_terms),
                    embedding=raw_vec_bytes,
                )
            )
        return self._decode_event(row)

    def list_thread_events(self, thread_id: str) -> list[InteractionEventRecord]:
        stmt = select(InteractionEventModel).where(InteractionEventModel.thread_id == thread_id)
        if not self._personal_unlocked:
            stmt = stmt.where(InteractionEventModel.dek_scope == DekScope.WORK.value)
        stmt = stmt.order_by(
            InteractionEventModel.occurred_at_utc.asc(),
            InteractionEventModel.event_id.asc(),
        )
        return [self._decode_event(r) for r in self._session.scalars(stmt).all()]

    def list_situation_events(
        self,
        situation_id: str | None,
        *,
        fallback_thread_id: str | None = None,
        dedup_by_claim_hash: bool = True,
    ) -> list[InteractionEventRecord]:
        """Return chronological omnichannel events across `situation_id` (read-time deduplicated by `root_claim_hash`)."""
        predicates = []
        fb_tid = fallback_thread_id.strip() if fallback_thread_id and fallback_thread_id.strip() else None
        if situation_id is not None and situation_id.strip():
            sid = situation_id.strip()
            predicates.append(InteractionEventModel.situation_id == sid)
            sit_thread_ids = list(
                self._session.scalars(
                    select(ThreadModel.thread_id).where(
                        ThreadModel.situation_id == sid,
                        ThreadModel.channel.notin_(
                            [ChannelKind.WHATSAPP.value, ChannelKind.WHATSAPP_ZIP.value]
                        ),
                    )
                ).all()
            )
            if sit_thread_ids:
                predicates.append(
                    and_(
                        InteractionEventModel.thread_id.in_(sit_thread_ids),
                        InteractionEventModel.situation_id.is_(None),
                    )
                )
        if fb_tid is not None:
            predicates.append(InteractionEventModel.thread_id == fb_tid)
        if not predicates:
            return []

        stmt = select(InteractionEventModel).where(or_(*predicates))
        if not self._personal_unlocked:
            stmt = stmt.where(InteractionEventModel.dek_scope == DekScope.WORK.value)
        stmt = stmt.order_by(
            InteractionEventModel.occurred_at_utc.asc(),
            InteractionEventModel.event_id.asc(),
        )
        raw_rows = list(self._session.scalars(stmt).all())
        seen_eids: set[str] = set()
        dedup_index: dict[tuple[str, str, str], int] = {}
        chosen_rows: list[InteractionEventModel] = []
        for row in raw_rows:
            if row.event_id in seen_eids:
                continue
            seen_eids.add(row.event_id)
            if dedup_by_claim_hash and row.root_claim_hash:
                claim_key = (row.direction, row.sender_contact_id or "", row.root_claim_hash)
                prev_idx = dedup_index.get(claim_key)
                if prev_idx is not None:
                    # Prefer the copy attached to `fallback_thread_id` if present; never delete DB rows
                    if fb_tid is not None and row.thread_id == fb_tid and chosen_rows[prev_idx].thread_id != fb_tid:
                        chosen_rows[prev_idx] = row
                    continue
                dedup_index[claim_key] = len(chosen_rows)
            chosen_rows.append(row)
        decoded_list = [self._decode_event(r) for r in chosen_rows]
        if not dedup_by_claim_hash:
            return decoded_list
        norm_dedup_idx: dict[tuple[str, str, str], int] = {}
        final_events: list[InteractionEventRecord] = []
        for dec_ev in decoded_list:
            norm_txt = " ".join(dec_ev.normalized_text.split()).casefold()
            if len(norm_txt) >= 12:
                nkey = (dec_ev.direction.value, dec_ev.sender_contact_id or "", norm_txt)
                existing_pos = norm_dedup_idx.get(nkey)
                if existing_pos is not None:
                    if (
                        fb_tid is not None
                        and dec_ev.thread_id == fb_tid
                        and final_events[existing_pos].thread_id != fb_tid
                    ):
                        final_events[existing_pos] = dec_ev
                    continue
                norm_dedup_idx[nkey] = len(final_events)
            final_events.append(dec_ev)
        return final_events

    def _decode_thread(self, row: ThreadModel) -> ThreadRecord:
        scope = DekScope(row.dek_scope)
        tid = row.thread_id
        cnt_rows: tuple[CntRevDiffRow, ...] = ()
        if row.cnt_rev_table_enc is not None:
            parsed = json.loads(
                self._dec(
                    row.cnt_rev_table_enc, "mo2_threads", tid, "cnt_rev_table_enc", scope
                )
            )
            cnt_rows = tuple(CntRevDiffRow.model_validate(item) for item in parsed)
        overlay_dict: dict[str, Any] = {}
        if row.overlay_meta_enc is not None:
            parsed_meta = json.loads(
                self._dec(row.overlay_meta_enc, "mo2_threads", tid, "overlay_meta_enc", scope)
            )
            if isinstance(parsed_meta, dict):
                overlay_dict = parsed_meta
        ext_id = self._dec_opt(
            row.external_thread_id_enc,
            "mo2_threads",
            tid,
            "external_thread_id_enc",
            scope,
        )
        if ext_id is None:
            cand_ext = overlay_dict.get("external_thread_id")
            if isinstance(cand_ext, str) and not self._is_synthetic_ext_id(cand_ext):
                ext_id = cand_ext.strip()
        return ThreadRecord(
            thread_id=tid,
            external_thread_hmac=row.external_thread_hmac,
            external_thread_id=ext_id,
            channel=ChannelKind(row.channel),
            project_id=row.project_id,
            situation_id=row.situation_id,
            dek_scope=scope,
            ui_zone=UiZone(row.ui_zone),
            workflow_state=ThreadWorkflowState(row.workflow_state),
            recipient_action=RecipientAction(row.recipient_action),
            urgency_tier=UrgencyTier(row.urgency_tier),
            managerial_mode=ManagerialMode(row.managerial_mode),
            ball_in_court=BallInCourt(row.ball_in_court),
            pre_t0_bucket=PreT0Bucket(row.pre_t0_bucket) if row.pre_t0_bucket else None,
            is_bcc_recipient=bool(row.is_bcc_recipient),
            allow_one_tap_approve=bool(row.allow_one_tap_approve),
            sla_due_utc=_opt_parse_iso(row.sla_due_utc),
            resurface_at_utc=_opt_parse_iso(row.resurface_at_utc),
            desktop_staged_slot_utc=_opt_parse_iso(row.desktop_staged_slot_utc),
            subject=self._dec(row.subject_enc, "mo2_threads", tid, "subject_enc", scope),
            card_summary=(
                dedup_repeated_text_block(raw_card_summary)
                if (
                    raw_card_summary := self._dec_opt(
                        row.card_summary_enc, "mo2_threads", tid, "card_summary_enc", scope
                    )
                )
                is not None
                else None
            ),
            precomputed_diff=self._dec_opt(
                row.precomputed_diff_enc,
                "mo2_threads",
                tid,
                "precomputed_diff_enc",
                scope,
            ),
            cnt_rev_rows=cnt_rows,
            loss_aversion_banner=self._dec_opt(
                row.loss_aversion_banner_enc,
                "mo2_threads",
                tid,
                "loss_aversion_banner_enc",
                scope,
            ),
            overlay_meta=overlay_dict,
            updated_at_utc=parse_utc_iso(row.updated_at_utc),
        )

    def _decode_event(self, row: InteractionEventModel) -> InteractionEventRecord:
        scope = DekScope(row.dek_scope)
        eid = row.event_id
        vec_tuple: tuple[float, ...] | None = None
        if row.dense_embedding_enc is not None:
            raw_b = self._dec_blob(
                row.dense_embedding_enc,
                "mo2_interaction_events",
                eid,
                "dense_embedding_enc",
                scope,
            )
            if len(raw_b) >= 4 and len(raw_b) % 4 == 0:
                vec_tuple = tuple(float(x) for x in np.frombuffer(raw_b, dtype=np.float32))
        sparse_raw = json.loads(
            self._dec(
                row.sparse_terms_enc,
                "mo2_interaction_events",
                eid,
                "sparse_terms_enc",
                scope,
            )
        )
        return InteractionEventRecord(
            event_id=eid,
            thread_id=row.thread_id,
            project_id=row.project_id,
            situation_id=row.situation_id,
            external_msg_hmac=row.external_msg_hmac,
            root_claim_hash=row.root_claim_hash,
            subthread_bundle_id=row.subthread_bundle_id,
            issue_resolution_pair_id=row.issue_resolution_pair_id,
            sender_contact_id=row.sender_contact_id,
            direction=EventDirection(row.direction),
            channel=ChannelKind(row.channel),
            dek_scope=scope,
            recipient_role_prior=RecipientRole(row.recipient_role_prior),
            tier1_overridden_by_tier2=bool(row.tier1_overridden_by_tier2),
            is_forwarded_copy=bool(row.is_forwarded_copy),
            spf_dkim_status=row.spf_dkim_status,
            occurred_at_utc=parse_utc_iso(row.occurred_at_utc),
            raw_body=dedup_repeated_text_block(
                self._dec(
                    row.raw_body_enc, "mo2_interaction_events", eid, "raw_body_enc", scope
                )
            ),
            normalized_text=dedup_repeated_text_block(
                self._dec(
                    row.normalized_text_enc,
                    "mo2_interaction_events",
                    eid,
                    "normalized_text_enc",
                    scope,
                )
            ),
            sparse_terms=tuple(str(t) for t in sparse_raw),
            recap_highlights=self._dec_opt(
                row.recap_highlights_enc,
                "mo2_interaction_events",
                eid,
                "recap_highlights_enc",
                scope,
            ),
            recap_topic_minutes=self._dec_opt(
                row.recap_topic_minutes_enc,
                "mo2_interaction_events",
                eid,
                "recap_topic_minutes_enc",
                scope,
            ),
            dense_embedding=vec_tuple,
        )


# ============================================================================
# 4. SemanticAtomAndFactRepo (`STEP_02` § 5)
# ============================================================================


class SemanticAtomAndFactRepo(_BaseEncryptedRepo):
    """Bi-temporal semantic atom, graph relation (`SUPERSEDES`), temporal fact & decay repo."""

    def insert_atom(
        self,
        atom: SemanticAtomDto,
        *,
        recorded_at_utc: datetime | None = None,
        embedding: Sequence[float] | bytes | None = None,
    ) -> SemanticAtomDto:
        ts = recorded_at_utc if recorded_at_utc is not None else self._now_utc()
        aid = atom.atom_id
        scope = atom.dek_scope
        slot_hmac = self._hmac(atom.entity_slot_key)

        believed_payload = json.dumps(
            {
                "contact_ids": list(atom.believed_by_contact_ids),
                "entity_slot_key": atom.entity_slot_key,
            },
            separators=(",", ":"),
        )
        row = SemanticAtomModel(
            atom_id=aid,
            project_id=atom.project_id,
            situation_id=atom.situation_id,
            source_event_id=atom.source_event_id,
            speaker_contact_id=atom.speaker_contact_id,
            dek_scope=scope.value,
            atom_kind=atom.atom_kind.value,
            polarity=atom.polarity.value,
            epistemic_status=atom.epistemic_status.value,
            volatility_class=atom.volatility_class.value,
            freshness_ttl_hours=atom.freshness_ttl_hours,
            memory_tier=atom.memory_tier.value,
            activation_score=atom.activation_score,
            entity_slot_hmac=slot_hmac,
            cnt_baseline_value_enc=self._enc_opt(
                atom.cnt_baseline_value,
                "mo2_semantic_atoms",
                aid,
                "cnt_baseline_value_enc",
                scope,
            ),
            rev_current_value_enc=self._enc(
                atom.rev_current_value,
                "mo2_semantic_atoms",
                aid,
                "rev_current_value_enc",
                scope,
            ),
            citation_prose_atom_enc=self._enc(
                atom.citation_prose_atom,
                "mo2_semantic_atoms",
                aid,
                "citation_prose_atom_enc",
                scope,
            ),
            evidence_quote_span_enc=self._enc(
                atom.evidence_quote_span,
                "mo2_semantic_atoms",
                aid,
                "evidence_quote_span_enc",
                scope,
            ),
            believed_by_enc=self._enc(
                believed_payload, "mo2_semantic_atoms", aid, "believed_by_enc", scope
            ),
            valid_from_utc=format_utc_iso(atom.valid_from_utc),
            valid_until_utc=_opt_iso(atom.valid_until_utc),
            recorded_at_utc=format_utc_iso(ts),
            expired_at_utc=_opt_iso(atom.valid_until_utc),
        )
        self._session.add(row)
        self._session.flush()

        if (
            self._ram_index is not None
            and atom.memory_tier != MemoryTier.CONDENSED_ARCHIVE
            and (scope == DekScope.WORK or self._personal_unlocked)
        ):
            contacts = (
                tuple(
                    dict.fromkeys(
                        ([atom.speaker_contact_id] if atom.speaker_contact_id else [])
                        + list(atom.believed_by_contact_ids)
                    )
                )
            )
            self._ram_index.upsert_document(
                RamIndexDocument(
                    item_id=aid,
                    item_kind="ATOM",
                    dek_scope=scope,
                    evidence_tier=EvidenceTier.G1_WRITTEN_THREAD,
                    title_text=atom.citation_prose_atom,
                    body_text=f"{atom.evidence_quote_span} {atom.rev_current_value}".strip(),
                    valid_from_utc=atom.valid_from_utc,
                    situation_id=atom.situation_id,
                    project_id=atom.project_id,
                    contact_ids=contacts,
                    sparse_terms=(atom.entity_slot_key,),
                    embedding=embedding,
                    volatility_class=atom.volatility_class,
                    freshness_ttl_hours=atom.freshness_ttl_hours,
                    memory_tier=atom.memory_tier,
                    activation_score=atom.activation_score,
                )
            )
        return self._decode_atom(row)

    def link_atom_relation(
        self,
        from_atom_id: str,
        to_atom_id: str,
        relation_kind: AtomRelationKind,
        *,
        rel_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> AtomRelationModel:
        """Link typed atom edge; `SUPERSEDES` closes `valid_until_utc` on `to_atom_id`."""
        ts = now_utc if now_utc is not None else self._now_utc()
        ts_iso = format_utc_iso(ts)

        existing = self._session.scalar(
            select(AtomRelationModel).where(
                AtomRelationModel.from_atom_id == from_atom_id,
                AtomRelationModel.to_atom_id == to_atom_id,
                AtomRelationModel.relation_kind == relation_kind.value,
            )
        )
        if existing is None:
            existing = AtomRelationModel(
                rel_id=rel_id or str(uuid.uuid4()),
                from_atom_id=from_atom_id,
                to_atom_id=to_atom_id,
                relation_kind=relation_kind.value,
                created_at_utc=ts_iso,
            )
            self._session.add(existing)

        if relation_kind == AtomRelationKind.SUPERSEDES:
            from_atom = self._session.get(SemanticAtomModel, from_atom_id)
            superseded_atom = self._session.get(SemanticAtomModel, to_atom_id)
            if superseded_atom is not None and superseded_atom.valid_until_utc is None:
                close_iso = (
                    from_atom.valid_from_utc if from_atom is not None else ts_iso
                )
                superseded_atom.valid_until_utc = close_iso
                superseded_atom.expired_at_utc = ts_iso

        self._session.flush()
        return existing

    def get_active_atoms_for_slot(
        self,
        entity_slot_key: str,
        *,
        situation_id: str | None = None,
    ) -> list[SemanticAtomDto]:
        slot_hmac = self._hmac(entity_slot_key)
        stmt = select(SemanticAtomModel).where(
            SemanticAtomModel.entity_slot_hmac == slot_hmac,
            SemanticAtomModel.valid_until_utc.is_(None),
        )
        if situation_id is not None:
            stmt = stmt.where(SemanticAtomModel.situation_id == situation_id)
        if not self._personal_unlocked:
            stmt = stmt.where(SemanticAtomModel.dek_scope == DekScope.WORK.value)
        stmt = stmt.order_by(SemanticAtomModel.valid_from_utc.desc())
        return [self._decode_atom(r) for r in self._session.scalars(stmt).all()]

    def list_situation_hot_atoms(self, situation_id: str) -> list[SemanticAtomDto]:
        stmt = select(SemanticAtomModel).where(
            SemanticAtomModel.situation_id == situation_id,
            SemanticAtomModel.memory_tier != MemoryTier.CONDENSED_ARCHIVE.value,
            SemanticAtomModel.valid_until_utc.is_(None),
        )
        if not self._personal_unlocked:
            stmt = stmt.where(SemanticAtomModel.dek_scope == DekScope.WORK.value)
        stmt = stmt.order_by(
            SemanticAtomModel.activation_score.desc(),
            SemanticAtomModel.valid_from_utc.desc(),
        )
        return [self._decode_atom(r) for r in self._session.scalars(stmt).all()]

    def list_project_hot_atoms(self, project_id: str) -> list[SemanticAtomDto]:
        stmt = select(SemanticAtomModel).where(
            SemanticAtomModel.project_id == project_id,
            SemanticAtomModel.memory_tier != MemoryTier.CONDENSED_ARCHIVE.value,
            SemanticAtomModel.valid_until_utc.is_(None),
        )
        if not self._personal_unlocked:
            stmt = stmt.where(SemanticAtomModel.dek_scope == DekScope.WORK.value)
        stmt = stmt.order_by(
            SemanticAtomModel.activation_score.desc(),
            SemanticAtomModel.valid_from_utc.desc(),
        )
        return [self._decode_atom(r) for r in self._session.scalars(stmt).all()]

    def upsert_temporal_fact(
        self,
        *,
        source_event_id: str,
        subject: str,
        predicate: str,
        value: str,
        epistemic_status: EpistemicStatus | str,
        volatility_class: FactVolatility = FactVolatility.DURABLE_CONTRACT,
        dek_scope: DekScope = DekScope.WORK,
        situation_id: str | None = None,
        contact_id: str | None = None,
        freshness_ttl_hours: int | None = None,
        valid_from_utc: datetime | None = None,
        valid_until_utc: datetime | None = None,
        recorded_at_utc: datetime | None = None,
        supersede_prior_active: bool = True,
        fact_id: str | None = None,
    ) -> TemporalFactRecord:
        norm_epistemic = EpistemicStatus.from_temporal_fact_alias(epistemic_status)
        ts_rec = recorded_at_utc if recorded_at_utc is not None else self._now_utc()
        ts_from = valid_from_utc if valid_from_utc is not None else ts_rec
        fid = fact_id or str(uuid.uuid4())
        pred_hmac = self._hmac(f"{subject.strip().lower()}::{predicate.strip().lower()}")

        eff_valid_until = valid_until_utc
        superseded_by_id: str | None = None
        if supersede_prior_active and norm_epistemic == EpistemicStatus.AUTHORITATIVE:
            prior_stmt = select(TemporalFactModel).where(
                TemporalFactModel.entity_predicate_hmac == pred_hmac,
                TemporalFactModel.valid_until_utc.is_(None),
                TemporalFactModel.dek_scope == dek_scope.value,
                TemporalFactModel.fact_id != fid,
            )
            if situation_id is not None:
                prior_stmt = prior_stmt.where(TemporalFactModel.situation_id == situation_id)
            priors = self._session.scalars(prior_stmt).all()
            newer_priors = [p for p in priors if parse_utc_iso(p.valid_from_utc) > ts_from]
            if newer_priors:
                # Out-of-order historical arrival (valid_from < active fact's valid_from):
                # keep newer truth active and insert older observation already closed!
                earliest_newer = min(
                    newer_priors, key=lambda p: parse_utc_iso(p.valid_from_utc)
                )
                eff_valid_until = parse_utc_iso(earliest_newer.valid_from_utc)
                superseded_by_id = earliest_newer.fact_id
            else:
                for prior in priors:
                    prior.valid_until_utc = format_utc_iso(ts_from)
                    prior.superseded_by_fact_id = fid

        row = self._session.get(TemporalFactModel, fid)
        subj_enc = self._enc(subject, "mo2_temporal_facts", fid, "subject_enc", dek_scope)
        pred_enc = self._enc(
            predicate, "mo2_temporal_facts", fid, "predicate_enc", dek_scope
        )
        val_enc = self._enc(value, "mo2_temporal_facts", fid, "value_enc", dek_scope)
        if row is None:
            row = TemporalFactModel(
                fact_id=fid,
                situation_id=situation_id,
                contact_id=contact_id,
                source_event_id=source_event_id,
                dek_scope=dek_scope.value,
                entity_predicate_hmac=pred_hmac,
                epistemic_status=norm_epistemic.value,
                volatility_class=volatility_class.value,
                freshness_ttl_hours=freshness_ttl_hours,
                subject_enc=subj_enc,
                predicate_enc=pred_enc,
                value_enc=val_enc,
                valid_from_utc=format_utc_iso(ts_from),
                valid_until_utc=_opt_iso(eff_valid_until),
                recorded_at_utc=format_utc_iso(ts_rec),
                superseded_by_fact_id=superseded_by_id,
            )
            self._session.add(row)
        else:
            row.epistemic_status = norm_epistemic.value
            row.volatility_class = volatility_class.value
            row.freshness_ttl_hours = freshness_ttl_hours
            row.subject_enc = subj_enc
            row.predicate_enc = pred_enc
            row.value_enc = val_enc
            row.valid_until_utc = _opt_iso(eff_valid_until)
        self._session.flush()
        return self._decode_fact(row)

    def list_temporal_facts(
        self,
        *,
        subject: str | None = None,
        predicate: str | None = None,
        situation_id: str | None = None,
        active_only: bool = False,
    ) -> list[TemporalFactRecord]:
        stmt = select(TemporalFactModel)
        if subject is not None and predicate is not None:
            pred_hmac = self._hmac(f"{subject.strip().lower()}::{predicate.strip().lower()}")
            stmt = stmt.where(TemporalFactModel.entity_predicate_hmac == pred_hmac)
        if situation_id is not None:
            stmt = stmt.where(TemporalFactModel.situation_id == situation_id)
        if active_only:
            stmt = stmt.where(TemporalFactModel.valid_until_utc.is_(None))
        if not self._personal_unlocked:
            stmt = stmt.where(TemporalFactModel.dek_scope == DekScope.WORK.value)
        stmt = stmt.order_by(TemporalFactModel.valid_from_utc.asc())
        decoded = [self._decode_fact(r) for r in self._session.scalars(stmt).all()]
        if subject is not None and predicate is None:
            s_low = subject.strip().lower()
            decoded = [f for f in decoded if f.subject.strip().lower() == s_low]
        elif predicate is not None and subject is None:
            p_low = predicate.strip().lower()
            decoded = [f for f in decoded if f.predicate.strip().lower() == p_low]
        return decoded

    def apply_decay_batch(
        self,
        now_utc: datetime,
        *,
        referenced_atom_ids: Sequence[str] = (),
        warm_threshold: float = 0.35,
        archive_threshold: float = 0.10,
    ) -> int:
        """Apply exponential activation decay (`DecayLambdaPerDay`) + `DecayRefBoost`."""
        ref_set = set(referenced_atom_ids)
        stmt = select(SemanticAtomModel).where(
            SemanticAtomModel.memory_tier != MemoryTier.CONDENSED_ARCHIVE.value
        )
        if not self._personal_unlocked:
            stmt = stmt.where(SemanticAtomModel.dek_scope == DekScope.WORK.value)

        updated = 0
        for row in self._session.scalars(stmt).all():
            anchor_dt = parse_utc_iso(row.recorded_at_utc)
            age_days = max(0.0, (now_utc - anchor_dt).total_seconds() / 86_400.0)
            decayed = math.exp(-DecayLambdaPerDay * age_days)
            if row.atom_id in ref_set:
                decayed = min(1.0, decayed + DecayRefBoost)

            new_tier = (
                MemoryTier.HOT_ACTIVE
                if decayed >= warm_threshold
                else MemoryTier.WARM_RECENT
                if decayed >= archive_threshold
                else MemoryTier.CONDENSED_ARCHIVE
            )
            row.activation_score = round(decayed, 6)
            row.memory_tier = new_tier.value
            if new_tier == MemoryTier.CONDENSED_ARCHIVE and self._ram_index is not None:
                self._ram_index.remove_document(row.atom_id)
            updated += 1

        self._session.flush()
        return updated

    def _decode_atom(self, row: SemanticAtomModel) -> SemanticAtomDto:
        scope = DekScope(row.dek_scope)
        aid = row.atom_id
        believed_ids: tuple[str, ...] = ()
        slot_key = row.entity_slot_hmac
        if row.believed_by_enc is not None:
            raw_bel = self._dec(
                row.believed_by_enc, "mo2_semantic_atoms", aid, "believed_by_enc", scope
            )
            parsed = json.loads(raw_bel)
            if isinstance(parsed, dict):
                believed_ids = tuple(str(c) for c in parsed.get("contact_ids", []))
                slot_key = str(parsed.get("entity_slot_key", row.entity_slot_hmac))
            elif isinstance(parsed, list):
                believed_ids = tuple(str(c) for c in parsed)
        return SemanticAtomDto(
            atom_id=aid,
            project_id=row.project_id,
            situation_id=row.situation_id,
            source_event_id=row.source_event_id,
            speaker_contact_id=row.speaker_contact_id,
            dek_scope=scope,
            atom_kind=AtomKind(row.atom_kind),
            polarity=Polarity(row.polarity),
            epistemic_status=EpistemicStatus(row.epistemic_status),
            volatility_class=FactVolatility(row.volatility_class),
            freshness_ttl_hours=row.freshness_ttl_hours,
            memory_tier=MemoryTier(row.memory_tier),
            activation_score=float(row.activation_score),
            entity_slot_key=slot_key,
            cnt_baseline_value=self._dec_opt(
                row.cnt_baseline_value_enc,
                "mo2_semantic_atoms",
                aid,
                "cnt_baseline_value_enc",
                scope,
            ),
            rev_current_value=self._dec(
                row.rev_current_value_enc,
                "mo2_semantic_atoms",
                aid,
                "rev_current_value_enc",
                scope,
            ),
            citation_prose_atom=self._dec(
                row.citation_prose_atom_enc,
                "mo2_semantic_atoms",
                aid,
                "citation_prose_atom_enc",
                scope,
            ),
            evidence_quote_span=self._dec(
                row.evidence_quote_span_enc,
                "mo2_semantic_atoms",
                aid,
                "evidence_quote_span_enc",
                scope,
            ),
            believed_by_contact_ids=believed_ids,
            valid_from_utc=parse_utc_iso(row.valid_from_utc),
            valid_until_utc=_opt_parse_iso(row.valid_until_utc),
        )

    def _decode_fact(self, row: TemporalFactModel) -> TemporalFactRecord:
        scope = DekScope(row.dek_scope)
        fid = row.fact_id
        return TemporalFactRecord(
            fact_id=fid,
            situation_id=row.situation_id,
            contact_id=row.contact_id,
            source_event_id=row.source_event_id,
            dek_scope=scope,
            entity_predicate_hmac=row.entity_predicate_hmac,
            epistemic_status=EpistemicStatus(row.epistemic_status),
            volatility_class=FactVolatility(row.volatility_class),
            freshness_ttl_hours=row.freshness_ttl_hours,
            subject=self._dec(
                row.subject_enc, "mo2_temporal_facts", fid, "subject_enc", scope
            ),
            predicate=self._dec(
                row.predicate_enc, "mo2_temporal_facts", fid, "predicate_enc", scope
            ),
            value=self._dec(row.value_enc, "mo2_temporal_facts", fid, "value_enc", scope),
            valid_from_utc=parse_utc_iso(row.valid_from_utc),
            valid_until_utc=_opt_parse_iso(row.valid_until_utc),
            recorded_at_utc=parse_utc_iso(row.recorded_at_utc),
            superseded_by_fact_id=row.superseded_by_fact_id,
        )


# ============================================================================
# 5. CommitmentAndOccasionRepo (`STEP_02` § 5)
# ============================================================================


class CommitmentAndOccasionRepo(_BaseEncryptedRepo):
    """Actionable commitments (`<= 9` words, Mode B `WORK`-only filter) & occasions repo."""

    def upsert_commitment(
        self,
        cmt: CommitmentDto,
        *,
        supersedes_commitment_id: str | None = None,
        blocker_or_partial_note: str | None = None,
    ) -> CommitmentDto:
        word_count = len(cmt.title_short.strip().split())
        if word_count == 0 or word_count > MaxCommitmentTitleWords:
            raise ValueError(
                f"Commitment title_short must have 1..{MaxCommitmentTitleWords} words (got {word_count})."
            )

        cid = cmt.commitment_id
        scope = cmt.dek_scope
        if supersedes_commitment_id is not None:
            prior = self._session.get(CommitmentModel, supersedes_commitment_id)
            if prior is not None:
                prior.status = CommitmentStatus.SUPERSEDED.value

        title_enc = self._enc(
            cmt.title_short.strip(), "mo2_commitments", cid, "title_short_enc", scope
        )
        quote_enc = self._enc(
            cmt.evidence_quote, "mo2_commitments", cid, "evidence_quote_enc", scope
        )
        note_enc = self._enc_opt(
            blocker_or_partial_note,
            "mo2_commitments",
            cid,
            "blocker_or_partial_note_enc",
            scope,
        )

        row = self._session.get(CommitmentModel, cid)
        if row is None:
            row = CommitmentModel(
                commitment_id=cid,
                atom_id=cmt.atom_id,
                project_id=cmt.project_id,
                situation_id=cmt.situation_id,
                thread_id=cmt.thread_id,
                supersedes_commitment_id=supersedes_commitment_id,
                dek_scope=scope.value,
                direction=cmt.direction.value,
                counterparty_contact_id=cmt.counterparty_contact_id,
                delegate_contact_id=cmt.delegate_contact_id,
                creditor_contact_id=cmt.creditor_contact_id,
                sponsor_user_id=cmt.sponsor_user_id,
                status=cmt.status.value,
                polarity=cmt.polarity.value,
                deadline_type=cmt.deadline_type.value,
                prerequisite_commitment_id=cmt.prerequisite_commitment_id,
                due_offset_workdays=cmt.due_offset_workdays,
                counterparty_tz=cmt.counterparty_tz,
                due_at_utc=_opt_iso(cmt.due_at_utc),
                last_nudged_utc=None,
                title_short_enc=title_enc,
                blocker_or_partial_note_enc=note_enc,
                evidence_quote_enc=quote_enc,
                resolved_by_channel=cmt.resolved_by_channel,
            )
            self._session.add(row)
        else:
            row.situation_id = cmt.situation_id
            row.project_id = cmt.project_id
            row.thread_id = cmt.thread_id
            row.status = cmt.status.value
            row.direction = cmt.direction.value
            row.dek_scope = scope.value
            row.counterparty_contact_id = cmt.counterparty_contact_id
            row.delegate_contact_id = cmt.delegate_contact_id
            row.creditor_contact_id = cmt.creditor_contact_id
            row.sponsor_user_id = cmt.sponsor_user_id
            row.polarity = cmt.polarity.value
            row.deadline_type = cmt.deadline_type.value
            row.prerequisite_commitment_id = cmt.prerequisite_commitment_id
            row.due_offset_workdays = cmt.due_offset_workdays
            row.counterparty_tz = cmt.counterparty_tz
            row.due_at_utc = _opt_iso(cmt.due_at_utc)
            row.title_short_enc = title_enc
            if note_enc is not None:
                row.blocker_or_partial_note_enc = note_enc
            row.evidence_quote_enc = quote_enc
            row.resolved_by_channel = cmt.resolved_by_channel
        self._session.flush()
        return self._decode_commitment(row)

    def get_commitment(self, commitment_id: str) -> CommitmentDto | None:
        """Fetch a single commitment by `commitment_id` (enforcing `PERSONAL` seal in `Mode B`)."""
        row = self._session.get(CommitmentModel, commitment_id)
        if row is None:
            return None
        if row.dek_scope == DekScope.PERSONAL.value and not self._personal_unlocked:
            raise PrivacyScopeSealedError(
                "PERSONAL commitments are sealed during Mode B continuity handover."
            )
        return self._decode_commitment(row)

    def list_commitments_by_filter(
        self,
        *,
        status: CommitmentStatus | Sequence[CommitmentStatus] | None = None,
        direction: CommitmentDirection | None = None,
        dek_scope: DekScope | None = None,
        situation_id: str | None = None,
        thread_id: str | None = None,
    ) -> list[CommitmentDto]:
        """List commitments; Mode B continuity handover hard-enforces `dek_scope == WORK`."""
        _ = self._now_utc()
        stmt = select(CommitmentModel)

        if not self._personal_unlocked:
            if dek_scope == DekScope.PERSONAL:
                raise PrivacyScopeSealedError(
                    "PERSONAL commitments are sealed during Mode B continuity handover."
                )
            stmt = stmt.where(CommitmentModel.dek_scope == DekScope.WORK.value)
        elif dek_scope is not None:
            stmt = stmt.where(CommitmentModel.dek_scope == dek_scope.value)

        if status is not None:
            if isinstance(status, CommitmentStatus):
                stmt = stmt.where(CommitmentModel.status == status.value)
            else:
                stmt = stmt.where(
                    CommitmentModel.status.in_([s.value for s in status])
                )
        if direction is not None:
            stmt = stmt.where(CommitmentModel.direction == direction.value)
        if situation_id is not None:
            stmt = stmt.where(CommitmentModel.situation_id == situation_id)
        if thread_id is not None:
            stmt = stmt.where(CommitmentModel.thread_id == thread_id)

        stmt = stmt.order_by(
            CommitmentModel.due_at_utc.asc(), CommitmentModel.commitment_id.asc()
        )
        return [self._decode_commitment(r) for r in self._session.scalars(stmt).all()]

    def reassign_work_commitments(
        self,
        *,
        new_sponsor_user_id: int | None = None,
        new_delegate_contact_id: str | None = None,
        commitment_ids: Sequence[str] | None = None,
    ) -> int:
        """Reassign open `WORK` commitments during handover (never touches `PERSONAL` rows)."""
        _ = self._now_utc()
        closed_statuses = (
            CommitmentStatus.FULFILLED.value,
            CommitmentStatus.SUPERSEDED.value,
            CommitmentStatus.CANCELLED.value,
            CommitmentStatus.CLOSED_OFFLINE.value,
        )
        stmt = select(CommitmentModel).where(
            CommitmentModel.dek_scope == DekScope.WORK.value,
            CommitmentModel.status.notin_(closed_statuses),
        )
        if commitment_ids is not None:
            stmt = stmt.where(CommitmentModel.commitment_id.in_(list(commitment_ids)))

        count = 0
        for row in self._session.scalars(stmt).all():
            if new_sponsor_user_id is not None:
                row.sponsor_user_id = new_sponsor_user_id
            if new_delegate_contact_id is not None:
                row.delegate_contact_id = new_delegate_contact_id
            count += 1
        self._session.flush()
        return count

    def upsert_occasion_event(
        self,
        *,
        contact_id: str,
        occasion_kind: OccasionKind,
        occurred_at_utc: datetime,
        context_note: str,
        dek_scope: DekScope = DekScope.WORK,
        consent_confirmed: bool = True,
        private_1to1_only: bool = False,
        occasion_month_day: str | None = None,
        follow_up_at_utc: datetime | None = None,
        last_wished_year: int | None = None,
        occasion_id: str | None = None,
    ) -> OccasionEventRecord:
        oid = occasion_id or str(uuid.uuid4())
        note_enc = self._enc(
            context_note, "mo2_occasion_events", oid, "context_note_enc", dek_scope
        )
        row = self._session.get(OccasionEventModel, oid)
        if row is None:
            row = OccasionEventModel(
                occasion_id=oid,
                contact_id=contact_id,
                dek_scope=dek_scope.value,
                occasion_kind=occasion_kind.value,
                consent_confirmed=1 if consent_confirmed else 0,
                private_1to1_only=1 if private_1to1_only else 0,
                occasion_month_day=occasion_month_day,
                follow_up_at_utc=_opt_iso(follow_up_at_utc),
                occurred_at_utc=format_utc_iso(occurred_at_utc),
                last_wished_year=last_wished_year,
                context_note_enc=note_enc,
            )
            self._session.add(row)
        else:
            row.dek_scope = dek_scope.value
            row.occasion_kind = occasion_kind.value
            row.consent_confirmed = 1 if consent_confirmed else 0
            row.private_1to1_only = 1 if private_1to1_only else 0
            row.occasion_month_day = occasion_month_day
            row.follow_up_at_utc = _opt_iso(follow_up_at_utc)
            row.occurred_at_utc = format_utc_iso(occurred_at_utc)
            row.last_wished_year = last_wished_year
            row.context_note_enc = note_enc
        self._session.flush()
        return OccasionEventRecord(
            occasion_id=oid,
            contact_id=contact_id,
            dek_scope=dek_scope,
            occasion_kind=occasion_kind,
            consent_confirmed=consent_confirmed,
            private_1to1_only=private_1to1_only,
            occasion_month_day=occasion_month_day,
            follow_up_at_utc=follow_up_at_utc,
            occurred_at_utc=occurred_at_utc,
            last_wished_year=last_wished_year,
            context_note=context_note,
        )

    def list_occasion_events(
        self,
        *,
        contact_id: str | None = None,
        dek_scope: DekScope | None = None,
    ) -> list[OccasionEventRecord]:
        stmt = select(OccasionEventModel)
        if contact_id is not None:
            stmt = stmt.where(OccasionEventModel.contact_id == contact_id)
        if not self._personal_unlocked:
            if dek_scope == DekScope.PERSONAL:
                raise PrivacyScopeSealedError(
                    "PERSONAL occasion events are sealed during Mode B continuity handover."
                )
            stmt = stmt.where(OccasionEventModel.dek_scope == DekScope.WORK.value)
        elif dek_scope is not None:
            stmt = stmt.where(OccasionEventModel.dek_scope == dek_scope.value)
        stmt = stmt.order_by(OccasionEventModel.occurred_at_utc.desc())
        out: list[OccasionEventRecord] = []
        for row in self._session.scalars(stmt).all():
            scope = DekScope(row.dek_scope)
            oid = row.occasion_id
            out.append(
                OccasionEventRecord(
                    occasion_id=oid,
                    contact_id=row.contact_id,
                    dek_scope=scope,
                    occasion_kind=OccasionKind(row.occasion_kind),
                    consent_confirmed=bool(row.consent_confirmed),
                    private_1to1_only=bool(row.private_1to1_only),
                    occasion_month_day=row.occasion_month_day,
                    follow_up_at_utc=_opt_parse_iso(row.follow_up_at_utc),
                    occurred_at_utc=parse_utc_iso(row.occurred_at_utc),
                    last_wished_year=row.last_wished_year,
                    context_note=self._dec(
                        row.context_note_enc,
                        "mo2_occasion_events",
                        oid,
                        "context_note_enc",
                        scope,
                    ),
                )
            )
        return out

    def has_recent_crisis_event(
        self,
        contact_id: str,
        now_utc: datetime,
        *,
        window_days: int = CrisisSuppressionDays,
    ) -> bool:
        """Return True if contact experienced health/bereavement crisis within `CrisisSuppressionDays`."""
        cutoff_iso = format_utc_iso(now_utc - timedelta(days=window_days))
        stmt = select(OccasionEventModel.occasion_id).where(
            OccasionEventModel.contact_id == contact_id,
            OccasionEventModel.occasion_kind.in_(_CRISIS_OCCASION_KINDS),
            OccasionEventModel.occurred_at_utc >= cutoff_iso,
        )
        if not self._personal_unlocked:
            stmt = stmt.where(OccasionEventModel.dek_scope == DekScope.WORK.value)
        return self._session.scalar(stmt.limit(1)) is not None

    def _decode_commitment(self, row: CommitmentModel) -> CommitmentDto:
        scope = DekScope(row.dek_scope)
        cid = row.commitment_id
        return CommitmentDto(
            commitment_id=cid,
            atom_id=row.atom_id,
            situation_id=row.situation_id,
            project_id=row.project_id,
            thread_id=row.thread_id,
            dek_scope=scope,
            direction=CommitmentDirection(row.direction),
            counterparty_contact_id=row.counterparty_contact_id,
            delegate_contact_id=row.delegate_contact_id,
            creditor_contact_id=row.creditor_contact_id,
            sponsor_user_id=row.sponsor_user_id,
            status=CommitmentStatus(row.status),
            polarity=Polarity(row.polarity),
            deadline_type=DeadlineType(row.deadline_type),
            prerequisite_commitment_id=row.prerequisite_commitment_id,
            due_offset_workdays=row.due_offset_workdays,
            counterparty_tz=row.counterparty_tz,
            due_at_utc=_opt_parse_iso(row.due_at_utc),
            title_short=self._dec(
                row.title_short_enc, "mo2_commitments", cid, "title_short_enc", scope
            ),
            evidence_quote=self._dec(
                row.evidence_quote_enc,
                "mo2_commitments",
                cid,
                "evidence_quote_enc",
                scope,
            ),
            resolved_by_channel=row.resolved_by_channel,
        )


# ============================================================================
# 6. AttachmentAndExtLinkRepo (`STEP_02` § 5)
# ============================================================================


class AttachmentAndExtLinkRepo(_BaseEncryptedRepo):
    """Encrypted attachment vault blobs, external tracker/CRM links & personal K1 chunks."""

    def upsert_attachment(
        self,
        source_event_id: str,
        meta: AttachmentMetaDto,
        *,
        dek_scope: DekScope = DekScope.WORK,
        raw_blob: bytes | None = None,
    ) -> AttachmentMetaDto:
        fid = meta.vault_file_id
        fname_enc = self._enc(
            meta.filename, "mo2_attachment_vault", fid, "filename_enc", dek_scope
        )
        url_enc = self._enc_opt(
            meta.cloud_url, "mo2_attachment_vault", fid, "cloud_url_enc", dek_scope
        )
        summary_enc = self._enc(
            meta.extracted_summary,
            "mo2_attachment_vault",
            fid,
            "extracted_summary_enc",
            dek_scope,
        )
        crop_enc = (
            self._enc_blob(
                meta.visual_crop_png_bytes,
                "mo2_attachment_vault",
                fid,
                "visual_crop_png_enc",
                dek_scope,
            )
            if meta.visual_crop_png_bytes is not None
            else None
        )
        blob_enc = (
            self._enc_blob(raw_blob, "mo2_attachment_vault", fid, "blob_enc", dek_scope)
            if raw_blob is not None
            else None
        )

        row = self._session.get(AttachmentVaultModel, fid)
        if row is None:
            row = AttachmentVaultModel(
                vault_file_id=fid,
                sha256_hash=meta.sha256_hash,
                source_event_id=source_event_id,
                source_kind=meta.source_kind.value,
                dek_scope=dek_scope.value,
                mime_type=meta.mime_type,
                byte_size=meta.byte_size,
                table_row_count=meta.table_row_count,
                ocr_confidence=meta.ocr_confidence,
                alignment_confidence=meta.alignment_confidence,
                arithmetic_verified=1 if meta.arithmetic_verified else 0,
                is_password_protected=1 if meta.is_password_protected else 0,
                is_blocked_extension=1 if meta.is_blocked_extension else 0,
                filename_enc=fname_enc,
                cloud_url_enc=url_enc,
                extracted_summary_enc=summary_enc,
                visual_crop_png_enc=crop_enc,
                blob_enc=blob_enc,
            )
            self._session.add(row)
        else:
            row.sha256_hash = meta.sha256_hash
            row.dek_scope = dek_scope.value
            row.mime_type = meta.mime_type
            row.byte_size = meta.byte_size
            row.table_row_count = meta.table_row_count
            row.ocr_confidence = meta.ocr_confidence
            row.alignment_confidence = meta.alignment_confidence
            row.arithmetic_verified = 1 if meta.arithmetic_verified else 0
            row.is_password_protected = 1 if meta.is_password_protected else 0
            row.is_blocked_extension = 1 if meta.is_blocked_extension else 0
            row.filename_enc = fname_enc
            row.cloud_url_enc = url_enc
            row.extracted_summary_enc = summary_enc
            if crop_enc is not None:
                row.visual_crop_png_enc = crop_enc
            if blob_enc is not None:
                row.blob_enc = blob_enc
        self._session.flush()
        res = self.get_attachment(fid)
        assert res is not None
        return res

    def get_attachment(self, vault_file_id: str) -> AttachmentMetaDto | None:
        row = self._session.get(AttachmentVaultModel, vault_file_id)
        if row is None:
            return None
        scope = DekScope(row.dek_scope)
        fid = row.vault_file_id
        crop_bytes = (
            self._dec_blob(
                row.visual_crop_png_enc,
                "mo2_attachment_vault",
                fid,
                "visual_crop_png_enc",
                scope,
            )
            if row.visual_crop_png_enc is not None
            else None
        )
        return AttachmentMetaDto(
            vault_file_id=fid,
            sha256_hash=row.sha256_hash,
            source_kind=AttachmentSourceKind(row.source_kind),
            filename=self._dec(
                row.filename_enc, "mo2_attachment_vault", fid, "filename_enc", scope
            ),
            mime_type=row.mime_type,
            byte_size=row.byte_size,
            cloud_url=self._dec_opt(
                row.cloud_url_enc, "mo2_attachment_vault", fid, "cloud_url_enc", scope
            ),
            ocr_confidence=float(row.ocr_confidence),
            alignment_confidence=float(row.alignment_confidence),
            arithmetic_verified=bool(row.arithmetic_verified),
            is_password_protected=bool(row.is_password_protected),
            is_blocked_extension=bool(row.is_blocked_extension),
            table_row_count=row.table_row_count,
            extracted_summary=(
                self._dec_opt(
                    row.extracted_summary_enc,
                    "mo2_attachment_vault",
                    fid,
                    "extracted_summary_enc",
                    scope,
                )
                or ""
            ),
            visual_crop_png_bytes=crop_bytes,
        )

    def get_attachment_blob(self, vault_file_id: str) -> bytes | None:
        row = self._session.get(AttachmentVaultModel, vault_file_id)
        if row is None or row.blob_enc is None:
            return None
        scope = DekScope(row.dek_scope)
        return self._dec_blob(
            row.blob_enc, "mo2_attachment_vault", vault_file_id, "blob_enc", scope
        )

    def upsert_external_link(
        self,
        *,
        local_entity_type: str,
        local_entity_id: str,
        provider_key: ExternalProviderKey,
        external_key: str,
        external_url: str,
        external_status: str | None = None,
        sync_etag: str | None = None,
        last_synced_utc: datetime | None = None,
        link_id: str | None = None,
    ) -> ExternalLinkRecord:
        ts = last_synced_utc if last_synced_utc is not None else self._now_utc()
        ext_hmac = self._hmac(external_key)
        existing = self._session.scalar(
            select(ExternalLinkModel).where(
                ExternalLinkModel.provider_key == provider_key.value,
                ExternalLinkModel.external_id_hmac == ext_hmac,
                ExternalLinkModel.local_entity_type == local_entity_type,
            )
        )
        lid = existing.link_id if existing is not None else (link_id or str(uuid.uuid4()))
        key_enc = self._enc(external_key, "mo2_external_links", lid, "external_key_enc")
        url_enc = self._enc(external_url, "mo2_external_links", lid, "external_url_enc")
        if existing is None:
            existing = ExternalLinkModel(
                link_id=lid,
                local_entity_type=local_entity_type,
                local_entity_id=local_entity_id,
                provider_key=provider_key.value,
                external_id_hmac=ext_hmac,
                external_key_enc=key_enc,
                external_url_enc=url_enc,
                external_status=external_status,
                sync_etag=sync_etag,
                last_synced_utc=format_utc_iso(ts),
            )
            self._session.add(existing)
        else:
            existing.local_entity_id = local_entity_id
            existing.external_key_enc = key_enc
            existing.external_url_enc = url_enc
            existing.external_status = external_status
            existing.sync_etag = sync_etag
            existing.last_synced_utc = format_utc_iso(ts)
        self._session.flush()
        return self._decode_ext_link(existing)

    def resolve_local_entities_for_external(
        self,
        provider_key: ExternalProviderKey,
        external_key: str,
    ) -> list[ExternalLinkRecord]:
        ext_hmac = self._hmac(external_key)
        rows = self._session.scalars(
            select(ExternalLinkModel).where(
                ExternalLinkModel.provider_key == provider_key.value,
                ExternalLinkModel.external_id_hmac == ext_hmac,
            )
        ).all()
        return [self._decode_ext_link(r) for r in rows]

    def _decode_ext_link(self, row: ExternalLinkModel) -> ExternalLinkRecord:
        lid = row.link_id
        return ExternalLinkRecord(
            link_id=lid,
            local_entity_type=row.local_entity_type,
            local_entity_id=row.local_entity_id,
            provider_key=ExternalProviderKey(row.provider_key),
            external_id_hmac=row.external_id_hmac,
            external_key=self._dec(
                row.external_key_enc, "mo2_external_links", lid, "external_key_enc"
            ),
            external_url=self._dec(
                row.external_url_enc, "mo2_external_links", lid, "external_url_enc"
            ),
            external_status=row.external_status,
            sync_etag=row.sync_etag,
            last_synced_utc=parse_utc_iso(row.last_synced_utc),
        )

    def upsert_personal_k1_chunks(
        self,
        chunks: Sequence[KnowledgeChunkDto],
        *,
        dek_scope: DekScope = DekScope.PERSONAL,
    ) -> int:
        count = 0
        for chunk in chunks:
            pid = chunk.chunk_id
            doc_hmac = self._hmac(chunk.external_doc_id)
            title_enc = self._enc(
                chunk.doc_title,
                "mo2_personal_knowledge_chunks",
                pid,
                "doc_title_enc",
                dek_scope,
            )
            url_payload = json.dumps(
                {"url": chunk.doc_url, "external_doc_id": chunk.external_doc_id},
                separators=(",", ":"),
            )
            url_enc = self._enc(
                url_payload,
                "mo2_personal_knowledge_chunks",
                pid,
                "doc_url_enc",
                dek_scope,
            )
            text_enc = self._enc(
                chunk.chunk_text,
                "mo2_personal_knowledge_chunks",
                pid,
                "chunk_text_enc",
                dek_scope,
            )
            emb_enc = self._enc_blob(
                chunk.embedding_bytes,
                "mo2_personal_knowledge_chunks",
                pid,
                "embedding_enc",
                dek_scope,
            )
            row = self._session.get(PersonalKnowledgeChunkModel, pid)
            if row is None:
                row = PersonalKnowledgeChunkModel(
                    pchunk_id=pid,
                    provider_key=chunk.provider_key.value,
                    external_doc_hmac=doc_hmac,
                    is_archived_or_draft=1 if chunk.is_archived_or_draft else 0,
                    doc_title_enc=title_enc,
                    doc_url_enc=url_enc,
                    chunk_text_enc=text_enc,
                    embedding_enc=emb_enc,
                    doc_updated_at_utc=format_utc_iso(chunk.doc_updated_at_utc),
                    synced_at_utc=format_utc_iso(chunk.synced_at_utc),
                )
                self._session.add(row)
            else:
                row.provider_key = chunk.provider_key.value
                row.external_doc_hmac = doc_hmac
                row.is_archived_or_draft = 1 if chunk.is_archived_or_draft else 0
                row.doc_title_enc = title_enc
                row.doc_url_enc = url_enc
                row.chunk_text_enc = text_enc
                row.embedding_enc = emb_enc
                row.doc_updated_at_utc = format_utc_iso(chunk.doc_updated_at_utc)
                row.synced_at_utc = format_utc_iso(chunk.synced_at_utc)

            if self._ram_index is not None and (
                dek_scope == DekScope.WORK or self._personal_unlocked
            ):
                self._ram_index.upsert_document(
                    RamIndexDocument(
                        item_id=pid,
                        item_kind="PERSONAL_K1",
                        dek_scope=dek_scope,
                        evidence_tier=EvidenceTier.K1_APPROVED_WIKI_SOP,
                        title_text=chunk.doc_title,
                        body_text=chunk.chunk_text,
                        valid_from_utc=chunk.doc_updated_at_utc,
                        embedding=chunk.embedding_bytes,
                        is_archived_or_draft=chunk.is_archived_or_draft,
                    )
                )
            count += 1
        self._session.flush()
        return count

    def list_personal_k1_chunks(self) -> list[KnowledgeChunkDto]:
        results: list[KnowledgeChunkDto] = []
        for row in self._session.scalars(select(PersonalKnowledgeChunkModel)).all():
            scope = (
                DekScope.WORK
                if row.doc_title_enc.startswith("MO2:v1:W:")
                else DekScope.PERSONAL
            )
            if scope == DekScope.PERSONAL and not self._personal_unlocked:
                continue
            pid = row.pchunk_id
            url_raw = self._dec(
                row.doc_url_enc,
                "mo2_personal_knowledge_chunks",
                pid,
                "doc_url_enc",
                scope,
            )
            parsed_url = json.loads(url_raw)
            results.append(
                KnowledgeChunkDto(
                    chunk_id=pid,
                    tenant_id=self._keys.tenant_id,
                    provider_key=ExternalProviderKey(row.provider_key),
                    external_doc_id=str(parsed_url.get("external_doc_id", row.external_doc_hmac)),
                    is_archived_or_draft=bool(row.is_archived_or_draft),
                    doc_title=self._dec(
                        row.doc_title_enc,
                        "mo2_personal_knowledge_chunks",
                        pid,
                        "doc_title_enc",
                        scope,
                    ),
                    doc_url=str(parsed_url.get("url", url_raw)),
                    chunk_text=self._dec(
                        row.chunk_text_enc,
                        "mo2_personal_knowledge_chunks",
                        pid,
                        "chunk_text_enc",
                        scope,
                    ),
                    embedding_bytes=self._dec_blob(
                        row.embedding_enc,
                        "mo2_personal_knowledge_chunks",
                        pid,
                        "embedding_enc",
                        scope,
                    ),
                    doc_updated_at_utc=parse_utc_iso(row.doc_updated_at_utc),
                    synced_at_utc=parse_utc_iso(row.synced_at_utc),
                )
            )
        return results


# ============================================================================
# 7. DraftAndChaseRepo (`STEP_02` § 5)
# ============================================================================


class DraftAndChaseRepo(_BaseEncryptedRepo):
    """Versioned staged drafts (atomic ETag CAS -> `HTTP 409`) & O1 staff chase barrier repo."""

    def _resolve_thread_scope(self, thread_id: str) -> DekScope:
        thr = self._session.get(ThreadModel, thread_id)
        if thr is None:
            return DekScope.WORK
        return DekScope(thr.dek_scope)

    def stage_or_bump_draft(
        self,
        draft: StagedDraftDto,
        *,
        native_draft_id: str | None = None,
        dq1_edit_distance: float | None = None,
        ai_baseline_body: str | None = None,
        is_user_edit: bool = False,
        now_utc: datetime | None = None,
    ) -> StagedDraftDto:
        """Persist a new draft or atomically bump `draft_version` on an existing thread draft."""
        ts = now_utc if now_utc is not None else self._now_utc()
        scope = self._resolve_thread_scope(draft.thread_id)

        existing = self._session.get(StagedDraftModel, draft.draft_id)
        if existing is None:
            existing = self._session.scalar(
                select(StagedDraftModel)
                .where(
                    StagedDraftModel.thread_id == draft.thread_id,
                    StagedDraftModel.status.in_(_ACTIVE_DRAFT_STATUSES),
                )
                .order_by(StagedDraftModel.draft_version.desc())
            )

        did = existing.draft_id if existing is not None else draft.draft_id
        new_version = (
            existing.draft_version + 1
            if existing is not None
            else max(1, draft.draft_version)
        )

        recipients_json = json.dumps(
            {
                "to": list(draft.to_handles),
                "cc": list(draft.cc_handles),
                "unshared_cloud_link_warning": draft.unshared_cloud_link_warning,
                "unshared_drive_urls": list(draft.unshared_drive_urls),
            },
            separators=(",", ":"),
        )
        pills_json = json.dumps(
            [p.model_dump(mode="json") for p in draft.voice_gist_pills],
            separators=(",", ":"),
        )
        spans_json = json.dumps(
            {
                "tokens": [dict(t) for t in draft.track_changes_html_tokens],
                "readback_chips": [dict(c) for c in draft.readback_chips],
            },
            separators=(",", ":"),
        )
        att_json = json.dumps(list(draft.attached_vault_ids), separators=(",", ":"))

        rec_enc = self._enc(
            recipients_json, "mo2_staged_drafts", did, "recipients_enc", scope
        )
        subj_enc = self._enc(draft.subject, "mo2_staged_drafts", did, "subject_enc", scope)
        body_enc = self._enc(draft.body_text, "mo2_staged_drafts", did, "body_enc", scope)
        pills_enc = self._enc(
            pills_json, "mo2_staged_drafts", did, "voice_gist_pills_enc", scope
        )
        spans_enc = self._enc(
            spans_json, "mo2_staged_drafts", did, "track_changes_spans_enc", scope
        )
        att_enc = self._enc(
            att_json, "mo2_staged_drafts", did, "attached_vault_ids_enc", scope
        )
        native_enc = self._enc_opt(
            native_draft_id, "mo2_staged_drafts", did, "native_draft_id_enc", scope
        )

        if existing is None:
            initial_baseline = (
                ai_baseline_body
                if ai_baseline_body is not None
                else (draft.body_text if not is_user_edit and draft.body_text else None)
            )
            baseline_enc = self._enc_opt(
                initial_baseline,
                "mo2_staged_drafts",
                did,
                "ai_baseline_body_enc",
                scope,
            )
            existing = StagedDraftModel(
                draft_id=did,
                thread_id=draft.thread_id,
                draft_version=new_version,
                status=draft.status.value,
                dispatch_mode=draft.dispatch_mode.value,
                draft_mode=draft.draft_mode.value,
                mixed_domain_warning=1 if draft.mixed_domain_warning else 0,
                recipients_enc=rec_enc,
                subject_enc=subj_enc,
                body_enc=body_enc,
                ai_baseline_body_enc=baseline_enc,
                voice_gist_pills_enc=pills_enc,
                track_changes_spans_enc=spans_enc,
                attached_vault_ids_enc=att_enc,
                native_draft_id_enc=native_enc,
                send_after_utc=_opt_iso(draft.send_after_utc),
                dq1_edit_distance=dq1_edit_distance,
                updated_at_utc=format_utc_iso(ts),
            )
            self._session.add(existing)
        else:
            existing.draft_version = new_version
            existing.status = draft.status.value
            existing.dispatch_mode = draft.dispatch_mode.value
            existing.draft_mode = draft.draft_mode.value
            existing.mixed_domain_warning = 1 if draft.mixed_domain_warning else 0
            existing.recipients_enc = rec_enc
            existing.subject_enc = subj_enc
            existing.body_enc = body_enc
            if ai_baseline_body is not None:
                existing.ai_baseline_body_enc = self._enc(
                    ai_baseline_body,
                    "mo2_staged_drafts",
                    did,
                    "ai_baseline_body_enc",
                    scope,
                )
            elif existing.ai_baseline_body_enc is None and not is_user_edit and draft.body_text:
                existing.ai_baseline_body_enc = self._enc(
                    draft.body_text,
                    "mo2_staged_drafts",
                    did,
                    "ai_baseline_body_enc",
                    scope,
                )
            existing.voice_gist_pills_enc = pills_enc
            existing.track_changes_spans_enc = spans_enc
            existing.attached_vault_ids_enc = att_enc
            if native_enc is not None:
                existing.native_draft_id_enc = native_enc
            existing.send_after_utc = _opt_iso(draft.send_after_utc)
            if dq1_edit_distance is not None:
                existing.dq1_edit_distance = dq1_edit_distance
            existing.updated_at_utc = format_utc_iso(ts)

        self._session.flush()
        return self._decode_draft(existing, scope)

    def get_ai_baseline_body(self, draft_id: str) -> str | None:
        """Decrypt and return the original AI-staged baseline body for `DQ1` edit-distance telemetry."""
        row = self._session.get(StagedDraftModel, draft_id)
        if row is None or row.ai_baseline_body_enc is None:
            return None
        scope = self._resolve_thread_scope(row.thread_id)
        return self._dec(
            row.ai_baseline_body_enc,
            "mo2_staged_drafts",
            row.draft_id,
            "ai_baseline_body_enc",
            scope,
        )

    def get_draft(self, draft_id: str) -> StagedDraftDto | None:
        row = self._session.get(StagedDraftModel, draft_id)
        if row is None:
            return None
        scope = self._resolve_thread_scope(row.thread_id)
        return self._decode_draft(row, scope)

    def compare_and_swap_draft_status(
        self,
        draft_id: str,
        expected_version: int,
        new_status: DraftStatus,
        *,
        send_after_utc: datetime | None = None,
        clear_send_after: bool = False,
        native_draft_id: str | None = None,
        dq1_edit_distance: float | None = None,
        now_utc: datetime | None = None,
    ) -> StagedDraftDto:
        """Atomically CAS `draft_version` (`expected -> expected + 1`), raising `409` on conflict."""
        ts = now_utc if now_utc is not None else self._now_utc()
        current = self._session.get(StagedDraftModel, draft_id)
        if current is None:
            raise StaleDraftVersionConflictError(
                f"Draft '{draft_id}' does not exist.",
                details={"draft_id": draft_id, "expected_version": expected_version},
            )
        scope = self._resolve_thread_scope(current.thread_id)

        values: dict[str, Any] = {
            "status": new_status.value,
            "draft_version": StagedDraftModel.draft_version + 1,
            "updated_at_utc": format_utc_iso(ts),
        }
        if clear_send_after:
            values["send_after_utc"] = None
        elif send_after_utc is not None:
            values["send_after_utc"] = format_utc_iso(send_after_utc)
        if native_draft_id is not None:
            values["native_draft_id_enc"] = self._enc(
                native_draft_id,
                "mo2_staged_drafts",
                draft_id,
                "native_draft_id_enc",
                scope,
            )
        if dq1_edit_distance is not None:
            values["dq1_edit_distance"] = dq1_edit_distance

        result = self._session.execute(
            update(StagedDraftModel)
            .where(
                StagedDraftModel.draft_id == draft_id,
                StagedDraftModel.draft_version == expected_version,
            )
            .values(**values)
            .execution_options(synchronize_session="fetch")
        )
        rowcount = int(getattr(result, "rowcount", 0) or 0)
        if rowcount == 0:
            self._session.refresh(current)
            raise StaleDraftVersionConflictError(
                f"Stale draft version {expected_version} for draft '{draft_id}' "
                f"(current version is {current.draft_version}).",
                details={
                    "draft_id": draft_id,
                    "expected_version": expected_version,
                    "actual_version": current.draft_version,
                },
            )

        self._session.flush()
        self._session.refresh(current)
        return self._decode_draft(current, scope)

    def invalidate_if_external_sent(
        self,
        thread_id: str,
        *,
        now_utc: datetime | None = None,
    ) -> int:
        """Invalidate unsent drafts on `thread_id` as `SUPERSEDED_BY_EXTERNAL_SEND`."""
        ts = now_utc if now_utc is not None else self._now_utc()
        result = self._session.execute(
            update(StagedDraftModel)
            .where(
                StagedDraftModel.thread_id == thread_id,
                StagedDraftModel.status.in_(_ACTIVE_DRAFT_STATUSES),
            )
            .values(
                status=DraftStatus.SUPERSEDED_BY_EXTERNAL_SEND.value,
                draft_version=StagedDraftModel.draft_version + 1,
                send_after_utc=None,
                updated_at_utc=format_utc_iso(ts),
            )
            .execution_options(synchronize_session="fetch")
        )
        self._session.flush()
        return int(getattr(result, "rowcount", 0) or 0)

    def create_staff_chases(
        self,
        thread_id: str,
        specs: Sequence[RedactedStaffAskSpec],
        *,
        status: StaffChaseStatus = StaffChaseStatus.STAGED_AWAITING_TAP,
        now_utc: datetime | None = None,
    ) -> list[StaffChaseRecord]:
        ts = now_utc if now_utc is not None else self._now_utc()
        scope = self._resolve_thread_scope(thread_id)
        created: list[StaffChaseRecord] = []
        for spec in specs:
            cid = spec.chase_id
            q_enc = self._enc(
                spec.redacted_question_1line,
                "mo2_staff_chases",
                cid,
                "redacted_question_enc",
                scope,
            )
            row = StaffChaseModel(
                chase_id=cid,
                thread_id=thread_id,
                barrier_group_id=spec.barrier_group_id,
                staff_contact_id=spec.delegate_contact_id,
                delivery_channel=spec.delivery_channel.value,
                status=status.value,
                redacted_question_enc=q_enc,
                answer_enc=None,
                outbound_msg_id_enc=None,
                sla_cutoff_utc=format_utc_iso(spec.sla_cutoff_utc),
                created_at_utc=format_utc_iso(ts),
            )
            self._session.add(row)
            self._session.flush()
            created.append(self._decode_chase(row, scope))
        return created

    def list_open_chases_for_staff(self, staff_contact_id: str) -> list[StaffChaseRecord]:
        rows = self._session.scalars(
            select(StaffChaseModel)
            .where(
                StaffChaseModel.staff_contact_id == staff_contact_id,
                StaffChaseModel.status.in_(_OPEN_CHASE_STATUSES),
            )
            .order_by(StaffChaseModel.sla_cutoff_utc.asc())
        ).all()
        out: list[StaffChaseRecord] = []
        for row in rows:
            scope = self._resolve_thread_scope(row.thread_id)
            if scope == DekScope.PERSONAL and not self._personal_unlocked:
                continue
            out.append(self._decode_chase(row, scope))
        return out

    def find_open_chase_by_thread_or_handle(
        self,
        *,
        thread_id: str | None = None,
        staff_handle: str | None = None,
    ) -> list[StaffChaseRecord]:
        stmt = select(StaffChaseModel).where(StaffChaseModel.status.in_(_OPEN_CHASE_STATUSES))
        if thread_id is not None:
            stmt = stmt.where(StaffChaseModel.thread_id == thread_id)
        if staff_handle is not None:
            contact_repo = ContactAndIdentityRepo(
                self._session, self._cipher, self._keys, clock=self._clock
            )
            contact = contact_repo.get_by_handle(staff_handle)
            if contact is None:
                return []
            stmt = stmt.where(StaffChaseModel.staff_contact_id == contact.contact_id)

        stmt = stmt.order_by(StaffChaseModel.created_at_utc.asc())
        out: list[StaffChaseRecord] = []
        for row in self._session.scalars(stmt).all():
            scope = self._resolve_thread_scope(row.thread_id)
            if scope == DekScope.PERSONAL and not self._personal_unlocked:
                continue
            out.append(self._decode_chase(row, scope))
        return out

    def record_chase_reply_and_check_barrier(
        self,
        chase_id: str,
        answer_text: str,
        *,
        new_status: StaffChaseStatus = StaffChaseStatus.ANSWERED,
        now_utc: datetime | None = None,
    ) -> tuple[StaffChaseRecord, bool]:
        _ = now_utc if now_utc is not None else self._now_utc()
        row = self._session.get(StaffChaseModel, chase_id)
        if row is None:
            raise KeyError(f"Unknown chase_id: {chase_id}")
        scope = self._resolve_thread_scope(row.thread_id)

        row.answer_enc = self._enc(
            answer_text, "mo2_staff_chases", chase_id, "answer_enc", scope
        )
        row.status = new_status.value
        self._session.flush()

        if row.barrier_group_id is None:
            barrier_complete = new_status == StaffChaseStatus.ANSWERED
        else:
            siblings = self._session.scalars(
                select(StaffChaseModel).where(
                    StaffChaseModel.barrier_group_id == row.barrier_group_id,
                    StaffChaseModel.status != StaffChaseStatus.CANCELLED.value,
                )
            ).all()
            barrier_complete = bool(siblings) and all(
                s.status == StaffChaseStatus.ANSWERED.value for s in siblings
            )
        return self._decode_chase(row, scope), barrier_complete

    def _decode_draft(self, row: StagedDraftModel, scope: DekScope) -> StagedDraftDto:
        try:
            return self._decode_draft_with_scope(row, scope)
        except VaultIntegrityOrTamperError:
            if scope == DekScope.WORK and self._personal_unlocked:
                return self._decode_draft_with_scope(row, DekScope.PERSONAL)
            if scope == DekScope.PERSONAL and self._personal_unlocked:
                return self._decode_draft_with_scope(row, DekScope.WORK)
            raise

    def _decode_draft_with_scope(
        self, row: StagedDraftModel, scope: DekScope
    ) -> StagedDraftDto:
        did = row.draft_id
        rec_data = json.loads(
            self._dec(row.recipients_enc, "mo2_staged_drafts", did, "recipients_enc", scope)
        )
        pills_raw = (
            json.loads(
                self._dec(
                    row.voice_gist_pills_enc,
                    "mo2_staged_drafts",
                    did,
                    "voice_gist_pills_enc",
                    scope,
                )
            )
            if row.voice_gist_pills_enc is not None
            else []
        )
        spans_raw = (
            json.loads(
                self._dec(
                    row.track_changes_spans_enc,
                    "mo2_staged_drafts",
                    did,
                    "track_changes_spans_enc",
                    scope,
                )
            )
            if row.track_changes_spans_enc is not None
            else {"tokens": [], "readback_chips": []}
        )
        att_raw = (
            json.loads(
                self._dec(
                    row.attached_vault_ids_enc,
                    "mo2_staged_drafts",
                    did,
                    "attached_vault_ids_enc",
                    scope,
                )
            )
            if row.attached_vault_ids_enc
            else []
        )

        tokens_tuple: tuple[dict[str, str], ...] = ()
        chips_tuple: tuple[dict[str, str], ...] = ()
        if isinstance(spans_raw, dict):
            tokens_tuple = tuple(
                {str(k): str(v) for k, v in item.items()}
                for item in spans_raw.get("tokens", [])
            )
            chips_tuple = tuple(
                {str(k): str(v) for k, v in item.items()}
                for item in spans_raw.get("readback_chips", [])
            )

        return StagedDraftDto(
            draft_id=did,
            thread_id=row.thread_id,
            draft_version=row.draft_version,
            status=DraftStatus(row.status),
            draft_mode=DraftMode(row.draft_mode),
            dispatch_mode=DraftDispatchMode(row.dispatch_mode),
            to_handles=tuple(str(h) for h in rec_data.get("to", [])),
            cc_handles=tuple(str(h) for h in rec_data.get("cc", [])),
            subject=self._dec(row.subject_enc, "mo2_staged_drafts", did, "subject_enc", scope),
            body_text=self._dec(row.body_enc, "mo2_staged_drafts", did, "body_enc", scope),
            voice_gist_pills=tuple(VoiceGistPill.model_validate(p) for p in pills_raw),
            track_changes_html_tokens=tokens_tuple,
            readback_chips=chips_tuple,
            attached_vault_ids=tuple(str(v) for v in att_raw),
            mixed_domain_warning=bool(row.mixed_domain_warning),
            unshared_cloud_link_warning=bool(rec_data.get("unshared_cloud_link_warning", False)),
            unshared_drive_urls=tuple(str(u) for u in rec_data.get("unshared_drive_urls", [])),
            send_after_utc=_opt_parse_iso(row.send_after_utc),
        )

    def _decode_chase(self, row: StaffChaseModel, scope: DekScope) -> StaffChaseRecord:
        cid = row.chase_id
        return StaffChaseRecord(
            chase_id=cid,
            thread_id=row.thread_id,
            barrier_group_id=row.barrier_group_id,
            staff_contact_id=row.staff_contact_id,
            delivery_channel=StaffChaseChannel(row.delivery_channel),
            status=StaffChaseStatus(row.status),
            redacted_question=self._dec(
                row.redacted_question_enc,
                "mo2_staff_chases",
                cid,
                "redacted_question_enc",
                scope,
            ),
            answer=self._dec_opt(
                row.answer_enc, "mo2_staff_chases", cid, "answer_enc", scope
            ),
            outbound_msg_id=self._dec_opt(
                row.outbound_msg_id_enc,
                "mo2_staff_chases",
                cid,
                "outbound_msg_id_enc",
                scope,
            ),
            sla_cutoff_utc=parse_utc_iso(row.sla_cutoff_utc),
            created_at_utc=parse_utc_iso(row.created_at_utc),
        )


class FourLegThreadEvidence(BaseModel):
    """Foolproof 4-Leg Evidence Union scoped to a selected thread's asked facets (`STEP_02`/`STEP_05B`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    thread_id: str
    project_id: str | None = None
    situation_id: str | None = None
    target_facets: tuple[str, ...] = ("general_alignment",)
    thread_events: tuple[InteractionEventRecord, ...] = ()
    corroborating_events: tuple[InteractionEventRecord, ...] = ()
    all_scoped_events: tuple[InteractionEventRecord, ...] = ()
    stratified_rrf_hits: tuple[HybridSearchHit, ...] = ()
    primary_atoms: tuple[SemanticAtomDto, ...] = ()
    related_project_atoms: tuple[SemanticAtomDto, ...] = ()


def assemble_four_leg_thread_evidence(
    session: Session,
    cipher: VaultCipherPort,
    keys: UnlockedVaultKeys,
    *,
    thread_id: str,
    ram_index: RamHybridSearchIndex | None = None,
    query_embedding: Sequence[float] | None = None,
    self_aliases: Collection[str] = (),
    use_pinned_overlay: bool = True,
    clock: ClockPort | None = None,
    now_utc: datetime | None = None,
) -> FourLegThreadEvidence:
    """Assemble 4-leg thread evidence: (1) 100% thread events, (2) participant/org cross-channel,
    (3) chronologically stratified 4-way RRF (`CNT` + latest `REV`), and (4) scoped winning atoms.
    """
    clk = clock if clock is not None else SystemUtcClock()
    ref_now = now_utc if now_utc is not None else clk.now_utc()
    allow_personal = keys.dek_personal is not None and not keys.is_break_glass_handover

    thr_repo = ThreadAndEventRepo(session, cipher, keys, clock=clk)
    contact_repo = ContactAndIdentityRepo(session, cipher, keys, clock=clk)
    atom_repo = SemanticAtomAndFactRepo(session, cipher, keys, clock=clk)
    att_repo = AttachmentAndExtLinkRepo(session, cipher, keys, clock=clk)

    thread = thr_repo.get_thread_by_id(thread_id)
    if thread is None:
        return FourLegThreadEvidence(thread_id=thread_id)

    # ── Leg 1: 100% of active thread's own events + attachment summaries ──────
    own_events = thr_repo.list_thread_events(thread_id)
    inb_texts = [
        (ev.recap_highlights or ev.normalized_text or "").strip()
        for ev in own_events
        if ev.direction == EventDirection.INBOUND
    ]
    att_summaries: list[str] = []
    own_ev_ids_list = [e.event_id for e in own_events]
    if own_ev_ids_list:
        for att_vid in session.scalars(
            select(AttachmentVaultModel.vault_file_id).where(
                AttachmentVaultModel.source_event_id.in_(own_ev_ids_list)
            )
        ).all():
            att_meta = att_repo.get_attachment(att_vid)
            if att_meta is not None and att_meta.extracted_summary:
                att_summaries.append(att_meta.extracted_summary)

    combined_ask_context = "\n".join(
        part for part in (*(inb_texts[-2:] if inb_texts else [e.normalized_text for e in own_events[-2:]]), *att_summaries) if part
    )
    target_facets = extract_topic_slot_facets(thread.subject, combined_ask_context)
    is_general = "general_alignment" in target_facets

    # ── Leg 1: Strictly thread-local events (`ev.thread_id == thread_id`) ─────
    primary_thread_events: list[InteractionEventRecord] = []
    seen_claim_keys: set[tuple[str, str, str]] = set()
    seen_norm_bodies: set[tuple[str, str, str]] = set()

    for ev in own_events:
        ck = (ev.direction.value, ev.sender_contact_id or "", ev.root_claim_hash)
        norm_b = " ".join(ev.normalized_text.split()).casefold()
        nk = (ev.direction.value, ev.sender_contact_id or "", norm_b)
        if (not ev.root_claim_hash or ck not in seen_claim_keys) and (
            len(norm_b) < 12 or nk not in seen_norm_bodies
        ):
            if ev.root_claim_hash:
                seen_claim_keys.add(ck)
            if len(norm_b) >= 12:
                seen_norm_bodies.add(nk)
            primary_thread_events.append(ev)

    primary_thread_events.sort(key=lambda e: (e.occurred_at_utc, e.event_id))
    primary_eids = {e.event_id for e in primary_thread_events}

    # ── Leg 2: Participant & Client-Org Cross-Channel Timeline Union ──────────
    participant_cids: list[str] = []
    for ev in own_events:
        if ev.sender_contact_id and ev.sender_contact_id not in participant_cids:
            participant_cids.append(ev.sender_contact_id)
    cp_rec = thr_repo.resolve_thread_counterparty(thread_id, self_aliases)
    if cp_rec is not None and cp_rec.contact_id not in participant_cids:
        participant_cids.append(cp_rec.contact_id)
    ov_sh = str(thread.overlay_meta.get("sender_handle") or "").strip()
    if ov_sh and ov_sh != "counterparty@example.com":
        ov_c = contact_repo.get_by_handle(ov_sh)
        if ov_c is not None and ov_c.contact_id not in participant_cids:
            participant_cids.append(ov_c.contact_id)
    direct_participant_cids = frozenset(participant_cids)

    org_domain_hmacs: set[str] = set()
    for cid in list(participant_cids):
        c_model = session.get(ContactModel, cid)
        if c_model is not None and c_model.org_domain_hmac:
            org_domain_hmacs.add(c_model.org_domain_hmac)
    if org_domain_hmacs:
        for org_cid in session.scalars(
            select(ContactModel.contact_id).where(
                ContactModel.org_domain_hmac.in_(tuple(org_domain_hmacs))
            )
        ).all():
            if org_cid not in participant_cids:
                participant_cids.append(org_cid)

    candidate_cross_rows: dict[str, InteractionEventModel] = {}
    cross_predicates = []
    if thread.project_id:
        cross_predicates.append(InteractionEventModel.project_id == thread.project_id)
    if thread.situation_id:
        cross_predicates.append(InteractionEventModel.situation_id == thread.situation_id)
    if thread.situation_id:
        sit_thread_ids = list(
            session.scalars(
                select(ThreadModel.thread_id).where(
                    ThreadModel.situation_id == thread.situation_id,
                    ThreadModel.channel.notin_(
                        [ChannelKind.WHATSAPP.value, ChannelKind.WHATSAPP_ZIP.value]
                    ),
                )
            ).all()
        )
        if sit_thread_ids:
            cross_predicates.append(InteractionEventModel.thread_id.in_(sit_thread_ids))
    if participant_cids:
        cross_predicates.append(InteractionEventModel.sender_contact_id.in_(tuple(participant_cids)))

    if cross_predicates:
        cross_stmt = select(InteractionEventModel).where(or_(*cross_predicates))
        if not allow_personal:
            cross_stmt = cross_stmt.where(InteractionEventModel.dek_scope == DekScope.WORK.value)
        for r_ev in session.scalars(cross_stmt).all():
            if r_ev.event_id in primary_eids:
                continue
            if (
                thread.project_id is not None
                and r_ev.project_id is not None
                and r_ev.project_id != thread.project_id
            ):
                continue
            candidate_cross_rows[r_ev.event_id] = r_ev

    # ── Leg 3: 4-Way Neural + FTS5 RRF Search & Chronological `CNT`/`REV` Stratification ──
    eff_vec: Sequence[float] | None = query_embedding
    if eff_vec is None:
        for ev in reversed(own_events):
            if ev.dense_embedding is not None:
                eff_vec = ev.dense_embedding
                break

    query_str = f"{thread.subject}\n{combined_ask_context}".strip()[:400]
    q_sparse = extract_sparse_tokens(query_str)
    q_sparse_content = frozenset(tok for tok in q_sparse if len(tok) >= 4)
    owns_temp_idx = ram_index is None or bool(getattr(ram_index, "is_closed", False))
    eff_idx = (
        ram_index
        if not owns_temp_idx and ram_index is not None
        else RamHybridSearchIndex(clock=clk)
    )
    raw_hits: list[HybridSearchHit] = []
    try:
        if owns_temp_idx:
            eff_idx.rebuild_from_vault(session, cipher, keys, now_utc=ref_now)
        else:
            ev_wm_row = session.execute(
                select(
                    func.count(InteractionEventModel.event_id),
                    func.count(InteractionEventModel.situation_id),
                    func.max(InteractionEventModel.occurred_at_utc),
                )
            ).one()
            at_wm_row = session.execute(
                select(
                    func.count(SemanticAtomModel.atom_id),
                    func.count(SemanticAtomModel.valid_until_utc),
                    func.max(SemanticAtomModel.recorded_at_utc),
                ).where(SemanticAtomModel.memory_tier != MemoryTier.CONDENSED_ARCHIVE.value)
            ).one()
            pc_cnt = (
                int(
                    session.scalar(
                        select(func.count(PersonalKnowledgeChunkModel.pchunk_id))
                    )
                    or 0
                )
                if allow_personal
                else 0
            )
            cur_wm = (
                int(ev_wm_row[0] or 0),
                int(ev_wm_row[1] or 0),
                str(ev_wm_row[2] or ""),
                int(at_wm_row[0] or 0),
                int(at_wm_row[1] or 0),
                str(at_wm_row[2] or ""),
                pc_cnt,
                allow_personal,
            )
            if getattr(eff_idx, "_vault_sync_watermark", None) != cur_wm:
                eff_idx.rebuild_from_vault(session, cipher, keys, now_utc=ref_now)
                setattr(eff_idx, "_vault_sync_watermark", cur_wm)
        raw_hits = eff_idx.search(
            query_str,
            query_embedding=eff_vec,
            query_sparse_terms=q_sparse,
            anchor_situation_id=thread.situation_id,
            anchor_project_id=thread.project_id,
            anchor_contact_ids=tuple(participant_cids),
            keys=keys,
            top_k=25,
            now_utc=ref_now,
        )
    finally:
        if owns_temp_idx:
            eff_idx.clear_and_zero_ram()

    for hit in raw_hits:
        if hit.item_kind == "EVENT" and hit.item_id not in primary_eids:
            ev_m = session.get(InteractionEventModel, hit.item_id)
            if ev_m is not None:
                if (
                    thread.project_id is not None
                    and ev_m.project_id is not None
                    and ev_m.project_id != thread.project_id
                ):
                    continue
                if not allow_personal and ev_m.dek_scope != DekScope.WORK.value:
                    continue
                candidate_cross_rows[ev_m.event_id] = ev_m

    # Filter cross-channel & sibling-thread candidates to matching topic facets & stratify (CNT + REV)
    facet_buckets: dict[str, list[InteractionEventRecord]] = {}
    for ev_m in candidate_cross_rows.values():
        dec_ev = thr_repo._decode_event(ev_m)
        parent_t = session.get(ThreadModel, dec_ev.thread_id)
        if parent_t is not None and parent_t.ui_zone == UiZone.AUTO_SWEPT.value:
            continue
        p_thr_dto = thr_repo._decode_thread(parent_t) if parent_t is not None else None
        p_subj = p_thr_dto.subject if p_thr_dto is not None else ""
        p_sender_h = str(p_thr_dto.overlay_meta.get("sender_handle") or "") if p_thr_dto is not None else ""
        if not p_sender_h and dec_ev.sender_contact_id:
            s_cm = session.get(ContactModel, dec_ev.sender_contact_id)
            if s_cm is not None:
                p_sender_h = contact_repo._decode_contact(s_cm).primary_handle
        if dec_ev.channel == ChannelKind.EMAIL and is_automated_system_notice_text(p_subj, p_sender_h):
            continue

        ev_txt = (dec_ev.recap_highlights or dec_ev.normalized_text or "").strip()
        if not ev_txt or is_trivial_chat_ack_noise(ev_txt):
            continue

        # Exclude EMAIL threads explicitly bound to a DIFFERENT faceted situation under the same project
        # when rendering precision mode (`use_pinned_overlay=True`); keep wide pool open when `use_pinned_overlay=False`
        if (
            use_pinned_overlay
            and dec_ev.channel == ChannelKind.EMAIL
            and thread.situation_id is not None
            and parent_t is not None
            and parent_t.situation_id is not None
            and parent_t.situation_id != thread.situation_id
        ):
            continue

        ev_facets = extract_topic_slot_facets(p_subj, ev_txt)
        same_sit = bool(
            thread.situation_id
            and (
                dec_ev.situation_id == thread.situation_id
                or (parent_t is not None and parent_t.situation_id == thread.situation_id)
            )
        )
        same_proj = bool(
            thread.project_id
            and (
                dec_ev.project_id == thread.project_id
                or (parent_t is not None and parent_t.project_id == thread.project_id)
            )
        )
        if not use_pinned_overlay:
            # Wide high-recall candidate pool for SYS2 semantic selection: retain all project/situation/participant hits!
            bucket_key = ev_facets[0] if ev_facets else "general_alignment"
            facet_buckets.setdefault(bucket_key, []).append(dec_ev)
            continue

        direct_sender_match = bool(
            dec_ev.sender_contact_id and dec_ev.sender_contact_id in direct_participant_cids
        )
        shared_content_tokens = (
            q_sparse_content
            & frozenset(tok for tok in extract_sparse_tokens(f"{p_subj}\n{ev_txt}"[:400]) if len(tok) >= 4)
        )
        if is_general:
            # Never dump unanchored `general_alignment` vault hits into UI corroboration (`use_pinned_overlay=True`):
            # require an explicit shared non-None situation, OR same project + direct counterparty with either
            # cross-channel context or genuine shared lexical topic tokens (>= 2 content tokens).
            allow_general_hit = same_sit or (
                same_proj
                and direct_sender_match
                and (dec_ev.channel != ChannelKind.EMAIL or len(shared_content_tokens) >= 2)
            )
            matched_facets: tuple[str, ...] = ev_facets if allow_general_hit else ()
        else:
            raw_matched = tuple(
                f
                for f in ev_facets
                if f in target_facets
                and (
                    dec_ev.channel == ChannelKind.EMAIL
                    or transcript_has_facet_parameter(ev_txt, f)
                )
            )
            # Even with a matched numeric/domain slot facet, unpinned UI EMAIL display requires
            # shared situation, shared project, direct counterparty, or >= 2 shared topic tokens
            # so unrelated Leg-3 vault emails cannot cross-bleed on coincidental numbers/dates.
            has_provenance = (
                same_sit
                or same_proj
                or direct_sender_match
                or len(shared_content_tokens) >= 2
            )
            matched_facets = (
                raw_matched
                if (dec_ev.channel != ChannelKind.EMAIL or has_provenance)
                else ()
            )
        if not matched_facets and not (same_sit and ev_facets == ("general_alignment",)):
            continue
        bucket_key = matched_facets[0] if matched_facets else "general_alignment"
        facet_buckets.setdefault(bucket_key, []).append(dec_ev)

    corroborating_map: dict[str, InteractionEventRecord] = {}
    for b_evs in facet_buckets.values():
        b_evs.sort(key=lambda e: (e.occurred_at_utc, e.event_id))
        # Preserve earliest baseline (CNT) + up to last 5 recent updates including newest truth (REV)
        selected_slice = [b_evs[0], *b_evs[-5:]] if len(b_evs) > 1 else b_evs
        for s_ev in selected_slice:
            ck = (s_ev.direction.value, s_ev.sender_contact_id or "", s_ev.root_claim_hash)
            norm_b = " ".join(s_ev.normalized_text.split()).casefold()
            nk = (s_ev.direction.value, s_ev.sender_contact_id or "", norm_b)
            if (s_ev.root_claim_hash and ck in seen_claim_keys) or (
                len(norm_b) >= 12 and nk in seen_norm_bodies
            ):
                continue
            if s_ev.root_claim_hash:
                seen_claim_keys.add(ck)
            if len(norm_b) >= 12:
                seen_norm_bodies.add(nk)
            corroborating_map[s_ev.event_id] = s_ev

    corroborating_events = tuple(
        sorted(corroborating_map.values(), key=lambda e: (e.occurred_at_utc, e.event_id))
    )

    # If SYS2 has already semantically pinned `verified_corroborating_event_ids` for this thread, honor them
    # (while preserving any brand-new same-situation events that arrived strictly after `verified_at_utc`)!
    raw_pinned_eids = thread.overlay_meta.get("verified_corroborating_event_ids")
    raw_pinned_at = thread.overlay_meta.get("verified_pins_at_utc")
    pinned_dt = (
        parse_utc_iso(str(raw_pinned_at))
        if isinstance(raw_pinned_at, str) and raw_pinned_at.strip()
        else None
    )
    if use_pinned_overlay and isinstance(raw_pinned_eids, list) and (len(raw_pinned_eids) > 0 or pinned_dt is not None):
        pinned_eid_set = {str(x).strip() for x in raw_pinned_eids if str(x).strip()}
        raw_eval_pool = thread.overlay_meta.get("verified_candidate_pool_eids")
        eval_pool_set = (
            {str(x).strip() for x in raw_eval_pool if str(x).strip()}
            if isinstance(raw_eval_pool, list)
            else set()
        )
        filtered_corr: list[InteractionEventRecord] = []
        for c_ev in corroborating_events:
            is_fresh_arrival = (
                c_ev.event_id not in eval_pool_set
                and pinned_dt is not None
                and c_ev.occurred_at_utc > pinned_dt
                and thread.situation_id is not None
                and c_ev.situation_id == thread.situation_id
            )
            if c_ev.event_id in pinned_eid_set or is_fresh_arrival:
                filtered_corr.append(c_ev)
        if filtered_corr or pinned_dt is not None:
            corroborating_events = tuple(filtered_corr)

    all_scoped_events = tuple(
        sorted(
            [*primary_thread_events, *corroborating_events],
            key=lambda e: (e.occurred_at_utc, e.event_id),
        )
    )

    # Build stratified `HybridSearchHit`s (up to 10 in wide-pool mode, 6 in pinned mode)
    max_strat_hits = 10 if not use_pinned_overlay else 6
    hit_by_id = {h.item_id: h for h in raw_hits}
    stratified_hits: list[HybridSearchHit] = []
    for c_ev in reversed(corroborating_events):
        ex_h = hit_by_id.get(c_ev.event_id)
        if ex_h is not None:
            stratified_hits.append(ex_h)
        else:
            ev_tier = (
                EvidenceTier.G2_CALL_OR_MEETING
                if c_ev.channel in {ChannelKind.VOICE_CALL, ChannelKind.MEETING_AUDIO}
                else EvidenceTier.G3_WHATSAPP_OR_ZIP
                if c_ev.channel in {ChannelKind.WHATSAPP, ChannelKind.WHATSAPP_ZIP}
                else EvidenceTier.G1_WRITTEN_THREAD
            )
            stratified_hits.append(
                HybridSearchHit(
                    item_id=c_ev.event_id,
                    item_kind="EVENT",
                    rrf_score=0.05,
                    evidence_tier=ev_tier,
                    situation_id=c_ev.situation_id,
                    title_text=f"{c_ev.channel.value} corroborating evidence",
                    snippet_text=(c_ev.recap_highlights or c_ev.normalized_text)[:360],
                    valid_from_utc=c_ev.occurred_at_utc,
                    is_stale_volatile=False,
                    is_stale_wiki=False,
                )
            )
        if len(stratified_hits) >= max_strat_hits:
            break

    if len(stratified_hits) < max_strat_hits:
        seen_hit_ids = {h.item_id for h in stratified_hits} | primary_eids
        for h in raw_hits:
            if h.item_id in seen_hit_ids:
                continue
            if not use_pinned_overlay or is_general or bool(
                set(target_facets) & set(extract_topic_slot_facets("", h.snippet_text))
            ):
                stratified_hits.append(h)
                seen_hit_ids.add(h.item_id)
                if len(stratified_hits) >= max_strat_hits:
                    break

    # ── Leg 4: Scoped Winning Semantic Atoms (`primary_atoms` vs `related_project_atoms`) ──
    raw_atom_map: dict[str, SemanticAtomDto] = {}
    if thread.situation_id:
        for at in atom_repo.list_situation_hot_atoms(thread.situation_id):
            raw_atom_map[at.atom_id] = at
    if thread.project_id:
        for at in atom_repo.list_project_hot_atoms(thread.project_id):
            raw_atom_map[at.atom_id] = at

    scoped_eids = [e.event_id for e in all_scoped_events]
    if scoped_eids:
        ev_atom_stmt = select(SemanticAtomModel).where(
            SemanticAtomModel.source_event_id.in_(scoped_eids),
            SemanticAtomModel.valid_until_utc.is_(None),
            SemanticAtomModel.memory_tier != MemoryTier.CONDENSED_ARCHIVE.value,
        )
        if not allow_personal:
            ev_atom_stmt = ev_atom_stmt.where(SemanticAtomModel.dek_scope == DekScope.WORK.value)
        for a_m in session.scalars(ev_atom_stmt).all():
            dec_a = atom_repo._decode_atom(a_m)
            raw_atom_map[dec_a.atom_id] = dec_a

    winning_project_atoms = select_winning_active_atoms(tuple(raw_atom_map.values()))
    primary_atoms: list[SemanticAtomDto] = []
    related_atoms: list[SemanticAtomDto] = []
    corroborating_eid_set = {e.event_id for e in all_scoped_events}
    raw_pinned_aids = thread.overlay_meta.get("verified_primary_atom_ids")
    pinned_aid_set = (
        {str(x).strip() for x in raw_pinned_aids if str(x).strip()}
        if use_pinned_overlay and isinstance(raw_pinned_aids, list) and len(raw_pinned_aids) > 0
        else set()
    )
    for w_atom in winning_project_atoms:
        if not use_pinned_overlay:
            primary_atoms.append(w_atom)
        elif pinned_aid_set:
            is_fresh_atom = (
                pinned_dt is not None
                and w_atom.valid_from_utc > pinned_dt
                and thread.situation_id is not None
                and w_atom.situation_id == thread.situation_id
            )
            if (
                w_atom.atom_id in pinned_aid_set
                or w_atom.source_event_id in primary_eids
                or is_fresh_atom
            ):
                primary_atoms.append(w_atom)
            else:
                related_atoms.append(w_atom)
        elif w_atom.source_event_id in primary_eids or slot_matches_facets(
            w_atom.entity_slot_key,
            target_facets,
            evidence_quote=w_atom.evidence_quote_span,
        ):
            primary_atoms.append(w_atom)
        elif w_atom.source_event_id in corroborating_eid_set and is_general:
            primary_atoms.append(w_atom)
        else:
            related_atoms.append(w_atom)

    return FourLegThreadEvidence(
        thread_id=thread_id,
        project_id=thread.project_id,
        situation_id=thread.situation_id,
        target_facets=target_facets,
        thread_events=tuple(primary_thread_events),
        corroborating_events=corroborating_events,
        all_scoped_events=all_scoped_events,
        stratified_rrf_hits=tuple(stratified_hits),
        primary_atoms=tuple(primary_atoms),
        related_project_atoms=tuple(related_atoms),
    )


class FourLegDraftingBundle(BaseModel):
    """Unified 4-leg evidence bundle (`<atom>` + `<corroborating_timeline>`) shared by all drafting paths."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    active_atoms: tuple[SemanticAtomDto, ...]
    trusted_context_xml: str
    corroborating_grounding_texts: tuple[str, ...]
    corroborating_items: tuple[CorroboratingTimelineItemDto, ...]


def load_four_leg_drafting_bundle(
    session: Session,
    cipher: VaultCipherPort,
    keys: UnlockedVaultKeys,
    *,
    thread_id: str,
    self_aliases: Collection[str] = (),
    owned_domains: Collection[str] = (),
    external_recipient: bool = False,
    ram_index: RamHybridSearchIndex | None = None,
    clock: ClockPort | None = None,
    now_utc: datetime | None = None,
) -> FourLegDraftingBundle:
    """Assemble unified 4-leg atoms + provenance-tagged Leg-2 corroborating timeline for any drafting path."""
    clk = clock if clock is not None else SystemUtcClock()
    thr_repo = ThreadAndEventRepo(session, cipher, keys, clock=clk)
    atom_repo = SemanticAtomAndFactRepo(session, cipher, keys, clock=clk)
    contact_repo = ContactAndIdentityRepo(session, cipher, keys, clock=clk)

    thread = thr_repo.get_thread_by_id(thread_id)
    if thread is None:
        return FourLegDraftingBundle(
            active_atoms=(),
            trusted_context_xml="",
            corroborating_grounding_texts=(),
            corroborating_items=(),
        )

    ev4 = assemble_four_leg_thread_evidence(
        session,
        cipher,
        keys,
        thread_id=thread_id,
        ram_index=ram_index,
        self_aliases=self_aliases,
        clock=clk,
        now_utc=now_utc,
    )
    merged_atom_map: dict[str, SemanticAtomDto] = {}
    for a_prim in ev4.primary_atoms:
        if thread.dek_scope == DekScope.WORK and a_prim.dek_scope == DekScope.PERSONAL:
            continue
        merged_atom_map[a_prim.atom_id] = a_prim

    if thread.situation_id is not None:
        is_gen_f = ev4.target_facets == ("general_alignment",)
        for s_atom in atom_repo.list_situation_hot_atoms(thread.situation_id):
            if thread.dek_scope == DekScope.WORK and s_atom.dek_scope == DekScope.PERSONAL:
                continue
            if (
                not merged_atom_map
                or is_gen_f
                or s_atom.entity_slot_key.startswith("cmt_slot:")
                or slot_matches_facets(
                    s_atom.entity_slot_key,
                    ev4.target_facets,
                    evidence_quote=s_atom.evidence_quote_span,
                )
            ):
                merged_atom_map[s_atom.atom_id] = s_atom

    winning_atoms = tuple(select_winning_active_atoms(tuple(merged_atom_map.values())))

    self_set = {canonicalize_handle(h) for h in self_aliases if str(h).strip()}
    corp_doms = {
        d.strip().lower()
        for d in owned_domains
        if d.strip() and "." in d.strip() and " " not in d.strip()
    }
    for h_self in self_set:
        if "@" in h_self:
            s_dom = h_self.rsplit("@", 1)[1].lower()
            if s_dom and not is_public_webmail_domain(s_dom):
                corp_doms.add(s_dom)

    timeline_items: list[CorroboratingTimelineItemDto] = []
    internal_grounding: list[str] = []
    for c_ev in ev4.corroborating_events:
        if thread.dek_scope == DekScope.WORK and c_ev.dek_scope == DekScope.PERSONAL:
            continue
        txt_clean = (c_ev.normalized_text or "").strip()
        if not txt_clean:
            continue
        is_internal = c_ev.direction == EventDirection.OUTBOUND
        spk_label = "Owner / Team" if is_internal else "Counterparty"
        if not is_internal and c_ev.sender_contact_id:
            c_rec = contact_repo.get_by_id(c_ev.sender_contact_id)
            if c_rec is not None:
                ch_p = canonicalize_handle(c_rec.primary_handle)
                p_dom = ch_p.rsplit("@", 1)[1].lower() if "@" in ch_p else ""
                is_internal = (
                    c_rec.relationship_tier == RelationshipTier.STAFF
                    or ch_p in self_set
                    or (bool(p_dom) and p_dom in corp_doms)
                )
                spk_label = c_rec.display_name or c_rec.primary_handle or spk_label
        timeline_items.append(
            CorroboratingTimelineItemDto(
                event_id=c_ev.event_id,
                occurred_at_utc=c_ev.occurred_at_utc,
                channel=c_ev.channel.value,
                speaker_name=spk_label,
                is_internal_speaker=is_internal,
                text_excerpt=txt_clean[:320],
            )
        )
        if is_internal:
            internal_grounding.append(txt_clean[:600])

    ctx_xml = format_unified_drafting_context_xml(
        winning_atoms,
        corroborating_items=timeline_items,
        external_recipient=external_recipient,
    )
    return FourLegDraftingBundle(
        active_atoms=winning_atoms,
        trusted_context_xml=ctx_xml,
        corroborating_grounding_texts=tuple(internal_grounding),
        corroborating_items=tuple(timeline_items),
    )


__all__ = [
    "StaleCardVersionError",
    "canonicalize_handle",
    # Record Envelopes
    "VaultUserProfileRecord",
    "UserConnectorAccountRecord",
    "ContrastiveProfileRecord",
    "ConsentAuditRecord",
    "OwnerActionEventRecord",
    "ContactAliasRecord",
    "ContactRecord",
    "EffectiveTeamMemberRecord",
    "ProjectRecord",
    "SituationRecord",
    "SituationLineageRecord",
    "ActorStanceRecord",
    "ThreadRecord",
    "InteractionEventRecord",
    "TemporalFactRecord",
    "OccasionEventRecord",
    "ExternalLinkRecord",
    "StaffChaseRecord",
    # Repositories
    "VaultProfileAndConsentRepo",
    "OwnerActionEventRepo",
    "ContactAndIdentityRepo",
    "ProjectAndSituationRepo",
    "ThreadAndEventRepo",
    "SemanticAtomAndFactRepo",
    "CommitmentAndOccasionRepo",
    "AttachmentAndExtLinkRepo",
    "DraftAndChaseRepo",
    "FourLegThreadEvidence",
    "FourLegDraftingBundle",
    "assemble_four_leg_thread_evidence",
    "load_four_leg_drafting_bundle",
]
