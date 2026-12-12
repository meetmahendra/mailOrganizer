# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Plane B2 Unified DDL — All 26 Per-User Vault SQLite Tables & `:memory:` FTS5 DDL (`STEP_01` §§ 1, 4 & 5)."""

from __future__ import annotations

from typing import Final

from sqlalchemy import (
    CheckConstraint,
    Float,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class UserVaultBase(DeclarativeBase):
    """Separate SQLAlchemy 2.0 `DeclarativeBase` bound per user to `vault.db` (never shared DB)."""


# ============================================================================
# 4.1 Core Runtime, Contacts, Projects & Situations (Tables 1–12 + Table 22)
# ============================================================================


class VaultHeaderModel(UserVaultBase):
    """1. `mo2_vault_header` — Singleton wrapped DEK & privacy mode header."""

    __tablename__ = "mo2_vault_header"
    __table_args__ = (
        CheckConstraint("singleton_id = 1", name="ck_mo2_vault_header_singleton"),
        CheckConstraint(
            "privacy_mode != 'MODE_A_STRICT_ZERO_KNOWLEDGE' OR wrapped_dek_work_escrow IS NULL",
            name="ck_mo2_vault_header_mode_a_no_escrow",
        ),
    )

    singleton_id: Mapped[int] = mapped_column(
        Integer, primary_key=True, autoincrement=False, default=1
    )
    schema_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    privacy_mode: Mapped[str] = mapped_column(Text, nullable=False)
    wrapped_dek_work: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    wrapped_dek_personal: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    wrapped_dek_work_escrow: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True)
    hmac_salt: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    created_at_utc: Mapped[str] = mapped_column(Text, nullable=False)
    rotated_at_utc: Mapped[str | None] = mapped_column(Text, nullable=True)


class EnrichmentQueueModel(UserVaultBase):
    """2. `mo2_enrichment_queue` — Durable idempotent per-user inbound job queue."""

    __tablename__ = "mo2_enrichment_queue"
    __table_args__ = (
        UniqueConstraint("idempotency_hmac", name="uq_mo2_queue_idempotency_hmac"),
        Index("idx_mo2_queue_status_prio_next", "status", "priority", "next_run_utc"),
    )

    job_id: Mapped[str] = mapped_column(Text, primary_key=True)
    idempotency_hmac: Mapped[str] = mapped_column(Text, nullable=False)
    job_kind: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    priority: Mapped[int] = mapped_column(
        Integer, nullable=False, default=5, server_default=text("5")
    )
    attempt_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    next_run_utc: Mapped[str] = mapped_column(Text, nullable=False)
    lease_expires_utc: Mapped[str | None] = mapped_column(Text, nullable=True)
    payload_enc: Mapped[str] = mapped_column(Text, nullable=False)
    error_code: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at_utc: Mapped[str] = mapped_column(Text, nullable=False)


class UserProfileModel(UserVaultBase):
    """3. `mo2_user_profiles` — Singleton owner profile, aliases & bootstrap cursors."""

    __tablename__ = "mo2_user_profiles"

    user_id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    current_title_enc: Mapped[str] = mapped_column(Text, nullable=False)
    self_aliases_enc: Mapped[str] = mapped_column(Text, nullable=False)
    owned_domains_enc: Mapped[str] = mapped_column(Text, nullable=False)
    cohort_style_priors_enc: Mapped[str] = mapped_column(Text, nullable=False)
    is_solo_operator: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    initial_history_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_history_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_wa_inbound_utc: Mapped[str | None] = mapped_column(Text, nullable=True)
    bootstrap_completed_utc: Mapped[str | None] = mapped_column(Text, nullable=True)
    day0_confirmed_utc: Mapped[str | None] = mapped_column(Text, nullable=True)


class UserConnectorAccountModel(UserVaultBase):
    """4. `mo2_user_connector_accounts` — Per-user OAuth tokens & sync cursors."""

    __tablename__ = "mo2_user_connector_accounts"
    __table_args__ = (
        UniqueConstraint("provider_key", name="uq_mo2_user_conn_provider_key"),
    )

    account_id: Mapped[str] = mapped_column(Text, primary_key=True)
    provider_key: Mapped[str] = mapped_column(Text, nullable=False)
    account_label_enc: Mapped[str] = mapped_column(Text, nullable=False)
    oauth_tokens_enc: Mapped[str] = mapped_column(Text, nullable=False)
    granted_scopes_enc: Mapped[str] = mapped_column(Text, nullable=False)
    token_expires_utc: Mapped[str | None] = mapped_column(Text, nullable=True)
    sync_cursor_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    updated_at_utc: Mapped[str] = mapped_column(Text, nullable=False)


class ContrastiveProfileModel(UserVaultBase):
    """5. `mo2_contrastive_profiles` — Learned positive/negative style & action priors."""

    __tablename__ = "mo2_contrastive_profiles"

    profile_id: Mapped[str] = mapped_column(Text, primary_key=True)
    positive_exemplars_enc: Mapped[str] = mapped_column(Text, nullable=False)
    negative_exemplars_enc: Mapped[str] = mapped_column(Text, nullable=False)
    action_priors_enc: Mapped[str] = mapped_column(Text, nullable=False)
    updated_at_utc: Mapped[str] = mapped_column(Text, nullable=False)


class ContactModel(UserVaultBase):
    """6. `mo2_contacts` — Canonical counterparty identity, relationship tier & style profile."""

    __tablename__ = "mo2_contacts"
    __table_args__ = (
        UniqueConstraint("primary_handle_hmac", name="uq_mo2_contacts_primary_hmac"),
        Index("idx_mo2_contacts_org_domain_hmac", "org_domain_hmac"),
        Index("idx_mo2_contacts_rel_tier", "relationship_tier"),
    )

    contact_id: Mapped[str] = mapped_column(Text, primary_key=True)
    primary_handle_hmac: Mapped[str] = mapped_column(Text, nullable=False)
    org_domain_hmac: Mapped[str | None] = mapped_column(Text, nullable=True)
    display_name_enc: Mapped[str] = mapped_column(Text, nullable=False)
    org_name_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    role_title_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    relationship_tier: Mapped[str] = mapped_column(Text, nullable=False)
    is_domain_sweep_rule: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    past_disposition: Mapped[str] = mapped_column(
        Text, nullable=False, default="UNKNOWN", server_default=text("'UNKNOWN'")
    )
    email_style_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    wa_style_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    learned_nicknames_for_user_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    prev_orgs_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    crm_summary_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    crm_cached_at_utc: Mapped[str | None] = mapped_column(Text, nullable=True)
    counterparty_tz: Mapped[str] = mapped_column(
        Text, nullable=False, default="Asia/Kolkata", server_default=text("'Asia/Kolkata'")
    )
    deep_history_checked_utc: Mapped[str | None] = mapped_column(Text, nullable=True)


class ContactAliasModel(UserVaultBase):
    """7. `mo2_contact_aliases` — Multi-channel handle aliases (email, E.164 phone, CRM ID)."""

    __tablename__ = "mo2_contact_aliases"
    __table_args__ = (
        UniqueConstraint("alias_hmac", "link_status", name="uq_mo2_aliases_hmac_status"),
        Index("idx_mo2_aliases_contact_id", "contact_id"),
    )

    alias_id: Mapped[str] = mapped_column(Text, primary_key=True)
    contact_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_contacts.contact_id"), nullable=False
    )
    alias_kind: Mapped[str] = mapped_column(Text, nullable=False)
    alias_hmac: Mapped[str] = mapped_column(Text, nullable=False)
    alias_value_enc: Mapped[str] = mapped_column(Text, nullable=False)
    link_status: Mapped[str] = mapped_column(Text, nullable=False)
    candidate_meta_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at_utc: Mapped[str] = mapped_column(Text, nullable=False)


class IdentityExclusionModel(UserVaultBase):
    """8. `mo2_identity_exclusions` — Negative identity merge blocks (recycled SIM, homonym)."""

    __tablename__ = "mo2_identity_exclusions"
    __table_args__ = (
        UniqueConstraint("pair_hmac", name="uq_mo2_identity_excl_pair_hmac"),
    )

    excl_id: Mapped[str] = mapped_column(Text, primary_key=True)
    pair_hmac: Mapped[str] = mapped_column(Text, nullable=False)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    created_at_utc: Mapped[str] = mapped_column(Text, nullable=False)


class TeamOverlayModel(UserVaultBase):
    """9. `mo2_team_overlay` — Subordinate/peer/manager scope & authority cap overlay."""

    __tablename__ = "mo2_team_overlay"

    contact_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_contacts.contact_id"), primary_key=True
    )
    relation_kind: Mapped[str] = mapped_column(Text, nullable=False)
    owned_scopes_enc: Mapped[str] = mapped_column(Text, nullable=False)
    authority_cap_inr: Mapped[int | None] = mapped_column(Integer, nullable=True)
    escalation_sla_hours: Mapped[int] = mapped_column(
        Integer, nullable=False, default=24, server_default=text("24")
    )
    backup_contact_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    custom_leave_enc: Mapped[str | None] = mapped_column(Text, nullable=True)


class ProjectModel(UserVaultBase):
    """22. `mo2_projects` — Multi-situation project container & memory tier activation."""

    __tablename__ = "mo2_projects"
    __table_args__ = (
        Index("idx_mo2_projects_status_tier_score", "status", "memory_tier", "activation_score"),
    )

    project_id: Mapped[str] = mapped_column(Text, primary_key=True)
    dek_scope: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    memory_tier: Mapped[str] = mapped_column(
        Text, nullable=False, default="HOT_ACTIVE", server_default=text("'HOT_ACTIVE'")
    )
    activation_score: Mapped[float] = mapped_column(
        Float, nullable=False, default=1.0, server_default=text("1.0")
    )
    project_name_enc: Mapped[str] = mapped_column(Text, nullable=False)
    condensed_digest_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    closed_at_utc: Mapped[str | None] = mapped_column(Text, nullable=True)
    updated_at_utc: Mapped[str] = mapped_column(Text, nullable=False)


class SituationModel(UserVaultBase):
    """10. `mo2_situations` — Cross-channel situation cluster & corroboration state."""

    __tablename__ = "mo2_situations"
    __table_args__ = (
        Index("idx_mo2_situations_status_activity", "status", "last_activity_utc"),
        Index("idx_mo2_situations_project_id", "project_id"),
    )

    situation_id: Mapped[str] = mapped_column(Text, primary_key=True)
    project_id: Mapped[str | None] = mapped_column(
        Text, ForeignKey("mo2_projects.project_id"), nullable=True
    )
    dek_scope: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    canonical_title_enc: Mapped[str] = mapped_column(Text, nullable=False)
    anchor_entities_enc: Mapped[str] = mapped_column(Text, nullable=False)
    indep_corroboration_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default=text("1")
    )
    sources_badge_enc: Mapped[str] = mapped_column(Text, nullable=False)
    last_activity_utc: Mapped[str] = mapped_column(Text, nullable=False)


class SituationLineageModel(UserVaultBase):
    """11. `mo2_situation_lineage` — Situation DAG edges (extends, revokes-and-succeeds, split)."""

    __tablename__ = "mo2_situation_lineage"
    __table_args__ = (
        UniqueConstraint(
            "parent_situation_id", "child_situation_id", name="uq_mo2_sit_lineage_parent_child"
        ),
        Index("idx_mo2_sit_lineage_child", "child_situation_id"),
    )

    edge_id: Mapped[str] = mapped_column(Text, primary_key=True)
    parent_situation_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_situations.situation_id"), nullable=False
    )
    child_situation_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_situations.situation_id"), nullable=False
    )
    relation_type: Mapped[str] = mapped_column(Text, nullable=False)
    carryover_summary_enc: Mapped[str] = mapped_column(Text, nullable=False)
    created_at_utc: Mapped[str] = mapped_column(Text, nullable=False)


class ActorStanceModel(UserVaultBase):
    """12. `mo2_actor_stances` — Per-actor epistemic stance & authority verification."""

    __tablename__ = "mo2_actor_stances"
    __table_args__ = (
        Index("idx_mo2_stances_sit_asserted", "situation_id", "asserted_at_utc"),
    )

    stance_id: Mapped[str] = mapped_column(Text, primary_key=True)
    situation_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_situations.situation_id"), nullable=False
    )
    actor_contact_id: Mapped[str | None] = mapped_column(
        Text, ForeignKey("mo2_contacts.contact_id"), nullable=True
    )
    epistemic_mode: Mapped[str] = mapped_column(Text, nullable=False)
    provenance: Mapped[str] = mapped_column(Text, nullable=False)
    authority_verified: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    contradicts_stance_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    stance_summary_enc: Mapped[str] = mapped_column(Text, nullable=False)
    asserted_at_utc: Mapped[str] = mapped_column(Text, nullable=False)


# ============================================================================
# 4.2 Threads, Events, Semantic Atoms, Commitments, Facts, Attachments & Drafts
# ============================================================================


class ThreadModel(UserVaultBase):
    """13. `mo2_threads` — Triage zone, workflow state, SLA & precomputed decision card state."""

    __tablename__ = "mo2_threads"
    __table_args__ = (
        UniqueConstraint("external_thread_hmac", name="uq_mo2_threads_ext_thread_hmac"),
        Index("idx_mo2_threads_zone_urg_sla", "ui_zone", "urgency_tier", "sla_due_utc"),
        Index("idx_mo2_threads_situation_id", "situation_id"),
    )

    thread_id: Mapped[str] = mapped_column(Text, primary_key=True)
    external_thread_hmac: Mapped[str] = mapped_column(Text, nullable=False)
    external_thread_id_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    channel: Mapped[str] = mapped_column(Text, nullable=False)
    project_id: Mapped[str | None] = mapped_column(
        Text, ForeignKey("mo2_projects.project_id"), nullable=True
    )
    situation_id: Mapped[str | None] = mapped_column(
        Text, ForeignKey("mo2_situations.situation_id"), nullable=True
    )
    dek_scope: Mapped[str] = mapped_column(Text, nullable=False)
    ui_zone: Mapped[str] = mapped_column(Text, nullable=False)
    workflow_state: Mapped[str] = mapped_column(Text, nullable=False)
    recipient_action: Mapped[str] = mapped_column(Text, nullable=False)
    urgency_tier: Mapped[str] = mapped_column(Text, nullable=False)
    managerial_mode: Mapped[str] = mapped_column(
        Text, nullable=False, default="NONE", server_default=text("'NONE'")
    )
    ball_in_court: Mapped[str] = mapped_column(
        Text, nullable=False, default="USER", server_default=text("'USER'")
    )
    pre_t0_bucket: Mapped[str | None] = mapped_column(Text, nullable=True)
    is_bcc_recipient: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    allow_one_tap_approve: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default=text("1")
    )
    sla_due_utc: Mapped[str | None] = mapped_column(Text, nullable=True)
    resurface_at_utc: Mapped[str | None] = mapped_column(Text, nullable=True)
    desktop_staged_slot_utc: Mapped[str | None] = mapped_column(Text, nullable=True)
    subject_enc: Mapped[str] = mapped_column(Text, nullable=False)
    card_summary_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    precomputed_diff_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    cnt_rev_table_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    loss_aversion_banner_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    overlay_meta_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    updated_at_utc: Mapped[str] = mapped_column(Text, nullable=False)


class InteractionEventModel(UserVaultBase):
    """14. `mo2_interaction_events` — Omnichannel message, call & meeting event log."""

    __tablename__ = "mo2_interaction_events"
    __table_args__ = (
        UniqueConstraint("external_msg_hmac", name="uq_mo2_events_ext_msg_hmac"),
        Index("idx_mo2_events_root_claim_hash", "root_claim_hash"),
        Index("idx_mo2_events_thread_occurred", "thread_id", "occurred_at_utc"),
        Index("idx_mo2_events_subthread_bundle", "subthread_bundle_id"),
    )

    event_id: Mapped[str] = mapped_column(Text, primary_key=True)
    thread_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_threads.thread_id"), nullable=False
    )
    project_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    situation_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    external_msg_hmac: Mapped[str] = mapped_column(Text, nullable=False)
    root_claim_hash: Mapped[str] = mapped_column(Text, nullable=False)
    subthread_bundle_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    issue_resolution_pair_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    sender_contact_id: Mapped[str | None] = mapped_column(
        Text, ForeignKey("mo2_contacts.contact_id"), nullable=True
    )
    direction: Mapped[str] = mapped_column(Text, nullable=False)
    channel: Mapped[str] = mapped_column(Text, nullable=False)
    dek_scope: Mapped[str] = mapped_column(Text, nullable=False)
    recipient_role_prior: Mapped[str] = mapped_column(
        Text, nullable=False, default="PRIMARY", server_default=text("'PRIMARY'")
    )
    tier1_overridden_by_tier2: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    is_forwarded_copy: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    spf_dkim_status: Mapped[str] = mapped_column(
        Text, nullable=False, default="PASS", server_default=text("'PASS'")
    )
    occurred_at_utc: Mapped[str] = mapped_column(Text, nullable=False)
    raw_body_enc: Mapped[str] = mapped_column(Text, nullable=False)
    normalized_text_enc: Mapped[str] = mapped_column(Text, nullable=False)
    sparse_terms_enc: Mapped[str] = mapped_column(Text, nullable=False)
    recap_highlights_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    recap_topic_minutes_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    dense_embedding_enc: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True)


class SemanticAtomModel(UserVaultBase):
    """23. `mo2_semantic_atoms` — Bi-temporal atomic claims, CNT/REV slots & citations."""

    __tablename__ = "mo2_semantic_atoms"
    __table_args__ = (
        Index("idx_mo2_atoms_slot_valid_until", "entity_slot_hmac", "valid_until_utc"),
        Index("idx_mo2_atoms_tier_score", "memory_tier", "activation_score"),
        Index("idx_mo2_atoms_situation_id", "situation_id"),
    )

    atom_id: Mapped[str] = mapped_column(Text, primary_key=True)
    project_id: Mapped[str | None] = mapped_column(
        Text, ForeignKey("mo2_projects.project_id"), nullable=True
    )
    situation_id: Mapped[str | None] = mapped_column(
        Text, ForeignKey("mo2_situations.situation_id"), nullable=True
    )
    source_event_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_interaction_events.event_id"), nullable=False
    )
    speaker_contact_id: Mapped[str | None] = mapped_column(
        Text, ForeignKey("mo2_contacts.contact_id"), nullable=True
    )
    dek_scope: Mapped[str] = mapped_column(Text, nullable=False)
    atom_kind: Mapped[str] = mapped_column(Text, nullable=False)
    polarity: Mapped[str] = mapped_column(Text, nullable=False)
    epistemic_status: Mapped[str] = mapped_column(Text, nullable=False)
    volatility_class: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        default="DURABLE_CONTRACT",
        server_default=text("'DURABLE_CONTRACT'"),
    )
    freshness_ttl_hours: Mapped[int | None] = mapped_column(Integer, nullable=True)
    memory_tier: Mapped[str] = mapped_column(
        Text, nullable=False, default="HOT_ACTIVE", server_default=text("'HOT_ACTIVE'")
    )
    activation_score: Mapped[float] = mapped_column(
        Float, nullable=False, default=1.0, server_default=text("1.0")
    )
    entity_slot_hmac: Mapped[str] = mapped_column(Text, nullable=False)
    cnt_baseline_value_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    rev_current_value_enc: Mapped[str] = mapped_column(Text, nullable=False)
    citation_prose_atom_enc: Mapped[str] = mapped_column(Text, nullable=False)
    evidence_quote_span_enc: Mapped[str] = mapped_column(Text, nullable=False)
    believed_by_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    valid_from_utc: Mapped[str] = mapped_column(Text, nullable=False)
    valid_until_utc: Mapped[str | None] = mapped_column(Text, nullable=True)
    recorded_at_utc: Mapped[str] = mapped_column(Text, nullable=False)
    expired_at_utc: Mapped[str | None] = mapped_column(Text, nullable=True)


class AtomRelationModel(UserVaultBase):
    """24. `mo2_atom_relations` — Typed semantic graph edges between atoms."""

    __tablename__ = "mo2_atom_relations"
    __table_args__ = (
        UniqueConstraint(
            "from_atom_id", "to_atom_id", "relation_kind", name="uq_mo2_atom_rel_from_to_kind"
        ),
        Index("idx_mo2_atom_rel_to_atom", "to_atom_id"),
    )

    rel_id: Mapped[str] = mapped_column(Text, primary_key=True)
    from_atom_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_semantic_atoms.atom_id"), nullable=False
    )
    to_atom_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_semantic_atoms.atom_id"), nullable=False
    )
    relation_kind: Mapped[str] = mapped_column(Text, nullable=False)
    created_at_utc: Mapped[str] = mapped_column(Text, nullable=False)


class CommitmentModel(UserVaultBase):
    """15. `mo2_commitments` — Bidirectional & delegated commitment ledger."""

    __tablename__ = "mo2_commitments"
    __table_args__ = (
        Index("idx_mo2_commitments_status_dir_due", "status", "direction", "due_at_utc"),
        Index("idx_mo2_commitments_scope_status", "dek_scope", "status"),
        Index("idx_mo2_commitments_prereq", "prerequisite_commitment_id"),
    )

    commitment_id: Mapped[str] = mapped_column(Text, primary_key=True)
    atom_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_semantic_atoms.atom_id"), nullable=False
    )
    project_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    situation_id: Mapped[str | None] = mapped_column(
        Text, ForeignKey("mo2_situations.situation_id"), nullable=True
    )
    thread_id: Mapped[str | None] = mapped_column(
        Text, ForeignKey("mo2_threads.thread_id"), nullable=True
    )
    supersedes_commitment_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    dek_scope: Mapped[str] = mapped_column(Text, nullable=False)
    direction: Mapped[str] = mapped_column(Text, nullable=False)
    counterparty_contact_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    delegate_contact_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    creditor_contact_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    sponsor_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    polarity: Mapped[str] = mapped_column(Text, nullable=False)
    deadline_type: Mapped[str] = mapped_column(
        Text, nullable=False, default="SOFT_ESTIMATE", server_default=text("'SOFT_ESTIMATE'")
    )
    prerequisite_commitment_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    due_offset_workdays: Mapped[int | None] = mapped_column(Integer, nullable=True)
    counterparty_tz: Mapped[str] = mapped_column(
        Text, nullable=False, default="Asia/Kolkata", server_default=text("'Asia/Kolkata'")
    )
    due_at_utc: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_nudged_utc: Mapped[str | None] = mapped_column(Text, nullable=True)
    title_short_enc: Mapped[str] = mapped_column(Text, nullable=False)
    blocker_or_partial_note_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    evidence_quote_enc: Mapped[str] = mapped_column(Text, nullable=False)
    resolved_by_channel: Mapped[str | None] = mapped_column(Text, nullable=True)


class TemporalFactModel(UserVaultBase):
    """16. `mo2_temporal_facts` — Bi-temporal subject-predicate-value fact ledger."""

    __tablename__ = "mo2_temporal_facts"
    __table_args__ = (
        Index("idx_mo2_facts_pred_valid_until", "entity_predicate_hmac", "valid_until_utc"),
        Index("idx_mo2_facts_sit_epistemic", "situation_id", "epistemic_status"),
    )

    fact_id: Mapped[str] = mapped_column(Text, primary_key=True)
    situation_id: Mapped[str | None] = mapped_column(
        Text, ForeignKey("mo2_situations.situation_id"), nullable=True
    )
    contact_id: Mapped[str | None] = mapped_column(
        Text, ForeignKey("mo2_contacts.contact_id"), nullable=True
    )
    source_event_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_interaction_events.event_id"), nullable=False
    )
    dek_scope: Mapped[str] = mapped_column(Text, nullable=False)
    entity_predicate_hmac: Mapped[str] = mapped_column(Text, nullable=False)
    epistemic_status: Mapped[str] = mapped_column(Text, nullable=False)
    volatility_class: Mapped[str] = mapped_column(Text, nullable=False)
    freshness_ttl_hours: Mapped[int | None] = mapped_column(Integer, nullable=True)
    subject_enc: Mapped[str] = mapped_column(Text, nullable=False)
    predicate_enc: Mapped[str] = mapped_column(Text, nullable=False)
    value_enc: Mapped[str] = mapped_column(Text, nullable=False)
    valid_from_utc: Mapped[str] = mapped_column(Text, nullable=False)
    valid_until_utc: Mapped[str | None] = mapped_column(Text, nullable=True)
    recorded_at_utc: Mapped[str] = mapped_column(Text, nullable=False)
    superseded_by_fact_id: Mapped[str | None] = mapped_column(Text, nullable=True)


class AttachmentVaultModel(UserVaultBase):
    """17. `mo2_attachment_vault` — Encrypted attachment blobs, visual crops & math metadata."""

    __tablename__ = "mo2_attachment_vault"
    __table_args__ = (
        Index("idx_mo2_attachments_sha256", "sha256_hash"),
        Index("idx_mo2_attachments_source_event", "source_event_id"),
    )

    vault_file_id: Mapped[str] = mapped_column(Text, primary_key=True)
    sha256_hash: Mapped[str] = mapped_column(Text, nullable=False)
    source_event_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_interaction_events.event_id"), nullable=False
    )
    source_kind: Mapped[str] = mapped_column(Text, nullable=False)
    dek_scope: Mapped[str] = mapped_column(Text, nullable=False)
    mime_type: Mapped[str] = mapped_column(Text, nullable=False)
    byte_size: Mapped[int] = mapped_column(Integer, nullable=False)
    table_row_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    ocr_confidence: Mapped[float] = mapped_column(
        Float, nullable=False, default=1.0, server_default=text("1.0")
    )
    alignment_confidence: Mapped[float] = mapped_column(
        Float, nullable=False, default=1.0, server_default=text("1.0")
    )
    arithmetic_verified: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default=text("1")
    )
    is_password_protected: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    is_blocked_extension: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    filename_enc: Mapped[str] = mapped_column(Text, nullable=False)
    cloud_url_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    extracted_summary_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    visual_crop_png_enc: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True)
    blob_enc: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True)


class ExternalLinkModel(UserVaultBase):
    """18. `mo2_external_links` — Bi-directional Jira/Linear/CRM/Drive entity bindings."""

    __tablename__ = "mo2_external_links"
    __table_args__ = (
        UniqueConstraint(
            "provider_key",
            "external_id_hmac",
            "local_entity_type",
            name="uq_mo2_ext_links_prov_hmac_entity",
        ),
        Index("idx_mo2_ext_links_local_entity", "local_entity_type", "local_entity_id"),
    )

    link_id: Mapped[str] = mapped_column(Text, primary_key=True)
    local_entity_type: Mapped[str] = mapped_column(Text, nullable=False)
    local_entity_id: Mapped[str] = mapped_column(Text, nullable=False)
    provider_key: Mapped[str] = mapped_column(Text, nullable=False)
    external_id_hmac: Mapped[str] = mapped_column(Text, nullable=False)
    external_key_enc: Mapped[str] = mapped_column(Text, nullable=False)
    external_url_enc: Mapped[str] = mapped_column(Text, nullable=False)
    external_status: Mapped[str | None] = mapped_column(Text, nullable=True)
    sync_etag: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_synced_utc: Mapped[str] = mapped_column(Text, nullable=False)


class PersonalKnowledgeChunkModel(UserVaultBase):
    """19. `mo2_personal_knowledge_chunks` — Per-user private Notion/Confluence chunks."""

    __tablename__ = "mo2_personal_knowledge_chunks"
    __table_args__ = (
        Index("idx_mo2_pchunks_provider_doc", "provider_key", "external_doc_hmac"),
    )

    pchunk_id: Mapped[str] = mapped_column(Text, primary_key=True)
    provider_key: Mapped[str] = mapped_column(Text, nullable=False)
    external_doc_hmac: Mapped[str] = mapped_column(Text, nullable=False)
    is_archived_or_draft: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    doc_title_enc: Mapped[str] = mapped_column(Text, nullable=False)
    doc_url_enc: Mapped[str] = mapped_column(Text, nullable=False)
    chunk_text_enc: Mapped[str] = mapped_column(Text, nullable=False)
    embedding_enc: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    doc_updated_at_utc: Mapped[str] = mapped_column(Text, nullable=False)
    synced_at_utc: Mapped[str] = mapped_column(Text, nullable=False)


class OccasionEventModel(UserVaultBase):
    """20. `mo2_occasion_events` — Relational occasions, crisis suppression & follow-ups."""

    __tablename__ = "mo2_occasion_events"
    __table_args__ = (
        Index("idx_mo2_occasions_followup_md", "follow_up_at_utc", "occasion_month_day"),
        Index("idx_mo2_occasions_contact_kind", "contact_id", "occasion_kind"),
    )

    occasion_id: Mapped[str] = mapped_column(Text, primary_key=True)
    contact_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_contacts.contact_id"), nullable=False
    )
    dek_scope: Mapped[str] = mapped_column(Text, nullable=False)
    occasion_kind: Mapped[str] = mapped_column(Text, nullable=False)
    consent_confirmed: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default=text("1")
    )
    private_1to1_only: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    occasion_month_day: Mapped[str | None] = mapped_column(Text, nullable=True)
    follow_up_at_utc: Mapped[str | None] = mapped_column(Text, nullable=True)
    occurred_at_utc: Mapped[str] = mapped_column(Text, nullable=False)
    last_wished_year: Mapped[int | None] = mapped_column(Integer, nullable=True)
    context_note_enc: Mapped[str] = mapped_column(Text, nullable=False)


class StagedDraftModel(UserVaultBase):
    """21a. `mo2_staged_drafts` — Versioned staged drafts, voice pills & 30s undo hold."""

    __tablename__ = "mo2_staged_drafts"
    __table_args__ = (
        Index("idx_mo2_drafts_thread_status", "thread_id", "status"),
        Index("idx_mo2_drafts_status_send_after", "status", "send_after_utc"),
    )

    draft_id: Mapped[str] = mapped_column(Text, primary_key=True)
    thread_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_threads.thread_id"), nullable=False
    )
    draft_version: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default=text("1")
    )
    status: Mapped[str] = mapped_column(Text, nullable=False)
    dispatch_mode: Mapped[str] = mapped_column(
        Text, nullable=False, default="SEND_30S_UNDO", server_default=text("'SEND_30S_UNDO'")
    )
    draft_mode: Mapped[str] = mapped_column(Text, nullable=False)
    mixed_domain_warning: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    recipients_enc: Mapped[str] = mapped_column(Text, nullable=False)
    subject_enc: Mapped[str] = mapped_column(Text, nullable=False)
    body_enc: Mapped[str] = mapped_column(Text, nullable=False)
    ai_baseline_body_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    voice_gist_pills_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    track_changes_spans_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    attached_vault_ids_enc: Mapped[str] = mapped_column(
        Text, nullable=False, default="", server_default=text("''")
    )
    native_draft_id_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    send_after_utc: Mapped[str | None] = mapped_column(Text, nullable=True)
    dq1_edit_distance: Mapped[float | None] = mapped_column(Float, nullable=True)
    updated_at_utc: Mapped[str] = mapped_column(Text, nullable=False)


class StaffChaseModel(UserVaultBase):
    """21b. `mo2_staff_chases` — O1 redacted internal staff ask & barrier group tracker."""

    __tablename__ = "mo2_staff_chases"
    __table_args__ = (
        Index("idx_mo2_chases_staff_status", "staff_contact_id", "status"),
        Index("idx_mo2_chases_barrier_group", "barrier_group_id"),
    )

    chase_id: Mapped[str] = mapped_column(Text, primary_key=True)
    thread_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_threads.thread_id"), nullable=False
    )
    barrier_group_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    staff_contact_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_contacts.contact_id"), nullable=False
    )
    delivery_channel: Mapped[str] = mapped_column(
        Text, nullable=False, default="WHATSAPP", server_default=text("'WHATSAPP'")
    )
    status: Mapped[str] = mapped_column(Text, nullable=False)
    redacted_question_enc: Mapped[str] = mapped_column(Text, nullable=False)
    answer_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    outbound_msg_id_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    sla_cutoff_utc: Mapped[str] = mapped_column(Text, nullable=False)
    created_at_utc: Mapped[str] = mapped_column(Text, nullable=False)


class ConsentAuditModel(UserVaultBase):
    """21c. `mo2_consent_audit` — DPDP call/meeting consent verification hashes."""

    __tablename__ = "mo2_consent_audit"
    __table_args__ = (
        Index("idx_mo2_consent_ext_ref_hmac", "external_ref_hmac"),
    )

    audit_id: Mapped[str] = mapped_column(Text, primary_key=True)
    channel: Mapped[str] = mapped_column(Text, nullable=False)
    external_ref_hmac: Mapped[str] = mapped_column(Text, nullable=False)
    policy_mode: Mapped[str] = mapped_column(Text, nullable=False)
    consent_granted: Mapped[int] = mapped_column(Integer, nullable=False)
    proof_sha256: Mapped[str] = mapped_column(Text, nullable=False)
    recorded_at_utc: Mapped[str] = mapped_column(Text, nullable=False)


class OwnerActionEventModel(UserVaultBase):
    """22. `mo2_owner_action_events` — Encrypted per-user owner triage telemetry (`PROC-C10`)."""

    __tablename__ = "mo2_owner_action_events"
    __table_args__ = (
        Index("idx_mo2_owner_action_occurred", "occurred_at_utc"),
        Index("idx_mo2_owner_action_sender_hmac", "sender_hmac"),
        Index("idx_mo2_owner_action_kind", "action_kind"),
    )

    event_id: Mapped[str] = mapped_column(Text, primary_key=True)
    thread_id: Mapped[str] = mapped_column(
        Text, ForeignKey("mo2_threads.thread_id"), nullable=False
    )
    action_kind: Mapped[str] = mapped_column(Text, nullable=False)
    card_kind: Mapped[str] = mapped_column(Text, nullable=False)
    surface: Mapped[str] = mapped_column(Text, nullable=False)
    sender_hmac: Mapped[str] = mapped_column(Text, nullable=False)
    domain_hmac: Mapped[str] = mapped_column(Text, nullable=False)
    series_key_hmac: Mapped[str | None] = mapped_column(Text, nullable=True)
    snooze_preset: Mapped[str | None] = mapped_column(Text, nullable=True)
    time_to_action_ms: Mapped[int | None] = mapped_column(Integer, nullable=True)
    feature_snapshot_enc: Mapped[str] = mapped_column(Text, nullable=False)
    occurred_at_utc: Mapped[str] = mapped_column(Text, nullable=False)


# ============================================================================
# 5.1 Volatile `:memory:` FTS5 Virtual Table DDL (NEVER Created on Disk)
# ============================================================================

RAM_FTS5_TABLE_NAME: Final[str] = "ram_fts_index"

RAM_FTS5_DDL: Final[str] = """
CREATE VIRTUAL TABLE IF NOT EXISTS ram_fts_index USING fts5(
    item_id UNINDEXED,
    item_kind UNINDEXED,
    evidence_tier UNINDEXED,
    situation_id UNINDEXED,
    project_id UNINDEXED,
    title_text,
    body_text,
    sparse_terms,
    tokenize = 'unicode61 remove_diacritics 2'
);
""".strip()

EXPECTED_USER_VAULT_TABLES: Final[frozenset[str]] = frozenset(
    {
        "mo2_vault_header",
        "mo2_enrichment_queue",
        "mo2_user_profiles",
        "mo2_user_connector_accounts",
        "mo2_contrastive_profiles",
        "mo2_contacts",
        "mo2_contact_aliases",
        "mo2_identity_exclusions",
        "mo2_team_overlay",
        "mo2_projects",
        "mo2_situations",
        "mo2_situation_lineage",
        "mo2_actor_stances",
        "mo2_threads",
        "mo2_interaction_events",
        "mo2_semantic_atoms",
        "mo2_atom_relations",
        "mo2_commitments",
        "mo2_temporal_facts",
        "mo2_attachment_vault",
        "mo2_external_links",
        "mo2_personal_knowledge_chunks",
        "mo2_occasion_events",
        "mo2_staged_drafts",
        "mo2_staff_chases",
        "mo2_consent_audit",
        "mo2_owner_action_events",
    }
)

__all__ = [
    "UserVaultBase",
    "VaultHeaderModel",
    "EnrichmentQueueModel",
    "UserProfileModel",
    "UserConnectorAccountModel",
    "ContrastiveProfileModel",
    "ContactModel",
    "ContactAliasModel",
    "IdentityExclusionModel",
    "TeamOverlayModel",
    "ProjectModel",
    "SituationModel",
    "SituationLineageModel",
    "ActorStanceModel",
    "ThreadModel",
    "InteractionEventModel",
    "SemanticAtomModel",
    "AtomRelationModel",
    "CommitmentModel",
    "TemporalFactModel",
    "AttachmentVaultModel",
    "ExternalLinkModel",
    "PersonalKnowledgeChunkModel",
    "OccasionEventModel",
    "StagedDraftModel",
    "StaffChaseModel",
    "ConsentAuditModel",
    "OwnerActionEventModel",
    "RAM_FTS5_TABLE_NAME",
    "RAM_FTS5_DDL",
    "EXPECTED_USER_VAULT_TABLES",
]
