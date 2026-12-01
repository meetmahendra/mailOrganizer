# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Plane B1 Unified DDL — 6 Shared Tenant SQLAlchemy 2.0 Models (`STEP_01` §§ 1 & 3)."""

from __future__ import annotations

from datetime import date, datetime
from typing import Final

from sqlalchemy import (
    CHAR,
    BigInteger,
    Boolean,
    Date,
    DateTime,
    Float,
    Index,
    Integer,
    LargeBinary,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class TenantSharedBase(DeclarativeBase):
    """Separate SQLAlchemy 2.0 `DeclarativeBase` for shared Plane B1 tenant tables."""


class TenantOrgDirectoryModel(TenantSharedBase):
    """1. `mo2_tenant_org_directory` — Org hierarchy, authority caps, TZ & leave windows."""

    __tablename__ = "mo2_tenant_org_directory"
    __table_args__ = (
        UniqueConstraint("tenant_id", "email_norm", name="uq_mo2_org_dir_tenant_email"),
        Index("idx_mo2_org_dir_tenant_phone", "tenant_id", "phone_e164"),
        Index("idx_mo2_org_dir_tenant_dept", "tenant_id", "department"),
        Index("idx_mo2_org_dir_tenant_reports_to", "tenant_id", "reports_to_email"),
    )

    entry_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    email_norm: Mapped[str] = mapped_column(String(255), nullable=False)
    phone_e164: Mapped[str | None] = mapped_column(String(24), nullable=True)
    full_name: Mapped[str] = mapped_column(String(160), nullable=False)
    role_title: Mapped[str] = mapped_column(String(120), nullable=False)
    department: Mapped[str] = mapped_column(String(80), nullable=False)
    reports_to_email: Mapped[str | None] = mapped_column(String(255), nullable=True)
    authority_cap_inr: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default=text("0")
    )
    can_sign_external: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("0")
    )
    backup_email: Mapped[str | None] = mapped_column(String(255), nullable=True)
    default_tz: Mapped[str] = mapped_column(
        String(48),
        nullable=False,
        default="Asia/Kolkata",
        server_default=text("'Asia/Kolkata'"),
    )
    leave_windows_json: Mapped[str] = mapped_column(
        Text, nullable=False, default="[]", server_default=text("'[]'")
    )
    source_system: Mapped[str] = mapped_column(
        String(32), nullable=False, default="CSV", server_default=text("'CSV'")
    )
    updated_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class TenantCalendarModel(TenantSharedBase):
    """2. `mo2_tenant_calendars` — Regional company holidays and festival occasions."""

    __tablename__ = "mo2_tenant_calendars"
    __table_args__ = (
        UniqueConstraint(
            "tenant_id", "cal_date", "region_code", name="uq_mo2_cal_tenant_date_region"
        ),
        Index("idx_mo2_cal_tenant_date", "tenant_id", "cal_date"),
    )

    cal_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    cal_date: Mapped[date] = mapped_column(Date, nullable=False)
    region_code: Mapped[str] = mapped_column(
        String(32), nullable=False, default="ALL", server_default=text("'ALL'")
    )
    occasion_name: Mapped[str] = mapped_column(String(120), nullable=False)
    is_company_holiday: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("1")
    )
    enable_festival_wish: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("0")
    )


class TenantConnectorConfigModel(TenantSharedBase):
    """3. `mo2_tenant_connector_configs` — `TenantVault`-encrypted connector credentials."""

    __tablename__ = "mo2_tenant_connector_configs"
    __table_args__ = (
        UniqueConstraint("tenant_id", "provider_key", name="uq_mo2_conn_cfg_tenant_provider"),
    )

    config_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    provider_key: Mapped[str] = mapped_column(String(32), nullable=False)
    category: Mapped[str] = mapped_column(String(24), nullable=False)
    base_url: Mapped[str | None] = mapped_column(String(512), nullable=True)
    auth_mode: Mapped[str] = mapped_column(String(24), nullable=False)
    client_id_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    client_secret_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    webhook_secret_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    allow_shared_system1: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("1")
    )
    sovereignty_mode: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="PLATFORM_MANAGED",
        server_default=text("'PLATFORM_MANAGED'"),
    )
    sync_policy_json: Mapped[str] = mapped_column(
        Text, nullable=False, default="{}", server_default=text("'{}'")
    )
    is_enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("1")
    )


class TenantKnowledgeChunkModel(TenantSharedBase):
    """4. `mo2_tenant_knowledge_chunks` — `TenantKnowledgeDEK`-encrypted K1 wiki/SOP chunks."""

    __tablename__ = "mo2_tenant_knowledge_chunks"
    __table_args__ = (
        Index("idx_mo2_k1_tenant_provider", "tenant_id", "provider_key"),
        Index("idx_mo2_k1_tenant_doc_hmac", "tenant_id", "external_doc_id_hmac"),
    )

    chunk_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    provider_key: Mapped[str] = mapped_column(String(32), nullable=False)
    external_doc_id_hmac: Mapped[str] = mapped_column(CHAR(64), nullable=False)
    allowed_depts_json: Mapped[str] = mapped_column(
        Text, nullable=False, default='["*"]', server_default=text('\'["*"]\'')
    )
    allowed_roles_json: Mapped[str] = mapped_column(
        Text, nullable=False, default='["*"]', server_default=text('\'["*"]\'')
    )
    is_archived_or_draft: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("0")
    )
    doc_title_enc: Mapped[str] = mapped_column(Text, nullable=False)
    doc_url_enc: Mapped[str] = mapped_column(Text, nullable=False)
    chunk_text_enc: Mapped[str] = mapped_column(Text, nullable=False)
    embedding_enc: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    doc_updated_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    synced_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class TenantUserTelemetryModel(TenantSharedBase):
    """5. `mo2_tenant_user_telemetry` — Zero-plaintext operational health & cost counters."""

    __tablename__ = "mo2_tenant_user_telemetry"

    tenant_id: Mapped[str] = mapped_column(String(64), primary_key=True, index=True)
    user_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    oauth_status: Mapped[str] = mapped_column(
        String(24), nullable=False, default="UNLINKED", server_default=text("'UNLINKED'")
    )
    wa_coex_status: Mapped[str] = mapped_column(
        String(24), nullable=False, default="UNLINKED", server_default=text("'UNLINKED'")
    )
    connector_health_json: Mapped[str] = mapped_column(
        Text, nullable=False, default="{}", server_default=text("'{}'")
    )
    bootstrap_state: Mapped[str] = mapped_column(
        String(24), nullable=False, default="PENDING", server_default=text("'PENDING'")
    )
    last_poll_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    triaged_7d_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    action_queue_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    overdue_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    llm_cost_7d_usd: Mapped[float] = mapped_column(
        Float, nullable=False, default=0.0, server_default=text("0.0")
    )
    median_dq1: Mapped[float | None] = mapped_column(Float, nullable=True)
    dpdp_consent_mode: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="ALL_PARTY_CONSENT",
        server_default=text("'ALL_PARTY_CONSENT'"),
    )


class TenantEscrowAuditModel(TenantSharedBase):
    """6. `mo2_tenant_escrow_audit` — Chained Mode B break-glass handover audit ledger."""

    __tablename__ = "mo2_tenant_escrow_audit"
    __table_args__ = (
        Index("idx_mo2_escrow_audit_tenant_target", "tenant_id", "target_user_id"),
    )

    record_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    privacy_mode: Mapped[str] = mapped_column(String(40), nullable=False)
    escrow_pub_key_pem: Mapped[str | None] = mapped_column(Text, nullable=True)
    admin_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    target_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    handover_reason: Mapped[str | None] = mapped_column(String(64), nullable=True)
    ticket_reference: Mapped[str | None] = mapped_column(String(80), nullable=True)
    lease_expires_utc: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    employee_notified_utc: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    audit_chain_sha256: Mapped[str] = mapped_column(CHAR(64), nullable=False)
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


EXPECTED_TENANT_SHARED_TABLES: Final[frozenset[str]] = frozenset(
    {
        "mo2_tenant_org_directory",
        "mo2_tenant_calendars",
        "mo2_tenant_connector_configs",
        "mo2_tenant_knowledge_chunks",
        "mo2_tenant_user_telemetry",
        "mo2_tenant_escrow_audit",
    }
)

__all__ = [
    "TenantSharedBase",
    "TenantOrgDirectoryModel",
    "TenantCalendarModel",
    "TenantConnectorConfigModel",
    "TenantKnowledgeChunkModel",
    "TenantUserTelemetryModel",
    "TenantEscrowAuditModel",
    "EXPECTED_TENANT_SHARED_TABLES",
]
