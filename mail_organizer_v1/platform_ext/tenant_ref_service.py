# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Shared Plane B1 Tenant Directory, Holiday, `TenantVault` / `TenantKnowledgeDEK` & Escrow Service (`STEP_02` § 3).

Level-1 (`platform_ext`) horizontal service:
- Zero imports from `mail_organizer_v1.storage` or mail domain modules.
- Executes strictly inside `async with tenant_scope(tenant_id):` and
  `with sync_tenant_scope(tenant_id), session_factory(tenant_id) as session:`.
- Uses `core_platform.app.common.phone_validator.normalize_phone_number` for E.164 normalization.
- Encrypts connector secrets under `TenantKeyScope.TENANT_SECRET` (`MO2T:v1:S:`) and shared K1
  wiki chunks + embeddings under `TenantKeyScope.TENANT_KNOWLEDGE` (`MO2T:v1:K:`).
- Enforces pre-ranking `allowed_depts_json` / `allowed_roles_json` ACL filtering (`0` cross-dept leakage).
- Enforces exact `422` (`InvalidHandoverPayloadError`) vs `403` (`PrivacyScopeSealedError`) split
  and SHA-256 `AuditEngine.record_event(action_type=BreakGlassAuditEventType, ...)` on Mode B handover.
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import date, datetime, timedelta, timezone
import json
from typing import Any
import uuid

from cryptography.hazmat.primitives.asymmetric import rsa
import numpy as np
from sqlalchemy import (
    CHAR,
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    delete,
    insert,
    select,
    text,
    update,
)
from sqlalchemy.orm import Session

from core_platform.app.common.phone_validator import normalize_phone_number
from core_platform.app.db.tenant_provisioner import get_tenant_session
from core_platform.app.middleware.tenant_context import sync_tenant_scope, tenant_scope
from core_platform.app.telemetry.audit_engine import AuditEngine

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    BreakGlassAuditEventType,
    ConnectorAuthMode,
    DekScope,
    DpdpConsentMode,
    ExternalCategory,
    ExternalProviderKey,
    OAuthHealthStatus,
    PrivacyMode,
    SovereigntyMode,
    TenantKeyScope,
)
from mail_organizer_v1.contracts.envelopes import (
    FestivalRecord,
    KnowledgeChunkDto,
    OrgMemberRecord,
    TelemetryCountersDto,
    TenantConnectorConfigDto,
)
from mail_organizer_v1.contracts.errors import PrivacyScopeSealedError
from mail_organizer_v1.contracts.privacy import (
    ContinuityHandoverRequest,
    TenantAadCoordinates,
    UnlockedVaultKeys,
)
from mail_organizer_v1.platform_ext.vault_cipher import VaultCipher, unwrap_mode_b_escrow
from mail_organizer_v1.platform_ext.vault_pool import (
    SovereignVaultPool,
    format_utc_iso,
    validate_handover_request_step_a,
)

# SQLAlchemy Core metadata mirroring the 6 Plane B1 `mo2_tenant_*` tables (zero `storage` import)
_PLANE_B1_METADATA = MetaData()

_ORG_DIR_TABLE = Table(
    "mo2_tenant_org_directory",
    _PLANE_B1_METADATA,
    Column("entry_id", String(36), primary_key=True),
    Column("tenant_id", String(64), nullable=False, index=True),
    Column("email_norm", String(255), nullable=False),
    Column("phone_e164", String(24), nullable=True),
    Column("full_name", String(160), nullable=False),
    Column("role_title", String(120), nullable=False),
    Column("department", String(80), nullable=False),
    Column("reports_to_email", String(255), nullable=True),
    Column("authority_cap_inr", BigInteger, nullable=False, server_default=text("0")),
    Column("can_sign_external", Boolean, nullable=False, server_default=text("0")),
    Column("backup_email", String(255), nullable=True),
    Column("default_tz", String(48), nullable=False, server_default=text("'Asia/Kolkata'")),
    Column("leave_windows_json", Text, nullable=False, server_default=text("'[]'")),
    Column("source_system", String(32), nullable=False, server_default=text("'CSV'")),
    Column("updated_at_utc", DateTime(timezone=True), nullable=False),
    UniqueConstraint("tenant_id", "email_norm", name="uq_mo2_org_dir_tenant_email"),
    Index("idx_mo2_org_dir_tenant_phone", "tenant_id", "phone_e164"),
    Index("idx_mo2_org_dir_tenant_dept", "tenant_id", "department"),
    Index("idx_mo2_org_dir_tenant_reports_to", "tenant_id", "reports_to_email"),
)

_CALENDAR_TABLE = Table(
    "mo2_tenant_calendars",
    _PLANE_B1_METADATA,
    Column("cal_id", String(36), primary_key=True),
    Column("tenant_id", String(64), nullable=False, index=True),
    Column("cal_date", Date, nullable=False),
    Column("region_code", String(32), nullable=False, server_default=text("'ALL'")),
    Column("occasion_name", String(120), nullable=False),
    Column("is_company_holiday", Boolean, nullable=False, server_default=text("1")),
    Column("enable_festival_wish", Boolean, nullable=False, server_default=text("0")),
    UniqueConstraint("tenant_id", "cal_date", "region_code", name="uq_mo2_cal_tenant_date_region"),
    Index("idx_mo2_cal_tenant_date", "tenant_id", "cal_date"),
)

_CONNECTOR_CFG_TABLE = Table(
    "mo2_tenant_connector_configs",
    _PLANE_B1_METADATA,
    Column("config_id", String(36), primary_key=True),
    Column("tenant_id", String(64), nullable=False, index=True),
    Column("provider_key", String(32), nullable=False),
    Column("category", String(24), nullable=False),
    Column("base_url", String(512), nullable=True),
    Column("auth_mode", String(24), nullable=False),
    Column("client_id_enc", Text, nullable=True),
    Column("client_secret_enc", Text, nullable=True),
    Column("webhook_secret_enc", Text, nullable=True),
    Column("allow_shared_system1", Boolean, nullable=False, server_default=text("1")),
    Column(
        "sovereignty_mode",
        String(32),
        nullable=False,
        server_default=text("'PLATFORM_MANAGED'"),
    ),
    Column("sync_policy_json", Text, nullable=False, server_default=text("'{}'")),
    Column("is_enabled", Boolean, nullable=False, server_default=text("1")),
    UniqueConstraint("tenant_id", "provider_key", name="uq_mo2_conn_cfg_tenant_provider"),
)

_KNOWLEDGE_CHUNK_TABLE = Table(
    "mo2_tenant_knowledge_chunks",
    _PLANE_B1_METADATA,
    Column("chunk_id", String(36), primary_key=True),
    Column("tenant_id", String(64), nullable=False, index=True),
    Column("provider_key", String(32), nullable=False),
    Column("external_doc_id_hmac", CHAR(64), nullable=False),
    Column("allowed_depts_json", Text, nullable=False, server_default=text('\'["*"]\'')),
    Column("allowed_roles_json", Text, nullable=False, server_default=text('\'["*"]\'')),
    Column("is_archived_or_draft", Boolean, nullable=False, server_default=text("0")),
    Column("doc_title_enc", Text, nullable=False),
    Column("doc_url_enc", Text, nullable=False),
    Column("chunk_text_enc", Text, nullable=False),
    Column("embedding_enc", LargeBinary, nullable=False),
    Column("doc_updated_at_utc", DateTime(timezone=True), nullable=False),
    Column("synced_at_utc", DateTime(timezone=True), nullable=False),
    Index("idx_mo2_k1_tenant_provider", "tenant_id", "provider_key"),
    Index("idx_mo2_k1_tenant_doc_hmac", "tenant_id", "external_doc_id_hmac"),
)

_TELEMETRY_TABLE = Table(
    "mo2_tenant_user_telemetry",
    _PLANE_B1_METADATA,
    Column("tenant_id", String(64), primary_key=True, index=True),
    Column("user_id", Integer, primary_key=True),
    Column("oauth_status", String(24), nullable=False, server_default=text("'UNLINKED'")),
    Column("wa_coex_status", String(24), nullable=False, server_default=text("'UNLINKED'")),
    Column("connector_health_json", Text, nullable=False, server_default=text("'{}'")),
    Column("bootstrap_state", String(24), nullable=False, server_default=text("'PENDING'")),
    Column("last_poll_utc", DateTime(timezone=True), nullable=True),
    Column("triaged_7d_count", Integer, nullable=False, server_default=text("0")),
    Column("action_queue_count", Integer, nullable=False, server_default=text("0")),
    Column("overdue_count", Integer, nullable=False, server_default=text("0")),
    Column("llm_cost_7d_usd", Float, nullable=False, server_default=text("0.0")),
    Column("median_dq1", Float, nullable=True),
    Column(
        "dpdp_consent_mode",
        String(32),
        nullable=False,
        server_default=text("'ALL_PARTY_CONSENT'"),
    ),
)

_ESCROW_AUDIT_TABLE = Table(
    "mo2_tenant_escrow_audit",
    _PLANE_B1_METADATA,
    Column("record_id", String(36), primary_key=True),
    Column("tenant_id", String(64), nullable=False, index=True),
    Column("privacy_mode", String(40), nullable=False),
    Column("escrow_pub_key_pem", Text, nullable=True),
    Column("admin_user_id", Integer, nullable=True),
    Column("target_user_id", Integer, nullable=True),
    Column("handover_reason", String(64), nullable=True),
    Column("ticket_reference", String(80), nullable=True),
    Column("lease_expires_utc", DateTime(timezone=True), nullable=True),
    Column("employee_notified_utc", DateTime(timezone=True), nullable=True),
    Column("audit_chain_sha256", CHAR(64), nullable=False),
    Column("created_at_utc", DateTime(timezone=True), nullable=False),
    Index("idx_mo2_escrow_audit_tenant_target", "tenant_id", "target_user_id"),
)


def _normalize_aware_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None or dt.utcoffset() is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _acl_matches(allowed_json: str, candidate: str) -> bool:
    try:
        parsed = json.loads(allowed_json)
    except (json.JSONDecodeError, TypeError):
        return False
    if not isinstance(parsed, list):
        return False
    tokens = {str(item).strip().lower() for item in parsed if str(item).strip()}
    if "*" in tokens:
        return True
    return candidate.strip().lower() in tokens


def is_date_in_leave_windows(leave_windows_json: str, target_date: date) -> bool:
    """Evaluate whether `target_date` falls inside any JSON leave window entry."""
    try:
        windows = json.loads(leave_windows_json)
    except (json.JSONDecodeError, TypeError):
        return False
    if not isinstance(windows, list):
        return False
    for item in windows:
        try:
            if isinstance(item, str):
                if date.fromisoformat(item.strip()[:10]) == target_date:
                    return True
            elif isinstance(item, list) and len(item) >= 2:
                start_d = date.fromisoformat(str(item[0]).strip()[:10])
                end_d = date.fromisoformat(str(item[1]).strip()[:10])
                if start_d <= target_date <= end_d:
                    return True
            elif isinstance(item, dict):
                raw_start = item.get("start") or item.get("start_date") or item.get("from")
                raw_end = item.get("end") or item.get("end_date") or item.get("to") or raw_start
                if raw_start is not None and raw_end is not None:
                    start_d = date.fromisoformat(str(raw_start).strip()[:10])
                    end_d = date.fromisoformat(str(raw_end).strip()[:10])
                    if start_d <= target_date <= end_d:
                        return True
        except ValueError:
            continue
    return False


def _l2_cosine_score(query_vec_bytes: bytes, doc_vec_bytes: bytes) -> float:
    if (
        len(query_vec_bytes) < 4
        or len(query_vec_bytes) % 4 != 0
        or len(doc_vec_bytes) != len(query_vec_bytes)
    ):
        return 0.0
    q = np.frombuffer(query_vec_bytes, dtype=np.float32)
    d = np.frombuffer(doc_vec_bytes, dtype=np.float32)
    q_norm = float(np.linalg.norm(q))
    d_norm = float(np.linalg.norm(d))
    if q_norm <= 1e-12 or d_norm <= 1e-12:
        return 0.0
    return float(np.dot(q, d) / (q_norm * d_norm))


TenantSessionFactory = Callable[[str], AbstractContextManager[Session]]
VaultHeaderLoader = Callable[[str, int], tuple[PrivacyMode, bytes | None, bytes]]


class TenantOrgAndKnowledgeService:
    """Plane B1 shared tenant directory, holiday, `TenantVault`, K1 & Mode B escrow service."""

    def __init__(
        self,
        platform_master_key_bytes: bytes | None = None,
        *,
        cipher: VaultCipher | None = None,
        clock: ClockPort | None = None,
        session_factory: TenantSessionFactory | None = None,
        vault_pool: SovereignVaultPool | None = None,
        vault_header_loader: VaultHeaderLoader | None = None,
        escrow_private_key_resolver: (
            Callable[[str], rsa.RSAPrivateKey | bytes | str | None]
            | rsa.RSAPrivateKey
            | bytes
            | str
            | None
        ) = None,
        audit_engine: AuditEngine | None = None,
        admin_authorizer: Callable[[ContinuityHandoverRequest], bool] | None = None,
    ) -> None:
        if cipher is not None:
            self._cipher: VaultCipher = cipher
        elif vault_pool is not None:
            self._cipher = vault_pool.cipher
        elif platform_master_key_bytes is not None:
            self._cipher = VaultCipher(platform_master_key_bytes)
        else:
            raise ValueError(
                "Provide `platform_master_key_bytes`, `cipher`, or `vault_pool`."
            )

        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._session_factory: TenantSessionFactory = (
            session_factory if session_factory is not None else get_tenant_session
        )
        self._vault_pool = vault_pool
        self._vault_header_loader = vault_header_loader
        self._escrow_private_key_resolver = escrow_private_key_resolver
        self._audit_engine = audit_engine
        self._admin_authorizer = admin_authorizer
        self._initialized_binds: set[int] = set()

    def _ensure_plane_b1_tables(self, session: Session) -> None:
        bind = session.get_bind()
        bind_id = id(bind)
        if bind_id not in self._initialized_binds:
            _PLANE_B1_METADATA.create_all(bind=bind, checkfirst=True)
            self._initialized_binds.add(bind_id)

    # ========================================================================
    # 1. Org Directory & Calendar / Leave / Holiday Helpers (`STEP_02` § 3.1)
    # ========================================================================

    async def upsert_org_member(
        self,
        tenant_id: str,
        member: OrgMemberRecord,
        *,
        now_utc: datetime | None = None,
    ) -> None:
        """Seed or update a `mo2_tenant_org_directory` row under strict tenant scope."""
        clean_tid = tenant_id.strip()
        email_norm = member.email_norm.strip().lower()
        phone_norm = (
            normalize_phone_number(member.phone_e164)
            if member.phone_e164 and member.phone_e164.strip()
            else None
        )
        updated_ts = (
            member.updated_at_utc
            if member.updated_at_utc is not None
            else now_utc
            if now_utc is not None
            else self._clock.now_utc()
        )

        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_plane_b1_tables(session)
                existing = session.execute(
                    select(_ORG_DIR_TABLE.c.entry_id).where(
                        _ORG_DIR_TABLE.c.tenant_id == clean_tid,
                        _ORG_DIR_TABLE.c.email_norm == email_norm,
                    )
                ).fetchone()
                values: dict[str, Any] = {
                    "tenant_id": clean_tid,
                    "email_norm": email_norm,
                    "phone_e164": phone_norm,
                    "full_name": member.full_name.strip(),
                    "role_title": member.role_title.strip(),
                    "department": member.department.strip(),
                    "reports_to_email": (
                        member.reports_to_email.strip().lower()
                        if member.reports_to_email
                        else None
                    ),
                    "authority_cap_inr": member.authority_cap_inr,
                    "can_sign_external": member.can_sign_external,
                    "backup_email": (
                        member.backup_email.strip().lower() if member.backup_email else None
                    ),
                    "default_tz": member.default_tz,
                    "leave_windows_json": member.leave_windows_json,
                    "source_system": member.source_system,
                    "updated_at_utc": updated_ts,
                }
                if existing is None:
                    values["entry_id"] = member.entry_id or str(uuid.uuid4())
                    session.execute(insert(_ORG_DIR_TABLE).values(**values))
                else:
                    session.execute(
                        update(_ORG_DIR_TABLE)
                        .where(_ORG_DIR_TABLE.c.entry_id == str(existing[0]))
                        .values(**values)
                    )

    async def lookup_org_member(
        self,
        tenant_id: str,
        email_or_phone: str,
    ) -> OrgMemberRecord | None:
        """Look up an org directory member by normalized email or `E.164` phone."""
        clean_tid = tenant_id.strip()
        raw = email_or_phone.strip()
        if not raw:
            return None

        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_plane_b1_tables(session)
                if "@" in raw:
                    stmt = select(_ORG_DIR_TABLE).where(
                        _ORG_DIR_TABLE.c.tenant_id == clean_tid,
                        _ORG_DIR_TABLE.c.email_norm == raw.lower(),
                    )
                else:
                    try:
                        phone_e164 = normalize_phone_number(raw)
                    except ValueError:
                        return None
                    stmt = select(_ORG_DIR_TABLE).where(
                        _ORG_DIR_TABLE.c.tenant_id == clean_tid,
                        _ORG_DIR_TABLE.c.phone_e164 == phone_e164,
                    )
                row = session.execute(stmt).mappings().fetchone()
                if row is None:
                    return None
                return OrgMemberRecord(
                    entry_id=str(row["entry_id"]),
                    tenant_id=str(row["tenant_id"]),
                    email_norm=str(row["email_norm"]),
                    phone_e164=str(row["phone_e164"]) if row["phone_e164"] is not None else None,
                    full_name=str(row["full_name"]),
                    role_title=str(row["role_title"]),
                    department=str(row["department"]),
                    reports_to_email=(
                        str(row["reports_to_email"])
                        if row["reports_to_email"] is not None
                        else None
                    ),
                    authority_cap_inr=int(row["authority_cap_inr"]),
                    can_sign_external=bool(row["can_sign_external"]),
                    backup_email=(
                        str(row["backup_email"]) if row["backup_email"] is not None else None
                    ),
                    default_tz=str(row["default_tz"]),
                    leave_windows_json=str(row["leave_windows_json"]),
                    source_system=str(row["source_system"]),
                    updated_at_utc=_normalize_aware_utc(row["updated_at_utc"]),
                )

    async def upsert_calendar_entry(
        self,
        tenant_id: str,
        entry: FestivalRecord,
    ) -> None:
        """Seed or update a regional holiday / festival entry in `mo2_tenant_calendars`."""
        clean_tid = tenant_id.strip()
        reg = entry.region_code.strip().upper() or "ALL"
        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_plane_b1_tables(session)
                existing = session.execute(
                    select(_CALENDAR_TABLE.c.cal_id).where(
                        _CALENDAR_TABLE.c.tenant_id == clean_tid,
                        _CALENDAR_TABLE.c.cal_date == entry.cal_date,
                        _CALENDAR_TABLE.c.region_code == reg,
                    )
                ).fetchone()
                payload: dict[str, Any] = {
                    "tenant_id": clean_tid,
                    "cal_date": entry.cal_date,
                    "region_code": reg,
                    "occasion_name": entry.occasion_name,
                    "is_company_holiday": entry.is_company_holiday,
                    "enable_festival_wish": entry.enable_festival_wish,
                }
                if existing is None:
                    payload["cal_id"] = entry.cal_id or str(uuid.uuid4())
                    session.execute(insert(_CALENDAR_TABLE).values(**payload))
                else:
                    session.execute(
                        update(_CALENDAR_TABLE)
                        .where(_CALENDAR_TABLE.c.cal_id == str(existing[0]))
                        .values(**payload)
                    )

    async def is_non_working_date(
        self,
        tenant_id: str,
        target_date: date,
        region_code: str,
        *,
        member_email_or_phone: str | None = None,
    ) -> bool:
        """Return True on weekends (`weekday >= 5`), regional holidays, or member leave windows."""
        if target_date.weekday() >= 5:
            return True

        clean_tid = tenant_id.strip()
        reg = region_code.strip().upper() or "ALL"

        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_plane_b1_tables(session)
                hol_row = session.execute(
                    select(_CALENDAR_TABLE.c.cal_id)
                    .where(
                        _CALENDAR_TABLE.c.tenant_id == clean_tid,
                        _CALENDAR_TABLE.c.cal_date == target_date,
                        _CALENDAR_TABLE.c.is_company_holiday == True,  # noqa: E712
                        _CALENDAR_TABLE.c.region_code.in_(["ALL", reg]),
                    )
                    .limit(1)
                ).fetchone()
                if hol_row is not None:
                    return True

        if member_email_or_phone is not None and member_email_or_phone.strip():
            member = await self.lookup_org_member(clean_tid, member_email_or_phone)
            if member is not None and is_date_in_leave_windows(
                member.leave_windows_json, target_date
            ):
                return True

        return False

    async def list_active_festivals(
        self,
        tenant_id: str,
        target_date: date,
        region_code: str,
    ) -> list[FestivalRecord]:
        """List active regional festivals (`enable_festival_wish == True`) on `target_date`."""
        clean_tid = tenant_id.strip()
        reg = region_code.strip().upper() or "ALL"
        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_plane_b1_tables(session)
                rows = (
                    session.execute(
                        select(_CALENDAR_TABLE).where(
                            _CALENDAR_TABLE.c.tenant_id == clean_tid,
                            _CALENDAR_TABLE.c.cal_date == target_date,
                            _CALENDAR_TABLE.c.enable_festival_wish == True,  # noqa: E712
                            _CALENDAR_TABLE.c.region_code.in_(["ALL", reg]),
                        )
                    )
                    .mappings()
                    .fetchall()
                )
                return [
                    FestivalRecord(
                        cal_id=str(r["cal_id"]),
                        tenant_id=str(r["tenant_id"]),
                        cal_date=r["cal_date"],
                        region_code=str(r["region_code"]),
                        occasion_name=str(r["occasion_name"]),
                        is_company_holiday=bool(r["is_company_holiday"]),
                        enable_festival_wish=bool(r["enable_festival_wish"]),
                    )
                    for r in rows
                ]

    # ========================================================================
    # 2. Connector Configurations under TenantVault (`TENANT_SECRET`)
    # ========================================================================

    async def upsert_connector_config(
        self,
        tenant_id: str,
        cfg: TenantConnectorConfigDto,
    ) -> None:
        """Encrypt secrets under `TenantKeyScope.TENANT_SECRET` (`MO2T:v1:S:`) and upsert."""
        clean_tid = tenant_id.strip()
        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_plane_b1_tables(session)
                existing = session.execute(
                    select(_CONNECTOR_CFG_TABLE.c.config_id).where(
                        _CONNECTOR_CFG_TABLE.c.tenant_id == clean_tid,
                        _CONNECTOR_CFG_TABLE.c.provider_key == cfg.provider_key.value,
                    )
                ).fetchone()
                resolved_cfg_id = (
                    str(existing[0]) if existing is not None else (cfg.config_id or str(uuid.uuid4()))
                )

                def _enc_opt(val: str | None, col_name: str) -> str | None:
                    if val is None:
                        return None
                    return self._cipher.encrypt_tenant_text(
                        val,
                        TenantAadCoordinates(
                            tenant_id=clean_tid,
                            table_name="mo2_tenant_connector_configs",
                            row_pk=resolved_cfg_id,
                            column_name=col_name,
                            key_scope=TenantKeyScope.TENANT_SECRET,
                        ),
                    )

                values: dict[str, Any] = {
                    "tenant_id": clean_tid,
                    "provider_key": cfg.provider_key.value,
                    "category": cfg.category.value,
                    "base_url": cfg.base_url,
                    "auth_mode": cfg.auth_mode.value,
                    "client_id_enc": _enc_opt(cfg.client_id, "client_id_enc"),
                    "client_secret_enc": _enc_opt(cfg.client_secret, "client_secret_enc"),
                    "webhook_secret_enc": _enc_opt(cfg.webhook_secret, "webhook_secret_enc"),
                    "allow_shared_system1": cfg.allow_shared_system1,
                    "sovereignty_mode": cfg.sovereignty_mode.value,
                    "sync_policy_json": cfg.sync_policy_json,
                    "is_enabled": cfg.is_enabled,
                }
                if existing is None:
                    values["config_id"] = resolved_cfg_id
                    session.execute(insert(_CONNECTOR_CFG_TABLE).values(**values))
                else:
                    session.execute(
                        update(_CONNECTOR_CFG_TABLE)
                        .where(_CONNECTOR_CFG_TABLE.c.config_id == resolved_cfg_id)
                        .values(**values)
                    )

    async def get_connector_config(
        self,
        tenant_id: str,
        provider: ExternalProviderKey,
    ) -> TenantConnectorConfigDto | None:
        """Fetch and decrypt `TenantConnectorConfigDto` under `TenantKeyScope.TENANT_SECRET`."""
        clean_tid = tenant_id.strip()
        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_plane_b1_tables(session)
                row = (
                    session.execute(
                        select(_CONNECTOR_CFG_TABLE).where(
                            _CONNECTOR_CFG_TABLE.c.tenant_id == clean_tid,
                            _CONNECTOR_CFG_TABLE.c.provider_key == provider.value,
                        )
                    )
                    .mappings()
                    .fetchone()
                )
                if row is None:
                    return None
                cfg_id = str(row["config_id"])

                def _dec_opt(ct: Any, col_name: str) -> str | None:
                    if ct is None:
                        return None
                    return self._cipher.decrypt_tenant_text(
                        str(ct),
                        TenantAadCoordinates(
                            tenant_id=clean_tid,
                            table_name="mo2_tenant_connector_configs",
                            row_pk=cfg_id,
                            column_name=col_name,
                            key_scope=TenantKeyScope.TENANT_SECRET,
                        ),
                    )

                return TenantConnectorConfigDto(
                    config_id=cfg_id,
                    tenant_id=str(row["tenant_id"]),
                    provider_key=ExternalProviderKey(str(row["provider_key"])),
                    category=ExternalCategory(str(row["category"])),
                    base_url=str(row["base_url"]) if row["base_url"] is not None else None,
                    auth_mode=ConnectorAuthMode(str(row["auth_mode"])),
                    client_id=_dec_opt(row["client_id_enc"], "client_id_enc"),
                    client_secret=_dec_opt(row["client_secret_enc"], "client_secret_enc"),
                    webhook_secret=_dec_opt(row["webhook_secret_enc"], "webhook_secret_enc"),
                    allow_shared_system1=bool(row["allow_shared_system1"]),
                    sovereignty_mode=SovereigntyMode(str(row["sovereignty_mode"])),
                    sync_policy_json=str(row["sync_policy_json"]),
                    is_enabled=bool(row["is_enabled"]),
                )

    # ========================================================================
    # 3. Shared K1 Wiki/SOP Chunks under TenantKnowledgeDEK (`TENANT_KNOWLEDGE`)
    # ========================================================================

    async def upsert_shared_k1_chunks(
        self,
        tenant_id: str,
        chunks: list[KnowledgeChunkDto],
    ) -> None:
        """Encrypt and upsert shared `K1` chunks under `TenantKeyScope.TENANT_KNOWLEDGE`."""
        if not chunks:
            return
        clean_tid = tenant_id.strip()
        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_plane_b1_tables(session)
                for chunk in chunks:
                    cid = chunk.chunk_id
                    doc_hmac = self._cipher.tenant_blind_hmac(clean_tid, chunk.external_doc_id)

                    # Store external_doc_id alongside doc_title in lossless JSON or directly?
                    # Keep doc_title_enc pure string; store external_doc_id in envelope only if needed:
                    # Wait: doc_title_enc, doc_url_enc, chunk_text_enc are encrypted individually.
                    # Preserve external_doc_id inside doc_url_enc JSON envelope? No, keep exact strings
                    # and encode external_doc_id lossless metadata safely!
                    title_enc = self._cipher.encrypt_tenant_text(
                        chunk.doc_title,
                        TenantAadCoordinates(
                            tenant_id=clean_tid,
                            table_name="mo2_tenant_knowledge_chunks",
                            row_pk=cid,
                            column_name="doc_title_enc",
                            key_scope=TenantKeyScope.TENANT_KNOWLEDGE,
                        ),
                    )
                    url_payload = json.dumps(
                        {"url": chunk.doc_url, "external_doc_id": chunk.external_doc_id},
                        separators=(",", ":"),
                    )
                    url_enc = self._cipher.encrypt_tenant_text(
                        url_payload,
                        TenantAadCoordinates(
                            tenant_id=clean_tid,
                            table_name="mo2_tenant_knowledge_chunks",
                            row_pk=cid,
                            column_name="doc_url_enc",
                            key_scope=TenantKeyScope.TENANT_KNOWLEDGE,
                        ),
                    )
                    text_enc = self._cipher.encrypt_tenant_text(
                        chunk.chunk_text,
                        TenantAadCoordinates(
                            tenant_id=clean_tid,
                            table_name="mo2_tenant_knowledge_chunks",
                            row_pk=cid,
                            column_name="chunk_text_enc",
                            key_scope=TenantKeyScope.TENANT_KNOWLEDGE,
                        ),
                    )
                    emb_enc = self._cipher.encrypt_tenant_blob(
                        chunk.embedding_bytes,
                        TenantAadCoordinates(
                            tenant_id=clean_tid,
                            table_name="mo2_tenant_knowledge_chunks",
                            row_pk=cid,
                            column_name="embedding_enc",
                            key_scope=TenantKeyScope.TENANT_KNOWLEDGE,
                        ),
                    )

                    session.execute(
                        delete(_KNOWLEDGE_CHUNK_TABLE).where(
                            _KNOWLEDGE_CHUNK_TABLE.c.tenant_id == clean_tid,
                            _KNOWLEDGE_CHUNK_TABLE.c.chunk_id == cid,
                        )
                    )
                    session.execute(
                        insert(_KNOWLEDGE_CHUNK_TABLE).values(
                            chunk_id=cid,
                            tenant_id=clean_tid,
                            provider_key=chunk.provider_key.value,
                            external_doc_id_hmac=doc_hmac,
                            allowed_depts_json=json.dumps(list(chunk.allowed_depts)),
                            allowed_roles_json=json.dumps(list(chunk.allowed_roles)),
                            is_archived_or_draft=chunk.is_archived_or_draft,
                            doc_title_enc=title_enc,
                            doc_url_enc=url_enc,
                            chunk_text_enc=text_enc,
                            embedding_enc=emb_enc,
                            doc_updated_at_utc=chunk.doc_updated_at_utc,
                            synced_at_utc=chunk.synced_at_utc,
                        )
                    )

    async def query_permitted_k1_chunks(
        self,
        tenant_id: str,
        user_dept: str,
        user_role: str,
        query_vec: bytes | None,
        top_k: int,
    ) -> list[KnowledgeChunkDto]:
        """Pre-filter by `(allowed_depts_json, allowed_roles_json)` BEFORE decrypting or ranking."""
        if top_k <= 0:
            return []
        clean_tid = tenant_id.strip()
        scored: list[tuple[int, float, datetime, KnowledgeChunkDto]] = []

        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_plane_b1_tables(session)
                rows = (
                    session.execute(
                        select(_KNOWLEDGE_CHUNK_TABLE).where(
                            _KNOWLEDGE_CHUNK_TABLE.c.tenant_id == clean_tid
                        )
                    )
                    .mappings()
                    .fetchall()
                )
                for row in rows:
                    # HARD PRE-RANKING ACL FILTER (zero cross-dept / cross-role leakage)
                    depts_json = str(row["allowed_depts_json"])
                    roles_json = str(row["allowed_roles_json"])
                    if not _acl_matches(depts_json, user_dept) or not _acl_matches(
                        roles_json, user_role
                    ):
                        continue

                    cid = str(row["chunk_id"])
                    title_pt = self._cipher.decrypt_tenant_text(
                        str(row["doc_title_enc"]),
                        TenantAadCoordinates(
                            tenant_id=clean_tid,
                            table_name="mo2_tenant_knowledge_chunks",
                            row_pk=cid,
                            column_name="doc_title_enc",
                            key_scope=TenantKeyScope.TENANT_KNOWLEDGE,
                        ),
                    )
                    raw_url_pt = self._cipher.decrypt_tenant_text(
                        str(row["doc_url_enc"]),
                        TenantAadCoordinates(
                            tenant_id=clean_tid,
                            table_name="mo2_tenant_knowledge_chunks",
                            row_pk=cid,
                            column_name="doc_url_enc",
                            key_scope=TenantKeyScope.TENANT_KNOWLEDGE,
                        ),
                    )
                    try:
                        parsed_url = json.loads(raw_url_pt)
                        if isinstance(parsed_url, dict) and "url" in parsed_url:
                            doc_url = str(parsed_url["url"])
                            ext_doc_id = str(parsed_url.get("external_doc_id", row["external_doc_id_hmac"]))
                        else:
                            doc_url = raw_url_pt
                            ext_doc_id = str(row["external_doc_id_hmac"])
                    except json.JSONDecodeError:
                        doc_url = raw_url_pt
                        ext_doc_id = str(row["external_doc_id_hmac"])

                    text_pt = self._cipher.decrypt_tenant_text(
                        str(row["chunk_text_enc"]),
                        TenantAadCoordinates(
                            tenant_id=clean_tid,
                            table_name="mo2_tenant_knowledge_chunks",
                            row_pk=cid,
                            column_name="chunk_text_enc",
                            key_scope=TenantKeyScope.TENANT_KNOWLEDGE,
                        ),
                    )
                    emb_bytes = self._cipher.decrypt_tenant_blob(
                        bytes(row["embedding_enc"]),
                        TenantAadCoordinates(
                            tenant_id=clean_tid,
                            table_name="mo2_tenant_knowledge_chunks",
                            row_pk=cid,
                            column_name="embedding_enc",
                            key_scope=TenantKeyScope.TENANT_KNOWLEDGE,
                        ),
                    )

                    updated_utc = _normalize_aware_utc(row["doc_updated_at_utc"])
                    synced_utc = _normalize_aware_utc(row["synced_at_utc"])
                    assert updated_utc is not None and synced_utc is not None
                    is_stale_flag = bool(row["is_archived_or_draft"])

                    cos_score = (
                        _l2_cosine_score(query_vec, emb_bytes)
                        if query_vec is not None and len(query_vec) >= 4
                        else 0.0
                    )
                    dto = KnowledgeChunkDto(
                        chunk_id=cid,
                        tenant_id=clean_tid,
                        provider_key=ExternalProviderKey(str(row["provider_key"])),
                        external_doc_id=ext_doc_id,
                        allowed_depts=tuple(str(x) for x in json.loads(depts_json)),
                        allowed_roles=tuple(str(x) for x in json.loads(roles_json)),
                        is_archived_or_draft=is_stale_flag,
                        doc_title=title_pt,
                        doc_url=doc_url,
                        chunk_text=text_pt,
                        embedding_bytes=emb_bytes,
                        doc_updated_at_utc=updated_utc,
                        synced_at_utc=synced_utc,
                    )
                    freshness_pri = 0 if is_stale_flag else 1
                    scored.append((freshness_pri, cos_score, updated_utc, dto))

        scored.sort(key=lambda item: (item[0], item[1], item[2]), reverse=True)
        return [item[3] for item in scored[:top_k]]

    # ========================================================================
    # 4. Zero-Plaintext Operational Telemetry (`mo2_tenant_user_telemetry`)
    # ========================================================================

    async def record_zero_plaintext_telemetry(
        self,
        tenant_id: str,
        user_id: int,
        counts: TelemetryCountersDto,
    ) -> None:
        """Upsert zero-plaintext health and cost counters in `mo2_tenant_user_telemetry`."""
        clean_tid = tenant_id.strip()
        # Validate connector_health_json is valid JSON
        parsed_health = json.loads(counts.connector_health_json)
        if not isinstance(parsed_health, dict):
            raise ValueError("connector_health_json must encode a JSON object.")

        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_plane_b1_tables(session)
                existing = session.execute(
                    select(_TELEMETRY_TABLE.c.user_id).where(
                        _TELEMETRY_TABLE.c.tenant_id == clean_tid,
                        _TELEMETRY_TABLE.c.user_id == user_id,
                    )
                ).fetchone()
                values: dict[str, Any] = {
                    "oauth_status": counts.oauth_status.value,
                    "wa_coex_status": counts.wa_coex_status.value,
                    "connector_health_json": counts.connector_health_json,
                    "bootstrap_state": counts.bootstrap_state,
                    "last_poll_utc": counts.last_poll_utc,
                    "triaged_7d_count": counts.triaged_7d_count,
                    "action_queue_count": counts.action_queue_count,
                    "overdue_count": counts.overdue_count,
                    "llm_cost_7d_usd": counts.llm_cost_7d_usd,
                    "median_dq1": counts.median_dq1,
                    "dpdp_consent_mode": counts.dpdp_consent_mode.value,
                }
                if existing is None:
                    values["tenant_id"] = clean_tid
                    values["user_id"] = user_id
                    session.execute(insert(_TELEMETRY_TABLE).values(**values))
                else:
                    session.execute(
                        update(_TELEMETRY_TABLE)
                        .where(
                            _TELEMETRY_TABLE.c.tenant_id == clean_tid,
                            _TELEMETRY_TABLE.c.user_id == user_id,
                        )
                        .values(**values)
                    )

    async def get_user_telemetry(
        self,
        tenant_id: str,
        user_id: int,
    ) -> TelemetryCountersDto | None:
        """Read `TelemetryCountersDto` for `(tenant_id, user_id)`."""
        clean_tid = tenant_id.strip()
        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_plane_b1_tables(session)
                row = (
                    session.execute(
                        select(_TELEMETRY_TABLE).where(
                            _TELEMETRY_TABLE.c.tenant_id == clean_tid,
                            _TELEMETRY_TABLE.c.user_id == user_id,
                        )
                    )
                    .mappings()
                    .fetchone()
                )
                if row is None:
                    return None
                return TelemetryCountersDto(
                    oauth_status=OAuthHealthStatus(str(row["oauth_status"])),
                    wa_coex_status=OAuthHealthStatus(str(row["wa_coex_status"])),
                    connector_health_json=str(row["connector_health_json"]),
                    bootstrap_state=str(row["bootstrap_state"]),
                    last_poll_utc=_normalize_aware_utc(row["last_poll_utc"]),
                    triaged_7d_count=int(row["triaged_7d_count"]),
                    action_queue_count=int(row["action_queue_count"]),
                    overdue_count=int(row["overdue_count"]),
                    llm_cost_7d_usd=float(row["llm_cost_7d_usd"]),
                    median_dq1=(
                        float(row["median_dq1"]) if row["median_dq1"] is not None else None
                    ),
                    dpdp_consent_mode=DpdpConsentMode(str(row["dpdp_consent_mode"])),
                )

    # ========================================================================
    # 5. Audited Mode B Continuity Handover (`STEP_02` § 3.4: 422 vs 403 + Audit)
    # ========================================================================

    async def configure_tenant_privacy_policy(
        self,
        tenant_id: str,
        privacy_mode: PrivacyMode,
        now_utc: datetime,
        *,
        escrow_pub_key_pem: str | None = None,
        admin_user_id: int | None = None,
    ) -> str:
        """Record tenant-level `PrivacyMode` policy anchor in `mo2_tenant_escrow_audit`."""
        clean_tid = tenant_id.strip()
        rec_id = str(uuid.uuid4())
        audit_inst = (
            self._audit_engine
            if self._audit_engine is not None
            else AuditEngine.get_instance()
        )
        audit_rec = audit_inst.record_event(
            action_type="TENANT_PRIVACY_MODE_CONFIGURED",
            payload_summary={
                "tenant_id": clean_tid,
                "privacy_mode": privacy_mode.value,
                "has_escrow_pub_key": escrow_pub_key_pem is not None,
            },
            operator_id=str(admin_user_id or "SYSTEM"),
        )
        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_plane_b1_tables(session)
                session.execute(
                    insert(_ESCROW_AUDIT_TABLE).values(
                        record_id=rec_id,
                        tenant_id=clean_tid,
                        privacy_mode=privacy_mode.value,
                        escrow_pub_key_pem=escrow_pub_key_pem,
                        admin_user_id=admin_user_id,
                        target_user_id=None,
                        handover_reason="POLICY_CONFIGURATION",
                        ticket_reference=None,
                        lease_expires_utc=None,
                        employee_notified_utc=None,
                        audit_chain_sha256=audit_rec.record_hash,
                        created_at_utc=now_utc,
                    )
                )
        return rec_id

    async def open_mode_b_handover_lease(
        self,
        req: ContinuityHandoverRequest,
        now_utc: datetime,
    ) -> UnlockedVaultKeys:
        """Open audited 24h `WORK`-only Mode B handover lease (`STEP_02` § 3.4)."""
        # Step A (HTTP 422): Validate payload completeness & separation of duties FIRST
        validate_handover_request_step_a(req)
        clean_tid = req.tenant_id.strip()

        # Step B (HTTP 403): Verify dual-control authorization & Mode B privacy policy
        if self._admin_authorizer is not None and not self._admin_authorizer(req):
            raise PrivacyScopeSealedError(
                "Admin operator is not authorized for Mode B continuity handover."
            )

        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_plane_b1_tables(session)
                latest_policy_row = session.execute(
                    select(
                        _ESCROW_AUDIT_TABLE.c.privacy_mode,
                        _ESCROW_AUDIT_TABLE.c.escrow_pub_key_pem,
                    )
                    .where(
                        _ESCROW_AUDIT_TABLE.c.tenant_id == clean_tid,
                        _ESCROW_AUDIT_TABLE.c.target_user_id.is_(None),
                    )
                    .order_by(_ESCROW_AUDIT_TABLE.c.created_at_utc.desc())
                    .limit(1)
                ).fetchone()
                if latest_policy_row is not None:
                    tenant_mode = PrivacyMode(str(latest_policy_row[0]))
                    escrow_pub_pem: str | None = (
                        str(latest_policy_row[1])
                        if latest_policy_row[1] is not None
                        else None
                    )
                    if tenant_mode != PrivacyMode.MODE_B_AUDITED_CONTINUITY_ESCROW:
                        raise PrivacyScopeSealedError(
                            "Tenant privacy_mode is MODE_A_STRICT_ZERO_KNOWLEDGE; handover is forbidden."
                        )
                else:
                    escrow_pub_pem = None

        header_mode, wrapped_escrow, hmac_salt = self._load_target_vault_header(
            clean_tid, req.target_user_id
        )
        if header_mode != PrivacyMode.MODE_B_AUDITED_CONTINUITY_ESCROW or wrapped_escrow is None:
            raise PrivacyScopeSealedError(
                "Target vault is not enrolled in MODE_B_AUDITED_CONTINUITY_ESCROW."
            )

        priv_key = self._resolve_escrow_private_key(clean_tid)
        if priv_key is None:
            raise PrivacyScopeSealedError("Escrow RSA-4096 private key is unavailable.")

        lease_expires = now_utc + timedelta(hours=24)

        # Unwrap WORK-only DEK (`dek_personal` remains None / sealed!)
        unlocked_work_only = unwrap_mode_b_escrow(
            privacy_mode=header_mode,
            wrapped_dek_work_escrow=wrapped_escrow,
            hmac_salt=hmac_salt,
            escrow_rsa4096_priv=priv_key,
            request=req,
            now_utc=now_utc,
            lease_expires_utc=lease_expires,
        )

        # Step C: Record chained AuditEngine event + insert mo2_tenant_escrow_audit ledger row
        audit_inst = (
            self._audit_engine
            if self._audit_engine is not None
            else AuditEngine.get_instance()
        )
        audit_rec = audit_inst.record_event(
            action_type=BreakGlassAuditEventType,
            payload_summary={
                "tenant_id": clean_tid,
                "admin_user_id": req.admin_user_id,
                "target_user_id": req.target_user_id,
                "backup_assignee_email": req.backup_assignee_email.strip().lower(),
                "reason_code": req.reason_code.strip(),
                "ticket_reference": req.ticket_reference.strip(),
                "lease_expires_utc": format_utc_iso(lease_expires),
                "unwrapped_scope": DekScope.WORK.value,
                "personal_scope_sealed": True,
            },
            operator_id=str(req.admin_user_id),
        )

        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_plane_b1_tables(session)
                session.execute(
                    insert(_ESCROW_AUDIT_TABLE).values(
                        record_id=str(uuid.uuid4()),
                        tenant_id=clean_tid,
                        privacy_mode=header_mode.value,
                        escrow_pub_key_pem=escrow_pub_pem,
                        admin_user_id=req.admin_user_id,
                        target_user_id=req.target_user_id,
                        handover_reason=req.reason_code.strip()[:64],
                        ticket_reference=req.ticket_reference.strip()[:80],
                        lease_expires_utc=lease_expires,
                        employee_notified_utc=now_utc,
                        audit_chain_sha256=audit_rec.record_hash,
                        created_at_utc=now_utc,
                    )
                )

        if self._vault_pool is not None:
            self._vault_pool.register_unlocked_keys(unlocked_work_only)

        return unlocked_work_only

    async def list_escrow_audit_records(
        self,
        tenant_id: str,
        *,
        target_user_id: int | None = None,
    ) -> list[dict[str, Any]]:
        """Return `mo2_tenant_escrow_audit` ledger rows for inspection and audit verification."""
        clean_tid = tenant_id.strip()
        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_plane_b1_tables(session)
                stmt = select(_ESCROW_AUDIT_TABLE).where(
                    _ESCROW_AUDIT_TABLE.c.tenant_id == clean_tid
                )
                if target_user_id is not None:
                    stmt = stmt.where(_ESCROW_AUDIT_TABLE.c.target_user_id == target_user_id)
                stmt = stmt.order_by(_ESCROW_AUDIT_TABLE.c.created_at_utc.asc())
                rows = session.execute(stmt).mappings().fetchall()
                return [dict(r) for r in rows]

    def _load_target_vault_header(
        self,
        tenant_id: str,
        target_user_id: int,
    ) -> tuple[PrivacyMode, bytes | None, bytes]:
        if self._vault_header_loader is not None:
            return self._vault_header_loader(tenant_id, target_user_id)
        if self._vault_pool is not None:
            return self._vault_pool.read_vault_header(tenant_id, target_user_id)
        raise PrivacyScopeSealedError(
            "Target user vault header loader is not configured for continuity handover."
        )

    def _resolve_escrow_private_key(
        self,
        tenant_id: str,
    ) -> rsa.RSAPrivateKey | bytes | str | None:
        resolver = self._escrow_private_key_resolver
        if callable(resolver):
            return resolver(tenant_id)
        return resolver


__all__ = [
    "TenantOrgAndKnowledgeService",
    "is_date_in_leave_windows",
]
