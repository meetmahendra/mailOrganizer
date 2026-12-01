# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Admin CSV, Google Workspace & SCIM Org Directory + Holiday Sync Adapter (`STEP_03A` § 6).

Executes strictly inside `async with tenant_scope(tid):` and
`with sync_tenant_scope(tid), session_factory(tid) as session:` (defaulting to
`core_platform.app.db.tenant_provisioner.get_tenant_session`) to validate and upsert
Plane B1 `mo2_tenant_org_directory` and `mo2_tenant_calendars`.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractContextManager
import csv
from datetime import date
import io
import json
from typing import Any, Final
import uuid

import httpx
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.orm import Session

from core_platform.app.common.phone_validator import normalize_phone_number
from core_platform.app.db.tenant_provisioner import get_tenant_session
from core_platform.app.middleware.tenant_context import sync_tenant_scope, tenant_scope

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.envelopes import FestivalRecord, OrgMemberRecord
from mail_organizer_v1.storage.tenant_models import (
    TenantCalendarModel,
    TenantOrgDirectoryModel,
    TenantSharedBase,
)

DEFAULT_GWS_DIRECTORY_BASE_URL: Final[str] = "https://admin.googleapis.com/admin/directory/v1"
SCIM_ENTERPRISE_USER_SCHEMA: Final[str] = (
    "urn:ietf:params:scim:schemas:extension:enterprise:2.0:User"
)

TenantSessionFactory = Callable[[str], AbstractContextManager[Session]]


class DirectorySyncReport(BaseModel):
    """Deterministic summary of an org directory or holiday calendar sync run."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    tenant_id: str
    source_system: str
    upserted_members: int = 0
    upserted_holidays: int = 0
    skipped_rows: int = 0
    validation_errors: tuple[str, ...] = ()


def _is_valid_email(raw: str) -> bool:
    cleaned = raw.strip().lower()
    if "@" not in cleaned or " " in cleaned:
        return False
    local, domain = cleaned.rsplit("@", 1)
    return bool(local) and "." in domain and not domain.startswith(".") and not domain.endswith(".")


def _parse_bool(raw: Any, default: bool = False) -> bool:
    if isinstance(raw, bool):
        return raw
    if raw is None:
        return default
    val = str(raw).strip().lower()
    if val in {"1", "true", "yes", "y"}:
        return True
    if val in {"0", "false", "no", "n"}:
        return False
    return default


def _sanitize_leave_windows_json(raw: Any) -> str:
    if raw is None:
        return "[]"
    if isinstance(raw, list):
        return json.dumps(raw)
    text_val = str(raw).strip()
    if not text_val:
        return "[]"
    try:
        parsed = json.loads(text_val)
        return json.dumps(parsed) if isinstance(parsed, list) else "[]"
    except json.JSONDecodeError:
        return "[]"


class OrgDirectoryImportAdapter:
    """Validates & syncs Admin CSV, Google Workspace, SCIM & Holiday data into Plane B1."""

    def __init__(
        self,
        *,
        session_factory: TenantSessionFactory | None = None,
        http_client: httpx.AsyncClient | None = None,
        workspace_base_url: str = DEFAULT_GWS_DIRECTORY_BASE_URL,
        clock: ClockPort | None = None,
    ) -> None:
        self._session_factory: TenantSessionFactory = (
            session_factory if session_factory is not None else get_tenant_session
        )
        self._external_client = http_client
        self._workspace_base_url = workspace_base_url.rstrip("/")
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._initialized_binds: set[int] = set()

    def _ensure_tables(self, session: Session) -> None:
        bind = session.get_bind()
        bind_id = id(bind)
        if bind_id not in self._initialized_binds:
            TenantSharedBase.metadata.create_all(bind=bind, checkfirst=True)
            self._initialized_binds.add(bind_id)

    async def upsert_org_members(
        self,
        tenant_id: str,
        members: Sequence[OrgMemberRecord],
        *,
        source_system: str = "CSV",
        initial_skipped: int = 0,
        initial_errors: Sequence[str] = (),
    ) -> DirectorySyncReport:
        """Validate and upsert `OrgMemberRecord` batch into `mo2_tenant_org_directory`."""
        clean_tid = tenant_id.strip()
        if not clean_tid:
            raise ValueError("tenant_id must not be empty.")

        now_utc = self._clock.now_utc()
        errors: list[str] = list(initial_errors)
        skipped = initial_skipped
        upserted = 0

        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_tables(session)
                for idx, member in enumerate(members):
                    email_norm = member.email_norm.strip().lower()
                    if not _is_valid_email(email_norm):
                        skipped += 1
                        errors.append(f"row[{idx}]: invalid email '{member.email_norm}'")
                        continue

                    full_name = member.full_name.strip()
                    if not full_name:
                        skipped += 1
                        errors.append(f"row[{idx}]: empty full_name for '{email_norm}'")
                        continue

                    phone_norm: str | None = None
                    if member.phone_e164 and member.phone_e164.strip():
                        try:
                            phone_norm = normalize_phone_number(member.phone_e164)
                        except ValueError:
                            errors.append(
                                f"row[{idx}]: invalid phone '{member.phone_e164}' for '{email_norm}'"
                            )
                            phone_norm = None

                    reports_to = (
                        member.reports_to_email.strip().lower()
                        if member.reports_to_email and member.reports_to_email.strip()
                        else None
                    )
                    if reports_to == email_norm:
                        errors.append(
                            f"row[{idx}]: self-reporting cycle cleared for '{email_norm}'"
                        )
                        reports_to = None
                    elif reports_to is not None and not _is_valid_email(reports_to):
                        errors.append(
                            f"row[{idx}]: invalid reports_to_email '{reports_to}' for '{email_norm}'"
                        )
                        reports_to = None

                    backup_norm = (
                        member.backup_email.strip().lower()
                        if member.backup_email and member.backup_email.strip()
                        else None
                    )
                    if backup_norm is not None and not _is_valid_email(backup_norm):
                        backup_norm = None

                    existing = session.execute(
                        select(TenantOrgDirectoryModel).where(
                            TenantOrgDirectoryModel.tenant_id == clean_tid,
                            TenantOrgDirectoryModel.email_norm == email_norm,
                        )
                    ).scalar_one_or_none()

                    eff_ts = member.updated_at_utc if member.updated_at_utc is not None else now_utc
                    eff_cap = max(0, int(member.authority_cap_inr))
                    eff_role = member.role_title.strip() or "Staff"
                    eff_dept = member.department.strip() or "General"
                    eff_tz = member.default_tz.strip() or "Asia/Kolkata"
                    eff_leave = _sanitize_leave_windows_json(member.leave_windows_json)
                    eff_src = member.source_system.strip() or source_system

                    if existing is None:
                        session.add(
                            TenantOrgDirectoryModel(
                                entry_id=member.entry_id.strip() or str(uuid.uuid4()),
                                tenant_id=clean_tid,
                                email_norm=email_norm,
                                phone_e164=phone_norm,
                                full_name=full_name,
                                role_title=eff_role,
                                department=eff_dept,
                                reports_to_email=reports_to,
                                authority_cap_inr=eff_cap,
                                can_sign_external=bool(member.can_sign_external),
                                backup_email=backup_norm,
                                default_tz=eff_tz,
                                leave_windows_json=eff_leave,
                                source_system=eff_src,
                                updated_at_utc=eff_ts,
                            )
                        )
                    else:
                        existing.phone_e164 = phone_norm
                        existing.full_name = full_name
                        existing.role_title = eff_role
                        existing.department = eff_dept
                        existing.reports_to_email = reports_to
                        existing.authority_cap_inr = eff_cap
                        existing.can_sign_external = bool(member.can_sign_external)
                        existing.backup_email = backup_norm
                        existing.default_tz = eff_tz
                        existing.leave_windows_json = eff_leave
                        existing.source_system = eff_src
                        existing.updated_at_utc = eff_ts

                    upserted += 1

                session.commit()

        return DirectorySyncReport(
            tenant_id=clean_tid,
            source_system=source_system,
            upserted_members=upserted,
            skipped_rows=skipped,
            validation_errors=tuple(errors),
        )

    async def import_org_csv(
        self,
        tenant_id: str,
        csv_content: str | bytes,
    ) -> DirectorySyncReport:
        """Parse Admin CSV org roster and upsert into `mo2_tenant_org_directory`."""
        text = (
            csv_content.decode("utf-8-sig", errors="replace")
            if isinstance(csv_content, bytes)
            else csv_content.lstrip("\ufeff")
        )
        if not text.strip():
            return DirectorySyncReport(tenant_id=tenant_id.strip(), source_system="CSV")

        reader = csv.DictReader(io.StringIO(text))
        members: list[OrgMemberRecord] = []
        errors: list[str] = []
        skipped = 0
        now_utc = self._clock.now_utc()

        for row_num, raw_row in enumerate(reader, start=2):
            norm_row = {
                (k or "").strip().lower(): (v or "").strip()
                for k, v in raw_row.items()
            }
            if not any(norm_row.values()):
                continue

            email_val = (
                norm_row.get("email")
                or norm_row.get("email_norm")
                or norm_row.get("work_email")
                or ""
            )
            full_name = (
                norm_row.get("full_name")
                or norm_row.get("name")
                or norm_row.get("display_name")
                or ""
            )
            if not email_val or not full_name:
                skipped += 1
                errors.append(f"csv_line[{row_num}]: missing required email or full_name")
                continue

            raw_cap = norm_row.get("authority_cap_inr", "0").replace(",", "").strip() or "0"
            try:
                cap_int = max(0, int(float(raw_cap)))
            except ValueError:
                cap_int = 0
                errors.append(
                    f"csv_line[{row_num}]: invalid authority_cap_inr '{raw_cap}', defaulted to 0"
                )

            members.append(
                OrgMemberRecord(
                    entry_id=norm_row.get("entry_id") or str(uuid.uuid4()),
                    tenant_id=tenant_id.strip(),
                    email_norm=email_val.lower(),
                    phone_e164=(
                        norm_row.get("phone")
                        or norm_row.get("phone_e164")
                        or norm_row.get("mobile")
                        or None
                    ),
                    full_name=full_name,
                    role_title=norm_row.get("role_title") or norm_row.get("title") or "Staff",
                    department=norm_row.get("department") or norm_row.get("dept") or "General",
                    reports_to_email=(
                        norm_row.get("reports_to_email")
                        or norm_row.get("manager_email")
                        or None
                    ),
                    authority_cap_inr=cap_int,
                    can_sign_external=_parse_bool(norm_row.get("can_sign_external"), False),
                    backup_email=norm_row.get("backup_email") or None,
                    default_tz=norm_row.get("default_tz") or "Asia/Kolkata",
                    leave_windows_json=_sanitize_leave_windows_json(
                        norm_row.get("leave_windows_json")
                    ),
                    source_system="CSV",
                    updated_at_utc=now_utc,
                )
            )

        return await self.upsert_org_members(
            tenant_id,
            members,
            source_system="CSV",
            initial_skipped=skipped,
            initial_errors=errors,
        )

    async def sync_google_workspace_directory(
        self,
        tenant_id: str,
        access_token: str,
        *,
        customer_id: str = "my_customer",
        domain: str | None = None,
    ) -> DirectorySyncReport:
        """Paginate Google Workspace Admin SDK `/users` and upsert into Plane B1."""
        own_client = self._external_client is None
        client = (
            self._external_client
            if self._external_client is not None
            else httpx.AsyncClient(timeout=15.0)
        )
        members: list[OrgMemberRecord] = []
        skipped = 0
        now_utc = self._clock.now_utc()

        try:
            page_token: str | None = None
            while True:
                params: dict[str, Any] = {
                    "customer": customer_id,
                    "projection": "full",
                    "maxResults": 200,
                }
                if domain and domain.strip():
                    params["domain"] = domain.strip()
                if page_token:
                    params["pageToken"] = page_token

                resp = await client.get(
                    f"{self._workspace_base_url}/users",
                    headers={"Authorization": f"Bearer {access_token.strip()}"},
                    params=params,
                )
                resp.raise_for_status()
                body = resp.json()
                users = body.get("users", []) if isinstance(body, dict) else []

                for u in users:
                    if not isinstance(u, dict):
                        continue
                    if bool(u.get("suspended")) or bool(u.get("archived")):
                        skipped += 1
                        continue
                    email_val = str(u.get("primaryEmail", "")).strip().lower()
                    raw_name = u.get("name")
                    name_obj: dict[str, Any] = raw_name if isinstance(raw_name, dict) else {}
                    full_name = str(name_obj.get("fullName") or email_val).strip()

                    raw_orgs = u.get("organizations")
                    orgs: list[Any] = raw_orgs if isinstance(raw_orgs, list) else []
                    org0: dict[str, Any] = orgs[0] if orgs and isinstance(orgs[0], dict) else {}
                    role_title = str(org0.get("title") or "Staff").strip()
                    dept = str(org0.get("department") or "General").strip()

                    raw_phones = u.get("phones")
                    phones: list[Any] = raw_phones if isinstance(raw_phones, list) else []
                    phone_raw = (
                        str(phones[0].get("value", "")).strip()
                        if phones and isinstance(phones[0], dict)
                        else None
                    )

                    mgr_email: str | None = None
                    raw_rels = u.get("relations")
                    rels: list[Any] = raw_rels if isinstance(raw_rels, list) else []
                    for rel in rels:
                        if isinstance(rel, dict) and str(rel.get("type", "")).lower() == "manager":
                            mgr_email = str(rel.get("value", "")).strip().lower() or None
                            break

                    members.append(
                        OrgMemberRecord(
                            entry_id=str(uuid.uuid5(uuid.NAMESPACE_OID, f"gws:{tenant_id}:{email_val}")),
                            tenant_id=tenant_id.strip(),
                            email_norm=email_val,
                            phone_e164=phone_raw,
                            full_name=full_name,
                            role_title=role_title,
                            department=dept,
                            reports_to_email=mgr_email,
                            source_system="GOOGLE_WORKSPACE",
                            updated_at_utc=now_utc,
                        )
                    )

                next_tok = body.get("nextPageToken") if isinstance(body, dict) else None
                if not isinstance(next_tok, str) or not next_tok.strip():
                    break
                page_token = next_tok.strip()
        finally:
            if own_client:
                await client.aclose()

        return await self.upsert_org_members(
            tenant_id,
            members,
            source_system="GOOGLE_WORKSPACE",
            initial_skipped=skipped,
        )

    async def sync_scim_users(
        self,
        tenant_id: str,
        scim_payload: Mapping[str, Any] | Sequence[Mapping[str, Any]],
    ) -> DirectorySyncReport:
        """Sync SCIM v2 `/Users` `ListResponse` or resource array into Plane B1."""
        if isinstance(scim_payload, Mapping):
            raw_res = scim_payload.get("Resources")
            resources: Sequence[Mapping[str, Any]] = (
                [r for r in raw_res if isinstance(r, Mapping)]
                if isinstance(raw_res, list)
                else [scim_payload]
            )
        else:
            resources = scim_payload

        members: list[OrgMemberRecord] = []
        skipped = 0
        now_utc = self._clock.now_utc()

        for res in resources:
            if res.get("active") is False:
                skipped += 1
                continue

            emails = res.get("emails")
            primary_email = ""
            if isinstance(emails, list):
                for em in emails:
                    if isinstance(em, Mapping) and em.get("value"):
                        primary_email = str(em["value"]).strip().lower()
                        if bool(em.get("primary")):
                            break
            if not primary_email:
                primary_email = str(res.get("userName", "")).strip().lower()

            raw_scim_name = res.get("name")
            name_obj: Mapping[str, Any] = (
                raw_scim_name if isinstance(raw_scim_name, Mapping) else {}
            )
            formatted_name = str(
                res.get("displayName")
                or name_obj.get("formatted")
                or f"{name_obj.get('givenName', '')} {name_obj.get('familyName', '')}".strip()
                or primary_email
            ).strip()

            phones = res.get("phoneNumbers")
            phone_val: str | None = None
            if isinstance(phones, list):
                for ph in phones:
                    if isinstance(ph, Mapping) and ph.get("value"):
                        phone_val = str(ph["value"]).strip()
                        break

            ent_ext = res.get(SCIM_ENTERPRISE_USER_SCHEMA)
            ent_map = ent_ext if isinstance(ent_ext, Mapping) else {}
            dept = str(ent_map.get("department") or res.get("department") or "General").strip()
            mgr_obj = ent_map.get("manager")
            mgr_email: str | None = None
            if isinstance(mgr_obj, Mapping):
                cand_mgr = str(mgr_obj.get("email") or mgr_obj.get("value") or "").strip().lower()
                if "@" in cand_mgr:
                    mgr_email = cand_mgr

            role_title = str(res.get("title") or "Staff").strip()
            scim_id = str(res.get("id") or primary_email)
            members.append(
                OrgMemberRecord(
                    entry_id=str(uuid.uuid5(uuid.NAMESPACE_OID, f"scim:{tenant_id}:{scim_id}")),
                    tenant_id=tenant_id.strip(),
                    email_norm=primary_email,
                    phone_e164=phone_val,
                    full_name=formatted_name,
                    role_title=role_title,
                    department=dept,
                    reports_to_email=mgr_email,
                    default_tz=str(res.get("timezone") or "Asia/Kolkata").strip(),
                    source_system="SCIM",
                    updated_at_utc=now_utc,
                )
            )

        return await self.upsert_org_members(
            tenant_id,
            members,
            source_system="SCIM",
            initial_skipped=skipped,
        )

    async def upsert_holidays(
        self,
        tenant_id: str,
        holidays: Sequence[FestivalRecord],
        *,
        source_system: str = "HOLIDAY_CSV",
        initial_skipped: int = 0,
        initial_errors: Sequence[str] = (),
    ) -> DirectorySyncReport:
        """Upsert regional company holidays & festivals into `mo2_tenant_calendars`."""
        clean_tid = tenant_id.strip()
        upserted = 0

        async with tenant_scope(clean_tid):
            with sync_tenant_scope(clean_tid), self._session_factory(clean_tid) as session:
                self._ensure_tables(session)
                for item in holidays:
                    reg = item.region_code.strip().upper() or "ALL"
                    existing = session.execute(
                        select(TenantCalendarModel).where(
                            TenantCalendarModel.tenant_id == clean_tid,
                            TenantCalendarModel.cal_date == item.cal_date,
                            TenantCalendarModel.region_code == reg,
                        )
                    ).scalar_one_or_none()

                    if existing is None:
                        session.add(
                            TenantCalendarModel(
                                cal_id=item.cal_id.strip() or str(uuid.uuid4()),
                                tenant_id=clean_tid,
                                cal_date=item.cal_date,
                                region_code=reg,
                                occasion_name=item.occasion_name.strip(),
                                is_company_holiday=bool(item.is_company_holiday),
                                enable_festival_wish=bool(item.enable_festival_wish),
                            )
                        )
                    else:
                        existing.occasion_name = item.occasion_name.strip()
                        existing.is_company_holiday = bool(item.is_company_holiday)
                        existing.enable_festival_wish = bool(item.enable_festival_wish)
                    upserted += 1

                session.commit()

        return DirectorySyncReport(
            tenant_id=clean_tid,
            source_system=source_system,
            upserted_holidays=upserted,
            skipped_rows=initial_skipped,
            validation_errors=tuple(initial_errors),
        )

    async def import_holiday_calendar_csv(
        self,
        tenant_id: str,
        csv_content: str | bytes,
    ) -> DirectorySyncReport:
        """Parse regional holiday/festival CSV and upsert into `mo2_tenant_calendars`."""
        text = (
            csv_content.decode("utf-8-sig", errors="replace")
            if isinstance(csv_content, bytes)
            else csv_content.lstrip("\ufeff")
        )
        if not text.strip():
            return DirectorySyncReport(tenant_id=tenant_id.strip(), source_system="HOLIDAY_CSV")

        reader = csv.DictReader(io.StringIO(text))
        records: list[FestivalRecord] = []
        errors: list[str] = []
        skipped = 0

        for row_num, raw_row in enumerate(reader, start=2):
            norm = {(k or "").strip().lower(): (v or "").strip() for k, v in raw_row.items()}
            if not any(norm.values()):
                continue
            raw_date = norm.get("cal_date") or norm.get("date") or ""
            occ_name = norm.get("occasion_name") or norm.get("name") or norm.get("holiday") or ""
            if not raw_date or not occ_name:
                skipped += 1
                errors.append(f"holiday_csv[{row_num}]: missing cal_date or occasion_name")
                continue
            try:
                parsed_date = date.fromisoformat(raw_date[:10])
            except ValueError:
                skipped += 1
                errors.append(f"holiday_csv[{row_num}]: invalid ISO date '{raw_date}'")
                continue

            reg = (norm.get("region_code") or norm.get("region") or "ALL").upper()
            records.append(
                FestivalRecord(
                    cal_id=norm.get("cal_id") or str(uuid.uuid4()),
                    tenant_id=tenant_id.strip(),
                    cal_date=parsed_date,
                    region_code=reg,
                    occasion_name=occ_name,
                    is_company_holiday=_parse_bool(norm.get("is_company_holiday"), True),
                    enable_festival_wish=_parse_bool(norm.get("enable_festival_wish"), False),
                )
            )

        return await self.upsert_holidays(
            tenant_id,
            records,
            source_system="HOLIDAY_CSV",
            initial_skipped=skipped,
            initial_errors=errors,
        )


OrgDirectorySyncAdapter = OrgDirectoryImportAdapter

__all__ = [
    "DEFAULT_GWS_DIRECTORY_BASE_URL",
    "SCIM_ENTERPRISE_USER_SCHEMA",
    "DirectorySyncReport",
    "OrgDirectoryImportAdapter",
    "OrgDirectorySyncAdapter",
]
