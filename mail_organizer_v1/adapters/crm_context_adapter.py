# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""CRM Context Hydration & Leak-Proof Activity Adapter (`STEP_03B` § 3 — Implements `CrmProviderPort` / `CrmContextPort`).

Supports `Salesforce`, `HubSpot`, `Zoho CRM`, and `Pipedrive`:
- Inbound 360° account, SLA tier (`Tier 1` / `VIP`), renewal date, account owner & open deal hydration.
- Encrypted 4-hour TTL caching (`mo2_contacts.crm_summary_enc` + `crm_cached_at_utc`) and `vip_deal_boost = True`
  whenever `open_deal_amount > 0` and `(close_date_utc - now_utc).days <= 14`.
- Hard `HTTP 422` (`CrmExportPrivacyBlockedError`) outbound guard blocking any CRM note/activity export when:
  - `dek_scope != DekScope.WORK` (`PERSONAL` privacy compartment), OR
  - `is_bcc_recipient == True` / `has_bcc == True` / `Bcc:` header present, OR
  - `relationship_tier not in {RelationshipTier.CLIENT, RelationshipTier.VIP}`.
- Permitted `WORK`-scoped non-Bcc `CLIENT`/`VIP` notes queue idempotently via
  `get_platform_outbox().enqueue(app_id="mail_organizer", target=provider.value, ...)`.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
import hashlib
import json
import re
from typing import Any, Final

import httpx
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.orm import Session

from core_platform.app.outbox.queue import PlatformOutboxQueue, get_platform_outbox

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    DekScope,
    ExternalProviderKey,
    RelationshipTier,
)
from mail_organizer_v1.contracts.errors import (
    ConnectorCircuitOpenError,
    CrmExportPrivacyBlockedError,
)
from mail_organizer_v1.contracts.ports import (
    CrmContextPort,
    CrmProviderPort,
    ExternalOAuthAndWebhookPort,
    SovereignVaultPort,
    TenantOrgAndKnowledgePort,
)
from mail_organizer_v1.contracts.privacy import AadCoordinates, UnlockedVaultKeys, is_public_webmail_domain
from mail_organizer_v1.platform_ext.vault_pool import format_utc_iso, parse_utc_iso
from mail_organizer_v1.storage.repositories import AttachmentAndExtLinkRepo, canonicalize_handle
from mail_organizer_v1.storage.vault_models import ContactModel, ThreadModel

CRM_CACHE_TTL_HOURS: Final[int] = 4
CRM_VIP_CLOSE_WINDOW_DAYS: Final[int] = 14

ALLOWED_CRM_EXPORT_TIERS: Final[frozenset[RelationshipTier]] = frozenset(
    {RelationshipTier.CLIENT, RelationshipTier.VIP}
)

DEFAULT_CRM_BASE_URLS: Final[dict[ExternalProviderKey, str]] = {
    ExternalProviderKey.SALESFORCE: "https://login.salesforce.com",
    ExternalProviderKey.HUBSPOT: "https://api.hubapi.com",
    ExternalProviderKey.ZOHO_CRM: "https://www.zohoapis.com",
    ExternalProviderKey.PIPEDRIVE: "https://api.pipedrive.com",
}

_VIP_SLA_TIER_TOKENS: Final[frozenset[str]] = frozenset(
    {"tier 1", "tier_1", "tier-1", "vip", "platinum", "strategic", "enterprise vip"}
)
_BCC_LINE_RE: Final[re.Pattern[str]] = re.compile(r"(?im)^\s*bcc\s*:\s*\S+")

# Convenient domain-descriptive alias mapping to the exact HTTP 422 CRM privacy error
BccConfidentialityViolationError = CrmExportPrivacyBlockedError


class CrmDealItem(BaseModel):
    """Normalized open CRM opportunity/deal summary."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    deal_id: str
    deal_name: str
    amount: float
    currency: str = "USD"
    stage: str = "Open"
    close_date_utc: datetime | None = None


class CrmAccountDealSnapshot(BaseModel):
    """Hydrated 360° CRM account, SLA tier, renewal & open deal context (`STEP_03B` § 3.1)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    provider: ExternalProviderKey
    account_id: str
    account_name: str
    account_owner_email: str | None = None
    sla_tier: str = "Standard"
    is_vip_tier: bool = False
    renewal_date_utc: datetime | None = None
    open_deals: tuple[CrmDealItem, ...] = ()
    open_deal_amount: float = 0.0
    nearest_close_date_utc: datetime | None = None
    vip_deal_boost: bool = False
    crm_context_strip: str
    cached_at_utc: datetime


def _parse_crm_datetime_utc(raw: Any) -> datetime | None:
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        val = float(raw)
        if val > 1e11:
            val /= 1000.0
        return datetime.fromtimestamp(val, tz=timezone.utc)
    if isinstance(raw, str):
        cleaned = raw.strip()
        if not cleaned:
            return None
        if cleaned.isdigit():
            val_i = float(cleaned)
            if val_i > 1e11:
                val_i /= 1000.0
            return datetime.fromtimestamp(val_i, tz=timezone.utc)
        if len(cleaned) == 10 and cleaned[4] == "-" and cleaned[7] == "-":
            try:
                return datetime.fromisoformat(f"{cleaned}T17:00:00+00:00").astimezone(timezone.utc)
            except ValueError:
                return None
        try:
            return parse_utc_iso(cleaned)
        except ValueError:
            return None
    return None


def _is_closed_lost_or_won(stage: str) -> bool:
    lower = stage.strip().lower()
    return lower in {"closed won", "closed lost", "closed_won", "closed_lost", "lost", "won", "cancelled"}


def _build_crm_context_strip(
    account_name: str,
    sla_tier: str,
    open_deal_amount: float,
    currency: str,
    nearest_close_utc: datetime | None,
    owner_email: str | None,
    renewal_utc: datetime | None,
) -> str:
    parts = [account_name, sla_tier]
    if open_deal_amount > 0:
        close_part = f" (closes {nearest_close_utc.strftime('%Y-%m-%d')})" if nearest_close_utc else ""
        parts.append(f"Open Deal {currency} {open_deal_amount:,.0f}{close_part}")
    if renewal_utc is not None:
        parts.append(f"Renewal {renewal_utc.strftime('%Y-%m-%d')}")
    if owner_email:
        parts.append(f"Owner: {owner_email}")
    return " • ".join(parts)


class CrmContextAdapter:
    """Salesforce, HubSpot, Zoho & Pipedrive CRM adapter implementing `CrmProviderPort` (`STEP_03B` § 3)."""

    def __init__(
        self,
        *,
        oauth_broker: ExternalOAuthAndWebhookPort | None = None,
        tenant_service: TenantOrgAndKnowledgePort | None = None,
        vault_pool: SovereignVaultPort | None = None,
        http_client: httpx.AsyncClient | None = None,
        outbox: PlatformOutboxQueue | None = None,
        clock: ClockPort | None = None,
        cache_ttl_hours: int = CRM_CACHE_TTL_HOURS,
        base_urls: Mapping[ExternalProviderKey, str] | None = None,
    ) -> None:
        self._oauth_broker = oauth_broker
        self._tenant_service = tenant_service
        self._vault_pool = vault_pool
        self._external_client = http_client
        self._shared_client: httpx.AsyncClient | None = None
        self._outbox = outbox
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._cache_ttl = timedelta(hours=max(1, cache_ttl_hours))
        self._base_urls: dict[ExternalProviderKey, str] = {
            **DEFAULT_CRM_BASE_URLS,
            **(dict(base_urls) if base_urls is not None else {}),
        }
        self._ram_cache: dict[tuple[str, int, ExternalProviderKey, str], tuple[datetime, dict[str, Any]]] = {}

    def _client(self) -> httpx.AsyncClient:
        if self._external_client is not None:
            return self._external_client
        if self._shared_client is None:
            self._shared_client = httpx.AsyncClient(timeout=3.5)
        return self._shared_client

    async def aclose(self) -> None:
        """Close adapter-owned `httpx.AsyncClient` if allocated."""
        if self._shared_client is not None:
            await self._shared_client.aclose()
            self._shared_client = None

    def _outbox_queue(self) -> PlatformOutboxQueue:
        return self._outbox if self._outbox is not None else get_platform_outbox()

    async def _resolve_base_url(self, tenant_id: str, provider: ExternalProviderKey) -> str:
        if self._tenant_service is not None:
            cfg = await self._tenant_service.get_connector_config(tenant_id, provider)
            if cfg is not None and cfg.base_url and cfg.base_url.strip():
                return cfg.base_url.strip().rstrip("/")
        return self._base_urls.get(provider, f"https://api.{provider.value}.local").rstrip("/")

    async def _resolve_token(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
    ) -> str:
        if self._oauth_broker is None:
            raise PermissionError(f"No ExternalOAuthAndWebhookPort configured for '{provider.value}'.")
        return await self._oauth_broker.get_valid_access_token(
            tenant_id,
            user_id,
            provider,
            self._clock.now_utc(),
        )

    async def _run_guarded(
        self,
        provider: ExternalProviderKey,
        coro_factory: Any,
    ) -> Any:
        if self._oauth_broker is not None:
            return await self._oauth_broker.call_with_circuit_breaker(provider, coro_factory)
        return await coro_factory()

    # ========================================================================
    # 1. Inbound 360° Account, SLA Tier & Open Deal Hydration (`4h` Cache)
    # ========================================================================

    async def lookup_account_and_open_deals(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        email_or_domain: str,
        *,
        force_refresh: bool = False,
    ) -> dict[str, Any] | None:
        """Hydrate CRM account, SLA tier, renewal date & open deals with `4h` vault cache."""
        clean_tid = tenant_id.strip()
        norm_query = canonicalize_handle(email_or_domain)
        if not norm_query:
            return None

        now_utc = self._clock.now_utc()
        cache_key = (clean_tid, user_id, provider, norm_query)

        if not force_refresh:
            vault_cached = await self._read_vault_contact_cache(clean_tid, user_id, norm_query, now_utc)
            if vault_cached is not None:
                return vault_cached

            ram_entry = self._ram_cache.get(cache_key)
            if ram_entry is not None and (now_utc - ram_entry[0]) < self._cache_ttl:
                return dict(ram_entry[1])

        try:
            token = await self._resolve_token(clean_tid, user_id, provider)
            base_url = await self._resolve_base_url(clean_tid, provider)

            if provider == ExternalProviderKey.HUBSPOT:
                raw_data = await self._fetch_hubspot_context(base_url, token, norm_query)
            elif provider == ExternalProviderKey.ZOHO_CRM:
                raw_data = await self._fetch_zoho_context(base_url, token, norm_query)
            elif provider == ExternalProviderKey.PIPEDRIVE:
                raw_data = await self._fetch_pipedrive_context(base_url, token, norm_query)
            else:
                raw_data = await self._fetch_salesforce_context(base_url, token, norm_query)

            if raw_data is None:
                return None

            snapshot = self._normalize_crm_snapshot(provider, raw_data, now_utc)
            payload = snapshot.model_dump(mode="json")
            self._ram_cache[cache_key] = (now_utc, payload)
            await self._write_vault_contact_cache(clean_tid, user_id, norm_query, payload, now_utc)
            return payload
        except (ConnectorCircuitOpenError, httpx.TimeoutException, httpx.TransportError, TimeoutError):
            # Non-blocking degraded fallback: serve stale RAM or vault snapshot if available
            stale = self._ram_cache.get(cache_key)
            if stale is not None:
                return {**stale[1], "degraded_stale_cache": True}
            stale_vault = await self._read_vault_contact_cache(
                clean_tid, user_id, norm_query, now_utc, allow_stale=True
            )
            if stale_vault is not None:
                return {**stale_vault, "degraded_stale_cache": True}
            return None

    async def _fetch_salesforce_context(
        self,
        base_url: str,
        token: str,
        query: str,
    ) -> dict[str, Any] | None:
        url = f"{base_url}/services/data/v60.0/account-context"

        async def _call() -> httpx.Response:
            return await self._client().get(
                url,
                params={"q": query},
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            )

        resp = await self._run_guarded(ExternalProviderKey.SALESFORCE, _call)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        body = resp.json()
        if not isinstance(body, dict):
            return None
        if isinstance(body.get("records"), list) and not body["records"]:
            return None
        return body

    async def _fetch_hubspot_context(
        self,
        base_url: str,
        token: str,
        query: str,
    ) -> dict[str, Any] | None:
        url = f"{base_url}/crm/v3/objects/companies/search"

        async def _call() -> httpx.Response:
            return await self._client().post(
                url,
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                json={"query": query},
            )

        resp = await self._run_guarded(ExternalProviderKey.HUBSPOT, _call)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        body = resp.json()
        if not isinstance(body, dict):
            return None
        if isinstance(body.get("results"), list) and not body["results"] and "account_name" not in body:
            return None
        return body

    async def _fetch_zoho_context(
        self,
        base_url: str,
        token: str,
        query: str,
    ) -> dict[str, Any] | None:
        url = f"{base_url}/crm/v6/Accounts/search"

        async def _call() -> httpx.Response:
            return await self._client().get(
                url,
                params={"word": query},
                headers={"Authorization": f"Zoho-oauthtoken {token}", "Accept": "application/json"},
            )

        resp = await self._run_guarded(ExternalProviderKey.ZOHO_CRM, _call)
        if resp.status_code in {204, 404}:
            return None
        resp.raise_for_status()
        body = resp.json()
        if not isinstance(body, dict):
            return None
        if isinstance(body.get("data"), list) and not body["data"] and "account_name" not in body:
            return None
        return body

    async def _fetch_pipedrive_context(
        self,
        base_url: str,
        token: str,
        query: str,
    ) -> dict[str, Any] | None:
        url = f"{base_url}/v1/organizations/search"

        async def _call() -> httpx.Response:
            return await self._client().get(
                url,
                params={"term": query},
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            )

        resp = await self._run_guarded(ExternalProviderKey.PIPEDRIVE, _call)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        body = resp.json()
        return body if isinstance(body, dict) else None

    def _normalize_crm_snapshot(
        self,
        provider: ExternalProviderKey,
        raw: Mapping[str, Any],
        now_utc: datetime,
    ) -> CrmAccountDealSnapshot:
        # Unwrap provider-specific outer containers (`records[0]`, `results[0].properties`, `data[0]`)
        acct_src: Mapping[str, Any] = raw
        if isinstance(raw.get("records"), list) and raw["records"]:
            first_rec = raw["records"][0]
            if isinstance(first_rec, Mapping):
                acct_src = first_rec
        elif isinstance(raw.get("results"), list) and raw["results"]:
            first_res = raw["results"][0]
            if isinstance(first_res, Mapping):
                props = first_res.get("properties")
                acct_src = props if isinstance(props, Mapping) else first_res
        elif isinstance(raw.get("data"), list) and raw["data"]:
            first_zoho = raw["data"][0]
            if isinstance(first_zoho, Mapping):
                acct_src = first_zoho

        account_id = str(
            acct_src.get("account_id")
            or acct_src.get("Id")
            or acct_src.get("id")
            or raw.get("account_id")
            or "crm-acct-1"
        )
        account_name = str(
            acct_src.get("account_name")
            or acct_src.get("Name")
            or acct_src.get("Account_Name")
            or acct_src.get("name")
            or raw.get("account_name")
            or "External Account"
        )

        owner_raw = acct_src.get("Owner") or acct_src.get("owner") or raw.get("owner")
        owner_email: str | None = None
        if isinstance(owner_raw, Mapping):
            owner_email = (
                str(owner_raw.get("Email") or owner_raw.get("email") or "").strip().lower()
                or None
            )
        if owner_email is None:
            flat_owner = (
                acct_src.get("account_owner_email")
                or acct_src.get("owner_email")
                or raw.get("account_owner_email")
            )
            if isinstance(flat_owner, str) and flat_owner.strip():
                owner_email = flat_owner.strip().lower()

        sla_tier = str(
            acct_src.get("sla_tier")
            or acct_src.get("SLA__c")
            or acct_src.get("Rating")
            or acct_src.get("tier")
            or raw.get("sla_tier")
            or "Standard"
        ).strip()
        is_vip_tier = bool(
            acct_src.get("is_vip")
            or raw.get("is_vip")
            or sla_tier.lower() in _VIP_SLA_TIER_TOKENS
        )

        renewal_utc = _parse_crm_datetime_utc(
            acct_src.get("renewal_date_utc")
            or acct_src.get("Renewal_Date__c")
            or acct_src.get("renewal_date")
            or raw.get("renewal_date_utc")
            or raw.get("renewal_date")
        )

        raw_deals: list[Any] = []
        for candidate_key in ("open_deals", "deals", "Opportunities", "opportunities"):
            cand = acct_src.get(candidate_key) or raw.get(candidate_key)
            if isinstance(cand, Mapping) and isinstance(cand.get("records"), list):
                raw_deals = list(cand["records"])
                break
            if isinstance(cand, list):
                raw_deals = list(cand)
                break

        parsed_deals: list[CrmDealItem] = []
        for idx, d_item in enumerate(raw_deals):
            if not isinstance(d_item, Mapping):
                continue
            raw_d_props = d_item.get("properties")
            d_props: Mapping[str, Any] = (
                raw_d_props if isinstance(raw_d_props, Mapping) else d_item
            )
            stage_str = str(
                d_props.get("stage")
                or d_props.get("StageName")
                or d_props.get("dealstage")
                or d_props.get("Stage")
                or "Open"
            ).strip()
            if _is_closed_lost_or_won(stage_str):
                continue

            amt_raw = (
                d_props.get("amount")
                if d_props.get("amount") is not None
                else d_props.get("Amount")
            )
            amount_val = float(amt_raw) if amt_raw is not None and str(amt_raw).strip() != "" else 0.0
            currency_val = str(
                d_props.get("currency")
                or d_props.get("CurrencyIsoCode")
                or d_props.get("deal_currency_code")
                or "USD"
            ).strip()
            close_utc = _parse_crm_datetime_utc(
                d_props.get("close_date_utc")
                or d_props.get("CloseDate")
                or d_props.get("closedate")
                or d_props.get("Closing_Date")
                or d_props.get("close_date")
            )
            parsed_deals.append(
                CrmDealItem(
                    deal_id=str(d_item.get("id") or d_props.get("deal_id") or d_props.get("Id") or f"deal-{idx + 1}"),
                    deal_name=str(
                        d_props.get("deal_name")
                        or d_props.get("Name")
                        or d_props.get("dealname")
                        or d_props.get("Deal_Name")
                        or f"Deal #{idx + 1}"
                    ),
                    amount=amount_val,
                    currency=currency_val,
                    stage=stage_str,
                    close_date_utc=close_utc,
                )
            )

        total_open_amount = sum(max(0.0, d.amount) for d in parsed_deals)
        if total_open_amount == 0.0 and acct_src.get("open_deal_amount") is not None:
            total_open_amount = float(acct_src["open_deal_amount"])

        close_dates = [d.close_date_utc for d in parsed_deals if d.close_date_utc is not None]
        if not close_dates:
            top_close = _parse_crm_datetime_utc(
                acct_src.get("close_date_utc") or raw.get("close_date_utc")
            )
            if top_close is not None:
                close_dates.append(top_close)
        nearest_close = min(close_dates) if close_dates else None

        # STEP_03B § 3.1: vip_deal_boost = True when open_deal_amount > 0 and (close_date_utc - now_utc).days <= 14
        vip_deal_boost = False
        if total_open_amount > 0.0 and nearest_close is not None:
            days_until_close = (nearest_close - now_utc).days
            if -1 <= days_until_close <= CRM_VIP_CLOSE_WINDOW_DAYS:
                vip_deal_boost = True

        primary_currency = parsed_deals[0].currency if parsed_deals else "USD"
        strip = _build_crm_context_strip(
            account_name=account_name,
            sla_tier=sla_tier,
            open_deal_amount=total_open_amount,
            currency=primary_currency,
            nearest_close_utc=nearest_close,
            owner_email=owner_email,
            renewal_utc=renewal_utc,
        )

        return CrmAccountDealSnapshot(
            provider=provider,
            account_id=account_id,
            account_name=account_name,
            account_owner_email=owner_email,
            sla_tier=sla_tier,
            is_vip_tier=is_vip_tier,
            renewal_date_utc=renewal_utc,
            open_deals=tuple(parsed_deals),
            open_deal_amount=total_open_amount,
            nearest_close_date_utc=nearest_close,
            vip_deal_boost=vip_deal_boost,
            crm_context_strip=strip,
            cached_at_utc=now_utc,
        )

    async def _read_vault_contact_cache(
        self,
        tenant_id: str,
        user_id: int,
        norm_query: str,
        now_utc: datetime,
        *,
        allow_stale: bool = False,
    ) -> dict[str, Any] | None:
        if self._vault_pool is None:
            return None
        async with self._vault_pool.acquire_user_session(tenant_id, user_id, write=False) as handle:
            session: Session = handle.session
            keys: UnlockedVaultKeys = getattr(handle, "keys")
            contact = self._find_contact_row(session, keys, norm_query)
            if contact is None or contact.crm_summary_enc is None or contact.crm_cached_at_utc is None:
                return None
            cached_dt = parse_utc_iso(contact.crm_cached_at_utc)
            if not allow_stale and (now_utc - cached_dt) >= self._cache_ttl:
                return None
            raw_json = self._vault_pool.decrypt_text(
                contact.crm_summary_enc,
                AadCoordinates(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    table_name="mo2_contacts",
                    row_pk=contact.contact_id,
                    column_name="crm_summary_enc",
                    dek_scope=DekScope.WORK,
                ),
                keys,
            )
            parsed = json.loads(raw_json)
            return dict(parsed) if isinstance(parsed, dict) else None

    async def _write_vault_contact_cache(
        self,
        tenant_id: str,
        user_id: int,
        norm_query: str,
        payload: Mapping[str, Any],
        now_utc: datetime,
    ) -> None:
        if self._vault_pool is None:
            return
        async with self._vault_pool.acquire_user_session(tenant_id, user_id, write=True) as handle:
            session: Session = handle.session
            keys: UnlockedVaultKeys = getattr(handle, "keys")
            contact = self._find_contact_row(session, keys, norm_query)
            if contact is None:
                return
            contact.crm_summary_enc = self._vault_pool.encrypt_text(
                json.dumps(dict(payload), separators=(",", ":")),
                AadCoordinates(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    table_name="mo2_contacts",
                    row_pk=contact.contact_id,
                    column_name="crm_summary_enc",
                    dek_scope=DekScope.WORK,
                ),
                keys,
            )
            contact.crm_cached_at_utc = format_utc_iso(now_utc)
            session.flush()

    def _find_contact_row(
        self,
        session: Session,
        keys: UnlockedVaultKeys,
        norm_query: str,
    ) -> ContactModel | None:
        assert self._vault_pool is not None
        query_hmac = self._vault_pool.blind_hmac(norm_query, keys.k_hmac)
        row = session.scalar(
            select(ContactModel).where(ContactModel.primary_handle_hmac == query_hmac)
        )
        if row is not None:
            return row
        domain = norm_query.rsplit("@", 1)[1] if "@" in norm_query else norm_query
        if domain and not is_public_webmail_domain(domain):
            dom_hmac = self._vault_pool.blind_hmac(domain, keys.k_hmac)
            return session.scalar(
                select(ContactModel).where(ContactModel.org_domain_hmac == dom_hmac)
            )
        return None

    # ========================================================================
    # 2. Outbound CRM Deal Note Logging & Hard `HTTP 422` Privacy/BCC Guard
    # ========================================================================

    async def append_approved_deal_note(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        deal_id: str,
        note_text: str,
        dek_scope: str | DekScope = DekScope.WORK,
        *,
        is_bcc_recipient: bool = False,
        has_bcc: bool = False,
        headers_map: Mapping[str, str] | None = None,
        relationship_tier: RelationshipTier | str = RelationshipTier.CLIENT,
        thread_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> str:
        """Enforce hard `HTTP 422` privacy/BCC/tier guard, then enqueue note via `PlatformOutboxQueue`."""
        clean_tid = tenant_id.strip()
        clean_deal_id = deal_id.strip()
        if not clean_tid or not clean_deal_id:
            raise ValueError("tenant_id and deal_id must not be empty.")

        # 1. Privacy Compartment Guard (`dek_scope == WORK` strictly required)
        resolved_scope_str = (
            dek_scope.value if isinstance(dek_scope, DekScope) else str(dek_scope).strip().upper()
        )
        if resolved_scope_str != DekScope.WORK.value:
            raise CrmExportPrivacyBlockedError(
                f"CRM export blocked: privacy compartment '{resolved_scope_str}' is sealed from shared CRM (WORK required).",
                details={
                    "reason": "NON_WORK_DEK_SCOPE",
                    "dek_scope": resolved_scope_str,
                    "provider": provider.value,
                    "deal_id": clean_deal_id,
                },
            )

        # 2. BCC Confidentiality Guard (`is_bcc_recipient`, `has_bcc`, `headers_map`, or inline `Bcc:`)
        bcc_in_headers = False
        if headers_map is not None:
            for h_key, h_val in headers_map.items():
                if h_key.strip().lower() in {"bcc", "x-bcc", "resent-bcc"} and str(h_val).strip():
                    bcc_in_headers = True
                    break
        bcc_in_note = bool(_BCC_LINE_RE.search(note_text))

        if is_bcc_recipient or has_bcc or bcc_in_headers or bcc_in_note:
            raise CrmExportPrivacyBlockedError(
                "CRM export blocked: BCC-involved messages must never be logged to shared CRM timelines.",
                details={
                    "reason": "BCC_CONFIDENTIALITY_BLOCKED",
                    "is_bcc_recipient": bool(is_bcc_recipient or has_bcc or bcc_in_headers or bcc_in_note),
                    "provider": provider.value,
                    "deal_id": clean_deal_id,
                },
            )

        # 3. Relationship Tier Guard (`relationship_tier in {CLIENT, VIP}` strictly required)
        try:
            resolved_tier = (
                relationship_tier
                if isinstance(relationship_tier, RelationshipTier)
                else RelationshipTier(str(relationship_tier).strip().upper())
            )
        except ValueError as exc:
            raise CrmExportPrivacyBlockedError(
                f"CRM export blocked: invalid relationship_tier '{relationship_tier}'.",
                details={"reason": "DISALLOWED_RELATIONSHIP_TIER", "provider": provider.value},
            ) from exc

        if resolved_tier not in ALLOWED_CRM_EXPORT_TIERS:
            raise CrmExportPrivacyBlockedError(
                f"CRM export blocked: relationship_tier '{resolved_tier.value}' is not in {{CLIENT, VIP}}.",
                details={
                    "reason": "DISALLOWED_RELATIONSHIP_TIER",
                    "relationship_tier": resolved_tier.value,
                    "provider": provider.value,
                },
            )

        # 4. Vault Thread Cross-Check (when thread_id & vault_pool are supplied)
        if self._vault_pool is not None and thread_id and thread_id.strip():
            async with self._vault_pool.acquire_user_session(
                clean_tid, user_id, write=False
            ) as handle:
                thr_row = handle.session.get(ThreadModel, thread_id.strip())
                if thr_row is not None:
                    if thr_row.dek_scope != DekScope.WORK.value:
                        raise CrmExportPrivacyBlockedError(
                            "CRM export blocked: source vault thread is PERSONAL-scoped.",
                            details={"reason": "NON_WORK_DEK_SCOPE", "thread_id": thread_id},
                        )
                    if bool(thr_row.is_bcc_recipient):
                        raise CrmExportPrivacyBlockedError(
                            "CRM export blocked: source vault thread is flagged is_bcc_recipient=True.",
                            details={"reason": "BCC_CONFIDENTIALITY_BLOCKED", "thread_id": thread_id},
                        )

        sanitized_note = "\n".join(
            line.strip()
            for line in note_text.splitlines()
            if line.strip() and not line.strip().startswith(">")
        ).strip()
        if not sanitized_note:
            raise ValueError("Sanitized CRM note_text must not be empty.")

        now_utc = self._clock.now_utc()
        if idempotency_key and idempotency_key.strip():
            item_id = f"mo2_crm_{provider.value}_{idempotency_key.strip()}"
        else:
            digest = hashlib.sha256(
                f"{clean_tid}|{user_id}|{provider.value}|{clean_deal_id}|{sanitized_note}".encode(
                    "utf-8"
                )
            ).hexdigest()[:20]
            item_id = f"mo2_crm_{provider.value}_{clean_deal_id}_{digest}"

        outbox_payload: dict[str, Any] = {
            "tenant_id": clean_tid,
            "user_id": user_id,
            "provider": provider.value,
            "deal_id": clean_deal_id,
            "note_text": sanitized_note,
            "dek_scope": DekScope.WORK.value,
            "relationship_tier": resolved_tier.value,
            "queued_at_utc": format_utc_iso(now_utc),
        }

        enqueued_id = str(
            self._outbox_queue().enqueue(
                app_id="mail_organizer",
                target=provider.value,
                payload=outbox_payload,
                item_id=item_id,
            )
        )

        if self._vault_pool is not None:
            base_url = await self._resolve_base_url(clean_tid, provider)
            async with self._vault_pool.acquire_user_session(
                clean_tid, user_id, write=True
            ) as handle:
                session: Session = handle.session
                keys: UnlockedVaultKeys = getattr(handle, "keys")
                ext_repo = AttachmentAndExtLinkRepo(
                    session, self._vault_pool, keys, clock=self._clock
                )
                ext_repo.upsert_external_link(
                    local_entity_type="CRM_DEAL",
                    local_entity_id=thread_id.strip() if thread_id else clean_deal_id,
                    provider_key=provider,
                    external_key=clean_deal_id,
                    external_url=f"{base_url}/deals/{clean_deal_id}",
                    external_status="NOTE_QUEUED_OUTBOX",
                    last_synced_utc=now_utc,
                )

        return enqueued_id

    async def transmit_outbox_note(self, payload: Mapping[str, Any]) -> str:
        """Dispatch queued CRM deal note when `OutboxSynchronizer` drains `PlatformOutboxQueue`."""
        tenant_id = str(payload["tenant_id"]).strip()
        user_id = int(payload["user_id"])
        provider = ExternalProviderKey(str(payload["provider"]))
        deal_id = str(payload["deal_id"]).strip()
        note_text = str(payload["note_text"])

        if str(payload.get("dek_scope", "")) != DekScope.WORK.value:
            raise CrmExportPrivacyBlockedError(
                "Outbox transmission blocked: CRM payload dek_scope is not WORK."
            )

        token = await self._resolve_token(tenant_id, user_id, provider)
        base_url = await self._resolve_base_url(tenant_id, provider)

        if provider == ExternalProviderKey.HUBSPOT:

            async def _post_hs() -> httpx.Response:
                return await self._client().post(
                    f"{base_url}/crm/v3/objects/notes",
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Content-Type": "application/json",
                    },
                    json={"properties": {"hs_note_body": note_text}, "deal_id": deal_id},
                )

            resp = await self._run_guarded(provider, _post_hs)
        elif provider == ExternalProviderKey.ZOHO_CRM:

            async def _post_zoho() -> httpx.Response:
                return await self._client().post(
                    f"{base_url}/crm/v6/Deals/{deal_id}/Notes",
                    headers={
                        "Authorization": f"Zoho-oauthtoken {token}",
                        "Content-Type": "application/json",
                    },
                    json={"data": [{"Note_Content": note_text}]},
                )

            resp = await self._run_guarded(provider, _post_zoho)
        elif provider == ExternalProviderKey.PIPEDRIVE:

            async def _post_pd() -> httpx.Response:
                return await self._client().post(
                    f"{base_url}/v1/notes",
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Content-Type": "application/json",
                    },
                    json={"deal_id": deal_id, "content": note_text},
                )

            resp = await self._run_guarded(provider, _post_pd)
        else:

            async def _post_sf() -> httpx.Response:
                return await self._client().post(
                    f"{base_url}/services/data/v60.0/sobjects/Task",
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Content-Type": "application/json",
                    },
                    json={"WhatId": deal_id, "Subject": "Approved Mail Activity", "Description": note_text},
                )

            resp = await self._run_guarded(ExternalProviderKey.SALESFORCE, _post_sf)

        resp.raise_for_status()
        body = resp.json()
        return str(body.get("id") or body.get("Id") or f"{provider.value}-note-{deal_id}")


CrmAdapter = CrmContextAdapter

__all__ = [
    "CRM_CACHE_TTL_HOURS",
    "CRM_VIP_CLOSE_WINDOW_DAYS",
    "ALLOWED_CRM_EXPORT_TIERS",
    "DEFAULT_CRM_BASE_URLS",
    "BccConfidentialityViolationError",
    "CrmDealItem",
    "CrmAccountDealSnapshot",
    "CrmProviderPort",
    "CrmContextPort",
    "CrmContextAdapter",
    "CrmAdapter",
]
