# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Omnichannel & Enterprise Ecosystem Connector Hub, PKCE OAuth, `SERVICE_PAT`, CSV/ZIP Imports & `< 100ms` Webhooks (`STEP_05B` § 1).

Routes:
- `GET  /admin/apps/mail-organizer/connectors` (alias `/connectors`) — Connector Hub UI & zero-secret health status.
- `POST /admin/apps/mail-organizer/connectors/{provider}` (alias `/connectors/{provider}`) — Save `TenantVault`
  `SERVICE_PAT` (`HTTP 422` if `CloudDrive` + `SERVICE_PAT`) or `USER_OAUTH` config.
- `GET|POST /integrations/mail-organizer/oauth/{provider}/start` — S256 PKCE + signed `state_jwt` authorize URL.
- `GET|POST /integrations/mail-organizer/oauth/{provider}/callback` — PKCE code exchange -> `DEK_work` `mo2_user_connector_accounts`.
- `POST /admin/apps/mail-organizer/connectors/import/org-csv` — Org Directory CSV upload -> `mo2_tenant_org_directory`.
- `POST /admin/apps/mail-organizer/connectors/import/holiday-csv` — Regional Holiday CSV upload -> `mo2_tenant_calendars`.
- `POST /admin/apps/mail-organizer/connectors/import/whatsapp-zip` — Fast `.zip` safety check -> `WA_ZIP_IMPORT` (`HTTP 202` | `HTTP 422`).
- `POST /webhooks/integrations/{provider}` — `HMAC-SHA256` + `Atlassian JWT QSH` verification (`HTTP 403` on fail)
  -> idempotent `EXT_WEBHOOK` enqueue in `< 100ms` (`HTTP 202`).
"""

from __future__ import annotations

import base64
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
import time
from typing import Any, Final
import uuid

from fastapi import APIRouter, Depends, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
import httpx

from core_platform.app.auth.csrf import generate_csrf_token
from core_platform.app.auth.models import SecurityContext
from core_platform.app.config import settings

from mail_organizer_v1.adapters.org_directory_sync import OrgDirectoryImportAdapter
from mail_organizer_v1.adapters.whatsapp_zip_parser import WhatsAppZipSafetyError
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    ConnectorAuthMode,
    ExternalCategory,
    ExternalProviderKey,
    OAuthHealthStatus,
    QueueJobKind,
    SovereigntyMode,
)
from mail_organizer_v1.contracts.envelopes import TenantConnectorConfigDto
from mail_organizer_v1.contracts.errors import MailOrganizerError
from mail_organizer_v1.contracts.ports import (
    DurableInboundQueuePort,
    ExternalOAuthAndWebhookPort,
    SovereignVaultPort,
    VaultCipherPort,
)
from mail_organizer_v1.contracts.privacy import (
    AadCoordinates,
    TenantAadCoordinates,
    UnlockedVaultKeys,
)
from mail_organizer_v1.platform_ext.core_google_oauth import (
    CoreGoogleLinkStatus,
    CoreGoogleOAuthBridge,
)
from mail_organizer_v1.platform_ext.oauth_webhook_broker import (
    CLOUD_DRIVE_PROVIDERS,
    ExternalOAuthAndWebhookBroker,
)
from mail_organizer_v1.platform_ext.tenant_ref_service import TenantOrgAndKnowledgeService
from mail_organizer_v1.storage.repositories import VaultProfileAndConsentRepo
from mail_organizer_v1.surfaces.desktop_and_admin_routes import (
    ADMIN_APP_PREFIX,
    DesktopAndAdminSurfaceService,
    coerce_bool,
    enforce_csrf_double_submit,
    mail_error_to_json_response,
    parse_json_or_form_payload,
    prefers_html_redirect,
    require_mail_entitlement,
    resolve_effective_tenant_id,
    resolve_principal_user_id,
)
from mail_organizer_v1.surfaces.mobile_card_routes import (
    MobileCardSurfaceService,
    build_mail_organizer_templates,
)
from mail_organizer_v1.surfaces.whatsapp_surface import validate_whatsapp_zip_header_fast

PROVIDER_DEFAULT_CATEGORY: Final[dict[ExternalProviderKey, ExternalCategory]] = {
    ExternalProviderKey.JIRA: ExternalCategory.PM_TRACKER,
    ExternalProviderKey.LINEAR: ExternalCategory.PM_TRACKER,
    ExternalProviderKey.ASANA: ExternalCategory.PM_TRACKER,
    ExternalProviderKey.CLICKUP: ExternalCategory.PM_TRACKER,
    ExternalProviderKey.SALESFORCE: ExternalCategory.CRM_SYSTEM,
    ExternalProviderKey.HUBSPOT: ExternalCategory.CRM_SYSTEM,
    ExternalProviderKey.ZOHO_CRM: ExternalCategory.CRM_SYSTEM,
    ExternalProviderKey.PIPEDRIVE: ExternalCategory.CRM_SYSTEM,
    ExternalProviderKey.GOOGLE_DRIVE: ExternalCategory.CLOUD_DRIVE,
    ExternalProviderKey.ONEDRIVE: ExternalCategory.CLOUD_DRIVE,
    ExternalProviderKey.SHAREPOINT: ExternalCategory.CLOUD_DRIVE,
    ExternalProviderKey.DROPBOX: ExternalCategory.CLOUD_DRIVE,
    ExternalProviderKey.CONFLUENCE: ExternalCategory.KNOWLEDGE_WIKI,
    ExternalProviderKey.NOTION: ExternalCategory.KNOWLEDGE_WIKI,
    ExternalProviderKey.GOOGLE_CALENDAR: ExternalCategory.PM_TRACKER,
}

PROVIDER_DEFAULT_SCOPES: Final[dict[ExternalProviderKey, tuple[str, ...]]] = {
    ExternalProviderKey.GOOGLE_DRIVE: ("https://www.googleapis.com/auth/drive.readonly",),
    ExternalProviderKey.GOOGLE_CALENDAR: ("https://www.googleapis.com/auth/calendar.events",),
    ExternalProviderKey.ONEDRIVE: ("Files.Read", "offline_access"),
    ExternalProviderKey.SHAREPOINT: ("Sites.Read.All", "offline_access"),
    ExternalProviderKey.DROPBOX: ("files.metadata.read", "files.content.read"),
    ExternalProviderKey.JIRA: ("read:jira-work", "write:jira-work", "offline_access"),
    ExternalProviderKey.CONFLUENCE: ("read:confluence-content.all", "offline_access"),
    ExternalProviderKey.LINEAR: ("read", "write"),
    ExternalProviderKey.ASANA: ("default",),
    ExternalProviderKey.CLICKUP: ("task:read", "task:write"),
    ExternalProviderKey.SALESFORCE: ("api", "refresh_token"),
    ExternalProviderKey.HUBSPOT: ("crm.objects.companies.read", "crm.objects.deals.read"),
    ExternalProviderKey.ZOHO_CRM: ("ZohoCRM.modules.ALL",),
    ExternalProviderKey.PIPEDRIVE: ("deals:read", "notes:full"),
    ExternalProviderKey.NOTION: ("read_content",),
}


@dataclass(frozen=True)
class _SurfaceVaultHandle:
    tenant_id: str
    user_id: int
    session: Any
    keys: UnlockedVaultKeys
    ram_fts_conn: Any = None


class _CardServiceVaultPortBridge(SovereignVaultPort):
    """Bridges `MobileCardSurfaceService` in-memory encrypted vaults to `SovereignVaultPort`."""

    def __init__(
        self,
        card_service: MobileCardSurfaceService,
        cipher: VaultCipherPort,
    ) -> None:
        self._card_service = card_service
        self._cipher = cipher

    def encrypt_text(
        self, plaintext: str, aad: AadCoordinates, keys: UnlockedVaultKeys
    ) -> str:
        return self._cipher.encrypt_text(plaintext, aad, keys)

    def decrypt_text(
        self, ciphertext: str, aad: AadCoordinates, keys: UnlockedVaultKeys
    ) -> str:
        return self._cipher.decrypt_text(ciphertext, aad, keys)

    def encrypt_blob(
        self, raw: bytes, aad: AadCoordinates, keys: UnlockedVaultKeys
    ) -> bytes:
        return self._cipher.encrypt_blob(raw, aad, keys)

    def decrypt_blob(
        self, cipher: bytes, aad: AadCoordinates, keys: UnlockedVaultKeys
    ) -> bytes:
        return self._cipher.decrypt_blob(cipher, aad, keys)

    def encrypt_tenant_text(self, plaintext: str, aad: TenantAadCoordinates) -> str:
        return self._cipher.encrypt_tenant_text(plaintext, aad)

    def decrypt_tenant_text(self, ciphertext: str, aad: TenantAadCoordinates) -> str:
        return self._cipher.decrypt_tenant_text(ciphertext, aad)

    def encrypt_tenant_blob(self, raw: bytes, aad: TenantAadCoordinates) -> bytes:
        return self._cipher.encrypt_tenant_blob(raw, aad)

    def decrypt_tenant_blob(self, cipher: bytes, aad: TenantAadCoordinates) -> bytes:
        return self._cipher.decrypt_tenant_blob(cipher, aad)

    def blind_hmac(self, canonical_value: str, k_hmac: bytes) -> str:
        return self._cipher.blind_hmac(canonical_value, k_hmac)

    @asynccontextmanager
    async def acquire_user_session(
        self,
        tenant_id: str,
        user_id: int,
        write: bool = False,
    ) -> AsyncIterator[_SurfaceVaultHandle]:
        keys = self._card_service.resolve_keys(tenant_id, user_id)
        async with self._card_service.open_vault_session(
            tenant_id, user_id, write=write
        ) as session:
            yield _SurfaceVaultHandle(
                tenant_id=tenant_id,
                user_id=user_id,
                session=session,
                keys=keys,
            )

    async def evict_idle_handles(self, now_utc: datetime) -> int:
        _ = now_utc
        return 0

    async def close_all_and_zero_ram(self) -> None:
        return None


# ============================================================================
# Connector Hub Controller Service (`STEP_05B` § 1)
# ============================================================================


class ConnectorHubSurfaceService:
    """Manages OAuth PKCE, `TenantVault` `SERVICE_PAT`, Org/Holiday CSV, WA `.zip` & `< 100ms` Webhooks."""

    def __init__(
        self,
        *,
        desktop_service: DesktopAndAdminSurfaceService | None = None,
        oauth_broker: ExternalOAuthAndWebhookPort | None = None,
        vault_port: SovereignVaultPort | None = None,
        core_google_oauth: CoreGoogleOAuthBridge | None = None,
        http_client: httpx.AsyncClient | None = None,
        default_webhook_secret: str = "mo2_ext_webhook_secret",
        redirect_base_url: str = "https://app.mailorganizer.local/integrations/mail-organizer/oauth",
        clock: ClockPort | None = None,
    ) -> None:
        self._desktop_service: DesktopAndAdminSurfaceService = (
            desktop_service
            if desktop_service is not None
            else DesktopAndAdminSurfaceService(clock=clock)
        )
        self._clock: ClockPort = clock if clock is not None else self._desktop_service.clock
        eff_vault: SovereignVaultPort = (
            vault_port
            if vault_port is not None
            else _CardServiceVaultPortBridge(
                self._desktop_service.card_service,
                self._desktop_service._cipher,
            )
        )
        self._oauth_broker: ExternalOAuthAndWebhookPort = (
            oauth_broker
            if oauth_broker is not None
            else ExternalOAuthAndWebhookBroker(
                vault_pool=eff_vault,
                tenant_service=self._desktop_service.tenant_service,
                http_client=http_client,
                clock=self._clock,
                redirect_base_url=redirect_base_url,
                state_signing_secret=(
                    settings.JWT_SECRET_KEY or "release100_dev_secret_change_in_prod_32bytes"
                ),
            )
        )
        self._default_webhook_secret = default_webhook_secret
        self._core_google_oauth = core_google_oauth

    @property
    def desktop_service(self) -> DesktopAndAdminSurfaceService:
        return self._desktop_service

    @property
    def oauth_broker(self) -> ExternalOAuthAndWebhookPort:
        return self._oauth_broker

    @property
    def tenant_service(self) -> TenantOrgAndKnowledgeService:
        return self._desktop_service.tenant_service

    @property
    def org_import_adapter(self) -> OrgDirectoryImportAdapter:
        return self._desktop_service.org_import_adapter

    @property
    def inbound_queue(self) -> DurableInboundQueuePort:
        return self._desktop_service.inbound_queue

    @property
    def clock(self) -> ClockPort:
        return self._clock

    async def list_connector_hub_state(
        self,
        *,
        tenant_id: str,
        user_id: int,
    ) -> dict[str, Any]:
        """Return zero-secret Connector Hub overview across all 15 `ExternalProviderKey`s."""
        clean_tid = tenant_id.strip()
        keys = self._desktop_service.card_service.resolve_keys(clean_tid, user_id)

        user_statuses: dict[str, dict[str, Any]] = {}
        async with self._desktop_service.card_service.open_vault_session(
            clean_tid, user_id, write=False
        ) as session:
            prof_repo = VaultProfileAndConsentRepo(
                session, self._desktop_service._cipher, keys, clock=self._clock
            )
            for prv in ExternalProviderKey:
                rec = prof_repo.get_user_connector_account(prv)
                if rec is not None:
                    user_statuses[prv.value] = {
                        "status": rec.status.value,
                        "account_label": rec.account_label,
                        "granted_scopes": list(rec.granted_scopes),
                    }

        providers_view: list[dict[str, Any]] = []
        for prv in ExternalProviderKey:
            cfg = await self.tenant_service.get_connector_config(clean_tid, prv)
            u_info = user_statuses.get(prv.value)
            is_cloud_drive = prv in CLOUD_DRIVE_PROVIDERS
            eff_auth_mode = (
                ConnectorAuthMode.USER_OAUTH.value
                if is_cloud_drive
                else (cfg.auth_mode.value if cfg is not None else ConnectorAuthMode.USER_OAUTH.value)
            )
            eff_user_status = (
                str(u_info["status"])
                if u_info is not None
                else (
                    OAuthHealthStatus.LINKED.value
                    if cfg is not None
                    and cfg.auth_mode == ConnectorAuthMode.SERVICE_PAT
                    and bool(cfg.client_secret)
                    else OAuthHealthStatus.UNLINKED.value
                )
            )
            providers_view.append(
                {
                    "provider_key": prv.value,
                    "category": (
                        cfg.category.value
                        if cfg is not None
                        else PROVIDER_DEFAULT_CATEGORY[prv].value
                    ),
                    "auth_mode": eff_auth_mode,
                    "requires_user_oauth_only": is_cloud_drive,
                    "user_oauth_status": eff_user_status,
                    "account_label": str(u_info["account_label"]) if u_info is not None else "",
                    "sovereignty_mode": (
                        cfg.sovereignty_mode.value
                        if cfg is not None
                        else SovereigntyMode.PLATFORM_MANAGED.value
                    ),
                    "is_enabled": cfg.is_enabled if cfg is not None else True,
                    "base_url": cfg.base_url if cfg is not None else None,
                    "has_tenant_secret": bool(cfg is not None and cfg.client_secret),
                    "has_webhook_secret": bool(cfg is not None and cfg.webhook_secret),
                    "oauth_start_path": f"/integrations/mail-organizer/oauth/{prv.value}/start",
                    "webhook_path": f"/webhooks/integrations/{prv.value}",
                }
            )

        core_status = (
            self._core_google_oauth.get_link_status(clean_tid, user_id)
            if self._core_google_oauth is not None
            else CoreGoogleLinkStatus(linked=False)
        )

        return {
            "tenant_id": clean_tid,
            "user_id": user_id,
            "core_google_auth": {
                "linked": core_status.linked,
                "google_email": core_status.google_email,
                "scopes": list(core_status.scopes),
                "needs_reauth": core_status.needs_reauth,
                "magic_link_url": core_status.magic_link_url,
                "source": core_status.source,
            },
            "connectors": providers_view,
        }

    async def save_connector_configuration(
        self,
        *,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        auth_mode: ConnectorAuthMode,
        base_url: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        webhook_secret: str | None = None,
        sovereignty_mode: SovereigntyMode = SovereigntyMode.PLATFORM_MANAGED,
        allow_shared_system1: bool = True,
        is_enabled: bool = True,
        scopes: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """Save `TenantVault` `SERVICE_PAT` or `USER_OAUTH` config (`422` on `CloudDrive` `SERVICE_PAT`)."""
        clean_tid = tenant_id.strip()

        # HARD ACL INVARIANT: Cloud Drive providers strictly forbid workspace SERVICE_PAT!
        if provider in CLOUD_DRIVE_PROVIDERS and auth_mode == ConnectorAuthMode.SERVICE_PAT:
            raise ValueError(
                f"Cloud Drive provider '{provider.value}' strictly requires USER_OAUTH credentials "
                "so personal file ACLs are respected; SERVICE_PAT is forbidden."
            )

        if auth_mode == ConnectorAuthMode.SERVICE_PAT and not (
            client_secret and client_secret.strip()
        ):
            raise ValueError(
                f"SERVICE_PAT mode for '{provider.value}' requires a non-empty client_secret/PAT."
            )

        cfg_dto = TenantConnectorConfigDto(
            config_id=str(uuid.uuid4()),
            tenant_id=clean_tid,
            provider_key=provider,
            category=PROVIDER_DEFAULT_CATEGORY[provider],
            base_url=base_url.strip() if base_url and base_url.strip() else None,
            auth_mode=auth_mode,
            client_id=client_id.strip() if client_id and client_id.strip() else None,
            client_secret=(
                client_secret.strip() if client_secret and client_secret.strip() else None
            ),
            webhook_secret=(
                webhook_secret.strip() if webhook_secret and webhook_secret.strip() else None
            ),
            allow_shared_system1=allow_shared_system1,
            sovereignty_mode=sovereignty_mode,
            sync_policy_json="{}",
            is_enabled=is_enabled,
        )
        await self.tenant_service.upsert_connector_config(clean_tid, cfg_dto)

        authorize_url: str | None = None
        if auth_mode == ConnectorAuthMode.USER_OAUTH:
            eff_scopes = (
                list(scopes) if scopes else list(PROVIDER_DEFAULT_SCOPES.get(provider, ("read",)))
            )
            authorize_url = self._oauth_broker.build_pkce_authorize_url(
                clean_tid,
                user_id,
                provider,
                eff_scopes,
            )

        return {
            "status": "CONFIG_SAVED",
            "provider": provider.value,
            "auth_mode": auth_mode.value,
            "is_enabled": is_enabled,
            "tenant_secret_encrypted": bool(client_secret and client_secret.strip()),
            "authorize_url": authorize_url,
            "webhook_path": f"/webhooks/integrations/{provider.value}",
        }

    def start_pkce_oauth(
        self,
        *,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        scopes: Sequence[str] | None = None,
    ) -> dict[str, str]:
        """Generate S256 PKCE authorize URL + signed `state_jwt`."""
        eff_scopes = (
            list(scopes) if scopes else list(PROVIDER_DEFAULT_SCOPES.get(provider, ("read",)))
        )
        url = self._oauth_broker.build_pkce_authorize_url(
            tenant_id.strip(),
            user_id,
            provider,
            eff_scopes,
        )
        return {
            "provider": provider.value,
            "authorize_url": url,
            "oauth_status": OAuthHealthStatus.UNLINKED.value,
        }

    async def complete_pkce_callback(
        self,
        *,
        provider: ExternalProviderKey,
        state_jwt: str,
        code: str,
    ) -> dict[str, str]:
        """Validate `state_jwt` & PKCE challenge, exchange `code`, and store in `mo2_user_connector_accounts`."""
        now_utc = self._clock.now_utc()
        account_id = await self._oauth_broker.exchange_callback_and_store(
            state_jwt=state_jwt,
            code=code,
            now_utc=now_utc,
        )
        return {
            "status": OAuthHealthStatus.LINKED.value,
            "provider": provider.value,
            "account_id": account_id,
        }

    async def import_whatsapp_zip(
        self,
        *,
        tenant_id: str,
        user_id: int,
        raw_zip_bytes: bytes,
    ) -> dict[str, Any]:
        """Validate `.zip` safety in RAM and enqueue `QueueJobKind.WA_ZIP_IMPORT`."""
        zip_meta = validate_whatsapp_zip_header_fast(raw_zip_bytes)
        zip_sha256 = hashlib.sha256(raw_zip_bytes).hexdigest()
        job_id = await self.inbound_queue.enqueue_idempotent(
            tenant_id.strip(),
            user_id,
            QueueJobKind.WA_ZIP_IMPORT,
            f"wa_zip:{tenant_id.strip()}:{user_id}:{zip_sha256}",
            json.dumps(
                {
                    "zip_sha256": zip_sha256,
                    "entry_count": zip_meta["entry_count"],
                    "uncompressed_bytes": zip_meta["uncompressed_bytes"],
                    "zip_b64": base64.b64encode(raw_zip_bytes).decode("ascii"),
                }
            ),
            priority=4,
        )
        return {
            "status": "QUEUED",
            "job_id": job_id,
            "job_kind": QueueJobKind.WA_ZIP_IMPORT.value,
            "entry_count": zip_meta["entry_count"],
            "uncompressed_bytes": zip_meta["uncompressed_bytes"],
        }

    async def ingest_external_webhook(
        self,
        *,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        headers: Mapping[str, str],
        raw_body: bytes,
        method: str,
        url_path_query: str,
    ) -> dict[str, Any]:
        """Verify `HMAC-SHA256` or `Atlassian JWT QSH` (`403` on fail) and enqueue `EXT_WEBHOOK` in `< 100ms`."""
        t0 = time.perf_counter()
        clean_tid = tenant_id.strip() or "default_tenant"
        cfg = await self.tenant_service.get_connector_config(clean_tid, provider)
        secret = (
            cfg.webhook_secret
            if cfg is not None and cfg.webhook_secret
            else self._default_webhook_secret
        )

        verified = self._oauth_broker.verify_webhook_signature(
            provider,
            dict(headers),
            raw_body,
            method,
            url_path_query,
            secret,
        )
        if not verified:
            raise PermissionError(f"Invalid webhook signature for provider '{provider.value}'.")

        body_sha = hashlib.sha256(raw_body).hexdigest()
        event_hdr = (
            headers.get("x-request-id")
            or headers.get("x-atlassian-webhook-identifier")
            or headers.get("linear-delivery")
            or body_sha
        )
        job_id = await self.inbound_queue.enqueue_idempotent(
            clean_tid,
            max(1, user_id),
            QueueJobKind.EXT_WEBHOOK,
            f"ext_wh:{provider.value}:{event_hdr}",
            json.dumps(
                {
                    "provider": provider.value,
                    "body_utf8": raw_body.decode("utf-8", errors="replace"),
                }
            ),
            priority=3,
        )
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        return {
            "status": "QUEUED",
            "provider": provider.value,
            "job_id": job_id,
            "job_kind": QueueJobKind.EXT_WEBHOOK.value,
            "elapsed_ms": elapsed_ms,
        }


# ============================================================================
# Multipart / Raw Upload Extractor & FastAPI Router Factory
# ============================================================================


async def _extract_uploaded_bytes(request: Request, field_name: str) -> bytes:
    content_type = (request.headers.get("content-type") or "").lower()
    if "multipart/form-data" in content_type:
        form = await request.form()
        item = form.get(field_name) or form.get("file")
        if item is not None and not isinstance(item, str):
            data: bytes = await item.read()
            return data
        if isinstance(item, str):
            return item.encode("utf-8")
        return b""

    raw_body = await request.body()
    if "application/json" in content_type or raw_body.lstrip().startswith(b"{"):
        parsed = json.loads(raw_body.decode("utf-8"))
        if isinstance(parsed, Mapping):
            raw_val = parsed.get(field_name)
            if isinstance(raw_val, str):
                if field_name.endswith("_b64"):
                    return base64.b64decode(raw_val.encode("ascii"))
                return raw_val.encode("utf-8")
            raw_zip = parsed.get("zip_b64")
            if isinstance(raw_zip, str):
                return base64.b64decode(raw_zip.encode("ascii"))
            raw_csv = parsed.get("csv_content")
            if isinstance(raw_csv, str):
                return raw_csv.encode("utf-8")
        return b""
    return raw_body


def _parse_provider(raw: str) -> ExternalProviderKey:
    return ExternalProviderKey(raw.strip().lower())


def create_connector_router(
    service: ConnectorHubSurfaceService | None = None,
) -> APIRouter:
    """Create the FastAPI `APIRouter` for Connector Hub, PKCE OAuth, CSV/ZIP & `< 100ms` Webhooks."""
    svc = service if service is not None else ConnectorHubSurfaceService()
    templates = build_mail_organizer_templates()
    router = APIRouter(tags=["mail_connectors"])
    router.state_service = svc  # type: ignore[attr-defined]

    # ── 1. Connector Hub UI & JSON Overview (`GET /admin/apps/mail-organizer/connectors`) ──
    @router.get("/connectors", response_class=HTMLResponse)
    @router.get(f"{ADMIN_APP_PREFIX}/connectors", response_class=HTMLResponse)
    async def get_connector_hub(
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:connectors:manage")),
    ) -> Response:
        tid = resolve_effective_tenant_id(request, ctx)
        uid = resolve_principal_user_id(ctx)
        hub_state = await svc.list_connector_hub_state(tenant_id=tid, user_id=uid)
        csrf_tok = request.cookies.get("csrf_token") or generate_csrf_token()

        if "application/json" in (request.headers.get("accept") or "").lower():
            resp = JSONResponse(status_code=200, content=hub_state)
            resp.set_cookie("csrf_token", csrf_tok, httponly=False, samesite="lax")
            return resp

        html_resp: Response = templates.TemplateResponse(
            request,
            "connectors.html",
            context={
                **hub_state,
                "csrf_token": csrf_tok,
                "admin_app_prefix": ADMIN_APP_PREFIX,
            },
        )
        html_resp.set_cookie("csrf_token", csrf_tok, httponly=False, samesite="lax")
        return html_resp

    # ── 2. CSV & WhatsApp `.zip` Import Endpoints (registered before `/{provider}` wildcard!) ──
    @router.post("/connectors/import/org-csv")
    @router.post(f"{ADMIN_APP_PREFIX}/connectors/import/org-csv")
    async def post_import_org_csv(
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:connectors:manage")),
    ) -> Response:
        try:
            if request.cookies.get("csrf_token") and not request.headers.get("X-CSRF-Token"):
                form_check = await parse_json_or_form_payload(request)
                enforce_csrf_double_submit(request, form_check)
                csv_bytes = str(form_check.get("csv_content") or "").encode("utf-8")
            else:
                enforce_csrf_double_submit(request, {})
                csv_bytes = await _extract_uploaded_bytes(request, "org_csv")

            tid = resolve_effective_tenant_id(request, ctx)
            rep = await svc.org_import_adapter.import_org_csv(tid, csv_bytes)
            return JSONResponse(status_code=200, content=rep.model_dump(mode="json"))
        except MailOrganizerError as exc:
            return mail_error_to_json_response(exc)
        except ValueError as exc:
            return JSONResponse(
                status_code=422,
                content={"error_code": "VALIDATION_ERROR", "http_status": 422, "message": str(exc)},
            )

    @router.post("/connectors/import/holiday-csv")
    @router.post(f"{ADMIN_APP_PREFIX}/connectors/import/holiday-csv")
    async def post_import_holiday_csv(
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:connectors:manage")),
    ) -> Response:
        try:
            if request.cookies.get("csrf_token") and not request.headers.get("X-CSRF-Token"):
                form_check = await parse_json_or_form_payload(request)
                enforce_csrf_double_submit(request, form_check)
                csv_bytes = str(form_check.get("csv_content") or "").encode("utf-8")
            else:
                enforce_csrf_double_submit(request, {})
                csv_bytes = await _extract_uploaded_bytes(request, "holiday_csv")

            tid = resolve_effective_tenant_id(request, ctx)
            rep = await svc.org_import_adapter.import_holiday_calendar_csv(tid, csv_bytes)
            return JSONResponse(status_code=200, content=rep.model_dump(mode="json"))
        except MailOrganizerError as exc:
            return mail_error_to_json_response(exc)
        except ValueError as exc:
            return JSONResponse(
                status_code=422,
                content={"error_code": "VALIDATION_ERROR", "http_status": 422, "message": str(exc)},
            )

    @router.post("/connectors/import/whatsapp-zip")
    @router.post(f"{ADMIN_APP_PREFIX}/connectors/import/whatsapp-zip")
    async def post_import_whatsapp_zip(
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:connectors:manage")),
    ) -> Response:
        try:
            ctype = (request.headers.get("content-type") or "").lower()
            if "multipart/form-data" in ctype:
                form = await request.form()
                enforce_csrf_double_submit(
                    request,
                    {"csrf_token": str(form.get("csrf_token") or "")},
                )
            else:
                enforce_csrf_double_submit(request, {})
            raw_zip = await _extract_uploaded_bytes(request, "whatsapp_zip")
            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)
            out = await svc.import_whatsapp_zip(
                tenant_id=tid,
                user_id=uid,
                raw_zip_bytes=raw_zip,
            )
            if prefers_html_redirect(request):
                return RedirectResponse(
                    url=f"{ADMIN_APP_PREFIX}/connectors",
                    status_code=303,
                )
            return JSONResponse(status_code=202, content=out)
        except WhatsAppZipSafetyError as exc:
            return JSONResponse(
                status_code=422,
                content={
                    "error_code": "WHATSAPP_ZIP_SAFETY_BLOCKED",
                    "http_status": 422,
                    "message": str(exc),
                },
            )
        except MailOrganizerError as exc:
            return mail_error_to_json_response(exc)

    # ── 3. Save `SERVICE_PAT` / `USER_OAUTH` Connector Config (`POST /connectors/{provider}` or `/configure`) ──
    @router.post("/connectors/{provider}")
    @router.post(f"{ADMIN_APP_PREFIX}/connectors/{{provider}}")
    async def post_save_connector_config(
        provider: str,
        request: Request,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:connectors:manage")),
    ) -> Response:
        try:
            payload = await parse_json_or_form_payload(request)
            enforce_csrf_double_submit(request, payload)
            eff_provider_raw = (
                str(payload.get("provider_key") or payload.get("provider") or "jira")
                if provider.strip().lower() == "configure"
                else provider
            )
            prv = _parse_provider(eff_provider_raw)
            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)

            auth_mode = ConnectorAuthMode(
                str(payload.get("auth_mode") or ConnectorAuthMode.USER_OAUTH.value).strip().upper()
            )
            sov_mode = SovereigntyMode(
                str(
                    payload.get("sovereignty_mode") or SovereigntyMode.PLATFORM_MANAGED.value
                ).strip().upper()
            )
            raw_scopes = payload.get("scopes")
            scopes_seq = (
                [str(s) for s in raw_scopes]
                if isinstance(raw_scopes, list)
                else (
                    [s.strip() for s in str(raw_scopes).split() if s.strip()]
                    if isinstance(raw_scopes, str) and raw_scopes.strip()
                    else None
                )
            )

            out = await svc.save_connector_configuration(
                tenant_id=tid,
                user_id=uid,
                provider=prv,
                auth_mode=auth_mode,
                base_url=str(payload["base_url"]) if payload.get("base_url") else None,
                client_id=str(payload["client_id"]) if payload.get("client_id") else None,
                client_secret=(
                    str(payload["client_secret"]) if payload.get("client_secret") else None
                ),
                webhook_secret=(
                    str(payload["webhook_secret"]) if payload.get("webhook_secret") else None
                ),
                sovereignty_mode=sov_mode,
                allow_shared_system1=coerce_bool(payload.get("allow_shared_system1"), True),
                is_enabled=coerce_bool(payload.get("is_enabled"), True),
                scopes=scopes_seq,
            )
            if prefers_html_redirect(request):
                return RedirectResponse(
                    url=f"{ADMIN_APP_PREFIX}/connectors",
                    status_code=303,
                )
            return JSONResponse(status_code=200, content=out)
        except MailOrganizerError as exc:
            return mail_error_to_json_response(exc)
        except ValueError as exc:
            msg = str(exc)
            code = (
                "CLOUD_DRIVE_PAT_FORBIDDEN"
                if "Cloud Drive provider" in msg
                else "VALIDATION_ERROR"
            )
            return JSONResponse(
                status_code=422,
                content={"error_code": code, "http_status": 422, "message": msg},
            )

    # ── 4. PKCE OAuth Start & Callback (`/integrations/mail-organizer/oauth/{provider}/{start,callback}`) ──
    @router.get("/integrations/mail-organizer/oauth/{provider}/start")
    @router.post("/integrations/mail-organizer/oauth/{provider}/start")
    async def oauth_pkce_start(
        provider: str,
        request: Request,
        redirect: bool = False,
        ctx: SecurityContext = Depends(require_mail_entitlement("mail:connectors:manage")),
    ) -> Response:
        try:
            prv = _parse_provider(provider)
            tid = resolve_effective_tenant_id(request, ctx)
            uid = resolve_principal_user_id(ctx)
            started = svc.start_pkce_oauth(tenant_id=tid, user_id=uid, provider=prv)
            if redirect:
                return RedirectResponse(url=started["authorize_url"], status_code=302)
            return JSONResponse(status_code=200, content=started)
        except ValueError as exc:
            return JSONResponse(
                status_code=422,
                content={"error_code": "INVALID_PROVIDER", "http_status": 422, "message": str(exc)},
            )

    @router.get("/integrations/mail-organizer/oauth/{provider}/callback")
    @router.post("/integrations/mail-organizer/oauth/{provider}/callback")
    async def oauth_pkce_callback(
        provider: str,
        request: Request,
        state: str | None = None,
        code: str | None = None,
    ) -> Response:
        try:
            prv = _parse_provider(provider)
            eff_state = state
            eff_code = code
            if request.method == "POST" and (not eff_state or not eff_code):
                body_data = await parse_json_or_form_payload(request)
                eff_state = eff_state or str(body_data.get("state") or "")
                eff_code = eff_code or str(body_data.get("code") or "")

            if not eff_code or not eff_code.strip():
                return JSONResponse(
                    status_code=422,
                    content={
                        "error_code": "MISSING_OAUTH_CODE",
                        "http_status": 422,
                        "message": "Authorization code is required.",
                    },
                )
            if not eff_state or not eff_state.strip():
                return JSONResponse(
                    status_code=403,
                    content={
                        "error_code": "MISSING_OAUTH_STATE",
                        "http_status": 403,
                        "message": "Signed PKCE state JWT is required.",
                    },
                )

            completed = await svc.complete_pkce_callback(
                provider=prv,
                state_jwt=eff_state,
                code=eff_code,
            )
            return JSONResponse(status_code=200, content=completed)
        except PermissionError as exc:
            return JSONResponse(
                status_code=403,
                content={
                    "error_code": "OAUTH_CALLBACK_DENIED",
                    "http_status": 403,
                    "message": str(exc),
                },
            )
        except ValueError as exc:
            return JSONResponse(
                status_code=422,
                content={"error_code": "VALIDATION_ERROR", "http_status": 422, "message": str(exc)},
            )

    # ── 5. External Integration Webhook Ingress (`POST /webhooks/integrations/{provider}`) ──
    @router.post("/webhooks/integrations/{provider}")
    async def post_external_integration_webhook(provider: str, request: Request) -> Response:
        try:
            prv = _parse_provider(provider)
            raw_body = await request.body()
            tid = (
                request.headers.get("X-Tenant-ID")
                or request.query_params.get("tenant_id")
                or "default_tenant"
            )
            uid_raw = request.query_params.get("user_id") or request.headers.get("X-User-ID") or "1"
            uid = int(uid_raw) if str(uid_raw).isdigit() else 1
            path_query = request.url.path + (
                f"?{request.url.query}" if request.url.query else ""
            )

            res = await svc.ingest_external_webhook(
                tenant_id=tid,
                user_id=uid,
                provider=prv,
                headers={k: v for k, v in request.headers.items()},
                raw_body=raw_body,
                method=request.method,
                url_path_query=path_query,
            )
            return JSONResponse(status_code=202, content=res)
        except PermissionError as exc:
            return JSONResponse(
                status_code=403,
                content={
                    "error_code": "WEBHOOK_SIGNATURE_INVALID",
                    "http_status": 403,
                    "message": str(exc),
                },
            )
        except ValueError as exc:
            return JSONResponse(
                status_code=422,
                content={"error_code": "INVALID_PROVIDER", "http_status": 422, "message": str(exc)},
            )

    return router


__all__ = [
    "PROVIDER_DEFAULT_CATEGORY",
    "PROVIDER_DEFAULT_SCOPES",
    "ConnectorHubSurfaceService",
    "create_connector_router",
]
