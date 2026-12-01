# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Reusable OAuth2/PKCE, `SERVICE_PAT`, Webhook (`HMAC` + `Atlassian JWT QSH`) & Circuit-Breaker Broker (`STEP_03B` § 1).

Level-1 (`platform_ext`) horizontal service (`ExternalOAuthAndWebhookPort`):
- Strictly ZERO imports from `mail_organizer_v1.storage`, `mail_organizer_v1.adapters`, or mail domain modules.
- Strictly ZERO direct `datetime.now()` / `datetime.utcnow()` calls (100% `ClockPort`-driven, including JWT `exp`/`nbf`).
- Dual credential resolution (`USER_OAUTH` per-user `DEK_work` vault tokens vs `SERVICE_PAT` `TenantVault` `TENANT_SECRET`),
  enforcing mandatory `USER_OAUTH` for all Cloud Drive providers (`google_drive`, `onedrive`, `sharepoint`, `dropbox`).
- Dual-mode webhook authentication: constant-time `HMAC-SHA256` (`hmac.compare_digest`) AND Atlassian Connect JWT
  (`HS256`/`RS256` via `PyJWT` + canonical Query String Hash `qsh`).
- Per-provider `3.5s` timeout circuit breaker tripping `OPEN` for `60s` after `5` consecutive `429/5xx/Timeout` failures,
  with `ClockPort`-driven `OPEN -> HALF_OPEN -> CLOSED` probe recovery.
"""

from __future__ import annotations

import asyncio
import base64
from collections import defaultdict
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
import hashlib
import hmac
import json
import secrets
from typing import Any, Final, TypeVar
from urllib.parse import parse_qsl, quote, urlencode, urlsplit
import uuid

import httpx
import jwt
from sqlalchemy import text
from sqlalchemy.orm import Session

from core_platform.app.config import settings
from core_platform.app.identity.magic_link import build_magic_link_url

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    ConnectorAuthMode,
    DekScope,
    ExternalProviderKey,
    OAuthHealthStatus,
    TenantKeyScope,
)
from mail_organizer_v1.contracts.errors import ConnectorCircuitOpenError
from mail_organizer_v1.contracts.ports import (
    ExternalOAuthAndWebhookPort,
    SovereignVaultPort,
    TenantOrgAndKnowledgePort,
)
from mail_organizer_v1.contracts.privacy import (
    AadCoordinates,
    TenantAadCoordinates,
    UnlockedVaultKeys,
)
from mail_organizer_v1.platform_ext.vault_pool import format_utc_iso, parse_utc_iso

T = TypeVar("T")

DEFAULT_CONNECTOR_TIMEOUT_SECONDS: Final[float] = 3.5
DEFAULT_CB_FAILURE_THRESHOLD: Final[int] = 5
DEFAULT_CB_COOLDOWN_SECONDS: Final[float] = 60.0
DEFAULT_PKCE_STATE_TTL_SECONDS: Final[int] = 600

CLOUD_DRIVE_PROVIDERS: Final[frozenset[ExternalProviderKey]] = frozenset(
    {
        ExternalProviderKey.GOOGLE_DRIVE,
        ExternalProviderKey.ONEDRIVE,
        ExternalProviderKey.SHAREPOINT,
        ExternalProviderKey.DROPBOX,
    }
)

_PROVIDER_AUTHORIZE_URLS: Final[dict[ExternalProviderKey, str]] = {
    ExternalProviderKey.GOOGLE_DRIVE: "https://accounts.google.com/o/oauth2/v2/auth",
    ExternalProviderKey.GOOGLE_CALENDAR: "https://accounts.google.com/o/oauth2/v2/auth",
    ExternalProviderKey.ONEDRIVE: "https://login.microsoftonline.com/common/oauth2/v2.0/authorize",
    ExternalProviderKey.SHAREPOINT: "https://login.microsoftonline.com/common/oauth2/v2.0/authorize",
    ExternalProviderKey.DROPBOX: "https://www.dropbox.com/oauth2/authorize",
    ExternalProviderKey.JIRA: "https://auth.atlassian.com/authorize",
    ExternalProviderKey.CONFLUENCE: "https://auth.atlassian.com/authorize",
    ExternalProviderKey.LINEAR: "https://linear.app/oauth/authorize",
    ExternalProviderKey.ASANA: "https://app.asana.com/-/oauth_authorize",
    ExternalProviderKey.CLICKUP: "https://app.clickup.com/api",
    ExternalProviderKey.SALESFORCE: "https://login.salesforce.com/services/oauth2/authorize",
    ExternalProviderKey.HUBSPOT: "https://app.hubspot.com/oauth/authorize",
    ExternalProviderKey.ZOHO_CRM: "https://accounts.zoho.com/oauth/v2/auth",
    ExternalProviderKey.PIPEDRIVE: "https://oauth.pipedrive.com/oauth/authorize",
    ExternalProviderKey.NOTION: "https://api.notion.com/v1/oauth/authorize",
}

_PROVIDER_TOKEN_URLS: Final[dict[ExternalProviderKey, str]] = {
    ExternalProviderKey.GOOGLE_DRIVE: "https://oauth2.googleapis.com/token",
    ExternalProviderKey.GOOGLE_CALENDAR: "https://oauth2.googleapis.com/token",
    ExternalProviderKey.ONEDRIVE: "https://login.microsoftonline.com/common/oauth2/v2.0/token",
    ExternalProviderKey.SHAREPOINT: "https://login.microsoftonline.com/common/oauth2/v2.0/token",
    ExternalProviderKey.DROPBOX: "https://api.dropboxapi.com/oauth2/token",
    ExternalProviderKey.JIRA: "https://auth.atlassian.com/oauth/token",
    ExternalProviderKey.CONFLUENCE: "https://auth.atlassian.com/oauth/token",
    ExternalProviderKey.LINEAR: "https://api.linear.app/oauth/token",
    ExternalProviderKey.ASANA: "https://app.asana.com/-/oauth_token",
    ExternalProviderKey.CLICKUP: "https://api.clickup.com/api/v2/oauth/token",
    ExternalProviderKey.SALESFORCE: "https://login.salesforce.com/services/oauth2/token",
    ExternalProviderKey.HUBSPOT: "https://api.hubapi.com/oauth/v1/token",
    ExternalProviderKey.ZOHO_CRM: "https://accounts.zoho.com/oauth/v2/token",
    ExternalProviderKey.PIPEDRIVE: "https://oauth.pipedrive.com/oauth/token",
    ExternalProviderKey.NOTION: "https://api.notion.com/v1/oauth/token",
}

_HMAC_SIGNATURE_HEADERS: Final[tuple[str, ...]] = (
    "x-hub-signature-256",
    "linear-signature",
    "x-hook-signature",
    "x-clickup-signature",
    "x-webhook-signature-256",
    "x-signature-256",
    "x-zoho-webhook-signature",
    "x-hubspot-signature-256",
)

_USER_CONNECTOR_ACCOUNTS_DDL: Final[str] = """
CREATE TABLE IF NOT EXISTS mo2_user_connector_accounts (
    account_id TEXT NOT NULL PRIMARY KEY,
    provider_key TEXT NOT NULL,
    account_label_enc TEXT NOT NULL,
    oauth_tokens_enc TEXT NOT NULL,
    granted_scopes_enc TEXT NOT NULL,
    token_expires_utc TEXT,
    sync_cursor_enc TEXT,
    status TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL,
    CONSTRAINT uq_mo2_user_conn_provider_key UNIQUE (provider_key)
);
""".strip()


class CircuitState(StrEnum):
    """Per-provider circuit breaker states."""

    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class OAuthReauthRequiredError(PermissionError):
    """Raised when per-user OAuth credentials are unlinked, revoked, or require re-authorization."""

    def __init__(
        self,
        message: str,
        *,
        provider: ExternalProviderKey,
        oauth_status: OAuthHealthStatus = OAuthHealthStatus.REAUTH_REQUIRED,
        reauth_magic_link_url: str | None = None,
    ) -> None:
        super().__init__(message)
        self.provider: ExternalProviderKey = provider
        self.oauth_status: OAuthHealthStatus = oauth_status
        self.reauth_magic_link_url: str | None = reauth_magic_link_url


@dataclass
class _PkcePendingChallenge:
    code_verifier: str
    tenant_id: str
    user_id: int
    provider: ExternalProviderKey
    scopes: tuple[str, ...]
    expires_utc: datetime


@dataclass
class _CircuitBreakerSlot:
    consecutive_failures: int = 0
    opened_until_utc: datetime | None = None
    half_open_probe_in_flight: bool = False
    transitions: list[CircuitState] = field(default_factory=lambda: [CircuitState.CLOSED])

    def record_transition(self, target: CircuitState) -> None:
        if not self.transitions or self.transitions[-1] != target:
            self.transitions.append(target)


def _pkce_s256_challenge(code_verifier: str) -> str:
    digest = hashlib.sha256(code_verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def _rfc3986_encode(value: str) -> str:
    return quote(value, safe="-_.~")


def compute_atlassian_qsh(method: str, url_path_query: str) -> str:
    """Compute canonical Atlassian Connect Query String Hash (`qsh`).

    Formula (`STEP_03B` § 1.2):
        `sha256(f"{method.upper()}&{canonical_path}&{canonical_query}")`
    """
    split = urlsplit(url_path_query.strip() or "/")
    raw_path = split.path or "/"
    if not raw_path.startswith("/"):
        raw_path = f"/{raw_path}"
    if len(raw_path) > 1 and raw_path.endswith("/"):
        raw_path = raw_path.rstrip("/")
    canonical_path = raw_path.replace("&", "%26")

    grouped: dict[str, list[str]] = defaultdict(list)
    for key, val in parse_qsl(split.query, keep_blank_values=True):
        if key == "jwt":
            continue
        grouped[_rfc3986_encode(key)].append(_rfc3986_encode(val))

    sorted_parts: list[str] = []
    for enc_key in sorted(grouped.keys()):
        sorted_vals = ",".join(sorted(grouped[enc_key]))
        sorted_parts.append(f"{enc_key}={sorted_vals}")
    canonical_query = "&".join(sorted_parts)

    canonical_request = f"{method.strip().upper()}&{canonical_path}&{canonical_query}"
    return hashlib.sha256(canonical_request.encode("utf-8")).hexdigest()


def _extract_hmac_signature(headers: Mapping[str, str]) -> str | None:
    lower_map = {k.strip().lower(): v.strip() for k, v in headers.items() if k.strip()}
    for hdr_name in _HMAC_SIGNATURE_HEADERS:
        val = lower_map.get(hdr_name)
        if val:
            return val
    return None


def _verify_hmac_sha256_value(signature_header: str, raw_body: bytes, secret: str) -> bool:
    clean_secret = secret.strip()
    if not clean_secret:
        return False
    candidate = signature_header.strip()
    if candidate.lower().startswith("sha256="):
        candidate = candidate[7:].strip()
    elif candidate.lower().startswith("v0="):
        candidate = candidate[3:].strip()
    candidate_lower = candidate.lower()
    if len(candidate_lower) != 64 or any(c not in "0123456789abcdef" for c in candidate_lower):
        return False
    expected_hex = hmac.new(
        clean_secret.encode("utf-8"),
        raw_body,
        hashlib.sha256,
    ).hexdigest()
    return hmac.compare_digest(candidate_lower, expected_hex)


def _extract_atlassian_jwt(headers: Mapping[str, str], url_path_query: str) -> str | None:
    lower_map = {k.strip().lower(): v.strip() for k, v in headers.items() if k.strip()}
    auth_val = lower_map.get("authorization", "")
    if auth_val.lower().startswith("jwt "):
        tok = auth_val[4:].strip()
        if tok:
            return tok
    if auth_val.lower().startswith("bearer "):
        tok = auth_val[7:].strip()
        if tok.count(".") == 2:
            return tok
    alt_hdr = lower_map.get("x-atlassian-token-jwt", "")
    if alt_hdr:
        return alt_hdr

    split = urlsplit(url_path_query.strip())
    for key, val in parse_qsl(split.query, keep_blank_values=False):
        if key == "jwt" and val.strip():
            return val.strip()
    return None


def _is_circuit_trip_exception(exc: BaseException) -> bool:
    """Return True only for upstream outage/rate-limit/timeout errors (`429`, `5xx`, `Timeout`, network)."""
    if isinstance(exc, (asyncio.TimeoutError, TimeoutError, httpx.TimeoutException, httpx.TransportError)):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        code = exc.response.status_code
        return code in {408, 429} or code >= 500
    return False


class ExternalOAuthAndWebhookBroker:
    """Level-1 OAuth2/PKCE, `SERVICE_PAT`, dual webhook verifier & `3.5s` circuit breaker (`ExternalOAuthAndWebhookPort`)."""

    def __init__(
        self,
        *,
        vault_pool: SovereignVaultPort | None = None,
        tenant_service: TenantOrgAndKnowledgePort | None = None,
        http_client: httpx.AsyncClient | None = None,
        clock: ClockPort | None = None,
        redirect_base_url: str = "https://app.mailorganizer.local/oauth/callback",
        state_signing_secret: str | None = None,
        default_client_id: str = "mo2_default_client_id",
        default_client_secret: str = "",
        timeout_seconds: float = DEFAULT_CONNECTOR_TIMEOUT_SECONDS,
        failure_threshold: int = DEFAULT_CB_FAILURE_THRESHOLD,
        cooldown_seconds: float = DEFAULT_CB_COOLDOWN_SECONDS,
        refresh_skew_seconds: float = 0.0,
        status_callback: (
            Callable[[str, int, ExternalProviderKey, OAuthHealthStatus], None] | None
        ) = None,
    ) -> None:
        self._vault_pool = vault_pool
        self._tenant_service = tenant_service
        self._external_client = http_client
        self._shared_client: httpx.AsyncClient | None = None
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._redirect_base_url = redirect_base_url.rstrip("/")
        self._state_secret: str = (
            state_signing_secret.strip()
            if state_signing_secret and state_signing_secret.strip()
            else (settings.JWT_SECRET_KEY or "mo2_pkce_state_secret_v1")
        )
        self._default_client_id = default_client_id
        self._default_client_secret = default_client_secret
        self._timeout_seconds = max(0.05, float(timeout_seconds))
        self._failure_threshold = max(1, int(failure_threshold))
        self._cooldown_seconds = max(1.0, float(cooldown_seconds))
        self._refresh_skew_seconds = max(0.0, float(refresh_skew_seconds))
        self._status_callback = status_callback

        self._pkce_challenges: dict[str, _PkcePendingChallenge] = {}
        self._consumed_state_jtis: set[str] = set()
        self._breakers: dict[ExternalProviderKey, _CircuitBreakerSlot] = {}
        self._oauth_transitions: dict[tuple[str, int, ExternalProviderKey], list[OAuthHealthStatus]] = (
            defaultdict(list)
        )
        self._last_reauth_links: dict[tuple[str, int, ExternalProviderKey], str] = {}
        self._provider_token_url_overrides: dict[ExternalProviderKey, str] = {}
        self._provider_authorize_url_overrides: dict[ExternalProviderKey, str] = {}

    def _client(self) -> httpx.AsyncClient:
        if self._external_client is not None:
            return self._external_client
        if self._shared_client is None:
            self._shared_client = httpx.AsyncClient(timeout=self._timeout_seconds)
        return self._shared_client

    async def aclose(self) -> None:
        """Close the broker-owned `httpx.AsyncClient` if allocated."""
        if self._shared_client is not None:
            await self._shared_client.aclose()
            self._shared_client = None

    def set_provider_endpoints(
        self,
        provider: ExternalProviderKey,
        *,
        authorize_url: str | None = None,
        token_url: str | None = None,
    ) -> None:
        """Configure custom or simulator OAuth2 authorize/token endpoints for `provider`."""
        if authorize_url is not None and authorize_url.strip():
            self._provider_authorize_url_overrides[provider] = authorize_url.strip()
        if token_url is not None and token_url.strip():
            self._provider_token_url_overrides[provider] = token_url.strip()

    def get_oauth_transitions(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
    ) -> tuple[OAuthHealthStatus, ...]:
        return tuple(self._oauth_transitions.get((tenant_id.strip(), user_id, provider), ()))

    def get_last_reauth_link(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
    ) -> str | None:
        return self._last_reauth_links.get((tenant_id.strip(), user_id, provider))

    def _record_oauth_status(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        status: OAuthHealthStatus,
    ) -> None:
        key = (tenant_id.strip(), user_id, provider)
        seq = self._oauth_transitions[key]
        if not seq or seq[-1] != status:
            seq.append(status)
        if self._status_callback is not None:
            self._status_callback(tenant_id.strip(), user_id, provider, status)

    # ========================================================================
    # 1. OAuth2 PKCE Authorize URL & Callback Exchange
    # ========================================================================

    def build_pkce_authorize_url(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        scopes: list[str],
    ) -> str:
        """Generate S256 PKCE challenge + signed `state_jwt` and return provider authorize URL."""
        clean_tid = tenant_id.strip()
        if not clean_tid or user_id <= 0:
            raise ValueError("build_pkce_authorize_url requires non-empty tenant_id and positive user_id.")

        now_utc = self._clock.now_utc()
        expires_utc = now_utc + timedelta(seconds=DEFAULT_PKCE_STATE_TTL_SECONDS)
        jti = uuid.uuid4().hex
        code_verifier = secrets.token_urlsafe(48)
        code_challenge = _pkce_s256_challenge(code_verifier)
        norm_scopes = tuple(dict.fromkeys(s.strip() for s in scopes if s.strip()))

        self._pkce_challenges[jti] = _PkcePendingChallenge(
            code_verifier=code_verifier,
            tenant_id=clean_tid,
            user_id=user_id,
            provider=provider,
            scopes=norm_scopes,
            expires_utc=expires_utc,
        )

        state_claims: dict[str, Any] = {
            "jti": jti,
            "tid": clean_tid,
            "uid": user_id,
            "prv": provider.value,
            "scp": list(norm_scopes),
            "iat": int(now_utc.timestamp()),
            "exp": int(expires_utc.timestamp()),
        }
        state_jwt = jwt.encode(state_claims, self._state_secret, algorithm="HS256")

        auth_base = self._provider_authorize_url_overrides.get(
            provider,
            _PROVIDER_AUTHORIZE_URLS.get(provider, f"https://oauth.{provider.value}.local/authorize"),
        )
        redirect_uri = f"{self._redirect_base_url}/{provider.value}"
        query_params: dict[str, str] = {
            "response_type": "code",
            "client_id": self._default_client_id,
            "redirect_uri": redirect_uri,
            "scope": " ".join(norm_scopes),
            "state": state_jwt,
            "code_challenge": code_challenge,
            "code_challenge_method": "S256",
        }
        if provider in {ExternalProviderKey.GOOGLE_DRIVE, ExternalProviderKey.GOOGLE_CALENDAR}:
            query_params["access_type"] = "offline"
            query_params["prompt"] = "consent"

        return f"{auth_base}?{urlencode(query_params)}"

    async def exchange_callback_and_store(
        self,
        state_jwt: str,
        code: str,
        now_utc: datetime,
    ) -> str:
        """Validate `state_jwt` & PKCE verifier, exchange authorization `code`, and store in user vault."""
        clean_code = code.strip()
        if not clean_code:
            raise ValueError("Authorization code must not be empty.")

        try:
            claims = jwt.decode(
                state_jwt.strip(),
                self._state_secret,
                algorithms=["HS256"],
                options={"verify_exp": False, "verify_iat": False, "verify_nbf": False},
            )
        except jwt.PyJWTError as exc:
            raise PermissionError(f"Invalid OAuth PKCE state JWT signature: {exc}") from exc

        jti = str(claims.get("jti", "")).strip()
        exp_ts = float(claims.get("exp", 0))
        if not jti or now_utc.timestamp() >= exp_ts:
            raise PermissionError("OAuth PKCE state JWT has expired.")
        if jti in self._consumed_state_jtis:
            raise PermissionError("OAuth PKCE state JWT replay rejected.")

        pending = self._pkce_challenges.pop(jti, None)
        if pending is None or now_utc >= pending.expires_utc:
            raise PermissionError("OAuth PKCE challenge not found or expired.")
        self._consumed_state_jtis.add(jti)

        tenant_id = pending.tenant_id
        user_id = pending.user_id
        provider = pending.provider

        client_id = self._default_client_id
        client_secret = self._default_client_secret
        if self._tenant_service is not None:
            cfg = await self._tenant_service.get_connector_config(tenant_id, provider)
            if cfg is not None:
                if not cfg.is_enabled:
                    raise PermissionError(f"Connector '{provider.value}' is disabled for tenant '{tenant_id}'.")
                if cfg.client_id:
                    client_id = cfg.client_id
                if cfg.client_secret:
                    client_secret = cfg.client_secret

        token_url = self._provider_token_url_overrides.get(
            provider,
            _PROVIDER_TOKEN_URLS.get(provider, f"https://oauth.{provider.value}.local/token"),
        )
        redirect_uri = f"{self._redirect_base_url}/{provider.value}"

        async def _exchange_http() -> dict[str, Any]:
            resp = await self._client().post(
                token_url,
                data={
                    "grant_type": "authorization_code",
                    "code": clean_code,
                    "redirect_uri": redirect_uri,
                    "client_id": client_id,
                    "client_secret": client_secret,
                    "code_verifier": pending.code_verifier,
                },
                headers={"Accept": "application/json"},
            )
            resp.raise_for_status()
            body = resp.json()
            return body if isinstance(body, dict) else {}

        token_payload = await self.call_with_circuit_breaker(provider, _exchange_http)
        access_token = str(token_payload.get("access_token", "")).strip()
        if not access_token:
            raise PermissionError(f"OAuth token exchange for '{provider.value}' returned no access_token.")

        refresh_token_raw = token_payload.get("refresh_token")
        refresh_token = str(refresh_token_raw).strip() if refresh_token_raw else None
        expires_in_raw = token_payload.get("expires_in")
        token_expires_utc = (
            now_utc + timedelta(seconds=int(expires_in_raw))
            if isinstance(expires_in_raw, (int, float)) and expires_in_raw > 0
            else None
        )
        account_label = str(
            token_payload.get("account_label")
            or token_payload.get("email")
            or f"{provider.value}:{user_id}"
        )

        account_id = await self.upsert_user_oauth_account(
            tenant_id=tenant_id,
            user_id=user_id,
            provider=provider,
            access_token=access_token,
            refresh_token=refresh_token,
            scopes=pending.scopes,
            account_label=account_label,
            token_expires_utc=token_expires_utc,
            status=OAuthHealthStatus.LINKED,
            now_utc=now_utc,
        )
        return account_id

    # ========================================================================
    # 2. Dual Credential Resolution (`USER_OAUTH` vs `SERVICE_PAT`)
    # ========================================================================

    @staticmethod
    def _extract_vault_keys(handle: Any) -> UnlockedVaultKeys:
        keys_obj = getattr(handle, "keys", None)
        if not isinstance(keys_obj, UnlockedVaultKeys):
            raise RuntimeError("VaultSessionHandle did not expose UnlockedVaultKeys.")
        return keys_obj

    async def upsert_user_oauth_account(
        self,
        *,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        access_token: str,
        refresh_token: str | None = None,
        scopes: Sequence[str] = (),
        account_label: str = "",
        token_expires_utc: datetime | None = None,
        sync_cursor: str | None = None,
        status: OAuthHealthStatus = OAuthHealthStatus.LINKED,
        now_utc: datetime | None = None,
    ) -> str:
        """Persist `DEK_work`-encrypted OAuth credentials in `mo2_user_connector_accounts`."""
        if self._vault_pool is None:
            raise RuntimeError("SovereignVaultPort is required to store per-user OAuth accounts.")
        clean_tid = tenant_id.strip()
        ts = now_utc if now_utc is not None else self._clock.now_utc()
        oauth_dict: dict[str, Any] = {"access_token": access_token.strip()}
        if refresh_token is not None and refresh_token.strip():
            oauth_dict["refresh_token"] = refresh_token.strip()

        async with self._vault_pool.acquire_user_session(clean_tid, user_id, write=True) as handle:
            session: Session = handle.session
            session.execute(text(_USER_CONNECTOR_ACCOUNTS_DDL))
            keys = self._extract_vault_keys(handle)

            existing = session.execute(
                text(
                    "SELECT account_id FROM mo2_user_connector_accounts WHERE provider_key = :prv"
                ),
                {"prv": provider.value},
            ).fetchone()
            acc_id = str(existing[0]) if existing is not None else str(uuid.uuid4())

            label_enc = self._vault_pool.encrypt_text(
                account_label or f"{provider.value}:{user_id}",
                AadCoordinates(
                    tenant_id=clean_tid,
                    user_id=user_id,
                    table_name="mo2_user_connector_accounts",
                    row_pk=acc_id,
                    column_name="account_label_enc",
                    dek_scope=DekScope.WORK,
                ),
                keys,
            )
            tokens_enc = self._vault_pool.encrypt_text(
                json.dumps(oauth_dict, separators=(",", ":")),
                AadCoordinates(
                    tenant_id=clean_tid,
                    user_id=user_id,
                    table_name="mo2_user_connector_accounts",
                    row_pk=acc_id,
                    column_name="oauth_tokens_enc",
                    dek_scope=DekScope.WORK,
                ),
                keys,
            )
            scopes_enc = self._vault_pool.encrypt_text(
                json.dumps(list(scopes), separators=(",", ":")),
                AadCoordinates(
                    tenant_id=clean_tid,
                    user_id=user_id,
                    table_name="mo2_user_connector_accounts",
                    row_pk=acc_id,
                    column_name="granted_scopes_enc",
                    dek_scope=DekScope.WORK,
                ),
                keys,
            )
            cursor_enc = (
                self._vault_pool.encrypt_text(
                    sync_cursor,
                    AadCoordinates(
                        tenant_id=clean_tid,
                        user_id=user_id,
                        table_name="mo2_user_connector_accounts",
                        row_pk=acc_id,
                        column_name="sync_cursor_enc",
                        dek_scope=DekScope.WORK,
                    ),
                    keys,
                )
                if sync_cursor is not None
                else None
            )
            exp_iso = format_utc_iso(token_expires_utc) if token_expires_utc is not None else None
            upd_iso = format_utc_iso(ts)

            if existing is None:
                session.execute(
                    text(
                        """
                        INSERT INTO mo2_user_connector_accounts (
                            account_id, provider_key, account_label_enc,
                            oauth_tokens_enc, granted_scopes_enc,
                            token_expires_utc, sync_cursor_enc, status, updated_at_utc
                        ) VALUES (
                            :aid, :prv, :lbl,
                            :toks, :scps,
                            :exp, :cur, :st, :upd
                        )
                        """
                    ),
                    {
                        "aid": acc_id,
                        "prv": provider.value,
                        "lbl": label_enc,
                        "toks": tokens_enc,
                        "scps": scopes_enc,
                        "exp": exp_iso,
                        "cur": cursor_enc,
                        "st": status.value,
                        "upd": upd_iso,
                    },
                )
            else:
                session.execute(
                    text(
                        """
                        UPDATE mo2_user_connector_accounts
                        SET account_label_enc = :lbl,
                            oauth_tokens_enc = :toks,
                            granted_scopes_enc = :scps,
                            token_expires_utc = :exp,
                            sync_cursor_enc = COALESCE(:cur, sync_cursor_enc),
                            status = :st,
                            updated_at_utc = :upd
                        WHERE account_id = :aid
                        """
                    ),
                    {
                        "aid": acc_id,
                        "lbl": label_enc,
                        "toks": tokens_enc,
                        "scps": scopes_enc,
                        "exp": exp_iso,
                        "cur": cursor_enc,
                        "st": status.value,
                        "upd": upd_iso,
                    },
                )

        self._record_oauth_status(clean_tid, user_id, provider, status)
        return acc_id

    async def get_valid_access_token(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        now_utc: datetime,
    ) -> str:
        """Resolve `USER_OAUTH` (`DEK_work` + refresh) vs `SERVICE_PAT` (`TenantVault` `TENANT_SECRET`)."""
        clean_tid = tenant_id.strip()
        cfg = (
            await self._tenant_service.get_connector_config(clean_tid, provider)
            if self._tenant_service is not None
            else None
        )
        if cfg is not None and not cfg.is_enabled:
            raise PermissionError(
                f"Connector '{provider.value}' is disabled for tenant '{clean_tid}'."
            )

        # HARD ACL RULE (`STEP_03B` § 1.1): Cloud Drive ALWAYS requires per-user USER_OAUTH!
        if provider in CLOUD_DRIVE_PROVIDERS:
            if cfg is not None and cfg.auth_mode == ConnectorAuthMode.SERVICE_PAT:
                raise PermissionError(
                    f"Cloud Drive provider '{provider.value}' strictly requires USER_OAUTH "
                    "credentials so personal file ACLs are respected; SERVICE_PAT is forbidden."
                )
            return await self._resolve_or_refresh_user_oauth(
                clean_tid,
                user_id,
                provider,
                now_utc,
                client_id=(cfg.client_id if cfg and cfg.client_id else self._default_client_id),
                client_secret=(
                    cfg.client_secret if cfg and cfg.client_secret else self._default_client_secret
                ),
            )

        # Workspace-wide `SERVICE_PAT` path (`KnowledgeWiki` / `PM_TRACKER` / `CRM_SYSTEM`)
        if cfg is not None and cfg.auth_mode == ConnectorAuthMode.SERVICE_PAT:
            raw_pat = (cfg.client_secret or "").strip()
            if not raw_pat:
                raise PermissionError(
                    f"SERVICE_PAT connector '{provider.value}' has no client_secret configured."
                )
            if raw_pat.startswith("MO2T:v1:S:") and self._vault_pool is not None:
                raw_pat = self._vault_pool.decrypt_tenant_text(
                    raw_pat,
                    TenantAadCoordinates(
                        tenant_id=clean_tid,
                        table_name="mo2_tenant_connector_configs",
                        row_pk=cfg.config_id,
                        column_name="client_secret_enc",
                        key_scope=TenantKeyScope.TENANT_SECRET,
                    ),
                ).strip()
            self._record_oauth_status(clean_tid, user_id, provider, OAuthHealthStatus.LINKED)
            return raw_pat

        # Per-user `USER_OAUTH` path under user `write_lock`
        return await self._resolve_or_refresh_user_oauth(
            clean_tid,
            user_id,
            provider,
            now_utc,
            client_id=(cfg.client_id if cfg and cfg.client_id else self._default_client_id),
            client_secret=(
                cfg.client_secret if cfg and cfg.client_secret else self._default_client_secret
            ),
        )

    async def _resolve_or_refresh_user_oauth(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        now_utc: datetime,
        *,
        client_id: str,
        client_secret: str,
    ) -> str:
        if self._vault_pool is None:
            raise PermissionError(
                f"SovereignVaultPort is not configured for USER_OAUTH provider '{provider.value}'."
            )
        if user_id <= 0:
            raise PermissionError(
                f"USER_OAUTH provider '{provider.value}' requires a positive user_id (got {user_id})."
            )

        transient_refresh_exc: BaseException | None = None
        reauth_err: OAuthReauthRequiredError | None = None
        resolved_token: str = ""

        async with self._vault_pool.acquire_user_session(tenant_id, user_id, write=True) as handle:
            session: Session = handle.session
            session.execute(text(_USER_CONNECTOR_ACCOUNTS_DDL))
            keys = self._extract_vault_keys(handle)

            row = session.execute(
                text(
                    """
                    SELECT account_id, oauth_tokens_enc, token_expires_utc, status
                    FROM mo2_user_connector_accounts
                    WHERE provider_key = :prv
                    """
                ),
                {"prv": provider.value},
            ).fetchone()

            if row is None:
                self._record_oauth_status(tenant_id, user_id, provider, OAuthHealthStatus.UNLINKED)
                raise OAuthReauthRequiredError(
                    f"No USER_OAUTH account linked for '{provider.value}' (user_id={user_id}).",
                    provider=provider,
                    oauth_status=OAuthHealthStatus.UNLINKED,
                )

            acc_id = str(row[0])
            tokens_enc = str(row[1])
            exp_iso_raw = str(row[2]) if row[2] is not None else None
            current_status = OAuthHealthStatus(str(row[3]))

            if current_status == OAuthHealthStatus.UNLINKED:
                self._record_oauth_status(tenant_id, user_id, provider, OAuthHealthStatus.UNLINKED)
                raise OAuthReauthRequiredError(
                    f"USER_OAUTH account for '{provider.value}' is UNLINKED.",
                    provider=provider,
                    oauth_status=OAuthHealthStatus.UNLINKED,
                )

            if current_status == OAuthHealthStatus.REAUTH_REQUIRED:
                self._record_oauth_status(
                    tenant_id, user_id, provider, OAuthHealthStatus.REAUTH_REQUIRED
                )
                raise OAuthReauthRequiredError(
                    f"USER_OAUTH account for '{provider.value}' requires re-authorization.",
                    provider=provider,
                    oauth_status=OAuthHealthStatus.REAUTH_REQUIRED,
                    reauth_magic_link_url=self.get_last_reauth_link(tenant_id, user_id, provider),
                )

            tokens_json = self._vault_pool.decrypt_text(
                tokens_enc,
                AadCoordinates(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    table_name="mo2_user_connector_accounts",
                    row_pk=acc_id,
                    column_name="oauth_tokens_enc",
                    dek_scope=DekScope.WORK,
                ),
                keys,
            )
            tokens_dict = json.loads(tokens_json)
            access_token = str(tokens_dict.get("access_token", "")).strip()
            refresh_token = str(tokens_dict.get("refresh_token", "")).strip() or None
            exp_dt = parse_utc_iso(exp_iso_raw) if exp_iso_raw else None

            needs_refresh = (
                not access_token
                or current_status == OAuthHealthStatus.TOKEN_EXPIRED
                or (
                    exp_dt is not None
                    and exp_dt <= now_utc + timedelta(seconds=self._refresh_skew_seconds)
                )
            )
            if not needs_refresh:
                self._record_oauth_status(tenant_id, user_id, provider, OAuthHealthStatus.LINKED)
                return access_token

            # Token is expired -> record TOKEN_EXPIRED transition first
            self._record_oauth_status(tenant_id, user_id, provider, OAuthHealthStatus.TOKEN_EXPIRED)
            session.execute(
                text(
                    """
                    UPDATE mo2_user_connector_accounts
                    SET status = :st, updated_at_utc = :upd
                    WHERE account_id = :aid
                    """
                ),
                {
                    "st": OAuthHealthStatus.TOKEN_EXPIRED.value,
                    "upd": format_utc_iso(now_utc),
                    "aid": acc_id,
                },
            )

            if not refresh_token:
                magic_url = build_magic_link_url(
                    user_id=str(user_id),
                    phone_number="+910000000000",
                    tenant_id=tenant_id,
                )
                self._last_reauth_links[(tenant_id, user_id, provider)] = magic_url
                self._record_oauth_status(
                    tenant_id, user_id, provider, OAuthHealthStatus.REAUTH_REQUIRED
                )
                session.execute(
                    text(
                        """
                        UPDATE mo2_user_connector_accounts
                        SET status = :st, updated_at_utc = :upd
                        WHERE account_id = :aid
                        """
                    ),
                    {
                        "st": OAuthHealthStatus.REAUTH_REQUIRED.value,
                        "upd": format_utc_iso(now_utc),
                        "aid": acc_id,
                    },
                )
                reauth_err = OAuthReauthRequiredError(
                    f"Expired USER_OAUTH token for '{provider.value}' has no refresh_token.",
                    provider=provider,
                    oauth_status=OAuthHealthStatus.REAUTH_REQUIRED,
                    reauth_magic_link_url=magic_url,
                )
            else:
                token_url = self._provider_token_url_overrides.get(
                    provider,
                    _PROVIDER_TOKEN_URLS.get(provider, f"https://oauth.{provider.value}.local/token"),
                )

                async def _refresh_http() -> httpx.Response:
                    return await self._client().post(
                        token_url,
                        data={
                            "grant_type": "refresh_token",
                            "refresh_token": refresh_token,
                            "client_id": client_id,
                            "client_secret": client_secret,
                        },
                        headers={"Accept": "application/json"},
                    )

                try:
                    resp = await self.call_with_circuit_breaker(provider, _refresh_http)
                    if resp.status_code == 200:
                        body = resp.json()
                        new_access = (
                            str(body.get("access_token", "")).strip()
                            if isinstance(body, dict)
                            else ""
                        )
                        if not new_access:
                            raise ValueError("Refresh response missing access_token")
                        new_refresh = (
                            str(body["refresh_token"]).strip()
                            if isinstance(body, dict) and body.get("refresh_token")
                            else refresh_token
                        )
                        expires_in = (
                            int(body["expires_in"])
                            if isinstance(body, dict)
                            and isinstance(body.get("expires_in"), (int, float))
                            and body["expires_in"] > 0
                            else 3600
                        )
                        new_exp_utc = now_utc + timedelta(seconds=expires_in)
                        updated_tokens: dict[str, Any] = {
                            **tokens_dict,
                            "access_token": new_access,
                            "refresh_token": new_refresh,
                        }
                        new_tokens_enc = self._vault_pool.encrypt_text(
                            json.dumps(updated_tokens, separators=(",", ":")),
                            AadCoordinates(
                                tenant_id=tenant_id,
                                user_id=user_id,
                                table_name="mo2_user_connector_accounts",
                                row_pk=acc_id,
                                column_name="oauth_tokens_enc",
                                dek_scope=DekScope.WORK,
                            ),
                            keys,
                        )
                        session.execute(
                            text(
                                """
                                UPDATE mo2_user_connector_accounts
                                SET oauth_tokens_enc = :toks,
                                    token_expires_utc = :exp,
                                    status = :st,
                                    updated_at_utc = :upd
                                WHERE account_id = :aid
                                """
                            ),
                            {
                                "toks": new_tokens_enc,
                                "exp": format_utc_iso(new_exp_utc),
                                "st": OAuthHealthStatus.LINKED.value,
                                "upd": format_utc_iso(now_utc),
                                "aid": acc_id,
                            },
                        )
                        self._record_oauth_status(
                            tenant_id, user_id, provider, OAuthHealthStatus.LINKED
                        )
                        resolved_token = new_access
                    else:
                        # Permanent 400/401/403 invalid_grant / revoked refresh token -> REAUTH_REQUIRED
                        magic_url = build_magic_link_url(
                            user_id=str(user_id),
                            phone_number="+910000000000",
                            tenant_id=tenant_id,
                        )
                        self._last_reauth_links[(tenant_id, user_id, provider)] = magic_url
                        self._record_oauth_status(
                            tenant_id, user_id, provider, OAuthHealthStatus.REAUTH_REQUIRED
                        )
                        session.execute(
                            text(
                                """
                                UPDATE mo2_user_connector_accounts
                                SET status = :st, updated_at_utc = :upd
                                WHERE account_id = :aid
                                """
                            ),
                            {
                                "st": OAuthHealthStatus.REAUTH_REQUIRED.value,
                                "upd": format_utc_iso(now_utc),
                                "aid": acc_id,
                            },
                        )
                        reauth_err = OAuthReauthRequiredError(
                            f"OAuth refresh rejected with HTTP {resp.status_code} for '{provider.value}'.",
                            provider=provider,
                            oauth_status=OAuthHealthStatus.REAUTH_REQUIRED,
                            reauth_magic_link_url=magic_url,
                        )
                except (ConnectorCircuitOpenError, BaseException) as exc:
                    if isinstance(exc, ConnectorCircuitOpenError) or _is_circuit_trip_exception(exc):
                        # Commit TOKEN_EXPIRED state cleanly without flipping to REAUTH_REQUIRED
                        transient_refresh_exc = exc
                    else:
                        magic_url = build_magic_link_url(
                            user_id=str(user_id),
                            phone_number="+910000000000",
                            tenant_id=tenant_id,
                        )
                        self._last_reauth_links[(tenant_id, user_id, provider)] = magic_url
                        self._record_oauth_status(
                            tenant_id, user_id, provider, OAuthHealthStatus.REAUTH_REQUIRED
                        )
                        session.execute(
                            text(
                                """
                                UPDATE mo2_user_connector_accounts
                                SET status = :st, updated_at_utc = :upd
                                WHERE account_id = :aid
                                """
                            ),
                            {
                                "st": OAuthHealthStatus.REAUTH_REQUIRED.value,
                                "upd": format_utc_iso(now_utc),
                                "aid": acc_id,
                            },
                        )
                        reauth_err = OAuthReauthRequiredError(
                            f"OAuth refresh failed for '{provider.value}': {exc}",
                            provider=provider,
                            oauth_status=OAuthHealthStatus.REAUTH_REQUIRED,
                            reauth_magic_link_url=magic_url,
                        )

        if transient_refresh_exc is not None:
            raise transient_refresh_exc
        if reauth_err is not None:
            raise reauth_err
        return resolved_token

    # ========================================================================
    # 3. Dual-Mode Webhook Verifier (`HMAC-SHA256` + `Atlassian Connect JWT QSH`)
    # ========================================================================

    def verify_webhook_signature(
        self,
        provider: ExternalProviderKey,
        headers: dict[str, str],
        raw_body: bytes,
        method: str,
        url_path_query: str,
        secret: str,
    ) -> bool:
        """Verify inbound webhook signature via constant-time HMAC-SHA256 or Atlassian Connect JWT (`qsh`)."""
        _ = provider
        clean_secret = secret.strip()
        if not clean_secret:
            return False

        jwt_token = _extract_atlassian_jwt(headers, url_path_query)
        hmac_sig = _extract_hmac_signature(headers)

        if jwt_token is None and hmac_sig is None:
            return False

        if jwt_token is not None:
            if not self._verify_atlassian_jwt(jwt_token, method, url_path_query, clean_secret):
                return False

        if hmac_sig is not None:
            if not _verify_hmac_sha256_value(hmac_sig, raw_body, clean_secret):
                return False

        return True

    def _verify_atlassian_jwt(
        self,
        token: str,
        method: str,
        url_path_query: str,
        secret_or_pub_pem: str,
    ) -> bool:
        try:
            unverified_hdr = jwt.get_unverified_header(token)
        except jwt.PyJWTError:
            return False

        alg = str(unverified_hdr.get("alg", "")).strip().upper()
        if alg not in {"HS256", "RS256"}:
            return False

        is_pem_key = secret_or_pub_pem.startswith("-----BEGIN")
        # Prevent RS256 <-> HS256 algorithm-confusion attacks
        if alg == "RS256" and not is_pem_key:
            return False
        if alg == "HS256" and is_pem_key:
            return False

        try:
            claims = jwt.decode(
                token,
                secret_or_pub_pem,
                algorithms=[alg],
                options={
                    "verify_exp": False,
                    "verify_nbf": False,
                    "verify_iat": False,
                    "verify_aud": False,
                },
            )
        except (jwt.PyJWTError, ValueError, TypeError):
            return False

        now_ts = self._clock.now_utc().timestamp()
        exp_val = claims.get("exp")
        if not isinstance(exp_val, (int, float)) or float(exp_val) <= now_ts:
            return False

        nbf_val = claims.get("nbf")
        if isinstance(nbf_val, (int, float)) and float(nbf_val) > now_ts:
            return False

        claimed_qsh = claims.get("qsh")
        if not isinstance(claimed_qsh, str) or len(claimed_qsh.strip()) != 64:
            return False

        expected_qsh = compute_atlassian_qsh(method, url_path_query)
        return hmac.compare_digest(claimed_qsh.strip().lower(), expected_qsh)

    # ========================================================================
    # 4. Per-Provider `3.5s` Timeout & `ClockPort` Circuit Breaker
    # ========================================================================

    def get_circuit_state(self, provider: ExternalProviderKey) -> CircuitState:
        """Inspect live `CircuitState` (`CLOSED`, `OPEN`, `HALF_OPEN`) evaluated against `ClockPort`."""
        slot = self._breakers.get(provider)
        if slot is None or slot.opened_until_utc is None:
            return CircuitState.CLOSED
        if self._clock.now_utc() < slot.opened_until_utc:
            return CircuitState.OPEN
        return CircuitState.HALF_OPEN

    def get_circuit_transitions(self, provider: ExternalProviderKey) -> tuple[CircuitState, ...]:
        slot = self._breakers.get(provider)
        if slot is None:
            return (CircuitState.CLOSED,)
        # Materialize automatic cooldown transition to HALF_OPEN if elapsed
        current = self.get_circuit_state(provider)
        slot.record_transition(current)
        return tuple(slot.transitions)

    async def call_with_circuit_breaker(
        self,
        provider: ExternalProviderKey,
        coro_factory: Callable[[], Awaitable[T]],
    ) -> T:
        """Execute `coro_factory()` with `3.5s` timeout; trip `OPEN` (`60s`) after `5` consecutive `429/5xx/Timeout` errors."""
        slot = self._breakers.setdefault(provider, _CircuitBreakerSlot())
        now_utc = self._clock.now_utc()
        was_half_open = False

        if slot.opened_until_utc is not None:
            if now_utc < slot.opened_until_utc:
                slot.record_transition(CircuitState.OPEN)
                raise ConnectorCircuitOpenError(
                    f"External connector circuit breaker is OPEN for '{provider.value}'.",
                    details={
                        "provider": provider.value,
                        "circuit_state": CircuitState.OPEN.value,
                        "consecutive_failures": slot.consecutive_failures,
                        "retry_after_utc": format_utc_iso(slot.opened_until_utc),
                    },
                )
            if slot.half_open_probe_in_flight:
                raise ConnectorCircuitOpenError(
                    f"Half-open probe already in flight for '{provider.value}'.",
                    details={
                        "provider": provider.value,
                        "circuit_state": CircuitState.HALF_OPEN.value,
                    },
                )
            was_half_open = True
            slot.half_open_probe_in_flight = True
            slot.record_transition(CircuitState.HALF_OPEN)

        try:
            result = await asyncio.wait_for(coro_factory(), timeout=self._timeout_seconds)
            if isinstance(result, httpx.Response) and (
                result.status_code in {408, 429} or result.status_code >= 500
            ):
                result.raise_for_status()

            slot.consecutive_failures = 0
            slot.opened_until_utc = None
            slot.half_open_probe_in_flight = False
            slot.record_transition(CircuitState.CLOSED)
            return result
        except BaseException as exc:
            slot.half_open_probe_in_flight = False
            if _is_circuit_trip_exception(exc):
                slot.consecutive_failures += 1
                trip_time = self._clock.now_utc()
                if was_half_open or slot.consecutive_failures >= self._failure_threshold:
                    slot.opened_until_utc = trip_time + timedelta(seconds=self._cooldown_seconds)
                    slot.record_transition(CircuitState.OPEN)
            raise


OAuthAndWebhookBroker = ExternalOAuthAndWebhookBroker

__all__ = [
    "DEFAULT_CONNECTOR_TIMEOUT_SECONDS",
    "DEFAULT_CB_FAILURE_THRESHOLD",
    "DEFAULT_CB_COOLDOWN_SECONDS",
    "CLOUD_DRIVE_PROVIDERS",
    "CircuitState",
    "OAuthReauthRequiredError",
    "ExternalOAuthAndWebhookPort",
    "ExternalOAuthAndWebhookBroker",
    "OAuthAndWebhookBroker",
    "compute_atlassian_qsh",
]
