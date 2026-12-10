"""Core-delta Google OAuth2 credential bridge isolated in Level-1 `platform_ext/`.

Architecture Note:
    All direct handling of `core_platform` Google OAuth storage (`PlatformUser`,
    `encrypted_oauth_tokens`, `user_secret_salt`, token refresh, and
    `update_user_tokens`) lives exclusively here as a Core delta inside
    `platform_ext/`. Higher cartridge layers (`adapters/`, `orchestrator/`,
    `surfaces/`) only ever receive short-lived bearer `access_token` values
    or read-only `CoreGoogleLinkStatus` view models + Core magic-link URLs.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import logging
from typing import Any
from urllib.parse import urlencode

from core_platform.app.config import settings as core_settings
from core_platform.app.identity.magic_link import build_magic_link_url
from core_platform.app.identity.oauth_utils import (
    decrypt_user_tokens,
    encrypt_user_tokens,
    find_client_credentials,
)
from core_platform.app.identity.service import get_user_identity_service
import httpx

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock

logger = logging.getLogger("mail_organizer_v1.platform_ext.core_google_oauth")

DEFAULT_GOOGLE_TOKEN_URI = "https://oauth2.googleapis.com/token"
DEFAULT_EXPIRY_SKEW_SECONDS = 60


class CoreGoogleTokenError(PermissionError):
    """Raised when a Core-linked Google token cannot be resolved or refreshed."""


class CoreGoogleReauthRequiredError(CoreGoogleTokenError):
    """Raised when Core Google OAuth requires user re-consent via magic link."""

    def __init__(
        self,
        message: str,
        *,
        reauth_url: str = "",
        google_email: str = "",
        reason: str = "reauth_required",
    ) -> None:
        super().__init__(message)
        self.reauth_url = reauth_url
        self.google_email = google_email
        self.reason = reason


@dataclass(frozen=True, slots=True)
class CoreGoogleLinkStatus:
    """Read-only Google OAuth status projected for cartridge UI/orchestrator use."""

    linked: bool
    google_email: str = ""
    scopes: tuple[str, ...] = ()
    needs_reauth: bool = False
    magic_link_url: str = ""
    source: str = "core_platform"


def _parse_iso_utc(raw_value: Any) -> datetime | None:
    """Parse an ISO-8601 expiry timestamp into timezone-aware UTC datetime."""
    text = str(raw_value or "").strip()
    if not text:
        return None
    normalized = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _extract_scopes(token_dict: dict[str, Any]) -> tuple[str, ...]:
    """Extract normalized unique OAuth scope strings from decrypted token data."""
    raw_scopes = token_dict.get("scopes")
    if isinstance(raw_scopes, (list, tuple)):
        items = [str(item).strip() for item in raw_scopes if str(item).strip()]
        return tuple(dict.fromkeys(items))
    raw_scope = str(token_dict.get("scope") or "").strip()
    if not raw_scope:
        return ()
    return tuple(dict.fromkeys(part for part in raw_scope.split() if part))


class CoreGoogleOAuthBridge:
    """Encapsulated Core-delta bridge reading/refreshing Core Google OAuth tokens."""

    def __init__(
        self,
        *,
        clock: ClockPort | None = None,
        http_client: httpx.AsyncClient | None = None,
        identity_service_factory: Callable[[], Any] | None = None,
        client_credentials_finder: Callable[[str | None], dict[str, Any] | None] | None = None,
        magic_link_builder: Callable[..., str] | None = None,
        expiry_skew_seconds: int = DEFAULT_EXPIRY_SKEW_SECONDS,
        public_base_url: str = "",
    ) -> None:
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._http_client: httpx.AsyncClient | None = http_client
        self._identity_service_factory = (
            identity_service_factory
            if identity_service_factory is not None
            else get_user_identity_service
        )
        self._client_credentials_finder = (
            client_credentials_finder
            if client_credentials_finder is not None
            else find_client_credentials
        )
        self._magic_link_builder = (
            magic_link_builder
            if magic_link_builder is not None
            else build_magic_link_url
        )
        self._expiry_skew_seconds = max(30, int(expiry_skew_seconds))
        self._public_base_url = public_base_url.strip().rstrip("/")
        self._refresh_locks: dict[tuple[str, int], asyncio.Lock] = {}

    def _get_lock(self, tenant_id: str, user_id: int) -> asyncio.Lock:
        key = (tenant_id.strip(), int(user_id))
        lock = self._refresh_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._refresh_locks[key] = lock
        return lock

    def _resolve_identity_service(self) -> Any | None:
        try:
            return self._identity_service_factory()
        except Exception as exc:
            logger.debug("[CoreGoogleOAuthBridge] Identity service unavailable: %s", exc)
            return None

    def _effective_base_url(self, base_url_override: str | None = None) -> str:
        candidate = (base_url_override or self._public_base_url or "").strip().rstrip("/")
        if candidate:
            return candidate
        return str(getattr(core_settings, "PUBLIC_BASE_URL", "") or "").strip().rstrip("/")

    def _lookup_matching_user(self, tenant_id: str, user_id: int) -> Any | None:
        svc = self._resolve_identity_service()
        if svc is None:
            return None
        user = svc.get_user_by_id(user_id)
        if user is None:
            return None
        clean_tid = tenant_id.strip()
        user_tid = str(getattr(user, "tenant_id", "") or "").strip()
        if clean_tid and user_tid and user_tid != clean_tid:
            logger.warning(
                "[CoreGoogleOAuthBridge] Tenant mismatch for user_id=%s (requested=%s actual=%s)",
                user_id,
                clean_tid,
                user_tid,
            )
            return None
        return user

    def _build_magic_link_for_user(
        self,
        *,
        tenant_id: str,
        user_id: int,
        user: Any | None,
        base_url_override: str | None = None,
    ) -> str:
        base_url = self._effective_base_url(base_url_override)
        phone = str(getattr(user, "phone_number", "") or "").strip() if user is not None else ""
        effective_tid = (
            tenant_id.strip()
            or (str(getattr(user, "tenant_id", "") or "").strip() if user is not None else "")
            or "default_tenant"
        )
        if phone:
            try:
                return str(
                    self._magic_link_builder(
                        user_id=str(user_id),
                        phone_number=phone,
                        tenant_id=effective_tid,
                        base_url=base_url or None,
                    )
                )
            except Exception as exc:
                logger.warning(
                    "[CoreGoogleOAuthBridge] Failed building Core magic link for user_id=%s: %s",
                    user_id,
                    exc,
                )
        return f"{base_url}/auth/google/connect" if base_url else "/auth/google/connect"

    def build_reauth_url(
        self,
        tenant_id: str,
        user_id: int,
        *,
        base_url_override: str | None = None,
    ) -> str:
        """Build Core's `/auth/google/connect` magic-link URL for a user."""
        user = self._lookup_matching_user(tenant_id, user_id)
        return self._build_magic_link_for_user(
            tenant_id=tenant_id,
            user_id=user_id,
            user=user,
            base_url_override=base_url_override,
        )

    def _is_token_fresh(self, token_dict: dict[str, Any]) -> bool:
        access_token = str(token_dict.get("access_token") or "").strip()
        if not access_token:
            return False
        expiry = _parse_iso_utc(token_dict.get("expiry") or token_dict.get("expires_at"))
        if expiry is None:
            # Tokens without explicit expiry remain usable until a 401 forces refresh.
            return True
        now_utc = self._clock.now_utc()
        return now_utc + timedelta(seconds=self._expiry_skew_seconds) < expiry

    def get_link_status(
        self,
        tenant_id: str,
        user_id: int,
        *,
        base_url_override: str | None = None,
    ) -> CoreGoogleLinkStatus:
        """Return read-only Core Google OAuth link state without exposing tokens."""
        user = self._lookup_matching_user(tenant_id, user_id)
        if user is None:
            return CoreGoogleLinkStatus(
                linked=False,
                needs_reauth=False,
                magic_link_url="",
            )

        reauth_url = self._build_magic_link_for_user(
            tenant_id=tenant_id,
            user_id=user_id,
            user=user,
            base_url_override=base_url_override,
        )
        google_email = str(getattr(user, "google_email", "") or "").strip()
        encrypted = str(getattr(user, "encrypted_oauth_tokens", "") or "").strip()
        salt = str(getattr(user, "user_secret_salt", "") or "").strip()
        if not encrypted or not salt:
            return CoreGoogleLinkStatus(
                linked=False,
                google_email=google_email,
                scopes=(),
                needs_reauth=False,
                magic_link_url=reauth_url,
            )

        decrypted = decrypt_user_tokens(encrypted, salt)
        if decrypted is None:
            return CoreGoogleLinkStatus(
                linked=False,
                google_email=google_email,
                scopes=(),
                needs_reauth=True,
                magic_link_url=reauth_url,
            )

        email_from_tok = str(decrypted.get("email") or decrypted.get("account") or "").strip()
        resolved_email = google_email or email_from_tok
        scopes = _extract_scopes(decrypted)
        has_access = bool(str(decrypted.get("access_token") or "").strip())
        has_refresh = bool(str(decrypted.get("refresh_token") or "").strip())
        needs_reauth = not has_refresh and not self._is_token_fresh(decrypted)
        linked = (has_access or has_refresh) and not needs_reauth
        return CoreGoogleLinkStatus(
            linked=linked,
            google_email=resolved_email,
            scopes=scopes,
            needs_reauth=needs_reauth,
            magic_link_url=reauth_url,
        )

    def list_entitled_google_linked_users(
        self,
        *,
        tenant_id: str | None = None,
        cartridge_id: str = "mail_organizer",
    ) -> list[tuple[str, int, str]]:
        """List `(tenant_id, user_id, google_email)` for active Core Google-linked users."""
        svc = self._resolve_identity_service()
        if svc is None:
            return []
        try:
            users = svc.list_users(tenant_id=tenant_id)
        except Exception as exc:
            logger.debug("[CoreGoogleOAuthBridge] list_users failed: %s", exc)
            return []

        results: list[tuple[str, int, str]] = []
        for user in users or ():
            is_entitled = (
                bool(user.is_entitled_to(cartridge_id))
                if hasattr(user, "is_entitled_to") and callable(user.is_entitled_to)
                else (
                    str(getattr(user, "status", "ACTIVE")).upper() == "ACTIVE"
                    and cartridge_id in list(getattr(user, "allowed_cartridges", []) or [])
                )
            )
            if not is_entitled:
                continue
            encrypted = str(getattr(user, "encrypted_oauth_tokens", "") or "").strip()
            salt = str(getattr(user, "user_secret_salt", "") or "").strip()
            if not encrypted or not salt:
                continue
            uid = int(getattr(user, "id"))
            tid = str(getattr(user, "tenant_id", "") or "default_tenant").strip() or "default_tenant"
            g_email = str(getattr(user, "google_email", "") or getattr(user, "email", "") or "").strip()
            results.append((tid, uid, g_email))
        return results

    async def _post_refresh_request(
        self,
        *,
        token_uri: str,
        client_id: str,
        client_secret: str,
        refresh_token: str,
    ) -> tuple[int, dict[str, Any]]:
        body = urlencode(
            {
                "client_id": client_id,
                "client_secret": client_secret,
                "refresh_token": refresh_token,
                "grant_type": "refresh_token",
            }
        )
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
        if self._http_client is not None:
            resp = await self._http_client.post(
                token_uri,
                content=body,
                headers=headers,
                timeout=15.0,
            )
        else:
            async with httpx.AsyncClient(timeout=15.0) as client:
                resp = await client.post(token_uri, content=body, headers=headers)
        try:
            payload_obj: Any = resp.json()
            payload = dict(payload_obj) if isinstance(payload_obj, dict) else {}
        except Exception:
            payload = {"raw_body": resp.text[:300]}
        return int(resp.status_code), payload

    async def get_valid_access_token(
        self,
        tenant_id: str,
        user_id: int,
        *,
        force_refresh: bool = False,
        base_url_override: str | None = None,
    ) -> str | None:
        """Return a valid Google OAuth bearer token for a Core-linked user.

        Returns `None` when the user has no Core `encrypted_oauth_tokens` bound
        (or when Core identity DB is unavailable in isolated unit tests), so
        callers can cleanly fall back to legacy/simulator token stores.
        Raises `CoreGoogleReauthRequiredError` when Core tokens exist but cannot
        be decrypted/refreshed and require re-linking via Core's magic link.
        """
        initial_user = self._lookup_matching_user(tenant_id, user_id)
        if initial_user is None:
            return None
        if not str(getattr(initial_user, "encrypted_oauth_tokens", "") or "").strip():
            return None

        lock = self._get_lock(tenant_id, user_id)
        async with lock:
            svc = self._resolve_identity_service()
            if svc is None:
                return None
            user = self._lookup_matching_user(tenant_id, user_id)
            if user is None:
                return None

            encrypted = str(getattr(user, "encrypted_oauth_tokens", "") or "").strip()
            salt = str(getattr(user, "user_secret_salt", "") or "").strip()
            if not encrypted or not salt:
                return None

            google_email = str(getattr(user, "google_email", "") or "").strip()
            reauth_url = self._build_magic_link_for_user(
                tenant_id=tenant_id,
                user_id=user_id,
                user=user,
                base_url_override=base_url_override,
            )
            token_dict = decrypt_user_tokens(encrypted, salt)
            if token_dict is None:
                raise CoreGoogleReauthRequiredError(
                    f"Core Google OAuth tokens corrupted or unreadable for user_id={user_id}.",
                    reauth_url=reauth_url,
                    google_email=google_email,
                    reason="corrupt_encrypted_payload",
                )

            if not force_refresh and self._is_token_fresh(token_dict):
                return str(token_dict["access_token"]).strip()

            refresh_token = str(token_dict.get("refresh_token") or "").strip()
            if not refresh_token:
                raise CoreGoogleReauthRequiredError(
                    f"Google OAuth refresh_token missing for user_id={user_id}; reconnect required.",
                    reauth_url=reauth_url,
                    google_email=google_email,
                    reason="missing_refresh_token",
                )

            effective_tid = tenant_id.strip() or str(getattr(user, "tenant_id", "") or "").strip()
            client_id = str(token_dict.get("client_id") or "").strip()
            client_secret = str(token_dict.get("client_secret") or "").strip()
            token_uri = str(token_dict.get("token_uri") or DEFAULT_GOOGLE_TOKEN_URI).strip()
            if not client_id or not client_secret:
                creds = self._client_credentials_finder(effective_tid or None)
                if creds:
                    client_id = client_id or str(creds.get("client_id") or "").strip()
                    client_secret = client_secret or str(creds.get("client_secret") or "").strip()
                    token_uri = str(creds.get("token_uri") or token_uri or DEFAULT_GOOGLE_TOKEN_URI).strip()

            if not client_id or not client_secret:
                raise CoreGoogleReauthRequiredError(
                    f"Google OAuth client credentials missing for tenant={effective_tid}.",
                    reauth_url=reauth_url,
                    google_email=google_email,
                    reason="missing_client_credentials",
                )

            try:
                status_code, refreshed = await self._post_refresh_request(
                    token_uri=token_uri,
                    client_id=client_id,
                    client_secret=client_secret,
                    refresh_token=refresh_token,
                )
            except httpx.HTTPError as exc:
                raise CoreGoogleTokenError(
                    f"Transient HTTP failure refreshing Core Google token for user_id={user_id}: {exc}"
                ) from exc

            if status_code >= 400:
                err_code = str(refreshed.get("error") or "").strip().lower()
                if status_code in (400, 401, 403) or err_code == "invalid_grant":
                    raise CoreGoogleReauthRequiredError(
                        f"Google OAuth refresh rejected ({err_code or status_code}) for user_id={user_id}.",
                        reauth_url=reauth_url,
                        google_email=google_email,
                        reason=err_code or f"http_{status_code}",
                    )
                raise CoreGoogleTokenError(
                    f"Google token endpoint returned HTTP {status_code} for user_id={user_id}."
                )

            new_access_token = str(refreshed.get("access_token") or "").strip()
            if not new_access_token:
                raise CoreGoogleReauthRequiredError(
                    f"Google OAuth refresh returned empty access_token for user_id={user_id}.",
                    reauth_url=reauth_url,
                    google_email=google_email,
                    reason="empty_access_token",
                )

            expires_in = max(60, int(refreshed.get("expires_in") or 3600))
            new_expiry = self._clock.now_utc() + timedelta(
                seconds=max(30, expires_in - self._expiry_skew_seconds)
            )
            merged_tokens: dict[str, Any] = dict(token_dict)
            merged_tokens["access_token"] = new_access_token
            # Google routinely omits refresh_token on refresh exchanges; always preserve it.
            merged_tokens["refresh_token"] = (
                str(refreshed.get("refresh_token") or "").strip() or refresh_token
            )
            merged_tokens["expires_in"] = expires_in
            merged_tokens["expiry"] = new_expiry.isoformat()
            if refreshed.get("scope"):
                merged_tokens["scope"] = str(refreshed["scope"])
            merged_tokens["client_id"] = client_id
            merged_tokens["client_secret"] = client_secret
            if google_email:
                merged_tokens.setdefault("email", google_email)

            encrypted_updated = encrypt_user_tokens(merged_tokens, salt)
            svc.update_user_tokens(
                user_id=user_id,
                encrypted_tokens=encrypted_updated,
                google_email=google_email or None,
            )
            return new_access_token


__all__ = [
    "CoreGoogleLinkStatus",
    "CoreGoogleOAuthBridge",
    "CoreGoogleReauthRequiredError",
    "CoreGoogleTokenError",
]
