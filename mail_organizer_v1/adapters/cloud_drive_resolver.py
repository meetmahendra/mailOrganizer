# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Cloud Drive File Resolver, Native Workspace Exporter & Outbound 3-Way ACL Checker (`STEP_03B` § 4).

Implements `CloudDrivePort` across Google Drive/Docs/Sheets/Slides, OneDrive, SharePoint & Dropbox:
- Link extraction & classification (`docs.google.com`, `drive.google.com`, `*.sharepoint.com`, `1drv.ms`,
  `onedrive.live.com`, `dropbox.com`).
- Strictly resolves using the user's own `USER_OAUTH` credentials (`ExternalOAuthAndWebhookPort`) under
  `3.5s` circuit breaker; returns structured `access_denied = True` (`SENDER_AMBIGUITY` / `CLOUD_LINK_NO_ACCESS`)
  on `HTTP 403/404`.
- Exports native Google Workspace Docs/Sheets/Slides & Office links to `PDF`, `XLSX`, or plain text,
  persisting encrypted PDF snapshots into `mo2_attachment_vault` on `ATTACH_EXPORTED_PDF_COPY`.
- Read-only outbound recipient ACL verification (`permissions.list` / Graph `/permissions`) flagging
  `unshared_cloud_link_warning = True` without mutating sharing settings.
"""

from __future__ import annotations

import base64
from collections.abc import Mapping, Sequence
import hashlib
import re
from typing import Any, Final
from urllib.parse import parse_qs, urlsplit
import uuid

import httpx
from pydantic import BaseModel, ConfigDict
from sqlalchemy.orm import Session

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    AttachmentSourceKind,
    DekScope,
    ExternalProviderKey,
    GapClass,
    SenderAmbiguityReason,
    UnsharedLinkAction,
)
from mail_organizer_v1.contracts.envelopes import AttachmentMetaDto
from mail_organizer_v1.contracts.errors import (
    ConnectorCircuitOpenError,
    UnsharedExternalLinkBlockedError,
)
from mail_organizer_v1.contracts.ports import (
    CloudDrivePort,
    DocumentScannerPort,
    ExternalOAuthAndWebhookPort,
    SovereignVaultPort,
    TenantOrgAndKnowledgePort,
)
from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys
from mail_organizer_v1.platform_ext.oauth_webhook_broker import OAuthReauthRequiredError
from mail_organizer_v1.storage.repositories import AttachmentAndExtLinkRepo, canonicalize_handle

DEFAULT_GDRIVE_BASE_URL: Final[str] = "https://www.googleapis.com/drive/v3"
DEFAULT_MS_GRAPH_BASE_URL: Final[str] = "https://graph.microsoft.com/v1.0"
DEFAULT_DROPBOX_CONTENT_BASE_URL: Final[str] = "https://content.dropboxapi.com/2"
DEFAULT_DROPBOX_API_BASE_URL: Final[str] = "https://api.dropboxapi.com/2"

MIME_PDF: Final[str] = "application/pdf"
MIME_XLSX: Final[str] = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
MIME_PLAIN_TEXT: Final[str] = "text/plain"

GWS_DOC_MIME: Final[str] = "application/vnd.google-apps.document"
GWS_SHEET_MIME: Final[str] = "application/vnd.google-apps.spreadsheet"
GWS_SLIDE_MIME: Final[str] = "application/vnd.google-apps.presentation"

_URL_CANDIDATE_RE: Final[re.Pattern[str]] = re.compile(r"https?://[^\s<>()\"']+")
_GOOGLE_DOC_ID_RE: Final[re.Pattern[str]] = re.compile(
    r"/(?:document|spreadsheets|presentation|file)/d/([a-zA-Z0-9_-]+)"
)
_GOOGLE_WORKSPACE_KIND_RE: Final[re.Pattern[str]] = re.compile(
    r"/(document|spreadsheets|presentation|file)/d/"
)


class ExtractedCloudLink(BaseModel):
    """Parsed cloud drive URL metadata extracted from email or chat prose."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    url: str
    provider_key: ExternalProviderKey
    source_kind: AttachmentSourceKind
    file_id: str
    workspace_kind: str | None = None


class OutboundLinkAclReport(BaseModel):
    """Structured outbound pre-send cloud link ACL inspection result (`STEP_03B` § 4.2)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    all_recipients_have_read_acl: bool
    unshared_cloud_link_warning: bool
    unshared_drive_urls: tuple[str, ...]
    unshared_recipients_by_url: dict[str, tuple[str, ...]]


def encode_graph_sharing_token(url: str) -> str:
    """Encode a OneDrive / SharePoint sharing URL as Microsoft Graph `u!` base64url token."""
    b64 = base64.urlsafe_b64encode(url.strip().encode("utf-8")).rstrip(b"=").decode("ascii")
    return f"u!{b64}"


def classify_cloud_drive_url(raw_url: str) -> ExtractedCloudLink | None:
    """Classify a single URL into Google Drive/Workspace, SharePoint, OneDrive, or Dropbox."""
    cleaned = raw_url.strip().rstrip(".,;!]")
    if not cleaned.lower().startswith(("http://", "https://")):
        return None
    split = urlsplit(cleaned)
    host = split.netloc.lower()
    if ":" in host:
        host = host.split(":", 1)[0]

    # Google Docs / Sheets / Slides / Drive
    if host in {"docs.google.com", "drive.google.com"}:
        m_id = _GOOGLE_DOC_ID_RE.search(split.path)
        m_kind = _GOOGLE_WORKSPACE_KIND_RE.search(split.path)
        file_id = m_id.group(1) if m_id else ""
        if not file_id:
            qs = parse_qs(split.query)
            id_vals = qs.get("id", [])
            if id_vals:
                file_id = id_vals[0].strip()
        if not file_id:
            return None
        ws_kind = m_kind.group(1) if m_kind else "file"
        return ExtractedCloudLink(
            url=cleaned,
            provider_key=ExternalProviderKey.GOOGLE_DRIVE,
            source_kind=AttachmentSourceKind.GDRIVE,
            file_id=file_id,
            workspace_kind=ws_kind,
        )

    # Microsoft SharePoint
    if host == "sharepoint.com" or host.endswith(".sharepoint.com"):
        return ExtractedCloudLink(
            url=cleaned,
            provider_key=ExternalProviderKey.SHAREPOINT,
            source_kind=AttachmentSourceKind.SHAREPOINT,
            file_id=encode_graph_sharing_token(cleaned),
            workspace_kind="sharepoint",
        )

    # Microsoft OneDrive (`1drv.ms`, `onedrive.live.com`)
    if host in {"1drv.ms", "onedrive.live.com"} or host.endswith(".onedrive.live.com"):
        return ExtractedCloudLink(
            url=cleaned,
            provider_key=ExternalProviderKey.ONEDRIVE,
            source_kind=AttachmentSourceKind.ONEDRIVE,
            file_id=encode_graph_sharing_token(cleaned),
            workspace_kind="onedrive",
        )

    # Dropbox
    if host in {"dropbox.com", "www.dropbox.com", "dl.dropboxusercontent.com"}:
        return ExtractedCloudLink(
            url=cleaned,
            provider_key=ExternalProviderKey.DROPBOX,
            source_kind=AttachmentSourceKind.DROPBOX,
            file_id=hashlib.sha256(cleaned.encode("utf-8")).hexdigest()[:24],
            workspace_kind="dropbox",
        )

    return None


def extract_cloud_drive_links(text: str) -> list[ExtractedCloudLink]:
    """Extract deduplicated cloud drive / workspace links in appearance order from body text."""
    seen_urls: set[str] = set()
    extracted: list[ExtractedCloudLink] = []
    for match in _URL_CANDIDATE_RE.finditer(text):
        classified = classify_cloud_drive_url(match.group(0))
        if classified is not None and classified.url not in seen_urls:
            seen_urls.add(classified.url)
            extracted.append(classified)
    return extracted


class CloudDriveResolver:
    """Google Drive/Workspace, OneDrive, SharePoint & Dropbox resolver (`CloudDrivePort`)."""

    def __init__(
        self,
        *,
        oauth_broker: ExternalOAuthAndWebhookPort | None = None,
        tenant_service: TenantOrgAndKnowledgePort | None = None,
        vault_pool: SovereignVaultPort | None = None,
        document_scanner: DocumentScannerPort | None = None,
        http_client: httpx.AsyncClient | None = None,
        clock: ClockPort | None = None,
        gdrive_base_url: str = DEFAULT_GDRIVE_BASE_URL,
        ms_graph_base_url: str = DEFAULT_MS_GRAPH_BASE_URL,
        dropbox_api_base_url: str = DEFAULT_DROPBOX_API_BASE_URL,
        dropbox_content_base_url: str = DEFAULT_DROPBOX_CONTENT_BASE_URL,
    ) -> None:
        self._oauth_broker = oauth_broker
        self._tenant_service = tenant_service
        self._vault_pool = vault_pool
        self._document_scanner = document_scanner
        self._external_client = http_client
        self._shared_client: httpx.AsyncClient | None = None
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._gdrive_base_url = gdrive_base_url.rstrip("/")
        self._ms_graph_base_url = ms_graph_base_url.rstrip("/")
        self._dropbox_api_base_url = dropbox_api_base_url.rstrip("/")
        self._dropbox_content_base_url = dropbox_content_base_url.rstrip("/")

    def _client(self) -> httpx.AsyncClient:
        if self._external_client is not None:
            return self._external_client
        if self._shared_client is None:
            self._shared_client = httpx.AsyncClient(timeout=3.5)
        return self._shared_client

    async def aclose(self) -> None:
        """Close resolver-owned `httpx.AsyncClient` if allocated."""
        if self._shared_client is not None:
            await self._shared_client.aclose()
            self._shared_client = None

    async def _resolve_user_token(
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

    async def _resolve_provider_base_url(
        self,
        tenant_id: str,
        provider: ExternalProviderKey,
    ) -> str:
        if self._tenant_service is not None:
            cfg = await self._tenant_service.get_connector_config(tenant_id, provider)
            if cfg is not None and cfg.base_url and cfg.base_url.strip():
                return cfg.base_url.strip().rstrip("/")
        if provider == ExternalProviderKey.GOOGLE_DRIVE:
            return self._gdrive_base_url
        if provider in {ExternalProviderKey.ONEDRIVE, ExternalProviderKey.SHAREPOINT}:
            return self._ms_graph_base_url
        return self._dropbox_api_base_url

    # ========================================================================
    # 1. Inbound Link Metadata, Native Export & HTTP 403/404 Access-Denied Fallback
    # ========================================================================

    async def resolve_link_metadata_and_delta(
        self,
        tenant_id: str,
        user_id: int,
        url: str,
        *,
        previous_revision_id: str | None = None,
        fetch_export_preview: bool = True,
    ) -> dict[str, Any]:
        """Resolve cloud file metadata & workspace export using user's `USER_OAUTH` token."""
        clean_tid = tenant_id.strip()
        classified = classify_cloud_drive_url(url)
        if classified is None:
            raise ValueError(f"Unsupported or malformed cloud drive URL: {url}")

        provider = classified.provider_key
        try:
            token = await self._resolve_user_token(clean_tid, user_id, provider)
        except (OAuthReauthRequiredError, PermissionError) as exc:
            # Missing or forbidden user OAuth -> structured access_denied fallback
            return {
                "url": classified.url,
                "provider": provider.value,
                "source_kind": classified.source_kind.value,
                "file_id": classified.file_id,
                "access_denied": True,
                "http_status": 403,
                "gap_class": GapClass.SENDER_AMBIGUITY.value,
                "ambiguity_reason": SenderAmbiguityReason.CLOUD_LINK_NO_ACCESS.value,
                "error_detail": str(exc),
                "degraded_circuit_open": False,
            }

        base_url = await self._resolve_provider_base_url(clean_tid, provider)

        try:
            if provider == ExternalProviderKey.GOOGLE_DRIVE:
                return await self._resolve_gdrive_metadata(
                    base_url,
                    token,
                    classified,
                    previous_revision_id=previous_revision_id,
                    fetch_export_preview=fetch_export_preview,
                )
            if provider in {ExternalProviderKey.ONEDRIVE, ExternalProviderKey.SHAREPOINT}:
                return await self._resolve_ms_graph_metadata(
                    base_url,
                    token,
                    classified,
                    previous_revision_id=previous_revision_id,
                )
            return await self._resolve_dropbox_metadata(base_url, token, classified)
        except (ConnectorCircuitOpenError, httpx.TimeoutException, httpx.TransportError, TimeoutError):
            return {
                "url": classified.url,
                "provider": provider.value,
                "source_kind": classified.source_kind.value,
                "file_id": classified.file_id,
                "access_denied": False,
                "degraded_circuit_open": True,
            }

    async def _resolve_gdrive_metadata(
        self,
        base_url: str,
        token: str,
        link: ExtractedCloudLink,
        *,
        previous_revision_id: str | None,
        fetch_export_preview: bool,
    ) -> dict[str, Any]:
        meta_url = f"{base_url}/files/{link.file_id}"
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}

        async def _get_meta() -> httpx.Response:
            return await self._client().get(
                meta_url,
                params={
                    "fields": "id,name,mimeType,size,md5Checksum,headRevisionId,modifiedTime,webViewLink"
                },
                headers=headers,
            )

        resp = await self._run_guarded(ExternalProviderKey.GOOGLE_DRIVE, _get_meta)
        if resp.status_code in {403, 404}:
            return {
                "url": link.url,
                "provider": link.provider_key.value,
                "source_kind": link.source_kind.value,
                "file_id": link.file_id,
                "access_denied": True,
                "http_status": resp.status_code,
                "gap_class": GapClass.SENDER_AMBIGUITY.value,
                "ambiguity_reason": SenderAmbiguityReason.CLOUD_LINK_NO_ACCESS.value,
                "degraded_circuit_open": False,
            }
        resp.raise_for_status()
        meta = resp.json()
        if not isinstance(meta, dict):
            meta = {}

        mime_type = str(meta.get("mimeType") or "").strip()
        if not mime_type:
            if link.workspace_kind == "document":
                mime_type = GWS_DOC_MIME
            elif link.workspace_kind == "spreadsheets":
                mime_type = GWS_SHEET_MIME
            elif link.workspace_kind == "presentation":
                mime_type = GWS_SLIDE_MIME
            else:
                mime_type = "application/octet-stream"

        name = str(meta.get("name") or f"{link.file_id}")
        head_rev = str(meta.get("headRevisionId") or meta.get("md5Checksum") or "rev-1")
        revision_changed = (
            previous_revision_id is not None and previous_revision_id != head_rev
        )

        export_mime: str | None = None
        exported_bytes: bytes | None = None
        extracted_text = ""

        if fetch_export_preview and mime_type in {GWS_DOC_MIME, GWS_SHEET_MIME, GWS_SLIDE_MIME}:
            if mime_type == GWS_SHEET_MIME:
                export_mime = MIME_XLSX
            elif mime_type == GWS_DOC_MIME:
                export_mime = MIME_PLAIN_TEXT
            else:
                export_mime = MIME_PDF

            async def _export() -> httpx.Response:
                return await self._client().get(
                    f"{base_url}/files/{link.file_id}/export",
                    params={"mimeType": export_mime},
                    headers={"Authorization": f"Bearer {token}"},
                )

            exp_resp = await self._run_guarded(ExternalProviderKey.GOOGLE_DRIVE, _export)
            if exp_resp.status_code == 200:
                exported_bytes = exp_resp.content
                if export_mime == MIME_PLAIN_TEXT:
                    extracted_text = exported_bytes.decode("utf-8", errors="replace").strip()

        scanner_meta: dict[str, Any] | None = None
        if self._document_scanner is not None and exported_bytes is not None and export_mime is not None:
            ext_suffix = ".xlsx" if export_mime == MIME_XLSX else (".pdf" if export_mime == MIME_PDF else ".txt")
            scan_dto = self._document_scanner.inspect_and_verify_attachment(
                filename=name if name.lower().endswith(ext_suffix) else f"{name}{ext_suffix}",
                mime_type=export_mime,
                raw_bytes=exported_bytes,
            )
            scanner_meta = scan_dto.model_dump(mode="json")

        result: dict[str, Any] = {
            "url": link.url,
            "provider": link.provider_key.value,
            "source_kind": link.source_kind.value,
            "file_id": link.file_id,
            "name": name,
            "mime_type": mime_type,
            "export_mime_type": export_mime,
            "exported_bytes": exported_bytes,
            "extracted_text": extracted_text,
            "head_revision_id": head_rev,
            "revision_changed": revision_changed,
            "ambiguity_reason": (
                SenderAmbiguityReason.ATTACHMENT_REVISION_MISMATCH.value
                if revision_changed
                else None
            ),
            "access_denied": False,
            "degraded_circuit_open": False,
        }
        if scanner_meta is not None:
            result["scanner_metadata"] = scanner_meta
        return result

    async def _resolve_ms_graph_metadata(
        self,
        base_url: str,
        token: str,
        link: ExtractedCloudLink,
        *,
        previous_revision_id: str | None,
    ) -> dict[str, Any]:
        item_url = f"{base_url}/shares/{link.file_id}/driveItem"

        async def _get_item() -> httpx.Response:
            return await self._client().get(
                item_url,
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            )

        resp = await self._run_guarded(link.provider_key, _get_item)
        if resp.status_code in {403, 404}:
            return {
                "url": link.url,
                "provider": link.provider_key.value,
                "source_kind": link.source_kind.value,
                "file_id": link.file_id,
                "access_denied": True,
                "http_status": resp.status_code,
                "gap_class": GapClass.SENDER_AMBIGUITY.value,
                "ambiguity_reason": SenderAmbiguityReason.CLOUD_LINK_NO_ACCESS.value,
                "degraded_circuit_open": False,
            }
        resp.raise_for_status()
        item = resp.json()
        if not isinstance(item, dict):
            item = {}
        raw_file = item.get("file")
        file_obj: dict[str, Any] = raw_file if isinstance(raw_file, dict) else {}
        etag = str(item.get("eTag") or item.get("cTag") or "etag-1")
        rev_changed = previous_revision_id is not None and previous_revision_id != etag
        return {
            "url": link.url,
            "provider": link.provider_key.value,
            "source_kind": link.source_kind.value,
            "file_id": str(item.get("id") or link.file_id),
            "name": str(item.get("name") or "SharePointDocument"),
            "mime_type": str(file_obj.get("mimeType") or "application/octet-stream"),
            "head_revision_id": etag,
            "revision_changed": rev_changed,
            "ambiguity_reason": (
                SenderAmbiguityReason.ATTACHMENT_REVISION_MISMATCH.value if rev_changed else None
            ),
            "access_denied": False,
            "degraded_circuit_open": False,
        }

    async def _resolve_dropbox_metadata(
        self,
        base_url: str,
        token: str,
        link: ExtractedCloudLink,
    ) -> dict[str, Any]:
        meta_url = f"{base_url}/sharing/get_shared_link_metadata"

        async def _post_meta() -> httpx.Response:
            return await self._client().post(
                meta_url,
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                json={"url": link.url},
            )

        resp = await self._run_guarded(ExternalProviderKey.DROPBOX, _post_meta)
        if resp.status_code in {403, 404, 409}:
            return {
                "url": link.url,
                "provider": link.provider_key.value,
                "source_kind": link.source_kind.value,
                "file_id": link.file_id,
                "access_denied": True,
                "http_status": resp.status_code,
                "gap_class": GapClass.SENDER_AMBIGUITY.value,
                "ambiguity_reason": SenderAmbiguityReason.CLOUD_LINK_NO_ACCESS.value,
                "degraded_circuit_open": False,
            }
        resp.raise_for_status()
        meta = resp.json()
        return {
            "url": link.url,
            "provider": link.provider_key.value,
            "source_kind": link.source_kind.value,
            "file_id": str(meta.get("id") or link.file_id),
            "name": str(meta.get("name") or "DropboxFile"),
            "mime_type": "application/octet-stream",
            "head_revision_id": str(meta.get("rev") or "rev-1"),
            "revision_changed": False,
            "access_denied": False,
            "degraded_circuit_open": False,
        }

    # ========================================================================
    # 2. Outbound Pre-Send Read-Only Link-Sharing ACL Check (`STEP_03B` § 4.2)
    # ========================================================================

    async def check_external_recipient_read_acl(
        self,
        tenant_id: str,
        user_id: int,
        url: str,
        recipient_handles: Sequence[str],
    ) -> tuple[bool, list[str]]:
        """Verify read ACL for `recipient_handles` WITHOUT mutating sharing settings.

        Returns `(all_have_read_acl, missing_recipient_handles)`.
        """
        norm_recipients = [
            canonicalize_handle(h)
            for h in recipient_handles
            if canonicalize_handle(h) and "@" in canonicalize_handle(h)
        ]
        if not norm_recipients:
            return True, []

        clean_tid = tenant_id.strip()
        classified = classify_cloud_drive_url(url)
        if classified is None:
            return True, []

        provider = classified.provider_key
        token = await self._resolve_user_token(clean_tid, user_id, provider)
        base_url = await self._resolve_provider_base_url(clean_tid, provider)

        if provider == ExternalProviderKey.GOOGLE_DRIVE:
            return await self._check_gdrive_permissions(base_url, token, classified, norm_recipients)
        if provider in {ExternalProviderKey.ONEDRIVE, ExternalProviderKey.SHAREPOINT}:
            return await self._check_ms_graph_permissions(
                base_url, token, classified, norm_recipients
            )
        return await self._check_dropbox_permissions(base_url, token, classified, norm_recipients)

    async def inspect_outbound_links_acl(
        self,
        tenant_id: str,
        user_id: int,
        text_or_urls: str | Sequence[str],
        recipient_handles: Sequence[str],
        *,
        selected_action: UnsharedLinkAction | None = None,
        enforce_block: bool = False,
    ) -> OutboundLinkAclReport:
        """Inspect all cloud links in outbound draft prose and surface `unshared_cloud_link_warning`."""
        urls: list[str]
        if isinstance(text_or_urls, str):
            urls = [lnk.url for lnk in extract_cloud_drive_links(text_or_urls)]
        else:
            urls = list(dict.fromkeys(u.strip() for u in text_or_urls if u.strip()))

        unshared_urls: list[str] = []
        missing_by_url: dict[str, tuple[str, ...]] = {}

        for url in urls:
            all_ok, missing = await self.check_external_recipient_read_acl(
                tenant_id, user_id, url, recipient_handles
            )
            if not all_ok:
                unshared_urls.append(url)
                missing_by_url[url] = tuple(missing)

        has_warning = len(unshared_urls) > 0
        if (
            enforce_block
            and has_warning
            and selected_action in {None, UnsharedLinkAction.BLOCK_AWAITING_CHOICE}
        ):
            raise UnsharedExternalLinkBlockedError(
                "Outbound draft contains cloud drive links not readable by external recipients.",
                details={
                    "unshared_cloud_link_warning": True,
                    "unshared_drive_urls": unshared_urls,
                    "unshared_recipients_by_url": {
                        k: list(v) for k, v in missing_by_url.items()
                    },
                },
            )

        return OutboundLinkAclReport(
            all_recipients_have_read_acl=not has_warning,
            unshared_cloud_link_warning=has_warning,
            unshared_drive_urls=tuple(unshared_urls),
            unshared_recipients_by_url=missing_by_url,
        )

    async def _check_gdrive_permissions(
        self,
        base_url: str,
        token: str,
        link: ExtractedCloudLink,
        recipients: list[str],
    ) -> tuple[bool, list[str]]:
        perm_url = f"{base_url}/files/{link.file_id}/permissions"

        async def _get_perms() -> httpx.Response:
            return await self._client().get(
                perm_url,
                params={"fields": "permissions(id,type,role,emailAddress,domain,deleted)"},
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            )

        resp = await self._run_guarded(ExternalProviderKey.GOOGLE_DRIVE, _get_perms)
        if resp.status_code in {403, 404}:
            return False, list(recipients)
        resp.raise_for_status()
        body = resp.json()
        perms = body.get("permissions", []) if isinstance(body, dict) else []

        anyone_readable = False
        allowed_domains: set[str] = set()
        allowed_emails: set[str] = set()

        for perm in perms:
            if not isinstance(perm, Mapping) or bool(perm.get("deleted")):
                continue
            p_type = str(perm.get("type", "")).strip().lower()
            if p_type == "anyone":
                anyone_readable = True
                break
            if p_type == "domain" and perm.get("domain"):
                allowed_domains.add(str(perm["domain"]).strip().lower())
            if p_type in {"user", "group"} and perm.get("emailAddress"):
                allowed_emails.add(str(perm["emailAddress"]).strip().lower())

        if anyone_readable:
            return True, []

        missing: list[str] = []
        for email in recipients:
            domain = email.rsplit("@", 1)[1] if "@" in email else ""
            if email not in allowed_emails and domain not in allowed_domains:
                missing.append(email)
        return len(missing) == 0, missing

    async def _check_ms_graph_permissions(
        self,
        base_url: str,
        token: str,
        link: ExtractedCloudLink,
        recipients: list[str],
    ) -> tuple[bool, list[str]]:
        perm_url = f"{base_url}/shares/{link.file_id}/driveItem/permissions"

        async def _get_perms() -> httpx.Response:
            return await self._client().get(
                perm_url,
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            )

        resp = await self._run_guarded(link.provider_key, _get_perms)
        if resp.status_code in {403, 404}:
            return False, list(recipients)
        resp.raise_for_status()
        body = resp.json()
        perms = body.get("value", []) if isinstance(body, dict) else []

        anonymous_readable = False
        allowed_domains: set[str] = set()
        allowed_emails: set[str] = set()

        for perm in perms:
            if not isinstance(perm, Mapping):
                continue
            link_obj = perm.get("link")
            if isinstance(link_obj, Mapping):
                scope = str(link_obj.get("scope", "")).strip().lower()
                if scope == "anonymous":
                    anonymous_readable = True
                    break
                if scope == "organization" and perm.get("domain"):
                    allowed_domains.add(str(perm["domain"]).strip().lower())

            for grantee_key in ("grantedToV2", "grantedTo"):
                grantee = perm.get(grantee_key)
                if isinstance(grantee, Mapping) and isinstance(grantee.get("user"), Mapping):
                    u_email = grantee["user"].get("email")
                    if u_email:
                        allowed_emails.add(str(u_email).strip().lower())

            identities = perm.get("grantedToIdentitiesV2") or perm.get("grantedToIdentities")
            if isinstance(identities, list):
                for ident in identities:
                    if isinstance(ident, Mapping) and isinstance(ident.get("user"), Mapping):
                        i_email = ident["user"].get("email")
                        if i_email:
                            allowed_emails.add(str(i_email).strip().lower())

            inv = perm.get("invitation")
            if isinstance(inv, Mapping) and inv.get("email"):
                allowed_emails.add(str(inv["email"]).strip().lower())

        if anonymous_readable:
            return True, []

        missing = [
            email
            for email in recipients
            if email not in allowed_emails
            and (email.rsplit("@", 1)[1] if "@" in email else "") not in allowed_domains
        ]
        return len(missing) == 0, missing

    async def _check_dropbox_permissions(
        self,
        base_url: str,
        token: str,
        link: ExtractedCloudLink,
        recipients: list[str],
    ) -> tuple[bool, list[str]]:
        meta_url = f"{base_url}/sharing/get_shared_link_metadata"

        async def _post_meta() -> httpx.Response:
            return await self._client().post(
                meta_url,
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                json={"url": link.url},
            )

        resp = await self._run_guarded(ExternalProviderKey.DROPBOX, _post_meta)
        if resp.status_code in {403, 404}:
            return False, list(recipients)
        resp.raise_for_status()
        body = resp.json()
        link_perms = body.get("link_permissions") if isinstance(body, dict) else {}
        vis = (
            link_perms.get("resolved_visibility", {}).get(".tag", "")
            if isinstance(link_perms, Mapping)
            and isinstance(link_perms.get("resolved_visibility"), Mapping)
            else ""
        )
        if str(vis).lower() == "public":
            return True, []
        return False, list(recipients)

    # ========================================================================
    # 3. PDF / XLSX Snapshot Export & `mo2_attachment_vault` Persistence
    # ========================================================================

    async def export_link_as_pdf_bytes(
        self,
        tenant_id: str,
        user_id: int,
        url: str,
        *,
        source_event_id: str | None = None,
        filename_override: str | None = None,
        dek_scope: DekScope = DekScope.WORK,
    ) -> bytes:
        """Export a cloud link as PDF bytes (and optionally store in `mo2_attachment_vault`)."""
        pdf_bytes, resolved_name, classified = await self._export_cloud_file_bytes(
            tenant_id=tenant_id,
            user_id=user_id,
            url=url,
            target_mime=MIME_PDF,
        )
        if self._vault_pool is not None and source_event_id and source_event_id.strip():
            final_name = filename_override or (
                resolved_name if resolved_name.lower().endswith(".pdf") else f"{resolved_name}.pdf"
            )
            await self._persist_exported_blob_to_vault(
                tenant_id=tenant_id.strip(),
                user_id=user_id,
                source_event_id=source_event_id.strip(),
                link=classified,
                filename=final_name,
                mime_type=MIME_PDF,
                raw_bytes=pdf_bytes,
                dek_scope=dek_scope,
            )
        return pdf_bytes

    async def export_link_as_xlsx_bytes(
        self,
        tenant_id: str,
        user_id: int,
        url: str,
    ) -> bytes:
        """Export a native Google Sheet or cloud workbook link as `XLSX` bytes."""
        xlsx_bytes, _, _ = await self._export_cloud_file_bytes(
            tenant_id=tenant_id,
            user_id=user_id,
            url=url,
            target_mime=MIME_XLSX,
        )
        return xlsx_bytes

    async def export_and_persist_pdf_copy(
        self,
        *,
        tenant_id: str,
        user_id: int,
        url: str,
        source_event_id: str,
        dek_scope: DekScope = DekScope.WORK,
    ) -> tuple[AttachmentMetaDto, bytes]:
        """Execute `ATTACH_EXPORTED_PDF_COPY`: export PDF and encrypt into `mo2_attachment_vault`."""
        if self._vault_pool is None:
            raise RuntimeError("SovereignVaultPort is required to persist exported PDF copy.")
        pdf_bytes, resolved_name, classified = await self._export_cloud_file_bytes(
            tenant_id=tenant_id,
            user_id=user_id,
            url=url,
            target_mime=MIME_PDF,
        )
        final_name = (
            resolved_name if resolved_name.lower().endswith(".pdf") else f"{resolved_name}.pdf"
        )
        meta = await self._persist_exported_blob_to_vault(
            tenant_id=tenant_id.strip(),
            user_id=user_id,
            source_event_id=source_event_id.strip(),
            link=classified,
            filename=final_name,
            mime_type=MIME_PDF,
            raw_bytes=pdf_bytes,
            dek_scope=dek_scope,
        )
        return meta, pdf_bytes

    async def _export_cloud_file_bytes(
        self,
        *,
        tenant_id: str,
        user_id: int,
        url: str,
        target_mime: str,
    ) -> tuple[bytes, str, ExtractedCloudLink]:
        clean_tid = tenant_id.strip()
        classified = classify_cloud_drive_url(url)
        if classified is None:
            raise ValueError(f"Unsupported cloud drive URL: {url}")

        provider = classified.provider_key
        token = await self._resolve_user_token(clean_tid, user_id, provider)
        base_url = await self._resolve_provider_base_url(clean_tid, provider)

        if provider == ExternalProviderKey.GOOGLE_DRIVE:
            export_url = f"{base_url}/files/{classified.file_id}/export"

            async def _export_gd() -> httpx.Response:
                return await self._client().get(
                    export_url,
                    params={"mimeType": target_mime},
                    headers={"Authorization": f"Bearer {token}"},
                )

            resp = await self._run_guarded(provider, _export_gd)
            if resp.status_code == 400:
                # Non-Workspace binary file (e.g., native PDF already stored in Drive) -> alt=media
                media_url = f"{base_url}/files/{classified.file_id}"

                async def _dl_gd() -> httpx.Response:
                    return await self._client().get(
                        media_url,
                        params={"alt": "media"},
                        headers={"Authorization": f"Bearer {token}"},
                    )

                resp = await self._run_guarded(provider, _dl_gd)

            resp.raise_for_status()
            return resp.content, f"gdrive_{classified.file_id}", classified

        if provider in {ExternalProviderKey.ONEDRIVE, ExternalProviderKey.SHAREPOINT}:
            content_url = f"{base_url}/shares/{classified.file_id}/driveItem/content"
            params = {"format": "pdf"} if target_mime == MIME_PDF else None

            async def _dl_graph() -> httpx.Response:
                return await self._client().get(
                    content_url,
                    params=params,
                    headers={"Authorization": f"Bearer {token}"},
                    follow_redirects=True,
                )

            resp_g = await self._run_guarded(provider, _dl_graph)
            resp_g.raise_for_status()
            return resp_g.content, f"{provider.value}_{classified.file_id[:12]}", classified

        dl_url = f"{self._dropbox_content_base_url}/sharing/get_shared_link_file"

        async def _dl_dbx() -> httpx.Response:
            return await self._client().post(
                dl_url,
                headers={
                    "Authorization": f"Bearer {token}",
                    "Dropbox-API-Arg": f'{{"url":"{classified.url}"}}',
                },
            )

        resp_d = await self._run_guarded(ExternalProviderKey.DROPBOX, _dl_dbx)
        resp_d.raise_for_status()
        return resp_d.content, f"dropbox_{classified.file_id}", classified

    async def _persist_exported_blob_to_vault(
        self,
        *,
        tenant_id: str,
        user_id: int,
        source_event_id: str,
        link: ExtractedCloudLink,
        filename: str,
        mime_type: str,
        raw_bytes: bytes,
        dek_scope: DekScope,
    ) -> AttachmentMetaDto:
        assert self._vault_pool is not None
        if self._document_scanner is not None:
            scanned = self._document_scanner.inspect_and_verify_attachment(
                filename=filename,
                mime_type=mime_type,
                raw_bytes=raw_bytes,
            )
            meta = scanned.model_copy(
                update={
                    "vault_file_id": f"vfile_{uuid.uuid4().hex[:16]}",
                    "source_kind": link.source_kind,
                    "cloud_url": link.url,
                }
            )
        else:
            meta = AttachmentMetaDto(
                vault_file_id=f"vfile_{uuid.uuid4().hex[:16]}",
                sha256_hash=hashlib.sha256(raw_bytes).hexdigest(),
                source_kind=link.source_kind,
                filename=filename,
                mime_type=mime_type,
                byte_size=len(raw_bytes),
                cloud_url=link.url,
                ocr_confidence=1.0,
                alignment_confidence=1.0,
                arithmetic_verified=True,
                is_password_protected=False,
                is_blocked_extension=False,
                table_row_count=0,
                extracted_summary=f"Exported PDF snapshot from {link.provider_key.value}",
            )

        async with self._vault_pool.acquire_user_session(tenant_id, user_id, write=True) as handle:
            session: Session = handle.session
            keys: UnlockedVaultKeys = getattr(handle, "keys")
            repo = AttachmentAndExtLinkRepo(
                session, self._vault_pool, keys, clock=self._clock
            )
            return repo.upsert_attachment(
                source_event_id=source_event_id,
                meta=meta,
                dek_scope=dek_scope,
                raw_blob=raw_bytes,
            )


CloudDriveAdapter = CloudDriveResolver

__all__ = [
    "DEFAULT_GDRIVE_BASE_URL",
    "DEFAULT_MS_GRAPH_BASE_URL",
    "MIME_PDF",
    "MIME_XLSX",
    "MIME_PLAIN_TEXT",
    "GWS_DOC_MIME",
    "GWS_SHEET_MIME",
    "GWS_SLIDE_MIME",
    "ExtractedCloudLink",
    "OutboundLinkAclReport",
    "CloudDrivePort",
    "CloudDriveResolver",
    "CloudDriveAdapter",
    "encode_graph_sharing_token",
    "classify_cloud_drive_url",
    "extract_cloud_drive_links",
]
