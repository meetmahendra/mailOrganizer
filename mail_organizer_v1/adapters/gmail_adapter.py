# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Gmail REST & Local Simulator Adapter (`STEP_03A` § 1 — Implements `MailProviderPort`).

Capabilities:
- History API delta sync (`GET /history?startHistoryId=...`) with `HTTP 404` 2-day fallback
  and `external_msg_hmac` deduplication.
- Stratified 90-day bootstrap (`GET /profile` recorded FIRST before `in:sent` + `in:inbox`).
- Verified `Send-As` alias discovery & spoofing prevention.
- Native Gmail `Drafts` creation (`POST /drafts`) and update (`PUT /drafts/{id}`).
- RFC-5322 (`In-Reply-To`, `References`) MIME assembly and `POST /messages/send`.
- Edge/rate-limit resilience via `get_platform_outbox().enqueue(app_id="mail_organizer", ...)`.
- OAuth state transitions (`UNLINKED`, `LINKED`, `TOKEN_EXPIRED`, `REAUTH_REQUIRED`) + 1-Tap
  magic-link generation via `core_platform.app.identity.magic_link.build_magic_link_url`.
- Compatible with `http://127.0.0.1:8090/gmail/v1/users/me` simulator and `INTERNAL_EMAIL`.
"""

from __future__ import annotations

import asyncio
import base64
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.message import EmailMessage
from email.utils import getaddresses, parseaddr, parsedate_to_datetime
import hashlib
import html
import logging
import re
from typing import Any, Final

logger = logging.getLogger("mail_organizer_v1.adapters.gmail_adapter")

import httpx

from core_platform.app.identity.magic_link import build_magic_link_url
from core_platform.app.outbox.queue import PlatformOutboxQueue, get_platform_outbox

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    AttachmentSourceKind,
    ChannelKind,
    EventDirection,
    ExternalProviderKey,
    OAuthHealthStatus,
    StaffChaseChannel,
)
from mail_organizer_v1.contracts.envelopes import (
    AttachmentMetaDto,
    RawIngressEnvelope,
    dedup_repeated_text_block,
)
from mail_organizer_v1.contracts.ports import ExternalOAuthAndWebhookPort, MailProviderPort
from mail_organizer_v1.platform_ext.core_google_oauth import (
    CoreGoogleReauthRequiredError,
)
from mail_organizer_v1.platform_ext.vault_cipher import compute_blind_hmac

DEFAULT_GMAIL_BASE_URL: Final[str] = "https://gmail.googleapis.com/gmail/v1/users/me"
SIMULATOR_GMAIL_BASE_URL: Final[str] = "http://127.0.0.1:8090/gmail/v1/users/me"
DEFAULT_GOOGLE_TOKEN_URL: Final[str] = "https://oauth2.googleapis.com/token"
_HTML_TAG_RE: Final[re.Pattern[str]] = re.compile(r"<[^>]+>")


class GmailReauthRequiredError(PermissionError):
    """Raised when OAuth refresh fails with `invalid_grant` / revoked credentials."""

    def __init__(
        self,
        message: str,
        *,
        oauth_status: OAuthHealthStatus = OAuthHealthStatus.REAUTH_REQUIRED,
        reauth_magic_link_url: str | None = None,
    ) -> None:
        super().__init__(message)
        self.oauth_status = oauth_status
        self.reauth_magic_link_url = reauth_magic_link_url


@dataclass
class _UserOAuthState:
    access_token: str = ""
    refresh_token: str | None = None
    client_id: str | None = None
    client_secret: str | None = None
    user_phone: str = "+910000000000"
    status: OAuthHealthStatus = OAuthHealthStatus.UNLINKED
    last_reauth_url: str | None = None
    transitions: list[OAuthHealthStatus] = field(default_factory=list)


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _b64url_decode(data: str) -> bytes:
    padded = data.strip() + "=" * ((4 - len(data.strip()) % 4) % 4)
    return base64.urlsafe_b64decode(padded.encode("ascii"))


def _strip_html_to_text(raw_html: str) -> str:
    no_scripts = re.sub(
        r"<(script|style)[^>]*>.*?</\1>",
        " ",
        raw_html,
        flags=re.IGNORECASE | re.DOTALL,
    )
    with_breaks = re.sub(r"<br\s*/?>|</p>|</div>|</tr>", "\n", no_scripts, flags=re.IGNORECASE)
    plain = html.unescape(_HTML_TAG_RE.sub(" ", with_breaks))
    lines = [" ".join(line.split()) for line in plain.splitlines()]
    return "\n".join(line for line in lines if line).strip()


def _format_msg_id_header(msg_id: str) -> str:
    cleaned = msg_id.strip()
    if not cleaned:
        return ""
    if cleaned.startswith("<") and cleaned.endswith(">"):
        return cleaned
    return f"<{cleaned}>"


def build_rfc5322_mime_bytes(
    *,
    from_handle: str | None,
    to_handles: Sequence[str],
    cc_handles: Sequence[str],
    subject: str,
    body_text: str,
    in_reply_to_msg_id: str | None = None,
    references_msg_ids: Sequence[str] = (),
    attachments: Sequence[tuple[str, str, bytes]] = (),
) -> bytes:
    """Construct compliant RFC-5322 MIME bytes with `In-Reply-To` and `References` threading."""
    msg = EmailMessage()
    if from_handle and from_handle.strip():
        msg["From"] = from_handle.strip()
    if to_handles:
        msg["To"] = ", ".join(h.strip() for h in to_handles if h.strip())
    if cc_handles:
        msg["Cc"] = ", ".join(h.strip() for h in cc_handles if h.strip())
    msg["Subject"] = subject.strip()

    formatted_reply_to = _format_msg_id_header(in_reply_to_msg_id or "")
    if formatted_reply_to:
        msg["In-Reply-To"] = formatted_reply_to

    refs: list[str] = []
    for ref in references_msg_ids:
        fmt_ref = _format_msg_id_header(ref)
        if fmt_ref and fmt_ref not in refs:
            refs.append(fmt_ref)
    if formatted_reply_to and formatted_reply_to not in refs:
        refs.append(formatted_reply_to)
    if refs:
        msg["References"] = " ".join(refs)

    msg.set_content(body_text)

    for filename, mime_type, file_bytes in attachments:
        clean_mime = mime_type.strip().lower() if mime_type.strip() else "application/octet-stream"
        if "/" in clean_mime:
            maintype, subtype = clean_mime.split("/", 1)
        else:
            maintype, subtype = "application", "octet-stream"
        msg.add_attachment(
            file_bytes,
            maintype=maintype,
            subtype=subtype,
            filename=filename.strip() or "attachment.bin",
        )

    return msg.as_bytes()


def _extract_mime_parts(
    payload: Mapping[str, Any],
    msg_id: str,
) -> tuple[str, str, list[AttachmentMetaDto]]:
    """Recursively extract `(plain_body, html_body, attachments)` from Gmail message payload."""
    plain_chunks: list[str] = []
    html_chunks: list[str] = []
    attachments: list[AttachmentMetaDto] = []

    def _walk(part: Mapping[str, Any], idx_prefix: str) -> None:
        mime_type = str(part.get("mimeType", "")).strip().lower()
        filename = str(part.get("filename", "")).strip()
        raw_body = part.get("body")
        body_obj: Mapping[str, Any] = raw_body if isinstance(raw_body, Mapping) else {}
        data_b64 = str(body_obj.get("data", "")).strip()
        att_id = str(body_obj.get("attachmentId", "")).strip()
        size_val = int(body_obj.get("size", 0) or 0)

        subparts = part.get("parts")
        has_subparts = isinstance(subparts, list) and len(subparts) > 0

        if filename and (att_id or data_b64):
            raw_bytes = _b64url_decode(data_b64) if data_b64 else b""
            sha_hex = (
                hashlib.sha256(raw_bytes).hexdigest()
                if raw_bytes
                else hashlib.sha256(f"{msg_id}:{att_id}:{filename}".encode("utf-8")).hexdigest()
            )
            attachments.append(
                AttachmentMetaDto(
                    vault_file_id=att_id or f"att-{msg_id}-{idx_prefix}",
                    sha256_hash=sha_hex,
                    source_kind=AttachmentSourceKind.MIME,
                    filename=filename,
                    mime_type=mime_type or "application/octet-stream",
                    byte_size=len(raw_bytes) if raw_bytes else size_val,
                    cloud_url=None,
                    ocr_confidence=1.0,
                    alignment_confidence=1.0,
                    arithmetic_verified=True,
                    is_password_protected=False,
                    is_blocked_extension=False,
                    table_row_count=0,
                    extracted_summary="",
                )
            )
        elif not has_subparts and mime_type == "text/plain" and data_b64:
            plain_chunks.append(_b64url_decode(data_b64).decode("utf-8", errors="replace"))
        elif not has_subparts and mime_type == "text/html" and data_b64:
            html_chunks.append(_b64url_decode(data_b64).decode("utf-8", errors="replace"))

        if has_subparts and isinstance(subparts, list):
            for i, sub in enumerate(subparts):
                if isinstance(sub, Mapping):
                    _walk(sub, f"{idx_prefix}.{i}")

    _walk(payload, "0")
    if not plain_chunks and not html_chunks:
        root_mime = str(payload.get("mimeType", "")).strip().lower()
        root_body = payload.get("body")
        root_b64 = (
            str(root_body.get("data", "")).strip() if isinstance(root_body, Mapping) else ""
        )
        if root_b64:
            decoded_root = _b64url_decode(root_b64).decode("utf-8", errors="replace")
            if root_mime == "text/html":
                html_chunks.append(decoded_root)
            else:
                plain_chunks.append(decoded_root)

    dedup_plain = list(dict.fromkeys(c.strip() for c in plain_chunks if c.strip()))
    dedup_html = list(dict.fromkeys(c.strip() for c in html_chunks if c.strip()))
    return (
        dedup_repeated_text_block("\n".join(dedup_plain).strip()),
        "\n".join(dedup_html).strip(),
        attachments,
    )


def _extract_gmail_message_timestamp(msg_json: Mapping[str, Any]) -> datetime | None:
    """Extract authoritative UTC delivery timestamp from Gmail `internalDate` or `Date` header."""
    internal_ms = msg_json.get("internalDate")
    if internal_ms is not None and str(internal_ms).strip().isdigit():
        return datetime.fromtimestamp(
            int(str(internal_ms).strip()) / 1000.0, tz=timezone.utc
        )
    raw_payload = msg_json.get("payload")
    payload: Mapping[str, Any] = raw_payload if isinstance(raw_payload, Mapping) else {}
    raw_hdr_list = payload.get("headers")
    raw_headers: list[Any] = raw_hdr_list if isinstance(raw_hdr_list, list) else []
    date_val: str | None = None
    for h_item in raw_headers:
        if isinstance(h_item, Mapping) and str(h_item.get("name", "")).strip().lower() == "date":
            date_val = str(h_item.get("value", "")).strip()
            if date_val:
                break
    if not date_val and isinstance(msg_json.get("date"), str):
        date_val = str(msg_json["date"]).strip()
    if date_val:
        try:
            dt_parsed = parsedate_to_datetime(date_val)
            return (
                dt_parsed.replace(tzinfo=timezone.utc)
                if dt_parsed.tzinfo is None
                else dt_parsed.astimezone(timezone.utc)
            )
        except Exception:
            try:
                dt_iso = datetime.fromisoformat(date_val.replace("Z", "+00:00"))
                return (
                    dt_iso.replace(tzinfo=timezone.utc)
                    if dt_iso.tzinfo is None
                    else dt_iso.astimezone(timezone.utc)
                )
            except Exception:
                return None
    return None


def _parse_gmail_message_to_envelope(
    tenant_id: str,
    user_id: int,
    msg_json: Mapping[str, Any],
    owner_aliases: frozenset[str],
    fallback_utc: datetime,
) -> RawIngressEnvelope:
    """Convert Gmail `Users.messages` resource into canonical `RawIngressEnvelope`."""
    ext_msg_id = str(msg_json.get("id", "")).strip()
    ext_thr_id = str(msg_json.get("threadId") or ext_msg_id).strip()
    labels_raw = msg_json.get("labelIds")
    labels = {str(lbl).upper() for lbl in labels_raw} if isinstance(labels_raw, list) else set()

    raw_payload = msg_json.get("payload")
    payload: Mapping[str, Any] = raw_payload if isinstance(raw_payload, Mapping) else {}
    raw_hdr_list = payload.get("headers")
    raw_headers: list[Any] = raw_hdr_list if isinstance(raw_hdr_list, list) else []

    headers_map: dict[str, str] = {}
    for h_item in raw_headers:
        if isinstance(h_item, Mapping):
            h_name = str(h_item.get("name", "")).strip()
            h_val = str(h_item.get("value", "")).strip()
            if h_name:
                headers_map[h_name] = h_val

    lower_headers = {k.lower(): v for k, v in headers_map.items()}
    from_raw = lower_headers.get("from", "")
    disp_name, sender_email = parseaddr(from_raw)
    sender_handle = sender_email.strip().lower() or from_raw.strip().lower() or "unknown@invalid"
    sender_display = disp_name.strip() or sender_handle

    to_pairs = getaddresses([lower_headers.get("to", "")])
    cc_pairs = getaddresses([lower_headers.get("cc", "")])
    bcc_pairs = getaddresses([lower_headers.get("bcc", "")])
    to_handles = tuple(addr.strip().lower() for _, addr in to_pairs if addr.strip())
    cc_handles = tuple(addr.strip().lower() for _, addr in cc_pairs if addr.strip())
    bcc_handles = {addr.strip().lower() for _, addr in bcc_pairs if addr.strip()}

    is_sent = "SENT" in labels or (sender_handle in owner_aliases)
    direction = EventDirection.OUTBOUND if is_sent else EventDirection.INBOUND

    # Detect BCC when inbound message does not list any owner alias in To or Cc
    visible_recipients = set(to_handles) | set(cc_handles)
    bcc_detected = False
    if not is_sent:
        if bool(bcc_handles & owner_aliases) or "bcc" in lower_headers:
            bcc_detected = True
        elif owner_aliases and visible_recipients and not (visible_recipients & owner_aliases):
            bcc_detected = True

    _, reply_to_addr = parseaddr(lower_headers.get("reply-to", ""))
    reply_to_handle = reply_to_addr.strip().lower() or None
    in_reply_to = lower_headers.get("in-reply-to", "").strip() or None
    auth_results = lower_headers.get("authentication-results", "")
    if "dkim=pass" in auth_results.lower() or "spf=pass" in auth_results.lower():
        spf_dkim = "PASS"
    elif "fail" in auth_results.lower():
        spf_dkim = "FAIL"
    else:
        spf_dkim = "UNKNOWN"

    occurred_utc = _extract_gmail_message_timestamp(msg_json)
    if occurred_utc is None:
        occurred_utc = fallback_utc

    plain_body, html_body, att_list = _extract_mime_parts(payload, ext_msg_id)
    resolved_body = (
        plain_body
        if plain_body
        else (_strip_html_to_text(html_body) if html_body else str(msg_json.get("snippet", "")).strip())
    )

    return RawIngressEnvelope(
        tenant_id=tenant_id,
        user_id=user_id,
        channel=ChannelKind.EMAIL,
        external_msg_id=ext_msg_id,
        external_thread_id=ext_thr_id,
        direction=direction,
        sender_handle=sender_handle,
        sender_display_name=sender_display,
        to_handles=to_handles,
        cc_handles=cc_handles,
        bcc_detected=bcc_detected,
        reply_to_handle=reply_to_handle,
        in_reply_to_msg_id=in_reply_to,
        headers_map=headers_map,
        spf_dkim_status=spf_dkim,
        subject=lower_headers.get("subject", ""),
        body_text=resolved_body,
        occurred_at_utc=occurred_utc,
        attachments=tuple(att_list),
    )


class GmailRestAdapter:
    """Production & simulator Gmail adapter implementing `MailProviderPort` (`STEP_03A` § 1)."""

    def __init__(
        self,
        *,
        base_url: str = DEFAULT_GMAIL_BASE_URL,
        oauth_token_url: str = DEFAULT_GOOGLE_TOKEN_URL,
        http_client: httpx.AsyncClient | None = None,
        oauth_broker: ExternalOAuthAndWebhookPort | None = None,
        token_refresher: Callable[[str, int], Awaitable[str]] | None = None,
        core_token_provider: Callable[[str, int, bool], Awaitable[str | None]] | None = None,
        core_reauth_url_builder: Callable[[str, int], str] | None = None,
        reauth_notifier: Callable[[str, int, str], Awaitable[None] | None] | None = None,
        status_callback: Callable[[str, int, OAuthHealthStatus], None] | None = None,
        outbox: PlatformOutboxQueue | None = None,
        clock: ClockPort | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._oauth_token_url = oauth_token_url
        self._external_client = http_client
        self._shared_client: httpx.AsyncClient | None = None
        self._oauth_broker = oauth_broker
        self._token_refresher = token_refresher
        self._core_token_provider = core_token_provider
        self._core_reauth_url_builder = core_reauth_url_builder
        self._reauth_notifier = reauth_notifier
        self._status_callback = status_callback
        self._outbox = outbox
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()

        self._oauth_states: dict[tuple[str, int], _UserOAuthState] = {}
        self._verified_send_as: dict[tuple[str, int], tuple[str, ...]] = {}
        self._sent_message_timestamps: dict[tuple[str, int, str], datetime] = {}

    def _client(self) -> httpx.AsyncClient:
        if self._external_client is not None:
            return self._external_client
        if self._shared_client is None:
            self._shared_client = httpx.AsyncClient(timeout=10.0)
        return self._shared_client

    async def aclose(self) -> None:
        """Close the adapter-owned shared `httpx.AsyncClient` if created."""
        if self._shared_client is not None:
            await self._shared_client.aclose()
            self._shared_client = None

    def _outbox_queue(self) -> PlatformOutboxQueue:
        return self._outbox if self._outbox is not None else get_platform_outbox()

    # ========================================================================
    # OAuth Account Registration & Health State Transitions
    # ========================================================================

    def register_user_oauth(
        self,
        tenant_id: str,
        user_id: int,
        access_token: str,
        *,
        refresh_token: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        user_phone: str = "+910000000000",
        verified_aliases: Sequence[str] = (),
    ) -> None:
        """Register or update per-user OAuth credentials and mark `OAuthHealthStatus.LINKED`."""
        key = (tenant_id.strip(), user_id)
        st = self._oauth_states.setdefault(key, _UserOAuthState())
        st.access_token = access_token.strip()
        if refresh_token is not None:
            st.refresh_token = refresh_token.strip()
        if client_id is not None:
            st.client_id = client_id.strip()
        if client_secret is not None:
            st.client_secret = client_secret.strip()
        st.user_phone = user_phone.strip() or "+910000000000"
        self._set_oauth_status(
            tenant_id,
            user_id,
            OAuthHealthStatus.LINKED if st.access_token else OAuthHealthStatus.UNLINKED,
        )
        if verified_aliases:
            self._verified_send_as[key] = tuple(
                dict.fromkeys(a.strip().lower() for a in verified_aliases if a.strip())
            )

    def get_oauth_status(self, tenant_id: str, user_id: int) -> OAuthHealthStatus:
        st = self._oauth_states.get((tenant_id.strip(), user_id))
        return st.status if st is not None else OAuthHealthStatus.UNLINKED

    def get_oauth_transitions(self, tenant_id: str, user_id: int) -> tuple[OAuthHealthStatus, ...]:
        st = self._oauth_states.get((tenant_id.strip(), user_id))
        return tuple(st.transitions) if st is not None else ()

    def get_last_reauth_link(self, tenant_id: str, user_id: int) -> str | None:
        st = self._oauth_states.get((tenant_id.strip(), user_id))
        return st.last_reauth_url if st is not None else None

    def _is_sos_simulator(self) -> bool:
        return ":8090" in self._base_url.lower()

    def _set_oauth_status(
        self,
        tenant_id: str,
        user_id: int,
        new_status: OAuthHealthStatus,
    ) -> None:
        key = (tenant_id.strip(), user_id)
        st = self._oauth_states.setdefault(key, _UserOAuthState())
        st.status = new_status
        st.transitions.append(new_status)
        if self._status_callback is not None:
            self._status_callback(tenant_id.strip(), user_id, new_status)

    async def _resolve_access_token(
        self,
        tenant_id: str,
        user_id: int,
        explicit_token: str | None = None,
    ) -> str:
        if explicit_token is not None and explicit_token.strip():
            return explicit_token.strip()
        key = (tenant_id.strip(), user_id)
        st = self._oauth_states.get(key)
        if st is not None and st.access_token:
            return st.access_token
        if self._core_token_provider is not None:
            try:
                core_tok = await self._core_token_provider(tenant_id.strip(), user_id, False)
            except CoreGoogleReauthRequiredError as exc:
                self._set_oauth_status(tenant_id, user_id, OAuthHealthStatus.REAUTH_REQUIRED)
                reauth_st = self._oauth_states.setdefault(key, _UserOAuthState())
                reauth_st.last_reauth_url = exc.reauth_url
                if self._reauth_notifier is not None and exc.reauth_url:
                    maybe_awaitable = self._reauth_notifier(
                        tenant_id.strip(), user_id, exc.reauth_url
                    )
                    if maybe_awaitable is not None:
                        await maybe_awaitable
                raise GmailReauthRequiredError(
                    str(exc),
                    oauth_status=OAuthHealthStatus.REAUTH_REQUIRED,
                    reauth_magic_link_url=exc.reauth_url or None,
                ) from exc
            if core_tok and core_tok.strip():
                self._set_oauth_status(tenant_id, user_id, OAuthHealthStatus.LINKED)
                return core_tok.strip()
        if self._oauth_broker is not None:
            tok = await self._oauth_broker.get_valid_access_token(
                tenant_id,
                user_id,
                ExternalProviderKey.GOOGLE_DRIVE,
                self._clock.now_utc(),
            )
            self.register_user_oauth(tenant_id, user_id, tok)
            return tok
        self._set_oauth_status(tenant_id, user_id, OAuthHealthStatus.UNLINKED)
        raise PermissionError(f"No Gmail OAuth token linked for ({tenant_id}, {user_id}).")

    async def _handle_401_and_refresh(self, tenant_id: str, user_id: int) -> str:
        """Transition `TOKEN_EXPIRED` -> refresh -> `LINKED` or `REAUTH_REQUIRED` + 1-Tap link."""
        clean_tid = tenant_id.strip()
        key = (clean_tid, user_id)
        self._set_oauth_status(clean_tid, user_id, OAuthHealthStatus.TOKEN_EXPIRED)
        st = self._oauth_states.setdefault(key, _UserOAuthState())

        try:
            if self._core_token_provider is not None and not st.access_token:
                fresh_core = await self._core_token_provider(clean_tid, user_id, True)
                if fresh_core and fresh_core.strip():
                    self._set_oauth_status(clean_tid, user_id, OAuthHealthStatus.LINKED)
                    return fresh_core.strip()

            if self._token_refresher is not None:
                fresh_tok = (await self._token_refresher(clean_tid, user_id)).strip()
                if not fresh_tok:
                    raise ValueError("invalid_grant: empty refreshed token")
                st.access_token = fresh_tok
                self._set_oauth_status(clean_tid, user_id, OAuthHealthStatus.LINKED)
                return fresh_tok

            if st.refresh_token:
                resp = await self._client().post(
                    self._oauth_token_url,
                    data={
                        "grant_type": "refresh_token",
                        "refresh_token": st.refresh_token,
                        "client_id": st.client_id or "",
                        "client_secret": st.client_secret or "",
                    },
                )
                if resp.status_code == 200:
                    payload = resp.json()
                    fresh_tok2 = str(payload.get("access_token", "")).strip()
                    if fresh_tok2:
                        st.access_token = fresh_tok2
                        self._set_oauth_status(clean_tid, user_id, OAuthHealthStatus.LINKED)
                        return fresh_tok2
                err_body = resp.text.lower()
                raise ValueError(f"oauth_refresh_failed ({resp.status_code}): {err_body}")

            raise ValueError("invalid_grant: no refresh_token available")
        except Exception as exc:
            self._set_oauth_status(clean_tid, user_id, OAuthHealthStatus.REAUTH_REQUIRED)
            magic_url = (
                exc.reauth_url
                if isinstance(exc, CoreGoogleReauthRequiredError) and exc.reauth_url
                else (
                    self._core_reauth_url_builder(clean_tid, user_id)
                    if self._core_reauth_url_builder is not None and not st.user_phone
                    else build_magic_link_url(
                        user_id=str(user_id),
                        phone_number=st.user_phone,
                        tenant_id=clean_tid,
                    )
                )
            )
            st.last_reauth_url = magic_url
            if self._reauth_notifier is not None:
                maybe_awaitable = self._reauth_notifier(clean_tid, user_id, magic_url)
                if maybe_awaitable is not None:
                    await maybe_awaitable
            raise GmailReauthRequiredError(
                f"Gmail OAuth token revoked or expired (`REAUTH_REQUIRED`): {exc}",
                oauth_status=OAuthHealthStatus.REAUTH_REQUIRED,
                reauth_magic_link_url=magic_url,
            ) from exc

    @staticmethod
    def _is_rate_limit_response(resp: httpx.Response) -> bool:
        if resp.status_code == 429:
            return True
        if resp.status_code == 403:
            body_low = resp.text.lower()
            return any(
                marker in body_low
                for marker in (
                    "ratelimitexceeded",
                    "userratelimitexceeded",
                    "quotaexceeded",
                    "too many requests",
                )
            )
        return False

    async def _request_gmail(
        self,
        method: str,
        path: str,
        *,
        tenant_id: str,
        user_id: int,
        access_token: str | None = None,
        params: Mapping[str, Any] | None = None,
        json_body: Mapping[str, Any] | None = None,
    ) -> httpx.Response:
        token = await self._resolve_access_token(tenant_id, user_id, access_token)
        url = f"{self._base_url}/{path.lstrip('/')}"
        headers = {"Authorization": f"Bearer {token}"}
        backoffs = (0.5, 1.5, 3.0)
        resp = await self._client().request(
            method, url, headers=headers, params=params, json=json_body
        )
        if resp.status_code == 401:
            refreshed_token = await self._handle_401_and_refresh(tenant_id, user_id)
            headers = {"Authorization": f"Bearer {refreshed_token}"}
            resp = await self._client().request(
                method,
                url,
                headers=headers,
                params=params,
                json=json_body,
            )

        for delay in backoffs:
            if not self._is_rate_limit_response(resp):
                break
            retry_after_raw = resp.headers.get("Retry-After", "").strip()
            sleep_s = delay
            if retry_after_raw:
                try:
                    sleep_s = max(0.1, min(float(retry_after_raw), 5.0))
                except ValueError:
                    sleep_s = delay
            logger.warning(
                "[GmailRestAdapter] Rate limited (%s) on %s %s; backing off %.2fs",
                resp.status_code,
                method,
                path,
                sleep_s,
            )
            await asyncio.sleep(sleep_s)
            resp = await self._client().request(
                method, url, headers=headers, params=params, json=json_body
            )

        if resp.is_success:
            if self.get_oauth_status(tenant_id, user_id) != OAuthHealthStatus.LINKED:
                self._set_oauth_status(tenant_id, user_id, OAuthHealthStatus.LINKED)
        return resp

    # ========================================================================
    # 1. Verified Send-As Alias Discovery & Enforcement
    # ========================================================================

    async def fetch_send_as_aliases(
        self,
        tenant_id: str,
        user_id: int,
        *,
        access_token: str | None = None,
    ) -> tuple[str, ...]:
        """Fetch verified `Send-As` aliases via `GET /settings/sendAs` (`STEP_03A` § 1.1)."""
        resp = await self._request_gmail(
            "GET",
            "/settings/sendAs",
            tenant_id=tenant_id,
            user_id=user_id,
            access_token=access_token,
        )
        if resp.status_code == 404:
            prof_resp = await self._request_gmail(
                "GET",
                "/profile",
                tenant_id=tenant_id,
                user_id=user_id,
                access_token=access_token,
            )
            prof_resp.raise_for_status()
            prof_json = prof_resp.json()
            email_fb = (
                str(prof_json.get("emailAddress", "")).strip().lower()
                if isinstance(prof_json, dict)
                else ""
            )
            fb_tuple = (email_fb,) if email_fb and "@" in email_fb else ()
            self._verified_send_as[(tenant_id.strip(), user_id)] = fb_tuple
            return fb_tuple
        resp.raise_for_status()
        body = resp.json()
        send_as_list = body.get("sendAs", []) if isinstance(body, dict) else []

        verified: list[str] = []
        primary: str | None = None
        for entry in send_as_list:
            if not isinstance(entry, dict):
                continue
            email_val = str(entry.get("sendAsEmail", "")).strip().lower()
            if not email_val or "@" not in email_val:
                continue
            ver_status = str(entry.get("verificationStatus", "")).strip().lower()
            is_primary = bool(entry.get("isPrimary")) or bool(entry.get("isDefault"))
            if is_primary or ver_status in {"accepted", ""}:
                if is_primary:
                    primary = email_val
                if email_val not in verified:
                    verified.append(email_val)

        if primary and primary in verified:
            verified.remove(primary)
            verified.insert(0, primary)

        result = tuple(verified)
        self._verified_send_as[(tenant_id.strip(), user_id)] = result
        return result

    async def resolve_verified_send_as(
        self,
        tenant_id: str,
        user_id: int,
        *,
        requested_from: str | None = None,
        recipient_context_handles: Sequence[str] = (),
        access_token: str | None = None,
    ) -> str | None:
        """Verify `requested_from` or select matching verified `Send-As` alias."""
        key = (tenant_id.strip(), user_id)
        aliases = self._verified_send_as.get(key)
        if aliases is None and requested_from is not None:
            aliases = await self.fetch_send_as_aliases(
                tenant_id, user_id, access_token=access_token
            )

        if requested_from is not None and requested_from.strip():
            _, addr = parseaddr(requested_from)
            norm_req = (addr or requested_from).strip().lower()
            if aliases is not None and norm_req not in aliases:
                raise ValueError(
                    f"Send-As alias '{norm_req}' is not a verified alias for user {user_id}."
                )
            return requested_from.strip()

        if not aliases:
            return None

        lowered_ctx = {h.strip().lower() for h in recipient_context_handles if h.strip()}
        for alias in aliases:
            if alias in lowered_ctx:
                return alias
        return aliases[0]

    # ========================================================================
    # 2. Bootstrap Stratified 90d & History Delta Sync (`STEP_03A` § 1.2–1.5)
    # ========================================================================

    async def _list_message_refs_paginated(
        self,
        tenant_id: str,
        user_id: int,
        query: str,
        *,
        label_id: str | None = None,
        max_total: int = 500,
        access_token: str | None = None,
    ) -> list[tuple[str, str | None]]:
        """Paginate `GET /messages` up to `max_total` (`500` seed cap), preserving `(msg_id, thread_id)`."""
        collected: list[tuple[str, str | None]] = []
        page_token: str | None = None
        while len(collected) < max_total:
            params: dict[str, Any] = {
                "maxResults": min(100, max_total - len(collected)),
            }
            if label_id is not None:
                params["labelIds"] = label_id
            elif query:
                params["q"] = query
            if page_token:
                params["pageToken"] = page_token
            resp = await self._request_gmail(
                "GET",
                "/messages",
                tenant_id=tenant_id,
                user_id=user_id,
                access_token=access_token,
                params=params,
            )
            resp.raise_for_status()
            body = resp.json()
            msgs = body.get("messages", []) if isinstance(body, dict) else []
            for item in msgs:
                if isinstance(item, dict) and item.get("id"):
                    raw_tid = item.get("threadId")
                    tid_str = str(raw_tid).strip() if isinstance(raw_tid, str) and raw_tid.strip() else None
                    collected.append((str(item["id"]), tid_str))
            next_tok = body.get("nextPageToken") if isinstance(body, dict) else None
            if not isinstance(next_tok, str) or not next_tok.strip():
                break
            page_token = next_tok.strip()
        return collected

    async def _list_message_ids_paginated(
        self,
        tenant_id: str,
        user_id: int,
        query: str,
        *,
        label_id: str | None = None,
        max_total: int = 500,
        access_token: str | None = None,
    ) -> list[str]:
        refs = await self._list_message_refs_paginated(
            tenant_id,
            user_id,
            query,
            label_id=label_id,
            max_total=max_total,
            access_token=access_token,
        )
        return [mid for mid, _ in refs]

    async def list_thread_ids(
        self,
        tenant_id: str,
        user_id: int,
        *,
        max_total: int = 1000,
        access_token: str | None = None,
    ) -> list[str]:
        """List external Gmail thread IDs via `GET /threads` for 1-time HMAC backfill."""
        collected: list[str] = []
        page_token: str | None = None
        while len(collected) < max_total:
            params: dict[str, Any] = {"maxResults": min(500, max_total - len(collected))}
            if page_token:
                params["pageToken"] = page_token
            resp = await self._request_gmail(
                "GET",
                "/threads",
                tenant_id=tenant_id,
                user_id=user_id,
                access_token=access_token,
                params=params,
            )
            if not resp.is_success:
                break
            body = resp.json()
            thrs = body.get("threads", []) if isinstance(body, dict) else []
            for item in thrs:
                if isinstance(item, dict) and item.get("id"):
                    tid_str = str(item["id"]).strip()
                    if tid_str and not tid_str.startswith("ext:"):
                        collected.append(tid_str)
            next_tok = body.get("nextPageToken") if isinstance(body, dict) else None
            if not isinstance(next_tok, str) or not next_tok.strip():
                break
            page_token = next_tok.strip()
        return collected

    async def fetch_thread_reply_headers(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        *,
        access_token: str | None = None,
    ) -> tuple[str | None, tuple[str, ...]]:
        """Fetch latest inbound RFC `Message-ID` & `References` chain from `GET /threads/{id}`."""
        from mail_organizer_v1.contracts.envelopes import extract_rfc_reply_headers

        wire_tid = self._clean_gmail_thread_id(external_thread_id)
        if wire_tid is None:
            return None, ()
        try:
            resp = await self._request_gmail(
                "GET",
                f"/threads/{wire_tid}",
                tenant_id=tenant_id.strip(),
                user_id=int(user_id),
                access_token=access_token,
                params={"format": "metadata"},
            )
            if not resp.is_success:
                return None, ()
            body = resp.json()
            msgs = body.get("messages", []) if isinstance(body, Mapping) else []
            last_msg_id: str | None = None
            refs_acc: tuple[str, ...] = ()
            for m_item in msgs:
                if not isinstance(m_item, Mapping):
                    continue
                payload = m_item.get("payload")
                hdr_list = payload.get("headers", []) if isinstance(payload, Mapping) else []
                hdr_map: dict[str, str] = {}
                for h_obj in hdr_list:
                    if isinstance(h_obj, Mapping) and h_obj.get("name"):
                        hdr_map[str(h_obj["name"])] = str(h_obj.get("value") or "")
                m_id, refs_acc = extract_rfc_reply_headers(hdr_map, prior_references=refs_acc)
                lbls = {str(x).upper() for x in (m_item.get("labelIds") or [])}
                if m_id and "SENT" not in lbls:
                    last_msg_id = m_id
                elif m_id and last_msg_id is None:
                    last_msg_id = m_id
            return last_msg_id, refs_acc
        except Exception:
            return None, ()

    async def fetch_thread_outbound_recipients(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        *,
        access_token: str | None = None,
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        """Return `(to_handles, cc_handles)` of the newest `SENT` message in a Gmail thread (v2.0.7 heal path)."""
        from email.utils import getaddresses

        wire_tid = self._clean_gmail_thread_id(external_thread_id)
        if wire_tid is None:
            return (), ()
        try:
            resp = await self._request_gmail(
                "GET",
                f"/threads/{wire_tid}",
                tenant_id=tenant_id.strip(),
                user_id=int(user_id),
                access_token=access_token,
                params={"format": "metadata", "metadataHeaders": ["To", "Cc"]},
            )
            if not resp.is_success:
                return (), ()
            body = resp.json()
            msgs = body.get("messages", []) if isinstance(body, Mapping) else []
            to_out: tuple[str, ...] = ()
            cc_out: tuple[str, ...] = ()
            for m_item in msgs:
                if not isinstance(m_item, Mapping):
                    continue
                lbls = {str(x).upper() for x in (m_item.get("labelIds") or [])}
                if "SENT" not in lbls:
                    continue
                payload = m_item.get("payload")
                hdrs = payload.get("headers", []) if isinstance(payload, Mapping) else []
                hmap = {
                    str(h.get("name", "")).lower(): str(h.get("value") or "")
                    for h in hdrs
                    if isinstance(h, Mapping)
                }
                to_out = tuple(a.strip().lower() for _, a in getaddresses([hmap.get("to", "")]) if a.strip())
                cc_out = tuple(a.strip().lower() for _, a in getaddresses([hmap.get("cc", "")]) if a.strip())
            return to_out, cc_out
        except Exception:
            return (), ()

    async def fetch_full_thread_envelopes(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        *,
        access_token: str | None = None,
    ) -> list[RawIngressEnvelope]:
        """Hydrate an entire Gmail thread (`GET /threads/{id}?format=full`) with `0` message cap (`STEP_03A v1.3`)."""
        wire_tid = self._clean_gmail_thread_id(external_thread_id)
        if wire_tid is None:
            return []
        owner_aliases = frozenset(self._verified_send_as.get((tenant_id.strip(), int(user_id)), ()))
        now_utc = self._clock.now_utc()
        resp = await self._request_gmail(
            "GET",
            f"/threads/{wire_tid}",
            tenant_id=tenant_id.strip(),
            user_id=int(user_id),
            access_token=access_token,
            params={"format": "full"},
        )
        if resp.status_code in (403, 404, 410):
            logger.warning(
                "[GmailRestAdapter] Skipping inaccessible thread %s (HTTP %s) for (%s, %s)",
                wire_tid,
                resp.status_code,
                tenant_id,
                user_id,
            )
            return []
        resp.raise_for_status()
        body = resp.json()
        msgs = body.get("messages", []) if isinstance(body, Mapping) else []
        envelopes: list[RawIngressEnvelope] = []
        seen_mids: set[str] = set()
        for m_item in msgs:
            if not isinstance(m_item, dict):
                continue
            mid_val = str(m_item.get("id") or "").strip()
            if not mid_val or mid_val in seen_mids:
                continue
            seen_mids.add(mid_val)
            m_with_tid = dict(m_item)
            if not m_with_tid.get("threadId"):
                m_with_tid["threadId"] = str(body.get("id") or wire_tid)
            envelopes.append(
                _parse_gmail_message_to_envelope(
                    tenant_id, int(user_id), m_with_tid, owner_aliases, now_utc
                )
            )
        envelopes.sort(key=lambda e: e.occurred_at_utc)
        return envelopes

    async def _fetch_messages_by_ids(
        self,
        tenant_id: str,
        user_id: int,
        msg_ids: Sequence[str],
        *,
        access_token: str | None = None,
    ) -> list[RawIngressEnvelope]:
        owner_aliases = frozenset(self._verified_send_as.get((tenant_id.strip(), user_id), ()))
        now_utc = self._clock.now_utc()
        envelopes: list[RawIngressEnvelope] = []
        seen: set[str] = set()
        pace_burst = len(msg_ids) > 25 and not self._is_sos_simulator()
        for idx, mid in enumerate(msg_ids):
            clean_mid = mid.strip()
            if not clean_mid or clean_mid in seen:
                continue
            seen.add(clean_mid)
            if pace_burst and idx > 0:
                await asyncio.sleep(0.025)
            resp = await self._request_gmail(
                "GET",
                f"/messages/{clean_mid}",
                tenant_id=tenant_id,
                user_id=user_id,
                access_token=access_token,
                params={"format": "full"},
            )
            if resp.status_code in (403, 404, 410):
                logger.warning(
                    "[GmailRestAdapter] Skipping inaccessible message %s (HTTP %s) for (%s, %s)",
                    clean_mid,
                    resp.status_code,
                    tenant_id,
                    user_id,
                )
                continue
            resp.raise_for_status()
            msg_json = resp.json()
            if isinstance(msg_json, dict):
                envelopes.append(
                    _parse_gmail_message_to_envelope(
                        tenant_id, user_id, msg_json, owner_aliases, now_utc
                    )
                )
        return envelopes

    async def fetch_stratified_90d(
        self,
        tenant_id: str,
        user_id: int,
        since_utc: datetime,
        *,
        access_token: str | None = None,
    ) -> tuple[list[RawIngressEnvelope], str | None]:
        """Record `initial_history_id` from `/profile` FIRST, then paginate 90d sent + inbox."""
        prof_resp = await self._request_gmail(
            "GET",
            "/profile",
            tenant_id=tenant_id,
            user_id=user_id,
            access_token=access_token,
        )
        prof_resp.raise_for_status()
        prof_json = prof_resp.json()
        initial_history_id = (
            str(prof_json["historyId"])
            if isinstance(prof_json, dict) and prof_json.get("historyId") is not None
            else None
        )
        if (
            isinstance(prof_json, dict)
            and isinstance(prof_json.get("emailAddress"), str)
            and (tenant_id.strip(), user_id) not in self._verified_send_as
        ):
            self._verified_send_as[(tenant_id.strip(), user_id)] = (
                str(prof_json["emailAddress"]).strip().lower(),
            )

        sent_refs = await self._list_message_refs_paginated(
            tenant_id,
            user_id,
            "in:sent newer_than:90d",
            access_token=access_token,
        )
        inbox_refs = await self._list_message_refs_paginated(
            tenant_id,
            user_id,
            "in:inbox newer_than:90d",
            access_token=access_token,
        )
        if self._is_sos_simulator() and not sent_refs and not inbox_refs:
            sent_refs = await self._list_message_refs_paginated(
                tenant_id,
                user_id,
                "",
                label_id="SENT",
                access_token=access_token,
            )
            inbox_refs = await self._list_message_refs_paginated(
                tenant_id,
                user_id,
                "",
                label_id="INBOX",
                access_token=access_token,
            )

        seed_mids_by_tid: dict[str, list[str]] = {}
        orphan_mids: list[str] = []
        seen_seed_mids: set[str] = set()
        for mid, tid_opt in (*sent_refs, *inbox_refs):
            clean_mid = mid.strip()
            if not clean_mid or clean_mid in seen_seed_mids:
                continue
            seen_seed_mids.add(clean_mid)
            if tid_opt:
                seed_mids_by_tid.setdefault(tid_opt, []).append(clean_mid)
            else:
                orphan_mids.append(clean_mid)

        envelopes: list[RawIngressEnvelope] = []
        seen_hydrated_mids: set[str] = set()
        pace_threads = len(seed_mids_by_tid) > 25 and not self._is_sos_simulator()
        for t_idx, (seed_tid, fallback_mids) in enumerate(seed_mids_by_tid.items()):
            if pace_threads and t_idx > 0:
                await asyncio.sleep(0.025)
            thr_envs = await self.fetch_full_thread_envelopes(
                tenant_id, user_id, seed_tid, access_token=access_token
            )
            if thr_envs:
                for env_item in thr_envs:
                    if env_item.external_msg_id not in seen_hydrated_mids:
                        seen_hydrated_mids.add(env_item.external_msg_id)
                        envelopes.append(env_item)
            else:
                orphan_mids.extend(fallback_mids)

        if orphan_mids:
            for env_item in await self._fetch_messages_by_ids(
                tenant_id, user_id, orphan_mids, access_token=access_token
            ):
                if env_item.external_msg_id not in seen_hydrated_mids:
                    seen_hydrated_mids.add(env_item.external_msg_id)
                    envelopes.append(env_item)

        cutoff = since_utc.astimezone(timezone.utc)
        qualifying_tids = {
            env.external_thread_id for env in envelopes if env.occurred_at_utc >= cutoff
        }
        filtered = [env for env in envelopes if env.external_thread_id in qualifying_tids]
        if self._is_sos_simulator() and not filtered and envelopes:
            sim_latest = max(env.occurred_at_utc for env in envelopes)
            from datetime import timedelta

            sim_cutoff = sim_latest - timedelta(days=90)
            sim_tids = {
                env.external_thread_id for env in envelopes if env.occurred_at_utc >= sim_cutoff
            }
            filtered = [env for env in envelopes if env.external_thread_id in sim_tids]
        return filtered, initial_history_id

    async def fetch_history_delta(
        self,
        tenant_id: str,
        user_id: int,
        start_history_id: str,
        *,
        access_token: str | None = None,
        known_msg_hmacs: frozenset[str] | set[str] | None = None,
        k_hmac: bytes | None = None,
    ) -> tuple[list[RawIngressEnvelope], str]:
        """Fetch delta via `/history?startHistoryId=...`; fallback to `newer_than:2d` on 404."""
        msg_ids: list[str] = []
        latest_history_id = start_history_id.strip()
        page_token: str | None = None

        clean_start = start_history_id.strip()
        while True:
            if clean_start == "boot_local_0":
                # Local bootstrap sentinel cannot be passed to Gmail /history; jump straight to recovery.
                resp = httpx.Response(404)
            else:
                params: dict[str, Any] = {
                    "startHistoryId": clean_start,
                    "historyTypes": "messageAdded",
                }
                if page_token:
                    params["pageToken"] = page_token
                resp = await self._request_gmail(
                    "GET",
                    "/history",
                    tenant_id=tenant_id,
                    user_id=user_id,
                    access_token=access_token,
                    params=params,
                )

            if resp.status_code in (400, 404):
                # Expired historyId fallback: newer_than:2d with external_msg_hmac dedup
                prof_resp = await self._request_gmail(
                    "GET",
                    "/profile",
                    tenant_id=tenant_id,
                    user_id=user_id,
                    access_token=access_token,
                )
                prof_resp.raise_for_status()
                p_json = prof_resp.json()
                fresh_hist = (
                    str(p_json.get("historyId", start_history_id))
                    if isinstance(p_json, dict)
                    else start_history_id
                )
                fallback_ids = await self._list_message_ids_paginated(
                    tenant_id,
                    user_id,
                    "newer_than:2d",
                    access_token=access_token,
                )
                deduped_ids: list[str] = []
                for mid in fallback_ids:
                    msg_hmac = (
                        compute_blind_hmac(mid, k_hmac)
                        if k_hmac is not None
                        else hashlib.sha256(mid.strip().lower().encode("utf-8")).hexdigest()
                    )
                    if known_msg_hmacs is not None and msg_hmac in known_msg_hmacs:
                        continue
                    deduped_ids.append(mid)
                envs = await self._fetch_messages_by_ids(
                    tenant_id, user_id, deduped_ids, access_token=access_token
                )
                return envs, fresh_hist

            resp.raise_for_status()
            body = resp.json()
            if isinstance(body, dict):
                if body.get("historyId") is not None:
                    latest_history_id = str(body["historyId"])
                for h_rec in body.get("history", []):
                    if not isinstance(h_rec, dict):
                        continue
                    for added in h_rec.get("messagesAdded", []):
                        if isinstance(added, dict) and isinstance(added.get("message"), dict):
                            mid_val = added["message"].get("id")
                            if mid_val:
                                msg_ids.append(str(mid_val))
                    if not h_rec.get("messagesAdded") and isinstance(h_rec.get("messages"), list):
                        for m_item in h_rec["messages"]:
                            if isinstance(m_item, dict) and m_item.get("id"):
                                msg_ids.append(str(m_item["id"]))
                next_tok = body.get("nextPageToken")
                if isinstance(next_tok, str) and next_tok.strip():
                    page_token = next_tok.strip()
                    continue
            break

        envelopes = await self._fetch_messages_by_ids(
            tenant_id, user_id, msg_ids, access_token=access_token
        )
        return envelopes, latest_history_id

    async def search_archive_messages(
        self,
        tenant_id: str,
        user_id: int,
        query: str,
        max_results: int = 25,
        *,
        access_token: str | None = None,
    ) -> list[RawIngressEnvelope]:
        """Search mailbox archive via `GET /messages?q=...` (`STEP_03A` § 1.4)."""
        ids = await self._list_message_ids_paginated(
            tenant_id,
            user_id,
            query,
            max_total=max(1, max_results),
            access_token=access_token,
        )
        return await self._fetch_messages_by_ids(
            tenant_id, user_id, ids[:max_results], access_token=access_token
        )

    @staticmethod
    def _clean_gmail_thread_id(raw_thread_id: str) -> str | None:
        cleaned = raw_thread_id.strip()
        if not cleaned or cleaned.startswith("ext:") or cleaned.startswith("o1:"):
            return None
        return cleaned

    async def has_external_sent_reply_since(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        since_utc: datetime,
        *,
        access_token: str | None = None,
    ) -> bool:
        """Return True if native `SENT` reply exists on thread after `since_utc`."""
        wire_tid = self._clean_gmail_thread_id(external_thread_id)
        if wire_tid is None:
            return False
        resp = await self._request_gmail(
            "GET",
            f"/threads/{wire_tid}",
            tenant_id=tenant_id,
            user_id=user_id,
            access_token=access_token,
            params={"format": "metadata"},
        )
        if resp.status_code == 404:
            return False
        resp.raise_for_status()
        body = resp.json()
        msgs = body.get("messages", []) if isinstance(body, dict) else []
        cutoff_utc = since_utc.astimezone(timezone.utc)
        owner_aliases = frozenset(self._verified_send_as.get((tenant_id.strip(), user_id), ()))

        for msg in msgs:
            if not isinstance(msg, dict):
                continue
            labels = {
                str(lbl).upper()
                for lbl in (msg.get("labelIds") or [])
                if isinstance(lbl, str)
            }
            m_payload = msg.get("payload")
            payload: dict[str, Any] = m_payload if isinstance(m_payload, dict) else {}
            m_hdrs = payload.get("headers")
            hdrs: list[Any] = m_hdrs if isinstance(m_hdrs, list) else []
            from_addr = ""
            for h in hdrs:
                if isinstance(h, dict) and str(h.get("name", "")).lower() == "from":
                    _, parsed_from = parseaddr(str(h.get("value", "")))
                    from_addr = parsed_from.strip().lower()
                    break

            is_sent = "SENT" in labels or (bool(from_addr) and from_addr in owner_aliases)
            if not is_sent:
                continue

            internal_ms = msg.get("internalDate")
            if internal_ms is not None and str(internal_ms).strip().isdigit():
                msg_utc = datetime.fromtimestamp(
                    int(str(internal_ms).strip()) / 1000.0, tz=timezone.utc
                )
                if msg_utc > cutoff_utc:
                    return True
        return False

    # ========================================================================
    # 3. Native Drafts Sync & Outbound Send with Outbox Fallback
    # ========================================================================

    def _enqueue_gmail_outbox(
        self,
        *,
        operation: str,
        tenant_id: str,
        user_id: int,
        endpoint_path: str,
        http_method: str,
        request_body: dict[str, Any],
        idempotency_seed: str,
    ) -> str:
        item_id = hashlib.sha256(
            f"gmail|{tenant_id}|{user_id}|{operation}|{idempotency_seed}".encode("utf-8")
        ).hexdigest()[:32]
        queued_id = self._outbox_queue().enqueue(
            app_id="mail_organizer",
            target="gmail_api",
            payload={
                "operation": operation,
                "tenant_id": tenant_id,
                "user_id": user_id,
                "method": http_method,
                "path": endpoint_path,
                "body": request_body,
            },
            item_id=item_id,
        )
        return f"OUTBOX:{queued_id}"

    async def create_native_draft(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        to_handles: Sequence[str],
        cc_handles: Sequence[str],
        subject: str,
        body_text: str,
        *,
        from_alias: str | None = None,
        in_reply_to_msg_id: str | None = None,
        references_msg_ids: Sequence[str] = (),
        attachments: Sequence[tuple[str, str, bytes]] = (),
        draft_id: str | None = None,
        mime_rfc2822_bytes: bytes | None = None,
        access_token: str | None = None,
    ) -> str:
        """Create (`POST /drafts`) or update (`PUT /drafts/{id}`) a native Gmail draft."""
        if draft_id is not None and draft_id.strip():
            return await self.update_native_draft(
                tenant_id=tenant_id,
                user_id=user_id,
                draft_id=draft_id.strip(),
                external_thread_id=external_thread_id,
                to_handles=to_handles,
                cc_handles=cc_handles,
                subject=subject,
                body_text=body_text,
                from_alias=from_alias,
                in_reply_to_msg_id=in_reply_to_msg_id,
                references_msg_ids=references_msg_ids,
                attachments=attachments,
                mime_rfc2822_bytes=mime_rfc2822_bytes,
                access_token=access_token,
            )

        verified_from = await self.resolve_verified_send_as(
            tenant_id,
            user_id,
            requested_from=from_alias,
            access_token=access_token,
        )
        raw_mime = (
            mime_rfc2822_bytes
            if mime_rfc2822_bytes is not None
            else build_rfc5322_mime_bytes(
                from_handle=verified_from,
                to_handles=to_handles,
                cc_handles=cc_handles,
                subject=subject,
                body_text=body_text,
                in_reply_to_msg_id=in_reply_to_msg_id,
                references_msg_ids=references_msg_ids,
                attachments=attachments,
            )
        )
        wire_tid = self._clean_gmail_thread_id(external_thread_id)
        msg_obj: dict[str, Any] = {"raw": _b64url_encode(raw_mime)}
        if wire_tid is not None:
            msg_obj["threadId"] = wire_tid
        req_json: dict[str, Any] = {"message": msg_obj}
        if self._is_sos_simulator():
            req_json.update(
                {
                    "raw": _b64url_encode(raw_mime),
                    "to": ", ".join(h.strip() for h in to_handles if h.strip()),
                    "cc": ", ".join(h.strip() for h in cc_handles if h.strip()),
                    "subject": subject,
                    "body_text": body_text,
                }
            )
            if wire_tid is not None:
                req_json["threadId"] = wire_tid

        try:
            resp = await self._request_gmail(
                "POST",
                "/drafts",
                tenant_id=tenant_id,
                user_id=user_id,
                access_token=access_token,
                json_body=req_json,
            )
            if resp.status_code == 429 or resp.status_code >= 500:
                return self._enqueue_gmail_outbox(
                    operation="create_draft",
                    tenant_id=tenant_id,
                    user_id=user_id,
                    endpoint_path="/drafts",
                    http_method="POST",
                    request_body=req_json,
                    idempotency_seed=f"{external_thread_id}|{subject}|{len(raw_mime)}",
                )
            resp.raise_for_status()
            data = resp.json()
            return str(data.get("id", "draft-created")) if isinstance(data, dict) else "draft-created"
        except httpx.TransportError:
            return self._enqueue_gmail_outbox(
                operation="create_draft",
                tenant_id=tenant_id,
                user_id=user_id,
                endpoint_path="/drafts",
                http_method="POST",
                request_body=req_json,
                idempotency_seed=f"{external_thread_id}|{subject}|{len(raw_mime)}",
            )

    async def update_native_draft(
        self,
        tenant_id: str,
        user_id: int,
        draft_id: str,
        external_thread_id: str,
        to_handles: Sequence[str],
        cc_handles: Sequence[str],
        subject: str,
        body_text: str,
        *,
        from_alias: str | None = None,
        in_reply_to_msg_id: str | None = None,
        references_msg_ids: Sequence[str] = (),
        attachments: Sequence[tuple[str, str, bytes]] = (),
        mime_rfc2822_bytes: bytes | None = None,
        access_token: str | None = None,
    ) -> str:
        """Update an existing native Gmail draft via `PUT /drafts/{draft_id}`."""
        clean_draft_id = draft_id.strip()
        verified_from = await self.resolve_verified_send_as(
            tenant_id,
            user_id,
            requested_from=from_alias,
            access_token=access_token,
        )
        raw_mime = (
            mime_rfc2822_bytes
            if mime_rfc2822_bytes is not None
            else build_rfc5322_mime_bytes(
                from_handle=verified_from,
                to_handles=to_handles,
                cc_handles=cc_handles,
                subject=subject,
                body_text=body_text,
                in_reply_to_msg_id=in_reply_to_msg_id,
                references_msg_ids=references_msg_ids,
                attachments=attachments,
            )
        )
        wire_tid = self._clean_gmail_thread_id(external_thread_id)
        msg_obj: dict[str, Any] = {"raw": _b64url_encode(raw_mime)}
        if wire_tid is not None:
            msg_obj["threadId"] = wire_tid
        req_json = {"id": clean_draft_id, "message": msg_obj}
        endpoint = f"/drafts/{clean_draft_id}"

        try:
            resp = await self._request_gmail(
                "PUT",
                endpoint,
                tenant_id=tenant_id,
                user_id=user_id,
                access_token=access_token,
                json_body=req_json,
            )
            if resp.status_code == 429 or resp.status_code >= 500:
                return self._enqueue_gmail_outbox(
                    operation="update_draft",
                    tenant_id=tenant_id,
                    user_id=user_id,
                    endpoint_path=endpoint,
                    http_method="PUT",
                    request_body=req_json,
                    idempotency_seed=f"{clean_draft_id}|{len(raw_mime)}",
                )
            resp.raise_for_status()
            data = resp.json()
            return str(data.get("id", clean_draft_id)) if isinstance(data, dict) else clean_draft_id
        except httpx.TransportError:
            return self._enqueue_gmail_outbox(
                operation="update_draft",
                tenant_id=tenant_id,
                user_id=user_id,
                endpoint_path=endpoint,
                http_method="PUT",
                request_body=req_json,
                idempotency_seed=f"{clean_draft_id}|{len(raw_mime)}",
            )

    async def send_mime_message(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        to_handles: Sequence[str],
        cc_handles: Sequence[str],
        subject: str,
        body_text: str,
        in_reply_to_msg_id: str | None = None,
        attachments: Sequence[tuple[str, str, bytes]] = (),
        *,
        from_alias: str | None = None,
        references_msg_ids: Sequence[str] = (),
        mime_rfc2822_bytes: bytes | None = None,
        access_token: str | None = None,
        channel_mode: StaffChaseChannel | None = None,
        enqueue_on_transient_error: bool = True,
    ) -> str:
        """Send MIME message via `POST /messages/send`, enqueueing in PlatformOutbox on 429/5xx."""
        verified_from = await self.resolve_verified_send_as(
            tenant_id,
            user_id,
            requested_from=from_alias,
            access_token=access_token,
        )
        raw_mime = (
            mime_rfc2822_bytes
            if mime_rfc2822_bytes is not None
            else build_rfc5322_mime_bytes(
                from_handle=verified_from,
                to_handles=to_handles,
                cc_handles=cc_handles,
                subject=subject,
                body_text=body_text,
                in_reply_to_msg_id=in_reply_to_msg_id,
                references_msg_ids=references_msg_ids,
                attachments=attachments,
            )
        )
        wire_tid = self._clean_gmail_thread_id(external_thread_id)
        req_json: dict[str, Any] = {"raw": _b64url_encode(raw_mime)}
        if wire_tid is not None:
            req_json["threadId"] = wire_tid
        if self._is_sos_simulator():
            req_json["to"] = ", ".join(h.strip() for h in to_handles if h.strip())
            req_json["cc"] = ", ".join(h.strip() for h in cc_handles if h.strip())
            req_json["subject"] = subject
            req_json["body_text"] = body_text
        if channel_mode == StaffChaseChannel.INTERNAL_EMAIL:
            req_json["internalStaffChase"] = True

        seed = hashlib.sha256(raw_mime).hexdigest()[:24]
        try:
            resp = await self._request_gmail(
                "POST",
                "/messages/send",
                tenant_id=tenant_id,
                user_id=user_id,
                access_token=access_token,
                json_body=req_json,
            )
            if resp.status_code == 429 or resp.status_code >= 500:
                if not enqueue_on_transient_error:
                    resp.raise_for_status()
                return self._enqueue_gmail_outbox(
                    operation="send_message",
                    tenant_id=tenant_id,
                    user_id=user_id,
                    endpoint_path="/messages/send",
                    http_method="POST",
                    request_body=req_json,
                    idempotency_seed=seed,
                )
            resp.raise_for_status()
            data = resp.json()
            if isinstance(data, dict):
                sent_id = str(data.get("id", "sent-ok")).strip() or "sent-ok"
                parsed_ts = _extract_gmail_message_timestamp(data)
                if parsed_ts is not None:
                    self._sent_message_timestamps[(tenant_id.strip(), int(user_id), sent_id)] = parsed_ts
                return sent_id
            return "sent-ok"
        except httpx.TransportError:
            if not enqueue_on_transient_error:
                raise
            return self._enqueue_gmail_outbox(
                operation="send_message",
                tenant_id=tenant_id,
                user_id=user_id,
                endpoint_path="/messages/send",
                http_method="POST",
                request_body=req_json,
                idempotency_seed=seed,
            )

    async def resolve_message_timestamp_utc(
        self,
        tenant_id: str,
        user_id: int,
        external_msg_id: str,
        *,
        access_token: str | None = None,
    ) -> datetime | None:
        """Resolve authoritative Gmail/simulator `internalDate` or `Date` for a sent message ID."""
        clean_tid = tenant_id.strip()
        uid = int(user_id)
        clean_mid = external_msg_id.strip()
        if not clean_mid or clean_mid.startswith("OUTBOX:"):
            return None
        cached = self._sent_message_timestamps.get((clean_tid, uid, clean_mid))
        if cached is not None:
            return cached
        try:
            resp = await self._request_gmail(
                "GET",
                f"/messages/{clean_mid}",
                tenant_id=clean_tid,
                user_id=uid,
                access_token=access_token,
                params={"format": "metadata", "metadataHeaders": "Date"},
            )
            if not resp.is_success:
                return None
            data = resp.json()
            if isinstance(data, Mapping):
                parsed_ts = _extract_gmail_message_timestamp(data)
                if parsed_ts is not None:
                    self._sent_message_timestamps[(clean_tid, uid, clean_mid)] = parsed_ts
                return parsed_ts
        except Exception:
            return None
        return None

    async def dispatch_internal_staff_email(
        self,
        tenant_id: str,
        user_id: int,
        delegate_email: str,
        subject: str,
        redacted_question: str,
        *,
        external_thread_id: str = "",
        access_token: str | None = None,
    ) -> str:
        """Send an `INTERNAL_EMAIL` staff delegate chase compatible with local/simulator setups."""
        return await self.send_mime_message(
            tenant_id=tenant_id,
            user_id=user_id,
            external_thread_id=external_thread_id,
            to_handles=(delegate_email,),
            cc_handles=(),
            subject=subject,
            body_text=redacted_question,
            access_token=access_token,
            channel_mode=StaffChaseChannel.INTERNAL_EMAIL,
        )


GmailAdapter = GmailRestAdapter

__all__ = [
    "DEFAULT_GMAIL_BASE_URL",
    "SIMULATOR_GMAIL_BASE_URL",
    "GmailReauthRequiredError",
    "GmailRestAdapter",
    "GmailAdapter",
    "MailProviderPort",
    "build_rfc5322_mime_bytes",
]
