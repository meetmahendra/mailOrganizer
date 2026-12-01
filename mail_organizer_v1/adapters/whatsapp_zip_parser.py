# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

r"""Pure In-Memory WhatsApp `.zip` / `.txt` Chat Export Parser (`STEP_03A` § 3.3).

Safety & Parsing Invariants:
- Zero disk writes (`io.BytesIO` only).
- Zip-bomb guards: `<= 2,500` entries, `<= 50 MB` total uncompressed size, compression ratio `<= 50:1`
  enforced on BOTH central-directory headers and streaming decompression chunks.
- Path traversal guard (`..`, leading `/` or `\`, Windows drive colons, null bytes).
- Blocked executable/script & double-extension guard (`is_blocked_archive_filename` + nested archives).
- Supports Android (`DD/MM/YYYY, HH:MM - Name: Msg`) & iOS (`[DD/MM/YY, HH:MM:SS] Name: Msg`)
  timestamps, system-banner filtering, multi-line continuation merging, media placeholder extraction,
  and deterministic `180`-day (`6`-month) lookback idempotency.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
import hashlib
import io
import mimetypes
from pathlib import PurePosixPath, PureWindowsPath
import re
from typing import Final
from zoneinfo import ZoneInfo
import zipfile

from core_platform.app.common.phone_validator import normalize_phone_number
from core_platform.app.common.timezone import IST_TZ

from mail_organizer_v1.contracts.enums import (
    AttachmentSourceKind,
    ChannelKind,
    EventDirection,
)
from mail_organizer_v1.contracts.envelopes import AttachmentMetaDto, RawIngressEnvelope
from mail_organizer_v1.contracts.privacy import is_blocked_archive_filename

MAX_ZIP_ENTRIES: Final[int] = 2_500
MAX_ZIP_UNCOMPRESSED_BYTES: Final[int] = 50 * 1024 * 1024  # 50 MB
MAX_ZIP_COMPRESSION_RATIO: Final[float] = 50.0
WA_ZIP_LOOKBACK_DAYS: Final[int] = 180

_NESTED_ARCHIVE_EXTENSIONS: Final[frozenset[str]] = frozenset(
    {".zip", ".rar", ".7z", ".tar", ".gz", ".bz2", ".xz", ".cab", ".iso"}
)

_UNICODE_STRIP_CHARS: Final[str] = "\ufeff\u200e\u200f\u202a\u202b\u202c\u202d\u202e"

# iOS format: [12/08/2026, 9:45:12 PM] Sender: Text  OR  [12/08/26, 21:45:12] System text
_IOS_HEADER_RE: Final[re.Pattern[str]] = re.compile(
    r"^\[(?P<date>\d{1,4}[/\-\.]\d{1,2}[/\-\.]\d{2,4}),?\s+"
    r"(?P<time>\d{1,2}:\d{2}(?::\d{2})?(?:\s*[AaPp][Mm])?)\]\s*(?P<rest>.*)$"
)

# Android format: 12/08/2026, 9:45 pm - Sender: Text  OR  12/08/26, 21:45 - System text
_ANDROID_HEADER_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?P<date>\d{1,4}[/\-\.]\d{1,2}[/\-\.]\d{2,4}),?\s+"
    r"(?P<time>\d{1,2}:\d{2}(?::\d{2})?(?:\s*[AaPp][Mm])?)\s+-\s+(?P<rest>.*)$"
)

_MEDIA_OMITTED_PATTERNS: Final[tuple[str, ...]] = (
    "<media omitted>",
    "image omitted",
    "audio omitted",
    "video omitted",
    "document omitted",
    "sticker omitted",
    "gif omitted",
    "contact card omitted",
)

_ATTACHED_FILE_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:<attached:\s*(?P<br_name>[^>]+)>|(?P<inline_name>[\w\-. ]+\.[A-Za-z0-9]{2,5})\s*\(file attached\))",
    flags=re.IGNORECASE,
)

_SYSTEM_BANNER_SUBSTRINGS: Final[tuple[str, ...]] = (
    "messages and calls are end-to-end encrypted",
    "your security code with",
    "security code changed",
    "changed their phone number",
    "created group",
    "changed the subject",
    "changed this group's icon",
    "disappearing messages",
    "waiting for this message",
    "this chat is with a business account",
)


class WhatsAppZipSafetyError(ValueError):
    """Raised when a WhatsApp export `.zip` violates bomb, traversal, or extension safety rules."""


def _validate_safe_member_path(member_name: str) -> str:
    if not member_name or "\x00" in member_name:
        raise WhatsAppZipSafetyError("Archive contains empty or null-byte member filename.")
    if member_name.startswith(("/", "\\")):
        raise WhatsAppZipSafetyError(f"Path traversal blocked (absolute path): {member_name}")

    win_path = PureWindowsPath(member_name)
    posix_path = PurePosixPath(member_name.replace("\\", "/"))
    if win_path.drive or ":" in posix_path.parts[0]:
        raise WhatsAppZipSafetyError(f"Path traversal blocked (drive prefix): {member_name}")
    if ".." in posix_path.parts or ".." in win_path.parts:
        raise WhatsAppZipSafetyError(f"Path traversal blocked ('..' segment): {member_name}")

    basename = posix_path.name
    if is_blocked_archive_filename(basename):
        raise WhatsAppZipSafetyError(
            f"Blocked executable/script extension inside archive: {basename}"
        )

    lower_suffixes = [s.lower() for s in posix_path.suffixes]
    if any(ext in _NESTED_ARCHIVE_EXTENSIONS for ext in lower_suffixes):
        raise WhatsAppZipSafetyError(f"Nested archive member forbidden: {basename}")

    return basename


def _resolve_tz(local_tz: str) -> timezone | ZoneInfo:
    ist_fallback: timezone = IST_TZ
    cleaned = local_tz.strip()
    if not cleaned or cleaned in {"Asia/Kolkata", "Asia/Calcutta", "IST"}:
        return ist_fallback
    try:
        return ZoneInfo(cleaned)
    except Exception:
        return ist_fallback


def _parse_wa_timestamp_utc(
    date_part: str,
    time_part: str,
    tz_obj: timezone | ZoneInfo,
    prefer_dmy: bool = True,
) -> datetime | None:
    d_norm = re.sub(r"[\-\.]", "/", date_part.strip())
    t_norm = " ".join(time_part.replace("\u202f", " ").replace("\xa0", " ").strip().upper().split())

    d_tokens = d_norm.split("/")
    if len(d_tokens) != 3 or not all(tok.isdigit() for tok in d_tokens):
        return None

    a, b, c = int(d_tokens[0]), int(d_tokens[1]), int(d_tokens[2])
    if len(d_tokens[0]) == 4:
        year, month, day = a, b, c
    else:
        year = c + 2000 if c < 100 else c
        if a > 12 and b <= 12:
            day, month = a, b
        elif b > 12 and a <= 12:
            month, day = a, b
        elif prefer_dmy:
            day, month = a, b
        else:
            month, day = a, b

    time_formats = ("%I:%M:%S %p", "%I:%M %p", "%H:%M:%S", "%H:%M")
    parsed_time: datetime | None = None
    for tfmt in time_formats:
        try:
            parsed_time = datetime.strptime(t_norm, tfmt)
            break
        except ValueError:
            continue

    if parsed_time is None:
        return None

    try:
        local_dt = datetime(
            year,
            month,
            day,
            parsed_time.hour,
            parsed_time.minute,
            parsed_time.second,
            tzinfo=tz_obj,
        )
        return local_dt.astimezone(timezone.utc)
    except ValueError:
        return None


def _normalize_sender_handle(raw_sender: str) -> str:
    cleaned = raw_sender.strip()
    try:
        return str(normalize_phone_number(cleaned))
    except ValueError:
        slug = re.sub(r"[^a-z0-9]+", ".", cleaned.lower()).strip(".")
        return f"wa_name:{slug or 'contact'}"


def _is_system_banner(sender: str | None, body: str) -> bool:
    if sender is None:
        return True
    lowered = body.strip().lower()
    return any(marker in lowered for marker in _SYSTEM_BANNER_SUBSTRINGS)


def parse_whatsapp_chat_txt(
    tenant_id: str,
    user_id: int,
    chat_text: str,
    *,
    owner_display_names: Sequence[str] = (),
    attachment_members: Mapping[str, bytes] | None = None,
    reference_utc: datetime | None = None,
    lookback_days: int = WA_ZIP_LOOKBACK_DAYS,
    local_tz: str = "Asia/Kolkata",
    chat_title_hint: str = "",
) -> list[RawIngressEnvelope]:
    """Parse WhatsApp `_chat.txt` text into deduplicated `RawIngressEnvelope` records."""
    tz_obj = _resolve_tz(local_tz)
    owner_names_norm = {
        n.strip().lower() for n in owner_display_names if n and n.strip()
    } | {"you", "me"}

    raw_records: list[tuple[int, datetime, str | None, list[str]]] = []

    for line_idx, raw_line in enumerate(chat_text.splitlines()):
        cleaned_line = raw_line.strip(_UNICODE_STRIP_CHARS).replace("\u202f", " ").replace("\xa0", " ")
        m = _IOS_HEADER_RE.match(cleaned_line) or _ANDROID_HEADER_RE.match(cleaned_line)
        if m is not None:
            dt_utc = _parse_wa_timestamp_utc(m.group("date"), m.group("time"), tz_obj)
            if dt_utc is not None:
                rest = m.group("rest").strip(_UNICODE_STRIP_CHARS)
                if ": " in rest:
                    sender_raw, msg_body = rest.split(": ", 1)
                    raw_records.append((line_idx, dt_utc, sender_raw.strip(), [msg_body]))
                elif rest.endswith(":"):
                    sender_raw2 = rest[:-1].strip()
                    raw_records.append((line_idx, dt_utc, sender_raw2, [""]))
                else:
                    # Timestamped system event without sender colon
                    raw_records.append((line_idx, dt_utc, None, [rest]))
                continue

        # Multi-line continuation line
        if raw_records and raw_records[-1][2] is not None:
            raw_records[-1][3].append(raw_line.rstrip("\r"))

    valid_turns: list[tuple[int, datetime, str, str]] = []
    for ordinal, ts_utc, sender_opt, body_lines in raw_records:
        joined_body = "\n".join(body_lines).strip()
        if _is_system_banner(sender_opt, joined_body) or sender_opt is None:
            continue
        if not joined_body:
            continue
        valid_turns.append((ordinal, ts_utc, sender_opt, joined_body))

    if not valid_turns:
        return []

    # Resolve counterparty handle for 1:1 thread grouping
    counterparty_name = ""
    for _, _, s_name, _ in valid_turns:
        if s_name.strip().lower() not in owner_names_norm:
            counterparty_name = s_name.strip()
            break
    if not counterparty_name:
        counterparty_name = chat_title_hint.strip() or valid_turns[0][2]

    peer_handle = _normalize_sender_handle(counterparty_name)
    thread_id = f"wa_zip:{peer_handle}"

    anchor_utc = (
        reference_utc.astimezone(timezone.utc)
        if reference_utc is not None
        else max(t[1] for t in valid_turns)
    )
    cutoff_utc = anchor_utc - timedelta(days=max(1, lookback_days))

    envelopes: list[RawIngressEnvelope] = []
    seen_ids: set[str] = set()
    members_map = attachment_members or {}

    for ordinal, ts_utc, sender_name, body_text in valid_turns:
        if ts_utc < cutoff_utc:
            continue

        is_owner = sender_name.strip().lower() in owner_names_norm
        direction = EventDirection.OUTBOUND if is_owner else EventDirection.INBOUND
        sender_handle = "owner:self" if is_owner else _normalize_sender_handle(sender_name)
        to_handles = (peer_handle,) if is_owner else ("owner:self",)

        headers_map: dict[str, str] = {"X-WA-Export-Source": "WHATSAPP_ZIP"}
        attachments: list[AttachmentMetaDto] = []

        lowered_body = body_text.strip().lower()
        if any(pat in lowered_body for pat in _MEDIA_OMITTED_PATTERNS):
            headers_map["X-WA-Media-Omitted"] = "true"
            headers_map["X-WA-Media-Placeholder"] = body_text.splitlines()[0].strip()

        att_match = _ATTACHED_FILE_RE.search(body_text)
        if att_match is not None:
            ref_fname = (att_match.group("br_name") or att_match.group("inline_name") or "").strip()
            if ref_fname:
                headers_map["X-WA-Media-Placeholder"] = ref_fname
                if is_blocked_archive_filename(ref_fname):
                    raise WhatsAppZipSafetyError(
                        f"Blocked attachment filename referenced in chat: {ref_fname}"
                    )
                member_bytes = members_map.get(ref_fname)
                guessed_mime, _ = mimetypes.guess_type(ref_fname)
                sha_hex = (
                    hashlib.sha256(member_bytes).hexdigest()
                    if member_bytes is not None
                    else hashlib.sha256(f"{thread_id}:{ref_fname}".encode("utf-8")).hexdigest()
                )
                attachments.append(
                    AttachmentMetaDto(
                        vault_file_id=f"wazip-att-{sha_hex[:16]}",
                        sha256_hash=sha_hex,
                        source_kind=AttachmentSourceKind.ZIP_MEMBER,
                        filename=ref_fname,
                        mime_type=guessed_mime or "application/octet-stream",
                        byte_size=len(member_bytes) if member_bytes is not None else 0,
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

        idem_digest = hashlib.sha256(
            f"{tenant_id}|{user_id}|{thread_id}|{ts_utc.isoformat()}|{sender_name}|{ordinal}|{body_text}".encode(
                "utf-8"
            )
        ).hexdigest()
        ext_msg_id = f"wazip:{idem_digest[:32]}"
        if ext_msg_id in seen_ids:
            continue
        seen_ids.add(ext_msg_id)

        envelopes.append(
            RawIngressEnvelope(
                tenant_id=tenant_id,
                user_id=user_id,
                channel=ChannelKind.WHATSAPP_ZIP,
                external_msg_id=ext_msg_id,
                external_thread_id=thread_id,
                direction=direction,
                sender_handle=sender_handle,
                sender_display_name=sender_name,
                to_handles=to_handles,
                cc_handles=(),
                bcc_detected=False,
                reply_to_handle=None,
                in_reply_to_msg_id=None,
                headers_map=headers_map,
                spf_dkim_status="WA_ZIP_EXPORT",
                subject="",
                body_text=body_text,
                occurred_at_utc=ts_utc,
                attachments=tuple(attachments),
            )
        )

    return envelopes


def parse_whatsapp_export_bytes(
    tenant_id: str,
    user_id: int,
    export_bytes: bytes,
    *,
    owner_display_names: Sequence[str] = (),
    reference_utc: datetime | None = None,
    lookback_days: int = WA_ZIP_LOOKBACK_DAYS,
    local_tz: str = "Asia/Kolkata",
) -> list[RawIngressEnvelope]:
    """Parse either a WhatsApp `.zip` archive or raw `_chat.txt` bytes safely in RAM."""
    if not export_bytes:
        return []

    if len(export_bytes) > MAX_ZIP_UNCOMPRESSED_BYTES:
        raise WhatsAppZipSafetyError(
            f"Export payload exceeds {MAX_ZIP_UNCOMPRESSED_BYTES} byte cap."
        )

    # Check if payload is a ZIP archive (PK\x03\x04 / PK\x05\x06)
    if not export_bytes.startswith(b"PK"):
        text_content = export_bytes.decode("utf-8", errors="replace")
        return parse_whatsapp_chat_txt(
            tenant_id,
            user_id,
            text_content,
            owner_display_names=owner_display_names,
            reference_utc=reference_utc,
            lookback_days=lookback_days,
            local_tz=local_tz,
        )

    try:
        zf = zipfile.ZipFile(io.BytesIO(export_bytes), mode="r")
    except zipfile.BadZipFile as exc:
        raise WhatsAppZipSafetyError(f"Malformed WhatsApp ZIP archive: {exc}") from exc

    with zf:
        infos = zf.infolist()
        if len(infos) > MAX_ZIP_ENTRIES:
            raise WhatsAppZipSafetyError(
                f"Zip bomb blocked: {len(infos)} entries exceeds limit {MAX_ZIP_ENTRIES}."
            )

        declared_total = 0
        for info in infos:
            if info.is_dir():
                continue
            _validate_safe_member_path(info.filename)
            declared_total += info.file_size
            if declared_total > MAX_ZIP_UNCOMPRESSED_BYTES:
                raise WhatsAppZipSafetyError(
                    f"Zip bomb blocked: declared uncompressed size {declared_total} > 50 MB."
                )
            comp_sz = max(info.compress_size, 1)
            if info.file_size / comp_sz > MAX_ZIP_COMPRESSION_RATIO:
                raise WhatsAppZipSafetyError(
                    f"Zip bomb blocked: compression ratio {info.file_size / comp_sz:.1f}:1 > 50:1."
                )

        # Decompress members safely in streaming chunks while tracking actual byte budget
        actual_total = 0
        txt_members: list[tuple[str, str]] = []
        attachment_members: dict[str, bytes] = {}

        for info in infos:
            if info.is_dir():
                continue
            basename = _validate_safe_member_path(info.filename)
            comp_sz = max(info.compress_size, 1)
            member_chunks: list[bytes] = []
            member_bytes_read = 0

            with zf.open(info, mode="r") as member_fp:
                while True:
                    chunk = member_fp.read(65_536)
                    if not chunk:
                        break
                    member_bytes_read += len(chunk)
                    actual_total += len(chunk)
                    if actual_total > MAX_ZIP_UNCOMPRESSED_BYTES:
                        raise WhatsAppZipSafetyError(
                            "Zip bomb blocked: streaming uncompressed bytes exceeded 50 MB."
                        )
                    if member_bytes_read / comp_sz > MAX_ZIP_COMPRESSION_RATIO:
                        raise WhatsAppZipSafetyError(
                            "Zip bomb blocked: streaming compression ratio exceeded 50:1."
                        )
                    member_chunks.append(chunk)

            raw_member = b"".join(member_chunks)
            if basename.lower().endswith(".txt"):
                txt_members.append((basename, raw_member.decode("utf-8", errors="replace")))
            else:
                attachment_members[basename] = raw_member

        # Prefer `_chat.txt` or `WhatsApp Chat with *.txt`
        txt_members.sort(key=lambda pair: (0 if pair[0].lower() == "_chat.txt" else 1, pair[0]))
        all_envelopes: list[RawIngressEnvelope] = []
        for fname, txt_body in txt_members:
            hint = re.sub(
                r"^whatsapp chat with\s+|\.txt$",
                "",
                fname,
                flags=re.IGNORECASE,
            ).strip()
            all_envelopes.extend(
                parse_whatsapp_chat_txt(
                    tenant_id,
                    user_id,
                    txt_body,
                    owner_display_names=owner_display_names,
                    attachment_members=attachment_members,
                    reference_utc=reference_utc,
                    lookback_days=lookback_days,
                    local_tz=local_tz,
                    chat_title_hint="" if hint.lower() == "_chat" else hint,
                )
            )
        return all_envelopes


class WhatsAppZipParser:
    """Stateless/configurable in-RAM WhatsApp `.zip`/`.txt` export parser."""

    def __init__(
        self,
        *,
        lookback_days: int = WA_ZIP_LOOKBACK_DAYS,
        local_tz: str = "Asia/Kolkata",
    ) -> None:
        self._lookback_days = lookback_days
        self._local_tz = local_tz

    def parse_zip_or_txt(
        self,
        tenant_id: str,
        user_id: int,
        export_bytes: bytes,
        *,
        owner_display_names: Sequence[str] = (),
        reference_utc: datetime | None = None,
    ) -> list[RawIngressEnvelope]:
        return parse_whatsapp_export_bytes(
            tenant_id,
            user_id,
            export_bytes,
            owner_display_names=owner_display_names,
            reference_utc=reference_utc,
            lookback_days=self._lookback_days,
            local_tz=self._local_tz,
        )


__all__ = [
    "MAX_ZIP_ENTRIES",
    "MAX_ZIP_UNCOMPRESSED_BYTES",
    "MAX_ZIP_COMPRESSION_RATIO",
    "WA_ZIP_LOOKBACK_DAYS",
    "WhatsAppZipSafetyError",
    "WhatsAppZipParser",
    "parse_whatsapp_chat_txt",
    "parse_whatsapp_export_bytes",
]
