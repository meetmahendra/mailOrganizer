# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""WhatsApp Cloud API v21.0 + Coexistence (`smb_message_echoes` / `history`) Ingress (`STEP_03A` § 3.1).

Level-1 (`platform_ext`) horizontal module:
- Zero imports from `mail_organizer_v1.storage`, `mail_organizer_v1.adapters`, or mail domain modules.
- Zero direct `datetime.now()` / `.utcnow()` calls.
- Reuses `core_platform.app.common.phone_validator.normalize_phone_number`.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import logging
from typing import Any, Final, Literal

import httpx
from pydantic import BaseModel, ConfigDict

from core_platform.app.common.phone_validator import normalize_phone_number
from core_platform.app.config import settings
import core_platform.app.ingress.whatsapp_outbound as _cp_wa_outbound

from mail_organizer_v1.contracts.enums import ChannelKind, EventDirection
from mail_organizer_v1.contracts.envelopes import RawIngressEnvelope

logger = logging.getLogger("mail_organizer_v1.platform_ext.wa_coex")

WA_REVOKE_CANCEL_WINDOW_SECONDS: Final[float] = 900.0  # 15 minutes per STEP_03A § 3.1
WA_COEX_HISTORY_WINDOW_DAYS: Final[int] = 180  # 6-month lookback per STEP_03A § 3.2

WaCoexEventAction = Literal["MESSAGE", "SMB_ECHO", "HISTORY", "EDIT", "REVOKE"]


class WaCoexWebhookEvent(BaseModel):
    """Normalized Meta v21.0 Coexistence webhook event with deduplication & edit/revoke metadata."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    idempotency_key: str
    event_action: WaCoexEventAction
    target_wamid: str | None = None
    cancel_unconfirmed_extractions: bool = False
    within_6m_window: bool = True
    envelope: RawIngressEnvelope


def _safe_normalize_handle(raw_handle: str, default_country_code: str = "+91") -> str:
    cleaned = raw_handle.strip()
    if not cleaned:
        return "+0000000000"
    try:
        return str(normalize_phone_number(cleaned, default_country_code=default_country_code))
    except ValueError:
        return cleaned


def _parse_unix_or_iso_utc(raw_ts: Any, fallback_utc: datetime) -> datetime:
    if isinstance(raw_ts, (int, float)):
        return datetime.fromtimestamp(float(raw_ts), tz=timezone.utc)
    if isinstance(raw_ts, str):
        stripped = raw_ts.strip()
        if stripped.isdigit():
            return datetime.fromtimestamp(float(stripped), tz=timezone.utc)
        try:
            parsed = datetime.fromisoformat(stripped.replace("Z", "+00:00"))
            if parsed.tzinfo is None or parsed.utcoffset() is None:
                return parsed.replace(tzinfo=timezone.utc)
            return parsed.astimezone(timezone.utc)
        except ValueError:
            pass
    return fallback_utc


def verify_meta_hub_signature(
    headers: Mapping[str, str],
    raw_body: bytes,
    app_secret: str | None = None,
) -> bool:
    """Verify Meta `X-Hub-Signature-256` HMAC-SHA256 header in constant time (`hmac.compare_digest`)."""
    resolved_secret = (
        app_secret.strip()
        if app_secret is not None and app_secret.strip()
        else (settings.WHATSAPP_APP_SECRET or "").strip()
    )
    if not resolved_secret:
        return False

    sig_header: str | None = None
    for key, val in headers.items():
        if key.strip().lower() == "x-hub-signature-256":
            sig_header = val.strip()
            break

    if not sig_header or not sig_header.lower().startswith("sha256="):
        return False

    provided_hex = sig_header[7:].strip().lower()
    if len(provided_hex) != 64 or any(c not in "0123456789abcdef" for c in provided_hex):
        return False

    expected_hex = hmac.new(
        resolved_secret.encode("utf-8"),
        raw_body,
        hashlib.sha256,
    ).hexdigest()
    return hmac.compare_digest(provided_hex, expected_hex)


def compute_wa_webhook_idempotency_key(
    tenant_id: str,
    external_msg_id: str,
    event_action: str = "MESSAGE",
    revision_token: str = "",
) -> str:
    """Derive deterministic 64-char SHA-256 idempotency key for `DurableInboundQueuePort`."""
    canonical = (
        f"wa_v21|{tenant_id.strip().lower()}|{event_action.strip().upper()}|"
        f"{external_msg_id.strip()}|{revision_token.strip()}"
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _is_group_identifier(msg: Mapping[str, Any], thread_id_raw: str = "") -> bool:
    if bool(msg.get("group_id")) or bool(msg.get("is_group")):
        return True
    for candidate in (
        thread_id_raw,
        str(msg.get("from", "")),
        str(msg.get("to", "")),
        str(msg.get("chat_id", "")),
    ):
        if "@g.us" in candidate.lower():
            return True
    return False


def _extract_body_and_headers(
    msg: Mapping[str, Any],
) -> tuple[str, dict[str, str], WaCoexEventAction, str | None]:
    """Extract normalized body text, extra headers, and edit/revoke metadata from a WA v21.0 item."""
    msg_type = str(msg.get("type", "text")).strip().lower()
    headers: dict[str, str] = {"X-WA-Msg-Type": msg_type}
    action: WaCoexEventAction = "MESSAGE"
    target_wamid: str | None = None

    context_obj = msg.get("context")
    if isinstance(context_obj, Mapping):
        ctx_id = context_obj.get("id")
        if isinstance(ctx_id, str) and ctx_id.strip():
            headers["X-WA-Context-Msg-Id"] = ctx_id.strip()

    # Handle wamid Revoke payloads
    if msg_type == "revoke" or isinstance(msg.get("revoke"), Mapping):
        action = "REVOKE"
        rev_obj = msg.get("revoke")
        if isinstance(rev_obj, Mapping):
            orig_id = rev_obj.get("original_message_id") or rev_obj.get("wamid")
            if isinstance(orig_id, str) and orig_id.strip():
                target_wamid = orig_id.strip()
        if target_wamid is None and isinstance(msg.get("original_message_id"), str):
            target_wamid = str(msg["original_message_id"]).strip()
        if target_wamid is None:
            target_wamid = str(msg.get("id", "")).strip() or None
        headers["X-WA-Action"] = "REVOKE"
        if target_wamid:
            headers["X-WA-Target-Wamid"] = target_wamid
        return "[MESSAGE_REVOKED]", headers, action, target_wamid

    if msg_type == "system":
        sys_obj = msg.get("system")
        if isinstance(sys_obj, Mapping):
            sys_type = str(sys_obj.get("type", "")).strip().lower()
            sys_body = str(sys_obj.get("body", "")).strip()
            if "revoke" in sys_type or "deleted" in sys_body.lower():
                action = "REVOKE"
                target_wamid = str(
                    sys_obj.get("wa_id") or sys_obj.get("original_message_id") or msg.get("id", "")
                ).strip() or None
                headers["X-WA-Action"] = "REVOKE"
                if target_wamid:
                    headers["X-WA-Target-Wamid"] = target_wamid
                return sys_body or "[MESSAGE_REVOKED]", headers, action, target_wamid

    # Handle wamid Edit payloads
    edit_container = msg.get("edit") if isinstance(msg.get("edit"), Mapping) else None
    if msg_type == "edit" or edit_container is not None or isinstance(msg.get("edited_message"), Mapping):
        action = "EDIT"
        headers["X-WA-Action"] = "EDIT"
        if edit_container is not None:
            orig = edit_container.get("original_message_id") or edit_container.get("message_id")
            if isinstance(orig, str) and orig.strip():
                target_wamid = orig.strip()
            inner_msg = edit_container.get("message")
            if isinstance(inner_msg, Mapping):
                inner_body, inner_headers, _, _ = _extract_body_and_headers(inner_msg)
                headers.update(inner_headers)
                headers["X-WA-Action"] = "EDIT"
                if target_wamid:
                    headers["X-WA-Target-Wamid"] = target_wamid
                return inner_body, headers, action, target_wamid
            edit_text = edit_container.get("text")
            if isinstance(edit_text, Mapping) and isinstance(edit_text.get("body"), str):
                if target_wamid:
                    headers["X-WA-Target-Wamid"] = target_wamid
                return str(edit_text["body"]).strip(), headers, action, target_wamid
        edited_msg = msg.get("edited_message")
        if isinstance(edited_msg, Mapping):
            orig2 = edited_msg.get("original_message_id") or msg.get("original_message_id")
            if isinstance(orig2, str) and orig2.strip():
                target_wamid = orig2.strip()
            inner_body2, inner_headers2, _, _ = _extract_body_and_headers(edited_msg)
            headers.update(inner_headers2)
            headers["X-WA-Action"] = "EDIT"
            if target_wamid:
                headers["X-WA-Target-Wamid"] = target_wamid
            return inner_body2, headers, action, target_wamid

    if msg_type == "text":
        text_obj = msg.get("text")
        if isinstance(text_obj, Mapping):
            return str(text_obj.get("body", "")).strip(), headers, action, target_wamid
        if isinstance(text_obj, str):
            return text_obj.strip(), headers, action, target_wamid
        return "", headers, action, target_wamid

    if msg_type == "interactive":
        inter = msg.get("interactive")
        if isinstance(inter, Mapping):
            inter_type = str(inter.get("type", "")).strip()
            headers["X-WA-Interactive-Kind"] = inter_type
            if isinstance(inter.get("button_reply"), Mapping):
                br = inter["button_reply"]
                btn_id = str(br.get("id", "")).strip()
                btn_title = str(br.get("title", "")).strip()
                headers["X-WA-Interactive-Id"] = btn_id
                headers["X-WA-Interactive-Title"] = btn_title
                return btn_title or btn_id, headers, action, target_wamid
            if isinstance(inter.get("list_reply"), Mapping):
                lr = inter["list_reply"]
                row_id = str(lr.get("id", "")).strip()
                row_title = str(lr.get("title", "")).strip()
                headers["X-WA-Interactive-Id"] = row_id
                headers["X-WA-Interactive-Title"] = row_title
                return row_title or row_id, headers, action, target_wamid

    if msg_type == "button" and isinstance(msg.get("button"), Mapping):
        btn_obj = msg["button"]
        payload_val = str(btn_obj.get("payload", "")).strip()
        text_val = str(btn_obj.get("text", "")).strip()
        headers["X-WA-Button-Payload"] = payload_val
        return text_val or payload_val, headers, action, target_wamid

    if msg_type in {"audio", "voice", "image", "document", "video", "sticker"}:
        media_obj = msg.get(msg_type)
        if media_obj is None and msg_type == "voice":
            media_obj = msg.get("audio")
        if isinstance(media_obj, Mapping):
            media_id = str(media_obj.get("id", "")).strip()
            mime_val = str(media_obj.get("mime_type", "")).strip()
            sha_val = str(media_obj.get("sha256", "")).strip()
            caption = str(media_obj.get("caption", "")).strip()
            fname = str(media_obj.get("filename", "")).strip()
            inline_transcript = str(media_obj.get("transcript_text", "")).strip()
            if media_id:
                headers["X-WA-Media-Id"] = media_id
            if mime_val:
                headers["X-WA-Mime-Type"] = mime_val
            if sha_val:
                headers["X-WA-Media-Sha256"] = sha_val
            if fname:
                headers["X-WA-Filename"] = fname
            if inline_transcript:
                headers["X-WA-Voice-Transcript"] = "true"
                return inline_transcript, headers, action, target_wamid
            placeholder = caption or (f"[{msg_type.upper()}:{fname or media_id or 'attachment'}]")
            return placeholder, headers, action, target_wamid

    if msg_type == "reaction" and isinstance(msg.get("reaction"), Mapping):
        react = msg["reaction"]
        emoji = str(react.get("emoji", "")).strip()
        reacted_id = str(react.get("message_id", "")).strip()
        if reacted_id:
            headers["X-WA-Reaction-Target-Id"] = reacted_id
        return emoji or "[REACTION]", headers, action, target_wamid

    fallback_body = str(msg.get("body", "")).strip()
    return fallback_body, headers, action, target_wamid


def _evaluate_revoke_cancel_flag(
    msg: Mapping[str, Any],
    event_ts_utc: datetime,
    reference_utc: datetime | None,
) -> bool:
    """Return True if a `wamid` revoke occurred within `<= 15m` (`900s`) of original message."""
    orig_raw: Any = None
    if isinstance(msg.get("revoke"), Mapping):
        orig_raw = msg["revoke"].get("original_timestamp")
    if orig_raw is None:
        orig_raw = msg.get("original_timestamp")

    if orig_raw is not None:
        orig_utc = _parse_unix_or_iso_utc(orig_raw, event_ts_utc)
        delta_sec = abs((event_ts_utc - orig_utc).total_seconds())
        return delta_sec <= WA_REVOKE_CANCEL_WINDOW_SECONDS

    if reference_utc is not None:
        delta_ref = abs((reference_utc - event_ts_utc).total_seconds())
        return delta_ref <= WA_REVOKE_CANCEL_WINDOW_SECONDS

    return True


def parse_wa_coex_events(
    tenant_id: str,
    user_id: int,
    payload: Mapping[str, Any],
    *,
    reference_utc: datetime | None = None,
    default_epoch_utc: datetime = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
) -> list[WaCoexWebhookEvent]:
    """Normalize Meta Cloud API v21.0 webhook (`messages`, `smb_message_echoes`, `history`)."""
    events: list[WaCoexWebhookEvent] = []
    entries = payload.get("entry")
    if not isinstance(entries, list):
        flat_msgs = payload.get("messages")
        if isinstance(flat_msgs, list):
            entries = [
                {
                    "changes": [
                        {
                            "field": str(payload.get("field") or "messages"),
                            "value": {
                                "metadata": {
                                    "phone_number_id": str(
                                        payload.get("phone_number_id") or ""
                                    ),
                                    "display_phone_number": str(
                                        payload.get("display_phone_number") or ""
                                    ),
                                },
                                "contacts": payload.get("contacts") or [],
                                "messages": flat_msgs,
                            },
                        }
                    ]
                }
            ]
        else:
            return events

    ref_utc = reference_utc.astimezone(timezone.utc) if reference_utc is not None else None

    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        changes = entry.get("changes")
        if not isinstance(changes, list):
            continue

        for change in changes:
            if not isinstance(change, Mapping):
                continue
            field_name = str(change.get("field", "messages")).strip().lower()
            value = change.get("value")
            if not isinstance(value, Mapping):
                continue

            raw_meta = value.get("metadata")
            metadata: Mapping[str, Any] = raw_meta if isinstance(raw_meta, Mapping) else {}
            biz_raw = str(
                metadata.get("display_phone_number")
                or metadata.get("phone_number_id")
                or "+910000000000"
            )
            biz_handle = _safe_normalize_handle(biz_raw)

            # Build contact wa_id -> profile display name map
            contact_names: dict[str, str] = {}
            raw_contacts = value.get("contacts")
            if isinstance(raw_contacts, list):
                for c_item in raw_contacts:
                    if isinstance(c_item, Mapping):
                        wa_id = str(c_item.get("wa_id", "")).strip()
                        prof = c_item.get("profile")
                        cname = (
                            str(prof.get("name", "")).strip()
                            if isinstance(prof, Mapping)
                            else ""
                        )
                        if wa_id:
                            norm_c = _safe_normalize_handle(wa_id)
                            contact_names[norm_c] = cname
                            contact_names[wa_id] = cname

            if field_name == "messages":
                raw_msgs = value.get("messages")
                if not isinstance(raw_msgs, list):
                    continue
                for msg in raw_msgs:
                    if not isinstance(msg, Mapping) or _is_group_identifier(msg):
                        continue
                    wamid = str(msg.get("id", "")).strip()
                    if not wamid:
                        continue
                    from_raw = str(msg.get("from") or msg.get("from_phone") or "").strip()
                    to_raw = str(msg.get("to") or msg.get("to_phone") or "").strip()
                    sender_e164 = _safe_normalize_handle(from_raw)
                    recipient_e164 = (
                        _safe_normalize_handle(to_raw) if to_raw else biz_handle
                    )
                    is_echo = bool(msg.get("is_smb_message_echo"))
                    display_name = (
                        "Business App Owner"
                        if is_echo
                        else (
                            contact_names.get(sender_e164)
                            or contact_names.get(from_raw)
                            or sender_e164
                        )
                    )
                    ts_utc = _parse_unix_or_iso_utc(
                        msg.get("timestamp"), ref_utc or default_epoch_utc
                    )
                    body_text, hdrs, action, target_wamid = _extract_body_and_headers(msg)
                    if is_echo and action == "MESSAGE":
                        action = "SMB_ECHO"
                    hdrs["X-WA-Field"] = "smb_message_echoes" if is_echo else "messages"
                    hdrs["X-WA-Wamid"] = wamid

                    cancel_flag = False
                    if action == "REVOKE":
                        cancel_flag = _evaluate_revoke_cancel_flag(msg, ts_utc, ref_utc)
                        hdrs["X-WA-Cancel-Unconfirmed"] = "true" if cancel_flag else "false"

                    in_reply_to = hdrs.get("X-WA-Context-Msg-Id") or target_wamid
                    rev_tok = str(msg.get("timestamp", "")) if action in {"EDIT", "REVOKE"} else ""
                    idem_key = compute_wa_webhook_idempotency_key(
                        tenant_id, wamid, event_action=action, revision_token=rev_tok
                    )

                    peer_thread_e164 = recipient_e164 if is_echo else sender_e164
                    env = RawIngressEnvelope(
                        tenant_id=tenant_id,
                        user_id=user_id,
                        channel=ChannelKind.WHATSAPP,
                        external_msg_id=wamid,
                        external_thread_id=f"wa:{peer_thread_e164}",
                        direction=EventDirection.SMB_ECHO if is_echo else EventDirection.INBOUND,
                        sender_handle=sender_e164,
                        sender_display_name=display_name,
                        to_handles=(recipient_e164,),
                        cc_handles=(),
                        bcc_detected=False,
                        reply_to_handle=sender_e164,
                        in_reply_to_msg_id=in_reply_to,
                        headers_map=hdrs,
                        spf_dkim_status="WA_COEX_ECHO" if is_echo else "WA_META_SIGNED",
                        subject="",
                        body_text=body_text,
                        occurred_at_utc=ts_utc,
                    )
                    events.append(
                        WaCoexWebhookEvent(
                            idempotency_key=idem_key,
                            event_action=action,
                            target_wamid=target_wamid,
                            cancel_unconfirmed_extractions=cancel_flag,
                            within_6m_window=True,
                            envelope=env,
                        )
                    )

            elif field_name == "smb_message_echoes":
                echo_list = (
                    value.get("message_echoes")
                    or value.get("smb_message_echoes")
                    or value.get("messages")
                )
                if not isinstance(echo_list, list):
                    continue
                for echo in echo_list:
                    if not isinstance(echo, Mapping) or _is_group_identifier(echo):
                        continue
                    wamid = str(echo.get("id", "")).strip()
                    if not wamid:
                        continue
                    from_raw = str(
                        echo.get("from") or echo.get("from_phone") or biz_handle
                    ).strip()
                    to_raw = str(echo.get("to") or echo.get("to_phone") or "").strip()
                    sender_e164 = _safe_normalize_handle(from_raw)
                    recipient_e164 = _safe_normalize_handle(to_raw)
                    ts_utc = _parse_unix_or_iso_utc(
                        echo.get("timestamp"), ref_utc or default_epoch_utc
                    )
                    body_text, hdrs, _, target_wamid = _extract_body_and_headers(echo)
                    hdrs["X-WA-Field"] = "smb_message_echoes"
                    hdrs["X-WA-Wamid"] = wamid

                    idem_key = compute_wa_webhook_idempotency_key(
                        tenant_id, wamid, event_action="SMB_ECHO"
                    )
                    env = RawIngressEnvelope(
                        tenant_id=tenant_id,
                        user_id=user_id,
                        channel=ChannelKind.WHATSAPP,
                        external_msg_id=wamid,
                        external_thread_id=f"wa:{recipient_e164}",
                        direction=EventDirection.SMB_ECHO,
                        sender_handle=sender_e164,
                        sender_display_name="Business App Owner",
                        to_handles=(recipient_e164,),
                        cc_handles=(),
                        bcc_detected=False,
                        reply_to_handle=sender_e164,
                        in_reply_to_msg_id=hdrs.get("X-WA-Context-Msg-Id") or target_wamid,
                        headers_map=hdrs,
                        spf_dkim_status="WA_COEX_ECHO",
                        subject="",
                        body_text=body_text,
                        occurred_at_utc=ts_utc,
                    )
                    events.append(
                        WaCoexWebhookEvent(
                            idempotency_key=idem_key,
                            event_action="SMB_ECHO",
                            target_wamid=target_wamid,
                            cancel_unconfirmed_extractions=False,
                            within_6m_window=True,
                            envelope=env,
                        )
                    )

            elif field_name == "history":
                # Collect all 1:1 messages across history chunks & threads
                raw_history_msgs: list[tuple[str, Mapping[str, Any]]] = []
                hist_chunks = value.get("history")
                if isinstance(hist_chunks, list):
                    for chunk in hist_chunks:
                        if not isinstance(chunk, Mapping):
                            continue
                        threads = chunk.get("threads")
                        if isinstance(threads, list):
                            for thr in threads:
                                if not isinstance(thr, Mapping):
                                    continue
                                thr_id = str(thr.get("id", "")).strip()
                                if _is_group_identifier(thr, thr_id):
                                    continue
                                t_msgs = thr.get("messages")
                                if isinstance(t_msgs, list):
                                    for hm in t_msgs:
                                        if isinstance(hm, Mapping):
                                            raw_history_msgs.append((thr_id, hm))
                elif isinstance(value.get("messages"), list):
                    for hm2 in value["messages"]:
                        if isinstance(hm2, Mapping) and not _is_group_identifier(hm2):
                            raw_history_msgs.append(("", hm2))

                if not raw_history_msgs:
                    continue

                parsed_ts_list = [
                    _parse_unix_or_iso_utc(m.get("timestamp"), ref_utc or default_epoch_utc)
                    for _, m in raw_history_msgs
                ]
                anchor_utc = ref_utc if ref_utc is not None else max(parsed_ts_list)
                cutoff_utc = anchor_utc - timedelta(days=WA_COEX_HISTORY_WINDOW_DAYS)

                for (thr_peer, h_msg), ts_utc in zip(raw_history_msgs, parsed_ts_list, strict=True):
                    if _is_group_identifier(h_msg, thr_peer):
                        continue
                    wamid = str(h_msg.get("id", "")).strip()
                    if not wamid:
                        continue
                    within_window = ts_utc >= cutoff_utc
                    if not within_window:
                        continue

                    from_raw = str(h_msg.get("from", "")).strip()
                    to_raw = str(h_msg.get("to", "")).strip()
                    hist_ctx = h_msg.get("history_context")
                    from_me = bool(
                        (isinstance(hist_ctx, Mapping) and hist_ctx.get("from_me"))
                        or (_safe_normalize_handle(from_raw) == biz_handle and from_raw != "")
                    )

                    if from_me:
                        peer_e164 = _safe_normalize_handle(to_raw or thr_peer)
                        sender_e164 = biz_handle
                        to_tuple = (peer_e164,)
                        direction = EventDirection.SMB_ECHO
                        disp_name = "Business App Owner"
                    else:
                        peer_e164 = _safe_normalize_handle(from_raw or thr_peer)
                        sender_e164 = peer_e164
                        to_tuple = (biz_handle,)
                        direction = EventDirection.INBOUND
                        disp_name = contact_names.get(peer_e164, peer_e164)

                    body_text, hdrs, _, target_wamid = _extract_body_and_headers(h_msg)
                    hdrs["X-WA-Field"] = "history"
                    hdrs["X-WA-Wamid"] = wamid

                    idem_key = compute_wa_webhook_idempotency_key(
                        tenant_id, wamid, event_action="HISTORY"
                    )
                    env = RawIngressEnvelope(
                        tenant_id=tenant_id,
                        user_id=user_id,
                        channel=ChannelKind.WHATSAPP,
                        external_msg_id=wamid,
                        external_thread_id=f"wa:{peer_e164}",
                        direction=direction,
                        sender_handle=sender_e164,
                        sender_display_name=disp_name,
                        to_handles=to_tuple,
                        cc_handles=(),
                        bcc_detected=False,
                        reply_to_handle=sender_e164,
                        in_reply_to_msg_id=hdrs.get("X-WA-Context-Msg-Id") or target_wamid,
                        headers_map=hdrs,
                        spf_dkim_status="WA_COEX_HISTORY",
                        subject="",
                        body_text=body_text,
                        occurred_at_utc=ts_utc,
                    )
                    events.append(
                        WaCoexWebhookEvent(
                            idempotency_key=idem_key,
                            event_action="HISTORY",
                            target_wamid=target_wamid,
                            cancel_unconfirmed_extractions=False,
                            within_6m_window=True,
                            envelope=env,
                        )
                    )

    return events


def parse_wa_coex_webhook_payload(
    tenant_id: str,
    user_id: int,
    payload: Mapping[str, Any],
    *,
    reference_utc: datetime | None = None,
) -> list[RawIngressEnvelope]:
    """Extract deduplicated `RawIngressEnvelope` list from a Meta v21.0 Coexistence webhook."""
    seen_keys: set[str] = set()
    envelopes: list[RawIngressEnvelope] = []
    for item in parse_wa_coex_events(
        tenant_id, user_id, payload, reference_utc=reference_utc
    ):
        if item.idempotency_key not in seen_keys:
            seen_keys.add(item.idempotency_key)
            envelopes.append(item.envelope)
    return envelopes


class WaCoexWebhookNormalizer:
    """Stateful/configurable Level-1 WhatsApp Cloud API v21.0 Coexistence webhook verifier & parser."""

    def __init__(self, app_secret: str | None = None) -> None:
        self._app_secret = app_secret

    def verify_signature(self, headers: Mapping[str, str], raw_body: bytes) -> bool:
        return verify_meta_hub_signature(headers, raw_body, app_secret=self._app_secret)

    def parse_events(
        self,
        tenant_id: str,
        user_id: int,
        payload: Mapping[str, Any],
        *,
        reference_utc: datetime | None = None,
    ) -> list[WaCoexWebhookEvent]:
        return parse_wa_coex_events(
            tenant_id, user_id, payload, reference_utc=reference_utc
        )

    def parse_envelopes(
        self,
        tenant_id: str,
        user_id: int,
        payload: Mapping[str, Any],
        *,
        reference_utc: datetime | None = None,
    ) -> list[RawIngressEnvelope]:
        return parse_wa_coex_webhook_payload(
            tenant_id, user_id, payload, reference_utc=reference_utc
        )


_CTA_URL_BRIDGE_INSTALLED: bool = False


async def send_whatsapp_cta_url(
    to_phone: str,
    body_text: str,
    display_text: str,
    url: str,
    *,
    header_media_id: str | None = None,
    header_text: str | None = None,
    footer_text: str | None = None,
    tenant_id: str | None = None,
    access_token: str | None = None,
    phone_number_id: str | None = None,
    graph_base_url: str = "https://graph.facebook.com/v21.0",
    http_client: httpx.AsyncClient | None = None,
) -> str | None:
    """Send a Meta Cloud API v21.0 `interactive.type = 'cta_url'` card opening WhatsApp's In-App WebView."""
    try:
        norm_phone = normalize_phone_number(to_phone)
        clean_to = norm_phone.lstrip("+")
    except Exception as exc:
        logger.error("[WhatsApp CTA] Invalid destination phone '%s': %s", to_phone, exc)
        return None

    clean_url = (url or "").strip()
    if not clean_url.startswith(("https://", "http://")):
        logger.error("[WhatsApp CTA] Invalid CTA URL '%s'", clean_url)
        return None

    waba_token, waba_phone_id = _cp_wa_outbound.resolve_whatsapp_credentials(
        tenant_id=tenant_id,
        access_token=access_token,
        phone_number_id=phone_number_id,
    )
    if not (waba_token and waba_phone_id):
        return None

    interactive_obj: dict[str, Any] = {
        "type": "cta_url",
        "body": {"text": (body_text or "").strip()[:1024] or "Open ResQ Decision Deck"},
        "action": {
            "name": "cta_url",
            "parameters": {
                "display_text": (display_text or "Open ResQ Deck").strip()[:20] or "Open ResQ Deck",
                "url": clean_url,
            },
        },
    }
    if header_media_id:
        interactive_obj["header"] = {"type": "image", "image": {"id": header_media_id}}
    elif header_text and header_text.strip():
        interactive_obj["header"] = {"type": "text", "text": header_text.strip()[:60]}
    if footer_text and footer_text.strip():
        interactive_obj["footer"] = {"text": footer_text.strip()[:60]}

    payload: dict[str, Any] = {
        "messaging_product": "whatsapp",
        "recipient_type": "individual",
        "to": clean_to,
        "type": "interactive",
        "interactive": interactive_obj,
    }

    own_client = http_client is None
    client = http_client if http_client is not None else httpx.AsyncClient(timeout=10.0)
    try:
        endpoint = f"{graph_base_url.rstrip('/')}/{waba_phone_id}/messages"
        resp = await client.post(
            endpoint,
            headers={
                "Authorization": f"Bearer {waba_token}",
                "Content-Type": "application/json",
            },
            json=payload,
        )
        if resp.is_success:
            resp_data = resp.json()
            msgs = resp_data.get("messages", [{}]) if isinstance(resp_data, dict) else [{}]
            first = msgs[0] if isinstance(msgs, list) and msgs and isinstance(msgs[0], dict) else {}
            outbound_id = str(first.get("id") or "SENT")
            logger.info(
                "[WhatsApp CTA] Delivered interactive cta_url ('%s') to +%s (ID: %s)",
                interactive_obj["action"]["parameters"]["display_text"],
                clean_to,
                outbound_id,
            )
            return outbound_id
        logger.error("[WhatsApp CTA] Meta API returned %d: %s", resp.status_code, resp.text)
        return None
    except Exception as exc:
        logger.error("[WhatsApp CTA] Dispatch exception: %s", exc)
        return None
    finally:
        if own_client:
            await client.aclose()


def upgrade_whatsapp_outbound_with_cta_url() -> None:
    """Idempotently extend `core_platform.app.ingress.whatsapp_outbound.send_whatsapp_interactive_buttons` for `cta_url`."""
    global _CTA_URL_BRIDGE_INSTALLED
    if _CTA_URL_BRIDGE_INSTALLED:
        return
    orig_fn = _cp_wa_outbound.send_whatsapp_interactive_buttons
    if getattr(orig_fn, "_mo2_cta_url_upgraded", False):
        _CTA_URL_BRIDGE_INSTALLED = True
        return

    async def _send_buttons_or_cta_url(
        to_phone: str,
        body_text: str,
        buttons: list[dict[str, str]],
        *,
        header_media_id: str | None = None,
        header_text: str | None = None,
        footer_text: str | None = None,
        tenant_id: str | None = None,
        access_token: str | None = None,
        phone_number_id: str | None = None,
    ) -> str | None:
        if (
            isinstance(buttons, list)
            and len(buttons) >= 1
            and isinstance(buttons[0], Mapping)
            and (
                str(buttons[0].get("type") or "").strip().lower() == "cta_url"
                or bool(str(buttons[0].get("url") or "").strip())
            )
        ):
            first_btn = buttons[0]
            cta_url = str(first_btn.get("url") or "").strip()
            cta_label = str(
                first_btn.get("display_text") or first_btn.get("title") or "Open ResQ Deck"
            ).strip()
            return await send_whatsapp_cta_url(
                to_phone=to_phone,
                body_text=body_text,
                display_text=cta_label,
                url=cta_url,
                header_media_id=header_media_id,
                header_text=header_text,
                footer_text=footer_text,
                tenant_id=tenant_id,
                access_token=access_token,
                phone_number_id=phone_number_id,
            )
        res = await orig_fn(
            to_phone=to_phone,
            body_text=body_text,
            buttons=buttons,
            header_media_id=header_media_id,
            header_text=header_text,
            footer_text=footer_text,
            tenant_id=tenant_id,
            access_token=access_token,
            phone_number_id=phone_number_id,
        )
        return str(res) if res is not None else None

    setattr(_send_buttons_or_cta_url, "_mo2_cta_url_upgraded", True)
    _cp_wa_outbound.send_whatsapp_interactive_buttons = _send_buttons_or_cta_url
    _CTA_URL_BRIDGE_INSTALLED = True


__all__ = [
    "WA_REVOKE_CANCEL_WINDOW_SECONDS",
    "WA_COEX_HISTORY_WINDOW_DAYS",
    "WaCoexEventAction",
    "WaCoexWebhookEvent",
    "WaCoexWebhookNormalizer",
    "verify_meta_hub_signature",
    "compute_wa_webhook_idempotency_key",
    "parse_wa_coex_events",
    "parse_wa_coex_webhook_payload",
    "send_whatsapp_cta_url",
    "upgrade_whatsapp_outbound_with_cta_url",
]
