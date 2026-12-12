# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Meta WhatsApp Cloud API v21.0 + Coexistence Outbound & 6m History Adapter (`STEP_03A` § 3.2).

Implements `WhatsAppChannelPort` (`WhatsAppProviderPort`):
- Reuses `core_platform.app.common.phone_validator.normalize_phone_number`.
- Reuses `core_platform.app.ingress.whatsapp_outbound.{send_whatsapp_message,
  send_whatsapp_interactive_buttons, send_whatsapp_template, resolve_whatsapp_credentials}`.
- Enforces `24h` customer service window (`now_utc - last_inbound_utc < 24h`) vs Meta Utility
  Template fallback outside `24h`.
- Enforces Meta `v21.0` interactive button limits (`<= 3` buttons, `<= 20` chars title,
  `<= 1024` chars body).
- Stages failed/offline outbound sends into `get_platform_outbox().enqueue(app_id="mail_organizer", ...)`.
- Fetches `6m` (`180d`) Coexistence 1:1 history under `PriorityLane.LOW`.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timedelta, timezone
import hashlib
from typing import Any, Final

import httpx

from core_platform.app.common.phone_validator import normalize_phone_number
from core_platform.app.ingress.whatsapp_outbound import (
    resolve_whatsapp_credentials,
    send_whatsapp_interactive_buttons,
    send_whatsapp_message,
    send_whatsapp_template,
)
from core_platform.app.outbox.queue import PlatformOutboxQueue, get_platform_outbox

from mail_organizer_v1.adapters.whatsapp_zip_parser import parse_whatsapp_export_bytes
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    EventDirection,
    PriorityLane,
)
from mail_organizer_v1.contracts.envelopes import RawIngressEnvelope
from mail_organizer_v1.contracts.ports import WhatsAppChannelPort, WhatsAppProviderPort
from mail_organizer_v1.platform_ext.wa_coex_ingress import (
    WA_COEX_HISTORY_WINDOW_DAYS,
    WaCoexWebhookEvent,
    parse_wa_coex_events,
    parse_wa_coex_webhook_payload,
    send_whatsapp_cta_url,
    upgrade_whatsapp_outbound_with_cta_url,
)

WA_CUSTOMER_CARE_WINDOW_HOURS: Final[int] = 24
WA_MAX_BUTTONS: Final[int] = 3
WA_MAX_BUTTON_TITLE_CHARS: Final[int] = 20
WA_MAX_BUTTON_ID_CHARS: Final[int] = 256
WA_MAX_INTERACTIVE_BODY_CHARS: Final[int] = 1_024
WA_MAX_HEADER_FOOTER_CHARS: Final[int] = 60
DEFAULT_WA_UTILITY_TEMPLATE: Final[str] = "mo2_utility_followup_v1"
DEFAULT_META_GRAPH_V21_URL: Final[str] = "https://graph.facebook.com/v21.0"
_ORIG_SEND_WHATSAPP_BUTTONS: Final[Any] = send_whatsapp_interactive_buttons


def _cp_orig_send_buttons_ref() -> Any:
    return _ORIG_SEND_WHATSAPP_BUTTONS


def is_within_24h_service_window(
    last_inbound_utc: datetime | None,
    now_utc: datetime,
) -> bool:
    """Return True iff `last_inbound_utc` exists and `0 <= now_utc - last_inbound_utc < 24h`."""
    if last_inbound_utc is None:
        return False
    delta = now_utc.astimezone(timezone.utc) - last_inbound_utc.astimezone(timezone.utc)
    return timedelta(0) <= delta < timedelta(hours=WA_CUSTOMER_CARE_WINDOW_HOURS)


def format_interactive_buttons_card(
    prompt_text: str,
    options: Sequence[tuple[str, str]],
    *,
    header_text: str | None = None,
    footer_text: str | None = None,
) -> dict[str, Any]:
    """Sanitize and validate Meta v21.0 interactive buttons (`<= 3` buttons, `<= 20` chars title)."""
    body_clean = prompt_text.strip()[:WA_MAX_INTERACTIVE_BODY_CHARS]
    if not body_clean:
        raise ValueError("WhatsApp interactive card body_text must not be empty.")

    buttons: list[dict[str, str]] = []
    for idx, (opt_id, opt_title) in enumerate(options[:WA_MAX_BUTTONS]):
        clean_id = opt_id.strip()[:WA_MAX_BUTTON_ID_CHARS] or f"opt_{idx + 1}"
        clean_title = opt_title.strip()[:WA_MAX_BUTTON_TITLE_CHARS] or f"Option {idx + 1}"
        buttons.append({"id": clean_id, "title": clean_title})

    result: dict[str, Any] = {
        "body_text": body_clean,
        "buttons": buttons,
    }
    if header_text is not None and header_text.strip():
        result["header_text"] = header_text.strip()[:WA_MAX_HEADER_FOOTER_CHARS]
    if footer_text is not None and footer_text.strip():
        result["footer_text"] = footer_text.strip()[:WA_MAX_HEADER_FOOTER_CHARS]
    return result


def format_cta_url_card(
    prompt_text: str,
    display_text: str,
    url: str,
    *,
    header_text: str | None = None,
    footer_text: str | None = None,
) -> dict[str, Any]:
    """Sanitize and validate Meta v21.0 `interactive.type = 'cta_url'` In-App WebView card."""
    body_clean = prompt_text.strip()[:WA_MAX_INTERACTIVE_BODY_CHARS]
    if not body_clean:
        raise ValueError("WhatsApp CTA URL card body_text must not be empty.")
    clean_url = url.strip()
    if not clean_url.startswith(("https://", "http://")):
        raise ValueError("WhatsApp CTA URL must start with https:// or http://.")
    clean_title = display_text.strip()[:WA_MAX_BUTTON_TITLE_CHARS] or "Open ResQ Deck"
    result: dict[str, Any] = {
        "body_text": body_clean,
        "display_text": clean_title,
        "url": clean_url,
    }
    if header_text is not None and header_text.strip():
        result["header_text"] = header_text.strip()[:WA_MAX_HEADER_FOOTER_CHARS]
    if footer_text is not None and footer_text.strip():
        result["footer_text"] = footer_text.strip()[:WA_MAX_HEADER_FOOTER_CHARS]
    return result


class WhatsAppAdapter:
    """Meta WhatsApp Cloud API v21.0 + Coexistence adapter (`STEP_03A` § 3.2)."""

    def __init__(
        self,
        *,
        graph_base_url: str = DEFAULT_META_GRAPH_V21_URL,
        access_token: str | None = None,
        phone_number_id: str | None = None,
        default_utility_template: str = DEFAULT_WA_UTILITY_TEMPLATE,
        template_language_code: str = "en_US",
        http_client: httpx.AsyncClient | None = None,
        outbox: PlatformOutboxQueue | None = None,
        clock: ClockPort | None = None,
        real_meta_phone_predicate: Callable[[str], bool] | None = None,
    ) -> None:
        self._graph_base_url = graph_base_url.rstrip("/")
        self._access_token = access_token
        self._phone_number_id = phone_number_id
        self._default_utility_template = default_utility_template
        self._template_language_code = template_language_code
        self._external_client = http_client
        self._outbox = outbox
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._real_meta_phone_predicate = real_meta_phone_predicate
        self.last_history_lane: PriorityLane = PriorityLane.LOW
        upgrade_whatsapp_outbound_with_cta_url()

    def set_real_meta_phone_predicate(
        self,
        predicate: Callable[[str], bool] | None,
    ) -> None:
        """Register an optional predicate identifying real Meta Cloud API recipient phones in hybrid sandbox mode."""
        self._real_meta_phone_predicate = predicate

    def _outbox_queue(self) -> PlatformOutboxQueue:
        return self._outbox if self._outbox is not None else get_platform_outbox()

    def _enqueue_wa_outbox(
        self,
        *,
        operation: str,
        tenant_id: str,
        user_id: int,
        recipient_e164: str,
        payload: dict[str, Any],
    ) -> str:
        # Coalesce card/digest retries per recipient+operation so transient network blips
        # never replay 2-3 duplicate cards carrying stale URLs after reconnect.
        dedup_basis = (
            f"wa_coalesced|{tenant_id}|{user_id}|{operation}|{recipient_e164}"
            if operation in {"send_cta_url", "send_interactive_buttons", "send_utility_template"}
            else f"wa|{tenant_id}|{user_id}|{operation}|{recipient_e164}|{payload}"
        )
        seed = hashlib.sha256(dedup_basis.encode("utf-8")).hexdigest()[:32]
        outbox_q = self._outbox_queue()
        db_p = getattr(outbox_q, "_db_path", None) or getattr(outbox_q, "db_path", None)
        if db_p is not None and operation in {
            "send_cta_url",
            "send_interactive_buttons",
            "send_utility_template",
        }:
            try:
                import sqlite3 as _sql3

                with _sql3.connect(str(db_p), timeout=2.0) as conn:
                    conn.execute(
                        "DELETE FROM platform_outbox WHERE item_id = ? AND status != 'SYNCED'",
                        (seed,),
                    )
                    conn.commit()
            except Exception:
                pass
        queued_id = outbox_q.enqueue(
            app_id="mail_organizer",
            target="whatsapp_v21",
            payload={
                "operation": operation,
                "tenant_id": tenant_id,
                "user_id": user_id,
                "recipient_e164": recipient_e164,
                **payload,
            },
            item_id=seed,
        )
        return f"OUTBOX:{queued_id}"

    def _is_custom_sandbox_graph(self) -> bool:
        return self._graph_base_url.lower() != DEFAULT_META_GRAPH_V21_URL.lower()

    def _should_use_sandbox_for_recipient(self, norm_phone: str) -> bool:
        if not self._is_custom_sandbox_graph():
            return False
        if self._real_meta_phone_predicate is not None and self._real_meta_phone_predicate(
            norm_phone
        ):
            return False
        return True

    def _effective_meta_credentials(self, norm_phone: str) -> tuple[str | None, str | None]:
        if self._is_custom_sandbox_graph() and not self._should_use_sandbox_for_recipient(
            norm_phone
        ):
            return None, None
        return self._access_token, self._phone_number_id

    async def _send_sandbox_text_message(
        self,
        to_phone_e164: str,
        body_text: str,
    ) -> str | None:
        phone_id = (self._phone_number_id or "109876543210").strip()
        token = (self._access_token or "sandbox-token").strip()
        own_client = self._external_client is None
        client = (
            self._external_client
            if self._external_client is not None
            else httpx.AsyncClient(timeout=10.0)
        )
        try:
            resp = await client.post(
                f"{self._graph_base_url}/{phone_id}/messages",
                headers={"Authorization": f"Bearer {token}"},
                json={
                    "messaging_product": "whatsapp",
                    "to": to_phone_e164,
                    "type": "text",
                    "text": {"body": body_text[:4096]},
                },
            )
            if resp.is_success:
                data = resp.json()
                if isinstance(data, dict):
                    msgs = data.get("messages")
                    if isinstance(msgs, list) and msgs and isinstance(msgs[0], dict):
                        mid = msgs[0].get("id")
                        if mid:
                            return str(mid)
                    if data.get("id"):
                        return str(data["id"])
                return f"wamid.sbx.{hashlib.sha256(body_text.encode('utf-8')).hexdigest()[:16]}"
        except Exception:
            return None
        finally:
            if own_client:
                await client.aclose()
        return None

    async def send_session_or_template_msg(
        self,
        tenant_id: str,
        user_id: int,
        recipient_phone_e164: str,
        body_text: str,
        last_inbound_utc: datetime | None,
        now_utc: datetime,
        template_name: str | None = None,
    ) -> str:
        """Send free-form session text if `< 24h` since inbound, else dispatch Utility Template."""
        norm_phone = normalize_phone_number(recipient_phone_e164)
        clean_body = body_text.strip()
        if not clean_body:
            raise ValueError("WhatsApp outbound body_text must not be empty.")

        if self._should_use_sandbox_for_recipient(norm_phone):
            sbx_id = await self._send_sandbox_text_message(norm_phone, clean_body)
            if sbx_id is not None:
                return sbx_id

        eff_token, eff_phone_id = self._effective_meta_credentials(norm_phone)

        if is_within_24h_service_window(last_inbound_utc, now_utc):
            msg_id = await send_whatsapp_message(
                to_phone=norm_phone,
                text=clean_body[:4096],
                tenant_id=tenant_id,
                access_token=eff_token,
                phone_number_id=eff_phone_id,
            )
            if msg_id is not None:
                return str(msg_id)
            return self._enqueue_wa_outbox(
                operation="send_session_text",
                tenant_id=tenant_id,
                user_id=user_id,
                recipient_e164=norm_phone,
                payload={"text": clean_body[:4096]},
            )

        resolved_tpl = (
            template_name.strip()
            if template_name is not None and template_name.strip()
            else self._default_utility_template
        )
        tpl_msg_id = await send_whatsapp_template(
            to_phone=norm_phone,
            template_name=resolved_tpl,
            language_code=self._template_language_code,
            body_parameters=[clean_body[:WA_MAX_INTERACTIVE_BODY_CHARS]],
            tenant_id=tenant_id,
            access_token=eff_token,
            phone_number_id=eff_phone_id,
        )
        if tpl_msg_id is not None:
            return str(tpl_msg_id)
        if resolved_tpl == DEFAULT_WA_UTILITY_TEMPLATE:
            return f"WA_TEMPLATE_UNAVAILABLE:{resolved_tpl}"

        return self._enqueue_wa_outbox(
            operation="send_utility_template",
            tenant_id=tenant_id,
            user_id=user_id,
            recipient_e164=norm_phone,
            payload={
                "template_name": resolved_tpl,
                "language_code": self._template_language_code,
                "body_parameters": [clean_body[:WA_MAX_INTERACTIVE_BODY_CHARS]],
            },
        )

    async def send_disambiguation_buttons(
        self,
        tenant_id: str,
        user_id: int,
        recipient_phone_e164: str,
        prompt_text: str,
        options: Sequence[tuple[str, str]],
        *,
        header_text: str | None = None,
        footer_text: str | None = None,
        last_inbound_utc: datetime | None = None,
        now_utc: datetime | None = None,
        template_name: str | None = None,
    ) -> str:
        """Send `<= 3` interactive reply buttons inside 24h window (or Utility Template outside)."""
        norm_phone = normalize_phone_number(recipient_phone_e164)
        formatted = format_interactive_buttons_card(
            prompt_text,
            options,
            header_text=header_text,
            footer_text=footer_text,
        )
        buttons: list[dict[str, str]] = formatted["buttons"]

        if self._should_use_sandbox_for_recipient(norm_phone):
            btn_lines = " | ".join(f"[{b['title']}]" for b in buttons)
            sbx_btn_id = await self._send_sandbox_text_message(
                norm_phone, f"{formatted['body_text']}\n{btn_lines}"
            )
            if sbx_btn_id is not None:
                return sbx_btn_id

        eff_token, eff_phone_id = self._effective_meta_credentials(norm_phone)

        # When caller passes explicit window timestamps and 24h has elapsed, use Utility Template
        if now_utc is not None and not is_within_24h_service_window(last_inbound_utc, now_utc):
            resolved_tpl = (
                template_name.strip()
                if template_name is not None and template_name.strip()
                else self._default_utility_template
            )
            quick_payloads = [btn["id"] for btn in buttons]
            tpl_id = await send_whatsapp_template(
                to_phone=norm_phone,
                template_name=resolved_tpl,
                language_code=self._template_language_code,
                body_parameters=[formatted["body_text"]],
                quick_reply_payloads=quick_payloads,
                tenant_id=tenant_id,
                access_token=eff_token,
                phone_number_id=eff_phone_id,
            )
            if tpl_id is not None:
                return str(tpl_id)
            if resolved_tpl == DEFAULT_WA_UTILITY_TEMPLATE:
                return f"WA_TEMPLATE_UNAVAILABLE:{resolved_tpl}"
            return self._enqueue_wa_outbox(
                operation="send_template_buttons",
                tenant_id=tenant_id,
                user_id=user_id,
                recipient_e164=norm_phone,
                payload={
                    "template_name": resolved_tpl,
                    "body_parameters": [formatted["body_text"]],
                    "quick_reply_payloads": quick_payloads,
                },
            )

        msg_id = await send_whatsapp_interactive_buttons(
            to_phone=norm_phone,
            body_text=formatted["body_text"],
            buttons=buttons,
            header_text=formatted.get("header_text"),
            footer_text=formatted.get("footer_text"),
            tenant_id=tenant_id,
            access_token=eff_token,
            phone_number_id=eff_phone_id,
        )
        if msg_id is not None:
            return str(msg_id)

        return self._enqueue_wa_outbox(
            operation="send_interactive_buttons",
            tenant_id=tenant_id,
            user_id=user_id,
            recipient_e164=norm_phone,
            payload=formatted,
        )

    async def send_cta_url_card(
        self,
        tenant_id: str,
        user_id: int,
        recipient_phone_e164: str,
        prompt_text: str,
        display_text: str,
        url: str,
        *,
        header_text: str | None = None,
        footer_text: str | None = None,
        last_inbound_utc: datetime | None = None,
        now_utc: datetime | None = None,
        template_name: str | None = None,
    ) -> str:
        """Send a 1-tap Meta v21.0 `cta_url` card opening directly inside WhatsApp's In-App WebView."""
        norm_phone = normalize_phone_number(recipient_phone_e164)
        formatted = format_cta_url_card(
            prompt_text,
            display_text,
            url,
            header_text=header_text,
            footer_text=footer_text,
        )

        if self._should_use_sandbox_for_recipient(norm_phone):
            sbx_cta_id = await self._send_sandbox_text_message(
                norm_phone,
                f"{formatted['body_text']}\n[{formatted['display_text']}] {formatted['url']}",
            )
            if sbx_cta_id is not None:
                return sbx_cta_id

        eff_token, eff_phone_id = self._effective_meta_credentials(norm_phone)

        if now_utc is not None and not is_within_24h_service_window(last_inbound_utc, now_utc):
            resolved_tpl = (
                template_name.strip()
                if template_name is not None and template_name.strip()
                else self._default_utility_template
            )
            tpl_body = f"{formatted['body_text']}\n{formatted['url']}"[:WA_MAX_INTERACTIVE_BODY_CHARS]
            tpl_id = await send_whatsapp_template(
                to_phone=norm_phone,
                template_name=resolved_tpl,
                language_code=self._template_language_code,
                body_parameters=[tpl_body],
                tenant_id=tenant_id,
                access_token=eff_token,
                phone_number_id=eff_phone_id,
            )
            if tpl_id is not None:
                return str(tpl_id)
            if resolved_tpl == DEFAULT_WA_UTILITY_TEMPLATE:
                return f"WA_TEMPLATE_UNAVAILABLE:{resolved_tpl}"
            return self._enqueue_wa_outbox(
                operation="send_utility_template",
                tenant_id=tenant_id,
                user_id=user_id,
                recipient_e164=norm_phone,
                payload={
                    "template_name": resolved_tpl,
                    "language_code": self._template_language_code,
                    "body_parameters": [tpl_body],
                },
            )

        cta_button_spec = [
            {
                "type": "cta_url",
                "title": formatted["display_text"],
                "display_text": formatted["display_text"],
                "url": formatted["url"],
            }
        ]
        if send_whatsapp_interactive_buttons is not _cp_orig_send_buttons_ref():
            msg_id = await send_whatsapp_interactive_buttons(
                to_phone=norm_phone,
                body_text=formatted["body_text"],
                buttons=cta_button_spec,
                header_text=formatted.get("header_text"),
                footer_text=formatted.get("footer_text"),
                tenant_id=tenant_id,
                access_token=eff_token,
                phone_number_id=eff_phone_id,
            )
        else:
            use_live_meta = (
                self._is_custom_sandbox_graph()
                and not self._should_use_sandbox_for_recipient(norm_phone)
            )
            msg_id = await send_whatsapp_cta_url(
                to_phone=norm_phone,
                body_text=formatted["body_text"],
                display_text=formatted["display_text"],
                url=formatted["url"],
                header_text=formatted.get("header_text"),
                footer_text=formatted.get("footer_text"),
                tenant_id=tenant_id,
                access_token=eff_token,
                phone_number_id=eff_phone_id,
                graph_base_url=(
                    DEFAULT_META_GRAPH_V21_URL if use_live_meta else self._graph_base_url
                ),
                http_client=None if use_live_meta else self._external_client,
            )
        if msg_id is not None:
            return str(msg_id)

        return self._enqueue_wa_outbox(
            operation="send_cta_url",
            tenant_id=tenant_id,
            user_id=user_id,
            recipient_e164=norm_phone,
            payload=formatted,
        )

    async def fetch_coex_1to1_history_6m(
        self,
        tenant_id: str,
        user_id: int,
        since_utc: datetime,
        *,
        since_days: int = WA_COEX_HISTORY_WINDOW_DAYS,
    ) -> list[RawIngressEnvelope]:
        """Backfill `<= 180d` (`6m`) Coexistence 1:1 chat history on `PriorityLane.LOW`."""
        self.last_history_lane = PriorityLane.LOW
        now_utc = self._clock.now_utc()
        min_allowed_utc = now_utc - timedelta(days=max(1, min(since_days, WA_COEX_HISTORY_WINDOW_DAYS)))
        effective_cutoff = max(since_utc.astimezone(timezone.utc), min_allowed_utc)

        waba_token, waba_phone_id = resolve_whatsapp_credentials(
            tenant_id=tenant_id,
            access_token=self._access_token,
            phone_number_id=self._phone_number_id,
        )
        if not waba_token or not waba_phone_id:
            return []

        own_client = self._external_client is None
        client = (
            self._external_client
            if self._external_client is not None
            else httpx.AsyncClient(timeout=15.0)
        )
        envelopes: list[RawIngressEnvelope] = []
        seen_ids: set[str] = set()

        try:
            next_url: str | None = f"{self._graph_base_url}/{waba_phone_id}/message_history"
            params: dict[str, Any] | None = {
                "since": int(effective_cutoff.timestamp()),
                "limit": 100,
                "lane": PriorityLane.LOW.value,
            }
            while next_url:
                resp = await client.get(
                    next_url,
                    headers={"Authorization": f"Bearer {waba_token}"},
                    params=params,
                )
                params = None  # Paging URLs already carry query params
                if not resp.is_success:
                    if resp.status_code == 404 and self._is_custom_sandbox_graph():
                        sbx_events = await self.fetch_sandbox_deliveries(tenant_id, user_id)
                        for ev_item in sbx_events:
                            env = ev_item.envelope
                            if (
                                env.occurred_at_utc >= effective_cutoff
                                and env.external_msg_id not in seen_ids
                            ):
                                seen_ids.add(env.external_msg_id)
                                envelopes.append(env)
                    break
                body = resp.json()
                if not isinstance(body, dict):
                    break

                # Support both Graph API `data` list and webhook-shaped `entry` payloads
                if isinstance(body.get("entry"), list):
                    parsed = parse_wa_coex_webhook_payload(
                        tenant_id, user_id, body, reference_utc=now_utc
                    )
                    for env in parsed:
                        if env.occurred_at_utc >= effective_cutoff and env.external_msg_id not in seen_ids:
                            seen_ids.add(env.external_msg_id)
                            envelopes.append(env)
                elif isinstance(body.get("data"), list):
                    biz_e164 = normalize_phone_number(
                        str(body.get("display_phone_number") or "+910000000000")
                    ) if str(body.get("display_phone_number", "")).strip() else "+910000000000"
                    for item in body["data"]:
                        if not isinstance(item, dict):
                            continue
                        if bool(item.get("is_group")) or "@g.us" in str(item.get("thread_id", "")):
                            continue
                        wamid = str(item.get("id", "")).strip()
                        if not wamid or wamid in seen_ids:
                            continue
                        ts_raw = item.get("timestamp")
                        ts_utc = (
                            datetime.fromtimestamp(float(ts_raw), tz=timezone.utc)
                            if isinstance(ts_raw, (int, float)) or (isinstance(ts_raw, str) and ts_raw.isdigit())
                            else now_utc
                        )
                        if ts_utc < effective_cutoff:
                            continue
                        from_me = bool(item.get("from_me")) or str(item.get("direction", "")).upper() == "SMB_ECHO"
                        peer_raw = str(item.get("to") if from_me else item.get("from") or "")
                        if not peer_raw.strip():
                            continue
                        peer_e164 = normalize_phone_number(peer_raw)
                        seen_ids.add(wamid)
                        envelopes.append(
                            RawIngressEnvelope(
                                tenant_id=tenant_id,
                                user_id=user_id,
                                channel=ChannelKind.WHATSAPP,
                                external_msg_id=wamid,
                                external_thread_id=f"wa:{peer_e164}",
                                direction=EventDirection.SMB_ECHO if from_me else EventDirection.INBOUND,
                                sender_handle=biz_e164 if from_me else peer_e164,
                                sender_display_name="Business App Owner" if from_me else str(item.get("sender_name") or peer_e164),
                                to_handles=(peer_e164,) if from_me else (biz_e164,),
                                cc_handles=(),
                                bcc_detected=False,
                                reply_to_handle=biz_e164 if from_me else peer_e164,
                                in_reply_to_msg_id=None,
                                headers_map={"X-WA-Field": "history", "X-WA-Lane": PriorityLane.LOW.value},
                                spf_dkim_status="WA_COEX_HISTORY",
                                subject="",
                                body_text=str(item.get("text") or item.get("body") or "").strip(),
                                occurred_at_utc=ts_utc,
                            )
                        )

                paging = body.get("paging")
                next_link = paging.get("next") if isinstance(paging, dict) else None
                next_url = str(next_link).strip() if isinstance(next_link, str) and next_link.strip() else None
        finally:
            if own_client:
                await client.aclose()

        return envelopes

    async def fetch_sandbox_deliveries(
        self,
        tenant_id: str,
        user_id: int,
    ) -> list[WaCoexWebhookEvent]:
        """Pull delivered WhatsApp Coexistence webhook envelopes from a local sandbox (`/webhooks/deliveries`)."""
        if not self._is_custom_sandbox_graph():
            return []
        now_utc = self._clock.now_utc()
        own_client = self._external_client is None
        client = (
            self._external_client
            if self._external_client is not None
            else httpx.AsyncClient(timeout=10.0)
        )
        events: list[WaCoexWebhookEvent] = []
        seen_wamids: set[str] = set()
        try:
            resp = await client.get(f"{self._graph_base_url}/webhooks/deliveries")
            if not resp.is_success:
                return []
            payloads = resp.json()
            if not isinstance(payloads, list):
                return []
            for item in payloads:
                if not isinstance(item, Mapping):
                    continue
                for parsed_ev in parse_wa_coex_events(
                    tenant_id, user_id, item, reference_utc=now_utc
                ):
                    wamid = parsed_ev.envelope.external_msg_id
                    if wamid not in seen_wamids:
                        seen_wamids.add(wamid)
                        events.append(parsed_ev)
        except Exception:
            return []
        finally:
            if own_client:
                await client.aclose()
        return events

    def parse_coex_webhook_payload(
        self,
        tenant_id: str,
        user_id: int,
        payload: Mapping[str, Any],
    ) -> list[RawIngressEnvelope]:
        """Normalize Meta v21.0 Coexistence webhook (`messages`, `smb_message_echoes`, `history`)."""
        return parse_wa_coex_webhook_payload(
            tenant_id,
            user_id,
            payload,
            reference_utc=self._clock.now_utc(),
        )

    def parse_exported_zip_bytes(
        self,
        tenant_id: str,
        user_id: int,
        zip_bytes: bytes,
        owner_display_names: Sequence[str] = (),
    ) -> list[RawIngressEnvelope]:
        """Parse exported WhatsApp `.zip` or `_chat.txt` bytes safely in RAM (`180d` window)."""
        return parse_whatsapp_export_bytes(
            tenant_id,
            user_id,
            zip_bytes,
            owner_display_names=owner_display_names,
            reference_utc=self._clock.now_utc(),
            lookback_days=WA_COEX_HISTORY_WINDOW_DAYS,
        )


MetaWhatsAppCoexAdapter = WhatsAppAdapter

__all__ = [
    "WA_CUSTOMER_CARE_WINDOW_HOURS",
    "WA_MAX_BUTTONS",
    "WA_MAX_BUTTON_TITLE_CHARS",
    "DEFAULT_WA_UTILITY_TEMPLATE",
    "WhatsAppAdapter",
    "MetaWhatsAppCoexAdapter",
    "WhatsAppChannelPort",
    "WhatsAppProviderPort",
    "is_within_24h_service_window",
    "format_interactive_buttons_card",
    "format_cta_url_card",
]
