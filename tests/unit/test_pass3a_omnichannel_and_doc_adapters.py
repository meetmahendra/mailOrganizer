# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Pass 3A Verification Suite — Omnichannel, Ephemeral RAM Audio, Math/OCR & Directory Adapters."""

from __future__ import annotations

import ast
import base64
from collections.abc import Generator
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import hmac
import io
import json
from pathlib import Path
from typing import Any
import zipfile

import httpx
import numpy as np
import openpyxl
from PIL import Image, ImageDraw
import pypdf
import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from core_platform.app.llm.cost_tracker import LLMCostTracker
from core_platform.app.llm.gateway import LLMGateway
from core_platform.app.outbox.queue import PlatformOutboxQueue

from mail_organizer_v1.adapters import (
    AttachmentMathOcrAdapter,
    CalendarAdapter,
    EmbeddingAdapter,
    EphemeralRamAudioAdapter,
    GmailAdapter,
    GmailReauthRequiredError,
    OrgDirectoryImportAdapter,
    SIMULATOR_GMAIL_BASE_URL,
    WhatsAppAdapter,
    WhatsAppZipSafetyError,
    build_rfc5322_mime_bytes,
    format_interactive_buttons_card,
    format_two_party_notice,
    parse_whatsapp_export_bytes,
    verify_transcript_webhook_signature,
)
from mail_organizer_v1.contracts import (
    CalendarProviderPort,
    ChannelKind,
    ConsentProofEnvelope,
    ConsentRequiredError,
    DocumentScannerPort,
    DpdpConsentMode,
    EmbeddingPort,
    EphemeralAudioPort,
    EventDirection,
    GmailProviderPort,
    MailProviderPort,
    ManualSteppingClock,
    OAuthHealthStatus,
    PriorityLane,
    SovereigntyMode,
    StaffChaseChannel,
    StaffChaseStatus,
    WhatsAppChannelPort,
    WhatsAppProviderPort,
)
from mail_organizer_v1.platform_ext import (
    EMBEDDING_DIM_256,
    MediaAndEmbeddingBridge,
    compute_blind_hmac,
    compute_wa_webhook_idempotency_key,
    deterministic_feature_hash_256d,
    parse_wa_coex_events,
    verify_meta_hub_signature,
)
from mail_organizer_v1.storage import (
    TenantCalendarModel,
    TenantOrgDirectoryModel,
    ensure_tenant_shared_schema,
)

PACKAGE_ROOT = Path(__file__).resolve().parents[2] / "mail_organizer_v1"


# ============================================================================
# 1. GmailRestAdapter: Send-As, Bootstrap, Delta, Drafts, Outbox & OAuth Health
# ============================================================================


@pytest.mark.asyncio
async def test_gmail_send_as_drafts_bootstrap_delta_outbox_and_oauth_transitions(
    tmp_path: Path,
) -> None:
    clock = ManualSteppingClock(datetime(2026, 9, 15, 10, 0, 0, tzinfo=timezone.utc))
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox.db")
    call_order: list[str] = []
    captured_requests: list[tuple[str, str, dict[str, Any]]] = []
    fail_send_with_503: bool = False

    def _b64u(text: str) -> str:
        return base64.urlsafe_b64encode(text.encode("utf-8")).decode("ascii").rstrip("=")

    def _gmail_mock(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        auth = request.headers.get("Authorization", "")
        call_order.append(f"{request.method}:{path}")

        if auth == "Bearer expired-token":
            return httpx.Response(401, json={"error": {"code": 401, "message": "Token expired"}})

        if path.endswith("/oauth2/token"):
            form_txt = request.content.decode("utf-8")
            if "refresh_token=valid-rt" in form_txt:
                return httpx.Response(200, json={"access_token": "fresh-token", "expires_in": 3600})
            return httpx.Response(400, json={"error": "invalid_grant"})

        if path.endswith("/settings/sendAs"):
            return httpx.Response(
                200,
                json={
                    "sendAs": [
                        {
                            "sendAsEmail": "founder@acme.in",
                            "isPrimary": True,
                            "verificationStatus": "accepted",
                        },
                        {
                            "sendAsEmail": "billing@acme.in",
                            "isPrimary": False,
                            "verificationStatus": "accepted",
                        },
                        {
                            "sendAsEmail": "unverified@spoof.com",
                            "isPrimary": False,
                            "verificationStatus": "pending",
                        },
                    ]
                },
            )

        if path.endswith("/profile"):
            return httpx.Response(
                200,
                json={"emailAddress": "founder@acme.in", "historyId": "9001"},
            )

        if path.endswith("/messages") and request.method == "GET":
            q = request.url.params.get("q", "")
            if "in:sent" in q:
                return httpx.Response(200, json={"messages": [{"id": "m-sent-1"}]})
            if "in:inbox" in q:
                return httpx.Response(200, json={"messages": [{"id": "m-in-1"}]})
            if "newer_than:2d" in q:
                return httpx.Response(
                    200, json={"messages": [{"id": "m-known"}, {"id": "m-delta-new"}]}
                )
            return httpx.Response(200, json={"messages": [{"id": "m-in-1"}]})

        if "/messages/" in path and request.method == "GET":
            mid = path.rsplit("/", 1)[-1]
            is_sent = mid == "m-sent-1"
            return httpx.Response(
                200,
                json={
                    "id": mid,
                    "threadId": f"thr-{mid}",
                    "labelIds": ["SENT"] if is_sent else ["INBOX"],
                    "internalDate": str(int(clock.now_utc().timestamp() * 1000)),
                    "payload": {
                        "headers": [
                            {
                                "name": "From",
                                "value": "founder@acme.in" if is_sent else "Rohan <rohan@client.in>",
                            },
                            {
                                "name": "To",
                                "value": "rohan@client.in" if is_sent else "founder@acme.in",
                            },
                            {"name": "Subject", "value": f"Subject {mid}"},
                            {"name": "Authentication-Results", "value": "dkim=pass spf=pass"},
                        ],
                        "mimeType": "text/plain",
                        "body": {"data": _b64u(f"Body for {mid}")},
                    },
                },
            )

        if path.endswith("/history"):
            if request.url.params.get("startHistoryId") == "stale-404":
                return httpx.Response(404, json={"error": "notFound"})
            return httpx.Response(
                200,
                json={
                    "historyId": "9005",
                    "history": [{"messagesAdded": [{"message": {"id": "m-in-1"}}]}],
                },
            )

        if "/threads/" in path:
            sent_ts_ms = int((clock.now_utc() + timedelta(minutes=5)).timestamp() * 1000)
            return httpx.Response(
                200,
                json={
                    "id": "thr-1",
                    "messages": [
                        {
                            "id": "m-ext-sent",
                            "labelIds": ["SENT"],
                            "internalDate": str(sent_ts_ms),
                            "payload": {"headers": [{"name": "From", "value": "founder@acme.in"}]},
                        }
                    ],
                },
            )

        if path.endswith("/drafts") and request.method == "POST":
            body_obj = json.loads(request.content.decode("utf-8"))
            captured_requests.append(("POST", path, body_obj))
            return httpx.Response(200, json={"id": "drf-native-101"})

        if "/drafts/" in path and request.method == "PUT":
            body_obj = json.loads(request.content.decode("utf-8"))
            captured_requests.append(("PUT", path, body_obj))
            return httpx.Response(200, json={"id": body_obj["id"]})

        if path.endswith("/messages/send") and request.method == "POST":
            body_obj = json.loads(request.content.decode("utf-8"))
            captured_requests.append(("POST", path, body_obj))
            if fail_send_with_503:
                return httpx.Response(503, json={"error": "Service Unavailable"})
            return httpx.Response(200, json={"id": "sent-msg-777"})

        return httpx.Response(404)

    reauth_links: list[tuple[str, int, str]] = []
    client = httpx.AsyncClient(transport=httpx.MockTransport(_gmail_mock))
    try:
        adapter = GmailAdapter(
            base_url=SIMULATOR_GMAIL_BASE_URL,
            oauth_token_url=f"{SIMULATOR_GMAIL_BASE_URL}/oauth2/token",
            http_client=client,
            outbox=outbox,
            clock=clock,
            reauth_notifier=lambda tid, uid, url: reauth_links.append((tid, uid, url)),
        )
        assert isinstance(adapter, MailProviderPort)
        assert isinstance(adapter, GmailProviderPort)

        # 1. OAuth 401 -> TOKEN_EXPIRED -> valid refresh -> LINKED
        adapter.register_user_oauth(
            "acme",
            1,
            "expired-token",
            refresh_token="valid-rt",
            user_phone="+919820112233",
        )
        aliases = await adapter.fetch_send_as_aliases("acme", 1)
        assert aliases == ("founder@acme.in", "billing@acme.in")
        assert "unverified@spoof.com" not in aliases
        assert adapter.get_oauth_status("acme", 1) == OAuthHealthStatus.LINKED
        assert adapter.get_oauth_transitions("acme", 1) == (
            OAuthHealthStatus.LINKED,
            OAuthHealthStatus.TOKEN_EXPIRED,
            OAuthHealthStatus.LINKED,
        )

        # 2. Send-As alias spoofing blocked; verified alias allowed
        with pytest.raises(ValueError, match="not a verified alias"):
            await adapter.create_native_draft(
                "acme",
                1,
                "thr-1",
                ("rohan@client.in",),
                (),
                "Re: Quote",
                "Spoof attempt",
                from_alias="unverified@spoof.com",
            )

        # 3. Native Draft creation + update + RFC-5322 In-Reply-To / References
        draft_id = await adapter.create_native_draft(
            "acme",
            1,
            "thr-1",
            ("rohan@client.in",),
            ("ops@acme.in",),
            "Re: Quote",
            "Initial draft text",
            from_alias="billing@acme.in",
            in_reply_to_msg_id="msg-orig-1@client.in",
            references_msg_ids=("msg-root-0@client.in",),
        )
        assert draft_id == "drf-native-101"

        updated_id = await adapter.update_native_draft(
            "acme",
            1,
            draft_id,
            "thr-1",
            ("rohan@client.in",),
            (),
            "Re: Quote",
            "Updated draft text",
            from_alias="billing@acme.in",
        )
        assert updated_id == "drf-native-101"
        assert captured_requests[-1][0] == "PUT"

        mime_raw = build_rfc5322_mime_bytes(
            from_handle="billing@acme.in",
            to_handles=("rohan@client.in",),
            cc_handles=("ops@acme.in",),
            subject="Re: Quote",
            body_text="Approved.",
            in_reply_to_msg_id="msg-2@client.in",
            references_msg_ids=("msg-1@client.in",),
        ).decode("utf-8")
        assert "In-Reply-To: <msg-2@client.in>" in mime_raw
        assert "References: <msg-1@client.in> <msg-2@client.in>" in mime_raw

        # 4. Stratified 90d records /profile FIRST before listing messages
        call_order.clear()
        envs_90d, init_hist = await adapter.fetch_stratified_90d(
            "acme", 1, clock.now_utc() - timedelta(days=90)
        )
        assert init_hist == "9001"
        assert call_order[0].endswith("/profile")
        assert len(envs_90d) == 2

        # 5. History delta + HTTP 404 fallback with blind HMAC dedup
        delta_envs, next_hist = await adapter.fetch_history_delta("acme", 1, "9001")
        assert next_hist == "9005"
        assert len(delta_envs) == 1

        k_hmac = b"k" * 32
        known_hmacs = {compute_blind_hmac("m-known", k_hmac)}
        fb_envs, fb_hist = await adapter.fetch_history_delta(
            "acme",
            1,
            "stale-404",
            known_msg_hmacs=known_hmacs,
            k_hmac=k_hmac,
        )
        assert fb_hist == "9001"
        assert [e.external_msg_id for e in fb_envs] == ["m-delta-new"]

        # 6. External sent reply check & INTERNAL_EMAIL send + Outbox fallback on 503
        assert await adapter.has_external_sent_reply_since("acme", 1, "thr-1", clock.now_utc()) is True
        internal_id = await adapter.dispatch_internal_staff_email(
            "acme", 1, "staff@acme.in", "Quick Check", "Confirm stock?"
        )
        assert internal_id == "sent-msg-777"
        assert captured_requests[-1][2]["internalStaffChase"] is True

        fail_send_with_503 = True
        outbox_ref = await adapter.send_mime_message(
            "acme", 1, "thr-1", ("rohan@client.in",), (), "Re: Quote", "Deferred send"
        )
        assert outbox_ref.startswith("OUTBOX:")
        pending_items = outbox.get_pending(app_id="mail_organizer")
        assert len(pending_items) == 1
        assert pending_items[0]["target"] == "gmail_api"

        # 7. OAuth 401 with invalid_grant -> TOKEN_EXPIRED -> REAUTH_REQUIRED + 1-Tap link
        adapter.register_user_oauth(
            "acme",
            2,
            "expired-token",
            refresh_token="revoked-rt",
            user_phone="+919820999888",
        )
        with pytest.raises(GmailReauthRequiredError) as reauth_exc:
            await adapter.fetch_send_as_aliases("acme", 2)
        assert reauth_exc.value.oauth_status == OAuthHealthStatus.REAUTH_REQUIRED
        assert adapter.get_oauth_status("acme", 2) == OAuthHealthStatus.REAUTH_REQUIRED
        assert adapter.get_oauth_transitions("acme", 2) == (
            OAuthHealthStatus.LINKED,
            OAuthHealthStatus.TOKEN_EXPIRED,
            OAuthHealthStatus.REAUTH_REQUIRED,
        )
        assert len(reauth_links) == 1 and "token=" in reauth_links[0][2]
    finally:
        await client.aclose()


# ============================================================================
# 2. WhatsApp v21.0 Cards, 24h Window, 6m Coex Echo/History & Safe ZIP Parser
# ============================================================================


@pytest.mark.asyncio
async def test_whatsapp_v21_cards_24h_template_coex_ingress_and_zip_parser(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = ManualSteppingClock(datetime(2026, 10, 1, 12, 0, 0, tzinfo=timezone.utc))
    outbox = PlatformOutboxQueue(db_path=tmp_path / "wa_outbox.db")

    # 1. Interactive button formatting caps (<= 3 buttons, <= 20 chars title)
    card = format_interactive_buttons_card(
        "Which Vikram should receive this update?",
        [
            ("c1", "Vikram Mehta - Client Corp Enterprise"),
            ("c2", "Vikram Sharma - Vendor Logistics"),
            ("c3", "Neither / Hold"),
            ("c4", "Fourth button dropped"),
        ],
        header_text="Contact Disambiguation",
    )
    assert len(card["buttons"]) == 3
    assert all(len(b["title"]) <= 20 for b in card["buttons"])

    # 2. 24h customer care window vs Utility Template fallback
    dispatched_calls: list[tuple[str, str]] = []

    async def _fake_send_msg(to_phone: str, text: str, **_: Any) -> str:
        dispatched_calls.append(("SESSION_TEXT", f"{to_phone}:{text}"))
        return "wamid.session.1"

    async def _fake_send_tpl(to_phone: str, template_name: str, **_: Any) -> str:
        dispatched_calls.append(("UTILITY_TEMPLATE", f"{to_phone}:{template_name}"))
        return "wamid.template.1"

    async def _fake_send_btns(to_phone: str, body_text: str, buttons: list[dict[str, str]], **_: Any) -> str:
        dispatched_calls.append(("BUTTONS", f"{to_phone}:{len(buttons)}"))
        return "wamid.buttons.1"

    monkeypatch.setattr(
        "mail_organizer_v1.adapters.whatsapp_adapter.send_whatsapp_message", _fake_send_msg
    )
    monkeypatch.setattr(
        "mail_organizer_v1.adapters.whatsapp_adapter.send_whatsapp_template", _fake_send_tpl
    )
    monkeypatch.setattr(
        "mail_organizer_v1.adapters.whatsapp_adapter.send_whatsapp_interactive_buttons",
        _fake_send_btns,
    )

    def _coex_history_mock(req: httpx.Request) -> httpx.Response:
        recent_ts = int((clock.now_utc() - timedelta(days=20)).timestamp())
        ancient_ts = int((clock.now_utc() - timedelta(days=220)).timestamp())
        return httpx.Response(
            200,
            json={
                "display_phone_number": "+919800000001",
                "data": [
                    {
                        "id": "wamid.hist.in",
                        "from": "9820112233",
                        "to": "919800000001",
                        "from_me": False,
                        "timestamp": recent_ts,
                        "text": "Inbound within 6m",
                    },
                    {
                        "id": "wamid.hist.echo",
                        "from": "919800000001",
                        "to": "9820112233",
                        "from_me": True,
                        "timestamp": recent_ts + 60,
                        "text": "Business echo within 6m",
                    },
                    {
                        "id": "wamid.hist.old",
                        "from": "9820112233",
                        "timestamp": ancient_ts,
                        "text": "Older than 180d dropped",
                    },
                    {
                        "id": "wamid.hist.grp",
                        "is_group": True,
                        "thread_id": "120363@g.us",
                        "timestamp": recent_ts,
                        "text": "Group message dropped",
                    },
                ],
            },
        )

    hist_client = httpx.AsyncClient(transport=httpx.MockTransport(_coex_history_mock))
    try:
        wa = WhatsAppAdapter(
            access_token="waba-tok",
            phone_number_id="phone-123",
            http_client=hist_client,
            outbox=outbox,
            clock=clock,
        )
        assert isinstance(wa, WhatsAppChannelPort)
        assert isinstance(wa, WhatsAppProviderPort)

        # Inside 24h -> free-form session text
        sid = await wa.send_session_or_template_msg(
            "acme",
            1,
            "9820112233",
            "Stock confirmed for Friday.",
            last_inbound_utc=clock.now_utc() - timedelta(hours=4),
            now_utc=clock.now_utc(),
        )
        assert sid == "wamid.session.1"
        assert dispatched_calls[-1][0] == "SESSION_TEXT"

        # Outside 24h (25h) -> approved Utility Template
        tid = await wa.send_session_or_template_msg(
            "acme",
            1,
            "09820112233",
            "Gentle follow-up on dispatch.",
            last_inbound_utc=clock.now_utc() - timedelta(hours=25),
            now_utc=clock.now_utc(),
            template_name="staff_chase_utility_v1",
        )
        assert tid == "wamid.template.1"
        assert dispatched_calls[-1] == ("UTILITY_TEMPLATE", "+919820112233:staff_chase_utility_v1")

        # Interactive disambiguation buttons
        bid = await wa.send_disambiguation_buttons(
            "acme",
            1,
            "+91 98201-12233",
            "Confirm which order:",
            [("po1", "PO-101"), ("po2", "PO-102")],
        )
        assert bid == "wamid.buttons.1"

        # 6m Coex 1:1 history fetch on PriorityLane.LOW
        hist_envs = await wa.fetch_coex_1to1_history_6m(
            "acme", 1, clock.now_utc() - timedelta(days=365)
        )
        assert wa.last_history_lane == PriorityLane.LOW
        assert [e.external_msg_id for e in hist_envs] == ["wamid.hist.in", "wamid.hist.echo"]
        assert hist_envs[0].direction == EventDirection.INBOUND
        assert hist_envs[1].direction == EventDirection.SMB_ECHO
    finally:
        await hist_client.aclose()

    # 3. Coex webhook HMAC verification + smb_message_echoes + <=15m vs >15m wamid revoke
    secret = "meta_app_secret_xyz"
    now_epoch = int(clock.now_utc().timestamp())
    webhook_payload = {
        "entry": [
            {
                "changes": [
                    {
                        "field": "messages",
                        "value": {
                            "metadata": {"display_phone_number": "+919800000001"},
                            "contacts": [{"wa_id": "919820112233", "profile": {"name": "Rohan"}}],
                            "messages": [
                                {
                                    "id": "wamid.in.1",
                                    "from": "919820112233",
                                    "timestamp": str(now_epoch - 120),
                                    "type": "text",
                                    "text": {"body": "Will send invoice by 5pm"},
                                },
                                {
                                    "id": "wamid.rev.fast",
                                    "from": "919820112233",
                                    "timestamp": str(now_epoch),
                                    "type": "revoke",
                                    "revoke": {
                                        "original_message_id": "wamid.in.1",
                                        "original_timestamp": str(now_epoch - 300),
                                    },
                                },
                                {
                                    "id": "wamid.rev.late",
                                    "from": "919820112233",
                                    "timestamp": str(now_epoch),
                                    "type": "revoke",
                                    "revoke": {
                                        "original_message_id": "wamid.old.1",
                                        "original_timestamp": str(now_epoch - 3600),
                                    },
                                },
                            ],
                        },
                    },
                    {
                        "field": "smb_message_echoes",
                        "value": {
                            "metadata": {"display_phone_number": "+919800000001"},
                            "message_echoes": [
                                {
                                    "id": "wamid.echo.9",
                                    "from": "919800000001",
                                    "to": "919820112233",
                                    "timestamp": str(now_epoch),
                                    "type": "text",
                                    "text": {"body": "Sent from WA Business mobile app"},
                                }
                            ],
                        },
                    },
                ]
            }
        ]
    }
    raw_wh_bytes = json.dumps(webhook_payload).encode("utf-8")
    valid_sig = "sha256=" + hmac.new(secret.encode("utf-8"), raw_wh_bytes, hashlib.sha256).hexdigest()
    assert verify_meta_hub_signature({"X-Hub-Signature-256": valid_sig}, raw_wh_bytes, secret) is True
    assert (
        verify_meta_hub_signature({"X-Hub-Signature-256": valid_sig}, raw_wh_bytes + b"x", secret)
        is False
    )
    assert compute_wa_webhook_idempotency_key("acme", "wamid.1") == compute_wa_webhook_idempotency_key(
        "acme", "wamid.1"
    )

    coex_events = parse_wa_coex_events(
        "acme", 1, webhook_payload, reference_utc=clock.now_utc()
    )
    assert len(coex_events) == 4
    assert coex_events[1].event_action == "REVOKE"
    assert coex_events[1].cancel_unconfirmed_extractions is True
    assert coex_events[2].event_action == "REVOKE"
    assert coex_events[2].cancel_unconfirmed_extractions is False
    assert coex_events[3].envelope.direction == EventDirection.SMB_ECHO

    # 4. WhatsApp .zip/.txt export parser (Android + iOS + multiline + media + safety guards)
    chat_txt = "\n".join(
        [
            "20/09/2026, 09:00 - Messages and calls are end-to-end encrypted. No one outside of this chat can read them.",
            "01/01/2025, 10:15 - Priya Ops: Ancient message beyond 6m window",
            "25/09/2026, 9:45\u202fam - Priya Ops: First line of update",
            "Second line continuation with ₹45,000 figure",
            "[25/09/26, 10:02:15 AM] Aarav Founder: Thanks Priya, noted.",
            "25/09/2026, 10:05 am - Priya Ops: quote_v2.pdf (file attached)",
            "25/09/2026, 10:06 am - Priya Ops: <Media omitted>",
        ]
    )
    valid_zip_buf = io.BytesIO()
    with zipfile.ZipFile(valid_zip_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("_chat.txt", chat_txt)
        zf.writestr("quote_v2.pdf", b"%PDF-1.4 dummy attachment")
    zip_bytes = valid_zip_buf.getvalue()

    parsed_zip_1 = parse_whatsapp_export_bytes(
        "acme",
        1,
        zip_bytes,
        owner_display_names=("Aarav Founder",),
        reference_utc=clock.now_utc(),
    )
    parsed_zip_2 = parse_whatsapp_export_bytes(
        "acme",
        1,
        zip_bytes,
        owner_display_names=("Aarav Founder",),
        reference_utc=clock.now_utc(),
    )
    assert len(parsed_zip_1) == 4  # Encrypted banner + >180d ancient message both excluded
    assert [e.external_msg_id for e in parsed_zip_1] == [e.external_msg_id for e in parsed_zip_2]
    assert "Second line continuation" in parsed_zip_1[0].body_text
    assert parsed_zip_1[0].direction == EventDirection.INBOUND
    assert parsed_zip_1[1].direction == EventDirection.OUTBOUND
    assert len(parsed_zip_1[2].attachments) == 1
    assert parsed_zip_1[2].attachments[0].filename == "quote_v2.pdf"
    assert parsed_zip_1[3].headers_map.get("X-WA-Media-Omitted") == "true"

    # Path traversal, blocked double extension, nested archive & >50:1 compression ratio guards
    for bad_name, bad_data in [
        ("../outside.txt", b"hello"),
        ("invoice.pdf.exe", b"MZ-payload"),
        ("nested.rar", b"Rar!"),
        ("bomb.txt", b"0" * 200_000),  # Compresses > 100:1 (> 50:1 cap)
    ]:
        bad_buf = io.BytesIO()
        with zipfile.ZipFile(bad_buf, "w", compression=zipfile.ZIP_DEFLATED) as bzf:
            bzf.writestr(bad_name, bad_data)
        with pytest.raises(WhatsAppZipSafetyError):
            parse_whatsapp_export_bytes("acme", 1, bad_buf.getvalue())


# ============================================================================
# 3. Ephemeral RAM Audio Adapter: ZERO Disk Files & Guaranteed Zero-Wipe
# ============================================================================


@pytest.mark.asyncio
async def test_ephemeral_ram_audio_zero_disk_files_and_unconditional_zero_wipe(
    tmp_path: Path,
) -> None:
    clock = ManualSteppingClock(datetime(2026, 10, 5, 14, 0, 0, tzinfo=timezone.utc))
    cost_log_file = tmp_path / "telemetry" / "cost.jsonl"
    cost_log_file.parent.mkdir(parents=True, exist_ok=True)
    cost_tracker = LLMCostTracker(jsonl_log_path=cost_log_file)

    audio_workspace = tmp_path / "audio_sandbox"
    audio_workspace.mkdir()

    should_raise_http: bool = False

    def _audio_mock(request: httpx.Request) -> httpx.Response:
        if should_raise_http:
            raise httpx.ConnectError("Simulated upstream network failure")
        return httpx.Response(
            200,
            json={
                "candidates": [
                    {
                        "content": {
                            "parts": [
                                {
                                    "text": json.dumps(
                                        {
                                            "transcript_text": "[Rohan 00:05]: We will deliver the revised BOM by Friday.\n[Meera 00:18]: Approved.",
                                            "language_code": "en-IN",
                                            "duration_seconds": 24.5,
                                            "confidence": 0.96,
                                            "speaker_segments": [
                                                {
                                                    "speaker": "Rohan",
                                                    "timestamp": "00:05",
                                                    "text": "We will deliver the revised BOM by Friday.",
                                                },
                                                {
                                                    "speaker": "Meera",
                                                    "timestamp": "00:18",
                                                    "text": "Approved.",
                                                },
                                            ],
                                            "recap_highlights": [
                                                "Rohan committed revised BOM delivery by Friday"
                                            ],
                                            "recap_topic_minutes": [
                                                {
                                                    "topic": "BOM Schedule",
                                                    "summary": "Delivery confirmed for Friday.",
                                                }
                                            ],
                                        }
                                    )
                                }
                            ]
                        }
                    }
                ]
            },
        )

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(_audio_mock))
    try:
        bridge = MediaAndEmbeddingBridge(
            http_client=http_client,
            cost_tracker=cost_tracker,
            provider="gemini",
            api_key="test-gemini-key",
        )
        audio_adapter = EphemeralRamAudioAdapter(
            bridge=bridge,
            tenant_id="acme",
            webhook_secret="wh_audio_secret",
            clock=clock,
        )
        assert isinstance(audio_adapter, EphemeralAudioPort)

        valid_consent = ConsentProofEnvelope(
            channel=ChannelKind.MEETING_AUDIO,
            external_ref_id="meet-101",
            policy_mode=DpdpConsentMode.ALL_PARTY_CONSENT,
            all_parties_consented=True,
            proof_payload_sha256=hashlib.sha256(b"consent-proof-101").hexdigest(),
            recorded_at_utc=clock.now_utc(),
        )

        # Case A: Happy-path RAM transcription -> buffer wiped & 0 files in audio_workspace
        buf_ok = bytearray(b"OggS\x00\x02SECRET_VOICE_PCM_SAMPLES_1234567890")
        res_ok = await audio_adapter.transcribe_and_zero_ram_buffer(
            buf_ok, "audio/ogg", valid_consent
        )
        assert len(buf_ok) > 0 and all(b == 0 for b in buf_ok)
        assert res_ok.ram_buffer_zeroed is True
        assert "revised BOM by Friday" in res_ok.transcript_text
        assert len(res_ok.speaker_segments) == 2
        recap = audio_adapter.get_last_recap("meet-101")
        assert recap is not None
        assert recap.recap_highlights == ("Rohan committed revised BOM delivery by Friday",)
        assert recap.recap_topic_minutes[0]["topic"] == "BOM Schedule"
        assert list(audio_workspace.rglob("*")) == []

        # Case B: Transcription raises exception -> buffer MUST STILL be zero-wiped!
        should_raise_http = True
        buf_err = bytearray(b"RIFF\x24\x08CONFIDENTIAL_BOARD_CALL_AUDIO_BYTES")
        with pytest.raises(httpx.ConnectError):
            await audio_adapter.transcribe_and_zero_ram_buffer(
                buf_err, "audio/wav", valid_consent
            )
        assert len(buf_err) > 0 and all(b == 0 for b in buf_err)
        assert list(audio_workspace.rglob("*")) == []

        # Case C: Consent missing (`all_parties_consented=False`) -> raises 403 & zeroes buffer!
        should_raise_http = False
        buf_denied = bytearray(b"UNCONSENTED_CALL_BYTES_MUST_BE_WIPED")
        denied_consent = valid_consent.model_copy(update={"all_parties_consented": False})
        with pytest.raises(ConsentRequiredError) as c_exc:
            await audio_adapter.transcribe_and_zero_ram_buffer(
                buf_denied, "audio/mpeg", denied_consent
            )
        assert c_exc.value.http_status == 403
        assert all(b == 0 for b in buf_denied)

        # Case D: Signed webhook processor with inline audio_base64
        wh_body = json.dumps(
            {
                "external_msg_id": "call-wh-1",
                "organizer_handle": "rohan@client.in",
                "subject": "BOM Sync Call",
                "audio_base64": base64.b64encode(b"OggS_WEBHOOK_AUDIO").decode("ascii"),
                "mime_type": "audio/ogg",
            }
        ).encode("utf-8")
        wh_sig = (
            "sha256="
            + hmac.new(b"wh_audio_secret", wh_body, hashlib.sha256).hexdigest()
        )
        assert verify_transcript_webhook_signature(
            {"X-Transcript-Signature-256": wh_sig}, wh_body, "wh_audio_secret"
        )
        wh_env, wh_recap = await audio_adapter.process_voice_or_meeting_webhook(
            tenant_id="acme",
            user_id=7,
            headers={"X-Transcript-Signature-256": wh_sig},
            raw_body=wh_body,
            consent=valid_consent,
        )
        assert wh_env.channel == ChannelKind.MEETING_AUDIO
        assert wh_recap.result.ram_buffer_zeroed is True
        assert list(audio_workspace.rglob("*")) == []
        assert cost_tracker.get_summary(tenant_id="acme")["total_interactions"] >= 2
    finally:
        await http_client.aclose()


# ============================================================================
# 4. Attachment Hygiene, Decimal Math (`sum == total`), Visual Crop & Vision OCR
# ============================================================================


def _make_xlsx_bytes(rows: list[list[Any]]) -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    for r in rows:
        ws.append(r)
    buf = io.BytesIO()
    wb.save(buf)
    wb.close()
    return buf.getvalue()


def _make_encrypted_pdf_bytes() -> bytes:
    writer = pypdf.PdfWriter()
    writer.add_blank_page(width=300, height=400)
    writer.encrypt("topsecret")
    out = io.BytesIO()
    writer.write(out)
    return out.getvalue()


def _make_blank_pdf_bytes(num_pages: int = 1) -> bytes:
    writer = pypdf.PdfWriter()
    for _ in range(num_pages):
        writer.add_blank_page(width=400, height=500)
    out = io.BytesIO()
    writer.write(out)
    return out.getvalue()


class _StubVisionProvider:
    provider_name = "gemini"

    def __init__(self, response_payload: dict[str, Any]) -> None:
        self._payload = response_payload
        self._default_model = "gemini-2.0-flash"
        self.multimodal_calls: int = 0

    def is_available(self) -> bool:
        return True

    async def generate(self, prompt: str, **kwargs: Any) -> dict[str, Any] | None:
        return self._payload

    async def generate_multimodal(
        self, prompt: str, image_bytes: bytes, **kwargs: Any
    ) -> dict[str, Any] | None:
        self.multimodal_calls += 1
        assert len(image_bytes) > 16
        return self._payload


@pytest.mark.asyncio
async def test_attachment_math_ocr_openpyxl_pypdf_visual_crop_and_multimodal() -> None:
    vision_stub = _StubVisionProvider(
        {
            "ocr_confidence": 0.96,
            "alignment_confidence": 0.94,
            "table_row_count": 2,
            "line_item_amounts": ["1200.50", "800.00"],
            "tax_amount": "360.09",
            "discount_amount": "100.00",
            "stated_total": "2500.00",  # Expected 2260.59 -> discrepancy 239.41!
            "table_bbox": [0.1, 0.2, 0.9, 0.8],
            "extracted_summary": "Scanned vendor invoice INV-77",
        }
    )
    gateway = LLMGateway({"gemini": vision_stub})
    scanner = AttachmentMathOcrAdapter(
        llm_gateway=gateway,
        rounding_tolerance=Decimal("0.01"),
    )
    assert isinstance(scanner, DocumentScannerPort)

    # 1. Blocked extensions & dangerous archives rejected with 0 parser execution
    for blocked_name, blocked_mime in [
        ("payload.exe", "application/octet-stream"),
        ("invoice_q3.pdf.js", "application/pdf"),
        ("bundle.zip", "application/zip"),
        ("archive.7z", "application/x-7z-compressed"),
    ]:
        meta_blk = await scanner.inspect_and_verify_attachment_async(
            blocked_name, blocked_mime, b"NOT_A_REAL_PDF_OR_ZIP"
        )
        assert meta_blk.is_blocked_extension is True
        assert meta_blk.arithmetic_verified is False
        assert meta_blk.table_row_count == 0

    # 2. Password-protected PDF detection + Page-1 thumbnail bounded <= 128 KB
    enc_pdf = _make_encrypted_pdf_bytes()
    meta_enc = await scanner.inspect_and_verify_attachment_async(
        "locked_statement.pdf", "application/pdf", enc_pdf
    )
    assert meta_enc.is_password_protected is True
    assert scanner.render_pdf_page1_thumbnail(enc_pdf) is None

    valid_pdf = _make_blank_pdf_bytes()
    thumb = scanner.render_pdf_page1_thumbnail(valid_pdf)
    assert thumb is not None
    assert thumb.startswith(b"\x89PNG\r\n\x1a\n")
    assert len(thumb) <= 131_072

    # 3. Excel (openpyxl) exact match: sum(line_items) + tax - discount == grand_total
    xlsx_ok = _make_xlsx_bytes(
        [
            ["Item Description", "Qty", "Amount"],
            ["Cloud Hosting Tier A", 1, 10000.25],
            ["Support Retainer", 1, 5000.75],
            ["Subtotal", "", 15001.00],
            ["GST 18%", "", 2700.18],
            ["Discount", "", 201.18],
            ["Grand Total", "", 17500.00],
        ]
    )
    meta_xlsx_ok = await scanner.inspect_and_verify_attachment_async(
        "invoice_ok.xlsx",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        xlsx_ok,
    )
    assert meta_xlsx_ok.arithmetic_verified is True
    assert meta_xlsx_ok.table_row_count == 2
    assert meta_xlsx_ok.visual_crop_png_bytes is None

    # 4. Excel mismatch -> AMOUNT_MISMATCH_HOLD + Pillow visual crop PNG bytes
    xlsx_bad = _make_xlsx_bytes(
        [
            ["Item Description", "Amount"],
            ["Hardware Units", 40000.00],
            ["Installation", 10000.00],
            ["GST", 9000.00],
            ["Grand Total", 64500.00],  # Should be 59000.00 -> +5500 discrepancy
        ]
    )
    meta_xlsx_bad = await scanner.inspect_and_verify_attachment_async(
        "invoice_mismatch.xlsx",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        xlsx_bad,
    )
    assert meta_xlsx_bad.arithmetic_verified is False
    assert "AMOUNT_MISMATCH_HOLD" in meta_xlsx_bad.extracted_summary
    assert meta_xlsx_bad.visual_crop_png_bytes is not None
    assert meta_xlsx_bad.visual_crop_png_bytes.startswith(b"\x89PNG\r\n\x1a\n")

    report = scanner.get_last_math_report(meta_xlsx_bad.sha256_hash)
    assert report is not None
    assert report.hold_status == StaffChaseStatus.AMOUNT_MISMATCH_HOLD
    assert report.computed_total == Decimal("59000.0")
    assert report.stated_total == Decimal("64500.0")
    assert report.discrepancy_amount == Decimal("5500.0")

    # 5. Scanned PNG image -> calls LLMGateway.generate_multimodal & crops table_bbox via Pillow
    scan_img = Image.new("RGB", (400, 300), color=(250, 250, 250))
    ImageDraw.Draw(scan_img).text((30, 40), "INV-77 Total 2500.00", fill=(0, 0, 0))
    scan_buf = io.BytesIO()
    scan_img.save(scan_buf, format="PNG")

    meta_scan = await scanner.inspect_and_verify_attachment_async(
        "scanned_invoice.png", "image/png", scan_buf.getvalue(), tenant_id="acme"
    )
    assert vision_stub.multimodal_calls == 1
    assert meta_scan.arithmetic_verified is False
    assert meta_scan.visual_crop_png_bytes is not None
    with Image.open(io.BytesIO(meta_scan.visual_crop_png_bytes)) as cropped_check:
        assert cropped_check.width > 10 and cropped_check.height > 10

    # 6. openpyxl =SUM(...) formula evaluation + real text-stream PDF + JSON + XML XXE guard
    xlsx_fml = _make_xlsx_bytes(
        [
            ["Particulars", "Amount"],
            ["Consulting Days", 25000.00],
            ["Travel Expense", 5000.00],
            ["Grand Total", "=SUM(B2:B3)"],
        ]
    )
    meta_fml = await scanner.inspect_and_verify_attachment_async(
        "formula_ok.xlsx",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        xlsx_fml,
    )
    assert meta_fml.arithmetic_verified is True

    # Build a minimal valid 1-page PDF containing an uncompressed text stream for pypdf
    def _build_text_pdf(lines: list[str]) -> bytes:
        ops = ["BT", "/F1 12 Tf", "40 720 Td"]
        for ln in lines:
            esc = ln.replace("(", "\\(").replace(")", "\\)")
            ops.append(f"({esc}) Tj")
            ops.append("0 -18 Td")
        ops.append("ET")
        stream_bytes = "\n".join(ops).encode("latin-1")

        objs = [
            b"1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj\n",
            b"2 0 obj << /Type /Pages /Kids [3 0 R] /Count 1 >> endobj\n",
            b"3 0 obj << /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >> endobj\n",
            b"4 0 obj << /Type /Font /Subtype /Type1 /BaseFont /Helvetica >> endobj\n",
            f"5 0 obj << /Length {len(stream_bytes)} >>\nstream\n".encode("latin-1")
            + stream_bytes
            + b"\nendstream\nendobj\n",
        ]
        header = b"%PDF-1.4\n"
        offsets: list[int] = []
        body = bytearray(header)
        for o in objs:
            offsets.append(len(body))
            body.extend(o)
        xref_start = len(body)
        xref_lines = [f"xref\n0 {len(objs) + 1}\n0000000000 65535 f \n"]
        for off in offsets:
            xref_lines.append(f"{off:010d} 00000 n \n")
        trailer = (
            "".join(xref_lines).encode("latin-1")
            + f"trailer << /Size {len(objs) + 1} /Root 1 0 R >>\nstartxref\n{xref_start}\n%%EOF\n".encode(
                "latin-1"
            )
        )
        body.extend(trailer)
        return bytes(body)

    pdf_ok_bytes = _build_text_pdf(
        [
            "Server License 1200.00",
            "Annual Maintenance 800.00",
            "GST 360.00",
            "Grand Total 2360.00",
        ]
    )
    meta_pdf_ok = await scanner.inspect_and_verify_attachment_async(
        "pdf_invoice_ok.pdf", "application/pdf", pdf_ok_bytes
    )
    assert meta_pdf_ok.arithmetic_verified is True
    assert meta_pdf_ok.table_row_count == 2
    assert meta_pdf_ok.visual_crop_png_bytes is None

    pdf_bad_bytes = _build_text_pdf(
        [
            "Server License 1200.00",
            "Annual Maintenance 800.00",
            "Grand Total 2999.00",
        ]
    )
    meta_pdf_bad = await scanner.inspect_and_verify_attachment_async(
        "pdf_invoice_bad.pdf", "application/pdf", pdf_bad_bytes
    )
    assert meta_pdf_bad.arithmetic_verified is False
    assert meta_pdf_bad.visual_crop_png_bytes is not None

    json_ok = json.dumps(
        {"line_items": [{"amount": "100.50"}, {"amount": "49.50"}], "tax": "27.00", "grand_total": "177.00"}
    ).encode("utf-8")
    meta_json = await scanner.inspect_and_verify_attachment_async(
        "inv.json", "application/json", json_ok
    )
    assert meta_json.arithmetic_verified is True

    with pytest.raises(ValueError, match="XXE"):
        await scanner.inspect_and_verify_attachment_async(
            "evil.xml",
            "application/xml",
            b'<?xml version="1.0"?><!DOCTYPE foo [<!ENTITY xxe SYSTEM "file:///etc/passwd">]><inv/>',
        )


# ============================================================================
# 5. Calendar, Org Directory Sync (CSV/GWS/SCIM/Holidays) & 256d Embeddings
# ============================================================================


@pytest.mark.asyncio
async def test_calendar_org_directory_sync_and_256d_embedding_adapter(
    tmp_path: Path,
) -> None:
    clock = ManualSteppingClock(datetime(2026, 11, 2, 4, 0, 0, tzinfo=timezone.utc))  # Mon 09:30 IST
    outbox = PlatformOutboxQueue(db_path=tmp_path / "cal_outbox.db")

    # 1. GoogleCalendarAdapter: busy state, next >=30m desktop slot & DPDP notice
    patched_descriptions: list[str] = []

    def _cal_mock(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/calendars/primary/events") and request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "id": "ev-1",
                            "summary": "Board Review",
                            "status": "confirmed",
                            "organizer": {"email": "chair@acme.in"},
                            "attendees": [{"email": "founder@acme.in", "responseStatus": "accepted"}],
                            "start": {"dateTime": "2026-11-02T03:50:00Z"},  # 09:20 IST
                            "end": {"dateTime": "2026-11-02T04:30:00Z"},    # 10:00 IST
                        },
                        {
                            "id": "ev-2",
                            "summary": "Client Pitch",
                            "status": "confirmed",
                            "start": {"dateTime": "2026-11-02T04:35:00Z"},  # 10:05 IST (5m gap < 30m!)
                            "end": {"dateTime": "2026-11-02T05:30:00Z"},    # 11:00 IST
                        },
                    ]
                },
            )
        if path.endswith("/calendars/primary/events/ev-1") and request.method == "GET":
            return httpx.Response(200, json={"id": "ev-1", "description": "Quarterly agenda"})
        if path.endswith("/calendars/primary/events/ev-1") and request.method == "PATCH":
            body = json.loads(request.content.decode("utf-8"))
            patched_descriptions.append(str(body.get("description", "")))
            return httpx.Response(200, json={"id": "ev-1"})
        if path.endswith("/calendars/primary/events") and request.method == "POST":
            return httpx.Response(503, json={"error": "Calendar backend busy"})
        return httpx.Response(404)

    cal_client = httpx.AsyncClient(transport=httpx.MockTransport(_cal_mock))
    try:
        cal = CalendarAdapter(http_client=cal_client, outbox=outbox, clock=clock)
        assert isinstance(cal, CalendarProviderPort)
        cal.register_user_oauth("acme", 1, "cal-tok-1")

        active, in_10m, cont_until = await cal.evaluate_busy_state("acme", 1, clock.now_utc())
        assert active is True
        assert cont_until == datetime(2026, 11, 2, 5, 30, 0, tzinfo=timezone.utc)

        free_slot = await cal.find_next_free_desktop_slot(
            "acme", 1, clock.now_utc(), duration_minutes=30
        )
        assert free_slot == datetime(2026, 11, 2, 5, 30, 0, tzinfo=timezone.utc)

        assert (
            format_two_party_notice("Agenda", DpdpConsentMode.ALL_PARTY_CONSENT) == "Agenda"
        )
        injected = await cal.inject_two_party_notice_if_enabled(
            "acme",
            1,
            "ev-1",
            dpdp_mode=DpdpConsentMode.TWO_PARTY_EXPLICIT_NOTICE,
        )
        assert injected is True
        assert "Note: AI meeting summary & commitment capture active" in patched_descriptions[0]

        hold_ref = await cal.create_tentative_hold_slot(
            "acme",
            1,
            free_slot,
            free_slot + timedelta(minutes=30),
            "Deep Synthesis Review",
        )
        assert hold_ref.startswith("OUTBOX:")
    finally:
        await cal_client.aclose()

    # 2. OrgDirectoryImportAdapter: CSV + Google Workspace + SCIM + Holiday CSV into Plane B1
    b1_engine = create_engine(
        f"sqlite:///{(tmp_path / 'plane_b1_sync.db').as_posix()}", future=True
    )
    ensure_tenant_shared_schema(b1_engine)
    b1_sm = sessionmaker(bind=b1_engine, expire_on_commit=False)

    @contextmanager
    def _b1_session_factory(_tid: str) -> Generator[Session, None, None]:
        sess = b1_sm()
        try:
            yield sess
            sess.commit()
        except BaseException:
            sess.rollback()
            raise
        finally:
            sess.close()

    def _gws_mock(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "users": [
                    {
                        "primaryEmail": "gws.lead@acme.in",
                        "name": {"fullName": "Neha Verma"},
                        "organizations": [{"title": "Engineering Lead", "department": "Engineering"}],
                        "phones": [{"value": "9811223344"}],
                        "relations": [{"type": "manager", "value": "cto@acme.in"}],
                    }
                ]
            },
        )

    gws_client = httpx.AsyncClient(transport=httpx.MockTransport(_gws_mock))
    try:
        dir_sync = OrgDirectoryImportAdapter(
            session_factory=_b1_session_factory,
            http_client=gws_client,
            clock=clock,
        )
        csv_text = (
            "email,full_name,role_title,department,phone,reports_to_email,authority_cap_inr,can_sign_external\n"
            "cto@acme.in,Vikram Rao,CTO,Executive,09820556677,cto@acme.in,5000000,true\n"
            "bad-email,Nobody,Staff,Ops,,,,false\n"
        )
        rep_csv = await dir_sync.import_org_csv("acme", csv_text)
        assert rep_csv.upserted_members == 1
        assert rep_csv.skipped_rows == 1

        rep_gws = await dir_sync.sync_google_workspace_directory("acme", "gws-admin-tok")
        assert rep_gws.upserted_members == 1

        rep_scim = await dir_sync.sync_scim_users(
            "acme",
            {
                "Resources": [
                    {
                        "id": "scim-1",
                        "active": True,
                        "userName": "legal@acme.in",
                        "displayName": "Kavita Iyer",
                        "title": "General Counsel",
                        "phoneNumbers": [{"value": "+91 9833445566"}],
                        "urn:ietf:params:scim:schemas:extension:enterprise:2.0:User": {
                            "department": "Legal",
                            "manager": {"email": "cto@acme.in"},
                        },
                    },
                    {"id": "scim-inactive", "active": False, "userName": "ex@acme.in"},
                ]
            },
        )
        assert rep_scim.upserted_members == 1
        assert rep_scim.skipped_rows == 1

        hol_csv = (
            "cal_date,region_code,occasion_name,is_company_holiday,enable_festival_wish\n"
            "2026-11-08,MH,Diwali,true,true\n"
        )
        rep_hol = await dir_sync.import_holiday_calendar_csv("acme", hol_csv)
        assert rep_hol.upserted_holidays == 1

        with _b1_session_factory("acme") as check_s:
            cto_row = check_s.execute(
                select(TenantOrgDirectoryModel).where(
                    TenantOrgDirectoryModel.email_norm == "cto@acme.in"
                )
            ).scalar_one()
            assert cto_row.phone_e164 == "+919820556677"
            assert cto_row.reports_to_email is None  # Self-cycle cleared!
            assert cto_row.can_sign_external is True

            hol_row = check_s.execute(
                select(TenantCalendarModel).where(
                    TenantCalendarModel.cal_date == date(2026, 11, 8)
                )
            ).scalar_one()
            assert hol_row.occasion_name == "Diwali"
    finally:
        await gws_client.aclose()
        b1_engine.dispose()

    # 3. EmbeddingAdapter: REST path + Circuit Breaker + 0-SDK 256d L2 feature-hash fallback
    emb_cost = LLMCostTracker(jsonl_log_path=tmp_path / "emb_cost.jsonl")
    emb_fail_mode: bool = False
    rest_calls: int = 0

    def _emb_mock(req: httpx.Request) -> httpx.Response:
        nonlocal rest_calls
        rest_calls += 1
        if emb_fail_mode:
            return httpx.Response(500, json={"error": "upstream outage"})
        body = json.loads(req.content.decode("utf-8"))
        reqs = body.get("requests", [])
        return httpx.Response(
            200,
            json={
                "embeddings": [
                    {"values": [float((i + idx + 1) % 7) for i in range(EMBEDDING_DIM_256)]}
                    for idx, _ in enumerate(reqs)
                ]
            },
        )

    emb_client = httpx.AsyncClient(transport=httpx.MockTransport(_emb_mock))
    try:
        emb_bridge = MediaAndEmbeddingBridge(
            http_client=emb_client,
            cost_tracker=emb_cost,
            provider="gemini",
            api_key="emb-key-1",
        )
        emb_adapter = EmbeddingAdapter(
            emb_bridge,
            tenant_id="acme",
            batch_size=2,
            failure_threshold=2,
            recovery_timeout_seconds=30.0,
            clock=clock,
        )
        assert isinstance(emb_adapter, EmbeddingPort)

        vecs_rest = await emb_adapter.embed_texts(
            ["Invoice #901 GST revision", "Board deck approval", "Warehouse dispatch"]
        )
        assert rest_calls == 2  # Batched 2 + 1
        assert len(vecs_rest) == 3
        for v in vecs_rest:
            assert len(v) == 256
            assert abs(float(np.linalg.norm(np.asarray(v, dtype=np.float32))) - 1.0) < 1e-5

        # Trip circuit breaker -> falls back deterministically to 256d L2 feature-hash
        emb_fail_mode = True
        fb1 = await emb_adapter.embed_texts(["Invoice #901 GST revision"])
        fb2 = await emb_adapter.embed_texts(["Invoice #901 GST revision"])
        assert emb_adapter.check_circuit_open() is True
        assert fb1 == fb2
        assert len(fb1[0]) == 256
        assert abs(float(np.linalg.norm(np.asarray(fb1[0], dtype=np.float32))) - 1.0) < 1e-5

        # While circuit is open, zero extra HTTP calls are made
        calls_while_open = rest_calls
        _ = await emb_adapter.embed_texts(["Offline query while open"])
        assert rest_calls == calls_while_open

        # Advance deterministic clock past recovery_timeout -> circuit closes on healthy upstream
        emb_fail_mode = False
        clock.advance(31.0)
        assert emb_adapter.check_circuit_open() is False
        _ = await emb_adapter.embed_texts(["Recovered REST embedding"])
        assert rest_calls == calls_while_open + 1

        # Verify local feature-hash semantic similarity > unrelated text
        v_a = deterministic_feature_hash_256d("revised invoice gst amount ₹49,000")
        v_b = deterministic_feature_hash_256d("invoice gst amount revised ₹49,000")
        v_c = deterministic_feature_hash_256d("annual summer picnic menu vegetarian")
        assert float(np.dot(v_a, v_b)) > float(np.dot(v_a, v_c))
    finally:
        await emb_client.aclose()


# ============================================================================
# 6. Package-Wide AST Gate: 6-Level Import DAG, Zero Vendor SDKs & Clock Law
# ============================================================================


def test_pass3a_ast_import_dag_zero_vendor_sdks_and_zero_datetime_now() -> None:
    layer_levels: dict[str, int] = {
        "contracts": 0,
        "platform_ext": 1,
        "storage": 2,
        "normalizers": 2,
        "domain": 2,
        "cognition": 3,
        "drafting": 3,
        "adapters": 4,
        "orchestrator": 5,
        "surfaces": 5,
    }
    forbidden_vendor_sdks = {
        "google",
        "google.genai",
        "google.generativeai",
        "anthropic",
        "openai",
        "ollama",
    }
    clock_file = (PACKAGE_ROOT / "contracts" / "clock.py").resolve()

    py_files = sorted(PACKAGE_ROOT.rglob("*.py"))
    adapter_files = sorted((PACKAGE_ROOT / "adapters").rglob("*.py"))
    platform_ext_files = sorted((PACKAGE_ROOT / "platform_ext").rglob("*.py"))
    assert len(adapter_files) >= 9
    assert len(platform_ext_files) >= 7

    for py_file in py_files:
        resolved = py_file.resolve()
        rel_parts = resolved.relative_to(PACKAGE_ROOT.resolve()).parts
        subpkg = rel_parts[0] if len(rel_parts) > 1 else ""
        src_level = layer_levels.get(subpkg)

        tree = ast.parse(resolved.read_text(encoding="utf-8"), filename=str(resolved))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                if node.func.attr in {"now", "utcnow"} and resolved != clock_file:
                    raise AssertionError(
                        f"Forbidden .{node.func.attr}() call in {resolved}:{node.lineno}"
                    )

            imported_modules: list[str] = []
            if isinstance(node, ast.Import):
                imported_modules.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                imported_modules.append(node.module)

            for mod in imported_modules:
                top_mod = mod.split(".")[0]
                assert top_mod not in forbidden_vendor_sdks and mod not in forbidden_vendor_sdks, (
                    f"Forbidden vendor SDK import '{mod}' in {resolved}"
                )

                if subpkg == "contracts":
                    assert not mod.startswith("core_platform"), (
                        f"Level 0 contracts must not import core_platform ({mod} in {resolved})"
                    )
                if subpkg == "platform_ext":
                    assert not mod.startswith("mail_organizer_v1.storage"), (
                        f"Level 1 platform_ext must not import storage ({mod} in {resolved})"
                    )
                    assert not mod.startswith("mail_organizer_v1.adapters"), (
                        f"Level 1 platform_ext must not import adapters ({mod} in {resolved})"
                    )
                if subpkg == "adapters":
                    for higher in ("orchestrator", "surfaces", "plugin"):
                        assert not mod.startswith(f"mail_organizer_v1.{higher}"), (
                            f"Level 4 adapters must not import {higher} ({mod} in {resolved})"
                        )

                if src_level is not None and mod.startswith("mail_organizer_v1."):
                    parts = mod.split(".")
                    if len(parts) >= 2 and parts[1] in layer_levels:
                        target_pkg = parts[1]
                        target_level = layer_levels[target_pkg]
                        if target_pkg != subpkg:
                            assert target_level < src_level, (
                                f"DAG violation in {resolved}: {subpkg} (L{src_level}) "
                                f"cannot import {target_pkg} (L{target_level})"
                            )
