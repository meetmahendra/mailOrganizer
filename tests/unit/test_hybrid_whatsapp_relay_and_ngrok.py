# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Regression tests for Hybrid Real-Phone Owner WhatsApp + Cloudflare Relay + `ngrok` + SOS `:8090`."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest

from core_platform.app.outbox.queue import PlatformOutboxQueue

from mail_organizer_v1.adapters.whatsapp_adapter import WhatsAppAdapter
from mail_organizer_v1.config import MailOrganizerSettings
from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    BallInCourt,
    ChannelKind,
    DekScope,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EventDirection,
    ExternalProviderKey,
    OAuthHealthStatus,
    PrivacyMode,
    RecipientAction,
    RelationshipTier,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import StagedDraftDto
from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
from mail_organizer_v1.plugin import MailOrganizerApplication
from mail_organizer_v1.storage.repositories import (
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
    canonicalize_handle,
)


PRIYA_SIM_EMAIL = "priya.kulkarni@meridianadvisory.in"
PRIYA_SIM_PHONE = "+919822066001"
PRIYA_REAL_PHONE = "+919811122233"
PRAVIN_SIM_STAFF_PHONE = "+919822066002"
NGROK_PUBLIC_URL = "https://priya-meridian.ngrok-free.app"


async def _seed_priya_vault_with_action_thread(
    app: MailOrganizerApplication,
    *,
    tenant_id: str,
    user_id: int,
    thread_id: str = "thr_finbridge_402",
    subject: str = "FinBridge GenAI SOW Commercial Sign-off",
    draft_body: str = "Confirmed USD 51,000 fee schedule and Friday kickoff.",
    promised_attachment_without_file: bool = False,
    sla_due_utc: datetime | None = None,
) -> str:
    """Seed Priya's sovereign vault with simulated profile, client contact, thread, and staged draft."""
    c = app.container
    c.ensure_user_vault(tenant_id, user_id)
    keys = c.resolve_or_provision_keys(tenant_id, user_id)

    body = (
        "Please find attached the signed commercial schedule."
        if promised_attachment_without_file
        else draft_body
    )
    draft_id = f"dft_{thread_id}"

    async with c.vault_pool.acquire_user_session(tenant_id, user_id, write=True) as handle:
        sess = handle.session
        prof_repo = VaultProfileAndConsentRepo(sess, c.cipher, keys, clock=c.clock)
        prof_repo.upsert_user_profile(
            current_title="Managing Partner & Founder",
            self_aliases=(PRIYA_SIM_EMAIL, PRIYA_SIM_PHONE),
            owned_domains=("meridianadvisory.in",),
            initial_history_id="1000",
            last_history_id="1005",
            bootstrap_completed_utc=c.clock.now_utc(),
            user_id=user_id,
        )
        prof_repo.upsert_user_connector_account(
            provider_key=ExternalProviderKey.GOOGLE_DRIVE,
            account_label=PRIYA_SIM_EMAIL,
            oauth_tokens={"access_token": "sos-sandbox-token"},
            granted_scopes=("gmail.modify",),
            status=OAuthHealthStatus.LINKED,
        )
        contact_repo = ContactAndIdentityRepo(sess, c.cipher, keys, clock=c.clock)
        contact_rec = contact_repo.upsert_contact(
            handle="vikram@finbridgebank.com",
            display_name="Vikram Rao (FinBridge)",
            relationship_tier=RelationshipTier.VIP,
        )
        assert contact_rec is not None
        thr_repo = ThreadAndEventRepo(sess, c.cipher, keys, clock=c.clock)
        thr_repo.upsert_thread(
            thread_id=thread_id,
            external_thread_id=f"18f9a00{thread_id[-4:]}",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.READY_TO_SEND,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.HIGH,
            ball_in_court=BallInCourt.USER,
            subject=subject,
            card_summary="Client requested confirmation of revised USD 51,000 SOW.",
            sla_due_utc=sla_due_utc,
            overlay_meta={
                "sender_handle": "vikram@finbridgebank.com",
                "sender_display_name": "Vikram Rao (FinBridge)",
            },
        )
        thr_repo.append_event(
            thread_id=thread_id,
            external_msg_id=f"msg_{thread_id}_1",
            root_claim_hash=f"hash_{thread_id}",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=c.clock.now_utc() - timedelta(minutes=20),
            raw_body="Can you confirm the revised SOW fee schedule today?",
            normalized_text="Can you confirm the revised SOW fee schedule today?",
            sender_contact_id=contact_rec.contact_id,
        )
        draft_repo = DraftAndChaseRepo(sess, c.cipher, keys, clock=c.clock)
        staged = draft_repo.stage_or_bump_draft(
            StagedDraftDto(
                draft_id=draft_id,
                thread_id=thread_id,
                draft_version=1,
                status=DraftStatus.STAGED,
                dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
                draft_mode=DraftMode.FULL_PROSE_DRAFT,
                to_handles=("vikram@finbridgebank.com",),
                cc_handles=(),
                subject=f"Re: {subject}",
                body_text=body,
                voice_gist_pills=(),
                track_changes_html_tokens=(),
                readback_chips=(),
                attached_vault_ids=(),
                mixed_domain_warning=False,
                unshared_cloud_link_warning=False,
                unshared_drive_urls=(),
                send_after_utc=None,
            )
        )
        return staged.draft_id


@pytest.mark.asyncio
async def test_cloudflare_relay_owner_command_buttons_and_ngrok_webview(
    tmp_path: Path,
) -> None:
    """Owner messaging Meta temp number via Cloudflare Relay gets Priya's ngrok ResQ link & 1-tap approve/undo."""
    clock = ManualSteppingClock(datetime(2026, 12, 8, 9, 0, tzinfo=timezone.utc))
    tenant_id = "meridian_global_advisory"
    user_id = 4
    settings = MailOrganizerSettings(
        default_tenant_id=tenant_id,
        default_privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
        vaults_root_dir=tmp_path / "vaults",
        gmail_base_url="http://127.0.0.1:8090/gmail/v1/users/me",
        owner_whatsapp_phone_override=PRIYA_REAL_PHONE,
        enable_background_daemons=False,
    )
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox.db")
    gmail_mock = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda req: httpx.Response(
                200, json={"messages": [], "history": [], "historyId": "1005"}
            )
        )
    )
    container_1 = MailOrganizerContainer(
        settings=settings,
        clock=clock,
        http_client=gmail_mock,
        outbox=outbox,
    )
    app = MailOrganizerApplication(
        container=container_1, settings=settings, clock=clock, outbox=outbox
    )
    draft_id = await _seed_priya_vault_with_action_thread(
        app, tenant_id=tenant_id, user_id=user_id
    )

    bridge = app.get_whatsapp_handler()
    assert app.has_active_session(PRIYA_REAL_PHONE) is True
    assert "mo2_btn" in app.keywords

    # 1. Owner sends "Hi" from physical phone -> Cloudflare Relay -> Option-A 1-tap cta_url In-App WebView card
    reply = await bridge.dispatch(
        {"id": "wamid.real.001", "from": PRIYA_REAL_PHONE, "text": {"body": "Hi"}},
        {
            "sender_phone": PRIYA_REAL_PHONE,
            "tenant_id": tenant_id,
            "user_id": user_id,
            "base_url": NGROK_PUBLIC_URL,
        },
    )
    assert isinstance(reply, dict)
    assert reply["outcome"] == "DIGEST_SINGLE_CTA_WEBVIEW"
    assert reply["cta_url_webview"] is True
    assert f"{NGROK_PUBLIC_URL}/mail/triage/" not in reply["reply_message"]
    assert len(reply["interactive_buttons"]) == 1
    assert reply["interactive_buttons"][0]["type"] == "cta_url"
    assert reply["interactive_buttons"][0]["title"] == "Review & Send"
    assert reply["interactive_buttons"][0]["url"].startswith(f"{NGROK_PUBLIC_URL}/mail/triage/r_")

    # Verify 0 external WA_INBOUND jobs were queued and real phone was anchored into Priya's self_aliases
    claimed = await app.container.inbound_queue.claim_next_batch(
        tenant_id, user_id, 10, clock.now_utc()
    )
    assert claimed == []

    entry = app.container.vault_pool.get_active_entry(tenant_id, user_id)
    assert entry is not None and entry.unlocked_keys is not None
    with entry.session_factory() as sess:
        prof = VaultProfileAndConsentRepo(
            sess, app.container.cipher, entry.unlocked_keys, clock=clock
        ).get_user_profile(user_id)
        assert prof is not None
        alias_set = {canonicalize_handle(a) for a in prof.self_aliases}
        assert canonicalize_handle(PRIYA_SIM_EMAIL) in alias_set
        assert canonicalize_handle(PRIYA_SIM_PHONE) in alias_set
        assert canonicalize_handle(PRIYA_REAL_PHONE) in alias_set

    # 2. Tapping the ngrok ResQ link on the real mobile browser loads mobile_card.html (HTTP 200)
    parsed_resq = urlparse(reply["resq_url"])
    assert parsed_resq.scheme == "https"
    assert parsed_resq.netloc == "priya-meridian.ngrok-free.app"

    host = FastAPI()
    host.include_router(app.get_ui_router())
    with TestClient(host) as client:
        webview_resp = client.get(parsed_resq.path)
        assert webview_resp.status_code == 200
        assert "FinBridge GenAI SOW Commercial Sign-off" in webview_resp.text

    # 3. Legacy/webhook [Approve] button tap directly in WhatsApp still works -> UNDO_HOLD and offers [Undo Send]
    approve_btn_id = f"mo2_btn:approve:thr_finbridge_402:{draft_id}:v1"
    tap_approve = await bridge.dispatch(
        {"id": "wamid.real.002", "from": PRIYA_REAL_PHONE},
        {
            "sender_phone": PRIYA_REAL_PHONE,
            "tenant_id": tenant_id,
            "user_id": user_id,
            "interactive_reply_id": approve_btn_id,
            "base_url": NGROK_PUBLIC_URL,
        },
    )
    assert isinstance(tap_approve, dict)
    assert tap_approve["outcome"] == "APPROVED_UNDO_HOLD"
    undo_btn_id = tap_approve["interactive_buttons"][0]["id"]
    assert undo_btn_id.startswith(f"mo2_btn:undo:thr_finbridge_402:{draft_id}:v")

    # 4. Owner taps [Undo Send] within 30s -> reverts draft back to STAGED
    clock.advance(10.0)
    tap_undo = await bridge.dispatch(
        {"id": "wamid.real.003", "from": PRIYA_REAL_PHONE},
        {
            "sender_phone": PRIYA_REAL_PHONE,
            "tenant_id": tenant_id,
            "user_id": user_id,
            "interactive_reply_id": undo_btn_id,
            "base_url": NGROK_PUBLIC_URL,
        },
    )
    assert isinstance(tap_undo, dict)
    assert tap_undo["outcome"] == "UNDO_SUCCEEDED"

    # 5. Safety-hold draft (missing promised attachment) gracefully redirects to ngrok ResQ card (no HTTP 500)
    held_draft_id = await _seed_priya_vault_with_action_thread(
        app,
        tenant_id=tenant_id,
        user_id=user_id,
        thread_id="thr_held_att",
        subject="Signed Schedule Attachment Hold",
        promised_attachment_without_file=True,
    )
    held_tap = await bridge.dispatch(
        {"id": "wamid.real.004", "from": PRIYA_REAL_PHONE},
        {
            "sender_phone": PRIYA_REAL_PHONE,
            "tenant_id": tenant_id,
            "user_id": user_id,
            "interactive_reply_id": f"mo2_btn:approve:thr_held_att:{held_draft_id}:v1",
            "base_url": NGROK_PUBLIC_URL,
        },
    )
    assert isinstance(held_tap, dict)
    assert held_tap["outcome"].startswith("REDIRECTED_TO_RESQ_LINK")
    assert held_tap["interactive_buttons"][0]["type"] == "cta_url"
    assert held_tap["interactive_buttons"][0]["url"].startswith(f"{NGROK_PUBLIC_URL}/mail/triage/r_")
    await gmail_mock.aclose()


@pytest.mark.asyncio
async def test_split_transport_routes_owner_to_meta_and_staff_to_sos_sandbox(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Owner real phone dispatches via Meta Graph API while simulated staff Pravin stays on SOS `:8090`."""
    clock = ManualSteppingClock(datetime(2026, 12, 8, 10, 0, tzinfo=timezone.utc))
    sandbox_calls: list[dict[str, Any]] = []
    meta_calls: list[dict[str, Any]] = []

    def _sandbox_handler(request: httpx.Request) -> httpx.Response:
        import json as _json

        url_str = str(request.url)
        if "/v21.0/" in url_str and request.method == "POST":
            sandbox_calls.append(
                {"url": url_str, "body": _json.loads(request.content.decode("utf-8"))}
            )
            return httpx.Response(200, json={"messages": [{"id": "wamid.sos.staff.01"}]})
        if url_str.endswith(("/webhooks/deliveries", "/webhooks/calls", "/webhooks/meetings")):
            return httpx.Response(200, json=[])
        return httpx.Response(
            200, json={"messages": [], "history": [], "historyId": "1005"}
        )

    async def _fake_meta_send_message(
        to_phone: str,
        text: str,
        tenant_id: str | None = None,
        access_token: str | None = None,
        phone_number_id: str | None = None,
    ) -> str:
        meta_calls.append(
            {
                "kind": "text",
                "to_phone": to_phone,
                "text": text,
                "tenant_id": tenant_id,
                "access_token": access_token,
                "phone_number_id": phone_number_id,
            }
        )
        return "wamid.meta.real.01"

    async def _fake_meta_send_buttons(
        to_phone: str,
        body_text: str,
        buttons: list[dict[str, str]],
        **kwargs: Any,
    ) -> str:
        meta_calls.append(
            {
                "kind": "buttons",
                "to_phone": to_phone,
                "body_text": body_text,
                "buttons": buttons,
                "access_token": kwargs.get("access_token"),
                "phone_number_id": kwargs.get("phone_number_id"),
            }
        )
        return "wamid.meta.real.btn.01"

    monkeypatch.setattr(
        "mail_organizer_v1.adapters.whatsapp_adapter.send_whatsapp_message",
        _fake_meta_send_message,
    )
    monkeypatch.setattr(
        "mail_organizer_v1.adapters.whatsapp_adapter.send_whatsapp_interactive_buttons",
        _fake_meta_send_buttons,
    )
    monkeypatch.setattr(
        "mail_organizer_v1.plugin.resolve_whatsapp_credentials",
        lambda tenant_id=None, access_token=None, phone_number_id=None: (
            "EAAG_LIVE_TEMP_TOKEN",
            "998877665544",
        ),
    )
    monkeypatch.setattr(
        "mail_organizer_v1.surfaces.whatsapp_surface.WhatsAppSurfaceService.resolve_effective_base_url",
        lambda self, base_url_override=None: NGROK_PUBLIC_URL,
    )

    tenant_id = "meridian_global_advisory"
    user_id = 4
    settings = MailOrganizerSettings(
        default_tenant_id=tenant_id,
        vaults_root_dir=tmp_path / "vaults",
        gmail_base_url="http://127.0.0.1:8090/gmail/v1/users/me",
        owner_whatsapp_phone_override=PRIYA_REAL_PHONE,
        enable_background_daemons=False,
    )
    mock_http = httpx.AsyncClient(transport=httpx.MockTransport(_sandbox_handler))
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox.db")
    container = MailOrganizerContainer(
        settings=settings,
        clock=clock,
        http_client=mock_http,
        outbox=outbox,
    )
    app = MailOrganizerApplication(container=container, settings=settings, clock=clock, outbox=outbox)
    try:
        await _seed_priya_vault_with_action_thread(app, tenant_id=tenant_id, user_id=user_id)
        await app.whatsapp_surface.record_owner_wa_activity(
            tenant_id=tenant_id,
            user_id=user_id,
            owner_phone_e164=PRIYA_REAL_PHONE,
        )

        # A. Simulated O1 staff chase to Pravin (+919822066002) MUST stay on SOS :8090 sandbox
        staff_wamid = await container.whatsapp_adapter.send_session_or_template_msg(
            tenant_id=tenant_id,
            user_id=user_id,
            recipient_phone_e164=PRAVIN_SIM_STAFF_PHONE,
            body_text="[Ref: ENG-101] Confirm consultant availability for Friday kickoff?",
            last_inbound_utc=clock.now_utc(),
            now_utc=clock.now_utc(),
        )
        assert staff_wamid == "wamid.sos.staff.01"
        assert len(sandbox_calls) == 1
        assert sandbox_calls[0]["body"]["to"] == PRAVIN_SIM_STAFF_PHONE
        assert len(meta_calls) == 0

        # B. Proactive PollerDaemon digest push to Priya's real phone MUST go to Meta API as 1-tap cta_url (0 sandbox leaks)
        poll_res = await container.poller_daemon.poll_user_once(tenant_id, user_id)
        assert poll_res["owner_digest_pushes"] == 1
        assert len(sandbox_calls) == 1  # Still 1: owner notification did NOT hit SOS :8090
        assert len(meta_calls) == 1
        assert meta_calls[0]["to_phone"] == PRIYA_REAL_PHONE
        assert meta_calls[0]["access_token"] is None  # Cleared "sandbox-token" so live WABA creds resolve
        assert meta_calls[0]["buttons"][0]["type"] == "cta_url"
        assert f"{NGROK_PUBLIC_URL}/mail/triage/" in meta_calls[0]["buttons"][0]["url"]

        # C. Immediate second PollerDaemon pass is deduplicated by watermark (0 spam pushes)
        poll_res_2 = await container.poller_daemon.poll_user_once(tenant_id, user_id)
        assert poll_res_2["owner_digest_pushes"] == 0
        assert len(meta_calls) == 1

        # D. Marathon-meeting SLA <= 45m sends strictly zero-PII IMMEDIATE_MASKED_PREEMPT cta_url card
        await _seed_priya_vault_with_action_thread(
            app,
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id="thr_secret_sla",
            subject="Confidential USD 95000 Acquisition Bid",
            sla_due_utc=clock.now_utc() + timedelta(minutes=30),
        )
        masked_res = await app.whatsapp_surface.dispatch_paced_owner_digest_if_due(
            tenant_id=tenant_id,
            user_id=user_id,
            owner_phone_e164=PRIYA_REAL_PHONE,
            in_active_meeting=True,
            continuous_busy_until_utc=clock.now_utc() + timedelta(minutes=60),
        )
        assert masked_res["dispatched"] == 1
        assert masked_res["disposition"] == "IMMEDIATE_MASKED_PREEMPT"
        assert len(meta_calls) == 2
        masked_sent_text = meta_calls[1]["body_text"]
        assert "95000" not in masked_sent_text
        assert "Acquisition" not in masked_sent_text
        assert "Vikram" not in masked_sent_text
        assert meta_calls[1]["buttons"][0]["type"] == "cta_url"
        assert f"{NGROK_PUBLIC_URL}/mail/triage/" in meta_calls[1]["buttons"][0]["url"]

        # E. Outbox retry target "whatsapp_v21" transmits cleanly via OutboxTransmitterDispatcher
        ok, tx_id = await container.outbox_dispatcher.transmit(
            "whatsapp_v21",
            {
                "operation": "send_session_text",
                "tenant_id": tenant_id,
                "user_id": user_id,
                "recipient_e164": PRIYA_REAL_PHONE,
                "text": "Retried owner notification over Meta v21",
            },
        )
        assert ok is True
        assert tx_id == "wamid.meta.real.01"
    finally:
        await mock_http.aclose()
