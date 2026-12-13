# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Offline verification suite for `v2.0.9` uncapped whole-thread hydration, 3-layer digest & in-deck Relook."""

from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest

from core_platform.app.auth.jwt_utils import create_jwt_token
from core_platform.app.outbox.queue import PlatformOutboxQueue
from mail_organizer_v1.adapters.gmail_adapter import GmailAdapter
from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    DekScope,
    EventDirection,
    OwnerActionKind,
    RecipientAction,
    RelationshipTier,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import RawIngressEnvelope
from mail_organizer_v1.domain.triage_decision_policy import (
    build_progressive_conversation_milestones,
    build_progressive_series_milestones,
    extract_alert_timeline_steps,
    extract_bounced_recipient_handles,
    is_delivery_bounce_notice,
)
from mail_organizer_v1.plugin import MailOrganizerApplication, MailOrganizerContainer
from mail_organizer_v1.storage.repositories import (
    OwnerActionEventRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
)
from mail_organizer_v1.surfaces import (
    ADMIN_APP_PREFIX,
    create_desktop_and_admin_router,
    create_mobile_card_router,
)

FIXED_NOW = datetime(2026, 12, 13, 10, 0, 0, tzinfo=timezone.utc)


def _b64u(text: str) -> str:
    return base64.urlsafe_b64encode(text.encode("utf-8")).decode("ascii").rstrip("=")


def _auth_headers(*, principal_id: str = "user_4", tenant_id: str = "tenant_v209") -> dict[str, str]:
    tok = create_jwt_token(
        principal_id=principal_id,
        roles=["inbox_user"],
        permitted_apps=["mail_organizer"],
        tenant_id=tenant_id,
    )
    return {"Authorization": f"Bearer {tok}"}


def test_v209_dsn_bounce_detection_and_progressive_3layer_milestones() -> None:
    """Verify DSN bounce extraction, ×N identical reminder collapsing, and 24-turn conversation digest."""
    dsn_body = (
        "Address not found\nYour message wasn't delivered to bhagyesh.bhande@nobroker.in "
        "because the address couldn't be found. 550 5.1.1"
    )
    assert is_delivery_bounce_notice("mailer-daemon@googlemail.com", "Delivery Status Notification (Failure)", dsn_body)
    assert not is_delivery_bounce_notice("harshitha.n1@nobroker.in", "Re: Welcome to NoBroker", "Thanks for reaching out")
    assert extract_bounced_recipient_handles(dsn_body) == ("bhagyesh.bhande@nobroker.in",)

    # Lifecycle order: Action required -> In progress -> Complete
    steps = extract_alert_timeline_steps(
        [
            "Your account verification is complete",
            "Your account verification is in progress",
            "[Action required] More information is needed to verify your account",
        ]
    )
    assert steps == ("Action required", "In progress", "Complete")

    # 11 Google verification emails -> 4 distinct Layer-2 milestones (×7 identical reminders collapsed)
    raw_series: list[dict[str, Any]] = [
        {
            "thread_id": "t_complete",
            "subject": "Your account verification is complete",
            "sender_label": "Google",
            "occurred_short": "Dec 11",
            "state_label": "Complete",
            "raw_body": "Your Google account verification is now complete and no further action is required.",
            "source_url": "https://mail.google.com/mail/u/0/#all/1",
        },
        {
            "thread_id": "t_prog",
            "subject": "Your account verification is in progress",
            "sender_label": "Google",
            "occurred_short": "Dec 10",
            "state_label": "Folded",
            "raw_body": "We received your verification documents; review takes 2-3 business days.",
            "source_url": "https://mail.google.com/mail/u/0/#all/2",
        },
        {
            "thread_id": "t_more",
            "subject": "[Action required] More information is needed to verify your account",
            "sender_label": "Google",
            "occurred_short": "Dec 10",
            "state_label": "Folded",
            "raw_body": "More information is needed to verify your account.",
            "source_url": "https://mail.google.com/mail/u/0/#all/3",
        },
    ]
    for i in range(7):
        raw_series.append(
            {
                "thread_id": f"t_rem_{i}",
                "subject": "[Action required] Help Google verify your account by Jan 01, 2027",
                "sender_label": "Google",
                "occurred_short": f"Nov {28 - i:02d}",
                "state_label": "Folded",
                "raw_body": "Help Google verify your account by Jan 01, 2027.",
                "source_url": f"https://mail.google.com/mail/u/0/#all/r{i}",
            }
        )
    ms_series = build_progressive_series_milestones(raw_series, active_thread_id="t_complete")
    assert len(ms_series) == 4
    assert ms_series[0].is_current is True
    assert ms_series[-1].repeat_count == 7
    assert len(ms_series[-1].collapsed_items) == 7
    assert "Nov 22 – Nov 28" in ms_series[-1].date_label

    # 24-message multi-turn thread with 2 DSN bounces -> bounces collapsed onto outbound turn & middle turns collapsed
    conv_evs: list[dict[str, Any]] = []
    t0 = FIXED_NOW - timedelta(days=180)
    for turn_i in range(10):
        conv_evs.append(
            {
                "event_id": f"in_{turn_i}",
                "direction": "INBOUND",
                "sender_label": "Harshitha N",
                "sender_handle": "harshitha.n1@nobroker.in",
                "subject": "Re: Welcome to NoBroker",
                "body_text": f"Inbound turn {turn_i} following up on developer invoice.",
                "occurred_at_utc": t0 + timedelta(days=turn_i * 10),
                "occurred_short": f"May {turn_i + 1:02d}",
            }
        )
        conv_evs.append(
            {
                "event_id": f"out_{turn_i}",
                "direction": "OUTBOUND",
                "is_owner": True,
                "sender_label": "You",
                "sender_handle": "owner@acme.example",
                "subject": "Re: Welcome to NoBroker",
                "body_text": f"Outbound turn {turn_i} adding developer contacts.",
                "occurred_at_utc": t0 + timedelta(days=turn_i * 10 + 2),
                "occurred_short": f"May {turn_i + 2:02d}",
            }
        )
    # Append 2 DSN bounces after latest outbound turn, then Harshitha's Sep 25 reply
    conv_evs.append(
        {
            "event_id": "dsn_1",
            "direction": "INBOUND",
            "sender_label": "Mail Delivery Subsystem",
            "sender_handle": "mailer-daemon@googlemail.com",
            "subject": "Delivery Status Notification (Failure)",
            "body_text": dsn_body,
            "occurred_at_utc": FIXED_NOW - timedelta(days=80),
            "occurred_short": "Sep 23",
        }
    )
    conv_evs.append(
        {
            "event_id": "dsn_2",
            "direction": "INBOUND",
            "sender_label": "Mail Delivery Subsystem",
            "sender_handle": "mailer-daemon@googlemail.com",
            "subject": "Delivery Status Notification (Failure)",
            "body_text": "Your message wasn't delivered to dead.alias@example.com. 550 5.1.1",
            "occurred_at_utc": FIXED_NOW - timedelta(days=80),
            "occurred_short": "Sep 23",
        }
    )
    conv_evs.append(
        {
            "event_id": "in_final",
            "direction": "INBOUND",
            "sender_label": "Harshitha N",
            "sender_handle": "harshitha.n1@nobroker.in",
            "subject": "Re: Welcome to NoBroker",
            "body_text": "Dear Mahendra,\nThe developer has yet to acknowledge the NoBroker invoice. Please confirm.",
            "occurred_at_utc": FIXED_NOW - timedelta(days=78),
            "occurred_short": "Sep 25",
        }
    )
    story, conv_ms, all_bounced = build_progressive_conversation_milestones(
        conv_evs, thread_id="thr_nb", source_url="https://mail.google.com/mail/u/0/#all/19d23e6f28fd0f04"
    )
    assert all_bounced == ("bhagyesh.bhande@nobroker.in", "dead.alias@example.com")
    assert any("2 bounced" in s for s in story)
    assert len(conv_ms) == 4  # Latest reply, Your last turn (with 2 bounces), Collapsed earlier turns, Thread opened
    assert conv_ms[0].badge_label == "Latest reply"
    assert conv_ms[1].bounced_handles == ("bhagyesh.bhande@nobroker.in", "dead.alias@example.com")
    assert conv_ms[2].badge_label == "Earlier turns"
    assert conv_ms[2].repeat_count == 18


@pytest.mark.asyncio
async def test_v209_stratified_90d_keeps_500_seed_cap_while_hydrating_24msg_thread_uncapped() -> None:
    """Verify `fetch_stratified_90d` caps `/messages` seed queries at 500 while hydrating `/threads/{id}` uncapped."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    outbox = PlatformOutboxQueue()
    inbox_page_counts: list[int] = []

    def _mock_gmail(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/profile"):
            return httpx.Response(200, json={"emailAddress": "owner@acme.example", "historyId": "77001"})
        if path.endswith("/messages") and request.method == "GET":
            q = request.url.params.get("q", "")
            max_r = int(request.url.params.get("maxResults", "100"))
            if "in:sent" in q:
                # Only 1 outbound message from the NoBroker thread is in SENT
                return httpx.Response(200, json={"messages": [{"id": "nb_m_22", "threadId": "thr_nobroker"}]})
            if "in:inbox" in q:
                # Simulate > 500 inbox messages across pages; Harshitha's nb_m_24 is NOT in the first 500!
                inbox_page_counts.append(max_r)
                page_tok = request.url.params.get("pageToken") or "0"
                start_i = int(page_tok)
                items = [
                    {"id": f"other_m_{i}", "threadId": "thr_other"}
                    for i in range(start_i, start_i + max_r)
                ]
                return httpx.Response(200, json={"messages": items, "nextPageToken": str(start_i + max_r)})
        if path.endswith("/threads/thr_nobroker"):
            # Uncapped whole thread has 24 messages (including older March turns + Sep 25 reply nb_m_24!)
            t_msgs = []
            for idx in range(1, 25):
                is_sent = idx == 22
                ts_dt = FIXED_NOW - timedelta(days=240 - idx * 6) if idx < 22 else FIXED_NOW - timedelta(days=80 - (idx - 22))
                t_msgs.append(
                    {
                        "id": f"nb_m_{idx}",
                        "threadId": "thr_nobroker",
                        "labelIds": ["SENT"] if is_sent else ["INBOX"],
                        "internalDate": str(int(ts_dt.timestamp() * 1000)),
                        "payload": {
                            "headers": [
                                {"name": "From", "value": "owner@acme.example" if is_sent else "Harshitha N <harshitha.n1@nobroker.in>"},
                                {"name": "To", "value": "harshitha.n1@nobroker.in" if is_sent else "owner@acme.example"},
                                {"name": "Subject", "value": "Re: Welcome to NoBroker Buyer Benefit Program"},
                            ],
                            "mimeType": "text/plain",
                            "body": {"data": _b64u(f"NoBroker turn #{idx}")},
                        },
                    }
                )
            return httpx.Response(200, json={"id": "thr_nobroker", "messages": t_msgs})
        if path.endswith("/threads/thr_other"):
            return httpx.Response(
                200,
                json={
                    "id": "thr_other",
                    "messages": [
                        {
                            "id": "other_m_0",
                            "threadId": "thr_other",
                            "labelIds": ["INBOX"],
                            "internalDate": str(int((FIXED_NOW - timedelta(days=2)).timestamp() * 1000)),
                            "payload": {
                                "headers": [
                                    {"name": "From", "value": "alerts@vendor.example"},
                                    {"name": "To", "value": "owner@acme.example"},
                                    {"name": "Subject", "value": "Other thread"},
                                ],
                                "mimeType": "text/plain",
                                "body": {"data": _b64u("Other body")},
                            },
                        }
                    ],
                },
            )
        return httpx.Response(404)

    client = httpx.AsyncClient(transport=httpx.MockTransport(_mock_gmail))
    try:
        adapter = GmailAdapter(
            base_url="http://127.0.0.1:8090/gmail/v1/users/me",
            oauth_token_url="http://127.0.0.1:8090/oauth2/token",
            http_client=client,
            outbox=outbox,
            clock=clock,
        )
        adapter.register_user_oauth("t1", 4, "tok-ok", refresh_token="rt-ok")
        envs, hid = await adapter.fetch_stratified_90d("t1", 4, FIXED_NOW - timedelta(days=90))
        assert hid == "77001"
        # Seed inbox pagination stopped strictly at 500 (5 pages of 100)
        assert sum(inbox_page_counts) == 500
        # Yet all 24 messages of thr_nobroker (including nb_m_24 missed by top-500 inbox list!) were hydrated uncapped!
        nb_envs = [e for e in envs if e.external_thread_id == "thr_nobroker"]
        assert len(nb_envs) == 24
        assert nb_envs[-1].external_msg_id == "nb_m_24"
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_v209_indeck_relook_syncs_missing_turns_promotes_thread_and_keeps_lists_clean(tmp_path: Path) -> None:
    """Verify in-deck `↻ Relook` on Mobile & Desktop backfills full Gmail thread and has 0 Relook buttons in Column 1."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)

    class _FullThreadMailStub:
        async def fetch_send_as_aliases(self, tenant_id: str, user_id: int) -> tuple[str, ...]:
            _ = (tenant_id, user_id)
            return ("owner@acme.example",)

        async def has_external_sent_reply_since(
            self, tenant_id: str, user_id: int, external_thread_id: str, since_utc: datetime
        ) -> bool:
            _ = (tenant_id, user_id, external_thread_id, since_utc)
            return False

        async def fetch_full_thread_envelopes(
            self, tenant_id: str, user_id: int, external_thread_id: str
        ) -> list[RawIngressEnvelope]:
            assert external_thread_id == "19d23e6f28fd0f04"
            return [
                RawIngressEnvelope(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    channel=ChannelKind.EMAIL,
                    external_msg_id="nb_out_sep23",
                    external_thread_id=external_thread_id,
                    direction=EventDirection.OUTBOUND,
                    sender_handle="owner@acme.example",
                    sender_display_name="Mahendra",
                    to_handles=("harshitha.n1@nobroker.in",),
                    cc_handles=("sushant@dev.example", "bounced.cc@nobroker.in"),
                    bcc_detected=False,
                    headers_map={"Message-ID": "<out23@acme.example>"},
                    spf_dkim_status="PASS",
                    subject="Re: Welcome to NoBroker Buyer Benefit Program",
                    body_text="Including Sushant from developer to conclude NoBroker acknowledgement.",
                    occurred_at_utc=FIXED_NOW - timedelta(days=80),
                ),
                RawIngressEnvelope(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    channel=ChannelKind.EMAIL,
                    external_msg_id="nb_dsn_sep23",
                    external_thread_id=external_thread_id,
                    direction=EventDirection.INBOUND,
                    sender_handle="mailer-daemon@googlemail.com",
                    sender_display_name="Mail Delivery Subsystem",
                    to_handles=("owner@acme.example",),
                    cc_handles=(),
                    bcc_detected=False,
                    headers_map={},
                    spf_dkim_status="PASS",
                    subject="Delivery Status Notification (Failure)",
                    body_text="Address not found. Your message wasn't delivered to bounced.cc@nobroker.in. 550 5.1.1",
                    occurred_at_utc=FIXED_NOW - timedelta(days=80) + timedelta(seconds=15),
                ),
                RawIngressEnvelope(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    channel=ChannelKind.EMAIL,
                    external_msg_id="nb_in_sep25",
                    external_thread_id=external_thread_id,
                    direction=EventDirection.INBOUND,
                    sender_handle="harshitha.n1@nobroker.in",
                    sender_display_name="Harshitha N",
                    to_handles=("owner@acme.example",),
                    cc_handles=("sushant@dev.example",),
                    bcc_detected=False,
                    headers_map={"Message-ID": "<in25@nobroker.in>", "In-Reply-To": "<out23@acme.example>"},
                    spf_dkim_status="PASS",
                    subject="Re: Welcome to NoBroker Buyer Benefit Program",
                    body_text="Dear Mahendra, The developer has yet to acknowledge the NoBroker invoice. Could you confirm?",
                    occurred_at_utc=FIXED_NOW - timedelta(days=78),
                ),
            ]

    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / "vaults_v209",
        clock=clock,
        mail_port=_FullThreadMailStub(),  # type: ignore[arg-type]
    )
    container.ensure_user_vault("tenant_v209", 4)
    app_core = MailOrganizerApplication(container=container)

    # Seed incomplete thread with ONLY the Sep 23 outbound message (mimicking user_4's pre-fix state)
    async with container.vault_pool.acquire_user_session("tenant_v209", 4, write=True) as h:
        p_repo = VaultProfileAndConsentRepo(h.session, container.cipher, h.keys, clock=clock)
        p_repo.upsert_user_profile(current_title="Owner", self_aliases=("owner@acme.example",))
        thr_repo = ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock)
        seeded = thr_repo.upsert_thread(
            external_thread_id="19d23e6f28fd0f04",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.LOW,
            subject="Re: Welcome to NoBroker Buyer Benefit Program",
            overlay_meta={
                "external_thread_id": "19d23e6f28fd0f04",
                "sender_handle": "harshitha.n1@nobroker.in",
                "sender_display_name": "Harshitha N",
                "to_handles": ["harshitha.n1@nobroker.in"],
                "needs_owner": "NO",
                "triage_reason": "OWNER_SENT_LAST_WAITING_THEM",
                "draft_eligible": False,
                "sender_is_automated": False,
            },
            now_utc=FIXED_NOW - timedelta(days=80),
        )
        thr_repo.append_event(
            thread_id=seeded.thread_id,
            external_msg_id="nb_out_sep23",
            root_claim_hash="hash_out_23",
            direction=EventDirection.OUTBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=FIXED_NOW - timedelta(days=80),
            raw_body="Including Sushant from developer to conclude NoBroker acknowledgement.",
            normalized_text="Including Sushant from developer to conclude NoBroker acknowledgement.",
        )

    fast_app = FastAPI()
    fast_app.include_router(create_mobile_card_router(app_core.card_service))
    fast_app.include_router(create_desktop_and_admin_router(app_core.desktop_service))
    client = TestClient(fast_app)

    # 1. Desktop workspace before Relook: Column 1 has 0 Relook buttons, Pane 4 has in-deck Relook & human Waiting note
    ws_before = client.get(
        f"{ADMIN_APP_PREFIX}/workspace?zone=BRIEFING_WAITING&thread_id={seeded.thread_id}",
        headers=_auth_headers(),
    )
    assert ws_before.status_code == 200
    pane1_html = ws_before.text.split('id="pane-2-stances"')[0]
    assert "desktop-relook" not in pane1_html
    assert "/relook" not in pane1_html
    assert 'data-action="desktop-relook"' in ws_before.text
    assert 'data-action="desktop-indeck-reopen"' in ws_before.text
    assert "automated sender or informational notice" not in ws_before.text

    # 2. Trigger in-deck Relook via Mobile endpoint (or Desktop endpoint)
    card_tok = app_core.card_service.issue_card_token(
        tenant_id="tenant_v209", user_id=4, thread_id=seeded.thread_id
    )
    r_mobile_before = client.get(f"/mail/triage/{card_tok}")
    assert r_mobile_before.status_code == 200
    assert 'data-action="mobile-relook"' in r_mobile_before.text

    csrf_val = client.cookies.get("csrf_token") or ""
    r_relook = client.post(
        f"/mail/triage/{card_tok}/relook",
        headers={"Accept": "application/json", "X-CSRF-Token": csrf_val},
    )
    assert r_relook.status_code == 200
    relook_json = r_relook.json()
    assert relook_json["action"] == "RELOOK_TRIAGE"
    assert relook_json["synced_messages_added"] == 2  # DSN bounce + Harshitha's Sep 25 reply
    assert relook_json["ui_zone"] == UiZone.ACTION_QUEUE.value
    assert relook_json["bounced_recipients"] == ["bounced.cc@nobroker.in"]

    # 3. Both Mobile and Desktop now show Story So Far, bounce warning chip, Reference drawer, and RELOOK_TRIAGE telemetry
    r_mobile_after = client.get(f"/mail/triage/{card_tok}")
    assert r_mobile_after.status_code == 200
    assert 'data-ui-guard="mobile-story-so-far"' in r_mobile_after.text
    assert 'data-ui-guard="mobile-conversation-milestones"' in r_mobile_after.text
    assert 'data-ui-guard="mobile-reference-drawer"' in r_mobile_after.text
    assert "1 bounced" in r_mobile_after.text

    ws_after = client.get(
        f"{ADMIN_APP_PREFIX}/workspace?zone=ACTION_QUEUE&thread_id={seeded.thread_id}",
        headers=_auth_headers(),
    )
    assert ws_after.status_code == 200
    after_pane2 = ws_after.text.split('id="pane-2-stances"', 1)[1].split('id="pane-3-context-360"', 1)[0]
    after_pane3 = ws_after.text.split('id="pane-3-context-360"', 1)[1].split('id="pane-4-composer"', 1)[0]
    # Pane 2 owns Linked Channels + Story So Far + Progressive Conversation Milestones + Reference drawer
    assert 'data-ui-guard="desktop-linked-channels"' in after_pane2
    assert 'data-ui-guard="desktop-story-so-far"' in after_pane2
    assert 'data-ui-guard="desktop-conversation-milestones"' in after_pane2
    assert 'data-ui-guard="desktop-reference-drawer"' in after_pane2
    assert 'class="stream-card"' not in after_pane2
    # Pane 3 owns structured synthesis & Verified Omnichannel Facts — ZERO duplicate conversation milestones
    assert 'data-ui-guard="desktop-story-so-far"' not in after_pane3
    assert 'data-ui-guard="desktop-conversation-milestones"' not in after_pane3
    assert "Verified Omnichannel Facts" in after_pane3

    async with container.vault_pool.acquire_user_session("tenant_v209", 4, write=False) as h_tel:
        ev_repo = OwnerActionEventRepo(h_tel.session, container.cipher, h_tel.keys, clock=clock)
        actions = [e.action_kind for e in ev_repo.list_events(thread_id=seeded.thread_id)]
        assert OwnerActionKind.RELOOK_TRIAGE in actions


@pytest.mark.asyncio
async def test_v2010_relook_on_owner_sent_last_thread_is_idempotent_when_latest_outbound_already_stored(
    tmp_path: Path,
) -> None:
    """Regression test: `↻ Relook` when an earlier message was missing and latest `OUTBOUND` is already stored."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)

    class _OwnerLastStub:
        async def fetch_send_as_aliases(self, tenant_id: str, user_id: int) -> tuple[str, ...]:
            _ = (tenant_id, user_id)
            return ("owner@acme.example",)

        async def has_external_sent_reply_since(
            self, tenant_id: str, user_id: int, external_thread_id: str, since_utc: datetime
        ) -> bool:
            _ = (tenant_id, user_id, external_thread_id, since_utc)
            return False

        async def fetch_full_thread_envelopes(
            self, tenant_id: str, user_id: int, external_thread_id: str
        ) -> list[RawIngressEnvelope]:
            return [
                RawIngressEnvelope(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    channel=ChannelKind.EMAIL,
                    external_msg_id="joy_in_1",
                    external_thread_id=external_thread_id,
                    direction=EventDirection.INBOUND,
                    sender_handle="school@example.org",
                    sender_display_name="School",
                    to_handles=("owner@acme.example",),
                    cc_handles=(),
                    bcc_detected=False,
                    headers_map={},
                    spf_dkim_status="PASS",
                    subject="Joys annual day",
                    body_text="Annual day schedule attached.",
                    occurred_at_utc=FIXED_NOW - timedelta(days=55),
                ),
                RawIngressEnvelope(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    channel=ChannelKind.EMAIL,
                    external_msg_id="joy_out_2",
                    external_thread_id=external_thread_id,
                    direction=EventDirection.OUTBOUND,
                    sender_handle="owner@acme.example",
                    sender_display_name="Owner",
                    to_handles=("colleague@acme.example",),
                    cc_handles=(),
                    bcc_detected=False,
                    headers_map={},
                    spf_dkim_status="PASS",
                    subject="Re: Joys annual day",
                    body_text="Forwarding annual day note.",
                    occurred_at_utc=FIXED_NOW - timedelta(days=54),
                ),
            ]

    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / "vaults_v2010",
        clock=clock,
        mail_port=_OwnerLastStub(),  # type: ignore[arg-type]
    )
    container.ensure_user_vault("tenant_v209", 4)
    app_core = MailOrganizerApplication(container=container)

    async with container.vault_pool.acquire_user_session("tenant_v209", 4, write=True) as h:
        p_repo = VaultProfileAndConsentRepo(h.session, container.cipher, h.keys, clock=clock)
        p_repo.upsert_user_profile(current_title="Owner", self_aliases=("owner@acme.example",))
        thr_repo = ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock)
        thr = thr_repo.upsert_thread(
            external_thread_id="thr_joy_1",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.LOW,
            subject="Re: Joys annual day",
            overlay_meta={"external_thread_id": "thr_joy_1", "to_handles": ["colleague@acme.example"]},
        )
        # Latest outbound is ALREADY in vault, while earlier joy_in_1 was missing
        thr_repo.append_event(
            thread_id=thr.thread_id,
            external_msg_id="joy_out_2",
            root_claim_hash="h_joy_2",
            direction=EventDirection.OUTBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=FIXED_NOW - timedelta(days=54),
            raw_body="Forwarding annual day note.",
            normalized_text="Forwarding annual day note.",
        )

    tok = app_core.card_service.issue_card_token(tenant_id="tenant_v209", user_id=4, thread_id=thr.thread_id)
    out = await app_core.card_service.relook_thread(app_core.card_service.verify_token(tok))
    assert out["synced_messages_added"] == 1
    assert out["total_events"] == 2
    assert out["ui_zone"] == UiZone.BRIEFING_WAITING.value
