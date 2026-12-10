# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Tests for Core-Delta Google OAuth Bridge & Horizontal/Day-1 Meeting Capture."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
from pathlib import Path
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from core_platform.app.auth.csrf import generate_csrf_token
from core_platform.app.auth.jwt_utils import create_jwt_token
from core_platform.app.identity.oauth_utils import decrypt_user_tokens, encrypt_user_tokens

from mail_organizer_v1.adapters.calendar_adapter import GoogleCalendarAdapter
from mail_organizer_v1.adapters.gmail_adapter import GmailRestAdapter
from mail_organizer_v1.adapters.transcript_ram_webhooks import (
    EphemeralRamAudioAdapter,
)
from mail_organizer_v1.config import MailOrganizerSettings
from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    DpdpConsentMode,
    QueueJobKind,
)
from mail_organizer_v1.contracts.envelopes import TranscriptResultDto
from mail_organizer_v1.contracts.privacy import ConsentProofEnvelope
from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
from mail_organizer_v1.platform_ext.core_google_oauth import (
    CoreGoogleOAuthBridge,
    CoreGoogleReauthRequiredError,
)
from mail_organizer_v1.platform_ext.meeting_ingress import normalize_meeting_webhook_payload
from mail_organizer_v1.plugin import MailOrganizerApplication
from mail_organizer_v1.storage.migrations import ensure_tenant_shared_schema
from mail_organizer_v1.storage.repositories import VaultProfileAndConsentRepo
from mail_organizer_v1.storage.vault_models import ConsentAuditModel
from mail_organizer_v1.surfaces.desktop_and_admin_routes import (
    DesktopAndAdminSurfaceService,
    create_desktop_and_admin_router,
)
from mail_organizer_v1.surfaces.whatsapp_surface import (
    InMemoryDurableInboundQueue,
    WhatsAppSurfaceService,
)


@dataclass
class _FakePlatformUser:
    id: int
    tenant_id: str
    phone_number: str
    google_email: str
    email: str
    user_secret_salt: str
    encrypted_oauth_tokens: str = ""
    status: str = "ACTIVE"
    allowed_cartridges: list[str] = field(default_factory=lambda: ["mail_organizer"])

    def is_entitled_to(self, cartridge_id: str) -> bool:
        return self.status == "ACTIVE" and cartridge_id in self.allowed_cartridges


class _FakeIdentityService:
    def __init__(self, users: list[_FakePlatformUser]) -> None:
        self._users: dict[int, _FakePlatformUser] = {u.id: u for u in users}
        self.update_calls: list[tuple[int, str, str | None]] = []

    def get_user_by_id(self, user_id: int | str) -> _FakePlatformUser | None:
        try:
            return self._users.get(int(user_id))
        except (TypeError, ValueError):
            return None

    def list_users(self, tenant_id: str | None = None) -> list[_FakePlatformUser]:
        items = list(self._users.values())
        if tenant_id:
            items = [u for u in items if u.tenant_id == tenant_id]
        return items

    def update_user_tokens(
        self,
        user_id: int | str,
        encrypted_tokens: str,
        google_email: str | None = None,
    ) -> _FakePlatformUser | None:
        uid = int(user_id)
        user = self._users.get(uid)
        if user is None:
            return None
        user.encrypted_oauth_tokens = encrypted_tokens
        if google_email:
            user.google_email = google_email
        self.update_calls.append((uid, encrypted_tokens, google_email))
        return user


class _FakeRamAudioPort(EphemeralRamAudioAdapter):
    def __init__(self, clock: ManualSteppingClock) -> None:
        super().__init__(clock=clock)
        self.observed_lengths: list[int] = []
        self.zeroed_after: list[bool] = []

    async def transcribe_and_zero_ram_buffer(
        self,
        audio_bytes: bytearray,
        mime_type: str,
        consent: ConsentProofEnvelope,
    ) -> TranscriptResultDto:
        self.observed_lengths.append(len(audio_bytes))
        for i in range(len(audio_bytes)):
            audio_bytes[i] = 0
        self.zeroed_after.append(all(b == 0 for b in audio_bytes))
        return TranscriptResultDto(
            transcript_text="Agreed on Thursday milestone submission and fee schedule.",
            language_code="en",
            duration_seconds=4.0,
        )


@pytest.mark.asyncio
async def test_core_google_oauth_bridge_decrypt_refresh_and_reauth() -> None:
    now = datetime(2026, 12, 10, 10, 0, 0, tzinfo=timezone.utc)
    clock = ManualSteppingClock(now)
    salt = "user_salt_secret_001"
    initial_tokens = {
        "access_token": "ya29.fresh_initial",
        "refresh_token": "1//refresh_keep_me",
        "expiry": (now + timedelta(minutes=30)).isoformat(),
        "scope": "https://www.googleapis.com/auth/gmail.modify https://www.googleapis.com/auth/calendar",
        "email": "advisor@meridian.example",
    }
    user = _FakePlatformUser(
        id=4,
        tenant_id="t_core",
        phone_number="+919800000004",
        google_email="advisor@meridian.example",
        email="advisor@meridian.example",
        user_secret_salt=salt,
        encrypted_oauth_tokens=encrypt_user_tokens(initial_tokens, salt),
    )
    unentitled = _FakePlatformUser(
        id=9,
        tenant_id="t_core",
        phone_number="+919800000009",
        google_email="other@meridian.example",
        email="other@meridian.example",
        user_secret_salt="salt9",
        encrypted_oauth_tokens=encrypt_user_tokens(initial_tokens, "salt9"),
        allowed_cartridges=["other_app"],
    )
    id_svc = _FakeIdentityService([user, unentitled])

    refresh_posts: list[dict[str, str]] = []
    return_invalid_grant = False

    def _transport(request: httpx.Request) -> httpx.Response:
        if request.url.host == "oauth2.googleapis.com":
            from urllib.parse import parse_qs

            body = parse_qs(request.content.decode("utf-8"))
            refresh_posts.append({k: v[0] for k, v in body.items()})
            if return_invalid_grant:
                return httpx.Response(400, json={"error": "invalid_grant"})
            # Omit refresh_token like Google frequently does to verify preservation!
            return httpx.Response(
                200,
                json={"access_token": "ya29.refreshed_999", "expires_in": 3600},
            )
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(_transport)) as client:
        bridge = CoreGoogleOAuthBridge(
            clock=clock,
            http_client=client,
            identity_service_factory=lambda: id_svc,
            client_credentials_finder=lambda _tid: {
                "client_id": "cid_core",
                "client_secret": "csec_core",
                "token_uri": "https://oauth2.googleapis.com/token",
            },
            magic_link_builder=lambda **kw: (
                f"https://core.example/auth/google/connect?uid={kw['user_id']}&tid={kw['tenant_id']}"
            ),
            public_base_url="https://core.example",
        )

        # 1. Read-only link status & entitled user listing never expose tokens
        status_view = bridge.get_link_status("t_core", 4)
        assert status_view.linked is True
        assert status_view.google_email == "advisor@meridian.example"
        assert "https://www.googleapis.com/auth/gmail.modify" in status_view.scopes
        assert bridge.list_entitled_google_linked_users() == [
            ("t_core", 4, "advisor@meridian.example")
        ]

        # 2. Fresh token returned immediately without hitting Google
        tok1 = await bridge.get_valid_access_token("t_core", 4)
        assert tok1 == "ya29.fresh_initial"
        assert len(refresh_posts) == 0

        # 3. Advance clock near expiry -> refreshes via client creds & preserves refresh_token
        clock.advance(seconds=31 * 60)
        tok2 = await bridge.get_valid_access_token("t_core", 4)
        assert tok2 == "ya29.refreshed_999"
        assert len(refresh_posts) == 1
        assert refresh_posts[0]["client_id"] == "cid_core"
        assert refresh_posts[0]["refresh_token"] == "1//refresh_keep_me"
        assert len(id_svc.update_calls) == 1
        persisted = decrypt_user_tokens(user.encrypted_oauth_tokens, salt)
        assert persisted is not None
        assert persisted["access_token"] == "ya29.refreshed_999"
        assert persisted["refresh_token"] == "1//refresh_keep_me"

        # 4. Revoked token raises CoreGoogleReauthRequiredError with Core magic-link
        return_invalid_grant = True
        with pytest.raises(CoreGoogleReauthRequiredError) as exc_info:
            await bridge.get_valid_access_token("t_core", 4, force_refresh=True)
        assert "auth/google/connect" in exc_info.value.reauth_url
        assert "uid=4" in exc_info.value.reauth_url

        # 5. Unlinked or non-existent user gracefully returns None
        assert await bridge.get_valid_access_token("t_core", 999) is None


@pytest.mark.asyncio
async def test_gmail_and_calendar_adapters_retry_401_via_core_provider() -> None:
    now = datetime(2026, 12, 10, 11, 0, 0, tzinfo=timezone.utc)
    clock = ManualSteppingClock(now)
    issued_tokens = ["tok_stale_1"]
    seen_gmail_auth: list[str] = []
    seen_cal_auth: list[str] = []

    async def _core_provider(_tid: str, _uid: int, force_refresh: bool) -> str | None:
        if force_refresh:
            issued_tokens[0] = "tok_fresh_2"
        return issued_tokens[0]

    def _transport(request: httpx.Request) -> httpx.Response:
        auth = request.headers.get("Authorization", "")
        if "gmail.googleapis.com" in str(request.url):
            seen_gmail_auth.append(auth)
            if auth == "Bearer tok_stale_1":
                return httpx.Response(401, json={"error": {"code": 401}})
            if request.url.path.endswith("/profile"):
                return httpx.Response(200, json={"emailAddress": "owner@co.in", "historyId": "500"})
        if "googleapis.com/calendar" in str(request.url):
            seen_cal_auth.append(auth)
            if auth == "Bearer tok_stale_1":
                return httpx.Response(401, json={"error": {"code": 401}})
            return httpx.Response(200, json={"calendars": {"primary": {"busy": []}}})
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(_transport)) as client:
        gmail = GmailRestAdapter(
            http_client=client,
            core_token_provider=_core_provider,
            core_reauth_url_builder=lambda tid, uid: f"https://core.example/reauth/{tid}/{uid}",
            clock=clock,
        )
        cal = GoogleCalendarAdapter(
            http_client=client,
            core_token_provider=_core_provider,
            clock=clock,
        )

        # Gmail retries once on 401 via force_refresh=True without touching stale cache
        resp = await gmail._request_gmail("GET", "/profile", tenant_id="t1", user_id=4)
        assert resp.status_code == 200
        assert seen_gmail_auth == ["Bearer tok_stale_1", "Bearer tok_fresh_2"]

        # Reset stale to verify Calendar also handles 401 -> force_refresh retry cleanly
        issued_tokens[0] = "tok_stale_1"
        busy = await cal.get_busy_and_upcoming_windows(
            "t1", 4, now, now + timedelta(hours=4)
        )
        assert busy == []
        assert seen_cal_auth == ["Bearer tok_stale_1", "Bearer tok_fresh_2"]


@pytest.mark.asyncio
async def test_plugin_reconcile_core_users_and_hub_read_only_status(tmp_path: Path) -> None:
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
    clock = ManualSteppingClock(now)
    eng = create_engine(f"sqlite:///{tmp_path / 'shared.db'}", future=True)
    ensure_tenant_shared_schema(eng)
    sf = sessionmaker(bind=eng, expire_on_commit=False, future=True)

    settings = MailOrganizerSettings(
        vaults_root_dir=tmp_path / "vaults",
        enable_background_daemons=False,
    )
    container = MailOrganizerContainer(
        settings=settings,
        clock=clock,
        tenant_engine=eng,
        tenant_session_factory=lambda _tid: sf(),
        jwt_secret="unit_test_secret_32_bytes_abcdef0123",
    )
    app = MailOrganizerApplication(container=container)

    salt = "core_salt_7"
    user7 = _FakePlatformUser(
        id=7,
        tenant_id="t_reconcile",
        phone_number="+919911000007",
        google_email="partner@firm.in",
        email="partner@firm.in",
        user_secret_salt=salt,
        encrypted_oauth_tokens=encrypt_user_tokens(
            {
                "access_token": "tok_live_7",
                "refresh_token": "ref_live_7",
                "expiry": (now + timedelta(hours=1)).isoformat(),
                "scope": "https://www.googleapis.com/auth/gmail.modify",
            },
            salt,
        ),
    )
    id_svc = _FakeIdentityService([user7])
    app._container.core_google_oauth._identity_service_factory = lambda: id_svc

    # Startup reconciliation creates vault + idempotently enqueues BOOTSTRAP once
    reconciled = await app.reconcile_core_google_accounts()
    assert reconciled == 1
    reconciled_again = await app.reconcile_core_google_accounts()
    assert reconciled_again == 1

    # Core on_account_linked without raw tokens in details resolves Core google_email & enqueues BOOTSTRAP
    await app.on_account_linked(
        7,
        "google",
        details={"tenant_id": "t_reconcile", "phone_number": "+919911000007"},
    )
    claimed = await app._container.inbound_queue.claim_next_batch("t_reconcile", 7, 10, now)
    assert len(claimed) == 1
    assert claimed[0].job_kind == QueueJobKind.BOOTSTRAP

    # Connector Hub returns read-only core_google_auth without secrets
    hub_state = await app.connector_service.list_connector_hub_state(
        tenant_id="t_reconcile",
        user_id=7,
    )
    core_auth = hub_state["core_google_auth"]
    assert core_auth["linked"] is True
    assert core_auth["google_email"] == "partner@firm.in"
    assert "refresh_token" not in core_auth
    assert "access_token" not in core_auth


@pytest.mark.asyncio
async def test_meeting_ingress_normalization_and_workspace_capture_ram_zeroed(
    tmp_path: Path,
) -> None:
    now = datetime(2026, 12, 10, 14, 0, 0, tzinfo=timezone.utc)
    clock = ManualSteppingClock(now)

    # 1. Provider-agnostic webhook normalization checks
    fireflies_norm = normalize_meeting_webhook_payload(
        {
            "tenant_id": "t_meet",
            "user_id": 4,
            "meetingId": "ff_901",
            "title": "Q4 Tax Audit Kickoff",
            "sentences": [
                {"speaker_name": "Meera", "text": "Please file Form 3CD by Friday."},
                {"speaker_name": "Owner", "text": "Confirmed, we will send Thursday."},
            ],
            "participants": [{"name": "Meera Nair", "email": "meera@client.in"}],
            "summary": {
                "shorthand_bullet": ["Form 3CD due Friday", "Draft shares Thursday"],
                "action_items": [{"description": "Send draft Form 3CD"}],
            },
            "consent": {
                "external_ref_id": "ff_901",
                "policy_mode": "ALL_PARTY_CONSENT",
                "all_parties_consented": True,
                "proof_payload_sha256": "a" * 64,
            },
        },
        channel=ChannelKind.MEETING_AUDIO,
        now_utc=now,
    )
    assert fireflies_norm.provider == "fireflies"
    assert fireflies_norm.subject == "Q4 Tax Audit Kickoff"
    assert fireflies_norm.counterparty_handle == "meera@client.in"
    assert "[Meera]: Please file Form 3CD by Friday." in fireflies_norm.transcript_text
    assert fireflies_norm.recap_highlights == ("Form 3CD due Friday", "Draft shares Thursday")
    assert len(fireflies_norm.action_items) == 1

    # Unconsented Recall webhook must NOT fabricate consent
    unconsented_recall = normalize_meeting_webhook_payload(
        {
            "event": "bot.done",
            "data": {"bot_id": "bot_1", "transcript": [{"speaker": "X", "text": "Hi"}]},
        },
        channel=ChannelKind.MEETING_AUDIO,
        now_utc=now,
    )
    assert unconsented_recall.provider == "recall_ai"
    assert unconsented_recall.consent is None

    # 2. Webhook forwards rich metadata into DurableInboundQueue job JSON
    queue = InMemoryDurableInboundQueue()
    eng = create_engine(f"sqlite:///{tmp_path / 'shared_meet.db'}", future=True)
    ensure_tenant_shared_schema(eng)
    sf = sessionmaker(bind=eng, expire_on_commit=False, future=True)

    audio_port = _FakeRamAudioPort(clock)
    desktop_svc = DesktopAndAdminSurfaceService(
        inbound_queue=queue,
        audio_port=audio_port,
        tenant_session_factory=lambda _tid: sf(),
        clock=clock,
        jwt_secret="unit_test_secret_32_bytes_abcdef0123",
    )
    desktop_svc.card_service.resolve_keys("t_meet", 4)

    wa_svc = WhatsAppSurfaceService(
        card_service=desktop_svc.card_service,
        audio_port=audio_port,
        inbound_queue=queue,
        clock=clock,
        transcript_webhook_secret="wh_secret_meet",
    )
    raw_ff = json.dumps(
        {
            "tenant_id": "t_meet",
            "user_id": 4,
            "meetingId": "ff_902",
            "title": "Board Escrow Review",
            "sentences": [{"speaker_name": "CFO", "text": "Approve INR 4,50,000 retainer."}],
            "participants": [{"name": "CFO", "email": "cfo@client.in"}],
            "consent": {
                "external_ref_id": "ff_902",
                "policy_mode": "ALL_PARTY_CONSENT",
                "all_parties_consented": True,
                "proof_payload_sha256": "b" * 64,
            },
        }
    ).encode("utf-8")
    sig = hmac.new(b"wh_secret_meet", raw_ff, hashlib.sha256).hexdigest()
    res_wh = await wa_svc.ingest_audio_transcript_webhook(
        channel=ChannelKind.MEETING_AUDIO,
        job_kind=QueueJobKind.MEETING_TRANSCRIPT,
        headers={"X-Transcript-Signature-256": f"sha256={sig}"},
        raw_body=raw_ff,
    )
    assert res_wh["status"] == "ACCEPTED"
    assert res_wh["provider"] == "fireflies"
    queued_payload = json.loads(queue.jobs[-1].payload_json)
    assert queued_payload["subject"] == "Board Escrow Review"
    assert queued_payload["counterparty_handle"] == "cfo@client.in"

    # 3. Day-1 Workspace Capture HTTP route: consent denied (403 + CONSENT_DENIED audit) & multipart upload (RAM zeroed)
    router = create_desktop_and_admin_router(desktop_svc)
    api = FastAPI()
    api.include_router(router)
    client = TestClient(api)
    jwt_tok = create_jwt_token(
        principal_id="user_4",
        roles=["inbox_user"],
        permitted_apps=["mail_organizer"],
        tenant_id="t_meet",
    )
    csrf_tok = generate_csrf_token()
    client.cookies.set("admin_token", jwt_tok)
    client.cookies.set("csrf_token", csrf_tok)

    # Denied consent -> 403 and records consent_granted=0 audit
    resp_denied = client.post(
        "/api/meetings/capture",
        json={
            "csrf_token": csrf_tok,
            "subject": "Unconsented Sync",
            "transcript_text": "Private notes",
            "all_parties_consented": False,
        },
        headers={"X-CSRF-Token": csrf_tok},
    )
    assert resp_denied.status_code == 403

    # Granted multipart upload -> 202, RAM zeroed, MEETING_TRANSCRIPT queued
    resp_ok = client.post(
        "/api/meetings/capture",
        data={
            "csrf_token": csrf_tok,
            "subject": "Monthly Tax Review Call",
            "counterparty_handle": "meera@client.in",
            "all_parties_consented": "true",
        },
        files={"audio_file": ("meeting.webm", b"FAKE_WEBM_AUDIO_BYTES", "audio/webm")},
        headers={"X-CSRF-Token": csrf_tok},
    )
    assert resp_ok.status_code == 202
    body_ok = resp_ok.json()
    assert body_ok["ram_buffer_zeroed"] is True
    assert body_ok["job_kind"] == QueueJobKind.MEETING_TRANSCRIPT.value
    assert audio_port.zeroed_after == [True]
    queued_ws = json.loads(queue.jobs[-1].payload_json)
    assert queued_ws["subject"] == "Monthly Tax Review Call"
    assert queued_ws["counterparty_handle"] == "meera@client.in"
    assert "Thursday milestone" in queued_ws["transcript_text"]

    async with desktop_svc.card_service.open_vault_session("t_meet", 4, write=False) as sess:
        audits = list(sess.execute(select(ConsentAuditModel)).scalars().all())
        granted_flags = sorted(a.consent_granted for a in audits)
        assert 0 in granted_flags
        assert 1 in granted_flags


@pytest.mark.asyncio
async def test_gmail_403_skip_rate_limit_backoff_and_boot_local_0_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio as _asyncio

    now = datetime(2026, 12, 11, 4, 30, 0, tzinfo=timezone.utc)
    clock = ManualSteppingClock(now)

    async def _fast_sleep(_sec: float) -> None:
        return None

    monkeypatch.setattr(_asyncio, "sleep", _fast_sleep)

    attempts: dict[str, int] = {}

    def _transport(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        attempts[path] = attempts.get(path, 0) + 1
        if path.endswith("/profile"):
            return httpx.Response(200, json={"emailAddress": "owner@co.in", "historyId": "9001"})
        if path.endswith("/messages") and request.url.params.get("q") == "newer_than:2d":
            return httpx.Response(200, json={"messages": [{"id": "m_ok_1"}, {"id": "m_403"}, {"id": "m_rate"}]})
        if path.endswith("/messages/m_ok_1"):
            return httpx.Response(
                200,
                json={
                    "id": "m_ok_1",
                    "threadId": "thr_1",
                    "internalDate": str(int(now.timestamp() * 1000)),
                    "payload": {
                        "headers": [
                            {"name": "From", "value": "client@acme.com"},
                            {"name": "Subject", "value": "OK message"},
                        ],
                        "body": {"data": "SGVsbG8="},
                    },
                },
            )
        if path.endswith("/messages/m_403"):
            return httpx.Response(403, json={"error": {"code": 403, "message": "Forbidden"}})
        if path.endswith("/messages/m_rate"):
            if attempts[path] == 1:
                return httpx.Response(
                    403,
                    headers={"Retry-After": "0.1"},
                    json={"error": {"code": 403, "errors": [{"reason": "userRateLimitExceeded"}]}},
                )
            return httpx.Response(
                200,
                json={
                    "id": "m_rate",
                    "threadId": "thr_2",
                    "internalDate": str(int(now.timestamp() * 1000)),
                    "payload": {
                        "headers": [
                            {"name": "From", "value": "vip@acme.com"},
                            {"name": "Subject", "value": "Retried message"},
                        ],
                        "body": {"data": "V29ya2Vk"},
                    },
                },
            )
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(_transport)) as client:
        gmail = GmailRestAdapter(http_client=client, clock=clock)
        gmail.register_user_oauth("t1", 4, "tok_test")

        # boot_local_0 skips invalid /history, recovers historyId=9001, skips m_403, retries m_rate
        envs, new_hist = await gmail.fetch_history_delta("t1", 4, "boot_local_0")
        assert new_hist == "9001"
        assert [e.external_msg_id for e in envs] == ["m_ok_1", "m_rate"]
        assert attempts["/gmail/v1/users/me/messages/m_rate"] == 2

