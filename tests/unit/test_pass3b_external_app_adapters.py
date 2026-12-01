# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Pass 3B Verification Suite — External Enterprise App Broker & PM/CRM/Drive/Wiki Adapters (`STEP_03B`).

Covers:
1. `ExternalOAuthAndWebhookBroker`:
   - PKCE S256 authorize URL + `exchange_callback_and_store` + state replay/expiry protection
   - `USER_OAUTH` per-user `DEK_work` token resolution + refresh (`LINKED -> TOKEN_EXPIRED -> LINKED`)
     + revoked refresh (`REAUTH_REQUIRED` + magic link) vs `SERVICE_PAT` `TenantVault` `TENANT_SECRET`
   - Cloud Drive strict `USER_OAUTH` enforcement (`SERVICE_PAT` forbidden)
   - Constant-time `HMAC-SHA256` (`X-Hub-Signature-256`, `Linear-Signature`, `X-Hook-Signature`)
     AND Atlassian Connect JWT (`qsh` + `HS256` & `RS256` `PyJWT` signature + `exp` + `alg` confusion block)
   - `3.5s` timeout & `5`-failure circuit breaker (`CLOSED -> OPEN -> HALF_OPEN -> CLOSED`) via `ManualSteppingClock` / `FrozenTestClock`
2. `PmTrackerAdapter`:
   - `Jira` & `Linear` ticket lookup + degraded vault fallback when circuit is open
   - Webhook status/SLA delta sync (`ISSUE_COMPLETED` -> `FULFILLED`, `SLA_SLIP_OR_BLOCKED` -> `ACTION_QUEUE`)
   - Outbox-backed idempotent ticket creation & status transitions (`app_id="mail_organizer"`)
3. `CrmContextAdapter`:
   - Salesforce / HubSpot account, `Tier 1` SLA, renewal date, owner & open deal hydration (`vip_deal_boost` + `4h` vault cache)
   - Hard `HTTP 422` (`CrmExportPrivacyBlockedError`) block on `Bcc:`, `PERSONAL` scope, or disallowed `RelationshipTier`
     vs clean idempotent outbox enqueue for `WORK` non-Bcc `CLIENT`/`VIP` notes
4. `CloudDriveResolver`:
   - Link extraction (`docs.google.com`, `drive.google.com`, `sharepoint.com`, `1drv.ms`)
   - Google Docs/Sheets PDF/XLSX export + `ATTACH_EXPORTED_PDF_COPY` vault persistence
   - `HTTP 403` unreadable link structured fallback (`SENDER_AMBIGUITY` / `CLOUD_LINK_NO_ACCESS`)
   - Read-only outbound recipient ACL check flagging `unshared_cloud_link_warning = True` (`0` mutating calls)
5. `KnowledgeWikiSyncAdapter`:
   - Confluence (`SERVICE_PAT`) & Notion incremental sync, `<= 450t` chunking, `256d` L2 embeddings,
     Plane B1 `TenantKnowledgeDEK` (`MO2T:v1:K:` / `MO2TB\\x01K`) zero-plaintext persistence
   - Pre-ranking `(allowed_depts, allowed_roles)` ACL isolation
   - `archived`, `draft`, `[DRAFT]`/`[ARCHIVED]`, and `> 365d` staleness flagging (`is_archived_or_draft = True`)
6. Package-wide AST gate: 6-level import DAG, `0` forbidden vendor SDKs, `0` `.now()`/`.utcnow()` outside `contracts/clock.py`.
"""

from __future__ import annotations

import ast
import asyncio
import base64
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import io
import json
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
import httpx
import jwt
import numpy as np
import openpyxl
import pypdf
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session, sessionmaker

from core_platform.app.outbox.queue import PlatformOutboxQueue

from mail_organizer_v1.adapters import (
    CloudDriveResolver,
    CrmContextAdapter,
    GatewayEmbeddingAdapter,
    KnowledgeWikiSyncAdapter,
    PmDeltaClassification,
    PmTrackerAdapter,
    extract_cloud_drive_links,
)
from mail_organizer_v1.contracts import (
    AtomKind,
    AttachmentSourceKind,
    ChannelKind,
    CloudDrivePort,
    CommitmentDirection,
    CommitmentDto,
    CommitmentStatus,
    ConnectorAuthMode,
    ConnectorCircuitOpenError,
    CrmContextPort,
    CrmExportPrivacyBlockedError,
    CrmProviderPort,
    DeadlineType,
    DekScope,
    EpistemicStatus,
    EventDirection,
    ExternalCategory,
    ExternalOAuthAndWebhookPort,
    ExternalProviderKey,
    FactVolatility,
    FrozenTestClock,
    GapClass,
    KnowledgeWikiPort,
    ManualSteppingClock,
    MemoryTier,
    OAuthHealthStatus,
    PmTrackerPort,
    Polarity,
    PrivacyMode,
    RecipientAction,
    RelationshipTier,
    SemanticAtomDto,
    SenderAmbiguityReason,
    SovereigntyMode,
    ThreadWorkflowState,
    TenantConnectorConfigDto,
    UiZone,
    UnsharedExternalLinkBlockedError,
    UnsharedLinkAction,
    UrgencyTier,
)
from mail_organizer_v1.platform_ext import (
    CircuitState,
    ExternalOAuthAndWebhookBroker,
    MediaAndEmbeddingBridge,
    OAuthReauthRequiredError,
    SovereignVaultPool,
    TenantOrgAndKnowledgeService,
    compute_atlassian_qsh,
)
from mail_organizer_v1.storage.migrations import ensure_vault_schema
from mail_organizer_v1.storage.repositories import (
    AttachmentAndExtLinkRepo,
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
)

PACKAGE_ROOT = Path(__file__).resolve().parents[2] / "mail_organizer_v1"
MASTER_KEY_32 = b"M" * 32
USER_SALT_32 = b"S" * 32


def _make_tenant_session_factory(sqlite_path: Path) -> Any:
    engine = create_engine(f"sqlite:///{sqlite_path.as_posix()}", future=True)
    factory = sessionmaker(bind=engine, expire_on_commit=False)

    @contextmanager
    def _session_scope(_tenant_id: str) -> Iterator[Session]:
        session = factory()
        try:
            yield session
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    return _session_scope, engine


def _make_sample_pdf_bytes(label: str = "Exported Spec") -> bytes:
    writer = pypdf.PdfWriter()
    writer.add_blank_page(width=300, height=400)
    writer.add_metadata({"/Title": label})
    buf = io.BytesIO()
    writer.write(buf)
    return buf.getvalue()


def _make_sample_xlsx_bytes() -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.append(["Item", "Amount"])
    ws.append(["Line A", 12000])
    ws.append(["Line B", 8000])
    ws.append(["Total", 20000])
    buf = io.BytesIO()
    wb.save(buf)
    wb.close()
    return buf.getvalue()


# ============================================================================
# 1. ExternalOAuthAndWebhookBroker: PKCE, USER_OAUTH vs SERVICE_PAT, HMAC & QSH, 3.5s CB
# ============================================================================


@pytest.mark.asyncio
async def test_oauth_broker_pkce_dual_auth_modes_and_cloud_drive_acl_guard(
    tmp_path: Path,
) -> None:
    clock = ManualSteppingClock(datetime(2026, 3, 10, 9, 0, 0, tzinfo=timezone.utc))
    vault_pool = SovereignVaultPool(
        tmp_path / "vaults",
        MASTER_KEY_32,
        clock=clock,
        schema_initializer=ensure_vault_schema,
    )
    vault_pool.provision_user_vault(
        tenant_id="acme",
        user_id=11,
        privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
        user_secret_salt_bytes=USER_SALT_32,
        created_at_utc=clock.now_utc(),
    )

    session_factory, tenant_engine = _make_tenant_session_factory(tmp_path / "tenant_b1.db")
    tenant_svc = TenantOrgAndKnowledgeService(
        vault_pool=vault_pool,
        clock=clock,
        session_factory=session_factory,
    )

    refresh_should_revoke = False
    observed_verifiers: list[str] = []

    def _oauth_transport(request: httpx.Request) -> httpx.Response:
        form = parse_qs(request.content.decode("utf-8"))
        grant = form.get("grant_type", [""])[0]
        if grant == "authorization_code":
            verifier = form.get("code_verifier", [""])[0]
            assert len(verifier) >= 43
            observed_verifiers.append(verifier)
            return httpx.Response(
                200,
                json={
                    "access_token": "ya29.pkce_initial_tok",
                    "refresh_token": "1//pkce_refresh_tok",
                    "expires_in": 120,
                    "email": "founder@acme.in",
                },
            )
        if grant == "refresh_token":
            if refresh_should_revoke:
                return httpx.Response(400, json={"error": "invalid_grant"})
            return httpx.Response(
                200,
                json={
                    "access_token": "ya29.refreshed_tok_v2",
                    "expires_in": 3600,
                },
            )
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(_oauth_transport))
    try:
        broker = ExternalOAuthAndWebhookBroker(
            vault_pool=vault_pool,
            tenant_service=tenant_svc,
            http_client=http_client,
            clock=clock,
            state_signing_secret="test_pkce_state_secret_32bytes!!",
        )
        assert isinstance(broker, ExternalOAuthAndWebhookPort)

        # 1. PKCE Authorize URL + Callback Exchange into DEK_work user vault
        auth_url = broker.build_pkce_authorize_url(
            "acme",
            11,
            ExternalProviderKey.GOOGLE_DRIVE,
            ["https://www.googleapis.com/auth/drive.readonly"],
        )
        qs = parse_qs(urlsplit(auth_url).query)
        assert qs["code_challenge_method"] == ["S256"]
        state_jwt = qs["state"][0]

        acc_id = await broker.exchange_callback_and_store(
            state_jwt, "auth_code_xyz", clock.now_utc()
        )
        assert acc_id
        assert len(observed_verifiers) == 1

        # Replay of consumed state_jwt MUST fail
        with pytest.raises(PermissionError, match="replay"):
            await broker.exchange_callback_and_store(
                state_jwt, "auth_code_xyz", clock.now_utc()
            )

        # Valid cached USER_OAUTH token before expiry
        tok_1 = await broker.get_valid_access_token(
            "acme", 11, ExternalProviderKey.GOOGLE_DRIVE, clock.now_utc()
        )
        assert tok_1 == "ya29.pkce_initial_tok"

        # Verify interoperability with VaultProfileAndConsentRepo (encrypted MO2:v1:W: in SQLite)
        async with vault_pool.acquire_user_session("acme", 11, write=False) as handle:
            repo = VaultProfileAndConsentRepo(
                handle.session, vault_pool, handle.keys, clock=clock
            )
            rec = repo.get_user_connector_account(ExternalProviderKey.GOOGLE_DRIVE)
            assert rec is not None
            assert rec.status == OAuthHealthStatus.LINKED
            assert rec.oauth_tokens["access_token"] == "ya29.pkce_initial_tok"

        # 2. Advance clock past 120s -> TOKEN_EXPIRED -> refresh -> LINKED
        clock.advance(125.0)
        tok_2 = await broker.get_valid_access_token(
            "acme", 11, ExternalProviderKey.GOOGLE_DRIVE, clock.now_utc()
        )
        assert tok_2 == "ya29.refreshed_tok_v2"
        assert broker.get_oauth_transitions("acme", 11, ExternalProviderKey.GOOGLE_DRIVE) == (
            OAuthHealthStatus.LINKED,
            OAuthHealthStatus.TOKEN_EXPIRED,
            OAuthHealthStatus.LINKED,
        )

        # 3. Advance clock past 3600s with revoked refresh token -> REAUTH_REQUIRED + magic link
        refresh_should_revoke = True
        clock.advance(3605.0)
        with pytest.raises(OAuthReauthRequiredError) as reauth_exc:
            await broker.get_valid_access_token(
                "acme", 11, ExternalProviderKey.GOOGLE_DRIVE, clock.now_utc()
            )
        assert reauth_exc.value.oauth_status == OAuthHealthStatus.REAUTH_REQUIRED
        assert reauth_exc.value.reauth_magic_link_url is not None

        # 4. SERVICE_PAT resolution from TenantVault (TENANT_SECRET) for Confluence
        await tenant_svc.upsert_connector_config(
            "acme",
            TenantConnectorConfigDto(
                config_id="cfg-conf-1",
                tenant_id="acme",
                provider_key=ExternalProviderKey.CONFLUENCE,
                category=ExternalCategory.KNOWLEDGE_WIKI,
                base_url="https://acme.atlassian.net/wiki",
                auth_mode=ConnectorAuthMode.SERVICE_PAT,
                client_secret="ATATT3xFfGF0_workspace_pat_secret",
            ),
        )
        pat_tok = await broker.get_valid_access_token(
            "acme", 0, ExternalProviderKey.CONFLUENCE, clock.now_utc()
        )
        assert pat_tok == "ATATT3xFfGF0_workspace_pat_secret"

        # 5. Cloud Drive MUST reject SERVICE_PAT to protect personal file ACLs
        await tenant_svc.upsert_connector_config(
            "acme",
            TenantConnectorConfigDto(
                config_id="cfg-sp-bad",
                tenant_id="acme",
                provider_key=ExternalProviderKey.SHAREPOINT,
                category=ExternalCategory.CLOUD_DRIVE,
                auth_mode=ConnectorAuthMode.SERVICE_PAT,
                client_secret="forbidden_workspace_drive_pat",
            ),
        )
        with pytest.raises(PermissionError, match="USER_OAUTH"):
            await broker.get_valid_access_token(
                "acme", 11, ExternalProviderKey.SHAREPOINT, clock.now_utc()
            )
    finally:
        await http_client.aclose()
        await vault_pool.close_all_and_zero_ram()
        tenant_engine.dispose()


def test_webhook_verifier_hmac_sha256_and_atlassian_jwt_qsh_hs256_rs256() -> None:
    clock = FrozenTestClock(datetime(2026, 5, 1, 12, 0, 0, tzinfo=timezone.utc))
    broker = ExternalOAuthAndWebhookBroker(clock=clock)

    raw_body = b'{"action":"updated","data":{"identifier":"ENG-42","state":{"name":"Done"}}}'
    secret = "whsec_linear_shared_secret"
    valid_hmac = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()

    # 1. Constant-time HMAC-SHA256 headers (`Linear-Signature` & `X-Hub-Signature-256`)
    assert broker.verify_webhook_signature(
        ExternalProviderKey.LINEAR,
        {"Linear-Signature": valid_hmac},
        raw_body,
        "POST",
        "/webhooks/linear",
        secret,
    )
    assert broker.verify_webhook_signature(
        ExternalProviderKey.JIRA,
        {"X-Hub-Signature-256": f"sha256={valid_hmac}"},
        raw_body,
        "POST",
        "/webhooks/jira",
        secret,
    )
    # Tampered body or bad signature rejected
    assert not broker.verify_webhook_signature(
        ExternalProviderKey.LINEAR,
        {"Linear-Signature": valid_hmac},
        raw_body + b" ",
        "POST",
        "/webhooks/linear",
        secret,
    )
    assert not broker.verify_webhook_signature(
        ExternalProviderKey.LINEAR,
        {},
        raw_body,
        "POST",
        "/webhooks/linear",
        secret,
    )

    # 2. Atlassian Connect JWT (`HS256` + canonical `qsh` excluding `jwt` query param)
    url_path_query = "/webhooks/jira?user_id=11&issueKey=PROJ-9"
    expected_qsh = compute_atlassian_qsh("POST", url_path_query)
    expected_manual = hashlib.sha256(
        b"POST&/webhooks/jira&issueKey=PROJ-9&user_id=11"
    ).hexdigest()
    assert expected_qsh == expected_manual

    now_ts = int(clock.now_utc().timestamp())
    atlassian_secret = "atlassian_connect_shared_secret_v1"
    valid_jwt_hs = jwt.encode(
        {"iss": "jira:cloud-1", "iat": now_ts, "exp": now_ts + 180, "qsh": expected_qsh},
        atlassian_secret,
        algorithm="HS256",
    )
    assert broker.verify_webhook_signature(
        ExternalProviderKey.JIRA,
        {"Authorization": f"JWT {valid_jwt_hs}"},
        raw_body,
        "POST",
        url_path_query,
        atlassian_secret,
    )
    # Query-param `?jwt=...` delivery must ignore `jwt` when computing QSH
    assert broker.verify_webhook_signature(
        ExternalProviderKey.JIRA,
        {},
        raw_body,
        "POST",
        f"{url_path_query}&jwt={valid_jwt_hs}",
        atlassian_secret,
    )

    # Wrong URL query / method -> QSH mismatch rejected
    assert not broker.verify_webhook_signature(
        ExternalProviderKey.JIRA,
        {"Authorization": f"JWT {valid_jwt_hs}"},
        raw_body,
        "POST",
        "/webhooks/jira?user_id=999&issueKey=PROJ-9",
        atlassian_secret,
    )

    # Advance deterministic clock past JWT `exp` -> rejected!
    clock.advance(200.0)
    assert not broker.verify_webhook_signature(
        ExternalProviderKey.JIRA,
        {"Authorization": f"JWT {valid_jwt_hs}"},
        raw_body,
        "POST",
        url_path_query,
        atlassian_secret,
    )

    # 3. Atlassian Connect JWT `RS256` verification + algorithm-confusion rejection
    rsa_priv = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    priv_pem = rsa_priv.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("ascii")
    pub_pem = (
        rsa_priv.public_key()
        .public_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PublicFormat.SubjectPublicKeyInfo,
        )
        .decode("ascii")
    )
    now_ts_2 = int(clock.now_utc().timestamp())
    valid_jwt_rs = jwt.encode(
        {"iss": "jira:forge", "iat": now_ts_2, "exp": now_ts_2 + 300, "qsh": expected_qsh},
        priv_pem,
        algorithm="RS256",
    )
    assert broker.verify_webhook_signature(
        ExternalProviderKey.JIRA,
        {"Authorization": f"JWT {valid_jwt_rs}"},
        raw_body,
        "POST",
        url_path_query,
        pub_pem,
    )
    # Algorithm confusion & `alg: none` attacks crafted manually MUST be rejected!
    def _b64u(raw: bytes) -> str:
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")

    hdr_hs = _b64u(b'{"alg":"HS256","typ":"JWT"}')
    pay_att = _b64u(
        json.dumps(
            {"iss": "attacker", "iat": now_ts_2, "exp": now_ts_2 + 300, "qsh": expected_qsh}
        ).encode("utf-8")
    )
    sig_confused = _b64u(
        hmac.new(
            pub_pem.encode("utf-8"),
            f"{hdr_hs}.{pay_att}".encode("ascii"),
            hashlib.sha256,
        ).digest()
    )
    confused_hs = f"{hdr_hs}.{pay_att}.{sig_confused}"
    assert not broker.verify_webhook_signature(
        ExternalProviderKey.JIRA,
        {"Authorization": f"JWT {confused_hs}"},
        raw_body,
        "POST",
        url_path_query,
        pub_pem,
    )
    alg_none_tok = f"{_b64u(b'{\"alg\":\"none\",\"typ\":\"JWT\"}')}.{pay_att}."
    assert not broker.verify_webhook_signature(
        ExternalProviderKey.JIRA,
        {"Authorization": f"JWT {alg_none_tok}"},
        raw_body,
        "POST",
        url_path_query,
        atlassian_secret,
    )


@pytest.mark.asyncio
async def test_circuit_breaker_timeout_and_open_half_open_closed_transitions() -> None:
    clock = ManualSteppingClock(datetime(2026, 6, 1, 8, 0, 0, tzinfo=timezone.utc))
    # Verify real asyncio.wait_for timeout enforcement (using 0.08s fast test timeout, default is 3.5s)
    default_broker = ExternalOAuthAndWebhookBroker(clock=clock)
    assert default_broker._timeout_seconds == 3.5

    broker = ExternalOAuthAndWebhookBroker(
        clock=clock,
        timeout_seconds=0.06,
        failure_threshold=5,
        cooldown_seconds=60.0,
    )

    upstream_invocations = 0

    async def _hanging_call() -> str:
        nonlocal upstream_invocations
        upstream_invocations += 1
        await asyncio.sleep(0.5)
        return "unreachable"

    # 1..4 timeouts keep circuit CLOSED
    for i in range(4):
        with pytest.raises((asyncio.TimeoutError, TimeoutError)):
            await broker.call_with_circuit_breaker(ExternalProviderKey.JIRA, _hanging_call)
        assert broker.get_circuit_state(ExternalProviderKey.JIRA) == CircuitState.CLOSED
        assert upstream_invocations == i + 1

    # 5th consecutive failure trips circuit -> OPEN
    with pytest.raises((asyncio.TimeoutError, TimeoutError)):
        await broker.call_with_circuit_breaker(ExternalProviderKey.JIRA, _hanging_call)
    assert broker.get_circuit_state(ExternalProviderKey.JIRA) == CircuitState.OPEN
    assert upstream_invocations == 5

    # Subsequent calls while OPEN raise ConnectorCircuitOpenError in 0ms without calling upstream
    with pytest.raises(ConnectorCircuitOpenError) as cb_exc:
        await broker.call_with_circuit_breaker(ExternalProviderKey.JIRA, _hanging_call)
    assert cb_exc.value.is_degraded_fallback is True
    assert cb_exc.value.http_status is None
    assert upstream_invocations == 5

    # Advance clock 59s (< 60s cooldown) -> still OPEN
    clock.advance(59.0)
    assert broker.get_circuit_state(ExternalProviderKey.JIRA) == CircuitState.OPEN

    # Advance 1s more (total 60s) -> transitions to HALF_OPEN
    clock.advance(1.0)
    assert broker.get_circuit_state(ExternalProviderKey.JIRA) == CircuitState.HALF_OPEN

    # Failed probe in HALF_OPEN immediately re-opens circuit for another 60s
    async def _http_503_probe() -> httpx.Response:
        nonlocal upstream_invocations
        upstream_invocations += 1
        req = httpx.Request("GET", "https://api.atlassian.com/rest/api/3/issue/PROJ-1")
        return httpx.Response(503, request=req)

    with pytest.raises(httpx.HTTPStatusError):
        await broker.call_with_circuit_breaker(ExternalProviderKey.JIRA, _http_503_probe)
    assert upstream_invocations == 6
    assert broker.get_circuit_state(ExternalProviderKey.JIRA) == CircuitState.OPEN

    # Advance another 60s -> HALF_OPEN -> healthy probe closes circuit!
    clock.advance(60.0)
    assert broker.get_circuit_state(ExternalProviderKey.JIRA) == CircuitState.HALF_OPEN

    async def _healthy_probe() -> str:
        nonlocal upstream_invocations
        upstream_invocations += 1
        return "recovered_ok"

    res = await broker.call_with_circuit_breaker(ExternalProviderKey.JIRA, _healthy_probe)
    assert res == "recovered_ok"
    assert upstream_invocations == 7
    assert broker.get_circuit_state(ExternalProviderKey.JIRA) == CircuitState.CLOSED
    assert broker.get_circuit_transitions(ExternalProviderKey.JIRA) == (
        CircuitState.CLOSED,
        CircuitState.OPEN,
        CircuitState.HALF_OPEN,
        CircuitState.OPEN,
        CircuitState.HALF_OPEN,
        CircuitState.CLOSED,
    )


# ============================================================================
# 2. PmTrackerAdapter: Jira & Linear Lookup, Webhook Sync & Idempotent Outbox
# ============================================================================


@pytest.mark.asyncio
async def test_pm_tracker_jira_linear_lookup_webhook_sync_and_outbox(
    tmp_path: Path,
) -> None:
    clock = ManualSteppingClock(datetime(2026, 4, 15, 10, 0, 0, tzinfo=timezone.utc))
    vault_pool = SovereignVaultPool(
        tmp_path / "vaults",
        MASTER_KEY_32,
        clock=clock,
        schema_initializer=ensure_vault_schema,
    )
    vault_pool.provision_user_vault(
        tenant_id="acme",
        user_id=5,
        privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
        user_secret_salt_bytes=USER_SALT_32,
        created_at_utc=clock.now_utc(),
    )
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox" / "platform_outbox.db")

    def _pm_mock(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/rest/api/3/issue/PROJ-101" and request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "key": "PROJ-101",
                    "self": "https://acme.atlassian.net/browse/PROJ-101",
                    "fields": {
                        "summary": "Finalize Q2 GST Reconciliation",
                        "status": {"name": "In Progress"},
                        "assignee": {
                            "emailAddress": "dev@acme.in",
                            "displayName": "Dev Sharma",
                        },
                        "duedate": "2026-04-20",
                        "flagged": False,
                    },
                },
            )
        if path == "/rest/api/3/issue" and request.method == "POST":
            return httpx.Response(201, json={"key": "PROJ-202"})
        if path == "/graphql" and request.method == "POST":
            body = json.loads(request.content.decode("utf-8"))
            if "IssueById" in body["query"]:
                return httpx.Response(
                    200,
                    json={
                        "data": {
                            "issue": {
                                "identifier": "ENG-88",
                                "title": "Fix webhook retry backoff",
                                "url": "https://linear.app/acme/issue/ENG-88",
                                "dueDate": "2026-04-18",
                                "state": {"name": "In Review", "type": "started"},
                                "assignee": {"email": "sre@acme.in", "name": "SRE Lead"},
                                "labels": {"nodes": []},
                            }
                        }
                    },
                )
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(_pm_mock))
    try:
        broker = ExternalOAuthAndWebhookBroker(
            vault_pool=vault_pool,
            http_client=http_client,
            clock=clock,
        )
        await broker.upsert_user_oauth_account(
            tenant_id="acme",
            user_id=5,
            provider=ExternalProviderKey.JIRA,
            access_token="jira_tok_1",
            now_utc=clock.now_utc(),
        )
        await broker.upsert_user_oauth_account(
            tenant_id="acme",
            user_id=5,
            provider=ExternalProviderKey.LINEAR,
            access_token="linear_tok_1",
            now_utc=clock.now_utc(),
        )

        adapter = PmTrackerAdapter(
            oauth_broker=broker,
            vault_pool=vault_pool,
            http_client=http_client,
            outbox=outbox,
            clock=clock,
        )
        assert isinstance(adapter, PmTrackerPort)

        # 1. Jira & Linear ticket lookups
        jira_issue = await adapter.lookup_issue("acme", 5, ExternalProviderKey.JIRA, "PROJ-101")
        assert jira_issue is not None
        assert jira_issue.external_key == "PROJ-101"
        assert jira_issue.assignee_email == "dev@acme.in"

        lin_issue = await adapter.lookup_issue("acme", 5, ExternalProviderKey.LINEAR, "ENG-88")
        assert lin_issue is not None
        assert lin_issue.external_key == "ENG-88"
        assert lin_issue.status == "In Review"

        # 2. Idempotent 1-Tap commitment export to Outbox (`<= 9` words title + stripped quotes/Bcc)
        res1 = await adapter.create_or_comment_issue(
            "acme",
            5,
            ExternalProviderKey.JIRA,
            "PROJ",
            "Deliver revised vendor SLA redlines before Friday board review meeting extra words",
            "Please track this item.\n> Old quoted email history\nBcc: secret@board.in",
            commitment_id="cmt-501",
            assignee_email="dev@acme.in",
            due_date_utc=clock.now_utc() + timedelta(days=3),
        )
        res2 = await adapter.create_or_comment_issue(
            "acme",
            5,
            ExternalProviderKey.JIRA,
            "PROJ",
            "Deliver revised vendor SLA redlines before Friday board review meeting extra words",
            "Please track this item.\n> Old quoted email history\nBcc: secret@board.in",
            commitment_id="cmt-501",
            assignee_email="dev@acme.in",
            due_date_utc=clock.now_utc() + timedelta(days=3),
        )
        assert res1["outbox_item_id"] == "mo2_pm_jira_cmt-501"
        assert res2["outbox_item_id"] == "mo2_pm_jira_cmt-501"
        assert len(res1["title_short"].split()) <= 9

        pending = outbox.get_pending(app_id="mail_organizer")
        assert len(pending) == 1
        queued_payload = json.loads(pending[0]["payload_json"])
        assert "Old quoted email history" not in queued_payload["sanitized_context_snippet"]
        assert "secret@board.in" not in queued_payload["sanitized_context_snippet"]

        # Drain outbox payload via transmit_outbox_payload -> creates PROJ-202 & updates mo2_external_links
        tx_res = await adapter.transmit_outbox_payload(queued_payload)
        assert tx_res["external_key"] == "PROJ-202"

        # 3. Seed parent thread (in BRIEFING_WAITING) + commitment linked to PROJ-202 & ENG-88
        async with vault_pool.acquire_user_session("acme", 5, write=True) as handle:
            thr_repo = ThreadAndEventRepo(
                handle.session, vault_pool, handle.keys, clock=clock
            )
            atom_repo = SemanticAtomAndFactRepo(
                handle.session, vault_pool, handle.keys, clock=clock
            )
            cmt_repo = CommitmentAndOccasionRepo(
                handle.session, vault_pool, handle.keys, clock=clock
            )
            ext_repo = AttachmentAndExtLinkRepo(
                handle.session, vault_pool, handle.keys, clock=clock
            )

            thr_rec = thr_repo.upsert_thread(
                external_thread_id="gmail-thr-501",
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                ui_zone=UiZone.BRIEFING_WAITING,
                workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
                recipient_action=RecipientAction.DELEGATE_OR_CHASE,
                urgency_tier=UrgencyTier.NORMAL,
                subject="Vendor SLA Redlines",
                thread_id="thr-501",
            )
            ev_rec = thr_repo.append_event(
                thread_id=thr_rec.thread_id,
                external_msg_id="msg-501",
                root_claim_hash="hash501",
                direction=EventDirection.INBOUND,
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                occurred_at_utc=clock.now_utc(),
                raw_body="Need SLA redlines",
                normalized_text="Need SLA redlines",
                sparse_terms=("sla",),
                event_id="ev-501",
            )
            atom_repo.insert_atom(
                SemanticAtomDto(
                    atom_id="atom-501",
                    source_event_id=ev_rec.event_id,
                    dek_scope=DekScope.WORK,
                    atom_kind=AtomKind.COMMITMENT,
                    polarity=Polarity.AFFIRMED,
                    epistemic_status=EpistemicStatus.AUTHORITATIVE,
                    volatility_class=FactVolatility.DURABLE_CONTRACT,
                    memory_tier=MemoryTier.HOT_ACTIVE,
                    activation_score=1.0,
                    entity_slot_key="sla::redlines",
                    rev_current_value="Committed Friday",
                    citation_prose_atom="Dev committed SLA redlines",
                    evidence_quote_span="Need SLA redlines",
                    valid_from_utc=clock.now_utc(),
                )
            )
            cmt_repo.upsert_commitment(
                CommitmentDto(
                    commitment_id="cmt-501",
                    atom_id="atom-501",
                    thread_id="thr-501",
                    dek_scope=DekScope.WORK,
                    direction=CommitmentDirection.DELEGATED_WATCHING,
                    status=CommitmentStatus.COMMITTED,
                    polarity=Polarity.AFFIRMED,
                    deadline_type=DeadlineType.HARD_SLA,
                    counterparty_tz="Asia/Kolkata",
                    due_at_utc=datetime(2026, 4, 18, 17, 0, 0, tzinfo=timezone.utc),
                    title_short="Deliver revised vendor SLA redlines",
                    evidence_quote="Need SLA redlines",
                )
            )
            ext_repo.upsert_external_link(
                local_entity_type="COMMITMENT",
                local_entity_id="cmt-501",
                provider_key=ExternalProviderKey.LINEAR,
                external_key="ENG-88",
                external_url="https://linear.app/acme/issue/ENG-88",
                external_status="In Review",
            )

        # Webhook A: Jira PROJ-202 due date slips past linked commitment due_at_utc -> SLA_SLIP_OR_BLOCKED + ACTION_QUEUE!
        slip_sync = await adapter.apply_inbound_webhook_to_vault(
            "acme",
            5,
            ExternalProviderKey.JIRA,
            {
                "issue": {
                    "key": "PROJ-202",
                    "fields": {
                        "summary": "Deliver revised vendor SLA redlines",
                        "status": {"name": "In Progress"},
                        "duedate": "2026-04-25",
                        "flagged": False,
                    },
                }
            },
        )
        assert slip_sync is not None
        assert slip_sync.classification == PmDeltaClassification.SLA_SLIP_OR_BLOCKED
        assert "thr-501" in slip_sync.promoted_thread_ids

        async with vault_pool.acquire_user_session("acme", 5, write=False) as handle:
            action_threads = ThreadAndEventRepo(
                handle.session, vault_pool, handle.keys, clock=clock
            ).list_threads_by_zone(UiZone.ACTION_QUEUE)
            assert any(t.thread_id == "thr-501" for t in action_threads)

        # Webhook B: Linear ENG-88 transitions to Done -> ISSUE_COMPLETED -> FULFILLED + resolved_by_channel="LINEAR"
        done_sync = await adapter.apply_inbound_webhook_to_vault(
            "acme",
            5,
            ExternalProviderKey.LINEAR,
            {
                "data": {
                    "identifier": "ENG-88",
                    "title": "Fix webhook retry backoff",
                    "state": {"name": "Done"},
                }
            },
        )
        assert done_sync is not None
        assert done_sync.classification == PmDeltaClassification.ISSUE_COMPLETED
        async with vault_pool.acquire_user_session("acme", 5, write=False) as handle:
            cmts = CommitmentAndOccasionRepo(
                handle.session, vault_pool, handle.keys, clock=clock
            ).list_commitments_by_filter(thread_id="thr-501")
            assert len(cmts) == 1
            assert cmts[0].status == CommitmentStatus.FULFILLED
            assert cmts[0].resolved_by_channel == "LINEAR"
    finally:
        await http_client.aclose()
        await vault_pool.close_all_and_zero_ram()


# ============================================================================
# 3. CrmContextAdapter: Account/Deal Hydration & Hard HTTP 422 Bcc/Personal Block
# ============================================================================


@pytest.mark.asyncio
async def test_crm_context_hydration_cache_and_hard_422_bcc_personal_guard(
    tmp_path: Path,
) -> None:
    clock = ManualSteppingClock(datetime(2026, 5, 10, 9, 0, 0, tzinfo=timezone.utc))
    vault_pool = SovereignVaultPool(
        tmp_path / "vaults",
        MASTER_KEY_32,
        clock=clock,
        schema_initializer=ensure_vault_schema,
    )
    vault_pool.provision_user_vault(
        tenant_id="acme",
        user_id=9,
        privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
        user_secret_salt_bytes=USER_SALT_32,
        created_at_utc=clock.now_utc(),
    )
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox" / "crm_outbox.db")

    sf_lookup_calls = 0

    def _crm_mock(request: httpx.Request) -> httpx.Response:
        nonlocal sf_lookup_calls
        if request.url.path == "/services/data/v60.0/account-context":
            sf_lookup_calls += 1
            return httpx.Response(
                200,
                json={
                    "records": [
                        {
                            "Id": "001SF999",
                            "Name": " Bharat Heavy Logistics ",
                            "SLA__c": "Tier 1",
                            "Renewal_Date__c": "2026-08-01",
                            "Owner": {"Email": "ae@acme.in"},
                            "Opportunities": {
                                "records": [
                                    {
                                        "Id": "006DEAL1",
                                        "Name": "Enterprise Fleet Expansion",
                                        "Amount": 250000,
                                        "CurrencyIsoCode": "INR",
                                        "StageName": "Negotiation",
                                        "CloseDate": "2026-05-18",  # 8 days from now_utc (<= 14d!)
                                    }
                                ]
                            },
                        }
                    ]
                },
            )
        if request.url.path == "/services/data/v60.0/sobjects/Task" and request.method == "POST":
            return httpx.Response(201, json={"id": "00TSFNOTE1"})
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(_crm_mock))
    try:
        broker = ExternalOAuthAndWebhookBroker(
            vault_pool=vault_pool,
            http_client=http_client,
            clock=clock,
        )
        await broker.upsert_user_oauth_account(
            tenant_id="acme",
            user_id=9,
            provider=ExternalProviderKey.SALESFORCE,
            access_token="sf_access_token",
            now_utc=clock.now_utc(),
        )

        # Seed contact in mo2_contacts to verify 4h encrypted vault caching
        async with vault_pool.acquire_user_session("acme", 9, write=True) as handle:
            ContactAndIdentityRepo(
                handle.session, vault_pool, handle.keys, clock=clock
            ).upsert_contact(
                handle="vp@bharatlogistics.in",
                display_name="Vikram VP",
                relationship_tier=RelationshipTier.VIP,
            )

        crm = CrmContextAdapter(
            oauth_broker=broker,
            vault_pool=vault_pool,
            http_client=http_client,
            outbox=outbox,
            clock=clock,
        )
        assert isinstance(crm, CrmProviderPort)
        assert isinstance(crm, CrmContextPort)

        # 1. Account/Deal hydration + vip_deal_boost (closes in 8d <= 14d) + 4h vault cache
        ctx1 = await crm.lookup_account_and_open_deals(
            "acme", 9, ExternalProviderKey.SALESFORCE, "vp@bharatlogistics.in"
        )
        assert ctx1 is not None
        assert ctx1["sla_tier"] == "Tier 1"
        assert ctx1["is_vip_tier"] is True
        assert ctx1["open_deal_amount"] == 250000.0
        assert ctx1["vip_deal_boost"] is True
        assert ctx1["account_owner_email"] == "ae@acme.in"
        assert sf_lookup_calls == 1

        # Within 4h (advance 2h) -> served from encrypted mo2_contacts cache (`0` extra HTTP calls)
        clock.advance(2 * 3600.0)
        ctx2 = await crm.lookup_account_and_open_deals(
            "acme", 9, ExternalProviderKey.SALESFORCE, "vp@bharatlogistics.in"
        )
        assert ctx2 is not None
        assert sf_lookup_calls == 1

        # Advance past 4h TTL -> refreshes from upstream
        clock.advance(2 * 3600.0 + 10.0)
        _ = await crm.lookup_account_and_open_deals(
            "acme", 9, ExternalProviderKey.SALESFORCE, "vp@bharatlogistics.in"
        )
        assert sf_lookup_calls == 2

        # 2. Hard HTTP 422 Privacy Guards (`PERSONAL`, `Bcc:`, and non-CLIENT/VIP tier)
        with pytest.raises(CrmExportPrivacyBlockedError) as exc_personal:
            await crm.append_approved_deal_note(
                "acme",
                9,
                ExternalProviderKey.SALESFORCE,
                "006DEAL1",
                "Private medical appointment note",
                DekScope.PERSONAL,
                relationship_tier=RelationshipTier.VIP,
            )
        assert exc_personal.value.http_status == 422

        with pytest.raises(CrmExportPrivacyBlockedError) as exc_bcc_flag:
            await crm.append_approved_deal_note(
                "acme",
                9,
                ExternalProviderKey.SALESFORCE,
                "006DEAL1",
                "Confidential investor note",
                DekScope.WORK,
                is_bcc_recipient=True,
                relationship_tier=RelationshipTier.VIP,
            )
        assert exc_bcc_flag.value.http_status == 422

        with pytest.raises(CrmExportPrivacyBlockedError) as exc_bcc_hdr:
            await crm.append_approved_deal_note(
                "acme",
                9,
                ExternalProviderKey.SALESFORCE,
                "006DEAL1",
                "Bcc: auditor@firm.in\nSummary of pricing terms",
                DekScope.WORK,
                relationship_tier=RelationshipTier.CLIENT,
            )
        assert exc_bcc_hdr.value.http_status == 422

        with pytest.raises(CrmExportPrivacyBlockedError) as exc_staff:
            await crm.append_approved_deal_note(
                "acme",
                9,
                ExternalProviderKey.SALESFORCE,
                "006DEAL1",
                "Internal staff banter",
                DekScope.WORK,
                relationship_tier=RelationshipTier.STAFF,
            )
        assert exc_staff.value.http_status == 422

        # Zero outbox items must have been enqueued by any blocked call!
        assert outbox.get_pending(app_id="mail_organizer") == []

        # 3. Permitted WORK + non-Bcc + VIP note enqueues cleanly to PlatformOutboxQueue
        note_item_id = await crm.append_approved_deal_note(
            "acme",
            9,
            ExternalProviderKey.SALESFORCE,
            "006DEAL1",
            "Approved commercial summary: INR 2,50,000 confirmed for May 18.",
            DekScope.WORK,
            relationship_tier=RelationshipTier.VIP,
            idempotency_key="dealnote-1",
        )
        assert note_item_id == "mo2_crm_salesforce_dealnote-1"
        pending_crm = outbox.get_pending(app_id="mail_organizer")
        assert len(pending_crm) == 1
        remote_id = await crm.transmit_outbox_note(json.loads(pending_crm[0]["payload_json"]))
        assert remote_id == "00TSFNOTE1"
    finally:
        await http_client.aclose()
        await vault_pool.close_all_and_zero_ram()


# ============================================================================
# 4. CloudDriveResolver: Docs/Sheets PDF/XLSX Export, HTTP 403 & Outbound ACL Check
# ============================================================================


@pytest.mark.asyncio
async def test_cloud_drive_resolver_exports_403_fallback_and_outbound_acl_check(
    tmp_path: Path,
) -> None:
    clock = ManualSteppingClock(datetime(2026, 5, 20, 11, 0, 0, tzinfo=timezone.utc))
    vault_pool = SovereignVaultPool(
        tmp_path / "vaults",
        MASTER_KEY_32,
        clock=clock,
        schema_initializer=ensure_vault_schema,
    )
    vault_pool.provision_user_vault(
        tenant_id="acme",
        user_id=3,
        privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
        user_secret_salt_bytes=USER_SALT_32,
        created_at_utc=clock.now_utc(),
    )

    sample_pdf = _make_sample_pdf_bytes("Pricing Proposal v3")
    sample_xlsx = _make_sample_xlsx_bytes()
    observed_methods: list[tuple[str, str]] = []

    def _drive_mock(request: httpx.Request) -> httpx.Response:
        observed_methods.append((request.method, request.url.path))
        path = request.url.path
        mime_q = request.url.params.get("mimeType", "")

        # Forbidden doc -> HTTP 403
        if "DOC_SECRET_403" in path:
            return httpx.Response(403, json={"error": {"code": 403, "message": "Forbidden"}})

        # Google Sheet metadata + XLSX/PDF export
        if path == "/drive/v3/files/SHEET_Q2_99":
            return httpx.Response(
                200,
                json={
                    "id": "SHEET_Q2_99",
                    "name": "Q2_Pricing_Model",
                    "mimeType": "application/vnd.google-apps.spreadsheet",
                    "headRevisionId": "rev-42",
                },
            )
        if path == "/drive/v3/files/SHEET_Q2_99/export":
            if "spreadsheetml" in mime_q:
                return httpx.Response(200, content=sample_xlsx)
            if mime_q == "application/pdf":
                return httpx.Response(200, content=sample_pdf)

        # Google Doc metadata + export + internal-only permissions
        if path == "/drive/v3/files/DOC_INTERNAL_1":
            return httpx.Response(
                200,
                json={
                    "id": "DOC_INTERNAL_1",
                    "name": "Internal_Contract_Draft",
                    "mimeType": "application/vnd.google-apps.document",
                    "headRevisionId": "rev-7",
                },
            )
        if path == "/drive/v3/files/DOC_INTERNAL_1/export":
            if mime_q == "application/pdf":
                return httpx.Response(200, content=sample_pdf)
            return httpx.Response(200, content=b"Approved clause 4.2 text")
        if path == "/drive/v3/files/DOC_INTERNAL_1/permissions":
            return httpx.Response(
                200,
                json={
                    "permissions": [
                        {"id": "p1", "type": "domain", "role": "reader", "domain": "acme.in"},
                        {
                            "id": "p2",
                            "type": "user",
                            "role": "writer",
                            "emailAddress": "counsel@partner.in",
                        },
                    ]
                },
            )
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(_drive_mock))
    try:
        broker = ExternalOAuthAndWebhookBroker(
            vault_pool=vault_pool,
            http_client=http_client,
            clock=clock,
        )
        await broker.upsert_user_oauth_account(
            tenant_id="acme",
            user_id=3,
            provider=ExternalProviderKey.GOOGLE_DRIVE,
            access_token="gdrive_user_tok",
            now_utc=clock.now_utc(),
        )

        # Seed thread & event so ATTACH_EXPORTED_PDF_COPY can persist into mo2_attachment_vault
        async with vault_pool.acquire_user_session("acme", 3, write=True) as handle:
            thr_repo = ThreadAndEventRepo(
                handle.session, vault_pool, handle.keys, clock=clock
            )
            thr_repo.upsert_thread(
                external_thread_id="g-thr-3",
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                ui_zone=UiZone.ACTION_QUEUE,
                workflow_state=ThreadWorkflowState.NEEDS_DECISION,
                recipient_action=RecipientAction.REVIEW_DOCUMENT,
                urgency_tier=UrgencyTier.HIGH,
                subject="Proposal Review",
                thread_id="thr-3",
            )
            thr_repo.append_event(
                thread_id="thr-3",
                external_msg_id="g-msg-3",
                root_claim_hash="h3",
                direction=EventDirection.INBOUND,
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                occurred_at_utc=clock.now_utc(),
                raw_body="See links",
                normalized_text="See links",
                sparse_terms=("links",),
                event_id="ev-3",
            )

        resolver = CloudDriveResolver(
            oauth_broker=broker,
            vault_pool=vault_pool,
            http_client=http_client,
            clock=clock,
        )
        assert isinstance(resolver, CloudDrivePort)

        # 1. Link extraction across Google Docs/Sheets/Drive, SharePoint, OneDrive
        prose = (
            "Please review https://docs.google.com/spreadsheets/d/SHEET_Q2_99/edit "
            "and https://docs.google.com/document/d/DOC_INTERNAL_1/edit "
            "plus https://acme.sharepoint.com/:x:/s/ops/Ea123 and https://1drv.ms/b/s!Abc99."
        )
        links = extract_cloud_drive_links(prose)
        assert [lnk.provider_key for lnk in links] == [
            ExternalProviderKey.GOOGLE_DRIVE,
            ExternalProviderKey.GOOGLE_DRIVE,
            ExternalProviderKey.SHAREPOINT,
            ExternalProviderKey.ONEDRIVE,
        ]

        # 2. Native Google Sheet metadata + XLSX & PDF export + revision mismatch detection
        sheet_url = "https://docs.google.com/spreadsheets/d/SHEET_Q2_99/edit"
        sheet_meta = await resolver.resolve_link_metadata_and_delta(
            "acme", 3, sheet_url, previous_revision_id="rev-41"
        )
        assert sheet_meta["access_denied"] is False
        assert sheet_meta["export_mime_type"] == (
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        )
        assert sheet_meta["exported_bytes"] == sample_xlsx
        assert sheet_meta["revision_changed"] is True
        assert (
            sheet_meta["ambiguity_reason"]
            == SenderAmbiguityReason.ATTACHMENT_REVISION_MISMATCH.value
        )

        xlsx_direct = await resolver.export_link_as_xlsx_bytes("acme", 3, sheet_url)
        assert xlsx_direct == sample_xlsx

        # Export & persist PDF snapshot into mo2_attachment_vault (`ATTACH_EXPORTED_PDF_COPY`)
        doc_url = "https://docs.google.com/document/d/DOC_INTERNAL_1/edit"
        att_dto, pdf_raw = await resolver.export_and_persist_pdf_copy(
            tenant_id="acme",
            user_id=3,
            url=doc_url,
            source_event_id="ev-3",
        )
        assert pdf_raw == sample_pdf
        assert att_dto.source_kind == AttachmentSourceKind.GDRIVE
        assert att_dto.mime_type == "application/pdf"
        async with vault_pool.acquire_user_session("acme", 3, write=False) as handle:
            persisted_blob = AttachmentAndExtLinkRepo(
                handle.session, vault_pool, handle.keys, clock=clock
            ).get_attachment_blob(att_dto.vault_file_id)
            assert persisted_blob == sample_pdf

        # 3. HTTP 403 unreadable link -> structured SENDER_AMBIGUITY / CLOUD_LINK_NO_ACCESS
        denied = await resolver.resolve_link_metadata_and_delta(
            "acme", 3, "https://docs.google.com/document/d/DOC_SECRET_403/edit"
        )
        assert denied["access_denied"] is True
        assert denied["http_status"] == 403
        assert denied["gap_class"] == GapClass.SENDER_AMBIGUITY.value
        assert denied["ambiguity_reason"] == SenderAmbiguityReason.CLOUD_LINK_NO_ACCESS.value

        # 4. Outbound recipient ACL check (`unshared_cloud_link_warning` + HTTP 422 block option)
        ok_internal, missing_internal = await resolver.check_external_recipient_read_acl(
            "acme", 3, doc_url, ["colleague@acme.in", "counsel@partner.in"]
        )
        assert ok_internal is True
        assert missing_internal == []

        acl_report = await resolver.inspect_outbound_links_acl(
            "acme",
            3,
            f"Sharing draft: {doc_url}",
            ["colleague@acme.in", "buyer@external-corp.com"],
        )
        assert acl_report.unshared_cloud_link_warning is True
        assert acl_report.unshared_drive_urls == (doc_url,)
        assert acl_report.unshared_recipients_by_url[doc_url] == ("buyer@external-corp.com",)

        with pytest.raises(UnsharedExternalLinkBlockedError) as acl_exc:
            await resolver.inspect_outbound_links_acl(
                "acme",
                3,
                f"Sharing draft: {doc_url}",
                ["buyer@external-corp.com"],
                selected_action=UnsharedLinkAction.BLOCK_AWAITING_CHOICE,
                enforce_block=True,
            )
        assert acl_exc.value.http_status == 422

        # Strictly read-only: ZERO POST/PUT/PATCH/DELETE calls against Drive API!
        assert all(method == "GET" for method, _ in observed_methods)
    finally:
        await http_client.aclose()
        await vault_pool.close_all_and_zero_ram()


# ============================================================================
# 5. KnowledgeWikiSyncAdapter: TenantKnowledgeDEK, Pre-Ranking ACLs & Staleness
# ============================================================================


@pytest.mark.asyncio
async def test_knowledge_wiki_sync_tenant_encryption_acl_isolation_and_staleness(
    tmp_path: Path,
) -> None:
    clock = ManualSteppingClock(datetime(2026, 7, 1, 10, 0, 0, tzinfo=timezone.utc))
    session_factory, tenant_engine = _make_tenant_session_factory(tmp_path / "wiki_plane_b1.db")
    tenant_svc = TenantOrgAndKnowledgeService(
        MASTER_KEY_32,
        clock=clock,
        session_factory=session_factory,
    )

    await tenant_svc.upsert_connector_config(
        "acme",
        TenantConnectorConfigDto(
            config_id="cfg-conf-k1",
            tenant_id="acme",
            provider_key=ExternalProviderKey.CONFLUENCE,
            category=ExternalCategory.KNOWLEDGE_WIKI,
            base_url="https://acme.atlassian.net/wiki",
            auth_mode=ConnectorAuthMode.SERVICE_PAT,
            client_secret="ATATT_confluence_k1_pat",
        ),
    )
    await tenant_svc.upsert_connector_config(
        "acme",
        TenantConnectorConfigDto(
            config_id="cfg-notion-k1",
            tenant_id="acme",
            provider_key=ExternalProviderKey.NOTION,
            category=ExternalCategory.KNOWLEDGE_WIKI,
            base_url="https://api.notion.com/v1",
            auth_mode=ConnectorAuthMode.SERVICE_PAT,
            client_secret="ntn_workspace_secret_pat",
        ),
    )

    long_finance_policy = " ".join(
        [f"Finance wire approval matrix requires CFO dual signoff above INR 10L clause {i}." for i in range(90)]
    )

    def _wiki_mock(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/wiki/api/v2/pages":
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "id": "conf-fin-1",
                            "title": "Enterprise Wire Transfer Approval SOP",
                            "status": "current",
                            "body": {"storage": {"value": f"<p>{long_finance_policy}</p>"}},
                            "restrictions": {
                                "allowed_depts": ["finance"],
                                "allowed_roles": ["cfo", "finance_manager"],
                            },
                            "version": {"createdAt": "2026-06-15T09:00:00Z"},
                            "_links": {"webui": "/spaces/FIN/pages/conf-fin-1"},
                        },
                        {
                            "id": "conf-eng-fresh",
                            "title": "Production Incident Escalation Runbook",
                            "status": "current",
                            "body": {
                                "storage": {
                                    "value": "<h1>Incident Runbook</h1><p>Page PagerDuty P1 within 15 minutes for customer outage.</p>"
                                }
                            },
                            "restrictions": {
                                "allowed_depts": ["engineering"],
                                "allowed_roles": ["*"],
                            },
                            "version": {"createdAt": "2026-06-20T09:00:00Z"},
                            "_links": {"webui": "/spaces/ENG/pages/conf-eng-fresh"},
                        },
                        {
                            "id": "conf-eng-stale",
                            "title": "Legacy Incident Escalation Runbook 2024",
                            "status": "current",
                            "body": {
                                "storage": {
                                    "value": "<p>Page PagerDuty P1 within 15 minutes using legacy bridge.</p>"
                                }
                            },
                            "restrictions": {
                                "allowed_depts": ["engineering"],
                                "allowed_roles": ["*"],
                            },
                            # > 365 days older than 2026-07-01!
                            "version": {"createdAt": "2025-05-01T09:00:00Z"},
                            "_links": {"webui": "/spaces/ENG/pages/conf-eng-stale"},
                        },
                    ],
                    "next_cursor": "conf_cur_2",
                },
            )
        if request.url.path == "/v1/search" and request.method == "POST":
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "id": "notion-draft-1",
                            "archived": False,
                            "url": "https://www.notion.so/Draft-Pricing-Playbook",
                            "last_edited_time": "2026-06-28T10:00:00Z",
                            "properties": {
                                "Name": {
                                    "title": [{"plain_text": "[DRAFT] Unapproved Pricing Playbook"}]
                                },
                                "Status": {"status": {"name": "Draft"}},
                                "Department": {"multi_select": [{"name": "sales"}]},
                            },
                            "blocks": [
                                {
                                    "type": "paragraph",
                                    "paragraph": {
                                        "rich_text": [
                                            {"plain_text": "Experimental 40% discount tier."}
                                        ]
                                    },
                                }
                            ],
                        },
                        {
                            "id": "notion-arch-2",
                            "archived": True,
                            "url": "https://www.notion.so/Archived-Holiday-Policy",
                            "last_edited_time": "2026-06-01T10:00:00Z",
                            "properties": {
                                "Name": {"title": [{"plain_text": "2023 Holiday Policy"}]},
                            },
                            "plain_text": "Old archived holiday carry-forward rules.",
                        },
                    ],
                    "has_more": False,
                    "next_cursor": None,
                },
            )
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(_wiki_mock))
    try:
        broker = ExternalOAuthAndWebhookBroker(
            tenant_service=tenant_svc,
            http_client=http_client,
            clock=clock,
        )
        emb_adapter = GatewayEmbeddingAdapter(
            bridge=MediaAndEmbeddingBridge(sovereignty_mode=SovereigntyMode.LOCAL_AIRGAPPED),
            sovereignty_mode=SovereigntyMode.LOCAL_AIRGAPPED,
            clock=clock,
        )
        wiki = KnowledgeWikiSyncAdapter(
            oauth_broker=broker,
            tenant_service=tenant_svc,
            embedding_adapter=emb_adapter,
            http_client=http_client,
            clock=clock,
        )
        assert isinstance(wiki, KnowledgeWikiPort)

        # 1. Sync Confluence pages (multi-chunk <= 450t + >365d staleness detection)
        conf_chunks, next_cur = await wiki.sync_incremental_pages(
            "acme", None, ExternalProviderKey.CONFLUENCE, None
        )
        assert next_cur == "conf_cur_2"
        assert len(conf_chunks) >= 4  # long finance SOP split into >= 2 chunks + 2 eng pages

        fin_chunks = [c for c in conf_chunks if c.external_doc_id == "conf-fin-1"]
        assert len(fin_chunks) >= 2
        for fc in fin_chunks:
            assert fc.allowed_depts == ("finance",)
            assert fc.allowed_roles == ("cfo", "finance_manager")
            assert fc.is_archived_or_draft is False
            assert len(fc.embedding_bytes) == 256 * 4
            vec = np.frombuffer(fc.embedding_bytes, dtype=np.float32)
            assert abs(float(np.linalg.norm(vec)) - 1.0) < 1e-5

        stale_eng = [c for c in conf_chunks if c.external_doc_id == "conf-eng-stale"]
        assert len(stale_eng) == 1
        assert stale_eng[0].is_archived_or_draft is True  # > 365d old!

        # 2. Sync Notion pages (`[DRAFT]` + `archived=True` both flagged `is_archived_or_draft=True`)
        notion_chunks, notion_cur = await wiki.sync_incremental_pages(
            "acme", None, ExternalProviderKey.NOTION, None
        )
        assert notion_cur is None
        assert len(notion_chunks) == 2
        assert all(nc.is_archived_or_draft is True for nc in notion_chunks)

        # 3. Verify raw Plane B1 SQLite rows are encrypted under TenantKnowledgeDEK (`MO2T:v1:K:` / `MO2TB\x01K`)
        with tenant_engine.connect() as raw_conn:
            raw_rows = raw_conn.execute(
                text(
                    "SELECT doc_title_enc, chunk_text_enc, embedding_enc "
                    "FROM mo2_tenant_knowledge_chunks"
                )
            ).fetchall()
            assert len(raw_rows) == len(conf_chunks) + len(notion_chunks)
            for t_enc, c_enc, e_enc in raw_rows:
                assert str(t_enc).startswith("MO2T:v1:K:")
                assert str(c_enc).startswith("MO2T:v1:K:")
                assert bytes(e_enc).startswith(b"MO2TB\x01K")
                assert "PagerDuty" not in str(c_enc)
                assert "CFO dual signoff" not in str(c_enc)

        # 4. Pre-ranking dept/role ACL isolation: engineering user MUST NOT see finance SOP!
        eng_hits = await wiki.query_permitted_wiki_chunks(
            "acme",
            user_dept="engineering",
            user_role="sre",
            query_text="CFO dual signoff wire approval PagerDuty incident",
            top_k=10,
        )
        eng_doc_ids = [h.external_doc_id for h in eng_hits]
        assert "conf-fin-1" not in eng_doc_ids
        assert "notion-draft-1" not in eng_doc_ids  # sales-only
        assert "conf-eng-fresh" in eng_doc_ids
        # Authoritative fresh runbook MUST rank ahead of >365d stale runbook & archived policy!
        assert eng_hits[0].external_doc_id == "conf-eng-fresh"
        assert eng_hits[0].is_archived_or_draft is False

        # Finance CFO user retrieves finance SOP chunks cleanly
        fin_hits = await wiki.query_permitted_wiki_chunks(
            "acme",
            user_dept="finance",
            user_role="cfo",
            query_text="wire approval matrix CFO dual signoff",
            top_k=5,
        )
        assert any(h.external_doc_id == "conf-fin-1" for h in fin_hits)
        assert all(h.external_doc_id != "conf-eng-fresh" for h in fin_hits)
    finally:
        await http_client.aclose()
        tenant_engine.dispose()


# ============================================================================
# 6. Package-Wide AST Gate: 6-Level Import DAG, Zero Vendor SDKs & Clock Law
# ============================================================================


def test_pass3b_ast_import_dag_zero_vendor_sdks_and_zero_datetime_now() -> None:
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

    expected_pass3b_files = [
        PACKAGE_ROOT / "platform_ext" / "oauth_webhook_broker.py",
        PACKAGE_ROOT / "adapters" / "pm_tracker_adapter.py",
        PACKAGE_ROOT / "adapters" / "crm_context_adapter.py",
        PACKAGE_ROOT / "adapters" / "cloud_drive_resolver.py",
        PACKAGE_ROOT / "adapters" / "knowledge_wiki_sync.py",
    ]
    for req_file in expected_pass3b_files:
        assert req_file.is_file(), f"Missing Pass 3B module: {req_file}"

    py_files = sorted(PACKAGE_ROOT.rglob("*.py"))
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
