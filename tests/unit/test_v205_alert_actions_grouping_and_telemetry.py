# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Offline verification suite for `v2.0.5` alert actions, card redesign, grouping, and telemetry."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from core_platform.app.auth.jwt_utils import create_jwt_token
from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    BallInCourt,
    CardKind,
    ChannelKind,
    DekScope,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EventDirection,
    LearningMode,
    OwnerActionKind,
    RecipientAction,
    RelationshipTier,
    SnoozePreset,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.cognition.jev_question_specs import has_obligation_or_question_signal
from mail_organizer_v1.cognition.llm_schema_adapter import DeterministicOfflineInferenceAdapter
from mail_organizer_v1.contracts.envelopes import RawIngressEnvelope, StagedDraftDto
from mail_organizer_v1.contracts.errors import VaultIntegrityOrTamperError
from mail_organizer_v1.orchestrator.async_enrichment_worker import AsyncEnrichmentWorker
from mail_organizer_v1.domain.triage_decision_policy import (
    classify_card_kind,
    compute_snooze_resurface_utc,
    evaluate_triage_policy,
    extract_alert_timeline_steps,
    extract_safe_source_url,
    group_similar_threads,
)
from mail_organizer_v1.orchestrator.poller_daemon import PollerDaemon
from mail_organizer_v1.plugin import MailOrganizerApplication, MailOrganizerContainer
from mail_organizer_v1.storage.repositories import (
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    OwnerActionEventRepo,
    ThreadAndEventRepo,
)
from mail_organizer_v1.surfaces import (
    ADMIN_APP_PREFIX,
    create_desktop_and_admin_router,
    create_mobile_card_router,
)

FIXED_NOW = datetime(2026, 9, 10, 9, 30, 0, tzinfo=timezone.utc)


def _auth_headers(
    *,
    principal_id: str = "user_101",
    roles: list[str] | None = None,
    tenant_id: str = "tenant_v205",
    csrf_token: str | None = None,
) -> dict[str, str]:
    tok = create_jwt_token(
        principal_id=principal_id,
        roles=roles if roles is not None else ["inbox_user"],
        permitted_apps=["mail_organizer"],
        tenant_id=tenant_id,
    )
    hdrs = {"Authorization": f"Bearer {tok}"}
    if csrf_token is not None:
        hdrs["X-CSRF-Token"] = csrf_token
    return hdrs


def _make_noop_mail_port() -> Any:
    class _NoopMailPort:
        async def fetch_send_as_aliases(self, tenant_id: str, user_id: int) -> tuple[str, ...]:
            _ = (tenant_id, user_id)
            return ("owner@acme.example",)

        async def has_external_sent_reply_since(
            self,
            tenant_id: str,
            user_id: int,
            external_thread_id: str,
            since_utc: datetime,
        ) -> bool:
            _ = (tenant_id, user_id, external_thread_id, since_utc)
            return False

    return _NoopMailPort()


def test_v205_pure_domain_helpers_card_kind_grouping_snooze_and_safe_source_url() -> None:
    """Verify `classify_card_kind`, `group_similar_threads`, snooze presets, and safe URL extraction."""
    # 1. Card kind classification (`PROC-U06`)
    assert (
        classify_card_kind(
            ui_zone=UiZone.ACTION_QUEUE,
            draft_eligible=False,
            sender_is_automated=True,
            series_key="cloud_spend_cap",
        )
        == CardKind.ALERT
    )
    assert (
        classify_card_kind(
            ui_zone=UiZone.ACTION_QUEUE,
            draft_eligible=True,
            sender_is_automated=False,
        )
        == CardKind.REPLY
    )
    assert (
        classify_card_kind(
            ui_zone=UiZone.BRIEFING_WAITING,
            draft_eligible=True,
            sender_is_automated=False,
        )
        == CardKind.INFO
    )
    assert OwnerActionKind.DONE.value == "DONE"
    assert LearningMode.OFF.value == "OFF"
    assert LearningMode.SHADOW.value == "SHADOW"

    # 2. Snooze timestamps (Asia/Kolkata +05:30 = 330 min default)
    # 15:00 IST (09:30 UTC) -> TODAY_1800 = 18:00 IST (12:30 UTC)
    today_resurface = compute_snooze_resurface_utc(FIXED_NOW, SnoozePreset.TODAY_1800)
    assert today_resurface == datetime(2026, 9, 10, 12, 30, 0, tzinfo=timezone.utc)
    # 19:00 IST (13:30 UTC) -> TODAY_1800 rolls to tomorrow 18:00 IST (2026-09-11 12:30 UTC)
    late_now = datetime(2026, 9, 10, 13, 30, 0, tzinfo=timezone.utc)
    assert compute_snooze_resurface_utc(late_now, SnoozePreset.TODAY_1800) == datetime(
        2026, 9, 11, 12, 30, 0, tzinfo=timezone.utc
    )
    assert compute_snooze_resurface_utc(FIXED_NOW, SnoozePreset.TOMORROW_0900) == datetime(
        2026, 9, 11, 3, 30, 0, tzinfo=timezone.utc
    )
    # FIXED_NOW is Thursday 2026-09-10 -> Next Monday is 2026-09-14 09:00 IST (03:30 UTC)
    assert compute_snooze_resurface_utc(FIXED_NOW, SnoozePreset.NEXT_MONDAY_0900) == datetime(
        2026, 9, 14, 3, 30, 0, tzinfo=timezone.utc
    )

    # 3. Allowlisted HTTPS source URL extraction blocks phish/http/unsubscribe
    body_phish = (
        "Unsubscribe: https://cloudplatform-noreply.example/unsubscribe?id=1 "
        "Evil http: http://console.cloud.google.com/billing "
        "Lookalike: https://console.cloud.google.com.evil.example/steal "
        "Valid: https://console.cloud.google.com/billing/projects/demo-123"
    )
    url, label = extract_safe_source_url(
        body_phish,
        sender_handle="cloudplatform-noreply@provider.example",
        external_thread_id="19b90011223344",
    )
    assert url == "https://console.cloud.google.com/billing/projects/demo-123"
    assert "Google Cloud" in label

    # Fallback cleanly to Gmail thread URL when only hostile/third-party URLs exist
    fb_url, fb_label = extract_safe_source_url(
        "Click http://plain.example/x or https://unknown-tracker.example/c",
        sender_handle="alerts@bank.example",
        external_thread_id="19b900abcdef12",
    )
    assert fb_url == "https://mail.google.com/mail/u/0/#all/19b900abcdef12"
    assert "Gmail" in fb_label

    # 4. Monotonic timeline steps + series grouping
    steps = extract_alert_timeline_steps(
        [
            "50% of spend cap amount reached",
            "80% of spend cap amount reached",
            "Service paused: 100% of spend cap amount reached",
        ]
    )
    assert steps == ("50% spend cap", "80% spend cap", "100% paused")

    class _FakeThread:
        def __init__(self, tid: str, subj: str, upd: datetime, meta: dict[str, Any]) -> None:
            self.thread_id = tid
            self.subject = subj
            self.updated_at_utc = upd
            self.overlay_meta = meta

    groups = group_similar_threads(
        [
            _FakeThread(
                "t50",
                "50% spend cap",
                FIXED_NOW - timedelta(hours=2),
                {"series_key": "cloud_spend_cap", "series_superseded_by": "t100"},
            ),
            _FakeThread(
                "t100",
                "100% spend cap",
                FIXED_NOW,
                {"series_key": "cloud_spend_cap", "series_member_count": 2},
            ),
        ]
    )
    assert len(groups) == 1
    assert groups[0].lead.thread_id == "t100"
    assert groups[0].member_count == 2
    assert [m.thread_id for m in groups[0].members] == ["t100", "t50"]


@pytest.mark.asyncio
async def test_v205_owner_action_event_repo_zero_plaintext_and_aad(tmp_path: Path) -> None:
    """Verify `mo2_owner_action_events` encrypts snapshots with AAD and stores zero raw PII."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    vault_dir = Path(tmp_path) / "vaults_repo"
    container = MailOrganizerContainer.create_sqlite_test_container(
        vault_dir,
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container.ensure_user_vault("t_repo", 7)

    async with container.vault_pool.acquire_user_session("t_repo", 7, write=True) as h:
        ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock).upsert_thread(
            external_thread_id="ext_secret_1",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.HIGH,
            subject="TopSecretProjectInvoice",
            thread_id="thr_secret_1",
            now_utc=FIXED_NOW,
        )
        repo = OwnerActionEventRepo(h.session, container.cipher, h.keys, clock=clock)
        rec = repo.record_action(
            thread_id="thr_secret_1",
            action_kind=OwnerActionKind.DONE,
            card_kind=CardKind.ALERT,
            surface="mobile",
            sender_handle="SensitiveAlerts@billing-provider.example",
            series_key="cloud_spend_cap",
            time_to_action_ms=2450,
            feature_snapshot={"subject": "TopSecretProjectInvoice", "amount": 9500},
            event_id="oa_fixed_1",
        )
        assert rec.action_kind == OwnerActionKind.DONE
        assert rec.domain_hmac != ""
        assert "billing-provider" not in rec.domain_hmac

        listed = repo.list_events(limit=10)
        assert len(listed) == 1
        assert listed[0].feature_snapshot["subject"] == "TopSecretProjectInvoice"
        assert repo.count_events() == 1

    # Inspect raw SQLite bytes for zero plaintext leakage and confirm AAD binds event_id
    db_files = [p for p in vault_dir.rglob("vault.db") if p.is_file()]
    assert db_files, f"Expected vault.db under {vault_dir}"
    db_path = db_files[0]
    conn = sqlite3.connect(str(db_path))
    row = conn.execute(
        "SELECT event_id, domain_hmac, feature_snapshot_enc FROM mo2_owner_action_events"
    ).fetchone()
    conn.close()
    assert row is not None
    raw_blob = repr(row)
    assert "TopSecretProjectInvoice" not in raw_blob
    assert "SensitiveAlerts" not in raw_blob
    assert "billing-provider" not in raw_blob

    # Mutate primary key `event_id` in raw SQLite -> AAD mismatch must raise VaultIntegrityOrTamperError
    conn = sqlite3.connect(str(db_path))
    conn.execute("UPDATE mo2_owner_action_events SET event_id = 'oa_tampered_1' WHERE event_id = 'oa_fixed_1'")
    conn.commit()
    conn.close()

    with pytest.raises(VaultIntegrityOrTamperError):
        async with container.vault_pool.acquire_user_session("t_repo", 7, write=False) as h_tamper:
            OwnerActionEventRepo(h_tamper.session, container.cipher, h_tamper.keys, clock=clock).list_events()


@pytest.mark.asyncio
async def test_v205_mobile_alert_vs_reply_ui_actions_telemetry_and_open_source(tmp_path: Path) -> None:
    """End-to-end mobile routes test for ALERT vs REPLY UI, Done/Snooze/Not-Needed/Open-Source & Poller wake."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / "vaults_mobile",
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container.ensure_user_vault("t_mob", 4)
    app_core = MailOrganizerApplication(container=container)
    card_svc = app_core.card_service

    api = FastAPI()
    api.include_router(create_mobile_card_router(card_svc))
    client = TestClient(api)

    async with container.vault_pool.acquire_user_session("t_mob", 4, write=True) as h:
        t_repo = ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock)
        ContactAndIdentityRepo(h.session, container.cipher, h.keys, clock=clock).upsert_contact(
            handle="cloudplatform-noreply@provider.example",
            display_name="Cloud Alerts",
            relationship_tier=RelationshipTier.VENDOR,
            now_utc=FIXED_NOW,
        )

        # Lead ALERT thread (series with folded 50% and 80% siblings)
        thr_alert = t_repo.upsert_thread(
            external_thread_id="19b90011223344",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.CRITICAL_CUTOFF,
            subject="Service paused: 100% of spend cap reached",
            card_summary="Billing cap hit 100% and API access paused.",
            overlay_meta={
                "sender_handle": "cloudplatform-noreply@provider.example",
                "draft_eligible": False,
                "needs_owner": "YES",
                "triage_tier": "TIER_1_NEEDS_YOU",
                "triage_reason": "CRITICAL_STATE_CHANGE",
                "series_key": "cloud_spend_cap",
                "series_severity": 100,
                "series_member_count": 3,
                "risk_flags": ["critical_state_change"],
                "sender_is_automated": True,
            },
            thread_id="thr_alert_100",
            now_utc=FIXED_NOW,
        )
        t_repo.append_event(
            thread_id=thr_alert.thread_id,
            external_msg_id="msg_alert_100",
            root_claim_hash="hash_alert_100",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            direction=EventDirection.INBOUND,
            occurred_at_utc=FIXED_NOW,
            raw_body=(
                "Manage billing at https://console.cloud.google.com/billing/overview "
                "or ignore lookalike https://console.cloud.google.com.phish.example/bad"
            ),
            normalized_text=(
                "Manage billing at https://console.cloud.google.com/billing/overview "
                "or ignore lookalike https://console.cloud.google.com.phish.example/bad"
            ),
        )

        # Folded 80% sibling verifying stale tier invariant in mobile drawer
        thr_folded_80 = t_repo.upsert_thread(
            external_thread_id="19b90011223340",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.LOW,
            subject="80% of spend cap amount reached",
            overlay_meta={
                "sender_handle": "cloudplatform-noreply@provider.example",
                "draft_eligible": False,
                "needs_owner": "NO",
                "triage_tier": "TIER_2_HANDLED_FOR_YOU",
                "triage_reason": "SERIES_SUPERSEDED",
                "series_key": "cloud_spend_cap",
                "series_superseded_by": thr_alert.thread_id,
                "series_severity": 80,
            },
            thread_id="thr_alert_80",
            now_utc=FIXED_NOW - timedelta(hours=1),
        )

        # Second ALERT for Not needed test
        thr_alert_2 = t_repo.upsert_thread(
            external_thread_id="19b90055667788",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.HIGH,
            subject="[Action required] Verify billing account",
            card_summary="Account verification reminder.",
            overlay_meta={
                "sender_handle": "cloudplatform-noreply@provider.example",
                "draft_eligible": False,
                "needs_owner": "YES",
                "triage_tier": "TIER_1_NEEDS_YOU",
                "series_key": "billing_verify",
                "series_severity": 60,
                "sender_is_automated": True,
            },
            thread_id="thr_alert_2",
            now_utc=FIXED_NOW - timedelta(minutes=10),
        )

        # Human REPLY thread with staged draft -> keeps voice studio & composer
        thr_reply = t_repo.upsert_thread(
            external_thread_id="19b90099887766",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Re: Contract sign-off",
            card_summary="Alice asked if Friday 4pm works for signature.",
            overlay_meta={
                "sender_handle": "alice@client.example",
                "draft_eligible": True,
                "needs_owner": "YES",
                "triage_tier": "TIER_1_NEEDS_YOU",
            },
            thread_id="thr_reply_human",
            now_utc=FIXED_NOW - timedelta(minutes=5),
        )
        DraftAndChaseRepo(h.session, container.cipher, h.keys, clock=clock).stage_or_bump_draft(
            StagedDraftDto(
                draft_id="dr_reply_1",
                thread_id=thr_reply.thread_id,
                draft_version=1,
                status=DraftStatus.STAGED,
                draft_mode=DraftMode.FULL_PROSE_DRAFT,
                dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
                to_handles=("alice@client.example",),
                cc_handles=(),
                subject="Re: Contract sign-off",
                body_text="Hi Alice,\n\nFriday 4pm works well.\n\nBest regards",
                voice_gist_pills=(),
                track_changes_html_tokens=(),
                readback_chips=(),
                attached_vault_ids=(),
                mixed_domain_warning=False,
                unshared_cloud_link_warning=False,
                unshared_drive_urls=(),
                send_after_utc=None,
            ),
            now_utc=FIXED_NOW,
        )

    tok_alert = card_svc.issue_card_token(tenant_id="t_mob", user_id=4, thread_id=thr_alert.thread_id)
    tok_alert_2 = card_svc.issue_card_token(tenant_id="t_mob", user_id=4, thread_id=thr_alert_2.thread_id)
    tok_folded = card_svc.issue_card_token(tenant_id="t_mob", user_id=4, thread_id=thr_folded_80.thread_id)
    tok_reply = card_svc.issue_card_token(tenant_id="t_mob", user_id=4, thread_id=thr_reply.thread_id)

    # 1. GET ALERT card renders ALERT-specific sections & omits reply/voice controls + logs OPEN
    r_alert_html = client.get(f"/mail/triage/{tok_alert}", headers={"Accept": "text/html"})
    assert r_alert_html.status_code == 200
    assert 'data-ui-guard="alert-what-changed"' in r_alert_html.text
    assert 'data-ui-guard="alert-why-needs-you"' in r_alert_html.text
    assert 'data-ui-guard="mobile-similar-emails"' in r_alert_html.text
    assert 'data-ui-guard="alert-action-bar"' in r_alert_html.text
    assert "Google Cloud" in r_alert_html.text
    assert 'data-ui-guard="html5-voice-dictation-studio"' not in r_alert_html.text
    assert 'data-ui-guard="reply-action-bar"' not in r_alert_html.text
    csrf_tok = r_alert_html.cookies.get("csrf_token")
    assert csrf_tok

    # 2. GET REPLY card keeps HTML5 Voice Studio & Reply action bar
    r_reply_html = client.get(f"/mail/triage/{tok_reply}", headers={"Accept": "text/html"})
    assert r_reply_html.status_code == 200
    assert 'data-ui-guard="html5-voice-dictation-studio"' in r_reply_html.text
    assert 'data-ui-guard="reply-action-bar"' in r_reply_html.text

    # 3. POST /open-source redirects safely to allowlisted URL and logs OPEN_SOURCE
    r_open_src = client.post(
        f"/mail/triage/{tok_alert}/open-source",
        headers={"Accept": "text/html"},
        data={"csrf_token": csrf_tok},
        cookies={"csrf_token": csrf_tok},
        follow_redirects=False,
    )
    assert r_open_src.status_code == 303
    assert r_open_src.headers["location"] == "https://console.cloud.google.com/billing/overview"

    # 4. POST /done moves thread to BRIEFING_WAITING + records done_at_severity
    r_done = client.post(
        f"/mail/triage/{tok_alert}/done",
        data={"csrf_token": csrf_tok},
        headers={"Accept": "application/json"},
        cookies={"csrf_token": csrf_tok},
    )
    assert r_done.status_code == 200
    done_payload = r_done.json()
    assert done_payload["status"] == "RESOLVED"
    assert done_payload["ui_zone"] == "BRIEFING_WAITING"

    # 5. POST /not-needed moves to BRIEFING_WAITING (NOT AUTO_SWEPT) + sets cleared_by_owner
    r_nn = client.post(
        f"/mail/triage/{tok_alert_2}/not-needed",
        data={"csrf_token": csrf_tok},
        headers={"Accept": "application/json"},
        cookies={"csrf_token": csrf_tok},
    )
    assert r_nn.status_code == 200
    nn_payload = r_nn.json()
    assert nn_payload["status"] == "NOT_NEEDED"
    assert nn_payload["ui_zone"] == "BRIEFING_WAITING"

    # 6. POST /reopen promotes folded sibling back to ACTION_QUEUE (`MANUAL_THIS_NEEDED_ME`)
    r_reopen = client.post(
        f"/mail/triage/{tok_folded}/reopen",
        data={"csrf_token": csrf_tok},
        headers={"Accept": "application/json"},
        cookies={"csrf_token": csrf_tok},
    )
    assert r_reopen.status_code == 200
    assert r_reopen.json()["ui_zone"] == "ACTION_QUEUE"
    assert r_reopen.json()["reopen_reason"] == "MANUAL_THIS_NEEDED_ME"

    # 6b. Exercise Holding Reply & Stage Desktop on active reply card BEFORE snooze
    await card_svc.stage_holding_reply(card_svc.verify_token(tok_reply))
    await card_svc.stage_thread_for_desktop(card_svc.verify_token(tok_reply))

    # 7. POST /snooze on REPLY thread -> BRIEFING_WAITING -> PollerDaemon wakes when due
    r_snz = client.post(
        f"/mail/triage/{tok_reply}/snooze",
        data={"csrf_token": csrf_tok, "preset": "TODAY_1800"},
        headers={"Accept": "application/json"},
        cookies={"csrf_token": csrf_tok},
    )
    assert r_snz.status_code == 200
    assert r_snz.json()["ui_zone"] == "BRIEFING_WAITING"
    assert r_snz.json()["snooze_preset"] == "TODAY_1800"

    # Advance clock past 18:00 IST (12:30 UTC) -> Poller wakes snoozed thr_reply, NOT cleared thr_alert_2
    clock.advance(4 * 3600)
    poller = PollerDaemon(
        vault_pool=container.vault_pool,
        inbound_queue=container.inbound_queue,
        cipher=container.cipher,
        clock=clock,
    )
    poll_res = await poller.poll_user_once("t_mob", 4)
    assert poll_res["reopened_threads"] >= 1

    async with container.vault_pool.acquire_user_session("t_mob", 4, write=False) as h_chk:
        chk_repo = ThreadAndEventRepo(h_chk.session, container.cipher, h_chk.keys, clock=clock)
        ev_repo = OwnerActionEventRepo(h_chk.session, container.cipher, h_chk.keys, clock=clock)
        done_alert = chk_repo.get_thread_by_id(thr_alert.thread_id)
        reopened_reply = chk_repo.get_thread_by_id(thr_reply.thread_id)
        still_cleared = chk_repo.get_thread_by_id(thr_alert_2.thread_id)
        assert done_alert is not None and done_alert.overlay_meta.get("done_at_severity") == 100
        assert reopened_reply is not None and reopened_reply.ui_zone == UiZone.ACTION_QUEUE
        assert reopened_reply.overlay_meta.get("reopen_reason") == "SNOOZE_RESURFACED"
        assert still_cleared is not None and still_cleared.ui_zone == UiZone.BRIEFING_WAITING
        assert still_cleared.overlay_meta.get("cleared_by_owner") is True

        recorded_kinds = {e.action_kind for e in ev_repo.list_events(limit=50)}
        assert OwnerActionKind.OPEN in recorded_kinds
        assert OwnerActionKind.OPEN_SOURCE in recorded_kinds
        assert OwnerActionKind.DONE in recorded_kinds
        assert OwnerActionKind.NOT_NEEDED in recorded_kinds
        assert OwnerActionKind.THIS_NEEDED_ME in recorded_kinds
        assert OwnerActionKind.SNOOZE in recorded_kinds
        assert OwnerActionKind.HOLDING_REPLY in recorded_kinds
        assert OwnerActionKind.STAGE_DESKTOP in recorded_kinds


@pytest.mark.asyncio
async def test_v205_desktop_4pane_grouping_similar_table_and_alert_actions(tmp_path: Path) -> None:
    """Verify Desktop 4-Pane `+N similar` chip, Similar emails table, grouped lanes & alert actions."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / "vaults_desktop",
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container.ensure_user_vault("tenant_v205", 101)
    app_core = MailOrganizerApplication(container=container)
    desktop_svc = app_core.desktop_service
    api = FastAPI()
    api.include_router(create_desktop_and_admin_router(desktop_svc))
    client = TestClient(api)

    async with container.vault_pool.acquire_user_session("tenant_v205", 101, write=True) as h:
        t_repo = ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock)
        thr_lead = t_repo.upsert_thread(
            external_thread_id="19b900dd0011",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.CRITICAL_CUTOFF,
            subject="Service paused: 100% of spend cap reached",
            card_summary="Billing cap reached 100%.",
            overlay_meta={
                "sender_handle": "cloudplatform-noreply@provider.example",
                "draft_eligible": False,
                "needs_owner": "YES",
                "triage_tier": "TIER_1_NEEDS_YOU",
                "series_key": "cloud_spend_cap",
                "series_severity": 100,
                "series_member_count": 2,
                "sender_is_automated": True,
            },
            thread_id="thr_desk_lead",
            now_utc=FIXED_NOW,
        )
        t_repo.append_event(
            thread_id=thr_lead.thread_id,
            external_msg_id="msg_desk_lead_1",
            root_claim_hash="hash_desk_lead_1",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            direction=EventDirection.INBOUND,
            occurred_at_utc=FIXED_NOW,
            raw_body="Inspect quota at https://console.cloud.google.com/iam-admin/quotas",
            normalized_text="Inspect quota at https://console.cloud.google.com/iam-admin/quotas",
        )
        t_repo.upsert_thread(
            external_thread_id="19b900dd0009",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.LOW,
            subject="50% of spend cap amount reached",
            overlay_meta={
                "sender_handle": "cloudplatform-noreply@provider.example",
                "draft_eligible": False,
                "needs_owner": "NO",
                "triage_tier": "TIER_2_HANDLED_FOR_YOU",
                "triage_reason": "SERIES_SUPERSEDED",
                "series_key": "cloud_spend_cap",
                "series_superseded_by": thr_lead.thread_id,
                "series_severity": 50,
            },
            thread_id="thr_desk_50",
            now_utc=FIXED_NOW - timedelta(hours=3),
        )

    hdrs = _auth_headers(principal_id="user_101", roles=["inbox_user"], tenant_id="tenant_v205")
    r_ws = client.get(f"{ADMIN_APP_PREFIX}/workspace?thread_id=thr_desk_lead", headers=hdrs)
    assert r_ws.status_code == 200
    html = r_ws.text
    assert 'data-ui-guard="desktop-what-changed"' in html
    assert 'data-ui-guard="desktop-similar-emails"' in html
    assert 'data-ui-guard="desktop-reply-disabled-notice"' in html
    assert "Google Cloud" in html
    assert "50% of spend cap amount reached" in html

    desk_csrf = r_ws.cookies.get("csrf_token") or ""
    desk_post_hdrs = _auth_headers(
        principal_id="user_101",
        roles=["inbox_user"],
        tenant_id="tenant_v205",
        csrf_token=desk_csrf,
    )
    desk_cookies = {"csrf_token": desk_csrf} if desk_csrf else {}

    # Trigger desktop /done + /open-source + /reopen JSON/HTML endpoints
    r_open_src = client.post(
        f"{ADMIN_APP_PREFIX}/api/threads/thr_desk_lead/open-source",
        headers={**desk_post_hdrs, "Accept": "text/html"},
        data={"csrf_token": desk_csrf},
        cookies=desk_cookies,
        follow_redirects=False,
    )
    assert r_open_src.status_code == 303
    assert r_open_src.headers["location"] == "https://console.cloud.google.com/iam-admin/quotas"

    r_done = client.post(
        f"{ADMIN_APP_PREFIX}/api/threads/thr_desk_lead/done",
        headers=desk_post_hdrs,
        json={"csrf_token": desk_csrf},
        cookies=desk_cookies,
    )
    assert r_done.status_code == 200
    assert r_done.json()["ui_zone"] == "BRIEFING_WAITING"

    r_reopen = client.post(
        f"{ADMIN_APP_PREFIX}/api/threads/thr_desk_50/reopen",
        headers=desk_post_hdrs,
        json={"csrf_token": desk_csrf},
        cookies=desk_cookies,
    )
    assert r_reopen.status_code == 200
    assert r_reopen.json()["ui_zone"] == "ACTION_QUEUE"

    async with container.vault_pool.acquire_user_session("tenant_v205", 101, write=False) as h_chk:
        ev_repo = OwnerActionEventRepo(h_chk.session, container.cipher, h_chk.keys, clock=clock)
        desktop_events = [e for e in ev_repo.list_events(limit=20) if e.surface == "desktop"]
        kinds = {e.action_kind for e in desktop_events}
        assert {OwnerActionKind.OPEN_SOURCE, OwnerActionKind.THIS_NEEDED_ME}.issubset(kinds)
        assert bool({OwnerActionKind.DONE, OwnerActionKind.MANUAL_RESOLVE} & kinds)


@pytest.mark.asyncio
async def test_v205_worker_series_fold_stale_tier_invariant_and_severity_reopen(tmp_path: Path) -> None:
    """Verify `AsyncEnrichmentWorker` clears folded stale tiers and reopens only on higher severity."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / "vaults_worker",
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container.ensure_user_vault("tenant_w", 9)
    app_core = MailOrganizerApplication(container=container)
    worker = AsyncEnrichmentWorker(
        vault_pool=container.vault_pool,
        inbound_queue=container.inbound_queue,
        cipher=container.cipher,
        inference_port=DeterministicOfflineInferenceAdapter(),
        clock=clock,
    )

    env_50 = RawIngressEnvelope(
        tenant_id="tenant_w",
        user_id=9,
        external_msg_id="m_cap_50",
        external_thread_id="ext_cap_50",
        channel=ChannelKind.EMAIL,
        direction=EventDirection.INBOUND,
        occurred_at_utc=FIXED_NOW,
        sender_handle="cloudplatform-noreply@provider.example",
        sender_display_name="Cloud Alerts",
        to_handles=("owner@acme.example",),
        cc_handles=(),
        bcc_detected=False,
        subject="50% of spend cap amount reached",
        body_text="Your monthly spend cap reached 50%. Inspect https://console.cloud.google.com/billing",
        headers_map={},
        spf_dkim_status="PASS",
    )
    await worker.process_omnichannel_envelope(env_50)

    clock.advance(300)
    env_100 = env_50.model_copy(
        update={
            "external_msg_id": "m_cap_100",
            "external_thread_id": "ext_cap_100",
            "occurred_at_utc": clock.now_utc(),
            "subject": "Service paused: 100% of spend cap amount reached",
            "body_text": "Service paused at 100% of spend cap. Open https://console.cloud.google.com/billing",
        }
    )
    await worker.process_omnichannel_envelope(env_100)

    async with container.vault_pool.acquire_user_session("tenant_w", 9, write=False) as h:
        thr_repo = ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock)
        all_t = thr_repo.list_threads_by_zone(None)
        by_ext = {t.external_thread_id: t for t in all_t}
        t50 = by_ext["ext_cap_50"]
        t100 = by_ext["ext_cap_100"]

        # Stale tier invariant: folded 50% member MUST NOT carry TIER_1_NEEDS_YOU / needs_owner=YES
        assert t50.ui_zone == UiZone.BRIEFING_WAITING
        assert t50.overlay_meta.get("needs_owner") == "NO"
        assert t50.overlay_meta.get("triage_tier") == "TIER_2_HANDLED_FOR_YOU"
        assert t50.overlay_meta.get("triage_reason") == "SERIES_SUPERSEDED"
        assert t50.overlay_meta.get("draft_eligible") is False
        assert t100.ui_zone == UiZone.ACTION_QUEUE

    # Owner marks 100% Done (`done_at_severity=100`); equal-severity follow-up folds automatically
    tok_100 = app_core.card_service.issue_card_token(tenant_id="tenant_w", user_id=9, thread_id=t100.thread_id)
    await app_core.card_service.perform_card_action(
        app_core.card_service.verify_token(tok_100),
        action=OwnerActionKind.DONE,
    )
    clock.advance(300)
    env_80_late = env_50.model_copy(
        update={
            "external_msg_id": "m_cap_80_late",
            "external_thread_id": "ext_cap_80_late",
            "occurred_at_utc": clock.now_utc(),
            "subject": "80% of spend cap amount reached",
            "body_text": "Spend cap at 80%. Manage at https://console.cloud.google.com/billing",
        }
    )
    await worker.process_omnichannel_envelope(env_80_late)
    async with container.vault_pool.acquire_user_session("tenant_w", 9, write=False) as h2:
        t80_late = {
            t.external_thread_id: t
            for t in ThreadAndEventRepo(h2.session, container.cipher, h2.keys, clock=clock).list_threads_by_zone(None)
        }["ext_cap_80_late"]
        assert t80_late.ui_zone == UiZone.BRIEFING_WAITING
        assert t80_late.overlay_meta.get("needs_owner") == "NO"
        assert t80_late.overlay_meta.get("triage_tier") == "TIER_2_HANDLED_FOR_YOU"


@pytest.mark.asyncio
async def test_v205_legacy_26table_vault_auto_migrates_owner_action_events(tmp_path: Path) -> None:
    """Verify opening a pre-v2.0.5 26-table vault automatically creates `mo2_owner_action_events`."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    vault_dir = Path(tmp_path) / "vaults_upgrade"
    container1 = MailOrganizerContainer.create_sqlite_test_container(
        vault_dir,
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container1.ensure_user_vault("t_up", 12)
    vault_db = next(p for p in vault_dir.rglob("vault.db") if p.is_file())

    # Simulate legacy v2.0.4 26-table vault by dropping mo2_owner_action_events
    raw = sqlite3.connect(str(vault_db))
    try:
        raw.execute("DROP TABLE mo2_owner_action_events")
        raw.commit()
        before_cnt = raw.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name LIKE 'mo2_%'"
        ).fetchone()[0]
    finally:
        raw.close()
    assert int(before_cnt) == 26

    # Fresh container opens existing vault -> pool detects < 27 tables & invokes ensure_vault_schema
    container2 = MailOrganizerContainer.create_sqlite_test_container(
        vault_dir,
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container2.ensure_user_vault("t_up", 12)
    async with container2.vault_pool.acquire_user_session("t_up", 12, write=True) as h:
        ev_repo = OwnerActionEventRepo(h.session, container2.cipher, h.keys, clock=clock)
        assert ev_repo.count_events() == 0

    chk = sqlite3.connect(str(vault_db))
    try:
        after_cnt = chk.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name LIKE 'mo2_%'"
        ).fetchone()[0]
    finally:
        chk.close()
    assert int(after_cnt) == 27


def test_v206_unpunctuated_human_question_and_uncertain_reply_escalation() -> None:
    """Verify unpunctuated human questions & System-2 asks escalate cleanly without waking bulk/FYI."""
    # 1. Unpunctuated conversational question cue detected identically in domain & JEV specs
    assert has_obligation_or_question_signal("Are we going tomorrow anywhere") is True
    dec_q = evaluate_triage_policy(
        subject="About tomorrow",
        body_text="Are we going tomorrow anywhere",
        sender_handle="family@home.example",
        contact_tier=RelationshipTier.CLIENT,
        jev_action=RecipientAction.READ_KEEP_REF,
        jev_confidence=0.72,
        jev_margin=0.08,
    )
    assert "direct_ask" in dec_q.risk_flags
    assert dec_q.ui_zone == UiZone.ACTION_QUEUE
    assert dec_q.draft_eligible is True
    assert dec_q.reason == "UNCERTAIN_DIRECT_ASK_ESCALATED_TO_TIER1"

    # 2. Known non-automated sender with low-conf ANSWER_QUESTION (e.g. WORK/PERSONAL ambiguity) stays ACTION_QUEUE
    dec_low_conf = evaluate_triage_policy(
        subject="Schedule sync",
        body_text="Checking availability for Friday afternoon.",
        sender_handle="colleague@partner.example",
        contact_tier=RelationshipTier.CLIENT,
        jev_action=RecipientAction.ANSWER_QUESTION,
        jev_confidence=0.74,
        jev_margin=0.09,
    )
    assert dec_low_conf.ui_zone == UiZone.ACTION_QUEUE
    assert dec_low_conf.recipient_action == RecipientAction.ANSWER_QUESTION
    assert dec_low_conf.draft_eligible is True

    # 3. High-confidence READ_KEEP_REF overridden by System-2 owner_ask_detected on human sender
    dec_sys2 = evaluate_triage_policy(
        subject="Weekend note",
        body_text="Planning the trip.",
        sender_handle="family@home.example",
        contact_tier=RelationshipTier.CLIENT,
        jev_action=RecipientAction.READ_KEEP_REF,
        jev_confidence=0.95,
        jev_margin=0.70,
        owner_ask_detected=True,
    )
    assert dec_sys2.ui_zone == UiZone.ACTION_QUEUE
    assert dec_sys2.recipient_action == RecipientAction.ANSWER_QUESTION
    assert dec_sys2.draft_eligible is True
    assert dec_sys2.reason == "OWNER_ASK_ESCALATED_FROM_READ_REF"

    # 4. Negative guards: Diwali greeting, CAS statement w/ FAQ, & promo "Are you ready?" stay Tier 2/3
    dec_fyi_greet = evaluate_triage_policy(
        subject="Warm Diwali Wishes!!!",
        body_text="Wishing you and your family a prosperous year ahead.",
        sender_handle="rep@builder.example",
        contact_tier=RelationshipTier.VENDOR,
        jev_action=RecipientAction.READ_KEEP_REF,
        jev_confidence=0.71,
        jev_margin=0.07,
    )
    assert dec_fyi_greet.ui_zone == UiZone.BRIEFING_WAITING

    dec_cas = evaluate_triage_policy(
        subject="November 2026 Consolidated Account Statement (CAS)",
        body_text="Need Assistance? View your monthly statement.",
        sender_handle="donotreply@statements.example",
        contact_tier=RelationshipTier.VENDOR,
        jev_action=RecipientAction.READ_KEEP_REF,
        jev_confidence=0.75,
        jev_margin=0.10,
        owner_ask_detected=True,
    )
    assert dec_cas.ui_zone == UiZone.BRIEFING_WAITING
    assert dec_cas.draft_eligible is False

    dec_promo = evaluate_triage_policy(
        subject="Are you ready for 40% savings?",
        body_text="Limited time offer! Click unsubscribe to opt out.",
        sender_handle="offers@shop.example",
        contact_tier=RelationshipTier.BULK_SWEEP,
        jev_action=RecipientAction.ARCHIVE_IGNORE,
        jev_confidence=0.70,
        jev_margin=0.05,
    )
    assert dec_promo.ui_zone == UiZone.AUTO_SWEPT
    assert dec_promo.draft_eligible is False


@pytest.mark.asyncio
async def test_v206_worker_promotes_human_unpunctuated_ask_to_action_queue(tmp_path: Path) -> None:
    """Verify `AsyncEnrichmentWorker` routes an unpunctuated human question with low JEV margin to ACTION_QUEUE."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / "vaults_v206",
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container.ensure_user_vault("tenant_206", 4)
    async with container.vault_pool.acquire_user_session("tenant_206", 4, write=True) as h_c:
        ContactAndIdentityRepo(h_c.session, container.cipher, h_c.keys, clock=clock).upsert_contact(
            handle="family@home.example",
            display_name="Family Contact",
            relationship_tier=RelationshipTier.CLIENT,
            now_utc=FIXED_NOW,
        )

    class _UncertainHumanJevPort(DeterministicOfflineInferenceAdapter):
        async def classify_jev_heads(
            self,
            *,
            call_id: str,
            lane: Any,
            text: str,
            context: str,
            specs: Any,
        ) -> dict[str, Any]:
            _ = (call_id, lane, text, context, specs)
            return {
                "q1_role": {"selected_choice": "PRIMARY_TO", "confidence": 0.96, "top2_margin": 0.80},
                "q2_action": {"selected_choice": "READ_KEEP_REF", "confidence": 0.72, "top2_margin": 0.08},
                "q3_urgency": {"selected_choice": "NORMAL", "confidence": 0.70, "top2_margin": 0.05},
                "q4_dek_scope": {"selected_choice": "PERSONAL", "confidence": 0.71, "top2_margin": 0.06},
                "q5_cold_kind": {"selected_choice": "KNOWN", "confidence": 0.95, "top2_margin": 0.85},
                "q6_tone": {"selected_choice": "NEUTRAL", "confidence": 0.98, "top2_margin": 0.90},
            }

    worker = AsyncEnrichmentWorker(
        vault_pool=container.vault_pool,
        inbound_queue=container.inbound_queue,
        cipher=container.cipher,
        inference_port=_UncertainHumanJevPort(),
        clock=clock,
    )
    env = RawIngressEnvelope(
        tenant_id="tenant_206",
        user_id=4,
        external_msg_id="m_about_tmrw",
        external_thread_id="ext_about_tmrw",
        channel=ChannelKind.EMAIL,
        direction=EventDirection.INBOUND,
        occurred_at_utc=FIXED_NOW,
        sender_handle="family@home.example",
        sender_display_name="Family Contact",
        to_handles=("owner@acme.example",),
        cc_handles=(),
        bcc_detected=False,
        subject="About tomorrow",
        body_text="Are we going tomorrow anywhere",
        headers_map={},
        spf_dkim_status="PASS",
    )
    await worker.process_omnichannel_envelope(env)

    async with container.vault_pool.acquire_user_session("tenant_206", 4, write=False) as h_chk:
        thrs = ThreadAndEventRepo(h_chk.session, container.cipher, h_chk.keys, clock=clock).list_threads_by_zone(None)
        assert len(thrs) == 1
        thr = thrs[0]
        assert thr.ui_zone == UiZone.ACTION_QUEUE
        assert thr.overlay_meta.get("triage_tier") == "TIER_1_NEEDS_YOU"
        assert thr.overlay_meta.get("draft_eligible") is True
        assert classify_card_kind(
            ui_zone=thr.ui_zone,
            draft_eligible=bool(thr.overlay_meta.get("draft_eligible")),
            sender_is_automated=bool(thr.overlay_meta.get("sender_is_automated")),
        ) == CardKind.REPLY
