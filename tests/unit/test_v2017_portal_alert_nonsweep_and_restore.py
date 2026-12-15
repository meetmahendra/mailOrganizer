# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Offline Verification Suite for `v2.0.17` (Critical Portal Alert Non-Sweep & Boot Self-Heal).

Verifies (`0` live Gemini API calls):
1. `is_automated_notification_subject` never classifies critical actionable alerts (`"Action Required"`,
   `"Verify your contact details"`, `"100% of spend cap"`, `"Service paused"`, `"Account suspended"`,
   `"Payment failed"`) as passive sweep notifications — even for allowlisted portal console senders like
   `info@bimacentral.camsrepository.com` — while keeping passive notices (`"GSTR-1 Return Filed"`,
   `"HDFC Bank Credit Alert"`, `"Weekly Newsletter"`) `True`.
2. An `ACTION_QUEUE` critical portal alert (`info@bimacentral.camsrepository.com`,
   `"Action Required. Verify your contact details on Bima Central"`) survives
   `reconcile_deterministic_situations_zero_llm` in `UiZone.ACTION_QUEUE` across BOTH the primary
   `DeterministicSituationReconciler` path and the `VaultIntegrityOrTamperError`-tolerant
   `_reconcile_user_situations_resilient` fallback path.
3. A wrongly boot-swept critical portal alert matching live Card 2
   (`ee5fcb0f-4db4-4b79-806e-f1879afa871b`, `ui_zone=UiZone.AUTO_SWEPT`,
   `workflow_state=ThreadWorkflowState.SWEPT`, `recipient_action=RecipientAction.DECIDE_APPROVE`,
   `overlay_meta={"sender_handle": "info@bimacentral.camsrepository.com", "draft_eligible": True, "manual_resolved": True}`)
   is automatically restored to `UiZone.ACTION_QUEUE` (`ThreadWorkflowState.NEEDS_DECISION`,
   `UrgencyTier.HIGH`, `BallInCourt.USER`, `draft_eligible=False`, `"manual_resolved"` popped) across
   BOTH primary and resilient paths, and renders in `MobileCardSurfaceService` active deck
   (`deck_total == 2` alongside Card 1) as `CardKind.ALERT` with `"Open Bima Central"`.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import text

import mail_organizer_v1
from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    BallInCourt,
    CardKind,
    ChannelKind,
    DekScope,
    EventDirection,
    RecipientAction,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.errors import VaultIntegrityOrTamperError
from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
from mail_organizer_v1.orchestrator.omnichannel_synthesis_service import (
    is_automated_notification_subject,
)
from mail_organizer_v1.plugin import MailOrganizerApplication
from mail_organizer_v1.storage.repositories import (
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
)
from mail_organizer_v1.surfaces.mobile_card_routes import create_mobile_card_router

FIXED_NOW = datetime(2026, 12, 15, 18, 30, 0, tzinfo=timezone.utc)
LIVE_CARD2_BIMA_ID = "ee5fcb0f-4db4-4b79-806e-f1879afa871b"


def _make_noop_mail_port(
    self_aliases: tuple[str, ...] = ("meetmahendra.gurav@gmail.com",),
) -> Any:
    class _NoopMailPort:
        async def fetch_send_as_aliases(
            self, tenant_id: str, user_id: int
        ) -> tuple[str, ...]:
            _ = (tenant_id, user_id)
            return self_aliases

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


def _corrupt_unrelated_thread_row(
    container: MailOrganizerContainer,
    clock: ManualSteppingClock,
    session: Any,
    keys: Any,
    *,
    corrupt_thread_id: str = "thr_unrelated_corrupt_aad",
) -> None:
    """Seed an unrelated `ThreadModel` row whose `subject_enc` AAD mismatches to force `_reconcile_user_situations_resilient`."""
    t_repo = ThreadAndEventRepo(session, container.cipher, keys, clock=clock)
    donor = t_repo.upsert_thread(
        external_thread_id=f"ext_donor_{corrupt_thread_id}",
        channel=ChannelKind.EMAIL,
        dek_scope=DekScope.WORK,
        ui_zone=UiZone.BRIEFING_WAITING,
        workflow_state=ThreadWorkflowState.RESOLVED,
        recipient_action=RecipientAction.READ_KEEP_REF,
        urgency_tier=UrgencyTier.LOW,
        subject="Donor Subject For Corrupt Row",
        thread_id=f"donor_{corrupt_thread_id}",
        now_utc=FIXED_NOW,
    )
    t_repo.upsert_thread(
        external_thread_id=f"ext_{corrupt_thread_id}",
        channel=ChannelKind.EMAIL,
        dek_scope=DekScope.WORK,
        ui_zone=UiZone.BRIEFING_WAITING,
        workflow_state=ThreadWorkflowState.RESOLVED,
        recipient_action=RecipientAction.READ_KEEP_REF,
        urgency_tier=UrgencyTier.LOW,
        subject="Target Corrupt Subject",
        thread_id=corrupt_thread_id,
        now_utc=FIXED_NOW,
    )
    donor_subj_enc = session.execute(
        text("SELECT subject_enc FROM mo2_threads WHERE thread_id = :tid"),
        {"tid": donor.thread_id},
    ).scalar_one()
    session.execute(
        text("UPDATE mo2_threads SET subject_enc = :enc WHERE thread_id = :tid"),
        {"enc": donor_subj_enc, "tid": corrupt_thread_id},
    )
    session.flush()
    # Sanity-check that direct repo listing indeed raises VaultIntegrityOrTamperError
    with pytest.raises(VaultIntegrityOrTamperError):
        t_repo.list_threads_by_zone(None)


def test_cartridge_version_bumped_to_2_0_17() -> None:
    """Verify `mail_organizer_v1.__version__` and `pyproject.toml` match `2.0.17`."""
    assert mail_organizer_v1.__version__ == "2.0.17"
    pyproject_text = (
        Path(__file__).resolve().parents[2] / "pyproject.toml"
    ).read_text(encoding="utf-8")
    assert 'version = "2.0.17"' in pyproject_text


def test_1_is_automated_notification_subject_excludes_critical_actionable_alerts() -> None:
    """Test 1: Critical portal/billing/security alerts are never treated as passive auto-sweep notices."""
    assert (
        is_automated_notification_subject(
            "Action Required. Verify your contact details on Bima Central",
            "info@bimacentral.camsrepository.com",
        )
        is False
    )
    assert (
        is_automated_notification_subject(
            "Action Required: Verify your Google Cloud billing",
            "noreply@console.cloud.google.com",
        )
        is False
    )
    assert (
        is_automated_notification_subject(
            "100% of spend cap reached for Cloud Project",
            "payments-noreply@payments.google.com",
        )
        is False
    )
    assert (
        is_automated_notification_subject(
            "Service paused: update billing account",
            "noreply@console.cloud.google.com",
        )
        is False
    )
    assert (
        is_automated_notification_subject(
            "Account suspended due to unverified details",
            "info@bimacentral.camsrepository.com",
        )
        is False
    )
    assert (
        is_automated_notification_subject(
            "Payment failed for your workspace subscription",
            "billing-noreply@admin.google.com",
        )
        is False
    )

    # Passive automated system notices continue returning True
    assert (
        is_automated_notification_subject(
            "GSTR-1 Return Filed",
            "donotreply@gst.gov.in",
        )
        is True
    )
    assert (
        is_automated_notification_subject(
            "HDFC Bank Credit Alert",
            "alerts@hdfcbank.net",
        )
        is True
    )
    assert (
        is_automated_notification_subject(
            "Weekly Newsletter",
            "digest@news.example.com",
        )
        is True
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("inject_corrupt_row", [False, True])
async def test_2_action_queue_critical_portal_alert_survives_zero_llm_reconcile(
    tmp_path: Path,
    inject_corrupt_row: bool,
) -> None:
    """Test 2: Critical portal alert in `ACTION_QUEUE` survives both primary & resilient zero-LLM reconciliation."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / f"vaults_t2_{inject_corrupt_row}",
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container.ensure_user_vault("t_v2017", 21)

    async with container.vault_pool.acquire_user_session("t_v2017", 21, write=True) as h:
        VaultProfileAndConsentRepo(
            h.session, container.cipher, h.keys, clock=clock
        ).upsert_user_profile(
            user_id=21,
            current_title="Account Owner",
            owned_domains=(),
            self_aliases=("meetmahendra.gurav@gmail.com",),
        )
        t_repo = ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock)
        t_repo.upsert_thread(
            external_thread_id="19c17_bima_active",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.HIGH,
            ball_in_court=BallInCourt.USER,
            allow_one_tap_approve=False,
            subject="Action Required. Verify your contact details on Bima Central",
            card_summary="Verify your contact details in Bima Central to avoid policy servicing delays.",
            overlay_meta={
                "sender_handle": "info@bimacentral.camsrepository.com",
                "sender_display_name": "Bima Central",
                "draft_eligible": False,
            },
            thread_id="thr_bima_active",
            now_utc=FIXED_NOW,
        )
        t_repo.append_event(
            thread_id="thr_bima_active",
            external_msg_id="msg_bima_active_1",
            root_claim_hash="hash_bima_active_1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=FIXED_NOW,
            raw_body="Action Required: Please verify your contact details at https://bimacentral.camsrepository.com",
            normalized_text="Action Required: Please verify your contact details at https://bimacentral.camsrepository.com",
        )
        # Seed a genuinely passive GSTR notice that SHOULD be swept
        t_repo.upsert_thread(
            external_thread_id="19c17_gstr_passive",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.ARCHIVE_IGNORE,
            urgency_tier=UrgencyTier.LOW,
            subject="GSTR-1 Return Filed Confirmation",
            overlay_meta={"sender_handle": "donotreply@gst.gov.in"},
            thread_id="thr_gstr_passive",
            now_utc=FIXED_NOW,
        )
        if inject_corrupt_row:
            _corrupt_unrelated_thread_row(container, clock, h.session, h.keys)

    await container.enrichment_worker.reconcile_deterministic_situations_zero_llm("t_v2017", 21)

    async with container.vault_pool.acquire_user_session("t_v2017", 21, write=False) as h_chk:
        t_chk_repo = ThreadAndEventRepo(
            h_chk.session, container.cipher, h_chk.keys, clock=clock
        )
        bima_thr = t_chk_repo.get_thread_by_id("thr_bima_active")
        gstr_thr = t_chk_repo.get_thread_by_id("thr_gstr_passive")
        assert bima_thr is not None
        assert bima_thr.ui_zone == UiZone.ACTION_QUEUE
        assert bima_thr.workflow_state == ThreadWorkflowState.NEEDS_DECISION
        assert bima_thr.ball_in_court == BallInCourt.USER
        assert gstr_thr is not None
        assert gstr_thr.ui_zone == UiZone.AUTO_SWEPT
        assert gstr_thr.workflow_state == ThreadWorkflowState.SWEPT

    await container.vault_pool.close_all_and_zero_ram()


@pytest.mark.asyncio
@pytest.mark.parametrize("inject_corrupt_row", [False, True])
async def test_3_wrongly_boot_swept_bima_central_card2_restores_to_action_queue_and_renders_alert_deck(
    tmp_path: Path,
    inject_corrupt_row: bool,
) -> None:
    """Test 3: Live Card 2 (`ee5fcb0f-4db4-4b79-806e-f1879afa871b`) self-heals to `ACTION_QUEUE` & renders `ALERT` (`deck_total == 2`)."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / f"vaults_t3_{inject_corrupt_row}",
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container.ensure_user_vault("t_v2017", 22)
    app_core = MailOrganizerApplication(container=container)
    card_svc = app_core.card_service

    api = FastAPI()
    api.include_router(create_mobile_card_router(card_svc))
    client = TestClient(api)

    async with container.vault_pool.acquire_user_session("t_v2017", 22, write=True) as h:
        VaultProfileAndConsentRepo(
            h.session, container.cipher, h.keys, clock=clock
        ).upsert_user_profile(
            user_id=22,
            current_title="Founder",
            owned_domains=(),
            self_aliases=("meetmahendra.gurav@gmail.com",),
        )
        t_repo = ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock)

        # Card 1: Human reply thread in ACTION_QUEUE
        t_repo.upsert_thread(
            external_thread_id="19c17_card1_nobroker",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="NoBroker Relationship Manager Visit Confirmation",
            card_summary="Harshitha asked to confirm your preferred slot for the property visit.",
            overlay_meta={
                "sender_handle": "harshitha.n1@nobroker.in",
                "sender_display_name": "Harshitha N",
                "to_handles": ["meetmahendra.gurav@gmail.com"],
                "cc_handles": ["dnyaneshwari143@gmail.com"],
                "sender_asks": ["Confirm preferred slot for the property visit?"],
                "draft_eligible": True,
                "card_summary_is_ai": True,
            },
            thread_id="thr_card1_nobroker",
            now_utc=FIXED_NOW,
        )

        # Card 2: Wrongly boot-swept critical portal alert matching live Bima Central row
        t_repo.upsert_thread(
            external_thread_id="19c17_card2_bima",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.AUTO_SWEPT,
            workflow_state=ThreadWorkflowState.SWEPT,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.LOW,
            ball_in_court=BallInCourt.NONE,
            subject="Action Required. Verify your contact details on Bima Central",
            card_summary="Bima Central requested verification of your contact details in the portal.",
            overlay_meta={
                "sender_handle": "info@bimacentral.camsrepository.com",
                "sender_display_name": "Bima Central",
                "draft_eligible": True,
                "manual_resolved": True,
            },
            thread_id=LIVE_CARD2_BIMA_ID,
            now_utc=FIXED_NOW,
        )
        t_repo.append_event(
            thread_id=LIVE_CARD2_BIMA_ID,
            external_msg_id="msg_bima_card2_1",
            root_claim_hash="hash_bima_card2_1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=FIXED_NOW,
            raw_body="Dear Policyholder, Action Required. Verify your contact details on Bima Central.",
            normalized_text="Dear Policyholder, Action Required. Verify your contact details on Bima Central.",
        )

        # Control A: Owner-cleared critical alert (`cleared_by_owner=True`) MUST stay swept
        t_repo.upsert_thread(
            external_thread_id="19c17_owner_cleared_alert",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.AUTO_SWEPT,
            workflow_state=ThreadWorkflowState.SWEPT,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.LOW,
            ball_in_court=BallInCourt.NONE,
            subject="Action Required: Verify your Google Cloud billing",
            overlay_meta={
                "sender_handle": "noreply@console.cloud.google.com",
                "cleared_by_owner": True,
            },
            thread_id="thr_owner_cleared_alert",
            now_utc=FIXED_NOW,
        )

        if inject_corrupt_row:
            _corrupt_unrelated_thread_row(container, clock, h.session, h.keys)

    # Trigger boot zero-LLM reconciliation
    await container.enrichment_worker.reconcile_deterministic_situations_zero_llm("t_v2017", 22)

    async with container.vault_pool.acquire_user_session("t_v2017", 22, write=False) as h_after:
        t_after_repo = ThreadAndEventRepo(
            h_after.session, container.cipher, h_after.keys, clock=clock
        )
        restored_card2 = t_after_repo.get_thread_by_id(LIVE_CARD2_BIMA_ID)
        assert restored_card2 is not None
        assert restored_card2.ui_zone == UiZone.ACTION_QUEUE
        assert restored_card2.workflow_state == ThreadWorkflowState.NEEDS_DECISION
        assert restored_card2.urgency_tier == UrgencyTier.HIGH
        assert restored_card2.ball_in_court == BallInCourt.USER
        assert restored_card2.overlay_meta.get("draft_eligible") is False
        assert "manual_resolved" not in restored_card2.overlay_meta

        owner_cleared = t_after_repo.get_thread_by_id("thr_owner_cleared_alert")
        assert owner_cleared is not None
        assert owner_cleared.ui_zone == UiZone.AUTO_SWEPT

    # Verify MobileCardSurfaceService active deck (`deck_total == 2`) & Card 2 renders as `CardKind.ALERT` + `"Open Bima Central"`
    q_summary = await card_svc.resolve_queue_head_or_staged_summary(
        tenant_id="t_v2017",
        user_id=22,
    )
    assert q_summary["active_count"] == 2

    tok_card2 = card_svc.issue_card_token(
        tenant_id="t_v2017",
        user_id=22,
        thread_id=LIVE_CARD2_BIMA_ID,
    )
    r_html = client.get(f"/mail/triage/{tok_card2}", headers={"Accept": "text/html"})
    assert r_html.status_code == 200
    assert 'data-ui-guard="alert-action-bar"' in r_html.text
    assert "Open Bima Central" in r_html.text

    claims_card2 = card_svc.verify_token(tok_card2)
    state = await card_svc.render_card_state(
        claims_card2,
        include_deck_context=True,
    )
    assert state["card_kind"] == CardKind.ALERT.value
    assert state["source_label"] == "Open Bima Central"
    assert state["deck_total"] == 2
    assert {item["thread_id"] for item in state["deck_items"]} == {
        "thr_card1_nobroker",
        LIVE_CARD2_BIMA_ID,
    }

    await container.vault_pool.close_all_and_zero_ram()
