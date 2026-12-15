# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Offline Verification Suite for `v2.0.16` (`PROC-C16`, `GATE-7`, Portal `ALERT`, Chips & Fullscreen).

Verifies (`0` live Gemini API calls):
1. Pre-existing multi-domain Reply-All unlocks `Send reply` (`GATE-7` `mixed_domain_warning=False`,
   `allow_one_tap_approve=True`) AND live `GET /mail/triage/{token}` self-heals legacy `v2.0.15`
   `STAGED` drafts with `mixed_domain_warning=True` & `thread.allow_one_tap_approve=False`.
2. Newly introduced external-domain recipients keep `mixed_domain_warning=True`, render reversible
   confirmation checkboxes (`#inline-ack-mixed-domain`, `#dialog-ack-mixed-domain`, `#desktop-ack-mixed-domain`),
   block `/approve` without `acknowledge_mixed_domain` (`HTTP 422`), and succeed with `acknowledge_mixed_domain=True`.
3. Allowlisted Portal Console sender (`info@bimacentral.camsrepository.com`) classifies as `ALERT`
   (`Open Bima Central`), suppresses stale `DRAFT_GENERATION_FAILED` error states, and guards
   `POST /mail/triage/{token}/synthesize` against `HTTP 500` even when `on_demand_synthesizer` raises
   `VaultIntegrityOrTamperError`.
4. Clean alphanumeric handle humanization (`dnyaneshwari143@gmail.com` -> `"Dnyaneshwari"`,
   `harshitha.n1@nobroker.in` -> `"Harshitha N"` / short `"Harshitha"`,
   `builder-crm-support@nobroker.in` -> `"Builder CRM Support"`) and sticky `excluded_reply_handles`
   across `Reply Only` -> `Reply All` toggles.
5. `Retry AI draft` preserves default Reply-All (`0` `name="reply_all" value="false"`), hardened
   fullscreen (`click` capture only, `fsRequestInFlight`, `explicitFsExitRequested`,
   `openExternalChromeIntentFallback` `package=com.android.chrome`), and `UI-GUARD` across
   `mobile_card.html` & `desktop_workspace.html` (`0` `| safe`, `0` inline `on*=`, `100%` `t()` keys in `en_US.json`).
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
import json
from pathlib import Path
import re
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from core_platform.app.auth.jwt_utils import create_jwt_token

import mail_organizer_v1
from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    DekScope,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    RecipientAction,
    RelationshipTier,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import StagedDraftDto
from mail_organizer_v1.contracts.errors import VaultIntegrityOrTamperError
from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
from mail_organizer_v1.plugin import MailOrganizerApplication
from mail_organizer_v1.storage.repositories import (
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
)
from mail_organizer_v1.surfaces.desktop_and_admin_routes import (
    ADMIN_APP_PREFIX,
    create_desktop_and_admin_router,
)
from mail_organizer_v1.surfaces.mobile_card_routes import (
    LOCALES_DIR,
    TEMPLATES_DIR,
    MobileCardSurfaceService,
    _resolve_recipient_chips,
    create_mobile_card_router,
)

FIXED_NOW = datetime(2026, 12, 15, 16, 30, 0, tzinfo=timezone.utc)


def _make_noop_mail_port(self_aliases: tuple[str, ...] = ("meetmahendra.gurav@gmail.com",)) -> Any:
    class _NoopMailPort:
        async def fetch_send_as_aliases(self, tenant_id: str, user_id: int) -> tuple[str, ...]:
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


def _extract_button_tag(html: str, marker: str) -> str:
    idx = html.find(marker)
    assert idx != -1, f"Marker {marker!r} not found in HTML"
    start = html.rfind("<button", 0, idx)
    end = html.find(">", idx)
    assert start != -1 and end != -1
    return html[start : end + 1]


def _make_draft_dto(
    *,
    draft_id: str,
    thread_id: str,
    status: DraftStatus,
    to_handles: tuple[str, ...],
    cc_handles: tuple[str, ...] = (),
    subject: str = "Re: Test",
    body_text: str = "",
    mixed_domain_warning: bool = False,
) -> StagedDraftDto:
    return StagedDraftDto(
        draft_id=draft_id,
        thread_id=thread_id,
        draft_version=1,
        status=status,
        draft_mode=DraftMode.FULL_PROSE_DRAFT,
        dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
        to_handles=to_handles,
        cc_handles=cc_handles,
        subject=subject,
        body_text=body_text,
        voice_gist_pills=(),
        track_changes_html_tokens=(),
        readback_chips=(),
        attached_vault_ids=(),
        mixed_domain_warning=mixed_domain_warning,
        unshared_cloud_link_warning=False,
        unshared_drive_urls=(),
    )


def test_cartridge_version_bumped_to_2_0_16() -> None:
    """Verify `mail_organizer_v1.__version__` and `pyproject.toml` are at least `2.0.16`."""
    ver_parts = tuple(int(p) for p in mail_organizer_v1.__version__.split(".")[:3])
    assert ver_parts >= (2, 0, 16)
    pyproject_text = (Path(__file__).resolve().parents[2] / "pyproject.toml").read_text(
        encoding="utf-8"
    )
    m_ver = re.search(r'^version\s*=\s*"(\d+\.\d+\.\d+)"', pyproject_text, re.MULTILINE)
    assert m_ver is not None
    assert tuple(int(p) for p in m_ver.group(1).split(".")) >= (2, 0, 16)


@pytest.mark.asyncio
async def test_1_preexisting_multidomain_reply_all_unlocks_send_reply_and_self_heals(
    tmp_path: Path,
) -> None:
    """Test 1: Pre-existing multi-domain Reply-All unlocks `Send reply` (`GATE-7` + Live Self-Heal)."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / "vaults_t1",
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container.ensure_user_vault("t_v2016", 11)
    app_core = MailOrganizerApplication(container=container)
    card_svc = app_core.card_service

    api = FastAPI()
    api.include_router(create_mobile_card_router(card_svc))
    client = TestClient(api)

    card1_overlay_meta: dict[str, Any] = {
        "sender_handle": "harshitha.n1@nobroker.in",
        "sender_display_name": "harshitha.n1@nobroker.in",
        "to_handles": ["meetmahendra.gurav@gmail.com"],
        "cc_handles": [
            "dnyaneshwari143@gmail.com",
            "builder-crm-support@nobroker.in",
            "baru.singh@nobroker.in",
        ],
        "sender_asks": ["Confirm preferred slot for the property visit?"],
        "draft_eligible": True,
        "card_summary_is_ai": True,
    }

    async with container.vault_pool.acquire_user_session("t_v2016", 11, write=True) as h:
        prof_repo = VaultProfileAndConsentRepo(h.session, container.cipher, h.keys, clock=clock)
        prof_repo.upsert_user_profile(
            user_id=11,
            current_title="Buyer",
            owned_domains=(),
            self_aliases=("meetmahendra.gurav@gmail.com",),
        )
        t_repo = ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock)
        t_repo.upsert_thread(
            external_thread_id="19c16_card1_fresh",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="NoBroker Relationship Manager Visit Confirmation",
            card_summary="Harshitha asked to confirm your preferred slot for the property visit.",
            overlay_meta=dict(card1_overlay_meta),
            thread_id="thr_card1_fresh",
            now_utc=FIXED_NOW,
        )

        # Also seed legacy v2.0.15 thread + STAGED draft that had false-positive mixed_domain_warning=True
        t_repo.upsert_thread(
            external_thread_id="19c16_card1_legacy",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.READY_TO_SEND,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            allow_one_tap_approve=False,
            subject="NoBroker Legacy v2.0.15 Staged Thread",
            card_summary="Harshitha shared relationship manager details.",
            overlay_meta=dict(card1_overlay_meta),
            thread_id="thr_card1_legacy",
            now_utc=FIXED_NOW,
        )
        d_repo = DraftAndChaseRepo(h.session, container.cipher, h.keys, clock=clock)
        d_repo.stage_or_bump_draft(
            _make_draft_dto(
                draft_id="dr_legacy_v2015",
                thread_id="thr_card1_legacy",
                status=DraftStatus.STAGED,
                to_handles=("harshitha.n1@nobroker.in",),
                cc_handles=(
                    "dnyaneshwari143@gmail.com",
                    "builder-crm-support@nobroker.in",
                    "baru.singh@nobroker.in",
                ),
                subject="Re: NoBroker Legacy v2.0.15 Staged Thread",
                body_text="Saturday 11 AM works well for the property visit.",
                mixed_domain_warning=True,
            ),
            now_utc=FIXED_NOW,
        )

    # Part A: Fresh Reply-All staging across pre-existing `@nobroker.in` + `@gmail.com` with `owned_domains=()`
    tok_fresh = card_svc.issue_card_token(
        tenant_id="t_v2016", user_id=11, thread_id="thr_card1_fresh"
    )
    r_open = client.get(f"/mail/triage/{tok_fresh}", headers={"Accept": "text/html"})
    assert r_open.status_code == 200
    csrf_tok = r_open.cookies.get("csrf_token", "")
    post_hdrs = {"X-CSRF-Token": csrf_tok, "X-Requested-With": "fetch"}

    r_stage = client.post(
        f"/mail/triage/{tok_fresh}/stage",
        json={"raw_voice_gist": "Saturday 11 AM works for the property visit."},
        headers=post_hdrs,
    )
    assert r_stage.status_code == 200
    draft_json = r_stage.json()["draft"]
    assert draft_json["to_handles"] == ["harshitha.n1@nobroker.in"]
    assert draft_json["cc_handles"] == [
        "dnyaneshwari143@gmail.com",
        "builder-crm-support@nobroker.in",
        "baru.singh@nobroker.in",
    ]
    assert draft_json["mixed_domain_warning"] is False

    r_fresh_json = client.get(
        f"/mail/triage/{tok_fresh}", headers={"Accept": "application/json"}
    )
    assert r_fresh_json.status_code == 200
    fresh_card = r_fresh_json.json()["card"]
    assert fresh_card["staged_draft"]["mixed_domain_warning"] is False
    assert fresh_card["allow_one_tap_approve"] is True

    r_fresh_html = client.get(f"/mail/triage/{tok_fresh}", headers={"Accept": "text/html"})
    assert r_fresh_html.status_code == 200
    fresh_btn_tag = _extract_button_tag(r_fresh_html.text, 'data-action="one-tap-approve"')
    assert "disabled" not in fresh_btn_tag
    assert 'data-ui-guard="mixed-domain-warning"' not in r_fresh_html.text

    # Part B: Legacy v2.0.15 STAGED draft self-heals on first `GET /mail/triage/{token}` load!
    tok_legacy = card_svc.issue_card_token(
        tenant_id="t_v2016", user_id=11, thread_id="thr_card1_legacy"
    )
    r_legacy_html = client.get(f"/mail/triage/{tok_legacy}", headers={"Accept": "text/html"})
    assert r_legacy_html.status_code == 200
    legacy_btn_tag = _extract_button_tag(r_legacy_html.text, 'data-action="one-tap-approve"')
    assert "disabled" not in legacy_btn_tag
    assert 'data-ui-guard="mixed-domain-warning"' not in r_legacy_html.text

    r_legacy_json = client.get(
        f"/mail/triage/{tok_legacy}", headers={"Accept": "application/json"}
    )
    assert r_legacy_json.status_code == 200
    legacy_card = r_legacy_json.json()["card"]
    assert legacy_card["staged_draft"]["mixed_domain_warning"] is False
    assert legacy_card["allow_one_tap_approve"] is True

    # Confirm self-healed flags persisted into vault storage
    async with container.vault_pool.acquire_user_session("t_v2016", 11, write=False) as h_chk:
        t_chk = ThreadAndEventRepo(
            h_chk.session, container.cipher, h_chk.keys, clock=clock
        ).get_thread_by_id("thr_card1_legacy")
        d_chk = DraftAndChaseRepo(
            h_chk.session, container.cipher, h_chk.keys, clock=clock
        ).get_draft("dr_legacy_v2015")
        assert t_chk is not None and t_chk.allow_one_tap_approve is True
        assert d_chk is not None and d_chk.mixed_domain_warning is False

    await container.vault_pool.close_all_and_zero_ram()


@pytest.mark.asyncio
async def test_2_newly_introduced_multidomain_recipient_checkbox_and_approve_gate(
    tmp_path: Path,
) -> None:
    """Test 2: Newly added external-domain recipient keeps `mixed_domain_warning=True` & requires `acknowledge_mixed_domain` (Mobile & Desktop)."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / "vaults_t2",
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container.ensure_user_vault("t_v2016", 12)
    app_core = MailOrganizerApplication(container=container)
    card_svc = app_core.card_service
    desktop_svc = app_core.desktop_service

    api = FastAPI()
    api.include_router(create_mobile_card_router(card_svc))
    api.include_router(create_desktop_and_admin_router(desktop_svc))
    client = TestClient(api)

    async with container.vault_pool.acquire_user_session("t_v2016", 12, write=True) as h:
        VaultProfileAndConsentRepo(
            h.session, container.cipher, h.keys, clock=clock
        ).upsert_user_profile(
            user_id=12,
            current_title="Buyer",
            owned_domains=(),
            self_aliases=("meetmahendra.gurav@gmail.com",),
        )
        ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock).upsert_thread(
            external_thread_id="19c16_new_ext_dom",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="Sale Agreement Review",
            card_summary="Harshitha shared the draft sale agreement for review.",
            overlay_meta={
                "sender_handle": "harshitha.n1@nobroker.in",
                "sender_display_name": "Harshitha N",
                "to_handles": ["meetmahendra.gurav@gmail.com"],
                "cc_handles": [],
                "sender_asks": ["Please confirm review timeline for the draft agreement?"],
                "draft_eligible": True,
                "card_summary_is_ai": True,
            },
            thread_id="thr_new_ext_dom",
            now_utc=FIXED_NOW,
        )

    tok = card_svc.issue_card_token(
        tenant_id="t_v2016", user_id=12, thread_id="thr_new_ext_dom"
    )
    r_init = client.get(f"/mail/triage/{tok}", headers={"Accept": "text/html"})
    assert r_init.status_code == 200
    csrf_tok = r_init.cookies.get("csrf_token", "")
    post_hdrs = {"X-CSRF-Token": csrf_tok, "X-Requested-With": "fetch"}

    # Introduce brand-new external domain recipient `counsel@external-law.org` not in preexisting_thread_handles
    r_stage = client.post(
        f"/mail/triage/{tok}/stage",
        json={
            "raw_voice_gist": "Looping in legal counsel; we will confirm review timeline by Friday.",
            "to_handles": ["harshitha.n1@nobroker.in"],
            "cc_handles": ["counsel@external-law.org"],
        },
        headers=post_hdrs,
    )
    assert r_stage.status_code == 200
    staged_draft = r_stage.json()["draft"]
    assert staged_draft["mixed_domain_warning"] is True
    draft_id = staged_draft["draft_id"]
    draft_ver = staged_draft["draft_version"]

    # Mobile card renders `#inline-ack-mixed-domain` & `#dialog-ack-mixed-domain`, starts disabled with `data-non-overridable-lock="false"`
    r_mob_html = client.get(f"/mail/triage/{tok}", headers={"Accept": "text/html"})
    assert r_mob_html.status_code == 200
    mob_html = r_mob_html.text
    assert 'id="inline-ack-mixed-domain"' in mob_html
    assert 'id="dialog-ack-mixed-domain"' in mob_html
    assert 'id="ribbon-synced-ack-mixed-domain"' in mob_html
    assert 'data-non-overridable-lock="false"' in mob_html
    mob_btn_tag = _extract_button_tag(mob_html, 'data-action="one-tap-approve"')
    assert "disabled" in mob_btn_tag

    # Mobile `/approve` WITHOUT `acknowledge_mixed_domain` -> HTTP 422
    r_mob_block = client.post(
        f"/mail/triage/{tok}/approve",
        json={
            "draft_id": draft_id,
            "expected_draft_version": draft_ver,
            "dispatch_mode": "SEND_30S_UNDO",
        },
        headers=post_hdrs,
    )
    assert r_mob_block.status_code == 422

    # Mobile `/approve` WITH `acknowledge_mixed_domain=True` -> HTTP 200 (`UNDO_HOLD`)
    r_mob_ok = client.post(
        f"/mail/triage/{tok}/approve",
        json={
            "draft_id": draft_id,
            "expected_draft_version": draft_ver,
            "dispatch_mode": "SEND_30S_UNDO",
            "acknowledge_mixed_domain": True,
        },
        headers=post_hdrs,
    )
    assert r_mob_ok.status_code == 200
    assert r_mob_ok.json()["status"] == "UNDO_HOLD"
    undo_ver = int(r_mob_ok.json()["draft"]["draft_version"])

    # Undo back to `STAGED` so we can verify Desktop `/workspace` & Desktop `/approve` on the same multi-domain draft
    r_undo = client.post(
        f"/mail/triage/{tok}/undo",
        json={"draft_id": draft_id, "expected_draft_version": undo_ver},
        headers=post_hdrs,
    )
    assert r_undo.status_code == 200
    desk_ver = int(r_undo.json()["draft"]["draft_version"])

    desk_jwt = create_jwt_token(
        principal_id="user_12",
        roles=["inbox_user"],
        permitted_apps=["mail_organizer"],
        tenant_id="t_v2016",
    )
    desk_get_hdrs = {"Authorization": f"Bearer {desk_jwt}"}
    r_desk_ws = client.get(
        f"{ADMIN_APP_PREFIX}/workspace?thread_id=thr_new_ext_dom",
        headers=desk_get_hdrs,
    )
    assert r_desk_ws.status_code == 200
    desk_html = r_desk_ws.text
    assert 'id="desktop-ack-mixed-domain"' in desk_html
    assert 'data-mixed-domain-hold="true"' in desk_html
    desk_csrf = r_desk_ws.cookies.get("csrf_token", "") or csrf_tok
    desk_post_hdrs = {
        "Authorization": f"Bearer {desk_jwt}",
        "X-CSRF-Token": desk_csrf,
        "Accept": "application/json",
    }

    # Desktop `/approve` WITHOUT `acknowledge_mixed_domain` -> HTTP 422
    r_desk_block = client.post(
        f"{ADMIN_APP_PREFIX}/api/threads/thr_new_ext_dom/approve",
        json={
            "draft_id": draft_id,
            "expected_draft_version": desk_ver,
            "dispatch_mode": "SEND_30S_UNDO",
        },
        headers=desk_post_hdrs,
    )
    assert r_desk_block.status_code == 422

    # Desktop `/approve` WITH `acknowledge_mixed_domain=True` -> HTTP 200 (`UNDO_HOLD`)
    r_desk_ok = client.post(
        f"{ADMIN_APP_PREFIX}/api/threads/thr_new_ext_dom/approve",
        json={
            "draft_id": draft_id,
            "expected_draft_version": desk_ver,
            "dispatch_mode": "SEND_30S_UNDO",
            "acknowledge_mixed_domain": True,
        },
        headers=desk_post_hdrs,
    )
    assert r_desk_ok.status_code == 200
    assert r_desk_ok.json()["status"] == "UNDO_HOLD"

    await container.vault_pool.close_all_and_zero_ram()


@pytest.mark.asyncio
async def test_3_bima_central_portal_alert_classification_and_synthesize_500_guard(
    tmp_path: Path,
) -> None:
    """Test 3: Card 2 (Bima Central) Portal Console `ALERT` classification & `/synthesize` `HTTP 500` guard."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / "vaults_t3",
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container.ensure_user_vault("t_v2016", 13)

    async def _raising_synthesizer(tenant_id: str, user_id: int, thread_id: str) -> bool:
        _ = (tenant_id, user_id, thread_id)
        raise VaultIntegrityOrTamperError("legacy row")

    card_svc = MobileCardSurfaceService(
        vault_port=container.vault_pool,
        cipher=container.cipher,
        keys_resolver=container.resolve_or_provision_keys,
        mail_port=container.mail_port,
        on_demand_synthesizer=_raising_synthesizer,
        clock=clock,
    )
    api = FastAPI()
    api.include_router(create_mobile_card_router(card_svc))
    client = TestClient(api)

    async with container.vault_pool.acquire_user_session("t_v2016", 13, write=True) as h:
        ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock).upsert_thread(
            external_thread_id="19c16_bima_central",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="Action Required. Verify your contact details on Bima Central",
            card_summary="Bima Central requested verification of your contact details in the portal.",
            overlay_meta={
                "sender_handle": "info@bimacentral.camsrepository.com",
                "sender_display_name": "Bima Central",
                "draft_eligible": True,
                "recipient_tier": "BULK_SWEEP",
            },
            thread_id="thr_bima_card2",
            now_utc=FIXED_NOW,
        )
        DraftAndChaseRepo(h.session, container.cipher, h.keys, clock=clock).stage_or_bump_draft(
            _make_draft_dto(
                draft_id="dr_bima_failed",
                thread_id="thr_bima_card2",
                status=DraftStatus.DRAFT_GENERATION_FAILED,
                to_handles=("info@bimacentral.camsrepository.com",),
                subject="Re: Action Required. Verify your contact details on Bima Central",
                body_text="",
            ),
            now_utc=FIXED_NOW,
        )

    tok = card_svc.issue_card_token(
        tenant_id="t_v2016", user_id=13, thread_id="thr_bima_card2"
    )

    r_html = client.get(f"/mail/triage/{tok}", headers={"Accept": "text/html"})
    assert r_html.status_code == 200
    html = r_html.text
    assert 'data-ui-guard="alert-action-bar"' in html
    assert "Open Bima Central" in html
    assert 'data-ui-guard="draft-generation-failed"' not in html
    assert "Draft paused" not in html
    assert "Retry AI draft" not in html

    r_json = client.get(f"/mail/triage/{tok}", headers={"Accept": "application/json"})
    assert r_json.status_code == 200
    assert r_json.json()["card"]["staged_draft"] is None

    csrf_tok = r_html.cookies.get("csrf_token", "")
    r_synth = client.post(
        f"/mail/triage/{tok}/synthesize",
        json={},
        headers={
            "X-CSRF-Token": csrf_tok,
            "X-Requested-With": "fetch",
            "Accept": "application/json",
        },
    )
    assert r_synth.status_code == 200
    assert r_synth.json()["status"] in {"NOOP", "SYNTHESIZED"}

    await container.vault_pool.close_all_and_zero_ram()


@pytest.mark.asyncio
async def test_4_alphanumeric_handle_humanization_and_sticky_excluded_reply_handles(
    tmp_path: Path,
) -> None:
    """Test 4: Clean alphanumeric handle humanization & sticky `excluded_reply_handles` across Reply-Only/Reply-All toggles."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / "vaults_t4",
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container.ensure_user_vault("t_v2016", 14)
    app_core = MailOrganizerApplication(container=container)
    card_svc = app_core.card_service

    api = FastAPI()
    api.include_router(create_mobile_card_router(card_svc))
    client = TestClient(api)

    async with container.vault_pool.acquire_user_session("t_v2016", 14, write=True) as h:
        VaultProfileAndConsentRepo(
            h.session, container.cipher, h.keys, clock=clock
        ).upsert_user_profile(
            user_id=14,
            current_title="Founder",
            owned_domains=(),
            self_aliases=("meetmahendra.gurav@gmail.com",),
        )
        c_repo = ContactAndIdentityRepo(h.session, container.cipher, h.keys, clock=clock)
        # Seed ContactRepo where display_name was previously saved as raw handle!
        c_repo.upsert_contact(
            handle="dnyaneshwari143@gmail.com",
            display_name="dnyaneshwari143@gmail.com",
            relationship_tier=RelationshipTier.VIP,
            now_utc=FIXED_NOW,
        )
        c_repo.upsert_contact(
            handle="harshitha.n1@nobroker.in",
            display_name="harshitha.n1@nobroker.in",
            relationship_tier=RelationshipTier.VENDOR,
            now_utc=FIXED_NOW,
        )

        chips = _resolve_recipient_chips(
            c_repo,
            to_handles=("harshitha.n1@nobroker.in", "meetmahendra@gmail.com"),
            cc_handles=("dnyaneshwari143@gmail.com", "builder-crm-support@nobroker.in"),
            primary_sender_handle="harshitha.n1@nobroker.in",
            fallback_sender_name="harshitha.n1@nobroker.in",
        )
        by_handle = {
            c["handle"]: c for c in [*chips["to_chips"], *chips["cc_chips"]]
        }
        assert by_handle["dnyaneshwari143@gmail.com"]["display_name"] == "Dnyaneshwari"
        assert by_handle["harshitha.n1@nobroker.in"]["display_name"] == "Harshitha N"
        assert by_handle["harshitha.n1@nobroker.in"]["short_name"] == "Harshitha"
        assert (
            by_handle["builder-crm-support@nobroker.in"]["display_name"]
            == "Builder CRM Support"
        )

        ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock).upsert_thread(
            external_thread_id="19c16_sticky_excl",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="NoBroker Visit Coordination",
            card_summary="Harshitha shared Sunday slot details.",
            overlay_meta={
                "sender_handle": "harshitha.n1@nobroker.in",
                "sender_display_name": "harshitha.n1@nobroker.in",
                "to_handles": [
                    "meetmahendra.gurav@gmail.com",
                    "meetmahendra@gmail.com",
                ],
                "cc_handles": [
                    "dnyaneshwari143@gmail.com",
                    "builder-crm-support@nobroker.in",
                ],
                "sender_asks": ["Does Sunday 11 AM work?"],
                "draft_eligible": True,
                "card_summary_is_ai": True,
            },
            thread_id="thr_sticky_excl",
            now_utc=FIXED_NOW,
        )

    tok = card_svc.issue_card_token(
        tenant_id="t_v2016", user_id=14, thread_id="thr_sticky_excl"
    )
    r_open = client.get(f"/mail/triage/{tok}", headers={"Accept": "text/html"})
    csrf_tok = r_open.cookies.get("csrf_token", "")
    post_hdrs = {"X-CSRF-Token": csrf_tok, "X-Requested-With": "fetch"}

    # Stage initial default Reply-All draft
    r_stage = client.post(
        f"/mail/triage/{tok}/stage",
        json={"raw_voice_gist": "Sunday 11 AM works well."},
        headers=post_hdrs,
    )
    assert r_stage.status_code == 200
    assert r_stage.json()["draft"]["to_handles"] == [
        "harshitha.n1@nobroker.in",
        "meetmahendra@gmail.com",
    ]
    assert r_stage.json()["draft"]["cc_handles"] == [
        "dnyaneshwari143@gmail.com",
        "builder-crm-support@nobroker.in",
    ]

    # Remove `meetmahendra@gmail.com` via `remove_recipient_handle`
    r_rem = client.post(
        f"/mail/triage/{tok}/stage",
        json={
            "recipient_only_update": True,
            "remove_recipient_handle": "meetmahendra@gmail.com",
        },
        headers=post_hdrs,
    )
    assert r_rem.status_code == 200
    assert r_rem.json()["draft"]["to_handles"] == ["harshitha.n1@nobroker.in"]
    assert "meetmahendra@gmail.com" not in r_rem.json()["draft"]["to_handles"]

    async with container.vault_pool.acquire_user_session("t_v2016", 14, write=False) as h_meta:
        thr_after_rem = ThreadAndEventRepo(
            h_meta.session, container.cipher, h_meta.keys, clock=clock
        ).get_thread_by_id("thr_sticky_excl")
        assert thr_after_rem is not None
        assert "meetmahendra@gmail.com" in (
            thr_after_rem.overlay_meta.get("excluded_reply_handles") or []
        )

    # Toggle `reply_all=False` (`Reply Only`)
    r_only = client.post(
        f"/mail/triage/{tok}/stage",
        json={"recipient_only_update": True, "reply_all": False},
        headers=post_hdrs,
    )
    assert r_only.status_code == 200
    assert r_only.json()["draft"]["to_handles"] == ["harshitha.n1@nobroker.in"]
    assert r_only.json()["draft"]["cc_handles"] == []

    # Toggle back to `reply_all=True` (`Reply All`) -> `meetmahendra@gmail.com` MUST remain excluded!
    r_back_all = client.post(
        f"/mail/triage/{tok}/stage",
        json={"recipient_only_update": True, "reply_all": True},
        headers=post_hdrs,
    )
    assert r_back_all.status_code == 200
    restored = r_back_all.json()["draft"]
    assert restored["to_handles"] == ["harshitha.n1@nobroker.in"]
    assert "meetmahendra@gmail.com" not in restored["to_handles"]
    assert restored["cc_handles"] == [
        "dnyaneshwari143@gmail.com",
        "builder-crm-support@nobroker.in",
    ]

    await container.vault_pool.close_all_and_zero_ram()


def _flatten_locale_keys(node: Mapping[str, Any], prefix: str = "") -> set[str]:
    out: set[str] = set()
    for k, v in node.items():
        full = f"{prefix}.{k}" if prefix else str(k)
        if isinstance(v, dict):
            out.update(_flatten_locale_keys(v, full))
        else:
            out.add(full)
    return out


@pytest.mark.asyncio
async def test_5_retry_ai_draft_preserves_reply_all_hardened_fullscreen_and_ui_guard(
    tmp_path: Path,
) -> None:
    """Test 5: `Retry AI draft` preserves default Reply-All + hardened fullscreen JS + `UI-GUARD`."""
    mobile_tpl = (TEMPLATES_DIR / "mobile_card.html").read_text(encoding="utf-8")
    desktop_tpl = (TEMPLATES_DIR / "desktop_workspace.html").read_text(encoding="utf-8")
    locale_data: dict[str, Any] = json.loads(
        (LOCALES_DIR / "en_US.json").read_text(encoding="utf-8")
    )
    valid_i18n_keys = _flatten_locale_keys(locale_data)

    # 1. `Retry AI draft` form has `0` `name="reply_all" value="false"`
    retry_key_idx = mobile_tpl.index("retry_ai_draft_primary")
    retry_form_start = mobile_tpl.rfind("<form", 0, retry_key_idx)
    retry_form_end = mobile_tpl.index("</form>", retry_key_idx) + len("</form>")
    retry_form_html = mobile_tpl[retry_form_start:retry_form_end]
    assert 'name="reply_all"' not in retry_form_html
    assert 'value="false"' not in retry_form_html

    # Also verify E2E that clicking `Retry AI draft` (empty POST `/stage`) after a failed draft stages Reply-All!
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / "vaults_t5",
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container.ensure_user_vault("t_v2016", 15)
    app_core = MailOrganizerApplication(container=container)
    card_svc = app_core.card_service
    api = FastAPI()
    api.include_router(create_mobile_card_router(card_svc))
    client = TestClient(api)

    async with container.vault_pool.acquire_user_session("t_v2016", 15, write=True) as h:
        VaultProfileAndConsentRepo(
            h.session, container.cipher, h.keys, clock=clock
        ).upsert_user_profile(
            user_id=15,
            current_title="Founder",
            owned_domains=(),
            self_aliases=("meetmahendra.gurav@gmail.com",),
        )
        ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock).upsert_thread(
            external_thread_id="19c16_retry_ra",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="Retry Reply-All Verification",
            card_summary="Harshitha asked for confirmation.",
            overlay_meta={
                "sender_handle": "harshitha.n1@nobroker.in",
                "sender_display_name": "Harshitha N",
                "to_handles": ["meetmahendra.gurav@gmail.com"],
                "cc_handles": [
                    "dnyaneshwari143@gmail.com",
                    "builder-crm-support@nobroker.in",
                ],
                "sender_asks": ["Confirm Sunday visit?"],
                "draft_eligible": True,
            },
            thread_id="thr_retry_ra",
            now_utc=FIXED_NOW,
        )
        DraftAndChaseRepo(h.session, container.cipher, h.keys, clock=clock).stage_or_bump_draft(
            _make_draft_dto(
                draft_id="dr_retry_failed",
                thread_id="thr_retry_ra",
                status=DraftStatus.DRAFT_GENERATION_FAILED,
                to_handles=("harshitha.n1@nobroker.in",),
                subject="Re: Retry Reply-All Verification",
                body_text="",
            ),
            now_utc=FIXED_NOW,
        )

    tok = card_svc.issue_card_token(
        tenant_id="t_v2016", user_id=15, thread_id="thr_retry_ra"
    )
    r_paused = client.get(f"/mail/triage/{tok}", headers={"Accept": "text/html"})
    assert r_paused.status_code == 200
    assert "Retry AI draft" in r_paused.text
    csrf_tok = r_paused.cookies.get("csrf_token", "")
    r_retry = client.post(
        f"/mail/triage/{tok}/stage",
        json={},
        headers={"X-CSRF-Token": csrf_tok, "X-Requested-With": "fetch"},
    )
    assert r_retry.status_code == 200
    retried_draft = r_retry.json()["draft"]
    assert retried_draft["to_handles"] == ["harshitha.n1@nobroker.in"]
    assert retried_draft["cc_handles"] == [
        "dnyaneshwari143@gmail.com",
        "builder-crm-support@nobroker.in",
    ]
    await container.vault_pool.close_all_and_zero_ram()

    # 2. Hardened Fullscreen invariants in `mobile_card.html`
    assert (
        'document.addEventListener("click", tryAutoEnterFullscreenOnFirstGesture, { capture: true })'
        in mobile_tpl
    )
    assert (
        'document.addEventListener("pointerup", tryAutoEnterFullscreenOnFirstGesture'
        not in mobile_tpl
    )
    assert "let fsRequestInFlight = false;" in mobile_tpl
    assert "let explicitFsExitRequested = false;" in mobile_tpl
    assert "function openExternalChromeIntentFallback()" in mobile_tpl
    assert "package=com.android.chrome" in mobile_tpl

    # 3. `UI-GUARD` across `mobile_card.html` & `desktop_workspace.html`
    safe_filter_re = re.compile(r"\|\s*safe\b")
    inline_handler_re = re.compile(r"\son[a-z]+\s*=", re.IGNORECASE)
    i18n_call_re = re.compile(r"""\bt\(\s*['"]([^'"]+)['"]""")

    for tpl_name, tpl_src in (
        ("mobile_card.html", mobile_tpl),
        ("desktop_workspace.html", desktop_tpl),
    ):
        assert safe_filter_re.search(tpl_src) is None, f"Forbidden `| safe` in {tpl_name}"
        # Check HTML markup outside `<script>` blocks for inline `on*=` attributes
        html_without_scripts = re.sub(
            r"<script\b[^>]*>[\s\S]*?</script>", "", tpl_src, flags=re.IGNORECASE
        )
        assert (
            inline_handler_re.search(html_without_scripts) is None
        ), f"Forbidden inline `on*=` handler in {tpl_name}"
        referenced_keys = set(i18n_call_re.findall(tpl_src))
        assert referenced_keys, f"Expected t() keys in {tpl_name}"
        missing_keys = referenced_keys - valid_i18n_keys
        assert not missing_keys, f"Missing i18n keys in en_US.json for {tpl_name}: {missing_keys}"
