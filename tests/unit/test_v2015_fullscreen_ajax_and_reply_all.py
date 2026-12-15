# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Offline Verification Suite for `v2.0.15` (`STEP_04C` v1.7 `PROC-C15` & `STEP_05A` UX Spec `v1.10`).

Verifies (`0` live Gemini API calls):
1. Pure `compute_default_reply_all_recipients`: default Reply-All across multi-To & Cc, pruning of
   `self_aliases`, `bounced_recipients`, `noreply@`, and `mailer-daemon@`, and strict Reply-Only locks
   for `is_bcc_recipient=True`, `is_private_1to1=True`, and `reply_all_requested=False`.
2. Clean `ContactRepo` member name resolution + humanized local-part fallback + shared first-name
   disambiguation (`Rahul S., Rahul G. +2`) + zero `<...>` brackets or duplicate `email (email)`.
3. End-to-end Mobile & Desktop `/stage` contract: default Reply-All when `reply_all` omitted, instant
   zero-LLM `recipient_only_update` toggle to Reply-Only and back to Reply-All, individual `×` chip
   removal (protecting the sole remaining `To` recipient), and `HTTP 422` BCC leak block.
4. Zero-Install Fullscreen & AJAX Card-Swap Mobile Deck DOM/CSS/JS invariants: outer-scroll mobile
   `.resq-shell` (`min-block-size: 100dvh`, sticky bottom ribbon, `scroll-padding-bottom`), First-Tap
   `requestFullscreen({ navigationUI: "hide" })`, `#resq-fullscreen-btn` (`⛶`), `mo2_fs_user_exited`,
   and `navigateCardAjax` card swap.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from core_platform.app.auth.jwt_utils import create_jwt_token

from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    DekScope,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    OccasionKind,
    RecipientAction,
    RelationshipTier,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import StagedDraftDto
from mail_organizer_v1.domain.triage_decision_policy import compute_default_reply_all_recipients
from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
from mail_organizer_v1.plugin import MailOrganizerApplication
from mail_organizer_v1.storage.repositories import (
    CommitmentAndOccasionRepo,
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
    _resolve_recipient_chips,
    create_mobile_card_router,
)

FIXED_NOW = datetime(2026, 12, 15, 14, 0, 0, tzinfo=timezone.utc)


def _make_noop_mail_port() -> Any:
    class _NoopMailPort:
        async def fetch_send_as_aliases(self, tenant_id: str, user_id: int) -> tuple[str, ...]:
            _ = (tenant_id, user_id)
            return ("mahendra@owner.example", "m.gurav@owner.example")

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


def test_compute_default_reply_all_recipients_pruning_and_safety_locks() -> None:
    """Verify pure `PROC-C15` recipient derivation across Reply-All, pruning, BCC, and Private-1:1 locks."""
    res = compute_default_reply_all_recipients(
        sender_handle="Rahul Sharma <rahul.sharma@nobroker.example>",
        thread_to_handles=(
            "mahendra@owner.example",
            "priya.nair@nobroker.example",
            "dead.box@nobroker.example",
            "noreply@alerts.example",
        ),
        thread_cc_handles=(
            "amit.verma@nobroker.example",
            "PRIYA.NAIR@nobroker.example",
            "m.gurav@owner.example",
            "mailer-daemon@googlemail.com",
            "neha.joshi@partner.example",
        ),
        self_aliases=("mahendra@owner.example", "m.gurav@owner.example"),
        bounced_recipients=("dead.box@nobroker.example",),
        is_bcc_recipient=False,
        is_private_1to1=False,
        reply_all_requested=True,
    )
    assert res.to_handles == (
        "rahul.sharma@nobroker.example",
        "priya.nair@nobroker.example",
    )
    assert res.cc_handles == (
        "amit.verma@nobroker.example",
        "neha.joshi@partner.example",
    )
    assert res.is_reply_all is True
    assert res.total_eligible_count == 4

    # Explicit Reply-Only collapses to primary sender while preserving total_eligible_count for badge UI
    only_res = compute_default_reply_all_recipients(
        sender_handle="rahul.sharma@nobroker.example",
        thread_to_handles=("priya.nair@nobroker.example",),
        thread_cc_handles=("amit.verma@nobroker.example",),
        self_aliases=("mahendra@owner.example",),
        reply_all_requested=False,
    )
    assert only_res.to_handles == ("rahul.sharma@nobroker.example",)
    assert only_res.cc_handles == ()
    assert only_res.is_reply_all is False
    assert only_res.total_eligible_count == 3

    # BCC & Private-1:1 locks strictly clamp to Reply-Only even when reply_all_requested=True
    bcc_res = compute_default_reply_all_recipients(
        sender_handle="chair@board.example",
        thread_to_handles=("member1@board.example",),
        thread_cc_handles=("member2@board.example",),
        is_bcc_recipient=True,
        reply_all_requested=True,
    )
    assert bcc_res.to_handles == ("chair@board.example",)
    assert bcc_res.cc_handles == ()
    assert bcc_res.is_reply_all is False
    assert bcc_res.total_eligible_count == 1

    priv_res = compute_default_reply_all_recipients(
        sender_handle="friend@personal.example",
        thread_to_handles=("group@personal.example",),
        thread_cc_handles=("other@personal.example",),
        is_private_1to1=True,
        reply_all_requested=True,
    )
    assert priv_res.to_handles == ("friend@personal.example",)
    assert priv_res.cc_handles == ()
    assert priv_res.is_reply_all is False
    assert priv_res.total_eligible_count == 1


@pytest.mark.asyncio
async def test_v2015_fullscreen_ajax_default_reply_all_and_member_chips_e2e(
    tmp_path: Path,
) -> None:
    """Verify Mobile + Desktop Default Reply-All, member chips, chip removal, and Zero-Install Fullscreen/AJAX."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / "vaults_v2015",
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container.ensure_user_vault("t_v2015", 7)
    app_core = MailOrganizerApplication(container=container)
    card_svc = app_core.card_service
    desktop_svc = app_core.desktop_service

    api = FastAPI()
    api.include_router(create_mobile_card_router(card_svc))
    api.include_router(create_desktop_and_admin_router(desktop_svc))
    client = TestClient(api)

    async with container.vault_pool.acquire_user_session("t_v2015", 7, write=True) as h:
        prof_repo = VaultProfileAndConsentRepo(h.session, container.cipher, h.keys, clock=clock)
        prof_repo.upsert_user_profile(
            user_id=7,
            current_title="Founder",
            owned_domains=("owner.example",),
            self_aliases=("mahendra@owner.example", "m.gurav@owner.example"),
        )
        c_repo = ContactAndIdentityRepo(h.session, container.cipher, h.keys, clock=clock)
        c_repo.upsert_contact(
            handle="rahul.sharma@nobroker.example",
            display_name="Rahul Sharma",
            relationship_tier=RelationshipTier.VENDOR,
            now_utc=FIXED_NOW,
        )
        c_repo.upsert_contact(
            handle="rahul.gupta@nobroker.example",
            display_name="Rahul Gupta",
            relationship_tier=RelationshipTier.VENDOR,
            now_utc=FIXED_NOW,
        )
        # Deliberately omit ContactRepo rows for priya.nair & amit_verma to test humanized fallback!
        chip_check = _resolve_recipient_chips(
            c_repo,
            to_handles=(
                "rahul.sharma@nobroker.example",
                "rahul.gupta@nobroker.example",
            ),
            cc_handles=(
                "<priya.nair@nobroker.example>",
                "amit_verma@nobroker.example",
            ),
            primary_sender_handle="rahul.sharma@nobroker.example",
            fallback_sender_name="Rahul Sharma",
        )
        # Two Rahuls disambiguate to "Rahul S., Rahul G. +2" with clean humanized names and zero "<" / ">"
        assert chip_check["recipients_compact"] == "Rahul S., Rahul G. +2"
        assert [c["display_name"] for c in chip_check["cc_chips"]] == [
            "Priya Nair",
            "Amit Verma",
        ]
        assert all("<" not in c["display_name"] and ">" not in c["display_name"] for c in chip_check["cc_chips"])

        t_repo = ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock)
        thr = t_repo.upsert_thread(
            external_thread_id="19c15_nobroker",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="Welcome to NoBroker Buyer Benefit Program",
            card_summary="Rahul shared shortlist options and asked to confirm Sunday 11 AM site visit.",
            overlay_meta={
                "sender_handle": "rahul.sharma@nobroker.example",
                "sender_display_name": "Rahul Sharma",
                "to_handles": [
                    "mahendra@owner.example",
                    "priya.nair@nobroker.example",
                    "bounced.agent@nobroker.example",
                ],
                "cc_handles": [
                    "amit_verma@nobroker.example",
                    "noreply@nobroker.example",
                ],
                "bounced_recipients": ["bounced.agent@nobroker.example"],
                "sender_asks": ["Confirm Sunday 11 AM site visit?"],
                "draft_eligible": True,
                "card_summary_is_ai": True,
            },
            thread_id="thr_v2015_main",
            now_utc=FIXED_NOW,
        )

        # Second thread with Private 1:1 bereavement occasion lock to verify automatic Reply-Only clamp
        friend_c = c_repo.upsert_contact(
            handle="vikram@client.example",
            display_name="Vikram Desai",
            relationship_tier=RelationshipTier.VIP,
            now_utc=FIXED_NOW,
        )
        assert friend_c is not None
        CommitmentAndOccasionRepo(
            h.session, container.cipher, h.keys, clock=clock
        ).upsert_occasion_event(
            contact_id=friend_c.contact_id,
            occasion_kind=OccasionKind.BEREAVEMENT,
            occurred_at_utc=FIXED_NOW,
            context_note="Family bereavement",
            dek_scope=DekScope.PERSONAL,
            private_1to1_only=True,
        )
        t_repo.upsert_thread(
            external_thread_id="19c15_priv1to1",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.ACKNOWLEDGE_RECEIPT,
            urgency_tier=UrgencyTier.HIGH,
            subject="Personal Note",
            card_summary="Private personal update.",
            overlay_meta={
                "sender_handle": "vikram@client.example",
                "sender_display_name": "Vikram Desai",
                "to_handles": ["mahendra@owner.example", "colleague@client.example"],
                "cc_handles": ["team@client.example"],
                "draft_eligible": True,
            },
            thread_id="thr_v2015_priv",
            now_utc=FIXED_NOW,
        )

    tok_main = card_svc.issue_card_token(tenant_id="t_v2015", user_id=7, thread_id=thr.thread_id)
    tok_priv = card_svc.issue_card_token(
        tenant_id="t_v2015", user_id=7, thread_id="thr_v2015_priv"
    )

    # 1. Stage draft WITHOUT passing `reply_all` -> must default to Reply-All (Rahul + Priya in To, Amit in Cc; self, bounce & noreply pruned!)
    r_init = client.get(f"/mail/triage/{tok_main}", headers={"Accept": "text/html"})
    assert r_init.status_code == 200
    csrf_tok = r_init.cookies.get("csrf_token", "")
    post_hdrs = {"X-CSRF-Token": csrf_tok, "X-Requested-With": "fetch"}

    r_stage_default = client.post(
        f"/mail/triage/{tok_main}/stage",
        json={"raw_voice_gist": "Sunday 11 AM works well for the site visit."},
        headers=post_hdrs,
    )
    assert r_stage_default.status_code == 200
    staged_json = r_stage_default.json()["draft"]
    assert staged_json["to_handles"] == [
        "rahul.sharma@nobroker.example",
        "priya.nair@nobroker.example",
    ]
    assert staged_json["cc_handles"] == ["amit_verma@nobroker.example"]
    original_body = staged_json["body_text"]
    assert "Sunday" in original_body or "site visit" in original_body

    # 2. Verify Mobile HTML renders Zero-Install Fullscreen, AJAX card-swap, outer-scroll sticky dock, compact header & chips
    r_html = client.get(f"/mail/triage/{tok_main}", headers={"Accept": "text/html"})
    assert r_html.status_code == 200
    html = r_html.text

    # Fullscreen + AJAX + outer-scroll mobile CSS invariants
    assert 'id="resq-fullscreen-btn"' in html
    assert 'data-ui-guard="resq-fullscreen-toggle"' in html
    assert "mo2_fs_user_exited" in html
    assert 'requestFullscreen({ navigationUI: "hide" })' in html
    assert "async function navigateCardAjax(" in html
    assert "scroll-padding-bottom:" in html
    assert "min-block-size: 100dvh;" in html
    assert "position: sticky;" in html
    # Confirm mobile base `.resq-shell` block does NOT trap window scroll with `overflow: hidden`
    base_resq_shell_css = html.split(".resq-shell {", 1)[1].split("}", 1)[0]
    assert "overflow: hidden" not in base_resq_shell_css

    # Compact single-line Reply-All recipient header + segmented toggle + member name chips
    assert 'data-ui-guard="compact-recipient-header"' in html
    assert "Reply All · Rahul, Priya +1 ▾" in html
    assert 'data-ui-guard="reply-mode-segmented"' in html
    assert "Reply All (3)" in html
    assert "Reply Only (1)" in html
    assert 'data-ui-guard="recipient-member-chips"' in html
    assert "Rahul Sharma" in html
    assert "Priya Nair" in html
    assert "Amit Verma" in html

    # 3. Remove individual Cc chip (`amit_verma@nobroker.example`) via zero-LLM `recipient_only_update`
    r_rem_cc = client.post(
        f"/mail/triage/{tok_main}/stage",
        json={
            "recipient_only_update": True,
            "remove_recipient_handle": "amit_verma@nobroker.example",
        },
        headers=post_hdrs,
    )
    assert r_rem_cc.status_code == 200
    after_rem = r_rem_cc.json()["draft"]
    assert after_rem["to_handles"] == [
        "rahul.sharma@nobroker.example",
        "priya.nair@nobroker.example",
    ]
    assert after_rem["cc_handles"] == []
    assert after_rem["body_text"] == original_body

    # 4. Toggle to `Reply Only` (`reply_all=False`, `recipient_only_update=True`) -> collapses to Rahul only, preserves prose!
    r_only = client.post(
        f"/mail/triage/{tok_main}/stage",
        json={"recipient_only_update": True, "reply_all": False},
        headers=post_hdrs,
    )
    assert r_only.status_code == 200
    only_draft = r_only.json()["draft"]
    assert only_draft["to_handles"] == ["rahul.sharma@nobroker.example"]
    assert only_draft["cc_handles"] == []
    assert only_draft["body_text"] == original_body

    # Attempting to remove the sole remaining `To` recipient protects it so draft is never recipient-less
    r_rem_last = client.post(
        f"/mail/triage/{tok_main}/stage",
        json={
            "recipient_only_update": True,
            "remove_recipient_handle": "rahul.sharma@nobroker.example",
        },
        headers=post_hdrs,
    )
    assert r_rem_last.status_code == 200
    assert r_rem_last.json()["draft"]["to_handles"] == ["rahul.sharma@nobroker.example"]

    r_only_html = client.get(f"/mail/triage/{tok_main}", headers={"Accept": "text/html"})
    assert "Reply · Rahul Sharma ▾" in r_only_html.text

    # 5. Toggle back to `Reply All` (`reply_all=True`, `recipient_only_update=True`) -> restores non-excluded participants while keeping `×`-removed chip excluded (`v2.0.16` sticky exclusion)
    r_back_all = client.post(
        f"/mail/triage/{tok_main}/stage",
        json={"recipient_only_update": True, "reply_all": True},
        headers=post_hdrs,
    )
    assert r_back_all.status_code == 200
    restored = r_back_all.json()["draft"]
    assert restored["to_handles"] == [
        "rahul.sharma@nobroker.example",
        "priya.nair@nobroker.example",
    ]
    assert restored["cc_handles"] == []

    # Explicit re-add of `amit_verma@nobroker.example` clears sticky exclusion and restores all 3 chips
    r_readd_cc = client.post(
        f"/mail/triage/{tok_main}/stage",
        json={
            "recipient_only_update": True,
            "reply_all": True,
            "cc_handles": ["amit_verma@nobroker.example"],
        },
        headers=post_hdrs,
    )
    assert r_readd_cc.status_code == 200
    assert r_readd_cc.json()["draft"]["cc_handles"] == ["amit_verma@nobroker.example"]

    # 6. Private 1:1 occasion thread defaults safely to Reply-Only without error, and blocks explicit `reply_all=True` (HTTP 422)
    r_priv_default = client.post(
        f"/mail/triage/{tok_priv}/stage",
        json={"raw_voice_gist": "Thinking of you and your family."},
        headers=post_hdrs,
    )
    assert r_priv_default.status_code == 200
    assert r_priv_default.json()["draft"]["to_handles"] == ["vikram@client.example"]
    assert r_priv_default.json()["draft"]["cc_handles"] == []

    r_priv_blocked = client.post(
        f"/mail/triage/{tok_priv}/stage",
        json={"raw_voice_gist": "Thinking of you.", "reply_all": True},
        headers=post_hdrs,
    )
    assert r_priv_blocked.status_code == 422

    # 7. Desktop Pane 4 Congruence check
    desk_jwt = create_jwt_token(
        principal_id="user_7",
        roles=["inbox_user"],
        permitted_apps=["mail_organizer"],
        tenant_id="t_v2015",
    )
    desk_hdrs = {"Authorization": f"Bearer {desk_jwt}"}
    r_desk = client.get(
        f"{ADMIN_APP_PREFIX}/workspace?thread_id=thr_v2015_main",
        headers=desk_hdrs,
    )
    assert r_desk.status_code == 200
    desk_html = r_desk.text
    assert 'data-ui-guard="desktop-reply-mode-segmented"' in desk_html
    assert 'data-ui-guard="desktop-recipient-member-chips"' in desk_html
    assert "Reply All (3)" in desk_html
    assert "Rahul Sharma" in desk_html
    assert "Priya Nair" in desk_html
    assert "Amit Verma" in desk_html

    await container.vault_pool.close_all_and_zero_ram()
