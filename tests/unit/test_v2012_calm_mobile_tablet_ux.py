# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Offline Verification Suite for `v2.0.12` (`STEP_05A` v1.6 `PROC-U11` & UX Spec `v1.6`).

Verifies (`0` live Gemini calls):
1. Boxless editorial Main Message (`verdict-heading` + `editorial-body`) with automatic 3-line clamp
   (`is-clamped` + `editorial-read-more-btn`) on lengthy summaries vs unclamped short summaries.
2. Single-row horizontal-scroll Key Changes rail ordered by decision impact
   (`Money/Amounts -> SLA/Deadlines -> Commercial Terms`), keeping subtle strikethrough (`delta-old` -> `delta-new`)
   and exposing `<dialog id="all-changes-dialog" ... closedby="any">`.
3. Unfolded soft borderless Latest-First Story feed (newest turn rendered before older turns) with
   folded per-turn `mobile-reference-drawer` (`Raw ↗`) and header `original-ref-dialog` (`Original ↗`).
4. Auto-Adaptive Bottom Decision Ribbon with `0px` same-spot `ribbon-set-toggle-btn` (`Tools ⇄ Decide`),
   client-side passive 3-gesture thumb detector (`mo2_thumb_side`), and zero leaked state-machine enum badges.
5. Responsive Phone / Landscape / Tablet Left Queue Rail (`>= 900px`) / Foldable (`horizontal-viewport-segments: 2`)
   and modal `<dialog>` scroll-chaining containment (`overscroll-behavior: contain`).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    DekScope,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EventDirection,
    RecipientAction,
    RelationshipTier,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import CntRevDiffRow, StagedDraftDto
from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
from mail_organizer_v1.plugin import MailOrganizerApplication
from mail_organizer_v1.storage.repositories import (
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    ThreadAndEventRepo,
)
from mail_organizer_v1.surfaces.mobile_card_routes import create_mobile_card_router

FIXED_NOW = datetime(2026, 12, 15, 11, 30, 0, tzinfo=timezone.utc)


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


@pytest.mark.asyncio
async def test_v2012_editorial_hierarchy_impact_changes_latest_story_and_adaptive_ribbon(
    tmp_path: Path,
) -> None:
    """Verify `PROC-U11` v1.6 Mobile/Tablet/Foldable UX invariants end-to-end offline."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / "vaults_v2012",
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container.ensure_user_vault("t_ux", 4)
    app_core = MailOrganizerApplication(container=container)
    card_svc = app_core.card_service

    api = FastAPI()
    api.include_router(create_mobile_card_router(card_svc))
    client = TestClient(api)

    long_summary = (
        "Arjun reduced the total quote by ₹35k to ₹4.20L (GST inclusive) and accepted the 30% advance term. "
        "He also upgraded hardware warranty to 2 years and confirmed a 14-day delivery SLA, provided we "
        "confirm before the Pune factory batch cutoff at 5 PM today."
    )

    # Deliberately supply changes out of priority order (Terms first, SLA second, Money last)
    # to verify impact-priority sorting puts Money first, SLA second, Terms third.
    unsorted_changes = (
        CntRevDiffRow(
            slot_label="hardware_warranty",
            cnt_baseline="1 year",
            rev_current="2 years",
            delta_summary="+1 yr",
            source_citation="EMAIL|Arjun|2026-12-15",
        ),
        CntRevDiffRow(
            slot_label="delivery_sla",
            cnt_baseline="21 days",
            rev_current="14 days",
            delta_summary="-7 days",
            source_citation="EMAIL|Arjun|2026-12-15",
        ),
        CntRevDiffRow(
            slot_label="total_quote_amount",
            cnt_baseline="₹4.55L",
            rev_current="₹4.20L",
            delta_summary="-₹35k",
            source_citation="EMAIL|Arjun|2026-12-15",
        ),
    )

    async with container.vault_pool.acquire_user_session("t_ux", 4, write=True) as h:
        c_repo = ContactAndIdentityRepo(h.session, container.cipher, h.keys, clock=clock)
        arjun = c_repo.upsert_contact(
            handle="arjun@vendor.example",
            display_name="Arjun Kulkarni",
            relationship_tier=RelationshipTier.VENDOR,
            now_utc=FIXED_NOW,
        )
        assert arjun is not None
        t_repo = ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock)
        thr = t_repo.upsert_thread(
            external_thread_id="19c0011223344",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.READY_TO_SEND,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.CRITICAL_CUTOFF,
            subject="Finalize Q4 Vendor Quote",
            card_summary=long_summary,
            cnt_rev_rows=unsorted_changes,
            overlay_meta={
                "sender_handle": "arjun@vendor.example",
                "sender_display_name": "Arjun Kulkarni",
                "sender_asks": ["Approve revised ₹4.2L quote before 5 PM today?"],
                "draft_eligible": True,
            },
            thread_id="thr_v2012_long",
            now_utc=FIXED_NOW,
        )
        # Append chronological events (Dec 12 older, Dec 15 newer)
        t_repo.append_event(
            thread_id=thr.thread_id,
            external_msg_id="msg_old_dec12",
            root_claim_hash="hash_old_dec12",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            direction=EventDirection.INBOUND,
            sender_contact_id=arjun.contact_id,
            occurred_at_utc=FIXED_NOW - timedelta(days=3),
            raw_body="Initial quote submitted at ₹4.55L with 21-day timeline.",
            normalized_text="Initial quote submitted at ₹4.55L with 21-day timeline.",
        )
        t_repo.append_event(
            thread_id=thr.thread_id,
            external_msg_id="msg_new_dec15",
            root_claim_hash="hash_new_dec15",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            direction=EventDirection.INBOUND,
            sender_contact_id=arjun.contact_id,
            occurred_at_utc=FIXED_NOW - timedelta(minutes=18),
            raw_body="Revised final quote down to ₹4.20L inclusive of GST with 14-day SLA.",
            normalized_text="Revised final quote down to ₹4.20L inclusive of GST with 14-day SLA.",
        )
        DraftAndChaseRepo(h.session, container.cipher, h.keys, clock=clock).stage_or_bump_draft(
            StagedDraftDto(
                draft_id="dr_v2012_1",
                thread_id=thr.thread_id,
                draft_version=1,
                draft_mode=DraftMode.FULL_PROSE_DRAFT,
                dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
                status=DraftStatus.STAGED,
                to_handles=("arjun@vendor.example",),
                cc_handles=(),
                subject="Re: Finalize Q4 Vendor Quote",
                body_text="Hi Arjun, approved at ₹4.20L with the 14-day SLA.",
                voice_gist_pills=(),
                readback_chips=(),
                track_changes_html_tokens=(),
                attached_vault_ids=(),
                mixed_domain_warning=False,
                unshared_cloud_link_warning=False,
                unshared_drive_urls=(),
                send_after_utc=None,
            ),
            now_utc=FIXED_NOW,
        )

        # Short summary thread to verify no 3-line clamp toggle when short
        thr_short = t_repo.upsert_thread(
            external_thread_id="19c0099887766",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Quick lunch check",
            card_summary="Confirm 1 PM lunch tomorrow.",
            overlay_meta={
                "sender_handle": "arjun@vendor.example",
                "sender_display_name": "Arjun Kulkarni",
                "draft_eligible": True,
            },
            thread_id="thr_v2012_short",
            now_utc=FIXED_NOW,
        )

    tok_long = card_svc.issue_card_token(tenant_id="t_ux", user_id=4, thread_id=thr.thread_id)
    tok_short = card_svc.issue_card_token(tenant_id="t_ux", user_id=4, thread_id=thr_short.thread_id)

    res = client.get(f"/mail/triage/{tok_long}", headers={"Accept": "text/html"})
    assert res.status_code == 200
    html = res.text

    # 1. Boxless Editorial Main Message + 3-line clamp on long summary + monogram
    assert 'class="verdict-heading"' in html
    assert "Approve revised ₹4.2L quote before 5 PM today?" in html
    assert "is-clamped" in html
    assert 'id="editorial-read-more-btn"' in html
    assert ">AK<" in html

    # Short summary omits clamp and Read more button
    res_short = client.get(f"/mail/triage/{tok_short}", headers={"Accept": "text/html"})
    assert res_short.status_code == 200
    assert 'id="editorial-read-more-btn"' not in res_short.text
    assert 'class="editorial-body is-clamped"' not in res_short.text

    # 2. Zero leaked internal state-machine enum badges on main decision card canvas
    card_canvas_slice = html.split('<article class="decision-card" id="resq-swipe-card">', 1)[1].split("</article>", 1)[0]
    assert "Ball: You" not in card_canvas_slice
    assert "1-Tap Safe" not in card_canvas_slice
    assert "READY_TO_SEND" not in card_canvas_slice

    # 3. Impact-priority ordering on Key Changes rail: Quote (Money) -> SLA (Time) -> Warranty (Terms)
    rail_slice = html.split('<div class="changes-rail">', 1)[1].split("</section>", 1)[0]
    pos_quote = rail_slice.index("₹4.20L")
    pos_sla = rail_slice.index("14 days")
    pos_warranty = rail_slice.index("2 years")
    assert pos_quote < pos_sla < pos_warranty, rail_slice
    # Subtle strikethrough preserved
    assert 'class="delta-old">₹4.55L</span>' in rail_slice
    assert 'id="all-changes-dialog"' in html

    # 4. Unfolded Latest-First Story feed (newer ₹4.20L turn appears BEFORE older ₹4.55L turn) + folded Raw
    story_slice = html.split('id="resq-story-feed"', 1)[1].split("</div>\n                <div class=\"story-fade\">", 1)[0]
    assert story_slice.index("₹4.20L") < story_slice.index("₹4.55L")
    assert 'data-ui-guard="mobile-reference-drawer"' in story_slice
    assert 'id="original-ref-dialog"' in html

    # 5. Auto-Adaptive Bottom Decision Ribbon + Same-Spot Toggle + Responsive & Modal Rules
    assert 'id="resq-decision-ribbon"' in html
    assert 'id="ribbon-set-toggle-btn"' in html
    assert 'data-ribbon-set="decide"' in html
    assert 'data-ribbon-set="tools"' in html
    assert 'data-action="mobile-relook"' in html
    assert "mo2_thumb_side" in html
    assert "horizontal-viewport-segments: 2" in html
    assert "overscroll-behavior: contain" in html
    assert 'closedby="any"' in html


@pytest.mark.asyncio
async def test_v2013_pwa_shell_unified_readable_draft_action_signals_and_swipe_nav(
    tmp_path: Path,
) -> None:
    """Verify `PROC-U11` v1.8 (`v2.0.13`) PWA shell, Option 1 Unified Reply Card, action signals, and swipe nav."""
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / "vaults_v2013",
        clock=clock,
        mail_port=_make_noop_mail_port(),
    )
    container.ensure_user_vault("t_ux13", 9)
    app_core = MailOrganizerApplication(container=container)
    card_svc = app_core.card_service

    api = FastAPI()
    api.include_router(create_mobile_card_router(card_svc))
    client = TestClient(api)

    # 1. Standalone PWA Manifest & SVG Icon endpoints
    res_manifest = client.get("/mail/manifest.webmanifest")
    assert res_manifest.status_code == 200
    assert "application/manifest+json" in res_manifest.headers["content-type"]
    manifest_json = res_manifest.json()
    assert manifest_json["display"] == "standalone"
    assert manifest_json["start_url"] == "/mail/"

    res_icon = client.get("/mail/resq-icon.svg")
    assert res_icon.status_code == 200
    assert "image/svg+xml" in res_icon.headers["content-type"]

    multiline_draft = (
        "Hi Arjun,\n\n"
        "Approved at ₹4.20L (GST inclusive) with the 30% advance term.\n"
        "Please lock the 14-day Pune factory delivery slot and share the proforma invoice.\n\n"
        "Thanks,\nMahendra"
    )

    async with container.vault_pool.acquire_user_session("t_ux13", 9, write=True) as h:
        c_repo = ContactAndIdentityRepo(h.session, container.cipher, h.keys, clock=clock)
        arjun = c_repo.upsert_contact(
            handle="arjun@vendor.example",
            display_name="Arjun Kulkarni",
            relationship_tier=RelationshipTier.VENDOR,
            now_utc=FIXED_NOW,
        )
        assert arjun is not None
        t_repo = ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock)

        # Card 1: Multi-line ready draft + decision options + 1 turn (verifies singular "Story · 1 turn")
        thr_ready = t_repo.upsert_thread(
            external_thread_id="19c130001",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.READY_TO_SEND,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.CRITICAL_CUTOFF,
            subject="Pune Batch Slot Confirmation",
            card_summary="Confirm ₹4.20L batch slot before 5 PM.",
            overlay_meta={
                "sender_handle": "arjun@vendor.example",
                "sender_display_name": "Arjun Kulkarni",
                "decision_options": [
                    {"label": "Approve ₹4.20L", "gist": "Approve revised ₹4.20L quote and 14-day SLA"},
                    {"label": "Counter ₹4.05L", "gist": "Counter at ₹4.05L with immediate PO"},
                    {"label": "Hold till Friday", "gist": "Request slot hold until Friday morning"},
                ],
                "draft_eligible": True,
            },
            thread_id="thr_v2013_ready",
            now_utc=FIXED_NOW,
        )
        t_repo.append_event(
            thread_id=thr_ready.thread_id,
            external_msg_id="msg_v2013_single",
            root_claim_hash="hash_v2013_single",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            direction=EventDirection.INBOUND,
            sender_contact_id=arjun.contact_id,
            occurred_at_utc=FIXED_NOW - timedelta(minutes=10),
            raw_body="Please confirm the ₹4.20L Pune factory slot before 5 PM.",
            normalized_text="Please confirm the ₹4.20L Pune factory slot before 5 PM.",
        )
        DraftAndChaseRepo(h.session, container.cipher, h.keys, clock=clock).stage_or_bump_draft(
            StagedDraftDto(
                draft_id="dr_v2013_ready",
                thread_id=thr_ready.thread_id,
                draft_version=1,
                draft_mode=DraftMode.FULL_PROSE_DRAFT,
                dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
                status=DraftStatus.STAGED,
                to_handles=("arjun@vendor.example",),
                cc_handles=(),
                subject="Re: Pune Batch Slot Confirmation",
                body_text=multiline_draft,
                voice_gist_pills=(),
                readback_chips=(),
                track_changes_html_tokens=(),
                attached_vault_ids=(),
                mixed_domain_warning=False,
                unshared_cloud_link_warning=False,
                unshared_drive_urls=(),
                send_after_utc=None,
            ),
            now_utc=FIXED_NOW,
        )

        # Card 2: Failed draft synthesis (not background-synthesizing) -> inline Draft Paused inside Unified Reply Card
        thr_paused = t_repo.upsert_thread(
            external_thread_id="19c130002",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Verify Bima Central Contact",
            card_summary="Action required to verify contact details.",
            overlay_meta={
                "sender_handle": "info@bimacentral.example",
                "sender_display_name": "Info",
                "draft_eligible": True,
                "bg_synthesized": True,
            },
            thread_id="thr_v2013_paused",
            now_utc=FIXED_NOW - timedelta(minutes=5),
        )
        DraftAndChaseRepo(h.session, container.cipher, h.keys, clock=clock).stage_or_bump_draft(
            StagedDraftDto(
                draft_id="dr_v2013_failed",
                thread_id=thr_paused.thread_id,
                draft_version=1,
                draft_mode=DraftMode.FULL_PROSE_DRAFT,
                dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
                status=DraftStatus.DRAFT_GENERATION_FAILED,
                to_handles=("info@bimacentral.example",),
                cc_handles=(),
                subject="Re: Verify Bima Central Contact",
                body_text="",
                voice_gist_pills=(),
                readback_chips=(),
                track_changes_html_tokens=(),
                attached_vault_ids=(),
                mixed_domain_warning=False,
                unshared_cloud_link_warning=False,
                unshared_drive_urls=(),
                send_after_utc=None,
            ),
            now_utc=FIXED_NOW,
        )

    tok_ready = card_svc.issue_card_token(tenant_id="t_ux13", user_id=9, thread_id=thr_ready.thread_id)
    tok_paused = card_svc.issue_card_token(tenant_id="t_ux13", user_id=9, thread_id=thr_paused.thread_id)

    res_ready = client.get(f"/mail/triage/{tok_ready}", headers={"Accept": "text/html"})
    assert res_ready.status_code == 200
    html_ready = res_ready.text

    # 2. Locked 100dvh PWA App Shell + Top Chevrons + Full-Card Swipe Hook
    assert '<link rel="manifest" href="/mail/manifest.webmanifest">' in html_ready
    assert "block-size: 100dvh;" in html_ready
    assert "overflow: hidden;" in html_ready
    assert 'id="resq-swipe-card"' in html_ready
    assert 'data-nav="next-card"' in html_ready
    assert "data-skip-next-url=" in html_ready

    # 3. Option 1 Unified Reply Card + Readable In-Place Draft (no 2-line clamp on draft) + Edit ✎ pill
    assert 'class="unified-reply-card"' in html_ready
    assert 'class="unified-chips-rail" data-ui-guard="resq-option-pills"' in html_ready
    assert "Approve ₹4.20L" in html_ready
    assert 'class="draft-readable-body"' in html_ready
    assert "white-space: pre-line;" in html_ready
    assert "-webkit-line-clamp: 2" not in html_ready
    assert "Please lock the 14-day Pune factory delivery slot" in html_ready
    assert 'class="edit-pill-btn" data-open-dialog="edit-draft-dialog"' in html_ready

    # 4. Grammar Polish: Singular "Story · 1 turn" on single-turn thread
    assert "Story · 1 turn" in html_ready
    assert "1 turns" not in html_ready

    # 5. Zero Top Banners + Floating Bottom Pill Toast Region + Mutually Exclusive Synth vs Paused
    before_card_ready = html_ready.split('<article class="decision-card" id="resq-swipe-card">', 1)[0]
    assert 'id="live-status-region"' not in before_card_ready
    assert 'id="live-error-region"' not in before_card_ready
    assert 'class="dock-toast-region"' in html_ready

    res_paused = client.get(f"/mail/triage/{tok_paused}", headers={"Accept": "text/html"})
    assert res_paused.status_code == 200
    html_paused = res_paused.text
    before_card_paused = html_paused.split('<article class="decision-card" id="resq-swipe-card">', 1)[0]
    assert 'data-ui-guard="draft-generation-failed"' not in before_card_paused
    assert 'class="unified-reply-card is-paused"' in html_paused
    assert 'data-ui-guard="draft-generation-failed"' in html_paused
    assert 'id="bg-synth-banner"' not in html_paused
    assert "Retry AI draft" in html_paused
    assert 'data-nav="prev-card"' in html_paused

    # 6. While deep synthesis is actively pending, only shimmer (`is-synth`) renders — never stacked with `is-paused`
    async with container.vault_pool.acquire_user_session("t_ux13", 9, write=True) as h:
        t_repo = ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock)
        thr_synth = t_repo.upsert_thread(
            external_thread_id="19c130003",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Pending Deep Synthesis Thread",
            card_summary="Awaiting omnichannel synthesis.",
            overlay_meta={
                "sender_handle": "arjun@vendor.example",
                "sender_display_name": "Arjun Kulkarni",
                "draft_eligible": True,
            },
            thread_id="thr_v2013_synth",
            now_utc=FIXED_NOW - timedelta(minutes=2),
        )
    tok_synth = card_svc.issue_card_token(tenant_id="t_ux13", user_id=9, thread_id=thr_synth.thread_id)
    res_synth = client.get(f"/mail/triage/{tok_synth}", headers={"Accept": "text/html"})
    assert res_synth.status_code == 200
    html_synth = res_synth.text
    assert 'id="bg-synth-banner" class="unified-reply-card is-synth"' in html_synth
    assert 'data-ui-guard="draft-generation-failed"' not in html_synth
