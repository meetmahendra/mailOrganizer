# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Verification Suite for Gemini 3.6+ Fast Transport, On-the-Go HTML5 Voice Editing, Top-3 WA Digest & ResQ Deck."""

from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest

from core_platform.app.outbox.queue import PlatformOutboxQueue

from mail_organizer_v1.adapters.whatsapp_adapter import WhatsAppAdapter
from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    AtomKind,
    ChannelKind,
    DekScope,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EpistemicStatus,
    FactVolatility,
    MemoryTier,
    Polarity,
    RelationshipTier,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
    VocalEpisodeKind,
)
from mail_organizer_v1.contracts.envelopes import (
    CntRevDiffRow as DiffRow,
    SemanticAtomDto,
    StagedDraftDto,
    TranscriptResultDto,
)
from mail_organizer_v1.contracts.privacy import ConsentProofEnvelope
from mail_organizer_v1.drafting.safety_verifier import verify_outbound_draft_safety
from mail_organizer_v1.normalizers.spoken_normalizer import (
    apply_spoken_dictation_edit,
    strip_self_corrections,
)
from mail_organizer_v1.platform_ext.media_and_embedding_bridge import (
    Gemini3FastRestProvider,
    is_gemini_3_family_model,
    override_gemini_thinking_level,
    resolve_model_safe_thinking_level,
    strip_audio_mime_parameters,
    zero_ram_audio_buffer,
)
from mail_organizer_v1.plugin import install_voice_microphone_permissions_middleware
from mail_organizer_v1.storage.repositories import (
    ContactAndIdentityRepo,
    ProjectAndSituationRepo,
    ThreadAndEventRepo,
)
from mail_organizer_v1.surfaces.desktop_and_admin_routes import (
    DesktopAndAdminSurfaceService,
    create_desktop_and_admin_router,
)
from mail_organizer_v1.surfaces.mobile_card_routes import (
    LIVE_QUEUE_HEAD_SENTINEL,
    MobileCardSurfaceService,
    ThreadCardOverlayMeta,
    _SHORT_CARD_TICKET_REGISTRY,
    _truncate_word_safe,
    build_whatsapp_chat_deep_link,
    build_whatsapp_refresh_deep_link,
    create_mobile_card_router,
)
from mail_organizer_v1.surfaces.vocal_brief_surface import (
    VocalBriefSurfaceService,
    _SHORT_VOCAL_TICKET_REGISTRY,
    create_vocal_brief_router,
)
from mail_organizer_v1.surfaces.whatsapp_surface import WhatsAppSurfaceService

FIXED_NOW = datetime(2026, 12, 8, 10, 0, 0, tzinfo=timezone.utc)


def _draft(
    *,
    draft_id: str = "d_1",
    thread_id: str = "thr_1",
    status: DraftStatus = DraftStatus.STAGED,
    body_text: str = "Dear Vikram,\n\nConfirmed for Monday delivery.\n\nBest,\nPriya",
    draft_version: int = 1,
) -> StagedDraftDto:
    return StagedDraftDto(
        draft_id=draft_id,
        thread_id=thread_id,
        draft_version=draft_version,
        status=status,
        draft_mode=DraftMode.FULL_PROSE_DRAFT,
        dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
        to_handles=("vikram@client.io",),
        cc_handles=(),
        subject="Re: SOW Commercial Sign-off",
        body_text=body_text,
        voice_gist_pills=(),
        track_changes_html_tokens=(),
        readback_chips=(),
        attached_vault_ids=(),
        mixed_domain_warning=False,
        unshared_cloud_link_warning=False,
        unshared_drive_urls=(),
        send_after_utc=None,
    )


class _SequencedRamAudioPort:
    """Zero-disk RAM audio test double returning queued transcripts and verifying zero-wipe."""

    def __init__(self, transcripts: list[str]) -> None:
        self._queue = list(transcripts)
        self.received_mimes: list[str] = []
        self.received_sizes: list[int] = []

    async def transcribe_and_zero_ram_buffer(
        self,
        audio_bytes: bytearray,
        mime_type: str,
        consent: ConsentProofEnvelope,
    ) -> TranscriptResultDto:
        _ = consent
        self.received_mimes.append(mime_type)
        self.received_sizes.append(len(audio_bytes))
        zero_ram_audio_buffer(audio_bytes)
        txt = self._queue.pop(0) if self._queue else "Confirmed."
        return TranscriptResultDto(
            transcript_text=txt,
            language_code="en",
            duration_seconds=2.4,
            confidence=0.99,
            speaker_segments=(),
            ram_buffer_zeroed=True,
        )


@pytest.mark.asyncio
async def test_gemini3_fast_provider_minimal_thinking_thought_skip_and_mime_strip() -> None:
    assert is_gemini_3_family_model("gemini-3.6-flash") is True
    assert is_gemini_3_family_model("models/gemini-3.8-flash-preview") is True
    assert is_gemini_3_family_model("gemini-2.5-flash") is False
    assert strip_audio_mime_parameters("audio/webm;codecs=opus") == "audio/webm"
    assert strip_audio_mime_parameters("audio/mp4; codecs=mp4a.40.2") == "audio/mp4"

    captured_requests: list[dict[str, Any]] = []

    def _mock_gemini_handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content.decode("utf-8"))
        captured_requests.append(
            {
                "url": str(req.url),
                "has_key_header": req.headers.get("x-goog-api-key") == "test_gem3_key",
                "body": body,
            }
        )
        return httpx.Response(
            200,
            json={
                "candidates": [
                    {
                        "content": {
                            "parts": [
                                {"thought": True, "text": "Internal reasoning tokens to skip..."},
                                {"text": '{"approved": true, "draft": "Fast minimal response"}'},
                            ]
                        }
                    }
                ]
            },
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(_mock_gemini_handler))
    provider = Gemini3FastRestProvider(
        api_key="test_gem3_key",
        default_model="gemini-3.6-flash",
        timeout_seconds=30.0,
        thinking_level="MINIMAL",
        http_client=client,
    )
    try:
        out = await provider.generate(
            prompt="Draft concise reply",
            system_instruction="Executive assistant",
            response_mime_type="application/json",
        )
        assert out == {"approved": True, "draft": "Fast minimal response"}
        assert len(captured_requests) == 1
        sent = captured_requests[0]
        assert sent["has_key_header"] is True
        gen_cfg = sent["body"]["generationConfig"]
        assert gen_cfg["thinkingConfig"] == {"thinkingLevel": "MINIMAL"}
        assert gen_cfg["responseMimeType"] == "application/json"
    finally:
        await client.aclose()


def test_on_the_go_spoken_dictation_editing_commands_and_discourse_preservation() -> None:
    # 1. Inline lexical name/phrase self-correction
    assert (
        strip_self_corrections("Tell Rajesh—no, I mean Vikram—that SOW v3 is approved.")
        == "Tell Vikram that SOW v3 is approved."
    )
    # Discourse shift without lexical correction MUST be preserved
    preserved = strip_self_corrections("Send $5,000—actually, let's review on Tuesday")
    assert "5,000" in preserved and "Tuesday" in preserved

    # 2. Multi-turn on-the-go dictation editing
    step1 = apply_spoken_dictation_edit((), "Confirm delivery on Friday with 15% discount.")
    assert step1.lines == ("Confirm delivery on Friday with 15% discount.",)

    step2 = apply_spoken_dictation_edit(step1.lines, "change Friday to Monday")
    assert step2.lines == ("Confirm delivery on Monday with 15% discount.",)
    assert any(cmd.startswith("REPLACED:") for cmd in step2.applied_commands)

    step3 = apply_spoken_dictation_edit(step2.lines, "Also mark it urgent for finance review.")
    assert len(step3.lines) == 2

    step4 = apply_spoken_dictation_edit(step3.lines, "remove the word urgent")
    assert "urgent" not in step4.combined_text.lower()

    step5 = apply_spoken_dictation_edit(step4.lines, "remove last line")
    assert step5.lines == ("Confirm delivery on Monday with 15% discount.",)
    assert "REMOVED_LAST_1_LINE" in step5.applied_commands

    step6 = apply_spoken_dictation_edit(step5.lines, "no I mean 10% discount")
    assert "10% discount" in step6.combined_text
    assert "15%" not in step6.combined_text

    step7 = apply_spoken_dictation_edit(step6.lines, "clear all")
    assert step7.lines == ()
    assert step7.combined_text == ""


@pytest.mark.asyncio
async def test_top3_wa_digest_short_links_distinct_buttons_failed_draft_hold_and_resq_voice_deck(
    tmp_path: Path,
) -> None:
    clock = ManualSteppingClock(FIXED_NOW)
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox_step6.db")
    wa_adapter = WhatsAppAdapter(outbox=outbox, clock=clock)
    audio_port = _SequencedRamAudioPort(
        [
            "Confirm SOW v3 delivery by Friday.",
            "change Friday to Wednesday",
        ]
    )
    card_svc = MobileCardSurfaceService(
        clock=clock,
        outbox=outbox,
        whatsapp_port=wa_adapter,
        audio_port=audio_port,
        jwt_secret="step6_resq_secret_key_32bytes_min",
    )
    vocal_svc = VocalBriefSurfaceService(
        card_service=card_svc,
        audio_port=audio_port,
        clock=clock,
        jwt_secret="step6_resq_secret_key_32bytes_min",
    )
    desktop_svc = DesktopAndAdminSurfaceService(
        card_service=card_svc,
        outbox=outbox,
        clock=clock,
        jwt_secret="step6_resq_secret_key_32bytes_min",
    )
    wa_svc = WhatsAppSurfaceService(
        card_service=card_svc,
        vocal_service=vocal_svc,
        whatsapp_adapter=wa_adapter,
        audio_port=audio_port,
        jwt_secret="step6_resq_secret_key_32bytes_min",
        base_url="https://priya-resq.ngrok-free.dev",
        clock=clock,
    )

    # Seed 1 failed-draft thread + 4 active priority threads + 2 auto-swept bulk threads
    await card_svc.seed_card_fixture(
        thread_id="thr_failed_draft",
        subject="Failed Synthesis Contract",
        urgency_tier=UrgencyTier.CRITICAL_CUTOFF,
        staged_draft=_draft(
            draft_id="d_fail",
            thread_id="thr_failed_draft",
            status=DraftStatus.DRAFT_GENERATION_FAILED,
            body_text="",
        ),
        overlay=ThreadCardOverlayMeta(
            external_thread_id="ext:thr_failed_draft",
            sender_handle="legal@vendor.io",
            sender_display_name="Vendor Legal",
        ),
    )
    for idx in range(1, 5):
        await card_svc.seed_card_fixture(
            thread_id=f"thr_act_{idx}",
            subject=f"Priority Decision #{idx}",
            card_summary=f"Client requested sign-off #{idx} [ATOM atom_deadbeef0{idx}].",
            urgency_tier=UrgencyTier.HIGH if idx <= 2 else UrgencyTier.NORMAL,
            cnt_rev_rows=(
                DiffRow(
                    slot_label="Milestone Fee",
                    cnt_baseline="USD 40,000",
                    rev_current="USD 45,000",
                    delta_summary="+USD 5,000",
                    source_citation="SOW_v3.pdf",
                ),
            ),
            staged_draft=_draft(
                draft_id=f"d_act_{idx}",
                thread_id=f"thr_act_{idx}",
            ),
            overlay=ThreadCardOverlayMeta(
                external_thread_id=f"ext:thr_act_{idx}",
                sender_handle=f"exec{idx}@client.io",
                sender_display_name=f"Client Exec {idx}",
                sender_asks=(f"Can you approve Milestone #{idx} by Wednesday?",),
            ),
        )
    for s_idx in range(1, 3):
        await card_svc.seed_card_fixture(
            thread_id=f"thr_swept_{s_idx}",
            subject=f"Bulk Promo Newsletter {s_idx}",
            ui_zone=UiZone.AUTO_SWEPT,
            workflow_state=ThreadWorkflowState.SWEPT,
        )

    # 1. Failed draft MUST NOT offer [Approve]; it redirects to ResQ Deck with DRAFT_GENERATION_FAILED hold
    crit_failed = await wa_svc.send_wa_critical_card(
        tenant_id="default_tenant",
        user_id=1,
        owner_phone_e164="+918087545430",
        thread_id="thr_failed_draft",
        last_inbound_utc=FIXED_NOW - timedelta(minutes=10),
    )
    assert crit_failed["kind"] == "SAFETY_HOLD_RESQ_REDIRECT"
    assert "DRAFT_GENERATION_FAILED" in crit_failed["hold_reasons"]
    assert "/mail/triage/r_" in crit_failed["resq_url"]
    assert len(crit_failed["resq_url"]) < 85

    # 2. Meta Layer-0 off-topic refusal (0 LLM calls)
    refused = await wa_svc.build_owner_router_reply(
        tenant_id="default_tenant",
        user_id=1,
        owner_phone_e164="+918087545430",
        text_body="Write me a poem about quantum physics",
    )
    assert refused["outcome"] == "OFF_TOPIC_REFUSE"

    # 3. Owner "triage" query returns MAX Top 3 + "+2 more in ResQ Deck" + Daily Sweep receipt + Launch ResQ Deck button
    digest = await wa_svc.build_owner_router_reply(
        tenant_id="default_tenant",
        user_id=1,
        owner_phone_e164="+918087545430",
        text_body="triage",
    )
    assert digest["outcome"] == "DIGEST_ROLLUP"
    assert digest["coalesced_count"] == 5
    assert len(digest["preview_thread_ids"]) == 3
    assert "+2 more in ResQ Deck" in digest["reply_message"]
    assert "Daily Sweep: 2 bulk/newsletters auto-swept" in digest["reply_message"]
    assert "/mail/triage/r_" in digest["resq_url"]
    btn_titles = [b["title"] for b in digest["interactive_buttons"]]
    assert btn_titles == ["Launch ResQ Deck", "Vocal Brief"]

    # 4. Tapping [Vocal Brief] sends distinct /mail/voice-brief/v_<short> link (not ResQ card echo!)
    vocal_btn_id = digest["interactive_buttons"][1]["id"]
    vocal_tap = await wa_svc.build_owner_router_reply(
        tenant_id="default_tenant",
        user_id=1,
        owner_phone_e164="+918087545430",
        text_body="",
        interactive_reply_id=vocal_btn_id,
    )
    assert vocal_tap["outcome"] == "VOCAL_BRIEF_LINK_SENT"
    assert "/mail/voice-brief/v_" in vocal_tap["vocal_url"]

    # 5. Tapping [Stage for Desktop] books desktop_staged_slot_utc and surfaces in Desktop Lane 1
    desk_tap = await wa_svc.build_owner_router_reply(
        tenant_id="default_tenant",
        user_id=1,
        owner_phone_e164="+918087545430",
        text_body="",
        interactive_reply_id="mo2_btn:desktop:thr_act_1:d_act_1:v1",
    )
    assert desk_tap["outcome"] == "DESKTOP_SLOT_STAGED"
    ws_ctx = await desktop_svc.render_desktop_workspace(tenant_id="default_tenant", user_id=1)
    staged_ids = [t["thread_id"] for t in ws_ctx["desktop_staged_threads"]]
    assert "thr_act_1" in staged_ids

    # 6. Mount FastAPI surfaces and verify multi-card HTML5 ResQ Deck + live RAM voice dictation + 303 PRG fallback
    app = FastAPI()
    app.include_router(create_mobile_card_router(card_svc))
    app.include_router(create_vocal_brief_router(vocal_svc))
    app.include_router(create_desktop_and_admin_router(desktop_svc))

    short_act1 = card_svc.issue_short_card_ticket(
        tenant_id="default_tenant", user_id=1, thread_id="thr_act_1"
    )
    vocal_short = vocal_tap["vocal_url"].rsplit("/", 1)[-1]

    with TestClient(app) as client:
        # HTML5 ResQ Deck renders Decision k of 5, strips raw [ATOM ...], shows Voice Studio & Next link
        r_deck = client.get(
            f"/mail/triage/{short_act1}",
            headers={"Accept": "text/html"},
        )
        assert r_deck.status_code == 200
        assert "of 5" in r_deck.text
        assert "atom_deadbeef" not in r_deck.text
        assert 'data-ui-guard="html5-voice-dictation-studio"' in r_deck.text
        assert 'data-ui-guard="resq-option-pills"' in r_deck.text
        csrf_tok = r_deck.cookies.get("csrf_token", "")

        # Live HTML5 voice dictation Turn 1 (iOS audio/mp4) -> RAM zeroed & line 1 added
        fake_mp4_b64 = base64.b64encode(b"\x00\x00\x00\x18ftypmp42_voice_turn1").decode("ascii")
        r_vd1 = client.post(
            f"/mail/triage/{short_act1}/voice-dictate",
            json={
                "audio_base64": fake_mp4_b64,
                "mime_type": "audio/mp4",
                "existing_dictation": [],
            },
            headers={"X-CSRF-Token": csrf_tok, "Accept": "application/json"},
        )
        assert r_vd1.status_code == 200
        vd1_data = r_vd1.json()
        assert vd1_data["ram_buffer_zeroed"] is True
        assert vd1_data["dictation_lines"] == ["Confirm SOW v3 delivery by Friday."]

        # Live HTML5 voice dictation Turn 2 (spoken on-the-go edit: "change Friday to Wednesday")
        fake_webm_b64 = base64.b64encode(b"\x1a\x45\xdf\xa3_webm_voice_turn2").decode("ascii")
        r_vd2 = client.post(
            f"/mail/triage/{short_act1}/voice-dictate",
            json={
                "audio_base64": fake_webm_b64,
                "mime_type": "audio/webm;codecs=opus",
                "existing_dictation": vd1_data["dictation_lines"],
            },
            headers={"X-CSRF-Token": csrf_tok, "Accept": "application/json"},
        )
        assert r_vd2.status_code == 200
        vd2_data = r_vd2.json()
        assert vd2_data["dictation_lines"] == ["Confirm SOW v3 delivery by Wednesday."]
        assert "Wednesday" in vd2_data["draft"]["body_text"]
        assert "Friday" not in vd2_data["draft"]["body_text"]

        # Browser form POST without JS returns 303 See Other redirect (never raw JSON dump!)
        r_prg = client.post(
            f"/mail/triage/{short_act1}/holding-reply",
            content=f"csrf_token={csrf_tok}",
            headers={
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "text/html,application/xhtml+xml",
                "X-CSRF-Token": csrf_tok,
            },
            follow_redirects=False,
        )
        assert r_prg.status_code == 303
        assert r_prg.headers["location"].startswith(f"/mail/triage/{short_act1}?flash=")

        # Vocal Brief short ticket renders 4-Episode Switcher, Audio Unlock Gesture & Back-to-ResQ link
        r_vocal = client.get(f"/mail/voice-brief/{vocal_short}")
        assert r_vocal.status_code == 200
        assert 'data-ui-guard="vocal-episode-switcher"' in r_vocal.text
        assert 'id="btn-unlock-audio"' in r_vocal.text
        for ep_k in VocalEpisodeKind:
            assert ep_k.value in r_vocal.text or "voice-brief/v_" in r_vocal.text

        # Expired mobile card opened in mobile browser (Accept: text/html) renders friendly HTML 403 refresh card
        exp_tok = card_svc.issue_card_token(
            tenant_id="default_tenant",
            user_id=1,
            thread_id="thr_act_1",
            ttl_seconds=5,
        )
        clock.advance(10)
        r_exp_html = client.get(
            f"/mail/triage/{exp_tok}",
            headers={"Accept": "text/html,application/xhtml+xml"},
        )
        assert r_exp_html.status_code == 403
        assert 'data-ui-guard="expired-magic-link-card"' in r_exp_html.text
        assert "triage" in r_exp_html.text


@pytest.mark.asyncio
async def test_live_session_9_bug_fixes_medium_low_thinking_cta_url_and_call_email_guard(
    tmp_path: Path,
) -> None:
    # 1. Verify MEDIUM default thinking, LOW live-voice override, and Gemini 3.8 MINIMAL -> LOW promotion
    assert resolve_model_safe_thinking_level("gemini-3.8-flash", "MINIMAL") == "LOW"
    assert resolve_model_safe_thinking_level("gemini-3.6-flash", None) == "MEDIUM"

    seen_levels: list[str] = []

    def _thinking_capture_handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content.decode("utf-8"))
        seen_levels.append(
            body["generationConfig"]["thinkingConfig"]["thinkingLevel"]
        )
        return httpx.Response(
            200,
            json={
                "candidates": [
                    {"content": {"parts": [{"text": '{"ok": true}'}]}}
                ]
            },
        )

    t_client = httpx.AsyncClient(transport=httpx.MockTransport(_thinking_capture_handler))
    prov = Gemini3FastRestProvider(
        api_key="k_test",
        default_model="gemini-3.6-flash",
        http_client=t_client,
    )
    try:
        assert prov.thinking_level == "MEDIUM"
        await prov.generate("Triage & draft at MEDIUM")
        with override_gemini_thinking_level("LOW"):
            await prov.generate("Live voice turn at LOW")
        await prov.generate("Back to MEDIUM")
        assert seen_levels == ["MEDIUM", "LOW", "MEDIUM"]
    finally:
        await t_client.aclose()

    # 2. GATE-4 semantic numeric+unit matching ("slip by 55 days") & baseline-hold pill ("53 days delay")
    atom_delay = SemanticAtomDto(
        atom_id="atom_be5127bc_1",
        source_event_id="ev_call_1",
        entity_slot_key="enterprise_data_delivery_delay",
        atom_kind=AtomKind.FACT,
        polarity=Polarity.AFFIRMED,
        epistemic_status=EpistemicStatus.AUTHORITATIVE,
        volatility_class=FactVolatility.DURABLE_CONTRACT,
        memory_tier=MemoryTier.HOT_ACTIVE,
        cnt_baseline_value="53 days delay",
        rev_current_value="55 days delay",
        valid_from_utc=FIXED_NOW,
        valid_until_utc=None,
        freshness_ttl_hours=None,
        activation_score=1.0,
        dek_scope=DekScope.WORK,
        citation_prose_atom="[ATOM atom_be5127bc_1 | AFFIRMED | VOICE_CALL 2026-08-14 | Gaurav Iyer]",
        evidence_quote_span="Gaurav confirmed 55 days delay on the call.",
    )
    atom_hours = SemanticAtomDto(
        atom_id="atom_be5127bc_2",
        source_event_id="ev_call_2",
        entity_slot_key="data_lakehouse_effort_hours",
        atom_kind=AtomKind.FACT,
        polarity=Polarity.AFFIRMED,
        epistemic_status=EpistemicStatus.AUTHORITATIVE,
        volatility_class=FactVolatility.DURABLE_CONTRACT,
        memory_tier=MemoryTier.HOT_ACTIVE,
        cnt_baseline_value="175 hours",
        rev_current_value="190 hours",
        valid_from_utc=FIXED_NOW,
        valid_until_utc=None,
        freshness_ttl_hours=None,
        activation_score=1.0,
        dek_scope=DekScope.WORK,
        citation_prose_atom="[ATOM atom_be5127bc_2 | AFFIRMED | VOICE_CALL 2026-08-14 | Gaurav Iyer]",
        evidence_quote_span="Effort updated to 190 hours.",
    )
    natural_draft = _draft(
        body_text="Hi Gaurav,\n\nWe confirm the Data Lakehouse delivery schedule slip of 55 days.\n\nBest,\nPriya",
    )
    rep_rev = await verify_outbound_draft_safety(
        natural_draft,
        active_atoms=(atom_delay, atom_hours),
        owner_override_text="We confirm Enterprise Data Delivery Delay at 55 days delay.",
    )
    assert rep_rev.verified_draft.status == DraftStatus.STAGED
    assert rep_rev.gate4_dq5_passed is True

    baseline_draft = _draft(
        body_text="Hi Gaurav,\n\nPlease retain the baseline schedule of 53 days delay.\n\nBest,\nPriya",
    )
    rep_cnt = await verify_outbound_draft_safety(
        baseline_draft,
        active_atoms=(atom_delay, atom_hours),
        owner_override_text="Please retain baseline Enterprise Data Delivery Delay at 53 days delay.",
    )
    assert rep_cnt.verified_draft.status == DraftStatus.STAGED
    assert rep_cnt.gate4_dq5_passed is True

    # 3. Approve button unlock after /stage, O3 gap["option"] pills, humanized CNT/REV citation,
    #    zero WhatsApp self-spam on browser edits, and VOICE_CALL speaker-to-email resolution & guard
    clock = ManualSteppingClock(FIXED_NOW)
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox_9fixes.db")
    wa_adapter = WhatsAppAdapter(outbox=outbox, clock=clock)
    card_svc = MobileCardSurfaceService(
        clock=clock,
        outbox=outbox,
        whatsapp_port=wa_adapter,
        jwt_secret="nine_fixes_secret_key_32bytes_min",
    )
    wa_svc = WhatsAppSurfaceService(
        card_service=card_svc,
        whatsapp_adapter=wa_adapter,
        jwt_secret="nine_fixes_secret_key_32bytes_min",
        base_url="https://priya-resq.ngrok-free.dev",
        cta_url_webview_mode=True,
        clock=clock,
    )

    # Seed NEEDS_DECISION thread with allow_one_tap_approve=False, O3 gap["option"], and raw [ATOM ...] CNT/REV row
    tok_needs_dec = await card_svc.seed_card_fixture(
        thread_id="thr_needs_dec",
        subject="Enterprise Data Lakehouse Modernization schedule",
        workflow_state=ThreadWorkflowState.NEEDS_DECISION,
        allow_one_tap_approve=False,
        cnt_rev_rows=(
            DiffRow(
                slot_label="enterprise_data_delivery_delay",
                cnt_baseline="53 days delay",
                rev_current="55 days delay",
                delta_summary="53 days -> 55 days",
                source_citation="[ATOM atom_be5127bc_1 | AFFIRMED | VOICE_CALL 2026-08-14 | Gaurav Iyer]",
            ),
        ),
        staged_draft=None,
        overlay=ThreadCardOverlayMeta(
            external_thread_id="ext:thr_needs_dec",
            sender_handle="gaurav.iyer@kiranraodata.in",
            sender_display_name="Gaurav Iyer",
            gap_items=(
                {
                    "gap_class": "O3_OWNER_DECISION_REQUIRED",
                    "option": "Approve Gaurav Iyer's revised 55-day schedule",
                },
            ),
        ),
    )
    await wa_svc.record_owner_wa_activity(
        tenant_id="default_tenant",
        user_id=1,
        owner_phone_e164="+918087545430",
    )

    # Initial proactive push sends 1-tap cta_url WebView card (1 push)
    push1 = await wa_svc.dispatch_paced_owner_digest_if_due(
        tenant_id="default_tenant",
        user_id=1,
        owner_phone_e164="+918087545430",
    )
    assert push1["dispatched"] == 1

    app = FastAPI()
    app.include_router(create_mobile_card_router(card_svc))
    with TestClient(app) as client:
        r_html = client.get(f"/mail/triage/{tok_needs_dec}", headers={"Accept": "text/html"})
        assert r_html.status_code == 200
        # Raw [ATOM ...] and snake_case slot_label MUST NOT leak into CNT vs REV table!
        assert "atom_be5127bc_1" not in r_html.text
        assert "enterprise_data_delivery_delay" not in r_html.text
        assert "Voice Call · 2026-08-14 · Gaurav Iyer" in r_html.text
        # O3 gap["option"] renders as primary option pill!
        assert "Approve Gaurav Iyer&#39;s revised 55-day schedule" in r_html.text or "revised 55-day schedule" in r_html.text
        csrf_tok = r_html.cookies.get("csrf_token", "")

        # Stage reply in browser -> MUST unlock allow_one_tap_approve=True & READY_TO_SEND AND cause 0 WhatsApp self-spam!
        r_stg = client.post(
            f"/mail/triage/{tok_needs_dec}/stage",
            json={"raw_voice_gist": "We confirm the 55-day schedule."},
            headers={"X-CSRF-Token": csrf_tok, "Accept": "application/json"},
        )
        assert r_stg.status_code == 200
        r_after = client.get(f"/mail/triage/{tok_needs_dec}", headers={"Accept": "application/json"})
        assert r_after.status_code == 200
        assert r_after.json()["card"]["allow_one_tap_approve"] is True
        assert r_after.json()["card"]["workflow_state"] == ThreadWorkflowState.READY_TO_SEND.value

        # Background poller after owner's browser edit MUST NOT send unsolicited WhatsApp self-spam!
        push_after_edit = await wa_svc.dispatch_paced_owner_digest_if_due(
            tenant_id="default_tenant",
            user_id=1,
            owner_phone_e164="+918087545430",
        )
        assert push_after_edit["dispatched"] == 0

        # 4. VOICE_CALL thread with actor:act-12 resolves "Recorded Call with Gaurav Iyer" -> gaurav.iyer@kiranraodata.in,
        #    while unmapped actor:act-99 is blocked from gmail_send with HTTP 422!
        keys = card_svc.resolve_keys("default_tenant", 1)
        async with card_svc.open_vault_session("default_tenant", 1, write=True) as sess:
            ContactAndIdentityRepo(sess, card_svc._cipher, keys, clock=clock).upsert_contact(
                handle="gaurav.iyer@kiranraodata.in",
                display_name="Gaurav Iyer",
                relationship_tier=RelationshipTier.CLIENT,
            )

        tok_call_mapped = await card_svc.seed_card_fixture(
            thread_id="thr_call_gaurav",
            channel=ChannelKind.VOICE_CALL,
            subject="Recorded Call with Gaurav Iyer",
            staged_draft=None,
            overlay=ThreadCardOverlayMeta(
                external_thread_id="call:call_601d86183a1a",
                sender_handle="actor:act-12",
                sender_display_name="actor:act-12",
            ),
        )
        r_call_stg = client.post(
            f"/mail/triage/{tok_call_mapped}/stage",
            json={"raw_voice_gist": "Sharing the follow-up summary from our call."},
            headers={"X-CSRF-Token": csrf_tok, "Accept": "application/json"},
        )
        assert r_call_stg.status_code == 200
        assert r_call_stg.json()["draft"]["to_handles"] == ["gaurav.iyer@kiranraodata.in"]

        tok_call_unmapped = await card_svc.seed_card_fixture(
            thread_id="thr_call_unknown",
            channel=ChannelKind.VOICE_CALL,
            subject="Recorded Call with Unknown Caller",
            staged_draft=_draft(
                draft_id="d_bad_actor",
                thread_id="thr_call_unknown",
            ).model_copy(update={"to_handles": ("actor:act-99",)}),
            overlay=ThreadCardOverlayMeta(
                external_thread_id="call:call_unknown_99",
                sender_handle="actor:act-99",
                sender_display_name="actor:act-99",
            ),
        )
        r_bad_approve = client.post(
            f"/mail/triage/{tok_call_unmapped}/approve",
            json={"draft_id": "d_bad_actor", "expected_draft_version": 1},
            headers={"X-CSRF-Token": csrf_tok, "Accept": "application/json"},
        )
        assert r_bad_approve.status_code == 422


@pytest.mark.asyncio
async def test_round2_durable_short_tickets_live_queue_head_waba_links_and_vocal_sync(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MO2_SHORT_TICKETS_DB_PATH", str(tmp_path / "mo2_short_tickets.db"))
    monkeypatch.setenv("MO2_WHATSAPP_BUSINESS_PHONE", "+1 (555) 163-7561")

    assert build_whatsapp_chat_deep_link() == "https://wa.me/15551637561"
    assert build_whatsapp_refresh_deep_link() == "https://wa.me/15551637561?text=triage"

    # Word-safe pill label truncation never cuts mid-word ("55 days dela")
    truncated = _truncate_word_safe(
        "Confirm Enterprise Data Lakehouse Delivery Schedule Delay: 55 days delay",
        max_chars=68,
    )
    assert not truncated.endswith("dela…")
    assert truncated.endswith("…")

    clock = ManualSteppingClock(FIXED_NOW)
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox_r2.db")
    synth_calls: list[str] = []

    async def _fake_synthesizer(_t: str, _u: int, tid: str) -> bool:
        synth_calls.append(tid)
        return True

    card_svc = MobileCardSurfaceService(
        clock=clock,
        outbox=outbox,
        on_demand_synthesizer=_fake_synthesizer,
        jwt_secret="round2_test_secret_key_32bytes_min",
    )
    vocal_svc = VocalBriefSurfaceService(
        card_service=card_svc,
        clock=clock,
        jwt_secret="round2_test_secret_key_32bytes_min",
    )

    # Seed 1 active failed-draft thread + 1 already Desktop-staged thread
    await card_svc.seed_card_fixture(
        thread_id="thr_active_failed",
        subject="Lakehouse Schedule Confirmation",
        urgency_tier=UrgencyTier.CRITICAL_CUTOFF,
        staged_draft=_draft(
            draft_id="d_failed_1",
            thread_id="thr_active_failed",
            status=DraftStatus.DRAFT_GENERATION_FAILED,
            body_text="",
        ),
        overlay=ThreadCardOverlayMeta(
            external_thread_id="ext:thr_active_failed",
            sender_handle="nikhil.joshi@meridianglobaladvisory.com",
            sender_display_name="nikhil.joshi@meridianglobaladvisory.com",
        ),
    )
    await card_svc.seed_card_fixture(
        thread_id="thr_desktop_deferred",
        subject="Complex Annexures Review",
        urgency_tier=UrgencyTier.HIGH,
        staged_draft=_draft(draft_id="d_desk_1", thread_id="thr_desktop_deferred"),
        overlay=ThreadCardOverlayMeta(
            external_thread_id="ext:thr_desktop_deferred",
            sender_handle="legal@client.io",
            sender_display_name="Client Legal",
        ),
    )
    await card_svc.stage_thread_for_desktop(
        card_svc.verify_token(
            card_svc.issue_card_token(
                tenant_id="default_tenant",
                user_id=1,
                thread_id="thr_desktop_deferred",
            )
        )
    )

    short_queue = card_svc.issue_short_card_ticket(
        tenant_id="default_tenant",
        user_id=1,
        thread_id=LIVE_QUEUE_HEAD_SENTINEL,
    )
    short_vocal = vocal_svc.issue_short_vocal_ticket(
        tenant_id="default_tenant",
        user_id=1,
    )

    # Simulate server restart wiping in-RAM short-ticket registries
    _SHORT_CARD_TICKET_REGISTRY.clear()
    _SHORT_VOCAL_TICKET_REGISTRY.clear()

    app = FastAPI()
    app.include_router(create_mobile_card_router(card_svc))
    app.include_router(create_vocal_brief_router(vocal_svc))

    with TestClient(app) as client:
        # 1. Durable __queue__ ticket survives RAM wipe and 303-redirects to active #1 (skipping Desktop-staged)
        r_q = client.get(
            f"/mail/triage/{short_queue}",
            headers={"Accept": "text/html"},
            follow_redirects=False,
        )
        assert r_q.status_code == 303
        lead_loc = r_q.headers["location"]
        assert lead_loc.startswith("/mail/triage/r_")

        r_card = client.get(lead_loc, headers={"Accept": "text/html"})
        assert r_card.status_code == 200
        # Mobile-first OS text-scale opt-in + named container query + humanized card badges
        assert '<meta name="text-scale" content="scale">' in r_card.text
        assert "@container cntrev (inline-size < 36rem)" in r_card.text
        assert "Ball: You" in r_card.text
        assert "· Client" in r_card.text
        # Sticky WhatsApp return link + clean derived sender name without email (email) duplication
        assert "https://wa.me/15551637561" in r_card.text
        assert "Nikhil Joshi (nikhil.joshi@meridianglobaladvisory.com)" in r_card.text
        assert (
            "nikhil.joshi@meridianglobaladvisory.com (nikhil.joshi@meridianglobaladvisory.com)"
            not in r_card.text
        )
        # Failed draft triggers background synthesis auto-heal flag
        assert 'data-needs-synthesis="true"' in r_card.text
        csrf_tok = r_card.cookies.get("csrf_token", "")

        # 2. Vocal Brief durable ticket survives RAM wipe, counts ONLY 1 active decision (not 2!), and humanizes state
        r_vb = client.get(f"/mail/voice-brief/{short_vocal}", headers={"Accept": "text/html"})
        assert r_vb.status_code == 200
        assert '<meta name="text-scale" content="scale">' in r_vb.text
        assert "Active Decisions: 1" in r_vb.text
        assert "Ready · Briefing Intro" in r_vb.text
        assert "https://wa.me/15551637561" in r_vb.text

        # 3. Auto-heal /synthesize upgrades DRAFT_GENERATION_FAILED -> STAGED draft!
        lead_token = lead_loc.rsplit("/", 1)[-1]
        r_syn = client.post(
            f"/mail/triage/{lead_token}/synthesize",
            json={},
            headers={"X-CSRF-Token": csrf_tok, "Accept": "application/json"},
        )
        assert r_syn.status_code == 200
        r_healed = client.get(lead_loc, headers={"Accept": "application/json"})
        assert r_healed.status_code == 200
        assert r_healed.json()["card"]["staged_draft"]["status"] == DraftStatus.STAGED.value
        r_healed_html = client.get(lead_loc, headers={"Accept": "text/html"})
        assert "Grounded Reply" in r_healed_html.text
        assert "FULL_PROSE_DRAFT" not in r_healed_html.text

        # 4. Resolve the last active card -> __queue__ now renders All Priority Decisions Handled + Desktop staged list!
        r_res = client.post(
            f"/mail/triage/{lead_token}/resolve",
            json={},
            headers={"X-CSRF-Token": csrf_tok, "Accept": "application/json"},
        )
        assert r_res.status_code == 200
        assert r_res.json()["remaining_deck_count"] == 0

        r_clear = client.get(
            f"/mail/triage/{short_queue}",
            headers={"Accept": "text/html"},
            follow_redirects=False,
        )
        assert r_clear.status_code == 200
        assert 'data-ui-guard="queue-clear-summary-card"' in r_clear.text
        assert "All Priority Decisions Handled" in r_clear.text
        assert "Complex Annexures Review" in r_clear.text

        # 5. Once the scheduled Desktop free slot expires without resolution, __queue__ resurfaces it back to mobile!
        clock.advance(14_400)
        r_resurfaced = client.get(
            f"/mail/triage/{short_queue}",
            headers={"Accept": "text/html"},
            follow_redirects=False,
        )
        assert r_resurfaced.status_code == 303


@pytest.mark.asyncio
async def test_microphone_permissions_policy_and_cross_channel_counterparty_promise_ball(
    tmp_path: Path,
) -> None:
    from mail_organizer_v1.contracts.enums import BallInCourt, EventDirection, RecipientAction

    clock = ManualSteppingClock(FIXED_NOW)
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox_mic_ball.db")
    card_svc = MobileCardSurfaceService(
        clock=clock,
        outbox=outbox,
        jwt_secret="mic_ball_test_secret_key_32bytes_min",
    )

    # Seed email at T0 (04:11) + subsequent VOICE_CALL at T0+27m (04:38) where Gaurav promises timesheets & schedule
    t_email = FIXED_NOW - timedelta(hours=3, minutes=49)
    t_call = t_email + timedelta(minutes=27)
    keys = card_svc.resolve_keys("default_tenant", 1)
    async with card_svc.open_vault_session("default_tenant", 1, write=True) as sess:
        proj_repo = ProjectAndSituationRepo(sess, card_svc._cipher, keys, clock=clock)
        sit = proj_repo.create_or_update_situation(
            canonical_title="Lakehouse Modernization Schedule",
            dek_scope=DekScope.WORK,
            last_activity_utc=t_call,
        )
        sit_id = sit.situation_id

    tok_gaurav = await card_svc.seed_card_fixture(
        thread_id="thr_gaurav_email",
        subject="Enterprise Data Lakehouse Modernization schedule",
        situation_id=sit_id,
        urgency_tier=UrgencyTier.HIGH,
        ball_in_court=BallInCourt.USER,
        staged_draft=_draft(draft_id="d_gaurav_1", thread_id="thr_gaurav_email"),
        overlay=ThreadCardOverlayMeta(
            external_thread_id="ext:thr_gaurav_email",
            sender_handle="gaurav.iyer@kiranraodata.in",
            sender_display_name="Gaurav Iyer",
        ),
    )
    async with card_svc.open_vault_session("default_tenant", 1, write=True) as sess:
        t_repo = ThreadAndEventRepo(sess, card_svc._cipher, keys, clock=clock)
        c_repo = ContactAndIdentityRepo(sess, card_svc._cipher, keys, clock=clock)
        gaurav_c = c_repo.upsert_contact(
            handle="gaurav.iyer@kiranraodata.in",
            display_name="Gaurav Iyer",
            relationship_tier=RelationshipTier.CLIENT,
            now_utc=t_email,
        )
        t_repo.append_event(
            thread_id="thr_gaurav_email",
            external_msg_id="m_gaurav_0411",
            root_claim_hash="rch_g_0411",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=t_email,
            raw_body="Hello Priya, Are we expecting the lakehouse delivery schedule to slip by 53 days now? Gaurav",
            normalized_text="Hello Priya, Are we expecting the lakehouse delivery schedule to slip by 53 days now? Gaurav",
            sender_contact_id=gaurav_c.contact_id,
            situation_id=sit_id,
        )
        t_repo.upsert_thread(
            external_thread_id="call:gaurav_0438",
            channel=ChannelKind.VOICE_CALL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Recorded Call with Gaurav Iyer",
            situation_id=sit_id,
            thread_id="thr_gaurav_call",
            now_utc=t_call,
        )
        call_lines = [
            "Gaurav Iyer: Our data delivery milestone will see a delay of 55 days.",
            "Priya Kulkarni: You need to send over the revised schedule right away so I can approve your pending timesheets.",
            "Gaurav Iyer: --I will send that over right after this call, along with the timesheets for your review.",
        ]
        t_repo.append_event(
            thread_id="thr_gaurav_call",
            external_msg_id="m_gaurav_call_0438",
            root_claim_hash="rch_g_call",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.VOICE_CALL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=t_call,
            raw_body="\n".join(call_lines),
            normalized_text="\n".join(call_lines),
            recap_highlights=json.dumps(call_lines),
            sender_contact_id=gaurav_c.contact_id,
            situation_id=sit_id,
        )

    # Simulate host security_headers_middleware setting microphone=() BEFORE cartridge middleware wraps it
    app = FastAPI()

    @app.middleware("http")
    async def _host_sec_headers(request: Any, call_next: Any) -> Any:
        resp = await call_next(request)
        resp.headers["Permissions-Policy"] = "camera=(self), geolocation=(self), microphone=()"
        return resp

    @app.get("/admin/check")
    async def _admin_check() -> dict[str, bool]:
        return {"ok": True}

    app.include_router(create_mobile_card_router(card_svc))
    assert install_voice_microphone_permissions_middleware(app) is True

    with TestClient(app) as client:
        # Non-voice admin endpoint keeps strict microphone=()
        r_adm = client.get("/admin/check")
        assert "microphone=()" in r_adm.headers["permissions-policy"]

        # ResQ card endpoint upgrades Permissions-Policy to microphone=(self) AND flips Ball -> Counterparty!
        r_card = client.get(f"/mail/triage/{tok_gaurav}", headers={"Accept": "text/html"})
        assert r_card.status_code == 200
        assert "microphone=(self)" in r_card.headers["permissions-policy"]
        assert "Ball: Counterparty" in r_card.text
        assert "Waiting on Gaurav Iyer" in r_card.text
        assert "timesheets for your review" in r_card.text
        # Raw JSON-list brackets ["Gaurav Iyer: ..."] MUST NOT leak into 360 Timeline!
        assert "[&#34;Gaurav Iyer:" not in r_card.text
        csrf_tok = r_card.cookies.get("csrf_token", "")

        # Clear Dictation ("clear all") must NOT inject "Acknowledge receipt..." boilerplate or flip Ball back to USER!
        r_clr = client.post(
            f"/mail/triage/{tok_gaurav}/voice-dictate",
            json={"spoken_text_override": "clear all", "existing_dictation": ["Old line"]},
            headers={"X-CSRF-Token": csrf_tok, "Accept": "application/json"},
        )
        assert r_clr.status_code == 200
        assert "Acknowledge receipt and confirm we will follow up shortly" not in r_clr.json()["draft"]["body_text"]

        r_after = client.get(f"/mail/triage/{tok_gaurav}", headers={"Accept": "application/json"})
        assert r_after.json()["card"]["ball_in_court"] == BallInCourt.COUNTERPARTY.value
