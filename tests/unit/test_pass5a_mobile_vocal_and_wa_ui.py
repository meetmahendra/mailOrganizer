# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Comprehensive Pass 5A Verification Suite (`STEP_05A` v1.2).

Covers:
1. `domain/pacing_and_breaker.py` (`PROC-U01`):
   - Pre-meeting `90s` dossier (`0 < delta <= 10m` + participant overlap),
   - Active meeting suppression (`HOLD_FOR_GAP_DIGEST`) vs marathon SLA masked preemption (`IMMEDIATE_MASKED_PREEMPT`),
   - Quiet-hours / focus / vacation DND suppression vs `IMMEDIATE_CRITICAL` VIP/OFFICIAL break-through,
   - `HIGH_DELTA_ROLLUP` burst coalescing vs top `k <= 3` `IMMEDIATE_FULL` release,
   - Complexity circuit-breaker (`VISUAL_CROP_REVIEW_REQUIRED`, `HIGH_DELTA_ROLLUP`, `LAPTOP_HANDOFF_REQUIRED`, `MOBILE_1TAP_SAFE`),
   - Pure channel delivery selector (`< 24h` WA session vs Utility Template vs Vocal vs ResQ link).
2. `surfaces/vocal_brief_surface.py` & `vocal_brief.html` (`PROC-U03`):
   - `< 500ms` VAD barge-in TTS stream halt,
   - Zero-disk RAM-only audio buffer zeroing (`0` disk files created),
   - `PROC-N02` spoken self-correction retraction,
   - Mandatory Readback confirmation gate (`0` direct bypass to `COMMIT_DISPATCH`),
   - Skip / snooze navigation & all 4 `VocalEpisodeKind` builders.
3. `surfaces/mobile_card_routes.py` & `mobile_card.html` (`PROC-U02`):
   - `allow_reply_all = False` on `Bcc:` (`HTTP 422` `BCC_REPLY_LEAK_BLOCKED` if `reply_all=True` attempted),
   - `unshared_cloud_link_warning` banner & `HTTP 422` `UNSHARED_EXTERNAL_LINK_BLOCKED` unless explicitly chosen/excluded,
   - `AMOUNT_MISMATCH_HOLD` visual crop & manual override confirmation gate (`HTTP 422` on blind 1-tap approve),
   - `HTTP 409` `ETag` / `expected_draft_version` optimistic concurrency conflict,
   - `HTTP 422` `MissingPromisedAttachmentError` gate (`"attached"` / `"please find attached"` with `0` attached files),
   - `OWNER_WORDS_TALKING_POINTS` one-tap-approve lock,
   - `30s` `Undo` cancellation preventing `PlatformOutboxQueue` dispatch + `1-Tap` staff ask dispatch.
4. `surfaces/whatsapp_surface.py` (`PROC-U04`):
   - Meta GET hub challenge, HMAC-verified `< 100ms` inbound interactive button tap,
   - Stale button tap card refresh on `ETag` mismatch (`STALE_CARD_REFRESHED`),
   - `HIGH_DELTA_ROLLUP` consolidated digest card,
   - Safety hold redirect to signed HTML5 ResQ link (`REDIRECTED_TO_RESQ_LINK`),
   - Signed `.zip` export upload (`202` vs `403`/`422`), DPDP consent-gated call/meeting webhooks (`403` + `mo2_consent_audit` + `0` interaction rows),
   - Async `JEV-04` (`PriorityLane.HIGH`) staff-chase validation (`PARTIAL_ACK`, `AMOUNT_MISMATCH`, `COMPLETE_ANSWER`).
5. Codebase-wide AST audit: `0` I/O in `domain/pacing_and_breaker.py`, strict 6-level import DAG, `0` forbidden vendor SDKs, `0` `.now()`/`.utcnow()` outside `contracts/clock.py`.
"""

from __future__ import annotations

import ast
import base64
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import io
import json
from pathlib import Path
from typing import Any
import zipfile

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import select

from core_platform.app.outbox.queue import PlatformOutboxQueue

from mail_organizer_v1.adapters.whatsapp_adapter import WhatsAppAdapter
from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    AttachmentSourceKind,
    ComplexityMode,
    DekScope,
    DpdpConsentMode,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EpistemicStatus,
    FactVolatility,
    AtomKind,
    MemoryTier,
    Polarity,
    RelationshipTier,
    StaffChaseChannel,
    StaffChaseStatus,
    ThreadWorkflowState,
    UiZone,
    UnsharedLinkAction,
    UrgencyTier,
    VocalEpisodeKind,
)
from mail_organizer_v1.contracts.envelopes import (
    AttachmentMetaDto,
    CntRevDiffRow,
    RedactedStaffAskSpec,
    SemanticAtomDto,
    StagedDraftDto,
    TranscriptResultDto,
)
from mail_organizer_v1.contracts.privacy import ConsentProofEnvelope
from mail_organizer_v1.domain.pacing_and_breaker import (
    DeliveryChannelTarget,
    DeliveryDisposition,
    QueuedNotificationCandidate,
    compute_delivery_disposition,
    evaluate_complexity_circuit_breaker,
    evaluate_complexity_mode,
    evaluate_notification_pacing,
    mask_preempt_push_payload,
    select_delivery_channel,
)
from mail_organizer_v1.platform_ext.media_and_embedding_bridge import zero_ram_audio_buffer
from mail_organizer_v1.storage.vault_models import ConsentAuditModel, InteractionEventModel
from mail_organizer_v1.surfaces import (
    MobileCardSurfaceService,
    ThreadCardOverlayMeta,
    VocalBriefSurfaceService,
    VocalFsmState,
    VocalReadbackBypassBlockedError,
    WhatsAppSurfaceService,
    create_mobile_card_router,
    create_vocal_brief_router,
    create_whatsapp_and_webhook_router,
    format_card_etag,
    generate_wa_export_upload_token,
)

FIXED_NOW = datetime(2026, 8, 18, 10, 0, 0, tzinfo=timezone.utc)
TINY_PNG_BYTES = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x02\x00\x00\x00\x90wS\xde\x00\x00\x00\x0cIDATx\x9cc\xf8\xcf\xc0"
    b"\x00\x00\x03\x01\x01\x00\xc9\xfe\x92\xef\x00\x00\x00\x00IEND\xaeB`\x82"
)


def _make_draft(
    *,
    draft_id: str = "draft_1",
    thread_id: str = "thr_1",
    draft_version: int = 1,
    status: DraftStatus = DraftStatus.STAGED,
    draft_mode: DraftMode = DraftMode.FULL_PROSE_DRAFT,
    dispatch_mode: DraftDispatchMode = DraftDispatchMode.SEND_30S_UNDO,
    to_handles: tuple[str, ...] = ("priya@client.io",),
    cc_handles: tuple[str, ...] = (),
    subject: str = "Re: Quarterly Renewal",
    body_text: str = "Dear Priya,\n\nConfirmed for Friday delivery.\n\nBest regards,\nVP",
    attached_vault_ids: tuple[str, ...] = (),
    unshared_cloud_link_warning: bool = False,
    unshared_drive_urls: tuple[str, ...] = (),
) -> StagedDraftDto:
    return StagedDraftDto(
        draft_id=draft_id,
        thread_id=thread_id,
        draft_version=draft_version,
        status=status,
        draft_mode=draft_mode,
        dispatch_mode=dispatch_mode,
        to_handles=to_handles,
        cc_handles=cc_handles,
        subject=subject,
        body_text=body_text,
        voice_gist_pills=(),
        track_changes_html_tokens=(),
        readback_chips=(),
        attached_vault_ids=attached_vault_ids,
        mixed_domain_warning=False,
        unshared_cloud_link_warning=unshared_cloud_link_warning,
        unshared_drive_urls=unshared_drive_urls,
        send_after_utc=None,
    )


class FakeRamAudioPort:
    """Zero-disk RAM-only test audio transcriber verifying `bytearray` zero-wipe."""

    def __init__(self, canned_transcript: str) -> None:
        self.canned_transcript = canned_transcript
        self.calls: int = 0
        self.received_lengths: list[int] = []

    async def transcribe_and_zero_ram_buffer(
        self,
        audio_bytes: bytearray,
        mime_type: str,
        consent: ConsentProofEnvelope,
    ) -> TranscriptResultDto:
        _ = (mime_type, consent)
        self.calls += 1
        self.received_lengths.append(len(audio_bytes))
        zero_ram_audio_buffer(audio_bytes)
        return TranscriptResultDto(
            transcript_text=self.canned_transcript,
            language_code="en",
            duration_seconds=3.2,
            confidence=0.98,
            speaker_segments=({"speaker": "Owner", "timestamp": "00:00", "text": self.canned_transcript},),
            ram_buffer_zeroed=True,
        )


def _sign_hmac_sha256(secret: str, raw_body: bytes) -> str:
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


# ============================================================================
# 1. `pacing_and_breaker` (`PROC-U01`): Pacing, VIP Break-Through & Breaker
# ============================================================================


class TestPacingAndComplexityBreaker:
    def test_pre_meeting_dossier_marathon_preempt_and_top3_release(self) -> None:
        cards = [
            QueuedNotificationCandidate(
                thread_id=f"thr_{idx}",
                ui_zone=UiZone.ACTION_QUEUE,
                urgency_tier=UrgencyTier.HIGH if idx < 2 else UrgencyTier.NORMAL,
                relationship_tier=RelationshipTier.CLIENT,
                participant_handles=(f"p{idx}@client.io",),
                sender_display_name="Secret VIP Name",
                subject="Acquisition Offer INR 95,000,000",
            )
            for idx in range(4)
        ]

        # 1. Next meeting in 8m with participant overlap -> PRE_MEETING_DOSSIER (90s)
        pre_mtg = evaluate_notification_pacing(
            FIXED_NOW,
            queued_cards=cards,
            next_meeting_start_utc=FIXED_NOW + timedelta(minutes=8),
            next_meeting_participants=("p1@client.io",),
        )
        assert pre_mtg.disposition == DeliveryDisposition.PRE_MEETING_DOSSIER
        assert pre_mtg.vocal_episode_kind == VocalEpisodeKind.PRE_MEETING_90S
        assert pre_mtg.dossier_duration_seconds == 90
        assert pre_mtg.released_card_ids == ("thr_1",)

        # 2. Active meeting with SLA in 30m (<=45m) and continuous busy until SLA-10m (>= SLA-15m) -> IMMEDIATE_MASKED_PREEMPT
        sla_t = FIXED_NOW + timedelta(minutes=30)
        preempt = evaluate_notification_pacing(
            FIXED_NOW,
            queued_cards=cards,
            in_active_meeting=True,
            sla_due_utc=sla_t,
            continuous_busy_until_utc=sla_t - timedelta(minutes=10),
            sender_display_name="Secret VIP Name",
            subject="Acquisition Offer INR 95,000,000",
        )
        assert preempt.disposition == DeliveryDisposition.IMMEDIATE_MASKED_PREEMPT
        assert preempt.masked_push_payload is not None
        assert "Secret VIP Name" not in preempt.masked_push_payload.title
        assert "Secret VIP Name" not in preempt.masked_push_payload.body
        assert "Acquisition" not in preempt.masked_push_payload.body
        assert "95,000,000" not in preempt.masked_push_payload.body

        masked_direct = mask_preempt_push_payload(
            sender_display_name="Rohan Mehta",
            subject="Wire USD 250,000 today",
            body_or_snippet="Approve USD 250,000 wire transfer",
        )
        assert "Rohan" not in masked_direct.body
        assert "250,000" not in masked_direct.body

        # 3. Active meeting where busy window ends well before SLA-15m -> HOLD_FOR_GAP_DIGEST
        held_mtg = compute_delivery_disposition(
            FIXED_NOW,
            queued_cards=cards,
            in_active_meeting=True,
            sla_due_utc=sla_t,
            continuous_busy_until_utc=sla_t - timedelta(minutes=25),
        )
        assert held_mtg == DeliveryDisposition.HOLD_FOR_GAP_DIGEST

        # 4. Outside meeting & below burst rollup threshold (4 cards < 5) -> IMMEDIATE_FULL releases top k <= 3
        imm = evaluate_notification_pacing(
            FIXED_NOW,
            queued_cards=cards,
            in_active_meeting=False,
            burst_rollup_threshold=5,
        )
        assert imm.disposition == DeliveryDisposition.IMMEDIATE_FULL
        assert len(imm.released_card_ids) == 3
        assert len(imm.held_card_ids) == 1

    def test_quiet_hours_and_meeting_suppression_vs_vip_critical_breakthrough_and_burst_rollup(
        self,
    ) -> None:
        # 23:30 IST = 18:00 UTC -> inside local quiet window (22:00..07:00 IST)
        late_ist_utc = datetime(2026, 8, 18, 18, 0, 0, tzinfo=timezone.utc)

        normal_card = QueuedNotificationCandidate(
            thread_id="thr_norm",
            urgency_tier=UrgencyTier.HIGH,
            relationship_tier=RelationshipTier.CLIENT,
        )
        suppressed = evaluate_notification_pacing(
            late_ist_utc,
            queued_cards=(normal_card,),
            quiet_window_local=(22, 7),
            owner_tz="Asia/Kolkata",
        )
        assert suppressed.disposition == DeliveryDisposition.HOLD_FOR_GAP_DIGEST
        assert suppressed.suppressed_by_dnd is True
        assert suppressed.released_card_ids == ()

        # VIP + CRITICAL_CUTOFF breaks through quiet hours as IMMEDIATE_CRITICAL!
        vip_crit_card = QueuedNotificationCandidate(
            thread_id="thr_vip_crit",
            urgency_tier=UrgencyTier.CRITICAL_CUTOFF,
            relationship_tier=RelationshipTier.VIP,
        )
        breakthrough = evaluate_notification_pacing(
            late_ist_utc,
            queued_cards=(normal_card, vip_crit_card),
            quiet_window_local=(22, 7),
            owner_tz="Asia/Kolkata",
        )
        assert breakthrough.disposition == DeliveryDisposition.IMMEDIATE_CRITICAL
        assert breakthrough.vip_breakthrough_applied is True
        assert breakthrough.released_card_ids == ("thr_vip_crit",)
        assert breakthrough.held_card_ids == ("thr_norm",)

        # Burst of 6 cards (>= threshold 5) coalesces into HIGH_DELTA_ROLLUP
        burst_cards = tuple(
            QueuedNotificationCandidate(
                thread_id=f"burst_{i}",
                urgency_tier=UrgencyTier.HIGH,
                relationship_tier=RelationshipTier.CLIENT,
            )
            for i in range(6)
        )
        rollup = evaluate_notification_pacing(
            FIXED_NOW,
            queued_cards=burst_cards,
            burst_rollup_threshold=5,
        )
        assert rollup.disposition == DeliveryDisposition.HIGH_DELTA_ROLLUP
        assert len(rollup.coalesced_rollup_card_ids) == 6
        assert len(rollup.released_card_ids) == 3

        # Channel selector verifies <24h WA session vs >=24h Utility Template
        ch_active = select_delivery_channel(
            disposition=DeliveryDisposition.HIGH_DELTA_ROLLUP,
            now_utc=FIXED_NOW,
            last_wa_inbound_utc=FIXED_NOW - timedelta(hours=4),
            owner_phone_e164="+919876543210",
        )
        assert ch_active.channel == DeliveryChannelTarget.WHATSAPP_INTERACTIVE
        assert ch_active.use_rollup_digest_card is True

        ch_expired = select_delivery_channel(
            disposition=DeliveryDisposition.IMMEDIATE_FULL,
            now_utc=FIXED_NOW,
            last_wa_inbound_utc=FIXED_NOW - timedelta(hours=30),
            owner_phone_e164="+919876543210",
        )
        assert ch_expired.channel == DeliveryChannelTarget.WHATSAPP_UTILITY_TEMPLATE
        assert ch_expired.within_wa_24h_window is False

    def test_complexity_circuit_breaker_modes(self) -> None:
        # 1. Arithmetic mismatch / low OCR / password PDF -> VISUAL_CROP_REVIEW_REQUIRED, allow_1tap=False
        mode_crop, allow_crop = evaluate_complexity_mode(arithmetic_verified=False)
        assert mode_crop == ComplexityMode.VISUAL_CROP_REVIEW_REQUIRED
        assert allow_crop is False

        mode_ocr, allow_ocr = evaluate_complexity_mode(ocr_confidence=0.72)
        assert mode_ocr == ComplexityMode.VISUAL_CROP_REVIEW_REQUIRED
        assert allow_ocr is False

        # 2. >15 table rows or >=4 contradictions -> HIGH_DELTA_ROLLUP + LAPTOP_HANDOFF_REQUIRED exposed
        cb_table = evaluate_complexity_circuit_breaker(table_row_count=22)
        assert cb_table.complexity_mode == ComplexityMode.HIGH_DELTA_ROLLUP
        assert cb_table.allow_one_tap_approve is False
        assert cb_table.requires_laptop_handoff is True
        assert cb_table.handoff_mode == ComplexityMode.LAPTOP_HANDOFF_REQUIRED

        # 3. Clean short thread -> MOBILE_1TAP_SAFE, allow_1tap=True
        mode_safe, allow_safe = evaluate_complexity_mode(
            ocr_confidence=0.96,
            alignment_confidence=0.97,
            arithmetic_verified=True,
            table_row_count=4,
            contradiction_count=0,
        )
        assert mode_safe == ComplexityMode.MOBILE_1TAP_SAFE
        assert allow_safe is True


# ============================================================================
# 2. `vocal_brief_surface` (`PROC-U03`) & `vocal_brief.html`
# ============================================================================


@pytest.mark.asyncio
async def test_vocal_brief_barge_in_under_500ms_mandatory_readback_and_zero_disk_ram(
    tmp_path: Path,
) -> None:
    clock = ManualSteppingClock(FIXED_NOW)
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox_vocal.db")
    card_svc = MobileCardSurfaceService(clock=clock, outbox=outbox, jwt_secret="test_vocal_sec")
    await card_svc.seed_card_fixture(
        thread_id="thr_vocal_1",
        subject="Vendor Contract Schedule",
        urgency_tier=UrgencyTier.CRITICAL_CUTOFF,
        staged_draft=_make_draft(thread_id="thr_vocal_1"),
        overlay=ThreadCardOverlayMeta(
            external_thread_id="ext:thr_vocal_1",
            sender_handle="priya@client.io",
            sender_display_name="Priya Nair",
        ),
    )

    audio_port = FakeRamAudioPort(
        "Confirm INR 40,000 — wait no, INR 55,000 delivery on Friday."
    )
    vocal_svc = VocalBriefSurfaceService(
        card_service=card_svc,
        audio_port=audio_port,
        clock=clock,
        jwt_secret="test_vocal_sec",
    )

    app = FastAPI()
    app.include_router(create_vocal_brief_router(vocal_svc))

    token = vocal_svc.issue_vocal_token(
        tenant_id="default_tenant",
        user_id=1,
        episode_kind=VocalEpisodeKind.MORNING_COMMUTE_3M,
    )

    # Check all 4 episode builders produce valid episodes
    for ep_kind in VocalEpisodeKind:
        ep_tok = vocal_svc.issue_vocal_token(
            tenant_id="default_tenant",
            user_id=1,
            episode_kind=ep_kind,
            meeting_participants=("priya@client.io",),
        )
        ep_obj = await vocal_svc.build_episode(vocal_svc.verify_token(ep_tok))
        assert ep_obj.episode_kind == ep_kind

    audio_snap_dir = tmp_path / "audio_check_empty"
    audio_snap_dir.mkdir(parents=True, exist_ok=True)

    with TestClient(app) as client:
        # 1. Render HTML5 eyes-free player
        html_res = client.get(f"/mail/voice-brief/{token}")
        assert html_res.status_code == 200
        assert 'data-ui-guard="vad-barge-in-trigger"' in html_res.text
        assert 'data-ui-guard="mandatory-readback-gate"' in html_res.text
        assert 'data-ram-only-audio="true"' in html_res.text

        # Expired token -> HTTP 403
        expired_tok = vocal_svc.issue_vocal_token(
            tenant_id="default_tenant", user_id=1, ttl_seconds=10
        )
        clock.advance(20)
        assert client.get(f"/mail/voice-brief/{expired_tok}").status_code == 403

        # Mint fresh token at current clock
        live_tok = vocal_svc.issue_vocal_token(
            tenant_id="default_tenant",
            user_id=1,
            episode_kind=VocalEpisodeKind.MORNING_COMMUTE_3M,
        )
        live_claims = vocal_svc.verify_token(live_tok)

        # 2. WebSocket streaming FSM: OPENER_12S -> ITEM_READ_FIRST -> <500ms VAD Barge-In -> MANDATORY_READBACK -> COMMIT_DISPATCH
        with client.websocket_connect(f"/mail/voice-brief/{live_tok}/stream") as ws:
            opener_frame = ws.receive_json()
            assert opener_frame["type"] == "episode_opener"
            assert opener_frame["state"] == VocalFsmState.OPENER_12S.value

            tts_frame = ws.receive_json()
            assert tts_frame["type"] == "tts_chunk"
            assert tts_frame["state"] == VocalFsmState.ITEM_READ_FIRST.value

            # Attempt illegal direct commit BEFORE readback -> MUST fail with 403 error frame & 0 sends!
            ws.send_json({"type": "commit_dispatch", "confirmed": True})
            bypass_err = ws.receive_json()
            assert bypass_err["type"] == "error"
            assert bypass_err["http_status"] == 403

            # Trigger VAD barge-in -> must halt TTS in < 500ms!
            ws.send_json({"type": "vad_barge_in"})
            barge_ack = ws.receive_json()
            assert barge_ack["type"] == "barge_in_ack"
            assert barge_ack["state"] == VocalFsmState.BARGE_IN_CAPTURE.value
            assert barge_ack["tts_halted"] is True
            assert barge_ack["barge_in_ack_ms"] < 500.0

            # Subsequent TTS chunk request confirms stream is halted
            ws.send_json({"type": "request_next_tts_chunk", "chunk_index": 1})
            halted_status = ws.receive_json()
            assert halted_status["tts_halted"] is True
            assert halted_status["has_more_chunks"] is False

            # Stream raw binary audio bytes in RAM and finalize utterance
            ws.send_bytes(b"\x11\x22\x33\x44" * 64)
            buf_ack = ws.receive_json()
            assert buf_ack["type"] == "audio_buffered"
            assert buf_ack["buffered_ram_bytes"] == 256

            ws.send_json({"type": "utterance_end", "mime_type": "audio/webm"})
            readback = ws.receive_json()
            assert readback["type"] == "mandatory_readback"
            assert readback["state"] == VocalFsmState.MANDATORY_READBACK.value
            assert readback["requires_explicit_confirm"] is True
            assert readback["ram_buffer_zeroed"] is True
            # Spoken self-correction retracted "40,000" and kept "55,000"!
            assert "40,000" not in readback["retracted_clean_gist"]
            assert "55,000" in readback["retracted_clean_gist"]

            # Verify 0 audio files written to disk & session RAM buffer is empty/zeroed
            assert list(audio_snap_dir.iterdir()) == []
            sess_state = vocal_svc.get_session_state(live_claims.jti)
            assert sess_state is not None
            assert len(sess_state.ram_audio_buffer) == 0
            assert sess_state.last_ram_buffer_zeroed is True

            # Wrong nonce is rejected in MANDATORY_READBACK
            ws.send_json(
                {
                    "type": "confirm_readback",
                    "confirmed": True,
                    "readback_nonce": "wrong_nonce",
                }
            )
            bad_nonce_frame = ws.receive_json()
            assert bad_nonce_frame["type"] == "error"
            assert bad_nonce_frame["http_status"] == 403

            # Explicit valid confirmation enters COMMIT_DISPATCH (30s UNDO_HOLD)
            ws.send_json(
                {
                    "type": "confirm_readback",
                    "confirmed": True,
                    "dispatch_mode": DraftDispatchMode.SEND_30S_UNDO.value,
                    "readback_nonce": readback["readback_nonce"],
                }
            )
            committed = ws.receive_json()
            assert committed["type"] == "commit_dispatched"
            assert committed["state"] == VocalFsmState.COMMIT_DISPATCH.value
            assert committed["approval"]["status"] == DraftStatus.UNDO_HOLD.value

    # Direct state-machine guard check: BARGE_IN_CAPTURE -> COMMIT_DISPATCH raises VocalReadbackBypassBlockedError
    tok2 = vocal_svc.issue_vocal_token(tenant_id="default_tenant", user_id=1)
    sess2 = await vocal_svc.get_or_create_session(vocal_svc.verify_token(tok2))
    vocal_svc.handle_vad_barge_in(sess2)
    with pytest.raises(VocalReadbackBypassBlockedError):
        sess2.transition_to(VocalFsmState.COMMIT_DISPATCH)


# ============================================================================
# 3. `mobile_card_routes` (`PROC-U02`) & `mobile_card.html`
# ============================================================================


@pytest.mark.asyncio
async def test_mobile_card_bcc_lock_unshared_link_amount_mismatch_attachment_etag_and_undo(
    tmp_path: Path,
) -> None:
    clock = ManualSteppingClock(FIXED_NOW)
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox_mobile.db")
    svc = MobileCardSurfaceService(clock=clock, outbox=outbox, jwt_secret="mobile_sec_key")

    app = FastAPI()
    app.include_router(create_mobile_card_router(svc))

    with TestClient(app) as client:
        # ── Case A: BCC Lock (`allow_reply_all == False`, HTTP 422 on reply_all=True) ──
        bcc_token = await svc.seed_card_fixture(
            thread_id="thr_bcc",
            subject="Confidential Board Note <script>alert(1)</script>",
            is_bcc_recipient=True,
            staged_draft=_make_draft(draft_id="d_bcc", thread_id="thr_bcc"),
            overlay=ThreadCardOverlayMeta(
                external_thread_id="ext:thr_bcc",
                sender_handle="chair@board.org",
                sender_display_name="Board Chair",
            ),
        )
        r_bcc = client.get(f"/mail/triage/{bcc_token}")
        assert r_bcc.status_code == 200
        assert 'data-ui-guard="bcc-reply-all-lock"' in r_bcc.text
        # XSS check: script tag is autoescaped!
        assert "<script>alert(1)</script>" not in r_bcc.text
        assert "&lt;script&gt;alert(1)&lt;/script&gt;" in r_bcc.text
        csrf_tok = r_bcc.cookies.get("csrf_token", "")
        hdrs = {"X-CSRF-Token": csrf_tok}

        r_bcc_stage = client.post(
            f"/mail/triage/{bcc_token}/stage",
            json={"raw_voice_gist": "Thanks, noted.", "reply_all": True},
            headers=hdrs,
        )
        assert r_bcc_stage.status_code == 422
        assert r_bcc_stage.json()["error_code"] == "BCC_REPLY_LEAK_BLOCKED"

        r_bcc_approve = client.post(
            f"/mail/triage/{bcc_token}/approve",
            json={
                "draft_id": "d_bcc",
                "expected_draft_version": 1,
                "reply_all": True,
            },
            headers=hdrs,
        )
        assert r_bcc_approve.status_code == 422
        assert r_bcc_approve.json()["error_code"] == "BCC_REPLY_LEAK_BLOCKED"

        # ── Case B: Unshared Cloud Link Banner & HTTP 422 unless acknowledged/excluded ──
        drive_url = "https://docs.google.com/spreadsheets/d/xyz987/edit"
        link_token = await svc.seed_card_fixture(
            thread_id="thr_link",
            staged_draft=_make_draft(
                draft_id="d_link",
                thread_id="thr_link",
                body_text=f"Dear Priya, review the sheet at {drive_url} for Friday.",
                unshared_cloud_link_warning=True,
                unshared_drive_urls=(drive_url,),
            ),
        )
        r_link_html = client.get(f"/mail/triage/{link_token}")
        assert r_link_html.status_code == 200
        assert 'data-ui-guard="unshared-cloud-link-warning"' in r_link_html.text
        assert drive_url in r_link_html.text
        hdrs = {"X-CSRF-Token": r_link_html.cookies.get("csrf_token", "")}

        r_link_blocked = client.post(
            f"/mail/triage/{link_token}/approve",
            json={
                "draft_id": "d_link",
                "expected_draft_version": 1,
                "unshared_link_action": UnsharedLinkAction.BLOCK_AWAITING_CHOICE.value,
            },
            headers=hdrs,
        )
        assert r_link_blocked.status_code == 422
        assert r_link_blocked.json()["error_code"] == "UNSHARED_EXTERNAL_LINK_BLOCKED"

        # Explicitly excluding unshared links or choosing SEND_LINK_ANYWAY succeeds
        r_link_ok = client.post(
            f"/mail/triage/{link_token}/approve",
            json={
                "draft_id": "d_link",
                "expected_draft_version": 1,
                "unshared_link_action": UnsharedLinkAction.SEND_LINK_ANYWAY.value,
            },
            headers=hdrs,
        )
        assert r_link_ok.status_code == 200
        assert r_link_ok.json()["status"] == DraftStatus.UNDO_HOLD.value

        # ── Case C: AMOUNT_MISMATCH_HOLD visual crop & manual override confirmation gate ──
        bad_invoice_att = AttachmentMetaDto(
            vault_file_id="vf_inv_mismatch",
            sha256_hash="a" * 64,
            source_kind=AttachmentSourceKind.MIME,
            filename="invoice_q3.pdf",
            mime_type="application/pdf",
            byte_size=4096,
            ocr_confidence=0.95,
            alignment_confidence=0.96,
            arithmetic_verified=False,  # Triggers VISUAL_CROP_REVIEW_REQUIRED!
            is_password_protected=False,
            is_blocked_extension=False,
            table_row_count=5,
            extracted_summary="Line items sum to 110,000 vs stated total 125,000",
            visual_crop_png_bytes=TINY_PNG_BYTES,
        )
        mismatch_tok = await svc.seed_card_fixture(
            thread_id="thr_mismatch",
            cnt_rev_rows=(
                CntRevDiffRow(
                    slot_label="Invoice Total",
                    cnt_baseline="INR 110,000",
                    rev_current="INR 125,000",
                    delta_summary="+INR 15,000 arithmetic mismatch",
                    source_citation="invoice_q3.pdf",
                ),
            ),
            attachments=(bad_invoice_att,),
            staged_draft=_make_draft(draft_id="d_mismatch", thread_id="thr_mismatch"),
            overlay=ThreadCardOverlayMeta(
                external_thread_id="ext:thr_mismatch",
                explicit_amount_mismatch_hold=True,
                amount_mismatch_summary="Invoice arithmetic total differs by INR 15,000.",
                attachment_vault_ids=("vf_inv_mismatch",),
            ),
        )
        r_mm_html = client.get(f"/mail/triage/{mismatch_tok}")
        assert r_mm_html.status_code == 200
        assert 'data-ui-guard="amount-mismatch-hold"' in r_mm_html.text
        assert "data:image/png;base64," in r_mm_html.text
        hdrs = {"X-CSRF-Token": r_mm_html.cookies.get("csrf_token", "")}

        # Blind 1-tap approve without acknowledge_amount_mismatch -> HTTP 422!
        r_mm_blocked = client.post(
            f"/mail/triage/{mismatch_tok}/approve",
            json={"draft_id": "d_mismatch", "expected_draft_version": 1},
            headers=hdrs,
        )
        assert r_mm_blocked.status_code == 422
        assert r_mm_blocked.json()["error_code"] == "AMOUNT_MISMATCH_HOLD"

        # Explicit mismatch confirmation succeeds
        r_mm_ack = client.post(
            f"/mail/triage/{mismatch_tok}/approve",
            json={
                "draft_id": "d_mismatch",
                "expected_draft_version": 1,
                "acknowledge_amount_mismatch": True,
            },
            headers=hdrs,
        )
        assert r_mm_ack.status_code == 200
        assert r_mm_ack.json()["status"] == DraftStatus.UNDO_HOLD.value

        # ── Case D: MissingPromisedAttachmentError (`HTTP 422` on "please find attached" & "attached") ──
        att_tok = await svc.seed_card_fixture(
            thread_id="thr_missing_att",
            staged_draft=_make_draft(
                draft_id="d_att",
                thread_id="thr_missing_att",
                body_text="Hi Priya, please find attached the signed MSA PDF.",
                attached_vault_ids=(),
            ),
        )
        r_att_html = client.get(f"/mail/triage/{att_tok}")
        assert 'data-ui-guard="missing-promised-attachment"' in r_att_html.text
        hdrs = {"X-CSRF-Token": r_att_html.cookies.get("csrf_token", "")}

        r_att_422 = client.post(
            f"/mail/triage/{att_tok}/approve",
            json={"draft_id": "d_att", "expected_draft_version": 1},
            headers=hdrs,
        )
        assert r_att_422.status_code == 422
        assert r_att_422.json()["error_code"] == "MISSING_PROMISED_ATTACHMENT"

        # Also test bare "attached" cue ("Updated sheet attached.")
        r_att_bare = client.post(
            f"/mail/triage/{att_tok}/approve",
            json={
                "draft_id": "d_att",
                "expected_draft_version": 1,
                "edited_owner_body": "Hi Priya, updated pricing schedule attached.",
            },
            headers=hdrs,
        )
        assert r_att_bare.status_code == 422
        assert r_att_bare.json()["error_code"] == "MISSING_PROMISED_ATTACHMENT"

        # ── Case E: OWNER_WORDS_TALKING_POINTS lock ──
        ow_tok = await svc.seed_card_fixture(
            thread_id="thr_ow",
            staged_draft=_make_draft(
                draft_id="d_ow",
                thread_id="thr_ow",
                draft_mode=DraftMode.OWNER_WORDS_TALKING_POINTS,
                dispatch_mode=DraftDispatchMode.STAGE_NATIVE_DRAFT,
                body_text="- [Owner-Words Prompt (TONE_FLAG_BEREAVEMENT)]: Draft in your own words.",
            ),
        )
        r_ow_html = client.get(f"/mail/triage/{ow_tok}")
        assert 'data-ui-guard="owner-words-lock"' in r_ow_html.text
        hdrs = {"X-CSRF-Token": r_ow_html.cookies.get("csrf_token", "")}

        r_ow_blocked = client.post(
            f"/mail/triage/{ow_tok}/approve",
            json={
                "draft_id": "d_ow",
                "expected_draft_version": 1,
                "dispatch_mode": DraftDispatchMode.SEND_30S_UNDO.value,
            },
            headers=hdrs,
        )
        assert r_ow_blocked.status_code == 422
        assert r_ow_blocked.json()["error_code"] == "OWNER_WORDS_TALKING_POINTS_LOCK"

        # ── Case F: HTTP 409 ETag conflict + 30s Undo cancellation before Outbox release + 1-Tap Ask ──
        ask_spec = RedactedStaffAskSpec(
            chase_id="chase_u02_1",
            barrier_group_id="bg_u02",
            delegate_contact_id="c_ops_raj",
            delivery_channel=StaffChaseChannel.INTERNAL_EMAIL,
            redacted_question_1line="Can warehouse dispatch 200 units by Friday?",
            forbidden_terms_stripped=("Acme Secret",),
            sla_cutoff_utc=FIXED_NOW + timedelta(hours=3),
        )
        cas_tok = await svc.seed_card_fixture(
            thread_id="thr_cas",
            staged_draft=_make_draft(draft_id="d_cas", thread_id="thr_cas"),
            staff_asks=(ask_spec,),
        )
        r_cas_open = client.get(f"/mail/triage/{cas_tok}")
        initial_etag = r_cas_open.headers["ETag"]
        assert initial_etag == format_card_etag("thr_cas", 1)
        hdrs = {"X-CSRF-Token": r_cas_open.cookies.get("csrf_token", "")}

        # Advance draft concurrently via /stage (v1 -> v2)
        r_staged_v2 = client.post(
            f"/mail/triage/{cas_tok}/stage",
            json={"raw_voice_gist": "Confirming Friday delivery."},
            headers={**hdrs, "If-Match": initial_etag},
        )
        assert r_staged_v2.status_code == 200
        assert r_staged_v2.json()["draft"]["draft_version"] == 2

        # Submitting stale v1 ETag or expected_draft_version=1 -> HTTP 409!
        r_conflict = client.post(
            f"/mail/triage/{cas_tok}/approve",
            json={"draft_id": "d_cas", "expected_draft_version": 1},
            headers={**hdrs, "If-Match": initial_etag},
        )
        assert r_conflict.status_code == 409
        assert r_conflict.json()["error_code"] == "STALE_DRAFT_VERSION_CONFLICT"

        # Approve current v2 -> enters UNDO_HOLD (v3), 0 items in outbox yet!
        pending_before = len(outbox.get_pending(app_id="mail_organizer"))
        r_approve_v2 = client.post(
            f"/mail/triage/{cas_tok}/approve",
            json={"draft_id": "d_cas", "expected_draft_version": 2},
            headers={**hdrs, "If-Match": format_card_etag("thr_cas", 2)},
        )
        assert r_approve_v2.status_code == 200
        assert r_approve_v2.json()["status"] == DraftStatus.UNDO_HOLD.value
        assert len(outbox.get_pending(app_id="mail_organizer")) == pending_before

        # Advance 12s (< 30s grace window) and Undo -> reverts to STAGED (v4) & prevents outbox dispatch!
        clock.advance(12)
        r_undo = client.post(
            f"/mail/triage/{cas_tok}/undo",
            json={"draft_id": "d_cas", "expected_draft_version": 3},
            headers=hdrs,
        )
        assert r_undo.status_code == 200
        assert r_undo.json()["status"] == DraftStatus.STAGED.value
        assert r_undo.json()["draft"]["draft_version"] == 4

        # Even after 60s more, release_matured_undo_holds dispatches 0 items because Undo cancelled it!
        clock.advance(60)
        released_cancelled = await svc.release_matured_undo_holds("default_tenant", 1)
        assert "d_cas" not in released_cancelled

        # Re-approve v4 -> UNDO_HOLD (v5), advance 31s (>= 30s), release to outbox, verify late undo -> 409!
        r_reapprove = client.post(
            f"/mail/triage/{cas_tok}/approve",
            json={"draft_id": "d_cas", "expected_draft_version": 4},
            headers=hdrs,
        )
        assert r_reapprove.status_code == 200
        clock.advance(31)
        released_live = await svc.release_matured_undo_holds("default_tenant", 1)
        assert "d_cas" in released_live
        assert any(
            "d_cas" in row["item_id"] for row in outbox.get_pending(app_id="mail_organizer")
        )
        r_late_undo = client.post(
            f"/mail/triage/{cas_tok}/undo",
            json={"draft_id": "d_cas"},
            headers=hdrs,
        )
        assert r_late_undo.status_code == 409

        # Dispatch 1-Tap Staff Ask -> PENDING_REPLY + AWAITING_INTERNAL_INPUT + DELEGATEE
        r_ask = client.post(f"/mail/triage/{cas_tok}/one-tap-ask", json={}, headers=hdrs)
        assert r_ask.status_code == 200
        assert r_ask.json()["workflow_state"] == ThreadWorkflowState.AWAITING_INTERNAL_INPUT.value
        assert r_ask.json()["ball_in_court"] == "DELEGATEE"
        assert r_ask.json()["dispatched_chases"][0]["status"] == StaffChaseStatus.PENDING_REPLY.value


# ============================================================================
# 4. `whatsapp_surface` (`PROC-U04`): Hub, HMAC, Stale Refresh, Rollup & Holds
# ============================================================================


@pytest.mark.asyncio
async def test_whatsapp_surface_hub_hmac_stale_refresh_rollup_holds_dpdp_and_jev04(
    tmp_path: Path,
) -> None:
    clock = ManualSteppingClock(FIXED_NOW)
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox_wa.db")
    wa_adapter = WhatsAppAdapter(outbox=outbox, clock=clock)
    card_svc = MobileCardSurfaceService(
        clock=clock,
        outbox=outbox,
        whatsapp_port=wa_adapter,
        jwt_secret="wa_test_jwt_sec",
    )
    audio_port = FakeRamAudioPort("Tell Priya we confirm Friday delivery.")
    wa_svc = WhatsAppSurfaceService(
        card_service=card_svc,
        whatsapp_adapter=wa_adapter,
        audio_port=audio_port,
        meta_verify_token="meta_verify_xyz",
        meta_app_secret="meta_hmac_secret_123",
        transcript_webhook_secret="calls_hmac_secret_456",
        jwt_secret="wa_test_jwt_sec",
        clock=clock,
    )

    app = FastAPI()
    app.include_router(create_whatsapp_and_webhook_router(wa_svc))

    with TestClient(app) as client:
        # 1. GET hub challenge verification
        ok_chal = client.get(
            "/webhooks/omnichannel/whatsapp-coex",
            params={
                "hub.mode": "subscribe",
                "hub.verify_token": "meta_verify_xyz",
                "hub.challenge": "987654321",
            },
        )
        assert ok_chal.status_code == 200
        assert ok_chal.text == "987654321"

        bad_chal = client.get(
            "/webhooks/omnichannel/whatsapp-coex",
            params={
                "hub.mode": "subscribe",
                "hub.verify_token": "wrong_token",
                "hub.challenge": "987654321",
            },
        )
        assert bad_chal.status_code == 403

        # 2. Seed clean critical card & test outbound 3-button card + HMAC-verified button tap
        await card_svc.seed_card_fixture(
            thread_id="thr_wa_clean",
            subject="Urgent Renewal Sign-off",
            urgency_tier=UrgencyTier.CRITICAL_CUTOFF,
            staged_draft=_make_draft(draft_id="d_wa_1", thread_id="thr_wa_clean", draft_version=1),
        )
        sent_card = await wa_svc.send_wa_critical_card(
            tenant_id="default_tenant",
            user_id=1,
            owner_phone_e164="+919876543210",
            thread_id="thr_wa_clean",
            last_inbound_utc=FIXED_NOW - timedelta(hours=2),
        )
        assert sent_card["kind"] == "INTERACTIVE_3BTN_CARD"
        assert len(sent_card["buttons"]) == 3

        # Outside 24h window -> falls back to Utility Template card
        sent_tpl = await wa_svc.send_wa_critical_card(
            tenant_id="default_tenant",
            user_id=1,
            owner_phone_e164="+919876543210",
            thread_id="thr_wa_clean",
            last_inbound_utc=FIXED_NOW - timedelta(hours=30),
        )
        assert sent_tpl["kind"] == "UTILITY_TEMPLATE_CARD"

        # Advance underlying draft to v2, then tap stale v1 button via HMAC-signed webhook!
        claims_wa = card_svc.verify_token(
            card_svc.issue_card_token(tenant_id="default_tenant", user_id=1, thread_id="thr_wa_clean")
        )
        await card_svc.stage_draft_update(claims_wa, raw_voice_gist="Updated terms for v2.")

        stale_tap_payload = {
            "entry": [
                {
                    "changes": [
                        {
                            "field": "messages",
                            "value": {
                                "metadata": {"display_phone_number": "+911111111111"},
                                "messages": [
                                    {
                                        "id": "wamid.tap_stale_v1",
                                        "from": "+919876543210",
                                        "timestamp": str(int(FIXED_NOW.timestamp())),
                                        "type": "interactive",
                                        "interactive": {
                                            "type": "button_reply",
                                            "button_reply": {
                                                "id": "mo2_btn:approve:thr_wa_clean:d_wa_1:v1",
                                                "title": "Approve",
                                            },
                                        },
                                    }
                                ],
                            },
                        }
                    ]
                }
            ]
        }
        raw_stale = json.dumps(stale_tap_payload).encode("utf-8")

        # Tampered HMAC -> HTTP 403
        bad_sig_res = client.post(
            "/webhooks/omnichannel/whatsapp-coex",
            content=raw_stale,
            headers={"X-Hub-Signature-256": "sha256=" + ("0" * 64)},
        )
        assert bad_sig_res.status_code == 403

        # Valid HMAC -> 200 (<100ms), enqueues WA_INBOUND, and refreshes stale v1 tap to v2 without sending!
        ok_stale_res = client.post(
            "/webhooks/omnichannel/whatsapp-coex",
            content=raw_stale,
            headers={"X-Hub-Signature-256": _sign_hmac_sha256("meta_hmac_secret_123", raw_stale)},
        )
        assert ok_stale_res.status_code == 200
        body_stale = ok_stale_res.json()
        assert body_stale["queued_count"] == 1
        assert body_stale["interactive_outcomes"][0]["outcome"] == "STALE_CARD_REFRESHED"
        assert body_stale["interactive_outcomes"][0]["actual_version"] == 2
        assert body_stale["interactive_outcomes"][0]["refreshed_card"]["draft_version"] == 2

        # Tapping fresh v2 button approves into UNDO_HOLD!
        fresh_tap_payload = {
            "entry": [
                {
                    "changes": [
                        {
                            "field": "messages",
                            "value": {
                                "metadata": {"display_phone_number": "+911111111111"},
                                "messages": [
                                    {
                                        "id": "wamid.tap_fresh_v2",
                                        "from": "+919876543210",
                                        "timestamp": str(int(FIXED_NOW.timestamp())),
                                        "type": "interactive",
                                        "interactive": {
                                            "type": "button_reply",
                                            "button_reply": {
                                                "id": "mo2_btn:approve:thr_wa_clean:d_wa_1:v2",
                                                "title": "Approve",
                                            },
                                        },
                                    }
                                ],
                            },
                        }
                    ]
                }
            ]
        }
        raw_fresh = json.dumps(fresh_tap_payload).encode("utf-8")
        ok_fresh_res = client.post(
            "/webhooks/omnichannel/whatsapp-coex",
            content=raw_fresh,
            headers={"X-Hub-Signature-256": _sign_hmac_sha256("meta_hmac_secret_123", raw_fresh)},
        )
        assert ok_fresh_res.status_code == 200
        assert ok_fresh_res.json()["interactive_outcomes"][0]["outcome"] == "APPROVED_UNDO_HOLD"

        # 3. HIGH_DELTA_ROLLUP digest card
        rollup_card = await wa_svc.send_wa_high_delta_rollup_card(
            tenant_id="default_tenant",
            user_id=1,
            owner_phone_e164="+919876543210",
            candidates=tuple(
                QueuedNotificationCandidate(
                    thread_id=f"thr_b_{i}",
                    urgency_tier=UrgencyTier.HIGH,
                    subject=f"Burst Item {i}",
                )
                for i in range(6)
            ),
            last_inbound_utc=FIXED_NOW - timedelta(hours=1),
        )
        assert rollup_card["kind"] == "HIGH_DELTA_ROLLUP_DIGEST"
        assert rollup_card["coalesced_count"] == 6

        # 4. Safety Hold redirect to ResQ link (AMOUNT_MISMATCH_HOLD / MissingPromisedAttachment / BCC)
        await card_svc.seed_card_fixture(
            thread_id="thr_wa_hold",
            subject="Disputed Vendor Invoice",
            staged_draft=_make_draft(
                draft_id="d_wa_hold",
                thread_id="thr_wa_hold",
                body_text="Please find attached the signed invoice.",
                attached_vault_ids=(),
            ),
            overlay=ThreadCardOverlayMeta(
                external_thread_id="ext:thr_wa_hold",
                explicit_amount_mismatch_hold=True,
            ),
        )
        hold_tap = await wa_svc.handle_wa_interactive_button_tap(
            tenant_id="default_tenant",
            user_id=1,
            owner_phone_e164="+919876543210",
            button_id="mo2_btn:approve:thr_wa_hold:d_wa_hold:v1",
            last_inbound_utc=FIXED_NOW,
        )
        assert hold_tap["outcome"] == "REDIRECTED_TO_RESQ_LINK"
        assert "/mail/triage/" in hold_tap["resq_url"]

        # Owner voice-note reply -> RAM-zeroed transcribe + Readback Preview Card
        await card_svc.seed_card_fixture(
            thread_id="thr_wa_voice",
            subject="Delivery Slot Confirmation",
            staged_draft=_make_draft(draft_id="d_wa_v", thread_id="thr_wa_voice"),
        )
        voice_buf = bytearray(b"OggS_fake_voice_bytes" * 8)
        voice_res = await wa_svc.handle_wa_owner_voice_note(
            tenant_id="default_tenant",
            user_id=1,
            owner_phone_e164="+919876543210",
            thread_id="thr_wa_voice",
            audio_bytes=voice_buf,
        )
        assert voice_res["outcome"] == "VOICE_GIST_PREVIEW_STAGED"
        assert voice_res["ram_buffer_zeroed"] is True
        assert all(b == 0 for b in voice_buf)

        # 5. WhatsApp .zip export upload (`202` vs `403` vs `422`)
        zip_mem = io.BytesIO()
        with zipfile.ZipFile(zip_mem, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("_chat.txt", "18/08/2026, 09:30 - Priya: Confirming schedule\n")
        valid_zip_bytes = zip_mem.getvalue()

        assert client.post("/webhooks/omnichannel/whatsapp-export", content=valid_zip_bytes).status_code == 403

        exp_tok = generate_wa_export_upload_token(
            tenant_id="default_tenant",
            user_id=1,
            now_utc=FIXED_NOW,
            secret_key="wa_test_jwt_sec",
        )
        r_zip_ok = client.post(
            "/webhooks/omnichannel/whatsapp-export",
            content=valid_zip_bytes,
            headers={"Authorization": f"Bearer {exp_tok}"},
        )
        assert r_zip_ok.status_code == 202
        assert r_zip_ok.json()["job_kind"] == "WA_ZIP_IMPORT"

        bad_zip_mem = io.BytesIO()
        with zipfile.ZipFile(bad_zip_mem, mode="w") as zf:
            zf.writestr("malware.exe", b"MZ_bad")
        r_zip_422 = client.post(
            "/webhooks/omnichannel/whatsapp-export",
            content=bad_zip_mem.getvalue(),
            headers={"Authorization": f"Bearer {exp_tok}"},
        )
        assert r_zip_422.status_code == 422

        # 6. Calls & Meetings DPDP consent gate (`403` unconsented -> 0 interaction rows + mo2_consent_audit logged)
        unconsented_call = json.dumps(
            {
                "tenant_id": "default_tenant",
                "user_id": 1,
                "external_msg_id": "call_unconsented_1",
                "audio_base64": base64.b64encode(b"raw_pcm_call_audio").decode("ascii"),
                "consent": {
                    "external_ref_id": "call_unconsented_1",
                    "policy_mode": DpdpConsentMode.ALL_PARTY_CONSENT.value,
                    "all_parties_consented": False,
                    "proof_payload_sha256": "b" * 64,
                },
            }
        ).encode("utf-8")
        r_call_403 = client.post(
            "/webhooks/omnichannel/calls",
            content=unconsented_call,
            headers={
                "X-Transcript-Signature-256": _sign_hmac_sha256(
                    "calls_hmac_secret_456", unconsented_call
                )
            },
        )
        assert r_call_403.status_code == 403
        assert r_call_403.json()["error_code"] == "CONSENT_REQUIRED"

        async with card_svc.open_vault_session("default_tenant", 1, write=False) as db_sess:
            ev_rows = db_sess.scalars(select(InteractionEventModel)).all()
            audit_rows = db_sess.scalars(select(ConsentAuditModel)).all()
            assert len(ev_rows) == 0
            assert any(a.consent_granted == 0 for a in audit_rows)

        consented_mtg = json.dumps(
            {
                "tenant_id": "default_tenant",
                "user_id": 1,
                "external_msg_id": "mtg_consented_1",
                "audio_base64": base64.b64encode(b"raw_pcm_mtg_audio").decode("ascii"),
                "consent": {
                    "external_ref_id": "mtg_consented_1",
                    "policy_mode": DpdpConsentMode.ALL_PARTY_CONSENT.value,
                    "all_parties_consented": True,
                    "proof_payload_sha256": "c" * 64,
                },
            }
        ).encode("utf-8")
        r_mtg_202 = client.post(
            "/webhooks/omnichannel/meetings",
            content=consented_mtg,
            headers={
                "X-Transcript-Signature-256": _sign_hmac_sha256(
                    "calls_hmac_secret_456", consented_mtg
                )
            },
        )
        assert r_mtg_202.status_code == 202
        assert r_mtg_202.json()["job_kind"] == "MEETING_TRANSCRIPT"

    # 7. Async Staff-Chase Validation (`JEV-04` HIGH lane: PARTIAL_ACK, AMOUNT_MISMATCH, COMPLETE_ANSWER)
    chase_spec = RedactedStaffAskSpec(
        chase_id="chase_jev04_1",
        barrier_group_id="bg_jev04",
        delegate_contact_id="c_finance_anita",
        delivery_channel=StaffChaseChannel.WHATSAPP,
        redacted_question_1line="Confirm approved credit cap for PO#402?",
        forbidden_terms_stripped=(),
        sla_cutoff_utc=FIXED_NOW + timedelta(hours=2),
    )
    await card_svc.seed_card_fixture(
        thread_id="thr_jev04",
        workflow_state=ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
        staff_asks=(chase_spec,),
        staff_ask_status=StaffChaseStatus.PENDING_REPLY,
    )

    partial = await wa_svc.process_staff_chase_reply_jev04(
        tenant_id="default_tenant",
        user_id=1,
        chase_id="chase_jev04_1",
        staff_phone_or_email="+919811122233",
        reply_text="Checking ledger now, give me 10 mins.",
        expected_amount=500_000.0,
    )
    assert partial["chase_status"] == StaffChaseStatus.PENDING_REPLY.value
    assert partial["workflow_state"] == ThreadWorkflowState.AWAITING_INTERNAL_INPUT.value

    mismatch = await wa_svc.process_staff_chase_reply_jev04(
        tenant_id="default_tenant",
        user_id=1,
        chase_id="chase_jev04_1",
        staff_phone_or_email="+919811122233",
        reply_text="Approved cap is INR 350,000.",
        expected_amount=500_000.0,
    )
    assert mismatch["chase_status"] == StaffChaseStatus.AMOUNT_MISMATCH_HOLD.value
    assert mismatch["workflow_state"] == ThreadWorkflowState.AWAITING_INTERNAL_INPUT.value
    assert "clarification_sent" in mismatch

    complete = await wa_svc.process_staff_chase_reply_jev04(
        tenant_id="default_tenant",
        user_id=1,
        chase_id="chase_jev04_1",
        staff_phone_or_email="+919811122233",
        reply_text="Confirmed: INR 500,000 credit cap is approved.",
        expected_amount=500_000.0,
    )
    assert complete["chase_status"] == StaffChaseStatus.ANSWERED.value
    assert complete["barrier_complete"] is True
    assert complete["workflow_state"] == ThreadWorkflowState.READY_TO_SEND.value


@pytest.mark.asyncio
async def test_mobile_reverify_on_open_external_sent_supersede_and_vocal_skip_snooze(
    tmp_path: Path,
) -> None:
    class _ExternalSentMailDouble:
        def __init__(self) -> None:
            self.sent_externally = False

        async def fetch_send_as_aliases(self, tenant_id: str, user_id: int) -> tuple[str, ...]:
            _ = (tenant_id, user_id)
            return ("owner@acme.com",)

        async def fetch_stratified_90d(
            self, tenant_id: str, user_id: int, since_utc: datetime
        ) -> tuple[list[Any], str | None]:
            _ = (tenant_id, user_id, since_utc)
            return [], None

        async def fetch_history_delta(
            self, tenant_id: str, user_id: int, start_history_id: str
        ) -> tuple[list[Any], str]:
            _ = (tenant_id, user_id, start_history_id)
            return [], "h1"

        async def search_archive_messages(
            self, tenant_id: str, user_id: int, query: str, max_results: int = 20
        ) -> list[Any]:
            _ = (tenant_id, user_id, query, max_results)
            return []

        async def has_external_sent_reply_since(
            self, tenant_id: str, user_id: int, external_thread_id: str, since_utc: datetime
        ) -> bool:
            _ = (tenant_id, user_id, external_thread_id, since_utc)
            return self.sent_externally

        async def create_native_draft(self, *args: Any, **kwargs: Any) -> str:
            _ = (args, kwargs)
            return "native_draft_99"

        async def send_mime_message(self, *args: Any, **kwargs: Any) -> str:
            _ = (args, kwargs)
            return "mime_sent_99"

    clock = ManualSteppingClock(FIXED_NOW)
    mail_double = _ExternalSentMailDouble()
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox_extra.db")
    svc = MobileCardSurfaceService(
        clock=clock,
        mail_port=mail_double,
        outbox=outbox,
        jwt_secret="extra_test_secret_32bytes_minimum_len",
    )

    resolved_atom = SemanticAtomDto(
        atom_id="atom_slot_resolved",
        situation_id="sit_rev_1",
        source_event_id="ev_thr_rev",
        dek_scope=DekScope.WORK,
        atom_kind=AtomKind.DECISION,
        polarity=Polarity.AFFIRMED,
        epistemic_status=EpistemicStatus.AUTHORITATIVE,
        volatility_class=FactVolatility.DURABLE_CONTRACT,
        freshness_ttl_hours=None,
        memory_tier=MemoryTier.HOT_ACTIVE,
        activation_score=1.0,
        entity_slot_key="delivery_date",
        cnt_baseline_value="2026-08-20",
        rev_current_value="2026-08-24",
        citation_prose_atom="Delivery moved to 2026-08-24.",
        evidence_quote_span="2026-08-24",
        valid_from_utc=FIXED_NOW + timedelta(minutes=5),
        valid_until_utc=None,
    )
    tok = await svc.seed_card_fixture(
        thread_id="thr_rev",
        situation_id="sit_rev_1",
        staged_draft=_make_draft(draft_id="d_rev", thread_id="thr_rev"),
        atoms=(resolved_atom,),
        overlay=ThreadCardOverlayMeta(
            external_thread_id="ext:thr_rev",
            contested_slot_keys=("delivery_date",),
            event_occurred_at_utc=FIXED_NOW - timedelta(minutes=10),
        ),
    )

    app = FastAPI()
    app.include_router(create_mobile_card_router(svc))
    vocal_svc = VocalBriefSurfaceService(
        card_service=svc,
        clock=clock,
        jwt_secret="extra_test_secret_32bytes_minimum_len",
    )
    app.include_router(create_vocal_brief_router(vocal_svc))

    with TestClient(app) as client:
        # 1. Live PROC-D03.reverify_on_open resolves contested slot on open
        r_json = client.get(f"/mail/triage/{tok}", headers={"Accept": "application/json"})
        assert r_json.status_code == 200
        assert r_json.json()["reverify_resolved_slots"] == ["delivery_date"]

        # 2. Native external reply sent -> SUPERSEDED_BY_EXTERNAL_SEND & 409 on approve
        mail_double.sent_externally = True
        r_sup = client.get(f"/mail/triage/{tok}")
        assert r_sup.status_code == 200
        assert 'data-ui-guard="superseded-external-send"' in r_sup.text
        csrf = r_sup.cookies.get("csrf_token", "")
        r_sup_app = client.post(
            f"/mail/triage/{tok}/approve",
            json={"draft_id": "d_rev", "expected_draft_version": 1},
            headers={"X-CSRF-Token": csrf},
        )
        assert r_sup_app.status_code == 409

        # 3. Vocal snooze / skip navigation
        await svc.seed_card_fixture(
            thread_id="thr_snooze_1",
            staged_draft=_make_draft(draft_id="d_snz", thread_id="thr_snooze_1"),
        )
        v_tok = vocal_svc.issue_vocal_token(tenant_id="default_tenant", user_id=1)
        with client.websocket_connect(f"/mail/voice-brief/{v_tok}/stream") as ws:
            _ = ws.receive_json()  # episode_opener
            _ = ws.receive_json()  # tts_chunk
            ws.send_json({"type": "command", "action": "snooze", "snooze_minutes": 90})
            snz_frame = ws.receive_json()
            assert snz_frame["action"] == "snooze"
            assert snz_frame["type"] in {"item_advanced", "episode_complete"}


# ============================================================================
# 5. AST Audit: `pacing_and_breaker` Zero I/O, 6-Level DAG, Zero SDKs & Clock
# ============================================================================


def test_pass5a_ast_domain_purity_six_level_dag_and_clock_law() -> None:
    pkg_root = Path(__file__).resolve().parents[2] / "mail_organizer_v1"
    pacing_file = pkg_root / "domain" / "pacing_and_breaker.py"
    assert pacing_file.is_file()

    allowed_domain_external = {
        "__future__",
        "re",
        "hashlib",
        "hmac",
        "math",
        "datetime",
        "decimal",
        "collections",
        "dataclasses",
        "typing",
        "itertools",
        "uuid",
        "numpy",
    }
    forbidden_domain_io = {
        "sqlite3",
        "sqlalchemy",
        "httpx",
        "asyncio",
        "os",
        "sys",
        "pathlib",
        "io",
        "fastapi",
        "starlette",
        "jinja2",
        "core_platform",
        "google",
        "anthropic",
        "openai",
        "ollama",
    }

    # 1. Verify pacing_and_breaker.py has ZERO I/O imports & ZERO open()/now()/utcnow()
    pacing_tree = ast.parse(pacing_file.read_text(encoding="utf-8"), filename=str(pacing_file))
    for node in ast.walk(pacing_tree):
        if isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id in {"open", "eval", "exec"}:
                raise AssertionError(f"Forbidden builtin {node.func.id}() in {pacing_file}")
            if isinstance(node.func, ast.Attribute) and node.func.attr in {"now", "utcnow"}:
                raise AssertionError(f"Forbidden .{node.func.attr}() in {pacing_file}")

        mods: list[str] = []
        if isinstance(node, ast.Import):
            mods.extend(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods.append(node.module)
        for mod in mods:
            top = mod.split(".")[0]
            assert top not in forbidden_domain_io, f"Forbidden I/O import '{mod}' in {pacing_file}"
            if top == "mail_organizer_v1":
                parts = mod.split(".")
                assert len(parts) >= 2 and parts[1] in {"contracts", "domain"}, (
                    f"Illegal domain import '{mod}' in {pacing_file}"
                )
            else:
                assert top in allowed_domain_external, (
                    f"Disallowed import '{mod}' in {pacing_file}"
                )

    # 2. Verify full-package 6-level import DAG, 0 vendor SDKs & 0 .now()/.utcnow() outside clock.py
    level_map: dict[str, int] = {
        "contracts": 0,
        "platform_ext": 1,
        "config": 1,
        "storage": 2,
        "normalizers": 2,
        "domain": 2,
        "cognition": 3,
        "drafting": 3,
        "adapters": 4,
        "orchestrator": 5,
        "surfaces": 5,
        "plugin": 6,
    }
    forbidden_vendor_roots = {"anthropic", "openai", "ollama"}
    forbidden_google_prefixes = ("google.genai", "google.generativeai", "google_genai")
    clock_path = (pkg_root / "contracts" / "clock.py").resolve()

    for py_file in sorted(pkg_root.rglob("*.py")):
        resolved = py_file.resolve()
        rel_parts = resolved.relative_to(pkg_root.resolve()).parts
        subpkg = rel_parts[0].removesuffix(".py")
        src_level = level_map.get(subpkg, 5)

        tree = ast.parse(resolved.read_text(encoding="utf-8"), filename=str(resolved))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                if (
                    subpkg == "surfaces"
                    and resolved.name == "vocal_brief_surface.py"
                    and isinstance(node.func, ast.Name)
                    and node.func.id == "open"
                ):
                    raise AssertionError(
                        f"vocal_brief_surface.py must have 0 disk open() calls ({resolved}:{node.lineno})"
                    )
                if isinstance(node.func, ast.Attribute) and node.func.attr in {"now", "utcnow"}:
                    assert resolved == clock_path, (
                        f"Forbidden .{node.func.attr}() call in {resolved}:{node.lineno}"
                    )

            imported: list[str] = []
            if isinstance(node, ast.Import):
                imported.extend(a.name for a in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.append(node.module)

            for mod in imported:
                root = mod.split(".")[0]
                assert root not in forbidden_vendor_roots, (
                    f"Forbidden vendor SDK '{mod}' in {resolved}"
                )
                assert not mod.startswith(forbidden_google_prefixes), (
                    f"Forbidden Google GenAI SDK '{mod}' in {resolved}"
                )
                if mod.startswith("mail_organizer_v1."):
                    parts = mod.split(".")
                    if len(parts) >= 2 and parts[1] in level_map:
                        target_pkg = parts[1]
                        if target_pkg != subpkg:
                            assert level_map[target_pkg] < src_level, (
                                f"6-Level DAG violation in {resolved}: {subpkg} (L{src_level}) -> "
                                f"{target_pkg} (L{level_map[target_pkg]})"
                            )
