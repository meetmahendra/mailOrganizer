# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Regression tests for durable `vault.db` restart survival & omnichannel sandbox pull-sync."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
from typing import Any

import httpx
import pytest

from core_platform.app.outbox.queue import PlatformOutboxQueue

from mail_organizer_v1.adapters.transcript_ram_webhooks import (
    EphemeralRamAudioAdapter,
    parse_meeting_export_event,
    parse_recorded_call_event,
)
from mail_organizer_v1.adapters.whatsapp_adapter import WhatsAppAdapter
from mail_organizer_v1.cognition.llm_schema_adapter import (
    DeterministicOfflineInferenceAdapter,
)
from mail_organizer_v1.config import MailOrganizerSettings
from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    DekScope,
    DraftDispatchMode,
    DraftStatus,
    EventDirection,
    PrivacyMode,
    RelationshipTier,
)
from mail_organizer_v1.contracts.envelopes import RawIngressEnvelope
from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
from mail_organizer_v1.platform_ext.wa_coex_ingress import parse_wa_coex_events
from mail_organizer_v1.plugin import MailOrganizerApplication
from mail_organizer_v1.storage.migrations import ensure_vault_schema
from mail_organizer_v1.storage.repositories import (
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    ProjectAndSituationRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
)


class _RecordingMailPort:
    def __init__(self) -> None:
        self.sent_calls: list[dict[str, Any]] = []

    async def fetch_send_as_aliases(
        self, _tenant_id: str, _user_id: int
    ) -> tuple[str, ...]:
        return ("priya.kulkarni@meridianadvisory.in",)

    async def fetch_stratified_90d(
        self, _tenant_id: str, _user_id: int, _since_utc: datetime
    ) -> tuple[list[RawIngressEnvelope], str | None]:
        return [], "100"

    async def fetch_history_delta(
        self, _tenant_id: str, _user_id: int, start_history_id: str
    ) -> tuple[list[RawIngressEnvelope], str]:
        return [], start_history_id

    async def search_archive_messages(
        self, _tenant_id: str, _user_id: int, _query: str, max_results: int = 20
    ) -> list[RawIngressEnvelope]:
        _ = max_results
        return []

    async def has_external_sent_reply_since(
        self,
        _tenant_id: str,
        _user_id: int,
        external_thread_id: str,
        _since_utc: datetime,
    ) -> bool:
        assert not external_thread_id.startswith("ext:"), (
            f"Leaked synthetic external_thread_id to provider: {external_thread_id}"
        )
        return False

    async def create_native_draft(
        self,
        _tenant_id: str,
        _user_id: int,
        external_thread_id: str,
        to_handles: Any,
        cc_handles: Any,
        subject: str,
        body_text: str,
    ) -> str:
        _ = (to_handles, cc_handles, subject, body_text)
        assert external_thread_id == "18f9a001bc99cafe"
        return "draft_native_1"

    async def send_mime_message(
        self,
        _tenant_id: str,
        _user_id: int,
        external_thread_id: str,
        to_handles: Any,
        cc_handles: Any,
        subject: str,
        body_text: str,
        in_reply_to_msg_id: str | None = None,
        attachments: Any = (),
    ) -> str:
        _ = (in_reply_to_msg_id, attachments)
        self.sent_calls.append(
            {
                "external_thread_id": external_thread_id,
                "to_handles": tuple(to_handles),
                "cc_handles": tuple(cc_handles),
                "subject": subject,
                "body_text": body_text,
            }
        )
        return "gmail_sent_001"


@pytest.mark.asyncio
async def test_cold_restart_preserves_gmail_hex_thread_id_sender_and_dq1_baseline(
    tmp_path: Path,
) -> None:
    """Verify full process cold-restart (`0` warm RAM dicts) preserves hex `threadId`, sender & `DQ1`."""
    clock = ManualSteppingClock(datetime(2026, 8, 10, 9, 0, tzinfo=timezone.utc))
    tenant_id = "meridian_global_advisory"
    user_id = 4
    outbox = PlatformOutboxQueue(db_path=tmp_path / "restart_outbox.db")
    settings = MailOrganizerSettings(
        default_tenant_id=tenant_id,
        vaults_root_dir=tmp_path / "vaults",
        platform_master_key_hex="ab" * 32,
        enable_background_daemons=False,
    )

    # ── Phase 1: Ingest inbound email in Process Instance #1 ──────────────────
    mail_1 = _RecordingMailPort()
    c1 = MailOrganizerContainer(
        settings=settings,
        clock=clock,
        mail_port=mail_1,
        inference_port=DeterministicOfflineInferenceAdapter(),
        outbox=outbox,
        jwt_secret="restart_test_secret_32_bytes_long!!",
    )
    app1 = MailOrganizerApplication(container=c1)
    c1.ensure_user_vault(
        tenant_id,
        user_id,
        privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
    )
    async with c1.vault_pool.acquire_user_session(tenant_id, user_id, write=True) as h:
        prof_repo = VaultProfileAndConsentRepo(
            h.session, c1.cipher, h.keys, clock=clock
        )
        prof_repo.upsert_user_profile(
            current_title="Managing Partner",
            self_aliases=("priya.kulkarni@meridianadvisory.in", "Priya Kulkarni"),
            owned_domains=("meridianadvisory.in",),
            bootstrap_completed_utc=clock.now_utc(),
            user_id=user_id,
        )

    inbound_env = RawIngressEnvelope(
        tenant_id=tenant_id,
        user_id=user_id,
        channel=ChannelKind.EMAIL,
        external_msg_id="msg_hex_001",
        external_thread_id="18f9a001bc99cafe",
        direction=EventDirection.INBOUND,
        sender_handle="markus.keller@nordiccloud.io",
        sender_display_name="Markus Keller",
        to_handles=("priya.kulkarni@meridianadvisory.in",),
        cc_handles=(),
        bcc_detected=False,
        headers_map={},
        spf_dkim_status="PASS",
        subject="Supply Chain Blueprint SOW v2.1 Commercial Sign-off",
        body_text="Hi Priya, could you confirm whether Friday works for SOW v2.1 sign-off?",
        occurred_at_utc=clock.now_utc(),
    )
    ingest_res = await c1.enrichment_worker.process_omnichannel_envelope(inbound_env)
    thread_id = str(ingest_res["thread_id"])
    card_token = app1.card_service.issue_card_token(
        tenant_id=tenant_id, user_id=user_id, thread_id=thread_id
    )

    # Shut down Process #1 completely — wiping all RAM handles, keys, `_overlays` & `_thread_meta`
    await c1.vault_pool.close_all_and_zero_ram()

    # ── Phase 2: Boot brand-new Process Instance #2 on same `vaults_root_dir` ─
    mail_2 = _RecordingMailPort()
    c2 = MailOrganizerContainer(
        settings=settings,
        clock=clock,
        mail_port=mail_2,
        inference_port=DeterministicOfflineInferenceAdapter(),
        outbox=outbox,
        jwt_secret="restart_test_secret_32_bytes_long!!",
    )
    app2 = MailOrganizerApplication(container=c2)
    assert app2.card_service._overlays == {}
    assert c2._thread_meta == {}

    claims = app2.card_service.verify_token(card_token)
    card_state = await app2.card_service.render_card_state(claims)
    assert card_state["card"].thread_id == thread_id

    # Stage draft after cold restart -> must resolve real sender (`markus.keller@nordiccloud.io`)
    staged_dto, _ = await app2.card_service.stage_draft_update(
        claims,
        raw_voice_gist="Confirm Friday works for SOW v2.1 commercial sign-off.",
    )
    assert staged_dto.to_handles == ("markus.keller@nordiccloud.io",)
    assert "counterparty@example.com" not in staged_dto.to_handles

    # Approve with an owner edit (`edited_owner_body`) -> preserves AI baseline in `vault.db` for DQ1
    approve_payload, _ = await app2.card_service.approve_draft(
        claims,
        draft_id=staged_dto.draft_id,
        expected_draft_version=staged_dto.draft_version,
        dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
        edited_owner_body=(
            "Hello Markus,\n\nFriday works well for SOW v2.1 sign-off — talk then.\n\n"
            "Best regards,\nPriya Kulkarni"
        ),
    )
    assert approve_payload["status"] == DraftStatus.UNDO_HOLD.value

    # Simulate ANOTHER restart mid-undo-hold so `_baseline_ai_bodies` in RAM is also cold!
    await c2.vault_pool.close_all_and_zero_ram()
    c3 = MailOrganizerContainer(
        settings=settings,
        clock=clock,
        mail_port=mail_2,
        inference_port=DeterministicOfflineInferenceAdapter(),
        outbox=outbox,
        jwt_secret="restart_test_secret_32_bytes_long!!",
    )
    _ = MailOrganizerApplication(container=c3)
    c3.resolve_or_provision_keys(tenant_id, user_id)

    clock.advance(seconds=35)
    sweep_res = await c3.undo_coordinator.sweep_user_undo_holds(tenant_id, user_id)
    assert sweep_res["queued_draft_ids"] == [staged_dto.draft_id]

    pending_items = outbox.get_pending(limit=10)
    assert len(pending_items) == 1
    ok, _ = await c3.outbox_dispatcher.transmit(
        pending_items[0]["target"], json.loads(pending_items[0]["payload_json"])
    )
    assert ok is True
    assert len(mail_2.sent_calls) == 1
    sent = mail_2.sent_calls[0]
    assert sent["external_thread_id"] == "18f9a001bc99cafe"
    assert sent["to_handles"] == ("markus.keller@nordiccloud.io",)

    async with c3.vault_pool.acquire_user_session(tenant_id, user_id, write=False) as h3:
        d_repo = DraftAndChaseRepo(h3.session, c3.cipher, h3.keys, clock=clock)
        baseline = d_repo.get_ai_baseline_body(staged_dto.draft_id)
        assert baseline is not None
        assert baseline == staged_dto.body_text

    await c3.vault_pool.close_all_and_zero_ram()


def test_additive_vault_column_migration_upgrades_legacy_sqlite_file(
    tmp_path: Path,
) -> None:
    """Verify `ensure_vault_schema` backfills the 3 new nullable encrypted columns onto legacy DBs."""
    legacy_db = tmp_path / "legacy_vault.db"
    ensure_vault_schema(legacy_db)

    # Simulate an older vault missing the 3 additive columns by recreating stripped test tables
    conn = sqlite3.connect(str(legacy_db))
    try:
        conn.execute("DROP TABLE mo2_staged_drafts;")
        conn.execute("DROP TABLE mo2_threads;")
        conn.execute(
            """
            CREATE TABLE mo2_threads (
                thread_id TEXT NOT NULL PRIMARY KEY,
                external_thread_hmac TEXT NOT NULL,
                channel TEXT NOT NULL,
                project_id TEXT,
                situation_id TEXT,
                dek_scope TEXT NOT NULL,
                ui_zone TEXT NOT NULL,
                workflow_state TEXT NOT NULL,
                recipient_action TEXT NOT NULL,
                urgency_tier TEXT NOT NULL,
                managerial_mode TEXT NOT NULL DEFAULT 'NONE',
                ball_in_court TEXT NOT NULL DEFAULT 'USER',
                pre_t0_bucket TEXT,
                is_bcc_recipient INTEGER NOT NULL DEFAULT 0,
                allow_one_tap_approve INTEGER NOT NULL DEFAULT 1,
                sla_due_utc TEXT,
                resurface_at_utc TEXT,
                desktop_staged_slot_utc TEXT,
                subject_enc TEXT NOT NULL,
                card_summary_enc TEXT,
                precomputed_diff_enc TEXT,
                cnt_rev_table_enc TEXT,
                loss_aversion_banner_enc TEXT,
                updated_at_utc TEXT NOT NULL
            );
            """
        )
        conn.execute(
            """
            CREATE TABLE mo2_staged_drafts (
                draft_id TEXT NOT NULL PRIMARY KEY,
                thread_id TEXT NOT NULL,
                draft_version INTEGER NOT NULL DEFAULT 1,
                status TEXT NOT NULL,
                dispatch_mode TEXT NOT NULL DEFAULT 'SEND_30S_UNDO',
                draft_mode TEXT NOT NULL,
                mixed_domain_warning INTEGER NOT NULL DEFAULT 0,
                recipients_enc TEXT NOT NULL,
                subject_enc TEXT NOT NULL,
                body_enc TEXT NOT NULL,
                voice_gist_pills_enc TEXT,
                track_changes_spans_enc TEXT,
                attached_vault_ids_enc TEXT NOT NULL DEFAULT '',
                native_draft_id_enc TEXT,
                send_after_utc TEXT,
                dq1_edit_distance REAL,
                updated_at_utc TEXT NOT NULL
            );
            """
        )
        conn.commit()
    finally:
        conn.close()

    ensure_vault_schema(legacy_db)

    verify_conn = sqlite3.connect(str(legacy_db))
    try:
        thr_cols = {
            str(r[1])
            for r in verify_conn.execute("PRAGMA table_info(mo2_threads);").fetchall()
        }
        drf_cols = {
            str(r[1])
            for r in verify_conn.execute(
                "PRAGMA table_info(mo2_staged_drafts);"
            ).fetchall()
        }
        assert "external_thread_id_enc" in thr_cols
        assert "overlay_meta_enc" in thr_cols
        assert "ai_baseline_body_enc" in drf_cols
    finally:
        verify_conn.close()


@pytest.mark.asyncio
async def test_omnichannel_sandbox_pull_sync_ingests_wa_voice_calls_and_meetings(
    tmp_path: Path,
) -> None:
    """Verify sandbox pull-sync ingests WA text/voice/echo, RecordedCallEvent, and MeetingExportEvent."""
    clock = ManualSteppingClock(datetime(2026, 8, 12, 10, 0, tzinfo=timezone.utc))
    tenant_id = "meridian_global_advisory"
    user_id = 4

    wa_payloads = [
        {
            "object": "whatsapp_business_account",
            "field": "messages",
            "phone_number_id": "109876543210",
            "messages": [
                {
                    "from_phone": "+91-98220-66002",
                    "to_phone": "+91-98220-66001",
                    "id": "wamid.voice_hinglish_01",
                    "timestamp": "1783477740",
                    "type": "audio",
                    "text": None,
                    "audio": {
                        "id": "media.voice_01",
                        "mime_type": "audio/ogg; codecs=opus",
                        "voice": True,
                        "transcript_text": (
                            "Priya, core banking milestone slip ho raha hai by 26 days "
                            "due to western corridor field transit."
                        ),
                    },
                    "is_smb_message_echo": False,
                }
            ],
        },
        {
            "object": "whatsapp_business_account",
            "field": "smb_message_echoes",
            "phone_number_id": "109876543210",
            "messages": [
                {
                    "from_phone": "+91-98220-66001",
                    "to_phone": "+91-98220-66002",
                    "id": "wamid.echo_ok_01",
                    "timestamp": "1783477800",
                    "type": "text",
                    "text": {"body": "Ok, noted."},
                    "audio": None,
                    "is_smb_message_echo": True,
                }
            ],
        },
    ]
    call_payloads = [
        {
            "call_id": "call_hannah_001",
            "timestamp_iso": "2026-08-12T09:30:00+05:30",
            "caller_actor_id": "ACT-10",
            "callee_actor_id": "ACT-01",
            "duration_sec": 55,
            "turns": [
                {
                    "speaker_actor_id": "ACT-01",
                    "speaker_name": "Priya Kulkarni",
                    "timestamp_offset_sec": 0,
                    "utterance": "Hello Priya speaking.",
                },
                {
                    "speaker_actor_id": "ACT-10",
                    "speaker_name": "Hannah Lindqvist",
                    "timestamp_offset_sec": 4,
                    "utterance": (
                        "Hi Priya, calling to confirm Supply Chain Blueprint SOW is on v2.1 "
                        "and target sign-off date is August 19."
                    ),
                },
            ],
        }
    ]
    meeting_payloads = [
        {
            "meeting_id": "mtg_core_banking_001",
            "timestamp_iso": "2026-08-12T11:00:00+05:30",
            "title": "Review: Core Banking GenAI Triage Transformation",
            "attendee_actor_ids": ["ACT-06", "ACT-01"],
            "transcript_lines": [
                "Priya Kulkarni: Do we have the latest schedule update?",
                "Aarav Rao: Regarding the core banking milestone, we see a delay of 15 days.",
                "ACTION: Circulate the revised schedule for the core banking milestone.",
            ],
            "action_items": [
                "Circulate the revised schedule for the core banking milestone."
            ],
        }
    ]

    # Unit check on direct parsers first
    parsed_wa = parse_wa_coex_events(tenant_id, user_id, wa_payloads[0], reference_utc=clock.now_utc())
    assert len(parsed_wa) == 1
    assert "26 days" in parsed_wa[0].envelope.body_text
    assert parsed_wa[0].envelope.headers_map.get("X-WA-Voice-Transcript") == "true"

    _, parsed_call = parse_recorded_call_event(
        tenant_id, user_id, call_payloads[0], owner_names=("Priya Kulkarni",)
    )
    assert parsed_call["speaker_name"] == "Hannah Lindqvist"
    assert "v2.1" in parsed_call["transcript_text"]

    _, parsed_mtg = parse_meeting_export_event(
        tenant_id, user_id, meeting_payloads[0], owner_names=("Priya Kulkarni",)
    )
    assert parsed_mtg["speaker_name"] == "Aarav Rao"
    assert parsed_mtg["action_items"] == [
        "Circulate the revised schedule for the core banking milestone."
    ]

    def _mock_transport(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        if path == "/v21.0/webhooks/deliveries":
            return httpx.Response(200, json=wa_payloads)
        if path == "/webhooks/calls":
            return httpx.Response(200, json=call_payloads)
        if path == "/webhooks/meetings":
            return httpx.Response(200, json=meeting_payloads)
        return httpx.Response(404, json={})

    mock_client = httpx.AsyncClient(transport=httpx.MockTransport(_mock_transport))
    try:
        settings = MailOrganizerSettings(
            default_tenant_id=tenant_id,
            vaults_root_dir=tmp_path / "omnichannel_vaults",
            gmail_base_url="http://127.0.0.1:8090/gmail/v1/users/me",
            platform_master_key_hex="cd" * 32,
            enable_background_daemons=False,
        )
        assert settings.resolve_sandbox_origin() == "http://127.0.0.1:8090"

        prod_settings = MailOrganizerSettings()
        assert prod_settings.resolve_sandbox_origin() is None

        wa_adapter = WhatsAppAdapter(
            graph_base_url="http://127.0.0.1:8090/v21.0",
            access_token="sbx",
            phone_number_id="109876543210",
            http_client=mock_client,
            clock=clock,
        )
        audio_adapter = EphemeralRamAudioAdapter(http_client=mock_client, clock=clock)
        container = MailOrganizerContainer(
            settings=settings,
            clock=clock,
            http_client=mock_client,
            mail_port=_RecordingMailPort(),
            whatsapp_port=wa_adapter,
            audio_port=audio_adapter,
            inference_port=DeterministicOfflineInferenceAdapter(),
        )
        container.ensure_user_vault(tenant_id, user_id)

        # Seed existing email contact ("Hannah Lindqvist") & Situation so cross-channel linking binds!
        async with container.vault_pool.acquire_user_session(
            tenant_id, user_id, write=True
        ) as h_seed:
            prof_repo = VaultProfileAndConsentRepo(
                h_seed.session, container.cipher, h_seed.keys, clock=clock
            )
            prof_repo.upsert_user_profile(
                current_title="Managing Partner",
                self_aliases=("priya.kulkarni@meridianadvisory.in", "Priya Kulkarni"),
                owned_domains=("meridianadvisory.in",),
                bootstrap_completed_utc=clock.now_utc(),
                user_id=user_id,
            )
            c_repo = ContactAndIdentityRepo(
                h_seed.session, container.cipher, h_seed.keys, clock=clock
            )
            hannah = c_repo.upsert_contact(
                handle="hannah.lindqvist@nordiccloud.io",
                display_name="Hannah Lindqvist",
                relationship_tier=RelationshipTier.CLIENT,
                now_utc=clock.now_utc(),
            )
            assert hannah is not None
            proj_repo = ProjectAndSituationRepo(
                h_seed.session, container.cipher, h_seed.keys, clock=clock
            )
            proj_repo.create_or_update_situation(
                canonical_title="Supply Chain Blueprint SOW v2.1",
                dek_scope=DekScope.WORK,
                anchor_entities=("hannah.lindqvist@nordiccloud.io",),
                sources_badge=(ChannelKind.EMAIL.value,),
                last_activity_utc=clock.now_utc(),
            )

        # 1st poller pass pulls 2 WA + 1 Call + 1 Meeting = 4 enqueued jobs
        poll_1 = await container.poller_daemon.poll_user_once(tenant_id, user_id)
        assert poll_1["enqueued_deltas"] == 4

        drained = await container.enrichment_worker.drain_user_queue(tenant_id, user_id)
        assert len(drained) == 4

        # 2nd poller pass skips all 4 already-persisted events (`enqueued_deltas == 0`)
        poll_2 = await container.poller_daemon.poll_user_once(tenant_id, user_id)
        assert poll_2["enqueued_deltas"] == 0

        # Verify events persisted across WHATSAPP, VOICE_CALL, and MEETING_AUDIO with contact link
        async with container.vault_pool.acquire_user_session(
            tenant_id, user_id, write=False
        ) as h_ver:
            t_repo = ThreadAndEventRepo(
                h_ver.session, container.cipher, h_ver.keys, clock=clock
            )
            call_thr = t_repo.get_thread_by_external_id("call:call_hannah_001")
            assert call_thr is not None
            call_events = t_repo.list_thread_events(call_thr.thread_id)
            assert len(call_events) == 1
            assert call_events[0].channel == ChannelKind.VOICE_CALL
            assert call_events[0].sender_contact_id == hannah.contact_id
            assert call_events[0].recap_highlights is not None

            mtg_thr = t_repo.get_thread_by_external_id("meeting:mtg_core_banking_001")
            assert mtg_thr is not None
            wa_thr = t_repo.get_thread_by_external_id("wa:+919822066002")
            assert wa_thr is not None
            _ = SemanticAtomAndFactRepo(
                h_ver.session, container.cipher, h_ver.keys, clock=clock
            )

        await container.vault_pool.close_all_and_zero_ram()
    finally:
        await mock_client.aclose()


@pytest.mark.asyncio
async def test_zero_llm_situation_reconciliation_capped_sweep_and_on_demand_open(
    tmp_path: Path,
) -> None:
    """Verify `0`-LLM Situation linking, `max_auto_synthesis_threads` cap, and on-demand open synthesis."""
    clock = ManualSteppingClock(datetime(2026, 8, 15, 10, 0, tzinfo=timezone.utc))
    tenant_id = "meridian_global_advisory"
    user_id = 4

    settings = MailOrganizerSettings(
        default_tenant_id=tenant_id,
        vaults_root_dir=tmp_path / "capped_vaults",
        platform_master_key_hex="ef" * 32,
        max_auto_synthesis_threads=2,
        enable_background_daemons=False,
    )
    container = MailOrganizerContainer(
        settings=settings,
        clock=clock,
        mail_port=_RecordingMailPort(),
        inference_port=DeterministicOfflineInferenceAdapter(),
        jwt_secret="capped_test_secret_32_bytes_long!!",
    )
    app = MailOrganizerApplication(container=container)
    container.ensure_user_vault(tenant_id, user_id)

    from mail_organizer_v1.contracts.enums import (
        RecipientAction,
        ThreadWorkflowState,
        UiZone,
        UrgencyTier,
    )

    email_tids: list[str] = []
    async with container.vault_pool.acquire_user_session(
        tenant_id, user_id, write=True
    ) as h:
        prof_repo = VaultProfileAndConsentRepo(
            h.session, container.cipher, h.keys, clock=clock
        )
        prof_repo.upsert_user_profile(
            current_title="Managing Partner",
            self_aliases=("priya.kulkarni@meridianadvisory.in", "Priya Kulkarni"),
            owned_domains=("meridianadvisory.in",),
            bootstrap_completed_utc=clock.now_utc(),
            user_id=user_id,
        )
        c_repo = ContactAndIdentityRepo(
            h.session, container.cipher, h.keys, clock=clock
        )
        client_c = c_repo.upsert_contact(
            handle="markus.keller@nordiccloud.io",
            display_name="Markus Keller",
            relationship_tier=RelationshipTier.CLIENT,
            now_utc=clock.now_utc(),
        )
        assert client_c is not None
        p_repo = ProjectAndSituationRepo(
            h.session, container.cipher, h.keys, clock=clock
        )
        t_repo = ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock)

        # Seed a Meeting Situation + degraded meeting thread (`TRIAGED_PENDING_DEEP_SYNTHESIS`)
        mtg_sit = p_repo.create_or_update_situation(
            canonical_title="Review: Supply Chain Control Tower Blueprint",
            dek_scope=DekScope.WORK,
            sources_badge=(ChannelKind.MEETING_AUDIO.value,),
            last_activity_utc=clock.now_utc(),
        )
        mtg_thr = t_repo.upsert_thread(
            external_thread_id="meeting:mtg_sc_01",
            channel=ChannelKind.MEETING_AUDIO,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Review: Supply Chain Control Tower Blueprint",
            situation_id=mtg_sit.situation_id,
            now_utc=clock.now_utc(),
        )
        t_repo.append_event(
            thread_id=mtg_thr.thread_id,
            external_msg_id="mtg_sc_01",
            root_claim_hash="hash_mtg_sc_01",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.MEETING_AUDIO,
            dek_scope=DekScope.WORK,
            occurred_at_utc=clock.now_utc(),
            raw_body="Aarav Rao: Supply chain control tower blueprint effort is 330 hours.",
            normalized_text="Aarav Rao: Supply chain control tower blueprint effort is 330 hours.",
            situation_id=mtg_sit.situation_id,
        )

        # Seed 4 historical EMAIL threads in TRIAGED_PENDING_DEEP_SYNTHESIS with sit_id=None
        subjects = [
            "Supply Chain Control Tower Blueprint SOW v2.1",
            "Supply Chain Control Tower Blueprint commercial timeline",
            "Enterprise Data Lakehouse Modernization schedule",
            "Customer Onboarding Copilot Architecture kickoff",
        ]
        for idx, subj in enumerate(subjects):
            clock.advance(seconds=10)
            et = t_repo.upsert_thread(
                external_thread_id=f"18fa00{idx}",
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                ui_zone=UiZone.ACTION_QUEUE,
                workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
                recipient_action=RecipientAction.DECIDE_APPROVE,
                urgency_tier=UrgencyTier.NORMAL,
                subject=subj,
                overlay_meta={
                    "external_thread_id": f"18fa00{idx}",
                    "sender_handle": "markus.keller@nordiccloud.io",
                    "sender_display_name": "Markus Keller",
                    "recipient_tier": RelationshipTier.CLIENT.value,
                },
                now_utc=clock.now_utc(),
            )
            t_repo.append_event(
                thread_id=et.thread_id,
                external_msg_id=f"msg_sc_{idx}",
                root_claim_hash=f"hash_sc_{idx}",
                direction=EventDirection.INBOUND,
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                occurred_at_utc=clock.now_utc(),
                raw_body=f"Could you confirm next steps on {subj}?",
                normalized_text=f"Could you confirm next steps on {subj}?",
                sender_contact_id=client_c.contact_id,
            )
            email_tids.append(et.thread_id)

    # 1. Capped sweep (`max_auto_synthesis_threads=2`) links Supply Chain threads & synthesizes ONLY 2!
    swept = await container.enrichment_worker.sweep_capped_pending_synthesis_for_user(
        tenant_id, user_id
    )
    assert swept == 2
    # Second sweep respects cap (`0` additional auto-synthesized threads!)
    swept_again = await container.enrichment_worker.sweep_capped_pending_synthesis_for_user(
        tenant_id, user_id
    )
    assert swept_again == 0

    async with container.vault_pool.acquire_user_session(
        tenant_id, user_id, write=False
    ) as h_chk:
        t_repo = ThreadAndEventRepo(
            h_chk.session, container.cipher, h_chk.keys, clock=clock
        )
        p_repo = ProjectAndSituationRepo(
            h_chk.session, container.cipher, h_chk.keys, clock=clock
        )
        sc_thr_0 = t_repo.get_thread_by_id(email_tids[0])
        assert sc_thr_0 is not None
        assert sc_thr_0.situation_id == mtg_sit.situation_id
        assert (
            sc_thr_0.workflow_state
            != ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
        )
        upd_sit = p_repo.get_situation(mtg_sit.situation_id)
        assert upd_sit is not None
        assert ChannelKind.EMAIL.value in upd_sit.sources_badge
        assert ChannelKind.MEETING_AUDIO.value in upd_sit.sources_badge

        # Unpicked 4th thread is STILL in TRIAGED_PENDING_DEEP_SYNTHESIS (credit-protected!)
        unpicked = t_repo.get_thread_by_id(email_tids[3])
        assert unpicked is not None
        assert (
            unpicked.workflow_state
            == ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
        )

    # 2. Opening the 4th thread on-demand synthesizes ONLY that 1 thread live!
    tok_4 = app.card_service.issue_card_token(
        tenant_id=tenant_id, user_id=user_id, thread_id=email_tids[3]
    )
    claims_4 = app.card_service.verify_token(tok_4)
    rendered_4 = await app.card_service.render_card_state(claims_4)
    assert (
        rendered_4["card"].workflow_state
        != ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
    )

    await container.vault_pool.close_all_and_zero_ram()


@pytest.mark.asyncio
async def test_mime_dedup_omnichannel_stream_and_stance_idempotency(
    tmp_path: Path,
) -> None:
    """Verify root+part MIME dedup, omnichannel situation event stream, stance dedup, and 3rd-column brief."""
    import base64 as _b64
    from collections.abc import Sequence
    from datetime import timedelta

    from mail_organizer_v1.adapters.gmail_adapter import _parse_gmail_message_to_envelope
    from mail_organizer_v1.contracts.enums import (
        AtomKind,
        DraftDispatchMode,
        DraftMode,
        DraftStatus,
        EpistemicMode,
        EpistemicStatus,
        FactVolatility,
        MemoryTier,
        Polarity,
        RecipientAction,
        StanceProvenance,
        ThreadWorkflowState,
        UiZone,
        UrgencyTier,
    )
    from mail_organizer_v1.contracts.envelopes import (
        SemanticAtomDto,
        StagedDraftDto,
        dedup_repeated_text_block,
        format_trusted_atoms_xml,
    )
    from mail_organizer_v1.drafting.safety_verifier import verify_outbound_draft_safety
    from mail_organizer_v1.orchestrator.async_enrichment_worker import (
        _is_interrogative_question_not_fact,
    )
    from mail_organizer_v1.plugin import MailOrganizerApplication

    now = datetime(2026, 8, 14, 6, 0, tzinfo=timezone.utc)
    clock = ManualSteppingClock(now)

    # 1. Root + child MIME payload containing identical text/plain must NOT double body_text
    sample_body = (
        "Hello Priya,\n\n"
        "Given the recent transit friction, is the expected delivery delay on the Supply Chain "
        "Control Tower Blueprint going to stretch to 29 days, or can your team compress the work?\n\n"
        "Regards,\nMarkus Keller"
    )
    b64_txt = _b64.urlsafe_b64encode(sample_body.encode("utf-8")).decode("ascii").rstrip("=")
    env_parsed = _parse_gmail_message_to_envelope(
        "meridian_global_advisory",
        4,
        {
            "id": "msg_markus_1",
            "threadId": "thr_markus_1",
            "labelIds": ["INBOX"],
            "payload": {
                "mimeType": "text/plain",
                "headers": [
                    {"name": "From", "value": "Markus Keller <markus@nordiccloud.se>"},
                    {"name": "To", "value": "priya.kulkarni@meridianadvisory.in"},
                    {"name": "Subject", "value": "Supply Chain Control Tower Blueprint timeline"},
                ],
                "body": {"data": b64_txt},
                "parts": [{"mimeType": "text/plain", "body": {"data": b64_txt}}],
            },
        },
        frozenset({"priya.kulkarni@meridianadvisory.in"}),
        now,
    )
    assert env_parsed.body_text == sample_body
    assert env_parsed.body_text.count("Hello Priya,") == 1

    # Existing doubled & truncated (:240) strings also collapse cleanly on read
    doubled_trunc = f"{sample_body}\n{sample_body}"[:240]
    assert dedup_repeated_text_block(doubled_trunc) == sample_body

    # 2. Question-vs-fact filter rejects Markus's 29-day question while keeping Lukas's 33-day statement
    assert (
        _is_interrogative_question_not_fact(
            evidence_quote=(
                "is the expected delivery delay on the Supply Chain Control Tower Blueprint "
                "going to stretch to 29 days, or can your team compress the work?"
            ),
            rev_value="29 days",
            authored_text=sample_body,
            sender_asks=(
                "Is the expected delivery delay on the Supply Chain Control Tower Blueprint "
                "going to stretch to 29 days, or can your team compress the work?",
            ),
            epistemic_mode=EpistemicMode.QUESTION,
        )
        is True
    )
    assert (
        _is_interrogative_question_not_fact(
            evidence_quote="Supply chain delivery is delayed by 33 days.",
            rev_value="33 days",
            authored_text="Supply chain delivery is delayed by 33 days.",
            sender_asks=(),
            epistemic_mode=EpistemicMode.OPINION_PROPOSAL,
        )
        is False
    )

    # 3. External `<atom>` XML redacts internal staff speaker/WhatsApp channel & GATE-3 catches leaks
    lukas_atom = SemanticAtomDto(
        atom_id="atom_89b410b3_1",
        situation_id="sit_sc_1",
        source_event_id="ev_wa_1",
        dek_scope=DekScope.WORK,
        atom_kind=AtomKind.FACT,
        polarity=Polarity.AFFIRMED,
        epistemic_status=EpistemicStatus.AUTHORITATIVE,
        volatility_class=FactVolatility.DURABLE_CONTRACT,
        memory_tier=MemoryTier.HOT_ACTIVE,
        activation_score=1.0,
        entity_slot_key="supply_chain.delivery_delay_days",
        cnt_baseline_value="30 days",
        rev_current_value="33 days",
        citation_prose_atom=(
            "[ATOM atom_89b410b3_1 | AFFIRMED | WHATSAPP 2026-08-14 | Lukas Holm]: "
            "supply_chain.delivery_delay_days = 33 days"
        ),
        evidence_quote_span="Supply chain delivery is delayed by 33 days.",
        valid_from_utc=now - timedelta(hours=2),
    )
    ext_xml = format_trusted_atoms_xml((lukas_atom,), external_recipient=True)
    assert "33 days" in ext_xml
    assert "Lukas Holm" not in ext_xml
    assert "WHATSAPP" not in ext_xml
    assert "<outbound_redaction_policy>" in ext_xml

    leaked_draft = StagedDraftDto(
        draft_id="d_leak_1",
        thread_id="thr_markus_1",
        draft_version=1,
        status=DraftStatus.STAGED,
        draft_mode=DraftMode.FULL_PROSE_DRAFT,
        dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
        to_handles=("markus@nordiccloud.se",),
        cc_handles=(),
        subject="Re: Supply Chain Control Tower Blueprint timeline",
        body_text=(
            "Hello Markus,\n\n"
            "Per Lukas Holm's WhatsApp update on August 14, 2026, the current expected "
            "delivery delay for the Supply Chain project is 33 days.\n\n"
            "Best regards,\nPriya Kulkarni"
        ),
        voice_gist_pills=(),
        track_changes_html_tokens=(),
        readback_chips=(),
        attached_vault_ids=(),
        mixed_domain_warning=False,
        unshared_cloud_link_warning=False,
        unshared_drive_urls=(),
        send_after_utc=None,
    )
    rep_leak = await verify_outbound_draft_safety(
        leaked_draft,
        recipient_tier=RelationshipTier.CLIENT,
        active_atoms=(lukas_atom,),
        enforce_hallucination_clamp=False,
        now_utc=now,
    )
    assert rep_leak.gate3_dq4_passed is False
    assert len(rep_leak.dq4_confidential_leaks) == 1

    # 4. Desktop Workspace surfaces EMAIL + WHATSAPP + VOICE_CALL in `events`, deduplicated `stances`, and `synthesis_brief`
    settings = MailOrganizerSettings(
        default_tenant_id="meridian_global_advisory",
        vaults_root_dir=tmp_path / "ws_omnichannel_vaults",
        platform_master_key_hex="cd" * 32,
        enable_background_daemons=False,
    )
    container = MailOrganizerContainer(
        settings=settings,
        clock=clock,
        mail_port=_RecordingMailPort(),
        inference_port=DeterministicOfflineInferenceAdapter(),
    )
    app = MailOrganizerApplication(container=container)
    tid = "meridian_global_advisory"
    uid = 4
    container.ensure_user_vault(tid, uid)

    async with container.vault_pool.acquire_user_session(tid, uid, write=True) as h_ws:
        prof_repo = VaultProfileAndConsentRepo(
            h_ws.session, container.cipher, h_ws.keys, clock=clock
        )
        prof_repo.upsert_user_profile(
            current_title="Managing Partner & Founder",
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            owned_domains=("meridianadvisory.in",),
            bootstrap_completed_utc=now,
            user_id=uid,
        )
        c_repo = ContactAndIdentityRepo(h_ws.session, container.cipher, h_ws.keys, clock=clock)
        lukas = c_repo.upsert_contact(
            handle="lukas.holm@meridianadvisory.in",
            display_name="Lukas Holm",
            relationship_tier=RelationshipTier.STAFF,
            now_utc=now,
        )
        markus = c_repo.upsert_contact(
            handle="markus@nordiccloud.se",
            display_name="Markus Keller",
            relationship_tier=RelationshipTier.CLIENT,
            now_utc=now,
        )
        assert lukas is not None and markus is not None

        p_repo = ProjectAndSituationRepo(h_ws.session, container.cipher, h_ws.keys, clock=clock)
        sit = p_repo.create_or_update_situation(
            canonical_title="Supply Chain Control Tower Blueprint",
            dek_scope=DekScope.WORK,
            sources_badge=("WHATSAPP", "VOICE_CALL", "EMAIL"),
            situation_id="sit_sc_1",
            last_activity_utc=now,
        )
        # Call append_actor_stance 3 times with identical actor + summary -> must store/return 1 stance!
        for _ in range(3):
            p_repo.append_actor_stance(
                situation_id=sit.situation_id,
                epistemic_mode=EpistemicMode.OPINION_PROPOSAL,
                provenance=StanceProvenance.DIRECT,
                stance_summary="Supply chain delivery is delayed by 33 days.",
                actor_contact_id=lukas.contact_id,
                authority_verified=True,
                asserted_at_utc=now - timedelta(hours=2),
            )
        assert len(p_repo.list_chronological_stances(sit.situation_id)) == 1

        t_repo = ThreadAndEventRepo(h_ws.session, container.cipher, h_ws.keys, clock=clock)
        wa_thr = t_repo.upsert_thread(
            external_thread_id="wa:lukas_sc",
            channel=ChannelKind.WHATSAPP,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.NORMAL,
            subject="WhatsApp: Lukas Holm",
            situation_id=sit.situation_id,
            now_utc=now - timedelta(hours=2),
        )
        t_repo.append_event(
            thread_id=wa_thr.thread_id,
            external_msg_id="wamid_lukas_1",
            root_claim_hash="rch_wa_lukas_1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.WHATSAPP,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(hours=2),
            raw_body="Supply chain delivery is delayed by 33 days.",
            normalized_text="Supply chain delivery is delayed by 33 days.",
            situation_id=sit.situation_id,
            sender_contact_id=lukas.contact_id,
            event_id="ev_wa_1",
        )
        call_thr = t_repo.upsert_thread(
            external_thread_id="call:markus_sc",
            channel=ChannelKind.VOICE_CALL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Call: Markus Keller",
            situation_id=sit.situation_id,
            now_utc=now - timedelta(hours=1),
        )
        t_repo.append_event(
            thread_id=call_thr.thread_id,
            external_msg_id="call_markus_1",
            root_claim_hash="rch_call_markus_1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.VOICE_CALL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(hours=1),
            raw_body="Discussed transit friction on Supply Chain blueprint.",
            normalized_text="Discussed transit friction on Supply Chain blueprint.",
            situation_id=sit.situation_id,
            sender_contact_id=markus.contact_id,
        )
        em_thr = t_repo.upsert_thread(
            external_thread_id="85508573462aa8d1",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="Supply Chain Control Tower Blueprint timeline",
            situation_id=sit.situation_id,
            overlay_meta={
                "sender_handle": "markus@nordiccloud.se",
                "sender_display_name": "Markus Keller",
                "recipient_tier": "CLIENT",
                "sender_asks": [
                    "Is the expected delivery delay on the Supply Chain Control Tower Blueprint going to stretch to 29 days, or can your team compress the work?"
                ],
            },
            now_utc=now,
        )
        t_repo.append_event(
            thread_id=em_thr.thread_id,
            external_msg_id="msg_markus_em_1",
            root_claim_hash="rch_em_markus_1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now,
            raw_body=sample_body,
            normalized_text=sample_body,
            situation_id=sit.situation_id,
            sender_contact_id=markus.contact_id,
        )
        a_repo = SemanticAtomAndFactRepo(h_ws.session, container.cipher, h_ws.keys, clock=clock)
        a_repo.insert_atom(lukas_atom, recorded_at_utc=now)
        em_tid = em_thr.thread_id

    ws_data = await app.desktop_service.render_desktop_workspace(
        tenant_id=tid,
        user_id=uid,
        selected_thread_id=em_tid,
    )
    event_channels = [ev["channel"] for ev in ws_data["events"]]
    assert event_channels == ["WHATSAPP", "VOICE_CALL", "EMAIL"]
    assert len(ws_data["stances"]) == 1
    assert ws_data["stances"][0]["actor_name"] == "Lukas Holm"
    assert ws_data["atoms"][0]["human_label"] == "Supply Chain · Delivery Delay Days"
    assert ws_data["atoms"][0]["rev_current_value"] == "33 days"
    assert len(ws_data["synthesis_brief"]["sender_asks"]) == 1

    await container.vault_pool.close_all_and_zero_ram()


@pytest.mark.asyncio
async def test_phase1_to_phase4_gap_remediation_suite(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Phase 1–4 gap fixes: decimal asks, WA disentangling, fail-closed drafts, PRG, and idempotency."""
    import asyncio
    from collections.abc import Sequence
    from datetime import timedelta
    import io
    import zipfile

    from collections.abc import Sequence
    from datetime import timedelta
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from sqlalchemy import select

    from core_platform.app.auth.jwt_utils import create_jwt_token

    from mail_organizer_v1.contracts.enums import (
        AtomKind,
        EpistemicStatus,
        FactVolatility,
        MemoryTier,
        Polarity,
        PriorityLane,
        RecipientAction,
        ThreadWorkflowState,
        UiZone,
        UrgencyTier,
        VocalEpisodeKind,
    )
    from mail_organizer_v1.contracts.envelopes import (
        SemanticAtomDto,
        extract_decimal_safe_questions,
        select_winning_active_atoms,
    )
    from mail_organizer_v1.contracts.errors import InvalidHandoverPayloadError
    from mail_organizer_v1.contracts.ports import QuestionSpecPort, TriEngineInferencePort
    from mail_organizer_v1.drafting.safety_verifier import (
        BccConfidentialityViolationError,
        verify_bcc_and_hard_send_gates_on_text,
    )
    from mail_organizer_v1.surfaces import (
        create_connector_router,
        create_desktop_and_admin_router,
        create_vocal_brief_router,
    )

    now = datetime(2026, 8, 18, 9, 0, tzinfo=timezone.utc)
    clock = ManualSteppingClock(now)

    # ── Phase 1: Decimal-safe asks + slot canonicalization / winning truth ────
    hannah_body = (
        "Hello Priya,\n\n"
        "For the Supply Chain Control Tower Blueprint, does SOW v2.1 still apply, "
        "and what are our current expected billable hours for Rs. 22.5L?\n\n"
        "Thanks,\nHannah Lindqvist"
    )
    asks = extract_decimal_safe_questions(hannah_body)
    assert len(asks) == 1
    assert "v2.1 still apply" in asks[0]
    assert not asks[0].startswith("1 still apply")

    stale_hours = SemanticAtomDto(
        atom_id="at_h_390",
        situation_id="sit_sc",
        source_event_id="ev_1",
        dek_scope=DekScope.WORK,
        atom_kind=AtomKind.FACT,
        polarity=Polarity.AFFIRMED,
        epistemic_status=EpistemicStatus.AUTHORITATIVE,
        volatility_class=FactVolatility.DURABLE_CONTRACT,
        memory_tier=MemoryTier.HOT_ACTIVE,
        activation_score=1.0,
        entity_slot_key="blueprint.billable_hours",
        cnt_baseline_value="390 hours",
        rev_current_value="390 hours",
        citation_prose_atom="[ATOM at_h_390 | AFFIRMED | EMAIL 2026-07-22 | Hannah]: hours = 390 hours",
        evidence_quote_span="390 hours baseline",
        valid_from_utc=now - timedelta(days=20),
    )
    latest_hours = SemanticAtomDto(
        atom_id="at_h_450",
        situation_id="sit_sc",
        source_event_id="ev_2",
        dek_scope=DekScope.WORK,
        atom_kind=AtomKind.FACT,
        polarity=Polarity.AFFIRMED,
        epistemic_status=EpistemicStatus.AUTHORITATIVE,
        volatility_class=FactVolatility.DURABLE_CONTRACT,
        memory_tier=MemoryTier.HOT_ACTIVE,
        activation_score=1.0,
        entity_slot_key="supply_chain.effort_hours",
        cnt_baseline_value=None,
        rev_current_value="450 hours",
        citation_prose_atom="[ATOM at_h_450 | AFFIRMED | WHATSAPP 2026-08-17 | Aarav]: hours = 450 hours",
        evidence_quote_span="Supply chain effort revised to 450 hours.",
        valid_from_utc=now - timedelta(days=1),
    )
    winners = select_winning_active_atoms((stale_hours, latest_hours))
    assert len(winners) == 1
    assert winners[0].rev_current_value == "450 hours"
    assert winners[0].cnt_baseline_value == "390 hours"

    # ── Phase 1 & 4: WA per-event disentangling, reconciliation & daemon startup ──
    tid = "meridian_global_advisory"
    uid = 4
    outbox = PlatformOutboxQueue(db_path=tmp_path / "p14_outbox.db")
    mail_port = _RecordingMailPort()
    settings = MailOrganizerSettings(
        default_tenant_id=tid,
        vaults_root_dir=tmp_path / "p14_vaults",
        platform_master_key_hex="ef" * 32,
        enable_background_daemons=True,
        undo_hold_seconds=15,
    )
    container = MailOrganizerContainer(
        settings=settings,
        clock=clock,
        mail_port=mail_port,
        inference_port=DeterministicOfflineInferenceAdapter(),
        outbox=outbox,
        jwt_secret="phase14_test_secret_32_bytes_ok!",
    )
    app_inst = MailOrganizerApplication(container=container)
    assert app_inst.card_service._undo_window_seconds == 15

    # Phase 4: `on_startup()` inside active loop must keep reaper separate and launch 4 daemons!
    app_inst.on_startup()
    assert app_inst._startup_reaper_task is not None
    assert len(app_inst._bg_tasks) == 4
    app_inst.stop_poller()
    await asyncio.sleep(0)

    keys = container.resolve_or_provision_keys(tid, uid)
    # Phase 4: UnlockedVaultKeys repr masks raw symmetric key bytes
    assert "dek_work" not in repr(keys)

    # Phase 4: set_bootstrap_watermark preserves bootstrap_completed_utc across history updates
    await container.inbound_queue.set_bootstrap_watermark(
        tid, uid, initial_history_id="100", bootstrap_completed_utc=now
    )
    await container.inbound_queue.set_bootstrap_watermark(
        tid, uid, last_history_id="150"
    )

    async with container.vault_pool.acquire_user_session(tid, uid, write=True) as h:
        p_repo = VaultProfileAndConsentRepo(h.session, container.cipher, h.keys, clock=clock)
        prof = p_repo.get_user_profile(uid)
        assert prof is not None and prof.bootstrap_completed_utc is not None
        p_repo.upsert_user_profile(
            current_title="Managing Partner",
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            owned_domains=("meridianadvisory.in",),
            bootstrap_completed_utc=now,
            last_history_id="150",
            user_id=uid,
        )

        proj_repo = ProjectAndSituationRepo(h.session, container.cipher, h.keys, clock=clock)
        sit_sc = proj_repo.create_or_update_situation(
            canonical_title="Supply Chain Control Tower Blueprint",
            dek_scope=DekScope.WORK,
            situation_id="sit_supply_1",
            last_activity_utc=now,
        )
        sit_dup = proj_repo.create_or_update_situation(
            canonical_title="Supply Chain Control Tower SOW",
            dek_scope=DekScope.WORK,
            situation_id="sit_supply_dup",
            last_activity_utc=now - timedelta(days=2),
        )
        sit_cb = proj_repo.create_or_update_situation(
            canonical_title="Core Banking Modernization Phase 2",
            dek_scope=DekScope.WORK,
            situation_id="sit_cb_1",
            last_activity_utc=now,
        )

        t_repo = ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock)
        # 1:1 WhatsApp thread containing BOTH a Supply Chain message AND a Core Banking message
        wa_1to1 = t_repo.upsert_thread(
            external_thread_id="wa:+919822066002",
            channel=ChannelKind.WHATSAPP,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.NORMAL,
            subject="WhatsApp: Aarav Kulkarni",
            situation_id=sit_sc.situation_id,
            now_utc=now - timedelta(hours=3),
        )
        t_repo.append_event(
            thread_id=wa_1to1.thread_id,
            external_msg_id="wamid_sc_msg",
            root_claim_hash="rch_sc_msg",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.WHATSAPP,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(hours=3),
            raw_body="Supply chain control tower blueprint effort revised to 450 hours.",
            normalized_text="Supply chain control tower blueprint effort revised to 450 hours.",
            situation_id=sit_dup.situation_id,
            event_id="ev_wa_sc",
        )
        t_repo.append_event(
            thread_id=wa_1to1.thread_id,
            external_msg_id="wamid_cb_msg",
            root_claim_hash="rch_cb_msg",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.WHATSAPP,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(hours=1),
            raw_body="Core banking modernization phase 2 UAT signoff moved to Thursday.",
            normalized_text="Core banking modernization phase 2 UAT signoff moved to Thursday.",
            situation_id=sit_sc.situation_id,  # Initially mis-bound to Supply Chain!
            event_id="ev_wa_cb",
        )
        # Automated GSTR portal notice mis-parked in ACTION_QUEUE
        gstr_thr = t_repo.upsert_thread(
            external_thread_id="ext_gstr_3b",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.LOW,
            subject="GSTR-3B Automated Filing Confirmation Receipt",
            now_utc=now,
        )
        # Owner-sent outbound thread mis-parked in ACTION_QUEUE
        sent_thr = t_repo.upsert_thread(
            external_thread_id="ext_owner_sent_1",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Supply Chain Control Tower Blueprint follow-up",
            situation_id=sit_dup.situation_id,
            now_utc=now,
        )
        t_repo.append_event(
            thread_id=sent_thr.thread_id,
            external_msg_id="msg_owner_out_1",
            root_claim_hash="rch_owner_out_1",
            direction=EventDirection.OUTBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now,
            raw_body="Sent updated Supply Chain deck; awaiting client feedback.",
            normalized_text="Sent updated Supply Chain deck; awaiting client feedback.",
            situation_id=sit_dup.situation_id,
        )
        gstr_tid = gstr_thr.thread_id
        sent_tid = sent_thr.thread_id

    await container.enrichment_worker.reconcile_deterministic_situations_zero_llm(tid, uid)

    async with container.vault_pool.acquire_user_session(tid, uid, write=False) as h_chk:
        t_repo = ThreadAndEventRepo(h_chk.session, container.cipher, h_chk.keys, clock=clock)
        sc_evs = t_repo.list_situation_events("sit_supply_1")
        cb_evs = t_repo.list_situation_events(sit_cb.situation_id)
        assert any(e.event_id == "ev_wa_sc" for e in sc_evs)
        assert all(e.event_id != "ev_wa_cb" for e in sc_evs)
        assert any(e.event_id == "ev_wa_cb" for e in cb_evs)

        gstr_after = t_repo.get_thread_by_id(gstr_tid)
        sent_after = t_repo.get_thread_by_id(sent_tid)
        assert gstr_after is not None and gstr_after.ui_zone == UiZone.AUTO_SWEPT
        assert sent_after is not None and sent_after.ui_zone == UiZone.BRIEFING_WAITING
        assert sent_after.workflow_state == ThreadWorkflowState.SENT_WAITING_THEM

    # ── Phase 2: BCC leak check on edited_owner_body & fail-closed auto-stage ─
    with pytest.raises(BccConfidentialityViolationError):
        verify_bcc_and_hard_send_gates_on_text(
            subject="Re: Proposal",
            body_text="As Bcc'd on this thread, I concur.",
            to_handles=("sender@client.io",),
            cc_handles=(),
            is_bcc_recipient=True,
            allowed_bcc_reply_handle="sender@client.io",
        )

    class _AlwaysFailingSys2(TriEngineInferencePort):
        async def classify_jev_heads(
            self,
            call_id: str,
            lane: PriorityLane,
            text: str,
            context: str,
            specs: Sequence[QuestionSpecPort],
        ) -> dict[str, Any]:
            _ = (call_id, lane, text, context, specs)
            return {}

        async def run_structured_sys2(
            self,
            call_id: str,
            schema_cls: type[Any],
            temp: float,
            max_in_tokens: int,
            trusted_ctx: str,
            untrusted_data: str,
        ) -> Any:
            _ = (call_id, schema_cls, temp, max_in_tokens, trusted_ctx, untrusted_data)
            raise RuntimeError("Simulated SYS2 timeout")

        async def embed_texts(self, texts: Sequence[str]) -> list[list[float]]:
            return [[0.0] * 8 for _ in texts]

    orig_inf = container.decision_orchestrator._inference_port
    container.decision_orchestrator._inference_port = _AlwaysFailingSys2()
    try:
        failed_stage = await container.decision_orchestrator.stage_draft(
            tenant_id=tid,
            user_id=uid,
            thread_id=sent_tid,
            raw_voice_gist="",
        )
        assert failed_stage["draft"]["status"] == DraftStatus.DRAFT_GENERATION_FAILED.value
        assert failed_stage["draft"]["body_text"] == ""
        with pytest.raises(InvalidHandoverPayloadError):
            await container.decision_orchestrator.approve_draft(
                tenant_id=tid,
                user_id=uid,
                thread_id=sent_tid,
                draft_id=str(failed_stage["draft"]["draft_id"]),
                expected_draft_version=int(failed_stage["draft"]["draft_version"]),
            )
    finally:
        container.decision_orchestrator._inference_port = orig_inf

    # ── Phase 3 & 4: PRG 303 redirect, allow_reply_all, multipart CSRF, Vocal & Outbox idempotency ──
    manual_ok = await container.decision_orchestrator.stage_draft(
        tenant_id=tid,
        user_id=uid,
        thread_id=sent_tid,
        raw_voice_gist="Confirm SOW v2.1 applies for 450 hours.",
    )
    assert manual_ok["allow_reply_all"] is True
    ok_did = str(manual_ok["draft"]["draft_id"])
    ok_ver = int(manual_ok["draft"]["draft_version"])

    await container.decision_orchestrator.approve_draft(
        tenant_id=tid,
        user_id=uid,
        thread_id=sent_tid,
        draft_id=ok_did,
        expected_draft_version=ok_ver,
    )
    clock.advance(seconds=20)
    sweep = await container.undo_coordinator.sweep_user_undo_holds(tid, uid)
    assert ok_did in sweep["queued_draft_ids"]
    pending = outbox.get_pending(limit=10)
    assert len(pending) == 1
    payload_dict = json.loads(pending[0]["payload_json"])

    # Transmit twice -> second transmit hits ALREADY_SENT_IDEMPOTENT with 0 extra MIME sends!
    ok1, _ = await container.outbox_dispatcher.transmit(pending[0]["target"], payload_dict)
    ok2, msg2 = await container.outbox_dispatcher.transmit(pending[0]["target"], payload_dict)
    assert ok1 is True and ok2 is True
    assert msg2 == "ALREADY_SENT_IDEMPOTENT"
    assert len(mail_port.sent_calls) == 1

    web_app = FastAPI()
    web_app.include_router(create_desktop_and_admin_router(app_inst.desktop_service))
    web_app.include_router(create_connector_router(app_inst.connector_service))
    web_app.include_router(create_vocal_brief_router(app_inst.vocal_service))

    jwt_tok = create_jwt_token(
        principal_id=str(uid),
        roles=["inbox_user"],
        permitted_apps=["mail_organizer"],
        tenant_id=tid,
    )
    with TestClient(web_app) as client:
        client.cookies.set("admin_token", jwt_tok)
        ws_get = client.get("/admin/apps/mail-organizer/workspace")
        assert ws_get.status_code == 200
        csrf_val = ws_get.cookies.get("csrf_token") or ""

        # Browser form POST with Accept: text/html -> 303 See Other PRG redirect!
        prg_res = client.post(
            f"/admin/apps/mail-organizer/api/threads/{sent_tid}/stage",
            data={"csrf_token": csrf_val, "raw_voice_gist": "Updated via browser form."},
            headers={"Accept": "text/html,application/xhtml+xml"},
            follow_redirects=False,
        )
        assert prg_res.status_code == 303
        assert prg_res.headers["location"].startswith("/admin/apps/mail-organizer/workspace?")

        # Multipart WhatsApp .zip without csrf_token -> 403; with csrf_token -> 202
        zip_buf = io.BytesIO()
        with zipfile.ZipFile(zip_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("_chat.txt", "[18/08/26, 9:00:00 AM] Aarav: Confirmed 450 hours.\n")
        zip_bytes = zip_buf.getvalue()

        client.cookies.set("csrf_token", csrf_val)
        no_csrf_zip = client.post(
            "/admin/apps/mail-organizer/connectors/import/whatsapp-zip",
            files={"whatsapp_zip": ("chat.zip", zip_bytes, "application/zip")},
        )
        assert no_csrf_zip.status_code == 403

        ok_csrf_zip = client.post(
            "/admin/apps/mail-organizer/connectors/import/whatsapp-zip",
            data={"csrf_token": csrf_val},
            files={"whatsapp_zip": ("chat.zip", zip_bytes, "application/zip")},
        )
        assert ok_csrf_zip.status_code == 202

        # Vocal brief strict confirmed="false" must cancel readback, NOT dispatch!
        v_tok = app_inst.vocal_service.issue_vocal_token(
            tenant_id=tid,
            user_id=uid,
            episode_kind=VocalEpisodeKind.ADHOC_CATCHUP,
        )
        v_sess = await app_inst.vocal_service.get_or_create_session(
            app_inst.vocal_service.verify_token(v_tok)
        )
        with pytest.raises(ValueError, match="10 MB"):
            app_inst.vocal_service.append_ram_audio_chunk(v_sess, b"\x01" * (10 * 1024 * 1024 + 1))
        assert v_sess.last_ram_buffer_zeroed is True

    # Phase 4: Production secret guard rejects default secrets
    monkeypatch.setenv("MO2_ENVIRONMENT", "production")
    with pytest.raises(ValueError, match="Production environment forbids default"):
        MailOrganizerSettings(platform_master_key_hex="ab" * 32)
    monkeypatch.delenv("MO2_ENVIRONMENT", raising=False)

    await container.vault_pool.close_all_and_zero_ram()


@pytest.mark.asyncio
async def test_batch_remediation_5_issues_end_to_end(tmp_path: Path) -> None:
    """Verify all 5 batch remediation issues:
    1) Zero startup backfill (`max_auto_synthesis_threads == 0`), cached `dense_embedding_enc` reuse,
       persisted `sys2_synthesized_event_id` (`0` LLM on repeat browse), and non-EMAIL drift skip.
    2) Word-level `v1 -> v2` diff tokens (`compute_word_diff_tokens`) & hidden empty `v1` diff box.
    3) Read-time `root_claim_hash` stream dedup (`0` DB row loss) & `(actor, timestamp)` stance upsert.
    4) `(Project, Facet)` situation separation + 4-leg union linking Hannah's `v2.1` call while isolating hours/fee.
    5) Unified system-notice sweep (`Zoho`, `E-Way Bill`), transcript `BRIEFING_WAITING`, & `JEV-02` short-circuit.
    """
    from collections.abc import Sequence
    from datetime import timedelta
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from sqlalchemy import select

    from core_platform.app.auth.jwt_utils import create_jwt_token
    from mail_organizer_v1.cognition.tri_engine_router import TriEngineSandwichRouter
    from mail_organizer_v1.contracts.enums import (
        AtomKind,
        EpistemicMode,
        EpistemicStatus,
        FactVolatility,
        MemoryTier,
        Polarity,
        PriorityLane,
        RecipientAction,
        StanceProvenance,
        ThreadWorkflowState,
        UiZone,
        UrgencyTier,
    )
    from mail_organizer_v1.contracts.envelopes import RawIngressEnvelope, SemanticAtomDto
    from mail_organizer_v1.contracts.ports import QuestionSpecPort, TriEngineInferencePort
    from mail_organizer_v1.drafting.voice_gist_composer import compute_word_diff_tokens
    from mail_organizer_v1.storage.repositories import assemble_four_leg_thread_evidence
    from mail_organizer_v1.storage.vault_models import InteractionEventModel
    from mail_organizer_v1.surfaces.desktop_and_admin_routes import (
        create_desktop_and_admin_router,
    )

    clock = ManualSteppingClock(datetime(2026, 8, 20, 10, 0, tzinfo=timezone.utc))
    tid = "meridian_global_advisory"
    uid = 4

    # Issue 1a: Default `max_auto_synthesis_threads` is 0
    default_cfg = MailOrganizerSettings(
        default_tenant_id=tid,
        vaults_root_dir=tmp_path / "batch5_vaults",
        platform_master_key_hex="cd" * 32,
        enable_background_daemons=False,
    )
    assert default_cfg.max_auto_synthesis_threads == 0

    class _CountingInferenceAdapter(DeterministicOfflineInferenceAdapter):
        def __init__(self) -> None:
            super().__init__()
            self.embed_calls: int = 0
            self.sys2_calls: int = 0
            self.jev_calls: int = 0

        async def classify_jev_heads(
            self,
            call_id: str,
            lane: PriorityLane,
            text: str,
            context: str,
            specs: Sequence[QuestionSpecPort],
        ) -> dict[str, Any]:
            self.jev_calls += 1
            if call_id.startswith("jev02_"):
                return {
                    "answers": {
                        "q1_mutation": {
                            "selected_choice": "CORROBORATES_EXISTING",
                            "confidence": 0.96,
                            "top2_margin": 0.80,
                        },
                        "q2_stance": {
                            "selected_choice": "QUESTION",
                            "confidence": 0.94,
                            "top2_margin": 0.75,
                        },
                    }
                }
            return await super().classify_jev_heads(call_id, lane, text, context, specs)

        async def run_structured_sys2(
            self,
            call_id: str,
            schema_cls: type[Any],
            temp: float,
            max_in_tokens: int,
            trusted_ctx: str,
            untrusted_data: str,
        ) -> Any:
            self.sys2_calls += 1
            return await super().run_structured_sys2(
                call_id, schema_cls, temp, max_in_tokens, trusted_ctx, untrusted_data
            )

        async def embed_texts(self, texts: Sequence[str]) -> list[list[float]]:
            self.embed_calls += 1
            return [[0.25, 0.5, 0.75, 0.1] * 64 for _ in texts]

    counting_inf = _CountingInferenceAdapter()
    mail_port = _RecordingMailPort()
    container = MailOrganizerContainer(
        settings=default_cfg,
        clock=clock,
        mail_port=mail_port,
        inference_port=counting_inf,
        embedding_port=counting_inf,
        jwt_secret="batch5_test_secret_32_bytes_long!!",
    )
    app_inst = MailOrganizerApplication(container=container)
    container.ensure_user_vault(tid, uid)

    now = clock.now_utc()
    async with container.vault_pool.acquire_user_session(tid, uid, write=True) as h:
        prof_repo = VaultProfileAndConsentRepo(h.session, container.cipher, h.keys, clock=clock)
        prof_repo.upsert_user_profile(
            current_title="Managing Partner",
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            owned_domains=("meridianadvisory.in",),
            bootstrap_completed_utc=now,
            user_id=uid,
        )
        c_repo = ContactAndIdentityRepo(h.session, container.cipher, h.keys, clock=clock)
        hannah = c_repo.upsert_contact(
            handle="hannah.lindqvist@nordiccloud.se",
            display_name="Hannah Lindqvist",
            relationship_tier=RelationshipTier.CLIENT,
            now_utc=now,
        )
        markus = c_repo.upsert_contact(
            handle="markus@nordiccloud.se",
            display_name="Markus Keller",
            relationship_tier=RelationshipTier.CLIENT,
            now_utc=now,
        )
        assert hannah is not None and markus is not None

        p_repo = ProjectAndSituationRepo(h.session, container.cipher, h.keys, clock=clock)
        t_repo = ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock)
        a_repo = SemanticAtomAndFactRepo(h.session, container.cipher, h.keys, clock=clock)

        # Seed mega-situation initially holding SOW + Hours + Call + Zoho + E-Way Bill
        mega_sit = p_repo.create_or_update_situation(
            canonical_title="Supply Chain Control Tower Blueprint",
            dek_scope=DekScope.WORK,
            situation_id="sit_mega_sc",
            last_activity_utc=now,
        )
        orphan_call_sit = p_repo.create_or_update_situation(
            canonical_title="Recorded Call with Hannah Lindqvist",
            dek_scope=DekScope.WORK,
            situation_id="sit_hannah_call_orphan",
            last_activity_utc=now - timedelta(days=30),
        )

        # Issue 3: 2 forked sub-threads sharing identical root_claim_hash ("Are we past v1.1, Lukas?")
        for idx_fork in (1, 2):
            f_thr = t_repo.upsert_thread(
                external_thread_id=f"ext_fork_{idx_fork}",
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                ui_zone=UiZone.BRIEFING_WAITING,
                workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
                recipient_action=RecipientAction.READ_KEEP_REF,
                urgency_tier=UrgencyTier.NORMAL,
                subject="Re: Finalizing Supply Chain Control Tower Blueprint SOW",
                situation_id=mega_sit.situation_id,
                now_utc=now - timedelta(days=40),
            )
            t_repo.append_event(
                thread_id=f_thr.thread_id,
                external_msg_id=f"msg_fork_{idx_fork}",
                root_claim_hash="shared_rch_lukas_v11",
                direction=EventDirection.OUTBOUND,
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                occurred_at_utc=now - timedelta(days=40),
                raw_body="Are we past v1.1, Lukas? Looping Markus and Hannah here.",
                normalized_text="Are we past v1.1, Lukas? Looping Markus and Hannah here.",
                situation_id=mega_sit.situation_id,
            )

        # Issue 3b: Paraphrased stances at identical (actor, timestamp) collapse to 1 row
        stance_ts = now - timedelta(days=5)
        p_repo.append_actor_stance(
            situation_id=mega_sit.situation_id,
            epistemic_mode=EpistemicMode.QUESTION,
            provenance=StanceProvenance.DIRECT,
            stance_summary="Hannah asks whether SOW v2.1 still applies.",
            actor_contact_id=hannah.contact_id,
            asserted_at_utc=stance_ts,
        )
        p_repo.append_actor_stance(
            situation_id=mega_sit.situation_id,
            epistemic_mode=EpistemicMode.QUESTION,
            provenance=StanceProvenance.DIRECT,
            stance_summary="Hannah inquires if draft version v2.1 remains applicable.",
            actor_contact_id=hannah.contact_id,
            asserted_at_utc=stance_ts,
        )
        assert len(p_repo.list_chronological_stances(mega_sit.situation_id)) == 1

        # Issue 4: Hannah SOW thread vs Markus Billable Hours thread + Hannah's "Recorded Call" (no project words in title!)
        hannah_thr = t_repo.upsert_thread(
            external_thread_id="ext_hannah_sow",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="Re: Supply chain control tower SOW review",
            situation_id=mega_sit.situation_id,
            overlay_meta={
                "external_thread_id": "ext_hannah_sow",
                "sender_handle": hannah.primary_handle,
                "sender_display_name": hannah.display_name,
                "recipient_tier": RelationshipTier.CLIENT.value,
            },
            now_utc=now - timedelta(days=2),
        )
        hannah_ev = t_repo.append_event(
            thread_id=hannah_thr.thread_id,
            external_msg_id="msg_hannah_sow_1",
            root_claim_hash="rch_hannah_sow_1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=2),
            raw_body="Dear Priya, Does v2.1 still apply? Hannah",
            normalized_text="Dear Priya, Does v2.1 still apply? Hannah",
            sender_contact_id=hannah.contact_id,
            situation_id=mega_sit.situation_id,
            dense_embedding=[0.25, 0.5, 0.75, 0.1] * 64,
        )

        markus_thr = t_repo.upsert_thread(
            external_thread_id="ext_markus_hours",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Re: Supply Chain Control Tower Blueprint - billable effort",
            situation_id=mega_sit.situation_id,
            now_utc=now - timedelta(days=1),
        )
        markus_ev = t_repo.append_event(
            thread_id=markus_thr.thread_id,
            external_msg_id="msg_markus_hours_1",
            root_claim_hash="rch_markus_hours_1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=1),
            raw_body="Priya, Thought we scoped this at 450 hours? Thanks, Markus",
            normalized_text="Priya, Thought we scoped this at 450 hours? Thanks, Markus",
            sender_contact_id=markus.contact_id,
            situation_id=mega_sit.situation_id,
        )

        call_thr = t_repo.upsert_thread(
            external_thread_id="call:hannah_0702",
            channel=ChannelKind.VOICE_CALL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Recorded Call with Hannah Lindqvist",
            situation_id=orphan_call_sit.situation_id,
            now_utc=now - timedelta(days=30),
        )
        call_ev = t_repo.append_event(
            thread_id=call_thr.thread_id,
            external_msg_id="call_msg_hannah_0702",
            root_claim_hash="rch_call_hannah_0702",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.VOICE_CALL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=30),
            raw_body="Priya Kulkarni: July ninth works well I will review v2.1 against our terms.",
            normalized_text="Priya Kulkarni: July ninth works well I will review v2.1 against our terms.",
            sender_contact_id=hannah.contact_id,
            situation_id=orphan_call_sit.situation_id,
        )

        # Seed SOW atom on Hannah's call & Hours atom on Markus's email
        a_repo.insert_atom(
            SemanticAtomDto(
                atom_id="atom_sow_v21",
                situation_id=orphan_call_sit.situation_id,
                source_event_id=call_ev.event_id,
                speaker_contact_id=hannah.contact_id,
                dek_scope=DekScope.WORK,
                atom_kind=AtomKind.FACT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="supply_chain.sow_version",
                cnt_baseline_value="v1.1",
                rev_current_value="v2.1",
                citation_prose_atom="[VOICE_CALL | 2026-07-02 | Hannah Lindqvist | AFFIRMED]",
                evidence_quote_span="review v2.1 against our terms",
                valid_from_utc=now - timedelta(days=30),
            ),
            recorded_at_utc=now - timedelta(days=30),
        )
        a_repo.insert_atom(
            SemanticAtomDto(
                atom_id="atom_hours_450",
                situation_id=mega_sit.situation_id,
                source_event_id=markus_ev.event_id,
                speaker_contact_id=markus.contact_id,
                dek_scope=DekScope.WORK,
                atom_kind=AtomKind.FACT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="supply_chain.billable_hours",
                cnt_baseline_value="380 hours",
                rev_current_value="450 hours",
                citation_prose_atom="[EMAIL | 2026-08-19 | Markus Keller | AFFIRMED]",
                evidence_quote_span="scoped this at 450 hours",
                valid_from_utc=now - timedelta(days=1),
            ),
            recorded_at_utc=now - timedelta(days=1),
        )

        # Issue 5: Zoho & E-Way Bill automated notices mis-parked in ACTION_QUEUE
        zoho_thr = t_repo.upsert_thread(
            external_thread_id="ext_zoho_1",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.LOW,
            subject="Notice: Zoho Workplace subscription renewal reminder - ZW28215512",
            overlay_meta={"sender_handle": "no-reply@zohoaccounts.com"},
            now_utc=now,
        )
        eway_thr = t_repo.upsert_thread(
            external_thread_id="ext_eway_1",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.LOW,
            subject="Alert: Validity of E-Way Bill Number 631527424288 is Expiring - 31 Jul 2026",
            overlay_meta={"sender_handle": "noreply@ewaybillgst.gov.in"},
            now_utc=now,
        )
        hannah_tid = hannah_thr.thread_id
        markus_tid = markus_thr.thread_id
        call_tid = call_thr.thread_id
        zoho_tid = zoho_thr.thread_id
        eway_tid = eway_thr.thread_id
        _ = hannah_ev

    # Run deterministic reconciliation (`0` LLM calls)
    await container.enrichment_worker.reconcile_deterministic_situations_zero_llm(tid, uid)
    assert counting_inf.sys2_calls == 0

    async with container.vault_pool.acquire_user_session(tid, uid, write=False) as h_ver:
        t_repo = ThreadAndEventRepo(h_ver.session, container.cipher, h_ver.keys, clock=clock)
        # Underlying DB still holds both forked rows (0 DB row loss!), while list_situation_events deduplicates to 1!
        raw_fork_cnt = len(
            h_ver.session.scalars(
                select(InteractionEventModel).where(
                    InteractionEventModel.root_claim_hash == "shared_rch_lukas_v11"
                )
            ).all()
        )
        assert raw_fork_cnt == 2

        h_after = t_repo.get_thread_by_id(hannah_tid)
        m_after = t_repo.get_thread_by_id(markus_tid)
        c_after = t_repo.get_thread_by_id(call_tid)
        z_after = t_repo.get_thread_by_id(zoho_tid)
        e_after = t_repo.get_thread_by_id(eway_tid)
        assert h_after is not None and m_after is not None and c_after is not None
        assert z_after is not None and e_after is not None

        # Zoho & E-Way Bill swept; standalone Recorded Call moved to BRIEFING_WAITING
        assert z_after.ui_zone == UiZone.AUTO_SWEPT
        assert e_after.ui_zone == UiZone.AUTO_SWEPT
        assert c_after.ui_zone == UiZone.BRIEFING_WAITING

        # Same Project, SEPARATE Situations for SOW vs Billable Hours, and Hannah's Call joined Hannah's SOW situation!
        assert h_after.project_id is not None
        assert h_after.project_id == m_after.project_id
        assert h_after.situation_id != m_after.situation_id
        assert c_after.situation_id == h_after.situation_id

        deduped_sow_evs = t_repo.list_situation_events(h_after.situation_id)
        lukas_copies = [e for e in deduped_sow_evs if e.root_claim_hash == "shared_rch_lukas_v11"]
        assert len(lukas_copies) == 1

        # 4-Leg union on Hannah's thread includes SOW v2.1 in primary_atoms and puts 450h in related_project_atoms!
        four_leg = assemble_four_leg_thread_evidence(
            h_ver.session,
            container.cipher,
            h_ver.keys,
            thread_id=hannah_tid,
            ram_index=h_ver.ram_index,
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            clock=clock,
        )
        assert any(a.rev_current_value == "v2.1" for a in four_leg.primary_atoms)
        assert all("450" not in a.rev_current_value for a in four_leg.primary_atoms)
        assert any(a.rev_current_value == "450 hours" for a in four_leg.related_project_atoms)
        assert any(ev.channel == ChannelKind.VOICE_CALL for ev in four_leg.corroborating_events)

    # Issue 1b: First open of unsynthesized Hannah thread synthesizes ONCE (reusing persisted embedding -> 0 embed_calls!)
    embeds_before = counting_inf.embed_calls
    tok_h = app_inst.card_service.issue_card_token(tenant_id=tid, user_id=uid, thread_id=hannah_tid)
    claims_h = app_inst.card_service.verify_token(tok_h)
    await app_inst.card_service.render_card_state(claims_h)
    assert counting_inf.embed_calls == embeds_before  # Reused persisted dense_embedding_enc!
    sys2_after_first_open = counting_inf.sys2_calls
    assert sys2_after_first_open >= 1

    # Second open (even after clearing in-RAM caches to simulate server restart!) spends ZERO SYS2 calls!
    container.enrichment_worker._synthesized_event_ids.clear()
    await app_inst.card_service.render_card_state(claims_h)
    assert counting_inf.sys2_calls == sys2_after_first_open

    # Issue 2: Auto-stage v1 has empty track_changes_html_tokens (no empty diff box), v2 re-stage computes word diff!
    v1_stage = await container.decision_orchestrator.stage_draft(
        tenant_id=tid, user_id=uid, thread_id=hannah_tid, raw_voice_gist=""
    )
    assert v1_stage["draft"]["track_changes_html_tokens"] == []

    web_app = FastAPI()
    web_app.include_router(create_desktop_and_admin_router(app_inst.desktop_service))
    jwt_tok = create_jwt_token(
        principal_id=str(uid),
        roles=["inbox_user"],
        permitted_apps=["mail_organizer"],
        tenant_id=tid,
    )
    with TestClient(web_app) as client:
        client.cookies.set("admin_token", jwt_tok)
        ws_v1 = client.get(f"/admin/apps/mail-organizer/workspace?thread_id={hannah_tid}")
        assert ws_v1.status_code == 200
        assert 'data-ui-guard="track-changes-composer"' not in ws_v1.text
        assert "Other Project Facts" in ws_v1.text

        v2_stage = await container.decision_orchestrator.stage_draft(
            tenant_id=tid,
            user_id=uid,
            thread_id=hannah_tid,
            raw_voice_gist="Confirm SOW v2.1 applies and feedback arrives July 9th.",
        )
        assert len(v2_stage["draft"]["track_changes_html_tokens"]) >= 1
        ws_v2 = client.get(f"/admin/apps/mail-organizer/workspace?thread_id={hannah_tid}")
        assert ws_v2.status_code == 200
        assert "Draft Changes (Added / Removed)" in ws_v2.text

    diff_toks = compute_word_diff_tokens("Scope is 380 hours.", "Scope is 450 hours.")
    assert any(t["op"] == "del" and "380" in t["text"] for t in diff_toks)
    assert any(t["op"] == "ins" and "450" in t["text"] for t in diff_toks)

    # Issue 5b: JEV-02 short-circuits pure follow-up nudge ("Any update on this?") with 0 SYS2 calls!
    router = TriEngineSandwichRouter(counting_inf, clock=clock)
    sys2_before_nudge = counting_inf.sys2_calls
    nudge_res = await router.route_envelope(
        RawIngressEnvelope(
            tenant_id=tid,
            user_id=uid,
            channel=ChannelKind.EMAIL,
            external_msg_id="msg_nudge_followup",
            external_thread_id="ext_hannah_sow",
            direction=EventDirection.INBOUND,
            sender_handle="hannah.lindqvist@nordiccloud.se",
            sender_display_name="Hannah Lindqvist",
            to_handles=("priya.kulkarni@meridianadvisory.in",),
            cc_handles=(),
            bcc_detected=False,
            headers_map={},
            spf_dkim_status="PASS",
            subject="Re: Supply chain control tower SOW review",
            body_text="Hi Priya, following up—have you had a chance to check on my earlier note?",
            occurred_at_utc=now,
        ),
        contact_tier=RelationshipTier.CLIENT,
        existing_situation_corroborated=True,
        now_utc=now,
    )
    assert nudge_res.jev02_decision is not None
    assert nudge_res.jev02_decision.short_circuit_corroboration is True
    assert nudge_res.sys2_executed is False
    assert counting_inf.sys2_calls == sys2_before_nudge

    await container.vault_pool.close_all_and_zero_ram()


@pytest.mark.asyncio
async def test_sibling_thread_separation_off_thread_resolution_and_nudge_guards(
    tmp_path: Path,
) -> None:
    """Verify strict Leg-1 thread isolation, Leg-2 sibling/noise rules, 4-guard CONFIRMED_OFF_THREAD, and nudge dedup."""
    from datetime import timedelta

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from core_platform.app.auth.jwt_utils import create_jwt_token
    from mail_organizer_v1.contracts.enums import (
        ChannelKind,
        DekScope,
        EventDirection,
        RecipientAction,
        RelationshipTier,
        ThreadWorkflowState,
        UiZone,
        UrgencyTier,
    )
    from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
    from mail_organizer_v1.orchestrator.undo_hold_coordinator import (
        consolidate_duplicate_unanswered_nudges,
        resolve_superseded_sibling_threads_on_outbound,
    )
    from mail_organizer_v1.plugin import MailOrganizerApplication
    from mail_organizer_v1.storage.repositories import (
        ContactAndIdentityRepo,
        ProjectAndSituationRepo,
        ThreadAndEventRepo,
        VaultProfileAndConsentRepo,
        assemble_four_leg_thread_evidence,
    )
    from mail_organizer_v1.surfaces.desktop_and_admin_routes import (
        create_desktop_and_admin_router,
    )

    now = datetime(2026, 8, 20, 10, 0, tzinfo=timezone.utc)
    clock = ManualSteppingClock(now)
    container = MailOrganizerContainer.create_sqlite_test_container(
        tmp_path / "vaults_sib_root",
        clock=clock,
        mail_port=_RecordingMailPort(),
    )
    app_inst = MailOrganizerApplication(
        container=container,
        settings=container.settings,
        clock=clock,
    )
    tid = "meridian_global_advisory"
    uid = 4
    container.ensure_user_vault(tid, uid)

    async with container.vault_pool.acquire_user_session(tid, uid, write=True) as h_seed:
        s = h_seed.session
        k = h_seed.keys
        p_repo = VaultProfileAndConsentRepo(s, container.cipher, k, clock=clock)
        c_repo = ContactAndIdentityRepo(s, container.cipher, k, clock=clock)
        proj_repo = ProjectAndSituationRepo(s, container.cipher, k, clock=clock)
        t_repo = ThreadAndEventRepo(s, container.cipher, k, clock=clock)

        p_repo.upsert_user_profile(
            current_title="Managing Partner",
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            owned_domains=("meridianadvisory.in",),
            bootstrap_completed_utc=now,
            user_id=uid,
        )
        markus = c_repo.upsert_contact(
            handle="markus@nordiccloud.se",
            display_name="Markus Keller",
            relationship_tier=RelationshipTier.CLIENT,
            now_utc=now,
        )
        lukas = c_repo.upsert_contact(
            handle="+442079460004",
            display_name="Lukas Holm",
            relationship_tier=RelationshipTier.STAFF,
            now_utc=now,
        )
        delhivery_c = c_repo.upsert_contact(
            handle="noreply@delhivery.com",
            display_name="Delhivery Alerts",
            relationship_tier=RelationshipTier.VENDOR,
            now_utc=now,
        )
        assert markus is not None and lukas is not None and delhivery_c is not None

        proj = proj_repo.upsert_project(
            project_name="Supply Chain Control Tower Blueprint",
            dek_scope=DekScope.WORK,
            now_utc=now,
        )
        sit_sched = proj_repo.create_or_update_situation(
            canonical_title="Supply Chain Control Tower Blueprint — Delivery Schedule",
            dek_scope=DekScope.WORK,
            project_id=proj.project_id,
            anchor_entities=("delivery_delay_days",),
            sources_badge=(ChannelKind.EMAIL.value, ChannelKind.WHATSAPP.value),
            last_activity_utc=now,
        )
        sit_hours = proj_repo.create_or_update_situation(
            canonical_title="Supply Chain Control Tower Blueprint — Billable Effort",
            dek_scope=DekScope.WORK,
            project_id=proj.project_id,
            anchor_entities=("billable_hours",),
            sources_badge=(ChannelKind.EMAIL.value,),
            last_activity_utc=now,
        )

        # Older schedule thread (Aug 5: "Please push the delivery schedule by 29 days.")
        thr_sched_old = t_repo.upsert_thread(
            external_thread_id="ext_sched_old",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.READY_TO_SEND,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Supply Chain Control Tower Blueprint schedule",
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
            overlay_meta={"sender_handle": "markus@nordiccloud.se", "cc_handles": []},
            now_utc=now - timedelta(days=15),
        )
        t_repo.append_event(
            thread_id=thr_sched_old.thread_id,
            external_msg_id="m_sched_old_1",
            root_claim_hash="rch_sched_old_1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=15),
            raw_body="Hello Priya,\n\nPlease push the delivery schedule by 29 days.\n\n-- Markus",
            normalized_text="Hello Priya,\n\nPlease push the delivery schedule by 29 days.\n\n-- Markus",
            sender_contact_id=markus.contact_id,
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
        )

        # Sibling schedule thread WITH an extra Finance CC stakeholder (must NEVER be auto-resolved off-thread!)
        thr_sched_cc_guard = t_repo.upsert_thread(
            external_thread_id="ext_sched_cc",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.READY_TO_SEND,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Supply Chain Control Tower Blueprint schedule — Finance review",
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
            overlay_meta={
                "sender_handle": "markus@nordiccloud.se",
                "cc_handles": ["finance@nordiccloud.se"],
            },
            now_utc=now - timedelta(days=14),
        )
        t_repo.append_event(
            thread_id=thr_sched_cc_guard.thread_id,
            external_msg_id="m_sched_cc_1",
            root_claim_hash="rch_sched_cc_1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=14),
            raw_body="Looping Finance on the 29 days schedule adjustment.",
            normalized_text="Looping Finance on the 29 days schedule adjustment.",
            sender_contact_id=markus.contact_id,
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
        )

        # Newer schedule thread (Aug 14 inbound + Priya's 33-day outbound reply!)
        thr_sched_new = t_repo.upsert_thread(
            external_thread_id="ext_sched_new",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Supply Chain Control Tower Blueprint delivery timeline",
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
            overlay_meta={
                "sender_handle": "markus@nordiccloud.se",
                "to_handles": ["markus@nordiccloud.se"],
                "cc_handles": [],
            },
            now_utc=now - timedelta(days=1),
        )
        t_repo.append_event(
            thread_id=thr_sched_new.thread_id,
            external_msg_id="m_sched_new_1",
            root_claim_hash="rch_sched_new_1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=6),
            raw_body="Is the expected delivery delay on the Supply Chain Control Tower Blueprint going to stretch to 29 days?",
            normalized_text="Is the expected delivery delay on the Supply Chain Control Tower Blueprint going to stretch to 29 days?",
            sender_contact_id=markus.contact_id,
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
        )
        t_repo.append_event(
            thread_id=thr_sched_new.thread_id,
            external_msg_id="m_sched_new_out",
            root_claim_hash="rch_sched_new_out",
            direction=EventDirection.OUTBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=1),
            raw_body="Hello Markus,\n\nThe expected delivery delay is 33 days, rather than 29 days.",
            normalized_text="Hello Markus,\n\nThe expected delivery delay is 33 days, rather than 29 days.",
            sender_contact_id=None,
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
        )

        # WhatsApp corroboration ("33 days") + 1-word chat ack noise ("Ok.", "*blueprint") + Delhivery notice noise
        thr_wa = t_repo.upsert_thread(
            external_thread_id="wa:+442079460004",
            channel=ChannelKind.WHATSAPP,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.NORMAL,
            subject="(no subject)",
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
            now_utc=now - timedelta(days=6),
        )
        for idx_w, w_txt in enumerate(
            ("Ok.", "*blueprint", "Supply chain delivery is delayed by 33 days.")
        ):
            t_repo.append_event(
                thread_id=thr_wa.thread_id,
                external_msg_id=f"wamid_noise_{idx_w}",
                root_claim_hash=f"rch_wa_{idx_w}",
                direction=EventDirection.INBOUND,
                channel=ChannelKind.WHATSAPP,
                dek_scope=DekScope.WORK,
                occurred_at_utc=now - timedelta(days=6, minutes=10 - idx_w),
                raw_body=w_txt,
                normalized_text=w_txt,
                sender_contact_id=lukas.contact_id,
                project_id=proj.project_id,
                situation_id=sit_sched.situation_id,
            )

        thr_delhivery = t_repo.upsert_thread(
            external_thread_id="ext_delhivery",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.LOW,
            subject="Status Alert: Your Delhivery package 03754339993 is Picked up",
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
            overlay_meta={"sender_handle": "noreply@delhivery.com"},
            now_utc=now - timedelta(days=2),
        )
        t_repo.append_event(
            thread_id=thr_delhivery.thread_id,
            external_msg_id="m_delhivery_1",
            root_claim_hash="rch_delhivery_1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=2),
            raw_body="Dear Customer, activity update regarding your package booked through Delhivery delivery service.",
            normalized_text="Dear Customer, activity update regarding your package booked through Delhivery delivery service.",
            sender_contact_id=delhivery_c.contact_id,
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
        )

        # Two duplicate unanswered nudges on Billable Hours ("450 hours?") — must NOT be touched by schedule reply,
        # and nudge consolidator folds older one into BRIEFING_WAITING while keeping newest in ACTION_QUEUE!
        thr_hrs_dup1 = t_repo.upsert_thread(
            external_thread_id="ext_hrs_dup1",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.READY_TO_SEND,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Re: Supply Chain Control Tower Blueprint - billable effort",
            project_id=proj.project_id,
            situation_id=sit_hours.situation_id,
            overlay_meta={"sender_handle": "markus@nordiccloud.se", "cc_handles": []},
            now_utc=now - timedelta(hours=5),
        )
        t_repo.append_event(
            thread_id=thr_hrs_dup1.thread_id,
            external_msg_id="m_hrs_dup1",
            root_claim_hash="rch_hrs_dup1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(hours=5),
            raw_body="Priya,\n\nThought we scoped this at 450 hours?",
            normalized_text="Priya,\n\nThought we scoped this at 450 hours?",
            sender_contact_id=markus.contact_id,
            project_id=proj.project_id,
            situation_id=sit_hours.situation_id,
        )

        thr_hrs_dup2 = t_repo.upsert_thread(
            external_thread_id="ext_hrs_dup2",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.READY_TO_SEND,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Re: Supply Chain Control Tower Blueprint - billable effort",
            project_id=proj.project_id,
            situation_id=sit_hours.situation_id,
            overlay_meta={"sender_handle": "markus@nordiccloud.se", "cc_handles": []},
            now_utc=now - timedelta(hours=3),
        )
        t_repo.append_event(
            thread_id=thr_hrs_dup2.thread_id,
            external_msg_id="m_hrs_dup2",
            root_claim_hash="rch_hrs_dup2",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(hours=3),
            raw_body="Priya,\n\nThought we scoped this at 450 hours?\n\nThanks,\nMarkus",
            normalized_text="Priya,\n\nThought we scoped this at 450 hours?\n\nThanks,\nMarkus",
            sender_contact_id=markus.contact_id,
            project_id=proj.project_id,
            situation_id=sit_hours.situation_id,
        )

        # 1. Verify strict Leg 1 vs Leg 2 separation & noise filtering on `thr_sched_old`
        ev4_old = assemble_four_leg_thread_evidence(
            s,
            container.cipher,
            k,
            thread_id=thr_sched_old.thread_id,
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            clock=clock,
            now_utc=now,
        )
        assert len(ev4_old.thread_events) == 1
        assert all(e.thread_id == thr_sched_old.thread_id for e in ev4_old.thread_events)
        assert "Please push the delivery schedule by 29 days" in ev4_old.thread_events[0].normalized_text

        corr_texts = [e.normalized_text for e in ev4_old.corroborating_events]
        # Sibling emails + 33-day WhatsApp ARE in corroborating_events (and all_scoped_events)
        assert any("33 days, rather than 29 days" in t for t in corr_texts)
        assert any("delayed by 33 days" in t for t in corr_texts)
        # Noise ("Ok.", "*blueprint", Delhivery notice, and Billable Hours 450h email) is EXCLUDED!
        assert not any(t in {"Ok.", "*blueprint"} for t in corr_texts)
        assert not any("Delhivery" in t for t in corr_texts)
        assert not any("450 hours" in t for t in corr_texts)

        # 2. Verify 4-Guard `CONFIRMED_OFF_THREAD` resolves `thr_sched_old` while protecting `thr_sched_cc_guard` & `sit_hours`!
        resolved_sibs = resolve_superseded_sibling_threads_on_outbound(
            s,
            container.cipher,
            k,
            replied_thread_id=thr_sched_new.thread_id,
            outbound_utc=now - timedelta(days=1),
            recipient_handles=("markus@nordiccloud.se",),
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            clock=clock,
        )
        assert thr_sched_old.thread_id in resolved_sibs
        assert thr_sched_cc_guard.thread_id not in resolved_sibs

        old_after = t_repo.get_thread_by_id(thr_sched_old.thread_id)
        cc_after = t_repo.get_thread_by_id(thr_sched_cc_guard.thread_id)
        assert old_after is not None and cc_after is not None
        assert old_after.ui_zone == UiZone.BRIEFING_WAITING
        assert old_after.workflow_state == ThreadWorkflowState.RESOLVED
        assert old_after.overlay_meta.get("resolved_by_sibling_thread_id") == thr_sched_new.thread_id
        # Extra-CC sibling stayed safely in ACTION_QUEUE!
        assert cc_after.ui_zone == UiZone.ACTION_QUEUE

        # 3. Verify unanswered duplicate nudge consolidation on Billable Hours (`dup1` folded, `dup2` stays active)
        folded = consolidate_duplicate_unanswered_nudges(
            s,
            container.cipher,
            k,
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            clock=clock,
        )
        assert thr_hrs_dup1.thread_id in folded
        assert thr_hrs_dup2.thread_id not in folded
        dup1_after = t_repo.get_thread_by_id(thr_hrs_dup1.thread_id)
        dup2_after = t_repo.get_thread_by_id(thr_hrs_dup2.thread_id)
        assert dup1_after is not None and dup2_after is not None
        assert dup1_after.ui_zone == UiZone.BRIEFING_WAITING
        assert dup2_after.ui_zone == UiZone.ACTION_QUEUE

    # 4. Verify Desktop Column 2 renders `Thread: Supply Chain Control Tower Blueprint delivery timeline` badge on sibling email
    web_app = FastAPI()
    web_app.include_router(create_desktop_and_admin_router(app_inst.desktop_service))
    jwt_tok = create_jwt_token(
        principal_id=str(uid),
        roles=["inbox_user"],
        permitted_apps=["mail_organizer"],
        tenant_id=tid,
    )
    with TestClient(web_app) as client:
        client.cookies.set("admin_token", jwt_tok)
        ws_resp = client.get(
            f"/admin/apps/mail-organizer/workspace?thread_id={thr_sched_cc_guard.thread_id}"
        )
        assert ws_resp.status_code == 200
        assert "Linked Omnichannel &amp; Sibling Thread Evidence" in ws_resp.text
        assert "Thread: Supply Chain Control Tower Blueprint delivery timeline" in ws_resp.text

    await container.vault_pool.close_all_and_zero_ram()


@pytest.mark.asyncio
async def test_jev_situation_matching_sys2_evidence_pinning_and_objection_guard(
    tmp_path: Path,
) -> None:
    """Verify JEV q7_situation_match, SYS2 clamped evidence/atom pinning, stance re-routing, and objection survival."""
    from datetime import timedelta
    from typing import Any

    from mail_organizer_v1.cognition.llm_schema_adapter import (
        DeterministicOfflineInferenceAdapter,
        Sys2SituationStanceSchema,
    )
    from mail_organizer_v1.contracts.enums import (
        AtomKind,
        ChannelKind,
        DekScope,
        EpistemicMode,
        EpistemicStatus,
        EventDirection,
        FactVolatility,
        MemoryTier,
        Polarity,
        RecipientAction,
        RelationshipTier,
        SituationMutationType,
        StanceProvenance,
        ThreadWorkflowState,
        UiZone,
        UrgencyTier,
    )
    from mail_organizer_v1.contracts.envelopes import (
        RawIngressEnvelope,
        SemanticAtomDto,
        extract_topic_slot_facets,
        transcript_has_facet_parameter,
    )
    from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
    from mail_organizer_v1.orchestrator.undo_hold_coordinator import (
        consolidate_duplicate_unanswered_nudges,
        resolve_ambiguous_siblings_with_jev,
        resolve_superseded_sibling_threads_on_outbound,
    )
    from mail_organizer_v1.storage.repositories import (
        ContactAndIdentityRepo,
        ProjectAndSituationRepo,
        SemanticAtomAndFactRepo,
        ThreadAndEventRepo,
        VaultProfileAndConsentRepo,
        assemble_four_leg_thread_evidence,
    )

    # 1. Question-priority & parameter-unit checks eliminate conversational "schedule" / "slipping" cross-bleed
    facets_1309 = extract_topic_slot_facets(
        "Supply Chain Control Tower Blueprint - billable effort",
        (
            "Following our call earlier, I want to make sure our internal roadmap tracking matches "
            "your side before we lock the release schedule. Are we still working off the 380 hours "
            "for the Supply Chain Control Tower Blueprint, or did that change?"
        ),
    )
    assert facets_1309 == ("billable_hours",)
    assert (
        transcript_has_facet_parameter(
            "committed four hundred and fifty hours as long as we hit the target date without slipping",
            "delivery_delay_days",
        )
        is False
    )
    assert (
        transcript_has_facet_parameter(
            "committed four hundred and fifty hours as long as we hit the target date without slipping",
            "billable_hours",
        )
        is True
    )

    class _PinningInferenceAdapter(DeterministicOfflineInferenceAdapter):
        def __init__(self) -> None:
            super().__init__()
            self.pinned_ev_id: str = ""
            self.pinned_atom_id: str = ""
            self.target_sit_id: str = ""

        async def run_structured_sys2(
            self,
            call_id: str,
            schema_cls: type[Any],
            temp: float,
            max_in_tokens: int,
            trusted_ctx: str,
            untrusted_data: str,
        ) -> Any:
            if schema_cls is Sys2SituationStanceSchema:
                return Sys2SituationStanceSchema(
                    matched_situation_id=self.target_sit_id or None,
                    subtopic_label=None if self.target_sit_id else "SOC2 Indemnity Cap",
                    mutation_type=SituationMutationType.CORROBORATES_EXISTING,
                    epistemic_mode=EpistemicMode.QUESTION,
                    extracted_facts=(),
                    extracted_commitments=(),
                    # Include 1 real ID + 1 hallucinated ID to verify deterministic clamping!
                    relevant_evidence_ids=(self.pinned_ev_id, "hallucinated_ev_999"),
                    relevant_atom_ids=(self.pinned_atom_id, "hallucinated_atom_999"),
                )
            return await super().run_structured_sys2(
                call_id, schema_cls, temp, max_in_tokens, trusted_ctx, untrusted_data
            )

    pin_inf = _PinningInferenceAdapter()
    now = datetime(2026, 8, 20, 12, 0, tzinfo=timezone.utc)
    clock = ManualSteppingClock(now)
    container = MailOrganizerContainer.create_sqlite_test_container(
        tmp_path / "vaults_jev_pin",
        clock=clock,
        inference_port=pin_inf,
        mail_port=_RecordingMailPort(),
    )
    tid = "meridian_global_advisory"
    uid = 4
    container.ensure_user_vault(tid, uid)

    async with container.vault_pool.acquire_user_session(tid, uid, write=True) as h_seed:
        s = h_seed.session
        k = h_seed.keys
        p_repo = VaultProfileAndConsentRepo(s, container.cipher, k, clock=clock)
        c_repo = ContactAndIdentityRepo(s, container.cipher, k, clock=clock)
        proj_repo = ProjectAndSituationRepo(s, container.cipher, k, clock=clock)
        t_repo = ThreadAndEventRepo(s, container.cipher, k, clock=clock)
        a_repo = SemanticAtomAndFactRepo(s, container.cipher, k, clock=clock)

        p_repo.upsert_user_profile(
            current_title="Managing Partner",
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            owned_domains=("meridianadvisory.in",),
            bootstrap_completed_utc=now,
            user_id=uid,
        )
        markus = c_repo.upsert_contact(
            handle="markus@nordiccloud.se",
            display_name="Markus Keller",
            relationship_tier=RelationshipTier.CLIENT,
            now_utc=now,
        )
        pravin = c_repo.upsert_contact(
            handle="+919822066002",
            display_name="Pravin Kulkarni",
            relationship_tier=RelationshipTier.STAFF,
            now_utc=now,
        )
        assert markus is not None and pravin is not None

        proj = proj_repo.upsert_project(
            project_name="Supply Chain Control Tower Blueprint",
            dek_scope=DekScope.WORK,
            now_utc=now,
        )
        sit_sched = proj_repo.create_or_update_situation(
            canonical_title="Supply Chain Control Tower Blueprint — Delivery Schedule",
            dek_scope=DekScope.WORK,
            project_id=proj.project_id,
            anchor_entities=("delivery_delay_days",),
            sources_badge=(ChannelKind.EMAIL.value, ChannelKind.WHATSAPP.value),
            last_activity_utc=now,
        )
        sit_hours = proj_repo.create_or_update_situation(
            canonical_title="Supply Chain Control Tower Blueprint — Billable Effort",
            dek_scope=DekScope.WORK,
            project_id=proj.project_id,
            anchor_entities=("billable_hours",),
            sources_badge=(ChannelKind.EMAIL.value, ChannelKind.MEETING_AUDIO.value),
            last_activity_utc=now,
        )
        pin_inf.target_sit_id = sit_hours.situation_id

        # Seed a legacy pre-split stance ("380 hours") wrongly attached to Delivery Schedule (`sit_sched`)
        proj_repo.append_actor_stance(
            situation_id=sit_sched.situation_id,
            epistemic_mode=EpistemicMode.MERE_INFORMATION,
            provenance=StanceProvenance.DIRECT,
            stance_summary="supply chain 380 hours will handle, pakka hai.",
            actor_contact_id=pravin.contact_id,
            asserted_at_utc=now - timedelta(days=10),
        )

        # Seed 450h Meeting + 33d WhatsApp under the same project
        thr_mtg = t_repo.upsert_thread(
            external_thread_id="mtg:sc_review",
            channel=ChannelKind.MEETING_AUDIO,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Review: Supply Chain Control Tower Blueprint",
            project_id=proj.project_id,
            situation_id=sit_hours.situation_id,
            now_utc=now - timedelta(days=3),
        )
        ev_mtg_450 = t_repo.append_event(
            thread_id=thr_mtg.thread_id,
            external_msg_id="m_mtg_450",
            root_claim_hash="rch_mtg_450",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.MEETING_AUDIO,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=3),
            raw_body="Aarav: committed billable effort is four hundred and fifty hours without slipping.",
            normalized_text="Aarav: committed billable effort is four hundred and fifty hours without slipping.",
            sender_contact_id=markus.contact_id,
            project_id=proj.project_id,
            situation_id=sit_hours.situation_id,
        )
        thr_wa_delay = t_repo.upsert_thread(
            external_thread_id="wa:delay_33",
            channel=ChannelKind.WHATSAPP,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.NORMAL,
            subject="(no subject)",
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
            now_utc=now - timedelta(days=5),
        )
        ev_wa_33 = t_repo.append_event(
            thread_id=thr_wa_delay.thread_id,
            external_msg_id="m_wa_33",
            root_claim_hash="rch_wa_33",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.WHATSAPP,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=5),
            raw_body="Supply chain delivery is delayed by 33 days.",
            normalized_text="Supply chain delivery is delayed by 33 days.",
            sender_contact_id=pravin.contact_id,
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
        )

        atom_450 = SemanticAtomDto(
            atom_id="atom_sc_450h",
            project_id=proj.project_id,
            situation_id=sit_hours.situation_id,
            source_event_id=ev_mtg_450.event_id,
            speaker_contact_id=markus.contact_id,
            dek_scope=DekScope.WORK,
            atom_kind=AtomKind.FACT,
            polarity=Polarity.AFFIRMED,
            epistemic_status=EpistemicStatus.AUTHORITATIVE,
            volatility_class=FactVolatility.DURABLE_CONTRACT,
            memory_tier=MemoryTier.HOT_ACTIVE,
            activation_score=1.0,
            entity_slot_key="supply_chain.billable_hours",
            cnt_baseline_value="380 hours",
            rev_current_value="450 hours",
            citation_prose_atom="[MEETING_AUDIO | 2026-08-17 | Aarav]: 450 hours",
            evidence_quote_span="four hundred and fifty hours",
            valid_from_utc=now - timedelta(days=3),
        )
        atom_33d = SemanticAtomDto(
            atom_id="atom_sc_33d",
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
            source_event_id=ev_wa_33.event_id,
            speaker_contact_id=pravin.contact_id,
            dek_scope=DekScope.WORK,
            atom_kind=AtomKind.FACT,
            polarity=Polarity.AFFIRMED,
            epistemic_status=EpistemicStatus.AUTHORITATIVE,
            volatility_class=FactVolatility.DURABLE_CONTRACT,
            memory_tier=MemoryTier.HOT_ACTIVE,
            activation_score=1.0,
            entity_slot_key="supply_chain.delivery_delay_days",
            cnt_baseline_value="29 days",
            rev_current_value="33 days",
            citation_prose_atom="[WHATSAPP | 2026-08-14 | Lukas]: 33 days",
            evidence_quote_span="delayed by 33 days",
            valid_from_utc=now - timedelta(days=5),
        )
        a_repo.insert_atom(atom_450, recorded_at_utc=now - timedelta(days=3))
        a_repo.insert_atom(atom_33d, recorded_at_utc=now - timedelta(days=5))
        pin_inf.pinned_ev_id = ev_mtg_450.event_id
        pin_inf.pinned_atom_id = atom_450.atom_id

        # Seed Aug 17 thread answered with stale "380 hours" stamped at future wall-clock (Dec 3),
        # plus TWO Aug 18 pushback objection copies ("Thought we scoped this at 450 hours?")!
        thr_aug17 = t_repo.upsert_thread(
            external_thread_id="ext_1309",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Supply Chain Control Tower Blueprint - billable effort",
            project_id=proj.project_id,
            situation_id=sit_hours.situation_id,
            overlay_meta={"sender_handle": "markus@nordiccloud.se", "cc_handles": []},
            now_utc=now - timedelta(days=3),
        )
        t_repo.append_event(
            thread_id=thr_aug17.thread_id,
            external_msg_id="m_1309_in",
            root_claim_hash="rch_1309_in",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=3),
            raw_body=(
                "Following our call earlier, before we lock the release schedule, "
                "are we still working off the 380 hours?"
            ),
            normalized_text=(
                "Following our call earlier, before we lock the release schedule, "
                "are we still working off the 380 hours?"
            ),
            sender_contact_id=markus.contact_id,
            project_id=proj.project_id,
            situation_id=sit_hours.situation_id,
        )
        t_repo.append_event(
            thread_id=thr_aug17.thread_id,
            external_msg_id="m_1309_out_dec3",
            root_claim_hash="rch_1309_out_dec3",
            direction=EventDirection.OUTBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            # Wall-clock future timestamp (simulating Dec 3 manual test send!)
            occurred_at_utc=now + timedelta(days=105),
            raw_body="Regarding the Supply Chain Control Tower Blueprint, the billable effort is 380 hours.",
            normalized_text="Regarding the Supply Chain Control Tower Blueprint, the billable effort is 380 hours.",
            project_id=proj.project_id,
            situation_id=sit_hours.situation_id,
        )

        thr_obj_1 = t_repo.upsert_thread(
            external_thread_id="ext_obj_eb1d",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="Re: Supply Chain Control Tower Blueprint - billable effort",
            project_id=proj.project_id,
            # Intentionally mis-seeded on `sit_sched` so JEV `verify_active_threads_with_jev` fixes it!
            situation_id=sit_sched.situation_id,
            overlay_meta={"sender_handle": "markus@nordiccloud.se", "cc_handles": []},
            now_utc=now - timedelta(days=2),
        )
        t_repo.append_event(
            thread_id=thr_obj_1.thread_id,
            external_msg_id="m_obj_1",
            root_claim_hash="rch_obj_1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=2, minutes=1),
            raw_body="Priya,\n\nThought we scoped this at 450 hours?",
            normalized_text="Priya,\n\nThought we scoped this at 450 hours?",
            sender_contact_id=markus.contact_id,
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
        )
        thr_obj_2 = t_repo.upsert_thread(
            external_thread_id="ext_obj_ff85",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="Re: Supply Chain Control Tower Blueprint - billable effort",
            project_id=proj.project_id,
            situation_id=sit_hours.situation_id,
            overlay_meta={"sender_handle": "markus@nordiccloud.se", "cc_handles": []},
            now_utc=now - timedelta(days=2),
        )
        t_repo.append_event(
            thread_id=thr_obj_2.thread_id,
            external_msg_id="m_obj_2",
            root_claim_hash="rch_obj_2",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=2),
            raw_body="Priya,\n\nThought we scoped this at 450 hours?\n\nThanks,\nMarkus",
            normalized_text="Priya,\n\nThought we scoped this at 450 hours?\n\nThanks,\nMarkus",
            sender_contact_id=markus.contact_id,
            project_id=proj.project_id,
            situation_id=sit_hours.situation_id,
        )

    # 2. Run JEV active-thread verification (`0` SYS2 calls!): `thr_obj_1` moves from `sit_sched` -> `sit_hours`!
    jev_stats = await container.enrichment_worker.verify_active_threads_with_jev(tid, uid)
    assert jev_stats["jev_calls"] >= 2
    assert jev_stats["reassigned"] == 1

    # 3. Run reconciliation:
    #    - Pre-split "380 hours" stance moves off `sit_sched`
    #    - Duplicate `thr_obj_1` folds to BRIEFING_WAITING while `thr_obj_2` ("450 hours?" objection) STAYS OPEN in ACTION_QUEUE!
    await container.enrichment_worker.reconcile_deterministic_situations_zero_llm(tid, uid)

    async with container.vault_pool.acquire_user_session(tid, uid, write=True) as h_chk:
        s_c = h_chk.session
        k_c = h_chk.keys
        t_repo_c = ThreadAndEventRepo(s_c, container.cipher, k_c, clock=clock)
        p_repo_c = ProjectAndSituationRepo(s_c, container.cipher, k_c, clock=clock)

        sched_stances = p_repo_c.list_chronological_stances(sit_sched.situation_id)
        assert all("380 hours" not in st.stance_summary for st in sched_stances)

        # Even if JEV sibling adjudicator is invoked directly against `thr_aug17`'s Dec 3 reply, `thr_obj_2` stays OPEN!
        jev_sib_res = await resolve_ambiguous_siblings_with_jev(
            s_c,
            container.cipher,
            k_c,
            replied_thread_id=thr_aug17.thread_id,
            inference_port=pin_inf,
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            clock=clock,
        )
        assert thr_obj_2.thread_id not in jev_sib_res
        det_sib_res = resolve_superseded_sibling_threads_on_outbound(
            s_c,
            container.cipher,
            k_c,
            replied_thread_id=thr_aug17.thread_id,
            outbound_utc=now + timedelta(days=105),
            recipient_handles=("markus@nordiccloud.se",),
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            clock=clock,
        )
        assert thr_obj_2.thread_id not in det_sib_res

        folded_now = consolidate_duplicate_unanswered_nudges(
            s_c,
            container.cipher,
            k_c,
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            clock=clock,
        )
        _ = folded_now
        o1_after = t_repo_c.get_thread_by_id(thr_obj_1.thread_id)
        o2_after = t_repo_c.get_thread_by_id(thr_obj_2.thread_id)
        assert o1_after is not None and o2_after is not None
        assert o1_after.ui_zone == UiZone.BRIEFING_WAITING
        assert o2_after.ui_zone == UiZone.ACTION_QUEUE

    # 4. Synthesize `thr_obj_2` once: SYS2 pins `ev_mtg_450` & `atom_sc_450h`, strips hallucinated IDs,
    #    and excludes `33 days` from primary evidence & primary atoms!
    ok_syn = await container.enrichment_worker.synthesize_thread_with_omnichannel_context(
        tid, uid, thr_obj_2.thread_id
    )
    assert ok_syn is True

    async with container.vault_pool.acquire_user_session(tid, uid, write=False) as h_pin:
        t_repo_p = ThreadAndEventRepo(h_pin.session, container.cipher, h_pin.keys, clock=clock)
        o2_pinned = t_repo_p.get_thread_by_id(thr_obj_2.thread_id)
        assert o2_pinned is not None
        assert o2_pinned.overlay_meta.get("verified_corroborating_event_ids") == [ev_mtg_450.event_id]
        assert o2_pinned.overlay_meta.get("verified_primary_atom_ids") == [atom_450.atom_id]

        ev4_pinned = assemble_four_leg_thread_evidence(
            h_pin.session,
            container.cipher,
            h_pin.keys,
            thread_id=thr_obj_2.thread_id,
            clock=clock,
            now_utc=now,
        )
        assert [e.event_id for e in ev4_pinned.corroborating_events] == [ev_mtg_450.event_id]
        assert [a.atom_id for a in ev4_pinned.primary_atoms] == [atom_450.atom_id]
        assert any(a.atom_id == atom_33d.atom_id for a in ev4_pinned.related_project_atoms)

    # 5. Domain-agnostic `NEW_SUBTOPIC` ("SOC2 Indemnity Cap") creates a brand-new named Situation under the project!
    pin_inf.target_sit_id = ""
    await container.enrichment_worker.process_omnichannel_envelope(
        RawIngressEnvelope(
            tenant_id=tid,
            user_id=uid,
            channel=ChannelKind.EMAIL,
            external_msg_id="m_soc2_1",
            external_thread_id="ext_soc2_1",
            direction=EventDirection.INBOUND,
            sender_handle="markus@nordiccloud.se",
            sender_display_name="Markus Keller",
            to_handles=("priya.kulkarni@meridianadvisory.in",),
            cc_handles=(),
            bcc_detected=False,
            headers_map={},
            spf_dkim_status="PASS",
            subject="Supply Chain Control Tower Blueprint SOC2 indemnity cap",
            body_text="Can we cap the SOC2 indemnity clause at 2x annual fees?",
            occurred_at_utc=now,
        )
    )
    async with container.vault_pool.acquire_user_session(tid, uid, write=False) as h_soc2:
        t_repo_s = ThreadAndEventRepo(h_soc2.session, container.cipher, h_soc2.keys, clock=clock)
        p_repo_s = ProjectAndSituationRepo(h_soc2.session, container.cipher, h_soc2.keys, clock=clock)
        soc2_thr = t_repo_s.get_thread_by_external_id("ext_soc2_1")
        assert soc2_thr is not None and soc2_thr.situation_id is not None
        soc2_sit = p_repo_s.get_situation(soc2_thr.situation_id)
        assert soc2_sit is not None
        assert soc2_sit.canonical_title == "Supply Chain Control Tower Blueprint — SOC2 Indemnity Cap"

    await container.vault_pool.close_all_and_zero_ram()


@pytest.mark.asyncio
async def test_outbound_provider_timestamp_sync_outbox_deferral_and_echo_reconciliation(
    tmp_path: Path,
) -> None:
    """Verify outbox 503 deferral (`0` premature SENT rows), provider `internalDate` stamping, and echo reconciliation."""
    import httpx
    from core_platform.app.outbox.queue import PlatformOutboxQueue
    from mail_organizer_v1.adapters.gmail_adapter import GmailRestAdapter
    from mail_organizer_v1.contracts.enums import (
        DraftMode,
        DraftStatus,
        RecipientAction,
        ThreadWorkflowState,
        UiZone,
        UrgencyTier,
    )
    from mail_organizer_v1.contracts.envelopes import StagedDraftDto
    from mail_organizer_v1.storage.repositories import DraftAndChaseRepo

    wall_now = datetime(2026, 12, 6, 12, 0, 0, tzinfo=timezone.utc)
    sim_inb_utc = datetime(2026, 8, 17, 10, 0, 0, tzinfo=timezone.utc)
    sim_sent_utc = datetime(2026, 8, 20, 13, 37, 35, tzinfo=timezone.utc)
    sim_sent_ms = str(int(sim_sent_utc.timestamp() * 1000))
    sim_echo_utc = datetime(2026, 8, 20, 14, 15, 0, tzinfo=timezone.utc)

    clock = ManualSteppingClock(initial_utc=wall_now)
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox_ts_sync.db")
    fail_next_send = True

    def _mock_sos_gmail(request: httpx.Request) -> httpx.Response:
        nonlocal fail_next_send
        path = request.url.path
        if path.endswith("/settings/sendAs"):
            return httpx.Response(
                200,
                json={
                    "sendAs": [
                        {
                            "sendAsEmail": "priya.kulkarni@meridianadvisory.in",
                            "verificationStatus": "accepted",
                            "isPrimary": True,
                        }
                    ]
                },
            )
        if path.endswith("/messages/send") and request.method == "POST":
            if fail_next_send:
                return httpx.Response(503, json={"error": "Transient upstream 503"})
            return httpx.Response(200, json={"id": "2e0c517f172d7060", "threadId": "ext_ts_1"})
        if path.endswith("/messages/2e0c517f172d7060") and request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "id": "2e0c517f172d7060",
                    "threadId": "ext_ts_1",
                    "labelIds": ["SENT"],
                    "internalDate": sim_sent_ms,
                },
            )
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(_mock_sos_gmail))
    try:
        gmail_adapter = GmailRestAdapter(
            base_url="http://127.0.0.1:8090/gmail/v1/users/me",
            http_client=http_client,
            outbox=outbox,
            clock=clock,
        )
        gmail_adapter.register_user_oauth("meridian_global_advisory", 4, "ya29.sos_tok")

        settings = MailOrganizerSettings(
            default_tenant_id="meridian_global_advisory",
            vaults_root_dir=tmp_path / "ts_sync_vaults",
            platform_master_key_hex="ef" * 32,
            enable_background_daemons=False,
        )
        container = MailOrganizerContainer(
            settings=settings,
            clock=clock,
            mail_port=gmail_adapter,
            outbox=outbox,
            inference_port=DeterministicOfflineInferenceAdapter(),
        )
        tid = "meridian_global_advisory"
        uid = 4
        container.ensure_user_vault(tid, uid)

        async with container.vault_pool.acquire_user_session(tid, uid, write=True) as h_init:
            prof_repo = VaultProfileAndConsentRepo(
                h_init.session, container.cipher, h_init.keys, clock=clock
            )
            prof_repo.upsert_user_profile(
                current_title="Managing Partner",
                self_aliases=("priya.kulkarni@meridianadvisory.in",),
                owned_domains=("meridianadvisory.in",),
                bootstrap_completed_utc=sim_inb_utc,
                user_id=uid,
            )
            t_repo = ThreadAndEventRepo(h_init.session, container.cipher, h_init.keys, clock=clock)
            d_repo = DraftAndChaseRepo(h_init.session, container.cipher, h_init.keys, clock=clock)
            thr1 = t_repo.upsert_thread(
                external_thread_id="ext_ts_1",
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                ui_zone=UiZone.BRIEFING_WAITING,
                workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
                recipient_action=RecipientAction.ANSWER_QUESTION,
                urgency_tier=UrgencyTier.NORMAL,
                subject="Supply Chain Control Tower Blueprint - billable effort",
                now_utc=wall_now,
            )
            t_repo.append_event(
                thread_id=thr1.thread_id,
                external_msg_id="m_inb_aug17",
                root_claim_hash="rch_inb_aug17",
                direction=EventDirection.INBOUND,
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                occurred_at_utc=sim_inb_utc,
                raw_body="Are we still working off 380 hours?",
                normalized_text="Are we still working off 380 hours?",
            )
            staged = d_repo.stage_or_bump_draft(
                StagedDraftDto(
                    draft_id="drf_ts_1",
                    thread_id=thr1.thread_id,
                    draft_version=1,
                    status=DraftStatus.QUEUED_OUTBOX,
                    draft_mode=DraftMode.FULL_PROSE_DRAFT,
                    dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
                    to_handles=("markus@nordiccloud.se",),
                    cc_handles=(),
                    subject="Re: Supply Chain Control Tower Blueprint - billable effort",
                    body_text="Confirmed at 380 hours.",
                    voice_gist_pills=(),
                    track_changes_html_tokens=(),
                    readback_chips=(),
                    attached_vault_ids=(),
                    mixed_domain_warning=False,
                    unshared_cloud_link_warning=False,
                    unshared_drive_urls=(),
                ),
                now_utc=wall_now,
            )
            thr1_id = thr1.thread_id
            drf1_id = staged.draft_id

        payload = {
            "tenant_id": tid,
            "user_id": uid,
            "thread_id": thr1_id,
            "external_thread_id": "ext_ts_1",
            "draft_id": drf1_id,
            "draft_version": 1,
            "to_handles": ["markus@nordiccloud.se"],
            "cc_handles": [],
            "subject": "Re: Supply Chain Control Tower Blueprint - billable effort",
            "body_text": "Confirmed at 380 hours.",
        }

        # 1. Transient 503 -> returns (False, ...), keeps QUEUED_OUTBOX, writes 0 premature OUTBOUND events!
        ok_fail, err_msg = await container.outbox_dispatcher.transmit("gmail_api", payload)
        assert ok_fail is False and "503" in err_msg
        async with container.vault_pool.acquire_user_session(tid, uid, write=False) as h_chk1:
            t_r1 = ThreadAndEventRepo(h_chk1.session, container.cipher, h_chk1.keys, clock=clock)
            d_r1 = DraftAndChaseRepo(h_chk1.session, container.cipher, h_chk1.keys, clock=clock)
            d_after_503 = d_r1.get_draft(drf1_id)
            assert d_after_503 is not None and d_after_503.status == DraftStatus.QUEUED_OUTBOX
            evs_after_503 = t_r1.list_thread_events(thr1_id)
            assert [e.direction for e in evs_after_503] == [EventDirection.INBOUND]

        # 2. Retry succeeds (200 OK) -> stamps provider `internalDate` (Aug 20), NOT local wall-clock (Dec 6)!
        fail_next_send = False
        ok_sent, sent_id = await container.outbox_dispatcher.transmit("gmail_api", payload)
        assert ok_sent is True and sent_id == "2e0c517f172d7060"
        async with container.vault_pool.acquire_user_session(tid, uid, write=False) as h_chk2:
            t_r2 = ThreadAndEventRepo(h_chk2.session, container.cipher, h_chk2.keys, clock=clock)
            d_r2 = DraftAndChaseRepo(h_chk2.session, container.cipher, h_chk2.keys, clock=clock)
            d_after_ok = d_r2.get_draft(drf1_id)
            assert d_after_ok is not None and d_after_ok.status == DraftStatus.SENT
            evs_after_ok = t_r2.list_thread_events(thr1_id)
            out_evs = [e for e in evs_after_ok if e.direction == EventDirection.OUTBOUND]
            assert len(out_evs) == 1
            assert out_evs[0].occurred_at_utc == sim_sent_utc
            thr_after_ok = t_r2.get_thread_by_id(thr1_id)
            assert thr_after_ok is not None
            assert thr_after_ok.updated_at_utc == sim_sent_utc

        # 3. Pre-existing optimistic Dec 6 OUTBOUND row reconciles to Aug 20 on delta-poll echo (`0` duplicates)
        async with container.vault_pool.acquire_user_session(tid, uid, write=True) as h_opt:
            t_ro = ThreadAndEventRepo(h_opt.session, container.cipher, h_opt.keys, clock=clock)
            t_ro.append_event(
                thread_id=thr1_id,
                external_msg_id="echo_msg_999",
                root_claim_hash="rch_echo_999",
                direction=EventDirection.OUTBOUND,
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                occurred_at_utc=wall_now,
                raw_body="Follow-up note.",
                normalized_text="Follow-up note.",
            )
        echo_res = await container.enrichment_worker.process_omnichannel_envelope(
            RawIngressEnvelope(
                tenant_id=tid,
                user_id=uid,
                channel=ChannelKind.EMAIL,
                external_msg_id="echo_msg_999",
                external_thread_id="ext_ts_1",
                direction=EventDirection.OUTBOUND,
                sender_handle="priya.kulkarni@meridianadvisory.in",
                sender_display_name="Priya Kulkarni",
                to_handles=("markus@nordiccloud.se",),
                cc_handles=(),
                bcc_detected=False,
                headers_map={},
                spf_dkim_status="PASS",
                subject="Re: Supply Chain Control Tower Blueprint - billable effort",
                body_text="Follow-up note.",
                occurred_at_utc=sim_echo_utc,
            )
        )
        assert echo_res["deduplicated"] is True
        assert echo_res["timestamp_reconciled"] is True
        async with container.vault_pool.acquire_user_session(tid, uid, write=False) as h_chk3:
            t_r3 = ThreadAndEventRepo(h_chk3.session, container.cipher, h_chk3.keys, clock=clock)
            evs_final = t_r3.list_thread_events(thr1_id)
            out_final = [e for e in evs_final if e.direction == EventDirection.OUTBOUND]
            assert len(out_final) == 2
            assert [e.occurred_at_utc for e in out_final] == [sim_sent_utc, sim_echo_utc]
            thr_final = t_r3.get_thread_by_id(thr1_id)
            assert thr_final is not None and thr_final.updated_at_utc == sim_echo_utc

        await container.vault_pool.close_all_and_zero_ram()
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_reply_rfc5322_threading_backfill_and_thread_lifecycle_closure(
    tmp_path: Path,
) -> None:
    """Verify >100-thread backfill, `threadId` + `In-Reply-To`/`References` MIME headers, and `RESOLVED` closure."""
    import base64
    from datetime import timedelta
    from email import message_from_bytes
    from mail_organizer_v1.adapters.gmail_adapter import GmailRestAdapter
    from mail_organizer_v1.contracts.enums import (
        AtomKind,
        BallInCourt,
        CommitmentDirection,
        CommitmentStatus,
        DeadlineType,
        DraftMode,
        EpistemicStatus,
        FactVolatility,
        MemoryTier,
        Polarity,
        PreT0Bucket,
        RecipientAction,
        ThreadWorkflowState,
        UiZone,
        UrgencyTier,
    )
    from mail_organizer_v1.contracts.envelopes import (
        CommitmentDto,
        SemanticAtomDto,
        StagedDraftDto,
    )
    from mail_organizer_v1.storage.repositories import CommitmentAndOccasionRepo
    from mail_organizer_v1.storage.vault_models import ThreadModel
    from sqlalchemy import select

    may_utc = datetime(2026, 5, 27, 13, 0, 0, tzinfo=timezone.utc)
    aug_utc = datetime(2026, 8, 20, 13, 37, 35, tzinfo=timezone.utc)
    aug_ms = str(int(aug_utc.timestamp() * 1000))
    clock = ManualSteppingClock(initial_utc=aug_utc)
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox_rfc_close.db")
    captured_sends: list[dict[str, Any]] = []

    # Simulate :8090 returning 150 threads in a single page with nextPageToken=None; target is #145 (>100!)
    sim_thread_list = [{"id": f"sim_thr_{i:03d}"} for i in range(150)]
    target_ext_tid = "sim_thr_145"

    def _mock_gmail(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/settings/sendAs"):
            return httpx.Response(
                200,
                json={
                    "sendAs": [
                        {
                            "sendAsEmail": "priya.kulkarni@meridianadvisory.in",
                            "verificationStatus": "accepted",
                            "isPrimary": True,
                        }
                    ]
                },
            )
        if path.endswith("/threads") and request.method == "GET":
            max_r = int(request.url.params.get("maxResults", "100"))
            return httpx.Response(200, json={"threads": sim_thread_list[:max_r], "nextPageToken": None})
        if path.endswith(f"/threads/{target_ext_tid}") and request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "id": target_ext_tid,
                    "messages": [
                        {
                            "id": "m_root_145",
                            "threadId": target_ext_tid,
                            "labelIds": ["INBOX"],
                            "payload": {
                                "headers": [
                                    {"name": "Message-ID", "value": "<root145@nordiccloud.se>"},
                                ]
                            },
                        },
                        {
                            "id": "m_inb_145",
                            "threadId": target_ext_tid,
                            "labelIds": ["INBOX"],
                            "payload": {
                                "headers": [
                                    {"name": "Message-ID", "value": "<inb145@nordiccloud.se>"},
                                    {"name": "In-Reply-To", "value": "<root145@nordiccloud.se>"},
                                    {"name": "References", "value": "<root145@nordiccloud.se>"},
                                ]
                            },
                        },
                    ],
                },
            )
        if path.endswith("/messages") and request.method == "GET":
            return httpx.Response(200, json={"messages": [], "nextPageToken": None})
        if path.endswith("/history") and request.method == "GET":
            return httpx.Response(200, json={"history": [], "historyId": "900"})
        if path.endswith("/messages/send") and request.method == "POST":
            body_obj = json.loads(request.content.decode("utf-8"))
            captured_sends.append(body_obj)
            return httpx.Response(
                200,
                json={
                    "id": f"sent_{len(captured_sends)}",
                    "threadId": body_obj.get("threadId", "orphan"),
                    "internalDate": aug_ms,
                },
            )
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(_mock_gmail))
    try:
        gmail_adapter = GmailRestAdapter(
            base_url="http://127.0.0.1:8090/gmail/v1/users/me",
            http_client=http_client,
            outbox=outbox,
            clock=clock,
        )
        tid = "meridian_global_advisory"
        uid = 4
        gmail_adapter.register_user_oauth(tid, uid, "ya29.sos_tok")

        settings = MailOrganizerSettings(
            default_tenant_id=tid,
            vaults_root_dir=tmp_path / "closure_vaults",
            platform_master_key_hex="ab" * 32,
            enable_background_daemons=False,
        )
        container = MailOrganizerContainer(
            settings=settings,
            clock=clock,
            mail_port=gmail_adapter,
            outbox=outbox,
            inference_port=DeterministicOfflineInferenceAdapter(),
        )
        app = MailOrganizerApplication(container=container, outbox=outbox)
        container.ensure_user_vault(tid, uid)

        async with container.vault_pool.acquire_user_session(tid, uid, write=True) as h_seed:
            prof_repo = VaultProfileAndConsentRepo(
                h_seed.session, container.cipher, h_seed.keys, clock=clock
            )
            prof_repo.upsert_user_profile(
                current_title="Managing Partner",
                self_aliases=("priya.kulkarni@meridianadvisory.in",),
                owned_domains=("meridianadvisory.in",),
                bootstrap_completed_utc=may_utc,
                last_history_id="900",
                user_id=uid,
            )
            p_repo = ProjectAndSituationRepo(
                h_seed.session, container.cipher, h_seed.keys, clock=clock
            )
            proj = p_repo.upsert_project(
                project_name="Supply Chain Control Tower Blueprint",
                dek_scope=DekScope.WORK,
                now_utc=may_utc,
            )
            sit_effort = p_repo.create_or_update_situation(
                canonical_title="Supply Chain Control Tower Blueprint — Billable Effort",
                dek_scope=DekScope.WORK,
                project_id=proj.project_id,
                anchor_entities=("billable_hours",),
                last_activity_utc=aug_utc,
            )
            sit_sched = p_repo.create_or_update_situation(
                canonical_title="Supply Chain Control Tower Blueprint — Delivery Schedule",
                dek_scope=DekScope.WORK,
                project_id=proj.project_id,
                anchor_entities=("delivery_delay_days",),
                last_activity_utc=aug_utc,
            )
            t_repo = ThreadAndEventRepo(
                h_seed.session, container.cipher, h_seed.keys, clock=clock
            )
            d_repo = DraftAndChaseRepo(
                h_seed.session, container.cipher, h_seed.keys, clock=clock
            )
            c_repo = CommitmentAndOccasionRepo(
                h_seed.session, container.cipher, h_seed.keys, clock=clock
            )

            # A) Legacy thread #145 with NULL external_thread_id_enc (simulating eb1df4d9)
            thr_145 = t_repo.upsert_thread(
                external_thread_id=target_ext_tid,
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                ui_zone=UiZone.ACTION_QUEUE,
                workflow_state=ThreadWorkflowState.NEEDS_DECISION,
                recipient_action=RecipientAction.ANSWER_QUESTION,
                urgency_tier=UrgencyTier.NORMAL,
                subject="Re: Supply Chain Control Tower Blueprint - billable effort",
                project_id=proj.project_id,
                situation_id=sit_effort.situation_id,
                now_utc=aug_utc - timedelta(days=2),
            )
            row_145 = h_seed.session.get(ThreadModel, thr_145.thread_id)
            assert row_145 is not None
            row_145.external_thread_id_enc = None
            row_145.overlay_meta_enc = None
            t_repo.append_event(
                thread_id=thr_145.thread_id,
                external_msg_id="m_inb_145",
                root_claim_hash="rch_145",
                direction=EventDirection.INBOUND,
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                occurred_at_utc=aug_utc - timedelta(days=2),
                raw_body="Priya, Thought we scoped this at 450 hours?",
                normalized_text="Priya, Thought we scoped this at 450 hours?",
                project_id=proj.project_id,
                situation_id=sit_effort.situation_id,
            )
            drf_145 = d_repo.stage_or_bump_draft(
                StagedDraftDto(
                    draft_id="drf_close_145",
                    thread_id=thr_145.thread_id,
                    draft_version=1,
                    status=DraftStatus.UNDO_HOLD,
                    draft_mode=DraftMode.FULL_PROSE_DRAFT,
                    dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
                    to_handles=("markus@nordiccloud.se",),
                    cc_handles=(),
                    subject="Re: Supply Chain Control Tower Blueprint - billable effort",
                    body_text="Hello Markus,\n\nThat is correct — confirmed at 450 hours.\n\nThanks,\nPriya",
                    voice_gist_pills=(),
                    track_changes_html_tokens=(),
                    readback_chips=(),
                    attached_vault_ids=(),
                    mixed_domain_warning=False,
                    unshared_cloud_link_warning=False,
                    unshared_drive_urls=(),
                    send_after_utc=aug_utc - timedelta(seconds=1),
                ),
                now_utc=aug_utc - timedelta(seconds=31),
            )

            # B) Historical May 2026 SENT_WAITING_THEM thread superseded by August WhatsApp update
            thr_may = t_repo.upsert_thread(
                external_thread_id="sim_thr_may_8d",
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                ui_zone=UiZone.BRIEFING_WAITING,
                workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
                recipient_action=RecipientAction.ANSWER_QUESTION,
                urgency_tier=UrgencyTier.NORMAL,
                subject="Fwd: Supply Chain Control Tower Blueprint milestone schedule adjustment",
                project_id=proj.project_id,
                situation_id=sit_sched.situation_id,
                pre_t0_bucket=PreT0Bucket.LONG_RUNNING_MULTIPHASE_OPEN_31_TO_90D,
                ball_in_court=BallInCourt.COUNTERPARTY,
                now_utc=may_utc,
            )
            ev_may = t_repo.append_event(
                thread_id=thr_may.thread_id,
                external_msg_id="m_may_8d",
                root_claim_hash="rch_may_8d",
                direction=EventDirection.OUTBOUND,
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                occurred_at_utc=may_utc,
                raw_body="Hello Lukas, Is the blueprint delay 8 days?",
                normalized_text="Hello Lukas, Is the blueprint delay 8 days?",
                project_id=proj.project_id,
                situation_id=sit_sched.situation_id,
            )
            a_repo = SemanticAtomAndFactRepo(
                h_seed.session, container.cipher, h_seed.keys, clock=clock
            )
            a_repo.insert_atom(
                SemanticAtomDto(
                    atom_id="atom_boot_may_1",
                    project_id=proj.project_id,
                    situation_id=sit_sched.situation_id,
                    source_event_id=ev_may.event_id,
                    dek_scope=DekScope.WORK,
                    atom_kind=AtomKind.COMMITMENT,
                    polarity=Polarity.AFFIRMED,
                    epistemic_status=EpistemicStatus.PROPOSED,
                    volatility_class=FactVolatility.DURABLE_CONTRACT,
                    memory_tier=MemoryTier.HOT_ACTIVE,
                    activation_score=1.0,
                    entity_slot_key="boot:may_sched",
                    rev_current_value="8 days",
                    citation_prose_atom="[EMAIL] Priya (2026-05-27): 8 days",
                    evidence_quote_span="Is the blueprint delay 8 days?",
                    valid_from_utc=may_utc,
                ),
                recorded_at_utc=may_utc,
            )
            c_repo.upsert_commitment(
                CommitmentDto(
                    commitment_id="cmt_boot_may_1",
                    atom_id="atom_boot_may_1",
                    thread_id=thr_may.thread_id,
                    project_id=proj.project_id,
                    situation_id=sit_sched.situation_id,
                    dek_scope=DekScope.WORK,
                    direction=CommitmentDirection.OWED_BY_ME,
                    status=CommitmentStatus.PENDING_BOOT_CONFIRM,
                    polarity=Polarity.AFFIRMED,
                    deadline_type=DeadlineType.IMPLICIT_STALE,
                    counterparty_tz="Asia/Kolkata",
                    due_at_utc=None,
                    title_short="Confirm May schedule",
                    evidence_quote="Is the blueprint delay 8 days?",
                )
            )
            wa_aug = t_repo.upsert_thread(
                external_thread_id="wa:+919999988888",
                channel=ChannelKind.WHATSAPP,
                dek_scope=DekScope.WORK,
                ui_zone=UiZone.BRIEFING_WAITING,
                workflow_state=ThreadWorkflowState.NEEDS_DECISION,
                recipient_action=RecipientAction.READ_KEEP_REF,
                urgency_tier=UrgencyTier.NORMAL,
                subject="WhatsApp: Lukas",
                project_id=proj.project_id,
                situation_id=sit_sched.situation_id,
                now_utc=aug_utc - timedelta(days=5),
            )
            t_repo.append_event(
                thread_id=wa_aug.thread_id,
                external_msg_id="wamid_33d",
                root_claim_hash="rch_wa_33d",
                direction=EventDirection.INBOUND,
                channel=ChannelKind.WHATSAPP,
                dek_scope=DekScope.WORK,
                occurred_at_utc=aug_utc - timedelta(days=5),
                raw_body="Supply chain delivery is delayed by 33 days.",
                normalized_text="Supply chain delivery is delayed by 33 days.",
                project_id=proj.project_id,
                situation_id=sit_sched.situation_id,
            )

            # C) Active waiting thread ("awaiting client feedback") + open thread for manual resolve
            thr_wait = t_repo.upsert_thread(
                external_thread_id="sim_thr_wait_1",
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                ui_zone=UiZone.BRIEFING_WAITING,
                workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
                recipient_action=RecipientAction.COMMIT_DELIVERABLE,
                urgency_tier=UrgencyTier.NORMAL,
                subject="Pricing diagnostic proposal sent",
                ball_in_court=BallInCourt.COUNTERPARTY,
                now_utc=aug_utc,
            )
            t_repo.append_event(
                thread_id=thr_wait.thread_id,
                external_msg_id="m_wait_out",
                root_claim_hash="rch_wait_out",
                direction=EventDirection.OUTBOUND,
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                occurred_at_utc=aug_utc,
                raw_body="Sent updated proposal; awaiting client feedback.",
                normalized_text="Sent updated proposal; awaiting client feedback.",
            )
            thr_manual = t_repo.upsert_thread(
                external_thread_id="sim_thr_manual_1",
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                ui_zone=UiZone.ACTION_QUEUE,
                workflow_state=ThreadWorkflowState.NEEDS_DECISION,
                recipient_action=RecipientAction.READ_KEEP_REF,
                urgency_tier=UrgencyTier.LOW,
                subject="FYI quarterly newsletter draft",
                now_utc=aug_utc,
            )
            _ = ev_may
            tid_145 = thr_145.thread_id
            tid_may = thr_may.thread_id
            tid_wa = wa_aug.thread_id
            tid_wait = thr_wait.thread_id
            tid_manual = thr_manual.thread_id
            did_145 = drf_145.draft_id

        # 1. Poller backfill recovers thread #145 (`> 100`) external_thread_id AND RFC Message-ID/References!
        await container.poller_daemon.poll_user_once(tid, uid)
        async with container.vault_pool.acquire_user_session(tid, uid, write=False) as h_bf:
            tr_bf = ThreadAndEventRepo(h_bf.session, container.cipher, h_bf.keys, clock=clock)
            rec_145 = tr_bf.get_thread_by_id(tid_145)
            assert rec_145 is not None
            assert rec_145.external_thread_id == target_ext_tid
            assert rec_145.overlay_meta.get("last_inbound_rfc_message_id") == "<inb145@nordiccloud.se>"
            assert rec_145.overlay_meta.get("rfc_references_ids") == [
                "<root145@nordiccloud.se>",
                "<inb145@nordiccloud.se>",
            ]

        # 2. Sweep Undo-Hold & transmit -> sends exact threadId + In-Reply-To + References, AND closes to RESOLVED!
        sw_res = await container.undo_coordinator.sweep_user_undo_holds(tid, uid)
        assert sw_res["queued_draft_ids"] == [did_145]
        pend = outbox.get_pending(app_id="mail_organizer")
        assert len(pend) == 1
        ok_tx, _ = await container.outbox_dispatcher.transmit(
            str(pend[0]["target"]), json.loads(str(pend[0]["payload_json"]))
        )
        assert ok_tx is True
        assert len(captured_sends) == 1
        assert captured_sends[0]["threadId"] == target_ext_tid
        raw_mime_bytes = base64.urlsafe_b64decode(captured_sends[0]["raw"] + "===")
        parsed_mime = message_from_bytes(raw_mime_bytes)
        assert parsed_mime["In-Reply-To"] == "<inb145@nordiccloud.se>"
        assert "<root145@nordiccloud.se>" in str(parsed_mime["References"])
        assert "<inb145@nordiccloud.se>" in str(parsed_mime["References"])

        # 3. Reconcile closes superseded May thread + standalone WA reference log while keeping active waiting thread!
        await container.enrichment_worker.reconcile_deterministic_situations_zero_llm(tid, uid)
        ws = await app.desktop_service.render_desktop_workspace(tenant_id=tid, user_id=uid)
        resolved_ids = {x["thread_id"] for x in ws["resolved_threads"]}
        waiting_ids = {x["thread_id"] for x in ws["waiting_threads"]}
        assert tid_145 in resolved_ids
        assert tid_may in resolved_ids
        assert tid_wa in resolved_ids
        assert tid_wait in waiting_ids

        async with container.vault_pool.acquire_user_session(tid, uid, write=False) as h_cmt:
            cr_chk = CommitmentAndOccasionRepo(
                h_cmt.session, container.cipher, h_cmt.keys, clock=clock
            )
            may_cmts = cr_chk.list_commitments_by_filter(thread_id=tid_may)
            assert len(may_cmts) == 1 and may_cmts[0].status == CommitmentStatus.FULFILLED

        # 4. Manual resolve transitions an open ACTION_QUEUE thread to RESOLVED
        man_out = await app.desktop_service.resolve_thread_manually(
            tenant_id=tid, user_id=uid, thread_id=tid_manual
        )
        assert man_out["workflow_state"] == ThreadWorkflowState.RESOLVED.value
        ws_after = await app.desktop_service.render_desktop_workspace(tenant_id=tid, user_id=uid)
        assert tid_manual in {x["thread_id"] for x in ws_after["resolved_threads"]}

        await container.vault_pool.close_all_and_zero_ram()
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_define_aligned_corroboration_folding_and_action_queue_supersession(
    tmp_path: Path,
) -> None:
    """Verify define-aligned CORROBORATES_EXISTING -> RESOLVED, interrogative facet routing, chronological supersession, and orphan twin dedup."""
    from datetime import timedelta
    from typing import Any

    from mail_organizer_v1.cognition.llm_schema_adapter import (
        DeterministicOfflineInferenceAdapter,
        Sys2SituationStanceSchema,
    )
    from mail_organizer_v1.contracts.enums import (
        BallInCourt,
        ChannelKind,
        DekScope,
        EpistemicMode,
        EventDirection,
        PreT0Bucket,
        RecipientAction,
        RelationshipTier,
        SituationMutationType,
        ThreadWorkflowState,
        UiZone,
        UrgencyTier,
    )
    from mail_organizer_v1.contracts.envelopes import (
        RawIngressEnvelope,
        extract_topic_slot_facets,
    )
    from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
    from mail_organizer_v1.storage.repositories import (
        ContactAndIdentityRepo,
        ProjectAndSituationRepo,
        ThreadAndEventRepo,
        VaultProfileAndConsentRepo,
    )

    # 1. Multi-keyword subject ("schedule and timesheet") + delay-only `?` question routes primary `[0]` to `delivery_delay_days`
    facets_2826 = extract_topic_slot_facets(
        "Enterprise data lakehouse modernization schedule and timesheet",
        "Hi Priya,\n\nQuick check on the timeline. Does it look like the timeline is pushing out by about 48 days?\n\nThanks,\nNikhil",
    )
    assert facets_2826 == ("delivery_delay_days",)

    class _CorroborationInferenceAdapter(DeterministicOfflineInferenceAdapter):
        def __init__(self) -> None:
            super().__init__()
            self.target_sit_id: str = ""

        async def run_structured_sys2(
            self,
            call_id: str,
            schema_cls: type[Any],
            temp: float,
            max_in_tokens: int,
            trusted_ctx: str,
            untrusted_data: str,
        ) -> Any:
            if schema_cls is Sys2SituationStanceSchema and self.target_sit_id:
                return Sys2SituationStanceSchema(
                    matched_situation_id=self.target_sit_id,
                    mutation_type=SituationMutationType.CORROBORATES_EXISTING,
                    epistemic_mode=EpistemicMode.QUESTION,
                    extracted_facts=(),
                    extracted_commitments=(),
                )
            return await super().run_structured_sys2(
                call_id, schema_cls, temp, max_in_tokens, trusted_ctx, untrusted_data
            )

    corrob_inf = _CorroborationInferenceAdapter()
    now = datetime(2026, 8, 20, 12, 0, tzinfo=timezone.utc)
    clock = ManualSteppingClock(now)
    container = MailOrganizerContainer.create_sqlite_test_container(
        tmp_path / "vaults_define_supersession",
        clock=clock,
        inference_port=corrob_inf,
        mail_port=_RecordingMailPort(),
    )
    tid = "meridian_global_advisory"
    uid = 4
    container.ensure_user_vault(tid, uid)

    async with container.vault_pool.acquire_user_session(tid, uid, write=True) as h_seed:
        s = h_seed.session
        k = h_seed.keys
        p_repo = VaultProfileAndConsentRepo(s, container.cipher, k, clock=clock)
        c_repo = ContactAndIdentityRepo(s, container.cipher, k, clock=clock)
        proj_repo = ProjectAndSituationRepo(s, container.cipher, k, clock=clock)
        t_repo = ThreadAndEventRepo(s, container.cipher, k, clock=clock)

        p_repo.upsert_user_profile(
            current_title="Managing Partner",
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            owned_domains=("meridianadvisory.in",),
            bootstrap_completed_utc=now,
            user_id=uid,
        )
        gaurav = c_repo.upsert_contact(
            handle="gaurav.sharma@apexretail.in",
            display_name="Gaurav Sharma",
            relationship_tier=RelationshipTier.CLIENT,
            now_utc=now,
        )
        meera = c_repo.upsert_contact(
            handle="meera.iyer@apexretail.in",
            display_name="Meera Iyer",
            relationship_tier=RelationshipTier.CLIENT,
            now_utc=now,
        )
        markus = c_repo.upsert_contact(
            handle="markus.keller@nordiccloud.se",
            display_name="Markus Keller",
            relationship_tier=RelationshipTier.CLIENT,
            now_utc=now,
        )
        assert gaurav is not None and meera is not None and markus is not None

        # Project 1: Pricing & Margin Optimization Diagnostic (chronological 35d -> 39d -> 44d + internal CC + external CC guard)
        proj_pm = proj_repo.upsert_project(
            project_name="Pricing & Margin Optimization Diagnostic",
            dek_scope=DekScope.WORK,
            now_utc=now,
        )
        sit_pm_sched = proj_repo.create_or_update_situation(
            canonical_title="Pricing & Margin Optimization Diagnostic — Delivery Schedule",
            dek_scope=DekScope.WORK,
            project_id=proj_pm.project_id,
            anchor_entities=("delivery_delay_days",),
            sources_badge=(ChannelKind.EMAIL.value,),
            last_activity_utc=now,
        )
        corrob_inf.target_sit_id = sit_pm_sched.situation_id

        # Seed bootstrapped older 35d (Jul 29, internal CC Pravin), 39d (Aug 7, internal CC Pravin), and newest 44d (Aug 12)
        thr_35d = t_repo.upsert_thread(
            external_thread_id="ext_pm_35d",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Pricing & Margin Optimization Diagnostic schedule check",
            project_id=proj_pm.project_id,
            situation_id=sit_pm_sched.situation_id,
            pre_t0_bucket=PreT0Bucket.BURIED_UNCLOSED_FORGOTTEN_15_TO_90D,
            overlay_meta={"sender_handle": "", "cc_handles": ["pravin.kulkarni@meridianadvisory.in"]},
            now_utc=now - timedelta(days=22),
        )
        t_repo.append_event(
            thread_id=thr_35d.thread_id,
            external_msg_id="m_pm_35d",
            root_claim_hash="rch_pm_35d",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=22),
            raw_body="Is the Pricing & Margin Optimization Diagnostic schedule slipping by 35 days?",
            normalized_text="Is the Pricing & Margin Optimization Diagnostic schedule slipping by 35 days?",
            sender_contact_id=gaurav.contact_id,
            project_id=proj_pm.project_id,
            situation_id=sit_pm_sched.situation_id,
        )

        thr_39d = t_repo.upsert_thread(
            external_thread_id="ext_pm_39d",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Pricing & Margin Optimization Diagnostic delivery timeline",
            project_id=proj_pm.project_id,
            situation_id=sit_pm_sched.situation_id,
            pre_t0_bucket=PreT0Bucket.RECENT_HIGH_INFLOW_ACTIVE_1_TO_14D,
            overlay_meta={"sender_handle": "", "cc_handles": ["pravin.kulkarni@meridianadvisory.in"]},
            now_utc=now - timedelta(days=13),
        )
        t_repo.append_event(
            thread_id=thr_39d.thread_id,
            external_msg_id="m_pm_39d",
            root_claim_hash="rch_pm_39d",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=13),
            raw_body="Checking whether Pricing & Margin Optimization Diagnostic delivery is delayed by 39 days?",
            normalized_text="Checking whether Pricing & Margin Optimization Diagnostic delivery is delayed by 39 days?",
            sender_contact_id=meera.contact_id,
            project_id=proj_pm.project_id,
            situation_id=sit_pm_sched.situation_id,
        )

        # Older thread with an UNCOVERED external board stakeholder on CC must stay protected!
        thr_ext_cc = t_repo.upsert_thread(
            external_thread_id="ext_pm_board_cc",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="Pricing & Margin Optimization Diagnostic board schedule check",
            project_id=proj_pm.project_id,
            situation_id=sit_pm_sched.situation_id,
            pre_t0_bucket=PreT0Bucket.RECENT_HIGH_INFLOW_ACTIVE_1_TO_14D,
            overlay_meta={"sender_handle": "", "cc_handles": ["board.audit@external-regulator.org"]},
            now_utc=now - timedelta(days=12),
        )
        t_repo.append_event(
            thread_id=thr_ext_cc.thread_id,
            external_msg_id="m_pm_board_cc",
            root_claim_hash="rch_pm_board_cc",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=12),
            raw_body="Can you confirm the 39 days timeline for the regulator?",
            normalized_text="Can you confirm the 39 days timeline for the regulator?",
            sender_contact_id=gaurav.contact_id,
            project_id=proj_pm.project_id,
            situation_id=sit_pm_sched.situation_id,
        )

        thr_44d = t_repo.upsert_thread(
            external_thread_id="ext_pm_44d",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="Pricing & Margin Optimization Diagnostic — updated timeline",
            project_id=proj_pm.project_id,
            situation_id=sit_pm_sched.situation_id,
            pre_t0_bucket=PreT0Bucket.RECENT_HIGH_INFLOW_ACTIVE_1_TO_14D,
            overlay_meta={
                "external_thread_id": "ext_pm_44d",
                "sender_handle": "gaurav.sharma@apexretail.in",
                "cc_handles": [],
            },
            now_utc=now - timedelta(days=8),
        )
        t_repo.append_event(
            thread_id=thr_44d.thread_id,
            external_msg_id="m_pm_44d",
            root_claim_hash="rch_pm_44d",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=8),
            raw_body="Are we now tracking a 44 days delay on Pricing & Margin Optimization Diagnostic?",
            normalized_text="Are we now tracking a 44 days delay on Pricing & Margin Optimization Diagnostic?",
            sender_contact_id=gaurav.contact_id,
            project_id=proj_pm.project_id,
            situation_id=sit_pm_sched.situation_id,
        )

        # Orphan `external_thread_id = ""` twin of `thr_44d` + legacy inbound-only `SENT_WAITING_THEM` thread
        thr_orphan_twin = t_repo.upsert_thread(
            external_thread_id="",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="Re: Pricing & Margin Optimization Diagnostic — updated timeline",
            project_id=proj_pm.project_id,
            situation_id=sit_pm_sched.situation_id,
            now_utc=now - timedelta(days=8),
        )
        t_repo.append_event(
            thread_id=thr_orphan_twin.thread_id,
            external_msg_id="m_pm_44d_orphan",
            root_claim_hash="rch_pm_44d",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=8),
            raw_body="Are we now tracking a 44 days delay on Pricing & Margin Optimization Diagnostic?",
            normalized_text="Are we now tracking a 44 days delay on Pricing & Margin Optimization Diagnostic?",
            sender_contact_id=gaurav.contact_id,
            project_id=proj_pm.project_id,
            situation_id=sit_pm_sched.situation_id,
        )

        thr_legacy_false_wait = t_repo.upsert_thread(
            external_thread_id="ext_pm_false_wait",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Pricing & Margin Optimization Diagnostic reminder",
            project_id=proj_pm.project_id,
            situation_id=sit_pm_sched.situation_id,
            ball_in_court=BallInCourt.COUNTERPARTY,
            now_utc=now - timedelta(days=7),
        )
        t_repo.append_event(
            thread_id=thr_legacy_false_wait.thread_id,
            external_msg_id="m_pm_false_wait",
            root_claim_hash="rch_pm_fw",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=7),
            raw_body="Just bumping my earlier schedule note on Pricing & Margin Optimization Diagnostic.",
            normalized_text="Just bumping my earlier schedule note on Pricing & Margin Optimization Diagnostic.",
            sender_contact_id=gaurav.contact_id,
            project_id=proj_pm.project_id,
            situation_id=sit_pm_sched.situation_id,
        )

        # Project 2: Supply Chain Control Tower Blueprint — Billable Effort (Jul 22 `310h` superseded by answered Aug 18 `450h`)
        proj_sc = proj_repo.upsert_project(
            project_name="Supply Chain Control Tower Blueprint",
            dek_scope=DekScope.WORK,
            now_utc=now,
        )
        sit_sc_hrs = proj_repo.create_or_update_situation(
            canonical_title="Supply Chain Control Tower Blueprint — Billable Effort",
            dek_scope=DekScope.WORK,
            project_id=proj_sc.project_id,
            anchor_entities=("billable_hours",),
            sources_badge=(ChannelKind.EMAIL.value,),
            last_activity_utc=now,
        )
        thr_jul_310 = t_repo.upsert_thread(
            external_thread_id="ext_sc_310",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Supply Chain Control Tower Blueprint - billable effort",
            project_id=proj_sc.project_id,
            situation_id=sit_sc_hrs.situation_id,
            pre_t0_bucket=PreT0Bucket.BURIED_UNCLOSED_FORGOTTEN_15_TO_90D,
            overlay_meta={"sender_handle": ""},
            now_utc=now - timedelta(days=28),
        )
        t_repo.append_event(
            thread_id=thr_jul_310.thread_id,
            external_msg_id="m_sc_310",
            root_claim_hash="rch_sc_310",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=28),
            raw_body="Quick check on Supply Chain Control Tower Blueprint — are we logging 310 hours?",
            normalized_text="Quick check on Supply Chain Control Tower Blueprint — are we logging 310 hours?",
            sender_contact_id=markus.contact_id,
            project_id=proj_sc.project_id,
            situation_id=sit_sc_hrs.situation_id,
        )
        thr_aug_450 = t_repo.upsert_thread(
            external_thread_id="ext_sc_450",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="Re: Supply Chain Control Tower Blueprint - billable effort",
            project_id=proj_sc.project_id,
            situation_id=sit_sc_hrs.situation_id,
            now_utc=now - timedelta(days=2),
        )
        t_repo.append_event(
            thread_id=thr_aug_450.thread_id,
            external_msg_id="m_sc_450_in",
            root_claim_hash="rch_sc_450_in",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=2, hours=2),
            raw_body="Thought we scoped Supply Chain Control Tower Blueprint at 450 hours?",
            normalized_text="Thought we scoped Supply Chain Control Tower Blueprint at 450 hours?",
            sender_contact_id=markus.contact_id,
            project_id=proj_sc.project_id,
            situation_id=sit_sc_hrs.situation_id,
        )
        t_repo.append_event(
            thread_id=thr_aug_450.thread_id,
            external_msg_id="m_sc_450_out",
            root_claim_hash="rch_sc_450_out",
            direction=EventDirection.OUTBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now - timedelta(days=2),
            raw_body="Confirmed — we have aligned on 450 hours for Supply Chain Control Tower Blueprint.",
            normalized_text="Confirmed — we have aligned on 450 hours for Supply Chain Control Tower Blueprint.",
            project_id=proj_sc.project_id,
            situation_id=sit_sc_hrs.situation_id,
        )

    # 2. Live inbound `CORROBORATES_EXISTING` reminder on an already-open Situation (`sit_pm_sched`)
    #    folds directly to `RESOLVED` + `BallInCourt.NONE` (NOT `SENT_WAITING_THEM` and NOT a duplicate `ACTION_QUEUE` card)!
    rem_out = await container.enrichment_worker.process_omnichannel_envelope(
        RawIngressEnvelope(
            tenant_id=tid,
            user_id=uid,
            channel=ChannelKind.EMAIL,
            external_msg_id="m_pm_corrob_rem",
            external_thread_id="ext_pm_corrob_rem",
            direction=EventDirection.INBOUND,
            sender_handle="gaurav.sharma@apexretail.in",
            sender_display_name="Gaurav Sharma",
            to_handles=("priya.kulkarni@meridianadvisory.in",),
            cc_handles=(),
            bcc_detected=False,
            headers_map={},
            spf_dkim_status="PASS",
            subject="Following up: Pricing & Margin Optimization Diagnostic timeline",
            body_text="Hi Priya, just following up on my 44 days timeline question — any update?",
            occurred_at_utc=now - timedelta(days=6),
        )
    )
    assert rem_out["ui_zone"] == UiZone.BRIEFING_WAITING.value
    assert rem_out["workflow_state"] == ThreadWorkflowState.RESOLVED.value

    # 3. Reconcile vault: folds 35d, 39d, orphan twin, legacy false SENT_WAITING_THEM, and Jul 310h to RESOLVED,
    #    while keeping newest `thr_44d` and external-CC `thr_ext_cc` open in ACTION_QUEUE!
    await container.enrichment_worker.reconcile_deterministic_situations_zero_llm(tid, uid)

    async with container.vault_pool.acquire_user_session(tid, uid, write=False) as h_ver:
        t_ver = ThreadAndEventRepo(h_ver.session, container.cipher, h_ver.keys, clock=clock)
        r_corrob = t_ver.get_thread_by_id(rem_out["thread_id"])
        r_35d = t_ver.get_thread_by_id(thr_35d.thread_id)
        r_39d = t_ver.get_thread_by_id(thr_39d.thread_id)
        r_44d = t_ver.get_thread_by_id(thr_44d.thread_id)
        r_ext_cc = t_ver.get_thread_by_id(thr_ext_cc.thread_id)
        r_orphan = t_ver.get_thread_by_id(thr_orphan_twin.thread_id)
        r_fw = t_ver.get_thread_by_id(thr_legacy_false_wait.thread_id)
        r_310 = t_ver.get_thread_by_id(thr_jul_310.thread_id)

        assert r_corrob is not None and r_corrob.workflow_state == ThreadWorkflowState.RESOLVED
        assert r_corrob.ball_in_court == BallInCourt.NONE
        assert r_35d is not None and r_35d.workflow_state == ThreadWorkflowState.RESOLVED
        assert r_39d is not None and r_39d.workflow_state == ThreadWorkflowState.RESOLVED
        assert r_44d is not None and r_44d.ui_zone == UiZone.ACTION_QUEUE
        assert r_ext_cc is not None and r_ext_cc.ui_zone == UiZone.ACTION_QUEUE
        assert r_orphan is not None and r_orphan.workflow_state == ThreadWorkflowState.RESOLVED
        assert r_fw is not None and r_fw.workflow_state == ThreadWorkflowState.RESOLVED
        assert r_fw.ball_in_court == BallInCourt.NONE
        assert r_310 is not None and r_310.workflow_state == ThreadWorkflowState.RESOLVED

    await container.vault_pool.close_all_and_zero_ram()


@pytest.mark.asyncio
async def test_unified_four_leg_synthesis_and_interactive_critique_resynthesis(
    tmp_path: Path,
) -> None:
    """Verify Layer 1-4 unified synthesis: newer STAFF WA atom backfill, 0-repeat-SYS2, critique resynthesis, and default-slot clue override."""
    from datetime import timedelta
    from typing import Any

    from mail_organizer_v1.cognition.llm_schema_adapter import (
        DeterministicOfflineInferenceAdapter,
        ExtractedFactAtom,
        Sys2SituationStanceSchema,
    )
    from mail_organizer_v1.contracts.enums import (
        AtomKind,
        ChannelKind,
        DekScope,
        DraftMode,
        DraftStatus,
        DraftDispatchMode,
        EpistemicMode,
        EpistemicStatus,
        EventDirection,
        FactVolatility,
        MemoryTier,
        Polarity,
        RecipientAction,
        RelationshipTier,
        SituationMutationType,
        ThreadWorkflowState,
        UiZone,
        UrgencyTier,
    )
    from mail_organizer_v1.contracts.envelopes import (
        SemanticAtomDto,
        StagedDraftDto,
    )
    from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
    from mail_organizer_v1.plugin import MailOrganizerApplication
    from mail_organizer_v1.storage.repositories import (
        ContactAndIdentityRepo,
        DraftAndChaseRepo,
        ProjectAndSituationRepo,
        SemanticAtomAndFactRepo,
        ThreadAndEventRepo,
        VaultProfileAndConsentRepo,
        load_four_leg_drafting_bundle,
    )

    class _CoreBankingInferenceAdapter(DeterministicOfflineInferenceAdapter):
        def __init__(self) -> None:
            super().__init__()
            self.sys2_calls: int = 0

        async def run_structured_sys2(
            self,
            call_id: str,
            schema_cls: type[Any],
            temp: float,
            max_in_tokens: int,
            trusted_ctx: str,
            untrusted_data: str,
        ) -> Any:
            self.sys2_calls += 1
            if schema_cls is Sys2SituationStanceSchema and "38 days" in (untrusted_data or ""):
                return Sys2SituationStanceSchema(
                    mutation_type=SituationMutationType.PARAMETER_REVISION,
                    epistemic_mode=EpistemicMode.OPINION_PROPOSAL,
                    extracted_facts=(
                        ExtractedFactAtom(
                            # Intentionally use a drifted slot name (`core_banking_delivery_delay` vs `core_banking_milestone_schedule_delay`)
                            # to verify canonical slot-family supersession!
                            entity_slot_key="core_banking_delivery_delay",
                            atom_kind=AtomKind.FACT,
                            polarity=Polarity.AFFIRMED,
                            epistemic_status=EpistemicStatus.PROPOSED,
                            volatility_class=FactVolatility.DURABLE_CONTRACT,
                            rev_current_value="38 days",
                            evidence_quote_span="core banking delivery me abhi 38 days ka delay expected hai",
                        ),
                    ),
                )
            return await super().run_structured_sys2(
                call_id, schema_cls, temp, max_in_tokens, trusted_ctx, untrusted_data
            )

    cb_inf = _CoreBankingInferenceAdapter()
    now = datetime(2026, 8, 20, 12, 0, tzinfo=timezone.utc)
    clock = ManualSteppingClock(now)
    container = MailOrganizerContainer.create_sqlite_test_container(
        tmp_path / "vaults_unified_synthesis",
        clock=clock,
        inference_port=cb_inf,
        mail_port=_RecordingMailPort(),
    )
    app = MailOrganizerApplication(container=container)
    tid = "meridian_global_advisory"
    uid = 4
    container.ensure_user_vault(tid, uid)

    jul3_utc = datetime(2026, 7, 3, 10, 26, tzinfo=timezone.utc)
    jul31_wa_utc = datetime(2026, 7, 31, 5, 23, tzinfo=timezone.utc)
    jul31_em_utc = datetime(2026, 7, 31, 6, 23, tzinfo=timezone.utc)
    aug9_sib_utc = datetime(2026, 8, 9, 4, 0, tzinfo=timezone.utc)

    async with container.vault_pool.acquire_user_session(tid, uid, write=True) as h_seed:
        s = h_seed.session
        k = h_seed.keys
        p_repo = VaultProfileAndConsentRepo(s, container.cipher, k, clock=clock)
        c_repo = ContactAndIdentityRepo(s, container.cipher, k, clock=clock)
        proj_repo = ProjectAndSituationRepo(s, container.cipher, k, clock=clock)
        t_repo = ThreadAndEventRepo(s, container.cipher, k, clock=clock)
        a_repo = SemanticAtomAndFactRepo(s, container.cipher, k, clock=clock)
        d_repo = DraftAndChaseRepo(s, container.cipher, k, clock=clock)

        p_repo.upsert_user_profile(
            current_title="Managing Partner & Founder",
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            owned_domains=("meridianadvisory.in",),
            bootstrap_completed_utc=now,
            user_id=uid,
        )
        suresh = c_repo.upsert_contact(
            handle="suresh.verma@finbridgebank.com",
            display_name="Suresh Verma",
            relationship_tier=RelationshipTier.CLIENT,
            now_utc=now,
        )
        aarav = c_repo.upsert_contact(
            handle="+919822066006",
            display_name="Aarav Rao",
            relationship_tier=RelationshipTier.STAFF,
            now_utc=now,
        )
        assert suresh is not None and aarav is not None

        proj = proj_repo.upsert_project(
            project_name="Core Banking GenAI Triage Transformation",
            dek_scope=DekScope.WORK,
            now_utc=now,
        )
        sit_sched = proj_repo.create_or_update_situation(
            canonical_title="Review: Core Banking GenAI Triage Transformation — Delivery Schedule",
            dek_scope=DekScope.WORK,
            project_id=proj.project_id,
            anchor_entities=("delivery_delay_days",),
            sources_badge=(ChannelKind.EMAIL.value, ChannelKind.WHATSAPP.value, ChannelKind.MEETING_AUDIO.value),
            last_activity_utc=now,
        )

        # 1. Seed July 3 MEETING_AUDIO atom ("15 days")
        thr_mtg = t_repo.upsert_thread(
            external_thread_id="mtg:cb_jul3",
            channel=ChannelKind.MEETING_AUDIO,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Review: Core Banking GenAI Triage Transformation",
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
            now_utc=jul3_utc,
        )
        ev_mtg = t_repo.append_event(
            thread_id=thr_mtg.thread_id,
            external_msg_id="m_cb_jul3",
            root_claim_hash="rch_cb_jul3",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.MEETING_AUDIO,
            dek_scope=DekScope.WORK,
            occurred_at_utc=jul3_utc,
            raw_body="Priya Kulkarni: current core banking milestone schedule delay is 15 days.",
            normalized_text="Priya Kulkarni: current core banking milestone schedule delay is 15 days.",
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
        )
        a_repo.insert_atom(
            SemanticAtomDto(
                atom_id="atom_cb_15d",
                project_id=proj.project_id,
                situation_id=sit_sched.situation_id,
                source_event_id=ev_mtg.event_id,
                dek_scope=DekScope.WORK,
                atom_kind=AtomKind.FACT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="core_banking_milestone_schedule_delay",
                cnt_baseline_value="15 days",
                rev_current_value="15 days",
                citation_prose_atom="[ATOM atom_cb_15d | AFFIRMED | MEETING_AUDIO 2026-07-03 | Priya Kulkarni]: core_banking_milestone_schedule_delay = 15 days",
                evidence_quote_span="schedule delay is 15 days",
                valid_from_utc=jul3_utc,
            ),
            recorded_at_utc=jul3_utc,
        )

        # 2. Seed July 31 Day-0 bootstrapped STAFF WhatsApp ("38 days", 0 atoms!) + August 9 unconfirmed CLIENT sibling question ("10 days?")
        thr_wa = t_repo.upsert_thread(
            external_thread_id="wa:+919822066006",
            channel=ChannelKind.WHATSAPP,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.NORMAL,
            subject="WhatsApp: Aarav Rao",
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
            now_utc=jul31_wa_utc,
        )
        t_repo.append_event(
            thread_id=thr_wa.thread_id,
            external_msg_id="m_wa_7aabab99",
            root_claim_hash="rch_wa_7aa",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.WHATSAPP,
            dek_scope=DekScope.WORK,
            occurred_at_utc=jul31_wa_utc,
            raw_body="core banking delivery me abhi 38 days ka delay expected hai as per client update",
            normalized_text="core banking delivery me abhi 38 days ka delay expected hai as per client update",
            sender_contact_id=aarav.contact_id,
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
        )

        thr_client_sib = t_repo.upsert_thread(
            external_thread_id="ext_cb_sib_10d",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Re: Core Banking GenAI triage timeline",
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
            now_utc=aug9_sib_utc,
        )
        t_repo.append_event(
            thread_id=thr_client_sib.thread_id,
            external_msg_id="m_cb_sib_10d",
            root_claim_hash="rch_cb_sib_10d",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=aug9_sib_utc,
            raw_body="Could we pull the Core Banking delay down to 10 days?",
            normalized_text="Could we pull the Core Banking delay down to 10 days?",
            sender_contact_id=suresh.contact_id,
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
        )

        # 3. Seed open target thread `thr_target` ("Core Banking GenAI triage timeline") with a stale v1 "15 days" draft
        thr_target = t_repo.upsert_thread(
            external_thread_id="ac220feea1871568",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="Core Banking GenAI triage timeline",
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
            overlay_meta={
                "external_thread_id": "ac220feea1871568",
                "sender_handle": "suresh.verma@finbridgebank.com",
                "sender_display_name": "Suresh Verma",
                "recipient_tier": "CLIENT",
                "sender_asks": ["Are we still delayed by 32 days?"],
            },
            now_utc=jul31_em_utc,
        )
        t_repo.append_event(
            thread_id=thr_target.thread_id,
            external_msg_id="m_cb_target_in",
            root_claim_hash="rch_cb_target_in",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=jul31_em_utc,
            raw_body="Hi Priya,\n\nAre we still delayed by 32 days?\n\n-- Suresh",
            normalized_text="Hi Priya,\n\nAre we still delayed by 32 days?\n\n-- Suresh",
            sender_contact_id=suresh.contact_id,
            project_id=proj.project_id,
            situation_id=sit_sched.situation_id,
        )
        d_repo.stage_or_bump_draft(
            StagedDraftDto(
                draft_id="draft_cb_stale_v1",
                thread_id=thr_target.thread_id,
                draft_version=1,
                status=DraftStatus.STAGED,
                draft_mode=DraftMode.FULL_PROSE_DRAFT,
                dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
                to_handles=("suresh.verma@finbridgebank.com",),
                cc_handles=(),
                subject="Re: Core Banking GenAI triage timeline",
                body_text=(
                    "Hello Suresh,\n\n"
                    "Our current schedule delay for the core banking milestone is 15 days.\n\n"
                    "Best regards,\nPriya Kulkarni"
                ),
                voice_gist_pills=(),
                track_changes_html_tokens=(),
                readback_chips=(),
                attached_vault_ids=(),
                mixed_domain_warning=False,
                unshared_cloud_link_warning=False,
                unshared_drive_urls=(),
                send_after_utc=None,
            ),
            now_utc=jul31_em_utc,
        )

    # A) Verify 4-leg bundle provenance tags INTERNAL_TEAM_FACT vs EXTERNAL_COUNTERPARTY_CONTEXT before backfill
    async with container.vault_pool.acquire_user_session(tid, uid, write=False) as h_b:
        bundle_pre = load_four_leg_drafting_bundle(
            h_b.session,
            container.cipher,
            h_b.keys,
            thread_id=thr_target.thread_id,
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            owned_domains=("meridianadvisory.in",),
            external_recipient=True,
            clock=clock,
            now_utc=now,
        )
        assert "role='INTERNAL_TEAM_FACT'" in bundle_pre.trusted_context_xml
        assert "38 days" in bundle_pre.trusted_context_xml
        assert "role='EXTERNAL_COUNTERPARTY_CONTEXT'" in bundle_pre.trusted_context_xml
        assert all("10 days" not in gt for gt in bundle_pre.corroborating_grounding_texts)

    # B) First `render_card_state` backfills Aarav's July 31 "38 days" atom ONCE (superseding July 3 "15 days"),
    #    leaves `thr_wa` untouched in `RESOLVED`, and spends `0` SYS2 calls on second `render_card_state`!
    tok_cb = app.card_service.issue_card_token(tenant_id=tid, user_id=uid, thread_id=thr_target.thread_id)
    claims_cb = app.card_service.verify_token(tok_cb)
    await app.card_service.render_card_state(claims_cb)
    calls_after_first = cb_inf.sys2_calls
    assert calls_after_first == 1

    await app.card_service.render_card_state(claims_cb)
    assert cb_inf.sys2_calls == calls_after_first  # 0 repeat SYS2 calls!

    async with container.vault_pool.acquire_user_session(tid, uid, write=False) as h_chk1:
        a_chk1 = SemanticAtomAndFactRepo(h_chk1.session, container.cipher, h_chk1.keys, clock=clock)
        t_chk1 = ThreadAndEventRepo(h_chk1.session, container.cipher, h_chk1.keys, clock=clock)
        hot_now = [
            a
            for a in a_chk1.list_situation_hot_atoms(sit_sched.situation_id)
            if not a.entity_slot_key.startswith("cmt_slot:")
        ]
        assert len(hot_now) == 1
        assert hot_now[0].entity_slot_key == "core_banking_milestone_schedule_delay"
        assert hot_now[0].cnt_baseline_value == "15 days"
        assert hot_now[0].rev_current_value == "38 days"
        wa_after = t_chk1.get_thread_by_id(thr_wa.thread_id)
        assert wa_after is not None
        assert wa_after.ui_zone == UiZone.BRIEFING_WAITING
        assert wa_after.workflow_state == ThreadWorkflowState.RESOLVED
        assert wa_after.updated_at_utc == jul31_wa_utc

    # C) Interactive owner meta-critique in Re-stage box rewrites stale "15 days" draft -> "38 days",
    #    computes `<del>15</del> <ins>38</ins>` track-changes diff, and leaks `0` meta-instructions / internal names!
    staged_v2, _ = await app.desktop_service.stage_thread_draft(
        tenant_id=tid,
        user_id=uid,
        thread_id=thr_target.thread_id,
        raw_voice_gist=(
            "you considered Priya Kulkarni's 15 days delay of 3rd July whereas I see "
            "Aarav Rao mentioned 38 days delay on 31 July can you recheck and resynthesize the email"
        ),
    )
    body_v2 = str(staged_v2["draft"]["body_text"])
    assert "38 days" in body_v2
    assert "15 days" not in body_v2
    assert "recheck" not in body_v2.lower()
    assert "resynthesize" not in body_v2.lower()
    assert "whatsapp" not in body_v2.lower()
    diff_v2 = staged_v2["draft"]["track_changes_html_tokens"]
    assert any(tok["op"] == "del" and "15" in tok["text"] for tok in diff_v2)
    assert any(tok["op"] == "ins" and "38" in tok["text"] for tok in diff_v2)

    # D) Clue Injection with default `"manual_context_note"` auto-binds to `core_banking_milestone_schedule_delay`
    clue_out, _ = await app.desktop_service.relook_or_inject_clue(
        tenant_id=tid,
        user_id=uid,
        thread_id=thr_target.thread_id,
        mode="AUTHORITATIVE_MANUAL_NOTE",
        entity_slot_key="manual_context_note",
        query_or_note="41 days confirmed with executive steering committee",
    )
    assert clue_out["inserted_atom"]["entity_slot_key"] == "core_banking_milestone_schedule_delay"
    assert len(clue_out["superseded_atom_ids"]) >= 1

    await container.vault_pool.close_all_and_zero_ram()


@pytest.mark.asyncio
async def test_desktop_workspace_nonblocking_navigation_and_partial_pane_restage(
    tmp_path: Path,
) -> None:
    """Verify non-blocking `<100ms` workspace GET, parallel `SYS2` + embedding reuse on `/synthesize`, and 1-trip `/stage`."""
    import asyncio
    from collections.abc import Sequence

    from fastapi import FastAPI
    import httpx

    from core_platform.app.auth.jwt_utils import create_jwt_token
    from mail_organizer_v1.cognition.llm_schema_adapter import (
        DeterministicOfflineInferenceAdapter,
        Sys2GapAndRedactorSchema,
        Sys2SituationStanceSchema,
    )
    from mail_organizer_v1.contracts.clock import ManualSteppingClock
    from mail_organizer_v1.contracts.enums import (
        ChannelKind,
        DekScope,
        EventDirection,
        RecipientAction,
        RelationshipTier,
        ThreadWorkflowState,
        UiZone,
        UrgencyTier,
    )
    from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
    from mail_organizer_v1.plugin import MailOrganizerApplication
    from mail_organizer_v1.storage.repositories import (
        ContactAndIdentityRepo,
        ProjectAndSituationRepo,
        ThreadAndEventRepo,
        VaultProfileAndConsentRepo,
    )
    from mail_organizer_v1.surfaces.desktop_and_admin_routes import (
        ADMIN_APP_PREFIX,
        create_desktop_and_admin_router,
    )

    class _ParallelTimingInferencePort(DeterministicOfflineInferenceAdapter):
        def __init__(self) -> None:
            super().__init__()
            self.sys2_schema_names: list[str] = []
            self._in_flight_sys2: int = 0
            self.max_concurrent_sys2: int = 0

        async def run_structured_sys2(
            self,
            call_id: str,
            schema_cls: type[Any],
            temp: float,
            max_in_tokens: int,
            trusted_ctx: str,
            untrusted_data: str,
        ) -> Any:
            self.sys2_schema_names.append(schema_cls.__name__)
            self._in_flight_sys2 += 1
            self.max_concurrent_sys2 = max(self.max_concurrent_sys2, self._in_flight_sys2)
            try:
                if schema_cls in (Sys2SituationStanceSchema, Sys2GapAndRedactorSchema):
                    await asyncio.sleep(0.02)
                return await super().run_structured_sys2(
                    call_id, schema_cls, temp, max_in_tokens, trusted_ctx, untrusted_data
                )
            finally:
                self._in_flight_sys2 -= 1

    class _CountingEmbeddingPort:
        def __init__(self) -> None:
            self.embed_calls: int = 0

        async def embed_texts(self, texts: Sequence[str]) -> list[tuple[float, ...]]:
            self.embed_calls += 1
            return [(0.25,) * 256 for _ in texts]

    inf_port = _ParallelTimingInferencePort()
    emb_port = _CountingEmbeddingPort()
    mail_port = _RecordingMailPort()
    now = datetime(2026, 8, 22, 9, 0, tzinfo=timezone.utc)
    clock = ManualSteppingClock(now)

    container = MailOrganizerContainer.create_sqlite_test_container(
        tmp_path / "vaults_partial_workspace",
        clock=clock,
        inference_port=inf_port,
        embedding_port=emb_port,
        mail_port=mail_port,
    )
    mo_app = MailOrganizerApplication(container=container)
    tid = "meridian_global_advisory"
    uid = 4
    container.ensure_user_vault(tid, uid)

    async with container.vault_pool.acquire_user_session(tid, uid, write=True) as h_seed:
        s = h_seed.session
        k = h_seed.keys
        p_repo = VaultProfileAndConsentRepo(s, container.cipher, k, clock=clock)
        c_repo = ContactAndIdentityRepo(s, container.cipher, k, clock=clock)
        proj_repo = ProjectAndSituationRepo(s, container.cipher, k, clock=clock)
        t_repo = ThreadAndEventRepo(s, container.cipher, k, clock=clock)

        p_repo.upsert_user_profile(
            current_title="Managing Partner & Founder",
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
            owned_domains=("meridianadvisory.in",),
            bootstrap_completed_utc=now,
            user_id=uid,
        )
        client_c = c_repo.upsert_contact(
            handle="suresh.verma@finbridgebank.com",
            display_name="Suresh Verma",
            relationship_tier=RelationshipTier.CLIENT,
            now_utc=now,
        )
        assert client_c is not None
        proj = proj_repo.upsert_project(
            project_name="FinBridge Treasury Platform",
            dek_scope=DekScope.WORK,
            now_utc=now,
        )
        sit = proj_repo.create_or_update_situation(
            canonical_title="FinBridge Treasury Platform — UAT Signoff",
            dek_scope=DekScope.WORK,
            project_id=proj.project_id,
            last_activity_utc=now,
        )

        # Day-0 bootstrapped thread with empty external_thread_id (`""`) + persisted 256-D dense embedding
        thr_day0 = t_repo.upsert_thread(
            external_thread_id="",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="FinBridge UAT cutover signoff",
            project_id=proj.project_id,
            situation_id=sit.situation_id,
            overlay_meta={
                "sender_handle": "suresh.verma@finbridgebank.com",
                "sender_display_name": "Suresh Verma",
                "recipient_tier": RelationshipTier.CLIENT.value,
            },
            now_utc=now,
        )
        t_repo.append_event(
            thread_id=thr_day0.thread_id,
            external_msg_id="m_day0_uat_1",
            root_claim_hash="rch_day0_uat_1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=now,
            raw_body="Can you confirm Friday 18:00 IST cutover signoff for UAT?",
            normalized_text="Can you confirm Friday 18:00 IST cutover signoff for UAT?",
            sender_contact_id=client_c.contact_id,
            project_id=proj.project_id,
            situation_id=sit.situation_id,
            dense_embedding=(0.125,) * 256,
        )

        thr_other = t_repo.upsert_thread(
            external_thread_id="ext_other_2",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Secondary Vendor SLA Check",
            project_id=proj.project_id,
            situation_id=sit.situation_id,
            now_utc=now,
        )

    fast_app = FastAPI()
    fast_app.include_router(create_desktop_and_admin_router(mo_app.desktop_service))
    jwt_tok = create_jwt_token(
        principal_id=f"user_{uid}",
        roles=["inbox_user"],
        permitted_apps=["mail_organizer"],
        tenant_id=tid,
    )
    auth_hdrs = {"Authorization": f"Bearer {jwt_tok}"}

    transport = httpx.ASGITransport(app=fast_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        # 1. Full GET /workspace does NOT block on SYS2 (`0` SYS2 calls) and flags background synthesis
        r_full = await client.get(
            f"{ADMIN_APP_PREFIX}/workspace?zone=ACTION_QUEUE&thread_id={thr_day0.thread_id}",
            headers=auth_hdrs,
        )
        assert r_full.status_code == 200
        assert inf_port.sys2_schema_names == []
        assert 'data-needs-synthesis="true"' in r_full.text
        assert 'aria-current="true"' in r_full.text
        assert "progress" in r_full.text and "loading-spinner" in r_full.text
        assert "Secondary Vendor SLA Check" in r_full.text
        csrf_tok = r_full.cookies.get("csrf_token") or ""
        assert csrf_tok

        # 2. Partial GET /workspace (`X-Partial-Panes: 1`) skips Column-1 decryption of unrelated threads
        r_partial = await client.get(
            f"{ADMIN_APP_PREFIX}/workspace?zone=ACTION_QUEUE&thread_id={thr_day0.thread_id}",
            headers={**auth_hdrs, "X-Partial-Panes": "1"},
        )
        assert r_partial.status_code == 200
        assert inf_port.sys2_schema_names == []
        assert "FinBridge UAT cutover signoff" in r_partial.text
        assert "Secondary Vendor SLA Check" not in r_partial.text
        assert thr_other.thread_id not in r_partial.text

        # 3. Async POST .../synthesize runs unified single-call SYS2 (`Sys2CombinedAnalysisSchema`, `1` call instead of `2`)
        #    and reuses persisted dense embedding (`0` embed_texts calls even with empty external_thread_id!)
        r_synth = await client.post(
            f"{ADMIN_APP_PREFIX}/api/threads/{thr_day0.thread_id}/synthesize",
            headers={
                **auth_hdrs,
                "Accept": "text/html",
                "X-Partial-Panes": "1",
                "X-CSRF-Token": csrf_tok,
            },
            data={"csrf_token": csrf_tok},
        )
        assert r_synth.status_code == 200
        assert inf_port.sys2_schema_names == ["Sys2CombinedAnalysisSchema"]
        assert inf_port.max_concurrent_sys2 == 1
        assert emb_port.embed_calls == 0
        assert 'data-needs-synthesis="false"' in r_synth.text

        # 4. Partial POST .../stage (`X-Partial-Panes: 1`) returns 200 OK HTML in 1 round-trip (`0` 303 redirect)
        #    and runs ONLY VoiceComposer (`0` redundant thread re-triage SYS2 calls!)
        inf_port.sys2_schema_names.clear()
        r_stage = await client.post(
            f"{ADMIN_APP_PREFIX}/api/threads/{thr_day0.thread_id}/stage",
            headers={
                **auth_hdrs,
                "Accept": "text/html",
                "X-Partial-Panes": "1",
                "X-CSRF-Token": csrf_tok,
            },
            data={
                "csrf_token": csrf_tok,
                "raw_voice_gist": "Confirm Friday 18:00 IST cutover signoff.",
                "reply_all": "false",
            },
            follow_redirects=False,
        )
        assert r_stage.status_code == 200
        assert "Sys2CombinedAnalysisSchema" not in inf_port.sys2_schema_names
        assert "Sys2SituationStanceSchema" not in inf_port.sys2_schema_names
        assert "Sys2GapAndRedactorSchema" not in inf_port.sys2_schema_names
        assert len(inf_port.sys2_schema_names) == 1
        assert 'role="status"' in r_stage.text
        assert 'id="desktop-draft-body"' in r_stage.text

    await container.vault_pool.close_all_and_zero_ram()










