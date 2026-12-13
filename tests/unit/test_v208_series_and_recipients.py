# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Offline verification for v2.0.7/v2.0.8 series resolution + recipient retention (0 live calls)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest

from mail_organizer_v1.adapters.gmail_adapter import GmailAdapter
from mail_organizer_v1.cognition.llm_schema_adapter import DeterministicOfflineInferenceAdapter
from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import ChannelKind, EventDirection, ThreadWorkflowState, UiZone
from mail_organizer_v1.contracts.envelopes import RawIngressEnvelope
from mail_organizer_v1.orchestrator.async_enrichment_worker import AsyncEnrichmentWorker
from mail_organizer_v1.plugin import MailOrganizerContainer
from mail_organizer_v1.storage.repositories import ThreadAndEventRepo

FIXED_NOW = datetime(2026, 12, 10, 21, 0, 0, tzinfo=timezone.utc)


class _NoopMail:
    async def fetch_send_as_aliases(self, tenant_id: str, user_id: int) -> tuple[str, ...]:
        return ("owner@acme.example",)

    async def has_external_sent_reply_since(self, *a: Any, **k: Any) -> bool:
        return False


@pytest.mark.asyncio
async def test_v207_worker_completion_resolves_series_and_queues_brief(tmp_path: Path) -> None:
    clock = ManualSteppingClock(initial_utc=FIXED_NOW)
    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / "v", clock=clock, mail_port=_NoopMail()
    )
    container.ensure_user_vault("tenant_s", 3)
    worker = AsyncEnrichmentWorker(
        vault_pool=container.vault_pool,
        inbound_queue=container.inbound_queue,
        cipher=container.cipher,
        inference_port=DeterministicOfflineInferenceAdapter(),
        clock=clock,
    )
    base = RawIngressEnvelope(
        tenant_id="tenant_s",
        user_id=3,
        external_msg_id="m_alert",
        external_thread_id="ext_alert",
        channel=ChannelKind.EMAIL,
        direction=EventDirection.INBOUND,
        occurred_at_utc=FIXED_NOW,
        sender_handle="noreply@google.com",
        sender_display_name="Google",
        to_handles=("owner@acme.example",),
        cc_handles=(),
        bcc_detected=False,
        subject="[Action required] More information is needed to verify your account",
        body_text="Please verify your account at https://console.cloud.google.com/billing",
        headers_map={},
        spf_dkim_status="PASS",
    )
    await worker.process_omnichannel_envelope(base)
    clock.advance(600)
    await worker.process_omnichannel_envelope(
        base.model_copy(
            update={
                "external_msg_id": "m_done",
                "external_thread_id": "ext_done",
                "occurred_at_utc": clock.now_utc(),
                "subject": "Your account verification is complete",
                "body_text": "Thanks, your verification is complete.",
            }
        )
    )
    async with container.vault_pool.acquire_user_session("tenant_s", 3, write=False) as h:
        by_ext = {
            t.external_thread_id: t
            for t in ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock).list_threads_by_zone(None)
        }
    alert, done = by_ext["ext_alert"], by_ext["ext_done"]
    assert alert.ui_zone == UiZone.BRIEFING_WAITING
    assert alert.overlay_meta.get("series_superseded_by") == done.thread_id
    assert done.ui_zone == UiZone.BRIEFING_WAITING
    assert done.workflow_state == ThreadWorkflowState.RESOLVED
    assert done.overlay_meta.get("triage_reason") == "SERIES_RESOLVED_BY_COMPLETION"
    assert done.overlay_meta.get("brief_pending") is True
    assert done.overlay_meta.get("draft_eligible") is False


@pytest.mark.asyncio
async def test_v208_gmail_adapter_reads_newest_sent_recipients(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter = GmailAdapter.__new__(GmailAdapter)

    def _clean(_self: Any, tid: str) -> str:
        return tid

    async def _req(_self: Any, method: str, path: str, **kw: Any) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "messages": [
                    {"labelIds": ["INBOX"], "payload": {"headers": [{"name": "To", "value": "owner@acme.example"}]}},
                    {
                        "labelIds": ["SENT"],
                        "payload": {
                            "headers": [
                                {"name": "To", "value": "Gaurav K <Gaurav@Corp.example>, x@y.example"},
                                {"name": "Cc", "value": "boss@corp.example"},
                            ]
                        },
                    },
                ]
            },
        )

    monkeypatch.setattr(GmailAdapter, "_clean_gmail_thread_id", _clean)
    monkeypatch.setattr(GmailAdapter, "_request_gmail", _req)
    to_h, cc_h = await adapter.fetch_thread_outbound_recipients("t", 1, "abc123")
    assert to_h == ("gaurav@corp.example", "x@y.example")
    assert cc_h == ("boss@corp.example",)
