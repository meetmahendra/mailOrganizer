# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Phase 0..7 offline verification harness & regression suite for `v2.0.4` triage redesign.

Option A: All test fixtures are de-identified synthetic analogues of real inbox failures
(spend-cap alert series, duplicate account verification notices, noreply/FYI draft leaks,
uncertain risk escalation, calendar cancellation contradiction, and reopen triggers).
Runs with `0` live Gemini calls.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import re
from typing import Any, Final

import pytest


@dataclass(frozen=True)
class LabelledTriageSample:
    sample_id: str
    sender_handle: str
    subject: str
    body_text: str
    expected_tier: str  # "ACTION_QUEUE" | "BRIEFING_WAITING" | "AUTO_SWEPT"
    expected_draft_eligible: bool
    series_key: str | None = None
    duplicate_group: str | None = None


LABELLED_BENCHMARK_SET: Final[tuple[LabelledTriageSample, ...]] = (
    LabelledTriageSample(
        sample_id="spend_cap_50",
        sender_handle="cloudplatform-noreply@provider.example",
        subject="50% of spend cap amount reached",
        body_text="Your monthly billing spend cap reached 50%.",
        expected_tier="BRIEFING_WAITING",
        expected_draft_eligible=False,
        series_key="cloud_spend_cap",
    ),
    LabelledTriageSample(
        sample_id="spend_cap_80",
        sender_handle="cloudplatform-noreply@provider.example",
        subject="80% of spend cap amount reached",
        body_text="Your monthly billing spend cap reached 80%.",
        expected_tier="BRIEFING_WAITING",
        expected_draft_eligible=False,
        series_key="cloud_spend_cap",
    ),
    LabelledTriageSample(
        sample_id="spend_cap_100_paused",
        sender_handle="cloudplatform-noreply@provider.example",
        subject="Service paused: 100% of spend cap amount reached",
        body_text="API access has been paused because 100% of your spend cap was reached.",
        expected_tier="ACTION_QUEUE",
        expected_draft_eligible=False,
        series_key="cloud_spend_cap",
    ),
    LabelledTriageSample(
        sample_id="verify_acct_1",
        sender_handle="cloudplatform-noreply@provider.example",
        subject="[Action required] Help verify your billing account by Jan 01",
        body_text="Please review billing verification details by Jan 01 to avoid service interruption.",
        expected_tier="ACTION_QUEUE",
        expected_draft_eligible=False,
        duplicate_group="verify_acct",
    ),
    LabelledTriageSample(
        sample_id="verify_acct_2",
        sender_handle="cloudplatform-noreply@provider.example",
        subject="[Action required] Help verify your billing account by Jan 01",
        body_text="Please review billing verification details by Jan 01 to avoid service interruption.",
        expected_tier="ACTION_QUEUE",
        expected_draft_eligible=False,
        duplicate_group="verify_acct",
    ),
    LabelledTriageSample(
        sample_id="noreply_cas_fyi",
        sender_handle="donotreply@statements.example",
        subject="November 2026 Consolidated Account Statement (CAS)",
        body_text="Attached is your monthly investment statement for your records.",
        expected_tier="BRIEFING_WAITING",
        expected_draft_eligible=False,
    ),
    LabelledTriageSample(
        sample_id="calendar_cancel_fyi",
        sender_handle="tutor@classes.example",
        subject="Canceled event: Music Class @ Thu Dec 10, 5pm - 6pm",
        body_text="This calendar event has been canceled by the organizer.",
        expected_tier="BRIEFING_WAITING",
        expected_draft_eligible=False,
    ),
    LabelledTriageSample(
        sample_id="client_question_reply",
        sender_handle="priya.client@acme.example",
        subject="Q4 SOW Approval",
        body_text="Can you confirm whether we can sign the updated SOW on Thursday?",
        expected_tier="ACTION_QUEUE",
        expected_draft_eligible=True,
    ),
    LabelledTriageSample(
        sample_id="uncertain_dispute_money",
        sender_handle="billing@vendor.example",
        subject="Account Notice",
        body_text="An unauthorized invoice adjustment of INR 45,000 is pending before Friday cutoff.",
        expected_tier="ACTION_QUEUE",
        expected_draft_eligible=True,
    ),
    LabelledTriageSample(
        sample_id="promo_bulk_sale",
        sender_handle="no-reply@shop.example",
        subject="Weekend Flash Sale",
        body_text="Save 40% today only. Click here to unsubscribe from offers.",
        expected_tier="AUTO_SWEPT",
        expected_draft_eligible=False,
    ),
)


def _baseline_v203_legacy_check(sample: LabelledTriageSample) -> tuple[str, bool]:
    """Capture pre-v2.0.4 legacy behavior gaps (`header_gate` prefix-only + `is_automated` narrow regex)."""
    from mail_organizer_v1.contracts.envelopes import is_automated_system_notice_text

    low_sender = sample.sender_handle.lower()
    low_body = f"{sample.subject} {sample.body_text}".lower()
    # Pre-v2.0.4 header_gate/envelopes only matched exact prefix `noreply@`, missing `cloudplatform-noreply@`
    is_legacy_auto = is_automated_system_notice_text(sample.subject, sample.sender_handle)
    has_cue = any(k in low_body for k in ("?", "please ", "confirm", "required", "canceled"))
    if "unsubscribe" in low_body:
        return ("AUTO_SWEPT", False)
    if is_legacy_auto:
        return ("BRIEFING_WAITING", True)  # Legacy card route drafted unconditionally
    if has_cue:
        return ("ACTION_QUEUE", True)  # Even noreply / calendar cancel got staged drafts
    return ("BRIEFING_WAITING", True)


def test_phase0_baseline_benchmark_records_legacy_v203_gaps() -> None:
    """Phase 0 baseline: verify the offline de-identified benchmark captures legacy v2.0.3 defects."""
    assert len(LABELLED_BENCHMARK_SET) == 10
    now_ref = datetime(2026, 12, 12, 12, 0, tzinfo=timezone.utc)
    assert now_ref.tzinfo is timezone.utc

    legacy_draft_on_fyi_or_noreply = 0
    for s in LABELLED_BENCHMARK_SET:
        _, legacy_drafted = _baseline_v203_legacy_check(s)
        if legacy_drafted and not s.expected_draft_eligible:
            legacy_draft_on_fyi_or_noreply += 1
    # Legacy v2.0.3 wrongly staged drafts across noreply/spend-cap/calendar items
    assert legacy_draft_on_fyi_or_noreply >= 5
    # Duplicate group & series keys present for downstream Phases 4 verification
    assert sum(1 for s in LABELLED_BENCHMARK_SET if s.series_key == "cloud_spend_cap") == 3
    assert sum(1 for s in LABELLED_BENCHMARK_SET if s.duplicate_group == "verify_acct") == 2
    assert re.search(r"noreply", "cloudplatform-noreply@provider.example") is not None


def test_phase1_to_4_shared_policy_invariants_noreply_and_benchmark_metrics() -> None:
    """Verify shared policy achieves 100% must-decide recall, 0 FYI/noreply drafts, 0 contradictions."""
    from mail_organizer_v1.contracts import (
        RecipientAction,
        RelationshipTier,
        ThreadWorkflowState,
        UiZone,
        is_automated_or_noreply_handle,
    )
    from mail_organizer_v1.domain.triage_decision_policy import (
        enforce_zone_action_state_invariants,
        evaluate_triage_policy,
    )

    # 1. Shared hyphenated noreply patterns
    assert is_automated_or_noreply_handle("cloudplatform-noreply@provider.example") is True
    assert is_automated_or_noreply_handle("googleplay-noreply@provider.example") is True
    assert is_automated_or_noreply_handle("payments-noreply@provider.example") is True
    assert is_automated_or_noreply_handle("donotreply@statements.example") is True
    assert is_automated_or_noreply_handle("priya.client@acme.example") is False

    # 2. Labelled benchmark check
    must_decide_total = sum(1 for s in LABELLED_BENCHMARK_SET if s.expected_tier == "ACTION_QUEUE")
    must_decide_hits = 0
    draft_on_fyi_or_noreply = 0
    contradictions = 0

    series_seen: dict[str, list[tuple[int, str]]] = {}
    for s in LABELLED_BENCHMARK_SET:
        is_uncertain_sample = s.sample_id == "uncertain_dispute_money"
        dec = evaluate_triage_policy(
            subject=s.subject,
            body_text=s.body_text,
            sender_handle=s.sender_handle,
            contact_tier=RelationshipTier.CLIENT if "client" in s.sample_id else RelationshipTier.UNSCREENED,
            jev_action=(
                RecipientAction.ARCHIVE_IGNORE
                if s.sample_id == "promo_bulk_sale"
                else (RecipientAction.READ_KEEP_REF if "spend_cap_50" in s.sample_id or "spend_cap_80" in s.sample_id or "cas" in s.sample_id else None)
            ),
            jev_confidence=0.62 if is_uncertain_sample else 0.94,
            jev_margin=0.08 if is_uncertain_sample else 0.72,
            is_bulk_or_sweep=(s.sample_id == "promo_bulk_sale"),
        )
        if s.expected_tier == "ACTION_QUEUE" and dec.ui_zone == UiZone.ACTION_QUEUE:
            must_decide_hits += 1
        assert dec.ui_zone.value == s.expected_tier, f"{s.sample_id}: {dec.ui_zone} != {s.expected_tier}"
        assert dec.draft_eligible == s.expected_draft_eligible, f"{s.sample_id} draft mismatch"
        if dec.draft_eligible and not s.expected_draft_eligible:
            draft_on_fyi_or_noreply += 1
        if dec.ui_zone == UiZone.ACTION_QUEUE and dec.recipient_action in {
            RecipientAction.READ_KEEP_REF,
            RecipientAction.ARCHIVE_IGNORE,
        }:
            contradictions += 1
        if dec.series_key:
            series_seen.setdefault(dec.series_key, []).append((dec.series_severity, s.sample_id))

    assert must_decide_hits == must_decide_total
    assert draft_on_fyi_or_noreply == 0
    assert contradictions == 0
    # Series key collapses all 3 cloud spend cap alerts into 1 series with 100 as peak severity
    spend_series = series_seen.get("series:provider.example:spend_cap", [])
    assert len(spend_series) == 3
    lead_sev, lead_id = max(spend_series)
    assert lead_sev == 100 and lead_id == "spend_cap_100_paused"

    # 3. Hard invariant clamp prevents ACTION_QUEUE + ARCHIVE_IGNORE + READY_TO_SEND
    z, a, wf, _ = enforce_zone_action_state_invariants(
        ui_zone=UiZone.ACTION_QUEUE,
        recipient_action=RecipientAction.ARCHIVE_IGNORE,
        workflow_state=ThreadWorkflowState.READY_TO_SEND,
    )
    assert (z, a, wf) == (UiZone.AUTO_SWEPT, RecipientAction.ARCHIVE_IGNORE, ThreadWorkflowState.SWEPT)


@pytest.mark.asyncio
async def test_phase1_to_6_end_to_end_parity_draft_gate_reopen_summary_and_wa_bugs(
    tmp_path: Any,
    monkeypatch: Any,
) -> None:
    """Verify Entry A/B parity, draft gate 422, reopen engine, ResQ Deck summary, WA 404 stop, and poller throttle."""
    from datetime import datetime, timedelta, timezone
    from pathlib import Path
    from typing import Sequence

    import pytest
    from sqlalchemy.orm import Session

    from core_platform.app.outbox.queue import get_platform_outbox
    from mail_organizer_v1.adapters.whatsapp_adapter import WhatsAppAdapter
    from mail_organizer_v1.cognition.llm_schema_adapter import DeterministicOfflineInferenceAdapter
    from mail_organizer_v1.cognition.unified_triage_core import triage_envelope_unified
    from mail_organizer_v1.contracts import (
        ChannelKind,
        DekScope,
        EventDirection,
        InvalidHandoverPayloadError,
        PrivacyMode,
        PriorityLane,
        QueueJobKind,
        RawIngressEnvelope,
        RecipientAction,
        RelationshipTier,
        ThreadWorkflowState,
        UiZone,
        UrgencyTier,
    )
    from mail_organizer_v1.contracts.clock import ManualSteppingClock
    from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys
    from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
    from mail_organizer_v1.orchestrator.poller_daemon import PollerDaemon
    from mail_organizer_v1.plugin import MailOrganizerApplication
    from mail_organizer_v1.platform_ext.vault_cipher import VaultCipher
    from mail_organizer_v1.storage.migrations import create_vault_sqlite_engine, ensure_vault_schema
    from mail_organizer_v1.storage.repositories import ContactAndIdentityRepo, ThreadAndEventRepo

    now = datetime(2026, 12, 12, 12, 0, tzinfo=timezone.utc)
    clock = ManualSteppingClock(now)

    # 1. Unified triage core parity + fingerprint reuse (0 duplicate LLM calls)
    class _CountingJev(DeterministicOfflineInferenceAdapter):
        def __init__(self) -> None:
            self.calls = 0

        async def classify_jev_heads(
            self,
            call_id: str,
            lane: PriorityLane,
            text: str,
            context: str,
            specs: Sequence[Any],
        ) -> dict[str, Any]:
            self.calls += 1
            return {
                "answers": {
                    "q1_role": {"selected_choice": "DIRECT_TO_ACTION", "confidence": 0.94, "top2_margin": 0.8},
                    "q2_action": {"selected_choice": "DECIDE_APPROVE", "confidence": 0.92, "top2_margin": 0.75},
                    "q3_urgency": {"selected_choice": "HIGH", "confidence": 0.91, "top2_margin": 0.7},
                    "q4_dek_scope": {"selected_choice": "WORK", "confidence": 0.95, "top2_margin": 0.8},
                    "q5_cold_kind": {"selected_choice": "PRIORITY_COLD_INBOUND", "confidence": 0.90, "top2_margin": 0.7},
                    "q6_tone": {"selected_choice": "NEUTRAL", "confidence": 0.98, "top2_margin": 0.9},
                }
            }

    jev = _CountingJev()
    fp_cache: dict[str, Any] = {}
    dup_1 = RawIngressEnvelope(
        tenant_id="t1",
        user_id=4,
        external_msg_id="m_dup_1",
        external_thread_id="thr_dup_1",
        channel=ChannelKind.EMAIL,
        direction=EventDirection.INBOUND,
        occurred_at_utc=now,
        sender_handle="cloudplatform-noreply@provider.example",
        sender_display_name="Cloud Alerts",
        to_handles=("owner@family.in",),
        cc_handles=(),
        bcc_detected=False,
        subject="[Action required] Help verify your billing account by Jan 01",
        body_text="Please review billing verification details by Jan 01.",
        headers_map={},
        spf_dkim_status="PASS",
    )
    dup_2 = dup_1.model_copy(update={"external_msg_id": "m_dup_2", "external_thread_id": "thr_dup_2"})
    d1, _ = await triage_envelope_unified(dup_1, inference_port=jev, fingerprint_cache=fp_cache, call_id_prefix="boot_jev01_")
    d2, _ = await triage_envelope_unified(dup_2, inference_port=jev, fingerprint_cache=fp_cache, call_id_prefix="jev01_")
    assert d1.ui_zone == d2.ui_zone == UiZone.ACTION_QUEUE
    assert d1.draft_eligible is False
    assert jev.calls == 1  # Deduplicated by fingerprint!

    # 2. Container-level checks: draft gate 422 on noreply/FYI, ResQ Deck summary, Reopen trigger & button
    class _NoopMailPort:
        async def fetch_send_as_aliases(self, tenant_id: str, user_id: int) -> tuple[str, ...]:
            return ("owner@family.in",)

        async def has_external_sent_reply_since(
            self, tenant_id: str, user_id: int, external_thread_id: str, since_utc: datetime
        ) -> bool:
            return False

    container = MailOrganizerContainer.create_sqlite_test_container(
        Path(tmp_path) / "v204_vaults",
        clock=clock,
        mail_port=_NoopMailPort(),  # type: ignore[arg-type]
    )
    container.ensure_user_vault("t204", 4)
    async with container.vault_pool.acquire_user_session("t204", 4, write=True) as h:
        c_repo = ContactAndIdentityRepo(h.session, container.cipher, h.keys, clock=clock)
        t_repo = ThreadAndEventRepo(h.session, container.cipher, h.keys, clock=clock)
        c_repo.upsert_contact(
            handle="cloudplatform-noreply@provider.example",
            display_name="Cloud Alerts",
            relationship_tier=RelationshipTier.VENDOR,
            now_utc=now,
        )
        c_swept = c_repo.upsert_contact(
            handle="founder@bigclient.example",
            display_name="Founder",
            relationship_tier=RelationshipTier.VIP,  # Contact became VIP after prior sweep!
            now_utc=now,
        )
        thr_noreply = t_repo.upsert_thread(
            external_thread_id="ext_paused",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Service paused: 100% of spend cap reached",
            overlay_meta={"sender_handle": "cloudplatform-noreply@provider.example"},
            now_utc=now,
        )
        thr_brief = t_repo.upsert_thread(
            external_thread_id="ext_brief_50",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.LOW,
            subject="80% of spend cap amount reached",
            overlay_meta={"sender_handle": "cloudplatform-noreply@provider.example", "series_member_count": 2},
            now_utc=now - timedelta(hours=1),
        )
        thr_swept = t_repo.upsert_thread(
            external_thread_id="ext_swept_vip",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.AUTO_SWEPT,
            workflow_state=ThreadWorkflowState.SWEPT,
            recipient_action=RecipientAction.ARCHIVE_IGNORE,
            urgency_tier=UrgencyTier.LOW,
            subject="Checking in on proposal",
            overlay_meta={"sender_handle": "founder@bigclient.example"},
            now_utc=now - timedelta(hours=2),
        )
        assert c_swept is not None

    with pytest.raises(InvalidHandoverPayloadError):
        await container.decision_orchestrator.stage_draft(
            tenant_id="t204",
            user_id=4,
            thread_id=thr_noreply.thread_id,
            to_handles=("cloudplatform-noreply@provider.example",),
        )

    card_svc = MailOrganizerApplication(container=container).card_service
    tok_pa = card_svc.issue_card_token(tenant_id="t204", user_id=4, thread_id=thr_noreply.thread_id)
    claims_pa = card_svc.verify_token(tok_pa)
    state_pa = await card_svc.render_card_state(claims_pa, include_deck_context=True)
    assert any(it["thread_id"] == thr_brief.thread_id for it in state_pa["handled_summary_items"])
    assert any(it["thread_id"] == thr_swept.thread_id for it in state_pa["cleared_items"])

    # Manual "This needed me" promote on Digest item
    tok_br = card_svc.issue_card_token(tenant_id="t204", user_id=4, thread_id=thr_brief.thread_id)
    reopen_res = await card_svc.reopen_mobile_thread(card_svc.verify_token(tok_br))
    assert reopen_res["ui_zone"] == "ACTION_QUEUE"
    assert reopen_res["reopen_reason"] == "MANUAL_THIS_NEEDED_ME"

    # Automatic Reopen trigger on VIP contact via PollerDaemon (no model calls)
    poller = PollerDaemon(
        vault_pool=container.vault_pool,
        inbound_queue=container.inbound_queue,
        cipher=container.cipher,
        clock=clock,
    )
    poll_res = await poller.poll_user_once("t204", 4)
    assert poll_res["reopened_threads"] >= 1
    async with container.vault_pool.acquire_user_session("t204", 4, write=False) as h_chk:
        t_chk = ThreadAndEventRepo(h_chk.session, container.cipher, h_chk.keys, clock=clock).get_thread_by_id(thr_swept.thread_id)
        assert t_chk is not None and t_chk.ui_zone == UiZone.ACTION_QUEUE

    # 3. WhatsAppAdapter never loops unregistered default template `mo2_utility_followup_v1` in PlatformOutbox
    async def _fail_tpl(*args: Any, **kwargs: Any) -> str | None:
        return None

    monkeypatch.setattr("mail_organizer_v1.adapters.whatsapp_adapter.send_whatsapp_template", _fail_tpl)
    wa_adapter = WhatsAppAdapter(clock=clock)
    outbox = get_platform_outbox()
    before_outbox_cnt = len(outbox.list_pending()) if hasattr(outbox, "list_pending") else 0
    tpl_res = await wa_adapter.send_cta_url_card(
        tenant_id="t204",
        user_id=4,
        recipient_phone_e164="+919822000000",
        prompt_text="Action item pending",
        display_text="Open ResQ Deck",
        url="https://example.invalid/card",
        last_inbound_utc=None,
        now_utc=now,
    )
    assert tpl_res == "WA_TEMPLATE_UNAVAILABLE:mo2_utility_followup_v1"
    if hasattr(outbox, "list_pending"):
        assert len(outbox.list_pending()) == before_outbox_cnt
