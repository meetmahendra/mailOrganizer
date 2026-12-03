# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Pass 6A Unit & Integration Suite (`STEP_06` §§ 1–3).

Verifies:
1. `MailOrganizerApplication` entry-point discovery (`release100.cartridges`), `PluginLoader`
   lifecycle, `6` Plane B1 tables, `11` CQRS MCP tools, `< 50ms` `on_account_linked`, and
   `< 1.0s` `on_shutdown` RAM zeroing.
2. Full `AsyncEnrichmentWorker` omnichannel pipeline + **`INTERNAL_EMAIL` `O1` reference-ID
   staff-chase reply correlation** (`JEV-04` + `barrier_group_id` fan-in -> `READY_TO_SEND`).
3. `UndoHoldCoordinator` + `get_outbox_transmitter()` drain across Gmail, `INTERNAL_EMAIL` `O1`,
   PM Tracker, and CRM, plus external `SENT` drift invalidation (`SUPERSEDED_BY_EXTERNAL_SEND`).
4. `PollerDaemon` (`M2` subordinate SLA escalation, `17:00` counterparty-TZ chaser staging,
   `60m` `O1` timeout escalation, `30m` idle `:memory:` handle eviction).
5. `MaintenanceDecayDaemon` nightly `02:00` `PROC-D08` decay & `:memory:` FTS5 eviction.
6. `UserDecisionOrchestrator` & `get_workflow().execute(...)` end-to-end decision actions.
7. `run_sent_mail_replay.py` programmatic `.jsonl` / `.mbox` & `--self-test` CLI execution.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from importlib.metadata import entry_points
import json
import mailbox
from pathlib import Path
import time
from typing import Any

from fastapi import FastAPI
import pytest
from sqlalchemy import create_engine

from core_platform.app.outbox.queue import PlatformOutboxQueue
from core_platform.app.plugin_engine.loader import PluginLoader

from mail_organizer_v1.config import MailOrganizerSettings
from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    AtomKind,
    BallInCourt,
    ChannelKind,
    CommitmentDirection,
    CommitmentStatus,
    DeadlineType,
    DekScope,
    DraftStatus,
    EpistemicStatus,
    EventDirection,
    ExternalProviderKey,
    FactVolatility,
    ManagerialMode,
    MemoryTier,
    Polarity,
    RecipientAction,
    RelationshipTier,
    StaffChaseChannel,
    StaffChaseStatus,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import (
    CommitmentDto,
    RawIngressEnvelope,
    RedactedStaffAskSpec,
    RevocationChecklistItem,
    SemanticAtomDto,
)
from mail_organizer_v1.contracts.errors import InvalidHandoverPayloadError
from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
from mail_organizer_v1.plugin import MailOrganizerApplication
from mail_organizer_v1.storage.repositories import (
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    ProjectAndSituationRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
)
from mail_organizer_v1.storage.tenant_models import EXPECTED_TENANT_SHARED_TABLES
from tests.simulator.run_sent_mail_replay import (
    build_synthetic_replay_corpus,
    load_replay_envelopes_from_path,
    main as replay_cli_main,
    replay_corpus_async,
)


class _FakeMailPort:
    """Deterministic in-memory `MailProviderPort` test double."""

    def __init__(self) -> None:
        self.sent_messages: list[dict[str, Any]] = []
        self.native_drafts: list[dict[str, Any]] = []
        self.history_deltas: list[RawIngressEnvelope] = []
        self.next_history_id: str = "hid_101"
        self.external_sent_threads: set[str] = set()

    async def fetch_send_as_aliases(self, tenant_id: str, user_id: int) -> tuple[str, ...]:
        _ = (tenant_id, user_id)
        return ("owner@acme.io",)

    async def fetch_stratified_90d(
        self,
        tenant_id: str,
        user_id: int,
        since_utc: datetime,
    ) -> tuple[list[RawIngressEnvelope], str | None]:
        _ = (tenant_id, user_id, since_utc)
        return [], "hid_100"

    async def fetch_history_delta(
        self,
        tenant_id: str,
        user_id: int,
        start_history_id: str,
    ) -> tuple[list[RawIngressEnvelope], str]:
        _ = (tenant_id, user_id, start_history_id)
        items = list(self.history_deltas)
        self.history_deltas.clear()
        return items, self.next_history_id

    async def search_archive_messages(
        self,
        tenant_id: str,
        user_id: int,
        query: str,
        max_results: int = 20,
    ) -> list[RawIngressEnvelope]:
        _ = (tenant_id, user_id, query, max_results)
        return []

    async def create_native_draft(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        to_handles: Sequence[str],
        cc_handles: Sequence[str],
        subject: str,
        body_text: str,
    ) -> str:
        draft_id = f"g_draft_{len(self.native_drafts) + 1}"
        self.native_drafts.append(
            {
                "tenant_id": tenant_id,
                "user_id": user_id,
                "external_thread_id": external_thread_id,
                "to": list(to_handles),
                "cc": list(cc_handles),
                "subject": subject,
                "body": body_text,
            }
        )
        return draft_id

    async def send_mime_message(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        to_handles: Sequence[str],
        cc_handles: Sequence[str],
        subject: str,
        body_text: str,
        in_reply_to_msg_id: str | None = None,
        attachments: Sequence[tuple[str, str, bytes]] = (),
    ) -> str:
        msg_id = f"g_sent_{len(self.sent_messages) + 1}"
        self.sent_messages.append(
            {
                "msg_id": msg_id,
                "tenant_id": tenant_id,
                "user_id": user_id,
                "external_thread_id": external_thread_id,
                "to": list(to_handles),
                "cc": list(cc_handles),
                "subject": subject,
                "body": body_text,
                "in_reply_to": in_reply_to_msg_id,
                "attachments": list(attachments),
            }
        )
        return msg_id

    async def has_external_sent_reply_since(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        since_utc: datetime,
    ) -> bool:
        _ = (tenant_id, user_id, since_utc)
        return external_thread_id in self.external_sent_threads


class _FakePmPort:
    def __init__(self) -> None:
        self.issues: list[dict[str, Any]] = []

    def parse_inbound_issue_webhook(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        payload: Mapping[str, Any],
    ) -> RawIngressEnvelope | None:
        _ = (tenant_id, user_id, provider, payload)
        return None

    async def create_or_comment_issue(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        project_or_issue_key: str,
        title: str,
        body: str,
    ) -> dict[str, str]:
        _ = (tenant_id, user_id)
        ext_key = f"{project_or_issue_key}-101"
        self.issues.append(
            {
                "provider": provider.value,
                "external_key": ext_key,
                "title": title,
                "body": body,
            }
        )
        return {
            "external_key": ext_key,
            "external_url": f"https://jira.example/browse/{ext_key}",
            "outbox_item_id": f"pm_out_{len(self.issues)}",
        }


class _FakeCrmPort:
    def __init__(self) -> None:
        self.notes: list[dict[str, Any]] = []

    async def lookup_account_and_open_deals(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        email_or_domain: str,
    ) -> dict[str, Any] | None:
        _ = (tenant_id, user_id, provider, email_or_domain)
        return None

    async def append_approved_deal_note(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        deal_id: str,
        note_text: str,
        dek_scope: str,
    ) -> str:
        _ = (tenant_id, user_id)
        note_id = f"crm_note_{len(self.notes) + 1}"
        self.notes.append(
            {
                "provider": provider.value,
                "deal_id": deal_id,
                "note": note_text,
                "dek_scope": dek_scope,
            }
        )
        return note_id


@pytest.mark.asyncio
async def test_plugin_entry_point_discovery_lifecycle_and_sub50ms_account_link(
    tmp_path: Path,
) -> None:
    """Verify `release100.cartridges` entry point, `PluginLoader`, hooks, `< 50ms` link & `< 1.0s` shutdown."""
    eps = [
        ep
        for ep in entry_points(group="release100.cartridges")
        if ep.name == "mail_organizer"
    ]
    assert len(eps) == 1
    loaded_cls = eps[0].load()
    assert loaded_cls is MailOrganizerApplication

    loader = PluginLoader(apps_root=tmp_path / "empty_apps", enabled_apps=["mail_organizer"])
    descriptors = loader.discover_descriptors()
    assert "mail_organizer" in descriptors
    assert descriptors["mail_organizer"].source == "entry_point"

    clock = ManualSteppingClock(datetime(2026, 8, 1, 9, 0, tzinfo=timezone.utc))
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox.db")
    cfg = MailOrganizerSettings(
        vaults_root_dir=tmp_path / "vaults",
        enable_background_daemons=False,
    )
    b1_engine = create_engine(
        f"sqlite:///{(tmp_path / 'b1.db').as_posix()}",
        future=True,
        connect_args={"check_same_thread": False},
    )
    app = MailOrganizerApplication(
        settings=cfg,
        clock=clock,
        engine=b1_engine,
        outbox=outbox,
    )

    assert app.app_id == "mail_organizer"
    assert app.has_poller is True
    assert app.dashboard_url == "/admin/apps/mail-organizer/workspace"
    assert set(app.get_metadata().tables.keys()) == set(EXPECTED_TENANT_SHARED_TABLES)
    assert len(app.get_mcp_tools()) == 11
    assert len(app.get_convenience_routes()) == 1
    assert app.get_whatsapp_handler() is not None

    host = FastAPI()
    host.include_router(app.get_ui_router())
    route_paths = set(host.openapi()["paths"].keys())
    assert "/admin/apps/mail-organizer/workspace" in route_paths
    assert "/admin/apps/mail-organizer/admin-console" in route_paths
    assert "/admin/apps/mail-organizer/connectors" in route_paths
    assert "/mail/triage/{card_token}" in route_paths
    assert "/mail/voice-brief/{token}" in route_paths
    assert "/webhooks/omnichannel/whatsapp-coex" in route_paths

    app.on_startup()
    is_running, _ = app.toggle_poller()
    assert is_running is True
    assert app.get_poller_status() == "RUNNING"
    is_running_after, _ = app.toggle_poller()
    assert is_running_after is False
    assert app.get_poller_status() == "STOPPED"

    # Warm SQLite library once, then verify on_account_linked executes in < 50ms
    app.container.ensure_user_vault("warmup_tenant", 999)
    t_start = time.perf_counter()
    await app.on_account_linked(
        user_id=10,
        provider="google",
        details={"tenant_id": "acme_t", "email": "owner@acme.io"},
    )
    elapsed_ms = (time.perf_counter() - t_start) * 1000.0
    assert elapsed_ms < 50.0, f"on_account_linked took {elapsed_ms:.2f}ms (budget < 50ms)"
    assert app.container.vault_pool.resolve_vault_path("acme_t", 10).is_file()

    # Open an active handle in RAM, then verify on_shutdown zeroes & closes in < 1.0s
    async with app.container.vault_pool.acquire_user_session("acme_t", 10, write=False):
        pass
    assert app.container.vault_pool.active_handle_count >= 1

    t_shut = time.perf_counter()
    app.on_shutdown()
    shut_secs = time.perf_counter() - t_shut
    assert shut_secs < 1.0
    assert app.container.vault_pool.active_handle_count == 0


@pytest.mark.asyncio
async def test_internal_email_o1_reference_id_reply_correlation_and_barrier_completion(
    tmp_path: Path,
) -> None:
    """Verify `INTERNAL_EMAIL` `O1` dispatch -> `GMAIL_DELTA` reply correlation -> `JEV-04` -> `READY_TO_SEND`."""
    clock = ManualSteppingClock(datetime(2026, 8, 2, 10, 0, tzinfo=timezone.utc))
    fake_mail = _FakeMailPort()
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox_o1.db")
    app = MailOrganizerApplication(
        container=MailOrganizerContainer.create_sqlite_test_container(
            tmp_path,
            clock=clock,
            mail_port=fake_mail,
            outbox=outbox,
        )
    )
    container = app.container
    tenant_id = "t_o1"
    user_id = 5
    container.ensure_user_vault(tenant_id, user_id)

    # Seed user profile, staff contact, and parent thread awaiting internal O1 input
    chase_id = "chase_o1_email_1"
    parent_tid = "thr_parent_arc_77"
    async with container.vault_pool.acquire_user_session(
        tenant_id, user_id, write=True
    ) as handle:
        prof_repo = VaultProfileAndConsentRepo(
            handle.session, container.cipher, handle.keys, clock=clock
        )
        prof_repo.upsert_user_profile(
            current_title="VP Sales",
            self_aliases=("owner@acme.io",),
            owned_domains=("acme.io",),
            initial_history_id="hid_100",
            last_history_id="hid_100",
            bootstrap_completed_utc=clock.now_utc(),
            user_id=user_id,
        )
        contact_repo = ContactAndIdentityRepo(
            handle.session, container.cipher, handle.keys, clock=clock
        )
        staff_c = contact_repo.upsert_contact(
            handle="finance.lead@acme.io",
            display_name="Finance Lead",
            relationship_tier=RelationshipTier.STAFF,
        )
        assert staff_c is not None
        proj_repo = ProjectAndSituationRepo(
            handle.session, container.cipher, handle.keys, clock=clock
        )
        sit = proj_repo.create_or_update_situation(
            canonical_title="PO-9901 Margin Approval",
            dek_scope=DekScope.WORK,
        )
        thr_repo = ThreadAndEventRepo(
            handle.session, container.cipher, handle.keys, clock=clock
        )
        thr_repo.upsert_thread(
            external_thread_id="ext_parent_9901",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
            recipient_action=RecipientAction.DELEGATE_OR_CHASE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Renewal Quote [PO-9901] Client Request",
            situation_id=sit.situation_id,
            ball_in_court=BallInCourt.DELEGATEE,
            allow_one_tap_approve=False,
            card_summary="Client asked for confirmed delivery date on PO-9901.",
            thread_id=parent_tid,
        )
        draft_repo = DraftAndChaseRepo(
            handle.session, container.cipher, handle.keys, clock=clock
        )
        draft_repo.create_staff_chases(
            parent_tid,
            [
                RedactedStaffAskSpec(
                    chase_id=chase_id,
                    barrier_group_id="bg_9901",
                    delegate_contact_id=staff_c.contact_id,
                    delivery_channel=StaffChaseChannel.INTERNAL_EMAIL,
                    redacted_question_1line="What is the confirmed warehouse ship date for PO-9901?",
                    forbidden_terms_stripped=(),
                    sla_cutoff_utc=clock.now_utc() + timedelta(hours=3),
                )
            ],
            status=StaffChaseStatus.STAGED_AWAITING_TAP,
        )

    from mail_organizer_v1.surfaces.mobile_card_routes import ThreadCardOverlayMeta

    app.card_service.set_thread_overlay(
        tenant_id,
        user_id,
        parent_tid,
        ThreadCardOverlayMeta(
            external_thread_id="ext_parent_9901",
            sender_handle="buyer@client.org",
            sender_display_name="Client Buyer",
            recipient_tier=RelationshipTier.CLIENT,
        ),
    )

    # 1. Dispatch 1-Tap INTERNAL_EMAIL ask via UserDecisionOrchestrator
    disp_res = await container.decision_orchestrator.dispatch_one_tap_ask(
        tenant_id=tenant_id,
        user_id=user_id,
        thread_id=parent_tid,
    )
    assert len(disp_res["dispatched_chases"]) == 1
    sent_o1_msg_id = disp_res["dispatched_chases"][0]["outbound_msg_id"]
    assert fake_mail.sent_messages[-1]["subject"].startswith("Re: [Internal Check]")
    assert "PO-9901" in fake_mail.sent_messages[-1]["subject"]

    # 2. Staff replies via Email (`GMAIL_DELTA`) referencing PO-9901 & In-Reply-To
    clock.advance(15 * 60)
    fake_mail.history_deltas.append(
        RawIngressEnvelope(
            tenant_id=tenant_id,
            user_id=user_id,
            channel=ChannelKind.EMAIL,
            external_msg_id="msg_staff_reply_9901",
            external_thread_id="o1_gmail_thr_9901",
            direction=EventDirection.INBOUND,
            sender_handle="finance.lead@acme.io",
            sender_display_name="Finance Lead",
            to_handles=("owner@acme.io",),
            cc_handles=(),
            bcc_detected=False,
            headers_map={"In-Reply-To": sent_o1_msg_id},
            spf_dkim_status="PASS",
            subject="Re: [Internal Check] Renewal Quote [PO-9901] Client Request",
            body_text="Warehouse confirmed PO-9901 ships on 14 August from Pune hub.",
            occurred_at_utc=clock.now_utc(),
        )
    )

    poll_out = await container.poller_daemon.poll_user_once(tenant_id, user_id)
    assert poll_out["enqueued_deltas"] == 1

    drain_out = await container.enrichment_worker.drain_user_queue(tenant_id, user_id)
    assert len(drain_out) == 1
    ev0 = drain_out[0]["result"]["events"][0]
    assert ev0["kind"] == "STAFF_CHASE_REPLY"
    assert ev0["chase_status"] == StaffChaseStatus.ANSWERED.value
    assert ev0["barrier_complete"] is True

    # Verify parent thread promoted to ACTION_QUEUE / READY_TO_SEND with re-staged draft!
    async with container.vault_pool.acquire_user_session(
        tenant_id, user_id, write=False
    ) as r_handle:
        r_thr_repo = ThreadAndEventRepo(
            r_handle.session, container.cipher, r_handle.keys, clock=clock
        )
        updated_parent = r_thr_repo.get_thread_by_id(parent_tid)
        assert updated_parent is not None
        assert updated_parent.ui_zone == UiZone.ACTION_QUEUE
        assert updated_parent.workflow_state == ThreadWorkflowState.READY_TO_SEND
        assert updated_parent.ball_in_court == BallInCourt.USER

        r_atom_repo = SemanticAtomAndFactRepo(
            r_handle.session, container.cipher, r_handle.keys, clock=clock
        )
        atoms = r_atom_repo.list_situation_hot_atoms(sit.situation_id)
        assert any("14 August" in a.rev_current_value for a in atoms)

    await container.vault_pool.close_all_and_zero_ram()


@pytest.mark.asyncio
async def test_undo_hold_coordinator_outbox_transmitter_poller_maintenance_and_decisions(
    tmp_path: Path,
) -> None:
    """Verify UndoHold -> Outbox transmitter, Poller M2/17:00/60m O1, Maintenance 02:00 & Workflow."""
    # Start at 11:35 UTC = 17:05 Asia/Kolkata (Wednesday 2026-08-05, working day >= 17:00 local!)
    clock = ManualSteppingClock(datetime(2026, 8, 5, 11, 35, tzinfo=timezone.utc))
    fake_mail = _FakeMailPort()
    fake_pm = _FakePmPort()
    fake_crm = _FakeCrmPort()
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox_full.db")

    app = MailOrganizerApplication(
        container=MailOrganizerContainer.create_sqlite_test_container(
            tmp_path,
            clock=clock,
            mail_port=fake_mail,
            pm_port=fake_pm,
            crm_port=fake_crm,
            outbox=outbox,
        )
    )
    container = app.container
    tenant_id = "t_full"
    user_id = 8
    container.ensure_user_vault(tenant_id, user_id)

    # Seed live thread via MobileCardSurfaceService.seed_card_fixture
    await app.card_service.seed_card_fixture(
        tenant_id=tenant_id,
        user_id=user_id,
        thread_id="thr_live_1",
        external_thread_id="ext_live_1",
        subject="Enterprise SLA Renewal",
    )

    # 1. Stage + Approve via get_workflow().execute(...) -> UNDO_HOLD -> Undo -> Re-Approve -> Sweep -> Transmit
    workflow = app.get_workflow()
    stage_res = await workflow.execute(
        {
            "action": "stage_draft",
            "tenant_id": tenant_id,
            "user_id": user_id,
            "thread_id": "thr_live_1",
            "raw_voice_gist": "Confirm renewal terms and Q3 kickoff schedule.",
        }
    )
    draft_id = stage_res["draft"]["draft_id"]
    ver1 = int(stage_res["draft"]["draft_version"])

    app_res = await workflow.execute(
        {
            "action": "approve_draft",
            "tenant_id": tenant_id,
            "user_id": user_id,
            "thread_id": "thr_live_1",
            "draft_id": draft_id,
            "expected_draft_version": ver1,
        }
    )
    assert app_res["status"] == DraftStatus.UNDO_HOLD.value

    # Undo within 10s (< 30s grace window)
    clock.advance(seconds=10)
    undo_res = await workflow.execute(
        {
            "action": "undo_draft",
            "tenant_id": tenant_id,
            "user_id": user_id,
            "thread_id": "thr_live_1",
            "draft_id": draft_id,
        }
    )
    assert undo_res["status"] == DraftStatus.STAGED.value
    ver_after_undo = int(undo_res["draft"]["draft_version"])

    # Re-approve and advance past 30s grace window -> UndoHoldCoordinator sweeps into PlatformOutboxQueue
    await container.decision_orchestrator.approve_draft(
        tenant_id=tenant_id,
        user_id=user_id,
        thread_id="thr_live_1",
        draft_id=draft_id,
        expected_draft_version=ver_after_undo,
    )
    clock.advance(seconds=31)
    sweep_res = await container.undo_coordinator.sweep_user_undo_holds(tenant_id, user_id)
    assert sweep_res["queued_draft_ids"] == [draft_id]
    assert app.get_pending_outbox_count() == 1

    # Drain outbox via app.get_outbox_transmitter() (exact keyword signature used by OutboxSynchronizer)
    transmitter = app.get_outbox_transmitter()
    pending_items = outbox.get_pending(limit=10)
    assert len(pending_items) == 1
    ok, sent_id = await transmitter(
        target=pending_items[0]["target"],
        payload=json.loads(pending_items[0]["payload_json"]),
    )
    assert ok is True
    assert sent_id.startswith("g_sent_")
    outbox.mark_synced(pending_items[0]["item_id"])
    assert app.get_pending_outbox_count() == 0

    # Export to Jira & Salesforce via UserDecisionOrchestrator
    pm_exp = await container.decision_orchestrator.export_work_item(
        tenant_id=tenant_id,
        user_id=user_id,
        thread_id="thr_live_1",
        provider=ExternalProviderKey.JIRA,
        target_key="OPS",
        title="Track renewal kickoff",
    )
    assert pm_exp["status"] == "EXPORT_QUEUED"
    assert len(fake_pm.issues) == 1

    crm_exp = await container.decision_orchestrator.export_work_item(
        tenant_id=tenant_id,
        user_id=user_id,
        thread_id="thr_live_1",
        provider=ExternalProviderKey.SALESFORCE,
        target_key="DEAL-77",
        note_text="Approved enterprise renewal terms.",
        relationship_tier=RelationshipTier.CLIENT,
    )
    assert crm_exp["status"] == "EXPORT_QUEUED"
    assert len(fake_crm.notes) == 1

    # Public webmail domain sweep guard
    with pytest.raises(InvalidHandoverPayloadError):
        await container.decision_orchestrator.update_screener_rule(
            tenant_id=tenant_id,
            user_id=user_id,
            sender_handle="spammer@gmail.com",
            sweep_entire_domain=True,
        )

    # 2. Seed M1 overdue thread, OWED_TO_ME due commitment, and expired O1 chase -> test PollerDaemon
    async with container.vault_pool.acquire_user_session(
        tenant_id, user_id, write=True
    ) as w_handle:
        thr_repo = ThreadAndEventRepo(
            w_handle.session, container.cipher, w_handle.keys, clock=clock
        )
        cmt_repo = CommitmentAndOccasionRepo(
            w_handle.session, container.cipher, w_handle.keys, clock=clock
        )
        atom_repo = SemanticAtomAndFactRepo(
            w_handle.session, container.cipher, w_handle.keys, clock=clock
        )
        draft_repo = DraftAndChaseRepo(
            w_handle.session, container.cipher, w_handle.keys, clock=clock
        )
        contact_repo = ContactAndIdentityRepo(
            w_handle.session, container.cipher, w_handle.keys, clock=clock
        )
        staff_c = contact_repo.upsert_contact(
            handle="ops@acme.io",
            display_name="Ops Staff",
            relationship_tier=RelationshipTier.STAFF,
        )
        assert staff_c is not None

        # M1 thread with overdue SLA
        thr_repo.upsert_thread(
            external_thread_id="ext_m1_due",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
            recipient_action=RecipientAction.DELEGATE_OR_CHASE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Subordinate Escalation Check",
            managerial_mode=ManagerialMode.M1_QUIET_WATCH,
            ball_in_court=BallInCourt.DELEGATEE,
            sla_due_utc=clock.now_utc() - timedelta(minutes=5),
            thread_id="thr_m1_due",
        )
        # OWED_TO_ME thread + commitment due today at >= 17:00 Asia/Kolkata
        thr_repo.upsert_thread(
            external_thread_id="ext_chaser_17h",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
            recipient_action=RecipientAction.COMMIT_DELIVERABLE,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Vendor Delivery ETA",
            ball_in_court=BallInCourt.COUNTERPARTY,
            thread_id="thr_chaser_17h",
        )
        ev_c = thr_repo.append_event(
            thread_id="thr_chaser_17h",
            external_msg_id="ev_chaser_1",
            root_claim_hash="abcdef0123456789abcdef0123456789",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=clock.now_utc() - timedelta(days=2),
            raw_body="We will deliver the server rack.",
            normalized_text="We will deliver the server rack.",
        )
        old_atom = SemanticAtomDto(
            atom_id="atom_old_decay_1",
            source_event_id=ev_c.event_id,
            dek_scope=DekScope.WORK,
            atom_kind=AtomKind.FACT,
            polarity=Polarity.AFFIRMED,
            epistemic_status=EpistemicStatus.PROPOSED,
            volatility_class=FactVolatility.VOLATILE_LIVE_STATE,
            memory_tier=MemoryTier.WARM_RECENT,
            activation_score=0.22,
            entity_slot_key="rack_shipping_note",
            rev_current_value="Courier dispatched from warehouse",
            citation_prose_atom="Courier dispatched",
            evidence_quote_span="Courier dispatched",
            valid_from_utc=clock.now_utc() - timedelta(days=30),
        )
        atom_repo.insert_atom(old_atom, recorded_at_utc=clock.now_utc() - timedelta(days=30))
        cmt_repo.upsert_commitment(
            CommitmentDto(
                commitment_id="cmt_owed_17h",
                atom_id=old_atom.atom_id,
                thread_id="thr_chaser_17h",
                dek_scope=DekScope.WORK,
                direction=CommitmentDirection.OWED_TO_ME,
                status=CommitmentStatus.COMMITTED,
                polarity=Polarity.AFFIRMED,
                deadline_type=DeadlineType.HARD_SLA,
                counterparty_tz="Asia/Kolkata",
                due_at_utc=clock.now_utc() - timedelta(hours=1),
                title_short="Deliver server rack shipment",
                evidence_quote="We will deliver the server rack.",
            )
        )
        # Overdue O1 staff chase
        thr_repo.upsert_thread(
            external_thread_id="ext_o1_timeout",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
            recipient_action=RecipientAction.DELEGATE_OR_CHASE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Urgent Cutoff Thread",
            ball_in_court=BallInCourt.DELEGATEE,
            thread_id="thr_o1_timeout",
        )
        draft_repo.create_staff_chases(
            "thr_o1_timeout",
            [
                RedactedStaffAskSpec(
                    chase_id="chase_expired_1",
                    delegate_contact_id=staff_c.contact_id,
                    delivery_channel=StaffChaseChannel.WHATSAPP,
                    redacted_question_1line="Confirm stock count?",
                    forbidden_terms_stripped=(),
                    sla_cutoff_utc=clock.now_utc() - timedelta(minutes=2),
                )
            ],
            status=StaffChaseStatus.PENDING_REPLY,
        )

    poll_summary = await container.poller_daemon.poll_all_once()
    assert poll_summary["m2_escalated"] == 1
    assert poll_summary["chasers_staged"] == 1
    assert poll_summary["o1_timeouts_escalated"] == 1

    # Confirm revocation checklist cancelling commitment so atom_old_decay_1 is eligible for 02:00 decay
    rev_out = await container.decision_orchestrator.confirm_revocation_checklist(
        tenant_id=tenant_id,
        user_id=user_id,
        thread_id="thr_chaser_17h",
        decisions=[
            RevocationChecklistItem(
                commitment_id="cmt_owed_17h",
                title_short="Deliver server rack shipment",
                recommended_action="CANCEL",
                owner_selected_keep=False,
            )
        ],
    )
    assert "cmt_owed_17h" in rev_out["cancelled_commitment_ids"]

    # 3. Advance clock to 20:45 UTC = 02:15 Asia/Kolkata next morning -> MaintenanceDecayDaemon
    clock.set_utc(datetime(2026, 8, 5, 20, 45, tzinfo=timezone.utc))
    maint_res = await container.maintenance_daemon.run_maintenance_for_user(
        tenant_id, user_id, force=False
    )
    assert maint_res["executed"] is True
    assert "atom_old_decay_1" in maint_res["evicted_ram_atom_ids"]

    # 4. Advance clock >= 31 minutes -> PollerDaemon evicts idle :memory: handle
    clock.advance(31 * 60)
    evict_summary = await container.poller_daemon.poll_all_once()
    assert evict_summary["evicted_idle_handles"] >= 1
    assert container.vault_pool.active_handle_count == 0


@pytest.mark.asyncio
async def test_sent_mail_replay_programmatic_jsonl_mbox_and_cli_self_test(
    tmp_path: Path,
) -> None:
    """Verify `run_sent_mail_replay.py` across synthetic, `.jsonl`, `.mbox`, and `--self-test` CLI."""
    corpus = build_synthetic_replay_corpus()
    report = await replay_corpus_async(corpus)
    assert report.total_messages == 28
    assert all(v >= 1 for v in report.bucket_distribution.values())
    assert report.style_converged is True
    assert report.cross_cohort_slang_leaks == 0
    assert report.bcc_leak_count == 0

    # Round-trip via .jsonl
    jsonl_path = tmp_path / "corpus.jsonl"
    jsonl_path.write_text(
        "\n".join(env.model_dump_json() for env in corpus) + "\n",
        encoding="utf-8",
    )
    loaded_jsonl = load_replay_envelopes_from_path(jsonl_path)
    assert len(loaded_jsonl) == len(corpus)

    # Round-trip via .mbox
    mbox_path = tmp_path / "sample.mbox"
    mb = mailbox.mbox(str(mbox_path), create=True)
    try:
        msg = EmailMessage()
        msg["From"] = "Elena CEO <elena.ceo@enterprise-vip.com>"
        msg["To"] = "owner@acme.io"
        msg["Subject"] = "Board Deck Approval"
        msg["Message-ID"] = "<mbox-1@enterprise-vip.com>"
        msg["Date"] = "Wed, 01 Jul 2026 10:00:00 +0000"
        msg.set_content("Please confirm the Q3 board deck figures?")
        mb.add(msg)
        mb.flush()
    finally:
        mb.close()
    loaded_mbox = load_replay_envelopes_from_path(mbox_path)
    assert len(loaded_mbox) == 1
    assert loaded_mbox[0].sender_handle == "elena.ceo@enterprise-vip.com"

    # CLI --self-test with --output-json exits 0
    out_json = tmp_path / "replay_report.json"
    exit_code = replay_cli_main(["--self-test", "--output-json", str(out_json)])
    assert exit_code == 0
    assert out_json.is_file()
    saved = json.loads(out_json.read_text(encoding="utf-8"))
    assert saved["style_converged"] is True
    assert saved["outbound_network_calls"] == 0


@pytest.mark.asyncio
async def test_ops_daemons_mail_poller_manager_compat_bridge(
    tmp_path: Path,
) -> None:
    """Verify `ops_control_plane` `/ops/daemons` `MailPollerManager` compatibility bridge."""
    settings = MailOrganizerSettings(
        vaults_root_dir=tmp_path / "vaults_mgr",
        enable_background_daemons=False,
        poller_interval_seconds=15.0,
    )
    app = MailOrganizerApplication(settings=settings)
    try:
        from apps.mail_organizer.services.poller_manager import MailPollerManager

        MailPollerManager.reset_instance()
        mgr = MailPollerManager.get_instance()

        st0 = mgr.get_status()
        assert st0["is_running"] is False
        assert st0["status"] == "STOPPED"
        assert mgr._worker.poll_interval == 15

        assert mgr.start(poll_interval_seconds=20) is True
        st1 = mgr.get_status()
        assert st1["is_running"] is True
        assert st1["status"] == "RUNNING"
        assert st1["poll_interval_seconds"] == 20
        assert mgr._worker.poll_interval == 20

        assert mgr.toggle() is False
        st2 = mgr.get_status()
        assert st2["is_running"] is False
        assert st2["sentinel_active"] is True

        assert mgr.toggle() is True
        assert mgr.is_running() is True
    finally:
        app.on_shutdown()


@pytest.mark.asyncio
async def test_lazy_drafting_fail_closed_composer_anti_echo_and_gemini_embedding(
    tmp_path: Path,
) -> None:
    """Verify lazy inbound drafting, fail-closed `require_sys2=True`, anti-echo gate & `gemini-embedding-001`."""
    from mail_organizer_v1.cognition.llm_schema_adapter import (
        DeterministicOfflineInferenceAdapter,
        Sys2UnavailableError,
    )
    from mail_organizer_v1.contracts.enums import DraftMode, DraftStatus
    from mail_organizer_v1.contracts.envelopes import StagedDraftDto
    from mail_organizer_v1.drafting.bayesian_style import resolve_owner_display_name
    from mail_organizer_v1.drafting.safety_verifier import verify_outbound_draft_safety
    from mail_organizer_v1.drafting.voice_gist_composer import compose_voice_gist_draft
    from mail_organizer_v1.platform_ext.media_and_embedding_bridge import MediaAndEmbeddingBridge

    # 1. Default embedding model is gemini-embedding-001
    settings = MailOrganizerSettings(
        vaults_root_dir=tmp_path / "vaults_lazy",
        enable_background_daemons=False,
    )
    assert settings.embedding_model == "gemini-embedding-001"
    bridge = MediaAndEmbeddingBridge()
    assert bridge._embedding_model == "gemini-embedding-001"

    # 2. Owner display name resolves human name, never job title or 'Account Owner'
    assert (
        resolve_owner_display_name(
            explicit_full_name="Priya Kulkarni",
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
        )
        == "Priya Kulkarni"
    )
    assert (
        resolve_owner_display_name(
            explicit_full_name="Account Owner",
            self_aliases=("priya.kulkarni@meridianadvisory.in",),
        )
        == "Priya Kulkarni"
    )

    # 3. Fail-closed composer when SYS2 throws on require_sys2=True (0 fallback prose!)
    from mail_organizer_v1.cognition.llm_schema_adapter import SchemaT
    from mail_organizer_v1.contracts.enums import DraftDispatchMode

    class _FailingSys2Adapter(DeterministicOfflineInferenceAdapter):
        async def run_structured_sys2(
            self,
            call_id: str,
            schema_cls: type[SchemaT],
            temp: float,
            max_in_tokens: int,
            trusted_ctx: str,
            untrusted_data: str,
        ) -> SchemaT:
            _ = (call_id, schema_cls, temp, max_in_tokens, trusted_ctx, untrusted_data)
            raise Sys2UnavailableError("Simulated Gemini 503 outage")

    now = datetime(2026, 8, 17, 10, 0, tzinfo=timezone.utc)
    failed_out = await compose_voice_gist_draft(
        thread_id="thr_fail_closed",
        parent_subject="Supply Chain Control Tower Blueprint - billable effort",
        to_handles=("markus@nordiccloud.se",),
        recipient_display_name="Markus Keller",
        owner_display_name="Priya Kulkarni",
        raw_voice_gist="Tell Markus no way we do 380 hours, confirm 390 hours",
        inference_port=_FailingSys2Adapter(),
        require_sys2=True,
        now_utc=now,
    )
    assert failed_out.staged_draft.status == DraftStatus.DRAFT_GENERATION_FAILED
    assert failed_out.allow_one_tap_approve is False
    assert failed_out.staged_draft.body_text == ""
    assert len(failed_out.staged_draft.voice_gist_pills) >= 1

    # 4. GATE-3 anti-echo & GATE-4 {First} placeholder rejection
    echoed_draft = StagedDraftDto(
        draft_id="dr_echo_1",
        thread_id="thr_echo_1",
        draft_version=1,
        status=DraftStatus.STAGED,
        draft_mode=DraftMode.FULL_PROSE_DRAFT,
        dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
        to_handles=("markus@nordiccloud.se",),
        cc_handles=(),
        subject="Re: Supply Chain Control Tower Blueprint - billable effort",
        body_text=(
            "Hello {First},\n\n"
            "Address: Are we still working off the 380 hours for the Supply Chain Control Tower Blueprint, or did that change?\n\n"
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
    safety_rep = await verify_outbound_draft_safety(
        echoed_draft,
        sender_asks=(
            "Are we still working off the 380 hours for the Supply Chain Control Tower Blueprint, or did that change?",
        ),
        now_utc=now,
    )
    assert safety_rep.gate3_dq4_passed is False
    assert safety_rep.gate4_dq5_passed is False
    assert safety_rep.verified_draft.status == DraftStatus.DRAFT_GENERATION_FAILED
    assert safety_rep.allow_one_tap_approve is False

    # 5. Lazy inbound triage: unanswered client question produces 0 staged drafts (NEEDS_DECISION)
    clock = ManualSteppingClock(now)
    container = MailOrganizerContainer(
        settings=settings,
        clock=clock,
        inference_port=DeterministicOfflineInferenceAdapter(),
    )
    container.ensure_user_vault("meridian", 4)
    res = await container.enrichment_worker.process_omnichannel_envelope(
        RawIngressEnvelope(
            tenant_id="meridian",
            user_id=4,
            channel=ChannelKind.EMAIL,
            external_msg_id="msg_markus_1",
            external_thread_id="thr_markus_1",
            direction=EventDirection.INBOUND,
            sender_handle="markus@nordiccloud.se",
            sender_display_name="Markus Keller",
            to_handles=("priya.kulkarni@meridianadvisory.in",),
            cc_handles=(),
            bcc_detected=False,
            headers_map={},
            spf_dkim_status="PASS",
            subject="Supply Chain Control Tower Blueprint - billable effort",
            body_text="Are we still working off the 380 hours for the Supply Chain Control Tower Blueprint, or did that change?",
            occurred_at_utc=now,
        )
    )
    assert res["draft_id"] is None
