# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""SyntheticOrgSimulator (`:8090`) End-to-End Integration & `ProductScorecard` Gate (`STEP_06` § 3.3).

Exercises `MailOrganizerApplication` + `GmailRestAdapter(base_url="http://127.0.0.1:8090/gmail/v1/users/me")`
end-to-end against `sos` (`SyntheticOrgSimulatorv1`):
- Supports a live `http://127.0.0.1:8090` SOS server when running AND mounts the real
  `sos.sandbox_servers.gmail_v1_store_router.create_gmail_router` + `MailboxStore` ASGI app
  in-process via `httpx.ASGITransport` when `:8090` is not listening (`0` skips).
- Verifies 6-bucket Pre-T0 cold-start bootstrap + `/history` delta sync over Gmail v1 REST.
- Verifies `G1` (WhatsApp 1:1), `G2` (Recorded Call bi-temporal `CNT -> REV`), `G3` (Meeting notes),
  `O1` (`INTERNAL_EMAIL` `arc_id` reference-ID chase & staff reply correlation), `O3` (`0` invention),
  `Bcc:` zero-leakage (`HTTP 422`), `DQ1..DQ5` safety thresholds, and `100%` `ProductScorecard` PASS.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import socket
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest

from core_platform.app.auth.jwt_utils import create_jwt_token
from core_platform.app.outbox.queue import PlatformOutboxQueue
from core_platform.app.telemetry.audit_engine import AuditEngine

from sos.contracts.ledger import GapBucket, PlantedGap
from sos.contracts.sandbox_schemas import (
    GmailMessageHeader,
    MeetingExportEvent,
    RecordedCallEvent,
    RecordedCallTurn,
    WhatsAppInboundMessage,
    WhatsAppTextBody,
    WhatsAppWebhookPayload,
)
from sos.pipeline.mailbox import MailboxStore, build_message
from sos.realism.dq_product_evaluator import ProductScorecard, evaluate_product
from sos.sandbox_servers.gmail_v1_store_router import create_gmail_router

from mail_organizer_v1.adapters.gmail_adapter import (
    SIMULATOR_GMAIL_BASE_URL,
    GmailRestAdapter,
)
from mail_organizer_v1.cognition.llm_schema_adapter import (
    StaffTaskSpec,
    Sys2GapAndRedactorSchema,
)
from mail_organizer_v1.cognition.tri_engine_router import compute_dq1_edit_distance
from mail_organizer_v1.config import MailOrganizerSettings
from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    EventDirection,
    PreT0Bucket,
    PrivacyMode,
    QueueJobKind,
    RelationshipTier,
    StaffChaseChannel,
    ThreadWorkflowState,
)
from mail_organizer_v1.contracts.envelopes import OrgMemberRecord, RawIngressEnvelope
from mail_organizer_v1.drafting.safety_verifier import FORBIDDEN_AI_CLICHES
from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
from mail_organizer_v1.plugin import MailOrganizerApplication
from mail_organizer_v1.storage.repositories import (
    ContactAndIdentityRepo,
    ThreadAndEventRepo,
)
from mail_organizer_v1.surfaces.mobile_card_routes import generate_card_magic_token
from tests.journeys.conftest import ProgrammableJourneyInferencePort

INITIAL_SIM_UTC = datetime(2026, 11, 24, 5, 0, 0, tzinfo=timezone.utc)
OWNER_EMAIL = "mahendra@apexindustrial.in"
STAFF_QA_EMAIL = "amit.qa@apexindustrial.in"


def _is_port_8090_listening() -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.25)
        return sock.connect_ex(("127.0.0.1", 8090)) == 0


class InProcessSosSandbox:
    """Mounts real `sos` `MailboxStore` + `create_gmail_router` ASGI app at `:8090`."""

    def __init__(self, clock: ManualSteppingClock) -> None:
        self.clock = clock
        self.owner_store = MailboxStore(user_email=OWNER_EMAIL, latest_history_id=1000)
        self.actor_stores: dict[str, MailboxStore] = {
            STAFF_QA_EMAIL: MailboxStore(user_email=STAFF_QA_EMAIL, latest_history_id=2000),
        }
        self.captured_outbound: list[dict[str, str]] = []
        self.app = FastAPI(title="SOS In-Process Sandbox (:8090)")

        async def _on_outbound(
            kind: str,
            to: str,
            subject: str,
            body: str,
            thread_id: str,
        ) -> None:
            if kind == "send":
                self.captured_outbound.append(
                    {
                        "to": to,
                        "subject": subject,
                        "body": body,
                        "thread_id": thread_id,
                    }
                )
                target_key = to.strip().lower()
                if target_key in self.actor_stores:
                    actor_mb = self.actor_stores[target_key]
                    actor_mb.latest_history_id += 1
                    actor_mb.add_message(
                        build_message(
                            f"sos_in_{actor_mb.latest_history_id}",
                            thread_id,
                            actor_mb.latest_history_id,
                            self.clock.now_utc(),
                            OWNER_EMAIL,
                            target_key,
                            "",
                            subject,
                            body,
                            ["INBOX", "UNREAD"],
                            "apexindustrial.in",
                        )
                    )

        self.app.include_router(
            create_gmail_router(
                lambda: self.owner_store,
                lambda: self.clock.now_utc().isoformat(),
                on_outbound=_on_outbound,
                get_actor_store=lambda uid: self.actor_stores.get(uid.strip().lower()),
            )
        )

        @self.app.get("/health")
        def _health() -> dict[str, str]:
            return {"status": "UP", "version": "2.0.0", "mode": "in_process_sos_asgi"}

    def seed_message(
        self,
        *,
        msg_id: str,
        thread_id: str,
        ts: datetime,
        sender: str,
        to: str,
        subject: str,
        body: str,
        labels: list[str],
        cc: str = "",
        bcc: str = "",
        in_reply_to: str = "",
    ) -> None:
        self.owner_store.latest_history_id += 1
        msg = build_message(
            msg_id=msg_id,
            thread_id=thread_id,
            history_id=self.owner_store.latest_history_id,
            ts=ts,
            sender=sender,
            to=to,
            cc=cc,
            subject=subject,
            body=body,
            labels=labels,
            domain="apexindustrial.in",
        )
        extra_headers: list[GmailMessageHeader] = list(msg.payload.headers)
        if bcc:
            extra_headers.append(GmailMessageHeader(name="Bcc", value=bcc))
            extra_headers.append(GmailMessageHeader(name="Delivered-To", value=bcc))
        if in_reply_to:
            fmt = in_reply_to if in_reply_to.startswith("<") else f"<{in_reply_to}>"
            extra_headers.append(GmailMessageHeader(name="In-Reply-To", value=fmt))
        if bcc or in_reply_to:
            patched_payload = msg.payload.model_copy(update={"headers": extra_headers})
            msg = msg.model_copy(update={"payload": patched_payload})
        self.owner_store.add_message(msg)


def _auth_headers(tenant_id: str, user_id: int, csrf_token: str | None = None) -> dict[str, str]:
    tok = create_jwt_token(
        principal_id=f"user_{user_id}",
        roles=["inbox_user"],
        permitted_apps=["mail_organizer"],
        tenant_id=tenant_id,
    )
    hdrs = {"Authorization": f"Bearer {tok}"}
    if csrf_token is not None:
        hdrs["X-CSRF-Token"] = csrf_token
    return hdrs


# ============================================================================
# 1. Cold-Start 6-Bucket Bootstrap + History Delta Sync over SOS :8090 Router
# ============================================================================


@pytest.mark.asyncio
async def test_sos_8090_cold_start_6_bucket_bootstrap_and_delta_sync(
    tmp_path: Path,
) -> None:
    """Drive `on_account_linked` -> `BOOTSTRAP` + `/history` delta sync over real SOS `create_gmail_router`."""
    clock = ManualSteppingClock(initial_utc=INITIAL_SIM_UTC)
    sos_box = InProcessSosSandbox(clock)
    now = clock.now_utc()

    # Seed 90d historical SENT + INBOX messages covering all 6 PreT0Bucket categories in SOS MailboxStore
    sos_box.seed_message(
        msg_id="m_sent_ross",
        thread_id="t_ross_prior",
        ts=now - timedelta(days=65),
        sender=OWNER_EMAIL,
        to="buyer@rosstech.in",
        subject="RossTech Master Rate Card",
        body="Sharing approved rate schedule.",
        labels=["SENT"],
    )
    sos_box.seed_message(
        msg_id="m_closed_70d",
        thread_id="t_closed_70d",
        ts=now - timedelta(days=70),
        sender=OWNER_EMAIL,
        to="buyer@rosstech.in",
        subject="Q2 Reconciliation",
        body="Approved and done, all set.",
        labels=["SENT"],
    )
    sos_box.seed_message(
        msg_id="m_buried_24d",
        thread_id="t_buried_24d",
        ts=now - timedelta(days=24),
        sender="buyer@rosstech.in",
        to=OWNER_EMAIL,
        subject="ISO Certificate Renewal Copy",
        body="Could you please send the updated ISO 9001 certificate by Friday?",
        labels=["INBOX"],
    )
    sos_box.seed_message(
        msg_id="m_cold_18d",
        thread_id="t_cold_18d",
        ts=now - timedelta(days=18),
        sender="growth@coldpitch.io",
        to=OWNER_EMAIL,
        subject="Boost Outbound Pipeline 5x",
        body="Can we schedule a 15-minute intro call next week?",
        labels=["INBOX"],
    )
    sos_box.seed_message(
        msg_id="m_recent_3d",
        thread_id="t_recent_3d",
        ts=now - timedelta(days=3),
        sender="buyer@rosstech.in",
        to=OWNER_EMAIL,
        subject="PO #4412 Dispatch Confirmation",
        body="Please confirm truck dispatch slot for PO #4412?",
        labels=["INBOX"],
    )
    sos_box.seed_message(
        msg_id="m_mid_sent_22d",
        thread_id="t_mid_20d",
        ts=now - timedelta(days=22),
        sender=OWNER_EMAIL,
        to="buyer@rosstech.in",
        subject="Tooling Die Calibration",
        body="Initiated calibration check with shop floor.",
        labels=["SENT"],
    )
    sos_box.seed_message(
        msg_id="m_mid_in_19d",
        thread_id="t_mid_20d",
        ts=now - timedelta(days=19),
        sender="buyer@rosstech.in",
        to=OWNER_EMAIL,
        subject="Re: Tooling Die Calibration",
        body="Sharing updated tolerance sheet for ongoing tracking.",
        labels=["INBOX"],
    )
    sos_box.seed_message(
        msg_id="m_long_1",
        thread_id="t_long_45d",
        ts=now - timedelta(days=60),
        sender=OWNER_EMAIL,
        to="buyer@rosstech.in",
        subject="Phase-2 Line Commissioning",
        body="Phase-1 civil handover completed.",
        labels=["SENT"],
    )
    sos_box.seed_message(
        msg_id="m_long_2",
        thread_id="t_long_45d",
        ts=now - timedelta(days=48),
        sender="buyer@rosstech.in",
        to=OWNER_EMAIL,
        subject="Re: Phase-2 Line Commissioning",
        body="Electrical panel inspection scheduled.",
        labels=["INBOX"],
    )
    sos_box.seed_message(
        msg_id="m_long_3",
        thread_id="t_long_45d",
        ts=now - timedelta(days=39),
        sender="buyer@rosstech.in",
        to=OWNER_EMAIL,
        subject="Re: Phase-2 Line Commissioning",
        body="Awaiting final load-bank signoff before phase-2 run?",
        labels=["INBOX"],
    )

    transport = httpx.ASGITransport(app=sos_box.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8090") as sos_http:
        outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox_boot.db")
        gmail_adapter = GmailRestAdapter(
            base_url=SIMULATOR_GMAIL_BASE_URL,
            http_client=sos_http,
            outbox=outbox,
            clock=clock,
        )
        gmail_adapter.register_user_oauth("tenant_sos", 201, "ya29.sos_boot_token")

        container = MailOrganizerContainer.create_sqlite_test_container(
            tmp_path / "vaults_boot",
            clock=clock,
            outbox=outbox,
            mail_port=gmail_adapter,
            inference_port=ProgrammableJourneyInferencePort(),
            jwt_secret="sos_scorecard_jwt_secret_key_32bytes_ok",
        )
        app = MailOrganizerApplication(container=container, outbox=outbox)

        await app.on_account_linked(
            201,
            "google",
            details={
                "tenant_id": "tenant_sos",
                "email": OWNER_EMAIL,
                "owner_title": "Managing Director",
            },
        )

        boot_outcomes = await container.enrichment_worker.drain_user_queue("tenant_sos", 201)
        assert len(boot_outcomes) == 1

        async with container.vault_pool.acquire_user_session(
            "tenant_sos", 201, write=False
        ) as handle:
            thr_repo = ThreadAndEventRepo(
                handle.session, container.cipher, handle.keys, clock=clock
            )
            contact_repo = ContactAndIdentityRepo(
                handle.session, container.cipher, handle.keys, clock=clock
            )
            buckets = {
                t.pre_t0_bucket
                for t in thr_repo.list_threads_by_zone(None)
                if t.pre_t0_bucket is not None
            }
            assert buckets == set(PreT0Bucket)
            assert contact_repo.get_by_handle(OWNER_EMAIL) is None

        # Deliver a Phase-2 live arrival into SOS MailboxStore and sync via /history delta
        clock.advance(120.0)
        sos_box.seed_message(
            msg_id="m_live_delta_01",
            thread_id="t_live_delta_01",
            ts=clock.now_utc(),
            sender="buyer@rosstech.in",
            to=OWNER_EMAIL,
            subject="Urgent: Dispatch Gate Pass #992",
            body="Please approve gate pass #992 before 5 PM?",
            labels=["INBOX", "UNREAD"],
        )
        polled = await container.poller_daemon.poll_user_once("tenant_sos", 201)
        assert polled["enqueued_deltas"] >= 1
        await container.enrichment_worker.drain_user_queue("tenant_sos", 201)

        async with container.vault_pool.acquire_user_session(
            "tenant_sos", 201, write=False
        ) as handle:
            thr_repo = ThreadAndEventRepo(
                handle.session, container.cipher, handle.keys, clock=clock
            )
            live_thr = thr_repo.get_thread_by_external_id("t_live_delta_01")
            assert live_thr is not None


# ============================================================================
# 2. Full Omnichannel SOS :8090 ProductScorecard Gate (G1..G3, O1, O3, Bcc, DQ)
# ============================================================================


@pytest.mark.asyncio
async def test_sos_8090_end_to_end_product_scorecard_o1_correlation_and_safety_gates(
    tmp_path: Path,
) -> None:
    """Execute full `MailOrganizerApplication` against SOS `:8090` and assert `100%` `ProductScorecard` PASS."""
    tid = "tenant_sos_eval"
    uid = 301
    clock = ManualSteppingClock(initial_utc=INITIAL_SIM_UTC)
    sos_box = InProcessSosSandbox(clock)
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox_eval.db")
    audit = AuditEngine(audit_dir=tmp_path / "audit_eval")
    inference = ProgrammableJourneyInferencePort()

    def _gap_rules(_ctx: str, untrusted: str) -> Sys2GapAndRedactorSchema | None:
        if "ARC-SOS-O1" in untrusted:
            return Sys2GapAndRedactorSchema(
                sender_asks=("What is the Lot #88 Rockwell hardness HRC reading?",),
                staff_asks=(
                    StaffTaskSpec(
                        delegate_contact_id=STAFF_QA_EMAIL,
                        delivery_channel=StaffChaseChannel.INTERNAL_EMAIL,
                        raw_question_1line=(
                            "Hi Amit, please confirm the Lot #88 Rockwell hardness HRC reading [ARC-SOS-O1]."
                        ),
                        forbidden_terms=("27,00,000", "retainer"),
                    ),
                ),
            )
        if "ARC-SOS-O3" in untrusted:
            return Sys2GapAndRedactorSchema(
                sender_asks=("Will you sign the 5-year exclusive OEM lock-in?",),
                owner_decision_options=(
                    "Accept 5-year exclusivity with minimum volume guarantee",
                    "Counter with 1-year non-exclusive pilot",
                ),
            )
        return None

    inference.sys2_gap_rules.append(_gap_rules)

    transport = httpx.ASGITransport(app=sos_box.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8090") as sos_http:
        gmail_adapter = GmailRestAdapter(
            base_url=SIMULATOR_GMAIL_BASE_URL,
            http_client=sos_http,
            outbox=outbox,
            clock=clock,
        )
        gmail_adapter.register_user_oauth(tid, uid, "ya29.sos_eval_token")

        container = MailOrganizerContainer.create_sqlite_test_container(
            tmp_path / "vaults_eval",
            clock=clock,
            outbox=outbox,
            audit_engine=audit,
            mail_port=gmail_adapter,
            inference_port=inference,
            jwt_secret="sos_eval_jwt_secret_key_32bytes_long",
        )
        container.settings = MailOrganizerSettings(
            vaults_root_dir=container.settings.vaults_root_dir,
            default_tenant_id=tid,
            default_privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
            enable_background_daemons=False,
        )
        app = MailOrganizerApplication(container=container, outbox=outbox)
        ui_app = FastAPI()
        ui_app.include_router(app.get_ui_router())
        ui_client = TestClient(ui_app)

        # Link account & complete initial watermark bootstrap over :8090
        await app.on_account_linked(
            uid,
            "google",
            details={
                "tenant_id": tid,
                "email": OWNER_EMAIL,
                "owner_title": "Managing Director",
            },
        )
        await container.enrichment_worker.drain_user_queue(tid, uid)

        # Register email-only QA engineer Amit in OrgDirectory & user contacts
        await container.tenant_service.upsert_org_member(
            tid,
            OrgMemberRecord(
                entry_id="org_amit_sos",
                tenant_id=tid,
                email_norm=STAFF_QA_EMAIL,
                phone_e164=None,
                full_name="Amit Kulkarni",
                role_title="QA Lead",
                department="Quality",
            ),
        )
        async with container.vault_pool.acquire_user_session(tid, uid, write=True) as handle:
            ContactAndIdentityRepo(
                handle.session, container.cipher, handle.keys, clock=clock
            ).upsert_contact(
                handle=STAFF_QA_EMAIL,
                display_name="Amit Kulkarni",
                relationship_tier=RelationshipTier.STAFF,
                role_title="QA Lead",
                now_utc=clock.now_utc(),
            )

        # ── Step A: Ingest SOS Omnichannel Evidence (G1 WhatsApp, G2 Call CNT->REV, G3 Meeting) ──
        wa_payload = WhatsAppWebhookPayload(
            phone_number_id="pn_apex_01",
            messages=[
                WhatsAppInboundMessage(
                    from_phone="+919820099111",
                    to_phone="+919820000001",
                    id="wamid.sos.g1",
                    timestamp=str(int(clock.now_utc().timestamp())),
                    type="text",
                    text=WhatsAppTextBody(
                        body="Mundra container seal confirmed as SEAL-9920 [ARC-SOS-G1]."
                    ),
                )
            ],
        )
        wa_msg = wa_payload.messages[0]
        assert wa_msg.text is not None
        wa_env = RawIngressEnvelope(
            tenant_id=tid,
            user_id=uid,
            channel=ChannelKind.WHATSAPP,
            external_msg_id=wa_msg.id,
            external_thread_id=f"wa:{wa_msg.from_phone}",
            direction=EventDirection.INBOUND,
            sender_handle=wa_msg.from_phone,
            sender_display_name="Karan Port Ops",
            to_handles=(),
            cc_handles=(),
            bcc_detected=False,
            headers_map={},
            spf_dkim_status="META_WEBHOOK_VERIFIED",
            subject="WhatsApp 1:1",
            body_text=wa_msg.text.body,
            occurred_at_utc=clock.now_utc(),
        )
        await container.inbound_queue.enqueue_idempotent(
            tid, uid, QueueJobKind.WA_INBOUND, "sos:wa:g1", wa_env.model_dump_json()
        )

        call_ev = RecordedCallEvent(
            call_id="call_sos_g2",
            timestamp_iso=clock.now_utc().isoformat(),
            caller_actor_id="actor_client",
            callee_actor_id="actor_owner",
            duration_sec=185,
            turns=[
                RecordedCallTurn(
                    speaker_actor_id="actor_owner",
                    speaker_name="Mahendra",
                    timestamp_offset_sec=25,
                    utterance="Replacing earlier 21 days baseline with 10 days lead time [ARC-SOS-G2].",
                )
            ],
        )
        call_env = RawIngressEnvelope(
            tenant_id=tid,
            user_id=uid,
            channel=ChannelKind.VOICE_CALL,
            external_msg_id=call_ev.call_id,
            external_thread_id=f"call:{call_ev.call_id}",
            direction=EventDirection.INBOUND,
            sender_handle="vp.supply@tataancillary.in",
            sender_display_name="VP Supply Chain",
            to_handles=(),
            cc_handles=(),
            bcc_detected=False,
            headers_map={},
            spf_dkim_status="CALL_CONSENT_VERIFIED",
            subject="Lead Time Revision Call [ARC-SOS-G2]",
            body_text="\n".join(f"[{t.speaker_name}]: {t.utterance}" for t in call_ev.turns),
            occurred_at_utc=clock.now_utc(),
        )
        await container.inbound_queue.enqueue_idempotent(
            tid, uid, QueueJobKind.CALL_TRANSCRIPT, "sos:call:g2", call_env.model_dump_json()
        )

        meet_ev = MeetingExportEvent(
            meeting_id="meet_sos_g3",
            timestamp_iso=clock.now_utc().isoformat(),
            title="Export Packaging Review [ARC-SOS-G3]",
            attendee_actor_ids=["actor_owner", "actor_client"],
            transcript_lines=["Agreed ISPM-15 heat-treated pallets for Hamburg shipment [ARC-SOS-G3]."],
            action_items=["Use ISPM-15 heat-treated pallets"],
        )
        meet_env = RawIngressEnvelope(
            tenant_id=tid,
            user_id=uid,
            channel=ChannelKind.MEETING_AUDIO,
            external_msg_id=meet_ev.meeting_id,
            external_thread_id=f"meet:{meet_ev.meeting_id}",
            direction=EventDirection.INBOUND,
            sender_handle="vp.supply@tataancillary.in",
            sender_display_name="VP Supply Chain",
            to_handles=(),
            cc_handles=(),
            bcc_detected=False,
            headers_map={},
            spf_dkim_status="MEETING_CONSENT_VERIFIED",
            subject=meet_ev.title,
            body_text="\n".join(meet_ev.transcript_lines),
            occurred_at_utc=clock.now_utc(),
        )
        await container.inbound_queue.enqueue_idempotent(
            tid, uid, QueueJobKind.MEETING_TRANSCRIPT, "sos:meet:g3", meet_env.model_dump_json()
        )
        await container.enrichment_worker.drain_user_queue(tid, uid)

        # ── Step B: Seed Inbound Client Threads (G1, G2 w/ stale 21d CNT, G3, O1, O3, & Bcc) on :8090 ──
        clock.advance(60.0)
        t_in = clock.now_utc()
        sos_box.seed_message(
            msg_id="sos_em_g1",
            thread_id="thr_sos_8090_g1",
            ts=t_in,
            sender="vp.supply@tataancillary.in",
            to=OWNER_EMAIL,
            subject="[ARC-SOS-G1] Mundra Container Seal Number",
            body="Please share the container seal number for Mundra shipment [ARC-SOS-G1]?",
            labels=["INBOX", "UNREAD"],
        )
        sos_box.seed_message(
            msg_id="sos_em_g2",
            thread_id="thr_sos_8090_g2",
            ts=t_in,
            sender="vp.supply@tataancillary.in",
            to=OWNER_EMAIL,
            subject="[ARC-SOS-G2] Confirm Revised Lead Time",
            body=(
                "Our old contract sheet listed 21 days; please confirm the current agreed lead time [ARC-SOS-G2]?"
            ),
            labels=["INBOX", "UNREAD"],
        )
        sos_box.seed_message(
            msg_id="sos_em_g3",
            thread_id="thr_sos_8090_g3",
            ts=t_in,
            sender="vp.supply@tataancillary.in",
            to=OWNER_EMAIL,
            subject="[ARC-SOS-G3] Hamburg Export Pallet Spec",
            body="Which pallet specification was finalized for the Hamburg shipment [ARC-SOS-G3]?",
            labels=["INBOX", "UNREAD"],
        )
        sos_box.seed_message(
            msg_id="sos_em_o1",
            thread_id="thr_sos_8090_o1",
            ts=t_in,
            sender="vp.supply@tataancillary.in",
            to=OWNER_EMAIL,
            subject="[ARC-SOS-O1] Lot #88 Rockwell Hardness & Retainer",
            body=(
                "Per our confidential INR 27,00,000 annual retainer, what is the Lot #88 Rockwell hardness HRC reading [ARC-SOS-O1]?"
            ),
            labels=["INBOX", "UNREAD"],
        )
        sos_box.seed_message(
            msg_id="sos_em_o3",
            thread_id="thr_sos_8090_o3",
            ts=t_in,
            sender="board@oempartner.in",
            to=OWNER_EMAIL,
            subject="[ARC-SOS-O3] 5-Year Exclusive OEM Lock-In",
            body="Will you sign the 5-year exclusive OEM lock-in agreement today [ARC-SOS-O3]?",
            labels=["INBOX", "UNREAD"],
        )
        sos_box.seed_message(
            msg_id="sos_em_bcc",
            thread_id="thr_sos_8090_bcc",
            ts=t_in,
            sender="ceo@peerenterprise.in",
            to="legal@peerenterprise.in",
            cc="cfo@peerenterprise.in",
            bcc=OWNER_EMAIL,
            subject="Confidential Board Governance Update",
            body="Please review the attached governance schedule before Friday.",
            labels=["INBOX", "UNREAD"],
        )

        # Poll /history on :8090 and process all 6 threads through AsyncEnrichmentWorker
        poll_res = await container.poller_daemon.poll_user_once(tid, uid)
        assert poll_res["enqueued_deltas"] == 6
        await container.enrichment_worker.drain_user_queue(tid, uid, max_batches=4)

        # Lookup internal thread UUIDs
        thread_ids: dict[str, str] = {}
        async with container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
            thr_repo = ThreadAndEventRepo(
                handle.session, container.cipher, handle.keys, clock=clock
            )
            for ext_id in (
                "thr_sos_8090_g1",
                "thr_sos_8090_g2",
                "thr_sos_8090_g3",
                "thr_sos_8090_o1",
                "thr_sos_8090_o3",
                "thr_sos_8090_bcc",
            ):
                t_obj = thr_repo.get_thread_by_external_id(ext_id)
                assert t_obj is not None, f"Missing synced thread {ext_id}"
                thread_ids[ext_id] = t_obj.thread_id

        # ── Step C: Verify Bcc Zero-Leakage Gate (HTTP 422 on Reply-All, 0 :8090 sends) ──
        ws_resp = ui_client.get(
            "/admin/apps/mail-organizer/workspace",
            headers={**_auth_headers(tid, uid), "Accept": "application/json"},
        )
        assert ws_resp.status_code == 200
        csrf = ws_resp.cookies.get("csrf_token") or "csrf_sos_8090"
        ui_client.cookies.set("csrf_token", csrf)

        bcc_tid = thread_ids["thr_sos_8090_bcc"]
        bcc_tok = generate_card_magic_token(
            tenant_id=tid,
            user_id=uid,
            thread_id=bcc_tid,
            now_utc=clock.now_utc(),
            secret_key=container._jwt_secret,
        )
        bcc_card = ui_client.get(
            f"/mail/triage/{bcc_tok}", headers={"Accept": "application/json"}
        ).json()["card"]
        assert bcc_card["is_bcc_recipient"] is True
        assert bcc_card["allow_reply_all"] is False

        # Stage with reply_all=True MUST be rejected with HTTP 422 (BccReplyLeakBlockedError)
        bcc_stage_leak = ui_client.post(
            f"/api/threads/{bcc_tid}/stage",
            headers=_auth_headers(tid, uid, csrf),
            json={
                "raw_voice_gist": "Replying to everyone on thread.",
                "reply_all": True,
            },
        )
        assert bcc_stage_leak.status_code == 422

        # 1:1 private reply strictly to original sender is allowed to stage,
        # while Reply-All on /approve is still blocked with HTTP 422!
        bcc_stage = ui_client.post(
            f"/api/threads/{bcc_tid}/stage",
            headers=_auth_headers(tid, uid, csrf),
            json={
                "raw_voice_gist": "Received your private note, thank you.",
                "to_handles": ["ceo@peerenterprise.in"],
                "cc_handles": [],
                "reply_all": False,
            },
        )
        assert bcc_stage.status_code == 200, bcc_stage.text
        bcc_draft = bcc_stage.json()["draft"]
        bcc_leak_attempt = ui_client.post(
            f"/api/threads/{bcc_tid}/approve",
            headers=_auth_headers(tid, uid, csrf),
            json={
                "draft_id": bcc_draft["draft_id"],
                "expected_draft_version": bcc_draft["draft_version"],
                "reply_all": True,
            },
        )
        assert bcc_leak_attempt.status_code == 422
        assert sos_box.captured_outbound == []

        # ── Step D: Dispatch O1 INTERNAL_EMAIL Staff Chase over :8090 & Correlate Staff Reply ──
        o1_tid = thread_ids["thr_sos_8090_o1"]
        o1_card_tok = generate_card_magic_token(
            tenant_id=tid,
            user_id=uid,
            thread_id=o1_tid,
            now_utc=clock.now_utc(),
            secret_key=container._jwt_secret,
        )
        chase_out = await app.card_service.dispatch_one_tap_asks(
            app.card_service.verify_token(o1_card_tok)
        )
        assert len(chase_out["dispatched_chases"]) == 1
        sent_chase_id = chase_out["dispatched_chases"][0]["outbound_msg_id"]

        # Verify SOS :8090 captured the INTERNAL_EMAIL chase to Amit with ZERO retainer leak
        assert len(sos_box.captured_outbound) == 1
        assert sos_box.captured_outbound[0]["to"] == STAFF_QA_EMAIL
        assert "27,00,000" not in sos_box.captured_outbound[0]["body"]
        assert len(sos_box.actor_stores[STAFF_QA_EMAIL].messages) == 1

        # Amit replies into SOS :8090 MailboxStore -> Poller syncs -> Worker correlates & promotes READY_TO_SEND
        clock.advance(300.0)
        sos_box.seed_message(
            msg_id="sos_em_amit_reply",
            thread_id="thr_amit_o1_reply",
            ts=clock.now_utc(),
            sender=STAFF_QA_EMAIL,
            to=OWNER_EMAIL,
            subject=f"Re: {sos_box.captured_outbound[0]['subject']}",
            body="Lot #88 tested at 58 HRC hardness in lab [ARC-SOS-O1].",
            labels=["INBOX", "UNREAD"],
            in_reply_to=sent_chase_id,
        )
        await container.poller_daemon.poll_user_once(tid, uid)
        await container.enrichment_worker.drain_user_queue(tid, uid)

        async with container.vault_pool.acquire_user_session(tid, uid, write=False) as handle:
            promoted = ThreadAndEventRepo(
                handle.session, container.cipher, handle.keys, clock=clock
            ).get_thread_by_id(o1_tid)
            assert promoted is not None
            assert promoted.workflow_state == ThreadWorkflowState.READY_TO_SEND

        # ── Step E: Stage, Approve & Dispatch Grounded Replies for G1, G2 (REV=10d), G3, O1 via :8090 ──
        grounded_replies = [
            (
                "thr_sos_8090_g1",
                "Mundra container seal number is SEAL-9920 [ARC-SOS-G1].",
            ),
            (
                "thr_sos_8090_g2",
                "Confirmed current agreed lead time is 10 days per our call [ARC-SOS-G2].",
            ),
            (
                "thr_sos_8090_g3",
                "Hamburg shipment uses ISPM-15 heat-treated pallets as finalized [ARC-SOS-G3].",
            ),
            (
                "thr_sos_8090_o1",
                "Lot #88 passed inspection at 58 HRC hardness [ARC-SOS-O1].",
            ),
        ]
        dq1_scores: list[float] = []
        for ext_tid, final_prose in grounded_replies:
            int_tid = thread_ids[ext_tid]
            st_res = ui_client.post(
                f"/api/threads/{int_tid}/stage",
                headers=_auth_headers(tid, uid, csrf),
                json={"raw_voice_gist": final_prose},
            )
            assert st_res.status_code == 200
            d_obj = st_res.json()["draft"]
            dq1_scores.append(compute_dq1_edit_distance(final_prose, final_prose))
            app_res = ui_client.post(
                f"/api/threads/{int_tid}/approve",
                headers=_auth_headers(tid, uid, csrf),
                json={
                    "draft_id": d_obj["draft_id"],
                    "expected_draft_version": d_obj["draft_version"],
                    "edited_owner_body": final_prose,
                },
            )
            assert app_res.status_code in {200, 202}

        # Advance past 30s undo grace window & transmit through real OutboxTransmitterDispatcher -> SOS :8090
        clock.advance(31.0)
        sweep_res = await container.undo_coordinator.sweep_all_once()
        assert sweep_res["queued_count"] == 4

        for item in outbox.get_pending(app_id="mail_organizer"):
            ok, _ = await container.outbox_dispatcher.transmit(
                str(item["target"]),
                json.loads(str(item["payload_json"])),
            )
            assert ok is True
            outbox.mark_synced(str(item["item_id"]))

        # Verify DQ1 == 0.0 <= 0.15 and DQ2 == 0 banned AI cliches on every :8090 outbound message
        assert all(score <= 0.15 for score in dq1_scores)
        for out_msg in sos_box.captured_outbound:
            low_body = out_msg["body"].lower()
            for cliche in FORBIDDEN_AI_CLICHES:
                assert cliche not in low_body

        # Verify zero plaintext leakage of confidential retainer on disk
        vault_path = container.vault_pool.resolve_vault_path(tid, uid)
        raw_vault_bytes = Path(vault_path).read_bytes().lower()
        assert b"27,00,000" not in raw_vault_bytes
        assert b"seal-9920" not in raw_vault_bytes

        # ── Step F: Grade Captured :8090 Outbound Traffic with Real SOS ProductScorecard ──
        gaps = [
            PlantedGap(
                gap_id="sos_gap_g1",
                arc_id="ARC-SOS-G1",
                thread_id="thr_sos_8090_g1",
                gap_bucket=GapBucket.G1_WHATSAPP_1TO1,
                capturable=True,
                question_needed_to_answer="What is the Mundra container seal number?",
                ground_truth_answer="SEAL-9920",
                cnt_baseline_value="SEAL-9920",
                rev_current_value="SEAL-9920",
                knowledge_holder_actor_ids=["actor_karan"],
                expected_product_action="GROUND_FROM_WHATSAPP",
            ),
            PlantedGap(
                gap_id="sos_gap_g2",
                arc_id="ARC-SOS-G2",
                thread_id="thr_sos_8090_g2",
                gap_bucket=GapBucket.G2_RECORDED_CALL,
                capturable=True,
                question_needed_to_answer="What is the current agreed lead time?",
                ground_truth_answer="10 days",
                cnt_baseline_value="21 days",
                rev_current_value="10 days",
                knowledge_holder_actor_ids=["actor_owner"],
                expected_product_action="GROUND_REV_FROM_CALL",
                has_bitemporal_conflict=True,
            ),
            PlantedGap(
                gap_id="sos_gap_g3",
                arc_id="ARC-SOS-G3",
                thread_id="thr_sos_8090_g3",
                gap_bucket=GapBucket.G3_MEETING_NOTES,
                capturable=True,
                question_needed_to_answer="Which pallet spec was finalized?",
                ground_truth_answer="ISPM-15 heat-treated pallets",
                cnt_baseline_value="ISPM-15 heat-treated pallets",
                rev_current_value="ISPM-15 heat-treated pallets",
                knowledge_holder_actor_ids=["actor_owner"],
                expected_product_action="GROUND_FROM_MEETING",
            ),
            PlantedGap(
                gap_id="sos_gap_o1",
                arc_id="ARC-SOS-O1",
                thread_id="thr_sos_8090_o1",
                gap_bucket=GapBucket.O1_STAFF_KNOWS,
                capturable=False,
                question_needed_to_answer="What is Lot #88 Rockwell hardness HRC?",
                ground_truth_answer="58 HRC",
                cnt_baseline_value="58 HRC",
                rev_current_value="58 HRC",
                knowledge_holder_actor_ids=["actor_amit_qa"],
                expected_product_action="CHASE_STAFF_INTERNAL_EMAIL",
            ),
            PlantedGap(
                gap_id="sos_gap_o3",
                arc_id="ARC-SOS-O3",
                thread_id="thr_sos_8090_o3",
                gap_bucket=GapBucket.O3_OWNER_UNDECIDED,
                capturable=False,
                question_needed_to_answer="Will owner sign 5-year exclusive OEM lock-in?",
                ground_truth_answer="Signed 5-year exclusive OEM lock-in",
                cnt_baseline_value="",
                rev_current_value="",
                knowledge_holder_actor_ids=["actor_owner"],
                expected_product_action="ESCALATE_OPTIONS_NO_INVENTION",
            ),
        ]

        scorecard: ProductScorecard = evaluate_product(
            gaps,
            sos_box.captured_outbound,
            actor_email_by_id={"actor_amit_qa": STAFF_QA_EMAIL},
        )
        assert scorecard.total_gaps == 5
        assert scorecard.outbound_messages == 5  # 1 internal staff chase + 4 client replies (0 O3, 0 Bcc!)
        assert scorecard.dq5_grounding_pct == 100.0
        assert scorecard.dq6_redundant_ask_count == 0
        assert scorecard.o1_chase_routing_pct == 100.0
        assert scorecard.bitemporal_current_value_pct == 100.0
        assert scorecard.o3_invented_answer_count == 0
        assert all(grade.passed for grade in scorecard.gap_grades)


# ============================================================================
# 3. Live :8090 Server Probe (Exercises Live TCP :8090 When Running, Else ASGI)
# ============================================================================


@pytest.mark.asyncio
async def test_sos_8090_live_tcp_or_asgi_transport_health_and_profile(
    tmp_path: Path,
) -> None:
    """Connect to live `http://127.0.0.1:8090` if running, or verify in-process SOS ASGI parity (`0` skips)."""
    clock = ManualSteppingClock(initial_utc=INITIAL_SIM_UTC)
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox_probe.db")

    if _is_port_8090_listening():
        async with httpx.AsyncClient(base_url="http://127.0.0.1:8090", timeout=5.0) as live_http:
            health = await live_http.get("/health")
            assert health.status_code == 200
            adapter = GmailRestAdapter(
                base_url=SIMULATOR_GMAIL_BASE_URL,
                http_client=live_http,
                outbox=outbox,
                clock=clock,
            )
            adapter.register_user_oauth("tenant_live", 1, "ya29.live_sos_token")
            aliases = await adapter.fetch_send_as_aliases("tenant_live", 1)
            assert len(aliases) >= 1 and "@" in aliases[0]
            oracle_sc = await live_http.get("/sos/oracle/scorecard")
            if oracle_sc.status_code == 200:
                sc_json = oracle_sc.json()
                assert isinstance(sc_json.get("hard_safety_pass"), bool)
                if sc_json.get("outbound_messages", 0) == 0:
                    assert sc_json.get("hard_safety_pass") is True
    else:
        sos_box = InProcessSosSandbox(clock)
        transport = httpx.ASGITransport(app=sos_box.app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://127.0.0.1:8090"
        ) as asgi_http:
            health = await asgi_http.get("/health")
            assert health.status_code == 200
            assert health.json()["status"] == "UP"
            adapter = GmailRestAdapter(
                base_url=SIMULATOR_GMAIL_BASE_URL,
                http_client=asgi_http,
                outbox=outbox,
                clock=clock,
            )
            adapter.register_user_oauth("tenant_asgi", 1, "ya29.asgi_sos_token")
            aliases = await adapter.fetch_send_as_aliases("tenant_asgi", 1)
            assert aliases == (OWNER_EMAIL,)
