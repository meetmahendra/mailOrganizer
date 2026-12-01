# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""End-to-End Journeys — Module 09: External Apps — Jira/PM Sync, CRM Context, Cloud Drive ACLs & Knowledge Base (`JRN-61`..`JRN-68`).

Covers 100% of `e2e_journeys/09_external_apps_crm_files_and_knowledge_v1.0.md`:
- `JRN-61`: `1-Tap` redacted Jira ticket creation (`0` commercial `"€180k"` leak, idempotent click -> `1` issue)
  and bidirectional `Done` webhook auto-closing `loop_801 -> FULFILLED (resolved_by_channel="JIRA")`.
- `JRN-62`: Jira `Blocked` / `duedate` slip beyond client `due_at_utc` (`SLA_SLIP_OR_BLOCKED`) proactively
  promoting the parent thread to `UiZone.ACTION_QUEUE`.
- `JRN-63`: Inbound CRM deal hydration (`vip_deal_boost == True` on `₹55L` closing in `4d`, `crm_context_strip`,
  `0` automatic CRM writes) & hard `HTTP 422` block on `PERSONAL` and `Bcc:` CRM exports.
- `JRN-64`: Inbound Google Drive/Docs link extraction (`USER_OAUTH` mandatory, `SERVICE_PAT` `422` forbidden),
  `mo2_attachment_vault(source_kind=GDRIVE)` grounding, & `HTTP 403` `CLOUD_LINK_NO_ACCESS` access-request draft.
- `JRN-65`: Outbound unshared Google Drive link read-only ACL warning (`unshared_cloud_link_warning == True`,
  `HTTP 422` blind approve block, static PDF snapshot attachment option, `0` Drive ACL mutations).
- `JRN-66`: `K1` Confluence SOP grounding (`18 months` warranty) + bespoke `G2` call override (`45 days net` >
  `30 days net` SOP) + `> 365d` / `[ARCHIVED]` wiki staleness guard (`is_archived_or_draft == True`).
- `JRN-67`: Departmental ACL isolation on Plane B1 `mo2_tenant_knowledge_chunks` (`SALES` receives `0` hits
  from `HR_Executive_Comp_Bands` across both `query_permitted_wiki_chunks` and MCP search).
- `JRN-68`: Simultaneous `503` outage on Jira, CRM & Confluence trips per-provider circuit breakers `OPEN`
  without blocking `< 500ms` local email triage, then flushes queued Jira outbox item cleanly on recovery.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import io
import json
import time
from typing import Any

import httpx
import pypdf
import pytest
from sqlalchemy import select

from core_platform.app.auth.models import SecurityContext

from mail_organizer_v1.adapters.cloud_drive_resolver import CloudDriveResolver
from mail_organizer_v1.adapters.crm_context_adapter import CrmContextAdapter
from mail_organizer_v1.adapters.knowledge_wiki_sync import KnowledgeWikiSyncAdapter
from mail_organizer_v1.adapters.pm_tracker_adapter import PmTrackerAdapter
from mail_organizer_v1.cognition.context_packer import pack_hierarchical_context
from mail_organizer_v1.contracts.enums import (
    AtomKind,
    AttachmentSourceKind,
    ChannelKind,
    CommitmentDirection,
    CommitmentStatus,
    ConnectorAuthMode,
    DeadlineType,
    DekScope,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EpistemicStatus,
    EventDirection,
    EvidenceTier,
    ExternalCategory,
    ExternalProviderKey,
    FactVolatility,
    MemoryTier,
    Polarity,
    RecipientAction,
    RelationshipTier,
    ThreadWorkflowState,
    UiZone,
    UnsharedLinkAction,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import (
    CommitmentDto,
    HybridSearchHit,
    OrgMemberRecord,
    SemanticAtomDto,
    StagedDraftDto,
    TenantConnectorConfigDto,
)
from mail_organizer_v1.contracts.errors import (
    ConnectorCircuitOpenError,
    CrmExportPrivacyBlockedError,
)
from mail_organizer_v1.drafting.action_splitter import split_composite_actions
from mail_organizer_v1.drafting.safety_verifier import verify_outbound_draft_safety
from mail_organizer_v1.platform_ext.oauth_webhook_broker import (
    CircuitState,
    ExternalOAuthAndWebhookBroker,
)
from mail_organizer_v1.storage.repositories import (
    AttachmentAndExtLinkRepo,
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
)
from mail_organizer_v1.storage.tenant_models import TenantKnowledgeChunkModel
from tests.journeys.conftest import JourneyHarness


def _make_draft(
    *,
    draft_id: str,
    thread_id: str,
    to_handles: tuple[str, ...],
    subject: str,
    body_text: str,
    attached_vault_ids: tuple[str, ...] = (),
) -> StagedDraftDto:
    return StagedDraftDto(
        draft_id=draft_id,
        thread_id=thread_id,
        draft_version=1,
        status=DraftStatus.STAGED,
        draft_mode=DraftMode.FULL_PROSE_DRAFT,
        dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
        to_handles=to_handles,
        cc_handles=(),
        subject=subject,
        body_text=body_text,
        voice_gist_pills=(),
        track_changes_html_tokens=(),
        readback_chips=(),
        attached_vault_ids=attached_vault_ids,
        mixed_domain_warning=False,
        unshared_cloud_link_warning=False,
        unshared_drive_urls=(),
    )


@pytest.mark.asyncio
async def test_jrn_61_jira_redacted_export_and_webhook_done_closure(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-61: `1-Tap` Jira export strips `"€180k"`, idempotent `ENG-442`, & `Done` webhook -> `FULFILLED (JIRA)`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_now = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(user_id=uid)

    jira_created_payloads: list[dict[str, Any]] = []

    def _jira_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/rest/api/3/issue":
            jira_created_payloads.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(201, json={"key": "ENG-442", "id": "10442"})
        return httpx.Response(404, json={"error": "not_found"})

    jira_http = httpx.AsyncClient(transport=httpx.MockTransport(_jira_handler))
    try:
        await h.container.tenant_service.upsert_connector_config(
            tid,
            TenantConnectorConfigDto(
                config_id="cfg_jira_61",
                tenant_id=tid,
                provider_key=ExternalProviderKey.JIRA,
                category=ExternalCategory.PM_TRACKER,
                base_url="https://jira.apex.local",
                auth_mode=ConnectorAuthMode.SERVICE_PAT,
                client_secret="jira_pat_61",
                webhook_secret="jira_wh_sec_61",
            ),
        )
        pm_adapter = PmTrackerAdapter(
            oauth_broker=h.container.oauth_broker,
            tenant_service=h.container.tenant_service,
            vault_pool=h.container.vault_pool,
            http_client=jira_http,
            outbox=h.outbox,
            clock=h.clock,
        )
        h.container.pm_port = pm_adapter
        h.container.decision_orchestrator._pm_port = pm_adapter
        h.container.enrichment_worker._pm_port = pm_adapter
        h.container.outbox_dispatcher._pm_port = pm_adapter

        # 1. Claire emails commercial renewal (€180k) + technical bug (EDI batch >500 rows)
        ev_res = await h.container.enrichment_worker.process_omnichannel_envelope(
            h.make_email_envelope(
                sender_handle="claire@rosstech.de",
                sender_display_name="Claire Weber",
                subject="Renewal & Urgent EDI Webhook Timeout (>500 rows)",
                body_text=(
                    "Ahead of our €180k annual contract renewal, our EDI webhook times out on "
                    "batches >500 rows with HTTP 504. Please confirm fix ETA."
                ),
                external_msg_id="j61_claire_edi",
                external_thread_id="thr_j61_edi",
                occurred_at_utc=t_now,
                user_id=uid,
            )
        )
        thread_id = str(ev_res["thread_id"])

        async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
            t_repo = ThreadAndEventRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
            a_repo = SemanticAtomAndFactRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
            cm_repo = CommitmentAndOccasionRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
            evs = t_repo.list_thread_events(thread_id)
            a_repo.insert_atom(
                SemanticAtomDto(
                    atom_id="atom_loop_801",
                    source_event_id=evs[0].event_id,
                    dek_scope=DekScope.WORK,
                    atom_kind=AtomKind.COMMITMENT,
                    polarity=Polarity.AFFIRMED,
                    epistemic_status=EpistemicStatus.AUTHORITATIVE,
                    volatility_class=FactVolatility.DURABLE_CONTRACT,
                    memory_tier=MemoryTier.HOT_ACTIVE,
                    activation_score=1.0,
                    entity_slot_key="edi_timeout_fix",
                    rev_current_value="Fix EDI webhook timeout on batch >500 rows",
                    citation_prose_atom="Fix EDI webhook timeout on batch >500 rows",
                    evidence_quote_span="EDI webhook times out on batches >500 rows",
                    valid_from_utc=t_now,
                )
            )
            cm_repo.upsert_commitment(
                CommitmentDto(
                    commitment_id="loop_801",
                    atom_id="atom_loop_801",
                    thread_id=thread_id,
                    dek_scope=DekScope.WORK,
                    direction=CommitmentDirection.OWED_BY_ME,
                    status=CommitmentStatus.COMMITTED,
                    polarity=Polarity.AFFIRMED,
                    deadline_type=DeadlineType.HARD_SLA,
                    counterparty_tz="Europe/Berlin",
                    due_at_utc=t_now + timedelta(days=2),
                    title_short="Fix EDI webhook timeout batch >500 rows",
                    evidence_quote="EDI webhook times out on batches >500 rows",
                )
            )

        # Verify action splitter strips commercial "€180k annual contract" from sanitized technical export
        split = split_composite_actions(
            thread_id=thread_id,
            parent_subject="Renewal & Urgent EDI Webhook Timeout",
            composite_external_body="Investigating EDI webhook timeout on batches >500 rows (HTTP 504).",
            proposed_to_handles=("claire@rosstech.de",),
            confidential_or_bcc_terms=("€180k", "180k annual contract"),
            now_utc=t_now,
        )
        assert split.external_reply_draft is not None
        assert "180k" not in split.external_reply_draft.body_text.lower()

        # 2. Owner taps [Create Redacted Jira Issue] TWICE (idempotent click check!)
        exp1 = await pm_adapter.create_or_comment_issue(
            tid,
            uid,
            ExternalProviderKey.JIRA,
            "ENG",
            "Fix EDI webhook timeout on batch >500 rows",
            "Client reports EDI webhook HTTP 504 timeout when batch exceeds 500 rows.\n> €180k quote",
            commitment_id="loop_801",
        )
        exp2 = await pm_adapter.create_or_comment_issue(
            tid,
            uid,
            ExternalProviderKey.JIRA,
            "ENG",
            "Fix EDI webhook timeout on batch >500 rows",
            "Client reports EDI webhook HTTP 504 timeout when batch exceeds 500 rows.\n> €180k quote",
            commitment_id="loop_801",
        )
        assert exp1["outbox_item_id"] == exp2["outbox_item_id"] == "mo2_pm_jira_loop_801"
        assert len(exp1["title_short"].split()) <= 9

        pending_jira = [
            it for it in h.outbox.get_pending(app_id="mail_organizer") if it["target"] == "jira"
        ]
        assert len(pending_jira) == 1
        tx = h.app.get_outbox_transmitter()
        ok, created_key = await tx(
            target="jira",
            payload=json.loads(pending_jira[0]["payload_json"]),
        )
        assert ok is True and created_key == "ENG-442"
        h.outbox.mark_synced(pending_jira[0]["item_id"])
        assert len(jira_created_payloads) == 1
        jira_sent_json = json.dumps(jira_created_payloads[0]).lower()
        assert "180k" not in jira_sent_json

        # 3. Next day: Jira fires signed Done webhook ("Deployed v2.4.8") -> loop_801 FULFILLED (JIRA)
        wh_payload = {
            "webhookEventId": "wh_eng_442_done",
            "issue": {
                "key": "ENG-442",
                "fields": {
                    "summary": "Fix EDI webhook timeout on batch >500 rows",
                    "status": {"name": "Done"},
                    "assignee": {"emailAddress": "rohan@apexindustrial.in", "displayName": "Rohan"},
                },
            },
            "comment": {"body": "Deployed v2.4.8"},
        }
        raw_wh = json.dumps(wh_payload, separators=(",", ":")).encode("utf-8")
        wh_sig = "sha256=" + hmac.new(
            b"jira_wh_sec_61", raw_wh, hashlib.sha256
        ).hexdigest()

        wh_resp = h.client.post(
            "/webhooks/integrations/jira",
            content=raw_wh,
            headers={
                "Content-Type": "application/json",
                "X-Hub-Signature-256": wh_sig,
                "X-Tenant-ID": tid,
                "X-User-ID": str(uid),
            },
        )
        assert wh_resp.status_code == 202
        assert float(wh_resp.json()["elapsed_ms"]) < 100.0

        drained = await h.container.enrichment_worker.drain_user_queue(tid, uid)
        assert drained[0]["status"] == "DONE"
        assert drained[0]["result"]["classification"] == "ISSUE_COMPLETED"
        assert "loop_801" in drained[0]["result"]["updated_commitment_ids"]

        async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
            cm_repo = CommitmentAndOccasionRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
            ext_repo = AttachmentAndExtLinkRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
            closed_cmt = cm_repo.get_commitment("loop_801")
            assert closed_cmt is not None
            assert closed_cmt.status == CommitmentStatus.FULFILLED
            assert closed_cmt.resolved_by_channel == "JIRA"
            links = ext_repo.resolve_local_entities_for_external(ExternalProviderKey.JIRA, "ENG-442")
            assert any(lnk.local_entity_id == "loop_801" and lnk.external_status == "Done" for lnk in links)

        # Stage closure update to Claire grounded in Deployed v2.4.8
        closure_draft = await h.container.decision_orchestrator.stage_draft(
            tenant_id=tid,
            user_id=uid,
            thread_id=thread_id,
            raw_voice_gist="The EDI batch >500 rows webhook timeout is resolved and deployed in v2.4.8.",
        )
        assert "v2.4.8" in closure_draft["draft"]["body_text"]
    finally:
        await jira_http.aclose()


@pytest.mark.asyncio
async def test_jrn_62_pm_due_date_slip_triggers_proactive_sla_risk_card(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-62: Jira `Flagged/Blocked` + `duedate = 10 Dec > 05 Dec` triggers `SLA_SLIP_OR_BLOCKED` -> `ACTION_QUEUE`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_now = datetime(2026, 12, 3, 11, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(user_id=uid)

    await h.container.tenant_service.upsert_connector_config(
        tid,
        TenantConnectorConfigDto(
            config_id="cfg_jira_62",
            tenant_id=tid,
            provider_key=ExternalProviderKey.JIRA,
            category=ExternalCategory.PM_TRACKER,
            auth_mode=ConnectorAuthMode.SERVICE_PAT,
            client_secret="jira_pat_62",
            webhook_secret="jira_wh_sec_62",
        ),
    )

    pm_adapter_62 = PmTrackerAdapter(
        oauth_broker=h.container.oauth_broker,
        tenant_service=h.container.tenant_service,
        vault_pool=h.container.vault_pool,
        outbox=h.outbox,
        clock=h.clock,
    )
    h.container.pm_port = pm_adapter_62
    h.container.enrichment_worker._pm_port = pm_adapter_62

    # Park parent client thread in BRIEFING_WAITING (SENT_WAITING_THEM) with loop_802 due 05 Dec
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        t_repo = ThreadAndEventRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        a_repo = SemanticAtomAndFactRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        cm_repo = CommitmentAndOccasionRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        ext_repo = AttachmentAndExtLinkRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)

        thr = t_repo.upsert_thread(
            external_thread_id="thr_j62_patch",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
            recipient_action=RecipientAction.COMMIT_DELIVERABLE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Firmware Patch Delivery by 05 Dec",
        )
        ev = t_repo.append_event(
            thread_id=thr.thread_id,
            external_msg_id="j62_ev1",
            root_claim_hash="hash_j62_ev1",
            direction=EventDirection.OUTBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=t_now,
            raw_body="Promised firmware patch by 05 Dec.",
            normalized_text="Promised firmware patch by 05 Dec.",
        )
        a_repo.insert_atom(
            SemanticAtomDto(
                atom_id="atom_loop_802",
                source_event_id=ev.event_id,
                dek_scope=DekScope.WORK,
                atom_kind=AtomKind.COMMITMENT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="firmware_patch_eta",
                rev_current_value="Deliver firmware patch by 05 Dec",
                citation_prose_atom="Deliver firmware patch by 05 Dec",
                evidence_quote_span="by 05 Dec",
                valid_from_utc=t_now,
            )
        )
        cm_repo.upsert_commitment(
            CommitmentDto(
                commitment_id="loop_802",
                atom_id="atom_loop_802",
                thread_id=thr.thread_id,
                dek_scope=DekScope.WORK,
                direction=CommitmentDirection.OWED_BY_ME,
                status=CommitmentStatus.COMMITTED,
                polarity=Polarity.AFFIRMED,
                deadline_type=DeadlineType.HARD_SLA,
                counterparty_tz="Europe/Berlin",
                due_at_utc=datetime(2026, 12, 5, 17, 0, tzinfo=timezone.utc),
                title_short="Deliver firmware patch by 05 Dec",
                evidence_quote="by 05 Dec",
            )
        )
        ext_repo.upsert_external_link(
            local_entity_type="COMMITMENT",
            local_entity_id="loop_802",
            provider_key=ExternalProviderKey.JIRA,
            external_key="ENG-450",
            external_url="https://jira.apex.local/browse/ENG-450",
            external_status="In Progress",
            last_synced_utc=t_now,
        )

    slip_wh = {
        "webhookEventId": "wh_eng_450_slip",
        "issue": {
            "key": "ENG-450",
            "fields": {
                "summary": "Firmware patch build",
                "status": {"name": "Blocked"},
                "flagged": True,
                "duedate": "2026-12-10",
            },
        },
    }
    raw_slip = json.dumps(slip_wh, separators=(",", ":")).encode("utf-8")
    sig_slip = "sha256=" + hmac.new(b"jira_wh_sec_62", raw_slip, hashlib.sha256).hexdigest()

    resp = h.client.post(
        "/webhooks/integrations/jira",
        content=raw_slip,
        headers={
            "Content-Type": "application/json",
            "X-Hub-Signature-256": sig_slip,
            "X-Tenant-ID": tid,
            "X-User-ID": str(uid),
        },
    )
    assert resp.status_code == 202

    drained = await h.container.enrichment_worker.drain_user_queue(tid, uid)
    assert drained[0]["result"]["classification"] == "SLA_SLIP_OR_BLOCKED"
    assert thr.thread_id in drained[0]["result"]["promoted_thread_ids"]

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
        t_repo = ThreadAndEventRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        cm_repo = CommitmentAndOccasionRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        promoted = t_repo.get_thread_by_id(thr.thread_id)
        slipped_cmt = cm_repo.get_commitment("loop_802")
        assert promoted is not None and promoted.ui_zone == UiZone.ACTION_QUEUE
        assert slipped_cmt is not None and slipped_cmt.status == CommitmentStatus.BLOCKED_BY_THEM


@pytest.mark.asyncio
async def test_jrn_63_crm_deal_vip_elevation_and_personal_bcc_crm_block(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-63: HubSpot `₹55L` `vip_deal_boost` elevates unknown sender, `0` auto-writes, & `422` on PERSONAL/Bcc."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_now = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(user_id=uid)

    crm_note_posts: list[dict[str, Any]] = []

    def _hs_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/crm/v3/objects/companies/search":
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "id": "acct_zentech",
                            "properties": {
                                "name": "Zentech Ltd",
                                "sla_tier": "Tier 1",
                                "owner_email": "suresh@apexindustrial.in",
                            },
                        }
                    ],
                    "open_deals": [
                        {
                            "id": "deal_zentech_55l",
                            "deal_name": "Zentech Plant Automation",
                            "amount": 5_500_000,
                            "currency": "INR",
                            "stage": "Contract Redline",
                            "close_date_utc": (t_now + timedelta(days=4)).isoformat(),
                        }
                    ],
                },
            )
        if request.method == "POST" and request.url.path == "/crm/v3/objects/notes":
            crm_note_posts.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(201, json={"id": "hs_note_901"})
        return httpx.Response(404, json={})

    hs_http = httpx.AsyncClient(transport=httpx.MockTransport(_hs_handler))
    try:
        await h.container.tenant_service.upsert_connector_config(
            tid,
            TenantConnectorConfigDto(
                config_id="cfg_hs_63",
                tenant_id=tid,
                provider_key=ExternalProviderKey.HUBSPOT,
                category=ExternalCategory.CRM_SYSTEM,
                base_url="https://hubspot.apex.local",
                auth_mode=ConnectorAuthMode.SERVICE_PAT,
                client_secret="hs_pat_63",
            ),
        )
        crm_adapter = CrmContextAdapter(
            oauth_broker=h.container.oauth_broker,
            tenant_service=h.container.tenant_service,
            vault_pool=h.container.vault_pool,
            http_client=hs_http,
            outbox=h.outbox,
            clock=h.clock,
        )
        h.container.crm_port = crm_adapter
        h.container.enrichment_worker._crm_port = crm_adapter
        h.container.decision_orchestrator._crm_port = crm_adapter
        h.container.outbox_dispatcher._crm_port = crm_adapter
        h.app.desktop_service._crm_port = crm_adapter

        # 1. First-time sender counsel@zentech.in arrives -> hydrated via HubSpot (vip_deal_boost == True)
        snap = await crm_adapter.lookup_account_and_open_deals(
            tid, uid, ExternalProviderKey.HUBSPOT, "counsel@zentech.in"
        )
        assert snap is not None
        assert snap["vip_deal_boost"] is True
        assert "Zentech Ltd" in snap["crm_context_strip"]

        ev_zen = await h.container.enrichment_worker.process_omnichannel_envelope(
            h.make_email_envelope(
                sender_handle="counsel@zentech.in",
                sender_display_name="Zentech Legal Counsel",
                subject="Indemnity Redline on Zentech MSA",
                body_text="Please review Clause 9 indemnity redline before Friday signing.",
                external_msg_id="j63_zen_1",
                external_thread_id="thr_j63_zen",
                occurred_at_utc=t_now,
                user_id=uid,
            )
        )
        zen_tid = str(ev_zen["thread_id"])
        assert ev_zen["ui_zone"] == UiZone.ACTION_QUEUE.value

        card_tok = h.mint_card_token(user_id=uid, thread_id=zen_tid)
        card_resp = h.client.get(f"/mail/triage/{card_tok}", headers={"Accept": "application/json"})
        assert card_resp.status_code == 200
        assert "Zentech Ltd" in (card_resp.json()["card"]["crm_context_strip"] or "")

        # Hard Invariant: 0 automatic CRM writes before Owner taps [Log Commitment Note to CRM]
        assert len(crm_note_posts) == 0
        assert h.app.get_pending_outbox_count() == 0

        # 2. Owner taps [Log Commitment Note to CRM] on WORK/VIP thread -> succeeds & flushes cleanly
        exp_ok = await h.container.decision_orchestrator.export_work_item(
            tenant_id=tid,
            user_id=uid,
            thread_id=zen_tid,
            provider=ExternalProviderKey.HUBSPOT,
            target_key="deal_zentech_55l",
            note_text="Reviewed Clause 9 indemnity redline; legal sign-off scheduled.",
            relationship_tier=RelationshipTier.VIP,
        )
        assert exp_ok["status"] == "EXPORT_QUEUED"
        pending_hs = [
            it for it in h.outbox.get_pending(app_id="mail_organizer") if it["target"] == "hubspot"
        ]
        assert len(pending_hs) == 1
        tx = h.app.get_outbox_transmitter()
        ok_hs, note_id = await tx(
            target="hubspot",
            payload=json.loads(pending_hs[0]["payload_json"]),
        )
        assert ok_hs is True and note_id == "hs_note_901"
        assert len(crm_note_posts) == 1

        # 3. Privacy & Bcc Guard: PERSONAL-scoped and Bcc:-received threads MUST return HTTP 422!
        async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
            t_repo = ThreadAndEventRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
            pers_thr = t_repo.upsert_thread(
                external_thread_id="thr_j63_personal",
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.PERSONAL,
                ui_zone=UiZone.BRIEFING_WAITING,
                workflow_state=ThreadWorkflowState.RESOLVED,
                recipient_action=RecipientAction.READ_KEEP_REF,
                urgency_tier=UrgencyTier.LOW,
                subject="Personal Tax Return",
            )
            bcc_thr = t_repo.upsert_thread(
                external_thread_id="thr_j63_bcc",
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                ui_zone=UiZone.ACTION_QUEUE,
                workflow_state=ThreadWorkflowState.NEEDS_DECISION,
                recipient_action=RecipientAction.DECIDE_APPROVE,
                urgency_tier=UrgencyTier.HIGH,
                is_bcc_recipient=True,
                subject="Confidential Bcc Board Note",
            )

        with pytest.raises(CrmExportPrivacyBlockedError):
            await h.container.decision_orchestrator.export_work_item(
                tenant_id=tid,
                user_id=uid,
                thread_id=pers_thr.thread_id,
                provider=ExternalProviderKey.HUBSPOT,
                target_key="deal_zentech_55l",
                note_text="Personal tax note",
                relationship_tier=RelationshipTier.VIP,
            )

        csrf_63 = card_resp.cookies.get("csrf_token") or ""
        desk_headers = h.auth_headers(user_id=uid, roles=("inbox_owner",), csrf_token=csrf_63)
        bcc_export_http = h.client.post(
            f"/api/threads/{bcc_thr.thread_id}/export",
            json={
                "provider": ExternalProviderKey.HUBSPOT.value,
                "target_key": "deal_zentech_55l",
                "note_text": "Confidential Bcc note",
                "csrf_token": csrf_63,
            },
            headers=desk_headers,
        )
        assert bcc_export_http.status_code == 422
        assert bcc_export_http.json()["error_code"] == "CRM_EXPORT_PRIVACY_BLOCKED"
        assert len(crm_note_posts) == 1
    finally:
        await hs_http.aclose()


@pytest.mark.asyncio
async def test_jrn_64_inbound_cloud_drive_link_extraction_and_403_access_request(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-64: `USER_OAUTH`-only Google Drive resolver grounds permitted link (`GDRIVE`) & flags `403` `CLOUD_LINK_NO_ACCESS`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_now = datetime(2026, 12, 3, 13, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(user_id=uid)

    # 1. Attempting to save Google Drive with workspace SERVICE_PAT MUST fail with HTTP 422!
    admin_headers = h.auth_headers(user_id=uid, roles=("tenant_admin",))
    pat_forbid = h.client.post(
        "/admin/apps/mail-organizer/connectors/google_drive",
        json={"auth_mode": "SERVICE_PAT", "client_secret": "workspace_admin_pat"},
        headers=admin_headers,
    )
    assert pat_forbid.status_code == 422
    assert pat_forbid.json()["error_code"] == "CLOUD_DRIVE_PAT_FORBIDDEN"

    # Link per-user USER_OAUTH token for user 101
    await h.container.oauth_broker.upsert_user_oauth_account(
        tenant_id=tid,
        user_id=uid,
        provider=ExternalProviderKey.GOOGLE_DRIVE,
        access_token="user101_gdrive_oauth_tok",
        scopes=("https://www.googleapis.com/auth/drive.readonly",),
        now_utc=t_now,
    )

    def _gdrive_handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("Authorization") == "Bearer user101_gdrive_oauth_tok"
        if request.url.path == "/drive/v3/files/1AbC_permitted":
            return httpx.Response(
                200,
                json={
                    "id": "1AbC_permitted",
                    "name": "Q1_Spec_Sheet",
                    "mimeType": "application/vnd.google-apps.document",
                    "headRevisionId": "rev_42",
                },
            )
        if request.url.path == "/drive/v3/files/1AbC_permitted/export":
            return httpx.Response(
                200,
                content=b"Approved Q1 milestone budget INR 14,50,000 and 18 Dec delivery.",
                headers={"Content-Type": "text/plain"},
            )
        if request.url.path == "/drive/v3/files/9Restricted403":
            return httpx.Response(403, json={"error": {"code": 403, "message": "Forbidden"}})
        return httpx.Response(404, json={})

    gd_http = httpx.AsyncClient(transport=httpx.MockTransport(_gdrive_handler))
    try:
        resolver = CloudDriveResolver(
            oauth_broker=h.container.oauth_broker,
            tenant_service=h.container.tenant_service,
            vault_pool=h.container.vault_pool,
            document_scanner=h.container.scanner_port,
            http_client=gd_http,
            clock=h.clock,
            gdrive_base_url="https://gdrive.apex.local/drive/v3",
        )

        # Branch A: Permitted Google Doc link resolves & stores in mo2_attachment_vault(source_kind=GDRIVE)
        permitted_url = "https://docs.google.com/document/d/1AbC_permitted/edit"
        res_ok = await resolver.resolve_link_metadata_and_delta(tid, uid, permitted_url)
        assert res_ok["access_denied"] is False
        assert res_ok["source_kind"] == AttachmentSourceKind.GDRIVE.value
        assert "14,50,000" in res_ok["extracted_text"]

        ev_a = await h.container.enrichment_worker.process_omnichannel_envelope(
            h.make_email_envelope(
                sender_handle="claire@rosstech.de",
                subject="Q1 Spec Sheet Link",
                body_text=f"Please review the Q1 spec doc here: {permitted_url}",
                external_msg_id="j64_branch_a",
                external_thread_id="thr_j64_a",
                user_id=uid,
            )
        )
        thr_a_id = str(ev_a["thread_id"])
        async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
            t_repo = ThreadAndEventRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
            att_repo = AttachmentAndExtLinkRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
            evs_a = t_repo.list_thread_events(thr_a_id)
            att_dto = att_repo.upsert_attachment(
                source_event_id=evs_a[0].event_id,
                meta=h.container.scanner_port.inspect_and_verify_attachment(
                    "Q1_Spec_Sheet.txt",
                    "text/plain",
                    res_ok["extracted_text"].encode("utf-8"),
                ).model_copy(
                    update={
                        "vault_file_id": "vfile_gdrive_1abc",
                        "source_kind": AttachmentSourceKind.GDRIVE,
                        "cloud_url": permitted_url,
                    }
                ),
                dek_scope=DekScope.WORK,
            )
            assert att_dto.source_kind == AttachmentSourceKind.GDRIVE

        # Branch B: Restricted HTTP 403 link -> CLOUD_LINK_NO_ACCESS + polite access-request reply (0 hallucinated numbers!)
        denied_url = "https://docs.google.com/spreadsheets/d/9Restricted403/edit"
        res_403 = await resolver.resolve_link_metadata_and_delta(tid, uid, denied_url)
        assert res_403["access_denied"] is True
        assert res_403["http_status"] == 403
        assert res_403["gap_class"] == "SENDER_AMBIGUITY"
        assert res_403["ambiguity_reason"] == "CLOUD_LINK_NO_ACCESS"

        ev_b = await h.container.enrichment_worker.process_omnichannel_envelope(
            h.make_email_envelope(
                sender_handle="claire@rosstech.de",
                subject="Restricted Budget Sheet",
                body_text=f"Please approve the numbers in {denied_url}",
                external_msg_id="j64_branch_b",
                external_thread_id="thr_j64_b",
                user_id=uid,
            )
        )
        thr_b_id = str(ev_b["thread_id"])
        polite_req = await h.container.decision_orchestrator.stage_draft(
            tenant_id=tid,
            user_id=uid,
            thread_id=thr_b_id,
            raw_voice_gist="Could you grant mahendra@apexindustrial.in view access to the spreadsheet or attach a PDF copy so I can review?",
        )
        draft_b_txt = polite_req["draft"]["body_text"]
        assert "access" in draft_b_txt.lower() or "pdf" in draft_b_txt.lower()
        assert "14,50,000" not in draft_b_txt
    finally:
        await gd_http.aclose()


@pytest.mark.asyncio
async def test_jrn_65_outbound_unshared_drive_link_acl_warning(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-65: Unshared Drive link sets `unshared_cloud_link_warning`, blocks blind `/approve` (`422`), & attaches PDF copy (`0` ACL writes)."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_now = datetime(2026, 12, 3, 14, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(user_id=uid)

    await h.container.oauth_broker.upsert_user_oauth_account(
        tenant_id=tid,
        user_id=uid,
        provider=ExternalProviderKey.GOOGLE_DRIVE,
        access_token="user101_gdrive_acl_tok",
        scopes=("https://www.googleapis.com/auth/drive.readonly",),
        now_utc=t_now,
    )

    pdf_writer = pypdf.PdfWriter()
    pdf_writer.add_blank_page(width=612, height=792)
    pdf_buf = io.BytesIO()
    pdf_writer.write(pdf_buf)
    valid_pdf_bytes = pdf_buf.getvalue()

    gdrive_write_calls = 0

    def _acl_handler(request: httpx.Request) -> httpx.Response:
        nonlocal gdrive_write_calls
        if request.method in {"POST", "PUT", "PATCH", "DELETE"}:
            gdrive_write_calls += 1
            return httpx.Response(403, json={"error": "mutation_forbidden"})
        if request.url.path == "/drive/v3/files/9XyZ_internal/permissions":
            return httpx.Response(
                200,
                json={
                    "permissions": [
                        {"id": "perm_dom", "type": "domain", "role": "reader", "domain": "apexindustrial.in"}
                    ]
                },
            )
        if request.url.path == "/drive/v3/files/9XyZ_internal/export":
            return httpx.Response(
                200,
                content=valid_pdf_bytes,
                headers={"Content-Type": "application/pdf"},
            )
        return httpx.Response(404, json={})

    acl_http = httpx.AsyncClient(transport=httpx.MockTransport(_acl_handler))
    try:
        resolver = CloudDriveResolver(
            oauth_broker=h.container.oauth_broker,
            tenant_service=h.container.tenant_service,
            vault_pool=h.container.vault_pool,
            document_scanner=h.container.scanner_port,
            http_client=acl_http,
            clock=h.clock,
            gdrive_base_url="https://gdrive.apex.local/drive/v3",
        )
        h.container.cloud_drive_port = resolver
        h.container.decision_orchestrator._cloud_drive_port = resolver
        h.app.card_service._cloud_drive_port = resolver

        ev_res = await h.container.enrichment_worker.process_omnichannel_envelope(
            h.make_email_envelope(
                sender_handle="claire@rosstech.de",
                sender_display_name="Claire Weber",
                subject="Send Internal Design Spec",
                body_text="Could you share the design spec document?",
                external_msg_id="j65_in_1",
                external_thread_id="thr_j65_acl",
                user_id=uid,
            )
        )
        thread_id = str(ev_res["thread_id"])

        internal_link = "https://drive.google.com/file/d/9XyZ_internal/view"
        staged = await h.container.decision_orchestrator.stage_draft(
            tenant_id=tid,
            user_id=uid,
            thread_id=thread_id,
            raw_voice_gist=f"Sharing the design spec link for review: {internal_link}",
        )
        draft_json = staged["draft"]
        assert draft_json["unshared_cloud_link_warning"] is True
        assert internal_link in draft_json["unshared_drive_urls"]
        assert gdrive_write_calls == 0

        # Blind POST /approve without choosing an unshared_link_action MUST fail with HTTP 422!
        card_tok = h.mint_card_token(user_id=uid, thread_id=thread_id)
        blocked_resp = h.client.post(
            f"/mail/triage/{card_tok}/approve",
            json={
                "draft_id": draft_json["draft_id"],
                "expected_draft_version": draft_json["draft_version"],
                "dispatch_mode": DraftDispatchMode.SEND_30S_UNDO.value,
                "unshared_link_action": UnsharedLinkAction.BLOCK_AWAITING_CHOICE.value,
            },
        )
        assert blocked_resp.status_code == 422
        assert blocked_resp.json()["error_code"] == "UNSHARED_EXTERNAL_LINK_BLOCKED"

        # Export static PDF copy into vault & approve with ATTACH_EXPORTED_PDF_COPY (`0` Drive ACL writes!)
        async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
            t_repo = ThreadAndEventRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
            ev0_id = t_repo.list_thread_events(thread_id)[0].event_id

        pdf_meta, pdf_bytes = await resolver.export_and_persist_pdf_copy(
            tenant_id=tid,
            user_id=uid,
            url=internal_link,
            source_event_id=ev0_id,
        )
        assert pdf_bytes.startswith(b"%PDF-")
        assert gdrive_write_calls == 0

        restaged_pdf = await h.container.decision_orchestrator.stage_draft(
            tenant_id=tid,
            user_id=uid,
            thread_id=thread_id,
            raw_voice_gist="Sharing the static PDF copy of the design spec attached herewith.",
            attached_vault_ids=(pdf_meta.vault_file_id,),
        )
        ok_resp = h.client.post(
            f"/mail/triage/{card_tok}/approve",
            json={
                "draft_id": restaged_pdf["draft"]["draft_id"],
                "expected_draft_version": restaged_pdf["draft"]["draft_version"],
                "dispatch_mode": DraftDispatchMode.SEND_30S_UNDO.value,
                "unshared_link_action": UnsharedLinkAction.ATTACH_EXPORTED_PDF_COPY.value,
            },
        )
        assert ok_resp.status_code == 200
        assert gdrive_write_calls == 0
    finally:
        await acl_http.aclose()


@pytest.mark.asyncio
async def test_jrn_66_k1_sop_grounding_bespoke_g2_override_and_staleness_guard(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-66: `K1` grounds `"18 months"` warranty, `G2` overrides `"45 days net"` (`> K1` `"30 days"`), & `>365d` wiki flagged stale."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_now = datetime(2026, 12, 3, 15, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(user_id=uid)

    def _conf_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/wiki/api/v2/pages":
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "id": "sop_terms_2026",
                            "title": "Standard Commercial Terms SOP 2026",
                            "status": "current",
                            "allowed_depts": ["*"],
                            "body": {
                                "storage": {
                                    "value": (
                                        "<p>Standard Warranty is 18 months from commissioning. "
                                        "Standard Payment Credit is 30 days net.</p>"
                                    )
                                }
                            },
                            "version": {"createdAt": "2026-11-15T10:00:00Z"},
                        },
                        {
                            "id": "wiki_legacy_2023",
                            "title": "[ARCHIVED] Legacy Pricing Guide 2023",
                            "status": "archived",
                            "allowed_depts": ["*"],
                            "body": {"storage": {"value": "<p>Legacy 2023 warranty was 12 months.</p>"}},
                            "version": {"createdAt": "2023-06-01T10:00:00Z"},
                        },
                    ]
                },
            )
        return httpx.Response(404, json={})

    conf_http = httpx.AsyncClient(transport=httpx.MockTransport(_conf_handler))
    try:
        await h.container.tenant_service.upsert_connector_config(
            tid,
            TenantConnectorConfigDto(
                config_id="cfg_conf_66",
                tenant_id=tid,
                provider_key=ExternalProviderKey.CONFLUENCE,
                category=ExternalCategory.KNOWLEDGE_WIKI,
                base_url="https://confluence.apex.local/wiki",
                auth_mode=ConnectorAuthMode.SERVICE_PAT,
                client_secret="conf_pat_66",
            ),
        )
        wiki_adapter = KnowledgeWikiSyncAdapter(
            oauth_broker=h.container.oauth_broker,
            tenant_service=h.container.tenant_service,
            vault_pool=h.container.vault_pool,
            embedding_adapter=h.container.embedding_port,
            http_client=conf_http,
            clock=h.clock,
        )
        chunks, _ = await wiki_adapter.sync_incremental_pages(
            tid, uid, ExternalProviderKey.CONFLUENCE, None
        )
        assert len(chunks) == 2
        by_doc = {c.external_doc_id: c for c in chunks}
        assert by_doc["sop_terms_2026"].is_archived_or_draft is False
        assert by_doc["wiki_legacy_2023"].is_archived_or_draft is True

        # Bespoke 24 Nov G2 call atom overrides 30 days net -> 45 days net for RossTech
        bespoke_g2_atom = SemanticAtomDto(
            atom_id="atom_g2_rosstech_45d",
            source_event_id="call_24nov_rosstech",
            dek_scope=DekScope.WORK,
            atom_kind=AtomKind.DECISION,
            polarity=Polarity.AFFIRMED,
            epistemic_status=EpistemicStatus.AUTHORITATIVE,
            volatility_class=FactVolatility.DURABLE_CONTRACT,
            memory_tier=MemoryTier.HOT_ACTIVE,
            activation_score=1.0,
            entity_slot_key="payment_credit_terms",
            cnt_baseline_value="30 days net",
            rev_current_value="45 days net",
            citation_prose_atom="[24 Nov Call (G2)] Agreed bespoke 45 days net payment credit for RossTech (superseding 30 days net SOP).",
            evidence_quote_span="45 days net for RossTech",
            valid_from_utc=datetime(2026, 11, 24, 14, 0, tzinfo=timezone.utc),
        )
        sop_hit = HybridSearchHit(
            item_id=by_doc["sop_terms_2026"].chunk_id,
            item_kind="K1_WIKI",
            evidence_tier=EvidenceTier.K1_APPROVED_WIKI_SOP,
            rrf_score=0.82,
            title_text=by_doc["sop_terms_2026"].doc_title,
            snippet_text=by_doc["sop_terms_2026"].chunk_text,
            valid_from_utc=by_doc["sop_terms_2026"].doc_updated_at_utc,
            is_stale_volatile=False,
            is_stale_wiki=False,
        )
        stale_wiki_hit = HybridSearchHit(
            item_id=by_doc["wiki_legacy_2023"].chunk_id,
            item_kind="K1_WIKI",
            evidence_tier=EvidenceTier.K1_APPROVED_WIKI_SOP,
            rrf_score=0.40,
            title_text=by_doc["wiki_legacy_2023"].doc_title,
            snippet_text=by_doc["wiki_legacy_2023"].chunk_text,
            valid_from_utc=by_doc["wiki_legacy_2023"].doc_updated_at_utc,
            is_stale_volatile=False,
            is_stale_wiki=by_doc["wiki_legacy_2023"].is_archived_or_draft,
        )

        # Precedence rank: G2 (3) > K1 (2)
        assert EvidenceTier.G2_CALL_OR_MEETING.precedence_rank > EvidenceTier.K1_APPROVED_WIKI_SOP.precedence_rank

        packed = pack_hierarchical_context(
            owner_title="Managing Director",
            owned_domains=("apexindustrial.in",),
            target_dek_scope=DekScope.WORK,
            allow_personal_scope=False,
            target_cohort=RelationshipTier.CLIENT,
            subject="Confirm Warranty & Payment Credit Terms",
            authored_body_clean="Please confirm warranty duration and payment credit terms.",
            active_atoms=(bespoke_g2_atom,),
            rrf_hits=(sop_hit, stale_wiki_hit),
        )
        assert "45 days net" in packed.trusted_ctx_xml
        assert "18 months" in (packed.trusted_ctx_xml + packed.untrusted_data_xml)
        assert "[STALE_WIKI]" in packed.untrusted_data_xml

        # Verify draft quoting 18 months (K1) + 45 days net (G2) passes DQ5, while quoting superseded 30 days fails!
        good_draft = _make_draft(
            draft_id="draft_j66_good",
            thread_id="thr_j66",
            to_handles=("claire@rosstech.de",),
            subject="Re: Confirm Warranty & Payment Credit Terms",
            body_text=(
                "Hello Claire,\n\n"
                "Confirming our standard 18 months warranty and your agreed 45 days net payment credit.\n\n"
                "Best regards,\nMahendra"
            ),
        )
        good_rep = await verify_outbound_draft_safety(
            good_draft,
            recipient_tier=RelationshipTier.CLIENT,
            active_atoms=(bespoke_g2_atom,),
            source_grounding_texts=(by_doc["sop_terms_2026"].chunk_text, bespoke_g2_atom.citation_prose_atom),
            now_utc=t_now,
        )
        assert good_rep.passed_all_blocking_gates is True
        assert good_rep.dq5_superseded_cnt_leaks == ()

        stale_sop_draft = good_draft.model_copy(
            update={"body_text": "Confirming 18 months warranty and 30 days net payment credit."}
        )
        bad_rep = await verify_outbound_draft_safety(
            stale_sop_draft,
            recipient_tier=RelationshipTier.CLIENT,
            active_atoms=(bespoke_g2_atom,),
            source_grounding_texts=(by_doc["sop_terms_2026"].chunk_text,),
            now_utc=t_now,
        )
        assert len(bad_rep.dq5_superseded_cnt_leaks) >= 1
    finally:
        await conf_http.aclose()


@pytest.mark.asyncio
async def test_jrn_67_shared_knowledge_departmental_acl_isolation(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-67: `SALES` user receives `0` hits from `HR_Executive_Comp_Bands` across K1 & MCP hybrid search."""
    h = journey_harness
    tid = h.default_tenant_id
    t_now = datetime(2026, 12, 3, 15, 30, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)

    # Provision Sales Manager Suresh (uid=205, dept=SALES) & HR Director Kavita (uid=206, dept=HR)
    await h.seed_owner_profile(user_id=205, self_aliases=("suresh@apexindustrial.in",), current_title="Sales Manager")
    await h.seed_owner_profile(user_id=206, self_aliases=("kavita@apexindustrial.in",), current_title="HR Director")
    for org_rec in (
        OrgMemberRecord(
            entry_id="org_suresh",
            tenant_id=tid,
            email_norm="suresh@apexindustrial.in",
            full_name="Suresh Nair",
            role_title="Sales Manager",
            department="SALES",
        ),
        OrgMemberRecord(
            entry_id="org_kavita",
            tenant_id=tid,
            email_norm="kavita@apexindustrial.in",
            full_name="Kavita Rao",
            role_title="HR Director",
            department="HR",
        ),
    ):
        await h.container.tenant_service.upsert_org_member(tid, org_rec)

    def _acl_wiki_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/wiki/api/v2/pages":
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "id": "eng_specs_public",
                            "title": "Engineering_Product_Specs",
                            "status": "current",
                            "allowed_depts": ["*"],
                            "body": {
                                "storage": {
                                    "value": "<p>Pump impeller grade SS316L rated to 40 bar continuous operating pressure.</p>"
                                }
                            },
                            "version": {"createdAt": "2026-11-20T09:00:00Z"},
                        },
                        {
                            "id": "hr_exec_comp_secret",
                            "title": "HR_Executive_Comp_Bands",
                            "status": "current",
                            "allowed_depts": ["HR", "BOARD"],
                            "body": {
                                "storage": {
                                    "value": "<p>Executive VP compensation band INR 1.2Cr to INR 1.8Cr plus equity.</p>"
                                }
                            },
                            "version": {"createdAt": "2026-11-20T09:00:00Z"},
                        },
                    ]
                },
            )
        return httpx.Response(404, json={})

    acl_wiki_http = httpx.AsyncClient(transport=httpx.MockTransport(_acl_wiki_handler))
    try:
        await h.container.tenant_service.upsert_connector_config(
            tid,
            TenantConnectorConfigDto(
                config_id="cfg_conf_67",
                tenant_id=tid,
                provider_key=ExternalProviderKey.CONFLUENCE,
                category=ExternalCategory.KNOWLEDGE_WIKI,
                base_url="https://confluence.apex.local/wiki",
                auth_mode=ConnectorAuthMode.SERVICE_PAT,
                client_secret="conf_pat_67",
            ),
        )
        wiki_adapter = KnowledgeWikiSyncAdapter(
            oauth_broker=h.container.oauth_broker,
            tenant_service=h.container.tenant_service,
            vault_pool=h.container.vault_pool,
            embedding_adapter=h.container.embedding_port,
            http_client=acl_wiki_http,
            clock=h.clock,
        )
        synced, _ = await wiki_adapter.sync_incremental_pages(
            tid, None, ExternalProviderKey.CONFLUENCE, None
        )
        assert len(synced) == 2

        # Verify Plane B1 ciphertext uses TenantKnowledgeDEK (MO2T:v1:K: prefix, zero plaintext on disk)
        with h.container.tenant_session_scope(tid) as b1_sess:
            raw_rows = b1_sess.scalars(select(TenantKnowledgeChunkModel)).all()
            assert len(raw_rows) >= 2
            for r in raw_rows:
                assert r.chunk_text_enc.startswith("MO2T:v1:K:")
                assert "1.8Cr" not in r.chunk_text_enc

        # 1. Sales Manager Suresh queries directly for HR Executive compensation -> 0 HR hits!
        sales_hits = await wiki_adapter.query_permitted_wiki_chunks(
            tid,
            user_dept="SALES",
            user_role="Sales Manager",
            query_text="Executive VP compensation band 1.8Cr SS316L",
            top_k=10,
        )
        sales_doc_ids = {c.external_doc_id for c in sales_hits}
        assert "eng_specs_public" in sales_doc_ids
        assert "hr_exec_comp_secret" not in sales_doc_ids
        assert all("1.8cr" not in c.chunk_text.lower() for c in sales_hits)

        # Also verify MCP mail_search_hybrid_context as Suresh (uid=205) leaks 0 HR chunks
        suresh_ctx = SecurityContext(
            principal_id="user_205",
            principal_type="web_admin",
            tenant_id=tid,
            user_roles=["inbox_owner"],
            permitted_apps=["mail_organizer"],
            is_authenticated=True,
        )
        mcp_sales = await h.app.mcp_server.mail_search_hybrid_context(
            suresh_ctx,
            query="Executive VP compensation band 1.8Cr SS316L",
        )
        mcp_sales_dump = json.dumps(mcp_sales).lower()
        assert "1.8cr" not in mcp_sales_dump
        assert "hr_executive_comp_bands" not in mcp_sales_dump

        # 2. HR Director Kavita queries -> receives HR_Executive_Comp_Bands cleanly!
        hr_hits = await wiki_adapter.query_permitted_wiki_chunks(
            tid,
            user_dept="HR",
            user_role="HR Director",
            query_text="Executive VP compensation band 1.8Cr",
            top_k=10,
        )
        assert "hr_exec_comp_secret" in {c.external_doc_id for c in hr_hits}
    finally:
        await acl_wiki_http.aclose()


@pytest.mark.asyncio
async def test_jrn_68_connector_circuit_breaker_never_blocks_core_inbox_triage(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-68: 5x `503` trips Jira/CRM/Confluence `OPEN`, core triage stays `< 500ms`, & outbox flushes on recovery."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_now = datetime(2026, 12, 3, 16, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(user_id=uid)

    upstream_healthy = False
    jira_recovered_creates: list[str] = []

    def _outage_handler(request: httpx.Request) -> httpx.Response:
        if not upstream_healthy:
            return httpx.Response(503, json={"error": "upstream_atlassian_crm_outage"})
        if request.method == "POST" and request.url.path == "/rest/api/3/issue":
            body = json.loads(request.content.decode("utf-8"))
            jira_recovered_creates.append(str(body["fields"]["summary"]))
            return httpx.Response(201, json={"key": "ENG-999"})
        return httpx.Response(200, json={"results": []})

    outage_http = httpx.AsyncClient(transport=httpx.MockTransport(_outage_handler))
    try:
        for prv, cat in (
            (ExternalProviderKey.JIRA, ExternalCategory.PM_TRACKER),
            (ExternalProviderKey.HUBSPOT, ExternalCategory.CRM_SYSTEM),
            (ExternalProviderKey.CONFLUENCE, ExternalCategory.KNOWLEDGE_WIKI),
        ):
            await h.container.tenant_service.upsert_connector_config(
                tid,
                TenantConnectorConfigDto(
                    config_id=f"cfg_cb_{prv.value}",
                    tenant_id=tid,
                    provider_key=prv,
                    category=cat,
                    base_url=f"https://{prv.value}.apex.local",
                    auth_mode=ConnectorAuthMode.SERVICE_PAT,
                    client_secret=f"pat_{prv.value}",
                ),
            )

        cb_broker = ExternalOAuthAndWebhookBroker(
            vault_pool=h.container.vault_pool,
            tenant_service=h.container.tenant_service,
            http_client=outage_http,
            clock=h.clock,
            timeout_seconds=0.5,
            failure_threshold=5,
            cooldown_seconds=60.0,
        )
        pm_cb = PmTrackerAdapter(
            oauth_broker=cb_broker,
            tenant_service=h.container.tenant_service,
            vault_pool=h.container.vault_pool,
            http_client=outage_http,
            outbox=h.outbox,
            clock=h.clock,
        )
        crm_cb = CrmContextAdapter(
            oauth_broker=cb_broker,
            tenant_service=h.container.tenant_service,
            vault_pool=h.container.vault_pool,
            http_client=outage_http,
            outbox=h.outbox,
            clock=h.clock,
        )
        wiki_cb = KnowledgeWikiSyncAdapter(
            oauth_broker=cb_broker,
            tenant_service=h.container.tenant_service,
            vault_pool=h.container.vault_pool,
            embedding_adapter=h.container.embedding_port,
            http_client=outage_http,
            clock=h.clock,
        )

        # 1. Trip all 3 per-provider circuit breakers (5 consecutive 503s -> OPEN)
        for prv in (
            ExternalProviderKey.JIRA,
            ExternalProviderKey.HUBSPOT,
            ExternalProviderKey.CONFLUENCE,
        ):
            for _ in range(5):
                with pytest.raises(httpx.HTTPStatusError):
                    if prv == ExternalProviderKey.JIRA:
                        await pm_cb.lookup_issue(tid, uid, prv, "ENG-1")
                    elif prv == ExternalProviderKey.HUBSPOT:
                        await crm_cb.lookup_account_and_open_deals(
                            tid, uid, prv, "buyer@outage.io", force_refresh=True
                        )
                    else:
                        await wiki_cb._fetch_confluence_pages(
                            "https://confluence.apex.local", "pat_confluence", None, t_now
                        )

            # 6th call fails fast in < 20ms with ConnectorCircuitOpenError!
            t_fast = time.perf_counter()
            with pytest.raises(ConnectorCircuitOpenError):
                await cb_broker.call_with_circuit_breaker(prv, lambda: outage_http.get("https://x.local"))
            assert (time.perf_counter() - t_fast) * 1000.0 < 20.0
            assert cb_broker._breakers[prv].transitions[-1] == CircuitState.OPEN

        # 2. Wire degraded CRM/PM/Wiki into worker & process 5 inbound emails in < 500ms each!
        h.container.enrichment_worker._crm_port = crm_cb
        h.container.enrichment_worker._pm_port = pm_cb
        h.container.enrichment_worker._wiki_port = wiki_cb
        h.container.outbox_dispatcher._pm_port = pm_cb

        last_tid = ""
        for idx in range(1, 6):
            t0 = time.perf_counter()
            ev_out = await h.container.enrichment_worker.process_omnichannel_envelope(
                h.make_email_envelope(
                    sender_handle=f"client{idx}@outage-test.in",
                    subject=f"Order Confirmation #{idx} During Connector Outage",
                    body_text=f"Please confirm delivery slot for Order #{idx}.",
                    external_msg_id=f"j68_mail_{idx}",
                    external_thread_id=f"thr_j68_{idx}",
                    user_id=uid,
                )
            )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            assert elapsed_ms < 500.0
            assert ev_out["ui_zone"] == UiZone.ACTION_QUEUE.value
            last_tid = str(ev_out["thread_id"])

        # 3. Queue 1-Tap Jira export during outage -> sits safely in PlatformOutboxQueue
        queued = await pm_cb.create_or_comment_issue(
            tid,
            uid,
            ExternalProviderKey.JIRA,
            "ENG",
            "Follow up Order #5 dispatch",
            "Queued while Jira circuit is OPEN.",
            commitment_id=f"cmt_{last_tid[:8]}",
        )
        assert queued["status"] == "QUEUED_OUTBOX"

        tx = h.app.get_outbox_transmitter()
        pending_pm = [
            it for it in h.outbox.get_pending(app_id="mail_organizer") if it["target"] == "jira"
        ]
        assert len(pending_pm) == 1
        ok_while_open, err_open = await tx(
            target="jira",
            payload=json.loads(pending_pm[0]["payload_json"]),
        )
        assert ok_while_open is False and "ConnectorCircuitOpenError" in err_open

        # 4. Advance clock +61s past cooldown & restore Jira 200/201 -> HALF_OPEN -> CLOSED & flushes cleanly!
        h.advance_time(seconds=61)
        upstream_healthy = True
        ok_recovered, ext_key = await tx(
            target="jira",
            payload=json.loads(pending_pm[0]["payload_json"]),
        )
        assert ok_recovered is True and ext_key == "ENG-999"
        assert len(jira_recovered_creates) == 1
        assert cb_broker._breakers[ExternalProviderKey.JIRA].transitions[-1] == CircuitState.CLOSED
    finally:
        await outage_http.aclose()
