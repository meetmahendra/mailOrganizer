# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""End-to-End Journeys — Module 03: Multi-Actor Debates & Weigh-In (`JRN-17`..`JRN-24`).

Covers 100% of `e2e_journeys/03_multi_actor_debates_and_weigh_in_v1.2.md`:
- `JRN-17`: `Cc:` quiet watch on Turns 1–2 -> `W1_OWNED_SCOPE` promotion on Turn 3, plus Turn-8
  late loop-in `QUOTED_UNVERIFIED` historical stance recovery with `0` style pollution.
- `JRN-18`: `W2_PEER_DEADLOCK` (`CONTESTED`, `0` `AUTHORITATIVE` facts at `14:05`), `14:35` offline
  call resolution (`2x Cap ₹80L`), & `15:15` live `GET /mail/triage/{token}` `reverify_on_open`.
- `JRN-19`: `W4_FACT_CONTRADICTION` (`₹4,500/ton` group claim vs yesterday's call `₹4,200/ton`)
  promoting `Cc:` mail to `ACTION_QUEUE` with `0` auto-WA before Owner tap.
- `JRN-20`: Internal junior (`cap=0`) `₹1.4L` promise & external `TECHNICAL_ONLY` engineer `90-day`
  commercial shift marked `UNAUTHORIZED_PENDING_RATIFICATION` + `W3_AUTHORITY_BREACH`.
- `JRN-21`: Secret `Bcc:` hard-disabling Reply-All (`allow_reply_all == False`) across mobile,
  desktop & MCP, and failing closed with `HTTP 422` `BCC_REPLY_LEAK_BLOCKED` on violation.
- `JRN-22`: Buried `@Mahi` alias in Paragraph 3 promoting Msg #1, muting `9` `"Thanks!/Noted"`
  reply-all storm messages in `BRIEFING_WAITING`, & re-opening on Msg #11 `"Wait @Mahi..."`.
- `JRN-23`: `MERE_INFORMATION` industry report searchable in `:memory:` FTS5 while mutating `0`
  contract `TemporalFact`s and creating `0` commitments.
- `JRN-24`: Late `17:30` upload of `10:00` call (`10 Dec`) after `14:00` email (`18 Dec`) preserving
  Snodgrass valid-time ordering (`10 Dec` closed at `14:00`, `18 Dec` active).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from core_platform.app.auth.models import SecurityContext

from mail_organizer_v1.cognition.llm_schema_adapter import (
    ExtractedFactAtom,
    Sys2SituationStanceSchema,
)
from mail_organizer_v1.contracts.envelopes import OrgMemberRecord
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    EpistemicMode,
    EpistemicStatus,
    FactVolatility,
    RecipientAction,
    RelationshipTier,
    SituationMutationType,
    SituationStatus,
    StanceProvenance,
    TeamRelationKind,
    ThreadWorkflowState,
    UiZone,
)
from mail_organizer_v1.contracts.errors import BccReplyLeakBlockedError
from mail_organizer_v1.storage.ram_search_index import RamHybridSearchIndex
from mail_organizer_v1.storage.repositories import (
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    ProjectAndSituationRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
)
from tests.journeys.conftest import JourneyHarness


@pytest.mark.asyncio
async def test_jrn_17_cc_domain_weigh_in_and_late_loop_in_quote_recovery(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-17: Turn 1-2 `BRIEFING_WAITING` -> Turn 3 `W1` `ACTION_QUEUE` + Turn-8 `QUOTED_UNVERIFIED` recovery."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(
        user_id=uid,
        current_title="VP Engineering & Architecture",
        self_aliases=("mahendra@apexindustrial.in",),
        owned_domains=(
            "apexindustrial.in",
            "Production Architecture",
            "CapEx > 1L",
            "Vendor Exclusivity",
        ),
    )

    def _sit_rule(_ctx: str, body: str) -> Sys2SituationStanceSchema | None:
        low = body.lower()
        if "unless anyone has objections" in low or "execute the single-zone switch" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.ADDITIVE_EXTENSION,
                epistemic_mode=EpistemicMode.TENTATIVE_CONSENSUS,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="billing_db_failover_arch",
                        epistemic_status=EpistemicStatus.PROPOSED,
                        rev_current_value="Single-zone RDS switch at 18:00",
                        evidence_quote_span="execute the single-zone switch at 6:00 PM",
                    ),
                ),
            )
        if "p99 latency csv" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.ADDITIVE_EXTENSION,
                epistemic_mode=EpistemicMode.MERE_INFORMATION,
            )
        if "suggest switching primary failover" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.OPINION_PROPOSAL,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="billing_db_failover_arch",
                        epistemic_status=EpistemicStatus.PROPOSED,
                        rev_current_value="Single-zone RDS",
                        evidence_quote_span="suggest switching primary failover to single-zone RDS",
                    ),
                ),
            )
        return None

    h.inference.sys2_situation_rules.append(_sit_rule)
    h.inference.sys1_rules.append(
        lambda _ctx, txt: (
            {
                "q2_action_coarse": "INFORMATION_BOUNDARY",
                "q2_action": RecipientAction.READ_KEEP_REF.value,
            }
            if "p99 latency csv" in txt.lower()
            else None
        )
    )

    t0 = h.clock.now_utc()
    # Turn 1 (11:00): Karan proposes single-zone RDS (Owner only in Cc:) -> BRIEFING_WAITING
    turn1 = h.make_email_envelope(
        sender_handle="karan@apexindustrial.in",
        sender_display_name="Karan DevOps",
        to_handles=("priya@apexindustrial.in", "amit@apexindustrial.in"),
        cc_handles=("mahendra@apexindustrial.in",),
        subject="Production Architecture: Billing DB Failover",
        body_text="Latency spiked on billing DB — I suggest switching primary failover to single-zone RDS tonight.",
        external_msg_id="j17_t1",
        external_thread_id="thr_j17_arch",
        occurred_at_utc=t0,
        user_id=uid,
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(turn1)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r1:
        t_repo = ThreadAndEventRepo(r1.session, h.container.cipher, r1.keys, clock=h.clock)
        thr_after_t1 = t_repo.get_thread_by_external_id("thr_j17_arch")
        assert thr_after_t1 is not None
        assert thr_after_t1.ui_zone == UiZone.BRIEFING_WAITING

    # Turn 2 (11:45): Amit shares p99 CSV (MERE_INFORMATION) -> stays in BRIEFING_WAITING
    h.advance_time(minutes=45)
    turn2 = h.make_email_envelope(
        sender_handle="amit@apexindustrial.in",
        sender_display_name="Amit QA",
        to_handles=("karan@apexindustrial.in", "priya@apexindustrial.in"),
        cc_handles=("mahendra@apexindustrial.in",),
        subject="Re: Production Architecture: Billing DB Failover",
        body_text="Attached is yesterday's p99 latency CSV.",
        external_msg_id="j17_t2",
        external_thread_id="thr_j17_arch",
        occurred_at_utc=h.clock.now_utc(),
        user_id=uid,
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(turn2)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r2:
        t_repo2 = ThreadAndEventRepo(r2.session, h.container.cipher, r2.keys, clock=h.clock)
        thr_after_t2 = t_repo2.get_thread_by_external_id("thr_j17_arch")
        assert thr_after_t2 is not None
        assert thr_after_t2.ui_zone == UiZone.BRIEFING_WAITING

    # Turn 3 (12:30): Priya locks in 6:00 PM execution ("Unless anyone has objections by 4:00 PM") -> W1 ACTION_QUEUE
    h.advance_time(minutes=45)
    turn3 = h.make_email_envelope(
        sender_handle="priya@apexindustrial.in",
        sender_display_name="Priya PM",
        to_handles=("karan@apexindustrial.in", "amit@apexindustrial.in"),
        cc_handles=("mahendra@apexindustrial.in",),
        subject="Re: Production Architecture: Billing DB Failover",
        body_text=(
            "Sounds good Karan. Unless anyone has objections by 4:00 PM today, "
            "let's execute the single-zone switch at 6:00 PM."
        ),
        external_msg_id="j17_t3",
        external_thread_id="thr_j17_arch",
        occurred_at_utc=h.clock.now_utc(),
        user_id=uid,
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(turn3)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r3:
        t_repo3 = ThreadAndEventRepo(r3.session, h.container.cipher, r3.keys, clock=h.clock)
        thr_after_t3 = t_repo3.get_thread_by_external_id("thr_j17_arch")
        assert thr_after_t3 is not None
        assert thr_after_t3.ui_zone == UiZone.ACTION_QUEUE

    # Alternate Branch: Looped into Cc: late on Turn 8 with nested On ... wrote: Turns 1..7
    nested_body = (
        "Looping in Architecture. Unless anyone has objections by 4:00 PM today, "
        "let's execute the single-zone switch at 6:00 PM.\n\n"
        "On Tue, Dec 1, 2026 at 12:10 PM Karan <karan@apexindustrial.in> wrote:\n"
        "> QuotedMarkerTurn7: Runbook dry-run succeeded in staging.\n"
        "> On Tue, Dec 1, 2026 at 11:55 AM Amit <amit@apexindustrial.in> wrote:\n"
        ">> QuotedMarkerTurn6: Replica lag stayed below 80ms.\n"
        ">> On Tue, Dec 1, 2026 at 11:40 AM Priya <priya@apexindustrial.in> wrote:\n"
        ">>> QuotedMarkerTurn5: Customer checkout SLA needs sub-200ms.\n"
        ">>> On Tue, Dec 1, 2026 at 11:25 AM Karan <karan@apexindustrial.in> wrote:\n"
        ">>>> QuotedMarkerTurn4: Cross-AZ hop adds 140ms p99.\n"
    )
    turn8 = h.make_email_envelope(
        sender_handle="priya@apexindustrial.in",
        sender_display_name="Priya PM",
        to_handles=("karan@apexindustrial.in", "amit@apexindustrial.in"),
        cc_handles=("mahendra@apexindustrial.in",),
        subject="Re: Production Architecture: Late Loop-In RDS Switch",
        body_text=nested_body,
        external_msg_id="j17_late_t8",
        external_thread_id="thr_j17_late_loopin",
        occurred_at_utc=h.clock.now_utc() + timedelta(minutes=10),
        user_id=uid,
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(turn8)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r8:
        t_repo8 = ThreadAndEventRepo(r8.session, h.container.cipher, r8.keys, clock=h.clock)
        p_repo8 = ProjectAndSituationRepo(r8.session, h.container.cipher, r8.keys, clock=h.clock)
        thr_late = t_repo8.get_thread_by_external_id("thr_j17_late_loopin")
        assert thr_late is not None
        assert thr_late.ui_zone == UiZone.ACTION_QUEUE
        assert thr_late.situation_id is not None

        stances = p_repo8.list_chronological_stances(thr_late.situation_id)
        quoted_stances = [s for s in stances if s.provenance == StanceProvenance.QUOTED_UNVERIFIED]
        direct_stances = [s for s in stances if s.provenance == StanceProvenance.DIRECT]
        assert len(quoted_stances) >= 3
        assert len(direct_stances) == 1
        # Verify stripped normalized_text has 0 quoted sentences (0 style exemplar pollution)
        evs = t_repo8.list_thread_events(thr_late.thread_id)
        assert len(evs) == 1
        assert "QuotedMarkerTurn7" not in evs[0].normalized_text
        assert "QuotedMarkerTurn4" not in evs[0].normalized_text


@pytest.mark.asyncio
async def test_jrn_18_peer_deadlock_and_live_offline_call_resolution(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-18: `0` `AUTHORITATIVE` facts at `14:05` deadlock (`CONTESTED`), resolved live on `15:15` card open via `14:35` call."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(
        user_id=uid,
        current_title="Business Unit Head",
        self_aliases=("mahendra@apexindustrial.in",),
        owned_domains=("apexindustrial.in",),
    )

    sit_holder: dict[str, str] = {}

    def _deadlock_rule(_ctx: str, body: str) -> Sys2SituationStanceSchema | None:
        low = body.lower()
        if "2x cap" in low or "80l" in low:
            return Sys2SituationStanceSchema(
                matched_situation_id=sit_holder.get("sit_id"),
                mutation_type=SituationMutationType.ADDITIVE_EXTENSION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="zentech_indemnity_cap",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        rev_current_value="2x Cap (₹80L)",
                        evidence_quote_span="agreed 2x Cap (₹80L) on call",
                    ),
                ),
            )
        if "3x" in low or "1.2cr" in low:
            return Sys2SituationStanceSchema(
                matched_situation_id=sit_holder.get("sit_id"),
                mutation_type=SituationMutationType.ADDITIVE_EXTENSION,
                epistemic_mode=EpistemicMode.OPINION_PROPOSAL,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="zentech_indemnity_cap",
                        epistemic_status=EpistemicStatus.PROPOSED,
                        rev_current_value="3x (₹1.2Cr)",
                        evidence_quote_span="we must offer 3x (₹1.2Cr) today",
                    ),
                ),
            )
        if "rejecting unlimited indemnity" in low or "1x" in low:
            return Sys2SituationStanceSchema(
                matched_situation_id=sit_holder.get("sit_id"),
                mutation_type=SituationMutationType.ADDITIVE_EXTENSION,
                epistemic_mode=EpistemicMode.OBJECTION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="zentech_indemnity_cap",
                        epistemic_status=EpistemicStatus.DISPUTED,
                        rev_current_value="1x (₹40L)",
                        evidence_quote_span="policy caps liability at 1x (₹40L)",
                    ),
                ),
            )
        if "unlimited indemnity" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.OPINION_PROPOSAL,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="zentech_indemnity_cap",
                        epistemic_status=EpistemicStatus.PROPOSED,
                        rev_current_value="Unlimited Indemnity",
                        evidence_quote_span="wants unlimited indemnity on the ₹40L deal",
                    ),
                ),
            )
        return None

    h.inference.sys2_situation_rules.append(_deadlock_rule)

    # 10:10 — Suresh proposes unlimited indemnity
    t_1010 = datetime(2026, 12, 1, 10, 10, tzinfo=timezone.utc)
    h.clock.set_utc(t_1010)
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="suresh@apexindustrial.in",
            sender_display_name="Suresh Sales Head",
            to_handles=("nandini@apexindustrial.in",),
            cc_handles=("mahendra@apexindustrial.in",),
            subject="Zentech ₹40L Deal Indemnity Clause",
            body_text="Client Zentech wants unlimited indemnity on the ₹40L deal — we should accept to close Q3.",
            external_msg_id="j18_m1",
            external_thread_id="thr_zentech_indemnity",
            occurred_at_utc=t_1010,
            user_id=uid,
        )
    )

    # 11:20 — Nandini (Legal) objects, capping at 1x (₹40L)
    t_1120 = datetime(2026, 12, 1, 11, 20, tzinfo=timezone.utc)
    h.clock.set_utc(t_1120)
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="nandini@apexindustrial.in",
            sender_display_name="Nandini Legal",
            to_handles=("suresh@apexindustrial.in",),
            cc_handles=("mahendra@apexindustrial.in",),
            subject="Re: Zentech ₹40L Deal Indemnity Clause",
            body_text="Rejecting unlimited indemnity—policy caps liability at 1x (₹40L).",
            external_msg_id="j18_m2",
            external_thread_id="thr_zentech_indemnity",
            occurred_at_utc=t_1120,
            user_id=uid,
        )
    )

    # 14:05 — Suresh pushes back with 3x (₹1.2Cr) -> Round-2 peer deadlock (CONTESTED, W2)
    t_1405 = datetime(2026, 12, 1, 14, 5, tzinfo=timezone.utc)
    h.clock.set_utc(t_1405)
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="suresh@apexindustrial.in",
            sender_display_name="Suresh Sales Head",
            to_handles=("nandini@apexindustrial.in",),
            cc_handles=("mahendra@apexindustrial.in",),
            subject="Re: Zentech ₹40L Deal Indemnity Clause",
            body_text="Zentech will walk away at 1x — we must offer 3x (₹1.2Cr) today.",
            external_msg_id="j18_m3",
            external_thread_id="thr_zentech_indemnity",
            occurred_at_utc=t_1405,
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_1405:
        t_repo = ThreadAndEventRepo(r_1405.session, h.container.cipher, r_1405.keys, clock=h.clock)
        p_repo = ProjectAndSituationRepo(r_1405.session, h.container.cipher, r_1405.keys, clock=h.clock)
        a_repo = SemanticAtomAndFactRepo(r_1405.session, h.container.cipher, r_1405.keys, clock=h.clock)

        thr_1405 = t_repo.get_thread_by_external_id("thr_zentech_indemnity")
        assert thr_1405 is not None
        assert thr_1405.ui_zone == UiZone.ACTION_QUEUE
        assert thr_1405.situation_id is not None
        sit_holder["sit_id"] = thr_1405.situation_id

        sit_1405 = p_repo.get_situation(thr_1405.situation_id)
        assert sit_1405 is not None
        assert sit_1405.status == SituationStatus.CONTESTED

        # 0 AUTHORITATIVE facts exist at 14:05!
        facts_1405 = a_repo.list_temporal_facts(predicate="zentech_indemnity_cap")
        auth_facts_1405 = [f for f in facts_1405 if f.epistemic_status == EpistemicStatus.AUTHORITATIVE]
        assert len(auth_facts_1405) == 0
        thr_id = thr_1405.thread_id

    # 14:35 — Quick 5-minute offline call (call_915) settles deadlock at 2x Cap (₹80L)
    t_1435 = datetime(2026, 12, 1, 14, 35, tzinfo=timezone.utc)
    h.clock.set_utc(t_1435)
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_transcript_envelope(
            body_text="Mahendra, Suresh, and Nandini agreed 2x Cap (₹80L) on call for Zentech.",
            channel=ChannelKind.VOICE_CALL,
            sender_handle="nandini@apexindustrial.in",
            sender_display_name="Nandini Legal",
            subject="Call Recap: Zentech Indemnity",
            external_msg_id="call_915",
            occurred_at_utc=t_1435,
            user_id=uid,
        )
    )

    # 15:15 — Owner opens the 14:05 email card -> live reverify_on_open detects call_915 resolution!
    t_1515 = datetime(2026, 12, 1, 15, 15, tzinfo=timezone.utc)
    h.clock.set_utc(t_1515)
    card_token = h.app.card_service.issue_card_token(
        tenant_id=tid,
        user_id=uid,
        thread_id=thr_id,
    )
    resp = h.client.get(
        f"/mail/triage/{card_token}",
        headers={"Accept": "application/json"},
    )
    assert resp.status_code == 200
    payload = resp.json()
    assert "zentech_indemnity_cap" in payload["reverify_resolved_slots"]


@pytest.mark.asyncio
async def test_jrn_19_group_claim_contradicting_private_call_memory(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-19: `W4_FACT_CONTRADICTION` promotes `Cc:` thread when Priya quotes `₹4,500/ton` vs `call_902` `₹4,200/ton` (`0` auto-WA)."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(
        user_id=uid,
        self_aliases=("mahendra@apexindustrial.in",),
        owned_domains=("apexindustrial.in",),
    )

    def _steel_rule(_ctx: str, body: str) -> Sys2SituationStanceSchema | None:
        if "4,200" in body:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="steelcorp_tmt_rate_per_ton",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        rev_current_value="₹4,200/ton",
                        evidence_quote_span="Vikram locked TMT Steel at ₹4,200/ton",
                    ),
                ),
            )
        if "4,500" in body:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.OPINION_PROPOSAL,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="steelcorp_tmt_rate_per_ton",
                        epistemic_status=EpistemicStatus.PROPOSED,
                        rev_current_value="₹4,500/ton",
                        evidence_quote_span="preparing PO #884 at your earlier emailed rate of ₹4,500/ton",
                    ),
                ),
            )
        return None

    h.inference.sys2_situation_rules.append(_steel_rule)

    # Yesterday 17:30 — 1:1 recorded phone call with Vendor Director Vikram locking ₹4,200/ton
    t_call = h.clock.now_utc() - timedelta(hours=17)
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_transcript_envelope(
            body_text="Vikram locked TMT Steel at ₹4,200/ton for the 100-ton order.",
            channel=ChannelKind.VOICE_CALL,
            sender_handle="vikram@steelcorp.com",
            sender_display_name="Vikram SteelCorp",
            subject="1:1 Call with Vikram",
            external_msg_id="call_902",
            occurred_at_utc=t_call,
            user_id=uid,
        )
    )

    # Today 10:30 — Internal buyer Priya emails vendor (Cc: Mahendra) at stale ₹4,500/ton
    priya_cc_mail = h.make_email_envelope(
        sender_handle="priya@apexindustrial.in",
        sender_display_name="Priya Procurement",
        to_handles=("accounts@steelcorp.com",),
        cc_handles=("mahendra@apexindustrial.in",),
        subject="PO #884 — 100 Tons TMT Steel",
        body_text="Hi Team, preparing PO #884 at your earlier emailed rate of ₹4,500/ton for 100 tons (₹4.50L).",
        external_msg_id="msg_po_884",
        external_thread_id="thr_po_884",
        occurred_at_utc=h.clock.now_utc(),
        user_id=uid,
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(priya_cc_mail)

    # 0 automatic WhatsApp messages sent before Owner taps!
    assert len(h.whatsapp_port.sent_messages) == 0

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
        t_repo = ThreadAndEventRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        a_repo = SemanticAtomAndFactRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)

        thr = t_repo.get_thread_by_external_id("thr_po_884")
        assert thr is not None
        # W4 promoted Cc: mail immediately to ACTION_QUEUE!
        assert thr.ui_zone == UiZone.ACTION_QUEUE

        active_atoms = a_repo.get_active_atoms_for_slot("steelcorp_tmt_rate_per_ton")
        auth_atoms = [a for a in active_atoms if a.epistemic_status == EpistemicStatus.AUTHORITATIVE]
        assert len(auth_atoms) == 1
        assert auth_atoms[0].rev_current_value == "₹4,200/ton"


@pytest.mark.asyncio
async def test_jrn_20_internal_and_external_non_commercial_authority_guards(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-20: Rohit (`cap=0`) `₹1.4L` promise & Lukas (`CAD Engineer`) `90-day` shift stay `UNAUTHORIZED_PENDING_RATIFICATION`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(
        user_id=uid,
        self_aliases=("mahendra@apexindustrial.in",),
        owned_domains=("apexindustrial.in",),
    )

    # Seed Shared Org Directory for Rohit (authority_cap_inr = 0, can_sign_external = False)
    await h.container.tenant_service.upsert_org_member(
        tid,
        OrgMemberRecord(
            entry_id="org_rohit_1",
            tenant_id=tid,
            email_norm="rohit@apexindustrial.in",
            full_name="Rohit Junior Ops",
            role_title="Junior Logistics Coordinator",
            department="Logistics",
            authority_cap_inr=0,
            can_sign_external=False,
        ),
    )
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        rohit_c = c_repo.upsert_contact(
            handle="rohit@apexindustrial.in",
            display_name="Rohit Junior Ops",
            relationship_tier=RelationshipTier.STAFF,
            role_title="Junior Logistics Coordinator",
        )
        assert rohit_c is not None
        c_repo.upsert_team_overlay(
            contact_id=rohit_c.contact_id,
            relation_kind=TeamRelationKind.SUBORDINATE,
            owned_scopes=("Logistics",),
            authority_cap_inr=0,
        )
        c_repo.upsert_contact(
            handle="lukas@rosstech.de",
            display_name="Lukas Meyer",
            relationship_tier=RelationshipTier.CLIENT,
            role_title="CAD Engineer",
            org_name="RossTech GmbH",
        )

    def _auth_guard_rule(_ctx: str, body: str) -> Sys2SituationStanceSchema | None:
        low = body.lower()
        if "1.4l" in low or "cover it" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="air_freight_cost_absorption",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        rev_current_value="Apex absorbs ₹1.4L air-freight",
                        evidence_quote_span="Sure, we will cover the ₹1.4L air-freight",
                    ),
                ),
            )
        if "cad dimensions look good" in low:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="cad_dimensions_signoff",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        rev_current_value="CAD dimensions approved",
                        evidence_quote_span="CAD dimensions look good",
                    ),
                    ExtractedFactAtom(
                        entity_slot_key="rosstech_payment_terms",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        rev_current_value="90 days net",
                        evidence_quote_span="we'll revise payment to 90 days net",
                    ),
                ),
            )
        return None

    h.inference.sys2_situation_rules.append(_auth_guard_rule)

    # 1. Internal Guard (W3): Rohit (cap=0) promises external client ₹1.4L air-freight absorption
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="rohit@apexindustrial.in",
            sender_display_name="Rohit Junior Ops",
            to_handles=("buyer@clientcorp.com",),
            cc_handles=("mahendra@apexindustrial.in",),
            subject="Re: Urgent Air-Freight Absorption",
            body_text="Sure, we will cover the ₹1.4L air-freight so dispatch isn't delayed.",
            external_msg_id="j20_rohit",
            external_thread_id="thr_j20_rohit",
            user_id=uid,
        )
    )

    # 2. External Role Guard: Lukas (CAD Engineer = TECHNICAL_ONLY) approves CAD + attempts 90-day commercial shift
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="lukas@rosstech.de",
            sender_display_name="Lukas Meyer",
            to_handles=("mahendra@apexindustrial.in",),
            subject="Re: ₹18L Custom Tooling Quote & CAD",
            body_text="CAD dimensions look good, go ahead and start cutting steel today (we'll revise payment to 90 days net).",
            external_msg_id="j20_lukas",
            external_thread_id="thr_j20_lukas",
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
        t_repo = ThreadAndEventRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        a_repo = SemanticAtomAndFactRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)

        rohit_thr = t_repo.get_thread_by_external_id("thr_j20_rohit")
        assert rohit_thr is not None
        assert rohit_thr.ui_zone == UiZone.ACTION_QUEUE

        freight_atoms = a_repo.get_active_atoms_for_slot("air_freight_cost_absorption")
        assert len(freight_atoms) == 1
        assert freight_atoms[0].epistemic_status == EpistemicStatus.UNAUTHORIZED_PENDING_RATIFICATION

        cad_atoms = a_repo.get_active_atoms_for_slot("cad_dimensions_signoff")
        assert len(cad_atoms) == 1
        assert cad_atoms[0].epistemic_status == EpistemicStatus.AUTHORITATIVE

        pay_atoms = a_repo.get_active_atoms_for_slot("rosstech_payment_terms")
        assert len(pay_atoms) == 1
        assert pay_atoms[0].epistemic_status == EpistemicStatus.UNAUTHORIZED_PENDING_RATIFICATION


@pytest.mark.asyncio
async def test_jrn_21_secret_bcc_hard_disables_reply_all_across_ui_and_api(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-21: Secret `Bcc:` sets `is_bcc_recipient=True`, `allow_reply_all=False`, and blocks external reply (`HTTP 422`)."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(
        user_id=uid,
        self_aliases=("mahendra@apexindustrial.in", "md@apexindustrial.in"),
        owned_domains=("apexindustrial.in",),
    )

    # Sunita sends To: legal@disputedvendor.com, Cc: accounts@apexindustrial.in, secret Bcc: mahendra@apexindustrial.in
    bcc_mail = h.make_email_envelope(
        sender_handle="sunita@apexindustrial.in",
        sender_display_name="Sunita CFO",
        to_handles=("legal@disputedvendor.com",),
        cc_handles=("accounts@apexindustrial.in",),
        bcc_detected=False,  # Detected strictly via Delivered-To / absence from To ∪ Cc!
        headers_map={"Delivered-To": "mahendra@apexindustrial.in"},
        subject="Formal Notice on Disputed Invoice #912",
        body_text="Please remedy the defective batch within 7 days or we will invoke bank guarantee.",
        external_msg_id="j21_bcc_01",
        external_thread_id="thr_j21_secret_bcc",
        user_id=uid,
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(bcc_mail)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
        t_repo = ThreadAndEventRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        thr = t_repo.get_thread_by_external_id("thr_j21_secret_bcc")
        assert thr is not None
        assert thr.is_bcc_recipient is True
        thr_id = thr.thread_id

    # 1. Mobile ResQ Card exposes is_bcc_recipient == True and allow_reply_all == False
    card_tok = h.app.card_service.issue_card_token(
        tenant_id=tid,
        user_id=uid,
        thread_id=thr_id,
    )
    get_resp = h.client.get(
        f"/mail/triage/{card_tok}",
        headers={"Accept": "application/json"},
    )
    assert get_resp.status_code == 200
    card_json = get_resp.json()["card"]
    assert card_json["is_bcc_recipient"] is True
    assert card_json["allow_reply_all"] is False

    # Grab CSRF cookie for POST requests
    html_resp = h.client.get(f"/mail/triage/{card_tok}")
    assert html_resp.status_code == 200
    csrf_tok = h.client.cookies.get("csrf_token", "")

    # 2. Attempting to stage a draft to external legal@disputedvendor.com fails closed with HTTP 422!
    leak_resp = h.client.post(
        f"/mail/triage/{card_tok}/stage",
        json={
            "raw_voice_gist": "We agree with Sunita's notice.",
            "to_handles": ["legal@disputedvendor.com"],
            "reply_all": False,
        },
        headers={"Accept": "application/json", "X-CSRF-Token": csrf_tok},
    )
    assert leak_resp.status_code == 422
    assert "BCC" in leak_resp.text.upper()

    # 3. MCP mail_stage_guided_reply with reply_all=True also fails closed with BccReplyLeakBlockedError!
    mcp_ctx = SecurityContext(
        principal_id=str(uid),
        tenant_id=tid,
        user_roles=["inbox_user"],
        is_authenticated=True,
        permitted_apps=["mail_organizer"],
    )
    with pytest.raises(BccReplyLeakBlockedError):
        await h.app.mcp_server.mail_stage_guided_reply(
            mcp_ctx,
            thread_id=thr_id,
            raw_voice_gist="Replying to everyone.",
            reply_all=True,
        )

    # 4. Private 1:1 note to sender Sunita ONLY is permitted!
    safe_resp = h.client.post(
        f"/mail/triage/{card_tok}/stage",
        json={
            "raw_voice_gist": "Well worded Sunita — keep me posted.",
            "to_handles": ["sunita@apexindustrial.in"],
            "cc_handles": [],
            "reply_all": False,
        },
        headers={"Accept": "application/json", "X-CSRF-Token": csrf_tok},
    )
    assert safe_resp.status_code == 200


@pytest.mark.asyncio
async def test_jrn_22_buried_alias_and_reply_all_storm_muting(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-22: Paragraph-3 `@Mahi` enters `ACTION_QUEUE`; 9 `'Thanks!/Noted'` storm mails stay muted; Msg #11 re-opens."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(
        user_id=uid,
        self_aliases=("mahendra@apexindustrial.in", "Mahi", "MG"),
        owned_domains=("apexindustrial.in",),
    )

    # Msg #1: 12-recipient email with Owner in Cc:, Paragraph 3 tasks "@Mahi"
    msg1 = h.make_email_envelope(
        sender_handle="ops.director@apexindustrial.in",
        sender_display_name="Ops Director",
        to_handles=("all-leads@apexindustrial.in",),
        cc_handles=("mahendra@apexindustrial.in",),
        subject="Q4 DR Failover Drill Window",
        body_text=(
            "Team, we have completed the backup restore verification across Mumbai and Pune.\n\n"
            "Storage snapshots are green across all shards.\n\n"
            "Also @Mahi, please sign off the DR drill window by 3 PM?"
        ),
        external_msg_id="j22_m1",
        external_thread_id="thr_j22_dr_drill",
        user_id=uid,
    )
    await h.container.enrichment_worker.process_omnichannel_envelope(msg1)

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        t_repo = ThreadAndEventRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        thr = t_repo.get_thread_by_external_id("thr_j22_dr_drill")
        assert thr is not None
        assert thr.ui_zone == UiZone.ACTION_QUEUE

        # Owner approves DR window at 11:15 -> workflow_state = RESOLVED, ui_zone = BRIEFING_WAITING
        t_repo.upsert_thread(
            external_thread_id="thr_j22_dr_drill",
            channel=thr.channel,
            dek_scope=thr.dek_scope,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=thr.recipient_action,
            urgency_tier=thr.urgency_tier,
            subject=thr.subject,
            situation_id=thr.situation_id,
            thread_id=thr.thread_id,
        )

    # Messages #2..#10: 9 recipients reply-all with courtesy storm ("Thanks!", "Noted", "Great job team")
    storm_texts = (
        "Thanks!",
        "Noted",
        "Great job team",
        "Thank you!",
        "Received, thanks",
        "Noted team!",
        "Will do",
        "Got it!",
        "Many thanks!",
    )
    for idx, st_txt in enumerate(storm_texts, start=2):
        h.advance_time(minutes=15)
        await h.container.enrichment_worker.process_omnichannel_envelope(
            h.make_email_envelope(
                sender_handle=f"lead{idx}@apexindustrial.in",
                sender_display_name=f"Team Lead {idx}",
                to_handles=("all-leads@apexindustrial.in",),
                cc_handles=("mahendra@apexindustrial.in",),
                subject="Re: Q4 DR Failover Drill Window",
                body_text=st_txt,
                external_msg_id=f"j22_m{idx}",
                external_thread_id="thr_j22_dr_drill",
                occurred_at_utc=h.clock.now_utc(),
                user_id=uid,
            )
        )
        async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_storm:
            tr = ThreadAndEventRepo(r_storm.session, h.container.cipher, r_storm.keys, clock=h.clock)
            cur_t = tr.get_thread_by_external_id("thr_j22_dr_drill")
            assert cur_t is not None
            assert cur_t.ui_zone == UiZone.BRIEFING_WAITING, f"Storm msg #{idx} caused false re-entry!"

    # Message #11 (15:30): substantive @Mahi SAP patching clash -> immediately re-opens ACTION_QUEUE!
    h.advance_time(minutes=30)
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="sap.lead@apexindustrial.in",
            sender_display_name="SAP Lead",
            to_handles=("all-leads@apexindustrial.in",),
            cc_handles=("mahendra@apexindustrial.in",),
            subject="Re: Q4 DR Failover Drill Window",
            body_text="Wait @Mahi, Sunday 2 AM clashes with SAP patching—can we shift to 4 AM?",
            external_msg_id="j22_m11",
            external_thread_id="thr_j22_dr_drill",
            occurred_at_utc=h.clock.now_utc(),
            user_id=uid,
        )
    )
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_11:
        tr11 = ThreadAndEventRepo(r_11.session, h.container.cipher, r_11.keys, clock=h.clock)
        thr_11 = tr11.get_thread_by_external_id("thr_j22_dr_drill")
        assert thr_11 is not None
        assert thr_11.ui_zone == UiZone.ACTION_QUEUE


@pytest.mark.asyncio
async def test_jrn_23_mere_information_never_mutates_contract_facts(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-23: `MERE_INFORMATION` market report is searchable in `:memory:` FTS5 while mutating `0` contract facts/commitments."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(
        user_id=uid,
        self_aliases=("mahendra@apexindustrial.in", "team@apexindustrial.in"),
        owned_domains=("apexindustrial.in",),
    )

    def _info_rule(_ctx: str, body: str) -> Sys2SituationStanceSchema | None:
        if "4,200" in body:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="tmt_contract_rate",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        rev_current_value="₹4,200/ton",
                        evidence_quote_span="Confirmed contract rate ₹4,200/ton",
                    ),
                ),
            )
        if "steel index report" in body.lower() or "4,380" in body:
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.MERE_INFORMATION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="tmt_contract_rate",
                        epistemic_status=EpistemicStatus.PROPOSED,
                        rev_current_value="₹4,380/ton",
                        evidence_quote_span="TMT avg ₹4,380/ton",
                    ),
                ),
            )
        return None

    h.inference.sys2_situation_rules.append(_info_rule)
    h.inference.sys1_rules.append(
        lambda _ctx, txt: (
            {
                "q2_action_coarse": "INFORMATION_BOUNDARY",
                "q2_action": RecipientAction.READ_KEEP_REF.value,
            }
            if "steel index report" in txt.lower()
            else None
        )
    )

    # Seed active vendor contract rate ₹4,200/ton
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="sales@steelcorp.com",
            sender_display_name="SteelCorp Sales",
            to_handles=("mahendra@apexindustrial.in",),
            subject="Annual TMT Steel Rate Contract",
            body_text="Confirmed contract rate ₹4,200/ton for Q4 deliveries.",
            external_msg_id="j23_contract",
            external_thread_id="thr_j23_contract",
            user_id=uid,
        )
    )

    # Ingest industry market index report (MERE_INFORMATION, ₹4,380/ton)
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="analyst@marketwatch.in",
            sender_display_name="BI Market Bot",
            to_handles=("team@apexindustrial.in",),
            subject="Monthly Steel Index Report — Nov 2026",
            body_text="Monthly Steel Index Report — Nov 2026: Spot TMT avg ₹4,380/ton across Western India.",
            external_msg_id="j23_report",
            external_thread_id="thr_j23_report",
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
        t_repo = ThreadAndEventRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        a_repo = SemanticAtomAndFactRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        c_repo = CommitmentAndOccasionRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)

        rep_thr = t_repo.get_thread_by_external_id("thr_j23_report")
        assert rep_thr is not None
        assert rep_thr.ui_zone == UiZone.BRIEFING_WAITING

        # Active TemporalFact for tmt_contract_rate remains ₹4,200/ton (0 mutations from report)
        facts = a_repo.list_temporal_facts(predicate="tmt_contract_rate", active_only=True)
        assert len(facts) == 1
        assert facts[0].value == "₹4,200/ton"

        # 0 commitments created on report thread
        assert len(c_repo.list_commitments_by_filter(thread_id=rep_thr.thread_id)) == 0

        # Searchable in volatile :memory: FTS5 / RRF hybrid index
        ram_idx = RamHybridSearchIndex(clock=h.clock)
        try:
            ram_idx.rebuild_from_vault(r_h.session, h.container.cipher, r_h.keys, now_utc=h.clock.now_utc())
            hits = ram_idx.search(
                "Steel Index Report 4,380",
                keys=r_h.keys,
                top_k=5,
                now_utc=h.clock.now_utc(),
            )
            assert any("4,380" in hit.snippet_text or "Steel Index" in hit.title_text for hit in hits)
        finally:
            ram_idx.clear_and_zero_ram()


@pytest.mark.asyncio
async def test_jrn_24_late_call_upload_respects_valid_time_over_arrival_time(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-24: `17:30` upload of `10:00` call (`10 Dec`) after `14:00` email (`18 Dec`) keeps `18 Dec` active & closes `10 Dec` at `14:00`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    await h.seed_owner_profile(user_id=uid)

    sit_ref: dict[str, str] = {}

    def _valid_time_rule(_ctx: str, body: str) -> Sys2SituationStanceSchema | None:
        if "18 dec" in body.lower():
            return Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.NEW_SITUATION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="po_delivery_date",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        volatility_class=FactVolatility.DURABLE_CONTRACT,
                        rev_current_value="18 Dec",
                        evidence_quote_span="pushing delivery to 18 Dec — confirmed",
                    ),
                ),
            )
        if "10 dec" in body.lower():
            return Sys2SituationStanceSchema(
                matched_situation_id=sit_ref.get("id"),
                mutation_type=SituationMutationType.ADDITIVE_EXTENSION,
                epistemic_mode=EpistemicMode.BINDING_DECISION,
                extracted_facts=(
                    ExtractedFactAtom(
                        entity_slot_key="po_delivery_date",
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        volatility_class=FactVolatility.DURABLE_CONTRACT,
                        rev_current_value="10 Dec",
                        evidence_quote_span="agreed delivery on 10 Dec on morning call",
                    ),
                ),
            )
        return None

    h.inference.sys2_situation_rules.append(_valid_time_rule)

    t_1000 = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    t_1400 = datetime(2026, 12, 1, 14, 0, tzinfo=timezone.utc)
    t_1730 = datetime(2026, 12, 1, 17, 30, tzinfo=timezone.utc)

    # 1. At 14:00, formal email amendment arrives FIRST ("18 Dec", valid_from = 14:00)
    h.clock.set_utc(t_1400)
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="client@turbineworks.in",
            sender_display_name="TurbineWorks Procurement",
            to_handles=("mahendra@apexindustrial.in",),
            subject="PO #950 Delivery Schedule",
            body_text="Per board request, pushing delivery to 18 Dec — confirmed.",
            external_msg_id="j24_email_1400",
            external_thread_id="thr_j24_po950",
            occurred_at_utc=t_1400,
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r1:
        tr1 = ThreadAndEventRepo(r1.session, h.container.cipher, r1.keys, clock=h.clock)
        thr_row = tr1.get_thread_by_external_id("thr_j24_po950")
        assert thr_row is not None and thr_row.situation_id is not None
        sit_ref["id"] = thr_row.situation_id

    # 2. At 17:30, phone reconnects & uploads earlier 10:00 AM cellular call ("10 Dec", valid_from = 10:00)
    h.clock.set_utc(t_1730)
    await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_transcript_envelope(
            body_text="We agreed delivery on 10 Dec on morning call.",
            channel=ChannelKind.VOICE_CALL,
            sender_handle="client@turbineworks.in",
            sender_display_name="TurbineWorks Procurement",
            subject="PO #950 Delivery Schedule",
            external_msg_id="j24_call_1000",
            occurred_at_utc=t_1000,
            user_id=uid,
        )
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r2:
        a_repo = SemanticAtomAndFactRepo(r2.session, h.container.cipher, r2.keys, clock=h.clock)
        active_facts = a_repo.list_temporal_facts(predicate="po_delivery_date", active_only=True)
        assert len(active_facts) == 1
        assert active_facts[0].value == "18 Dec"
        assert active_facts[0].valid_until_utc is None

        all_facts = a_repo.list_temporal_facts(predicate="po_delivery_date", active_only=False)
        hist_10 = [f for f in all_facts if f.value == "10 Dec"]
        assert len(hist_10) == 1
        assert hist_10[0].valid_from_utc == t_1000
        assert hist_10[0].valid_until_utc == t_1400
