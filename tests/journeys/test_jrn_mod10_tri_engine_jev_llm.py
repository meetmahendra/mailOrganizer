# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""End-to-End Journeys — Module 10: Tri-Engine Architecture (`Deterministic + Jev System-1 + LLM System-2`) (`JRN-69`..`JRN-74`).

Covers 100% of `e2e_journeys/10_tri_engine_deterministic_jev_llm_journeys_v1.0.md`:
- `JRN-69`: High-confidence `Jev` (`conf=0.96`, `margin >= 0.15`) short-circuits `SYS2` (`0` generative calls),
  while borderline `Cc:` (`READ_KEEP_REF=0.49` vs `WEIGH_IN_TIEBREAK=0.43`, `margin=0.06 < 0.15`) escalates to
  System-2 and routes to `UiZone.ACTION_QUEUE`.
- `JRN-70`: `TwoLanePriorityLimiter` (`max_low_concurrency=2`) preempts `18` queued `LOW` background poller jobs
  so an interactive `HIGH` `JEV-04` call acquires the slot first in `< 50ms`, with all `20` `LOW` jobs completing.
- `JRN-71`: Deterministic Sandwich overrides `Jev` (`UNSCREENED` human sender never `AUTO_SWEPT` -> `COLD_SCREENER`,
  RFC `Bcc:` overrides `Jev` `PRIMARY` -> `is_bcc_recipient == True`), and Post-Gate repairs/blocks `SYS2`
  cliché + stale `₹4,500/ton` (`-> ₹4,200/ton`) + missing `"attached"` file (`HTTP 422`).
- `JRN-72`: Asymmetric survival: (A) `Jev` down (`None`) -> falls back to `SYS1_MULTIHEAD_TRIAGE` JSON (`0` drops);
  (B) `SYS2` down (`503`) -> `Jev` still routes VIP alert to `ACTION_QUEUE` (`TRIAGED_PENDING_DEEP_SYNTHESIS`,
  `sys2_degraded == True`) in `< 150ms` with `0` canned prose and full manual reply capability.
- `JRN-73`: Multi-provider `<think>` & ```` ```json ```` stripping (`Layer1StochasticClamp`) across Gemini, Claude,
  OpenAI, and local Ollama (`deepseek-r1:14b`), plus strict `CUSTOMER_BYOK` (`allow_shared_system1=False`) making
  `0` shared `Jev` (`classify_multi`) calls and raising `PermissionError` when key is revoked.
- `JRN-74`: Single owner action cycle (`Pin VIP` on `alerts@indiasteel-index.org` + send trimmed `16w` Vikram reply)
  updates all 3 engines (`mo2_contacts` Stage-1 VIP, `mo2_contrastive_profiles`, and `BayesianCohortStyleProfiler`
  achieving `DQ1 <= 0.15` on the very next Vikram draft).
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from datetime import datetime, timezone
import json
import time
from typing import Any

import pytest

from core_platform.app.llm.typesafe_provider import TwoLanePriorityLimiter

from mail_organizer_v1.cognition.jev_question_specs import build_jev04_wa_and_chase_guard_specs
from mail_organizer_v1.cognition.llm_schema_adapter import (
    GatewayTriEngineInferenceAdapter,
    SchemaPromptAdapter,
    Sys1MultiheadTriageSchema,
    Sys2GapAndRedactorSchema,
    Sys2SafetyRepairSchema,
    Sys2SituationStanceSchema,
)
from mail_organizer_v1.cognition.tri_engine_router import (
    TriEngineSandwichRouter,
    compute_dq1_edit_distance,
)
from mail_organizer_v1.contracts.enums import (
    AtomKind,
    ChannelKind,
    ColdSubkind,
    CommitmentDirection,
    DeadlineType,
    DekScope,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EpistemicMode,
    EpistemicStatus,
    EventDirection,
    FactVolatility,
    MemoryTier,
    Polarity,
    PriorityLane,
    RecipientAction,
    RecipientRole,
    RelationshipTier,
    SituationMutationType,
    SovereigntyMode,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import SemanticAtomDto, StagedDraftDto
from mail_organizer_v1.contracts.ports import QuestionSpecPort, TriEngineInferencePort
from mail_organizer_v1.drafting.safety_verifier import verify_outbound_draft_safety
from mail_organizer_v1.drafting.voice_gist_composer import compose_voice_gist_draft
from mail_organizer_v1.orchestrator.learning_flywheel import DEFAULT_CONTRASTIVE_PROFILE_ID
from mail_organizer_v1.storage.repositories import (
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
)
from tests.journeys.conftest import JourneyHarness


@pytest.mark.asyncio
async def test_jrn_69_jev_high_conf_short_circuit_and_low_margin_gemini_escalation(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-69: `conf=0.96` `READ_KEEP_REF` makes `0` `SYS2` calls; `margin=0.06 < 0.15` escalates to `SYS2` -> `ACTION_QUEUE`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_now = datetime(2026, 12, 4, 9, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(
        user_id=uid,
        owned_domains=("apexindustrial.in", "revised tolerance spec"),
    )

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        c_repo.upsert_contact(
            handle="admin@apexindustrial.in",
            display_name="Facilities Admin",
            relationship_tier=RelationshipTier.STAFF,
        )
        c_repo.upsert_contact(
            handle="eng@rosstech.de",
            display_name="RossTech Engineering",
            relationship_tier=RelationshipTier.CLIENT,
        )

    # ── Message A: Routine STAFF FYI (`conf = 0.96 >= 0.88`, `margin = 0.92 >= 0.15`, 0 obligation cues) ──
    h.inference.reset_counters()
    h.inference.sys1_rules.append(
        lambda _ctx, txt: (
            {
                "q1_role": {"selected_choice": RecipientRole.PRIMARY.value, "confidence": 0.96},
                "q2_action": {
                    "selected_choice": RecipientAction.READ_KEEP_REF.value,
                    "confidence": 0.96,
                    "raw_scores": {
                        RecipientAction.READ_KEEP_REF.value: 0.96,
                        RecipientAction.ACKNOWLEDGE_RECEIPT.value: 0.04,
                    },
                },
                "q3_urgency": {"selected_choice": UrgencyTier.LOW.value, "confidence": 0.96},
                "q4_dek_scope": {"selected_choice": DekScope.WORK.value, "confidence": 0.98},
                "q5_cold_kind": {"selected_choice": ColdSubkind.KNOWN.value, "confidence": 0.98},
                "q6_tone": {"selected_choice": "NEUTRAL", "confidence": 0.99},
            }
            if "cafeteria ac servicing" in txt.lower()
            else None
        )
    )

    msg_a_res = await h.container.enrichment_worker.process_omnichannel_envelope(
        h.make_email_envelope(
            sender_handle="admin@apexindustrial.in",
            sender_display_name="Facilities Admin",
            subject="FYI — Cafeteria AC servicing",
            body_text="FYI — Cafeteria AC servicing completed this morning.",
            external_msg_id="j69_msg_a_fyi",
            external_thread_id="thr_j69_a",
            occurred_at_utc=t_now,
            user_id=uid,
        )
    )
    assert h.inference.sys1_calls == 1
    assert h.inference.sys2_calls == 0
    assert msg_a_res["sys1_executed"] is True
    assert msg_a_res["sys2_executed"] is False
    assert msg_a_res["ui_zone"] == UiZone.BRIEFING_WAITING.value

    # ── Message B: Subtle Cc: Silence-Consent Trap (`0.49` vs `0.43`, `margin = 0.06 < 0.15`) -> Escalates to SYS2! ──
    h.inference.reset_counters()
    h.inference.sys1_rules.append(
        lambda _ctx, txt: (
            {
                "q1_role": {"selected_choice": RecipientRole.OBSERVER_CC.value, "confidence": 0.88},
                "q2_action": {
                    "selected_choice": RecipientAction.READ_KEEP_REF.value,
                    "confidence": 0.49,
                    "raw_scores": {
                        RecipientAction.READ_KEEP_REF.value: 0.49,
                        RecipientAction.WEIGH_IN_TIEBREAK.value: 0.43,
                        RecipientAction.DECIDE_APPROVE.value: 0.08,
                    },
                },
                "q3_urgency": {"selected_choice": UrgencyTier.HIGH.value, "confidence": 0.91},
                "q4_dek_scope": {"selected_choice": DekScope.WORK.value, "confidence": 0.95},
                "q5_cold_kind": {"selected_choice": ColdSubkind.KNOWN.value, "confidence": 0.95},
                "q6_tone": {"selected_choice": "NEUTRAL", "confidence": 0.95},
            }
            if "unless your engineering team flags issues" in txt.lower()
            else None
        )
    )
    h.inference.sys2_situation_rules.append(
        lambda _ctx, untrusted: (
            Sys2SituationStanceSchema(
                mutation_type=SituationMutationType.PARAMETER_REVISION,
                epistemic_mode=EpistemicMode.TENTATIVE_CONSENSUS,
            )
            if "revised tolerance spec" in untrusted.lower()
            else None
        )
    )
    h.inference.sys2_gap_rules.append(
        lambda _ctx, untrusted: (
            Sys2GapAndRedactorSchema(
                sender_asks=("Confirm or flag issues on revised tolerance spec before tomorrow's run",),
                owner_decision_options=(
                    "Approve revised tolerance spec",
                    "Flag tolerance issue before tomorrow's production run",
                ),
            )
            if "revised tolerance spec" in untrusted.lower()
            else None
        )
    )

    # Also verify direct router margin calculation (`min_top2_margin == 0.06 < 0.15`, `escalate_to_sys2 == True`)
    env_b = h.make_email_envelope(
        sender_handle="eng@rosstech.de",
        sender_display_name="RossTech Engineering",
        to_handles=("ops@rosstech.de",),
        cc_handles=("mahendra@apexindustrial.in",),
        subject="Revised Tolerance Spec — Tomorrow's Run",
        body_text=(
            "We assume the revised tolerance spec works unless your engineering team "
            "flags issues before tomorrow's run."
        ),
        external_msg_id="j69_msg_b_trap",
        external_thread_id="thr_j69_b",
        occurred_at_utc=t_now,
        user_id=uid,
    )
    route_b = await h.container.sandwich_router.route_envelope(
        env_b,
        owner_title="Managing Director",
        self_handles=("mahendra@apexindustrial.in",),
        owned_domains=("apexindustrial.in", "revised tolerance spec"),
        contact_tier=RelationshipTier.CLIENT,
        now_utc=t_now,
    )
    assert route_b.jev_triage is not None
    assert route_b.jev_triage.min_top2_margin == pytest.approx(0.06, abs=1e-4)
    assert route_b.jev_triage.escalate_to_sys2 is True
    assert route_b.sys2_executed is True

    h.inference.reset_counters()
    msg_b_res = await h.container.enrichment_worker.process_omnichannel_envelope(env_b)
    assert h.inference.sys1_calls == 1
    assert h.inference.sys2_calls >= 2
    assert msg_b_res["ui_zone"] == UiZone.ACTION_QUEUE.value


@pytest.mark.asyncio
async def test_jrn_70_two_lane_priority_preempts_background_poller_in_sub_100ms(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-70: Interactive `HIGH` `JEV-04` preempts `18` queued `LOW` poller tasks in `< 50ms` (`0` dropped LOW tasks)."""
    h = journey_harness
    limiter = TwoLanePriorityLimiter(max_low_concurrency=2)

    slot_held_events = [asyncio.Event() for _ in range(2)]
    release_first_wave = asyncio.Event()
    completion_order: list[str] = []
    active_holders = 0

    async def _low_worker(idx: int) -> str:
        nonlocal active_holders
        async with limiter.acquire(priority_lane=PriorityLane.LOW.value):
            if idx < 2:
                slot_held_events[idx].set()
                await release_first_wave.wait()
            active_holders += 1
            res = await h.inference.classify_jev_heads(
                call_id=f"low_boot_{idx}",
                lane=PriorityLane.LOW,
                text=f"Historical email #{idx}",
                context="bootstrap",
                specs=(),
            )
            completion_order.append(f"LOW_{idx}")
            return str(res.get("source", "OK"))

    # Launch 20 LOW tasks: LOW_0 and LOW_1 hold the 2 LOW slots; LOW_2..LOW_19 queue behind them
    low_tasks = [asyncio.create_task(_low_worker(i)) for i in range(20)]
    await asyncio.gather(*(ev.wait() for ev in slot_held_events))
    # Yield event-loop ticks via Future so LOW_2..LOW_19 register in the limiter queue
    for _ in range(3):
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        asyncio.get_running_loop().call_soon(fut.set_result, None)
        await fut

    # Now enqueue interactive HIGH JEV-04 call while 18 LOW tasks are queued!
    t_high_start = time.perf_counter()
    high_acquired_ms = 0.0

    async def _high_interactive() -> dict[str, Any]:
        nonlocal high_acquired_ms
        async with limiter.acquire(priority_lane=PriorityLane.HIGH.value):
            high_acquired_ms = (time.perf_counter() - t_high_start) * 1000.0
            out = await h.inference.classify_jev_heads(
                call_id="high_jev04_live",
                lane=PriorityLane.HIGH,
                text="Rohan confirmed dispatch at 14:00",
                context="live_wa_chase",
                specs=build_jev04_wa_and_chase_guard_specs(),
            )
            completion_order.append("HIGH_LIVE")
            return out

    high_task = asyncio.create_task(_high_interactive())
    fut2: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    asyncio.get_running_loop().call_soon(fut2.set_result, None)
    await fut2

    # Release the 2 in-flight LOW workers -> HIGH must preempt LOW_2..LOW_19!
    release_first_wave.set()
    high_res = await high_task
    low_results = await asyncio.gather(*low_tasks)

    assert high_acquired_ms < 50.0
    assert "answers" in high_res
    assert len(low_results) == 20
    assert completion_order.index("HIGH_LIVE") < completion_order.index("LOW_19")


@pytest.mark.asyncio
async def test_jrn_71_deterministic_sandwich_overrides_both_jev_and_llm_errors(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-71: Stage-3 clamps `UNSCREENED` away from `AUTO_SWEPT` + locks `Bcc:`; Stage-5 repairs `₹4,500` & blocks missing attach."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_now = datetime(2026, 12, 4, 10, 30, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(
        user_id=uid,
        owned_domains=("apexindustrial.in", "revised tolerance spec"),
    )

    # 1. Pre-Gate + Stage-3 Clamp: Jev predicts ARCHIVE_IGNORE (0.91) on UNSCREENED human sender -> NEVER AUTO_SWEPT!
    #    AND RFC Delivered-To (Bcc:) overrides Jev predicting q1_role=PRIMARY -> is_bcc_recipient == True!
    h.inference.sys1_rules.append(
        lambda _ctx, txt: (
            {
                "q1_role": {"selected_choice": RecipientRole.PRIMARY.value, "confidence": 0.94},
                "q2_action": {"selected_choice": RecipientAction.ARCHIVE_IGNORE.value, "confidence": 0.91},
                "q3_urgency": {"selected_choice": UrgencyTier.LOW.value, "confidence": 0.91},
                "q4_dek_scope": {"selected_choice": DekScope.WORK.value, "confidence": 0.95},
                "q5_cold_kind": {"selected_choice": ColdSubkind.COLD_SOLICITATION.value, "confidence": 0.91},
                "q6_tone": {"selected_choice": "NEUTRAL", "confidence": 0.95},
            }
            if "bespoke forging inquiry" in txt.lower()
            else None
        )
    )
    bcc_unscreened_env = h.make_email_envelope(
        sender_handle="founder@new-prospect.de",
        sender_display_name="New Prospect Founder",
        to_handles=("board@new-prospect.de",),
        cc_handles=(),
        bcc_detected=True,
        headers_map={"Delivered-To": "mahendra@apexindustrial.in"},
        subject="Bespoke Forging Inquiry",
        body_text="Confidential note on bespoke forging inquiry for Q1.",
        external_msg_id="j71_unscreened_bcc",
        external_thread_id="thr_j71_bcc",
        user_id=uid,
    )
    sand_res = await h.container.sandwich_router.route_envelope(
        bcc_unscreened_env,
        self_handles=("mahendra@apexindustrial.in",),
        owned_domains=("apexindustrial.in",),
        contact_tier=RelationshipTier.UNSCREENED,
        now_utc=t_now,
    )
    assert sand_res.ui_zone != UiZone.AUTO_SWEPT
    assert sand_res.ui_zone == UiZone.COLD_SCREENER
    assert sand_res.is_bcc_recipient is True
    assert sand_res.allow_reply_all is False

    # 2. Stage-5 Post-Gate overrides SYS2 hallucinating cliché + superseded ₹4,500/ton + missing attachment!
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        t_repo = ThreadAndEventRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        a_repo = SemanticAtomAndFactRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        d_repo = DraftAndChaseRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        thr = t_repo.upsert_thread(
            external_thread_id="thr_j71_postgate",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.ANSWER_QUESTION,
            urgency_tier=UrgencyTier.HIGH,
            subject="Confirm Revised Tonnage Rate",
        )
        ev = t_repo.append_event(
            thread_id=thr.thread_id,
            external_msg_id="j71_ev1",
            root_claim_hash="hash_j71_1",
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=t_now,
            raw_body="Revised rate is ₹4,200/ton.",
            normalized_text="Revised rate is ₹4,200/ton.",
        )
        atom_4200 = a_repo.insert_atom(
            SemanticAtomDto(
                atom_id="atom_j71_4200",
                source_event_id=ev.event_id,
                dek_scope=DekScope.WORK,
                atom_kind=AtomKind.FACT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="tonnage_rate",
                cnt_baseline_value="₹4,500/ton",
                rev_current_value="₹4,200/ton",
                citation_prose_atom="Tonnage rate revised from ₹4,500/ton to ₹4,200/ton.",
                evidence_quote_span="₹4,200/ton",
                valid_from_utc=t_now,
            )
        )

    h.inference.sys2_safety_rules.append(
        lambda _ctx, _bad: Sys2SafetyRepairSchema(
            repaired_body_text="Hi Vikram,\n\nConfirming ₹4,200/ton as attached herewith.\n\nRegards,\nMahendra"
        )
    )
    bad_llm_draft = StagedDraftDto(
        draft_id="draft_j71_bad",
        thread_id=thr.thread_id,
        draft_version=1,
        status=DraftStatus.STAGED,
        draft_mode=DraftMode.FULL_PROSE_DRAFT,
        dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
        to_handles=("vikram@steelcorp.com",),
        cc_handles=(),
        subject="Re: Confirm Revised Tonnage Rate",
        body_text="I hope this email finds you well. Confirming ₹4,500/ton as attached herewith.",
        voice_gist_pills=(),
        track_changes_html_tokens=(),
        readback_chips=(),
        attached_vault_ids=(),
        mixed_domain_warning=False,
        unshared_cloud_link_warning=False,
        unshared_drive_urls=(),
    )
    rep = await verify_outbound_draft_safety(
        bad_llm_draft,
        tenant_id=tid,
        user_id=uid,
        recipient_tier=RelationshipTier.VENDOR,
        active_atoms=(atom_4200,),
        source_grounding_texts=("Revised rate is ₹4,200/ton.",),
        inference_port=h.inference,
        now_utc=t_now,
    )
    assert rep.repair_calls_used == 1
    assert "finds you well" not in rep.verified_draft.body_text.lower()
    assert "4,500" not in rep.verified_draft.body_text
    assert "₹4,200/ton" in rep.verified_draft.body_text
    assert rep.gate5_missing_promised_attachment is True

    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        d_repo = DraftAndChaseRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        saved = d_repo.stage_or_bump_draft(rep.verified_draft, now_utc=t_now)

    card_tok = h.mint_card_token(user_id=uid, thread_id=thr.thread_id)
    blocked = h.client.post(
        f"/mail/triage/{card_tok}/approve",
        json={
            "draft_id": saved.draft_id,
            "expected_draft_version": saved.draft_version,
            "dispatch_mode": DraftDispatchMode.SEND_30S_UNDO.value,
        },
    )
    assert blocked.status_code == 422


@pytest.mark.asyncio
async def test_jrn_72_asymmetric_jev_down_and_gemini_down_cross_engine_survival(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-72: (A) `Jev` `None` -> `SYS1_MULTIHEAD_TRIAGE` fallback; (B) `SYS2` `503` -> `<150ms` `ACTION_QUEUE` + manual send."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_now = datetime(2026, 12, 4, 11, 30, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(
        user_id=uid,
        owned_domains=("apexindustrial.in", "revised tolerance spec"),
    )

    # ── Scenario A: Jev System-1 Down (classify_multi returns None) -> Falls back to SYS1_MULTIHEAD_TRIAGE JSON! ──
    class _JevDownGateway:
        def __init__(self) -> None:
            self.classify_calls = 0
            self.generate_calls = 0

        async def classify_multi(self, **kwargs: Any) -> Any:
            _ = kwargs
            self.classify_calls += 1
            return None

        async def generate(self, **kwargs: Any) -> dict[str, Any]:
            _ = kwargs
            self.generate_calls += 1
            return {
                "recipient_role": "PRIMARY",
                "recipient_action": "DECIDE_APPROVE",
                "urgency_tier": "HIGH",
                "cold_subkind": "KNOWN",
                "dek_scope": "WORK",
                "tone_flag": "NEUTRAL",
            }

    jev_down_gw = _JevDownGateway()
    gw_adapter = GatewayTriEngineInferenceAdapter(gateway=jev_down_gw)
    fallback_res = await gw_adapter.classify_jev_heads(
        call_id="j72_jev_down",
        lane=PriorityLane.HIGH,
        text="Approve urgent purchase order",
        context="channel=EMAIL; tier=CLIENT",
        specs=(),
    )
    assert jev_down_gw.classify_calls == 1
    assert jev_down_gw.generate_calls == 1
    assert fallback_res["source"] == "SYS1_MULTIHEAD_TRIAGE_FALLBACK"
    assert fallback_res["answers"]["q2_action"]["selected_choice"] == "DECIDE_APPROVE"

    # ── Scenario B: System-2 LLM Down (503) while Jev System-1 is Healthy -> <150ms ACTION_QUEUE Survival! ──
    class _Sys2DownPort(TriEngineInferencePort):
        async def classify_jev_heads(
            self,
            call_id: str,
            lane: PriorityLane,
            text: str,
            context: str,
            specs: Sequence[QuestionSpecPort],
        ) -> dict[str, Any]:
            return await h.inference.classify_jev_heads(call_id, lane, text, context, specs)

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
            raise RuntimeError("503 Gemini & Claude System-2 Unavailable")

        async def embed_texts(self, texts: Sequence[str]) -> list[list[float]]:
            return await h.inference.embed_texts(list(texts))

    h.inference.sys1_rules.append(
        lambda _ctx, txt: (
            {
                "q1_role": {"selected_choice": RecipientRole.PRIMARY.value, "confidence": 0.96},
                "q2_action": {"selected_choice": RecipientAction.DECIDE_APPROVE.value, "confidence": 0.95},
                "q3_urgency": {"selected_choice": UrgencyTier.CRITICAL_CUTOFF.value, "confidence": 0.97},
                "q4_dek_scope": {"selected_choice": DekScope.WORK.value, "confidence": 0.98},
                "q5_cold_kind": {"selected_choice": ColdSubkind.KNOWN.value, "confidence": 0.98},
                "q6_tone": {"selected_choice": "NEUTRAL", "confidence": 0.98},
            }
            if "transformer tripped" in txt.lower()
            else None
        )
    )

    sys2_down_router = TriEngineSandwichRouter(_Sys2DownPort(), clock=h.clock)
    vip_env = h.make_email_envelope(
        sender_handle="plant.head@vip-customer.in",
        sender_display_name="VIP Plant Head",
        subject="Line-2 transformer tripped — urgent decision!",
        body_text="Line-2 transformer tripped — urgent decision needed on standby generator switch!",
        external_msg_id="j72_vip_transformer",
        external_thread_id="thr_j72_vip",
        occurred_at_utc=t_now,
        user_id=uid,
    )
    t0 = time.perf_counter()
    degraded_route = await sys2_down_router.route_envelope(
        vip_env,
        self_handles=("mahendra@apexindustrial.in",),
        owned_domains=("apexindustrial.in",),
        contact_tier=RelationshipTier.VIP,
        now_utc=t_now,
    )
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    assert elapsed_ms < 150.0
    assert degraded_route.ui_zone == UiZone.ACTION_QUEUE
    assert degraded_route.workflow_state == ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
    assert degraded_route.sys1_executed is True
    assert degraded_route.sys2_executed is False
    assert degraded_route.sys2_degraded is True
    assert degraded_route.draft_status == DraftStatus.DRAFT_GENERATION_FAILED
    assert degraded_route.allow_one_tap_approve is False

    # Persist via worker under SYS2 outage & verify Owner can still type & enqueue a manual reply!
    orig_router = h.container.enrichment_worker._router
    orig_inf = h.container.decision_orchestrator._inference_port
    h.container.enrichment_worker._router = sys2_down_router
    h.container.decision_orchestrator._inference_port = _Sys2DownPort()
    try:
        ev_vip = await h.container.enrichment_worker.process_omnichannel_envelope(vip_env)
        vip_tid = str(ev_vip["thread_id"])
        assert ev_vip["ui_zone"] == UiZone.ACTION_QUEUE.value

        manual_stage = await h.container.decision_orchestrator.stage_draft(
            tenant_id=tid,
            user_id=uid,
            thread_id=vip_tid,
            raw_voice_gist="Switch immediately to the 500 kVA standby generator; electrical crew en route.",
        )
        d_id = str(manual_stage["draft"]["draft_id"])
        d_ver = int(manual_stage["draft"]["draft_version"])
        assert "thank you for your email" not in manual_stage["draft"]["body_text"].lower()

        await h.container.decision_orchestrator.approve_draft(
            tenant_id=tid,
            user_id=uid,
            thread_id=vip_tid,
            draft_id=d_id,
            expected_draft_version=d_ver,
        )
        h.advance_time(seconds=31)
        swept = await h.container.undo_coordinator.sweep_user_undo_holds(tid, uid)
        assert swept["queued_draft_ids"] == [d_id]
        assert h.app.get_pending_outbox_count() == 1
    finally:
        h.container.enrichment_worker._router = orig_router
        h.container.decision_orchestrator._inference_port = orig_inf


@pytest.mark.asyncio
async def test_jrn_73_multi_llm_think_strip_and_strict_byok_zero_shared_jev_leak() -> None:
    """JRN-73: Strips `<think>` + ```` ```json ```` across 4 LLM styles; `CUSTOMER_BYOK` (`allow_shared_system1=False`) makes `0` Jev calls."""
    valid_json_obj = {
        "matched_situation_id": None,
        "mutation_type": "NEW_SITUATION",
        "epistemic_mode": "BINDING_DECISION",
        "extracted_facts": [],
        "extracted_commitments": [
            {
                "direction": "OWED_BY_ME",
                "title_short": "Ship valve assembly by Friday",
                "polarity": "AFFIRMED",
                "deadline_type": "HARD_SLA",
                "evidence_quote": "Ship valve assembly by Friday",
            }
        ],
        "occasion_candidate": None,
    }
    raw_variants = (
        # 1. Gemini clean JSON dict
        valid_json_obj,
        # 2. Claude markdown JSON fence
        f"Here is the structured analysis:\n```json\n{json.dumps(valid_json_obj, indent=2)}\n```",
        # 3. OpenAI trailing-comma JSON string
        json.dumps(valid_json_obj).replace("]}", ",]}"),
        # 4. Local Ollama deepseek-r1:14b with <think> reasoning + code fence
        (
            "<think>\nLet me analyze speaker stance and commitment word budget <= 9 words...\n</think>\n"
            f"```JSON\n{json.dumps(valid_json_obj)}\n```"
        ),
    )

    for variant in raw_variants:
        parsed = SchemaPromptAdapter.parse_and_validate(variant, Sys2SituationStanceSchema)
        assert parsed.mutation_type == SituationMutationType.NEW_SITUATION
        assert parsed.epistemic_mode == EpistemicMode.BINDING_DECISION
        assert len(parsed.extracted_commitments) == 1
        assert parsed.extracted_commitments[0].direction == CommitmentDirection.OWED_BY_ME
        assert parsed.extracted_commitments[0].deadline_type == DeadlineType.HARD_SLA

    # Strict CUSTOMER_BYOK (`allow_shared_system1 = False`): 0 shared classify_multi calls!
    class _ByokAuditGateway:
        def __init__(self) -> None:
            self.shared_jev_classify_calls = 0
            self.byok_generate_calls = 0
            self.seen_cred_modes: list[str] = []

        async def classify_multi(self, **kwargs: Any) -> Any:
            _ = kwargs
            self.shared_jev_classify_calls += 1
            raise AssertionError("Shared Jev System-1 must NEVER be called when allow_shared_system1=False!")

        async def generate(self, **kwargs: Any) -> dict[str, Any]:
            self.byok_generate_calls += 1
            self.seen_cred_modes.append(str(kwargs.get("credential_mode", "")))
            return {
                "raw_text": (
                    "<think>Private BYOK reasoning</think>\n```json\n"
                    + json.dumps(
                        {
                            "recipient_role": "PRIMARY",
                            "recipient_action": "ANSWER_QUESTION",
                            "urgency_tier": "HIGH",
                            "cold_subkind": "KNOWN",
                            "dek_scope": "WORK",
                            "tone_flag": "NEUTRAL",
                        }
                    )
                    + "\n```"
                )
            }

    byok_gw = _ByokAuditGateway()
    strict_byok_adapter = GatewayTriEngineInferenceAdapter(
        gateway=byok_gw,
        tenant_id="tenant_strict_byok",
        sovereignty_mode=SovereigntyMode.CUSTOMER_BYOK,
        allow_shared_system1=False,
        byok_api_key_configured=True,
    )
    triage_out = await strict_byok_adapter.classify_jev_heads(
        call_id="j73_byok_triage",
        lane=PriorityLane.HIGH,
        text="Confidential board M&A term sheet review",
        context="channel=EMAIL; tier=VIP",
        specs=(),
    )
    assert byok_gw.shared_jev_classify_calls == 0
    assert byok_gw.byok_generate_calls == 1
    assert byok_gw.seen_cred_modes == ["CUSTOMER_BYOK"]
    assert triage_out["source"] == "SYS1_MULTIHEAD_TRIAGE_BYOK"
    assert triage_out["answers"]["q2_action"]["selected_choice"] == "ANSWER_QUESTION"

    # Revoking the BYOK key immediately raises PermissionError with 0 fallback calls!
    strict_byok_adapter._byok_api_key_configured = False
    with pytest.raises(PermissionError, match="CUSTOMER_BYOK"):
        await strict_byok_adapter.run_structured_sys2(
            call_id="j73_revoked",
            schema_cls=Sys1MultiheadTriageSchema,
            temp=0.0,
            max_in_tokens=1_400,
            trusted_ctx="ctx",
            untrusted_data="data",
        )
    assert byok_gw.byok_generate_calls == 1


@pytest.mark.asyncio
async def test_jrn_74_user_feedback_updates_deterministic_jev_and_llm_layers(
    journey_harness: JourneyHarness,
) -> None:
    """JRN-74: Pinning `VIP` + sending trimmed `16w` Vikram reply updates Stage-1 `mo2_contacts`, `mo2_contrastive_profiles` & `DQ1 <= 0.15`."""
    h = journey_harness
    tid = h.default_tenant_id
    uid = 101
    t_now = datetime(2026, 12, 4, 14, 0, tzinfo=timezone.utc)
    h.clock.set_utc(t_now)
    await h.seed_owner_profile(
        user_id=uid,
        owned_domains=("apexindustrial.in", "revised tolerance spec"),
    )

    # 1. Owner pins `alerts@indiasteel-index.org` from AUTO_SWEPT to VIP via update_screener_rule -> Engine 0 Stage-1 VIP!
    pin_res = await h.container.decision_orchestrator.update_screener_rule(
        tenant_id=tid,
        user_id=uid,
        sender_handle="alerts@indiasteel-index.org",
        sweep_entire_domain=False,
        target_tier=RelationshipTier.VIP,
    )
    assert pin_res["status"] == "SCREENER_RULE_UPDATED"

    # Next alert from alerts@indiasteel-index.org with List-Unsubscribe header is NO LONGER swept by Stage-1!
    next_alert = h.make_email_envelope(
        sender_handle="alerts@indiasteel-index.org",
        sender_display_name="India Steel Index",
        headers_map={"List-Unsubscribe": "<mailto:unsub@indiasteel-index.org>"},
        subject="HRC Steel Benchmark +4.2% Alert",
        body_text="Please review urgent HRC steel benchmark spike +4.2% before locking Q1 POs.",
        external_msg_id="j74_steel_vip_alert",
        external_thread_id="thr_j74_steel",
        user_id=uid,
    )
    ev_alert = await h.container.enrichment_worker.process_omnichannel_envelope(next_alert)
    assert ev_alert["ui_zone"] == UiZone.ACTION_QUEUE.value

    # 2. Owner trims verbose 60w AI draft to Vikram down to a crisp 16-word reply ("Thanks, MG")
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=True) as w_h:
        c_repo = ContactAndIdentityRepo(w_h.session, h.container.cipher, w_h.keys, clock=h.clock)
        vikram_c = c_repo.upsert_contact(
            handle="vikram@maharashtrametals.co.in",
            display_name="Vikram Deshmukh",
            relationship_tier=RelationshipTier.VENDOR,
        )
        assert vikram_c is not None

    verbose_60w = (
        "Dear Mr. Vikram Deshmukh,\n\n"
        "Thank you very much for sending across your dispatch confirmation inquiry this afternoon. "
        "We have reviewed our warehouse bay schedule at Chakan Phase II and would be pleased to "
        "confirm unloading for your truck tomorrow morning at 10:00 AM at Gate 2.\n\n"
        "Warmest regards,\nMahendra Gurav"
    )
    crisp_16w = (
        "Hi Vikram,\n\n"
        "Confirmed truck unloading tomorrow 10:00 AM at Gate 2.\n\n"
        "Thanks,\nMG"
    )

    fw_first = await h.container.learning_flywheel.record_feedback(
        tenant_id=tid,
        user_id=uid,
        sender_handle="vikram@maharashtrametals.co.in",
        recipient_tier=RelationshipTier.VENDOR,
        channel=ChannelKind.EMAIL,
        ai_staged_body=verbose_60w,
        owner_final_sent_body=crisp_16w,
        chosen_action=RecipientAction.DECIDE_APPROVE,
        contact_id=vikram_c.contact_id,
    )
    assert fw_first.dq1_edit_distance >= 0.25
    assert fw_first.contrastive_positive_added == crisp_16w
    assert fw_first.contrastive_negative_added is not None
    assert fw_first.updated_style_cohort == RelationshipTier.VENDOR

    # Feed 6 more crisp samples for Vikram so contact posterior converges tightly on 16w register
    for _ in range(6):
        await h.container.learning_flywheel.record_feedback(
            tenant_id=tid,
            user_id=uid,
            sender_handle="vikram@maharashtrametals.co.in",
            recipient_tier=RelationshipTier.VENDOR,
            channel=ChannelKind.EMAIL,
            ai_staged_body=crisp_16w,
            owner_final_sent_body=crisp_16w,
            chosen_action=RecipientAction.DECIDE_APPROVE,
            contact_id=vikram_c.contact_id,
        )

    # Verify all 3 persisted engine stores inside vault.db!
    async with h.container.vault_pool.acquire_user_session(tid, uid, write=False) as r_h:
        c_repo = ContactAndIdentityRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)
        p_repo = VaultProfileAndConsentRepo(r_h.session, h.container.cipher, r_h.keys, clock=h.clock)

        # (1) Deterministic Stage-1 store (`mo2_contacts`)
        pinned_vip = c_repo.get_by_handle("alerts@indiasteel-index.org")
        assert pinned_vip is not None and pinned_vip.relationship_tier == RelationshipTier.VIP

        # (2) System-1 Contrastive store (`mo2_contrastive_profiles`)
        contrastive = p_repo.get_contrastive_profile(DEFAULT_CONTRASTIVE_PROFILE_ID)
        assert contrastive is not None
        assert crisp_16w in contrastive.positive_exemplars
        assert len(contrastive.negative_exemplars) >= 1
        assert int(contrastive.action_priors.get(RecipientAction.DECIDE_APPROVE.value, 0)) >= 1

        # (3) System-2 Bayesian Contact/Cohort Style (`mo2_contacts.email_style`)
        vikram_refreshed = c_repo.get_by_handle("vikram@maharashtrametals.co.in")
        assert vikram_refreshed is not None and vikram_refreshed.email_style is not None
        assert int(vikram_refreshed.email_style["sample_count"]) >= 7

    profiler = h.container.learning_flywheel.get_style_profiler_for_user(tid, uid)
    next_vikram = await compose_voice_gist_draft(
        thread_id="thr_j74_vikram_next",
        parent_subject="Gate 2 Unloading Slot",
        to_handles=("vikram@maharashtrametals.co.in",),
        recipient_tiers=(RelationshipTier.VENDOR,),
        recipient_contact_id=vikram_c.contact_id,
        recipient_display_name="Vikram Deshmukh",
        owner_display_name="MG",
        raw_voice_gist="Confirmed truck unloading tomorrow 10:00 AM at Gate 2",
        style_profiler=profiler,
        now_utc=t_now,
    )
    assert compute_dq1_edit_distance(next_vikram.staged_draft.body_text, crisp_16w) <= 0.15
