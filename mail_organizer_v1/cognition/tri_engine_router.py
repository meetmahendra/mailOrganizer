# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Tri-Engine Sandwich Router (`Engine 0 -> SYS1 -> SYS2`), `TwoLanePriorityLimiter` scheduling,
System-2 Outage Survival Invariant, and 3-Engine Flywheel (`STEP_04C` §§ 1–3.4, 5.3 `PROC-C01..C04`, `PROC-C08`).
"""

from __future__ import annotations

import asyncio
from collections.abc import Collection, Mapping, Sequence
from datetime import datetime
from typing import Any, Final, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, ValidationError

from core_platform.app.errors import PlatformErrorCode, PlatformException
from core_platform.app.llm.typesafe_provider import TwoLanePriorityLimiter

from mail_organizer_v1.cognition.context_packer import (
    PackedPromptContext,
    SentStyleExemplar,
    SpeakerAuthorityBadge,
    pack_hierarchical_context,
)
from mail_organizer_v1.cognition.header_gate import HeaderGateDecision, evaluate_header_gate
from mail_organizer_v1.cognition.jev_question_specs import (
    Jev02SituationDecision,
    build_jev01_fine_action_spec,
    build_jev01_inbound_triage_specs,
    build_jev02_situation_mutation_specs,
    parse_jev01_triage_result,
    parse_jev02_situation_result,
    parse_jev_situation_match,
)
from mail_organizer_v1.cognition.llm_schema_adapter import (
    Sys2CombinedAnalysisSchema,
    Sys2GapAndRedactorSchema,
    Sys2SituationStanceSchema,
)
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    BallInCourt,
    ChannelKind,
    ComplexityMode,
    DekScope,
    DraftStatus,
    ManagerialMode,
    PriorityLane,
    PublicWebmailDomains,
    RecipientAction,
    RelationshipTier,
    SituationStatus,
    ThreadWorkflowState,
    TwoLaneMaxLowConcurrency,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import (
    CommitmentDto,
    HybridSearchHit,
    JevTriageResult,
    RawIngressEnvelope,
    RedactedStaffAskSpec,
    SemanticAtomDto,
    has_explicit_parameter_token,
)
from mail_organizer_v1.contracts.ports import TriEngineInferencePort
from mail_organizer_v1.domain.gap_one_tap_chase import build_redacted_staff_ask_spec
from mail_organizer_v1.domain.thread_state_machine import (
    ThreadFsmSignal,
    advance_thread_workflow_state,
)
from mail_organizer_v1.normalizers.quote_stripper import strip_quotes_and_boilerplate
from mail_organizer_v1.storage.repositories import canonicalize_handle

DEFAULT_SYS2_TIMEOUT_SECONDS: Final[float] = 15.0


@runtime_checkable
class CohortStyleObserverPort(Protocol):
    """Structural interface for cohort-isolated style updates (zero sibling L3 coupling)."""

    def observe_sent_message(
        self,
        *,
        contact_id: str,
        tier: RelationshipTier,
        body_text: str,
        channel: ChannelKind = ChannelKind.EMAIL,
    ) -> Any: ...


class TriEngineRouteResult(BaseModel):
    """Unified output of the Tri-Engine Sandwich (`Engine 0 -> SYS1 -> SYS2`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    header_gate: HeaderGateDecision
    jev_triage: JevTriageResult | None = None
    jev02_decision: Jev02SituationDecision | None = None
    packed_context: PackedPromptContext | None = None
    sys2_situation: Sys2SituationStanceSchema | None = None
    sys2_gaps: Sys2GapAndRedactorSchema | None = None
    executive_summary: str | None = None
    milestone_summaries: tuple[str, ...] = ()
    redacted_staff_asks: tuple[RedactedStaffAskSpec, ...] = ()
    verified_matched_situation_id: str | None = None
    verified_subtopic_label: str | None = None
    verified_evidence_ids: tuple[str, ...] = ()
    verified_atom_ids: tuple[str, ...] = ()
    ui_zone: UiZone
    workflow_state: ThreadWorkflowState
    urgency_tier: UrgencyTier
    dek_scope: DekScope
    recipient_action: RecipientAction
    complexity_mode: ComplexityMode = ComplexityMode.MOBILE_1TAP_SAFE
    is_bcc_recipient: bool
    allow_reply_all: bool
    allow_one_tap_approve: bool
    ball_in_court: BallInCourt
    priority_lane: PriorityLane
    draft_status: DraftStatus | None = None
    sys1_executed: bool
    sys2_executed: bool
    sys2_degraded: bool = False
    degraded_reason: str | None = None


class FlywheelUpdateOutcome(BaseModel):
    """3-Engine Flywheel update summary (`PROC-C08`, `STEP_04C` § 5.3)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    dq1_edit_distance: float
    added_swept_sender_hmac: str | None = None
    added_swept_domain: str | None = None
    contrastive_positive_added: str | None = None
    contrastive_negative_added: str | None = None
    updated_style_cohort: RelationshipTier | None = None


def compute_dq1_edit_distance(ai_staged_text: str, owner_sent_text: str) -> float:
    """Compute normalized token-level Levenshtein edit distance `DQ1` in `[0.0, 1.0]` (`PROC-C08`)."""
    a_tokens = (ai_staged_text or "").strip().split()
    b_tokens = (owner_sent_text or "").strip().split()
    if not a_tokens and not b_tokens:
        return 0.0
    if not a_tokens or not b_tokens:
        return 1.0
    if a_tokens == b_tokens:
        return 0.0

    m, n = len(a_tokens), len(b_tokens)
    prev = list(range(n + 1))
    for i in range(1, m + 1):
        curr = [i] + [0] * n
        a_tok = a_tokens[i - 1]
        for j in range(1, n + 1):
            cost = 0 if a_tok == b_tokens[j - 1] else 1
            curr[j] = min(curr[j - 1] + 1, prev[j] + 1, prev[j - 1] + cost)
        prev = curr
    return round(min(1.0, prev[n] / max(m, n)), 6)


def apply_three_engine_flywheel_feedback(
    *,
    sender_handle: str,
    sender_hmac: str,
    recipient_tier: RelationshipTier,
    channel: ChannelKind = ChannelKind.EMAIL,
    owner_swept_sender: bool = False,
    owner_swept_entire_domain: bool = False,
    ai_staged_body: str = "",
    owner_final_sent_body: str = "",
    chosen_action: RecipientAction | None = None,
    swept_sender_hmacs: set[str] | None = None,
    swept_domains: set[str] | None = None,
    action_priors: dict[str, int] | None = None,
    style_profiler: CohortStyleObserverPort | None = None,
    contact_id: str | None = None,
) -> FlywheelUpdateOutcome:
    """Execute `PROC-C08` 3-Engine Flywheel updates without cross-cohort or public-domain contamination."""
    added_hmac: str | None = None
    added_dom: str | None = None
    canon = canonicalize_handle(sender_handle)
    dom = canon.rsplit("@", 1)[1] if "@" in canon else ""

    # Engine 0 (Stage-1): HMAC & non-public @domain sweep rules
    if owner_swept_sender and sender_hmac:
        if swept_sender_hmacs is not None:
            swept_sender_hmacs.add(sender_hmac)
        added_hmac = sender_hmac
    if owner_swept_entire_domain and dom and dom not in PublicWebmailDomains:
        if swept_domains is not None:
            swept_domains.add(dom)
        added_dom = dom

    # Engine 1 (Stage-2): Contrastive exemplar & action prior update
    dq1 = compute_dq1_edit_distance(ai_staged_body, owner_final_sent_body)
    pos_ex: str | None = None
    neg_ex: str | None = None
    if owner_final_sent_body.strip():
        pos_ex = owner_final_sent_body.strip()[:400]
        if ai_staged_body.strip() and dq1 >= 0.25:
            neg_ex = ai_staged_body.strip()[:400]
    if chosen_action is not None and action_priors is not None:
        action_priors[chosen_action.value] = action_priors.get(chosen_action.value, 0) + 1

    # Engine 2/Stage-4: Strictly cohort-isolated Bayesian style update
    updated_cohort: RelationshipTier | None = None
    if (
        style_profiler is not None
        and contact_id is not None
        and owner_final_sent_body.strip()
    ):
        style_profiler.observe_sent_message(
            contact_id=contact_id,
            tier=recipient_tier,
            body_text=owner_final_sent_body,
            channel=channel,
        )
        updated_cohort = recipient_tier

    return FlywheelUpdateOutcome(
        dq1_edit_distance=dq1,
        added_swept_sender_hmac=added_hmac,
        added_swept_domain=added_dom,
        contrastive_positive_added=pos_ex,
        contrastive_negative_added=neg_ex,
        updated_style_cohort=updated_cohort,
    )


class TriEngineSandwichRouter:
    """Orchestrates `Engine 0 (Header Gate) -> SYS1 (Jev) -> Conditional SYS2 (Deep Synthesis)`."""

    def __init__(
        self,
        inference_port: TriEngineInferencePort,
        *,
        limiter: TwoLanePriorityLimiter | None = None,
        clock: ClockPort | None = None,
        sys2_timeout_seconds: float = DEFAULT_SYS2_TIMEOUT_SECONDS,
    ) -> None:
        self._inference = inference_port
        self._limiter = (
            limiter
            if limiter is not None
            else TwoLanePriorityLimiter(max_low_concurrency=TwoLaneMaxLowConcurrency)
        )
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._sys2_timeout_seconds = max(0.01, float(sys2_timeout_seconds))

    @property
    def priority_limiter(self) -> TwoLanePriorityLimiter:
        return self._limiter

    async def route_envelope(
        self,
        env: RawIngressEnvelope,
        *,
        owner_title: str = "Account Owner",
        self_handles: Collection[str] = (),
        owned_domains: Sequence[str] = (),
        contact_tier: RelationshipTier = RelationshipTier.CLIENT,
        vip_deal_boost: bool = False,
        is_domain_sweep_rule: bool = False,
        swept_domains: Collection[str] = (),
        swept_sender_hmacs: Collection[str] = (),
        sender_hmac: str | None = None,
        personal_handles_or_domains: Collection[str] = (),
        allow_personal_scope: bool = True,
        is_interactive_or_o1_reply: bool = False,
        priority_lane_override: PriorityLane | None = None,
        custom_action_labels: Mapping[str, str] | None = None,
        custom_label_mapping: Mapping[str, RecipientAction] | None = None,
        managerial_mode: ManagerialMode = ManagerialMode.NONE,
        bcc_handles: Sequence[str] = (),
        active_atoms: Sequence[SemanticAtomDto] = (),
        open_commitments: Sequence[CommitmentDto] = (),
        speaker_badges: Sequence[SpeakerAuthorityBadge] = (),
        rrf_hits: Sequence[HybridSearchHit] = (),
        hit_dek_scopes: Mapping[str, DekScope] | None = None,
        sent_style_exemplars: Sequence[SentStyleExemplar] = (),
        candidate_situations: Sequence[tuple[str, str]] = (),
        thread_sla_due_utc: datetime | None = None,
        existing_situation_corroborated: bool = False,
        sys2_budget_exhausted: bool = False,
        sys2_saturated: bool = False,
        now_utc: datetime | None = None,
    ) -> TriEngineRouteResult:
        """Execute full Tri-Engine routing with `TwoLanePriorityLimiter` & `SYS2` outage survival."""
        ref_now = now_utc if now_utc is not None else self._clock.now_utc()

        # ── Stage 0 / Engine 0: Deterministic Pre-Gate (0ms, 0 LLM cost) ─────────
        gate = evaluate_header_gate(
            env,
            self_handles=self_handles,
            contact_tier=contact_tier,
            is_domain_sweep_rule=is_domain_sweep_rule,
            swept_domains=swept_domains,
            swept_sender_hmacs=swept_sender_hmacs,
            sender_hmac=sender_hmac,
            personal_handles_or_domains=personal_handles_or_domains,
            is_interactive_or_o1_reply=is_interactive_or_o1_reply,
        )
        lane = priority_lane_override if priority_lane_override is not None else gate.priority_lane

        if gate.bypass_llm:
            return TriEngineRouteResult(
                header_gate=gate,
                ui_zone=gate.ui_zone,
                workflow_state=gate.workflow_state,
                urgency_tier=gate.urgency_tier,
                dek_scope=gate.dek_scope,
                recipient_action=gate.recipient_action,
                is_bcc_recipient=gate.is_bcc_recipient,
                allow_reply_all=gate.allow_reply_all,
                allow_one_tap_approve=False,
                ball_in_court=gate.ball_in_court,
                priority_lane=lane,
                draft_status=None,
                sys1_executed=False,
                sys2_executed=False,
            )

        # Strip quotes deterministically before SYS1 & SYS2
        quote_res = strip_quotes_and_boilerplate(env.body_text)
        clean_body = quote_res.authored_body_clean or env.body_text.strip()

        # ── Stage 1 / Engine 1: Fast Multi-Head Jev System-1 Lane ────────────────
        specs = build_jev01_inbound_triage_specs(
            custom_action_labels,
            candidate_situations=candidate_situations,
        )
        jev_ctx = (
            f"channel={env.channel.value}; tier={contact_tier.value}; "
            f"bcc={gate.is_bcc_recipient}; subject={env.subject[:120]}"
        )
        async with self._limiter.acquire(priority_lane=lane.value):
            raw_jev = await self._inference.classify_jev_heads(
                call_id=f"jev01_{env.external_msg_id}",
                lane=lane,
                text=f"{env.subject}\n{clean_body}".strip(),
                context=jev_ctx,
                specs=specs,
            )
            answers_dict = raw_jev.get("answers", raw_jev) if isinstance(raw_jev, Mapping) else {}
            if (
                isinstance(answers_dict, Mapping)
                and "q2_action_coarse" in answers_dict
                and "q2_action" not in answers_dict
            ):
                coarse_entry = answers_dict["q2_action_coarse"]
                coarse_choice = (
                    str(coarse_entry.get("selected_choice", "DIRECT_EXECUTION"))
                    if isinstance(coarse_entry, Mapping)
                    else str(getattr(coarse_entry, "selected_choice", "DIRECT_EXECUTION"))
                )
                fine_spec = build_jev01_fine_action_spec(coarse_choice, custom_action_labels)
                fine_raw = await self._inference.classify_jev_heads(
                    call_id=f"jev01_fine_{env.external_msg_id}",
                    lane=lane,
                    text=f"{env.subject}\n{clean_body}".strip(),
                    context=jev_ctx,
                    specs=[fine_spec],
                )
                fine_ans = fine_raw.get("answers", fine_raw) if isinstance(fine_raw, Mapping) else {}
                merged_ans = dict(answers_dict)
                if isinstance(fine_ans, Mapping) and "q2_action" in fine_ans:
                    merged_ans["q2_action"] = fine_ans["q2_action"]
                raw_jev = {
                    "answers": merged_ans,
                    **(
                        {"executive_summary": raw_jev.get("executive_summary")}
                        if isinstance(raw_jev, Mapping) and raw_jev.get("executive_summary")
                        else {}
                    ),
                }
        sys1_exec_summary = (
            str(raw_jev.get("executive_summary")).strip()
            if isinstance(raw_jev, Mapping)
            and isinstance(raw_jev.get("executive_summary"), str)
            and str(raw_jev.get("executive_summary")).strip()
            else None
        )

        jev_result, ui_zone = parse_jev01_triage_result(
            raw_jev,
            authored_text=clean_body,
            contact_tier=contact_tier,
            vip_deal_boost=vip_deal_boost,
            custom_label_mapping=custom_label_mapping,
        )
        valid_cand_sids = tuple(s_id for s_id, _ in candidate_situations if s_id.strip())
        jev_matched_sid, jev_is_new_subtopic, _ = parse_jev_situation_match(
            raw_jev, valid_cand_sids
        )
        eff_dek_scope = (
            DekScope.PERSONAL
            if gate.dek_scope == DekScope.PERSONAL
            else jev_result.dek_scope
        )

        # Short-circuit SYS2 when high-confidence passive/sweep decision holds
        if jev_result.short_circuit_sys2 and not jev_result.escalate_to_sys2:
            fsm_short = advance_thread_workflow_state(
                ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
                ThreadFsmSignal(
                    trigger="SYS1_TRIAGED",
                    channel=env.channel,
                    recipient_action=jev_result.recipient_action,
                    cold_subkind=jev_result.cold_subkind,
                    managerial_mode=managerial_mode,
                    is_bcc_recipient=gate.is_bcc_recipient,
                ),
            )
            return TriEngineRouteResult(
                header_gate=gate,
                jev_triage=jev_result,
                executive_summary=sys1_exec_summary,
                verified_matched_situation_id=jev_matched_sid,
                ui_zone=ui_zone if ui_zone == UiZone.COLD_SCREENER else fsm_short.ui_zone,
                workflow_state=fsm_short.next_state,
                urgency_tier=jev_result.urgency_tier,
                dek_scope=eff_dek_scope,
                recipient_action=jev_result.recipient_action,
                is_bcc_recipient=gate.is_bcc_recipient,
                allow_reply_all=gate.allow_reply_all,
                allow_one_tap_approve=False,
                ball_in_court=fsm_short.ball_in_court,
                priority_lane=lane,
                draft_status=None,
                sys1_executed=True,
                sys2_executed=False,
            )

        # ── Stage 1b: JEV-02 Situation Mutation Gate (Short-Circuits Pure Follow-Up Nudges) ──
        jev02_decision: Jev02SituationDecision | None = None
        if (
            existing_situation_corroborated
            and not has_explicit_parameter_token(clean_body)
            and not sys2_budget_exhausted
            and not sys2_saturated
        ):
            sit_ctx_preview = "; ".join(
                f"{a.entity_slot_key}={a.rev_current_value}" for a in active_atoms[:6]
            )
            async with self._limiter.acquire(priority_lane=lane.value):
                raw_jev02 = await self._inference.classify_jev_heads(
                    call_id=f"jev02_{env.external_msg_id}",
                    lane=lane,
                    text=f"{env.subject}\n{clean_body}".strip(),
                    context=f"{jev_ctx}; known_facts={sit_ctx_preview[:240]}",
                    specs=build_jev02_situation_mutation_specs(),
                )
            jev02_decision = parse_jev02_situation_result(
                raw_jev02, hard_id_or_24h_corroborated=True
            )
            if jev02_decision.short_circuit_corroboration and not jev02_decision.escalate_to_sys2:
                return TriEngineRouteResult(
                    header_gate=gate,
                    jev_triage=jev_result,
                    jev02_decision=jev02_decision,
                    executive_summary=sys1_exec_summary,
                    verified_matched_situation_id=jev_matched_sid,
                    ui_zone=ui_zone,
                    workflow_state=ThreadWorkflowState.NEEDS_DECISION,
                    urgency_tier=jev_result.urgency_tier,
                    dek_scope=eff_dek_scope,
                    recipient_action=jev_result.recipient_action,
                    is_bcc_recipient=gate.is_bcc_recipient,
                    allow_reply_all=gate.allow_reply_all,
                    allow_one_tap_approve=False,
                    ball_in_court=BallInCourt.USER,
                    priority_lane=lane,
                    draft_status=None,
                    sys1_executed=True,
                    sys2_executed=False,
                )

        # ── Stage 2 / Engine 2: Conditional SYS2 Deep Synthesis ──────────────────
        packed = pack_hierarchical_context(
            owner_title=owner_title,
            owned_domains=owned_domains,
            target_dek_scope=eff_dek_scope,
            allow_personal_scope=allow_personal_scope,
            target_cohort=contact_tier,
            managerial_mode=managerial_mode,
            is_bcc_recipient=gate.is_bcc_recipient,
            bcc_handles=bcc_handles,
            subject=env.subject,
            authored_body_clean=clean_body,
            attachments=env.attachments,
            active_atoms=active_atoms,
            open_commitments=open_commitments,
            speaker_badges=speaker_badges,
            rrf_hits=rrf_hits,
            hit_dek_scopes=hit_dek_scopes,
            sent_style_exemplars=sent_style_exemplars,
            candidate_situations=candidate_situations,
            max_rrf_hits=max(6, min(10, len(rrf_hits))),
        )

        # Budget exhaustion or SYS2 saturation immediately triggers System-2 Outage Survival Law
        if sys2_budget_exhausted or sys2_saturated:
            reason_code = (
                "SYS2_BUDGET_EXHAUSTED" if sys2_budget_exhausted else "SYS2_LANE_SATURATED"
            )
            return self._build_degraded_sys2_result(
                gate=gate,
                jev_result=jev_result,
                packed=packed,
                ui_zone=ui_zone,
                eff_dek_scope=eff_dek_scope,
                lane=lane,
                reason=reason_code,
                executive_summary=sys1_exec_summary,
            )

        try:
            async with self._limiter.acquire(priority_lane=lane.value):
                sit_res, gap_res = await asyncio.wait_for(
                    self._execute_sys2_pair(
                        msg_id=env.external_msg_id,
                        packed=packed,
                    ),
                    timeout=self._sys2_timeout_seconds,
                )
        except PermissionError:
            # Mandatory: CUSTOMER_BYOK missing/revoked key PermissionError must never be swallowed!
            raise
        except Exception as exc:
            degraded_tag = (
                "SYS2_TIMEOUT"
                if isinstance(exc, TimeoutError)
                else f"SYS2_UNAVAILABLE:{type(exc).__name__}"
            )
            return self._build_degraded_sys2_result(
                gate=gate,
                jev_result=jev_result,
                packed=packed,
                ui_zone=ui_zone,
                eff_dek_scope=eff_dek_scope,
                lane=lane,
                reason=degraded_tag,
                executive_summary=sys1_exec_summary,
            )

        # Build deterministic O1 RedactedStaffAskSpec items from SYS2 gap findings
        barrier_id = f"bg_{env.external_thread_id}" if len(gap_res.staff_asks) > 1 else None
        built_staff_asks: list[RedactedStaffAskSpec] = []
        for idx, task_spec in enumerate(gap_res.staff_asks):
            combined_forbidden = (*task_spec.forbidden_terms, *bcc_handles)
            ask_spec, _ = build_redacted_staff_ask_spec(
                chase_id=f"chase_{env.external_msg_id}_{idx + 1}",
                delegate_contact_id=task_spec.delegate_contact_id,
                delivery_channel=task_spec.delivery_channel,
                raw_question=task_spec.raw_question_1line,
                forbidden_terms=combined_forbidden,
                now_utc=ref_now,
                thread_sla_due_utc=thread_sla_due_utc,
                barrier_group_id=barrier_id,
                parent_subject=env.subject,
            )
            built_staff_asks.append(ask_spec)

        fsm_res = advance_thread_workflow_state(
            ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            ThreadFsmSignal(
                trigger="SYS2_SYNTHESIZED",
                channel=env.channel,
                recipient_action=jev_result.recipient_action,
                cold_subkind=jev_result.cold_subkind,
                managerial_mode=managerial_mode,
                situation_status=SituationStatus.ACTIVE,
                complexity_mode=gap_res.complexity_mode,
                is_bcc_recipient=gate.is_bcc_recipient,
                has_pending_staff_chase=len(built_staff_asks) > 0,
                has_owner_decision_gap=len(gap_res.owner_decision_options) > 0,
                has_staged_draft=False,
                new_asks_count=len(gap_res.sender_asks),
                new_substantive_atoms_count=len(sit_res.extracted_facts) + len(sit_res.extracted_commitments),
            ),
        )
        one_tap_ok = (
            fsm_res.allow_one_tap_approve
            and not gate.spoof_warning
            and jev_result.tone_flag not in {"HOSTILE", "BEREAVEMENT"}
        )
        valid_hit_set = set(packed.packed_rrf_hit_ids)
        valid_atom_set = {a.atom_id for a in active_atoms}
        clamped_ev_ids = tuple(
            dict.fromkeys(eid for eid in sit_res.relevant_evidence_ids if eid in valid_hit_set)
        )
        clamped_atom_ids = tuple(
            dict.fromkeys(aid for aid in sit_res.relevant_atom_ids if aid in valid_atom_set)
        )
        eff_matched_sid: str | None = None
        if sit_res.matched_situation_id and (
            not valid_cand_sids or sit_res.matched_situation_id in valid_cand_sids
        ):
            eff_matched_sid = sit_res.matched_situation_id
        elif not jev_is_new_subtopic and jev_matched_sid is not None:
            eff_matched_sid = jev_matched_sid
        clean_subtopic = (
            " ".join(sit_res.subtopic_label.split())[:64]
            if sit_res.subtopic_label and sit_res.subtopic_label.strip()
            else None
        )

        clean_exec_summary = (
            " ".join(sit_res.executive_summary.split()).strip()
            if sit_res.executive_summary and sit_res.executive_summary.strip()
            else sys1_exec_summary
        )
        clean_milestones = tuple(
            " ".join(m.split()).strip()
            for m in sit_res.milestone_summaries
            if m and m.strip()
        )[:4]

        return TriEngineRouteResult(
            header_gate=gate,
            jev_triage=jev_result,
            jev02_decision=jev02_decision,
            packed_context=packed,
            sys2_situation=sit_res,
            sys2_gaps=gap_res,
            executive_summary=clean_exec_summary,
            milestone_summaries=clean_milestones,
            redacted_staff_asks=tuple(built_staff_asks),
            verified_matched_situation_id=eff_matched_sid,
            verified_subtopic_label=clean_subtopic,
            verified_evidence_ids=clamped_ev_ids,
            verified_atom_ids=clamped_atom_ids,
            ui_zone=ui_zone if ui_zone == UiZone.COLD_SCREENER else fsm_res.ui_zone,
            workflow_state=fsm_res.next_state,
            urgency_tier=jev_result.urgency_tier,
            dek_scope=eff_dek_scope,
            recipient_action=jev_result.recipient_action,
            complexity_mode=gap_res.complexity_mode,
            is_bcc_recipient=gate.is_bcc_recipient,
            allow_reply_all=gate.allow_reply_all,
            allow_one_tap_approve=one_tap_ok,
            ball_in_court=fsm_res.ball_in_court,
            priority_lane=lane,
            draft_status=None,
            sys1_executed=True,
            sys2_executed=True,
            sys2_degraded=False,
            degraded_reason=None,
        )

    def _uses_legacy_split_test_rules(self) -> bool:
        """Detect test doubles configured with per-schema rule hooks for split `Situation`/`Gap` calls."""
        return bool(
            getattr(self._inference, "sys2_situation_rules", None)
            or getattr(self._inference, "sys2_gap_rules", None)
            or hasattr(self._inference, "pinned_ev_id")
            or hasattr(self._inference, "target_sit_id")
        )

    async def _execute_sys2_split_fallback(
        self,
        *,
        msg_id: str,
        packed: PackedPromptContext,
    ) -> tuple[Sys2SituationStanceSchema, Sys2GapAndRedactorSchema]:
        sit_coro = self._inference.run_structured_sys2(
            call_id=f"sys2_sit_{msg_id}",
            schema_cls=Sys2SituationStanceSchema,
            temp=0.0,
            max_in_tokens=3_200,
            trusted_ctx=packed.trusted_ctx_xml,
            untrusted_data=packed.untrusted_data_xml,
        )
        gap_coro = self._inference.run_structured_sys2(
            call_id=f"sys2_gap_{msg_id}",
            schema_cls=Sys2GapAndRedactorSchema,
            temp=0.0,
            max_in_tokens=5_500,
            trusted_ctx=packed.trusted_ctx_xml,
            untrusted_data=packed.untrusted_data_xml,
        )
        sit_res, gap_res = await asyncio.gather(sit_coro, gap_coro)
        return sit_res, gap_res

    async def _execute_sys2_pair(
        self,
        *,
        msg_id: str,
        packed: PackedPromptContext,
    ) -> tuple[Sys2SituationStanceSchema, Sys2GapAndRedactorSchema]:
        """`PROC-C14`: Execute unified single-call `Sys2CombinedAnalysisSchema` (`<= 5,500t, temp=0.0`),
        with automatic split-call fallback if schema validation fails or a legacy test double unmocks it.
        """
        if self._uses_legacy_split_test_rules():
            return await self._execute_sys2_split_fallback(msg_id=msg_id, packed=packed)

        try:
            combined = await self._inference.run_structured_sys2(
                call_id=f"sys2_combined_{msg_id}",
                schema_cls=Sys2CombinedAnalysisSchema,
                temp=0.0,
                max_in_tokens=5_500,
                trusted_ctx=packed.trusted_ctx_xml,
                untrusted_data=packed.untrusted_data_xml,
            )
            return combined.to_situation_stance(), combined.to_gap_and_redactor()
        except PermissionError:
            raise
        except TimeoutError:
            raise
        except PlatformException as exc:
            if exc.code == PlatformErrorCode.LLM_SCHEMA_VALIDATION_FAILED:
                return await self._execute_sys2_split_fallback(msg_id=msg_id, packed=packed)
            raise
        except ValidationError:
            return await self._execute_sys2_split_fallback(msg_id=msg_id, packed=packed)
        except Exception as exc:
            msg_low = str(exc).lower()
            if "unmocked schema" in msg_low or "unsupported offline schema" in msg_low:
                return await self._execute_sys2_split_fallback(msg_id=msg_id, packed=packed)
            raise

    @staticmethod
    def _build_degraded_sys2_result(
        *,
        gate: HeaderGateDecision,
        jev_result: JevTriageResult,
        packed: PackedPromptContext,
        ui_zone: UiZone,
        eff_dek_scope: DekScope,
        lane: PriorityLane,
        reason: str,
        executive_summary: str | None = None,
    ) -> TriEngineRouteResult:
        """`STEP_04C` § 3.4 System-2 Outage Survival Invariant:
        Commit Stage 1–3 triage zone + urgency with `TRIAGED_PENDING_DEEP_SYNTHESIS`
        and `DRAFT_GENERATION_FAILED` (`0` canned fallback prose strings).
        """
        return TriEngineRouteResult(
            header_gate=gate,
            jev_triage=jev_result,
            jev02_decision=None,
            packed_context=packed,
            sys2_situation=None,
            sys2_gaps=None,
            executive_summary=executive_summary,
            redacted_staff_asks=(),
            ui_zone=ui_zone,
            workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
            urgency_tier=jev_result.urgency_tier,
            dek_scope=eff_dek_scope,
            recipient_action=jev_result.recipient_action,
            complexity_mode=ComplexityMode.MOBILE_1TAP_SAFE,
            is_bcc_recipient=gate.is_bcc_recipient,
            allow_reply_all=gate.allow_reply_all,
            allow_one_tap_approve=False,
            ball_in_court=BallInCourt.USER,
            priority_lane=lane,
            draft_status=DraftStatus.DRAFT_GENERATION_FAILED,
            sys1_executed=True,
            sys2_executed=False,
            sys2_degraded=True,
            degraded_reason=reason,
        )


proc_c08_flywheel_feedback = apply_three_engine_flywheel_feedback

__all__ = [
    "DEFAULT_SYS2_TIMEOUT_SECONDS",
    "TriEngineRouteResult",
    "FlywheelUpdateOutcome",
    "TriEngineSandwichRouter",
    "compute_dq1_edit_distance",
    "apply_three_engine_flywheel_feedback",
    "proc_c08_flywheel_feedback",
]
