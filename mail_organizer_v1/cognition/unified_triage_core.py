# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Unified Two-Entry Triage Core (`v2.0.4` `PROC-C09`) shared by Bootstrap and Polling/Webhook.

Both `cold_start_profiler` (Entry A) and `tri_engine_router` / `async_enrichment_worker` (Entry B)
route emails through `triage_envelope_unified(...)` so header gating, JEV-01 classification,
fingerprint deduplication, risk-flag asymmetry, zone/action/state invariants, and draft
eligibility produce identical decisions on both paths.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, MutableMapping, Sequence
from typing import Any

from mail_organizer_v1.cognition.header_gate import (
    evaluate_header_gate,
    is_automated_system_notice,
)
from mail_organizer_v1.cognition.jev_question_specs import (
    build_jev01_inbound_triage_specs,
    parse_jev01_triage_result,
)
from mail_organizer_v1.contracts import (
    ChannelKind,
    ColdSubkind,
    EventDirection,
    PriorityLane,
    QuestionSpecPort,
    RawIngressEnvelope,
    RecipientAction,
    RelationshipTier,
    ThreadWorkflowState,
    TriEngineInferencePort,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.domain.triage_decision_policy import (
    TriagePolicyDecision,
    compute_triage_fingerprint,
    evaluate_triage_policy,
)
from mail_organizer_v1.normalizers.quote_stripper import strip_quotes_and_boilerplate


def build_triage_overlay_meta(decision: TriagePolicyDecision) -> dict[str, Any]:
    """Serialize unified triage verdict fields into canonical thread `overlay_meta` keys."""
    meta: dict[str, Any] = {
        "needs_owner": decision.needs_owner,
        "risk_flags": list(decision.risk_flags),
        "triage_tier": decision.tier_label,
        "triage_reason": decision.reason,
        "triage_fingerprint": decision.fingerprint,
        "draft_eligible": decision.draft_eligible,
        "sender_is_automated": decision.sender_is_automated,
    }
    if decision.series_key:
        meta["series_key"] = decision.series_key
        meta["series_severity"] = decision.series_severity
    return meta


async def triage_envelope_unified(
    env: RawIngressEnvelope,
    *,
    contact_tier: RelationshipTier = RelationshipTier.UNSCREENED,
    self_handles: Collection[str] = (),
    inference_port: TriEngineInferencePort | None = None,
    lane: PriorityLane = PriorityLane.LOW,
    fingerprint_cache: MutableMapping[str, TriagePolicyDecision] | None = None,
    custom_action_labels: Mapping[str, str] | None = None,
    vip_deal_boost: bool = False,
    is_cold_multi_followup: bool = False,
    swept_domains: Collection[str] = (),
    swept_sender_hmacs: Collection[str] = (),
    sender_hmac: str | None = None,
    is_domain_sweep_rule: bool = False,
    personal_handles_or_domains: Collection[str] = (),
    run_jev_when_bypassed: bool = False,
    call_id_prefix: str = "jev01_",
) -> tuple[TriagePolicyDecision, dict[str, Any] | None]:
    """Run unified Stage-1 header gate + fingerprint dedupe + optional JEV-01 + pure policy."""
    clean_body = strip_quotes_and_boilerplate(env.body_text).authored_body_clean or env.body_text
    self_set = frozenset(h.strip().lower() for h in self_handles if h.strip())
    sender_l = (env.sender_handle or "").strip().lower()
    owner_sent_last = (
        env.direction in {EventDirection.OUTBOUND, EventDirection.SMB_ECHO}
        or (bool(sender_l) and sender_l in self_set)
    )

    fp = compute_triage_fingerprint(env.sender_handle, env.subject, clean_body)
    if fingerprint_cache is not None and fp in fingerprint_cache and not owner_sent_last:
        cached = fingerprint_cache[fp]
        return cached, None

    gate = evaluate_header_gate(
        env,
        self_handles=self_set,
        contact_tier=contact_tier,
        is_domain_sweep_rule=is_domain_sweep_rule,
        swept_domains=swept_domains,
        swept_sender_hmacs=swept_sender_hmacs,
        sender_hmac=sender_hmac,
        personal_handles_or_domains=personal_handles_or_domains,
    )
    is_rfc_auto = gate.gate_reason == "STAGE1_RFC_AUTO_RESPONDER"
    is_bulk = gate.bypass_llm and gate.ui_zone == UiZone.AUTO_SWEPT

    raw_jev: dict[str, Any] | None = None
    jev_action: RecipientAction | None = None
    jev_zone: UiZone | None = None
    jev_conf = 1.0
    jev_margin = 1.0
    jev_short = False
    cold_subkind = ColdSubkind.KNOWN
    urgency = gate.urgency_tier

    should_call_jev = (
        inference_port is not None
        and not owner_sent_last
        and not is_cold_multi_followup
        and (run_jev_when_bypassed or not gate.bypass_llm)
    )
    if should_call_jev and inference_port is not None:
        specs: list[QuestionSpecPort] = list(
            build_jev01_inbound_triage_specs(custom_action_labels=custom_action_labels)
        )
        try:
            res_raw = await inference_port.classify_jev_heads(
                call_id=f"{call_id_prefix}{env.external_msg_id}",
                lane=lane,
                text=f"{env.subject}\n{clean_body}".strip()[:600],
                context=f"channel={env.channel.value}; tier={contact_tier.value}",
                specs=specs,
            )
            if isinstance(res_raw, Mapping):
                raw_jev = dict(res_raw)
                j_res, j_zone = parse_jev01_triage_result(
                    raw_jev,
                    authored_text=clean_body,
                    contact_tier=contact_tier,
                    vip_deal_boost=vip_deal_boost,
                )
                jev_action = j_res.recipient_action
                jev_zone = j_zone
                jev_conf = j_res.min_confidence
                jev_margin = j_res.min_top2_margin
                jev_short = j_res.short_circuit_sys2
                cold_subkind = j_res.cold_subkind
                urgency = j_res.urgency_tier
        except Exception:
            raw_jev = None

    if is_automated_system_notice(env.subject, env.sender_handle, env.headers_map) and jev_action is None:
        is_bulk = True

    decision = evaluate_triage_policy(
        subject=env.subject,
        body_text=clean_body,
        sender_handle=env.sender_handle,
        contact_tier=contact_tier,
        channel=env.channel,
        jev_action=jev_action,
        jev_zone=jev_zone,
        jev_confidence=jev_conf,
        jev_margin=jev_margin,
        jev_short_circuit=jev_short,
        cold_subkind=cold_subkind,
        urgency_tier=urgency,
        is_bulk_or_sweep=is_bulk,
        is_rfc_auto_responder=is_rfc_auto,
        owner_sent_last=owner_sent_last,
        is_cold_multi_followup=is_cold_multi_followup,
        to_handles=env.to_handles,
    )
    if fingerprint_cache is not None and not owner_sent_last:
        fingerprint_cache[fp] = decision
    return decision, raw_jev


__all__ = [
    "build_triage_overlay_meta",
    "triage_envelope_unified",
]
