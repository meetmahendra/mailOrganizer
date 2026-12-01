# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Stage-1 deterministic `0ms` header, RFC-3834/bulk, spoof & `Bcc:` pre-LLM gate (`STEP_04C` § 1 `PROC-C01`)."""

from __future__ import annotations

from collections.abc import Collection
from pydantic import BaseModel, ConfigDict

from mail_organizer_v1.contracts.enums import (
    BallInCourt,
    ChannelKind,
    DekScope,
    EventDirection,
    PriorityLane,
    PublicWebmailDomains,
    RecipientAction,
    RelationshipTier,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import RawIngressEnvelope
from mail_organizer_v1.storage.repositories import canonicalize_handle

_BULK_PRECEDENCE: frozenset[str] = frozenset({"bulk", "list", "junk"})
_TRUSTED_SPF_DKIM: frozenset[str] = frozenset({"PASS", "TRUSTED_INTERNAL"})


def domain_of(handle: str) -> str:
    """Extract normalized lowercase domain from an email handle (or empty string)."""
    canon = canonicalize_handle(handle)
    return canon.rsplit("@", 1)[1] if "@" in canon else ""


class HeaderGateDecision(BaseModel):
    """Deterministic `0ms` Stage-1 pre-gate routing & confidentiality decision (`PROC-C01`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    is_bcc_recipient: bool
    allow_reply_all: bool
    bcc_warning: str | None
    spoof_warning: bool
    bypass_llm: bool
    ui_zone: UiZone
    workflow_state: ThreadWorkflowState
    recipient_action: RecipientAction
    urgency_tier: UrgencyTier
    dek_scope: DekScope
    priority_lane: PriorityLane
    ball_in_court: BallInCourt
    gate_reason: str


def evaluate_header_gate(
    env: RawIngressEnvelope,
    *,
    self_handles: Collection[str] = (),
    contact_tier: RelationshipTier = RelationshipTier.UNSCREENED,
    is_domain_sweep_rule: bool = False,
    swept_domains: Collection[str] = (),
    swept_sender_hmacs: Collection[str] = (),
    sender_hmac: str | None = None,
    personal_handles_or_domains: Collection[str] = (),
    is_interactive_or_o1_reply: bool = False,
) -> HeaderGateDecision:
    """Execute `PROC-C01` deterministic pre-gate in `0ms` with `0` model calls."""
    self_set = {canonicalize_handle(h) for h in self_handles if h.strip()}
    visible_rcpts = {canonicalize_handle(h) for h in (*env.to_handles, *env.cc_handles) if h.strip()}
    hdrs = {k.strip().lower(): v.strip() for k, v in env.headers_map.items()}

    is_bcc = env.bcc_detected or bool(hdrs.get("bcc") or hdrs.get("x-bcc")) or (
        bool(self_set)
        and len(self_set & visible_rcpts) == 0
        and env.direction == EventDirection.INBOUND
        and env.channel == ChannelKind.EMAIL
    )
    sender_canon = canonicalize_handle(env.sender_handle)
    sender_dom = domain_of(sender_canon)
    auth_res = hdrs.get("authentication-results", "").lower()
    auth_fail = any(tok in auth_res for tok in ("dmarc=fail", "dkim=fail", "spf=fail"))
    spoof = (
        env.spf_dkim_status.strip().upper() not in _TRUSTED_SPF_DKIM
        or auth_fail
        or (
            env.reply_to_handle is not None
            and bool(env.reply_to_handle.strip())
            and domain_of(env.reply_to_handle) != sender_dom
        )
    )

    personal_norm = {x.strip().lower() for x in personal_handles_or_domains if x.strip()}
    dek_scope = (
        DekScope.PERSONAL
        if (sender_canon in personal_norm or (sender_dom and sender_dom in personal_norm))
        else DekScope.WORK
    )
    is_vip = contact_tier in {RelationshipTier.VIP, RelationshipTier.OFFICIAL}
    lane = (
        PriorityLane.HIGH
        if (is_interactive_or_o1_reply or env.channel == ChannelKind.WHATSAPP or is_vip)
        else PriorityLane.LOW
    )

    auto_sub = hdrs.get("auto-submitted", "no").lower()
    precedence = hdrs.get("precedence", "").lower()
    has_list_unsub = "list-unsubscribe" in hdrs or "list-id" in hdrs
    is_bounce = (
        hdrs.get("return-path", "") == "<>"
        or "x-failed-recipients" in hdrs
        or sender_canon.startswith(("mailer-daemon@", "postmaster@"))
    )
    is_rfc_auto_responder = (
        (auto_sub != "no" and bool(auto_sub) and not has_list_unsub)
        or "x-autoreply" in hdrs
        or "x-autorespond" in hdrs
        or precedence == "auto_reply"
        or is_bounce
    )
    swept_dom_set = {d.strip().lower() for d in swept_domains if d.strip()}
    domain_swept = bool(sender_dom) and sender_dom not in PublicWebmailDomains and (
        is_domain_sweep_rule or sender_dom in swept_dom_set
    )
    is_bulk_sweep = (
        contact_tier == RelationshipTier.BULK_SWEEP
        or domain_swept
        or (sender_hmac is not None and sender_hmac in swept_sender_hmacs)
        or (
            contact_tier == RelationshipTier.UNSCREENED
            and (has_list_unsub or precedence in _BULK_PRECEDENCE)
        )
    )

    bcc_msg = "BCC confidentiality lock active: Reply-All disabled." if is_bcc else None
    if not is_vip and is_bulk_sweep:
        return HeaderGateDecision(
            is_bcc_recipient=is_bcc,
            allow_reply_all=not is_bcc,
            bcc_warning=bcc_msg,
            spoof_warning=spoof,
            bypass_llm=True,
            ui_zone=UiZone.AUTO_SWEPT,
            workflow_state=ThreadWorkflowState.SWEPT,
            recipient_action=RecipientAction.ARCHIVE_IGNORE,
            urgency_tier=UrgencyTier.LOW,
            dek_scope=dek_scope,
            priority_lane=lane,
            ball_in_court=BallInCourt.NONE,
            gate_reason="STAGE1_BULK_OR_DOMAIN_SWEEP",
        )
    if not is_vip and is_rfc_auto_responder:
        return HeaderGateDecision(
            is_bcc_recipient=is_bcc,
            allow_reply_all=not is_bcc,
            bcc_warning=bcc_msg,
            spoof_warning=spoof,
            bypass_llm=True,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.LOW,
            dek_scope=dek_scope,
            priority_lane=lane,
            ball_in_court=BallInCourt.NONE,
            gate_reason="STAGE1_RFC_AUTO_RESPONDER",
        )
    return HeaderGateDecision(
        is_bcc_recipient=is_bcc,
        allow_reply_all=not is_bcc,
        bcc_warning=bcc_msg,
        spoof_warning=spoof,
        bypass_llm=False,
        ui_zone=UiZone.ACTION_QUEUE,
        workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
        recipient_action=RecipientAction.DECIDE_APPROVE,
        urgency_tier=UrgencyTier.HIGH if is_vip else UrgencyTier.NORMAL,
        dek_scope=dek_scope,
        priority_lane=lane,
        ball_in_court=BallInCourt.USER,
        gate_reason="STAGE1_VIP_ESCALATED" if is_vip else "STAGE1_PASS_TO_JEV",
    )


proc_c01_header_gate = evaluate_header_gate
__all__ = ["HeaderGateDecision", "domain_of", "evaluate_header_gate", "proc_c01_header_gate"]
