# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""On-Demand Cross-Channel Dormant Contact & Buried Thread Hydrator (`STEP_04C` § 4.2 `PROC-C05`).

Enforces:
1. Cross-channel identity join `(exact_email | linked_phone_e164 | corporate_domain)` across
   `EMAIL`, `VOICE_CALL`, `MEETING_AUDIO`, `WHATSAPP`, `CALENDAR`, `EXTERNAL_APP` (`PM_TRACKER`), and `CRM`.
2. **True Cross-Channel Dormancy Age**:
   `delta_t_dormant = T_now - max_{e in AllJoinedChannels}(e.occurred_at_utc)`
   so an active WhatsApp, call, meeting, calendar event, or PM ticket suppresses any false
   `"dormant contact"` email banner!
3. Bounded `asyncio.Semaphore(3)` concurrency and `12.0s` hydration timeout.
4. `JEV-03` (`DORMANT_DISPOSITION`) evaluation (`DECLINED_UNSUBSCRIBED` at `conf >= 0.80 -> BULK_SWEEP`)
   and pinning of current `mo2_user_profiles.current_title`.
"""

from __future__ import annotations

import asyncio
from collections.abc import Collection, Sequence
from datetime import datetime, timezone
from typing import Any, Final

from pydantic import BaseModel, ConfigDict

from mail_organizer_v1.cognition.header_gate import domain_of
from mail_organizer_v1.cognition.jev_question_specs import (
    Jev03DormantDecision,
    build_jev03_dormant_disposition_specs,
    parse_jev03_dormant_result,
)
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    ExternalProviderKey,
    PastDisposition,
    PreT0Bucket,
    PriorityLane,
    PublicWebmailDomains,
    RelationshipTier,
)
from mail_organizer_v1.contracts.envelopes import RawIngressEnvelope
from mail_organizer_v1.contracts.ports import (
    CrmProviderPort,
    MailProviderPort,
    TriEngineInferencePort,
)
from mail_organizer_v1.storage.repositories import canonicalize_handle

DORMANT_THRESHOLD_DAYS: Final[float] = 90.0
HYDRATOR_MAX_CONCURRENCY: Final[int] = 3
HYDRATOR_TIMEOUT_SECONDS: Final[float] = 12.0


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Dormancy timestamps must be timezone-aware.")
    return dt.astimezone(timezone.utc)


class CrossChannelActivityTouchpoint(BaseModel):
    """Lightweight omnichannel activity timestamp & handle record for dormancy math."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    channel: ChannelKind
    handle: str
    occurred_at_utc: datetime
    summary_snippet: str = ""


class DormantHydrationResult(BaseModel):
    """Result of cross-channel dormancy check & archive hydration (`PROC-C05`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    contact_id: str
    joined_handles: tuple[str, ...]
    joined_corporate_domain: str | None = None
    latest_email_at_utc: datetime | None = None
    latest_any_channel_at_utc: datetime | None = None
    latest_active_channel: ChannelKind | None = None
    email_only_dormant_days: float | None = None
    true_cross_channel_dormant_days: float | None = None
    is_truly_dormant: bool
    suppressed_false_email_dormancy: bool
    is_buried_resurrection: bool
    dormant_banner: str | None
    pinned_owner_title: str
    past_disposition: PastDisposition
    effective_tier: RelationshipTier
    mark_bulk_sweep: bool
    crm_deal_summary: str | None = None
    archived_messages_hydrated: int = 0
    timed_out_or_degraded: bool = False


def matches_counterparty_across_channels(
    touch_handle: str,
    *,
    exact_emails: Collection[str],
    linked_phones_e164: Collection[str],
    corporate_domain: str | None,
) -> bool:
    """Match `(exact_email | linked_phone_e164 | non-public corporate_domain)` (`STEP_04C` § 4.2)."""
    canon = canonicalize_handle(touch_handle)
    if not canon:
        return False
    if canon in exact_emails or canon in linked_phones_e164:
        return True
    if corporate_domain and corporate_domain not in PublicWebmailDomains:
        t_dom = domain_of(canon)
        if t_dom and t_dom == corporate_domain:
            return True
    return False


def compute_cross_channel_dormancy(
    *,
    contact_id: str,
    primary_email: str,
    linked_emails: Sequence[str] = (),
    linked_phones_e164: Sequence[str] = (),
    touchpoints: Sequence[CrossChannelActivityTouchpoint],
    now_utc: datetime,
    current_owner_title: str,
    initial_tier: RelationshipTier = RelationshipTier.CLIENT,
    past_disposition: PastDisposition = PastDisposition.UNKNOWN,
    pre_t0_bucket: PreT0Bucket | None = None,
    dormant_threshold_days: float = DORMANT_THRESHOLD_DAYS,
) -> DormantHydrationResult:
    """Pure deterministic cross-channel dormancy calculator (`STEP_04C` § 4.2)."""
    t_now = _ensure_utc(now_utc)
    email_set = {
        canonicalize_handle(e)
        for e in (primary_email, *linked_emails)
        if e and e.strip()
    }
    phone_set = {
        canonicalize_handle(p)
        for p in linked_phones_e164
        if p and p.strip()
    }
    primary_dom = domain_of(primary_email)
    corp_dom = (
        primary_dom
        if (primary_dom and primary_dom not in PublicWebmailDomains)
        else None
    )

    matched: list[CrossChannelActivityTouchpoint] = [
        tp
        for tp in touchpoints
        if matches_counterparty_across_channels(
            tp.handle,
            exact_emails=email_set,
            linked_phones_e164=phone_set,
            corporate_domain=corp_dom,
        )
    ]

    email_tps = [tp for tp in matched if tp.channel == ChannelKind.EMAIL]
    latest_email_dt = (
        max(_ensure_utc(tp.occurred_at_utc) for tp in email_tps)
        if email_tps
        else None
    )

    latest_any_tp = (
        max(matched, key=lambda tp: _ensure_utc(tp.occurred_at_utc))
        if matched
        else None
    )
    latest_any_dt = (
        _ensure_utc(latest_any_tp.occurred_at_utc)
        if latest_any_tp is not None
        else None
    )

    email_days = (
        round(max(0.0, (t_now - latest_email_dt).total_seconds() / 86_400.0), 3)
        if latest_email_dt is not None
        else None
    )
    true_days = (
        round(max(0.0, (t_now - latest_any_dt).total_seconds() / 86_400.0), 3)
        if latest_any_dt is not None
        else None
    )

    email_looks_dormant = email_days is None or email_days > dormant_threshold_days
    active_on_other_channel = (
        true_days is not None and true_days <= dormant_threshold_days
    )
    suppressed_false = email_looks_dormant and active_on_other_channel
    is_truly_dormant = not active_on_other_channel
    is_buried = pre_t0_bucket == PreT0Bucket.BURIED_UNCLOSED_FORGOTTEN_15_TO_90D

    banner: str | None = None
    if is_buried:
        banner = "Resurrected unclosed thread (15–90d) — verify prior context before replying."
    elif is_truly_dormant and true_days is not None:
        banner = (
            f"Dormant contact ({int(true_days)}d across all channels) — "
            f"owner title pinned to '{current_owner_title}'."
        )
    elif is_truly_dormant and true_days is None:
        banner = (
            f"No recent cross-channel history (<90d) — "
            f"owner title pinned to '{current_owner_title}'."
        )

    is_declined = past_disposition == PastDisposition.DECLINED_UNSUBSCRIBED
    joined_handles = tuple(dict.fromkeys([*sorted(email_set), *sorted(phone_set)]))
    return DormantHydrationResult(
        contact_id=contact_id,
        joined_handles=joined_handles,
        joined_corporate_domain=corp_dom,
        latest_email_at_utc=latest_email_dt,
        latest_any_channel_at_utc=latest_any_dt,
        latest_active_channel=latest_any_tp.channel if latest_any_tp is not None else None,
        email_only_dormant_days=email_days,
        true_cross_channel_dormant_days=true_days,
        is_truly_dormant=is_truly_dormant,
        suppressed_false_email_dormancy=suppressed_false,
        is_buried_resurrection=is_buried,
        dormant_banner=banner,
        pinned_owner_title=current_owner_title,
        past_disposition=past_disposition,
        effective_tier=RelationshipTier.BULK_SWEEP if is_declined else initial_tier,
        mark_bulk_sweep=(initial_tier == RelationshipTier.BULK_SWEEP or is_declined),
    )


class DormantContactHydrator:
    """Bounded `semaphore(3)` / `12s` on-demand cross-channel dormant hydrator (`PROC-C05`)."""

    def __init__(
        self,
        *,
        mail_port: MailProviderPort | None = None,
        crm_port: CrmProviderPort | None = None,
        inference_port: TriEngineInferencePort | None = None,
        crm_provider: ExternalProviderKey = ExternalProviderKey.HUBSPOT,
        max_concurrency: int = HYDRATOR_MAX_CONCURRENCY,
        timeout_seconds: float = HYDRATOR_TIMEOUT_SECONDS,
        clock: ClockPort | None = None,
    ) -> None:
        self._mail_port = mail_port
        self._crm_port = crm_port
        self._inference_port = inference_port
        self._crm_provider = crm_provider
        self._max_concurrency = max(1, max_concurrency)
        self._semaphores: dict[int, asyncio.Semaphore] = {}
        self._timeout_seconds = max(0.05, float(timeout_seconds))
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()

    def _get_semaphore(self) -> asyncio.Semaphore:
        loop_id = id(asyncio.get_running_loop())
        sem = self._semaphores.get(loop_id)
        if sem is None:
            sem = asyncio.Semaphore(self._max_concurrency)
            self._semaphores[loop_id] = sem
        return sem

    async def hydrate_dormant_contact(
        self,
        *,
        tenant_id: str,
        user_id: int,
        contact_id: str,
        primary_email: str,
        current_owner_title: str,
        local_touchpoints: Sequence[CrossChannelActivityTouchpoint] = (),
        linked_emails: Sequence[str] = (),
        linked_phones_e164: Sequence[str] = (),
        initial_tier: RelationshipTier = RelationshipTier.CLIENT,
        past_disposition: PastDisposition = PastDisposition.UNKNOWN,
        pre_t0_bucket: PreT0Bucket | None = None,
        now_utc: datetime | None = None,
    ) -> DormantHydrationResult:
        """Hydrate archive + CRM + `JEV-03` under `semaphore(3)` and `12s` timeout."""
        t_now = _ensure_utc(now_utc if now_utc is not None else self._clock.now_utc())

        # Fast local check first: if active on WhatsApp/Call/Meeting/PM/Calendar within 90d,
        # suppress false email dormancy immediately!
        local_eval = compute_cross_channel_dormancy(
            contact_id=contact_id,
            primary_email=primary_email,
            linked_emails=linked_emails,
            linked_phones_e164=linked_phones_e164,
            touchpoints=local_touchpoints,
            now_utc=t_now,
            current_owner_title=current_owner_title,
            initial_tier=initial_tier,
            past_disposition=past_disposition,
            pre_t0_bucket=pre_t0_bucket,
        )
        if not local_eval.is_truly_dormant and not local_eval.is_buried_resurrection:
            return local_eval

        sem = self._get_semaphore()
        async with sem:
            try:
                return await asyncio.wait_for(
                    self._fetch_deep_context(
                        tenant_id=tenant_id,
                        user_id=user_id,
                        contact_id=contact_id,
                        primary_email=primary_email,
                        current_owner_title=current_owner_title,
                        local_touchpoints=local_touchpoints,
                        linked_emails=linked_emails,
                        linked_phones_e164=linked_phones_e164,
                        initial_tier=initial_tier,
                        past_disposition=past_disposition,
                        pre_t0_bucket=pre_t0_bucket,
                        now_utc=t_now,
                    ),
                    timeout=self._timeout_seconds,
                )
            except Exception:
                return local_eval.model_copy(update={"timed_out_or_degraded": True})

    async def _fetch_deep_context(
        self,
        *,
        tenant_id: str,
        user_id: int,
        contact_id: str,
        primary_email: str,
        current_owner_title: str,
        local_touchpoints: Sequence[CrossChannelActivityTouchpoint],
        linked_emails: Sequence[str],
        linked_phones_e164: Sequence[str],
        initial_tier: RelationshipTier,
        past_disposition: PastDisposition,
        pre_t0_bucket: PreT0Bucket | None,
        now_utc: datetime,
    ) -> DormantHydrationResult:
        merged_tps = list(local_touchpoints)
        archive_msgs: list[RawIngressEnvelope] = []
        if self._mail_port is not None and primary_email.strip():
            canon_email = canonicalize_handle(primary_email)
            p_dom = domain_of(canon_email)
            if p_dom and p_dom not in PublicWebmailDomains:
                query = f"from:{canon_email} OR to:{canon_email} OR from:@{p_dom} OR to:@{p_dom}"
            else:
                query = f"from:{canon_email} OR to:{canon_email}"
            archive_msgs = await self._mail_port.search_archive_messages(
                tenant_id, user_id, query, max_results=15
            )
            for msg in archive_msgs:
                merged_tps.append(
                    CrossChannelActivityTouchpoint(
                        channel=ChannelKind.EMAIL,
                        handle=msg.sender_handle,
                        occurred_at_utc=msg.occurred_at_utc,
                        summary_snippet=f"{msg.subject}: {msg.body_text[:160]}",
                    )
                )

        crm_summary: str | None = None
        if self._crm_port is not None and primary_email.strip():
            crm_data: dict[str, Any] | None = await self._crm_port.lookup_account_and_open_deals(
                tenant_id, user_id, self._crm_provider, canonicalize_handle(primary_email)
            )
            if crm_data:
                acct = str(crm_data.get("account_name") or crm_data.get("company") or "")
                deals = crm_data.get("open_deals") or crm_data.get("deals") or []
                deal_cnt = len(deals) if isinstance(deals, list) else 0
                crm_summary = f"{acct} ({deal_cnt} open deals)".strip()

                # Recent CRM deal touchpoint can also corroborate active relationship
                last_crm_iso = crm_data.get("last_activity_utc")
                if isinstance(last_crm_iso, str) and last_crm_iso.strip():
                    try:
                        crm_dt = datetime.fromisoformat(last_crm_iso.replace("Z", "+00:00"))
                        merged_tps.append(
                            CrossChannelActivityTouchpoint(
                                channel=ChannelKind.EXTERNAL_APP,
                                handle=primary_email,
                                occurred_at_utc=_ensure_utc(crm_dt),
                                summary_snippet=crm_summary,
                            )
                        )
                    except ValueError:
                        pass

        recomputed = compute_cross_channel_dormancy(
            contact_id=contact_id,
            primary_email=primary_email,
            linked_emails=linked_emails,
            linked_phones_e164=linked_phones_e164,
            touchpoints=merged_tps,
            now_utc=now_utc,
            current_owner_title=current_owner_title,
            initial_tier=initial_tier,
            past_disposition=past_disposition,
            pre_t0_bucket=pre_t0_bucket,
        )

        eff_disp = recomputed.past_disposition
        eff_tier = recomputed.effective_tier
        mark_sweep = recomputed.mark_bulk_sweep

        if (
            past_disposition != PastDisposition.DECLINED_UNSUBSCRIBED
            and self._inference_port is not None
            and (archive_msgs or merged_tps)
        ):
            snippets = "\n".join(
                tp.summary_snippet for tp in merged_tps[-5:] if tp.summary_snippet
            )
            if snippets.strip():
                raw_jev03 = await self._inference_port.classify_jev_heads(
                    call_id=f"jev03_{contact_id}",
                    lane=PriorityLane.LOW,
                    text=snippets,
                    context=f"contact={primary_email}; crm={crm_summary or 'none'}",
                    specs=build_jev03_dormant_disposition_specs(),
                )
                jev03_dec: Jev03DormantDecision = parse_jev03_dormant_result(raw_jev03)
                eff_disp = jev03_dec.past_disposition
                eff_tier = jev03_dec.effective_cohort
                mark_sweep = jev03_dec.mark_bulk_sweep

        return recomputed.model_copy(
            update={
                "past_disposition": eff_disp,
                "effective_tier": eff_tier,
                "mark_bulk_sweep": mark_sweep,
                "crm_deal_summary": crm_summary,
                "archived_messages_hydrated": len(archive_msgs),
            }
        )


proc_c05_hydrate_dormant = DormantContactHydrator

__all__ = [
    "DORMANT_THRESHOLD_DAYS",
    "HYDRATOR_MAX_CONCURRENCY",
    "HYDRATOR_TIMEOUT_SECONDS",
    "CrossChannelActivityTouchpoint",
    "DormantHydrationResult",
    "DormantContactHydrator",
    "matches_counterparty_across_channels",
    "compute_cross_channel_dormancy",
    "proc_c05_hydrate_dormant",
]
