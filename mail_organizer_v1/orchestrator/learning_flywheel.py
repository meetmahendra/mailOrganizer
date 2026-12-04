# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""3-Engine Learning Flywheel Coordinator (`STEP_06` § 2 & `PROC-C08`).

Coordinates post-send / post-sweep learning updates inside a serialized user vault
write session while preserving:
- Public webmail domain-sweep prohibition (`PublicWebmailDomains` never swept by domain).
- Cohort-isolated Bayesian style adaptation (`BayesianCohortStyleProfiler`).
- Contrastive exemplar & action prior persistence (`mo2_contrastive_profiles`).
- Zero-plaintext rolling `median_dq1` telemetry updates (`mo2_tenant_user_telemetry`).
"""

from __future__ import annotations

from collections import defaultdict
from statistics import median
from typing import Any

from sqlalchemy.orm import Session

from mail_organizer_v1.cognition.tri_engine_router import (
    FlywheelUpdateOutcome,
    apply_three_engine_flywheel_feedback,
)
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    PastDisposition,
    PublicWebmailDomains,
    RecipientAction,
    RelationshipTier,
)
from mail_organizer_v1.contracts.envelopes import TelemetryCountersDto
from mail_organizer_v1.contracts.ports import (
    SovereignVaultPort,
    TenantOrgAndKnowledgePort,
    VaultCipherPort,
)
from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys
from mail_organizer_v1.drafting.bayesian_style import BayesianCohortStyleProfiler
from mail_organizer_v1.storage.repositories import (
    ContactAndIdentityRepo,
    VaultProfileAndConsentRepo,
    canonicalize_handle,
)

DEFAULT_CONTRASTIVE_PROFILE_ID = "default_owner_contrastive"
MAX_CONTRASTIVE_EXEMPLARS = 25


class LearningFlywheel:
    """Thin orchestrator wiring `PROC-C08` feedback into encrypted user vaults & telemetry."""

    def __init__(
        self,
        *,
        vault_pool: SovereignVaultPort,
        cipher: VaultCipherPort | None = None,
        tenant_service: TenantOrgAndKnowledgePort | None = None,
        style_profiler: BayesianCohortStyleProfiler | None = None,
        clock: ClockPort | None = None,
    ) -> None:
        self._vault_pool = vault_pool
        self._cipher: VaultCipherPort = cipher if cipher is not None else vault_pool
        self._tenant_service = tenant_service
        self._style_profiler = (
            style_profiler if style_profiler is not None else BayesianCohortStyleProfiler()
        )
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._user_profilers: dict[tuple[str, int], BayesianCohortStyleProfiler] = {}
        self._dq1_history: dict[tuple[str, int], list[float]] = defaultdict(list)

    def get_style_profiler_for_user(
        self,
        tenant_id: str,
        user_id: int,
    ) -> BayesianCohortStyleProfiler:
        """Return isolated per-user `BayesianCohortStyleProfiler`, lazy-hydrating from `vault.db` on cold miss."""
        clean_tid = tenant_id.strip()
        uid = int(user_id)
        key = (clean_tid, uid)
        if key not in self._user_profilers:
            loaded = self._try_load_profiler_from_vault_disk(clean_tid, uid)
            self._user_profilers[key] = (
                loaded if loaded is not None else BayesianCohortStyleProfiler()
            )
        return self._user_profilers[key]

    def _try_load_profiler_from_vault_disk(
        self,
        tenant_id: str,
        user_id: int,
    ) -> BayesianCohortStyleProfiler | None:
        """Lazy-load `cohort_style_priors` from `mo2_user_profiles` when `_user_profilers` is cold."""
        from mail_organizer_v1.contracts.enums import DekScope
        from mail_organizer_v1.contracts.privacy import AadCoordinates
        from mail_organizer_v1.platform_ext.vault_pool import SovereignVaultPool
        import json
        import sqlite3

        if not isinstance(self._vault_pool, SovereignVaultPool):
            return None
        keys = self._vault_pool.get_registered_keys(tenant_id, user_id)
        if keys is None:
            return None
        vault_path = self._vault_pool.resolve_vault_path(tenant_id, user_id)
        if not vault_path.is_file():
            return None
        conn = sqlite3.connect(str(vault_path))
        try:
            has_tbl = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='mo2_user_profiles'"
            ).fetchone()
            if has_tbl is None:
                return None
            row = conn.execute(
                "SELECT cohort_style_priors_enc FROM mo2_user_profiles WHERE user_id = ?",
                (user_id,),
            ).fetchone()
            if row is None or not row[0]:
                return None
            raw_json = self._cipher.decrypt_text(
                str(row[0]),
                AadCoordinates(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    table_name="mo2_user_profiles",
                    row_pk=str(user_id),
                    column_name="cohort_style_priors_enc",
                    dek_scope=DekScope.WORK,
                ),
                keys,
            )
            parsed = json.loads(raw_json)
            if isinstance(parsed, dict) and parsed:
                return BayesianCohortStyleProfiler.from_cohort_priors_dict(parsed)
        except Exception:
            return None
        finally:
            conn.close()
        return None

    def hydrate_cohort_priors_for_user(
        self,
        tenant_id: str,
        user_id: int,
        cohort_priors: Any,
    ) -> BayesianCohortStyleProfiler:
        """Seed or refresh the per-user `BayesianCohortStyleProfiler` from decrypted bootstrap priors."""
        key = (tenant_id.strip(), int(user_id))
        if isinstance(cohort_priors, dict) and cohort_priors:
            self._user_profilers[key] = BayesianCohortStyleProfiler.from_cohort_priors_dict(
                cohort_priors
            )
        elif key not in self._user_profilers:
            self._user_profilers[key] = BayesianCohortStyleProfiler()
        return self._user_profilers[key]

    def get_rolling_median_dq1(self, tenant_id: str, user_id: int) -> float | None:
        """Return rolling median `DQ1` edit distance for `(tenant_id, user_id)`."""
        hist = self._dq1_history.get((tenant_id.strip(), int(user_id)))
        if not hist:
            return None
        return round(float(median(hist[-50:])), 6)

    def record_in_session(
        self,
        session: Session,
        keys: UnlockedVaultKeys,
        *,
        sender_handle: str,
        recipient_tier: RelationshipTier = RelationshipTier.CLIENT,
        channel: ChannelKind = ChannelKind.EMAIL,
        owner_swept_sender: bool = False,
        owner_swept_entire_domain: bool = False,
        ai_staged_body: str = "",
        owner_final_sent_body: str = "",
        chosen_action: RecipientAction | None = None,
        contact_id: str | None = None,
    ) -> FlywheelUpdateOutcome:
        """Apply `PROC-C08` inside an already-open serialized vault write session."""
        now_utc = self._clock.now_utc()
        canon_handle = canonicalize_handle(sender_handle)
        sender_hmac = self._cipher.blind_hmac(canon_handle, keys.k_hmac) if canon_handle else ""

        prof_repo = VaultProfileAndConsentRepo(
            session, self._cipher, keys, clock=self._clock
        )
        contact_repo = ContactAndIdentityRepo(
            session, self._cipher, keys, clock=self._clock
        )

        # Resolve or create counterparty contact if not self_alias
        resolved_contact_id = contact_id
        existing_contact = (
            contact_repo.get_by_id(contact_id)
            if contact_id is not None
            else contact_repo.get_by_handle(canon_handle)
        )
        if existing_contact is not None:
            resolved_contact_id = existing_contact.contact_id
        elif canon_handle:
            created = contact_repo.upsert_contact(
                handle=canon_handle,
                display_name=canon_handle,
                relationship_tier=recipient_tier,
                now_utc=now_utc,
            )
            if created is not None:
                resolved_contact_id = created.contact_id
                existing_contact = created

        # Load current contrastive profile
        existing_contrastive = prof_repo.get_contrastive_profile(DEFAULT_CONTRASTIVE_PROFILE_ID)
        pos_list = (
            list(existing_contrastive.positive_exemplars)
            if existing_contrastive is not None
            else []
        )
        neg_list = (
            list(existing_contrastive.negative_exemplars)
            if existing_contrastive is not None
            else []
        )
        raw_priors = (
            dict(existing_contrastive.action_priors)
            if existing_contrastive is not None
            else {}
        )
        action_priors: dict[str, int] = {
            str(k): int(v)
            for k, v in raw_priors.items()
            if isinstance(v, (int, float))
        }

        key_pair = (keys.tenant_id.strip(), int(keys.user_id))
        if key_pair not in self._user_profilers:
            existing_prof = prof_repo.get_user_profile(keys.user_id)
            if existing_prof is not None and existing_prof.cohort_style_priors:
                self._user_profilers[key_pair] = (
                    BayesianCohortStyleProfiler.from_cohort_priors_dict(
                        existing_prof.cohort_style_priors
                    )
                )
        user_profiler = self.get_style_profiler_for_user(keys.tenant_id, keys.user_id)
        swept_hmacs: set[str] = set()
        swept_domains: set[str] = set()

        outcome = apply_three_engine_flywheel_feedback(
            sender_handle=canon_handle,
            sender_hmac=sender_hmac,
            recipient_tier=recipient_tier,
            channel=channel,
            owner_swept_sender=owner_swept_sender,
            owner_swept_entire_domain=owner_swept_entire_domain,
            ai_staged_body=ai_staged_body,
            owner_final_sent_body=owner_final_sent_body,
            chosen_action=chosen_action,
            swept_sender_hmacs=swept_hmacs,
            swept_domains=swept_domains,
            action_priors=action_priors,
            style_profiler=user_profiler,
            contact_id=resolved_contact_id,
        )

        # Persist contrastive exemplars & action priors
        if outcome.contrastive_positive_added:
            if outcome.contrastive_positive_added in pos_list:
                pos_list.remove(outcome.contrastive_positive_added)
            pos_list.append(outcome.contrastive_positive_added)
            pos_list = pos_list[-MAX_CONTRASTIVE_EXEMPLARS:]
        if outcome.contrastive_negative_added:
            if outcome.contrastive_negative_added in neg_list:
                neg_list.remove(outcome.contrastive_negative_added)
            neg_list.append(outcome.contrastive_negative_added)
            neg_list = neg_list[-MAX_CONTRASTIVE_EXEMPLARS:]

        prof_repo.upsert_contrastive_profile(
            profile_id=DEFAULT_CONTRASTIVE_PROFILE_ID,
            positive_exemplars=pos_list,
            negative_exemplars=neg_list,
            action_priors=action_priors,
            now_utc=now_utc,
        )

        # Persist sender/domain sweep rule & contact style stats if contact exists
        if existing_contact is not None and canon_handle:
            dom = canon_handle.rsplit("@", 1)[1] if "@" in canon_handle else ""
            allow_dom_sweep = bool(
                owner_swept_entire_domain and dom and dom not in PublicWebmailDomains
            )
            eff_tier = (
                RelationshipTier.BULK_SWEEP
                if (owner_swept_sender or allow_dom_sweep)
                else recipient_tier
            )
            eff_disp = (
                PastDisposition.DECLINED_UNSUBSCRIBED
                if (owner_swept_sender or allow_dom_sweep)
                else (
                    PastDisposition.ENGAGED_CONSTRUCTIVE
                    if owner_final_sent_body.strip()
                    else existing_contact.past_disposition
                )
            )
            contact_stats = user_profiler.get_contact_stats(existing_contact.contact_id, channel)
            email_style = (
                contact_stats.model_dump(mode="json")
                if channel == ChannelKind.EMAIL and contact_stats.sample_count > 0
                else existing_contact.email_style
            )
            wa_style = (
                contact_stats.model_dump(mode="json")
                if channel in {ChannelKind.WHATSAPP, ChannelKind.WHATSAPP_ZIP}
                and contact_stats.sample_count > 0
                else existing_contact.wa_style
            )
            contact_repo.upsert_contact(
                handle=canon_handle,
                display_name=existing_contact.display_name,
                relationship_tier=eff_tier,
                org_name=existing_contact.org_name,
                role_title=existing_contact.role_title,
                is_domain_sweep_rule=allow_dom_sweep or existing_contact.is_domain_sweep_rule,
                past_disposition=eff_disp,
                email_style=email_style,
                wa_style=wa_style,
                learned_nicknames_for_user=existing_contact.learned_nicknames_for_user,
                prev_orgs=existing_contact.prev_orgs,
                crm_summary=existing_contact.crm_summary,
                crm_cached_at_utc=existing_contact.crm_cached_at_utc,
                counterparty_tz=existing_contact.counterparty_tz,
                contact_id=existing_contact.contact_id,
                now_utc=now_utc,
            )

        # Persist updated cohort priors in mo2_user_profiles
        user_prof = prof_repo.get_user_profile(keys.user_id)
        cohort_dict: dict[str, Any] = user_profiler.export_cohort_priors_dict()
        if user_prof is not None:
            prof_repo.upsert_user_profile(
                current_title=user_prof.current_title,
                self_aliases=user_prof.self_aliases,
                owned_domains=user_prof.owned_domains,
                cohort_style_priors=cohort_dict,
                is_solo_operator=user_prof.is_solo_operator,
                user_id=keys.user_id,
            )

        if ai_staged_body.strip() or owner_final_sent_body.strip():
            self._dq1_history[(keys.tenant_id.strip(), keys.user_id)].append(
                outcome.dq1_edit_distance
            )

        return outcome

    async def record_feedback(
        self,
        *,
        tenant_id: str,
        user_id: int,
        sender_handle: str,
        recipient_tier: RelationshipTier = RelationshipTier.CLIENT,
        channel: ChannelKind = ChannelKind.EMAIL,
        owner_swept_sender: bool = False,
        owner_swept_entire_domain: bool = False,
        ai_staged_body: str = "",
        owner_final_sent_body: str = "",
        chosen_action: RecipientAction | None = None,
        contact_id: str | None = None,
    ) -> FlywheelUpdateOutcome:
        """Acquire serialized write session, record `PROC-C08` feedback, and update telemetry."""
        clean_tid = tenant_id.strip()
        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=True
        ) as handle:
            keys: UnlockedVaultKeys = getattr(handle, "keys")
            outcome = self.record_in_session(
                handle.session,
                keys,
                sender_handle=sender_handle,
                recipient_tier=recipient_tier,
                channel=channel,
                owner_swept_sender=owner_swept_sender,
                owner_swept_entire_domain=owner_swept_entire_domain,
                ai_staged_body=ai_staged_body,
                owner_final_sent_body=owner_final_sent_body,
                chosen_action=chosen_action,
                contact_id=contact_id,
            )

        if self._tenant_service is not None:
            med_dq1 = self.get_rolling_median_dq1(clean_tid, user_id)
            if med_dq1 is not None:
                await self._tenant_service.record_zero_plaintext_telemetry(
                    clean_tid,
                    user_id,
                    TelemetryCountersDto(median_dq1=med_dq1),
                )
        return outcome


__all__ = [
    "DEFAULT_CONTRASTIVE_PROFILE_ID",
    "MAX_CONTRASTIVE_EXEMPLARS",
    "LearningFlywheel",
]
