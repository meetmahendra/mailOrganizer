# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Lossless Omnichannel Re-Synthesis, `JEV` Situation Verifier & Corroboration Backfill Service.

Extracted from `AsyncEnrichmentWorker` to consolidate:
1. Lossless vault envelope reconstruction (`resynthesize_event_from_vault`) preserving `to_handles`,
   `cc_handles`, `last_inbound_rfc_message_id`, `rfc_references_ids`, and `external_thread_id`
   from `ThreadRecord.overlay_meta`.
2. Single-flight on-demand synthesis (`synthesize_thread_with_omnichannel_context`) and capped
   background synthesis (`sweep_capped_pending_synthesis_for_user`) without redundant full-vault
   write-lock sweeps after every individual thread synthesis.
3. Once-only internal (`STAFF`/`OWNER`) WA/Call/Meeting `SemanticAtom` corroboration backfill
   (`ensure_corroboration_atoms_fresh` / `backfill_unsynthesized_internal_corroboration_atoms`).
4. Lightweight `JEV` `q7_situation_match` multi-situation project verifier (`verify_active_threads_with_jev`).
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from mail_organizer_v1.cognition.header_gate import is_automated_system_notice
from mail_organizer_v1.cognition.jev_question_specs import (
    build_jev_situation_match_spec,
    parse_jev_situation_match,
)
from mail_organizer_v1.cognition.llm_schema_adapter import Sys2SituationStanceSchema
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    DekScope,
    EpistemicStatus,
    EventDirection,
    MemoryTier,
    PriorityLane,
    RelationshipTier,
    ThreadWorkflowState,
    UiZone,
)
from mail_organizer_v1.contracts.envelopes import (
    RawIngressEnvelope,
    SemanticAtomDto,
    canonicalize_slot_family_within_situation,
    extract_rfc_reply_headers,
    extract_topic_slot_facets,
    format_trusted_atoms_xml,
    has_explicit_parameter_token,
    slot_matches_facets,
)
from mail_organizer_v1.contracts.errors import VaultIntegrityOrTamperError
from mail_organizer_v1.contracts.ports import (
    FullThreadHydrationPort,
    MailProviderPort,
    SovereignVaultPort,
    TriEngineInferencePort,
    VaultCipherPort,
)
from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys, is_public_webmail_domain
from mail_organizer_v1.domain.triage_decision_policy import (
    extract_bounced_recipient_handles,
    is_allowlisted_portal_console_sender,
    is_delivery_bounce_notice,
)
from mail_organizer_v1.normalizers.claim_fingerprint import compute_root_claim_hash
from mail_organizer_v1.normalizers.quote_stripper import strip_quotes_and_boilerplate
from mail_organizer_v1.domain.semantic_atom_graph import (
    CandidateAtomInput,
    SemanticAtomGraph,
    extract_cnt_rev_diff_rows,
    mutate_slot_atoms,
)
from mail_organizer_v1.normalizers.spoken_normalizer import normalize_spoken_transcript
from mail_organizer_v1.platform_ext.vault_pool import format_utc_iso, parse_utc_iso
from mail_organizer_v1.storage.repositories import (
    ContactAndIdentityRepo,
    InteractionEventRecord,
    ProjectAndSituationRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
    ThreadRecord,
    VaultProfileAndConsentRepo,
    canonicalize_handle,
)
from mail_organizer_v1.storage.vault_models import (
    InteractionEventModel,
    SemanticAtomModel,
    SituationModel,
    StagedDraftModel,
    ThreadModel,
)


def is_automated_notification_subject(subject: str, sender_handle: str = "") -> bool:
    """Return `True` for automated system notices (`GSTR-*`, `E-Way Bill`, bank alerts, newsletters)."""
    if sender_handle and is_allowlisted_portal_console_sender(sender_handle, subject):
        return True
    if is_automated_system_notice(subject, sender_handle):
        return True
    low = (subject or "").lower()
    return any(
        cue in low
        for cue in (
            "gstr-",
            "gst portal",
            "hdfc bank",
            "icici bank",
            "neft/rtgs",
            "rtgs/neft",
            "delhivery",
            "tracking summary",
            "otp ",
            "newsletter",
        )
    )


class OmnichannelSynthesisService:
    """Manages lossless vault re-synthesis, internal atom backfilling & capped background recovery."""

    def __init__(
        self,
        *,
        vault_pool: SovereignVaultPort,
        cipher: VaultCipherPort,
        inference_port: TriEngineInferencePort,
        envelope_processor: Callable[..., Awaitable[dict[str, Any]]],
        zero_llm_reconciler: Callable[[str, int], Awaitable[int]],
        reconciled_users: set[tuple[str, int]],
        thread_synthesis_locks: dict[tuple[str, int, str], asyncio.Lock],
        auto_synthesized_counts: dict[tuple[str, int], int],
        max_auto_synthesis_threads: int = 5,
        mail_port: MailProviderPort | None = None,
        clock: ClockPort | None = None,
    ) -> None:
        self._vault_pool = vault_pool
        self._cipher = cipher
        self._inference_port = inference_port
        self._envelope_processor = envelope_processor
        self._zero_llm_reconciler = zero_llm_reconciler
        self._reconciled_users = reconciled_users
        self._thread_synthesis_locks = thread_synthesis_locks
        self._auto_synthesized_counts = auto_synthesized_counts
        self._max_auto_synthesis_threads = max(0, int(max_auto_synthesis_threads))
        self._mail_port = mail_port
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()

    @staticmethod
    def _personal_unlocked(keys: UnlockedVaultKeys) -> bool:
        return keys.dek_personal is not None and not keys.is_break_glass_handover

    def _list_thread_events_resilient(
        self,
        t_repo: ThreadAndEventRepo,
        session: Session,
        keys: UnlockedVaultKeys,
        thread_id: str,
    ) -> list[InteractionEventRecord]:
        try:
            return t_repo.list_thread_events(thread_id)
        except VaultIntegrityOrTamperError:
            stmt = select(InteractionEventModel).where(
                InteractionEventModel.thread_id == thread_id
            )
            if not self._personal_unlocked(keys):
                stmt = stmt.where(InteractionEventModel.dek_scope == DekScope.WORK.value)
            stmt = stmt.order_by(
                InteractionEventModel.occurred_at_utc.asc(),
                InteractionEventModel.event_id.asc(),
            )
            out: list[InteractionEventRecord] = []
            for row in session.scalars(stmt).all():
                try:
                    out.append(t_repo._decode_event(row))
                except VaultIntegrityOrTamperError:
                    continue
            return out

    def _list_threads_by_zone_resilient(
        self,
        t_repo: ThreadAndEventRepo,
        session: Session,
        keys: UnlockedVaultKeys,
        ui_zone: UiZone | None = None,
    ) -> list[ThreadRecord]:
        try:
            return t_repo.list_threads_by_zone(ui_zone)
        except VaultIntegrityOrTamperError:
            stmt = select(ThreadModel)
            if ui_zone is not None:
                stmt = stmt.where(ThreadModel.ui_zone == ui_zone.value)
            if not self._personal_unlocked(keys):
                stmt = stmt.where(ThreadModel.dek_scope == DekScope.WORK.value)
            stmt = stmt.order_by(ThreadModel.updated_at_utc.desc())
            out: list[ThreadRecord] = []
            for row in session.scalars(stmt).all():
                try:
                    out.append(t_repo._decode_thread(row))
                except VaultIntegrityOrTamperError:
                    continue
            return out

    def _list_situation_hot_atoms_resilient(
        self,
        a_repo: SemanticAtomAndFactRepo,
        session: Session,
        keys: UnlockedVaultKeys,
        situation_id: str,
    ) -> list[SemanticAtomDto]:
        try:
            return a_repo.list_situation_hot_atoms(situation_id)
        except VaultIntegrityOrTamperError:
            stmt = select(SemanticAtomModel).where(
                SemanticAtomModel.situation_id == situation_id,
                SemanticAtomModel.memory_tier != MemoryTier.CONDENSED_ARCHIVE.value,
                SemanticAtomModel.valid_until_utc.is_(None),
            )
            if not self._personal_unlocked(keys):
                stmt = stmt.where(SemanticAtomModel.dek_scope == DekScope.WORK.value)
            stmt = stmt.order_by(
                SemanticAtomModel.activation_score.desc(),
                SemanticAtomModel.valid_from_utc.desc(),
            )
            out: list[SemanticAtomDto] = []
            for row in session.scalars(stmt).all():
                try:
                    out.append(a_repo._decode_atom(row))
                except VaultIntegrityOrTamperError:
                    continue
            return out

    def _get_active_atoms_for_slot_resilient(
        self,
        a_repo: SemanticAtomAndFactRepo,
        session: Session,
        keys: UnlockedVaultKeys,
        entity_slot_key: str,
        *,
        situation_id: str | None = None,
    ) -> list[SemanticAtomDto]:
        try:
            return a_repo.get_active_atoms_for_slot(
                entity_slot_key, situation_id=situation_id
            )
        except VaultIntegrityOrTamperError:
            slot_hmac = self._cipher.blind_hmac(entity_slot_key, keys.k_hmac)
            stmt = select(SemanticAtomModel).where(
                SemanticAtomModel.entity_slot_hmac == slot_hmac,
                SemanticAtomModel.valid_until_utc.is_(None),
            )
            if situation_id is not None:
                stmt = stmt.where(SemanticAtomModel.situation_id == situation_id)
            if not self._personal_unlocked(keys):
                stmt = stmt.where(SemanticAtomModel.dek_scope == DekScope.WORK.value)
            stmt = stmt.order_by(SemanticAtomModel.valid_from_utc.desc())
            out: list[SemanticAtomDto] = []
            for row in session.scalars(stmt).all():
                try:
                    out.append(a_repo._decode_atom(row))
                except VaultIntegrityOrTamperError:
                    continue
            return out

    async def verify_active_threads_with_jev(
        self,
        tenant_id: str,
        user_id: int,
    ) -> dict[str, int]:
        """Run lightweight `JEV` `q7_situation_match` (~200t/call, `0` `SYS2`) across active multi-situation project threads."""
        clean_tid = tenant_id.strip()
        uid = int(user_id)
        jev_calls = 0
        reassigned = 0

        work_items: list[tuple[str, str, str, list[tuple[str, str]]]] = []
        async with self._vault_pool.acquire_user_session(
            clean_tid, uid, write=False
        ) as r_h:
            r_keys: UnlockedVaultKeys = getattr(r_h, "keys")
            t_repo = ThreadAndEventRepo(r_h.session, self._cipher, r_keys, clock=self._clock)
            p_repo = ProjectAndSituationRepo(
                r_h.session, self._cipher, r_keys, clock=self._clock
            )
            sits_by_proj: dict[str, list[tuple[str, str]]] = {}
            for s_row in r_h.session.scalars(select(SituationModel)).all():
                if (
                    s_row.dek_scope == DekScope.PERSONAL.value
                    and not self._personal_unlocked(r_keys)
                ):
                    continue
                if s_row.project_id:
                    try:
                        s_rec = p_repo.get_situation(s_row.situation_id)
                    except VaultIntegrityOrTamperError:
                        continue
                    if s_rec is not None:
                        sits_by_proj.setdefault(s_row.project_id, []).append(
                            (s_rec.situation_id, s_rec.canonical_title)
                        )

            for t_row in r_h.session.scalars(
                select(ThreadModel).where(
                    ThreadModel.ui_zone == UiZone.ACTION_QUEUE.value,
                    ThreadModel.channel == ChannelKind.EMAIL.value,
                    ThreadModel.project_id.is_not(None),
                )
            ).all():
                if (
                    t_row.dek_scope == DekScope.PERSONAL.value
                    and not self._personal_unlocked(r_keys)
                ):
                    continue
                assert t_row.project_id is not None
                cand_sits = sits_by_proj.get(t_row.project_id, [])
                if len(cand_sits) < 2:
                    continue
                try:
                    t_dto = t_repo._decode_thread(t_row)
                except VaultIntegrityOrTamperError:
                    continue
                evs = self._list_thread_events_resilient(
                    t_repo, r_h.session, r_keys, t_dto.thread_id
                )
                inb_evs = [e for e in evs if e.direction == EventDirection.INBOUND]
                latest_txt = (
                    inb_evs[-1].normalized_text
                    if inb_evs
                    else (evs[-1].normalized_text if evs else "")
                )
                work_items.append(
                    (
                        t_dto.thread_id,
                        t_dto.subject,
                        latest_txt[:600],
                        cand_sits,
                    )
                )

        updates_to_apply: list[tuple[str, str]] = []
        for tid_item, subj_item, body_item, cand_sits in work_items:
            spec = build_jev_situation_match_spec(cand_sits)
            if spec is None:
                continue
            raw_jev = await self._inference_port.classify_jev_heads(
                call_id=f"jev_sit_verify_{tid_item[:8]}",
                lane=PriorityLane.LOW,
                text=f"{subj_item}\n{body_item}".strip(),
                context=f"subject={subj_item[:120]}",
                specs=[spec],
            )
            jev_calls += 1
            matched_sid, is_new, _ = parse_jev_situation_match(
                raw_jev, [sid for sid, _ in cand_sits], min_confidence=0.80
            )
            if not is_new and matched_sid is not None:
                updates_to_apply.append((tid_item, matched_sid))

        if updates_to_apply:
            async with self._vault_pool.acquire_user_session(
                clean_tid, uid, write=True
            ) as w_h:
                for tid_u, new_sid in updates_to_apply:
                    t_m = w_h.session.get(ThreadModel, tid_u)
                    if t_m is not None and t_m.situation_id != new_sid:
                        t_m.situation_id = new_sid
                        for ev_m in w_h.session.scalars(
                            select(InteractionEventModel).where(
                                InteractionEventModel.thread_id == tid_u
                            )
                        ).all():
                            ev_m.situation_id = new_sid
                        reassigned += 1
                w_h.session.flush()

        return {"jev_calls": jev_calls, "reassigned": reassigned}

    async def resynthesize_event_from_vault(
        self,
        tenant_id: str,
        user_id: int,
        event_id: str,
    ) -> bool:
        """Losslessly reconstruct `RawIngressEnvelope` (preserving `to_handles`, `cc_handles`, & RFC headers) and synthesize."""
        clean_tid = tenant_id.strip()
        uid = int(user_id)
        rebuilt_env: RawIngressEnvelope | None = None

        async with self._vault_pool.acquire_user_session(
            clean_tid, uid, write=False
        ) as r_h:
            r_keys: UnlockedVaultKeys = getattr(r_h, "keys")
            t_repo = ThreadAndEventRepo(r_h.session, self._cipher, r_keys, clock=self._clock)
            c_repo = ContactAndIdentityRepo(
                r_h.session, self._cipher, r_keys, clock=self._clock
            )
            p_repo = VaultProfileAndConsentRepo(
                r_h.session, self._cipher, r_keys, clock=self._clock
            )
            ev_row = r_h.session.get(InteractionEventModel, event_id)
            if ev_row is None:
                return False
            try:
                ev = t_repo._decode_event(ev_row)
                thr = t_repo.get_thread_by_id(ev.thread_id)
            except VaultIntegrityOrTamperError:
                return False
            if thr is None:
                return False

            try:
                sender_c = (
                    c_repo.get_by_id(ev.sender_contact_id)
                    if ev.sender_contact_id
                    else None
                )
            except VaultIntegrityOrTamperError:
                sender_c = None
            ov_sh = str(thr.overlay_meta.get("sender_handle") or "").strip()
            ov_sn = str(thr.overlay_meta.get("sender_display_name") or "").strip()
            s_handle = (
                sender_c.primary_handle
                if sender_c is not None
                else (
                    ov_sh
                    if ov_sh and ov_sh != "counterparty@example.com"
                    else "sender@unknown.local"
                )
            )
            s_name = (
                sender_c.display_name
                if sender_c is not None
                else (ov_sn or s_handle)
            )
            try:
                prof = p_repo.get_user_profile(uid)
            except VaultIntegrityOrTamperError:
                prof = None
            owner_aliases = prof.self_aliases if prof is not None else ()
            owner_to = tuple(a for a in owner_aliases if "@" in a)[:1]

            # Losslessly restore stored `to_handles`, `cc_handles`, `external_thread_id` & RFC headers
            raw_ov_to = thr.overlay_meta.get("to_handles")
            stored_to: tuple[str, ...] = (
                tuple(str(h).strip() for h in raw_ov_to if str(h).strip())
                if isinstance(raw_ov_to, list)
                else ()
            )
            raw_ov_cc = thr.overlay_meta.get("cc_handles")
            stored_cc: tuple[str, ...] = (
                tuple(str(h).strip() for h in raw_ov_cc if str(h).strip())
                if isinstance(raw_ov_cc, list)
                else ()
            )
            eff_to_handles = stored_to if (stored_to or stored_cc) else owner_to

            ov_ext_tid = str(thr.overlay_meta.get("external_thread_id") or "").strip()
            eff_ext_tid = (
                thr.external_thread_id
                or (ov_ext_tid if ov_ext_tid and ov_ext_tid != "None" else "")
                or f"ext:{thr.thread_id}"
            )

            hdrs: dict[str, str] = {}
            if ev.recap_highlights:
                hdrs["X-Recap-Highlights-Json"] = ev.recap_highlights
            if ev.recap_topic_minutes:
                hdrs["X-Recap-Topic-Minutes-Json"] = ev.recap_topic_minutes
            last_rfc_mid = str(
                thr.overlay_meta.get("last_inbound_rfc_message_id") or ""
            ).strip()
            if last_rfc_mid:
                hdrs["Message-ID"] = last_rfc_mid
            raw_rfc_refs = thr.overlay_meta.get("rfc_references_ids")
            if isinstance(raw_rfc_refs, list) and raw_rfc_refs:
                joined_refs = " ".join(
                    str(r).strip() for r in raw_rfc_refs if str(r).strip()
                )
                if joined_refs:
                    hdrs["References"] = joined_refs

            rebuilt_env = RawIngressEnvelope(
                tenant_id=clean_tid,
                user_id=uid,
                channel=ev.channel,
                external_msg_id=f"resync:{ev.event_id}",
                external_thread_id=eff_ext_tid,
                direction=ev.direction,
                sender_handle=s_handle,
                sender_display_name=s_name,
                to_handles=eff_to_handles,
                cc_handles=stored_cc,
                bcc_detected=thr.is_bcc_recipient,
                headers_map=hdrs,
                spf_dkim_status=ev.spf_dkim_status,
                subject=thr.subject,
                body_text=ev.raw_body,
                occurred_at_utc=ev.occurred_at_utc,
            )

        try:
            res = await self._envelope_processor(
                rebuilt_env,
                allow_resynthesize_existing=True,
                existing_event_id=event_id,
            )
        except VaultIntegrityOrTamperError:
            return False
        return not bool(res.get("sys2_degraded", False))

    async def resynthesize_single_thread_from_vault(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> bool:
        """Re-run full `SYS1 + SYS2` synthesis for an existing vault thread using its latest inbound event."""
        clean_tid = tenant_id.strip()
        uid = int(user_id)
        target_ev_id: str | None = None

        async with self._vault_pool.acquire_user_session(
            clean_tid, uid, write=False
        ) as r_h:
            r_keys: UnlockedVaultKeys = getattr(r_h, "keys")
            t_repo = ThreadAndEventRepo(r_h.session, self._cipher, r_keys, clock=self._clock)
            try:
                thr = t_repo.get_thread_by_id(thread_id)
            except VaultIntegrityOrTamperError:
                return False
            evs = self._list_thread_events_resilient(
                t_repo, r_h.session, r_keys, thread_id
            )
            if not evs:
                return False
            subj = thr.subject if thr is not None else ""
            inbound_evs = [
                e
                for e in evs
                if e.direction == EventDirection.INBOUND
                and not is_delivery_bounce_notice("", subj, e.raw_body or e.normalized_text)
            ]
            target_ev_id = (inbound_evs[-1] if inbound_evs else evs[-1]).event_id

        return await self.resynthesize_event_from_vault(clean_tid, uid, target_ev_id)

    async def relook_and_sync_thread(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> dict[str, Any]:
        """`PROC-C13`: fetch uncapped provider thread, backfill missing events, clear stale flags & re-triage."""
        clean_tid = tenant_id.strip()
        uid = int(user_id)
        lock_key = (clean_tid, uid, thread_id)
        lock = self._thread_synthesis_locks.setdefault(lock_key, asyncio.Lock())

        async with lock:
            eff_ext_tid = ""
            thr_channel = ChannelKind.EMAIL
            self_set: frozenset[str] = frozenset()

            async with self._vault_pool.acquire_user_session(clean_tid, uid, write=False) as r_h:
                r_keys: UnlockedVaultKeys = getattr(r_h, "keys")
                t_repo = ThreadAndEventRepo(r_h.session, self._cipher, r_keys, clock=self._clock)
                p_repo = VaultProfileAndConsentRepo(r_h.session, self._cipher, r_keys, clock=self._clock)
                thr = t_repo.get_thread_by_id(thread_id)
                if thr is None:
                    raise KeyError(f"Unknown thread_id: {thread_id}")
                thr_channel = thr.channel
                ov_ext = str(thr.overlay_meta.get("external_thread_id") or "").strip()
                eff_ext_tid = thr.external_thread_id or (ov_ext if ov_ext and ov_ext != "None" else "")
                prof = p_repo.get_user_profile(uid)
                if prof is not None:
                    self_set = frozenset(canonicalize_handle(a) for a in prof.self_aliases if a.strip())

            if self._mail_port is not None and not self_set:
                try:
                    fetched_aliases = await self._mail_port.fetch_send_as_aliases(clean_tid, uid)
                    self_set = frozenset(canonicalize_handle(a) for a in fetched_aliases if a.strip())
                except Exception:
                    pass

            full_envs: list[RawIngressEnvelope] = []
            if (
                thr_channel == ChannelKind.EMAIL
                and self._mail_port is not None
                and isinstance(self._mail_port, FullThreadHydrationPort)
                and eff_ext_tid
                and not eff_ext_tid.startswith("ext:")
            ):
                try:
                    full_envs = await self._mail_port.fetch_full_thread_envelopes(
                        clean_tid, uid, eff_ext_tid
                    )
                except Exception:
                    full_envs = []

            full_envs.sort(key=lambda e: e.occurred_at_utc)
            non_bounce_envs = [
                e
                for e in full_envs
                if not is_delivery_bounce_notice(e.sender_handle, e.subject, e.body_text, e.headers_map)
            ]
            latest_live_env: RawIngressEnvelope | None = (
                non_bounce_envs[-1] if non_bounce_envs else (full_envs[-1] if full_envs else None)
            )
            bounced_addrs = tuple(
                dict.fromkeys(
                    ba
                    for b_ev in full_envs
                    if is_delivery_bounce_notice(b_ev.sender_handle, b_ev.subject, b_ev.body_text, b_ev.headers_map)
                    for ba in extract_bounced_recipient_handles(b_ev.body_text, b_ev.headers_map)
                )
            )

            synced_added = 0
            latest_already_in_vault = True
            existing_latest_ev_id: str | None = None

            async with self._vault_pool.acquire_user_session(clean_tid, uid, write=True) as w_h:
                w_keys: UnlockedVaultKeys = getattr(w_h, "keys")
                wt_repo = ThreadAndEventRepo(w_h.session, self._cipher, w_keys, clock=self._clock)
                wc_repo = ContactAndIdentityRepo(w_h.session, self._cipher, w_keys, clock=self._clock)
                cur_thr = wt_repo.get_thread_by_id(thread_id)
                if cur_thr is None:
                    raise KeyError(f"Unknown thread_id: {thread_id}")

                last_inb_mid: str | None = str(cur_thr.overlay_meta.get("last_inbound_rfc_message_id") or "") or None
                refs_acc: tuple[str, ...] = tuple(
                    str(x) for x in (cur_thr.overlay_meta.get("rfc_references_ids") or ()) if str(x).strip()
                )
                cp_handle = ""
                cp_name = ""
                out_to: tuple[str, ...] = ()
                out_cc: tuple[str, ...] = ()

                for env_item in full_envs:
                    m_id_h, refs_acc = extract_rfc_reply_headers(
                        env_item.headers_map,
                        in_reply_to_msg_id=env_item.in_reply_to_msg_id,
                        prior_references=refs_acc,
                    )
                    is_b = is_delivery_bounce_notice(
                        env_item.sender_handle, env_item.subject, env_item.body_text, env_item.headers_map
                    )
                    s_can = canonicalize_handle(env_item.sender_handle)
                    is_own = (
                        env_item.direction in {EventDirection.OUTBOUND, EventDirection.SMB_ECHO}
                        or (bool(s_can) and s_can in self_set)
                    )
                    if m_id_h and not is_own and not is_b:
                        last_inb_mid = m_id_h
                    elif m_id_h and last_inb_mid is None:
                        last_inb_mid = m_id_h

                    if not is_b and not is_own and s_can:
                        cp_handle = s_can
                        cp_name = env_item.sender_display_name.strip() or s_can
                    elif is_own:
                        cand_to = tuple(
                            dict.fromkeys(
                                c
                                for c in (canonicalize_handle(h) for h in env_item.to_handles)
                                if c and c not in self_set and c not in bounced_addrs
                            )
                        )
                        cand_cc = tuple(
                            dict.fromkeys(
                                c
                                for c in (canonicalize_handle(h) for h in env_item.cc_handles)
                                if c and c not in self_set and c not in bounced_addrs
                            )
                        )
                        if cand_to:
                            out_to = cand_to
                            out_cc = cand_cc

                    if latest_live_env is not None and env_item.external_msg_id == latest_live_env.external_msg_id:
                        latest_already_in_vault = wt_repo.exists_event_by_external_id(env_item.external_msg_id)
                        continue

                    if not wt_repo.exists_event_by_external_id(env_item.external_msg_id):
                        c_id: str | None = None
                        if s_can and s_can not in self_set and not is_b:
                            existing_c = wc_repo.get_by_handle(s_can)
                            if existing_c is None:
                                existing_c = wc_repo.upsert_contact(
                                    handle=s_can,
                                    display_name=env_item.sender_display_name.strip() or s_can,
                                    relationship_tier=RelationshipTier.CLIENT if out_to else RelationshipTier.UNSCREENED,
                                )
                            c_id = existing_c.contact_id if existing_c is not None else None
                        clean_txt = (
                            strip_quotes_and_boilerplate(env_item.body_text).authored_body_clean
                            or env_item.body_text
                        )
                        wt_repo.append_event(
                            thread_id=cur_thr.thread_id,
                            external_msg_id=env_item.external_msg_id,
                            root_claim_hash=compute_root_claim_hash(clean_txt, subject=env_item.subject),
                            direction=EventDirection.OUTBOUND if is_own else EventDirection.INBOUND,
                            channel=env_item.channel,
                            dek_scope=cur_thr.dek_scope,
                            occurred_at_utc=env_item.occurred_at_utc,
                            raw_body=env_item.body_text,
                            normalized_text=clean_txt,
                            project_id=cur_thr.project_id,
                            situation_id=cur_thr.situation_id,
                            sender_contact_id=c_id,
                            spf_dkim_status=env_item.spf_dkim_status,
                        )
                        synced_added += 1

                # Reset stale fold/manual markers so fresh triage evaluates cleanly
                ov_clean = dict(cur_thr.overlay_meta)
                for stale_k in (
                    "series_superseded_by",
                    "manual_resolved",
                    "cleared_by_owner",
                    "done_at_severity",
                    "cleared_at_severity",
                    "sys2_synthesized_event_id",
                    "card_summary_is_ai",
                    "milestone_summaries",
                    "sys2_asks_evaluated",
                    "brief_pending",
                ):
                    ov_clean.pop(stale_k, None)
                if cp_handle:
                    ov_clean["sender_handle"] = cp_handle
                    ov_clean["sender_display_name"] = cp_name or cp_handle
                elif out_to and (
                    not ov_clean.get("sender_handle")
                    or ov_clean.get("sender_handle") == "counterparty@example.com"
                ):
                    ov_clean["sender_handle"] = out_to[0]
                    ov_clean["sender_display_name"] = out_to[0]
                if out_to:
                    ov_clean["to_handles"] = list(out_to)
                if out_cc:
                    ov_clean["cc_handles"] = list(out_cc)
                if bounced_addrs:
                    ov_clean["bounced_recipients"] = list(bounced_addrs)
                if last_inb_mid:
                    ov_clean["last_inbound_rfc_message_id"] = last_inb_mid
                if refs_acc:
                    ov_clean["rfc_references_ids"] = list(refs_acc)

                wt_repo.upsert_thread(
                    external_thread_id=cur_thr.external_thread_id or eff_ext_tid or f"ext:{cur_thr.thread_id}",
                    channel=cur_thr.channel,
                    dek_scope=cur_thr.dek_scope,
                    ui_zone=cur_thr.ui_zone,
                    workflow_state=cur_thr.workflow_state,
                    recipient_action=cur_thr.recipient_action,
                    urgency_tier=cur_thr.urgency_tier,
                    subject=cur_thr.subject,
                    project_id=cur_thr.project_id,
                    situation_id=cur_thr.situation_id,
                    managerial_mode=cur_thr.managerial_mode,
                    ball_in_court=cur_thr.ball_in_court,
                    pre_t0_bucket=cur_thr.pre_t0_bucket,
                    is_bcc_recipient=cur_thr.is_bcc_recipient,
                    allow_one_tap_approve=cur_thr.allow_one_tap_approve,
                    sla_due_utc=cur_thr.sla_due_utc,
                    resurface_at_utc=None,
                    desktop_staged_slot_utc=cur_thr.desktop_staged_slot_utc,
                    card_summary=cur_thr.card_summary,
                    precomputed_diff=cur_thr.precomputed_diff,
                    cnt_rev_rows=cur_thr.cnt_rev_rows,
                    loss_aversion_banner=cur_thr.loss_aversion_banner,
                    overlay_meta=ov_clean,
                    thread_id=cur_thr.thread_id,
                )
                all_cur_evs = wt_repo.list_thread_events(thread_id)
                non_b_cur = [
                    e
                    for e in all_cur_evs
                    if not is_delivery_bounce_notice("", cur_thr.subject, e.raw_body or e.normalized_text)
                ]
                if non_b_cur:
                    existing_latest_ev_id = non_b_cur[-1].event_id
                elif all_cur_evs:
                    existing_latest_ev_id = all_cur_evs[-1].event_id
                w_h.session.flush()

            if latest_live_env is not None:
                if not latest_already_in_vault:
                    synced_added += 1
                    await self._envelope_processor(
                        latest_live_env,
                        allow_resynthesize_existing=False,
                    )
                else:
                    await self._envelope_processor(
                        latest_live_env,
                        allow_resynthesize_existing=True,
                        existing_event_id=existing_latest_ev_id,
                    )
            elif existing_latest_ev_id is not None:
                await self.resynthesize_event_from_vault(clean_tid, uid, existing_latest_ev_id)

            # Re-persist bounced_recipients if envelope_processor rebuilt overlay_meta
            async with self._vault_pool.acquire_user_session(clean_tid, uid, write=bool(bounced_addrs)) as f_h:
                f_keys: UnlockedVaultKeys = getattr(f_h, "keys")
                ft_repo = ThreadAndEventRepo(f_h.session, self._cipher, f_keys, clock=self._clock)
                final_thr = ft_repo.get_thread_by_id(thread_id)
                if final_thr is None:
                    raise KeyError(f"Unknown thread_id: {thread_id}")
                if bounced_addrs and not final_thr.overlay_meta.get("bounced_recipients"):
                    patched = ft_repo.update_thread_overlay_meta(
                        thread_id,
                        {"bounced_recipients": list(bounced_addrs)},
                    )
                    if patched is not None:
                        final_thr = patched
                total_evs = len(ft_repo.list_thread_events(thread_id))
                staged_d = f_h.session.scalar(
                    select(StagedDraftModel).where(StagedDraftModel.thread_id == thread_id)
                )

            return {
                "thread_id": thread_id,
                "synced_messages_added": synced_added,
                "total_events": total_evs,
                "bounced_recipients": list(bounced_addrs),
                "ui_zone": final_thr.ui_zone.value,
                "workflow_state": final_thr.workflow_state.value,
                "triage_reason": str(final_thr.overlay_meta.get("triage_reason") or ""),
                "draft_staged": staged_d is not None,
            }

    async def backfill_unsynthesized_internal_corroboration_atoms(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> bool:
        """Backfill `SemanticAtom` rows once from newer unsynthesized `INTERNAL` (`STAFF`/`OWNER`) WA/Call/Meeting events."""
        clean_tid = tenant_id.strip()
        uid = int(user_id)
        now_utc = self._clock.now_utc()

        candidates: list[tuple[Any, str, str | None]] = []
        sit_id: str | None = None
        proj_id: str | None = None
        thr_scope = DekScope.WORK
        sit_atoms: list[SemanticAtomDto] = []

        async with self._vault_pool.acquire_user_session(
            clean_tid, uid, write=False
        ) as r_h:
            r_sess: Session = r_h.session
            r_keys: UnlockedVaultKeys = getattr(r_h, "keys")
            t_repo = ThreadAndEventRepo(r_sess, self._cipher, r_keys, clock=self._clock)
            a_repo = SemanticAtomAndFactRepo(
                r_sess, self._cipher, r_keys, clock=self._clock
            )
            c_repo = ContactAndIdentityRepo(
                r_sess, self._cipher, r_keys, clock=self._clock
            )
            p_repo = VaultProfileAndConsentRepo(
                r_sess, self._cipher, r_keys, clock=self._clock
            )
            try:
                thr = t_repo.get_thread_by_id(thread_id)
            except VaultIntegrityOrTamperError:
                return False
            if thr is None or not thr.situation_id:
                return False
            sit_id = thr.situation_id
            proj_id = thr.project_id
            thr_scope = thr.dek_scope

            try:
                prof = p_repo.get_user_profile(uid)
            except VaultIntegrityOrTamperError:
                prof = None
            self_aliases = prof.self_aliases if prof is not None else ()
            owned_domains = prof.owned_domains if prof is not None else ()
            self_set = {canonicalize_handle(h) for h in self_aliases if h.strip()}
            corp_doms = {
                d.strip().lower()
                for d in owned_domains
                if d.strip() and "." in d.strip() and " " not in d.strip()
            }
            for h_s in self_set:
                if "@" in h_s:
                    s_dom = h_s.rsplit("@", 1)[1].lower()
                    if s_dom and not is_public_webmail_domain(s_dom):
                        corp_doms.add(s_dom)

            sit_atoms = [
                a
                for a in self._list_situation_hot_atoms_resilient(
                    a_repo, r_sess, r_keys, sit_id
                )
                if not a.entity_slot_key.startswith("cmt_slot:")
            ]
            latest_atom_utc = max((a.valid_from_utc for a in sit_atoms), default=None)
            prior_marker_raw = str(
                thr.overlay_meta.get("internal_corrob_backfilled_upto_utc") or ""
            ).strip()
            prior_marker_utc = (
                parse_utc_iso(prior_marker_raw) if prior_marker_raw else None
            )

            ev_rows = r_sess.scalars(
                select(InteractionEventModel)
                .where(
                    InteractionEventModel.situation_id == sit_id,
                    InteractionEventModel.channel.in_(
                        [
                            ChannelKind.WHATSAPP.value,
                            ChannelKind.VOICE_CALL.value,
                            ChannelKind.MEETING_AUDIO.value,
                        ]
                    ),
                )
                .order_by(InteractionEventModel.occurred_at_utc.asc())
            ).all()

            for ev_row in ev_rows:
                if thr_scope == DekScope.WORK and ev_row.dek_scope == DekScope.PERSONAL.value:
                    continue
                if (
                    ev_row.dek_scope == DekScope.PERSONAL.value
                    and not self._personal_unlocked(r_keys)
                ):
                    continue
                try:
                    ev_dto = t_repo._decode_event(ev_row)
                except VaultIntegrityOrTamperError:
                    continue
                if latest_atom_utc is not None and ev_dto.occurred_at_utc <= latest_atom_utc:
                    continue
                if prior_marker_utc is not None and ev_dto.occurred_at_utc <= prior_marker_utc:
                    continue
                txt = (ev_dto.normalized_text or "").strip()
                if not txt or txt.endswith("?") or not has_explicit_parameter_token(txt):
                    continue

                is_internal = ev_dto.direction == EventDirection.OUTBOUND
                spk_name = "Owner / Team"
                if not is_internal and ev_dto.sender_contact_id:
                    try:
                        c_rec = c_repo.get_by_id(ev_dto.sender_contact_id)
                    except VaultIntegrityOrTamperError:
                        c_rec = None
                    if c_rec is not None:
                        ch_p = canonicalize_handle(c_rec.primary_handle)
                        p_dom = ch_p.rsplit("@", 1)[1].lower() if "@" in ch_p else ""
                        is_internal = (
                            c_rec.relationship_tier == RelationshipTier.STAFF
                            or ch_p in self_set
                            or (bool(p_dom) and p_dom in corp_doms)
                        )
                        spk_name = c_rec.display_name or c_rec.primary_handle or spk_name
                if not is_internal:
                    continue

                has_atom = (
                    r_sess.scalar(
                        select(SemanticAtomModel.atom_id)
                        .where(SemanticAtomModel.source_event_id == ev_dto.event_id)
                        .limit(1)
                    )
                    is not None
                )
                if has_atom:
                    continue
                candidates.append((ev_dto, spk_name, ev_dto.sender_contact_id))

        if not candidates or sit_id is None:
            return False

        bounded_candidates = candidates[-2:]
        extracted_batches: list[tuple[Any, str, str | None, tuple[Any, ...]]] = []
        trusted_atoms_xml = format_trusted_atoms_xml(sit_atoms, external_recipient=False)

        for ev_dto, spk_name, spk_cid in bounded_candidates:
            spoken_res = normalize_spoken_transcript(
                [ev_dto.normalized_text],
                anchor_utc=ev_dto.occurred_at_utc,
            )
            spoken_clean = (
                "\n".join(spoken_res.retracted_clean_utterances).strip()
                or ev_dto.normalized_text
            )
            untrusted_ev = (
                f"Channel: {ev_dto.channel.value}\n"
                f"Speaker: {spk_name} (INTERNAL_STAFF)\n"
                f"Date: {ev_dto.occurred_at_utc.date().isoformat()}\n"
                f"AuthoredBody: {spoken_clean}"
            )
            try:
                sys2_ev = await self._inference_port.run_structured_sys2(
                    call_id=f"sys2_corrob_bf_{ev_dto.event_id[:8]}",
                    schema_cls=Sys2SituationStanceSchema,
                    temp=0.0,
                    max_in_tokens=2_500,
                    trusted_ctx=trusted_atoms_xml,
                    untrusted_data=untrusted_ev,
                )
            except PermissionError:
                raise
            except Exception:
                return False
            extracted_batches.append(
                (ev_dto, spk_name, spk_cid, tuple(sys2_ev.extracted_facts))
            )

        max_checked_utc = max(item[0].occurred_at_utc for item in bounded_candidates)
        inserted_any = False
        async with self._vault_pool.acquire_user_session(
            clean_tid, uid, write=True
        ) as w_h:
            w_sess: Session = w_h.session
            w_keys: UnlockedVaultKeys = getattr(w_h, "keys")
            w_a_repo = SemanticAtomAndFactRepo(
                w_sess, self._cipher, w_keys, clock=self._clock
            )
            w_t_repo = ThreadAndEventRepo(
                w_sess, self._cipher, w_keys, clock=self._clock
            )
            for ev_dto, spk_name, spk_cid, facts_seq in extracted_batches:
                for idx_f, fact_spec in enumerate(facts_seq, start=1):
                    val_str = (fact_spec.rev_current_value or "").strip()
                    if not val_str:
                        continue
                    raw_slot = (fact_spec.entity_slot_key or "").strip()
                    slot_facet = extract_topic_slot_facets(
                        raw_slot.replace("_", " ").replace(".", " "),
                        val_str,
                    )[0]
                    if not raw_slot or raw_slot == "primary_statement":
                        raw_slot = (
                            slot_facet
                            if slot_facet != "general_alignment"
                            else "project_update"
                        )
                    exact_priors = self._get_active_atoms_for_slot_resilient(
                        w_a_repo, w_sess, w_keys, raw_slot, situation_id=sit_id
                    )
                    if exact_priors:
                        slot_priors = exact_priors
                        eff_slot_key = raw_slot
                    else:
                        active_sit_now = [
                            a
                            for a in self._list_situation_hot_atoms_resilient(
                                w_a_repo, w_sess, w_keys, sit_id
                            )
                            if not a.entity_slot_key.startswith("cmt_slot:")
                        ]
                        fam_new = canonicalize_slot_family_within_situation(raw_slot)
                        fam_priors = [
                            a
                            for a in active_sit_now
                            if canonicalize_slot_family_within_situation(a.entity_slot_key)
                            == fam_new
                            or (
                                slot_facet != "general_alignment"
                                and slot_matches_facets(
                                    a.entity_slot_key,
                                    (slot_facet,),
                                    evidence_quote=a.evidence_quote_span,
                                )
                            )
                        ]
                        if fam_priors:
                            eff_slot_key = fam_priors[0].entity_slot_key
                            slot_priors = fam_priors
                        else:
                            eff_slot_key = raw_slot
                            slot_priors = []

                    eff_status = (
                        EpistemicStatus.AUTHORITATIVE
                        if fact_spec.epistemic_status
                        in {EpistemicStatus.AUTHORITATIVE, EpistemicStatus.PROPOSED}
                        else fact_spec.epistemic_status
                    )
                    mut = mutate_slot_atoms(
                        slot_priors,
                        CandidateAtomInput(
                            atom_id=f"atom_{ev_dto.event_id[:8]}_{idx_f}",
                            source_event_id=ev_dto.event_id,
                            entity_slot_key=eff_slot_key,
                            value=val_str,
                            valid_from_utc=ev_dto.occurred_at_utc,
                            channel=ev_dto.channel,
                            speaker_contact_id=spk_cid,
                            speaker_label=spk_name,
                            project_id=proj_id,
                            situation_id=sit_id,
                            dek_scope=thr_scope,
                            atom_kind=fact_spec.atom_kind,
                            polarity=fact_spec.polarity,
                            epistemic_status=eff_status,
                            volatility_class=fact_spec.volatility_class,
                            evidence_quote_span=(fact_spec.evidence_quote_span or val_str)[:240],
                        ),
                    )
                    w_a_repo.insert_atom(mut.inserted_atom, recorded_at_utc=now_utc)
                    for edge in mut.emitted_edges:
                        w_a_repo.link_atom_relation(
                            edge.source_atom_id,
                            edge.target_atom_id,
                            edge.relation_kind,
                            now_utc=now_utc,
                        )
                    inserted_any = True

            all_sit_atom_rows = w_sess.scalars(
                select(SemanticAtomModel).where(SemanticAtomModel.situation_id == sit_id)
            ).all()
            decoded_all_sit: list[SemanticAtomDto] = []
            for ar in all_sit_atom_rows:
                if (
                    ar.dek_scope == DekScope.PERSONAL.value
                    and not self._personal_unlocked(w_keys)
                ):
                    continue
                try:
                    decoded_all_sit.append(w_a_repo._decode_atom(ar))
                except VaultIntegrityOrTamperError:
                    continue
            new_cnt_rev = extract_cnt_rev_diff_rows(
                SemanticAtomGraph.from_atoms(decoded_all_sit)
            )
            try:
                cur_thr = w_t_repo.get_thread_by_id(thread_id)
            except VaultIntegrityOrTamperError:
                cur_thr = None
            if cur_thr is not None:
                merged_ov = dict(cur_thr.overlay_meta)
                merged_ov["internal_corrob_backfilled_upto_utc"] = format_utc_iso(
                    max_checked_utc
                )
                w_t_repo.upsert_thread(
                    external_thread_id=cur_thr.external_thread_id or "",
                    channel=cur_thr.channel,
                    dek_scope=cur_thr.dek_scope,
                    ui_zone=cur_thr.ui_zone,
                    workflow_state=cur_thr.workflow_state,
                    recipient_action=cur_thr.recipient_action,
                    urgency_tier=cur_thr.urgency_tier,
                    subject=cur_thr.subject,
                    project_id=cur_thr.project_id,
                    situation_id=cur_thr.situation_id,
                    managerial_mode=cur_thr.managerial_mode,
                    ball_in_court=cur_thr.ball_in_court,
                    pre_t0_bucket=cur_thr.pre_t0_bucket,
                    is_bcc_recipient=cur_thr.is_bcc_recipient,
                    allow_one_tap_approve=cur_thr.allow_one_tap_approve,
                    sla_due_utc=cur_thr.sla_due_utc,
                    resurface_at_utc=cur_thr.resurface_at_utc,
                    desktop_staged_slot_utc=cur_thr.desktop_staged_slot_utc,
                    card_summary=cur_thr.card_summary,
                    precomputed_diff=cur_thr.precomputed_diff,
                    cnt_rev_rows=new_cnt_rev if inserted_any else cur_thr.cnt_rev_rows,
                    loss_aversion_banner=cur_thr.loss_aversion_banner,
                    overlay_meta=merged_ov,
                    thread_id=cur_thr.thread_id,
                    now_utc=cur_thr.updated_at_utc,
                )
        return inserted_any

    async def ensure_corroboration_atoms_fresh(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> bool:
        """Ensure internal (`STAFF`/`OWNER`) omnichannel corroboration atoms for `thread_id` are fresh (`0` LLM once stamped)."""
        clean_tid = tenant_id.strip()
        uid = int(user_id)
        lock_key = (clean_tid, uid, thread_id)
        lock = self._thread_synthesis_locks.setdefault(lock_key, asyncio.Lock())

        async with lock:
            if (clean_tid, uid) not in self._reconciled_users:
                try:
                    await self._zero_llm_reconciler(clean_tid, uid)
                except VaultIntegrityOrTamperError:
                    pass
                finally:
                    self._reconciled_users.add((clean_tid, uid))
            try:
                return await self.backfill_unsynthesized_internal_corroboration_atoms(
                    clean_tid, uid, thread_id
                )
            except VaultIntegrityOrTamperError:
                return False

    async def synthesize_thread_with_omnichannel_context(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> bool:
        """Synthesize an unsynthesized thread at most ONCE under a per-thread lock without redundant full-vault sweeps."""
        clean_tid = tenant_id.strip()
        uid = int(user_id)
        lock_key = (clean_tid, uid, thread_id)
        lock = self._thread_synthesis_locks.setdefault(lock_key, asyncio.Lock())

        async with lock:
            if (clean_tid, uid) not in self._reconciled_users:
                try:
                    await self._zero_llm_reconciler(clean_tid, uid)
                except VaultIntegrityOrTamperError:
                    pass
                finally:
                    self._reconciled_users.add((clean_tid, uid))

            try:
                backfilled_corrob = (
                    await self.backfill_unsynthesized_internal_corroboration_atoms(
                        clean_tid, uid, thread_id
                    )
                )
            except VaultIntegrityOrTamperError:
                backfilled_corrob = False

            need_target = False
            async with self._vault_pool.acquire_user_session(
                clean_tid, uid, write=False
            ) as r_h:
                r_keys: UnlockedVaultKeys = getattr(r_h, "keys")
                t_repo = ThreadAndEventRepo(r_h.session, self._cipher, r_keys, clock=self._clock)
                try:
                    thr = t_repo.get_thread_by_id(thread_id)
                except VaultIntegrityOrTamperError:
                    return False
                if thr is None:
                    return False
                evs = self._list_thread_events_resilient(
                    t_repo, r_h.session, r_keys, thread_id
                )
                if not evs:
                    return False
                inb_evs = [e for e in evs if e.direction == EventDirection.INBOUND]
                latest_ev_id = (inb_evs[-1] if inb_evs else evs[-1]).event_id
                synthesized_marker = str(
                    thr.overlay_meta.get("sys2_synthesized_event_id") or ""
                )
                need_target = (
                    thr.workflow_state
                    == ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
                    and synthesized_marker != latest_ev_id
                )

            if not need_target:
                return backfilled_corrob

            # `process_omnichannel_envelope` already runs situation-local `consolidate_duplicate_unanswered_nudges`
            # and atom graph diff extraction, avoiding a second full-vault write-lock sweep on every card open.
            try:
                ok = await self.resynthesize_single_thread_from_vault(
                    clean_tid, uid, thread_id
                )
            except VaultIntegrityOrTamperError:
                ok = False
            return ok or backfilled_corrob

    async def sweep_capped_pending_synthesis_for_user(
        self,
        tenant_id: str,
        user_id: int,
    ) -> int:
        """Run once-per-boot `0`-LLM Situation linking + synthesize at most `max_auto_synthesis_threads` recent threads."""
        clean_tid = tenant_id.strip()
        uid = int(user_id)
        coord = (clean_tid, uid)

        if coord not in self._reconciled_users:
            try:
                await self._zero_llm_reconciler(clean_tid, uid)
            except VaultIntegrityOrTamperError:
                pass
            finally:
                self._reconciled_users.add(coord)

        used = self._auto_synthesized_counts.get(coord, 0)
        remaining = self._max_auto_synthesis_threads - used
        if remaining <= 0:
            return 0

        candidate_ids: list[str] = []
        async with self._vault_pool.acquire_user_session(
            clean_tid, uid, write=False
        ) as r_h:
            r_keys: UnlockedVaultKeys = getattr(r_h, "keys")
            t_repo = ThreadAndEventRepo(r_h.session, self._cipher, r_keys, clock=self._clock)
            p_repo = ProjectAndSituationRepo(
                r_h.session, self._cipher, r_keys, clock=self._clock
            )
            aq_threads = [
                t
                for t in self._list_threads_by_zone_resilient(
                    t_repo, r_h.session, r_keys, UiZone.ACTION_QUEUE
                )
                if t.channel == ChannelKind.EMAIL
                and t.workflow_state == ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
                and not is_automated_notification_subject(
                    t.subject,
                    str(t.overlay_meta.get("sender_handle") or ""),
                )
            ]

            project_channels: dict[str, set[str]] = {}
            for p_id_val, ch_val in r_h.session.execute(
                select(ThreadModel.project_id, ThreadModel.channel).where(
                    ThreadModel.project_id.is_not(None)
                )
            ).all():
                if p_id_val is not None:
                    project_channels.setdefault(str(p_id_val), set()).add(str(ch_val))

            scored: list[tuple[int, datetime, str]] = []
            for t in aq_threads:
                multi_score = 0
                if t.project_id is not None:
                    p_chs = project_channels.get(t.project_id, set())
                    if len(p_chs) > 1:
                        multi_score = len(p_chs)
                if t.situation_id is not None:
                    try:
                        sit = p_repo.get_situation(t.situation_id)
                    except VaultIntegrityOrTamperError:
                        sit = None
                    if sit is not None and len(sit.sources_badge) > 1:
                        multi_score = max(multi_score, len(sit.sources_badge))
                scored.append((multi_score, t.updated_at_utc, t.thread_id))
            scored.sort(key=lambda item: (item[0], item[1]), reverse=True)
            candidate_ids = [tid for _, _, tid in scored[:remaining]]

        synthesized_now = 0
        for cid in candidate_ids:
            try:
                ok = await self.synthesize_thread_with_omnichannel_context(
                    clean_tid, uid, cid
                )
            except VaultIntegrityOrTamperError:
                continue
            if not ok:
                break
            synthesized_now += 1
            self._auto_synthesized_counts[coord] = (
                self._auto_synthesized_counts.get(coord, 0) + 1
            )
        return synthesized_now


__all__ = ["OmnichannelSynthesisService", "is_automated_notification_subject"]
