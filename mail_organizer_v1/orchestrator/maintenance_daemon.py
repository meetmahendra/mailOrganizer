# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Nightly `02:00` Maintenance & Ebbinghaus Activation Decay Daemon (`STEP_06` § 2 & `PROC-D08`).

Runs nightly inside the `02:00–02:59` local window (or when explicitly forced in tests):
1. Executes `PROC-D08` decay (`run_nightly_decay_pass`: `HOT_ACTIVE -> WARM_RECENT -> CONDENSED_ARCHIVE`),
   preserving open commitments, active disputes, durable legal/financial anchors, and VIP/manual facts.
2. Compacts resolved routine threads (`condense_resolved_routine_threads`) and archives completed projects
   (`resolve_project_archive_status`).
3. Evicts `CONDENSED_ARCHIVE` atom & event IDs from `:memory:` `FTS5` (`ram_fts_index`) and `RamHybridSearchIndex`
   atomically inside `handle.stage_ram_mutation(...)`.
4. Refreshes & compacts `mo2_contrastive_profiles` (`<= 25` positive/negative exemplars).
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import date
import logging
import sqlite3
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    DekScope,
    MemoryTier,
    ProjectStatus,
    RelationshipTier,
    SituationStatus,
    ThreadWorkflowState,
)
from mail_organizer_v1.contracts.ports import SovereignVaultPort, VaultCipherPort
from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys
from mail_organizer_v1.domain.commitment_machine import (
    TERMINAL_COMMITMENT_STATUSES,
    resolve_pure_tz,
)
from mail_organizer_v1.domain.decay_condenser import (
    AtomDecayContext,
    ThreadCondensationCandidate,
    condense_resolved_routine_threads,
    is_nightly_02h_window,
    resolve_project_archive_status,
    run_nightly_decay_pass,
)
from mail_organizer_v1.orchestrator.learning_flywheel import (
    DEFAULT_CONTRASTIVE_PROFILE_ID,
    MAX_CONTRASTIVE_EXEMPLARS,
)
from mail_organizer_v1.platform_ext.vault_pool import SovereignVaultPool, format_utc_iso, parse_utc_iso
from mail_organizer_v1.storage.repositories import (
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    ProjectAndSituationRepo,
    SemanticAtomAndFactRepo,
    VaultProfileAndConsentRepo,
)
from mail_organizer_v1.storage.vault_models import (
    ContrastiveProfileModel,
    InteractionEventModel,
    ProjectModel,
    SemanticAtomModel,
    SituationModel,
    ThreadModel,
)

logger = logging.getLogger("mail_organizer_v1.orchestrator.maintenance")


class MaintenanceDecayDaemon:
    """Nightly `02:00` local `PROC-D08` memory decay, thread condensation & `:memory:` FTS5 pruner."""

    def __init__(
        self,
        *,
        vault_pool: SovereignVaultPort,
        cipher: VaultCipherPort | None = None,
        known_users_provider: Callable[[], list[tuple[str, int]]] | None = None,
        local_tz: str = "Asia/Kolkata",
        target_hour_local: int = 2,
        clock: ClockPort | None = None,
        check_interval_seconds: float = 300.0,
    ) -> None:
        self._vault_pool = vault_pool
        self._cipher: VaultCipherPort = cipher if cipher is not None else vault_pool
        self._known_users_provider = known_users_provider
        self._local_tz = local_tz.strip() or "UTC"
        self._target_hour_local = max(0, min(23, int(target_hour_local)))
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._check_interval_seconds = max(1.0, float(check_interval_seconds))
        self._stop_event = asyncio.Event()
        self._last_executed_local_date: dict[tuple[str, int], date] = {}

    def _iter_vault_coords(self) -> list[tuple[str, int]]:
        coords: dict[tuple[str, int], None] = {}
        if self._known_users_provider is not None:
            for item in self._known_users_provider():
                coords[item] = None
        if isinstance(self._vault_pool, SovereignVaultPool):
            for known in self._vault_pool.list_known_vault_coords():
                coords[known] = None
        return list(coords.keys())

    async def run_maintenance_for_user(
        self,
        tenant_id: str,
        user_id: int,
        *,
        force: bool = False,
        referenced_atom_ids: tuple[str, ...] = (),
    ) -> dict[str, Any]:
        """Execute nightly `PROC-D08` decay, `:memory:` FTS eviction & contrastive profile refresh."""
        clean_tid = tenant_id.strip()
        now_utc = self._clock.now_utc()
        tz_obj = resolve_pure_tz(self._local_tz)
        local_today = now_utc.astimezone(tz_obj).date()
        coord = (clean_tid, int(user_id))

        if not force:
            in_window = (
                is_nightly_02h_window(now_utc, local_tz=self._local_tz)
                if self._target_hour_local == 2
                else (now_utc.astimezone(tz_obj).hour == self._target_hour_local)
            )
            if not in_window:
                return {"executed": False, "reason": "OUTSIDE_02H_WINDOW"}
            if self._last_executed_local_date.get(coord) == local_today:
                return {"executed": False, "reason": "ALREADY_RAN_TODAY"}

        ref_set = set(referenced_atom_ids)
        evicted_atom_ids: list[str] = []
        evicted_event_ids: list[str] = []
        condensed_threads_count = 0
        archived_projects_count = 0
        refreshed_profiles = 0
        updated_atoms_count = 0

        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=True
        ) as handle:
            session: Session = handle.session
            keys: UnlockedVaultKeys = getattr(handle, "keys")
            allow_personal = keys.dek_personal is not None and not keys.is_break_glass_handover

            atom_repo = SemanticAtomAndFactRepo(session, self._cipher, keys, clock=self._clock)
            cmt_repo = CommitmentAndOccasionRepo(session, self._cipher, keys, clock=self._clock)
            proj_repo = ProjectAndSituationRepo(session, self._cipher, keys, clock=self._clock)
            contact_repo = ContactAndIdentityRepo(session, self._cipher, keys, clock=self._clock)
            prof_repo = VaultProfileAndConsentRepo(session, self._cipher, keys, clock=self._clock)

            all_commitments = cmt_repo.list_commitments_by_filter()

            # Map situation statuses & VIP contacts
            situation_statuses: dict[str, SituationStatus] = {}
            for s_row in session.scalars(select(SituationModel)).all():
                situation_statuses[s_row.situation_id] = SituationStatus(s_row.status)

            vip_contact_ids: set[str] = set()
            atom_stmt = select(SemanticAtomModel).where(
                SemanticAtomModel.memory_tier != MemoryTier.CONDENSED_ARCHIVE.value
            )
            if not allow_personal:
                atom_stmt = atom_stmt.where(
                    SemanticAtomModel.dek_scope == DekScope.WORK.value
                )
            raw_atom_rows = session.scalars(atom_stmt).all()
            row_by_atom_id = {r.atom_id: r for r in raw_atom_rows}

            atom_contexts: list[AtomDecayContext] = []
            for a_row in raw_atom_rows:
                dto = atom_repo._decode_atom(a_row)
                is_vip = False
                if dto.speaker_contact_id is not None:
                    if dto.speaker_contact_id in vip_contact_ids:
                        is_vip = True
                    else:
                        sp_c = contact_repo.get_by_id(dto.speaker_contact_id)
                        if sp_c is not None and sp_c.relationship_tier in {
                            RelationshipTier.VIP,
                            RelationshipTier.OFFICIAL,
                        }:
                            vip_contact_ids.add(dto.speaker_contact_id)
                            is_vip = True
                atom_contexts.append(
                    AtomDecayContext(
                        atom=dto,
                        last_evaluated_utc=parse_utc_iso(a_row.recorded_at_utc),
                        was_referenced=(dto.atom_id in ref_set),
                        situation_status=(
                            situation_statuses.get(dto.situation_id)
                            if dto.situation_id is not None
                            else None
                        ),
                        is_pinned_vip=is_vip,
                    )
                )

            decay_res = run_nightly_decay_pass(
                atom_contexts,
                now_utc=now_utc,
                commitments=all_commitments,
            )

            # Persist updated activation scores & memory tiers
            updated_dto_by_id = {u.atom_id: u for u in decay_res.updated_atoms}
            for aid, upd_dto in updated_dto_by_id.items():
                target_row = row_by_atom_id.get(aid)
                if target_row is None:
                    continue
                target_row.activation_score = upd_dto.activation_score
                target_row.memory_tier = upd_dto.memory_tier.value
                target_row.recorded_at_utc = format_utc_iso(now_utc)
                updated_atoms_count += 1

            evicted_atom_ids.extend(decay_res.evicted_ram_atom_ids)

            # Condense resolved routine threads whose atoms are all CONDENSED_ARCHIVE
            open_cmt_tids = {
                c.thread_id
                for c in all_commitments
                if c.status not in TERMINAL_COMMITMENT_STATUSES and c.thread_id is not None
            }
            open_cmt_sids = {
                c.situation_id
                for c in all_commitments
                if c.status not in TERMINAL_COMMITMENT_STATUSES and c.situation_id is not None
            }
            thr_candidates: list[ThreadCondensationCandidate] = []
            thr_stmt = select(ThreadModel)
            if not allow_personal:
                thr_stmt = thr_stmt.where(ThreadModel.dek_scope == DekScope.WORK.value)
            for t_row in session.scalars(thr_stmt).all():
                is_resolved = t_row.workflow_state in {
                    ThreadWorkflowState.RESOLVED.value,
                    ThreadWorkflowState.SWEPT.value,
                }
                if not is_resolved:
                    continue
                s_atoms_rows = (
                    session.scalars(
                        select(SemanticAtomModel).where(
                            SemanticAtomModel.situation_id == t_row.situation_id
                        )
                    ).all()
                    if t_row.situation_id is not None
                    else []
                )
                s_atoms = tuple(atom_repo._decode_atom(sr) for sr in s_atoms_rows)
                s_status = (
                    situation_statuses.get(t_row.situation_id)
                    if t_row.situation_id is not None
                    else None
                )
                thr_candidates.append(
                    ThreadCondensationCandidate(
                        thread_id=t_row.thread_id,
                        situation_id=t_row.situation_id,
                        is_resolved=True,
                        has_open_commitment=(
                            t_row.thread_id in open_cmt_tids
                            or (
                                t_row.situation_id is not None
                                and t_row.situation_id in open_cmt_sids
                            )
                        ),
                        has_active_dispute=(
                            s_status
                            in {
                                SituationStatus.CONTESTED,
                                SituationStatus.PENDING_REVOCATION_CONFIRM,
                            }
                        ),
                        is_pinned_vip=any(
                            a.speaker_contact_id in vip_contact_ids
                            for a in s_atoms
                            if a.speaker_contact_id is not None
                        ),
                        atoms=s_atoms,
                    )
                )

            digests, evicted_thread_ids = condense_resolved_routine_threads(
                thr_candidates, now_utc=now_utc
            )
            condensed_threads_count = len(digests)
            if evicted_thread_ids:
                ev_rows = session.scalars(
                    select(InteractionEventModel.event_id).where(
                        InteractionEventModel.thread_id.in_(list(evicted_thread_ids))
                    )
                ).all()
                evicted_event_ids.extend(str(eid) for eid in ev_rows)

            # Archive COMPLETED projects whose atoms have all cooled to CONDENSED_ARCHIVE
            open_cmt_pids = {
                c.project_id
                for c in all_commitments
                if c.status not in TERMINAL_COMMITMENT_STATUSES and c.project_id is not None
            }
            proj_stmt = select(ProjectModel)
            if not allow_personal:
                proj_stmt = proj_stmt.where(ProjectModel.dek_scope == DekScope.WORK.value)
            for p_row in session.scalars(proj_stmt).all():
                p_atoms = session.scalars(
                    select(SemanticAtomModel.memory_tier).where(
                        SemanticAtomModel.project_id == p_row.project_id
                    )
                ).all()
                all_condensed = bool(p_atoms) and all(
                    mt == MemoryTier.CONDENSED_ARCHIVE.value for mt in p_atoms
                )
                next_p_status = resolve_project_archive_status(
                    ProjectStatus(p_row.status),
                    has_open_commitments=(p_row.project_id in open_cmt_pids),
                    all_atoms_condensed=all_condensed,
                )
                if next_p_status == ProjectStatus.CONDENSED_ARCHIVE and (
                    p_row.memory_tier != MemoryTier.CONDENSED_ARCHIVE.value
                    or p_row.status != ProjectStatus.CONDENSED_ARCHIVE.value
                ):
                    p_rec = proj_repo.get_project(p_row.project_id)
                    if p_rec is not None:
                        proj_repo.upsert_project(
                            project_name=p_rec.project_name,
                            dek_scope=p_rec.dek_scope,
                            status=ProjectStatus.CONDENSED_ARCHIVE,
                            memory_tier=MemoryTier.CONDENSED_ARCHIVE,
                            activation_score=min(p_rec.activation_score, 0.10),
                            condensed_digest=(
                                p_rec.condensed_digest
                                or f"Archived completed project '{p_rec.project_name}'."
                            ),
                            closed_at_utc=p_rec.closed_at_utc or now_utc,
                            project_id=p_rec.project_id,
                            now_utc=now_utc,
                        )
                        archived_projects_count += 1
                    p_ev_ids = session.scalars(
                        select(InteractionEventModel.event_id).where(
                            InteractionEventModel.project_id == p_row.project_id
                        )
                    ).all()
                    evicted_event_ids.extend(str(eid) for eid in p_ev_ids)

            # Refresh & deduplicate contrastive profiles (cap <= 25 exemplars)
            c_rows = session.scalars(select(ContrastiveProfileModel)).all()
            if not c_rows and allow_personal:
                prof_repo.upsert_contrastive_profile(
                    profile_id=DEFAULT_CONTRASTIVE_PROFILE_ID,
                    positive_exemplars=(),
                    negative_exemplars=(),
                    action_priors={},
                    now_utc=now_utc,
                )
                refreshed_profiles += 1
            else:
                for c_row in c_rows:
                    existing_cp = prof_repo.get_contrastive_profile(c_row.profile_id)
                    if existing_cp is not None:
                        dedup_pos = list(dict.fromkeys(existing_cp.positive_exemplars))[
                            -MAX_CONTRASTIVE_EXEMPLARS:
                        ]
                        dedup_neg = list(dict.fromkeys(existing_cp.negative_exemplars))[
                            -MAX_CONTRASTIVE_EXEMPLARS:
                        ]
                        prof_repo.upsert_contrastive_profile(
                            profile_id=existing_cp.profile_id,
                            positive_exemplars=dedup_pos,
                            negative_exemplars=dedup_neg,
                            action_priors=existing_cp.action_priors,
                            now_utc=now_utc,
                        )
                        refreshed_profiles += 1

            # Stage atomic :memory: FTS5 + RamHybridSearchIndex eviction post-commit
            all_evict_ids = tuple(dict.fromkeys([*evicted_atom_ids, *evicted_event_ids]))
            ram_conn: sqlite3.Connection | None = getattr(handle, "ram_fts_conn", None)
            ram_index_obj: Any = getattr(handle, "ram_index", None)
            stage_fn = getattr(handle, "stage_ram_mutation", None)

            def _evict_ram_items() -> None:
                if ram_conn is not None and all_evict_ids:
                    try:
                        for item_id in all_evict_ids:
                            ram_conn.execute(
                                "DELETE FROM ram_fts_index WHERE item_id = ?",
                                (item_id,),
                            )
                        ram_conn.commit()
                    except sqlite3.Error:
                        pass
                if ram_index_obj is not None and hasattr(ram_index_obj, "remove_document"):
                    for item_id in all_evict_ids:
                        ram_index_obj.remove_document(item_id)

            if callable(stage_fn):
                stage_fn(_evict_ram_items)
            else:
                _evict_ram_items()

        self._last_executed_local_date[coord] = local_today
        return {
            "executed": True,
            "updated_atoms_count": updated_atoms_count,
            "evicted_ram_atom_ids": tuple(evicted_atom_ids),
            "evicted_ram_event_ids": tuple(dict.fromkeys(evicted_event_ids)),
            "condensed_threads_count": condensed_threads_count,
            "archived_projects_count": archived_projects_count,
            "refreshed_profiles_count": refreshed_profiles,
        }

    async def run_all_once(self, *, force: bool = False) -> dict[str, Any]:
        """Run nightly maintenance across all unlocked user vaults."""
        executed_users = 0
        evicted_atoms_total = 0
        for tenant_id, user_id in self._iter_vault_coords():
            if (
                isinstance(self._vault_pool, SovereignVaultPool)
                and not self._vault_pool.can_access_vault_in_background(tenant_id, user_id)
            ):
                continue
            try:
                res = await self.run_maintenance_for_user(
                    tenant_id, user_id, force=force
                )
                if res.get("executed"):
                    executed_users += 1
                    evicted_atoms_total += len(res.get("evicted_ram_atom_ids", ()))
            except Exception as exc:
                logger.debug(
                    "[MaintenanceDecayDaemon] User (%s, %s) error: %s",
                    tenant_id,
                    user_id,
                    exc,
                )
        return {
            "executed_users": executed_users,
            "evicted_atoms_total": evicted_atoms_total,
        }

    async def run(self) -> None:
        """Background loop checking the `02:00` local window until `stop()` is signaled."""
        self._stop_event.clear()
        while not self._stop_event.is_set():
            try:
                await self.run_all_once(force=False)
            except Exception as exc:
                logger.debug("[MaintenanceDecayDaemon] Cycle error: %s", exc)
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self._check_interval_seconds
                )
            except TimeoutError:
                pass

    def stop(self) -> None:
        """Signal the background maintenance loop to exit cleanly."""
        self._stop_event.set()


__all__ = ["MaintenanceDecayDaemon"]
