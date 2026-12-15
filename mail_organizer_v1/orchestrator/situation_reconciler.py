# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Unified Deterministic Situation Reconciler & Causal Coverage Snapshot Builder.

Consolidates project/facet `Situation` linking, omnichannel sibling card refresh, and
`PROC-D09` FSM-backed hygiene/sibling consolidation into a single orchestrator authority.
Eliminates historical-outbound poisoning (`covered_email_sits` / `matched_sit_covered_by_email`)
by delegating every fold decision to `mail_organizer_v1.domain.situation_coverage_policy`.
"""

from __future__ import annotations

from collections.abc import Collection, Sequence
from datetime import datetime, timedelta
import re
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from mail_organizer_v1.cognition.jev_question_specs import outbound_expects_counterparty_reply
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    AtomKind,
    BallInCourt,
    ChannelKind,
    CommitmentDirection,
    CommitmentStatus,
    DekScope,
    DraftStatus,
    EpistemicMode,
    EpistemicStatus,
    EventDirection,
    ManagerialMode,
    MemoryTier,
    ProjectStatus,
    RecipientAction,
    RelationshipTier,
    SituationMutationType,
    SituationStatus,
    StaffChaseStatus,
    StanceProvenance,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import (
    FACET_LABELS,
    CntRevDiffRow,
    SemanticAtomDto,
    canonicalize_slot_family_within_situation,
    extract_decimal_safe_questions,
    extract_topic_slot_facets,
    format_faceted_situation_title,
)
from mail_organizer_v1.contracts.ports import SovereignVaultPort, VaultCipherPort
from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys, is_public_webmail_domain
from mail_organizer_v1.domain.situation_coverage_policy import (
    SiblingEmailCoverageSnapshot,
    SituationCorroborationFoldInput,
    evaluate_situation_corroboration_fold,
    resolve_fsm_automated_sweep_state,
    resolve_fsm_corroboration_fold_state,
    resolve_fsm_outbound_posture_state,
)
from mail_organizer_v1.domain.thread_state_machine import (
    ThreadFsmSignal,
    advance_thread_workflow_state,
)
from mail_organizer_v1.domain.triage_decision_policy import (
    is_allowlisted_portal_console_sender,
    is_automated_or_noreply_handle,
    is_critical_actionable_alert,
)
from mail_organizer_v1.normalizers.claim_fingerprint import strip_reply_forward_wrappers
from mail_organizer_v1.orchestrator.omnichannel_synthesis_service import (
    is_automated_notification_subject,
)
from mail_organizer_v1.orchestrator.undo_hold_coordinator import (
    consolidate_duplicate_unanswered_nudges,
    resolve_superseded_sibling_threads_on_outbound,
)
from mail_organizer_v1.platform_ext.vault_pool import format_utc_iso, parse_utc_iso
from mail_organizer_v1.storage.repositories import (
    ContactAndIdentityRepo,
    ProjectAndSituationRepo,
    SemanticAtomAndFactRepo,
    SituationRecord,
    ThreadAndEventRepo,
    ThreadRecord,
    VaultProfileAndConsentRepo,
    canonicalize_handle,
)
from mail_organizer_v1.storage.vault_models import (
    ActorStanceModel,
    CommitmentModel,
    ContactModel,
    InteractionEventModel,
    SemanticAtomModel,
    SituationModel,
    StaffChaseModel,
    StagedDraftModel,
    TemporalFactModel,
    ThreadModel,
)


def extract_initiative_tokens(text_raw: str) -> tuple[str, ...]:
    """Extract normalized >=4-char initiative stem tokens from a subject or transcript line."""
    stop = {
        "review",
        "recorded",
        "call",
        "with",
        "meeting",
        "omnichannel",
        "thread",
        "update",
        "schedule",
        "timeline",
        "delivery",
        "effort",
        "hours",
        "billable",
        "milestone",
        "check",
        "internal",
        "request",
        "client",
        "regarding",
        "pending",
        "intimation",
        "submission",
        "portal",
        "reference",
        "reminder",
        "filing",
        "dear",
        "customer",
        "account",
        "credited",
        "package",
        "booked",
        "through",
        "activity",
        "from",
        "that",
        "this",
        "have",
        "will",
        "your",
        "please",
        "thanks",
        "thank",
        "priya",
        "kulkarni",
    }
    cleaned = strip_reply_forward_wrappers(text_raw or "") or (text_raw or "")
    toks: list[str] = []
    for raw_w in re.findall(r"[a-zA-Z0-9]+", cleaned.lower()):
        if len(raw_w) < 4 or raw_w in stop or raw_w.isdigit():
            continue
        if raw_w not in toks:
            toks.append(raw_w)
    return tuple(toks)


def resolve_owned_corporate_domains(
    self_aliases: Collection[str],
    owned_domains: Collection[str],
) -> set[str]:
    """Build canonical corporate domain set for distinguishing internal staff vs external clients."""
    corp_doms = {
        d.strip().lower()
        for d in owned_domains
        if d and "." in d.strip() and " " not in d.strip()
    }
    for alias in self_aliases:
        canon = canonicalize_handle(alias)
        if "@" in canon:
            dom = canon.rsplit("@", 1)[1].lower()
            if dom and not is_public_webmail_domain(dom):
                corp_doms.add(dom)
    return corp_doms


def extract_external_counterparty_keys_for_handles(
    handles: Collection[str],
    *,
    self_aliases: Collection[str],
    corp_doms: set[str],
    contact_ids: Collection[str] = (),
) -> frozenset[str]:
    """Compute canonical external counterparty keys (`org:<domain>`, `h:<email>`, `cid:<id>`).

    Internal staff handles (`@meridianadvisory.in`, owner aliases) are excluded so internal
    team forwards never masquerade as external client correspondence.
    """
    self_set = {canonicalize_handle(a) for a in self_aliases if a and a.strip()}
    keys: set[str] = set()
    for raw_h in handles:
        canon = canonicalize_handle(raw_h)
        if not canon or canon in self_set or canon.startswith("actor:"):
            continue
        if "@" in canon:
            dom = canon.rsplit("@", 1)[1].lower()
            if dom in corp_doms:
                continue
            keys.add(f"h:{canon}")
            if dom and not is_public_webmail_domain(dom):
                keys.add(f"org:{dom}")
        else:
            keys.add(f"h:{canon}")
    if keys:
        for cid in contact_ids:
            if cid:
                keys.add(f"cid:{cid}")
    return frozenset(keys)


def extract_thread_external_counterparty_keys(
    session: Session,
    contact_repo: ContactAndIdentityRepo,
    thr: ThreadRecord,
    evs: Sequence[Any],
    *,
    self_aliases: Collection[str],
    corp_doms: set[str],
) -> frozenset[str]:
    """Extract canonical external counterparty keys for an existing `ThreadRecord`."""
    handles: list[str] = []
    ext_cids: list[str] = []
    self_set = {canonicalize_handle(a) for a in self_aliases if a and a.strip()}

    ov_sh = str(thr.overlay_meta.get("sender_handle") or "").strip()
    if ov_sh and ov_sh != "counterparty@example.com":
        handles.append(ov_sh)
    for key_name in ("to_handles", "cc_handles"):
        raw_list = thr.overlay_meta.get(key_name)
        if isinstance(raw_list, list):
            for item in raw_list:
                if isinstance(item, str) and item.strip():
                    handles.append(item.strip())

    for ev in evs:
        if ev.sender_contact_id:
            cm = session.get(ContactModel, ev.sender_contact_id)
            if cm is not None:
                c_rec = contact_repo._decode_contact(cm)
                ch = canonicalize_handle(c_rec.primary_handle)
                dom = ch.rsplit("@", 1)[1].lower() if "@" in ch else ""
                if (
                    ch
                    and ch not in self_set
                    and dom not in corp_doms
                    and c_rec.relationship_tier != RelationshipTier.STAFF
                ):
                    handles.append(ch)
                    ext_cids.append(c_rec.contact_id)

    return extract_external_counterparty_keys_for_handles(
        handles,
        self_aliases=self_aliases,
        corp_doms=corp_doms,
        contact_ids=ext_cids,
    )


def build_situation_sibling_snapshots(
    session: Session,
    thr_repo: ThreadAndEventRepo,
    contact_repo: ContactAndIdentityRepo,
    *,
    situation_id: str,
    self_aliases: Collection[str],
    owned_domains: Collection[str],
) -> tuple[SiblingEmailCoverageSnapshot, ...]:
    """Build pure `SiblingEmailCoverageSnapshot` items for all `EMAIL` threads in `situation_id`."""
    corp_doms = resolve_owned_corporate_domains(self_aliases, owned_domains)
    rows = session.scalars(
        select(ThreadModel).where(
            ThreadModel.situation_id == situation_id,
            ThreadModel.channel == ChannelKind.EMAIL.value,
        )
    ).all()

    snapshots: list[SiblingEmailCoverageSnapshot] = []
    for row in rows:
        t_dto = thr_repo._decode_thread(row)
        evs = thr_repo.list_thread_events(t_dto.thread_id)
        cp_keys = extract_thread_external_counterparty_keys(
            session,
            contact_repo,
            t_dto,
            evs,
            self_aliases=self_aliases,
            corp_doms=corp_doms,
        )
        inb_utcs = [
            e.occurred_at_utc for e in evs if e.direction == EventDirection.INBOUND
        ]
        out_utcs = [
            e.occurred_at_utc
            for e in evs
            if e.direction in {EventDirection.OUTBOUND, EventDirection.SMB_ECHO}
        ]
        latest_inb = max(inb_utcs) if inb_utcs else None
        # Outbound events only count as external client replies when the thread actually involves
        # an external counterparty (not an internal-only `[Internal Check]` or staff forward).
        is_internal_check = "[internal check]" in (t_dto.subject or "").lower()
        latest_ext_out = (
            max(out_utcs) if (out_utcs and cp_keys and not is_internal_check) else None
        )
        sup_raw = t_dto.overlay_meta.get("superseded_by_thread_id")
        sup_tid = str(sup_raw).strip() if isinstance(sup_raw, str) and sup_raw.strip() else None

        snapshots.append(
            SiblingEmailCoverageSnapshot(
                thread_id=t_dto.thread_id,
                ui_zone=t_dto.ui_zone,
                workflow_state=t_dto.workflow_state,
                counterparty_keys=cp_keys,
                latest_inbound_utc=latest_inb,
                latest_external_outbound_utc=latest_ext_out,
                superseded_by_thread_id=sup_tid,
            )
        )
    return tuple(snapshots)


def refresh_sibling_email_cards_in_session(
    session: Session,
    cipher: VaultCipherPort,
    keys: UnlockedVaultKeys,
    *,
    situation_id: str,
    exclude_thread_id: str,
    cnt_rev_rows: Sequence[CntRevDiffRow],
    source_channel: ChannelKind,
    now_utc: datetime,
    source_body_text: str = "",
    source_occurred_at_utc: datetime | None = None,
    self_aliases: Sequence[str] = (),
    clock: ClockPort | None = None,
) -> None:
    """Propagate newly linked WA/Call/Meeting `cnt_rev_rows` & counterparty promises onto sibling emails."""
    clk = clock if clock is not None else SystemUtcClock()
    promise_re = re.compile(
        r"\b(?:I(?:'ll|’ll|\s+will)|we(?:'ll|’ll|\s+will))\s+"
        r"(?:send|share|email|forward|submit|deliver|upload|get\s+that(?:\s+over)?)\b",
        re.IGNORECASE,
    )
    alias_tokens = {
        canonicalize_handle(a).partition("@")[0].replace(".", " ").casefold()
        for a in self_aliases
        if a and a.strip()
    }
    thr_repo = ThreadAndEventRepo(session, cipher, keys, clock=clk)
    sib_models = session.scalars(
        select(ThreadModel).where(
            ThreadModel.situation_id == situation_id,
            ThreadModel.channel == ChannelKind.EMAIL.value,
            ThreadModel.thread_id != exclude_thread_id,
        )
    ).all()
    badge_note = f"[{source_channel.value} context linked]"
    for sib_m in sib_models:
        sib = thr_repo.get_thread_by_id(sib_m.thread_id)
        if sib is None:
            continue
        merged_rows = cnt_rev_rows if cnt_rev_rows else sib.cnt_rev_rows
        curr_sum = sib.card_summary or sib.subject
        upd_summary = (
            curr_sum if badge_note in curr_sum else f"{curr_sum} {badge_note}".strip()
        )
        eff_ball = sib.ball_in_court
        eff_banner = sib.loss_aversion_banner
        if source_body_text and source_occurred_at_utc is not None:
            sib_evs = thr_repo.list_thread_events(sib.thread_id)
            latest_sib_utc = max((e.occurred_at_utc for e in sib_evs), default=None)
            if latest_sib_utc is None or source_occurred_at_utc > latest_sib_utc:
                cp_name = str(sib.overlay_meta.get("sender_display_name") or "").strip()
                cp_handle = str(sib.overlay_meta.get("sender_handle") or "").strip()
                cp_first = cp_name.split()[0].casefold() if cp_name else ""
                cp_local = (
                    cp_handle.partition("@")[0].replace(".", " ").casefold()
                    if "@" in cp_handle
                    else ""
                )
                matched_cp_promise = ""
                for raw_ln in source_body_text.splitlines():
                    ln = raw_ln.strip()
                    if ":" not in ln:
                        continue
                    spk_raw, _, utt_raw = ln.partition(":")
                    spk_low = spk_raw.strip().casefold()
                    is_owner = spk_low in {"you", "owner"} or any(
                        at and at in spk_low for at in alias_tokens if len(at) >= 3
                    )
                    is_cp = not is_owner and (
                        (cp_first and len(cp_first) >= 3 and cp_first in spk_low)
                        or (cp_local and len(cp_local) >= 3 and cp_local in spk_low)
                    )
                    if is_cp and promise_re.search(utt_raw):
                        matched_cp_promise = utt_raw.strip().lstrip("-— ")
                if matched_cp_promise:
                    eff_ball = BallInCourt.COUNTERPARTY
                    disp_cp = cp_name or cp_handle or "Counterparty"
                    eff_banner = eff_banner or (
                        f"Waiting on {disp_cp} ({source_channel.value.replace('_', ' ').title()}): "
                        f"\"{matched_cp_promise[:120]}\""
                    )
        thr_repo.upsert_thread(
            external_thread_id=sib.external_thread_id or f"ext:{sib.thread_id}",
            channel=sib.channel,
            dek_scope=sib.dek_scope,
            ui_zone=sib.ui_zone,
            workflow_state=sib.workflow_state,
            recipient_action=sib.recipient_action,
            urgency_tier=sib.urgency_tier,
            subject=sib.subject,
            project_id=sib.project_id,
            situation_id=sib.situation_id,
            managerial_mode=sib.managerial_mode,
            ball_in_court=eff_ball,
            pre_t0_bucket=sib.pre_t0_bucket,
            is_bcc_recipient=sib.is_bcc_recipient,
            allow_one_tap_approve=sib.allow_one_tap_approve,
            sla_due_utc=sib.sla_due_utc,
            resurface_at_utc=sib.resurface_at_utc,
            desktop_staged_slot_utc=sib.desktop_staged_slot_utc,
            card_summary=upd_summary[:240],
            precomputed_diff=sib.precomputed_diff,
            cnt_rev_rows=merged_rows,
            loss_aversion_banner=eff_banner,
            overlay_meta=sib.overlay_meta,
            thread_id=sib.thread_id,
            now_utc=now_utc,
        )


class DeterministicSituationReconciler:
    """Zero-LLM project/facet `Situation` linker and causal FSM-governed vault reconciler."""

    def __init__(
        self,
        *,
        vault_pool: SovereignVaultPort,
        cipher: VaultCipherPort,
        reconciled_users: set[tuple[str, int]],
        clock: ClockPort | None = None,
    ) -> None:
        self._vault_pool = vault_pool
        self._cipher = cipher
        self._reconciled_users = reconciled_users
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()

    async def reconcile_user_situations_zero_llm(
        self,
        tenant_id: str,
        user_id: int,
    ) -> int:
        """Link historical email, meeting, call & WhatsApp turns into `(Project, Facet)` `Situation`s (`0` LLM)."""
        clean_tid = tenant_id.strip()
        uid = int(user_id)
        now_utc = self._clock.now_utc()
        linked_count = 0

        async with self._vault_pool.acquire_user_session(
            clean_tid, uid, write=True
        ) as handle:
            session: Session = handle.session
            keys: UnlockedVaultKeys = getattr(handle, "keys")
            proj_repo = ProjectAndSituationRepo(
                session, self._cipher, keys, clock=self._clock
            )
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            atom_repo = SemanticAtomAndFactRepo(
                session, self._cipher, keys, clock=self._clock
            )
            contact_repo = ContactAndIdentityRepo(
                session, self._cipher, keys, clock=self._clock
            )

            all_threads = thr_repo.list_threads_by_zone()
            if not all_threads:
                self._reconciled_users.add((clean_tid, uid))
                return 0

            # 1. Consolidate existing project-level Situations sharing >= 2 initiative tokens
            initiatives: list[tuple[frozenset[str], SituationRecord]] = []
            duplicate_sit_merges: dict[str, str] = {}
            all_sit_rows = session.scalars(
                select(SituationModel).order_by(SituationModel.last_activity_utc.desc())
            ).all()
            for sit_row in all_sit_rows:
                if sit_row.dek_scope == DekScope.PERSONAL.value and keys.dek_personal is None:
                    continue
                sit_rec = proj_repo.get_situation(sit_row.situation_id)
                if sit_rec is None:
                    continue
                low_stitle = sit_rec.canonical_title.strip().lower()
                if (
                    sit_rec.canonical_title in {"Omnichannel Thread", "(no subject)"}
                    or sit_rec.canonical_title.startswith("Recorded Call with ")
                    or is_automated_notification_subject(sit_rec.canonical_title)
                    or low_stitle.startswith(("alert ", "notice "))
                ):
                    continue
                base_title = sit_rec.canonical_title.split(" — ", 1)[0].strip()
                toks = frozenset(extract_initiative_tokens(base_title))
                if len(toks) < 2:
                    continue
                existing_idx = next(
                    (
                        idx
                        for idx, (t_set, _) in enumerate(initiatives)
                        if len(t_set & toks) >= 2
                    ),
                    None,
                )
                if existing_idx is None:
                    initiatives.append((toks, sit_rec))
                else:
                    ex_toks, ex_sit = initiatives[existing_idx]
                    initiatives[existing_idx] = (ex_toks | toks, ex_sit)
                    if (
                        sit_rec.situation_id != ex_sit.situation_id
                        and " — " not in sit_rec.canonical_title
                    ):
                        duplicate_sit_merges[sit_rec.situation_id] = ex_sit.situation_id

            for dup_sid, canon_sid in duplicate_sit_merges.items():
                for t_m in session.scalars(
                    select(ThreadModel).where(ThreadModel.situation_id == dup_sid)
                ).all():
                    t_m.situation_id = canon_sid
                    linked_count += 1
                for ev_m in session.scalars(
                    select(InteractionEventModel).where(
                        InteractionEventModel.situation_id == dup_sid
                    )
                ).all():
                    ev_m.situation_id = canon_sid
                for st_m in session.scalars(
                    select(ActorStanceModel).where(ActorStanceModel.situation_id == dup_sid)
                ).all():
                    st_m.situation_id = canon_sid
                for at_m in session.scalars(
                    select(SemanticAtomModel).where(SemanticAtomModel.situation_id == dup_sid)
                ).all():
                    at_m.situation_id = canon_sid
                for cm_m in session.scalars(
                    select(CommitmentModel).where(CommitmentModel.situation_id == dup_sid)
                ).all():
                    cm_m.situation_id = canon_sid
                for tf_m in session.scalars(
                    select(TemporalFactModel).where(TemporalFactModel.situation_id == dup_sid)
                ).all():
                    tf_m.situation_id = canon_sid
            session.flush()

            stem_groups: dict[tuple[str, ...], list[ThreadRecord]] = {}
            for thr in all_threads:
                ov_sender = str(thr.overlay_meta.get("sender_handle") or "")
                if (
                    thr.channel != ChannelKind.EMAIL
                    or is_automated_notification_subject(thr.subject, ov_sender)
                    or (
                        bool(ov_sender)
                        and (
                            is_automated_or_noreply_handle(ov_sender)
                            or is_allowlisted_portal_console_sender(ov_sender, thr.subject)
                        )
                    )
                ):
                    continue
                t_toks = extract_initiative_tokens(thr.subject)
                if len(t_toks) >= 2:
                    prefix = t_toks[: min(3, len(t_toks))]
                    stem_groups.setdefault(prefix, []).append(thr)

            for stem_toks, group_thrs in stem_groups.items():
                stem_set = frozenset(stem_toks)
                if any(len(stem_set & ex_t) >= 2 for ex_t, _ in initiatives):
                    continue
                if len(group_thrs) >= 2:
                    title_clean = " ".join(w.title() for w in stem_toks)
                    new_sit = proj_repo.create_or_update_situation(
                        canonical_title=title_clean,
                        dek_scope=DekScope.WORK,
                        project_id=group_thrs[0].project_id,
                        sources_badge=(ChannelKind.EMAIL.value,),
                        last_activity_utc=now_utc,
                    )
                    initiatives.append((stem_set, new_sit))

            init_projects: dict[str, str] = {}
            init_clean_titles: dict[str, str] = {}
            for _init_toks, base_sit in initiatives:
                raw_bt = base_sit.canonical_title.split(" — ", 1)[0].strip()
                clean_bt = strip_reply_forward_wrappers(raw_bt) or raw_bt
                clean_bt = (
                    re.sub(
                        r"\s*[-–:]\s*(?:billable\s+effort|milestone\s+fee(?:\s+review)?|sow\s+review|schedule|effort|hours)\s*$",
                        "",
                        clean_bt,
                        flags=re.IGNORECASE,
                    ).strip()
                    or clean_bt
                )
                init_clean_titles[base_sit.situation_id] = clean_bt
                if base_sit.project_id:
                    init_projects[base_sit.situation_id] = base_sit.project_id
                else:
                    p_rec = proj_repo.upsert_project(
                        project_name=clean_bt,
                        dek_scope=base_sit.dek_scope,
                        status=ProjectStatus.ACTIVE,
                        memory_tier=MemoryTier.HOT_ACTIVE,
                        now_utc=now_utc,
                    )
                    init_projects[base_sit.situation_id] = p_rec.project_id
                    base_sit_row = session.get(SituationModel, base_sit.situation_id)
                    if base_sit_row is not None:
                        base_sit_row.project_id = p_rec.project_id

            def _match_best_initiative(
                doc_toks: frozenset[str], *, min_overlap: int = 2
            ) -> SituationRecord | None:
                if not doc_toks:
                    return None
                best_s: SituationRecord | None = None
                best_ov = 0
                ties = 0
                for init_toks, cand_sit in initiatives:
                    ov = len(doc_toks & init_toks)
                    if ov > best_ov:
                        best_ov = ov
                        best_s = cand_sit
                        ties = 1
                    elif ov == best_ov and ov > 0:
                        ties += 1
                if best_ov >= min_overlap:
                    return best_s
                if best_ov == 1 and min_overlap <= 1 and ties == 1:
                    return best_s
                return None

            inbound_email_facets_by_init: dict[str, list[str]] = {}
            org_domains_by_init_facet: dict[tuple[str, str], set[str]] = {}
            contact_ids_by_init_facet: dict[tuple[str, str], set[str]] = {}
            display_names_by_init_facet: dict[tuple[str, str], set[str]] = {}

            manual_note_ev_ids = set(
                session.scalars(
                    select(SemanticAtomModel.source_event_id).where(
                        SemanticAtomModel.atom_kind == AtomKind.MANUAL_NOTE.value
                    )
                ).all()
            )

            decoded_threads: list[tuple[ThreadModel, ThreadRecord, list[Any]]] = []
            for thr_row in session.scalars(select(ThreadModel)).all():
                if thr_row.dek_scope == DekScope.PERSONAL.value and keys.dek_personal is None:
                    continue
                thr = thr_repo._decode_thread(thr_row)
                evs = thr_repo.list_thread_events(thr.thread_id)
                decoded_threads.append((thr_row, thr, evs))

                # Hygiene 1 (FSM-governed): Automated system notices -> AUTO_SWEPT / SWEPT
                ev_sender_h = ""
                if evs and evs[-1].sender_contact_id:
                    sc_rec = contact_repo.get_by_id(evs[-1].sender_contact_id)
                    if sc_rec is not None:
                        ev_sender_h = sc_rec.primary_handle
                if not ev_sender_h:
                    ev_sender_h = str(thr.overlay_meta.get("sender_handle") or "")
                latest_ev_text = (
                    (evs[-1].normalized_text or evs[-1].raw_body or "") if evs else ""
                )
                is_crit_alert = is_critical_actionable_alert(
                    thr.subject, latest_ev_text, sender_handle=ev_sender_h
                )
                if (
                    thr.channel == ChannelKind.EMAIL
                    and thr_row.ui_zone == UiZone.AUTO_SWEPT.value
                    and thr_row.recipient_action
                    not in {
                        RecipientAction.ARCHIVE_IGNORE.value,
                        RecipientAction.READ_KEEP_REF.value,
                    }
                    and not thr.overlay_meta.get("cleared_by_owner")
                    and not thr.overlay_meta.get("series_superseded_by")
                    and not thr.overlay_meta.get("superseded_by_thread_id")
                    and not thr.overlay_meta.get("resolved_by_sibling_thread_id")
                    and is_crit_alert
                ):
                    cleaned_meta = dict(thr.overlay_meta)
                    cleaned_meta.pop("manual_resolved", None)
                    is_portal_or_auto = bool(
                        ev_sender_h
                        and (
                            is_automated_or_noreply_handle(ev_sender_h)
                            or is_allowlisted_portal_console_sender(
                                ev_sender_h, thr.subject, latest_ev_text
                            )
                        )
                    )
                    if is_portal_or_auto:
                        cleaned_meta["draft_eligible"] = False
                    ov_ext = str(cleaned_meta.get("external_thread_id") or "").strip()
                    eff_ext_id = (
                        thr.external_thread_id
                        or (ov_ext if ov_ext and ov_ext != "None" else "")
                        or f"ext:{thr.thread_id}"
                    )
                    thr_row.overlay_meta_enc = None
                    thr = thr_repo.upsert_thread(
                        external_thread_id=eff_ext_id,
                        channel=thr.channel,
                        dek_scope=thr.dek_scope,
                        ui_zone=UiZone.ACTION_QUEUE,
                        workflow_state=ThreadWorkflowState.NEEDS_DECISION,
                        recipient_action=thr.recipient_action,
                        urgency_tier=UrgencyTier.HIGH,
                        subject=thr.subject,
                        project_id=thr.project_id,
                        situation_id=thr.situation_id,
                        managerial_mode=thr.managerial_mode,
                        ball_in_court=BallInCourt.USER,
                        pre_t0_bucket=thr.pre_t0_bucket,
                        is_bcc_recipient=thr.is_bcc_recipient,
                        allow_one_tap_approve=(
                            False if is_portal_or_auto else thr.allow_one_tap_approve
                        ),
                        sla_due_utc=thr.sla_due_utc,
                        resurface_at_utc=thr.resurface_at_utc,
                        desktop_staged_slot_utc=thr.desktop_staged_slot_utc,
                        card_summary=thr.card_summary,
                        precomputed_diff=thr.precomputed_diff,
                        cnt_rev_rows=thr.cnt_rev_rows,
                        loss_aversion_banner=thr.loss_aversion_banner,
                        overlay_meta=cleaned_meta,
                        thread_id=thr.thread_id,
                        now_utc=thr.updated_at_utc,
                    )
                    decoded_threads[-1] = (thr_row, thr, evs)
                    linked_count += 1

                if (
                    thr.channel == ChannelKind.EMAIL
                    and is_automated_notification_subject(thr.subject, ev_sender_h)
                    and not is_crit_alert
                ):
                    if thr_row.ui_zone != UiZone.AUTO_SWEPT.value:
                        fsm_sw = resolve_fsm_automated_sweep_state(
                            thr.workflow_state, channel=thr.channel
                        )
                        thr_row.ui_zone = fsm_sw.ui_zone.value
                        thr_row.workflow_state = fsm_sw.next_state.value
                        thr_row.ball_in_court = fsm_sw.ball_in_court.value
                        thr_row.situation_id = None
                        thr_row.project_id = None
                    continue

                # Hygiene 2 (FSM-governed): Verified superseded siblings & owner-last-sent EMAIL threads
                if thr.channel == ChannelKind.EMAIL and (
                    thr.overlay_meta.get("superseded_by_thread_id")
                    or thr.overlay_meta.get("resolved_by_sibling_thread_id")
                ):
                    fsm_sup = resolve_fsm_corroboration_fold_state(
                        thr.workflow_state,
                        channel=thr.channel,
                        managerial_mode=thr.managerial_mode,
                    )
                    thr_row.ui_zone = fsm_sup.ui_zone.value
                    thr_row.workflow_state = fsm_sup.next_state.value
                    thr_row.ball_in_court = fsm_sup.ball_in_court.value
                elif (
                    thr.channel == ChannelKind.EMAIL
                    and (
                        real_email_evs := [
                            e for e in evs if e.event_id not in manual_note_ev_ids
                        ]
                    )
                    and real_email_evs[-1].direction
                    in {EventDirection.OUTBOUND, EventDirection.SMB_ECHO}
                ):
                    has_active_draft = (
                        session.scalar(
                            select(StagedDraftModel.draft_id)
                            .where(
                                StagedDraftModel.thread_id == thr.thread_id,
                                StagedDraftModel.status.in_(
                                    (DraftStatus.STAGED.value, DraftStatus.UNDO_HOLD.value)
                                ),
                            )
                            .limit(1)
                        )
                        is not None
                    )
                    if not has_active_draft:
                        has_waiting_cmt = (
                            session.scalar(
                                select(CommitmentModel.commitment_id)
                                .where(
                                    CommitmentModel.thread_id == thr.thread_id,
                                    CommitmentModel.direction.in_(
                                        (
                                            CommitmentDirection.OWED_TO_ME.value,
                                            CommitmentDirection.DELEGATED_WATCHING.value,
                                        )
                                    ),
                                    CommitmentModel.status.in_(
                                        (
                                            CommitmentStatus.COMMITTED.value,
                                            CommitmentStatus.REQUESTED.value,
                                            CommitmentStatus.PARTIAL_OPEN.value,
                                        )
                                    ),
                                )
                                .limit(1)
                            )
                            is not None
                        )
                        expects_rep = has_waiting_cmt or outbound_expects_counterparty_reply(
                            real_email_evs[-1].normalized_text
                        )
                        fsm_out = resolve_fsm_outbound_posture_state(
                            thr.workflow_state,
                            channel=thr.channel,
                            expects_counterparty_reply=expects_rep,
                        )
                        thr_row.ui_zone = fsm_out.ui_zone.value
                        thr_row.workflow_state = fsm_out.next_state.value
                        thr_row.ball_in_court = fsm_out.ball_in_court.value

                # Hygiene 3 (FSM-governed): Standalone Call / Meeting / WA transcripts without open staff chase
                if (
                    thr.channel
                    in {
                        ChannelKind.VOICE_CALL,
                        ChannelKind.MEETING_AUDIO,
                        ChannelKind.WHATSAPP,
                        ChannelKind.WHATSAPP_ZIP,
                    }
                    and thr.pre_t0_bucket is None
                ):
                    has_open_chase = (
                        session.scalar(
                            select(StaffChaseModel.chase_id)
                            .where(
                                StaffChaseModel.thread_id == thr.thread_id,
                                StaffChaseModel.status.in_(
                                    (
                                        StaffChaseStatus.STAGED_AWAITING_TAP.value,
                                        StaffChaseStatus.PENDING_REPLY.value,
                                        StaffChaseStatus.AMOUNT_MISMATCH_HOLD.value,
                                        StaffChaseStatus.AMBIGUOUS_DISAMBIG.value,
                                    )
                                ),
                            )
                            .limit(1)
                        )
                        is not None
                    )
                    if not has_open_chase:
                        fsm_ne = resolve_fsm_corroboration_fold_state(
                            thr.workflow_state,
                            channel=thr.channel,
                            managerial_mode=ManagerialMode.NONE,
                        )
                        thr_row.ui_zone = fsm_ne.ui_zone.value
                        thr_row.workflow_state = fsm_ne.next_state.value
                        thr_row.ball_in_court = fsm_ne.ball_in_court.value

                if thr.channel == ChannelKind.EMAIL and evs:
                    comb_e = (
                        thr.subject
                        + " "
                        + " ".join(e.normalized_text[:400] for e in evs[-2:])
                    )
                    matched_init = _match_best_initiative(
                        frozenset(extract_initiative_tokens(comb_e)), min_overlap=2
                    )
                    if matched_init is not None:
                        p_facet = extract_topic_slot_facets(
                            thr.subject,
                            evs[-1].normalized_text,
                        )[0]
                        if (
                            any(e.direction == EventDirection.INBOUND for e in evs)
                            and p_facet != "general_alignment"
                        ):
                            flist = inbound_email_facets_by_init.setdefault(
                                matched_init.situation_id, []
                            )
                            if p_facet not in flist:
                                flist.append(p_facet)
                        for e in evs:
                            if e.sender_contact_id:
                                contact_ids_by_init_facet.setdefault(
                                    (matched_init.situation_id, p_facet), set()
                                ).add(e.sender_contact_id)
                                cm_obj = session.get(ContactModel, e.sender_contact_id)
                                if cm_obj is not None:
                                    if cm_obj.org_domain_hmac:
                                        org_domains_by_init_facet.setdefault(
                                            (matched_init.situation_id, p_facet), set()
                                        ).add(cm_obj.org_domain_hmac)
                                    c_rec = contact_repo._decode_contact(cm_obj)
                                    if c_rec.display_name.strip():
                                        display_names_by_init_facet.setdefault(
                                            (matched_init.situation_id, p_facet), set()
                                        ).add(" ".join(c_rec.display_name.split()).casefold())

            faceted_sit_map: dict[tuple[str, str], SituationRecord] = {}
            all_managed_sits: dict[str, SituationRecord] = {
                s.situation_id: s for _, s in initiatives
            }
            for _, base_sit in initiatives:
                b_sid = base_sit.situation_id
                proj_id = init_projects[b_sid]
                proj_title = init_clean_titles[b_sid]
                existing_proj_sits = [
                    proj_repo.get_situation(sr.situation_id)
                    for sr in session.scalars(
                        select(SituationModel).where(SituationModel.project_id == proj_id)
                    ).all()
                ]
                valid_proj_sits = [ps for ps in existing_proj_sits if ps is not None]
                exp_facets = list(inbound_email_facets_by_init.get(b_sid, []))
                for ps_existing in valid_proj_sits:
                    all_managed_sits[ps_existing.situation_id] = ps_existing
                    for anc_k in ps_existing.anchor_entities:
                        if (
                            anc_k in FACET_LABELS
                            and anc_k != "general_alignment"
                            and anc_k not in exp_facets
                        ):
                            exp_facets.append(anc_k)
                if len(exp_facets) < 2:
                    faceted_sit_map[(b_sid, "general_alignment")] = base_sit
                    for f_only in exp_facets:
                        faceted_sit_map[(b_sid, f_only)] = base_sit
                else:
                    for idx_f, facet_key in enumerate(exp_facets):
                        target_title = format_faceted_situation_title(proj_title, facet_key)
                        found_f_sit = next(
                            (
                                ps
                                for ps in valid_proj_sits
                                if facet_key in ps.anchor_entities
                                or ps.canonical_title.casefold() == target_title.casefold()
                            ),
                            None,
                        )
                        if found_f_sit is None and idx_f == 0:
                            found_f_sit = proj_repo.create_or_update_situation(
                                canonical_title=target_title,
                                dek_scope=base_sit.dek_scope,
                                status=base_sit.status,
                                project_id=proj_id,
                                anchor_entities=(*base_sit.anchor_entities, facet_key),
                                indep_corroboration_count=base_sit.indep_corroboration_count,
                                sources_badge=base_sit.sources_badge,
                                situation_id=b_sid,
                                last_activity_utc=now_utc,
                            )
                        elif found_f_sit is None:
                            found_f_sit = proj_repo.create_or_update_situation(
                                canonical_title=target_title,
                                dek_scope=base_sit.dek_scope,
                                status=SituationStatus.ACTIVE,
                                project_id=proj_id,
                                anchor_entities=(facet_key,),
                                indep_corroboration_count=1,
                                sources_badge=(ChannelKind.EMAIL.value,),
                                last_activity_utc=now_utc,
                            )
                        faceted_sit_map[(b_sid, facet_key)] = found_f_sit
                        all_managed_sits[found_f_sit.situation_id] = found_f_sit
                    faceted_sit_map[(b_sid, "general_alignment")] = faceted_sit_map[
                        (b_sid, exp_facets[0])
                    ]

            def _resolve_faceted_sit(
                base_sit: SituationRecord, facet_key: str
            ) -> SituationRecord:
                return (
                    faceted_sit_map.get((base_sit.situation_id, facet_key))
                    or faceted_sit_map.get((base_sit.situation_id, "general_alignment"))
                    or base_sit
                )

            channels_by_sit: dict[str, set[str]] = {
                sid_k: set(s_obj.sources_badge)
                for sid_k, s_obj in all_managed_sits.items()
            }

            # 2. Bind threads, disentangle 1:1 WhatsApp per message, and link client-org Calls/Meetings
            for thr_row, thr, evs in decoded_threads:
                if not initiatives or thr_row.ui_zone == UiZone.AUTO_SWEPT.value:
                    continue

                if thr.channel in {ChannelKind.WHATSAPP, ChannelKind.WHATSAPP_ZIP}:
                    prev_ev_sit: SituationRecord | None = None
                    prev_ev_proj: str | None = None
                    prev_ev_ts: datetime | None = None
                    last_wa_sit: SituationRecord | None = None
                    last_wa_proj: str | None = None
                    for ev in evs:
                        ev_toks = frozenset(extract_initiative_tokens(ev.normalized_text))
                        base_init = _match_best_initiative(ev_toks, min_overlap=1)
                        matched_ev_sit: SituationRecord | None = None
                        matched_ev_proj: str | None = None
                        if base_init is not None:
                            ev_facet = extract_topic_slot_facets("", ev.normalized_text)[0]
                            matched_ev_sit = _resolve_faceted_sit(base_init, ev_facet)
                            matched_ev_proj = init_projects.get(base_init.situation_id)
                        elif (
                            len(ev_toks) <= 1
                            and prev_ev_sit is not None
                            and prev_ev_ts is not None
                            and abs((ev.occurred_at_utc - prev_ev_ts).total_seconds()) <= 600.0
                        ):
                            matched_ev_sit = prev_ev_sit
                            matched_ev_proj = prev_ev_proj

                        ev_db_row = session.get(InteractionEventModel, ev.event_id)
                        if ev_db_row is not None:
                            target_ev_sid = (
                                matched_ev_sit.situation_id
                                if matched_ev_sit is not None
                                else None
                            )
                            if ev_db_row.situation_id != target_ev_sid:
                                ev_db_row.situation_id = target_ev_sid
                                linked_count += 1
                            if matched_ev_proj is not None:
                                ev_db_row.project_id = matched_ev_proj
                        if matched_ev_sit is not None:
                            channels_by_sit.setdefault(
                                matched_ev_sit.situation_id, set()
                            ).add(thr.channel.value)
                            prev_ev_sit = matched_ev_sit
                            prev_ev_proj = matched_ev_proj
                            prev_ev_ts = ev.occurred_at_utc
                            last_wa_sit = matched_ev_sit
                            last_wa_proj = matched_ev_proj
                    if last_wa_sit is not None:
                        thr_row.situation_id = last_wa_sit.situation_id
                    if last_wa_proj is not None:
                        thr_row.project_id = last_wa_proj
                    continue

                combined_text = thr.subject + " " + " ".join(
                    f"{e.recap_highlights or ''} {e.normalized_text[:4000]}".strip()
                    for e in evs[-4:]
                )
                doc_toks = frozenset(extract_initiative_tokens(combined_text))
                matched_base_sit: SituationRecord | None = _match_best_initiative(
                    doc_toks, min_overlap=2
                )
                doc_facet = extract_topic_slot_facets(
                    thr.subject,
                    " ".join(
                        f"{e.recap_highlights or ''} {e.normalized_text[:4000]}".strip()
                        for e in evs[-2:]
                    ),
                )[0]

                if (
                    matched_base_sit is None
                    and thr.channel in {ChannelKind.VOICE_CALL, ChannelKind.MEETING_AUDIO}
                    and evs
                ):
                    caller_cid = evs[-1].sender_contact_id
                    caller_org = None
                    caller_name = ""
                    if caller_cid:
                        c_m = session.get(ContactModel, caller_cid)
                        if c_m is not None:
                            caller_org = c_m.org_domain_hmac
                            c_rec_call = contact_repo._decode_contact(c_m)
                            if c_rec_call.display_name.strip():
                                caller_name = (
                                    " ".join(c_rec_call.display_name.split()).casefold()
                                )
                    cand_inits: list[SituationRecord] = []
                    for _, i_sit in initiatives:
                        i_sid = i_sit.situation_id
                        if caller_cid and caller_cid in contact_ids_by_init_facet.get(
                            (i_sid, doc_facet), set()
                        ):
                            cand_inits.append(i_sit)
                    if not cand_inits and caller_name:
                        for _, i_sit in initiatives:
                            if caller_name in display_names_by_init_facet.get(
                                (i_sit.situation_id, doc_facet), set()
                            ):
                                cand_inits.append(i_sit)
                    if not cand_inits and caller_org:
                        for _, i_sit in initiatives:
                            if caller_org in org_domains_by_init_facet.get(
                                (i_sit.situation_id, doc_facet), set()
                            ):
                                cand_inits.append(i_sit)
                    if len(cand_inits) == 1:
                        matched_base_sit = cand_inits[0]

                if matched_base_sit is None:
                    continue

                best_sit = _resolve_faceted_sit(matched_base_sit, doc_facet)
                target_proj_id = init_projects.get(matched_base_sit.situation_id)
                if thr_row.situation_id and target_proj_id:
                    curr_s_rec = proj_repo.get_situation(thr_row.situation_id)
                    if (
                        curr_s_rec is not None
                        and curr_s_rec.project_id == target_proj_id
                        and " — " in curr_s_rec.canonical_title
                        and curr_s_rec.canonical_title.split(" — ", 1)[1].strip()
                        not in set(FACET_LABELS.values())
                    ):
                        best_sit = curr_s_rec
                        all_managed_sits[curr_s_rec.situation_id] = curr_s_rec
                channels_by_sit.setdefault(best_sit.situation_id, set()).add(
                    thr.channel.value
                )
                if (
                    thr_row.situation_id != best_sit.situation_id
                    or thr_row.project_id != target_proj_id
                ):
                    thr_row.situation_id = best_sit.situation_id
                    if target_proj_id is not None:
                        thr_row.project_id = target_proj_id
                    linked_count += 1
                for ev in evs:
                    ev_link_row = session.get(InteractionEventModel, ev.event_id)
                    if ev_link_row is not None:
                        ev_link_row.situation_id = best_sit.situation_id
                        if target_proj_id is not None:
                            ev_link_row.project_id = target_proj_id

            session.flush()

            # 3. Route SemanticAtomModel & CommitmentModel to `(Project, AtomFacet)` & close stale co-active slot atoms
            proj_to_init_sid = {v_pid: k_sid for k_sid, v_pid in init_projects.items()}
            active_atom_rows = session.scalars(
                select(SemanticAtomModel).where(SemanticAtomModel.valid_until_utc.is_(None))
            ).all()
            atoms_by_sit_slot: dict[
                tuple[str, str], list[tuple[SemanticAtomModel, SemanticAtomDto]]
            ] = {}
            for a_row in active_atom_rows:
                if a_row.dek_scope == DekScope.PERSONAL.value and keys.dek_personal is None:
                    continue
                a_dto = atom_repo._decode_atom(a_row)
                if a_dto.entity_slot_key.startswith("boot:"):
                    a_row.valid_until_utc = a_row.valid_from_utc
                    a_row.expired_at_utc = a_row.valid_from_utc
                    continue
                src_ev = session.get(InteractionEventModel, a_row.source_event_id)
                if src_ev is not None:
                    eff_pid = src_ev.project_id or a_row.project_id
                    if eff_pid is not None and a_row.project_id != eff_pid:
                        a_row.project_id = eff_pid
                    target_atom_sid = src_ev.situation_id
                    if eff_pid is not None and eff_pid in proj_to_init_sid:
                        init_sid_for_atom = proj_to_init_sid[eff_pid]
                        atom_facet = extract_topic_slot_facets(
                            a_dto.entity_slot_key.replace("_", " ").replace(".", " "),
                            f"{a_dto.rev_current_value} {a_dto.evidence_quote_span}",
                        )[0]
                        base_for_atom = all_managed_sits.get(init_sid_for_atom)
                        if base_for_atom is not None and atom_facet != "general_alignment":
                            target_atom_sid = _resolve_faceted_sit(
                                base_for_atom, atom_facet
                            ).situation_id
                    if target_atom_sid is not None and target_atom_sid != a_row.situation_id:
                        a_row.situation_id = target_atom_sid
                        session.execute(
                            update(CommitmentModel)
                            .where(CommitmentModel.atom_id == a_row.atom_id)
                            .values(situation_id=target_atom_sid, project_id=eff_pid)
                        )
                if a_row.situation_id and not a_dto.entity_slot_key.startswith("cmt_slot:"):
                    fam_key = canonicalize_slot_family_within_situation(
                        a_dto.entity_slot_key
                    )
                    atoms_by_sit_slot.setdefault((a_row.situation_id, fam_key), []).append(
                        (a_row, a_dto)
                    )

            for (_sid, _fam), pair_list in atoms_by_sit_slot.items():
                if len(pair_list) <= 1:
                    continue
                auth_pairs = [
                    p
                    for p in pair_list
                    if p[1].epistemic_status == EpistemicStatus.AUTHORITATIVE
                ]
                if auth_pairs:
                    newest_auth = max(
                        auth_pairs, key=lambda p: (p[1].valid_from_utc, p[1].atom_id)
                    )
                    close_iso = newest_auth[0].valid_from_utc
                    for r_other, d_other in pair_list:
                        if r_other.atom_id == newest_auth[0].atom_id:
                            continue
                        if (
                            d_other.epistemic_status == EpistemicStatus.AUTHORITATIVE
                            or d_other.valid_from_utc < newest_auth[1].valid_from_utc
                        ):
                            r_other.valid_until_utc = close_iso
                            r_other.expired_at_utc = close_iso
                else:
                    newest_prop = max(
                        pair_list, key=lambda p: (p[1].valid_from_utc, p[1].atom_id)
                    )
                    close_iso = newest_prop[0].valid_from_utc
                    for r_other, d_other in pair_list:
                        if (
                            r_other.atom_id != newest_prop[0].atom_id
                            and d_other.valid_from_utc < newest_prop[1].valid_from_utc
                        ):
                            r_other.valid_until_utc = close_iso
                            r_other.expired_at_utc = close_iso

            # 4. Deduplicate stacked/paraphrased `mo2_actor_stances`
            all_stance_rows = session.scalars(
                select(ActorStanceModel).order_by(
                    ActorStanceModel.situation_id.asc(),
                    ActorStanceModel.asserted_at_utc.asc(),
                    ActorStanceModel.stance_id.asc(),
                )
            ).all()
            seen_stance_ts: dict[tuple[str, str, str, str], ActorStanceModel] = {}
            seen_stance_norm: set[tuple[str, str, str, str]] = set()
            for st_row in all_stance_rows:
                sit_parent = session.get(SituationModel, st_row.situation_id)
                if sit_parent is None:
                    continue
                st_scope = DekScope(sit_parent.dek_scope)
                if st_scope == DekScope.PERSONAL and keys.dek_personal is None:
                    continue
                dec_st = proj_repo._decode_stance(st_row, st_scope)
                if sit_parent.project_id and sit_parent.project_id in proj_to_init_sid:
                    init_sid_st = proj_to_init_sid[sit_parent.project_id]
                    st_facet = extract_topic_slot_facets("", dec_st.stance_summary)[0]
                    base_st_sit = all_managed_sits.get(init_sid_st)
                    if base_st_sit is not None and st_facet != "general_alignment":
                        routed_st_sid = _resolve_faceted_sit(
                            base_st_sit, st_facet
                        ).situation_id
                        if routed_st_sid != st_row.situation_id:
                            st_row.situation_id = routed_st_sid
                st_norm = " ".join(dec_st.stance_summary.split()).casefold()
                norm_k = (
                    st_row.situation_id,
                    st_row.actor_contact_id or "",
                    st_row.provenance,
                    st_norm,
                )
                ts_k: tuple[str, str, str, str] | None = (
                    (
                        st_row.situation_id,
                        st_row.actor_contact_id,
                        st_row.provenance,
                        st_row.asserted_at_utc,
                    )
                    if st_row.actor_contact_id
                    and st_row.provenance == StanceProvenance.DIRECT.value
                    else None
                )
                if norm_k in seen_stance_norm or (
                    ts_k is not None and ts_k in seen_stance_ts
                ):
                    keeper = seen_stance_ts.get(ts_k) if ts_k is not None else None
                    if (
                        keeper is not None
                        and bool(st_row.authority_verified)
                        and not bool(keeper.authority_verified)
                    ):
                        keeper.authority_verified = 1
                    session.delete(st_row)
                    continue
                seen_stance_norm.add(norm_k)
                if ts_k is not None:
                    seen_stance_ts[ts_k] = st_row

            # 5. Update multi-channel `sources_badge` on each managed Situation
            for m_sid, sit_rec in all_managed_sits.items():
                merged_ch = tuple(sorted(channels_by_sit.get(m_sid, set())))
                if merged_ch and set(merged_ch) != set(sit_rec.sources_badge):
                    proj_repo.create_or_update_situation(
                        canonical_title=sit_rec.canonical_title,
                        dek_scope=sit_rec.dek_scope,
                        status=sit_rec.status,
                        project_id=sit_rec.project_id,
                        anchor_entities=sit_rec.anchor_entities,
                        indep_corroboration_count=max(
                            sit_rec.indep_corroboration_count, len(merged_ch)
                        ),
                        sources_badge=merged_ch,
                        situation_id=sit_rec.situation_id,
                        last_activity_utc=now_utc,
                    )

            # 6. Deduplicate orphaned `external_thread_id = None` pre-restart twins & run causal sibling/nudge rules
            prof_repo = VaultProfileAndConsentRepo(
                session, self._cipher, keys, clock=self._clock
            )
            prof_rec = prof_repo.get_user_profile(uid)
            owner_aliases = prof_rec.self_aliases if prof_rec is not None else ()
            owner_domains = prof_rec.owned_domains if prof_rec is not None else ()
            corp_doms = resolve_owned_corporate_domains(owner_aliases, owner_domains)

            twins_by_sig: dict[
                tuple[str, str], list[tuple[ThreadModel, ThreadRecord, list[Any]]]
            ] = {}
            for t_row_tw, t_dto_tw, t_evs_tw in decoded_threads:
                if t_dto_tw.channel != ChannelKind.EMAIL or not t_evs_tw:
                    continue
                norm_subj_tw = (
                    strip_reply_forward_wrappers(t_dto_tw.subject or "")
                    or (t_dto_tw.subject or "")
                ).strip().casefold()
                first_min_tw = t_evs_tw[0].occurred_at_utc.strftime("%Y-%m-%dT%H:%M")
                if norm_subj_tw:
                    twins_by_sig.setdefault((norm_subj_tw, first_min_tw), []).append(
                        (t_row_tw, t_dto_tw, t_evs_tw)
                    )

            def _has_verified_provider_tid(dto_obj: ThreadRecord) -> bool:
                ov_tid = dto_obj.overlay_meta.get("external_thread_id")
                if isinstance(ov_tid, str) and ov_tid.strip() and ov_tid.strip() != "None":
                    return True
                ext_tid = str(dto_obj.external_thread_id or "").strip()
                return bool(
                    ext_tid
                    and ext_tid != "None"
                    and "external_thread_id" in dto_obj.overlay_meta
                    and ov_tid is not None
                )

            for _sig_tw, tw_group in twins_by_sig.items():
                if len(tw_group) < 2:
                    continue
                keeper_tw = next(
                    (
                        item_tw
                        for item_tw in tw_group
                        if _has_verified_provider_tid(item_tw[1])
                        or item_tw[0].workflow_state == ThreadWorkflowState.RESOLVED.value
                    ),
                    None,
                )
                if keeper_tw is None:
                    continue
                for dup_row_tw, dup_dto_tw, dup_evs_tw in tw_group:
                    if (
                        dup_row_tw.thread_id == keeper_tw[0].thread_id
                        or _has_verified_provider_tid(dup_dto_tw)
                        or dup_row_tw.workflow_state == ThreadWorkflowState.RESOLVED.value
                    ):
                        continue
                    has_dup_out = any(
                        e.direction == EventDirection.OUTBOUND for e in dup_evs_tw
                    )
                    if has_dup_out:
                        continue
                    last_dup_utc = dup_evs_tw[-1].occurred_at_utc
                    fsm_tw = resolve_fsm_corroboration_fold_state(
                        dup_dto_tw.workflow_state,
                        channel=dup_dto_tw.channel,
                        managerial_mode=dup_dto_tw.managerial_mode,
                    )
                    dup_row_tw.ui_zone = fsm_tw.ui_zone.value
                    dup_row_tw.workflow_state = fsm_tw.next_state.value
                    dup_row_tw.ball_in_court = fsm_tw.ball_in_court.value
                    dup_row_tw.allow_one_tap_approve = 0
                    thr_repo.update_thread_overlay_meta(
                        dup_dto_tw.thread_id,
                        {"superseded_by_thread_id": keeper_tw[0].thread_id},
                        now_utc=last_dup_utc,
                    )
                    dup_row_tw.updated_at_utc = format_utc_iso(last_dup_utc)
                    linked_count += 1

            for t_row_chk, t_dto_chk, t_evs_chk in decoded_threads:
                real_chk_evs = [
                    e for e in t_evs_chk if e.event_id not in manual_note_ev_ids
                ]
                if (
                    t_dto_chk.channel == ChannelKind.EMAIL
                    and t_row_chk.situation_id is not None
                    and real_chk_evs
                    and real_chk_evs[-1].direction == EventDirection.OUTBOUND
                ):
                    resolved_sibs = resolve_superseded_sibling_threads_on_outbound(
                        session,
                        self._cipher,
                        keys,
                        replied_thread_id=t_row_chk.thread_id,
                        outbound_utc=real_chk_evs[-1].occurred_at_utc,
                        self_aliases=owner_aliases,
                        owned_domains=owner_domains,
                        clock=self._clock,
                    )
                    linked_count += len(resolved_sibs)

            folded_nudges = consolidate_duplicate_unanswered_nudges(
                session,
                self._cipher,
                keys,
                self_aliases=owner_aliases,
                owned_domains=owner_domains,
                clock=self._clock,
            )
            linked_count += len(folded_nudges)
            session.flush()

            # 7. Reconcile historical `SENT_WAITING_THEM` EMAIL threads via pure causal Situation policy
            latest_sit_ev_utc: dict[str, datetime] = {}
            for ev_s in session.scalars(
                select(InteractionEventModel).where(
                    InteractionEventModel.situation_id.is_not(None)
                )
            ).all():
                assert ev_s.situation_id is not None
                ev_dt = parse_utc_iso(ev_s.occurred_at_utc)
                prev_max = latest_sit_ev_utc.get(ev_s.situation_id)
                if prev_max is None or ev_dt > prev_max:
                    latest_sit_ev_utc[ev_s.situation_id] = ev_dt
            for a_s in session.scalars(
                select(SemanticAtomModel).where(
                    SemanticAtomModel.situation_id.is_not(None),
                    SemanticAtomModel.valid_until_utc.is_(None),
                )
            ).all():
                assert a_s.situation_id is not None
                a_dt = parse_utc_iso(a_s.valid_from_utc)
                prev_max_a = latest_sit_ev_utc.get(a_s.situation_id)
                if prev_max_a is None or a_dt > prev_max_a:
                    latest_sit_ev_utc[a_s.situation_id] = a_dt

            snapshots_cache: dict[str, tuple[SiblingEmailCoverageSnapshot, ...]] = {}

            for t_row_hist, t_dto_hist, t_evs_hist in decoded_threads:
                if (
                    t_dto_hist.channel != ChannelKind.EMAIL
                    or t_row_hist.workflow_state != ThreadWorkflowState.SENT_WAITING_THEM.value
                    or not t_evs_hist
                ):
                    continue
                real_hist_evs = [
                    e for e in t_evs_hist if e.event_id not in manual_note_ev_ids
                ]
                last_thr_utc = (real_hist_evs or t_evs_hist)[-1].occurred_at_utc
                has_outbound_ev = any(
                    ev_h.direction == EventDirection.OUTBOUND for ev_h in real_hist_evs
                )
                if (
                    not has_outbound_ev
                    and t_row_hist.managerial_mode == ManagerialMode.NONE.value
                ):
                    sit_id_hist = t_row_hist.situation_id
                    sib_snaps = (
                        snapshots_cache.setdefault(
                            sit_id_hist,
                            build_situation_sibling_snapshots(
                                session,
                                thr_repo,
                                contact_repo,
                                situation_id=sit_id_hist,
                                self_aliases=owner_aliases,
                                owned_domains=owner_domains,
                            ),
                        )
                        if sit_id_hist
                        else ()
                    )
                    cp_keys_hist = extract_thread_external_counterparty_keys(
                        session,
                        contact_repo,
                        t_dto_hist,
                        t_evs_hist,
                        self_aliases=owner_aliases,
                        corp_doms=corp_doms,
                    )
                    raw_asks = t_dto_hist.overlay_meta.get("sender_asks")
                    asks_cnt = len(raw_asks) if isinstance(raw_asks, list) else 0
                    raw_gaps = t_dto_hist.overlay_meta.get("gap_items")
                    gaps_cnt = len(raw_gaps) if isinstance(raw_gaps, list) else 0
                    inb_body_hist = " ".join(
                        e.normalized_text
                        for e in t_evs_hist
                        if e.direction == EventDirection.INBOUND
                    )
                    has_q = (
                        len(extract_decimal_safe_questions(inb_body_hist)) > 0
                        or "?" in inb_body_hist
                    )
                    fold_dec = evaluate_situation_corroboration_fold(
                        SituationCorroborationFoldInput(
                            current_thread_id=t_row_hist.thread_id,
                            channel=ChannelKind.EMAIL,
                            mutation_type=SituationMutationType.CORROBORATES_EXISTING,
                            epistemic_mode=(
                                EpistemicMode.QUESTION
                                if (asks_cnt > 0 or has_q)
                                else EpistemicMode.MERE_INFORMATION
                            ),
                            recipient_action=t_dto_hist.recipient_action,
                            managerial_mode=ManagerialMode.NONE,
                            current_inbound_utc=last_thr_utc,
                            current_counterparty_keys=cp_keys_hist,
                            sender_asks_count=asks_cnt,
                            owner_decision_options_count=gaps_cnt,
                            has_question_mark_in_body=has_q,
                            sibling_emails=sib_snaps,
                        )
                    )
                    if not sit_id_hist and not (asks_cnt > 0 or has_q):
                        should_close_hist = True
                    else:
                        should_close_hist = fold_dec.should_fold

                    if should_close_hist:
                        fsm_fold = resolve_fsm_corroboration_fold_state(
                            ThreadWorkflowState.SENT_WAITING_THEM,
                            channel=ChannelKind.EMAIL,
                            managerial_mode=ManagerialMode.NONE,
                        )
                        t_row_hist.workflow_state = fsm_fold.next_state.value
                        t_row_hist.ui_zone = fsm_fold.ui_zone.value
                        t_row_hist.ball_in_court = fsm_fold.ball_in_court.value
                        t_row_hist.allow_one_tap_approve = 0
                        thr_repo.update_thread_overlay_meta(
                            t_row_hist.thread_id,
                            {
                                "corroborates_situation_id": sit_id_hist or "",
                            },
                            now_utc=last_thr_utc,
                        )
                        t_row_hist.updated_at_utc = format_utc_iso(last_thr_utc)
                        linked_count += 1
                    else:
                        # Unanswered inbound-only thread was mis-parked in SENT_WAITING_THEM -> restore to ACTION_QUEUE via FSM
                        fsm_prom = advance_thread_workflow_state(
                            ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
                            ThreadFsmSignal(
                                trigger="SYS2_SYNTHESIZED",
                                channel=ChannelKind.EMAIL,
                                recipient_action=t_dto_hist.recipient_action,
                                has_owner_decision_gap=True,
                            ),
                        )
                        t_row_hist.ui_zone = fsm_prom.ui_zone.value
                        t_row_hist.workflow_state = fsm_prom.next_state.value
                        t_row_hist.ball_in_court = fsm_prom.ball_in_court.value
                        if sit_id_hist:
                            snapshots_cache.pop(sit_id_hist, None)
                        linked_count += 1
                    continue

                if not t_row_hist.situation_id:
                    continue
                sit_max_utc = latest_sit_ev_utc.get(t_row_hist.situation_id)
                if sit_max_utc is not None and sit_max_utc > last_thr_utc + timedelta(days=1):
                    fsm_off = resolve_fsm_corroboration_fold_state(
                        ThreadWorkflowState.SENT_WAITING_THEM,
                        channel=ChannelKind.EMAIL,
                        managerial_mode=t_dto_hist.managerial_mode,
                    )
                    t_row_hist.workflow_state = fsm_off.next_state.value
                    t_row_hist.ui_zone = fsm_off.ui_zone.value
                    t_row_hist.ball_in_court = fsm_off.ball_in_court.value
                    t_row_hist.allow_one_tap_approve = 0
                    thr_repo.update_thread_overlay_meta(
                        t_row_hist.thread_id,
                        {"resolved_off_thread_in_situation": t_row_hist.situation_id},
                        now_utc=last_thr_utc,
                    )
                    t_row_hist.updated_at_utc = format_utc_iso(last_thr_utc)
                    linked_count += 1

            # Re-run same-sender duplicate nudge consolidation if any mis-parked thread promoted to ACTION_QUEUE
            consolidate_duplicate_unanswered_nudges(
                session,
                self._cipher,
                keys,
                self_aliases=owner_aliases,
                owned_domains=owner_domains,
                clock=self._clock,
            )

            resolved_tids = {
                r_t.thread_id
                for r_t in session.scalars(
                    select(ThreadModel).where(
                        ThreadModel.workflow_state.in_(
                            (
                                ThreadWorkflowState.RESOLVED.value,
                                ThreadWorkflowState.SWEPT.value,
                            )
                        )
                    )
                ).all()
            }
            if resolved_tids:
                session.execute(
                    update(CommitmentModel)
                    .where(
                        CommitmentModel.thread_id.in_(list(resolved_tids)),
                        CommitmentModel.status == CommitmentStatus.PENDING_BOOT_CONFIRM.value,
                    )
                    .values(status=CommitmentStatus.FULFILLED.value)
                )
            session.flush()

        self._reconciled_users.add((clean_tid, uid))
        return linked_count


__all__ = [
    "DeterministicSituationReconciler",
    "build_situation_sibling_snapshots",
    "extract_external_counterparty_keys_for_handles",
    "extract_initiative_tokens",
    "extract_thread_external_counterparty_keys",
    "refresh_sibling_email_cards_in_session",
    "resolve_owned_corporate_domains",
]
