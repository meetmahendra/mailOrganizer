# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Watermark-Locked 6-Bucket `90`-Day Cold-Start Bootstrap Profiler (`STEP_04C` § 4.1 `PROC-C05`).

Enforces:
1. `self_aliases` (`Send-As` + primary handles) & `owned_domains` first-pass anchor (`0` self-contacts).
2. Watermark lock (`initial_history_id`) holding concurrent arrivals in `PENDING_BOOTSTRAP_GATE`.
3. Stratified `90`-day Sent+Inbox (+ optional `180`-day WA Coex/`.zip` + `OrgDirectory`) ingestion.
4. Deterministic classification across all `6` `PreT0Bucket` literals.
5. `PENDING_BOOT_CONFIRM` (`PENDING_BOOT_CONFIRMATION`) staging on all historical candidate commitments.
6. Strict cohort-isolated Bayesian style seeding from owner `OUTBOUND` (`Sent`) messages.
7. Project clustering (`mo2_projects`), watermark release, and single post-boot delta sync.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Collection, Mapping, Sequence
from datetime import datetime, timedelta, timezone
import re
from typing import Any, Final, Protocol, runtime_checkable
import uuid

from pydantic import BaseModel, ConfigDict
from sqlalchemy.orm import Session

from mail_organizer_v1.cognition.header_gate import domain_of, evaluate_header_gate
from mail_organizer_v1.cognition.jev_question_specs import has_obligation_or_question_signal
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    AtomKind,
    BallInCourt,
    ChannelKind,
    CommitmentDirection,
    CommitmentStatus,
    DeadlineType,
    DekScope,
    EpistemicStatus,
    EventDirection,
    FactVolatility,
    MaxCommitmentTitleWords,
    MemoryTier,
    Polarity,
    PreT0Bucket,
    ProjectStatus,
    PublicWebmailDomains,
    RecipientAction,
    RelationshipTier,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import (
    CommitmentDto,
    OrgMemberRecord,
    RawIngressEnvelope,
    SemanticAtomDto,
)
from mail_organizer_v1.contracts.ports import (
    MailProviderPort,
    TenantOrgAndKnowledgePort,
    VaultCipherPort,
    WhatsAppChannelPort,
)
from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys
from mail_organizer_v1.domain.thread_state_machine import (
    ThreadFsmSignal,
    advance_thread_workflow_state,
)
from mail_organizer_v1.normalizers.claim_fingerprint import (
    compute_root_claim_hash,
    strip_reply_forward_wrappers,
)
from mail_organizer_v1.normalizers.quote_stripper import strip_quotes_and_boilerplate
from mail_organizer_v1.storage.repositories import (
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    ProjectAndSituationRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
    canonicalize_handle,
)

BOOTSTRAP_MAIL_WINDOW_DAYS: Final[int] = 90
BOOTSTRAP_WA_WINDOW_DAYS: Final[int] = 180
MAX_BOOTSTRAP_STYLE_SAMPLES_PER_RECIPIENT: Final[int] = 8
PENDING_BOOT_CONFIRMATION_STATUS: Final[CommitmentStatus] = CommitmentStatus.PENDING_BOOT_CONFIRM

_OFFICIAL_DOMAIN_SUFFIXES: Final[tuple[str, ...]] = (
    ".gov",
    ".gov.in",
    ".nic.in",
    ".mil",
    ".judiciary",
)
_VENDOR_SUBJECT_OR_BODY_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:invoice|remittance|billing|purchase\s+order|vendor|renewal\s+quote|statement\s+of\s+account|"
    r"courier|dispatch|freight|awb|consignment|waybill|shipment|transporter|logistics)\b",
    re.IGNORECASE,
)
_VIP_ROLE_CUE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:ceo|cfo|cto|coo|founder|co-founder|chairman|board\s+member|managing\s+director|president|partner)\b",
    re.IGNORECASE,
)
_COMMITMENT_CUE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:(?:i|we)\s+will\s+(?:send|deliver|share|provide|follow\s+up)|will\s+share\s+by|"
    r"please\s+send\s+by|kindly\s+deliver|due\s+by|action\s+item)\b",
    re.IGNORECASE,
)
_RESOLVED_CUE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:resolved|completed|closed|approved\s+and\s+done|thank\s+you,\s*received|all\s+set)\b",
    re.IGNORECASE,
)


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Bootstrap timestamps must be timezone-aware.")
    return dt.astimezone(timezone.utc)


def derive_owned_corporate_domains(self_aliases: Collection[str]) -> tuple[str, ...]:
    """Derive non-public corporate domains owned by the user from `self_aliases`."""
    domains: list[str] = []
    for handle in self_aliases:
        dom = domain_of(handle)
        if dom and dom not in PublicWebmailDomains and dom not in domains:
            domains.append(dom)
    return tuple(domains)


def infer_bootstrap_relationship_tier(
    handle: str,
    *,
    display_name: str = "",
    sample_text: str = "",
    owned_domains: Collection[str] = (),
    org_member: OrgMemberRecord | None = None,
    owner_sent_count_to_handle: int = 0,
    is_bulk_or_auto: bool = False,
) -> RelationshipTier:
    """Infer counterparty `RelationshipTier` from `OrgDirectory`, domain, & sent engagement."""
    if is_bulk_or_auto:
        return RelationshipTier.BULK_SWEEP

    canon = canonicalize_handle(handle)
    dom = domain_of(canon)
    owned_set = {d.strip().lower() for d in owned_domains if d.strip()}

    if org_member is not None or (dom and dom in owned_set):
        if org_member is not None and _VIP_ROLE_CUE_RE.search(org_member.role_title):
            return RelationshipTier.VIP
        return RelationshipTier.STAFF

    if any(dom.endswith(sfx) for sfx in _OFFICIAL_DOMAIN_SUFFIXES):
        return RelationshipTier.OFFICIAL

    combined_meta = f"{display_name} {sample_text}"
    if owner_sent_count_to_handle > 0 and _VIP_ROLE_CUE_RE.search(combined_meta):
        return RelationshipTier.VIP

    if owner_sent_count_to_handle > 0:
        if _VENDOR_SUBJECT_OR_BODY_RE.search(sample_text):
            return RelationshipTier.VENDOR
        return RelationshipTier.CLIENT

    return RelationshipTier.UNSCREENED


def classify_pre_t0_bucket(
    thread_events: Sequence[RawIngressEnvelope],
    *,
    self_aliases: Collection[str],
    counterparty_tier: RelationshipTier,
    owner_ever_engaged_sender: bool,
    now_utc: datetime,
) -> PreT0Bucket:
    """Deterministically classify a historical thread into one of all `6` `PreT0Bucket` literals (`PROC-C05`)."""
    if not thread_events:
        return PreT0Bucket.CLOSED_HISTORICAL

    ref_now = _ensure_utc(now_utc)
    self_set = {canonicalize_handle(a) for a in self_aliases if a.strip()}
    ordered = sorted(thread_events, key=lambda e: _ensure_utc(e.occurred_at_utc))
    last_evt = ordered[-1]
    age_days = max(0.0, (ref_now - _ensure_utc(last_evt.occurred_at_utc)).total_seconds() / 86_400.0)

    has_owner_outbound = any(
        e.direction in {EventDirection.OUTBOUND, EventDirection.SMB_ECHO}
        or canonicalize_handle(e.sender_handle) in self_set
        for e in ordered
    )
    last_is_inbound = (
        last_evt.direction == EventDirection.INBOUND
        and canonicalize_handle(last_evt.sender_handle) not in self_set
    )
    last_clean = strip_quotes_and_boilerplate(last_evt.body_text).authored_body_clean or last_evt.body_text
    has_open_ask = has_obligation_or_question_signal(last_clean) or (
        _COMMITMENT_CUE_RE.search(last_clean) is not None
    )
    explicitly_resolved = _RESOLVED_CUE_RE.search(last_clean) is not None and not last_is_inbound

    if age_days > BOOTSTRAP_MAIL_WINDOW_DAYS or explicitly_resolved:
        return PreT0Bucket.CLOSED_HISTORICAL

    # Unscreened / bulk / cold inbound with 0 historical owner engagement -> INTENTIONALLY_IGNORED_COLD_1_TO_90D
    if (
        not has_owner_outbound
        and not owner_ever_engaged_sender
        and counterparty_tier in {RelationshipTier.UNSCREENED, RelationshipTier.BULK_SWEEP}
    ):
        return PreT0Bucket.INTENTIONALLY_IGNORED_COLD_1_TO_90D

    # Known/engaged counterparty sent an ask 15..90d ago that owner never replied to -> BURIED_UNCLOSED_FORGOTTEN_15_TO_90D
    if 15.0 <= age_days <= 90.0 and last_is_inbound and not has_owner_outbound and has_open_ask:
        return PreT0Bucket.BURIED_UNCLOSED_FORGOTTEN_15_TO_90D

    if 15.0 <= age_days <= 90.0 and last_is_inbound and has_open_ask and len(ordered) <= 2:
        return PreT0Bucket.BURIED_UNCLOSED_FORGOTTEN_15_TO_90D

    if age_days < 15.0:
        if not last_is_inbound and not has_open_ask and _RESOLVED_CUE_RE.search(last_clean):
            return PreT0Bucket.CLOSED_HISTORICAL
        return PreT0Bucket.RECENT_HIGH_INFLOW_ACTIVE_1_TO_14D

    if age_days <= 30.0:
        if not last_is_inbound and not has_open_ask and len(ordered) == 1:
            return PreT0Bucket.CLOSED_HISTORICAL
        return PreT0Bucket.MID_WINDOW_ONGOING_FOLLOWUP_15_TO_30D

    if len(ordered) >= 2 or has_open_ask:
        return PreT0Bucket.LONG_RUNNING_MULTIPHASE_OPEN_31_TO_90D

    return PreT0Bucket.CLOSED_HISTORICAL


def _build_short_boot_title(subject: str, body_clean: str) -> str:
    stem = strip_reply_forward_wrappers(subject) or body_clean
    words = [w for w in re.findall(r"[A-Za-z0-9#_-]+", stem) if w]
    if not words:
        return "Confirm historical thread action"
    capped = words[: min(len(words), MaxCommitmentTitleWords)]
    return " ".join(capped)


class ColdStartThreadSummary(BaseModel):
    """Classified historical thread summary produced during `PROC-C05` cold-start."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    external_thread_id: str
    channel: ChannelKind
    subject: str
    project_cluster_key: str
    pre_t0_bucket: PreT0Bucket
    workflow_state: ThreadWorkflowState
    ui_zone: UiZone
    counterparty_handle: str
    counterparty_tier: RelationshipTier
    staged_boot_commitment: CommitmentDto | None = None


class ColdStartBootstrapReport(BaseModel):
    """Complete deterministic cold-start profiler & watermark report (`PROC-C05`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    self_aliases: tuple[str, ...]
    owned_domains: tuple[str, ...]
    initial_history_id: str | None
    final_history_id: str | None
    bootstrap_completed_utc: datetime
    inferred_contact_tiers: dict[str, RelationshipTier]
    bucket_counts: dict[PreT0Bucket, int]
    thread_summaries: tuple[ColdStartThreadSummary, ...]
    staged_boot_commitments: tuple[CommitmentDto, ...]
    project_clusters: dict[str, tuple[str, ...]]
    cohort_style_priors: dict[str, object]
    delta_synced_count: int = 0
    released_gate_thread_ids: tuple[str, ...] = ()


@runtime_checkable
class CohortStyleSeederPort(Protocol):
    """Structural interface for cohort-isolated style seeding during bootstrap (`0` L3 sibling coupling)."""

    def observe_sent_message(
        self,
        *,
        contact_id: str,
        tier: RelationshipTier,
        body_text: str,
        channel: ChannelKind = ChannelKind.EMAIL,
    ) -> Any: ...

    def export_cohort_priors_dict(self) -> dict[str, Any]: ...


class _BootstrapCohortAccumulator:
    """Lightweight cohort-partitioned sufficient-stats accumulator matching `StyleSufficientStats` JSON."""

    def __init__(self) -> None:
        self._cohorts: dict[tuple[RelationshipTier, ChannelKind], dict[str, Any]] = {}

    def observe_sent_message(
        self,
        *,
        contact_id: str,
        tier: RelationshipTier,
        body_text: str,
        channel: ChannelKind = ChannelKind.EMAIL,
    ) -> Any:
        _ = contact_id
        cleaned = (body_text or "").strip()
        if not cleaned:
            return None
        ch = ChannelKind.WHATSAPP if channel in {ChannelKind.WHATSAPP, ChannelKind.WHATSAPP_ZIP} else ChannelKind.EMAIL
        key = (tier, ch)
        entry = self._cohorts.setdefault(
            key,
            {
                "sample_count": 0,
                "greeting_counts": {},
                "signoff_counts": {},
                "direct_open_successes": 0,
                "bullet_reply_successes": 0,
                "total_words": 0,
                "total_sentence_words": 0.0,
            },
        )
        words = len(re.findall(r"[A-Za-z0-9'’-]+", cleaned))
        entry["sample_count"] += 1
        entry["total_words"] += max(1, words)
        entry["total_sentence_words"] = round(float(entry["total_sentence_words"]) + max(1.0, float(words)), 4)
        entry["direct_open_successes"] += 1
        return entry

    def get_cohort_sample_count(self, tier: RelationshipTier, channel: ChannelKind = ChannelKind.EMAIL) -> int:
        ch = ChannelKind.WHATSAPP if channel in {ChannelKind.WHATSAPP, ChannelKind.WHATSAPP_ZIP} else ChannelKind.EMAIL
        entry = self._cohorts.get((tier, ch))
        return int(entry["sample_count"]) if entry is not None else 0

    def export_cohort_priors_dict(self) -> dict[str, Any]:
        return {
            f"{tier.value}:{ch.value}": dict(payload)
            for (tier, ch), payload in self._cohorts.items()
        }


def profile_cold_start_corpus(
    envelopes: Sequence[RawIngressEnvelope],
    *,
    send_as_aliases: Sequence[str],
    now_utc: datetime,
    org_directory_by_handle: Mapping[str, OrgMemberRecord] | None = None,
    initial_history_id: str | None = None,
    style_profiler: CohortStyleSeederPort | None = None,
) -> tuple[ColdStartBootstrapReport, CohortStyleSeederPort]:
    """Pure in-memory 6-bucket `90d` cold-start profiler (`0` I/O, `0` self-contacts, `0` cohort bleed)."""
    ref_now = _ensure_utc(now_utc)
    self_aliases = tuple(
        dict.fromkeys(canonicalize_handle(a) for a in send_as_aliases if a.strip())
    )
    self_set = frozenset(self_aliases)
    owned_domains = derive_owned_corporate_domains(self_aliases)
    profiler: CohortStyleSeederPort = (
        style_profiler if style_profiler is not None else _BootstrapCohortAccumulator()
    )
    org_map = {canonicalize_handle(k): v for k, v in (org_directory_by_handle or {}).items()}

    # Pass 1: Count owner OUTBOUND messages per counterparty handle & detect bulk headers
    sent_counts: dict[str, int] = defaultdict(int)
    display_names: dict[str, str] = {}
    sample_texts: dict[str, str] = {}
    bulk_flags: dict[str, bool] = {}

    for env in envelopes:
        sender_c = canonicalize_handle(env.sender_handle)
        is_owner_sender = (
            env.direction in {EventDirection.OUTBOUND, EventDirection.SMB_ECHO}
            or sender_c in self_set
        )
        if is_owner_sender:
            for rcpt in (*env.to_handles, *env.cc_handles):
                rcpt_c = canonicalize_handle(rcpt)
                if rcpt_c and rcpt_c not in self_set:
                    sent_counts[rcpt_c] += 1
                    sample_texts.setdefault(rcpt_c, f"{env.subject} {env.body_text[:240]}")
        else:
            if sender_c and sender_c not in self_set:
                if env.sender_display_name.strip():
                    display_names.setdefault(sender_c, env.sender_display_name.strip())
                sample_texts.setdefault(sender_c, f"{env.subject} {env.body_text[:240]}")
                gate = evaluate_header_gate(env, self_handles=self_set)
                if gate.bypass_llm and gate.ui_zone == UiZone.AUTO_SWEPT:
                    bulk_flags[sender_c] = True

    # Pass 2: Infer counterparty RelationshipTier (strictly skipping self_aliases!)
    contact_tiers: dict[str, RelationshipTier] = {}
    all_counterparties = set(sent_counts.keys()) | set(sample_texts.keys()) | set(bulk_flags.keys())
    for handle_c in sorted(all_counterparties):
        if handle_c in self_set:
            continue
        contact_tiers[handle_c] = infer_bootstrap_relationship_tier(
            handle_c,
            display_name=display_names.get(handle_c, ""),
            sample_text=sample_texts.get(handle_c, ""),
            owned_domains=owned_domains,
            org_member=org_map.get(handle_c),
            owner_sent_count_to_handle=sent_counts.get(handle_c, 0),
            is_bulk_or_auto=bulk_flags.get(handle_c, False),
        )

    # Pass 3: Seed cohort-isolated Bayesian style profiler strictly from owner OUTBOUND messages
    # Stratified cap: <= 8 style samples per (recipient, channel) so high-volume 1-liners never skew a cohort!
    style_samples_per_rcpt: dict[tuple[str, ChannelKind], int] = defaultdict(int)
    for env in envelopes:
        sender_c = canonicalize_handle(env.sender_handle)
        is_owner_sender = (
            env.direction in {EventDirection.OUTBOUND, EventDirection.SMB_ECHO}
            or sender_c in self_set
        )
        if not is_owner_sender:
            continue
        clean_sent = strip_quotes_and_boilerplate(env.body_text).authored_body_clean or env.body_text
        rcpt_candidates = [
            canonicalize_handle(r)
            for r in (*env.to_handles, *env.cc_handles)
            if canonicalize_handle(r) and canonicalize_handle(r) not in self_set
        ]
        if not rcpt_candidates:
            continue
        primary_rcpt = rcpt_candidates[0]
        ch_bucket = (
            ChannelKind.WHATSAPP
            if env.channel in {ChannelKind.WHATSAPP, ChannelKind.WHATSAPP_ZIP}
            else ChannelKind.EMAIL
        )
        cap_key = (primary_rcpt, ch_bucket)
        if style_samples_per_rcpt[cap_key] >= MAX_BOOTSTRAP_STYLE_SAMPLES_PER_RECIPIENT:
            continue
        style_samples_per_rcpt[cap_key] += 1
        rcpt_tier = contact_tiers.get(primary_rcpt, RelationshipTier.CLIENT)
        profiler.observe_sent_message(
            contact_id=primary_rcpt,
            tier=rcpt_tier,
            body_text=clean_sent,
            channel=env.channel,
        )

    # Pass 4: Group threads, classify into all 6 PreT0Bucket literals & stage PENDING_BOOT_CONFIRM
    threads_by_ext: dict[str, list[RawIngressEnvelope]] = defaultdict(list)
    for env in envelopes:
        threads_by_ext[env.external_thread_id].append(env)

    bucket_counts: dict[PreT0Bucket, int] = {b: 0 for b in PreT0Bucket}
    summaries: list[ColdStartThreadSummary] = []
    boot_commitments: list[CommitmentDto] = []
    project_clusters: dict[str, list[str]] = defaultdict(list)

    for ext_tid, t_events in threads_by_ext.items():
        ordered = sorted(t_events, key=lambda e: _ensure_utc(e.occurred_at_utc))
        counterparty_h = ""
        for evt in reversed(ordered):
            cand = canonicalize_handle(evt.sender_handle)
            if cand and cand not in self_set:
                counterparty_h = cand
                break
            for rcpt in evt.to_handles:
                rc = canonicalize_handle(rcpt)
                if rc and rc not in self_set:
                    counterparty_h = rc
                    break
            if counterparty_h:
                break

        c_tier = contact_tiers.get(counterparty_h, RelationshipTier.UNSCREENED)
        engaged = sent_counts.get(counterparty_h, 0) > 0
        bucket = classify_pre_t0_bucket(
            ordered,
            self_aliases=self_set,
            counterparty_tier=c_tier,
            owner_ever_engaged_sender=engaged,
            now_utc=ref_now,
        )
        bucket_counts[bucket] = bucket_counts.get(bucket, 0) + 1

        last_evt = ordered[-1]
        last_clean = strip_quotes_and_boilerplate(last_evt.body_text).authored_body_clean or last_evt.body_text
        has_ask = has_obligation_or_question_signal(last_clean) or (
            _COMMITMENT_CUE_RE.search(last_clean) is not None
        )

        fsm_res = advance_thread_workflow_state(
            ThreadWorkflowState.PENDING_BOOTSTRAP_GATE,
            ThreadFsmSignal(
                trigger="BOOTSTRAP_CLASSIFIED",
                channel=last_evt.channel,
                pre_t0_bucket=bucket,
                has_owner_decision_gap=(bucket == PreT0Bucket.BURIED_UNCLOSED_FORGOTTEN_15_TO_90D),
                new_asks_count=1 if has_ask else 0,
            ),
        )

        subj_stem = strip_reply_forward_wrappers(last_evt.subject).strip() or "General Workspace"
        cluster_key = subj_stem.lower()[:48]
        if bucket not in {
            PreT0Bucket.CLOSED_HISTORICAL,
            PreT0Bucket.INTENTIONALLY_IGNORED_COLD_1_TO_90D,
        }:
            project_clusters[cluster_key].append(ext_tid)

        staged_comm: CommitmentDto | None = None
        if has_ask and bucket in {
            PreT0Bucket.RECENT_HIGH_INFLOW_ACTIVE_1_TO_14D,
            PreT0Bucket.MID_WINDOW_ONGOING_FOLLOWUP_15_TO_30D,
            PreT0Bucket.LONG_RUNNING_MULTIPHASE_OPEN_31_TO_90D,
            PreT0Bucket.BURIED_UNCLOSED_FORGOTTEN_15_TO_90D,
        }:
            direction = (
                CommitmentDirection.OWED_BY_ME
                if canonicalize_handle(last_evt.sender_handle) not in self_set
                else CommitmentDirection.OWED_TO_ME
            )
            staged_comm = CommitmentDto(
                commitment_id=f"boot_comm_{ext_tid}",
                atom_id=f"boot_atom_{ext_tid}",
                thread_id=ext_tid,
                dek_scope=DekScope.WORK,
                direction=direction,
                counterparty_contact_id=counterparty_h or None,
                status=PENDING_BOOT_CONFIRMATION_STATUS,
                polarity=Polarity.AFFIRMED,
                deadline_type=DeadlineType.SOFT_ESTIMATE,
                counterparty_tz="Asia/Kolkata",
                due_at_utc=None,
                title_short=_build_short_boot_title(last_evt.subject, last_clean),
                evidence_quote=last_clean[:240] or last_evt.subject[:120] or "Historical ask",
            )
            boot_commitments.append(staged_comm)

        summaries.append(
            ColdStartThreadSummary(
                external_thread_id=ext_tid,
                channel=last_evt.channel,
                subject=last_evt.subject,
                project_cluster_key=cluster_key,
                pre_t0_bucket=bucket,
                workflow_state=fsm_res.next_state,
                ui_zone=fsm_res.ui_zone,
                counterparty_handle=counterparty_h,
                counterparty_tier=c_tier,
                staged_boot_commitment=staged_comm,
            )
        )

    report = ColdStartBootstrapReport(
        self_aliases=self_aliases,
        owned_domains=owned_domains,
        initial_history_id=initial_history_id,
        final_history_id=initial_history_id,
        bootstrap_completed_utc=ref_now,
        inferred_contact_tiers=contact_tiers,
        bucket_counts=bucket_counts,
        thread_summaries=tuple(summaries),
        staged_boot_commitments=tuple(boot_commitments),
        project_clusters={k: tuple(v) for k, v in project_clusters.items()},
        cohort_style_priors=profiler.export_cohort_priors_dict(),
    )
    return report, profiler


async def run_bootstrap_job(
    *,
    tenant_id: str,
    user_id: int,
    owner_title: str,
    mail_port: MailProviderPort,
    session: Session,
    cipher: VaultCipherPort,
    keys: UnlockedVaultKeys,
    org_port: TenantOrgAndKnowledgePort | None = None,
    wa_port: WhatsAppChannelPort | None = None,
    wa_zip_bytes: bytes | None = None,
    extra_self_aliases: Sequence[str] = (),
    clock: ClockPort | None = None,
) -> ColdStartBootstrapReport:
    """Execute full watermark-locked `PROC-C05` cold-start bootstrap & post-boot single delta sync."""
    clk = clock if clock is not None else SystemUtcClock()
    t_start = clk.now_utc()

    profile_repo = VaultProfileAndConsentRepo(session, cipher, keys, clock=clk)
    contact_repo = ContactAndIdentityRepo(session, cipher, keys, clock=clk)
    proj_repo = ProjectAndSituationRepo(session, cipher, keys, clock=clk)
    thread_repo = ThreadAndEventRepo(session, cipher, keys, clock=clk)
    atom_repo = SemanticAtomAndFactRepo(session, cipher, keys, clock=clk)
    comm_repo = CommitmentAndOccasionRepo(session, cipher, keys, clock=clk)

    # 1. Anchor Send-As self_aliases FIRST before any contact creation
    provider_aliases = await mail_port.fetch_send_as_aliases(tenant_id, user_id)
    merged_aliases = tuple(
        dict.fromkeys(
            canonicalize_handle(a)
            for a in (*provider_aliases, *extra_self_aliases)
            if a.strip()
        )
    )
    owned_domains = derive_owned_corporate_domains(merged_aliases)

    # 2. Fetch stratified 90d mail & lock initial_history_id watermark immediately
    since_mail_utc = t_start - timedelta(days=BOOTSTRAP_MAIL_WINDOW_DAYS)
    mail_envelopes, init_history_id = await mail_port.fetch_stratified_90d(
        tenant_id, user_id, since_mail_utc
    )
    profile_repo.upsert_user_profile(
        current_title=owner_title,
        self_aliases=merged_aliases,
        owned_domains=owned_domains,
        initial_history_id=init_history_id or "boot_0",
        user_id=user_id,
    )

    all_envelopes: list[RawIngressEnvelope] = list(mail_envelopes)
    if wa_port is not None:
        since_wa_utc = t_start - timedelta(days=BOOTSTRAP_WA_WINDOW_DAYS)
        wa_coex = await wa_port.fetch_coex_1to1_history_6m(tenant_id, user_id, since_wa_utc)
        all_envelopes.extend(wa_coex)
        if wa_zip_bytes:
            all_envelopes.extend(
                wa_port.parse_exported_zip_bytes(
                    tenant_id, user_id, wa_zip_bytes, owner_display_names=(owner_title,)
                )
            )

    # Lookup OrgDirectory records for candidate handles if org_port is wired
    org_map: dict[str, OrgMemberRecord] = {}
    if org_port is not None:
        candidate_handles = {
            canonicalize_handle(h)
            for env in all_envelopes
            for h in (env.sender_handle, *env.to_handles, *env.cc_handles)
            if h.strip()
        } - set(merged_aliases)
        for ch in candidate_handles:
            member = await org_port.lookup_org_member(tenant_id, ch)
            if member is not None:
                org_map[ch] = member

    effective_t0 = t_start
    if all_envelopes:
        latest_env_utc = max(env.occurred_at_utc for env in all_envelopes)
        if latest_env_utc < t_start - timedelta(days=BOOTSTRAP_MAIL_WINDOW_DAYS):
            effective_t0 = latest_env_utc

    base_report, profiler = profile_cold_start_corpus(
        all_envelopes,
        send_as_aliases=merged_aliases,
        now_utc=effective_t0,
        org_directory_by_handle=org_map,
        initial_history_id=init_history_id,
    )

    # Persist counterparty contacts (ContactAndIdentityRepo enforces 0 self_aliases)
    contact_id_by_handle: dict[str, str] = {}
    for handle_c, tier in base_report.inferred_contact_tiers.items():
        org_rec = org_map.get(handle_c)
        c_rec = contact_repo.upsert_contact(
            handle=handle_c,
            display_name=org_rec.full_name if org_rec is not None else handle_c,
            relationship_tier=tier,
            role_title=org_rec.role_title if org_rec is not None else None,
            now_utc=t_start,
        )
        if c_rec is not None:
            contact_id_by_handle[handle_c] = c_rec.contact_id

    # Persist clustered mo2_projects
    project_id_by_cluster: dict[str, str] = {}
    situation_id_by_cluster: dict[str, str] = {}
    for cluster_key in base_report.project_clusters:
        p_rec = proj_repo.upsert_project(
            project_name=cluster_key.title(),
            dek_scope=DekScope.WORK,
            status=ProjectStatus.ACTIVE,
            memory_tier=MemoryTier.HOT_ACTIVE,
            now_utc=t_start,
        )
        project_id_by_cluster[cluster_key] = p_rec.project_id
        if cluster_key.strip().lower() not in {"", "general", "misc"}:
            s_rec = proj_repo.create_or_update_situation(
                canonical_title=cluster_key.title(),
                dek_scope=DekScope.WORK,
                project_id=p_rec.project_id,
                sources_badge=(ChannelKind.EMAIL.value,),
                last_activity_utc=t_start,
            )
            situation_id_by_cluster[cluster_key] = s_rec.situation_id

    # Persist threads, events, and PENDING_BOOT_CONFIRM commitments
    events_by_ext_tid: dict[str, list[RawIngressEnvelope]] = defaultdict(list)
    for env in all_envelopes:
        events_by_ext_tid[env.external_thread_id].append(env)

    persisted_boot_commitments: list[CommitmentDto] = []
    for summary in base_report.thread_summaries:
        proj_id = project_id_by_cluster.get(summary.project_cluster_key)
        sit_id = situation_id_by_cluster.get(summary.project_cluster_key)
        cp_canon = canonicalize_handle(summary.counterparty_handle)
        cp_cid = contact_id_by_handle.get(cp_canon)
        cp_rec = contact_repo.get_by_id(cp_cid) if cp_cid is not None else None
        boot_overlay: dict[str, Any] = {
            "external_thread_id": summary.external_thread_id,
        }
        if cp_rec is not None:
            boot_overlay["sender_handle"] = cp_rec.primary_handle
            boot_overlay["sender_display_name"] = cp_rec.display_name
            boot_overlay["recipient_tier"] = cp_rec.relationship_tier.value
        elif cp_canon:
            boot_overlay["sender_handle"] = cp_canon
            boot_overlay["sender_display_name"] = cp_canon
            boot_overlay["recipient_tier"] = summary.counterparty_tier.value
        t_rec = thread_repo.upsert_thread(
            external_thread_id=summary.external_thread_id,
            channel=summary.channel,
            dek_scope=DekScope.WORK,
            ui_zone=summary.ui_zone,
            workflow_state=summary.workflow_state,
            recipient_action=(
                RecipientAction.ARCHIVE_IGNORE
                if summary.workflow_state == ThreadWorkflowState.SWEPT
                else RecipientAction.DECIDE_APPROVE
            ),
            urgency_tier=UrgencyTier.NORMAL,
            subject=summary.subject or "(no subject)",
            project_id=proj_id,
            situation_id=sit_id,
            pre_t0_bucket=summary.pre_t0_bucket,
            ball_in_court=(
                BallInCourt.USER
                if summary.ui_zone == UiZone.ACTION_QUEUE
                else BallInCourt.NONE
            ),
            overlay_meta=boot_overlay,
            now_utc=t_start,
        )
        last_event_id: str | None = None
        for evt in events_by_ext_tid.get(summary.external_thread_id, []):
            if thread_repo.exists_event_by_external_id(evt.external_msg_id):
                continue
            clean_txt = strip_quotes_and_boilerplate(evt.body_text).authored_body_clean or evt.body_text
            e_rec = thread_repo.append_event(
                thread_id=t_rec.thread_id,
                external_msg_id=evt.external_msg_id,
                root_claim_hash=compute_root_claim_hash(clean_txt, subject=evt.subject),
                direction=evt.direction,
                channel=evt.channel,
                dek_scope=DekScope.WORK,
                occurred_at_utc=evt.occurred_at_utc,
                raw_body=evt.body_text,
                normalized_text=clean_txt,
                project_id=proj_id,
                situation_id=sit_id,
                sender_contact_id=contact_id_by_handle.get(canonicalize_handle(evt.sender_handle)),
                spf_dkim_status=evt.spf_dkim_status,
            )
            last_event_id = e_rec.event_id

        if summary.staged_boot_commitment is not None and last_event_id is not None:
            sc = summary.staged_boot_commitment
            atom_id = f"atom_{uuid.uuid4().hex[:12]}"
            atom_repo.insert_atom(
                SemanticAtomDto(
                    atom_id=atom_id,
                    project_id=proj_id,
                    situation_id=sit_id,
                    source_event_id=last_event_id,
                    speaker_contact_id=contact_id_by_handle.get(summary.counterparty_handle),
                    dek_scope=DekScope.WORK,
                    atom_kind=AtomKind.COMMITMENT,
                    polarity=Polarity.AFFIRMED,
                    epistemic_status=EpistemicStatus.PROPOSED,
                    volatility_class=FactVolatility.DURABLE_CONTRACT,
                    memory_tier=MemoryTier.HOT_ACTIVE,
                    activation_score=1.0,
                    entity_slot_key=f"boot:{summary.external_thread_id}",
                    cnt_baseline_value=None,
                    rev_current_value=sc.title_short,
                    citation_prose_atom=sc.title_short,
                    evidence_quote_span=sc.evidence_quote,
                    valid_from_utc=t_start,
                    valid_until_utc=None,
                ),
                recorded_at_utc=t_start,
            )
            c_dto = sc.model_copy(
                update={
                    "commitment_id": f"comm_{uuid.uuid4().hex[:12]}",
                    "atom_id": atom_id,
                    "project_id": proj_id,
                    "situation_id": sit_id,
                    "thread_id": t_rec.thread_id,
                    "counterparty_contact_id": contact_id_by_handle.get(summary.counterparty_handle),
                    "status": CommitmentStatus.PENDING_BOOT_CONFIRM,
                }
            )
            comm_repo.upsert_commitment(c_dto)
            persisted_boot_commitments.append(c_dto)

    # 3. Release PENDING_BOOTSTRAP_GATE threads & run single post-boot delta sync
    from mail_organizer_v1.cognition.header_gate import evaluate_header_gate

    final_hid = init_history_id
    delta_count = 0
    if init_history_id is not None:
        delta_envs, final_hid = await mail_port.fetch_history_delta(
            tenant_id, user_id, init_history_id
        )
        delta_count = len(delta_envs)
        for d_env in delta_envs:
            if thread_repo.exists_event_by_external_id(d_env.external_msg_id):
                continue
            d_clean = strip_quotes_and_boilerplate(d_env.body_text).authored_body_clean or d_env.body_text
            d_sender_canon = canonicalize_handle(d_env.sender_handle) or d_env.sender_handle
            d_contact = contact_repo.get_by_handle(d_sender_canon)
            d_tier = (
                d_contact.relationship_tier
                if d_contact is not None
                else RelationshipTier.UNSCREENED
            )
            d_gate = evaluate_header_gate(
                d_env,
                self_handles=merged_aliases,
                contact_tier=d_tier,
                is_domain_sweep_rule=bool(d_contact and d_contact.is_domain_sweep_rule),
            )
            is_d_outbound = d_env.direction == EventDirection.OUTBOUND or d_sender_canon in {
                canonicalize_handle(a) for a in merged_aliases if a.strip()
            }
            if is_d_outbound:
                d_zone = UiZone.BRIEFING_WAITING
                d_wf = ThreadWorkflowState.SENT_WAITING_THEM
                d_act = RecipientAction.ACKNOWLEDGE_RECEIPT
                d_ball = BallInCourt.COUNTERPARTY
            elif d_gate.bypass_llm:
                d_zone = d_gate.ui_zone
                d_wf = d_gate.workflow_state
                d_act = d_gate.recipient_action
                d_ball = d_gate.ball_in_court
            else:
                d_zone = UiZone.ACTION_QUEUE
                d_wf = ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
                d_act = RecipientAction.DECIDE_APPROVE
                d_ball = BallInCourt.USER

            d_thr = thread_repo.upsert_thread(
                external_thread_id=d_env.external_thread_id,
                channel=d_env.channel,
                dek_scope=d_gate.dek_scope,
                ui_zone=d_zone,
                workflow_state=d_wf,
                recipient_action=d_act,
                urgency_tier=d_gate.urgency_tier,
                subject=d_env.subject or "(no subject)",
                ball_in_court=d_ball,
                is_bcc_recipient=d_gate.is_bcc_recipient,
                allow_one_tap_approve=False,
                overlay_meta={
                    "external_thread_id": d_env.external_thread_id,
                    "sender_handle": d_sender_canon,
                    "sender_display_name": d_env.sender_display_name or d_sender_canon,
                    "recipient_tier": d_tier.value,
                },
                now_utc=clk.now_utc(),
            )
            thread_repo.append_event(
                thread_id=d_thr.thread_id,
                external_msg_id=d_env.external_msg_id,
                root_claim_hash=compute_root_claim_hash(d_clean, subject=d_env.subject),
                direction=d_env.direction,
                channel=d_env.channel,
                dek_scope=d_gate.dek_scope,
                occurred_at_utc=d_env.occurred_at_utc,
                raw_body=d_env.body_text,
                normalized_text=d_clean,
                spf_dkim_status=d_env.spf_dkim_status,
            )

    released_ids: list[str] = []
    for thr in thread_repo.list_threads_by_zone():
        if thr.workflow_state == ThreadWorkflowState.PENDING_BOOTSTRAP_GATE:
            thr_evs = thread_repo.list_thread_events(thr.thread_id)
            rel_last_outbound = bool(thr_evs and thr_evs[-1].direction == EventDirection.OUTBOUND)
            thread_repo.upsert_thread(
                external_thread_id=thr.external_thread_id or f"ext:{thr.thread_id}",
                thread_id=thr.thread_id,
                channel=thr.channel,
                dek_scope=thr.dek_scope,
                ui_zone=UiZone.BRIEFING_WAITING if rel_last_outbound else UiZone.ACTION_QUEUE,
                workflow_state=(
                    ThreadWorkflowState.SENT_WAITING_THEM
                    if rel_last_outbound
                    else ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
                ),
                recipient_action=thr.recipient_action,
                urgency_tier=thr.urgency_tier,
                subject=thr.subject,
                project_id=thr.project_id,
                situation_id=thr.situation_id,
                managerial_mode=thr.managerial_mode,
                ball_in_court=BallInCourt.COUNTERPARTY if rel_last_outbound else thr.ball_in_court,
                pre_t0_bucket=thr.pre_t0_bucket,
                is_bcc_recipient=thr.is_bcc_recipient,
                allow_one_tap_approve=thr.allow_one_tap_approve,
                sla_due_utc=thr.sla_due_utc,
                resurface_at_utc=thr.resurface_at_utc,
                desktop_staged_slot_utc=thr.desktop_staged_slot_utc,
                card_summary=thr.card_summary,
                precomputed_diff=thr.precomputed_diff,
                cnt_rev_rows=thr.cnt_rev_rows,
                loss_aversion_banner=thr.loss_aversion_banner,
                overlay_meta=thr.overlay_meta,
                now_utc=clk.now_utc(),
            )
            released_ids.append(thr.thread_id)

    t_done = clk.now_utc()
    profile_repo.upsert_user_profile(
        current_title=owner_title,
        self_aliases=merged_aliases,
        owned_domains=owned_domains,
        cohort_style_priors=profiler.export_cohort_priors_dict(),
        initial_history_id=init_history_id or "boot_0",
        last_history_id=final_hid or init_history_id or "boot_0",
        bootstrap_completed_utc=t_done,
        user_id=user_id,
    )

    return base_report.model_copy(
        update={
            "final_history_id": final_hid,
            "bootstrap_completed_utc": t_done,
            "staged_boot_commitments": tuple(persisted_boot_commitments) or base_report.staged_boot_commitments,
            "delta_synced_count": delta_count,
            "released_gate_thread_ids": tuple(released_ids),
        }
    )


proc_c05_run_bootstrap = run_bootstrap_job

__all__ = [
    "BOOTSTRAP_MAIL_WINDOW_DAYS",
    "BOOTSTRAP_WA_WINDOW_DAYS",
    "PENDING_BOOT_CONFIRMATION_STATUS",
    "ColdStartThreadSummary",
    "ColdStartBootstrapReport",
    "derive_owned_corporate_domains",
    "infer_bootstrap_relationship_tier",
    "classify_pre_t0_bucket",
    "profile_cold_start_corpus",
    "run_bootstrap_job",
    "proc_c05_run_bootstrap",
]
