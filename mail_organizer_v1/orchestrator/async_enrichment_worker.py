# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Thin Async Enrichment Worker (`STEP_06` § 2).

Drains `DurableInboundQueuePort` per user under serialized `acquire_user_session(..., write=True)`:
1. `BOOTSTRAP` -> `PROC-C05` (`run_bootstrap_job` + `DormantContactHydrator` + watermark release).
2. **`INTERNAL_EMAIL` & `WHATSAPP` `O1` Staff-Chase Reply Correlation**:
   On `GMAIL_DELTA` / `WA_INBOUND`, checks `DraftAndChaseRepo.find_open_chase_by_thread_or_handle`
   and `correlate_inbound_staff_chase_reply` (`In-Reply-To == chase.outbound_msg_id`, `[Internal Check]`
   / `[ARC-...]` / `PO-...` ref IDs, or open chase from staff sender), runs `JEV-04` validation
   (`PARTIAL_ACK`, `AMOUNT_MISMATCH -> AMOUNT_MISMATCH_HOLD`, `COMPLETE_ANSWER`), advances
   `barrier_group_id` fan-in, promotes parent thread `AWAITING_INTERNAL_INPUT -> READY_TO_SEND`,
   and re-synthesizes the staged draft incorporating the staff-verified `SemanticAtom`.
3. Standard omnichannel events -> `PROC-N01..N06 -> PROC-C01..C04 -> PROC-D01..D09 -> PROC-C06..C07 -> PROC-U01`.
4. `EXT_WEBHOOK` -> `PmTrackerPort` / `CrmProviderPort` / `KnowledgeWikiPort`.
"""

from __future__ import annotations

import asyncio
import base64
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import re
from typing import Any, Final
import uuid

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from core_platform.app.llm.gateway import get_llm_cost_tracker

from mail_organizer_v1.adapters.pm_tracker_adapter import PmTrackerAdapter
from mail_organizer_v1.cognition.cold_start_profiler import (
    ColdStartBootstrapReport,
    derive_owned_corporate_domains,
    infer_bootstrap_relationship_tier,
    run_bootstrap_job,
)
from mail_organizer_v1.cognition.context_packer import pack_hierarchical_context
from mail_organizer_v1.cognition.dormant_hydrator import DormantContactHydrator
from mail_organizer_v1.cognition.header_gate import is_automated_system_notice
from mail_organizer_v1.cognition.jev_question_specs import (
    Jev04WaChaseDecision,
    build_jev04_wa_and_chase_guard_specs,
    outbound_expects_counterparty_reply,
    parse_jev04_wa_chase_result,
)
from mail_organizer_v1.cognition.llm_schema_adapter import (
    GatewayTriEngineInferenceAdapter,
    Sys2CombinedAnalysisSchema,
    Sys2SituationStanceSchema,
)
from mail_organizer_v1.cognition.tri_engine_router import (
    TriEngineRouteResult,
    TriEngineSandwichRouter,
)
from mail_organizer_v1.cognition.unified_triage_core import build_triage_overlay_meta
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.domain.triage_decision_policy import (
    choose_series_lead,
    compute_default_reply_all_recipients,
    enforce_zone_action_state_invariants,
    evaluate_monotonic_reopen_promotion,
    evaluate_triage_policy,
    extract_bounced_recipient_handles,
    is_allowlisted_portal_console_sender,
    is_automated_or_noreply_handle,
    is_critical_actionable_alert,
    is_delivery_bounce_notice,
    is_draft_eligible_for_thread,
    is_series_terminal_notice,
)
from mail_organizer_v1.contracts.enums import (
    AtomKind,
    BallInCourt,
    ChannelKind,
    ColdSubkind,
    CommitmentDirection,
    CommitmentStatus,
    DeadlineType,
    DekScope,
    DraftStatus,
    EpistemicMode,
    EpistemicStatus,
    EventDirection,
    EvidenceTier,
    ExternalProviderKey,
    FactVolatility,
    LineageRelationType,
    ManagerialMode,
    MaxCommitmentTitleWords,
    MemoryTier,
    OAuthHealthStatus,
    Polarity,
    PriorityLane,
    ProjectStatus,
    QueueJobKind,
    RecipientAction,
    RecipientRole,
    RelationshipTier,
    ResolutionChannelTag,
    SenderAmbiguityReason,
    SituationMutationType,
    SituationStatus,
    StaffChaseChannel,
    StaffChaseStatus,
    StanceProvenance,
    TeamRelationKind,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
    WeighInTrigger,
)
from mail_organizer_v1.contracts.envelopes import (
    AttachmentMetaDto,
    ClaimedQueueJob,
    CntRevDiffRow,
    CommitmentDto,
    HybridSearchHit,
    OrgMemberRecord,
    RawIngressEnvelope,
    RedactedStaffAskSpec,
    RevocationChecklistItem,
    SemanticAtomDto,
    StagedDraftDto,
    TelemetryCountersDto,
    VoiceGistPill,
    canonicalize_slot_family_within_situation,
    FACET_LABELS,
    extract_decimal_safe_questions,
    extract_rfc_reply_headers,
    extract_topic_slot_facets,
    format_faceted_situation_title,
    format_trusted_atoms_xml,
    has_explicit_parameter_token,
    slot_matches_facets,
)
from mail_organizer_v1.contracts.errors import (
    ConnectorCircuitOpenError,
    VaultIntegrityOrTamperError,
)
from mail_organizer_v1.contracts.ports import (
    CalendarProviderPort,
    CloudDrivePort,
    CrmProviderPort,
    DocumentScannerPort,
    DurableInboundQueuePort,
    EmbeddingPort,
    KnowledgeWikiPort,
    MailProviderPort,
    PmTrackerPort,
    SovereignVaultPort,
    TenantOrgAndKnowledgePort,
    TriEngineInferencePort,
    VaultCipherPort,
    WhatsAppChannelPort,
)
from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys
from mail_organizer_v1.domain.commitment_machine import (
    add_working_days_utc,
    build_revocation_checklist_items,
    enforce_commitment_title_budget,
    fulfill_commitment_cross_channel,
)
from mail_organizer_v1.domain.gap_one_tap_chase import (
    StaffChaseItemState,
    build_redacted_staff_ask_spec,
    classify_sender_ambiguity,
    correlate_inbound_staff_chase_reply,
    extract_subject_reference_ids,
    format_internal_email_o1_subject,
)
from mail_organizer_v1.domain.managerial_oversight import (
    ManagerialOversightInput,
    SubordinateProfile,
    evaluate_managerial_oversight,
    parse_leave_windows_utc,
)
from mail_organizer_v1.domain.multi_actor_stance import (
    ActorStanceInput,
    evaluate_multi_actor_stances,
)
from mail_organizer_v1.domain.occasion_engine import (
    OccasionCandidateInput,
    detect_occasions_in_text,
    evaluate_occasion_policy,
)
from mail_organizer_v1.domain.pacing_and_breaker import (
    QueuedNotificationCandidate,
    evaluate_complexity_circuit_breaker,
    evaluate_notification_pacing,
)
from mail_organizer_v1.domain.semantic_atom_graph import (
    CandidateAtomInput,
    SemanticAtomGraph,
    extract_cnt_rev_diff_rows,
    mutate_slot_atoms,
)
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
from mail_organizer_v1.drafting.bayesian_style import (
    BayesianCohortStyleProfiler,
    count_prose_words,
    resolve_owner_display_name,
)
from mail_organizer_v1.drafting.cascade_composer import (
    CascadeSubTaskSpec,
    compose_team_cascade_draft,
)
from mail_organizer_v1.drafting.occasion_composer import compose_occasion_note
from mail_organizer_v1.platform_ext.vault_pool import format_utc_iso
from mail_organizer_v1.drafting.safety_verifier import (
    extract_cloud_drive_urls,
    verify_outbound_draft_safety,
)
from mail_organizer_v1.drafting.voice_gist_composer import compose_voice_gist_draft
from mail_organizer_v1.normalizers.chat_bundler import (
    bundle_and_disentangle_chat,
    chat_turn_from_envelope,
)
from mail_organizer_v1.normalizers.claim_fingerprint import (
    compute_root_claim_hash,
    strip_reply_forward_wrappers,
)
from mail_organizer_v1.normalizers.contact_continuity import (
    HomonymCandidateInput,
    evaluate_homonym_ambiguity_gate,
)
from mail_organizer_v1.normalizers.quote_chain_segmenter import segment_quote_chain
from mail_organizer_v1.normalizers.quote_stripper import strip_quotes_and_boilerplate
from mail_organizer_v1.normalizers.spoken_normalizer import normalize_spoken_transcript
from mail_organizer_v1.orchestrator.learning_flywheel import LearningFlywheel
from mail_organizer_v1.orchestrator.omnichannel_synthesis_service import (
    OmnichannelSynthesisService,
    is_automated_notification_subject,
)
from mail_organizer_v1.orchestrator.situation_reconciler import (
    DeterministicSituationReconciler,
    build_situation_sibling_snapshots,
    extract_external_counterparty_keys_for_handles,
    extract_initiative_tokens,
    extract_thread_external_counterparty_keys,
    refresh_sibling_email_cards_in_session,
    resolve_owned_corporate_domains,
)
from mail_organizer_v1.orchestrator.staff_chase_correlator import (
    StaffChaseReplyCorrelator,
    extract_first_amount as _extract_first_amount,
)
from mail_organizer_v1.orchestrator.undo_hold_coordinator import (
    UndoHoldCoordinator,
    consolidate_duplicate_unanswered_nudges,
    resolve_superseded_sibling_threads_on_outbound,
)
from mail_organizer_v1.platform_ext.inbound_queue import DurableInboundQueue
from mail_organizer_v1.platform_ext.media_and_embedding_bridge import (
    deterministic_feature_hash_256d,
)
from mail_organizer_v1.platform_ext.vault_pool import SovereignVaultPool, parse_utc_iso
from mail_organizer_v1.platform_ext.wa_coex_ingress import WaCoexWebhookEvent
from mail_organizer_v1.storage.ram_search_index import (
    RamHybridSearchIndex,
    extract_sparse_tokens,
)
from mail_organizer_v1.storage.repositories import (
    AttachmentAndExtLinkRepo,
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    ContactRecord,
    DraftAndChaseRepo,
    EffectiveTeamMemberRecord,
    InteractionEventRecord,
    ProjectAndSituationRepo,
    SemanticAtomAndFactRepo,
    SituationRecord,
    StaffChaseRecord,
    ThreadAndEventRepo,
    ThreadRecord,
    VaultProfileAndConsentRepo,
    assemble_four_leg_thread_evidence,
    canonicalize_handle,
    load_four_leg_drafting_bundle,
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

logger = logging.getLogger("mail_organizer_v1.orchestrator.worker")

_AMOUNT_NUM_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:₹|\bINR\b|\bRs\.?|\bUSD\b|\bEUR\b|\bGBP\b|\$)\s*(?P<num>\d[\d,]*(?:\.\d+)?)"
    r"(?:\s*(?P<unit>cr|crores?|l|lakhs?|lacs?|k)\b)?",
    re.IGNORECASE,
)
_COMMERCIAL_TERM_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:price|pricing|rate|payment|indemnit\w*|liabilit\w*|freight|po|days\s+net|"
    r"discount|waive\w*|surcharge|retainer|penalt\w*|ld|clause|cap|commercial|cost|amount)\b",
    re.IGNORECASE,
)
_TECHNICAL_ROLE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:engineer|cad|technical|qa|developer|architect|designer|technician)\b",
    re.IGNORECASE,
)
_COMMERCIAL_ROLE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:commercial|procurement|buyer|director|vp|head|cfo|ceo|counsel|legal|sales|finance)\b",
    re.IGNORECASE,
)
_COURTESY_STORM_RE: Final[re.Pattern[str]] = re.compile(
    r"^\s*(?:thanks|thank\s+you|many\s+thanks|noted|received|great\s+job(?:\s+team)?|"
    r"well\s+done(?:\s+team)?|will\s+do|got\s+it|ack|acknowledged)"
    r"(?:\s+(?:team|all|everyone|folks))?[\s,!.]*$",
    re.IGNORECASE,
)
_LOCK_IN_SCOPE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:unless\s+anyone\s+has\s+objections|let['’]?s\s+execute|proceed\s+unless|"
    r"lock\s+in|execute\s+the|going\s+ahead\s+at)\b",
    re.IGNORECASE,
)
_WAIVER_LEGAL_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:waive\w*|ld\s+clause|liquidated\s+damages|unlimited\s+indemnity|sign\s+contract)\b",
    re.IGNORECASE,
)
_QUESTION_LINE_RE: Final[re.Pattern[str]] = re.compile(r"[^.!?\n]*\?")
_INTERROGATIVE_VERIFY_QUESTION_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:\b(?:is|are|was|were|will|does|do|did|has|have)\s+(?:the|our|your|this|that|it|we)\b"
    r"|\bgoing\s+to\s+stretch\b|\bstill\s+(?:working|at|on)\b|\bor\s+can\s+(?:you|your|we)\b)",
    re.IGNORECASE,
)
_EXPLICIT_PROPOSAL_CUE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:we\s+(?:propose|offer|confirm|approved|agreed)|let['’]?s\s+(?:make\s+it|set\s+it)|"
    r"counter[- ]?offer|revised\s+to)\b",
    re.IGNORECASE,
)


def _is_interrogative_question_not_fact(
    *,
    evidence_quote: str,
    rev_value: str,
    authored_text: str,
    sender_asks: Sequence[str],
    epistemic_mode: EpistemicMode,
) -> bool:
    """Reject interrogative sender verification questions mistakenly extracted as `SemanticAtom` facts."""
    _ = sender_asks
    if epistemic_mode in {EpistemicMode.BINDING_DECISION, EpistemicMode.TENTATIVE_CONSENSUS}:
        if _INTERROGATIVE_VERIFY_QUESTION_RE.search(evidence_quote or "") is None:
            return False

    q_clean = (evidence_quote or "").strip()
    val_clean = (rev_value or "").strip()
    if (
        q_clean.endswith("?")
        and _EXPLICIT_PROPOSAL_CUE_RE.search(q_clean) is None
        and _INTERROGATIVE_VERIFY_QUESTION_RE.search(q_clean) is not None
    ):
        return True

    if len(val_clean) >= 2 and authored_text.strip():
        val_low = val_clean.casefold()
        clauses = [
            s.strip()
            for s in re.split(r"(?<=[.!?])\s+|;\s*|\n+", authored_text)
            if s.strip() and val_low in s.casefold()
        ]
        if (
            clauses
            and all(s.endswith("?") for s in clauses)
            and all(_EXPLICIT_PROPOSAL_CUE_RE.search(s) is None for s in clauses)
            and any(_INTERROGATIVE_VERIFY_QUESTION_RE.search(s) is not None for s in clauses)
        ):
            return True
    return False
_PM_PROVIDERS: Final[frozenset[ExternalProviderKey]] = frozenset(
    {
        ExternalProviderKey.JIRA,
        ExternalProviderKey.LINEAR,
        ExternalProviderKey.ASANA,
        ExternalProviderKey.CLICKUP,
    }
)
_CRM_PROVIDERS: Final[frozenset[ExternalProviderKey]] = frozenset(
    {
        ExternalProviderKey.SALESFORCE,
        ExternalProviderKey.HUBSPOT,
        ExternalProviderKey.ZOHO_CRM,
        ExternalProviderKey.PIPEDRIVE,
    }
)
_WIKI_PROVIDERS: Final[frozenset[ExternalProviderKey]] = frozenset(
    {
        ExternalProviderKey.CONFLUENCE,
        ExternalProviderKey.NOTION,
    }
)


def _channel_to_resolution_tag(channel: ChannelKind) -> ResolutionChannelTag:
    if channel in {ChannelKind.WHATSAPP, ChannelKind.WHATSAPP_ZIP}:
        return ResolutionChannelTag.WHATSAPP
    if channel == ChannelKind.VOICE_CALL:
        return ResolutionChannelTag.VOICE_CALL
    if channel == ChannelKind.MEETING_AUDIO:
        return ResolutionChannelTag.MEETING_AUDIO
    return ResolutionChannelTag.EMAIL


class AsyncEnrichmentWorker:
    """Drains `DurableInboundQueuePort` per user and runs the full omnichannel pipeline."""

    def __init__(
        self,
        *,
        vault_pool: SovereignVaultPort,
        inbound_queue: DurableInboundQueuePort,
        cipher: VaultCipherPort | None = None,
        tenant_service: TenantOrgAndKnowledgePort | None = None,
        mail_port: MailProviderPort | None = None,
        whatsapp_port: WhatsAppChannelPort | None = None,
        calendar_port: CalendarProviderPort | None = None,
        scanner_port: DocumentScannerPort | None = None,
        pm_port: PmTrackerPort | None = None,
        crm_port: CrmProviderPort | None = None,
        cloud_drive_port: CloudDrivePort | None = None,
        wiki_port: KnowledgeWikiPort | None = None,
        inference_port: TriEngineInferencePort | None = None,
        embedding_port: EmbeddingPort | None = None,
        router: TriEngineSandwichRouter | None = None,
        dormant_hydrator: DormantContactHydrator | None = None,
        flywheel: LearningFlywheel | None = None,
        undo_coordinator: UndoHoldCoordinator | None = None,
        external_thread_id_resolver: Callable[[str, int, str], str] | None = None,
        sender_info_resolver: (
            Callable[[str, int, str], tuple[str, RelationshipTier]] | None
        ) = None,
        overlay_callback: Callable[[str, int, str, dict[str, Any]], None] | None = None,
        known_users_provider: Callable[[], list[tuple[str, int]]] | None = None,
        clock: ClockPort | None = None,
        batch_limit: int = 16,
        poll_interval_seconds: float = 1.5,
        max_auto_synthesis_threads: int = 5,
    ) -> None:
        self._vault_pool = vault_pool
        self._inbound_queue = inbound_queue
        self._cipher: VaultCipherPort = cipher if cipher is not None else vault_pool
        self._tenant_service = tenant_service
        self._mail_port = mail_port
        self._whatsapp_port = whatsapp_port
        self._calendar_port = calendar_port
        self._scanner_port = scanner_port
        self._pm_port = pm_port
        self._crm_port = crm_port
        self._cloud_drive_port = cloud_drive_port
        self._wiki_port = wiki_port
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()

        eff_inference: TriEngineInferencePort = (
            inference_port
            if inference_port is not None
            else GatewayTriEngineInferenceAdapter()
        )
        self._inference_port: TriEngineInferencePort = eff_inference
        self._embedding_port: EmbeddingPort = (
            embedding_port if embedding_port is not None else eff_inference
        )
        self._router: TriEngineSandwichRouter = (
            router
            if router is not None
            else TriEngineSandwichRouter(eff_inference, clock=self._clock)
        )
        self._dormant_hydrator: DormantContactHydrator = (
            dormant_hydrator
            if dormant_hydrator is not None
            else DormantContactHydrator(
                mail_port=mail_port,
                crm_port=crm_port,
                inference_port=eff_inference,
                clock=self._clock,
            )
        )
        self._flywheel = flywheel
        self._undo_coordinator = undo_coordinator
        self._external_thread_id_resolver = external_thread_id_resolver
        self._sender_info_resolver = sender_info_resolver
        self._overlay_callback = overlay_callback
        self._known_users_provider = known_users_provider
        self._batch_limit = max(1, int(batch_limit))
        self._poll_interval_seconds = max(0.05, float(poll_interval_seconds))
        self._max_auto_synthesis_threads = max(0, int(max_auto_synthesis_threads))
        self._auto_synthesized_counts: dict[tuple[str, int], int] = {}
        self._reconciled_users: set[tuple[str, int]] = set()
        self._synthesized_event_ids: set[tuple[str, int, str]] = set()
        self._thread_synthesis_locks: dict[tuple[str, int, str], asyncio.Lock] = {}
        self._stop_event = asyncio.Event()
        self._jobs_processed = 0

        self._staff_chase_correlator = StaffChaseReplyCorrelator(
            vault_pool=self._vault_pool,
            cipher=self._cipher,
            inference_port=self._inference_port,
            mail_port=self._mail_port,
            whatsapp_port=self._whatsapp_port,
            cloud_drive_port=self._cloud_drive_port,
            flywheel=self._flywheel,
            undo_coordinator=self._undo_coordinator,
            external_thread_id_resolver=self._external_thread_id_resolver,
            sender_info_resolver=self._sender_info_resolver,
            overlay_callback=self._overlay_callback,
            owner_full_name_resolver=self._resolve_owner_full_name,
            clock=self._clock,
        )
        self._situation_reconciler = DeterministicSituationReconciler(
            vault_pool=self._vault_pool,
            cipher=self._cipher,
            reconciled_users=self._reconciled_users,
            clock=self._clock,
        )
        self._synthesis_service = OmnichannelSynthesisService(
            vault_pool=self._vault_pool,
            cipher=self._cipher,
            inference_port=self._inference_port,
            envelope_processor=self.process_omnichannel_envelope,
            zero_llm_reconciler=self.reconcile_deterministic_situations_zero_llm,
            reconciled_users=self._reconciled_users,
            thread_synthesis_locks=self._thread_synthesis_locks,
            auto_synthesized_counts=self._auto_synthesized_counts,
            max_auto_synthesis_threads=self._max_auto_synthesis_threads,
            mail_port=self._mail_port,
            clock=self._clock,
        )

    @property
    def jobs_processed(self) -> int:
        return self._jobs_processed

    async def _resolve_owner_full_name(
        self,
        tenant_id: str,
        user_id: int,
        self_aliases: Sequence[str] | frozenset[str] = (),
        current_title: str = "",
    ) -> str:
        """Resolve human owner display name (+ optional title) from OrgDirectory, PlatformUser, or self_aliases."""
        if self._tenant_service is not None:
            for alias in self_aliases:
                if "@" in alias:
                    try:
                        om = await self._tenant_service.lookup_org_member(tenant_id, alias)
                        if om is not None and om.full_name.strip():
                            return resolve_owner_display_name(
                                explicit_full_name=om.full_name.strip(),
                                self_aliases=tuple(self_aliases),
                                current_title=current_title or om.role_title,
                            )
                    except Exception:
                        pass
        try:
            from core_platform.app.identity.service import get_user_identity_service

            p_user = get_user_identity_service().get_user_by_id(str(user_id))
            if p_user is not None and getattr(p_user, "full_name", None):
                resolved = resolve_owner_display_name(
                    explicit_full_name=str(p_user.full_name),
                    self_aliases=tuple(self_aliases),
                    current_title=current_title,
                )
                if resolved:
                    return resolved
        except Exception:
            pass
        return resolve_owner_display_name(
            self_aliases=tuple(self_aliases),
            current_title=current_title,
        )

    def _iter_vault_coords(self) -> list[tuple[str, int]]:
        coords: dict[tuple[str, int], None] = {}
        if self._known_users_provider is not None:
            for item in self._known_users_provider():
                coords[item] = None
        if isinstance(self._vault_pool, SovereignVaultPool):
            for known in self._vault_pool.list_known_vault_coords():
                coords[known] = None
        return list(coords.keys())

    async def drain_user_queue(
        self,
        tenant_id: str,
        user_id: int,
        *,
        max_batches: int = 8,
    ) -> list[dict[str, Any]]:
        """Claim and execute runnable queue jobs for `(tenant_id, user_id)`."""
        clean_tid = tenant_id.strip()
        outcomes: list[dict[str, Any]] = []

        for _ in range(max(1, max_batches)):
            now_utc = self._clock.now_utc()
            claimed = await self._inbound_queue.claim_next_batch(
                clean_tid,
                user_id,
                self._batch_limit,
                now_utc,
            )
            if not claimed:
                break

            for job in claimed:
                try:
                    res = await self._execute_claimed_job(job)
                    await self._inbound_queue.mark_done(job.job_id)
                    self._jobs_processed += 1
                    outcomes.append(
                        {
                            "job_id": job.job_id,
                            "job_kind": job.job_kind.value,
                            "status": "DONE",
                            "result": res,
                        }
                    )
                except Exception as exc:
                    err_code = type(exc).__name__
                    next_status = await self._inbound_queue.mark_failed_or_retry(
                        job.job_id,
                        err_code,
                        self._clock.now_utc(),
                    )
                    logger.warning(
                        "[AsyncEnrichmentWorker] Job %s (%s) failed -> %s: %s",
                        job.job_id,
                        job.job_kind.value,
                        next_status.value,
                        exc,
                    )
                    outcomes.append(
                        {
                            "job_id": job.job_id,
                            "job_kind": job.job_kind.value,
                            "status": next_status.value,
                            "error": str(exc),
                        }
                    )
        return outcomes

    async def drain_all_once(self) -> int:
        """Drain one pass across all unlocked/known user vaults."""
        processed = 0
        for tenant_id, user_id in self._iter_vault_coords():
            if (
                isinstance(self._vault_pool, SovereignVaultPool)
                and not self._vault_pool.can_access_vault_in_background(tenant_id, user_id)
            ):
                continue
            res = await self.drain_user_queue(tenant_id, user_id, max_batches=2)
            processed += len(res)
        return processed

    async def run(self) -> None:
        """Background daemon loop draining `DurableInboundQueuePort` until `stop()`."""
        self._stop_event.clear()
        while not self._stop_event.is_set():
            try:
                await self.drain_all_once()
            except Exception as exc:
                logger.debug("[AsyncEnrichmentWorker] Cycle error: %s", exc)
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self._poll_interval_seconds
                )
            except TimeoutError:
                pass

    def stop(self) -> None:
        """Signal the background worker loop to stop cleanly."""
        self._stop_event.set()

    # ========================================================================
    # Job Dispatch by `QueueJobKind`
    # ========================================================================

    async def _execute_claimed_job(self, job: ClaimedQueueJob) -> dict[str, Any]:
        payload_obj = json.loads(job.payload_json) if job.payload_json.strip() else {}
        payload: dict[str, Any] = payload_obj if isinstance(payload_obj, dict) else {}

        if job.job_kind == QueueJobKind.BOOTSTRAP:
            return await self._handle_bootstrap_job(job.tenant_id, job.user_id, payload)

        if job.job_kind == QueueJobKind.EXT_WEBHOOK:
            return await self._handle_ext_webhook_job(job.tenant_id, job.user_id, payload)

        envelopes = await self._extract_envelopes_for_job(job, payload)
        processed_events: list[dict[str, Any]] = []

        # If WhatsApp burst (>= 2 INBOUND WA messages), annotate chat bundles via PROC-N03
        bundle_by_msg_id: dict[str, str] = {}
        if job.job_kind in {QueueJobKind.WA_INBOUND, QueueJobKind.WA_ZIP_IMPORT} and len(envelopes) >= 2:
            turns = [
                chat_turn_from_envelope(env)
                for env in envelopes
                if env.direction == EventDirection.INBOUND
            ]
            if len(turns) >= 2:
                disentangled = bundle_and_disentangle_chat(turns)
                bundle_by_msg_id = dict(disentangled.msg_to_bundle_id)

        for env in envelopes:
            ev_res = await self.process_omnichannel_envelope(
                env,
                subthread_bundle_id=bundle_by_msg_id.get(env.external_msg_id),
            )
            processed_events.append(ev_res)

        await self._refresh_zero_plaintext_telemetry(job.tenant_id, job.user_id)
        return {
            "processed_count": len(processed_events),
            "events": processed_events,
        }

    # ========================================================================
    # 1. `BOOTSTRAP` -> `PROC-C05`
    # ========================================================================

    async def _complete_local_bootstrap_watermark(
        self,
        *,
        tenant_id: str,
        user_id: int,
        owner_title: str,
        extra_aliases: tuple[str, ...],
        now_utc: datetime,
    ) -> dict[str, Any]:
        if isinstance(self._inbound_queue, DurableInboundQueue):
            await self._inbound_queue.set_bootstrap_watermark(
                tenant_id,
                user_id,
                initial_history_id="boot_local_0",
                last_history_id="boot_local_0",
                bootstrap_completed_utc=now_utc,
            )
        async with self._vault_pool.acquire_user_session(
            tenant_id, user_id, write=True
        ) as handle:
            keys: UnlockedVaultKeys = getattr(handle, "keys")
            prof_repo = VaultProfileAndConsentRepo(
                handle.session, self._cipher, keys, clock=self._clock
            )
            eff_aliases = extra_aliases or (f"user{user_id}@tenant.local",)
            prof_repo.upsert_user_profile(
                current_title=owner_title,
                self_aliases=eff_aliases,
                owned_domains=derive_owned_corporate_domains(eff_aliases),
                initial_history_id="boot_local_0",
                last_history_id="boot_local_0",
                bootstrap_completed_utc=now_utc,
                user_id=user_id,
            )
        await self._refresh_zero_plaintext_telemetry(
            tenant_id, user_id, bootstrap_state="COMPLETED"
        )
        return {
            "bootstrap_state": "COMPLETED",
            "mode": "LOCAL_NO_MAIL_PORT",
            "bootstrap_completed_utc": now_utc.isoformat(),
        }

    async def _handle_bootstrap_job(
        self,
        tenant_id: str,
        user_id: int,
        payload: Mapping[str, Any],
    ) -> dict[str, Any]:
        now_utc = self._clock.now_utc()
        owner_title = str(payload.get("owner_title") or "Account Owner")
        raw_aliases = payload.get("self_aliases")
        extra_aliases: tuple[str, ...] = (
            tuple(str(a) for a in raw_aliases if str(a).strip())
            if isinstance(raw_aliases, list)
            else (
                (str(payload["email"]),)
                if payload.get("email") and str(payload["email"]).strip()
                else ()
            )
        )
        wa_zip_b64 = payload.get("wa_zip_b64")
        wa_zip_bytes = (
            base64.b64decode(str(wa_zip_b64).encode("ascii"))
            if isinstance(wa_zip_b64, str) and wa_zip_b64.strip()
            else None
        )

        if self._mail_port is None:
            return await self._complete_local_bootstrap_watermark(
                tenant_id=tenant_id,
                user_id=user_id,
                owner_title=owner_title,
                extra_aliases=extra_aliases,
                now_utc=now_utc,
            )

        # Pre-fetch provider data OUTSIDE write_lock so OAuth-backed adapters never self-deadlock!
        since_mail_utc = now_utc - timedelta(days=90)
        try:
            prefetched_aliases = await self._mail_port.fetch_send_as_aliases(
                tenant_id, user_id
            )
            prefetched_mail, prefetched_init_hid = await self._mail_port.fetch_stratified_90d(
                tenant_id, user_id, since_mail_utc
            )
            prefetched_deltas: list[RawIngressEnvelope] = []
            prefetched_final_hid = prefetched_init_hid or "boot_0"
            if prefetched_init_hid is not None:
                prefetched_deltas, prefetched_final_hid = (
                    await self._mail_port.fetch_history_delta(
                        tenant_id, user_id, prefetched_init_hid
                    )
                )
        except Exception:
            # No live OAuth token linked yet -> complete deterministic local bootstrap watermark
            return await self._complete_local_bootstrap_watermark(
                tenant_id=tenant_id,
                user_id=user_id,
                owner_title=owner_title,
                extra_aliases=extra_aliases,
                now_utc=now_utc,
            )

        prefetched_wa_coex: list[RawIngressEnvelope] = []
        if self._whatsapp_port is not None:
            try:
                prefetched_wa_coex = await self._whatsapp_port.fetch_coex_1to1_history_6m(
                    tenant_id, user_id, now_utc - timedelta(days=180)
                )
            except Exception:
                prefetched_wa_coex = []

        outer_mail = self._mail_port
        outer_wa = self._whatsapp_port

        class _CachedBootMailPort:
            async def fetch_send_as_aliases(
                self, t_id: str, u_id: int
            ) -> tuple[str, ...]:
                _ = (t_id, u_id)
                return prefetched_aliases

            async def fetch_stratified_90d(
                self, t_id: str, u_id: int, s_utc: datetime
            ) -> tuple[list[RawIngressEnvelope], str | None]:
                _ = (t_id, u_id, s_utc)
                return list(prefetched_mail), prefetched_init_hid

            async def fetch_history_delta(
                self, t_id: str, u_id: int, s_hid: str
            ) -> tuple[list[RawIngressEnvelope], str]:
                _ = (t_id, u_id, s_hid)
                return list(prefetched_deltas), prefetched_final_hid

            async def search_archive_messages(
                self, t_id: str, u_id: int, query: str, max_results: int = 20
            ) -> list[RawIngressEnvelope]:
                return await outer_mail.search_archive_messages(
                    t_id, u_id, query, max_results
                )

            async def has_external_sent_reply_since(
                self, t_id: str, u_id: int, ext_tid: str, s_utc: datetime
            ) -> bool:
                return await outer_mail.has_external_sent_reply_since(
                    t_id, u_id, ext_tid, s_utc
                )

            async def create_native_draft(
                self,
                t_id: str,
                u_id: int,
                ext_tid: str,
                to_h: Sequence[str],
                cc_h: Sequence[str],
                subj: str,
                body: str,
            ) -> str:
                return await outer_mail.create_native_draft(
                    t_id, u_id, ext_tid, to_h, cc_h, subj, body
                )

            async def send_mime_message(
                self,
                t_id: str,
                u_id: int,
                ext_tid: str,
                to_h: Sequence[str],
                cc_h: Sequence[str],
                subj: str,
                body: str,
                in_reply_to_msg_id: str | None = None,
                attachments: Sequence[tuple[str, str, bytes]] = (),
            ) -> str:
                return await outer_mail.send_mime_message(
                    t_id,
                    u_id,
                    ext_tid,
                    to_h,
                    cc_h,
                    subj,
                    body,
                    in_reply_to_msg_id,
                    attachments,
                )

        class _CachedBootWaPort:
            async def send_session_or_template_msg(
                self,
                t_id: str,
                u_id: int,
                phone: str,
                body: str,
                last_inb: datetime | None,
                n_utc: datetime,
                template_name: str | None = None,
            ) -> str:
                assert outer_wa is not None
                return await outer_wa.send_session_or_template_msg(
                    t_id, u_id, phone, body, last_inb, n_utc, template_name
                )

            async def send_disambiguation_buttons(
                self,
                t_id: str,
                u_id: int,
                phone: str,
                prompt_text: str,
                options: Sequence[tuple[str, str]],
            ) -> str:
                assert outer_wa is not None
                return await outer_wa.send_disambiguation_buttons(
                    t_id, u_id, phone, prompt_text, options
                )

            async def fetch_coex_1to1_history_6m(
                self, t_id: str, u_id: int, s_utc: datetime
            ) -> list[RawIngressEnvelope]:
                _ = (t_id, u_id, s_utc)
                return list(prefetched_wa_coex)

            def parse_coex_webhook_payload(
                self, t_id: str, u_id: int, p_load: Mapping[str, Any]
            ) -> list[RawIngressEnvelope]:
                assert outer_wa is not None
                return outer_wa.parse_coex_webhook_payload(t_id, u_id, p_load)

            def parse_exported_zip_bytes(
                self,
                t_id: str,
                u_id: int,
                z_bytes: bytes,
                owner_display_names: Sequence[str] = (),
            ) -> list[RawIngressEnvelope]:
                assert outer_wa is not None
                return outer_wa.parse_exported_zip_bytes(
                    t_id, u_id, z_bytes, owner_display_names
                )

        report: ColdStartBootstrapReport
        async with self._vault_pool.acquire_user_session(
            tenant_id, user_id, write=True
        ) as handle:
            keys = getattr(handle, "keys")
            report = await run_bootstrap_job(
                session=handle.session,
                cipher=self._cipher,
                keys=keys,
                mail_port=_CachedBootMailPort(),
                tenant_id=tenant_id,
                user_id=user_id,
                owner_title=owner_title,
                extra_self_aliases=extra_aliases,
                wa_port=_CachedBootWaPort() if outer_wa is not None else None,
                wa_zip_bytes=wa_zip_bytes,
                embedding_port=self._embedding_port,
                inference_port=self._inference_port,
                org_port=self._tenant_service,
                clock=self._clock,
            )

        if isinstance(self._inbound_queue, DurableInboundQueue):
            await self._inbound_queue.set_bootstrap_watermark(
                tenant_id,
                user_id,
                initial_history_id=report.initial_history_id or "boot_0",
                last_history_id=report.final_history_id or "boot_0",
                bootstrap_completed_utc=report.bootstrap_completed_utc,
            )
        if self._flywheel is not None:
            self._flywheel.hydrate_cohort_priors_for_user(
                tenant_id, user_id, report.cohort_style_priors
            )
        await self._refresh_zero_plaintext_telemetry(
            tenant_id, user_id, bootstrap_state="COMPLETED"
        )
        return {
            "bootstrap_state": "COMPLETED",
            "initial_history_id": report.initial_history_id,
            "final_history_id": report.final_history_id,
            "bucket_counts": {k.value: v for k, v in report.bucket_counts.items()},
            "staged_boot_commitments_count": len(report.staged_boot_commitments),
            "delta_synced_count": report.delta_synced_count,
        }

    # ========================================================================
    # 2. Envelope Extraction across Queue Job Kinds
    # ========================================================================

    async def _extract_envelopes_for_job(
        self,
        job: ClaimedQueueJob,
        payload: Mapping[str, Any],
    ) -> list[RawIngressEnvelope]:
        now_utc = self._clock.now_utc()

        # Explicit list of RawIngressEnvelope dicts
        raw_list = payload.get("envelopes")
        if isinstance(raw_list, list):
            return [RawIngressEnvelope.model_validate(item) for item in raw_list]

        # Single RawIngressEnvelope dict
        if "external_msg_id" in payload and "sender_handle" in payload:
            return [RawIngressEnvelope.model_validate(dict(payload))]

        # WaCoexWebhookEvent serialized by WhatsAppSurfaceService
        if "envelope" in payload and isinstance(payload["envelope"], Mapping):
            wa_ev = WaCoexWebhookEvent.model_validate(dict(payload))
            return [wa_ev.envelope]

        # WA_ZIP_IMPORT base64 archive
        if job.job_kind == QueueJobKind.WA_ZIP_IMPORT and payload.get("zip_b64"):
            raw_zip = base64.b64decode(str(payload["zip_b64"]).encode("ascii"))
            if self._whatsapp_port is not None:
                return self._whatsapp_port.parse_exported_zip_bytes(
                    job.tenant_id, job.user_id, raw_zip
                )
            return []

        # CALL_TRANSCRIPT / MEETING_TRANSCRIPT webhook payload
        if job.job_kind in {QueueJobKind.CALL_TRANSCRIPT, QueueJobKind.MEETING_TRANSCRIPT}:
            ch = (
                ChannelKind.VOICE_CALL
                if job.job_kind == QueueJobKind.CALL_TRANSCRIPT
                else ChannelKind.MEETING_AUDIO
            )
            ext_ref = str(payload.get("external_ref_id") or f"tr_{job.job_id}")
            transcript_txt = str(payload.get("transcript_text") or "")
            sender_h = str(payload.get("counterparty_handle") or "caller@voice.local")
            occ_raw = payload.get("occurred_at_utc") or payload.get("timestamp_iso")
            occ_dt = (
                parse_utc_iso(str(occ_raw))
                if isinstance(occ_raw, str) and str(occ_raw).strip()
                else now_utc
            )
            hdr_map: dict[str, str] = {"X-Audio-Channel": ch.value}
            if isinstance(payload.get("recap_highlights"), list):
                hdr_map["X-Recap-Highlights-Json"] = json.dumps(payload["recap_highlights"])
            if isinstance(payload.get("recap_topic_minutes"), list):
                hdr_map["X-Recap-Topic-Minutes-Json"] = json.dumps(
                    payload["recap_topic_minutes"]
                )
            if isinstance(payload.get("action_items"), list) and payload["action_items"]:
                hdr_map["X-Meeting-Action-Items"] = json.dumps(payload["action_items"])
            return [
                RawIngressEnvelope(
                    tenant_id=job.tenant_id,
                    user_id=job.user_id,
                    channel=ch,
                    external_msg_id=ext_ref,
                    external_thread_id=str(
                        payload.get("external_thread_id") or f"tr_thr:{ext_ref}"
                    ),
                    direction=EventDirection.INBOUND,
                    sender_handle=sender_h,
                    sender_display_name=str(payload.get("speaker_name") or sender_h),
                    to_handles=(),
                    cc_handles=(),
                    bcc_detected=False,
                    headers_map=hdr_map,
                    spf_dkim_status="CONSENT_VERIFIED",
                    subject=str(payload.get("subject") or f"{ch.value.title()} Recap"),
                    body_text=transcript_txt,
                    occurred_at_utc=occ_dt,
                )
            ]

        # GMAIL_DELTA history sync via MailProviderPort
        if job.job_kind == QueueJobKind.GMAIL_DELTA and self._mail_port is not None:
            start_hid = str(payload.get("start_history_id") or "").strip()
            if not start_hid:
                async with self._vault_pool.acquire_user_session(
                    job.tenant_id, job.user_id, write=False
                ) as handle:
                    keys: UnlockedVaultKeys = getattr(handle, "keys")
                    prof_repo = VaultProfileAndConsentRepo(
                        handle.session, self._cipher, keys, clock=self._clock
                    )
                    prof = prof_repo.get_user_profile(job.user_id)
                    if prof is not None and prof.last_history_id:
                        start_hid = prof.last_history_id
                    else:
                        start_hid = "0"

            fetched_envs, new_hid = await self._mail_port.fetch_history_delta(
                job.tenant_id, job.user_id, start_hid
            )
            if new_hid:
                async with self._vault_pool.acquire_user_session(
                    job.tenant_id, job.user_id, write=True
                ) as w_handle:
                    w_keys: UnlockedVaultKeys = getattr(w_handle, "keys")
                    w_prof_repo = VaultProfileAndConsentRepo(
                        w_handle.session, self._cipher, w_keys, clock=self._clock
                    )
                    existing_prof = w_prof_repo.get_user_profile(job.user_id)
                    if existing_prof is not None:
                        w_prof_repo.upsert_user_profile(
                            current_title=existing_prof.current_title,
                            self_aliases=existing_prof.self_aliases,
                            owned_domains=existing_prof.owned_domains,
                            cohort_style_priors=existing_prof.cohort_style_priors,
                            is_solo_operator=existing_prof.is_solo_operator,
                            last_history_id=new_hid,
                            user_id=job.user_id,
                        )
            return fetched_envs

        return []

    # ========================================================================
    # 3. `INTERNAL_EMAIL` & `WHATSAPP` `O1` Staff-Chase Reply Correlation
    # ========================================================================

    async def _try_correlate_staff_chase_reply(
        self,
        env: RawIngressEnvelope,
    ) -> dict[str, Any] | None:
        """Delegate `O1` staff-chase reply correlation & barrier fan-in to `StaffChaseReplyCorrelator`."""
        return await self._staff_chase_correlator.try_correlate_reply(env)

    # ========================================================================
    # 4. Standard Omnichannel Pipeline (`PROC-N01..N06 -> C01..C07 -> D01..D09 -> U01`)
    # ========================================================================

    async def process_omnichannel_envelope(
        self,
        env: RawIngressEnvelope,
        *,
        subthread_bundle_id: str | None = None,
        allow_resynthesize_existing: bool = False,
        existing_event_id: str | None = None,
    ) -> dict[str, Any]:
        """Run the full omnichannel pipeline on a single `RawIngressEnvelope`."""
        clean_tid = env.tenant_id.strip()
        uid = env.user_id
        now_utc = self._clock.now_utc()

        # ── Step A: Check INTERNAL_EMAIL / WHATSAPP O1 Staff-Chase Reply Correlation ──
        chase_corr = await self._try_correlate_staff_chase_reply(env)
        if chase_corr is not None:
            return chase_corr

        # ── Step B: Load owner profile & deduplicate external_msg_id ──────────────
        self_aliases: frozenset[str] = frozenset()
        owned_domains: tuple[str, ...] = ()
        owner_title = "Account Owner"
        is_solo_operator = False
        already_exists = False

        async with self._vault_pool.acquire_user_session(
            clean_tid, uid, write=False
        ) as r_handle:
            r_keys: UnlockedVaultKeys = getattr(r_handle, "keys")
            prof_repo = VaultProfileAndConsentRepo(
                r_handle.session, self._cipher, r_keys, clock=self._clock
            )
            thr_repo = ThreadAndEventRepo(
                r_handle.session, self._cipher, r_keys, clock=self._clock
            )
            prof = prof_repo.get_user_profile(uid)
            if prof is not None:
                self_aliases = frozenset(prof.self_aliases)
                owned_domains = prof.owned_domains
                owner_title = prof.current_title or "Account Owner"
                is_solo_operator = prof.is_solo_operator
            already_exists = thr_repo.exists_event_by_external_id(env.external_msg_id)

        sender_canon = canonicalize_handle(env.sender_handle)
        is_owner_outbound = env.direction in {
            EventDirection.OUTBOUND,
            EventDirection.SMB_ECHO,
        } or bool(sender_canon and sender_canon in self_aliases)

        if already_exists and not allow_resynthesize_existing:
            ts_reconciled = False
            if is_owner_outbound:
                async with self._vault_pool.acquire_user_session(
                    clean_tid, uid, write=True
                ) as rec_handle:
                    rec_keys: UnlockedVaultKeys = getattr(rec_handle, "keys")
                    rec_thr_repo = ThreadAndEventRepo(
                        rec_handle.session, self._cipher, rec_keys, clock=self._clock
                    )
                    ts_reconciled = rec_thr_repo.reconcile_event_occurred_at_by_external_id(
                        env.external_msg_id,
                        env.occurred_at_utc,
                    )
            return {
                "external_msg_id": env.external_msg_id,
                "deduplicated": True,
                "timestamp_reconciled": ts_reconciled,
            }

        # ── Step C: Handle OUTBOUND / SMB_ECHO native owner messages ──────────────
        if is_owner_outbound:
            return await self._ingest_owner_outbound_envelope(
                env,
                self_aliases=self_aliases,
                owned_domains=owned_domains,
                now_utc=now_utc,
            )

        # ── Step C.1 (`PROC-C13`): Collapse DSN bounce onto existing human thread ──
        if (
            env.channel == ChannelKind.EMAIL
            and env.external_thread_id
            and is_delivery_bounce_notice(env.sender_handle, env.subject, env.body_text, env.headers_map)
        ):
            async with self._vault_pool.acquire_user_session(
                clean_tid, uid, write=True
            ) as dsn_handle:
                dsn_keys: UnlockedVaultKeys = getattr(dsn_handle, "keys")
                b_thr_repo = ThreadAndEventRepo(dsn_handle.session, self._cipher, dsn_keys, clock=self._clock)
                existing_b_thr = b_thr_repo.get_thread_by_external_id(env.external_thread_id)
                if existing_b_thr is not None:
                    ex_sh = str(existing_b_thr.overlay_meta.get("sender_handle") or "")
                    if not ex_sh or not is_delivery_bounce_notice(ex_sh, existing_b_thr.subject):
                        b_addrs = extract_bounced_recipient_handles(env.body_text, env.headers_map)
                        if not b_thr_repo.exists_event_by_external_id(env.external_msg_id):
                            b_thr_repo.append_event(
                                thread_id=existing_b_thr.thread_id,
                                external_msg_id=env.external_msg_id,
                                root_claim_hash=compute_root_claim_hash(env.body_text[:400], subject=env.subject),
                                direction=EventDirection.INBOUND,
                                channel=env.channel,
                                dek_scope=existing_b_thr.dek_scope,
                                occurred_at_utc=env.occurred_at_utc,
                                raw_body=env.body_text,
                                normalized_text=env.body_text[:1200],
                                project_id=existing_b_thr.project_id,
                                situation_id=existing_b_thr.situation_id,
                                spf_dkim_status=env.spf_dkim_status,
                            )
                        prev_b = [str(x) for x in (existing_b_thr.overlay_meta.get("bounced_recipients") or ())]
                        merged_b = list(dict.fromkeys([*prev_b, *b_addrs]))
                        prev_cc = [str(x) for x in (existing_b_thr.overlay_meta.get("cc_handles") or ())]
                        pruned_cc = [x for x in prev_cc if x.lower() not in set(merged_b)]
                        b_patch: dict[str, Any] = {"bounced_recipients": merged_b}
                        if prev_cc != pruned_cc:
                            b_patch["cc_handles"] = pruned_cc
                        b_thr_repo.update_thread_overlay_meta(
                            existing_b_thr.thread_id,
                            b_patch,
                            now_utc=now_utc,
                        )
                        dsn_handle.session.flush()
                        return {
                            "thread_id": existing_b_thr.thread_id,
                            "external_msg_id": env.external_msg_id,
                            "ui_zone": existing_b_thr.ui_zone.value,
                            "workflow_state": existing_b_thr.workflow_state.value,
                            "dsn_bounce_collapsed": True,
                            "bounced_recipients": merged_b,
                        }

        # ── Step D: Normalizers (`PROC-N01..N06`) ─────────────────────────────────
        quote_res = strip_quotes_and_boilerplate(
            env.body_text,
            subject=env.subject,
            is_first_seen_thread=True,
        )
        quote_segments = (
            quote_res.recovered_prior_segments
            if quote_res.recovered_prior_segments
            else segment_quote_chain(env.body_text)
        )
        authored_clean = (quote_res.authored_body_clean or env.body_text).strip()

        if env.channel in {ChannelKind.VOICE_CALL, ChannelKind.MEETING_AUDIO}:
            spoken_norm = normalize_spoken_transcript(
                [authored_clean],
                anchor_utc=env.occurred_at_utc,
                actor_tz="Asia/Kolkata",
            )
            authored_clean = (
                "\n".join(spoken_norm.retracted_clean_utterances).strip() or authored_clean
            )
            root_claim_hash = compute_root_claim_hash(authored_clean, subject=env.subject)
        elif quote_res.is_pure_forward:
            root_claim_hash = quote_res.root_claim_hash
        else:
            root_claim_hash = compute_root_claim_hash(authored_clean, subject=env.subject)
        sparse_tokens = extract_sparse_tokens(f"{env.subject} {authored_clean}")

        # OrgDirectory lookup & CRM hydration (`3.5s` circuit breaker non-blocking fallback)
        org_member: OrgMemberRecord | None = None
        if self._tenant_service is not None and sender_canon:
            org_member = await self._tenant_service.lookup_org_member(clean_tid, sender_canon)

        crm_strip: str | None = None
        vip_deal_boost = False
        if self._crm_port is not None and sender_canon and "@" in sender_canon:
            for crm_prv in _CRM_PROVIDERS:
                try:
                    snap = await self._crm_port.lookup_account_and_open_deals(
                        clean_tid, uid, crm_prv, sender_canon
                    )
                    if isinstance(snap, Mapping):
                        crm_strip = str(snap.get("crm_context_strip") or "") or None
                        vip_deal_boost = bool(snap.get("vip_deal_boost", False))
                        break
                except ConnectorCircuitOpenError:
                    continue
                except Exception:
                    continue

        # Attachment scanning (`DocumentScannerPort`)
        verified_attachments: list[AttachmentMetaDto] = list(env.attachments)
        _ = self._scanner_port

        # Contact identity resolution & RRF context fetch from vault
        contact_rec: ContactRecord | None = None
        has_homonym_hold = False
        rrf_hits = []
        existing_atoms: list[SemanticAtomDto] = []
        open_commitments: list[CommitmentDto] = []
        existing_thread_id: str | None = None
        existing_situation_id: str | None = None
        existing_project_id: str | None = None
        candidate_situations: list[tuple[str, str]] = []
        prior_wf_state = ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
        has_prior_outbound_on_same_thread = False
        has_active_staged_draft_in_aq = False
        prior_corrob_backfilled_utc: str | None = None
        is_domain_sweep = False
        sender_hmac = ""
        fwd_matched_situation_id: str | None = None

        async with self._vault_pool.acquire_user_session(
            clean_tid, uid, write=True
        ) as id_handle:
            id_sess: Session = id_handle.session
            id_keys: UnlockedVaultKeys = getattr(id_handle, "keys")
            sender_hmac = self._cipher.blind_hmac(sender_canon, id_keys.k_hmac)
            c_repo = ContactAndIdentityRepo(id_sess, self._cipher, id_keys, clock=self._clock)
            t_repo = ThreadAndEventRepo(id_sess, self._cipher, id_keys, clock=self._clock)
            a_repo = SemanticAtomAndFactRepo(id_sess, self._cipher, id_keys, clock=self._clock)
            cm_repo = CommitmentAndOccasionRepo(
                id_sess, self._cipher, id_keys, clock=self._clock
            )

            domain_swept = False
            if sender_canon and "@" in sender_canon:
                try:
                    domain_contacts = c_repo.find_by_domain(sender_canon)
                except VaultIntegrityOrTamperError:
                    domain_contacts = []
                domain_swept = any(dc.is_domain_sweep_rule for dc in domain_contacts)

            contact_rec = c_repo.get_by_handle(sender_canon)
            if (
                env.channel
                in {ChannelKind.VOICE_CALL, ChannelKind.MEETING_AUDIO, ChannelKind.WHATSAPP}
                and ("@" not in sender_canon or sender_canon.lower().startswith("actor:"))
            ):
                cand_names: list[str] = []
                if (
                    env.sender_display_name
                    and not env.sender_display_name.strip().lower().startswith(
                        ("+", "actor:", "recorded call")
                    )
                ):
                    cand_names.append(env.sender_display_name.strip())
                m_call_name = re.search(
                    r"(?:Call|Meeting|Discussion|Sync|Conversation)\s+with\s+([A-Z][A-Za-z]+(?:\s+[A-Z][A-Za-z]+){0,3})",
                    env.subject or "",
                )
                if m_call_name is not None:
                    extracted_nm = m_call_name.group(1).strip()
                    if extracted_nm and extracted_nm not in cand_names:
                        cand_names.append(extracted_nm)
                for cand_nm in cand_names:
                    name_cands = c_repo.find_homonym_candidates(
                        cand_nm, exclude_contact_id=None
                    )
                    email_cands = [
                        c
                        for c in name_cands
                        if "@" in c.primary_handle
                        and not c.primary_handle.lower().startswith("actor:")
                    ]
                    exact_email = [
                        c
                        for c in email_cands
                        if c.display_name.strip().lower() == cand_nm.lower()
                    ]
                    chosen_c = (
                        exact_email[0]
                        if len(exact_email) == 1
                        else (
                            email_cands[0]
                            if len(email_cands) == 1
                            else (
                                next(
                                    (
                                        c
                                        for c in name_cands
                                        if c.display_name.strip().lower() == cand_nm.lower()
                                    ),
                                    None,
                                )
                                if contact_rec is None and len(name_cands) == 1
                                else None
                            )
                        )
                    )
                    if chosen_c is not None:
                        contact_rec = chosen_c
                        sender_canon = chosen_c.primary_handle
                        sender_hmac = self._cipher.blind_hmac(sender_canon, id_keys.k_hmac)
                        break
            if contact_rec is None and sender_canon:
                inferred_tier = (
                    RelationshipTier.BULK_SWEEP
                    if domain_swept
                    else infer_bootstrap_relationship_tier(
                        sender_canon,
                        display_name=env.sender_display_name,
                        sample_text=f"{env.subject} {authored_clean}",
                        owned_domains=owned_domains,
                        org_member=org_member,
                    )
                )
                contact_rec = c_repo.upsert_contact(
                    handle=sender_canon,
                    display_name=(
                        org_member.full_name
                        if org_member is not None
                        else (env.sender_display_name or sender_canon)
                    ),
                    relationship_tier=inferred_tier,
                    role_title=org_member.role_title if org_member is not None else None,
                    crm_summary=crm_strip,
                    crm_cached_at_utc=now_utc if crm_strip else None,
                    is_domain_sweep_rule=domain_swept,
                    counterparty_tz=(
                        org_member.default_tz if org_member is not None else "Asia/Kolkata"
                    ),
                    now_utc=now_utc,
                )
                if contact_rec is not None and org_member is not None:
                    c_repo.upsert_team_overlay(
                        contact_id=contact_rec.contact_id,
                        relation_kind=TeamRelationKind.PEER,
                        owned_scopes=(org_member.department,),
                        authority_cap_inr=org_member.authority_cap_inr,
                    )

            sender_team: EffectiveTeamMemberRecord | None = None
            learned_nicknames: list[str] = [a for a in self_aliases if "@" not in a]
            subs_in_to: list[SubordinateProfile] = []
            sub_sla_hours: float = 24.0
            prior_mgr_mode = ManagerialMode.NONE

            if contact_rec is not None:
                is_domain_sweep = contact_rec.is_domain_sweep_rule or domain_swept
                sender_team = c_repo.get_effective_team_member(contact_rec.contact_id)
                learned_nicknames.extend(contact_rec.learned_nicknames_for_user)
                homonyms = c_repo.find_homonym_candidates(
                    env.sender_display_name or contact_rec.display_name,
                    exclude_contact_id=None,
                )
                if len(homonyms) >= 2:
                    h_inputs = [
                        HomonymCandidateInput(
                            contact_id=h.contact_id,
                            display_name=h.display_name,
                            is_thread_participant=(h.contact_id == contact_rec.contact_id),
                            interaction_count_30d=1,
                            handles=(h.primary_handle,) if h.primary_handle else (),
                        )
                        for h in homonyms
                    ]
                    h_gate = evaluate_homonym_ambiguity_gate(
                        env.sender_display_name or contact_rec.display_name,
                        h_inputs,
                    )
                    has_homonym_hold = h_gate.requires_disambiguation

            for raw_th in env.to_handles:
                th_canon = canonicalize_handle(raw_th)
                if not th_canon:
                    continue
                th_c = c_repo.get_by_handle(th_canon)
                if th_c is None:
                    continue
                learned_nicknames.extend(th_c.learned_nicknames_for_user)
                th_tm = c_repo.get_effective_team_member(th_c.contact_id)
                if th_tm is not None and th_tm.relation_kind == TeamRelationKind.SUBORDINATE:
                    th_org = (
                        await self._tenant_service.lookup_org_member(clean_tid, th_canon)
                        if self._tenant_service is not None
                        else None
                    )
                    b_handle: str | None = None
                    if th_tm.backup_contact_id:
                        bc = c_repo.get_by_id(th_tm.backup_contact_id)
                        if bc is not None and bc.primary_handle:
                            b_handle = bc.primary_handle
                    if b_handle is None and th_org is not None and th_org.backup_email:
                        b_handle = canonicalize_handle(th_org.backup_email)
                    lw_parts: list[str] = [json.dumps(th_tm.custom_leave)]
                    if th_org is not None and th_org.leave_windows_json:
                        lw_parts.append(th_org.leave_windows_json)
                    lw_utc = parse_leave_windows_utc(" ".join(lw_parts))
                    cap_val = (
                        float(th_tm.authority_cap_inr)
                        if th_tm.authority_cap_inr is not None
                        else (float(th_org.authority_cap_inr) if th_org is not None else 0.0)
                    )
                    can_sign = th_org.can_sign_external if th_org is not None else (cap_val > 0.0)
                    if th_tm.escalation_sla_hours is not None and th_tm.escalation_sla_hours > 0:
                        sub_sla_hours = min(sub_sla_hours, float(th_tm.escalation_sla_hours))
                    subs_in_to.append(
                        SubordinateProfile(
                            contact_id=th_c.contact_id,
                            handle=th_canon,
                            full_name=th_c.display_name,
                            authority_cap_inr=cap_val,
                            can_sign_external=can_sign,
                            backup_handle=b_handle,
                            is_currently_ooo=False,
                            leave_windows_utc=lw_utc,
                            past_disposition=th_c.past_disposition,
                        )
                    )

            persisted_dense_vec: tuple[float, ...] | None = (
                t_repo.get_persisted_embedding_by_external_id(env.external_msg_id)
            )
            ev_existing = None
            if existing_event_id is not None:
                from mail_organizer_v1.storage.vault_models import (
                    InteractionEventModel as _EvLookupModel,
                )

                ev_existing = id_sess.get(_EvLookupModel, existing_event_id)
                if (
                    ev_existing is not None
                    and persisted_dense_vec is None
                    and ev_existing.dense_embedding_enc is not None
                ):
                    persisted_dense_vec = t_repo._decode_event(ev_existing).dense_embedding

            existing_thr = t_repo.get_thread_by_external_id(env.external_thread_id)
            if existing_thr is None and ev_existing is not None:
                existing_thr = t_repo.get_thread_by_id(ev_existing.thread_id)

            if existing_thr is not None:
                existing_thread_id = existing_thr.thread_id
                existing_situation_id = existing_thr.situation_id
                existing_project_id = existing_thr.project_id
                prior_wf_state = existing_thr.workflow_state
                prior_mgr_mode = existing_thr.managerial_mode
                prior_evs_for_thr = t_repo.list_thread_events(existing_thr.thread_id)
                has_prior_outbound_on_same_thread = any(
                    e.direction in {EventDirection.OUTBOUND, EventDirection.SMB_ECHO}
                    and e.occurred_at_utc <= env.occurred_at_utc
                    for e in prior_evs_for_thr
                )
                raw_bf_marker = existing_thr.overlay_meta.get(
                    "internal_corrob_backfilled_upto_utc"
                )
                if isinstance(raw_bf_marker, str) and raw_bf_marker.strip():
                    prior_corrob_backfilled_utc = raw_bf_marker.strip()
                if ev_existing is not None:
                    if ev_existing.situation_id is not None:
                        existing_situation_id = ev_existing.situation_id
                    if ev_existing.project_id is not None and existing_project_id is None:
                        existing_project_id = ev_existing.project_id

                four_leg = assemble_four_leg_thread_evidence(
                    id_sess,
                    self._cipher,
                    id_keys,
                    thread_id=existing_thr.thread_id,
                    ram_index=getattr(id_handle, "ram_index", None),
                    query_embedding=persisted_dense_vec,
                    self_aliases=self_aliases,
                    use_pinned_overlay=False,
                    clock=self._clock,
                    now_utc=now_utc,
                )
                rrf_hits = list(four_leg.stratified_rrf_hits)
                if existing_thr.ui_zone == UiZone.ACTION_QUEUE:
                    from mail_organizer_v1.storage.vault_models import (
                        StagedDraftModel as _CheckStagedModel,
                    )

                    has_active_staged_draft_in_aq = (
                        id_sess.scalar(
                            select(_CheckStagedModel.draft_id)
                            .where(
                                _CheckStagedModel.thread_id == existing_thr.thread_id,
                                _CheckStagedModel.status == DraftStatus.STAGED.value,
                            )
                            .limit(1)
                        )
                        is not None
                    )
                non_bounce_turns = [
                    e
                    for e in prior_evs_for_thr
                    if not is_delivery_bounce_notice(
                        "", existing_thr.subject, e.raw_body or e.normalized_text
                    )
                ]
                if len(non_bounce_turns) >= 2:
                    selected_turns: list[Any] = [non_bounce_turns[-1]]
                    latest_out_t = next(
                        (
                            e
                            for e in reversed(non_bounce_turns[:-1])
                            if e.direction in {EventDirection.OUTBOUND, EventDirection.SMB_ECHO}
                        ),
                        None,
                    )
                    if latest_out_t is not None and latest_out_t.event_id not in {
                        x.event_id for x in selected_turns
                    }:
                        selected_turns.append(latest_out_t)
                    latest_inb_t = next(
                        (
                            e
                            for e in reversed(non_bounce_turns[:-1])
                            if e.direction == EventDirection.INBOUND
                        ),
                        None,
                    )
                    if latest_inb_t is not None and latest_inb_t.event_id not in {
                        x.event_id for x in selected_turns
                    }:
                        selected_turns.append(latest_inb_t)
                    opening_t = non_bounce_turns[0]
                    if opening_t.event_id not in {x.event_id for x in selected_turns}:
                        selected_turns.append(opening_t)
                    selected_turns.sort(key=lambda e: e.occurred_at_utc, reverse=True)
                    seen_hit_ids = {h.item_id for h in rrf_hits}
                    turn_hits: list[HybridSearchHit] = []
                    for ev_t in selected_turns[:4]:
                        if ev_t.event_id in seen_hit_ids:
                            continue
                        seen_hit_ids.add(ev_t.event_id)
                        role_lbl = (
                            "Owner"
                            if ev_t.direction in {EventDirection.OUTBOUND, EventDirection.SMB_ECHO}
                            else "Counterparty"
                        )
                        turn_hits.append(
                            HybridSearchHit(
                                item_id=ev_t.event_id,
                                item_kind="THREAD_TURN",
                                evidence_tier=EvidenceTier.G1_WRITTEN_THREAD,
                                situation_id=existing_situation_id,
                                rrf_score=1.0,
                                title_text=(
                                    f"ThreadTurn ({role_lbl} {ev_t.occurred_at_utc.strftime('%Y-%m-%d')})"
                                ),
                                snippet_text=(ev_t.normalized_text or ev_t.raw_body)[:260],
                                valid_from_utc=ev_t.occurred_at_utc,
                                is_stale_volatile=False,
                                is_stale_wiki=False,
                            )
                        )
                    rrf_hits = [*turn_hits, *rrf_hits]
                existing_atoms = (
                    list(four_leg.primary_atoms)
                    if four_leg.primary_atoms
                    else (
                        a_repo.list_situation_hot_atoms(existing_situation_id)
                        if existing_situation_id is not None
                        else []
                    )
                )
                open_commitments = cm_repo.list_commitments_by_filter(
                    thread_id=existing_thr.thread_id
                )
            elif quote_res.is_pure_forward:
                prior_fwd_evs = t_repo.find_by_root_claim_hash(root_claim_hash)
                for p_ev in prior_fwd_evs:
                    if p_ev.situation_id is not None:
                        fwd_matched_situation_id = p_ev.situation_id
                        existing_atoms = a_repo.list_situation_hot_atoms(p_ev.situation_id)
                        break

            # Discover open project Situations for dynamic JEV `q7_situation_match` & SYS2 candidate matching
            from mail_organizer_v1.storage.vault_models import (
                ProjectModel as _CandProjModel,
                SituationModel as _CandSitModel,
            )

            id_p_repo = ProjectAndSituationRepo(
                id_sess, self._cipher, id_keys, clock=self._clock
            )
            if existing_project_id is None and env.subject:
                subj_init_toks = frozenset(self._extract_initiative_tokens(env.subject))
                if len(subj_init_toks) >= 2:
                    for p_row_c in id_sess.scalars(select(_CandProjModel)).all():
                        if (
                            p_row_c.dek_scope == DekScope.PERSONAL.value
                            and id_keys.dek_personal is None
                        ):
                            continue
                        try:
                            p_dto_c = id_p_repo._decode_project(p_row_c)
                        except VaultIntegrityOrTamperError:
                            continue
                        p_toks = frozenset(self._extract_initiative_tokens(p_dto_c.project_name))
                        if len(subj_init_toks & p_toks) >= 2:
                            existing_project_id = p_dto_c.project_id
                            break
            if existing_project_id is not None:
                for cs_row in id_sess.scalars(
                    select(_CandSitModel)
                    .where(_CandSitModel.project_id == existing_project_id)
                    .order_by(_CandSitModel.last_activity_utc.desc())
                ).all():
                    try:
                        cs_rec = id_p_repo.get_situation(cs_row.situation_id)
                    except VaultIntegrityOrTamperError:
                        continue
                    if cs_rec is not None:
                        candidate_situations.append(
                            (cs_rec.situation_id, cs_rec.canonical_title)
                        )

        eff_tier = (
            contact_rec.relationship_tier
            if contact_rec is not None
            else RelationshipTier.UNSCREENED
        )

        # Dense neural embedding (`EmbeddingPort` once per unique non-swept message; reuse persisted vector)
        skip_embed = (
            is_domain_sweep
            or eff_tier == RelationshipTier.BULK_SWEEP
            or (
                eff_tier != RelationshipTier.VIP
                and is_automated_system_notice(env.subject, sender_canon, env.headers_map)
            )
        )
        if persisted_dense_vec is not None:
            dense_vec: tuple[float, ...] = persisted_dense_vec
        elif skip_embed:
            dense_vec = tuple(
                float(x)
                for x in deterministic_feature_hash_256d(f"{env.subject}\n{authored_clean}")
            )
        else:
            try:
                vecs = await self._embedding_port.embed_texts(
                    [f"{env.subject}\n{authored_clean}"[:800]]
                )
                dense_vec = (
                    tuple(float(v) for v in vecs[0])
                    if vecs and vecs[0]
                    else tuple(
                        float(x)
                        for x in deterministic_feature_hash_256d(
                            f"{env.subject}\n{authored_clean}"
                        )
                    )
                )
            except Exception:
                dense_vec = tuple(
                    float(x)
                    for x in deterministic_feature_hash_256d(f"{env.subject}\n{authored_clean}")
                )

        if existing_thread_id is None and not skip_embed:
            async with self._vault_pool.acquire_user_session(
                clean_tid, uid, write=False
            ) as sr_handle:
                sr_sess: Session = sr_handle.session
                sr_keys: UnlockedVaultKeys = getattr(sr_handle, "keys")
                sr_a_repo = SemanticAtomAndFactRepo(
                    sr_sess, self._cipher, sr_keys, clock=self._clock
                )
                sr_cm_repo = CommitmentAndOccasionRepo(
                    sr_sess, self._cipher, sr_keys, clock=self._clock
                )
                pooled_idx = getattr(sr_handle, "ram_index", None)
                ram_idx = (
                    pooled_idx
                    if pooled_idx is not None
                    else RamHybridSearchIndex(clock=self._clock)
                )
                try:
                    if pooled_idx is None:
                        ram_idx.rebuild_from_vault(
                            sr_sess, self._cipher, sr_keys, now_utc=now_utc
                        )
                    rrf_hits = ram_idx.search(
                        f"{env.subject} {authored_clean}"[:240],
                        query_embedding=dense_vec,
                        query_sparse_terms=sparse_tokens,
                        anchor_situation_id=existing_situation_id,
                        anchor_project_id=existing_project_id,
                        anchor_contact_ids=(
                            (contact_rec.contact_id,) if contact_rec is not None else ()
                        ),
                        keys=sr_keys,
                        top_k=6,
                        now_utc=now_utc,
                    )
                finally:
                    if pooled_idx is None:
                        ram_idx.clear_and_zero_ram()

                if existing_situation_id is None and rrf_hits:
                    for hit in rrf_hits:
                        if hit.situation_id is not None:
                            existing_atoms = sr_a_repo.list_situation_hot_atoms(
                                hit.situation_id
                            )
                            if not open_commitments:
                                open_commitments = sr_cm_repo.list_commitments_by_filter(
                                    situation_id=hit.situation_id
                                )
                            break

        # ── Step E: Tri-Engine Sandwich Cognition (`PROC-C01..C04`) ───────────────
        route_res: TriEngineRouteResult = await self._router.route_envelope(
            env,
            owner_title=owner_title,
            self_handles=self_aliases,
            owned_domains=owned_domains,
            contact_tier=eff_tier,
            vip_deal_boost=vip_deal_boost,
            is_domain_sweep_rule=is_domain_sweep,
            sender_hmac=sender_hmac,
            active_atoms=existing_atoms,
            open_commitments=open_commitments,
            rrf_hits=rrf_hits,
            candidate_situations=candidate_situations,
            existing_situation_corroborated=(
                existing_situation_id is not None
                and not allow_resynthesize_existing
                and len(existing_atoms) > 0
            ),
            now_utc=now_utc,
        )

        # ── Step F: Domain Graph, Stances, Commitments, Gaps & FSM (`PROC-D01..D09`) ──
        cloud_urls = extract_cloud_drive_urls(authored_clean)
        sender_ambig = classify_sender_ambiguity(
            authored_body_clean=authored_clean,
            attachments=verified_attachments,
            has_cloud_links_in_body=len(cloud_urls) > 0,
        )
        raw_gap_asks = (
            tuple(q.strip() for q in route_res.sys2_gaps.sender_asks if q.strip())
            if route_res.sys2_gaps is not None and route_res.sys2_gaps.sender_asks
            else ()
        )
        sys2_suppresses_det_asks = bool(
            route_res.sys2_gaps is not None
            and not raw_gap_asks
            and (
                (
                    route_res.sys2_situation is not None
                    and route_res.sys2_situation.epistemic_mode
                    == EpistemicMode.MERE_INFORMATION
                )
                or is_automated_or_noreply_handle(sender_canon or env.sender_handle)
            )
        )
        det_asks = (
            ()
            if sys2_suppresses_det_asks
            else extract_decimal_safe_questions(authored_clean, max_questions=5)
        )
        sender_asks = tuple(
            dict.fromkeys(raw_gap_asks if raw_gap_asks else det_asks)
        )[:5]

        # Build redacted O1 staff asks if SYS2 identified staff tasks
        staged_staff_asks: list[RedactedStaffAskSpec] = list(route_res.redacted_staff_asks)
        if not staged_staff_asks and route_res.sys2_gaps is not None:
            barrier_gid = (
                f"bg_{uuid.uuid4().hex[:10]}"
                if len(route_res.sys2_gaps.staff_asks) >= 2
                else None
            )
            for idx_st, st_spec in enumerate(route_res.sys2_gaps.staff_asks, start=1):
                built_spec, _ = build_redacted_staff_ask_spec(
                    chase_id=f"chase_{uuid.uuid4().hex[:10]}_{idx_st}",
                    delegate_contact_id=st_spec.delegate_contact_id,
                    delivery_channel=st_spec.delivery_channel,
                    raw_question=st_spec.raw_question_1line,
                    forbidden_terms=st_spec.forbidden_terms,
                    now_utc=now_utc,
                    barrier_group_id=barrier_gid,
                    parent_subject=env.subject,
                )
                staged_staff_asks.append(built_spec)

        # Solo-operator O1 reallocation (`JRN-04`: 0 mo2_staff_chases when is_solo_operator=True)
        if is_solo_operator and staged_staff_asks:
            sender_asks = tuple(
                dict.fromkeys(
                    [
                        *sender_asks,
                        *(s.redacted_question_1line for s in staged_staff_asks),
                    ]
                )
            )[:5]
            staged_staff_asks.clear()

        # Complexity evaluation (`PROC-U01`)
        comp_eval = evaluate_complexity_circuit_breaker(
            attachments=verified_attachments,
            contradiction_count=0,
            has_amount_mismatch_hold=(sender_ambig is not None and len(verified_attachments) > 0),
        )

        mut_type = (
            route_res.sys2_situation.mutation_type
            if route_res.sys2_situation is not None
            else (
                SituationMutationType.FORWARDED_COPY
                if (quote_res.is_pure_forward and fwd_matched_situation_id is not None)
                else SituationMutationType.NEW_SITUATION
            )
        )
        if quote_res.is_pure_forward and fwd_matched_situation_id is not None:
            mut_type = SituationMutationType.FORWARDED_COPY

        is_unverified_third_party_revoke = (
            mut_type == SituationMutationType.REVOKES_TERMINATES
            and (
                env.spf_dkim_status.upper() == "UNVERIFIED_THIRD_PARTY"
                or env.headers_map.get("X-Sponsor-Verified", "").strip().lower() == "false"
            )
        )

        if is_unverified_third_party_revoke:
            derived_sit_status = SituationStatus.UNVERIFIED_THIRD_PARTY_REVOCATION
        elif mut_type == SituationMutationType.AMBIGUOUS_DUPLICATE_OR_NEW:
            derived_sit_status = SituationStatus.AMBIGUOUS_DUPLICATE_OR_NEW
        elif mut_type == SituationMutationType.REVOKES_TERMINATES:
            derived_sit_status = SituationStatus.PENDING_REVOCATION_CONFIRM
        else:
            derived_sit_status = SituationStatus.ACTIVE

        matched_sit_candidate = (
            route_res.verified_matched_situation_id
            or (route_res.sys2_situation.matched_situation_id if route_res.sys2_situation else None)
            or (
                None
                if (route_res.verified_subtopic_label and existing_project_id)
                else existing_situation_id
            )
            or fwd_matched_situation_id
        )

        # Load cross-thread / vault-wide active slot atoms for W2/W4/M5 evaluation
        # and build pure causal sibling snapshots for `matched_sit_candidate`
        vault_slot_atoms: list[SemanticAtomDto] = list(existing_atoms)
        matched_sit_sibling_snapshots: tuple[SiblingEmailCoverageSnapshot, ...] = ()
        if matched_sit_candidate is not None or (
            route_res.sys2_situation is not None and route_res.sys2_situation.extracted_facts
        ):
            async with self._vault_pool.acquire_user_session(
                clean_tid, uid, write=False
            ) as st_r_handle:
                st_r_sess: Session = st_r_handle.session
                st_r_keys: UnlockedVaultKeys = getattr(st_r_handle, "keys")
                st_a_repo = SemanticAtomAndFactRepo(
                    st_r_sess, self._cipher, st_r_keys, clock=self._clock
                )
                seen_atom_ids = {a.atom_id for a in vault_slot_atoms}
                if matched_sit_candidate is not None:
                    st_t_repo = ThreadAndEventRepo(
                        st_r_sess, self._cipher, st_r_keys, clock=self._clock
                    )
                    st_c_repo = ContactAndIdentityRepo(
                        st_r_sess, self._cipher, st_r_keys, clock=self._clock
                    )
                    if matched_sit_candidate != existing_situation_id:
                        try:
                            hot_matched = st_a_repo.list_situation_hot_atoms(
                                matched_sit_candidate
                            )
                        except VaultIntegrityOrTamperError:
                            hot_matched = []
                        for ma in hot_matched:
                            if ma.atom_id not in seen_atom_ids:
                                vault_slot_atoms.append(ma)
                                seen_atom_ids.add(ma.atom_id)
                    try:
                        matched_sit_sibling_snapshots = build_situation_sibling_snapshots(
                            st_r_sess,
                            st_t_repo,
                            st_c_repo,
                            situation_id=matched_sit_candidate,
                            self_aliases=self_aliases,
                            owned_domains=owned_domains,
                        )
                    except VaultIntegrityOrTamperError:
                        matched_sit_sibling_snapshots = ()
                if route_res.sys2_situation is not None:
                    for f_item in route_res.sys2_situation.extracted_facts:
                        try:
                            slot_cands = st_a_repo.get_active_atoms_for_slot(
                                f_item.entity_slot_key
                            )
                        except VaultIntegrityOrTamperError:
                            slot_cands = []
                        for sa in slot_cands:
                            if sa.atom_id not in seen_atom_ids:
                                vault_slot_atoms.append(sa)
                                seen_atom_ids.add(sa.atom_id)

        # ── Evaluate PROC-D03 Multi-Actor Stances & PROC-D04 Managerial Oversight ──
        owner_email_handles = tuple(
            canonicalize_handle(a) for a in self_aliases if "@" in a and a.strip()
        )
        owner_email_set = set(owner_email_handles)
        norm_to_handles = tuple(
            canonicalize_handle(h) for h in env.to_handles if h.strip()
        )
        norm_cc_handles = tuple(
            canonicalize_handle(h) for h in env.cc_handles if h.strip()
        )
        owner_in_to = bool(owner_email_set & set(norm_to_handles))
        owner_in_cc = (
            env.channel == ChannelKind.EMAIL
            and bool(norm_to_handles)
            and not owner_in_to
            and bool(owner_email_set & set(norm_cc_handles))
        )
        initial_role = (
            (RecipientRole.SUBORDINATE_OWNED if subs_in_to else RecipientRole.OBSERVER_CC)
            if owner_in_cc
            else RecipientRole.PRIMARY
        )

        corp_doms = {
            d.strip().lower()
            for d in owned_domains
            if "." in d and " " not in d.strip()
        }
        owned_scope_phrases = tuple(
            d.strip() for d in owned_domains if d.strip() and ("." not in d or " " in d.strip())
        )
        sender_dom = sender_canon.rsplit("@", 1)[1] if "@" in sender_canon else ""
        sender_is_internal = bool(
            org_member is not None
            or sender_team is not None
            or (sender_dom and sender_dom in corp_doms)
        )
        sender_cap_val: float | None = (
            float(sender_team.authority_cap_inr)
            if (sender_team is not None and sender_team.authority_cap_inr is not None)
            else (float(org_member.authority_cap_inr) if org_member is not None else None)
        )
        sender_can_sign = (
            org_member.can_sign_external
            if org_member is not None
            else (sender_cap_val is None or sender_cap_val > 0.0)
        )
        has_external_rcpt = any(
            ("@" in h and h.rsplit("@", 1)[1] not in corp_doms)
            for h in (*norm_to_handles, *norm_cc_handles)
        ) or (not sender_is_internal)
        sender_role_title = (
            (contact_rec.role_title if contact_rec is not None else None)
            or (org_member.role_title if org_member is not None else None)
            or ""
        )
        sender_ext_role = (
            "TECHNICAL_ONLY"
            if (
                not sender_is_internal
                and _TECHNICAL_ROLE_RE.search(sender_role_title) is not None
                and _COMMERCIAL_ROLE_RE.search(sender_role_title) is None
            )
            else "COMMERCIAL_AUTHORIZED"
        )
        cur_epistemic_mode = (
            route_res.sys2_situation.epistemic_mode
            if route_res.sys2_situation is not None
            else (EpistemicMode.QUESTION if sender_asks else EpistemicMode.OPINION_PROPOSAL)
        )
        exposure_inr = _extract_first_amount(f"{env.subject} {authored_clean}")
        combined_scope_txt = f"{env.subject} {authored_clean}".lower()
        touches_scope = bool(
            cur_epistemic_mode in {EpistemicMode.TENTATIVE_CONSENSUS, EpistemicMode.BINDING_DECISION}
            and (
                _LOCK_IN_SCOPE_RE.search(authored_clean) is not None
                or any(sp.lower() in combined_scope_txt for sp in owned_scope_phrases)
            )
        )

        stance_inputs: list[ActorStanceInput] = []
        for pa in vault_slot_atoms:
            if pa.epistemic_status in {EpistemicStatus.PROPOSED, EpistemicStatus.DISPUTED}:
                stance_inputs.append(
                    ActorStanceInput(
                        actor_contact_id=pa.speaker_contact_id or "prior_actor",
                        actor_display_name="Prior Participant",
                        epistemic_mode=(
                            EpistemicMode.OBJECTION
                            if pa.epistemic_status == EpistemicStatus.DISPUTED
                            else EpistemicMode.OPINION_PROPOSAL
                        ),
                        provenance=StanceProvenance.DIRECT,
                        slot_key=pa.entity_slot_key,
                        proposed_value=pa.rev_current_value,
                    )
                )

        raw_sys2_facts = (
            route_res.sys2_situation.extracted_facts
            if route_res.sys2_situation is not None
            else ()
        )
        sys2_facts = tuple(
            f_cand
            for f_cand in raw_sys2_facts
            if not _is_interrogative_question_not_fact(
                evidence_quote=f_cand.evidence_quote_span,
                rev_value=f_cand.rev_current_value,
                authored_text=authored_clean,
                sender_asks=sender_asks,
                epistemic_mode=cur_epistemic_mode,
            )
        )
        current_fact_eval_indices: list[int] = []
        if sys2_facts:
            for f_spec in sys2_facts:
                current_fact_eval_indices.append(len(stance_inputs))
                is_comm = (
                    _COMMERCIAL_TERM_RE.search(
                        f"{f_spec.entity_slot_key} {f_spec.rev_current_value}"
                    )
                    is not None
                )
                stance_inputs.append(
                    ActorStanceInput(
                        actor_contact_id=(
                            contact_rec.contact_id if contact_rec else (sender_canon or "sender")
                        ),
                        actor_display_name=env.sender_display_name or sender_canon or "Sender",
                        epistemic_mode=cur_epistemic_mode,
                        provenance=StanceProvenance.DIRECT,
                        slot_key=f_spec.entity_slot_key,
                        proposed_value=f_spec.rev_current_value,
                        exposure_amount=exposure_inr,
                        authority_cap=sender_cap_val,
                        is_internal_actor=sender_is_internal,
                        can_sign_external=sender_can_sign,
                        is_external_commitment=has_external_rcpt,
                        is_commercial_term=is_comm,
                        external_role=sender_ext_role,
                        team_relation=sender_team.relation_kind if sender_team else None,
                        relationship_tier=eff_tier,
                        is_revocation_claim=(mut_type == SituationMutationType.REVOKES_TERMINATES),
                        is_authorized_revoker=(not is_unverified_third_party_revoke),
                        is_hostile_or_exec_escalation=(
                            route_res.jev_triage is not None
                            and route_res.jev_triage.tone_flag == "HOSTILE"
                            and eff_tier in {RelationshipTier.VIP, RelationshipTier.OFFICIAL}
                        ),
                        touches_owner_owned_scope=touches_scope,
                        authored_text=authored_clean,
                    )
                )
        else:
            stance_inputs.append(
                ActorStanceInput(
                    actor_contact_id=(
                        contact_rec.contact_id if contact_rec else (sender_canon or "sender")
                    ),
                    actor_display_name=env.sender_display_name or sender_canon or "Sender",
                    epistemic_mode=cur_epistemic_mode,
                    provenance=StanceProvenance.DIRECT,
                    exposure_amount=exposure_inr,
                    authority_cap=sender_cap_val,
                    is_internal_actor=sender_is_internal,
                    can_sign_external=sender_can_sign,
                    is_external_commitment=has_external_rcpt,
                    is_commercial_term=_COMMERCIAL_TERM_RE.search(authored_clean) is not None,
                    external_role=sender_ext_role,
                    team_relation=sender_team.relation_kind if sender_team else None,
                    relationship_tier=eff_tier,
                    is_revocation_claim=(mut_type == SituationMutationType.REVOKES_TERMINATES),
                    is_authorized_revoker=(not is_unverified_third_party_revoke),
                    is_hostile_or_exec_escalation=(
                        route_res.jev_triage is not None
                        and route_res.jev_triage.tone_flag == "HOSTILE"
                        and eff_tier in {RelationshipTier.VIP, RelationshipTier.OFFICIAL}
                    ),
                    touches_owner_owned_scope=touches_scope,
                    authored_text=authored_clean,
                )
            )

        consensus_res = evaluate_multi_actor_stances(
            stance_inputs,
            initial_recipient_role=initial_role,
            owner_aliases=owner_email_handles,
            learned_nicknames=tuple(dict.fromkeys(learned_nicknames)),
            active_authoritative_atoms=vault_slot_atoms,
        )
        if consensus_res.hold_situation_status == SituationStatus.CONTESTED:
            derived_sit_status = SituationStatus.CONTESTED

        eff_mgr_mode = ManagerialMode.NONE
        eff_sla_due_utc: datetime | None = None
        eff_mgr_banner: str | None = None
        subordinate_clean_resolution = False
        sender_is_subordinate = (
            sender_team is not None
            and sender_team.relation_kind == TeamRelationKind.SUBORDINATE
        )
        tone_is_hostile = (
            (route_res.jev_triage is not None and route_res.jev_triage.tone_flag == "HOSTILE")
            or any(
                w in combined_scope_txt
                for w in ("unacceptable", "penalty clause", "escalat", "legal notice")
            )
        )
        is_skip_level = env.headers_map.get("X-Skip-Level", "").strip().lower() == "true"

        if (
            sender_is_subordinate
            and (
                prior_mgr_mode in {ManagerialMode.M1_QUIET_WATCH, ManagerialMode.M2_NO_REPLY_SLA}
                or owner_in_cc
            )
            and not subs_in_to
        ):
            if consensus_res.primary_weigh_in_trigger == WeighInTrigger.W4_FACT_CONTRADICTION:
                eff_mgr_mode = ManagerialMode.M5_FACT_RESCUE
                eff_mgr_banner = "Fact contradiction against authoritative baseline — rescue required"
            elif consensus_res.primary_weigh_in_trigger == WeighInTrigger.W3_AUTHORITY_BREACH:
                eff_mgr_mode = ManagerialMode.M4_CAP_EXCEEDED
                eff_mgr_banner = "Subordinate commitment exceeds authority cap — ratification required"
            elif prior_mgr_mode in {ManagerialMode.M1_QUIET_WATCH, ManagerialMode.M2_NO_REPLY_SLA}:
                subordinate_clean_resolution = True
                eff_mgr_mode = ManagerialMode.NONE
        elif env.channel == ChannelKind.EMAIL and not route_res.is_bcc_recipient and (
            owner_in_cc or bool(subs_in_to)
        ):
            mgr_dec = evaluate_managerial_oversight(
                ManagerialOversightInput(
                    thread_id=existing_thread_id or env.external_thread_id,
                    inbound_at_utc=env.occurred_at_utc,
                    now_utc=now_utc,
                    owner_handles=owner_email_handles,
                    to_handles=norm_to_handles,
                    cc_handles=norm_cc_handles,
                    subordinates=tuple(subs_in_to),
                    owner_aliases=owner_email_handles,
                    learned_nicknames=tuple(dict.fromkeys(learned_nicknames)),
                    authored_body_text=authored_clean,
                    counterparty_tier=eff_tier,
                    is_hostile_tone=tone_is_hostile,
                    is_skip_level_escalation=is_skip_level,
                    exposure_inr=exposure_inr,
                    requires_external_signature=(
                        _WAIVER_LEGAL_RE.search(authored_clean) is not None
                    ),
                    has_fact_contradiction=(
                        WeighInTrigger.W4_FACT_CONTRADICTION
                        in consensus_res.active_weigh_in_triggers
                    ),
                    escalation_sla_hours=sub_sla_hours,
                    weigh_in_trigger=consensus_res.primary_weigh_in_trigger,
                )
            )
            eff_mgr_mode = mgr_dec.managerial_mode
            eff_sla_due_utc = mgr_dec.sla_deadline_utc
            eff_mgr_banner = mgr_dec.status_banner

        eff_cold_subkind = (
            route_res.jev_triage.cold_subkind
            if route_res.jev_triage is not None
            else ColdSubkind.KNOWN
        )
        eff_sit_status = (
            SituationStatus.PENDING_REVOCATION_CONFIRM
            if mut_type == SituationMutationType.REVOKES_AND_SPAWNS_SUCCESSOR
            else derived_sit_status
        )
        eff_new_atoms_count = (
            len(route_res.sys2_situation.extracted_facts)
            if route_res.sys2_situation is not None
            else (1 if sender_asks else 0)
        )
        fsm_prior_state = prior_wf_state
        ack_storm_short_circuit: Any = None
        if route_res.sys2_executed and prior_wf_state in {
            ThreadWorkflowState.RESOLVED,
            ThreadWorkflowState.SENT_WAITING_THEM,
        }:
            if allow_resynthesize_existing and not has_prior_outbound_on_same_thread:
                fsm_prior_state = ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
            else:
                inb_step = advance_thread_workflow_state(
                    prior_wf_state,
                    ThreadFsmSignal(
                        trigger="INBOUND_MESSAGE",
                        channel=env.channel,
                        recipient_action=route_res.recipient_action,
                        cold_subkind=eff_cold_subkind,
                        managerial_mode=eff_mgr_mode,
                        situation_status=eff_sit_status,
                        complexity_mode=comp_eval.complexity_mode,
                        has_contact_disambiguation_hold=has_homonym_hold,
                        has_sender_ambiguity=(sender_ambig is not None),
                        is_bcc_recipient=route_res.is_bcc_recipient,
                        new_asks_count=len(sender_asks),
                        new_substantive_atoms_count=eff_new_atoms_count,
                    ),
                )
                if inb_step.ack_storm_suppressed or inb_step.next_state == ThreadWorkflowState.RESOLVED:
                    ack_storm_short_circuit = inb_step
                else:
                    fsm_prior_state = inb_step.next_state

        fsm_res = (
            ack_storm_short_circuit
            if ack_storm_short_circuit is not None
            else advance_thread_workflow_state(
                fsm_prior_state,
                ThreadFsmSignal(
                    trigger="SYS2_SYNTHESIZED" if route_res.sys2_executed else "INBOUND_MESSAGE",
                    channel=env.channel,
                    recipient_action=route_res.recipient_action,
                    cold_subkind=eff_cold_subkind,
                    managerial_mode=eff_mgr_mode,
                    situation_status=eff_sit_status,
                    complexity_mode=comp_eval.complexity_mode,
                    has_contact_disambiguation_hold=has_homonym_hold,
                    has_sender_ambiguity=(sender_ambig is not None),
                    is_bcc_recipient=route_res.is_bcc_recipient,
                    has_pending_staff_chase=len(staged_staff_asks) > 0,
                    staff_chase_status=(
                        StaffChaseStatus.STAGED_AWAITING_TAP if staged_staff_asks else None
                    ),
                    has_staged_draft=False,
                    new_asks_count=len(sender_asks),
                    new_substantive_atoms_count=eff_new_atoms_count,
                ),
            )
        )

        use_router_zone = (
            route_res.header_gate.bypass_llm
            or route_res.ui_zone in {UiZone.COLD_SCREENER, UiZone.AUTO_SWEPT}
            or (not route_res.sys2_executed and not has_homonym_hold)
        )
        eff_ui_zone = route_res.ui_zone if use_router_zone else fsm_res.ui_zone
        eff_wf_state = (
            route_res.workflow_state
            if (route_res.header_gate.bypass_llm or (not route_res.sys2_executed and not has_homonym_hold))
            else fsm_res.next_state
        )

        # Apply multi-actor Cc:/subordinate & reply-all storm overrides when not swept/screened
        if not route_res.header_gate.bypass_llm and eff_ui_zone not in {
            UiZone.COLD_SCREENER,
            UiZone.AUTO_SWEPT,
        }:
            if subordinate_clean_resolution:
                eff_ui_zone = UiZone.BRIEFING_WAITING
                eff_wf_state = ThreadWorkflowState.RESOLVED
            elif eff_mgr_mode == ManagerialMode.M1_QUIET_WATCH:
                eff_ui_zone = UiZone.BRIEFING_WAITING
                eff_wf_state = ThreadWorkflowState.SENT_WAITING_THEM
            elif eff_mgr_mode in {
                ManagerialMode.M3_OOO_INTERCEPT,
                ManagerialMode.M4_CAP_EXCEEDED,
                ManagerialMode.M5_FACT_RESCUE,
                ManagerialMode.M6_VIP_HOSTILE_HOLD,
                ManagerialMode.M7_MULTI_OWNER_ASSIGN,
            }:
                eff_ui_zone = UiZone.ACTION_QUEUE
                eff_wf_state = ThreadWorkflowState.NEEDS_DECISION
            elif owner_in_cc:
                if (
                    consensus_res.owner_directly_tasked
                    or consensus_res.primary_weigh_in_trigger != WeighInTrigger.NONE
                    or (
                        route_res.sys2_gaps is not None
                        and len(route_res.sys2_gaps.owner_decision_options) > 0
                    )
                ):
                    eff_ui_zone = UiZone.ACTION_QUEUE
                    eff_wf_state = ThreadWorkflowState.NEEDS_DECISION
                else:
                    eff_ui_zone = UiZone.BRIEFING_WAITING
                    eff_wf_state = ThreadWorkflowState.RESOLVED
            elif consensus_res.primary_weigh_in_trigger in {
                WeighInTrigger.W2_PEER_DEADLOCK,
                WeighInTrigger.W3_AUTHORITY_BREACH,
                WeighInTrigger.W4_FACT_CONTRADICTION,
                WeighInTrigger.W5_EXEC_ESCALATION,
            }:
                eff_ui_zone = UiZone.ACTION_QUEUE
                eff_wf_state = ThreadWorkflowState.NEEDS_DECISION
            elif (
                existing_thread_id is not None
                and prior_wf_state in {ThreadWorkflowState.RESOLVED, ThreadWorkflowState.SENT_WAITING_THEM}
                and not consensus_res.owner_directly_tasked
                and consensus_res.primary_weigh_in_trigger == WeighInTrigger.NONE
                and not sender_asks
                and _COURTESY_STORM_RE.match(authored_clean) is not None
            ):
                eff_ui_zone = UiZone.BRIEFING_WAITING
                eff_wf_state = prior_wf_state

        if matched_sit_candidate is not None and mut_type in {
            SituationMutationType.FORWARDED_COPY,
            SituationMutationType.CORROBORATES_EXISTING,
        }:
            env_corp_doms = resolve_owned_corporate_domains(self_aliases, owned_domains)
            current_cp_keys = extract_external_counterparty_keys_for_handles(
                (sender_canon, *norm_to_handles, *norm_cc_handles),
                self_aliases=self_aliases,
                corp_doms=env_corp_doms,
                contact_ids=(
                    (contact_rec.contact_id,)
                    if (contact_rec is not None and not sender_is_internal)
                    else ()
                ),
            )
            fold_decision = evaluate_situation_corroboration_fold(
                SituationCorroborationFoldInput(
                    current_thread_id=existing_thread_id,
                    channel=env.channel,
                    mutation_type=mut_type,
                    epistemic_mode=cur_epistemic_mode,
                    recipient_action=route_res.recipient_action,
                    managerial_mode=eff_mgr_mode,
                    current_inbound_utc=env.occurred_at_utc,
                    current_counterparty_keys=current_cp_keys,
                    sender_asks_count=len(sender_asks),
                    owner_decision_options_count=(
                        len(route_res.sys2_gaps.owner_decision_options)
                        if route_res.sys2_gaps is not None
                        else 0
                    ),
                    staff_asks_count=len(staged_staff_asks),
                    has_question_mark_in_body=("?" in authored_clean),
                    is_pure_forward=quote_res.is_pure_forward,
                    has_prior_outbound_on_same_thread=has_prior_outbound_on_same_thread,
                    has_pending_staff_chase=len(staged_staff_asks) > 0,
                    new_extracted_facts_count=len(sys2_facts),
                    sibling_emails=matched_sit_sibling_snapshots,
                )
            )
            if fold_decision.should_fold:
                fsm_fold_res = resolve_fsm_corroboration_fold_state(
                    eff_wf_state,
                    channel=env.channel,
                    managerial_mode=eff_mgr_mode,
                )
                eff_ui_zone = fsm_fold_res.ui_zone
                eff_wf_state = fsm_fold_res.next_state
        elif mut_type in {
            SituationMutationType.AMBIGUOUS_DUPLICATE_OR_NEW,
            SituationMutationType.REVOKES_TERMINATES,
            SituationMutationType.REVOKES_AND_SPAWNS_SUCCESSOR,
        }:
            eff_ui_zone = UiZone.ACTION_QUEUE
            eff_wf_state = ThreadWorkflowState.NEEDS_DECISION

        owner_decision_opts_cnt = (
            len(route_res.sys2_gaps.owner_decision_options)
            if route_res.sys2_gaps is not None
            else 0
        )
        owner_ask_detected = bool(
            not owner_in_cc
            and not subordinate_clean_resolution
            and (
                bool(sender_asks)
                or owner_decision_opts_cnt > 0
                or consensus_res.owner_directly_tasked
            )
        )
        pol_dec = evaluate_triage_policy(
            subject=env.subject or "",
            body_text=authored_clean,
            sender_handle=sender_canon or env.sender_handle,
            contact_tier=eff_tier,
            channel=env.channel,
            jev_action=route_res.recipient_action,
            jev_zone=eff_ui_zone,
            jev_confidence=(
                route_res.jev_triage.min_confidence
                if route_res.jev_triage is not None
                else 1.0
            ),
            jev_margin=(
                route_res.jev_triage.min_top2_margin
                if route_res.jev_triage is not None
                else 1.0
            ),
            jev_short_circuit=(
                route_res.jev_triage.short_circuit_sys2
                if route_res.jev_triage is not None
                else False
            ),
            cold_subkind=(
                route_res.jev_triage.cold_subkind
                if route_res.jev_triage is not None
                else ColdSubkind.KNOWN
            ),
            urgency_tier=route_res.urgency_tier,
            is_bulk_or_sweep=(
                route_res.header_gate.bypass_llm
                and route_res.header_gate.ui_zone == UiZone.AUTO_SWEPT
            ),
            is_rfc_auto_responder=(
                route_res.header_gate.gate_reason == "STAGE1_RFC_AUTO_RESPONDER"
            ),
            workflow_state_hint=eff_wf_state,
            to_handles=norm_to_handles,
            owner_ask_detected=owner_ask_detected,
        )
        has_special_mgr_override = (
            eff_mgr_mode
            in {
                ManagerialMode.M1_QUIET_WATCH,
                ManagerialMode.M3_OOO_INTERCEPT,
                ManagerialMode.M4_CAP_EXCEEDED,
                ManagerialMode.M5_FACT_RESCUE,
                ManagerialMode.M6_VIP_HOSTILE_HOLD,
                ManagerialMode.M7_MULTI_OWNER_ASSIGN,
            }
            or mut_type
            in {
                SituationMutationType.AMBIGUOUS_DUPLICATE_OR_NEW,
                SituationMutationType.REVOKES_TERMINATES,
                SituationMutationType.REVOKES_AND_SPAWNS_SUCCESSOR,
            }
            or subordinate_clean_resolution
            or has_homonym_hold
            or (
                matched_sit_candidate is not None
                and mut_type
                in {
                    SituationMutationType.FORWARDED_COPY,
                    SituationMutationType.CORROBORATES_EXISTING,
                }
                and eff_ui_zone == UiZone.BRIEFING_WAITING
            )
            or owner_in_cc
            or consensus_res.primary_weigh_in_trigger != WeighInTrigger.NONE
            or (
                existing_thread_id is not None
                and prior_wf_state in {ThreadWorkflowState.RESOLVED, ThreadWorkflowState.SENT_WAITING_THEM}
                and not consensus_res.owner_directly_tasked
                and not sender_asks
                and _COURTESY_STORM_RE.match(authored_clean) is not None
            )
        )
        eff_recipient_action = route_res.recipient_action
        if not has_special_mgr_override and env.channel == ChannelKind.EMAIL:
            eff_ui_zone = pol_dec.ui_zone
            eff_wf_state = pol_dec.workflow_state
            eff_recipient_action = pol_dec.recipient_action
        if (
            allow_resynthesize_existing
            and has_active_staged_draft_in_aq
            and existing_thr is not None
            and eff_ui_zone != UiZone.ACTION_QUEUE
        ):
            eff_ui_zone = UiZone.ACTION_QUEUE
            eff_wf_state = ThreadWorkflowState.NEEDS_DECISION
            eff_recipient_action = (
                existing_thr.recipient_action
                if existing_thr.recipient_action
                not in {
                    RecipientAction.READ_KEEP_REF,
                    RecipientAction.ARCHIVE_IGNORE,
                    RecipientAction.ACKNOWLEDGE_RECEIPT,
                }
                else RecipientAction.ANSWER_QUESTION
            )

        eff_ui_zone, eff_recipient_action, eff_wf_state, _ = enforce_zone_action_state_invariants(
            ui_zone=eff_ui_zone,
            recipient_action=eff_recipient_action,
            workflow_state=eff_wf_state,
            allow_needs_decision_review=has_special_mgr_override,
        )
        if pol_dec.sender_is_automated and not pol_dec.draft_eligible:
            allow_1tap = False

        eff_dek_scope = (
            existing_thr.dek_scope
            if (allow_resynthesize_existing and existing_thr is not None)
            else route_res.dek_scope
        )

        # `PROC-C14`: If `JEV-01` short-circuited Sys2 (e.g. `READ_KEEP_REF`), yet `PROC-C09` risk flags
        # (`account_access`, `money`, `deadline`, `legal`, `critical_state_change`) promoted this card into
        # `ACTION_QUEUE`, run 1 single `Sys2CombinedAnalysisSchema` call so `ACTION_QUEUE` NEVER lacks an AI summary!
        promoted_aq_exec_summary: str | None = None
        promoted_aq_milestones: tuple[str, ...] = ()
        promoted_aq_sys2_ran = False
        if (
            eff_ui_zone == UiZone.ACTION_QUEUE
            and not route_res.sys2_executed
            and not route_res.sys2_degraded
            and not (route_res.executive_summary and route_res.executive_summary.strip())
        ):
            packed_aq = pack_hierarchical_context(
                owner_title=owner_title,
                owned_domains=owned_domains,
                target_dek_scope=eff_dek_scope,
                allow_personal_scope=True,
                target_cohort=eff_tier,
                managerial_mode=eff_mgr_mode,
                is_bcc_recipient=route_res.is_bcc_recipient,
                bcc_handles=(),
                subject=env.subject,
                authored_body_clean=authored_clean,
                attachments=verified_attachments,
                active_atoms=existing_atoms,
                open_commitments=open_commitments,
                rrf_hits=rrf_hits,
                candidate_situations=candidate_situations,
                max_rrf_hits=max(6, min(10, len(rrf_hits))),
            )
            try:
                aq_combined = await self._inference_port.run_structured_sys2(
                    call_id=f"sys2_aq_promoted_{env.external_msg_id}",
                    schema_cls=Sys2CombinedAnalysisSchema,
                    temp=0.0,
                    max_in_tokens=5_500,
                    trusted_ctx=packed_aq.trusted_ctx_xml,
                    untrusted_data=packed_aq.untrusted_data_xml,
                )
                promoted_aq_sys2_ran = True
                if aq_combined.executive_summary and aq_combined.executive_summary.strip():
                    promoted_aq_exec_summary = " ".join(
                        aq_combined.executive_summary.split()
                    ).strip()
                if aq_combined.milestone_summaries:
                    promoted_aq_milestones = tuple(
                        " ".join(m.split()).strip()
                        for m in aq_combined.milestone_summaries
                        if m and m.strip()
                    )[:4]
                aq_asks = tuple(q.strip() for q in aq_combined.sender_asks if q.strip())[:5]
                if aq_asks:
                    sender_asks = aq_asks
                elif (
                    aq_combined.epistemic_mode == EpistemicMode.MERE_INFORMATION
                    or pol_dec.sender_is_automated
                ):
                    sender_asks = ()
            except PermissionError:
                raise
            except Exception:
                pass

        # ── Step G: Drafting & 7-Gate Safety Verifier (`PROC-C06..C07`) ───────────
        draft_to_persist: StagedDraftDto | None = None
        allow_1tap = (
            not (pol_dec.sender_is_automated and not pol_dec.draft_eligible)
            and not route_res.header_gate.spoof_warning
            and (
                route_res.jev_triage is None
                or route_res.jev_triage.tone_flag not in {"HOSTILE", "BEREAVEMENT"}
            )
            and comp_eval.allow_one_tap_approve
            and not route_res.is_bcc_recipient
            and not has_homonym_hold
            and sender_ambig is None
        )
        tone_flag = (
            route_res.jev_triage.tone_flag if route_res.jev_triage is not None else "NEUTRAL"
        )

        # Persist thread, event, situation, atoms, commitments, occasions & staged draft
        persisted_thread_id = ""
        persisted_draft_id: str | None = None
        cnt_rev_rows: tuple[CntRevDiffRow, ...] = ()
        revocation_items: tuple[RevocationChecklistItem, ...] = ()

        async with self._vault_pool.acquire_user_session(
            clean_tid, uid, write=True
        ) as w_handle:
            session: Session = w_handle.session
            keys: UnlockedVaultKeys = getattr(w_handle, "keys")
            proj_repo = ProjectAndSituationRepo(session, self._cipher, keys, clock=self._clock)
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            atom_repo = SemanticAtomAndFactRepo(session, self._cipher, keys, clock=self._clock)
            cmt_repo = CommitmentAndOccasionRepo(
                session, self._cipher, keys, clock=self._clock
            )
            att_repo = AttachmentAndExtLinkRepo(session, self._cipher, keys, clock=self._clock)
            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            contact_repo = ContactAndIdentityRepo(
                session, self._cipher, keys, clock=self._clock
            )

            # 1. Situation creation / cross-thread linking / lineage / corroboration
            sit_status = derived_sit_status
            target_sit = (
                proj_repo.get_situation(matched_sit_candidate)
                if matched_sit_candidate is not None
                else None
            )

            if target_sit is not None and mut_type == SituationMutationType.REVOKES_AND_SPAWNS_SUCCESSOR:
                proj_repo.create_or_update_situation(
                    canonical_title=target_sit.canonical_title,
                    dek_scope=target_sit.dek_scope,
                    status=SituationStatus.PENDING_REVOCATION_CONFIRM,
                    project_id=target_sit.project_id,
                    anchor_entities=target_sit.anchor_entities,
                    indep_corroboration_count=target_sit.indep_corroboration_count,
                    sources_badge=target_sit.sources_badge,
                    situation_id=target_sit.situation_id,
                    last_activity_utc=env.occurred_at_utc,
                )
                parent_cmts = cmt_repo.list_commitments_by_filter(
                    situation_id=target_sit.situation_id
                )
                paused_parent_cmts: list[CommitmentDto] = []
                for p_cmt in parent_cmts:
                    if p_cmt.status in {
                        CommitmentStatus.COMMITTED,
                        CommitmentStatus.REQUESTED,
                        CommitmentStatus.PARTIAL_OPEN,
                    }:
                        paused = p_cmt.model_copy(
                            update={"status": CommitmentStatus.PENDING_REVOCATION_CONFIRM}
                        )
                        cmt_repo.upsert_commitment(paused)
                        paused_parent_cmts.append(paused)
                    else:
                        paused_parent_cmts.append(p_cmt)
                revocation_items = build_revocation_checklist_items(paused_parent_cmts)

                sit_rec = proj_repo.create_or_update_situation(
                    canonical_title=env.subject or "Successor Situation",
                    dek_scope=eff_dek_scope,
                    status=SituationStatus.ACTIVE,
                    project_id=target_sit.project_id or existing_project_id,
                    anchor_entities=(sender_canon,) if sender_canon else (),
                    sources_badge=(env.channel.value,),
                    situation_id=None,
                    last_activity_utc=env.occurred_at_utc,
                )
                proj_repo.link_lineage_edge(
                    parent_situation_id=target_sit.situation_id,
                    child_situation_id=sit_rec.situation_id,
                    relation_type=LineageRelationType.REVOKES_AND_SUCCEEDS,
                    carryover_summary=authored_clean[:180] or env.subject,
                    now_utc=now_utc,
                )
            elif target_sit is not None and mut_type == SituationMutationType.SPLIT_FROM:
                sit_rec = proj_repo.create_or_update_situation(
                    canonical_title=env.subject or "Split Situation",
                    dek_scope=eff_dek_scope,
                    status=SituationStatus.ACTIVE,
                    project_id=target_sit.project_id or existing_project_id,
                    anchor_entities=(sender_canon,) if sender_canon else (),
                    sources_badge=(env.channel.value,),
                    situation_id=None,
                    last_activity_utc=env.occurred_at_utc,
                )
                proj_repo.link_lineage_edge(
                    parent_situation_id=target_sit.situation_id,
                    child_situation_id=sit_rec.situation_id,
                    relation_type=LineageRelationType.SPLIT_FROM,
                    carryover_summary=authored_clean[:180] or env.subject,
                    now_utc=now_utc,
                )
            elif target_sit is not None:
                merged_sources = tuple(
                    dict.fromkeys([*target_sit.sources_badge, env.channel.value])
                )
                merged_anchors = tuple(
                    dict.fromkeys(
                        [*target_sit.anchor_entities, *((sender_canon,) if sender_canon else ())]
                    )
                )
                new_corrob = (
                    target_sit.indep_corroboration_count + 1
                    if (
                        mut_type == SituationMutationType.CORROBORATES_EXISTING
                        and not quote_res.is_pure_forward
                    )
                    else target_sit.indep_corroboration_count
                )
                eff_target_status = (
                    sit_status
                    if (
                        mut_type
                        in {
                            SituationMutationType.AMBIGUOUS_DUPLICATE_OR_NEW,
                            SituationMutationType.REVOKES_TERMINATES,
                        }
                        or sit_status == SituationStatus.CONTESTED
                    )
                    else target_sit.status
                )
                sit_rec = proj_repo.create_or_update_situation(
                    canonical_title=target_sit.canonical_title,
                    dek_scope=target_sit.dek_scope,
                    status=eff_target_status,
                    project_id=target_sit.project_id or existing_project_id,
                    anchor_entities=merged_anchors,
                    indep_corroboration_count=new_corrob,
                    sources_badge=merged_sources,
                    situation_id=target_sit.situation_id,
                    last_activity_utc=env.occurred_at_utc,
                )
                if (
                    mut_type == SituationMutationType.REVOKES_TERMINATES
                    and not is_unverified_third_party_revoke
                ):
                    for s_cmt in cmt_repo.list_commitments_by_filter(
                        situation_id=sit_rec.situation_id
                    ):
                        if s_cmt.status in {
                            CommitmentStatus.COMMITTED,
                            CommitmentStatus.REQUESTED,
                            CommitmentStatus.PARTIAL_OPEN,
                        }:
                            cmt_repo.upsert_commitment(
                                s_cmt.model_copy(
                                    update={"status": CommitmentStatus.PENDING_REVOCATION_CONFIRM}
                                )
                            )
            else:
                new_sit_title = env.subject or "Omnichannel Thread"
                if existing_project_id and route_res.verified_subtopic_label:
                    parent_proj = proj_repo.get_project(existing_project_id)
                    if parent_proj is not None:
                        new_sit_title = (
                            f"{parent_proj.project_name} — {route_res.verified_subtopic_label}"
                        )
                sit_rec = proj_repo.create_or_update_situation(
                    canonical_title=new_sit_title,
                    dek_scope=eff_dek_scope,
                    status=sit_status,
                    project_id=existing_project_id,
                    anchor_entities=(
                        (route_res.verified_subtopic_label,)
                        if route_res.verified_subtopic_label
                        else ((sender_canon,) if sender_canon else ())
                    ),
                    sources_badge=(env.channel.value,),
                    situation_id=(
                        None
                        if (route_res.verified_subtopic_label and existing_project_id)
                        else existing_situation_id
                    ),
                    last_activity_utc=env.occurred_at_utc,
                )

            # 2. Initial thread upsert (for FK integrity on event & attachments)
            ai_exec_summary = (
                promoted_aq_exec_summary
                or (
                    route_res.executive_summary.strip()
                    if route_res.executive_summary and route_res.executive_summary.strip()
                    else (
                        route_res.sys2_situation.executive_summary.strip()
                        if route_res.sys2_situation is not None
                        and route_res.sys2_situation.executive_summary
                        and route_res.sys2_situation.executive_summary.strip()
                        else None
                    )
                )
            )
            prior_ai_card_summary = (
                existing_thr.card_summary.strip()
                if (
                    existing_thr is not None
                    and bool(existing_thr.overlay_meta.get("card_summary_is_ai"))
                    and existing_thr.card_summary
                    and existing_thr.card_summary.strip()
                )
                else None
            )
            resolved_card_summary = (
                ai_exec_summary or prior_ai_card_summary or authored_clean[:180]
            )
            card_summary_is_ai = bool(ai_exec_summary or prior_ai_card_summary)
            raw_ai_milestones = (
                promoted_aq_milestones
                or (
                    route_res.milestone_summaries
                    if route_res.milestone_summaries
                    else (
                        route_res.sys2_situation.milestone_summaries
                        if route_res.sys2_situation is not None
                        else ()
                    )
                )
            )
            prior_ai_milestones: tuple[str, ...] = (
                tuple(
                    str(m).strip()
                    for m in (existing_thr.overlay_meta.get("milestone_summaries") or ())
                    if str(m).strip()
                )
                if existing_thr is not None
                else ()
            )
            resolved_milestone_summaries = (
                tuple(m.strip() for m in raw_ai_milestones if m and m.strip())[:4]
                if raw_ai_milestones
                else prior_ai_milestones[:4]
            )

            thr_rec = thr_repo.upsert_thread(
                external_thread_id=env.external_thread_id,
                channel=env.channel,
                dek_scope=eff_dek_scope,
                ui_zone=eff_ui_zone,
                workflow_state=eff_wf_state,
                recipient_action=eff_recipient_action,
                urgency_tier=route_res.urgency_tier,
                subject=env.subject or "(no subject)",
                project_id=existing_project_id,
                situation_id=sit_rec.situation_id,
                managerial_mode=eff_mgr_mode,
                ball_in_court=fsm_res.ball_in_court,
                is_bcc_recipient=route_res.is_bcc_recipient,
                allow_one_tap_approve=allow_1tap,
                sla_due_utc=eff_sla_due_utc,
                loss_aversion_banner=eff_mgr_banner,
                card_summary=resolved_card_summary,
                thread_id=existing_thread_id,
                now_utc=now_utc,
            )
            persisted_thread_id = thr_rec.thread_id

            # 3. Append InteractionEvent (or reuse existing event on recovery synthesis) + quoted historical stance recovery
            if existing_event_id is not None:
                existing_ev_rows = [
                    e
                    for e in thr_repo.list_thread_events(thr_rec.thread_id)
                    if e.event_id == existing_event_id
                ]
            else:
                existing_ev_rows = (
                    thr_repo.list_thread_events(thr_rec.thread_id)
                    if allow_resynthesize_existing
                    else []
                )
            if existing_ev_rows:
                ev_rec = existing_ev_rows[-1]
                from mail_organizer_v1.storage.vault_models import InteractionEventModel

                ev_model = session.get(InteractionEventModel, ev_rec.event_id)
                if ev_model is not None:
                    ev_model.situation_id = sit_rec.situation_id
                    if existing_project_id is not None:
                        ev_model.project_id = existing_project_id
                    if ev_model.dense_embedding_enc is None and not skip_embed:
                        thr_repo.set_event_embedding(ev_rec.event_id, dense_vec)
            else:
                ev_rec = thr_repo.append_event(
                    thread_id=thr_rec.thread_id,
                    external_msg_id=env.external_msg_id,
                    root_claim_hash=root_claim_hash,
                    direction=env.direction,
                    channel=env.channel,
                    dek_scope=eff_dek_scope,
                    occurred_at_utc=env.occurred_at_utc,
                    raw_body=env.body_text,
                    normalized_text=authored_clean,
                    sparse_terms=sparse_tokens,
                    project_id=existing_project_id,
                    situation_id=sit_rec.situation_id,
                    subthread_bundle_id=subthread_bundle_id,
                    sender_contact_id=contact_rec.contact_id if contact_rec else None,
                    is_forwarded_copy=quote_res.is_pure_forward,
                    spf_dkim_status=env.spf_dkim_status,
                    recap_highlights=env.headers_map.get("X-Recap-Highlights-Json"),
                    recap_topic_minutes=env.headers_map.get("X-Recap-Topic-Minutes-Json"),
                    dense_embedding=dense_vec,
                )

            if existing_thread_id is None:
                for q_seg in quote_segments[:10]:
                    if q_seg.provenance == StanceProvenance.QUOTED_UNVERIFIED and q_seg.body_clean:
                        proj_repo.append_actor_stance(
                            situation_id=sit_rec.situation_id,
                            epistemic_mode=EpistemicMode.MERE_INFORMATION,
                            provenance=StanceProvenance.QUOTED_UNVERIFIED,
                            stance_summary=q_seg.body_clean[:200],
                            asserted_at_utc=env.occurred_at_utc
                            - timedelta(seconds=max(1, 11 - min(10, q_seg.turn_index))),
                        )

            proj_repo.append_actor_stance(
                situation_id=sit_rec.situation_id,
                epistemic_mode=cur_epistemic_mode,
                provenance=StanceProvenance.DIRECT,
                stance_summary=authored_clean[:240] or env.subject,
                actor_contact_id=contact_rec.contact_id if contact_rec else None,
                authority_verified=(
                    env.spf_dkim_status.upper() == "PASS"
                    and not any(ev.authority_breach for ev in consensus_res.per_actor_evaluations)
                ),
                asserted_at_utc=env.occurred_at_utc,
            )

            # 4. Persist verified attachments
            for att in verified_attachments:
                att_repo.upsert_attachment(
                    source_event_id=ev_rec.event_id,
                    meta=att,
                    dek_scope=eff_dek_scope,
                )

            # 5. Mutate SemanticAtom slots & Bi-Temporal Facts (PROC-D01 & PROC-D05)
            is_passive_mere_info = (
                route_res.sys2_situation is not None
                and route_res.sys2_situation.epistemic_mode == EpistemicMode.MERE_INFORMATION
                and route_res.recipient_action
                in {
                    RecipientAction.READ_KEEP_REF,
                    RecipientAction.ACKNOWLEDGE_RECEIPT,
                    RecipientAction.ARCHIVE_IGNORE,
                }
            )
            extracted_facts = (
                ()
                if is_passive_mere_info
                else sys2_facts
            )
            atoms_by_id_map: dict[str, SemanticAtomDto] = {
                a.atom_id: a for a in existing_atoms
            }
            for idx_f, fact_spec in enumerate(extracted_facts, start=1):
                eff_fact_status = fact_spec.epistemic_status
                if idx_f - 1 < len(current_fact_eval_indices):
                    ev_idx = current_fact_eval_indices[idx_f - 1]
                    st_ev = consensus_res.per_actor_evaluations[ev_idx]
                    if st_ev.authority_breach and st_ev.resulting_epistemic_status is not None:
                        eff_fact_status = st_ev.resulting_epistemic_status
                    elif (
                        st_ev.contradicts_authoritative_fact
                        and eff_mgr_mode == ManagerialMode.M5_FACT_RESCUE
                    ):
                        eff_fact_status = EpistemicStatus.DISPUTED
                    elif (
                        st_ev.contradicts_authoritative_fact
                        and owner_in_cc
                        and eff_fact_status == EpistemicStatus.AUTHORITATIVE
                    ):
                        eff_fact_status = EpistemicStatus.DISPUTED
                    elif (
                        fact_spec.entity_slot_key in consensus_res.contested_slot_keys
                        and eff_fact_status == EpistemicStatus.AUTHORITATIVE
                    ):
                        eff_fact_status = (
                            st_ev.resulting_epistemic_status or EpistemicStatus.DISPUTED
                        )
                slot_atoms = atom_repo.get_active_atoms_for_slot(
                    fact_spec.entity_slot_key,
                    situation_id=sit_rec.situation_id,
                )
                if not slot_atoms:
                    slot_atoms = atom_repo.get_active_atoms_for_slot(fact_spec.entity_slot_key)
                mut = mutate_slot_atoms(
                    slot_atoms,
                    CandidateAtomInput(
                        atom_id=f"atom_{ev_rec.event_id[:8]}_{idx_f}",
                        source_event_id=ev_rec.event_id,
                        entity_slot_key=fact_spec.entity_slot_key,
                        value=fact_spec.rev_current_value,
                        valid_from_utc=env.occurred_at_utc,
                        channel=env.channel,
                        speaker_contact_id=contact_rec.contact_id if contact_rec else None,
                        speaker_label=env.sender_display_name or sender_canon or "Sender",
                        project_id=existing_project_id,
                        situation_id=sit_rec.situation_id,
                        dek_scope=eff_dek_scope,
                        atom_kind=fact_spec.atom_kind,
                        polarity=fact_spec.polarity,
                        epistemic_status=eff_fact_status,
                        volatility_class=fact_spec.volatility_class,
                        evidence_quote_span=fact_spec.evidence_quote_span[:240],
                    ),
                )
                atom_repo.insert_atom(mut.inserted_atom, recorded_at_utc=now_utc)
                for edge in mut.emitted_edges:
                    atom_repo.link_atom_relation(
                        edge.source_atom_id,
                        edge.target_atom_id,
                        edge.relation_kind,
                        now_utc=now_utc,
                    )
                canon_fact_subj = (
                    strip_reply_forward_wrappers(env.subject or "") or env.subject or "thread"
                )
                atom_repo.upsert_temporal_fact(
                    source_event_id=ev_rec.event_id,
                    subject=canon_fact_subj,
                    predicate=fact_spec.entity_slot_key,
                    value=fact_spec.rev_current_value,
                    epistemic_status=eff_fact_status,
                    volatility_class=fact_spec.volatility_class,
                    dek_scope=eff_dek_scope,
                    situation_id=sit_rec.situation_id,
                    contact_id=contact_rec.contact_id if contact_rec else None,
                    valid_from_utc=env.occurred_at_utc,
                    recorded_at_utc=now_utc,
                )
                for u_atom in mut.updated_slot_atoms:
                    atoms_by_id_map[u_atom.atom_id] = u_atom

            all_sit_atoms: list[SemanticAtomDto] = list(atoms_by_id_map.values())

            cnt_rev_rows = extract_cnt_rev_diff_rows(
                SemanticAtomGraph.from_atoms(all_sit_atoms)
            )

            # 6. Persist Commitments (PROC-D06) & Revocation Checklist
            has_authority_breach = any(
                ev.authority_breach for ev in consensus_res.per_actor_evaluations
            )
            extracted_cmts = (
                ()
                if (is_passive_mere_info or has_authority_breach)
                else (
                    route_res.sys2_situation.extracted_commitments
                    if route_res.sys2_situation is not None
                    else ()
                )
            )
            for idx_c, c_spec in enumerate(extracted_cmts, start=1):
                c_atom_id = f"atom_cmt_{ev_rec.event_id[:8]}_{idx_c}"
                bounded_title = enforce_commitment_title_budget(
                    c_spec.title_short, strict=False
                )
                atom_repo.insert_atom(
                    SemanticAtomDto(
                        atom_id=c_atom_id,
                        project_id=existing_project_id,
                        situation_id=sit_rec.situation_id,
                        source_event_id=ev_rec.event_id,
                        speaker_contact_id=contact_rec.contact_id if contact_rec else None,
                        dek_scope=eff_dek_scope,
                        atom_kind=(
                            AtomKind.CONSTRAINT
                            if c_spec.polarity == Polarity.NEGATED
                            else AtomKind.COMMITMENT
                        ),
                        polarity=c_spec.polarity,
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        volatility_class=FactVolatility.DURABLE_CONTRACT,
                        memory_tier=MemoryTier.HOT_ACTIVE,
                        activation_score=1.0,
                        entity_slot_key=f"cmt_slot:{idx_c}",
                        cnt_baseline_value=None,
                        rev_current_value=bounded_title,
                        citation_prose_atom=bounded_title,
                        evidence_quote_span=c_spec.evidence_quote[:240],
                        valid_from_utc=env.occurred_at_utc,
                    ),
                    recorded_at_utc=now_utc,
                )
                c_tz = contact_rec.counterparty_tz if contact_rec else "Asia/Kolkata"
                due_utc = (
                    add_working_days_utc(
                        env.occurred_at_utc,
                        c_spec.due_offset_workdays or 2,
                        counterparty_tz=c_tz,
                    )
                    if (
                        c_spec.due_offset_workdays is not None
                        and c_spec.polarity == Polarity.AFFIRMED
                    )
                    else None
                )
                init_cmt_status = (
                    CommitmentStatus.PENDING_CONTACT_DISAMBIGUATION
                    if has_homonym_hold
                    else (
                        CommitmentStatus.TRIGGER_CONDITION_PENDING
                        if c_spec.polarity in {Polarity.CONDITIONAL, Polarity.NEGATED}
                        else CommitmentStatus.COMMITTED
                    )
                )
                cmt_repo.upsert_commitment(
                    CommitmentDto(
                        commitment_id=f"cmt_{ev_rec.event_id[:8]}_{idx_c}",
                        atom_id=c_atom_id,
                        situation_id=sit_rec.situation_id,
                        project_id=existing_project_id,
                        thread_id=thr_rec.thread_id,
                        dek_scope=eff_dek_scope,
                        direction=c_spec.direction,
                        counterparty_contact_id=(
                            contact_rec.contact_id if contact_rec else None
                        ),
                        status=init_cmt_status,
                        polarity=c_spec.polarity,
                        deadline_type=c_spec.deadline_type,
                        due_offset_workdays=c_spec.due_offset_workdays,
                        counterparty_tz=c_tz,
                        due_at_utc=due_utc,
                        title_short=bounded_title,
                        evidence_quote=c_spec.evidence_quote[:240] or bounded_title,
                    )
                )

            # M1_QUIET_WATCH subordinate delegation commitment creation & clean reply auto-closure
            if (
                eff_mgr_mode == ManagerialMode.M1_QUIET_WATCH
                and subs_in_to
                and not cmt_repo.list_commitments_by_filter(thread_id=thr_rec.thread_id)
            ):
                m1_sub = subs_in_to[0]
                m1_atom_id = f"atom_m1_{ev_rec.event_id[:8]}"
                m1_title = enforce_commitment_title_budget(
                    env.subject or authored_clean, strict=False
                )
                atom_repo.insert_atom(
                    SemanticAtomDto(
                        atom_id=m1_atom_id,
                        project_id=existing_project_id,
                        situation_id=sit_rec.situation_id,
                        source_event_id=ev_rec.event_id,
                        speaker_contact_id=contact_rec.contact_id if contact_rec else None,
                        dek_scope=eff_dek_scope,
                        atom_kind=AtomKind.COMMITMENT,
                        polarity=Polarity.AFFIRMED,
                        epistemic_status=EpistemicStatus.AUTHORITATIVE,
                        volatility_class=FactVolatility.DURABLE_CONTRACT,
                        memory_tier=MemoryTier.HOT_ACTIVE,
                        activation_score=1.0,
                        entity_slot_key="m1_watch:1",
                        cnt_baseline_value=None,
                        rev_current_value=m1_title,
                        citation_prose_atom=m1_title,
                        evidence_quote_span=(authored_clean[:240] or m1_title),
                        valid_from_utc=env.occurred_at_utc,
                    ),
                    recorded_at_utc=now_utc,
                )
                cmt_repo.upsert_commitment(
                    CommitmentDto(
                        commitment_id=f"cmt_m1_{ev_rec.event_id[:8]}",
                        atom_id=m1_atom_id,
                        situation_id=sit_rec.situation_id,
                        project_id=existing_project_id,
                        thread_id=thr_rec.thread_id,
                        dek_scope=eff_dek_scope,
                        direction=CommitmentDirection.DELEGATED_WATCHING,
                        counterparty_contact_id=(
                            contact_rec.contact_id if contact_rec else None
                        ),
                        delegate_contact_id=m1_sub.contact_id,
                        status=CommitmentStatus.COMMITTED,
                        polarity=Polarity.AFFIRMED,
                        deadline_type=DeadlineType.SOFT_ESTIMATE,
                        counterparty_tz=(
                            contact_rec.counterparty_tz if contact_rec else "Asia/Kolkata"
                        ),
                        due_at_utc=eff_sla_due_utc,
                        title_short=m1_title,
                        evidence_quote=(authored_clean[:240] or m1_title),
                    )
                )
            elif subordinate_clean_resolution:
                for w_cmt in cmt_repo.list_commitments_by_filter(thread_id=thr_rec.thread_id):
                    if w_cmt.direction == CommitmentDirection.DELEGATED_WATCHING and w_cmt.status not in {
                        CommitmentStatus.FULFILLED,
                        CommitmentStatus.CANCELLED,
                    }:
                        cmt_repo.upsert_commitment(
                            fulfill_commitment_cross_channel(
                                w_cmt,
                                channel=_channel_to_resolution_tag(env.channel),
                            )
                        )

            if sit_status == SituationStatus.PENDING_REVOCATION_CONFIRM and not revocation_items:
                revocation_items = build_revocation_checklist_items(
                    cmt_repo.list_commitments_by_filter(situation_id=sit_rec.situation_id)
                )

            # 7. Occasion detection & 30-day crisis suppression (PROC-D04)
            detected_occasions = detect_occasions_in_text(
                authored_clean, now_utc=now_utc
            )
            active_occasion_kind = detected_occasions[0] if detected_occasions else None
            has_crisis = (
                cmt_repo.has_recent_crisis_event(contact_rec.contact_id, now_utc)
                if contact_rec is not None
                else False
            )
            has_private_1to1_occasion = bool(
                contact_rec is not None
                and any(
                    o.private_1to1_only
                    for o in cmt_repo.list_occasion_events(contact_id=contact_rec.contact_id)
                )
            )
            if contact_rec is not None and active_occasion_kind is not None:
                occ_consent = (
                    env.headers_map.get("X-Occasion-Save-Consent", "").strip().upper()
                    == "CONFIRMED"
                )
                occ_pol = evaluate_occasion_policy(
                    OccasionCandidateInput(
                        contact_id=contact_rec.contact_id,
                        occasion_kind=active_occasion_kind,
                        relationship_tier=eff_tier,
                        now_utc=now_utc,
                        consent_confirmed=occ_consent,
                        has_active_crisis_or_dispute=has_crisis,
                    )
                )
                if occ_pol.persist_allowed:
                    if occ_pol.private_1to1_only:
                        has_private_1to1_occasion = True
                    cmt_repo.upsert_occasion_event(
                        contact_id=contact_rec.contact_id,
                        occasion_kind=active_occasion_kind,
                        occurred_at_utc=env.occurred_at_utc,
                        context_note=authored_clean[:180],
                        dek_scope=occ_pol.dek_scope,
                        private_1to1_only=occ_pol.private_1to1_only,
                    )

            # 8. Persist O1 Staff Chases if staged
            persisted_chases: list[RedactedStaffAskSpec] = []
            for s_ask in staged_staff_asks:
                del_contact = contact_repo.get_by_id(
                    s_ask.delegate_contact_id
                ) or contact_repo.get_by_handle(s_ask.delegate_contact_id)
                if del_contact is None:
                    del_contact = contact_repo.upsert_contact(
                        handle=s_ask.delegate_contact_id,
                        display_name=s_ask.delegate_contact_id,
                        relationship_tier=RelationshipTier.STAFF,
                        now_utc=now_utc,
                    )
                if del_contact is not None:
                    persisted_chases.append(
                        s_ask.model_copy(
                            update={"delegate_contact_id": del_contact.contact_id}
                        )
                    )
            if persisted_chases:
                draft_repo.create_staff_chases(
                    thr_rec.thread_id,
                    persisted_chases,
                    status=StaffChaseStatus.STAGED_AWAITING_TAP,
                    now_utc=now_utc,
                )

            persisted_sit_id = sit_rec.situation_id
            persisted_subj = thr_rec.subject
            persisted_card_summary = thr_rec.card_summary

            # Check for any active NEGATED hold constraint on this situation / vault slots
            active_neg_constraints: list[SemanticAtomDto] = [
                a
                for a in atom_repo.list_situation_hot_atoms(sit_rec.situation_id)
                if a.polarity == Polarity.NEGATED and a.valid_until_utc is None
            ]
            if not active_neg_constraints:
                for va in vault_slot_atoms:
                    if va.polarity == Polarity.NEGATED and va.valid_until_utc is None:
                        latest_slot = atom_repo.get_active_atoms_for_slot(va.entity_slot_key)
                        for ls in latest_slot:
                            if ls.polarity == Polarity.NEGATED and ls.valid_until_utc is None:
                                active_neg_constraints.append(ls)
            if active_neg_constraints:
                allow_1tap = False
                eff_wf_state = ThreadWorkflowState.NEEDS_DECISION
                eff_mgr_banner = (
                    eff_mgr_banner
                    or f"⛔ Active Hold Constraint: {active_neg_constraints[0].rev_current_value}"
                )

        # 9. Draft Synthesis (`PROC-C06`) + 7-Gate Safety Verifier (`PROC-C07`) OUTSIDE write_lock
        has_owner_decision_gap = bool(
            route_res.sys2_gaps is not None and len(route_res.sys2_gaps.owner_decision_options) > 0
        )
        gap_items_meta: list[dict[str, str]] = []
        if "whatsapp group" in authored_clean.lower() or "wa group" in authored_clean.lower():
            gap_items_meta.append(
                {
                    "gap_class": "O2_UNCAPTURABLE_EXTERNAL_REF",
                    "label": "References external unlinked WhatsApp group",
                }
            )
        if route_res.sys2_gaps is not None:
            for opt in route_res.sys2_gaps.owner_decision_options:
                gap_items_meta.append(
                    {
                        "gap_class": "O3_OWNER_DECISION_REQUIRED",
                        "option": opt,
                    }
                )
        if sender_ambig is not None:
            gap_items_meta.append(
                {
                    "gap_class": "SENDER_AMBIGUITY",
                    "reason": sender_ambig.value,
                }
            )

        verified_draft_dto: StagedDraftDto | None = None
        resolved_vault_answers: tuple[str, ...] = (
            route_res.sys2_gaps.resolved_answers
            if route_res.sys2_gaps is not None
            else ()
        )
        base_packed_ctx_xml = (
            route_res.packed_context.trusted_ctx_xml
            if route_res.packed_context is not None
            else ""
        )
        draft_grounding_atoms = tuple(
            a
            for a in all_sit_atoms
            if a.valid_until_utc is None
            and (
                not route_res.verified_atom_ids
                or a.atom_id in set(route_res.verified_atom_ids)
                or a.source_event_id == ev_rec.event_id
            )
        )
        if not draft_grounding_atoms:
            draft_grounding_atoms = tuple(
                a for a in all_sit_atoms if a.valid_until_utc is None
            )
        packed_ctx_xml = (
            format_trusted_atoms_xml(
                draft_grounding_atoms,
                external_recipient=eff_tier
                in {
                    RelationshipTier.CLIENT,
                    RelationshipTier.VIP,
                    RelationshipTier.VENDOR,
                    RelationshipTier.OFFICIAL,
                    RelationshipTier.UNSCREENED,
                },
            )
            if route_res.verified_atom_ids and draft_grounding_atoms
            else base_packed_ctx_xml
        )
        if (
            not route_res.header_gate.bypass_llm
            and eff_ui_zone == UiZone.ACTION_QUEUE
            and is_draft_eligible_for_thread(
                ui_zone=eff_ui_zone,
                recipient_action=eff_recipient_action,
                to_handles=(sender_canon,) if sender_canon else (),
                sender_handle=sender_canon or env.sender_handle,
                channel=env.channel,
                series_escalated_non_reply=(pol_dec.sender_is_automated and not pol_dec.draft_eligible),
            )
            and not persisted_chases
            and not has_owner_decision_gap
            and sender_canon
            and "@" in sender_canon
            and not sender_canon.lower().startswith("actor:")
        ):
            style_prof = (
                self._flywheel.get_style_profiler_for_user(clean_tid, uid)
                if self._flywheel is not None
                else BayesianCohortStyleProfiler()
            )
            owner_full_name = await self._resolve_owner_full_name(
                clean_tid, uid, self_aliases, current_title=owner_title
            )
            authoritative_resolutions = tuple(
                f.rev_current_value
                for f in extracted_facts
                if f.atom_kind == AtomKind.RESOLUTION
                and f.epistemic_status == EpistemicStatus.AUTHORITATIVE
                and f.rev_current_value.strip()
            )
            existing_overlay_meta: Mapping[str, Any] = (
                existing_thr.overlay_meta if existing_thr is not None else {}
            )
            stored_ov_to = tuple(
                canonicalize_handle(str(h))
                for h in (existing_overlay_meta.get("to_handles") or ())
                if str(h).strip()
            )
            stored_ov_cc = tuple(
                canonicalize_handle(str(h))
                for h in (existing_overlay_meta.get("cc_handles") or ())
                if str(h).strip()
            )
            eff_thread_to = tuple(
                dict.fromkeys(
                    h for h in (*env.to_handles, *norm_to_handles, *stored_ov_to) if h
                )
            )
            eff_thread_cc = tuple(
                dict.fromkeys(
                    h for h in (*env.cc_handles, *norm_cc_handles, *stored_ov_cc) if h
                )
            )
            cand_draft: StagedDraftDto | None = None
            covered_indices_out: tuple[int, ...] = ()
            if route_res.recipient_action == RecipientAction.CASCADE_TO_TEAM:
                team_target = (
                    f"team@{owned_domains[0]}"
                    if owned_domains
                    else "team@workspace.local"
                )
                casc_out = await compose_team_cascade_draft(
                    thread_id=persisted_thread_id,
                    parent_subject=persisted_subj,
                    raw_parent_or_owner_instructions=authored_clean,
                    team_to_handles=(team_target,),
                    subtasks=(
                        CascadeSubTaskSpec(
                            assignee_handle=team_target,
                            title_short=enforce_commitment_title_budget(
                                persisted_subj, strict=False
                            ),
                            instructions=authored_clean[:240] or persisted_subj,
                        ),
                    ),
                    owner_display_name=owner_full_name,
                    inference_port=self._inference_port,
                    trusted_context_xml=packed_ctx_xml,
                    now_utc=now_utc,
                )
                cand_draft = casc_out.staged_team_draft
            elif (
                active_occasion_kind is not None
                and not has_crisis
                and contact_rec is not None
            ):
                occ_out = compose_occasion_note(
                    thread_id=persisted_thread_id,
                    contact_id=contact_rec.contact_id,
                    primary_1to1_handle=sender_canon,
                    recipient_display_name=contact_rec.display_name,
                    occasion_kind=active_occasion_kind,
                    relationship_tier=eff_tier,
                    owner_display_name=owner_full_name,
                    has_active_crisis_or_dispute=has_crisis,
                    now_utc=now_utc,
                )
                cand_draft = occ_out.staged_draft
            elif (
                sender_ambig == SenderAmbiguityReason.MISSING_PROMISED_ATTACHMENT
                or bool(resolved_vault_answers)
                or bool(authoritative_resolutions)
            ):
                # Lazy Drafting Law: only stage automatically when missing attachment is unambiguous,
                # SYS2 already resolved verified answers from durable vault atoms, or an authoritative
                # resolution artifact cleared a hold constraint (0 ungrounded drafts).
                auto_gist = (
                    f"It looks like the attachment for {persisted_subj} did not come through — please share {persisted_subj} so we can review."
                    if sender_ambig == SenderAmbiguityReason.MISSING_PROMISED_ATTACHMENT
                    else (
                        "; ".join(resolved_vault_answers)
                        if resolved_vault_answers
                        else "; ".join(authoritative_resolutions)
                    )
                )
                bounced_addrs_for_draft = tuple(
                    str(b).strip()
                    for b in (existing_overlay_meta.get("bounced_recipients") or ())
                    if str(b).strip()
                )
                excluded_handles_for_draft = tuple(
                    str(x).strip()
                    for x in (existing_overlay_meta.get("excluded_reply_handles") or ())
                    if str(x).strip()
                )
                def_rcpts = compute_default_reply_all_recipients(
                    sender_handle=sender_canon,
                    thread_to_handles=norm_to_handles or stored_ov_to,
                    thread_cc_handles=(
                        norm_cc_handles
                        if (norm_to_handles or norm_cc_handles)
                        else stored_ov_cc
                    ),
                    self_aliases=tuple(self_aliases),
                    bounced_recipients=bounced_addrs_for_draft,
                    excluded_handles=excluded_handles_for_draft,
                    is_bcc_recipient=route_res.is_bcc_recipient,
                    is_private_1to1=has_private_1to1_occasion,
                    reply_all_requested=True,
                )
                vg_out = await compose_voice_gist_draft(
                    thread_id=persisted_thread_id,
                    parent_subject=persisted_subj,
                    to_handles=def_rcpts.to_handles or (sender_canon,),
                    cc_handles=def_rcpts.cc_handles,
                    recipient_tiers=(eff_tier,),
                    recipient_contact_id=(
                        contact_rec.contact_id if contact_rec else None
                    ),
                    recipient_display_name=(
                        contact_rec.display_name if contact_rec else sender_canon
                    ),
                    owner_display_name=owner_full_name,
                    raw_voice_gist=auto_gist,
                    sender_asks=sender_asks,
                    tone_flag=tone_flag,
                    occasion_kind=active_occasion_kind,
                    is_bcc_recipient=route_res.is_bcc_recipient,
                    reply_all_requested=def_rcpts.is_reply_all,
                    channel=env.channel,
                    inbound_reference_words=count_prose_words(authored_clean),
                    attached_vault_ids=tuple(
                        a.vault_file_id for a in verified_attachments
                    ),
                    style_profiler=style_prof,
                    inference_port=self._inference_port,
                    trusted_context_xml=packed_ctx_xml,
                    inbound_body_context=authored_clean,
                    require_sys2=True,
                    now_utc=now_utc,
                )
                cand_draft = vg_out.staged_draft
                covered_indices_out = vg_out.covered_ask_indices
                allow_1tap = allow_1tap and vg_out.allow_one_tap_approve

            if cand_draft is not None:
                safety_rep = await verify_outbound_draft_safety(
                    cand_draft,
                    tenant_id=clean_tid,
                    user_id=uid,
                    is_bcc_recipient=route_res.is_bcc_recipient,
                    allowed_bcc_reply_handle=sender_canon,
                    reply_all_requested=(len(cand_draft.to_handles) + len(cand_draft.cc_handles) > 1),
                    sender_asks=sender_asks,
                    explicit_covered_ask_indices=covered_indices_out or None,
                    recipient_tier=eff_tier,
                    target_dek_scope=eff_dek_scope,
                    active_atoms=draft_grounding_atoms,
                    source_grounding_texts=(authored_clean, env.subject, *resolved_vault_answers),
                    owned_domains=owned_domains,
                    cloud_drive_port=self._cloud_drive_port,
                    inference_port=self._inference_port,
                    trusted_context_xml=packed_ctx_xml,
                    preexisting_thread_handles=(
                        env.sender_handle,
                        *((sender_canon,) if sender_canon else ()),
                        *eff_thread_to,
                        *eff_thread_cc,
                    ),
                    now_utc=now_utc,
                )
                verified_draft_dto = safety_rep.verified_draft
                allow_1tap = allow_1tap and safety_rep.allow_one_tap_approve

        # Persist verified draft & finalize thread inside short write_lock
        async with self._vault_pool.acquire_user_session(
            clean_tid, uid, write=True
        ) as w_final_handle:
            f_sess: Session = w_final_handle.session
            f_keys: UnlockedVaultKeys = getattr(w_final_handle, "keys")
            f_draft_repo = DraftAndChaseRepo(
                f_sess, self._cipher, f_keys, clock=self._clock
            )
            f_thr_repo = ThreadAndEventRepo(
                f_sess, self._cipher, f_keys, clock=self._clock
            )
            if verified_draft_dto is not None:
                draft_to_persist = f_draft_repo.stage_or_bump_draft(
                    verified_draft_dto,
                    now_utc=now_utc,
                )
                persisted_draft_id = draft_to_persist.draft_id
                if self._undo_coordinator is not None:
                    self._undo_coordinator.record_initial_ai_body(
                        draft_to_persist.draft_id,
                        draft_to_persist.body_text,
                    )

            retained_staged_draft: StagedDraftDto | None = draft_to_persist
            if retained_staged_draft is None and allow_resynthesize_existing:
                from mail_organizer_v1.storage.vault_models import (
                    StagedDraftModel as _RetainedDraftModel,
                )

                existing_d_row = f_sess.scalar(
                    select(_RetainedDraftModel)
                    .where(
                        _RetainedDraftModel.thread_id == persisted_thread_id,
                        _RetainedDraftModel.status == DraftStatus.STAGED.value,
                    )
                    .order_by(_RetainedDraftModel.updated_at_utc.desc())
                    .limit(1)
                )
                if existing_d_row is not None:
                    retained_staged_draft = f_draft_repo.get_draft(existing_d_row.draft_id)

            final_wf = (
                ThreadWorkflowState.READY_TO_SEND
                if (
                    retained_staged_draft is not None
                    and eff_wf_state == ThreadWorkflowState.NEEDS_DECISION
                    and allow_1tap
                    and is_draft_eligible_for_thread(
                        ui_zone=eff_ui_zone,
                        recipient_action=eff_recipient_action,
                        to_handles=retained_staged_draft.to_handles,
                        sender_handle=sender_canon or env.sender_handle,
                        channel=env.channel,
                        series_escalated_non_reply=(pol_dec.sender_is_automated and not pol_dec.draft_eligible),
                    )
                )
                else eff_wf_state
            )
            eff_ui_zone, eff_recipient_action, final_wf, _ = enforce_zone_action_state_invariants(
                ui_zone=eff_ui_zone,
                recipient_action=eff_recipient_action,
                workflow_state=final_wf,
                allow_needs_decision_review=has_special_mgr_override,
            )
            prior_refs_raw = (
                existing_thr.overlay_meta.get("rfc_references_ids")
                if existing_thr is not None
                else None
            )
            prior_refs_seq = (
                [str(r) for r in prior_refs_raw if str(r).strip()]
                if isinstance(prior_refs_raw, list)
                else ()
            )
            inb_rfc_mid, merged_rfc_refs = (
                extract_rfc_reply_headers(
                    env.headers_map,
                    in_reply_to_msg_id=env.in_reply_to_msg_id,
                    prior_references=prior_refs_seq,
                )
                if env.channel == ChannelKind.EMAIL
                else (None, ())
            )
            durable_overlay_meta: dict[str, Any] = {
                "external_thread_id": env.external_thread_id,
                "sender_handle": sender_canon or env.sender_handle,
                "sender_display_name": env.sender_display_name or sender_canon,
                "to_handles": list(norm_to_handles),
                "cc_handles": list(norm_cc_handles),
                "recipient_tier": eff_tier.value,
                "contested_slot_keys": list(consensus_res.contested_slot_keys),
                "contradiction_count": len(consensus_res.contested_slot_keys),
                "gap_items": list(gap_items_meta),
                "revocation_checklist": [
                    r.model_dump(mode="json") for r in revocation_items
                ],
                "crm_context_strip": crm_strip,
                "attachment_vault_ids": [
                    a.vault_file_id for a in verified_attachments
                ],
                "sender_asks": list(sender_asks),
                "tone_flag": tone_flag,
                "event_occurred_at_utc": env.occurred_at_utc.isoformat(),
                **(
                    {"internal_corrob_backfilled_upto_utc": prior_corrob_backfilled_utc}
                    if prior_corrob_backfilled_utc
                    else {}
                ),
                **(
                    {"last_inbound_rfc_message_id": inb_rfc_mid}
                    if inb_rfc_mid
                    else {}
                ),
                **(
                    {"rfc_references_ids": list(merged_rfc_refs)}
                    if merged_rfc_refs
                    else {}
                ),
                **(
                    {
                        "sys2_synthesized_event_id": ev_rec.event_id,
                        "verified_pins_at_utc": now_utc.isoformat(),
                    }
                    if not route_res.sys2_degraded
                    else {}
                ),
                **(
                    {
                        "verified_corroborating_event_ids": list(route_res.verified_evidence_ids),
                        "verified_candidate_pool_eids": [h.item_id for h in rrf_hits],
                    }
                    if route_res.verified_evidence_ids
                    else {}
                ),
                **(
                    {"verified_primary_atom_ids": list(route_res.verified_atom_ids)}
                    if route_res.verified_atom_ids
                    else {}
                ),
                **(
                    {"card_summary_is_ai": True}
                    if card_summary_is_ai
                    else {}
                ),
                **(
                    {"sys2_asks_evaluated": True}
                    if (route_res.sys2_gaps is not None or promoted_aq_sys2_ran)
                    else {}
                ),
                **(
                    {"milestone_summaries": list(resolved_milestone_summaries)}
                    if resolved_milestone_summaries
                    else {}
                ),
                **build_triage_overlay_meta(pol_dec),
            }
            if existing_thr is not None and existing_thr.ui_zone != eff_ui_zone:
                reopened, reopen_why = evaluate_monotonic_reopen_promotion(
                    current_ui_zone=existing_thr.ui_zone,
                    new_inbound_reply=bool(
                        env.direction == EventDirection.INBOUND
                        and (sender_asks or "?" in authored_clean)
                    ),
                    tier_upgraded_to_active=bool(
                        eff_tier in {RelationshipTier.VIP, RelationshipTier.CLIENT}
                    ),
                )
                if reopened and eff_ui_zone == UiZone.ACTION_QUEUE and reopen_why:
                    durable_overlay_meta["reopened_from_zone"] = existing_thr.ui_zone.value
                    durable_overlay_meta["reopen_reason"] = reopen_why

            eff_ball_in_court = (
                BallInCourt.NONE
                if final_wf in {ThreadWorkflowState.RESOLVED, ThreadWorkflowState.SWEPT}
                else (
                    BallInCourt.COUNTERPARTY
                    if final_wf == ThreadWorkflowState.SENT_WAITING_THEM
                    else fsm_res.ball_in_court
                )
            )
            f_thr_repo.upsert_thread(
                external_thread_id=env.external_thread_id,
                channel=env.channel,
                dek_scope=eff_dek_scope,
                ui_zone=eff_ui_zone,
                workflow_state=final_wf,
                recipient_action=eff_recipient_action,
                urgency_tier=route_res.urgency_tier,
                subject=persisted_subj,
                project_id=existing_project_id,
                situation_id=persisted_sit_id,
                managerial_mode=eff_mgr_mode,
                ball_in_court=eff_ball_in_court,
                is_bcc_recipient=route_res.is_bcc_recipient,
                allow_one_tap_approve=allow_1tap,
                sla_due_utc=eff_sla_due_utc,
                loss_aversion_banner=eff_mgr_banner,
                cnt_rev_rows=cnt_rev_rows,
                card_summary=persisted_card_summary,
                overlay_meta=durable_overlay_meta,
                thread_id=persisted_thread_id,
                now_utc=now_utc,
            )
            if pol_dec.series_key and env.channel == ChannelKind.EMAIL:
                series_sibs = [
                    t
                    for t in self._list_threads_by_zone_resilient(
                        f_thr_repo, f_sess, f_keys, None
                    )
                    if t.overlay_meta.get("series_key") == pol_dec.series_key
                    and t.thread_id != persisted_thread_id
                ]
                if series_sibs:
                    cur_thr_obj = f_thr_repo.get_thread_by_id(persisted_thread_id) or thr_rec
                    dismissed_sevs = [
                        int(
                            s.overlay_meta.get("done_at_severity")
                            or s.overlay_meta.get("cleared_at_severity")
                            or s.overlay_meta.get("series_severity")
                            or 0
                        )
                        for s in series_sibs
                        if s.overlay_meta.get("manual_resolved") or s.overlay_meta.get("cleared_by_owner")
                    ]
                    max_dismissed_sev = max(dismissed_sevs, default=-1)
                    if max_dismissed_sev >= 0 and pol_dec.series_severity <= max_dismissed_sev:
                        anchor_sib = next(
                            (
                                s
                                for s in series_sibs
                                if s.overlay_meta.get("manual_resolved") or s.overlay_meta.get("cleared_by_owner")
                            ),
                            series_sibs[0],
                        )
                        fold_meta = {
                            **cur_thr_obj.overlay_meta,
                            "series_superseded_by": anchor_sib.thread_id,
                            "draft_eligible": False,
                            "needs_owner": "NO",
                            "triage_tier": "TIER_2_HANDLED_FOR_YOU",
                            "triage_reason": "SERIES_SUPERSEDED",
                        }
                        f_thr_repo.upsert_thread(
                            external_thread_id=cur_thr_obj.external_thread_id or f"ext:{cur_thr_obj.thread_id}",
                            channel=cur_thr_obj.channel,
                            dek_scope=cur_thr_obj.dek_scope,
                            ui_zone=UiZone.BRIEFING_WAITING,
                            workflow_state=ThreadWorkflowState.RESOLVED,
                            recipient_action=RecipientAction.READ_KEEP_REF,
                            urgency_tier=UrgencyTier.LOW,
                            subject=cur_thr_obj.subject,
                            project_id=cur_thr_obj.project_id,
                            situation_id=cur_thr_obj.situation_id,
                            managerial_mode=cur_thr_obj.managerial_mode,
                            ball_in_court=BallInCourt.NONE,
                            allow_one_tap_approve=False,
                            overlay_meta=fold_meta,
                            thread_id=cur_thr_obj.thread_id,
                            now_utc=now_utc,
                        )
                        all_series: list[tuple[int, datetime, Any, dict[str, Any]]] = []
                    else:
                        cur_meta_base = {
                            **cur_thr_obj.overlay_meta,
                            "series_event_utc": env.occurred_at_utc.isoformat(),
                            "series_terminal": is_series_terminal_notice(
                                str(getattr(env, "sender_handle", "") or ""), str(getattr(env, "subject", "") or "")
                            ),
                        }
                        all_series = []
                        for sib_thr in series_sibs:
                            sib_ts_raw = sib_thr.overlay_meta.get("series_event_utc")
                            try:
                                sib_ts = (
                                    datetime.fromisoformat(str(sib_ts_raw))
                                    if sib_ts_raw
                                    else sib_thr.updated_at_utc
                                )
                            except ValueError:
                                sib_ts = sib_thr.updated_at_utc
                            if sib_ts.tzinfo is None:
                                sib_ts = sib_ts.replace(tzinfo=timezone.utc)
                            if "series_terminal" in sib_thr.overlay_meta:
                                sib_term = bool(sib_thr.overlay_meta.get("series_terminal"))
                            else:
                                sib_term = is_series_terminal_notice(
                                    str(sib_thr.overlay_meta.get("sender_handle") or ""),
                                    sib_thr.subject or "",
                                )
                            all_series.append(
                                (
                                    int(sib_thr.overlay_meta.get("series_severity") or 0),
                                    sib_ts,
                                    sib_thr,
                                    {
                                        **sib_thr.overlay_meta,
                                        "series_event_utc": sib_ts.isoformat(),
                                        "series_terminal": sib_term,
                                    },
                                )
                            )
                        all_series.append((pol_dec.series_severity, env.occurred_at_utc, cur_thr_obj, cur_meta_base))
                    if all_series:
                        choice = choose_series_lead(
                            [(a[0], a[1], bool(a[3].get("series_terminal"))) for a in all_series]
                        )
                        lead_sev, _, lead_thr, lead_base_meta = all_series[choice.lead_index]
                        was_surfaced = any(
                            a[2].ui_zone == UiZone.ACTION_QUEUE or bool(a[2].overlay_meta.get("brief_pending"))
                            for a in all_series
                        )
                        for s_idx, (_, _, sub_thr, sub_base_meta) in enumerate(all_series):
                            if s_idx == choice.lead_index:
                                continue
                            sub_meta = {
                                **sub_base_meta,
                                "series_superseded_by": lead_thr.thread_id,
                                "draft_eligible": False,
                                "needs_owner": "NO",
                                "triage_tier": "TIER_2_HANDLED_FOR_YOU",
                                "triage_reason": "SERIES_SUPERSEDED",
                            }
                            f_thr_repo.upsert_thread(
                                external_thread_id=sub_thr.external_thread_id or f"ext:{sub_thr.thread_id}",
                                channel=sub_thr.channel,
                                dek_scope=sub_thr.dek_scope,
                                ui_zone=UiZone.BRIEFING_WAITING,
                                workflow_state=ThreadWorkflowState.RESOLVED,
                                recipient_action=RecipientAction.READ_KEEP_REF,
                                urgency_tier=UrgencyTier.LOW,
                                subject=sub_thr.subject,
                                project_id=sub_thr.project_id,
                                situation_id=sub_thr.situation_id,
                                managerial_mode=sub_thr.managerial_mode,
                                ball_in_court=BallInCourt.NONE,
                                allow_one_tap_approve=False,
                                overlay_meta=sub_meta,
                                thread_id=sub_thr.thread_id,
                                now_utc=now_utc,
                            )
                        lead_meta = {
                            **lead_base_meta,
                            "series_member_count": len(all_series),
                            "series_latest_severity": lead_sev,
                        }
                        lead_meta.pop("series_superseded_by", None)
                        lead_meta.pop("manual_resolved", None)
                        lead_meta.pop("cleared_by_owner", None)
                        lead_zone = lead_thr.ui_zone
                        lead_wf = lead_thr.workflow_state
                        lead_action = lead_thr.recipient_action
                        lead_urg = lead_thr.urgency_tier
                        lead_ball = lead_thr.ball_in_court
                        lead_tap = lead_thr.allow_one_tap_approve
                        if choice.resolved:
                            lead_zone = UiZone.BRIEFING_WAITING
                            lead_wf = ThreadWorkflowState.RESOLVED
                            lead_action = RecipientAction.READ_KEEP_REF
                            lead_urg = UrgencyTier.LOW
                            lead_ball = BallInCourt.NONE
                            lead_tap = False
                            already_briefed = bool(lead_base_meta.get("briefed_at_utc"))
                            lead_meta.update(
                                {
                                    "draft_eligible": False,
                                    "needs_owner": "NO",
                                    "triage_tier": "TIER_2_HANDLED_FOR_YOU",
                                    "triage_reason": "SERIES_RESOLVED_BY_COMPLETION",
                                    "brief_pending": bool(was_surfaced and not already_briefed),
                                    "resolution_summary": (lead_thr.subject or "")[:160],
                                    "resolved_series_member_count": len(all_series),
                                }
                            )
                        else:
                            for k_reopen in ("brief_pending", "briefed_at_utc", "resolution_summary"):
                                lead_meta.pop(k_reopen, None)
                        f_thr_repo.upsert_thread(
                            external_thread_id=lead_thr.external_thread_id or f"ext:{lead_thr.thread_id}",
                            channel=lead_thr.channel,
                            dek_scope=lead_thr.dek_scope,
                            ui_zone=lead_zone,
                            workflow_state=lead_wf,
                            recipient_action=lead_action,
                            urgency_tier=lead_urg,
                            subject=lead_thr.subject,
                            project_id=lead_thr.project_id,
                            situation_id=lead_thr.situation_id,
                            managerial_mode=lead_thr.managerial_mode,
                            ball_in_court=lead_ball,
                            allow_one_tap_approve=lead_tap,
                            overlay_meta=lead_meta,
                            thread_id=lead_thr.thread_id,
                            now_utc=now_utc,
                        )
            if (
                env.channel == ChannelKind.EMAIL
                and eff_ui_zone == UiZone.ACTION_QUEUE
                and persisted_sit_id
            ):
                try:
                    consolidate_duplicate_unanswered_nudges(
                        f_sess,
                        self._cipher,
                        f_keys,
                        self_aliases=self_aliases,
                        owned_domains=owned_domains,
                        clock=self._clock,
                    )
                except VaultIntegrityOrTamperError:
                    pass
            if (
                env.channel in {ChannelKind.VOICE_CALL, ChannelKind.MEETING_AUDIO, ChannelKind.WHATSAPP}
                and persisted_sit_id
                and all_sit_atoms
            ):
                try:
                    self._refresh_sibling_email_cards_in_session(
                        f_sess,
                        f_keys,
                        situation_id=persisted_sit_id,
                        exclude_thread_id=persisted_thread_id,
                        cnt_rev_rows=cnt_rev_rows,
                        source_channel=env.channel,
                        source_body_text=(ev_rec.normalized_text or env.body_text or ""),
                        source_occurred_at_utc=env.occurred_at_utc,
                        self_aliases=tuple(self_aliases),
                        now_utc=now_utc,
                    )
                except VaultIntegrityOrTamperError:
                    pass

        # Register surface overlay metadata if callback is wired
        if self._overlay_callback is not None and persisted_thread_id:
            self._overlay_callback(
                clean_tid,
                uid,
                persisted_thread_id,
                {
                    "external_thread_id": env.external_thread_id,
                    "sender_handle": sender_canon or env.sender_handle,
                    "sender_display_name": env.sender_display_name or sender_canon,
                    "recipient_tier": eff_tier,
                    "contested_slot_keys": consensus_res.contested_slot_keys,
                    "gap_items": tuple(gap_items_meta),
                    "revocation_checklist": revocation_items,
                    "crm_context_strip": crm_strip,
                    "attachment_vault_ids": tuple(
                        a.vault_file_id for a in verified_attachments
                    ),
                    "sender_asks": sender_asks,
                    "tone_flag": tone_flag,
                    "event_occurred_at_utc": env.occurred_at_utc,
                },
            )

        # ── Step H: Notification Pacing (`PROC-U01`) ──────────────────────────────
        in_meeting = False
        busy_until: datetime | None = None
        if self._calendar_port is not None:
            try:
                windows = await self._calendar_port.get_busy_and_upcoming_windows(
                    clean_tid,
                    uid,
                    now_utc - timedelta(minutes=15),
                    now_utc + timedelta(hours=2),
                )
                for win in windows:
                    s_raw = win.get("start_utc")
                    e_raw = win.get("end_utc")
                    if isinstance(s_raw, str) and isinstance(e_raw, str):
                        s_dt = parse_utc_iso(s_raw)
                        e_dt = parse_utc_iso(e_raw)
                        if s_dt <= now_utc < e_dt:
                            in_meeting = True
                            busy_until = e_dt
            except Exception:
                pass

        pacing = evaluate_notification_pacing(
            now_utc,
            queued_cards=(
                QueuedNotificationCandidate(
                    thread_id=persisted_thread_id,
                    ui_zone=eff_ui_zone,
                    urgency_tier=route_res.urgency_tier,
                    relationship_tier=eff_tier,
                    subject=env.subject,
                    complexity_mode=comp_eval.complexity_mode,
                ),
            ),
            in_active_meeting=in_meeting,
            continuous_busy_until_utc=busy_until,
            urgency_tier=route_res.urgency_tier,
            relationship_tier=eff_tier,
        )

        return {
            "thread_id": persisted_thread_id,
            "ui_zone": eff_ui_zone.value,
            "workflow_state": final_wf.value,
            "dek_scope": eff_dek_scope.value,
            "draft_id": persisted_draft_id,
            "delivery_disposition": pacing.disposition,
            "sys1_executed": route_res.sys1_executed,
            "sys2_executed": route_res.sys2_executed,
            "sys2_degraded": route_res.sys2_degraded,
        }

    # ========================================================================
    # 4b. Delegated Situation Reconciliation & Lossless Omnichannel Synthesis
    # ========================================================================

    @staticmethod
    def _extract_initiative_tokens(text_raw: str) -> tuple[str, ...]:
        return extract_initiative_tokens(text_raw)

    @staticmethod
    def _is_automated_notification_subject(subject: str, sender_handle: str = "") -> bool:
        return is_automated_notification_subject(subject, sender_handle)

    def _refresh_sibling_email_cards_in_session(
        self,
        session: Session,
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
    ) -> None:
        refresh_sibling_email_cards_in_session(
            session,
            self._cipher,
            keys,
            situation_id=situation_id,
            exclude_thread_id=exclude_thread_id,
            cnt_rev_rows=cnt_rev_rows,
            source_channel=source_channel,
            now_utc=now_utc,
            source_body_text=source_body_text,
            source_occurred_at_utc=source_occurred_at_utc,
            self_aliases=self_aliases,
            clock=self._clock,
        )

    @staticmethod
    def _personal_unlocked(keys: UnlockedVaultKeys) -> bool:
        return keys.dek_personal is not None and not keys.is_break_glass_handover

    @classmethod
    def _list_threads_by_zone_resilient(
        cls,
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
            if not cls._personal_unlocked(keys):
                stmt = stmt.where(ThreadModel.dek_scope == DekScope.WORK.value)
            stmt = stmt.order_by(ThreadModel.updated_at_utc.desc())
            out: list[ThreadRecord] = []
            for row in session.scalars(stmt).all():
                try:
                    out.append(t_repo._decode_thread(row))
                except VaultIntegrityOrTamperError:
                    continue
            return out

    @classmethod
    def _list_thread_events_resilient(
        cls,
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
            if not cls._personal_unlocked(keys):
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

    async def _reconcile_user_situations_resilient(
        self,
        clean_tid: str,
        uid: int,
    ) -> int:
        """Per-row `VaultIntegrityOrTamperError`-tolerant zero-LLM Situation reconciliation fallback."""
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

            all_threads = self._list_threads_by_zone_resilient(
                thr_repo, session, keys, None
            )
            if not all_threads:
                return 0

            initiatives: list[tuple[frozenset[str], SituationRecord]] = []
            duplicate_sit_merges: dict[str, str] = {}
            all_sit_rows = session.scalars(
                select(SituationModel).order_by(SituationModel.last_activity_utc.desc())
            ).all()
            for sit_row in all_sit_rows:
                if (
                    sit_row.dek_scope == DekScope.PERSONAL.value
                    and not self._personal_unlocked(keys)
                ):
                    continue
                try:
                    sit_rec = proj_repo.get_situation(sit_row.situation_id)
                except VaultIntegrityOrTamperError:
                    continue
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
                    try:
                        new_sit = proj_repo.create_or_update_situation(
                            canonical_title=title_clean,
                            dek_scope=DekScope.WORK,
                            project_id=group_thrs[0].project_id,
                            sources_badge=(ChannelKind.EMAIL.value,),
                            last_activity_utc=now_utc,
                        )
                    except VaultIntegrityOrTamperError:
                        continue
                    initiatives.append((stem_set, new_sit))

            init_projects: dict[str, str] = {}
            init_clean_titles: dict[str, str] = {}
            for _init_toks, base_sit in list(initiatives):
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
                    try:
                        p_rec = proj_repo.upsert_project(
                            project_name=clean_bt,
                            dek_scope=base_sit.dek_scope,
                            status=ProjectStatus.ACTIVE,
                            memory_tier=MemoryTier.HOT_ACTIVE,
                            now_utc=now_utc,
                        )
                    except VaultIntegrityOrTamperError:
                        continue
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
                    if cand_sit.situation_id not in init_projects:
                        continue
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

            decoded_threads: list[tuple[ThreadModel, ThreadRecord, list[InteractionEventRecord]]] = []
            for thr_row in session.scalars(select(ThreadModel)).all():
                if (
                    thr_row.dek_scope == DekScope.PERSONAL.value
                    and not self._personal_unlocked(keys)
                ):
                    continue
                try:
                    thr = thr_repo._decode_thread(thr_row)
                except VaultIntegrityOrTamperError:
                    continue
                evs = self._list_thread_events_resilient(
                    thr_repo, session, keys, thr.thread_id
                )
                decoded_threads.append((thr_row, thr, evs))

                ev_sender_h = ""
                if evs and evs[-1].sender_contact_id:
                    try:
                        sc_rec = contact_repo.get_by_id(evs[-1].sender_contact_id)
                    except VaultIntegrityOrTamperError:
                        sc_rec = None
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
                    prev_ov_enc = thr_row.overlay_meta_enc
                    thr_row.overlay_meta_enc = None
                    try:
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
                    except VaultIntegrityOrTamperError:
                        thr_row.overlay_meta_enc = prev_ov_enc
                        thr_row.ui_zone = UiZone.ACTION_QUEUE.value
                        thr_row.workflow_state = ThreadWorkflowState.NEEDS_DECISION.value
                        thr_row.urgency_tier = UrgencyTier.HIGH.value
                        thr_row.ball_in_court = BallInCourt.USER.value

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
                                    try:
                                        c_rec = contact_repo._decode_contact(cm_obj)
                                    except VaultIntegrityOrTamperError:
                                        c_rec = None
                                    if c_rec is not None and c_rec.display_name.strip():
                                        display_names_by_init_facet.setdefault(
                                            (matched_init.situation_id, p_facet), set()
                                        ).add(" ".join(c_rec.display_name.split()).casefold())

            faceted_sit_map: dict[tuple[str, str], SituationRecord] = {}
            all_managed_sits: dict[str, SituationRecord] = {
                s.situation_id: s for _, s in initiatives if s.situation_id in init_projects
            }
            for _, base_sit in initiatives:
                b_sid = base_sit.situation_id
                if b_sid not in init_projects:
                    continue
                proj_id = init_projects[b_sid]
                proj_title = init_clean_titles[b_sid]
                valid_proj_sits: list[SituationRecord] = []
                for sr in session.scalars(
                    select(SituationModel).where(SituationModel.project_id == proj_id)
                ).all():
                    try:
                        ps = proj_repo.get_situation(sr.situation_id)
                    except VaultIntegrityOrTamperError:
                        continue
                    if ps is not None:
                        valid_proj_sits.append(ps)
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
                            try:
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
                            except VaultIntegrityOrTamperError:
                                found_f_sit = base_sit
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
                            try:
                                c_rec_call = contact_repo._decode_contact(c_m)
                            except VaultIntegrityOrTamperError:
                                c_rec_call = None
                            if c_rec_call is not None and c_rec_call.display_name.strip():
                                caller_name = (
                                    " ".join(c_rec_call.display_name.split()).casefold()
                                )
                    cand_inits: list[SituationRecord] = []
                    for _, i_sit in initiatives:
                        if i_sit.situation_id not in init_projects:
                            continue
                        i_sid = i_sit.situation_id
                        if caller_cid and caller_cid in contact_ids_by_init_facet.get(
                            (i_sid, doc_facet), set()
                        ):
                            cand_inits.append(i_sit)
                    if not cand_inits and caller_name:
                        for _, i_sit in initiatives:
                            if i_sit.situation_id not in init_projects:
                                continue
                            if caller_name in display_names_by_init_facet.get(
                                (i_sit.situation_id, doc_facet), set()
                            ):
                                cand_inits.append(i_sit)
                    if not cand_inits and caller_org:
                        for _, i_sit in initiatives:
                            if i_sit.situation_id not in init_projects:
                                continue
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
                    try:
                        curr_s_rec = proj_repo.get_situation(thr_row.situation_id)
                    except VaultIntegrityOrTamperError:
                        curr_s_rec = None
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

            proj_to_init_sid = {v_pid: k_sid for k_sid, v_pid in init_projects.items()}
            active_atom_rows = session.scalars(
                select(SemanticAtomModel).where(SemanticAtomModel.valid_until_utc.is_(None))
            ).all()
            atoms_by_sit_slot: dict[
                tuple[str, str], list[tuple[SemanticAtomModel, SemanticAtomDto]]
            ] = {}
            for a_row in active_atom_rows:
                if (
                    a_row.dek_scope == DekScope.PERSONAL.value
                    and not self._personal_unlocked(keys)
                ):
                    continue
                try:
                    a_dto = atom_repo._decode_atom(a_row)
                except VaultIntegrityOrTamperError:
                    continue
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
                if st_scope == DekScope.PERSONAL and not self._personal_unlocked(keys):
                    continue
                try:
                    dec_st = proj_repo._decode_stance(st_row, st_scope)
                except VaultIntegrityOrTamperError:
                    continue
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

            for m_sid, sit_rec in all_managed_sits.items():
                merged_ch = tuple(sorted(channels_by_sit.get(m_sid, set())))
                if merged_ch and set(merged_ch) != set(sit_rec.sources_badge):
                    try:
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
                    except VaultIntegrityOrTamperError:
                        continue

            prof_repo = VaultProfileAndConsentRepo(
                session, self._cipher, keys, clock=self._clock
            )
            try:
                prof_rec = prof_repo.get_user_profile(uid)
            except VaultIntegrityOrTamperError:
                prof_rec = None
            owner_aliases = prof_rec.self_aliases if prof_rec is not None else ()
            owner_domains = prof_rec.owned_domains if prof_rec is not None else ()
            corp_doms = resolve_owned_corporate_domains(owner_aliases, owner_domains)

            twins_by_sig: dict[
                tuple[str, str],
                list[tuple[ThreadModel, ThreadRecord, list[InteractionEventRecord]]],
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
                    try:
                        thr_repo.update_thread_overlay_meta(
                            dup_dto_tw.thread_id,
                            {"superseded_by_thread_id": keeper_tw[0].thread_id},
                            now_utc=last_dup_utc,
                        )
                    except VaultIntegrityOrTamperError:
                        pass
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
                    try:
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
                    except VaultIntegrityOrTamperError:
                        continue

            try:
                folded_nudges = consolidate_duplicate_unanswered_nudges(
                    session,
                    self._cipher,
                    keys,
                    self_aliases=owner_aliases,
                    owned_domains=owner_domains,
                    clock=self._clock,
                )
                linked_count += len(folded_nudges)
            except VaultIntegrityOrTamperError:
                pass
            session.flush()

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

            def _build_resilient_snapshots(
                sid_val: str,
            ) -> tuple[SiblingEmailCoverageSnapshot, ...]:
                try:
                    return build_situation_sibling_snapshots(
                        session,
                        thr_repo,
                        contact_repo,
                        situation_id=sid_val,
                        self_aliases=owner_aliases,
                        owned_domains=owner_domains,
                    )
                except VaultIntegrityOrTamperError:
                    snaps: list[SiblingEmailCoverageSnapshot] = []
                    for _tr, t_d, t_es in decoded_threads:
                        if t_d.situation_id != sid_val or t_d.channel != ChannelKind.EMAIL:
                            continue
                        try:
                            cp_k = extract_thread_external_counterparty_keys(
                                session,
                                contact_repo,
                                t_d,
                                t_es,
                                self_aliases=owner_aliases,
                                corp_doms=corp_doms,
                            )
                        except VaultIntegrityOrTamperError:
                            cp_k = frozenset()
                        inb_u = [
                            e.occurred_at_utc
                            for e in t_es
                            if e.direction == EventDirection.INBOUND
                        ]
                        out_u = [
                            e.occurred_at_utc
                            for e in t_es
                            if e.direction in {EventDirection.OUTBOUND, EventDirection.SMB_ECHO}
                        ]
                        is_int_chk = "[internal check]" in (t_d.subject or "").lower()
                        sup_r = t_d.overlay_meta.get("superseded_by_thread_id")
                        snaps.append(
                            SiblingEmailCoverageSnapshot(
                                thread_id=t_d.thread_id,
                                ui_zone=t_d.ui_zone,
                                workflow_state=t_d.workflow_state,
                                counterparty_keys=cp_k,
                                latest_inbound_utc=max(inb_u) if inb_u else None,
                                latest_external_outbound_utc=(
                                    max(out_u) if (out_u and cp_k and not is_int_chk) else None
                                ),
                                superseded_by_thread_id=(
                                    str(sup_r).strip()
                                    if isinstance(sup_r, str) and sup_r.strip()
                                    else None
                                ),
                            )
                        )
                    return tuple(snaps)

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
                    if sit_id_hist:
                        if sit_id_hist not in snapshots_cache:
                            snapshots_cache[sit_id_hist] = _build_resilient_snapshots(
                                sit_id_hist
                            )
                        sib_snaps = snapshots_cache[sit_id_hist]
                    else:
                        sib_snaps = ()
                    try:
                        cp_keys_hist = extract_thread_external_counterparty_keys(
                            session,
                            contact_repo,
                            t_dto_hist,
                            t_evs_hist,
                            self_aliases=owner_aliases,
                            corp_doms=corp_doms,
                        )
                    except VaultIntegrityOrTamperError:
                        cp_keys_hist = frozenset()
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
                    should_close_hist = (
                        True
                        if (not sit_id_hist and not (asks_cnt > 0 or has_q))
                        else fold_dec.should_fold
                    )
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
                        try:
                            thr_repo.update_thread_overlay_meta(
                                t_row_hist.thread_id,
                                {"corroborates_situation_id": sit_id_hist or ""},
                                now_utc=last_thr_utc,
                            )
                        except VaultIntegrityOrTamperError:
                            pass
                        t_row_hist.updated_at_utc = format_utc_iso(last_thr_utc)
                        linked_count += 1
                    else:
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
                    try:
                        thr_repo.update_thread_overlay_meta(
                            t_row_hist.thread_id,
                            {"resolved_off_thread_in_situation": t_row_hist.situation_id},
                            now_utc=last_thr_utc,
                        )
                    except VaultIntegrityOrTamperError:
                        pass
                    t_row_hist.updated_at_utc = format_utc_iso(last_thr_utc)
                    linked_count += 1

            try:
                consolidate_duplicate_unanswered_nudges(
                    session,
                    self._cipher,
                    keys,
                    self_aliases=owner_aliases,
                    owned_domains=owner_domains,
                    clock=self._clock,
                )
            except VaultIntegrityOrTamperError:
                pass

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

        return linked_count

    async def reconcile_deterministic_situations_zero_llm(
        self,
        tenant_id: str,
        user_id: int,
    ) -> int:
        """Delegate zero-LLM `(Project, Facet)` Situation linking & causal FSM reconciliation."""
        clean_tid = tenant_id.strip()
        uid = int(user_id)
        try:
            return await self._situation_reconciler.reconcile_user_situations_zero_llm(
                clean_tid, uid
            )
        except VaultIntegrityOrTamperError:
            logger.warning(
                "[AsyncEnrichmentWorker] Skipping undecryptable legacy vault row(s) during zero-LLM reconciliation for (%s, %s)",
                clean_tid,
                uid,
            )
            try:
                return await self._reconcile_user_situations_resilient(clean_tid, uid)
            except VaultIntegrityOrTamperError:
                return 0
        finally:
            self._reconciled_users.add((clean_tid, uid))

    async def reconcile_user_vault_situations_zero_llm(
        self,
        tenant_id: str,
        user_id: int,
    ) -> int:
        """Alias for `reconcile_deterministic_situations_zero_llm` (`_zero_llm_reconciler`)."""
        return await self.reconcile_deterministic_situations_zero_llm(
            tenant_id, user_id
        )

    async def verify_active_threads_with_jev(
        self,
        tenant_id: str,
        user_id: int,
    ) -> dict[str, int]:
        return await self._synthesis_service.verify_active_threads_with_jev(
            tenant_id, user_id
        )

    async def _resynthesize_event_from_vault(
        self,
        tenant_id: str,
        user_id: int,
        event_id: str,
    ) -> bool:
        return await self._synthesis_service.resynthesize_event_from_vault(
            tenant_id, user_id, event_id
        )

    async def _resynthesize_single_thread_from_vault(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> bool:
        return await self._synthesis_service.resynthesize_single_thread_from_vault(
            tenant_id, user_id, thread_id
        )

    async def _backfill_unsynthesized_internal_corroboration_atoms(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> bool:
        return await self._synthesis_service.backfill_unsynthesized_internal_corroboration_atoms(
            tenant_id, user_id, thread_id
        )

    async def ensure_corroboration_atoms_fresh(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> bool:
        return await self._synthesis_service.ensure_corroboration_atoms_fresh(
            tenant_id, user_id, thread_id
        )

    async def synthesize_thread_with_omnichannel_context(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> bool:
        return await self._synthesis_service.synthesize_thread_with_omnichannel_context(
            tenant_id, user_id, thread_id
        )

    async def relook_and_sync_thread(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> dict[str, Any]:
        return await self._synthesis_service.relook_and_sync_thread(
            tenant_id, user_id, thread_id
        )

    async def sweep_capped_pending_synthesis_for_user(
        self,
        tenant_id: str,
        user_id: int,
    ) -> int:
        return await self._synthesis_service.sweep_capped_pending_synthesis_for_user(
            tenant_id, user_id
        )

    async def _ingest_owner_outbound_envelope(
        self,
        env: RawIngressEnvelope,
        *,
        self_aliases: frozenset[str],
        owned_domains: Sequence[str],
        now_utc: datetime,
    ) -> dict[str, Any]:
        """Ingest native `OUTBOUND` / `SMB_ECHO` owner message, invalidating stale drafts & learning style."""
        _ = (self_aliases, owned_domains)
        clean_tid = env.tenant_id.strip()
        uid = env.user_id
        clean_body = (
            strip_quotes_and_boilerplate(env.body_text).authored_body_clean or env.body_text
        ).strip()

        async with self._vault_pool.acquire_user_session(
            clean_tid, uid, write=True
        ) as handle:
            session: Session = handle.session
            keys: UnlockedVaultKeys = getattr(handle, "keys")
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            contact_repo = ContactAndIdentityRepo(
                session, self._cipher, keys, clock=self._clock
            )
            cmt_repo = CommitmentAndOccasionRepo(
                session, self._cipher, keys, clock=self._clock
            )

            outbound_overlay: dict[str, Any] = {
                "external_thread_id": env.external_thread_id,
                "event_occurred_at_utc": format_utc_iso(env.occurred_at_utc),
            }
            if env.to_handles:
                outbound_overlay.setdefault(
                    "sender_handle", canonicalize_handle(env.to_handles[0]) or env.to_handles[0]
                )
            existing_out_thr = thr_repo.get_thread_by_external_id(env.external_thread_id)
            has_waiting_out = any(
                c.direction in {CommitmentDirection.OWED_TO_ME, CommitmentDirection.DELEGATED_WATCHING}
                and c.status in {
                    CommitmentStatus.COMMITTED,
                    CommitmentStatus.REQUESTED,
                    CommitmentStatus.PARTIAL_OPEN,
                }
                for c in (
                    cmt_repo.list_commitments_by_filter(thread_id=existing_out_thr.thread_id)
                    if existing_out_thr is not None
                    else ()
                )
            )
            expects_out_reply = has_waiting_out or outbound_expects_counterparty_reply(clean_body)
            fsm_out_posture = resolve_fsm_outbound_posture_state(
                existing_out_thr.workflow_state
                if existing_out_thr is not None
                else ThreadWorkflowState.READY_TO_SEND,
                channel=env.channel,
                expects_counterparty_reply=expects_out_reply,
            )
            out_wf = fsm_out_posture.next_state
            out_ball = fsm_out_posture.ball_in_court
            merged_out_overlay = (
                {**existing_out_thr.overlay_meta, **outbound_overlay}
                if existing_out_thr is not None
                else outbound_overlay
            )
            thr = thr_repo.upsert_thread(
                external_thread_id=env.external_thread_id,
                channel=env.channel,
                dek_scope=(
                    existing_out_thr.dek_scope
                    if existing_out_thr is not None
                    else DekScope.WORK
                ),
                ui_zone=fsm_out_posture.ui_zone,
                workflow_state=out_wf,
                recipient_action=(
                    existing_out_thr.recipient_action
                    if existing_out_thr is not None
                    else RecipientAction.ACKNOWLEDGE_RECEIPT
                ),
                urgency_tier=(
                    existing_out_thr.urgency_tier
                    if existing_out_thr is not None
                    else UrgencyTier.NORMAL
                ),
                subject=env.subject or (
                    existing_out_thr.subject if existing_out_thr is not None else "(no subject)"
                ),
                project_id=(
                    existing_out_thr.project_id if existing_out_thr is not None else None
                ),
                situation_id=(
                    existing_out_thr.situation_id if existing_out_thr is not None else None
                ),
                ball_in_court=out_ball,
                allow_one_tap_approve=False,
                overlay_meta=merged_out_overlay,
                thread_id=(
                    existing_out_thr.thread_id if existing_out_thr is not None else None
                ),
                now_utc=env.occurred_at_utc,
            )
            invalidated = draft_repo.invalidate_if_external_sent(
                thr.thread_id, now_utc=now_utc
            )
            if not thr_repo.exists_event_by_external_id(env.external_msg_id):
                thr_repo.append_event(
                    thread_id=thr.thread_id,
                    external_msg_id=env.external_msg_id,
                    root_claim_hash=compute_root_claim_hash(clean_body, subject=env.subject),
                    direction=env.direction,
                    channel=env.channel,
                    dek_scope=thr.dek_scope,
                    occurred_at_utc=env.occurred_at_utc,
                    raw_body=env.body_text,
                    normalized_text=clean_body,
                    sparse_terms=extract_sparse_tokens(clean_body),
                    spf_dkim_status=env.spf_dkim_status,
                )

            # Observe cohort-isolated Bayesian style for primary recipient
            primary_rcpt = env.to_handles[0] if env.to_handles else ""
            if primary_rcpt and self._flywheel is not None:
                rcpt_contact = contact_repo.get_by_handle(primary_rcpt)
                rcpt_tier = (
                    rcpt_contact.relationship_tier
                    if rcpt_contact is not None
                    else RelationshipTier.CLIENT
                )
                self._flywheel.record_in_session(
                    session,
                    keys,
                    sender_handle=primary_rcpt,
                    recipient_tier=rcpt_tier,
                    channel=env.channel,
                    owner_final_sent_body=clean_body,
                    contact_id=(rcpt_contact.contact_id if rcpt_contact is not None else None),
                )

            # Fulfill open OWED_BY_ME commitments on this thread
            res_tag = _channel_to_resolution_tag(env.channel)
            for cmt in cmt_repo.list_commitments_by_filter(thread_id=thr.thread_id):
                if (
                    cmt.direction == CommitmentDirection.OWED_BY_ME
                    and cmt.status
                    in {
                        CommitmentStatus.COMMITTED,
                        CommitmentStatus.REQUESTED,
                        CommitmentStatus.PARTIAL_OPEN,
                    }
                ):
                    cmt_repo.upsert_commitment(
                        fulfill_commitment_cross_channel(cmt, channel=res_tag)
                    )
            if env.channel == ChannelKind.EMAIL and thr.situation_id:
                resolve_superseded_sibling_threads_on_outbound(
                    session,
                    self._cipher,
                    keys,
                    replied_thread_id=thr.thread_id,
                    outbound_utc=env.occurred_at_utc,
                    recipient_handles=(*env.to_handles, *env.cc_handles),
                    self_aliases=self_aliases,
                    clock=self._clock,
                )

        return {
            "thread_id": thr.thread_id,
            "direction": env.direction.value,
            "workflow_state": out_wf.value,
            "invalidated_drafts": invalidated,
        }

    # ========================================================================
    # 5. `EXT_WEBHOOK` -> `PmTrackerPort` / `CrmProviderPort` / `KnowledgeWikiPort`
    # ========================================================================

    async def _handle_ext_webhook_job(
        self,
        tenant_id: str,
        user_id: int,
        payload: Mapping[str, Any],
    ) -> dict[str, Any]:
        prv_raw = str(payload.get("provider") or ExternalProviderKey.JIRA.value).strip().lower()
        provider = ExternalProviderKey(prv_raw)
        inner = payload.get("body")
        if isinstance(inner, Mapping):
            webhook_body: Mapping[str, Any] = inner
        elif isinstance(payload.get("body_utf8"), str) and str(payload["body_utf8"]).strip():
            try:
                decoded_body = json.loads(str(payload["body_utf8"]))
                webhook_body = decoded_body if isinstance(decoded_body, Mapping) else payload
            except ValueError:
                webhook_body = payload
        else:
            webhook_body = payload

        if provider in _PM_PROVIDERS and self._pm_port is not None:
            if isinstance(self._pm_port, PmTrackerAdapter):
                sync_res = await self._pm_port.apply_inbound_webhook_to_vault(
                    tenant_id, user_id, provider, webhook_body
                )
                if sync_res is None:
                    return {"provider": provider.value, "applied": False}
                return {
                    "provider": provider.value,
                    "applied": True,
                    "classification": sync_res.classification.value,
                    "updated_commitment_ids": list(sync_res.updated_commitment_ids),
                    "promoted_thread_ids": list(sync_res.promoted_thread_ids),
                }
            parsed_env = self._pm_port.parse_inbound_issue_webhook(
                tenant_id, user_id, provider, webhook_body
            )
            if parsed_env is not None:
                return await self.process_omnichannel_envelope(parsed_env)

        if provider in _CRM_PROVIDERS and self._crm_port is not None:
            query_handle = str(
                webhook_body.get("email")
                or webhook_body.get("domain")
                or webhook_body.get("account_domain")
                or ""
            ).strip()
            if query_handle:
                snap = await self._crm_port.lookup_account_and_open_deals(
                    tenant_id, user_id, provider, query_handle
                )
                return {
                    "provider": provider.value,
                    "crm_refreshed": snap is not None,
                }

        if (
            provider in _WIKI_PROVIDERS
            and self._wiki_port is not None
            and self._tenant_service is not None
        ):
            cursor = (
                str(webhook_body["cursor"]) if webhook_body.get("cursor") else None
            )
            chunks, next_cursor = await self._wiki_port.sync_incremental_pages(
                tenant_id, user_id, provider, cursor
            )
            if chunks:
                await self._tenant_service.upsert_shared_k1_chunks(tenant_id, chunks)
            return {
                "provider": provider.value,
                "synced_k1_chunks": len(chunks),
                "next_cursor": next_cursor,
            }

        return {"provider": provider.value, "applied": False}

    async def _refresh_zero_plaintext_telemetry(
        self,
        tenant_id: str,
        user_id: int,
        *,
        bootstrap_state: str | None = None,
    ) -> None:
        if self._tenant_service is None:
            return
        now_utc = self._clock.now_utc()
        action_q = 0
        overdue_c = 0
        boot_st = bootstrap_state or "PENDING"

        async with self._vault_pool.acquire_user_session(
            tenant_id, user_id, write=False
        ) as handle:
            keys: UnlockedVaultKeys = getattr(handle, "keys")
            thr_repo = ThreadAndEventRepo(handle.session, self._cipher, keys, clock=self._clock)
            cmt_repo = CommitmentAndOccasionRepo(
                handle.session, self._cipher, keys, clock=self._clock
            )
            prof_repo = VaultProfileAndConsentRepo(
                handle.session, self._cipher, keys, clock=self._clock
            )
            action_q = len(
                self._list_threads_by_zone_resilient(
                    thr_repo, handle.session, keys, UiZone.ACTION_QUEUE
                )
            )
            try:
                cmts = cmt_repo.list_commitments_by_filter()
            except VaultIntegrityOrTamperError:
                cmts = []
            for cmt in cmts:
                if (
                    cmt.due_at_utc is not None
                    and cmt.due_at_utc <= now_utc
                    and cmt.status.value in {"COMMITTED", "REQUESTED", "PARTIAL_OPEN"}
                ):
                    overdue_c += 1
            try:
                prof = prof_repo.get_user_profile(user_id)
            except VaultIntegrityOrTamperError:
                prof = None
            if bootstrap_state is None and prof is not None and prof.bootstrap_completed_utc:
                boot_st = "COMPLETED"

        try:
            cost_summary = get_llm_cost_tracker().get_summary()
            llm_cost_usd = float(cost_summary.get("total_cost_usd", 0.0) or 0.0)
        except Exception:
            llm_cost_usd = 0.0

        med_dq1 = (
            self._flywheel.get_rolling_median_dq1(tenant_id, user_id)
            if self._flywheel is not None
            else None
        )
        await self._tenant_service.record_zero_plaintext_telemetry(
            tenant_id,
            user_id,
            TelemetryCountersDto(
                oauth_status=OAuthHealthStatus.LINKED,
                bootstrap_state=boot_st,
                last_poll_utc=now_utc,
                action_queue_count=action_q,
                overdue_count=overdue_c,
                llm_cost_7d_usd=llm_cost_usd,
                median_dq1=med_dq1,
            ),
        )


__all__ = ["AsyncEnrichmentWorker"]
