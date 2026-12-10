# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Dependency Injection Container for `mail_organizer_v1` (`STEP_06` §§ 1–2).

Strictly Level-5 `orchestrator/` module (`0` imports from peer `mail_organizer_v1.surfaces`).
Wires all real Pass 1..4C components (`SovereignVaultPool`, `DurableInboundQueue`,
`TenantOrgAndKnowledgeService`, `ExternalOAuthAndWebhookBroker`, Level-4 omnichannel &
enterprise adapters, `TriEngineSandwichRouter`, `OutboxTransmitterDispatcher`, and the
5 thin orchestrators/daemons) from `MailOrganizerSettings`, while `MailOrganizerApplication`
(`plugin.py`) mounts the Pass 5A/5B UI/Admin/Connector/Webhook/MCP surfaces on top.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from contextlib import AbstractContextManager, contextmanager
from datetime import datetime
from pathlib import Path
import sqlite3
from typing import Any, Iterator, cast

import httpx
from sqlalchemy import Engine, create_engine
from sqlalchemy.orm import Session, sessionmaker

from core_platform.app.config import settings as platform_settings
from core_platform.app.db.tenant_provisioner import get_tenant_session
from core_platform.app.llm.typesafe_provider import TwoLanePriorityLimiter
from core_platform.app.outbox.queue import PlatformOutboxQueue
from core_platform.app.telemetry.audit_engine import AuditEngine

from mail_organizer_v1.adapters.attachment_math_ocr import AttachmentMathOcrAdapter
from mail_organizer_v1.adapters.calendar_adapter import GoogleCalendarAdapter
from mail_organizer_v1.adapters.cloud_drive_resolver import CloudDriveResolver
from mail_organizer_v1.adapters.crm_context_adapter import CrmContextAdapter
from mail_organizer_v1.adapters.embedding_adapter import GatewayEmbeddingAdapter
from mail_organizer_v1.adapters.gmail_adapter import GmailRestAdapter
from mail_organizer_v1.adapters.knowledge_wiki_sync import KnowledgeWikiSyncAdapter
from mail_organizer_v1.adapters.org_directory_sync import OrgDirectoryImportAdapter
from mail_organizer_v1.adapters.pm_tracker_adapter import PmTrackerAdapter
from mail_organizer_v1.adapters.transcript_ram_webhooks import EphemeralRamAudioAdapter
from mail_organizer_v1.adapters.whatsapp_adapter import WhatsAppAdapter
from mail_organizer_v1.cognition.dormant_hydrator import DormantContactHydrator
from mail_organizer_v1.cognition.llm_schema_adapter import (
    DeterministicOfflineInferenceAdapter,
    GatewayTriEngineInferenceAdapter,
)
from mail_organizer_v1.cognition.tri_engine_router import TriEngineSandwichRouter
from mail_organizer_v1.config import MailOrganizerSettings, get_mail_organizer_settings
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import PrivacyMode, RelationshipTier
from mail_organizer_v1.contracts.ports import (
    CalendarProviderPort,
    CloudDrivePort,
    CrmProviderPort,
    DocumentScannerPort,
    EmbeddingPort,
    EphemeralAudioPort,
    KnowledgeWikiPort,
    MailProviderPort,
    PmTrackerPort,
    TriEngineInferencePort,
    WhatsAppChannelPort,
)
from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys
from mail_organizer_v1.orchestrator.async_enrichment_worker import AsyncEnrichmentWorker
from mail_organizer_v1.orchestrator.decision_orchestrator import UserDecisionOrchestrator
from mail_organizer_v1.orchestrator.learning_flywheel import LearningFlywheel
from mail_organizer_v1.orchestrator.maintenance_daemon import MaintenanceDecayDaemon
from mail_organizer_v1.orchestrator.poller_daemon import PollerDaemon
from mail_organizer_v1.orchestrator.undo_hold_coordinator import (
    OutboxTransmitterDispatcher,
    UndoHoldCoordinator,
)
from mail_organizer_v1.platform_ext.core_google_oauth import (
    CoreGoogleOAuthBridge,
)
from mail_organizer_v1.platform_ext.inbound_queue import DurableInboundQueue
from mail_organizer_v1.platform_ext.media_and_embedding_bridge import (
    MediaAndEmbeddingBridge,
)
from mail_organizer_v1.platform_ext.oauth_webhook_broker import (
    ExternalOAuthAndWebhookBroker,
)
from mail_organizer_v1.platform_ext.tenant_ref_service import (
    TenantOrgAndKnowledgeService,
)
from mail_organizer_v1.platform_ext.vault_cipher import (
    VaultCipher,
    generate_escrow_rsa4096_keypair,
)
from mail_organizer_v1.platform_ext.vault_pool import SovereignVaultPool
from mail_organizer_v1.storage.migrations import (
    ensure_tenant_shared_schema,
    ensure_vault_schema,
    get_empty_vault_template_bytes,
)
from mail_organizer_v1.storage.ram_search_index import RamHybridSearchIndex

TenantSessionFactory = Callable[[str], AbstractContextManager[Session]]


class MailOrganizerContainer:
    """Centralized wiring container assembling all Pass 1..4C services & Pass 6 orchestrators."""

    def __init__(
        self,
        *,
        settings: MailOrganizerSettings | None = None,
        clock: ClockPort | None = None,
        tenant_engine: Engine | None = None,
        tenant_session_factory: TenantSessionFactory | None = None,
        http_client: httpx.AsyncClient | None = None,
        outbox: PlatformOutboxQueue | None = None,
        audit_engine: AuditEngine | None = None,
        mail_port: MailProviderPort | None = None,
        whatsapp_port: WhatsAppChannelPort | None = None,
        calendar_port: CalendarProviderPort | None = None,
        audio_port: EphemeralAudioPort | None = None,
        scanner_port: DocumentScannerPort | None = None,
        pm_port: PmTrackerPort | None = None,
        crm_port: CrmProviderPort | None = None,
        cloud_drive_port: CloudDrivePort | None = None,
        wiki_port: KnowledgeWikiPort | None = None,
        inference_port: TriEngineInferencePort | None = None,
        embedding_port: EmbeddingPort | None = None,
        jwt_secret: str | None = None,
    ) -> None:
        self.settings: MailOrganizerSettings = (
            settings if settings is not None else get_mail_organizer_settings()
        )
        self.clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._http_client = http_client
        self._outbox = outbox
        self._audit_engine = audit_engine
        self._jwt_secret = jwt_secret
        self._known_users: set[tuple[str, int]] = set()
        self._fresh_empty_vaults: set[tuple[str, int]] = set()
        self._escrow_private_keys: dict[str, str] = {}
        self._escrow_public_keys: dict[str, str] = {}
        self._thread_meta: dict[tuple[str, int, str], dict[str, Any]] = {}
        self._surface_overlay_listener: (
            Callable[[str, int, str, dict[str, Any]], None] | None
        ) = None
        self._external_escrow_key_lookup: Callable[[str], str | None] | None = None

        if self.settings.escrow_private_key_pem:
            self._escrow_private_keys[self.settings.default_tenant_id] = (
                self.settings.escrow_private_key_pem
            )
        if self.settings.escrow_public_key_pem:
            self._escrow_public_keys[self.settings.default_tenant_id] = (
                self.settings.escrow_public_key_pem
            )

        # ── Bound Tenant Engine & Session Factory (Plane B1) ──────────────────
        self._bound_engine: Engine | None = tenant_engine
        self._bound_sessionmaker: sessionmaker[Session] | None = None
        if tenant_engine is not None:
            self.bind_tenant_engine(tenant_engine)

        self._custom_tenant_session_factory = tenant_session_factory

        # ── Level-1 Sovereign Vault Cipher, Pool & Durable Inbound Queue ──────
        self.master_key_bytes: bytes = self.settings.resolve_master_key_bytes()
        self.cipher: VaultCipher = VaultCipher(self.master_key_bytes, clock=self.clock)

        def _hydrate_ram_index(
            session: Session,
            ram_conn: sqlite3.Connection,
            keys: UnlockedVaultKeys,
        ) -> RamHybridSearchIndex:
            idx = RamHybridSearchIndex(
                ram_conn,
                clock=self.clock,
                max_chunks=self.settings.max_ram_fts_chunks,
                max_index_bytes=self.settings.max_ram_index_bytes,
            )
            coord_key = (keys.tenant_id.strip(), int(keys.user_id))
            if coord_key in self._fresh_empty_vaults:
                self._fresh_empty_vaults.discard(coord_key)
                return idx
            idx.rebuild_from_vault(
                session,
                self.cipher,
                keys,
                now_utc=self.clock.now_utc(),
            )
            return idx

        self.vault_pool: SovereignVaultPool = SovereignVaultPool(
            vaults_root_dir=self.settings.vaults_root_dir,
            cipher=self.cipher,
            clock=self.clock,
            max_active_handles=self.settings.max_active_vault_handles,
            idle_evict_seconds=self.settings.vault_idle_evict_seconds,
            user_salt_resolver=self.settings.derive_user_secret_salt,
            schema_initializer=ensure_vault_schema,
            ram_index_hydrator=_hydrate_ram_index,
            escrow_private_key_pem=self.settings.escrow_private_key_pem,
        )
        self.inbound_queue: DurableInboundQueue = DurableInboundQueue(
            self.vault_pool,
            clock=self.clock,
            lease_seconds=self.settings.queue_lease_seconds,
            max_attempts=self.settings.queue_max_attempts,
        )
        self.tenant_service: TenantOrgAndKnowledgeService = TenantOrgAndKnowledgeService(
            self.master_key_bytes,
            cipher=self.cipher,
            clock=self.clock,
            session_factory=self.tenant_session_scope,
            vault_pool=self.vault_pool,
            escrow_private_key_resolver=self._resolve_escrow_private_key,
            audit_engine=self._audit_engine,
        )
        self.oauth_broker: ExternalOAuthAndWebhookBroker = ExternalOAuthAndWebhookBroker(
            vault_pool=self.vault_pool,
            tenant_service=self.tenant_service,
            http_client=self._http_client,
            clock=self.clock,
            timeout_seconds=self.settings.connector_timeout_seconds,
            redirect_base_url=(
                f"{self.settings.orchestrator_public_base_url}/integrations/mail-organizer/oauth"
            ),
            state_signing_secret=(
                self._jwt_secret
                or getattr(platform_settings, "JWT_SECRET_KEY", "")
                or "release100_dev_secret_change_in_prod_32bytes"
            ),
        )
        self.core_google_oauth: CoreGoogleOAuthBridge = CoreGoogleOAuthBridge(
            clock=self.clock,
            http_client=self._http_client,
            public_base_url=self.settings.orchestrator_public_base_url,
        )

        # ── Level-3 Inference & Level-4 Omnichannel / Enterprise Adapters ─────
        self.priority_limiter: TwoLanePriorityLimiter = TwoLanePriorityLimiter(
            max_low_concurrency=self.settings.two_lane_max_low_concurrency
        )
        self.media_bridge: MediaAndEmbeddingBridge = MediaAndEmbeddingBridge(
            http_client=self._http_client,
            audio_model=self.settings.audio_transcription_model or None,
            embedding_model=self.settings.embedding_model,
            thinking_level=self.settings.gemini_voice_thinking_level,
            sovereignty_mode=self.settings.default_sovereignty_mode,
        )
        self.inference_port: TriEngineInferencePort = (
            inference_port
            if inference_port is not None
            else GatewayTriEngineInferenceAdapter(
                limiter=self.priority_limiter,
                embedding_bridge=self.media_bridge,
                tenant_id=self.settings.default_tenant_id,
                sovereignty_mode=self.settings.default_sovereignty_mode,
                sys2_timeout_seconds=self.settings.sys2_timeout_seconds,
                thinking_level=self.settings.gemini_thinking_level,
            )
        )
        self.embedding_port: EmbeddingPort = (
            embedding_port
            if embedding_port is not None
            else GatewayEmbeddingAdapter(
                bridge=self.media_bridge,
                tenant_id=self.settings.default_tenant_id,
                sovereignty_mode=self.settings.default_sovereignty_mode,
                clock=self.clock,
            )
        )
        async def _provide_core_google_token(
            tenant_id: str, user_id: int, force_refresh: bool
        ) -> str | None:
            return await self.core_google_oauth.get_valid_access_token(
                tenant_id,
                user_id,
                force_refresh=force_refresh,
            )

        def _build_core_google_reauth_url(tenant_id: str, user_id: int) -> str:
            return self.core_google_oauth.build_reauth_url(tenant_id, user_id)

        self.mail_port: MailProviderPort = (
            mail_port
            if mail_port is not None
            else GmailRestAdapter(
                base_url=self.settings.gmail_base_url,
                http_client=self._http_client,
                oauth_broker=self.oauth_broker,
                core_token_provider=_provide_core_google_token,
                core_reauth_url_builder=_build_core_google_reauth_url,
                clock=self.clock,
            )
        )
        sandbox_origin = self.settings.resolve_sandbox_origin()
        self.whatsapp_adapter: WhatsAppAdapter = (
            WhatsAppAdapter(
                graph_base_url=f"{sandbox_origin}/v21.0",
                access_token="sandbox-token",
                phone_number_id="109876543210",
                http_client=self._http_client,
                outbox=self._outbox,
                clock=self.clock,
            )
            if sandbox_origin is not None
            else WhatsAppAdapter(
                http_client=self._http_client,
                outbox=self._outbox,
                clock=self.clock,
            )
        )
        self.whatsapp_port: WhatsAppChannelPort = (
            whatsapp_port if whatsapp_port is not None else self.whatsapp_adapter
        )
        self.calendar_port: CalendarProviderPort = (
            calendar_port
            if calendar_port is not None
            else GoogleCalendarAdapter(
                http_client=self._http_client,
                oauth_broker=self.oauth_broker,
                core_token_provider=_provide_core_google_token,
                clock=self.clock,
            )
        )
        self.audio_adapter: EphemeralRamAudioAdapter = EphemeralRamAudioAdapter(
            bridge=self.media_bridge,
            tenant_id=self.settings.default_tenant_id,
            sovereignty_mode=self.settings.default_sovereignty_mode,
            webhook_secret=self.settings.transcript_webhook_secret,
            http_client=self._http_client,
            clock=self.clock,
        )
        self.audio_port: EphemeralAudioPort = (
            audio_port if audio_port is not None else self.audio_adapter
        )
        self.scanner_port: DocumentScannerPort = (
            scanner_port if scanner_port is not None else AttachmentMathOcrAdapter()
        )
        self.org_import_adapter: OrgDirectoryImportAdapter = OrgDirectoryImportAdapter(
            session_factory=self.tenant_session_scope,
            clock=self.clock,
        )
        self.pm_port: PmTrackerPort = (
            pm_port
            if pm_port is not None
            else PmTrackerAdapter(
                oauth_broker=self.oauth_broker,
                tenant_service=self.tenant_service,
                vault_pool=self.vault_pool,
                outbox=self._outbox,
                http_client=self._http_client,
                clock=self.clock,
            )
        )
        self.crm_port: CrmProviderPort = (
            crm_port
            if crm_port is not None
            else CrmContextAdapter(
                oauth_broker=self.oauth_broker,
                tenant_service=self.tenant_service,
                vault_pool=self.vault_pool,
                outbox=self._outbox,
                http_client=self._http_client,
                clock=self.clock,
            )
        )
        self.cloud_drive_port: CloudDrivePort = (
            cloud_drive_port
            if cloud_drive_port is not None
            else CloudDriveResolver(
                oauth_broker=self.oauth_broker,
                tenant_service=self.tenant_service,
                vault_pool=self.vault_pool,
                document_scanner=self.scanner_port,
                http_client=self._http_client,
                clock=self.clock,
            )
        )
        self.wiki_port: KnowledgeWikiPort = (
            wiki_port
            if wiki_port is not None
            else KnowledgeWikiSyncAdapter(
                oauth_broker=self.oauth_broker,
                tenant_service=self.tenant_service,
                vault_pool=self.vault_pool,
                embedding_adapter=self.embedding_port,
                http_client=self._http_client,
                clock=self.clock,
            )
        )

        self.sandwich_router: TriEngineSandwichRouter = TriEngineSandwichRouter(
            self.inference_port,
            limiter=self.priority_limiter,
            clock=self.clock,
            sys2_timeout_seconds=self.settings.sys2_timeout_seconds,
        )
        self.dormant_hydrator: DormantContactHydrator = DormantContactHydrator(
            mail_port=self.mail_port,
            crm_port=self.crm_port,
            inference_port=self.inference_port,
            clock=self.clock,
        )

        # ── Level-5 Thin Orchestrators & Outbox Transmitter Dispatcher ────────
        self.learning_flywheel: LearningFlywheel = LearningFlywheel(
            vault_pool=self.vault_pool,
            cipher=self.cipher,
            tenant_service=self.tenant_service,
            clock=self.clock,
        )
        self.undo_coordinator: UndoHoldCoordinator = UndoHoldCoordinator(
            vault_pool=self.vault_pool,
            cipher=self.cipher,
            mail_port=self.mail_port,
            outbox=self._outbox,
            flywheel=self.learning_flywheel,
            external_thread_id_resolver=self.resolve_external_thread_id,
            known_users_provider=self.list_known_users,
            clock=self.clock,
            sweep_interval_seconds=self.settings.undo_sweep_interval_seconds,
        )
        self.outbox_dispatcher: OutboxTransmitterDispatcher = (
            OutboxTransmitterDispatcher(
                vault_pool=self.vault_pool,
                cipher=self.cipher,
                mail_port=self.mail_port,
                whatsapp_port=self.whatsapp_port,
                calendar_port=self.calendar_port,
                pm_port=self.pm_port,
                crm_port=self.crm_port,
                clock=self.clock,
            )
        )
        self.enrichment_worker: AsyncEnrichmentWorker = AsyncEnrichmentWorker(
            vault_pool=self.vault_pool,
            inbound_queue=self.inbound_queue,
            cipher=self.cipher,
            tenant_service=self.tenant_service,
            mail_port=self.mail_port,
            whatsapp_port=self.whatsapp_port,
            calendar_port=self.calendar_port,
            scanner_port=self.scanner_port,
            pm_port=self.pm_port,
            crm_port=self.crm_port,
            cloud_drive_port=self.cloud_drive_port,
            wiki_port=self.wiki_port,
            inference_port=self.inference_port,
            embedding_port=self.embedding_port,
            router=self.sandwich_router,
            dormant_hydrator=self.dormant_hydrator,
            flywheel=self.learning_flywheel,
            undo_coordinator=self.undo_coordinator,
            external_thread_id_resolver=self.resolve_external_thread_id,
            sender_info_resolver=self._resolve_worker_sender_info,
            overlay_callback=self.record_thread_meta,
            known_users_provider=self.list_known_users,
            clock=self.clock,
            batch_limit=self.settings.worker_batch_limit,
            poll_interval_seconds=self.settings.worker_poll_interval_seconds,
            max_auto_synthesis_threads=self.settings.max_auto_synthesis_threads,
        )
        self.poller_daemon: PollerDaemon = PollerDaemon(
            vault_pool=self.vault_pool,
            inbound_queue=self.inbound_queue,
            cipher=self.cipher,
            mail_port=self.mail_port,
            whatsapp_adapter=(
                self.whatsapp_port
                if isinstance(self.whatsapp_port, WhatsAppAdapter)
                else self.whatsapp_adapter
            ),
            audio_adapter=(
                self.audio_port
                if isinstance(self.audio_port, EphemeralRamAudioAdapter)
                else self.audio_adapter
            ),
            sandbox_origin=sandbox_origin,
            tenant_service=self.tenant_service,
            external_thread_id_resolver=self.resolve_external_thread_id,
            sender_handle_resolver=self._resolve_poller_sender_handle,
            pending_synthesis_sweeper=(
                self.enrichment_worker.sweep_capped_pending_synthesis_for_user
            ),
            priority_limiter=self.priority_limiter,
            known_users_provider=self.list_known_users,
            default_region_code=self.settings.default_region_code,
            clock=self.clock,
            poll_interval_seconds=self.settings.poller_interval_seconds,
        )
        self.maintenance_daemon: MaintenanceDecayDaemon = MaintenanceDecayDaemon(
            vault_pool=self.vault_pool,
            cipher=self.cipher,
            known_users_provider=self.list_known_users,
            local_tz=self.settings.default_timezone,
            target_hour_local=self.settings.nightly_maintenance_hour_local,
            clock=self.clock,
            check_interval_seconds=self.settings.maintenance_check_interval_seconds,
        )
        self.decision_orchestrator: UserDecisionOrchestrator = UserDecisionOrchestrator(
            vault_pool=self.vault_pool,
            tenant_service=self.tenant_service,
            mail_port=self.mail_port,
            whatsapp_port=self.whatsapp_port,
            pm_port=self.pm_port,
            crm_port=self.crm_port,
            calendar_port=self.calendar_port,
            cloud_drive_port=self.cloud_drive_port,
            inference_port=self.inference_port,
            enrichment_worker=self.enrichment_worker,
            undo_coordinator=self.undo_coordinator,
            flywheel=self.learning_flywheel,
            outbox=self._outbox,
            external_thread_id_resolver=self.resolve_external_thread_id,
            sender_info_resolver=self._resolve_decision_sender_info,
            cipher=self.cipher,
            clock=self.clock,
            undo_window_seconds=self.settings.undo_hold_seconds,
        )

    # ========================================================================
    # Thread Metadata Bridge Hooks (wired by `plugin.py` for UI surfaces)
    # ========================================================================

    def attach_surface_bridges(
        self,
        *,
        overlay_listener: Callable[[str, int, str, dict[str, Any]], None] | None = None,
        external_thread_id_lookup: Callable[[str, int, str], str | None] | None = None,
        sender_info_lookup: (
            Callable[[str, int, str], tuple[str, str, RelationshipTier] | None] | None
        ) = None,
        escrow_key_lookup: Callable[[str], str | None] | None = None,
        owner_digest_notifier: Callable[[str, int], Awaitable[int]] | None = None,
    ) -> None:
        """Bind optional Level-5 surface callbacks without importing `surfaces` in `orchestrator`."""
        self._surface_overlay_listener = overlay_listener
        self._external_tid_lookup = external_thread_id_lookup
        self._sender_info_lookup = sender_info_lookup
        self._external_escrow_key_lookup = escrow_key_lookup
        self.poller_daemon.set_owner_digest_notifier(owner_digest_notifier)

    def record_thread_meta(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        meta: dict[str, Any],
    ) -> None:
        key = (tenant_id.strip(), int(user_id), thread_id)
        curr = dict(self._thread_meta.get(key, {}))
        curr.update(meta)
        self._thread_meta[key] = curr
        if self._surface_overlay_listener is not None:
            self._surface_overlay_listener(tenant_id.strip(), int(user_id), thread_id, curr)

    def _try_read_thread_from_vault_disk(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> tuple[str | None, dict[str, Any], tuple[str, str, RelationshipTier] | None]:
        """Read durable `(external_thread_id, overlay_meta, counterparty)` directly from `vault.db` on cold RAM miss."""
        from mail_organizer_v1.storage.repositories import (
            ThreadAndEventRepo,
            VaultProfileAndConsentRepo,
        )

        vault_path = self.vault_pool.resolve_vault_path(tenant_id, user_id)
        if not vault_path.is_file():
            return None, {}, None
        try:
            keys = self.resolve_or_provision_keys(tenant_id, user_id)
        except Exception:
            return None, {}, None
        eng = create_engine(f"sqlite:///{vault_path.as_posix()}", future=True)
        try:
            with Session(eng) as sess:
                thr_repo = ThreadAndEventRepo(
                    sess, self.cipher, keys, clock=self.clock
                )
                thr = thr_repo.get_thread_by_id(thread_id)
                if thr is None:
                    return None, {}, None
                prof_repo = VaultProfileAndConsentRepo(
                    sess, self.cipher, keys, clock=self.clock
                )
                prof = prof_repo.get_user_profile(user_id)
                aliases = prof.self_aliases if prof is not None else ()
                cp = thr_repo.resolve_thread_counterparty(thread_id, aliases)
                cp_tuple = (
                    (cp.primary_handle, cp.display_name, cp.relationship_tier)
                    if cp is not None
                    else None
                )
                return thr.external_thread_id, dict(thr.overlay_meta), cp_tuple
        except Exception:
            return None, {}, None
        finally:
            eng.dispose()

    def resolve_external_thread_id(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> str:
        clean_tid = tenant_id.strip()
        uid = int(user_id)
        stored = self._thread_meta.get((clean_tid, uid, thread_id), {}).get(
            "external_thread_id"
        )
        if isinstance(stored, str) and stored and not stored.startswith("ext:"):
            return stored
        lookup = getattr(self, "_external_tid_lookup", None)
        if callable(lookup):
            res = lookup(clean_tid, uid, thread_id)
            if isinstance(res, str) and res and not res.startswith("ext:"):
                return res
        db_ext, db_meta, _ = self._try_read_thread_from_vault_disk(
            clean_tid, uid, thread_id
        )
        if db_ext:
            self._thread_meta.setdefault((clean_tid, uid, thread_id), {}).update(
                {"external_thread_id": db_ext, **db_meta}
            )
            return db_ext
        if callable(lookup):
            res_fallback = lookup(clean_tid, uid, thread_id)
            if isinstance(res_fallback, str) and res_fallback:
                return res_fallback
        return str(stored) if stored else f"ext:{thread_id}"

    def _resolve_decision_sender_info(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> tuple[str, str, RelationshipTier]:
        clean_tid = tenant_id.strip()
        uid = int(user_id)
        lookup = getattr(self, "_sender_info_lookup", None)
        if callable(lookup):
            res = lookup(clean_tid, uid, thread_id)
            if (
                isinstance(res, tuple)
                and len(res) == 3
                and res[0] not in ("", "counterparty@example.com")
            ):
                return res
        meta = self._thread_meta.get((clean_tid, uid, thread_id), {})
        sh = str(meta.get("sender_handle") or "")
        sn = str(meta.get("sender_display_name") or "")
        rt = meta.get("recipient_tier")
        if sh and sh != "counterparty@example.com":
            tier = (
                rt
                if isinstance(rt, RelationshipTier)
                else (
                    RelationshipTier(str(rt))
                    if isinstance(rt, str)
                    and rt in {m.value for m in RelationshipTier}
                    else RelationshipTier.CLIENT
                )
            )
            return (sh, sn or sh, tier)
        _, db_meta, cp_tuple = self._try_read_thread_from_vault_disk(
            clean_tid, uid, thread_id
        )
        db_sh = str(db_meta.get("sender_handle") or "")
        if db_sh and db_sh != "counterparty@example.com":
            db_sn = str(db_meta.get("sender_display_name") or db_sh)
            db_rt = db_meta.get("recipient_tier")
            db_tier = (
                RelationshipTier(str(db_rt))
                if isinstance(db_rt, str)
                and db_rt in {m.value for m in RelationshipTier}
                else RelationshipTier.CLIENT
            )
            return (db_sh, db_sn, db_tier)
        if cp_tuple is not None:
            return cp_tuple
        if callable(lookup):
            res_fb = lookup(clean_tid, uid, thread_id)
            if isinstance(res_fb, tuple) and len(res_fb) == 3:
                return res_fb
        return ("counterparty@example.com", "Counterparty", RelationshipTier.CLIENT)

    def _resolve_worker_sender_info(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> tuple[str, RelationshipTier]:
        sh, _, tier = self._resolve_decision_sender_info(tenant_id, user_id, thread_id)
        return (sh, tier)

    def _resolve_poller_sender_handle(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> str:
        sh, _, _ = self._resolve_decision_sender_info(tenant_id, user_id, thread_id)
        return sh

    # ========================================================================
    # Engine Binding & User Vault Provisioning Helpers
    # ========================================================================

    def bind_tenant_engine(self, engine: Engine) -> None:
        """Bind a SQLAlchemy `Engine` for Plane B1 shared tables (`on_bind_engine`)."""
        ensure_tenant_shared_schema(engine)
        self._bound_engine = engine
        self._bound_sessionmaker = sessionmaker(bind=engine, expire_on_commit=False)

    @contextmanager
    def _bound_session_cm(self, _tenant_id: str) -> Iterator[Session]:
        assert self._bound_sessionmaker is not None
        sess = self._bound_sessionmaker()
        try:
            yield sess
            sess.commit()
        except Exception:
            sess.rollback()
            raise
        finally:
            sess.close()

    def tenant_session_scope(self, tenant_id: str) -> AbstractContextManager[Session]:
        """Resolve Plane B1 SQLAlchemy session for `tenant_id`."""
        if self._custom_tenant_session_factory is not None:
            return self._custom_tenant_session_factory(tenant_id)
        if self._bound_sessionmaker is not None:
            return self._bound_session_cm(tenant_id)
        return cast(AbstractContextManager[Session], get_tenant_session(tenant_id))

    def _resolve_escrow_private_key(self, tenant_id: str) -> str | None:
        clean_tid = tenant_id.strip()
        if clean_tid in self._escrow_private_keys:
            return self._escrow_private_keys[clean_tid]
        if self._external_escrow_key_lookup is not None:
            ext_k = self._external_escrow_key_lookup(clean_tid)
            if ext_k:
                return ext_k
        return self.settings.escrow_private_key_pem

    def list_known_users(self) -> list[tuple[str, int]]:
        """Return deduplicated `(tenant_id, user_id)` pairs known to the container & vault pool."""
        merged: dict[tuple[str, int], None] = {u: None for u in self._known_users}
        for coord in self.vault_pool.list_known_vault_coords():
            merged[coord] = None
        return list(merged.keys())

    def ensure_user_vault(
        self,
        tenant_id: str,
        user_id: int,
        *,
        privacy_mode: PrivacyMode | None = None,
        escrow_rsa4096_pub: str | bytes | None = None,
        created_at_utc: datetime | None = None,
    ) -> UnlockedVaultKeys:
        """Idempotently provision or unlock `<vaults_root>/<tenant_id>/user_<uid>/vault.db`."""
        clean_tid = tenant_id.strip() or self.settings.default_tenant_id
        uid = int(user_id)
        self._known_users.add((clean_tid, uid))

        existing_reg = self.vault_pool.get_registered_keys(clean_tid, uid)
        if existing_reg is not None and privacy_mode is None:
            return existing_reg

        vault_path = self.vault_pool.resolve_vault_path(clean_tid, uid)
        salt_bytes = self.settings.derive_user_secret_salt(clean_tid, uid)

        if vault_path.is_file() and privacy_mode is None:
            return self.vault_pool.unlock_user_vault(
                tenant_id=clean_tid,
                user_id=uid,
                user_secret_salt_bytes=salt_bytes,
            )

        eff_mode = (
            privacy_mode
            if privacy_mode is not None
            else self.settings.default_privacy_mode
        )
        eff_pub: str | bytes | None = escrow_rsa4096_pub
        if eff_mode == PrivacyMode.MODE_B_AUDITED_CONTINUITY_ESCROW and eff_pub is None:
            if clean_tid in self._escrow_public_keys:
                eff_pub = self._escrow_public_keys[clean_tid]
            else:
                priv_pem, pub_pem = generate_escrow_rsa4096_keypair()
                self._escrow_private_keys[clean_tid] = priv_pem
                self._escrow_public_keys[clean_tid] = pub_pem
                eff_pub = pub_pem

        tpl_bytes: bytes | None = None
        if not vault_path.exists():
            tpl_bytes = get_empty_vault_template_bytes()
            self._fresh_empty_vaults.add((clean_tid, uid))

        return self.vault_pool.provision_user_vault(
            tenant_id=clean_tid,
            user_id=uid,
            privacy_mode=eff_mode,
            user_secret_salt_bytes=salt_bytes,
            created_at_utc=created_at_utc or self.clock.now_utc(),
            escrow_rsa4096_pub=eff_pub,
            template_bytes=tpl_bytes,
        )

    def resolve_or_provision_keys(
        self,
        tenant_id: str,
        user_id: int,
    ) -> UnlockedVaultKeys:
        """Resolve active keys (including `Mode B` restricted handover keys) or provision vault."""
        clean_tid = tenant_id.strip() or self.settings.default_tenant_id
        uid = int(user_id)
        reg = self.vault_pool.get_registered_keys(clean_tid, uid)
        if reg is not None:
            return reg
        return self.ensure_user_vault(clean_tid, uid)

    @classmethod
    def create_sqlite_test_container(
        cls,
        tmp_dir: Any,
        *,
        clock: ClockPort | None = None,
        **overrides: Any,
    ) -> MailOrganizerContainer:
        """Convenience factory creating an isolated SQLite-backed container in `tmp_dir`."""
        root = Path(tmp_dir)
        root.mkdir(parents=True, exist_ok=True)
        b1_db_path = root / "plane_b1_shared.db"
        b1_engine = create_engine(
            f"sqlite:///{b1_db_path.as_posix()}",
            future=True,
            connect_args={"check_same_thread": False},
        )
        cfg = MailOrganizerSettings(
            vaults_root_dir=root / "vaults",
            enable_background_daemons=False,
        )
        overrides.setdefault("inference_port", DeterministicOfflineInferenceAdapter())
        return cls(
            settings=cfg,
            clock=clock,
            tenant_engine=b1_engine,
            **overrides,
        )


__all__ = ["MailOrganizerContainer"]
