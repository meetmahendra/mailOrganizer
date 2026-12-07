# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""`MailOrganizerApplication` Cartridge Plugin for `release100-core v3.0.32` (`STEP_06` § 1).

Registered at `[project.entry-points."release100.cartridges"]`:
`mail_organizer = "mail_organizer_v1.plugin:MailOrganizerApplication"`.

Root cartridge composition layer uniting Level-5 `orchestrator/` and Level-5 `surfaces/`
without any peer-to-peer Level-5 cross-imports.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
import json
import logging
from pathlib import Path
import sys
from typing import Any, ClassVar

from fastapi import APIRouter, Request, Response
from fastapi.responses import RedirectResponse
from sqlalchemy import Engine

from core_platform.app.outbox.queue import PlatformOutboxQueue, get_platform_outbox
from core_platform.app.plugin_engine.base_plugin import BaseApplication
from core_platform.app.ui.contracts import NavItem, StatusInfo

from mail_organizer_v1 import __version__
from mail_organizer_v1.adapters.whatsapp_adapter import WhatsAppAdapter
from mail_organizer_v1.config import MailOrganizerSettings, get_mail_organizer_settings
from mail_organizer_v1.contracts.clock import ClockPort
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    EventDirection,
    ExternalProviderKey,
    OAuthHealthStatus,
    PrivacyMode,
    QueueJobKind,
    RelationshipTier,
)
from mail_organizer_v1.contracts.envelopes import RawIngressEnvelope
from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys
from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
from mail_organizer_v1.storage.repositories import (
    DraftAndChaseRepo,
    VaultProfileAndConsentRepo,
    canonicalize_handle,
)
from mail_organizer_v1.storage.tenant_models import TenantSharedBase
from mail_organizer_v1.surfaces.connector_routes import (
    ConnectorHubSurfaceService,
    create_connector_router,
)
from mail_organizer_v1.surfaces.cqrs_mcp_tools import (
    CqrsMcpToolServer,
    build_cqrs_mcp_tools,
)
from mail_organizer_v1.surfaces.desktop_and_admin_routes import (
    ADMIN_APP_PREFIX,
    DesktopAndAdminSurfaceService,
    create_desktop_and_admin_router,
)
from mail_organizer_v1.surfaces.mobile_card_routes import (
    MobileCardSurfaceService,
    ThreadCardOverlayMeta,
    create_mobile_card_router,
    ensure_mail_organizer_locales_loaded,
)
from mail_organizer_v1.surfaces.vocal_brief_surface import (
    VocalBriefSurfaceService,
    create_vocal_brief_router,
)
from mail_organizer_v1.surfaces.whatsapp_surface import (
    WhatsAppSurfaceService,
    create_whatsapp_and_webhook_router,
)

logger = logging.getLogger("mail_organizer_v1.plugin")


def _ensure_compat_apps_namespace_path() -> None:
    """Ensure `apps.mail_organizer` resolves to this V2 distribution even alongside editable monorepos."""
    compat_apps_dir = Path(__file__).resolve().parents[1] / "apps"
    if not (compat_apps_dir / "mail_organizer").is_dir():
        return
    try:
        import apps as apps_pkg
    except ImportError:
        return
    pkg_path = getattr(apps_pkg, "__path__", None)
    target = str(compat_apps_dir)
    if pkg_path is not None and target not in pkg_path:
        pkg_path.insert(0, target)
        for mod_key in [
            k
            for k in list(sys.modules)
            if k == "apps.mail_organizer" or k.startswith("apps.mail_organizer.")
        ]:
            existing_file = getattr(sys.modules.get(mod_key), "__file__", None) or ""
            if target not in existing_file:
                sys.modules.pop(mod_key, None)


class _MailOrganizerWhatsAppDispatchBridge:
    """Host `whatsapp_router.py` bridge exposing `async dispatch(msg, context) -> str`."""

    def __init__(self, container: MailOrganizerContainer) -> None:
        self._container = container

    async def dispatch(
        self,
        msg: Mapping[str, Any],
        context: Mapping[str, Any] | None = None,
    ) -> str:
        ctx = context or {}
        tenant_id = str(
            ctx.get("tenant_id") or self._container.settings.default_tenant_id
        ).strip()
        user_id = int(ctx.get("user_id") or 1)
        sender_phone = str(
            ctx.get("sender_phone") or msg.get("from") or "+910000000000"
        ).strip()
        msg_id = str(
            msg.get("id")
            or f"wa_host_{int(self._container.clock.now_utc().timestamp())}"
        )

        text_body = ""
        if isinstance(msg.get("text"), Mapping):
            text_body = str(msg["text"].get("body") or "")
        elif isinstance(msg.get("body"), str):
            text_body = str(msg["body"])

        self._container.ensure_user_vault(tenant_id, user_id)
        now_utc = self._container.clock.now_utc()
        env = RawIngressEnvelope(
            tenant_id=tenant_id,
            user_id=user_id,
            channel=ChannelKind.WHATSAPP,
            external_msg_id=msg_id,
            external_thread_id=f"wa:{canonicalize_handle(sender_phone)}",
            direction=EventDirection.INBOUND,
            sender_handle=sender_phone,
            sender_display_name=str(ctx.get("sender_name") or sender_phone),
            to_handles=(),
            cc_handles=(),
            bcc_detected=False,
            headers_map={"X-Host-Bridge": "whatsapp_router"},
            spf_dkim_status="META_WEBHOOK_VERIFIED",
            subject="WhatsApp Message",
            body_text=text_body,
            occurred_at_utc=now_utc,
        )
        await self._container.inbound_queue.enqueue_idempotent(
            tenant_id,
            user_id,
            QueueJobKind.WA_INBOUND,
            f"wa_bridge:{msg_id}",
            json.dumps(env.model_dump(mode="json"), separators=(",", ":")),
        )
        return "Queued for Mail Organizer triage."


class MailOrganizerApplication(BaseApplication):  # type: ignore[misc]
    """Option-B Sovereign Omnichannel Mail Organizer Cartridge (`app_id = 'mail_organizer'`)."""

    app_id: str = "mail_organizer"
    name: str = "AI Email & Omnichannel Organizer"
    version: str = __version__
    description: str = (
        "Sovereign omnichannel communication, bi-temporal commitment ledger, "
        "1-Tap staff chase & safety-gated reply cartridge."
    )
    required_roles: list[str] = [
        "inbox_owner",
        "team_manager",
        "tenant_admin",
        "continuity_auditor",
    ]
    supported_channels: list[str] = [
        "email",
        "whatsapp",
        "web_kiosk",
        "mcp_agent",
    ]
    config_schema: type[MailOrganizerSettings] = MailOrganizerSettings
    keywords: list[str] = [
        "email",
        "inbox",
        "mail",
        "triage",
        "draft",
        "reply",
        "commitment",
        "briefing",
        "chase",
    ]
    dashboard_url: str = "/admin/apps/mail-organizer/workspace"
    has_poller: bool = True
    _active_instance: ClassVar["MailOrganizerApplication | None"] = None

    @classmethod
    def get_active_instance(cls) -> "MailOrganizerApplication | None":
        return cls._active_instance

    def __init__(
        self,
        *,
        container: MailOrganizerContainer | None = None,
        settings: MailOrganizerSettings | None = None,
        clock: ClockPort | None = None,
        engine: Engine | None = None,
        outbox: PlatformOutboxQueue | None = None,
    ) -> None:
        eff_settings = settings if settings is not None else get_mail_organizer_settings()
        self._outbox_override = outbox
        self._container: MailOrganizerContainer = (
            container
            if container is not None
            else MailOrganizerContainer(
                settings=eff_settings,
                clock=clock,
                tenant_engine=engine,
                outbox=outbox,
            )
        )
        if engine is not None and container is not None:
            self._container.bind_tenant_engine(engine)

        # ── Assemble Level-5 Surfaces on top of MailOrganizerContainer ────────
        c = self._container
        self.card_service: MobileCardSurfaceService = MobileCardSurfaceService(
            vault_port=c.vault_pool,
            cipher=c.cipher,
            keys_resolver=c.resolve_or_provision_keys,
            mail_port=c.mail_port,
            cloud_drive_port=c.cloud_drive_port,
            whatsapp_port=c.whatsapp_port,
            calendar_port=c.calendar_port,
            inference_port=c.inference_port,
            on_demand_synthesizer=(
                c.enrichment_worker.synthesize_thread_with_omnichannel_context
            ),
            corroboration_backfiller=(
                c.enrichment_worker.ensure_corroboration_atoms_fresh
            ),
            outbox=c._outbox,
            audit_engine=c._audit_engine,
            clock=c.clock,
            jwt_secret=c._jwt_secret,
            undo_window_seconds=c.settings.undo_hold_seconds,
        )
        self.desktop_service: DesktopAndAdminSurfaceService = (
            DesktopAndAdminSurfaceService(
                card_service=self.card_service,
                tenant_service=c.tenant_service,
                org_import_adapter=c.org_import_adapter,
                inbound_queue=c.inbound_queue,
                mail_port=c.mail_port,
                whatsapp_port=c.whatsapp_port,
                pm_port=c.pm_port,
                crm_port=c.crm_port,
                calendar_port=c.calendar_port,
                cloud_drive_port=c.cloud_drive_port,
                scanner_port=c.scanner_port,
                inference_port=c.inference_port,
                vault_port=c.vault_pool,
                cipher=c.cipher,
                tenant_session_factory=c.tenant_session_scope,
                outbox=c._outbox,
                audit_engine=c._audit_engine,
                clock=c.clock,
                platform_master_key_bytes=c.master_key_bytes,
                jwt_secret=c._jwt_secret,
            )
        )
        self.connector_service: ConnectorHubSurfaceService = ConnectorHubSurfaceService(
            desktop_service=self.desktop_service,
            oauth_broker=c.oauth_broker,
            vault_port=c.vault_pool,
            http_client=c._http_client,
            default_webhook_secret=c.settings.ext_webhook_secret,
            redirect_base_url=(
                f"{c.settings.orchestrator_public_base_url}/integrations/mail-organizer/oauth"
            ),
            clock=c.clock,
        )
        self.vocal_service: VocalBriefSurfaceService = VocalBriefSurfaceService(
            card_service=self.card_service,
            audio_port=c.audio_port,
            clock=c.clock,
            jwt_secret=c._jwt_secret,
        )
        self.whatsapp_surface: WhatsAppSurfaceService = WhatsAppSurfaceService(
            card_service=self.card_service,
            inbound_queue=c.inbound_queue,
            whatsapp_adapter=(
                c.whatsapp_port
                if isinstance(c.whatsapp_port, WhatsAppAdapter)
                else c.whatsapp_adapter
            ),
            audio_port=c.audio_port,
            inference_port=c.inference_port,
            meta_verify_token=c.settings.meta_verify_token,
            meta_app_secret=c.settings.meta_app_secret,
            transcript_webhook_secret=c.settings.transcript_webhook_secret,
            jwt_secret=c._jwt_secret,
            base_url=c.settings.orchestrator_public_base_url,
            clock=c.clock,
        )
        self.mcp_server: CqrsMcpToolServer = CqrsMcpToolServer(
            desktop_service=self.desktop_service,
            outbox=c._outbox,
            audit_engine=c._audit_engine,
            approval_secret=c._jwt_secret,
        )

        # Bridge overlay metadata between orchestrator daemons and MobileCardSurfaceService
        def _sync_overlay(
            tid: str, uid: int, thr_id: str, meta: dict[str, Any]
        ) -> None:
            curr_ov = self.card_service.get_thread_overlay(tid, uid, thr_id)
            if "external_thread_id" in meta:
                curr_ov.external_thread_id = str(meta["external_thread_id"])
            if "sender_handle" in meta:
                curr_ov.sender_handle = str(meta["sender_handle"])
            if "sender_display_name" in meta:
                curr_ov.sender_display_name = str(meta["sender_display_name"])
            if isinstance(meta.get("recipient_tier"), RelationshipTier):
                curr_ov.recipient_tier = meta["recipient_tier"]
            if "contested_slot_keys" in meta:
                curr_ov.contested_slot_keys = tuple(meta["contested_slot_keys"])
            if "gap_items" in meta:
                curr_ov.gap_items = tuple(meta["gap_items"])
            if "revocation_checklist" in meta:
                curr_ov.revocation_checklist = meta["revocation_checklist"]
            if "crm_context_strip" in meta:
                curr_ov.crm_context_strip = meta["crm_context_strip"]
            if "attachment_vault_ids" in meta:
                curr_ov.attachment_vault_ids = meta["attachment_vault_ids"]
            if "sender_asks" in meta:
                curr_ov.sender_asks = meta["sender_asks"]
            if "tone_flag" in meta:
                curr_ov.tone_flag = str(meta["tone_flag"])
            if "event_occurred_at_utc" in meta:
                curr_ov.event_occurred_at_utc = meta["event_occurred_at_utc"]
            if "explicit_amount_mismatch_hold" in meta:
                curr_ov.explicit_amount_mismatch_hold = bool(
                    meta["explicit_amount_mismatch_hold"]
                )
            if "amount_mismatch_summary" in meta:
                curr_ov.amount_mismatch_summary = str(meta["amount_mismatch_summary"])
            self.card_service.set_thread_overlay(
                tid, uid, thr_id, curr_ov if isinstance(curr_ov, ThreadCardOverlayMeta) else curr_ov
            )

        c.attach_surface_bridges(
            overlay_listener=_sync_overlay,
            external_thread_id_lookup=lambda tid, uid, thr_id: (
                self.card_service.get_thread_overlay(tid, uid, thr_id).external_thread_id
            ),
            sender_info_lookup=lambda tid, uid, thr_id: (
                self.card_service.get_thread_overlay(tid, uid, thr_id).sender_handle,
                self.card_service.get_thread_overlay(tid, uid, thr_id).sender_display_name,
                self.card_service.get_thread_overlay(tid, uid, thr_id).recipient_tier,
            ),
            escrow_key_lookup=lambda tid: self.desktop_service._escrow_private_keys.get(tid),
        )

        self._ui_router: APIRouter | None = None
        self._wa_bridge = _MailOrganizerWhatsAppDispatchBridge(self._container)
        self._bg_tasks: list[asyncio.Task[Any]] = []
        self._startup_reaper_task: asyncio.Task[Any] | None = None
        self._poller_active: bool = False
        self._manual_stop_requested: bool = False
        type(self)._active_instance = self
        _ensure_compat_apps_namespace_path()

    @property
    def container(self) -> MailOrganizerContainer:
        return self._container

    # ── Required Abstract Hooks ───────────────────────────────────────────────

    def get_workflow(self) -> Any:
        """Return `UserDecisionOrchestrator` exposing `async execute(payload, context=None)`."""
        return self._container.decision_orchestrator

    def get_ui_router(self) -> APIRouter:
        """Assemble & return the complete FastAPI `APIRouter` across all 5 Pass-5A/5B surfaces."""
        if self._ui_router is not None:
            return self._ui_router

        ensure_mail_organizer_locales_loaded()
        combined = APIRouter()

        @combined.get(f"{ADMIN_APP_PREFIX}", include_in_schema=False)
        @combined.get(f"{ADMIN_APP_PREFIX}/dashboard", include_in_schema=False)
        async def _redirect_root_to_workspace() -> RedirectResponse:
            return RedirectResponse(url=self.dashboard_url, status_code=302)

        combined.include_router(
            create_desktop_and_admin_router(self.desktop_service)
        )
        combined.include_router(
            create_connector_router(self.connector_service)
        )
        combined.include_router(
            create_mobile_card_router(self.card_service)
        )
        combined.include_router(
            create_vocal_brief_router(self.vocal_service)
        )
        combined.include_router(
            create_whatsapp_and_webhook_router(self.whatsapp_surface)
        )

        self._ui_router = combined
        return combined

    # ── Unified UI, DB Metadata, Convenience Routes & MCP Hooks ───────────────

    def get_ui_nav(self) -> list[NavItem]:
        """Return catalog-keyed sidebar navigation entries gated by `entitlements.json` actions."""
        return [
            NavItem(
                label_key="apps.mail_organizer.app.nav_workspace",
                path="/admin/apps/mail-organizer/workspace",
                required_action="mail:inbox:read",
            ),
            NavItem(
                label_key="apps.mail_organizer.app.nav_connectors",
                path="/admin/apps/mail-organizer/connectors",
                required_action="mail:connectors:manage",
            ),
            NavItem(
                label_key="apps.mail_organizer.app.nav_admin_console",
                path="/admin/apps/mail-organizer/admin-console",
                required_action="mail:admin:telemetry_read",
            ),
        ]

    def get_ui_statuses(self) -> dict[str, StatusInfo]:
        return {}

    def get_metadata(self) -> Any:
        """Return `TenantSharedBase.metadata` (`6` Plane B1 tables) for Core DB & Alembic."""
        return TenantSharedBase.metadata

    def on_bind_engine(self, engine: Any) -> None:
        """Bind Plane B1 SQLAlchemy `Engine` and initialize the `6` shared tables idempotently."""
        if isinstance(engine, Engine):
            self._container.bind_tenant_engine(engine)

    def get_mcp_tools(self) -> list[dict[str, Any]]:
        """Return the exact `11` CQRS-tiered MCP tool descriptors (`READ`/`STAGE`/`APPROVE`)."""
        return build_cqrs_mcp_tools(self.mcp_server)

    def get_convenience_routes(self) -> list[tuple[str, str, Any]]:
        """Expose root shortcut `/mail-organizer` redirecting to `/admin/apps/mail-organizer/workspace`."""

        async def _shortcut_redirect(_request: Request) -> Response:
            return RedirectResponse(url=self.dashboard_url, status_code=302)

        return [("GET", "/mail-organizer", _shortcut_redirect)]

    # ── WhatsApp Multiplexer & Outbox Synchronizer Hooks ──────────────────────

    def get_whatsapp_handler(self) -> Any:
        return self._wa_bridge

    def has_active_session(self, sender_id: str) -> bool:
        """Return True if any unlocked vault has an open `WHATSAPP` `O1` chase for `sender_id`."""
        canon = canonicalize_handle(sender_id)
        if not canon:
            return False
        for tid, uid in self._container.list_known_users():
            entry = self._container.vault_pool.get_active_entry(tid, uid)
            if entry is None or entry.unlocked_keys is None:
                continue
            sess = entry.session_factory()
            try:
                repo = DraftAndChaseRepo(
                    sess,
                    self._container.cipher,
                    entry.unlocked_keys,
                    clock=self._container.clock,
                )
                chases = repo.find_open_chase_by_thread_or_handle(staff_handle=canon)
                if chases:
                    return True
            except Exception:
                continue
            finally:
                sess.close()
        return False

    def get_outbox_transmitter(self) -> Callable[..., Any]:
        """Return async `(target, payload) -> (bool, str)` callable for `OutboxSynchronizer`."""

        async def _transmitter(target: str, payload: Mapping[str, Any]) -> tuple[bool, str]:
            return await self._container.outbox_dispatcher.transmit(target, payload)

        return _transmitter

    def get_pending_outbox_count(self) -> int:
        """Return count of unsynced `mail_organizer` records in `PlatformOutboxQueue`."""
        outbox = (
            self._outbox_override
            if self._outbox_override is not None
            else (
                self._container._outbox
                if self._container._outbox is not None
                else get_platform_outbox()
            )
        )
        pending = outbox.get_pending(app_id=self.app_id, limit=500)
        return len(pending)

    # ── Account Linking, Background Daemons, Startup & `< 1.0s` Shutdown ──────

    async def on_account_linked(
        self,
        user_id: int,
        provider: str,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Provision `u_{uid}/vault.db`, store optional OAuth details & enqueue `BOOTSTRAP` (`< 50ms`)."""
        info = details or {}
        tenant_id = str(
            info.get("tenant_id") or self._container.settings.default_tenant_id
        ).strip()
        raw_mode = info.get("privacy_mode")
        privacy_mode = (
            PrivacyMode(str(raw_mode))
            if isinstance(raw_mode, str) and raw_mode.strip()
            else None
        )

        keys: UnlockedVaultKeys = self._container.ensure_user_vault(
            tenant_id,
            int(user_id),
            privacy_mode=privacy_mode,
        )

        access_token = info.get("access_token")
        refresh_token = info.get("refresh_token")
        email_addr = str(info.get("email") or "").strip().lower()
        if access_token or refresh_token:
            try:
                prv_enum = ExternalProviderKey(provider.strip().lower())
            except ValueError:
                prv_enum = ExternalProviderKey.GOOGLE_DRIVE
            async with self._container.vault_pool.acquire_user_session(
                tenant_id, int(user_id), write=True
            ) as handle:
                prof_repo = VaultProfileAndConsentRepo(
                    handle.session,
                    self._container.cipher,
                    keys,
                    clock=self._container.clock,
                )
                prof_repo.upsert_user_connector_account(
                    provider_key=prv_enum,
                    account_label=email_addr or f"user_{user_id}",
                    oauth_tokens={
                        k: str(v)
                        for k, v in (
                            ("access_token", access_token),
                            ("refresh_token", refresh_token),
                        )
                        if v is not None
                    },
                    granted_scopes=tuple(
                        str(s) for s in info.get("scopes", ("gmail.modify",))
                    ),
                    status=OAuthHealthStatus.LINKED,
                )

        bootstrap_payload = json.dumps(
            {
                "provider": provider.strip().lower() or "google",
                "email": email_addr,
                "owner_title": str(info.get("owner_title") or "Account Owner"),
                "linked_at_utc": self._container.clock.now_utc().isoformat(),
            },
            separators=(",", ":"),
        )
        await self._container.inbound_queue.enqueue_idempotent(
            tenant_id,
            int(user_id),
            QueueJobKind.BOOTSTRAP,
            f"account_linked_bootstrap:{tenant_id}:{int(user_id)}:{provider.strip().lower()}",
            bootstrap_payload,
            priority=1,
        )

    def get_poller_status(self) -> str | None:
        if not self.has_poller:
            return None
        return "RUNNING" if self._poller_active else "STOPPED"

    def get_poller_telemetry(self) -> dict[str, Any]:
        """Return live V2 poller & enrichment telemetry for `/ops/daemons`."""
        self._prune_finished_tasks()
        running = bool(self._poller_active)
        interval_sec = max(
            1, int(round(self._container.poller_daemon.poll_interval_seconds))
        )
        processed = (
            self._container.enrichment_worker.jobs_processed
            + self._container.poller_daemon.enqueued_deltas_total
        )
        return {
            "is_running": running,
            "status": "RUNNING" if running else "STOPPED",
            "cycles_completed": self._container.poller_daemon.cycles_completed,
            "emails_processed": processed,
            "sentinel_active": bool(self._manual_stop_requested and not running),
            "poll_interval_seconds": interval_sec,
        }

    def start_poller(self, *, force: bool = False) -> bool:
        """Start background worker, poller, undo-hold sweeper & `02:00` maintenance tasks."""
        self._prune_finished_tasks()
        self._manual_stop_requested = False
        if self._poller_active and self._bg_tasks:
            return True
        self._poller_active = True
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        if (
            loop is not None
            and (self._container.settings.enable_background_daemons or force)
            and not self._bg_tasks
        ):
            self._bg_tasks.extend(
                [
                    loop.create_task(
                        self._container.enrichment_worker.run(),
                        name="mo2_async_enrichment_worker",
                    ),
                    loop.create_task(
                        self._container.poller_daemon.run(),
                        name="mo2_poller_daemon",
                    ),
                    loop.create_task(
                        self._container.undo_coordinator.run(),
                        name="mo2_undo_hold_coordinator",
                    ),
                    loop.create_task(
                        self._container.maintenance_daemon.run(),
                        name="mo2_maintenance_decay_daemon",
                    ),
                ]
            )
        return True

    def stop_poller(self, *, manual: bool = False) -> bool:
        """Signal all background tasks to halt."""
        self._poller_active = False
        if manual:
            self._manual_stop_requested = True
        self._container.enrichment_worker.stop()
        self._container.poller_daemon.stop()
        self._container.undo_coordinator.stop()
        self._container.maintenance_daemon.stop()
        for task in self._bg_tasks:
            if not task.done():
                task.cancel()
        self._bg_tasks.clear()
        return True

    def toggle_poller(self, *, force: bool = False) -> tuple[bool, str]:
        if self._poller_active:
            self.stop_poller(manual=force)
            return False, "Mail Organizer background poller and enrichment daemons stopped."
        self.start_poller(force=force)
        return True, "Mail Organizer background poller and enrichment daemons started."

    def _prune_finished_tasks(self) -> None:
        self._bg_tasks = [t for t in self._bg_tasks if not t.done()]

    async def _reap_all_expired_leases(self) -> int:
        now_utc = self._container.clock.now_utc()
        reaped = await self._container.inbound_queue.reap_expired_leases(now_utc)
        return reaped

    def on_startup(self) -> None:
        """Synchronous host startup hook: loads locales, reaps expired leases & starts daemons."""
        ensure_mail_organizer_locales_loaded()
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        if loop is not None:
            self._startup_reaper_task = loop.create_task(
                self._reap_all_expired_leases(),
                name="mo2_startup_lease_reaper",
            )
        else:
            try:
                asyncio.run(self._reap_all_expired_leases())
            except Exception as exc:
                logger.debug("[MailOrganizerApplication] Sync lease reap skipped: %s", exc)

        if self._container.settings.enable_background_daemons:
            self.start_poller()

    def on_shutdown(self) -> None:
        """Synchronous host shutdown hook (`< 1.0s`): stops daemons & zeroes all vault RAM."""
        self.stop_poller()
        pool = self._container.vault_pool
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        if loop is None:
            asyncio.run(pool.close_all_and_zero_ram())
            return

        if not pool._pool_lock.locked():
            entries = list(pool._handles.values())
            pool._handles.clear()
            for entry in entries:
                pool._close_and_zero_entry(entry)
            regs = list(pool._registered_keys.values())
            pool._registered_keys.clear()
            for reg in regs:
                reg.zero()
        else:
            loop.create_task(
                pool.close_all_and_zero_ram(),
                name="mo2_shutdown_zero_ram",
            )


__all__ = ["MailOrganizerApplication"]
