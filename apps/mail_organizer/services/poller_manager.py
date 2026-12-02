# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""`ops_control_plane` `/ops/daemons` compatibility bridge to V2 `MailOrganizerApplication`.

`ops_control_plane/super_admin/routes.py` imports:
`from apps.mail_organizer.services.poller_manager import MailPollerManager`
and calls `get_instance()`, `get_status()`, `start()`, `stop()`, `toggle()`,
and `mgr._worker.poll_interval`.

This PEP-420-safe namespace bridge delegates those lifecycle calls directly to
the active `mail_organizer_v1.plugin.MailOrganizerApplication` cartridge without
any modification to `release100-core`.
"""

from __future__ import annotations

from pathlib import Path
import threading
from typing import Any

from mail_organizer_v1.plugin import MailOrganizerApplication


def _resolve_active_mail_app() -> MailOrganizerApplication | None:
    """Resolve the live `MailOrganizerApplication` registered in the host process."""
    active = MailOrganizerApplication.get_active_instance()
    if active is not None:
        return active
    try:
        from core_platform.main import plugin_loader

        candidate = plugin_loader.get_all_applications().get("mail_organizer")
        if isinstance(candidate, MailOrganizerApplication):
            return candidate
    except Exception:
        pass
    return None


class _PollerWorkerTelemetryView:
    """Read-only `_worker` view satisfying `mgr._worker.poll_interval` in `/ops/daemons`."""

    def __init__(self, manager: "MailPollerManager") -> None:
        self._manager = manager

    @property
    def poll_interval(self) -> int:
        app = _resolve_active_mail_app()
        if app is not None:
            return max(1, int(round(app.container.poller_daemon.poll_interval_seconds)))
        return self._manager._fallback_interval_seconds

    @property
    def cycles_completed(self) -> int:
        status = self._manager.get_status()
        return int(status.get("cycles_completed", 0))

    @property
    def emails_processed(self) -> int:
        status = self._manager.get_status()
        return int(status.get("emails_processed", 0))


class MailPollerManager:
    """Singleton bridge exposing V2 `PollerDaemon` & `AsyncEnrichmentWorker` to `/ops/daemons`."""

    _instance: "MailPollerManager | None" = None
    _lock = threading.RLock()

    def __init__(self, root_dir: Path | None = None) -> None:
        self.root_dir: Path = root_dir if root_dir is not None else Path(".")
        self._fallback_interval_seconds: int = 30
        self._fallback_running: bool = False
        self._worker: _PollerWorkerTelemetryView = _PollerWorkerTelemetryView(self)

    @classmethod
    def get_instance(cls, root_dir: Path | None = None) -> "MailPollerManager":
        """Thread-safe singleton accessor."""
        with cls._lock:
            if cls._instance is None:
                cls._instance = cls(root_dir=root_dir)
            return cls._instance

    @classmethod
    def reset_instance(cls) -> None:
        """Stop and clear singleton reference for deterministic test isolation."""
        with cls._lock:
            if cls._instance is not None:
                cls._instance.stop()
                cls._instance = None

    def is_running(self) -> bool:
        """Return True when V2 background poller & enrichment tasks are active."""
        app = _resolve_active_mail_app()
        if app is not None:
            return app.get_poller_status() == "RUNNING"
        return self._fallback_running

    def start(self, poll_interval_seconds: int | None = None) -> bool:
        """Start V2 background poller & enrichment tasks on the active event loop."""
        with self._lock:
            app = _resolve_active_mail_app()
            if poll_interval_seconds is not None and poll_interval_seconds > 0:
                self._fallback_interval_seconds = int(poll_interval_seconds)
                if app is not None:
                    app.container.poller_daemon.set_poll_interval_seconds(
                        float(poll_interval_seconds)
                    )
            if app is not None:
                return app.start_poller(force=True)
            self._fallback_running = True
            return True

    def stop(self, timeout: float = 3.0) -> bool:
        """Stop V2 background poller & enrichment tasks cleanly (0 zombies)."""
        _ = timeout
        with self._lock:
            app = _resolve_active_mail_app()
            self._fallback_running = False
            if app is not None:
                return app.stop_poller(manual=True)
            return True

    def toggle(self) -> bool:
        """Toggle V2 background poller state and return the new running boolean."""
        with self._lock:
            app = _resolve_active_mail_app()
            if app is not None:
                now_running, _msg = app.toggle_poller(force=True)
                return now_running
            self._fallback_running = not self._fallback_running
            return self._fallback_running

    def get_status(self) -> dict[str, Any]:
        """Return live telemetry dictionary expected by `ops_control_plane` `/ops/daemons`."""
        app = _resolve_active_mail_app()
        if app is not None:
            return app.get_poller_telemetry()
        return {
            "is_running": self._fallback_running,
            "status": "RUNNING" if self._fallback_running else "STOPPED",
            "cycles_completed": 0,
            "emails_processed": 0,
            "sentinel_active": False,
            "poll_interval_seconds": self._fallback_interval_seconds,
        }

    async def poll_user_now(self, user_id: int, tenant_id: str) -> dict[str, Any]:
        """Execute an immediate on-demand poll + enrichment drain for `(tenant_id, user_id)`."""
        app = _resolve_active_mail_app()
        if app is None:
            return {"polled": False, "reason": "mail_organizer_not_loaded"}
        poll_res = await app.container.poller_daemon.poll_user_once(tenant_id, int(user_id))
        drained = await app.container.enrichment_worker.drain_user_queue(
            tenant_id, int(user_id)
        )
        return {
            "polled": True,
            "poll": poll_res,
            "drained_jobs": len(drained),
        }


__all__ = ["MailPollerManager"]
