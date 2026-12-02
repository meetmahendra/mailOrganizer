# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Host-level service compatibility shims for `ops_control_plane` (`/ops/daemons`)."""

from __future__ import annotations

from apps.mail_organizer.services.poller_manager import MailPollerManager

__all__ = ["MailPollerManager"]
