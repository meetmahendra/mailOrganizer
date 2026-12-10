# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Level-5 Thin Orchestrator Package (`STEP_06` § 2).

Exports the dependency container, async enrichment worker, poller daemon,
nightly `02:00` maintenance decay daemon, undo-hold & outbox transmitter
coordinators, 3-engine learning flywheel, and user decision orchestrator.
"""

from __future__ import annotations

from mail_organizer_v1.orchestrator.async_enrichment_worker import AsyncEnrichmentWorker
from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
from mail_organizer_v1.orchestrator.decision_orchestrator import UserDecisionOrchestrator
from mail_organizer_v1.orchestrator.learning_flywheel import (
    DEFAULT_CONTRASTIVE_PROFILE_ID,
    MAX_CONTRASTIVE_EXEMPLARS,
    LearningFlywheel,
)
from mail_organizer_v1.orchestrator.maintenance_daemon import MaintenanceDecayDaemon
from mail_organizer_v1.orchestrator.omnichannel_synthesis_service import (
    OmnichannelSynthesisService,
)
from mail_organizer_v1.orchestrator.poller_daemon import PollerDaemon
from mail_organizer_v1.orchestrator.situation_reconciler import (
    DeterministicSituationReconciler,
)
from mail_organizer_v1.orchestrator.staff_chase_correlator import (
    StaffChaseReplyCorrelator,
)
from mail_organizer_v1.orchestrator.undo_hold_coordinator import (
    APP_ID,
    OutboxTransmitterDispatcher,
    UndoHoldCoordinator,
)

__all__ = [
    "APP_ID",
    "DEFAULT_CONTRASTIVE_PROFILE_ID",
    "MAX_CONTRASTIVE_EXEMPLARS",
    "AsyncEnrichmentWorker",
    "DeterministicSituationReconciler",
    "LearningFlywheel",
    "MailOrganizerContainer",
    "MaintenanceDecayDaemon",
    "OmnichannelSynthesisService",
    "OutboxTransmitterDispatcher",
    "PollerDaemon",
    "StaffChaseReplyCorrelator",
    "UndoHoldCoordinator",
    "UserDecisionOrchestrator",
]
