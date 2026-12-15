# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Level-3 Drafting package: Cohort-Isolated Bayesian Style, Voice-Gist Composer (`OWNER_WORDS_TALKING_POINTS`),
`CASCADE_TO_TEAM` Composer, Occasion Composer, Multi-Channel Action Splitter & 7-Gate Safety Verifier (`STEP_04C` § 5).
"""

from __future__ import annotations

from mail_organizer_v1.drafting.action_splitter import (
    DraftStaffTaskSpec,
    PmTicketActionSpec,
    SplitActionPlan,
    StaffTaskLike,
    split_composite_actions,
)
from mail_organizer_v1.drafting.bayesian_style import (
    SLANG_OR_CASUAL_MARKERS,
    BayesianCohortStyleProfiler,
    ResolvedStyleProfile,
    StyleSufficientStats,
    compute_word_length_band,
    contains_casual_or_slang_markers,
    count_prose_words,
    domain_of,
    extract_message_style_features,
    format_greeting_line,
    is_within_word_length_band,
    proc_c06_style_profiler,
    select_dominant_recipient_tier,
)
from mail_organizer_v1.drafting.cascade_composer import (
    CascadeDraftOutcome,
    CascadeReworderLlmSchema,
    CascadeSubTaskSpec,
    SubTaskLike,
    compose_team_cascade_draft,
    extract_auto_confidential_spans,
)
from mail_organizer_v1.drafting.occasion_composer import (
    OccasionComposeOutcome,
    compose_occasion_note,
)
from mail_organizer_v1.drafting.safety_verifier import (
    FORBIDDEN_AI_CLICHES,
    BccConfidentialityViolationError,
    SafetyVerificationReport,
    are_all_external_recipients_preexisting,
    extract_cloud_drive_urls,
    proc_c07_verify_safety,
    verify_outbound_draft_safety,
)
from mail_organizer_v1.drafting.voice_gist_composer import (
    FULL_POLISHED_DRAFT,
    VoiceGistComposeOutcome,
    build_pills_from_spoken_gist,
    compose_voice_gist_draft,
    requires_owner_words_talking_points,
)

__all__ = [
    # PROC-C06 Bayesian Cohort-Isolated Style
    "SLANG_OR_CASUAL_MARKERS",
    "StyleSufficientStats",
    "ResolvedStyleProfile",
    "BayesianCohortStyleProfiler",
    "domain_of",
    "count_prose_words",
    "contains_casual_or_slang_markers",
    "compute_word_length_band",
    "is_within_word_length_band",
    "select_dominant_recipient_tier",
    "extract_message_style_features",
    "format_greeting_line",
    "proc_c06_style_profiler",
    # PROC-C06 Voice Gist Composer & OWNER_WORDS_TALKING_POINTS
    "FULL_POLISHED_DRAFT",
    "VoiceGistComposeOutcome",
    "requires_owner_words_talking_points",
    "build_pills_from_spoken_gist",
    "compose_voice_gist_draft",
    # Managerial CASCADE_TO_TEAM Composer
    "SubTaskLike",
    "CascadeSubTaskSpec",
    "CascadeReworderLlmSchema",
    "CascadeDraftOutcome",
    "extract_auto_confidential_spans",
    "compose_team_cascade_draft",
    # Occasion & Milestone Note Composer
    "OccasionComposeOutcome",
    "compose_occasion_note",
    # Multi-Recipient / Multi-Channel Action Splitter
    "StaffTaskLike",
    "DraftStaffTaskSpec",
    "PmTicketActionSpec",
    "SplitActionPlan",
    "split_composite_actions",
    # PROC-C07 7-Gate Outbound Safety Verifier
    "BccConfidentialityViolationError",
    "FORBIDDEN_AI_CLICHES",
    "SafetyVerificationReport",
    "are_all_external_recipients_preexisting",
    "extract_cloud_drive_urls",
    "verify_outbound_draft_safety",
    "proc_c07_verify_safety",
]
