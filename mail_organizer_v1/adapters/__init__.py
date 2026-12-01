# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Level-4 Omnichannel, Ephemeral RAM Audio, Document Math/OCR, Directory & External Enterprise App Adapters (`STEP_03A` & `STEP_03B`)."""

from __future__ import annotations

from mail_organizer_v1.adapters.attachment_math_ocr import (
    DEFAULT_ROUNDING_TOLERANCE,
    MAX_THUMBNAIL_BYTES,
    AttachmentMathOcrAdapter,
    DocumentMathOcrScanner,
    InvoiceMathCheckResult,
    evaluate_invoice_math,
)
from mail_organizer_v1.adapters.calendar_adapter import (
    DEFAULT_CALENDAR_BASE_URL,
    DEFAULT_TWO_PARTY_NOTICE,
    CalendarAdapter,
    GoogleCalendarAdapter,
    format_two_party_notice,
)
from mail_organizer_v1.adapters.cloud_drive_resolver import (
    DEFAULT_GDRIVE_BASE_URL,
    DEFAULT_MS_GRAPH_BASE_URL,
    GWS_DOC_MIME,
    GWS_SHEET_MIME,
    GWS_SLIDE_MIME,
    MIME_PDF,
    MIME_PLAIN_TEXT,
    MIME_XLSX,
    CloudDriveAdapter,
    CloudDriveResolver,
    ExtractedCloudLink,
    OutboundLinkAclReport,
    classify_cloud_drive_url,
    encode_graph_sharing_token,
    extract_cloud_drive_links,
)
from mail_organizer_v1.adapters.crm_context_adapter import (
    ALLOWED_CRM_EXPORT_TIERS,
    CRM_CACHE_TTL_HOURS,
    CRM_VIP_CLOSE_WINDOW_DAYS,
    DEFAULT_CRM_BASE_URLS,
    BccConfidentialityViolationError,
    CrmAccountDealSnapshot,
    CrmAdapter,
    CrmContextAdapter,
    CrmDealItem,
)
from mail_organizer_v1.adapters.embedding_adapter import (
    DEFAULT_EMBEDDING_BATCH_SIZE,
    EmbeddingAdapter,
    GatewayEmbeddingAdapter,
)
from mail_organizer_v1.adapters.gmail_adapter import (
    DEFAULT_GMAIL_BASE_URL,
    SIMULATOR_GMAIL_BASE_URL,
    GmailAdapter,
    GmailReauthRequiredError,
    GmailRestAdapter,
    build_rfc5322_mime_bytes,
)
from mail_organizer_v1.adapters.knowledge_wiki_sync import (
    DEFAULT_WIKI_BASE_URLS,
    MAX_WIKI_CHUNK_TOKENS,
    KnowledgeWikiAdapter,
    KnowledgeWikiSyncAdapter,
    NormalizedWikiPage,
    chunk_wiki_text,
    estimate_token_count,
    is_wiki_page_stale_or_non_authoritative,
)
from mail_organizer_v1.adapters.org_directory_sync import (
    DEFAULT_GWS_DIRECTORY_BASE_URL,
    SCIM_ENTERPRISE_USER_SCHEMA,
    DirectorySyncReport,
    OrgDirectoryImportAdapter,
    OrgDirectorySyncAdapter,
)
from mail_organizer_v1.adapters.pm_tracker_adapter import (
    DEFAULT_PM_BASE_URLS,
    PmDeltaClassification,
    PmIssueSnapshot,
    PmTrackerAdapter,
    PmWebhookSyncResult,
    sanitize_pm_context_snippet,
    sanitize_title_short,
)
from mail_organizer_v1.adapters.transcript_ram_webhooks import (
    EphemeralRamAudioAdapter,
    EphemeralTranscriptRecapDto,
    TranscriptRamWebhookProcessor,
    normalize_diarized_transcript,
    verify_transcript_webhook_signature,
)
from mail_organizer_v1.adapters.whatsapp_adapter import (
    DEFAULT_WA_UTILITY_TEMPLATE,
    WA_CUSTOMER_CARE_WINDOW_HOURS,
    WA_MAX_BUTTON_TITLE_CHARS,
    WA_MAX_BUTTONS,
    MetaWhatsAppCoexAdapter,
    WhatsAppAdapter,
    format_interactive_buttons_card,
    is_within_24h_service_window,
)
from mail_organizer_v1.adapters.whatsapp_zip_parser import (
    MAX_ZIP_COMPRESSION_RATIO,
    MAX_ZIP_ENTRIES,
    MAX_ZIP_UNCOMPRESSED_BYTES,
    WA_ZIP_LOOKBACK_DAYS,
    WhatsAppZipParser,
    WhatsAppZipSafetyError,
    parse_whatsapp_chat_txt,
    parse_whatsapp_export_bytes,
)

__all__ = [
    # Gmail
    "DEFAULT_GMAIL_BASE_URL",
    "SIMULATOR_GMAIL_BASE_URL",
    "GmailReauthRequiredError",
    "GmailRestAdapter",
    "GmailAdapter",
    "build_rfc5322_mime_bytes",
    # Google Calendar
    "DEFAULT_CALENDAR_BASE_URL",
    "DEFAULT_TWO_PARTY_NOTICE",
    "GoogleCalendarAdapter",
    "CalendarAdapter",
    "format_two_party_notice",
    # WhatsApp v21.0 + Coexistence + ZIP Parser
    "WA_CUSTOMER_CARE_WINDOW_HOURS",
    "WA_MAX_BUTTONS",
    "WA_MAX_BUTTON_TITLE_CHARS",
    "DEFAULT_WA_UTILITY_TEMPLATE",
    "WhatsAppAdapter",
    "MetaWhatsAppCoexAdapter",
    "is_within_24h_service_window",
    "format_interactive_buttons_card",
    "MAX_ZIP_ENTRIES",
    "MAX_ZIP_UNCOMPRESSED_BYTES",
    "MAX_ZIP_COMPRESSION_RATIO",
    "WA_ZIP_LOOKBACK_DAYS",
    "WhatsAppZipSafetyError",
    "WhatsAppZipParser",
    "parse_whatsapp_chat_txt",
    "parse_whatsapp_export_bytes",
    # Ephemeral RAM Audio & Transcripts
    "EphemeralTranscriptRecapDto",
    "EphemeralRamAudioAdapter",
    "TranscriptRamWebhookProcessor",
    "verify_transcript_webhook_signature",
    "normalize_diarized_transcript",
    # Attachment Hygiene, Decimal Math & Vision OCR
    "MAX_THUMBNAIL_BYTES",
    "DEFAULT_ROUNDING_TOLERANCE",
    "InvoiceMathCheckResult",
    "AttachmentMathOcrAdapter",
    "DocumentMathOcrScanner",
    "evaluate_invoice_math",
    # Org Directory & Holiday Sync
    "DEFAULT_GWS_DIRECTORY_BASE_URL",
    "SCIM_ENTERPRISE_USER_SCHEMA",
    "DirectorySyncReport",
    "OrgDirectoryImportAdapter",
    "OrgDirectorySyncAdapter",
    # Embeddings
    "DEFAULT_EMBEDDING_BATCH_SIZE",
    "GatewayEmbeddingAdapter",
    "EmbeddingAdapter",
    # External Enterprise App Adapters (STEP_03B)
    "DEFAULT_PM_BASE_URLS",
    "PmDeltaClassification",
    "PmIssueSnapshot",
    "PmWebhookSyncResult",
    "PmTrackerAdapter",
    "sanitize_title_short",
    "sanitize_pm_context_snippet",
    "CRM_CACHE_TTL_HOURS",
    "CRM_VIP_CLOSE_WINDOW_DAYS",
    "ALLOWED_CRM_EXPORT_TIERS",
    "DEFAULT_CRM_BASE_URLS",
    "BccConfidentialityViolationError",
    "CrmDealItem",
    "CrmAccountDealSnapshot",
    "CrmContextAdapter",
    "CrmAdapter",
    "DEFAULT_GDRIVE_BASE_URL",
    "DEFAULT_MS_GRAPH_BASE_URL",
    "MIME_PDF",
    "MIME_XLSX",
    "MIME_PLAIN_TEXT",
    "GWS_DOC_MIME",
    "GWS_SHEET_MIME",
    "GWS_SLIDE_MIME",
    "ExtractedCloudLink",
    "OutboundLinkAclReport",
    "CloudDriveResolver",
    "CloudDriveAdapter",
    "encode_graph_sharing_token",
    "classify_cloud_drive_url",
    "extract_cloud_drive_links",
    "MAX_WIKI_CHUNK_TOKENS",
    "DEFAULT_WIKI_BASE_URLS",
    "NormalizedWikiPage",
    "KnowledgeWikiSyncAdapter",
    "KnowledgeWikiAdapter",
    "estimate_token_count",
    "chunk_wiki_text",
    "is_wiki_page_stale_or_non_authoritative",
]
