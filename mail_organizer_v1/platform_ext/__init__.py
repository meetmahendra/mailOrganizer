# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Level-1 Option-B horizontal platform extensions (`vault_cipher`, `vault_pool`, `inbound_queue`, `tenant_ref_service`, `wa_coex_ingress`, `media_and_embedding_bridge`)."""

from __future__ import annotations

from mail_organizer_v1.platform_ext.inbound_queue import DurableInboundQueue
from mail_organizer_v1.platform_ext.media_and_embedding_bridge import (
    EMBEDDING_DIM_256,
    AudioTranscriptionBridgeResult,
    MediaAndEmbeddingBridge,
    deterministic_feature_hash_256d,
    normalize_to_256d_unit_float32,
    zero_ram_audio_buffer,
)
from mail_organizer_v1.platform_ext.oauth_webhook_broker import (
    CLOUD_DRIVE_PROVIDERS,
    DEFAULT_CB_COOLDOWN_SECONDS,
    DEFAULT_CB_FAILURE_THRESHOLD,
    DEFAULT_CONNECTOR_TIMEOUT_SECONDS,
    CircuitState,
    ExternalOAuthAndWebhookBroker,
    OAuthAndWebhookBroker,
    OAuthReauthRequiredError,
    compute_atlassian_qsh,
)
from mail_organizer_v1.platform_ext.tenant_ref_service import (
    TenantOrgAndKnowledgeService,
    is_date_in_leave_windows,
)
from mail_organizer_v1.platform_ext.vault_cipher import (
    TenantKnowledgeDEK,
    TenantVault,
    VaultCipher,
    VaultHeaderBundle,
    compute_blind_hmac,
    derive_blind_index_key,
    derive_user_kek,
    generate_escrow_rsa4096_keypair,
    initialize_vault_keys,
    rotate_user_kek,
    unlock_vault_keys,
    unwrap_mode_b_escrow,
)
from mail_organizer_v1.platform_ext.vault_pool import (
    ActiveVaultEntry,
    ActiveVaultSessionHandle,
    SovereignVaultPool,
    VaultHandlePool,
    format_utc_iso,
    parse_utc_iso,
    validate_handover_request_step_a,
    zero_bytearray,
)
from mail_organizer_v1.platform_ext.wa_coex_ingress import (
    WA_COEX_HISTORY_WINDOW_DAYS,
    WA_REVOKE_CANCEL_WINDOW_SECONDS,
    WaCoexEventAction,
    WaCoexWebhookEvent,
    WaCoexWebhookNormalizer,
    compute_wa_webhook_idempotency_key,
    parse_wa_coex_events,
    parse_wa_coex_webhook_payload,
    verify_meta_hub_signature,
)
from mail_organizer_v1.platform_ext.core_google_oauth import (
    CoreGoogleLinkStatus,
    CoreGoogleOAuthBridge,
    CoreGoogleReauthRequiredError,
    CoreGoogleTokenError,
)
from mail_organizer_v1.platform_ext.meeting_ingress import (
    NormalizedMeetingIngress,
    detect_meeting_webhook_provider,
    normalize_meeting_webhook_payload,
)

__all__ = [
    # Cipher & Key Lifecycle
    "VaultHeaderBundle",
    "TenantVault",
    "TenantKnowledgeDEK",
    "VaultCipher",
    "generate_escrow_rsa4096_keypair",
    "derive_user_kek",
    "derive_blind_index_key",
    "compute_blind_hmac",
    "initialize_vault_keys",
    "unlock_vault_keys",
    "unwrap_mode_b_escrow",
    "rotate_user_kek",
    # SovereignVaultPool / VaultHandlePool
    "ActiveVaultEntry",
    "ActiveVaultSessionHandle",
    "SovereignVaultPool",
    "VaultHandlePool",
    "format_utc_iso",
    "parse_utc_iso",
    "validate_handover_request_step_a",
    "zero_bytearray",
    # Durable Inbound Queue
    "DurableInboundQueue",
    # Shared Plane B1 Tenant Reference & Knowledge Service
    "TenantOrgAndKnowledgeService",
    "is_date_in_leave_windows",
    # WhatsApp Cloud API v21.0 + Coexistence Ingress
    "WA_REVOKE_CANCEL_WINDOW_SECONDS",
    "WA_COEX_HISTORY_WINDOW_DAYS",
    "WaCoexEventAction",
    "WaCoexWebhookEvent",
    "WaCoexWebhookNormalizer",
    "verify_meta_hub_signature",
    "compute_wa_webhook_idempotency_key",
    "parse_wa_coex_events",
    "parse_wa_coex_webhook_payload",
    # Ephemeral RAM Audio & Embedding REST Bridge
    "EMBEDDING_DIM_256",
    "AudioTranscriptionBridgeResult",
    "MediaAndEmbeddingBridge",
    "zero_ram_audio_buffer",
    "deterministic_feature_hash_256d",
    "normalize_to_256d_unit_float32",
    # OAuth2/PKCE, SERVICE_PAT, Webhook & Circuit-Breaker Broker (STEP_03B)
    "DEFAULT_CONNECTOR_TIMEOUT_SECONDS",
    "DEFAULT_CB_FAILURE_THRESHOLD",
    "DEFAULT_CB_COOLDOWN_SECONDS",
    "CLOUD_DRIVE_PROVIDERS",
    "CircuitState",
    "OAuthReauthRequiredError",
    "ExternalOAuthAndWebhookBroker",
    "OAuthAndWebhookBroker",
    "compute_atlassian_qsh",
    # Core-Delta Google OAuth Bridge
    "CoreGoogleLinkStatus",
    "CoreGoogleOAuthBridge",
    "CoreGoogleReauthRequiredError",
    "CoreGoogleTokenError",
    # Horizontal Meeting Webhook Normalization
    "NormalizedMeetingIngress",
    "detect_meeting_webhook_provider",
    "normalize_meeting_webhook_payload",
]
