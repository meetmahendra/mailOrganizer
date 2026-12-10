# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Typed cartridge configuration for `mail_organizer_v1` (`STEP_06` § 1).

Uses `pydantic-settings` (`MO2_` environment prefix) with strict bounds aligned
to `SHARED_01` deterministic constants and `release100-core` `PlatformSettings`.
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
import threading

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from core_platform.app.config import settings as platform_settings

from mail_organizer_v1.contracts.enums import (
    DpdpConsentMode,
    MaxActiveVaultHandles,
    MaxRamFtsChunks,
    MaxRamIndexBytes,
    PrivacyMode,
    QueueLeaseSeconds,
    QueueMaxAttempts,
    SovereigntyMode,
    StaffChaseCutoffBufferMinutes,
    TwoLaneMaxLowConcurrency,
    TwoLanePreemptMs,
    UndoHoldSeconds,
    VaultIdleEvictSeconds,
)


class MailOrganizerSettings(BaseSettings):
    """Validated runtime configuration for the `mail_organizer` cartridge (`MO2_*`)."""

    model_config = SettingsConfigDict(
        env_prefix="MO2_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # ── Tenant, Vault & Sovereignty Defaults ──────────────────────────────────
    default_tenant_id: str = Field(
        default="default_tenant",
        min_length=1,
        max_length=64,
        description="Fallback tenant partition identifier when unscoped.",
    )
    vaults_root_dir: Path = Field(
        default=Path("logs/mo2_vaults"),
        description="Root directory storing isolated per-user encrypted vault.db files.",
    )
    default_privacy_mode: PrivacyMode = Field(
        default=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
        description="Default sovereign vault privacy mode for newly linked user accounts.",
    )
    default_dpdp_consent_mode: DpdpConsentMode = Field(
        default=DpdpConsentMode.ALL_PARTY_CONSENT,
        description="Default DPDP audio consent enforcement posture.",
    )
    default_sovereignty_mode: SovereigntyMode = Field(
        default=SovereigntyMode.PLATFORM_MANAGED,
        description="Default deployment sovereignty mode for workspace connectors.",
    )
    default_timezone: str = Field(
        default="Asia/Kolkata",
        min_length=1,
        max_length=64,
        description="Default IANA timezone for SLA working-day and nightly 02:00 scheduling.",
    )
    default_region_code: str = Field(
        default="IN",
        min_length=2,
        max_length=16,
        description="Default ISO region code for company holiday & festival calendars.",
    )

    # ── LRU Vault Pool & Volatile :memory: Index Bounds ───────────────────────
    max_active_vault_handles: int = Field(
        default=MaxActiveVaultHandles,
        ge=1,
        le=256,
        description="Maximum concurrent unlocked user vault handles in the LRU pool.",
    )
    vault_idle_evict_seconds: int = Field(
        default=VaultIdleEvictSeconds,
        ge=60,
        le=86_400,
        description="Seconds of inactivity before an unpinned vault handle is evicted & zeroed.",
    )
    max_ram_fts_chunks: int = Field(
        default=MaxRamFtsChunks,
        ge=100,
        le=100_000,
        description="Maximum hydrated chunks in per-user volatile :memory: FTS5 index.",
    )
    max_ram_index_bytes: int = Field(
        default=MaxRamIndexBytes,
        ge=1_048_576,
        le=536_870_912,
        description="Maximum RAM budget in bytes per hydrated user index (default 64 MiB).",
    )

    # ── Durable Queue, Worker, Poller, Undo & Nightly Maintenance Bounds ──────
    queue_lease_seconds: int = Field(
        default=QueueLeaseSeconds,
        ge=10,
        le=3_600,
        description="Lease duration in seconds for RUNNING durable inbound queue jobs.",
    )
    queue_max_attempts: int = Field(
        default=QueueMaxAttempts,
        ge=1,
        le=20,
        description="Maximum delivery attempts before transitioning a job to DEAD_LETTER.",
    )
    worker_batch_limit: int = Field(
        default=16,
        ge=1,
        le=200,
        description="Maximum inbound queue jobs claimed per user per worker sweep.",
    )
    worker_poll_interval_seconds: float = Field(
        default=1.5,
        ge=0.05,
        le=300.0,
        description="Background sleep interval in seconds for AsyncEnrichmentWorker.",
    )
    poller_interval_seconds: float = Field(
        default=30.0,
        ge=0.1,
        le=3_600.0,
        description="Background poll interval in seconds for PollerDaemon.",
    )
    max_auto_synthesis_threads: int = Field(
        default=0,
        ge=0,
        le=500,
        description=(
            "Maximum recent TRIAGED_PENDING_DEEP_SYNTHESIS threads auto-synthesized "
            "per user on recovery (`0` disables background backfill)."
        ),
    )
    undo_hold_seconds: int = Field(
        default=UndoHoldSeconds,
        ge=1,
        le=300,
        description="Grace-window hold duration in seconds before releasing approved drafts.",
    )
    undo_sweep_interval_seconds: float = Field(
        default=1.0,
        ge=0.05,
        le=60.0,
        description="Sweep interval in seconds for UndoHoldCoordinator.",
    )
    maintenance_check_interval_seconds: float = Field(
        default=300.0,
        ge=1.0,
        le=86_400.0,
        description="Check interval in seconds for MaintenanceDecayDaemon 02:00 window check.",
    )
    nightly_maintenance_hour_local: int = Field(
        default=2,
        ge=0,
        le=23,
        description="Local clock hour (0..23) at which nightly PROC-D08 decay executes.",
    )
    staff_chase_cutoff_buffer_minutes: int = Field(
        default=StaffChaseCutoffBufferMinutes,
        ge=5,
        le=720,
        description="Buffer minutes prior to parent SLA when O1 staff chases escalate.",
    )

    # ── Tri-Engine Concurrency & Upstream Timeout Bounds ──────────────────────
    two_lane_max_low_concurrency: int = Field(
        default=TwoLaneMaxLowConcurrency,
        ge=1,
        le=32,
        description="Maximum concurrent LOW-priority background inference calls.",
    )
    two_lane_preempt_ms: int = Field(
        default=TwoLanePreemptMs,
        ge=1,
        le=1_000,
        description="Target HIGH-lane preemption budget in milliseconds.",
    )
    sys2_timeout_seconds: float = Field(
        default=35.0,
        ge=0.05,
        le=120.0,
        description="Timeout in seconds for conditional System-2 deep synthesis.",
    )
    gemini_thinking_level: str = Field(
        default="MEDIUM",
        min_length=3,
        max_length=16,
        description="Default Gemini 3.x thinkingLevel for triage, synthesis, and drafting (LOW | MEDIUM | HIGH).",
    )
    gemini_voice_thinking_level: str = Field(
        default="LOW",
        min_length=3,
        max_length=16,
        description="Fast-path Gemini 3.x thinkingLevel for live interactive voice turns and STT (LOW | MEDIUM).",
    )
    audio_transcription_model: str = Field(
        default="",
        max_length=128,
        description="Optional audio STT model override (defaults to GEMINI_MODEL, e.g. gemini-3.6-flash).",
    )
    connector_timeout_seconds: float = Field(
        default=3.5,
        ge=0.05,
        le=60.0,
        description="Per-request HTTP timeout in seconds before tripping connector breaker.",
    )
    embedding_model: str = Field(
        default="gemini-embedding-001",
        min_length=3,
        max_length=128,
        description="Default text embedding model identifier (e.g. gemini-embedding-001).",
    )

    # ── Endpoints, Webhook Secrets & Master Key Material ──────────────────────
    gmail_base_url: str = Field(
        default="https://gmail.googleapis.com/gmail/v1/users/me",
        min_length=8,
        description="Gmail REST API base URL (override to http://127.0.0.1:8090/gmail/v1/users/me for SOS).",
    )
    omnichannel_sandbox_base_url: str = Field(
        default="",
        description=(
            "Optional local omnichannel simulator origin (e.g. http://127.0.0.1:8090); "
            "auto-derived when gmail_base_url points to a non-Google sandbox."
        ),
    )
    orchestrator_public_base_url: str = Field(
        default="http://localhost:8002",
        min_length=8,
        description="Public base URL used when minting signed mobile card and OAuth callback links.",
    )
    owner_whatsapp_phone_override: str = Field(
        default="",
        description=(
            "Optional real E.164 WhatsApp number for the subscribed owner during hybrid "
            "simulator testing (routes owner notifications via Meta Cloud API while keeping "
            "simulated staff/counterparties on the local sandbox)."
        ),
    )
    wa_cta_url_webview_mode: bool = Field(
        default=True,
        description=(
            "Unified Option-A 1-tap Meta Cloud API cta_url In-App WebView button on all owner "
            "WhatsApp cards (opens ResQ Deck directly inside WhatsApp without leaving the app)."
        ),
    )
    whatsapp_business_phone: str = Field(
        default="",
        description="Display E.164 phone number of the WABA bot (e.g. +15551637561) for direct wa.me return links.",
    )
    meta_verify_token: str = Field(
        default="mo2_meta_verify_token",
        description="Meta WhatsApp Coexistence hub.verify_token challenge secret.",
    )
    meta_app_secret: str = Field(
        default="mo2_meta_app_secret",
        description="Meta WhatsApp Coexistence X-Hub-Signature-256 HMAC secret.",
    )
    transcript_webhook_secret: str = Field(
        default="mo2_transcript_hmac_secret",
        description="HMAC-SHA256 secret for ephemeral call and meeting transcript webhooks.",
    )
    ext_webhook_secret: str = Field(
        default="mo2_ext_webhook_secret",
        description="Default fallback HMAC/JWT secret for external tracker/CRM webhooks.",
    )
    platform_master_key_hex: str = Field(
        default="",
        description="Optional 64-hex-character (256-bit) master key; derives from JWT_SECRET_KEY if empty.",
    )
    escrow_private_key_pem: str | None = Field(
        default=None,
        description="Optional PEM-encoded RSA-4096 private key for Mode B continuity break-glass unwrap.",
    )
    escrow_public_key_pem: str | None = Field(
        default=None,
        description="Optional PEM-encoded RSA-4096 public key for Mode B vault provisioning.",
    )
    enable_background_daemons: bool = Field(
        default=True,
        description="Whether on_startup()/start_poller() launches background asyncio daemon tasks.",
    )

    @field_validator("platform_master_key_hex")
    @classmethod
    def _validate_optional_hex_key(cls, value: str) -> str:
        cleaned = value.strip().lower()
        if not cleaned:
            return ""
        if len(cleaned) != 64 or any(ch not in "0123456789abcdef" for ch in cleaned):
            raise ValueError(
                "platform_master_key_hex must be empty or exactly 64 hex characters (32 bytes)."
            )
        return cleaned

    @field_validator("gmail_base_url", "orchestrator_public_base_url")
    @classmethod
    def _strip_trailing_slash(cls, value: str) -> str:
        cleaned = value.strip().rstrip("/")
        if not cleaned.startswith(("http://", "https://")):
            raise ValueError("URL setting must start with 'http://' or 'https://'.")
        return cleaned

    @model_validator(mode="after")
    def _enforce_production_secrets(self) -> MailOrganizerSettings:
        env_mode = (
            os.environ.get("MO2_ENVIRONMENT")
            or str(getattr(platform_settings, "ENVIRONMENT", "development") or "development")
        ).strip().lower()
        if env_mode in {"prod", "production"}:
            jwt_sec = (getattr(platform_settings, "JWT_SECRET_KEY", "") or "").strip()
            if (
                not self.platform_master_key_hex
                and jwt_sec in {"", "release100_dev_secret_change_in_prod_32bytes"}
            ):
                raise ValueError(
                    "Production environment forbids default JWT/master key fallback; "
                    "set MO2_PLATFORM_MASTER_KEY_HEX or JWT_SECRET_KEY."
                )
            if self.meta_app_secret == "mo2_meta_app_secret":
                raise ValueError("Production environment forbids default MO2_META_APP_SECRET.")
            if self.transcript_webhook_secret == "mo2_transcript_hmac_secret":
                raise ValueError(
                    "Production environment forbids default MO2_TRANSCRIPT_WEBHOOK_SECRET."
                )
            if self.ext_webhook_secret == "mo2_ext_webhook_secret":
                raise ValueError("Production environment forbids default MO2_EXT_WEBHOOK_SECRET.")
        return self

    def resolve_master_key_bytes(self) -> bytes:
        """Resolve 32-byte (256-bit) platform master key for `VaultCipher` & `TenantVault`."""
        if self.platform_master_key_hex:
            return bytes.fromhex(self.platform_master_key_hex)
        fallback_secret = (
            getattr(platform_settings, "JWT_SECRET_KEY", "")
            or "release100_dev_secret_change_in_prod_32bytes"
        ).strip()
        return hashlib.sha256(f"mo2_master_v1|{fallback_secret}".encode("utf-8")).digest()

    def derive_user_secret_salt(self, tenant_id: str, user_id: int) -> bytes:
        """Derive deterministic 32-byte per-user KEK salt bound to `(master_key, tenant_id, user_id)`."""
        mk = self.resolve_master_key_bytes()
        return hashlib.sha256(
            mk + f"|mo2_user_salt|{tenant_id.strip()}|{int(user_id)}".encode("utf-8")
        ).digest()

    def resolve_sandbox_origin(self) -> str | None:
        """Return simulator origin (e.g. `http://127.0.0.1:8090`) when running against a local sandbox, else `None`."""
        from urllib.parse import urlparse

        explicit = self.omnichannel_sandbox_base_url.strip().rstrip("/")
        if explicit:
            return explicit
        parsed = urlparse(self.gmail_base_url.strip())
        host = (parsed.netloc or "").lower()
        if parsed.scheme in {"http", "https"} and host and "googleapis.com" not in host:
            return f"{parsed.scheme}://{parsed.netloc}"
        return None


_settings_singleton: MailOrganizerSettings | None = None
_settings_lock = threading.Lock()


def get_mail_organizer_settings() -> MailOrganizerSettings:
    """Return the process-wide `MailOrganizerSettings` singleton."""
    global _settings_singleton
    with _settings_lock:
        if _settings_singleton is None:
            _settings_singleton = MailOrganizerSettings()
        return _settings_singleton


def reset_mail_organizer_settings() -> None:
    """Reset the cached `MailOrganizerSettings` singleton (for tests)."""
    global _settings_singleton
    with _settings_lock:
        _settings_singleton = None


__all__ = [
    "MailOrganizerSettings",
    "get_mail_organizer_settings",
    "reset_mail_organizer_settings",
]
