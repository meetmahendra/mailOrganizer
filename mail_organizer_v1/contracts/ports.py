# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Level-0 Protocol port interfaces (`SHARED_02` § 1 & `SHARED_03` §§ 2–3).

Zero imports from `core_platform` or higher `mail_organizer_v1` levels are allowed here.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from datetime import date, datetime
from typing import Any, Protocol, TypeVar, runtime_checkable

from pydantic import BaseModel

from mail_organizer_v1.contracts.clock import ClockPort
from mail_organizer_v1.contracts.enums import (
    ExternalProviderKey,
    PriorityLane,
    QueueJobKind,
    QueueJobStatus,
)
from mail_organizer_v1.contracts.envelopes import (
    AttachmentMetaDto,
    ClaimedQueueJob,
    FestivalRecord,
    KnowledgeChunkDto,
    OrgMemberRecord,
    RawIngressEnvelope,
    TelemetryCountersDto,
    TenantConnectorConfigDto,
    TranscriptResultDto,
)
from mail_organizer_v1.contracts.privacy import (
    AadCoordinates,
    ConsentProofEnvelope,
    ContinuityHandoverRequest,
    TenantAadCoordinates,
    UnlockedVaultKeys,
)

T = TypeVar("T")
SchemaT = TypeVar("SchemaT", bound=BaseModel)


# ============================================================================
# Structural Helper Protocols (Zero core_platform Coupling at Level 0)
# ============================================================================


@runtime_checkable
class VaultSessionHandle(Protocol):
    """Active per-user SQLite vault session handle yielded by `SovereignVaultPort`."""

    @property
    def tenant_id(self) -> str: ...

    @property
    def user_id(self) -> int: ...

    @property
    def session(self) -> Any: ...

    @property
    def ram_fts_conn(self) -> Any: ...


@runtime_checkable
class QuestionSpecPort(Protocol):
    """Structural interface matching `core_platform.app.llm.gateway.QuestionSpec`."""

    @property
    def question_id(self) -> str: ...

    @property
    def instructions(self) -> str: ...

    @property
    def choices(self) -> Mapping[str, str]: ...


# ============================================================================
# SHARED_03 § 2: Option-B platform_ext/ Horizontal Core-Candidate Ports
# ============================================================================


@runtime_checkable
class VaultCipherPort(Protocol):
    """Pure cryptographic & blind-index surface of `SovereignVaultPort`."""

    def encrypt_text(
        self,
        plaintext: str,
        aad: AadCoordinates,
        keys: UnlockedVaultKeys,
    ) -> str: ...

    def decrypt_text(
        self,
        ciphertext: str,
        aad: AadCoordinates,
        keys: UnlockedVaultKeys,
    ) -> str: ...

    def encrypt_blob(
        self,
        raw: bytes,
        aad: AadCoordinates,
        keys: UnlockedVaultKeys,
    ) -> bytes: ...

    def decrypt_blob(
        self,
        cipher: bytes,
        aad: AadCoordinates,
        keys: UnlockedVaultKeys,
    ) -> bytes: ...

    def encrypt_tenant_text(
        self,
        plaintext: str,
        aad: TenantAadCoordinates,
    ) -> str: ...

    def decrypt_tenant_text(
        self,
        ciphertext: str,
        aad: TenantAadCoordinates,
    ) -> str: ...

    def encrypt_tenant_blob(
        self,
        raw: bytes,
        aad: TenantAadCoordinates,
    ) -> bytes: ...

    def decrypt_tenant_blob(
        self,
        cipher: bytes,
        aad: TenantAadCoordinates,
    ) -> bytes: ...

    def blind_hmac(self, canonical_value: str, k_hmac: bytes) -> str: ...


@runtime_checkable
class SovereignVaultPort(VaultCipherPort, Protocol):
    """1. Full Sovereign Vault cipher + LRU session pool port (`SHARED_03` § 2)."""

    def acquire_user_session(
        self,
        tenant_id: str,
        user_id: int,
        write: bool = False,
    ) -> AbstractAsyncContextManager[VaultSessionHandle]: ...

    async def evict_idle_handles(self, now_utc: datetime) -> int: ...

    async def close_all_and_zero_ram(self) -> None: ...


@runtime_checkable
class DurableInboundQueuePort(Protocol):
    """2. Per-user durable idempotent SQLite inbound queue port (`SHARED_03` § 2)."""

    async def enqueue_idempotent(
        self,
        tenant_id: str,
        user_id: int,
        job_kind: QueueJobKind,
        idempotency_key: str,
        payload_json: str,
        priority: int = 5,
    ) -> str: ...

    async def claim_next_batch(
        self,
        tenant_id: str,
        user_id: int,
        limit: int,
        now_utc: datetime,
    ) -> list[ClaimedQueueJob]: ...

    async def mark_done(self, job_id: str) -> None: ...

    async def mark_failed_or_retry(
        self,
        job_id: str,
        error_code: str,
        now_utc: datetime,
    ) -> QueueJobStatus: ...

    async def reap_expired_leases(self, now_utc: datetime) -> int: ...


@runtime_checkable
class TenantOrgAndKnowledgePort(Protocol):
    """3. Shared Plane B1 directory, holiday, K1 wiki & telemetry port (`SHARED_03` § 2)."""

    async def lookup_org_member(
        self,
        tenant_id: str,
        email_or_phone: str,
    ) -> OrgMemberRecord | None: ...

    async def is_non_working_date(
        self,
        tenant_id: str,
        target_date: date,
        region_code: str,
    ) -> bool: ...

    async def list_active_festivals(
        self,
        tenant_id: str,
        target_date: date,
        region_code: str,
    ) -> list[FestivalRecord]: ...

    async def upsert_connector_config(
        self,
        tenant_id: str,
        cfg: TenantConnectorConfigDto,
    ) -> None: ...

    async def get_connector_config(
        self,
        tenant_id: str,
        provider: ExternalProviderKey,
    ) -> TenantConnectorConfigDto | None: ...

    async def upsert_shared_k1_chunks(
        self,
        tenant_id: str,
        chunks: list[KnowledgeChunkDto],
    ) -> None: ...

    async def query_permitted_k1_chunks(
        self,
        tenant_id: str,
        user_dept: str,
        user_role: str,
        query_vec: bytes | None,
        top_k: int,
    ) -> list[KnowledgeChunkDto]: ...

    async def record_zero_plaintext_telemetry(
        self,
        tenant_id: str,
        user_id: int,
        counts: TelemetryCountersDto,
    ) -> None: ...

    async def open_mode_b_handover_lease(
        self,
        req: ContinuityHandoverRequest,
        now_utc: datetime,
    ) -> UnlockedVaultKeys: ...


@runtime_checkable
class ExternalOAuthAndWebhookPort(Protocol):
    """4. OAuth2 PKCE token broker, webhook HMAC/QSH verifier & circuit breaker (`SHARED_03` § 2)."""

    def build_pkce_authorize_url(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        scopes: list[str],
    ) -> str: ...

    async def exchange_callback_and_store(
        self,
        state_jwt: str,
        code: str,
        now_utc: datetime,
    ) -> str: ...

    async def get_valid_access_token(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        now_utc: datetime,
    ) -> str: ...

    def verify_webhook_signature(
        self,
        provider: ExternalProviderKey,
        headers: dict[str, str],
        raw_body: bytes,
        method: str,
        url_path_query: str,
        secret: str,
    ) -> bool: ...

    async def call_with_circuit_breaker(
        self,
        provider: ExternalProviderKey,
        coro_factory: Callable[[], Awaitable[T]],
    ) -> T: ...


# ============================================================================
# SHARED_03 § 3: Domain-Facing Omnichannel & Ecosystem Adapter Ports
# ============================================================================


@runtime_checkable
class MailProviderPort(Protocol):
    """Gmail / mail provider adapter port (`SHARED_03` § 3)."""

    async def fetch_send_as_aliases(
        self,
        tenant_id: str,
        user_id: int,
    ) -> tuple[str, ...]: ...

    async def fetch_stratified_90d(
        self,
        tenant_id: str,
        user_id: int,
        since_utc: datetime,
    ) -> tuple[list[RawIngressEnvelope], str | None]: ...

    async def fetch_history_delta(
        self,
        tenant_id: str,
        user_id: int,
        start_history_id: str,
    ) -> tuple[list[RawIngressEnvelope], str]: ...

    async def search_archive_messages(
        self,
        tenant_id: str,
        user_id: int,
        query: str,
        max_results: int = 20,
    ) -> list[RawIngressEnvelope]: ...

    async def has_external_sent_reply_since(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        since_utc: datetime,
    ) -> bool: ...

    async def create_native_draft(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        to_handles: Sequence[str],
        cc_handles: Sequence[str],
        subject: str,
        body_text: str,
    ) -> str: ...

    async def send_mime_message(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        to_handles: Sequence[str],
        cc_handles: Sequence[str],
        subject: str,
        body_text: str,
        in_reply_to_msg_id: str | None = None,
        attachments: Sequence[tuple[str, str, bytes]] = (),
    ) -> str: ...


@runtime_checkable
class FullThreadHydrationPort(Protocol):
    """Optional uncapped Gmail whole-thread hydration capability (`STEP_03A v1.3` / `PROC-C13`)."""

    async def fetch_full_thread_envelopes(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
    ) -> list[RawIngressEnvelope]: ...


@runtime_checkable
class CalendarProviderPort(Protocol):
    """Calendar availability & consent-notice adapter port (`SHARED_03` § 3)."""

    async def get_busy_and_upcoming_windows(
        self,
        tenant_id: str,
        user_id: int,
        start_utc: datetime,
        end_utc: datetime,
    ) -> list[dict[str, Any]]: ...

    async def find_next_free_desktop_slot(
        self,
        tenant_id: str,
        user_id: int,
        after_utc: datetime,
        duration_minutes: int = 30,
    ) -> datetime: ...

    async def inject_two_party_notice_if_enabled(
        self,
        tenant_id: str,
        user_id: int,
        event_id: str,
        notice_text: str,
    ) -> bool: ...


@runtime_checkable
class WhatsAppChannelPort(Protocol):
    """WhatsApp Coexistence, interactive buttons & ZIP import port (`SHARED_03` § 3)."""

    async def send_session_or_template_msg(
        self,
        tenant_id: str,
        user_id: int,
        recipient_phone_e164: str,
        body_text: str,
        last_inbound_utc: datetime | None,
        now_utc: datetime,
        template_name: str | None = None,
    ) -> str: ...

    async def send_disambiguation_buttons(
        self,
        tenant_id: str,
        user_id: int,
        recipient_phone_e164: str,
        prompt_text: str,
        options: Sequence[tuple[str, str]],
    ) -> str: ...

    async def fetch_coex_1to1_history_6m(
        self,
        tenant_id: str,
        user_id: int,
        since_utc: datetime,
    ) -> list[RawIngressEnvelope]: ...

    def parse_coex_webhook_payload(
        self,
        tenant_id: str,
        user_id: int,
        payload: Mapping[str, Any],
    ) -> list[RawIngressEnvelope]: ...

    def parse_exported_zip_bytes(
        self,
        tenant_id: str,
        user_id: int,
        zip_bytes: bytes,
        owner_display_names: Sequence[str] = (),
    ) -> list[RawIngressEnvelope]: ...


@runtime_checkable
class EphemeralAudioPort(Protocol):
    """Zero-disk-persistence RAM audio transcription port (`SHARED_03` § 3)."""

    async def transcribe_and_zero_ram_buffer(
        self,
        audio_bytes: bytearray,
        mime_type: str,
        consent: ConsentProofEnvelope,
    ) -> TranscriptResultDto: ...


@runtime_checkable
class DocumentScannerPort(Protocol):
    """Attachment table/invoice math verification & OCR port (`SHARED_03` § 3)."""

    def inspect_and_verify_attachment(
        self,
        filename: str,
        mime_type: str,
        raw_bytes: bytes,
    ) -> AttachmentMetaDto: ...

    def render_pdf_page1_thumbnail(self, raw_bytes: bytes) -> bytes | None: ...


@runtime_checkable
class PmTrackerPort(Protocol):
    """Jira / Linear / Asana / ClickUp tracker adapter port (`SHARED_03` § 3)."""

    async def create_or_comment_issue(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        project_or_issue_key: str,
        title: str,
        body: str,
    ) -> dict[str, str]: ...

    def parse_inbound_issue_webhook(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        payload: Mapping[str, Any],
    ) -> RawIngressEnvelope | None: ...


@runtime_checkable
class CrmProviderPort(Protocol):
    """Salesforce / HubSpot / Zoho / Pipedrive CRM adapter port (`SHARED_03` § 3)."""

    async def lookup_account_and_open_deals(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        email_or_domain: str,
    ) -> dict[str, Any] | None: ...

    async def append_approved_deal_note(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        deal_id: str,
        note_text: str,
        dek_scope: str,
    ) -> str: ...


@runtime_checkable
class CloudDrivePort(Protocol):
    """Google Drive / OneDrive / SharePoint / Dropbox link & ACL port (`SHARED_03` § 3)."""

    async def resolve_link_metadata_and_delta(
        self,
        tenant_id: str,
        user_id: int,
        url: str,
    ) -> dict[str, Any]: ...

    async def check_external_recipient_read_acl(
        self,
        tenant_id: str,
        user_id: int,
        url: str,
        recipient_handles: Sequence[str],
    ) -> tuple[bool, list[str]]: ...

    async def export_link_as_pdf_bytes(
        self,
        tenant_id: str,
        user_id: int,
        url: str,
    ) -> bytes: ...


@runtime_checkable
class KnowledgeWikiPort(Protocol):
    """Confluence / Notion K1 approved wiki sync port (`SHARED_03` § 3)."""

    async def sync_incremental_pages(
        self,
        tenant_id: str,
        user_id: int | None,
        provider: ExternalProviderKey,
        cursor: str | None,
    ) -> tuple[list[KnowledgeChunkDto], str | None]: ...


@runtime_checkable
class EmbeddingPort(Protocol):
    """Standalone 256d L2-normalized text embedding adapter port (`STEP_03A` § 6)."""

    async def embed_texts(self, texts: list[str]) -> list[list[float]]: ...


@runtime_checkable
class TriEngineInferencePort(EmbeddingPort, Protocol):
    """System-1 Jev, System-2 structured clamp & embedding port (`SHARED_03` § 3)."""

    async def classify_jev_heads(
        self,
        call_id: str,
        lane: PriorityLane,
        text: str,
        context: str,
        specs: Sequence[QuestionSpecPort],
    ) -> dict[str, Any]: ...

    async def run_structured_sys2(
        self,
        call_id: str,
        schema_cls: type[SchemaT],
        temp: float,
        max_in_tokens: int,
        trusted_ctx: str,
        untrusted_data: str,
    ) -> SchemaT: ...


GmailProviderPort = MailProviderPort
WhatsAppProviderPort = WhatsAppChannelPort
CrmContextPort = CrmProviderPort


__all__ = [
    "ClockPort",
    "VaultSessionHandle",
    "QuestionSpecPort",
    "VaultCipherPort",
    "SovereignVaultPort",
    "DurableInboundQueuePort",
    "TenantOrgAndKnowledgePort",
    "ExternalOAuthAndWebhookPort",
    "MailProviderPort",
    "FullThreadHydrationPort",
    "GmailProviderPort",
    "CalendarProviderPort",
    "WhatsAppChannelPort",
    "WhatsAppProviderPort",
    "EphemeralAudioPort",
    "DocumentScannerPort",
    "PmTrackerPort",
    "CrmProviderPort",
    "CrmContextPort",
    "CloudDrivePort",
    "KnowledgeWikiPort",
    "EmbeddingPort",
    "TriEngineInferencePort",
]
