# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Typed HTTP exception hierarchy, error codes, and deterministic constants (SHARED_01 § 5)."""

from __future__ import annotations

from enum import StrEnum
from typing import Any, ClassVar, Final

from mail_organizer_v1.contracts.enums import (
    AadVersionPrefix,
    BayesianPriorStrengthK,
    BlobMagicPrefix,
    BlockedArchiveExtensions,
    BreakGlassAuditEventType,
    ChatBurstQuietSeconds,
    CrisisSuppressionDays,
    DecayLambdaPerDay,
    DecayRefBoost,
    DefaultBusinessCutoffHour,
    DefaultVolatileTtlHours,
    InvoiceAlignMinConfidence,
    JevEscalateConfMin,
    JevMarginMin,
    JevShortCircuitConfMin,
    MaxActiveVaultHandles,
    MaxCommitmentTitleWords,
    MaxRamFtsChunks,
    MaxRamIndexBytes,
    OcrMinConfidence,
    PublicWebmailDomains,
    QueueLeaseSeconds,
    QueueMaxAttempts,
    RrfConstantK,
    StaffChaseCutoffBufferMinutes,
    StyleLengthMaxRatio,
    StyleLengthMinRatio,
    TenantBlobMagicPrefix,
    TenantCipherPrefix,
    TwoLaneMaxLowConcurrency,
    TwoLanePreemptMs,
    UndoHoldSeconds,
    VaultIdleEvictSeconds,
    WikiStaleDays,
)


class ErrorCode(StrEnum):
    """Canonical machine-readable error codes for MailOrganizer V2."""

    VAULT_INTEGRITY_OR_TAMPER = "VAULT_INTEGRITY_OR_TAMPER"
    PRIVACY_SCOPE_SEALED = "PRIVACY_SCOPE_SEALED"
    CONSENT_REQUIRED = "CONSENT_REQUIRED"
    MISSING_APPROVAL_SIGNATURE = "MISSING_APPROVAL_SIGNATURE"
    INVALID_HANDOVER_PAYLOAD = "INVALID_HANDOVER_PAYLOAD"
    BCC_REPLY_LEAK_BLOCKED = "BCC_REPLY_LEAK_BLOCKED"
    MISSING_PROMISED_ATTACHMENT = "MISSING_PROMISED_ATTACHMENT"
    UNSHARED_EXTERNAL_LINK_BLOCKED = "UNSHARED_EXTERNAL_LINK_BLOCKED"
    CRM_EXPORT_PRIVACY_BLOCKED = "CRM_EXPORT_PRIVACY_BLOCKED"
    STALE_DRAFT_VERSION_CONFLICT = "STALE_DRAFT_VERSION_CONFLICT"
    CONNECTOR_CIRCUIT_OPEN = "CONNECTOR_CIRCUIT_OPEN"


class MailOrganizerError(Exception):
    """Base typed exception carrying canonical ErrorCode and HTTP status mapping."""

    error_code: ClassVar[ErrorCode]
    http_status: ClassVar[int | None]
    is_degraded_fallback: ClassVar[bool] = False

    def __init__(
        self,
        message: str = "",
        *,
        details: dict[str, Any] | None = None,
    ) -> None:
        resolved_message = message or self.error_code.value
        super().__init__(resolved_message)
        self.message: str = resolved_message
        self.details: dict[str, Any] = dict(details) if details is not None else {}

    def to_error_payload(self) -> dict[str, Any]:
        """Serialize exception into a deterministic JSON-safe payload."""
        return {
            "error_code": self.error_code.value,
            "http_status": self.http_status,
            "is_degraded_fallback": self.is_degraded_fallback,
            "message": self.message,
            "details": self.details,
        }


# --- HTTP 500: Cryptographic / Tamper Integrity Failure ---


class VaultIntegrityOrTamperError(MailOrganizerError):
    """Raised on AES-GCM authentication tag failure, wrong AAD, or magic prefix mismatch."""

    error_code: ClassVar[ErrorCode] = ErrorCode.VAULT_INTEGRITY_OR_TAMPER
    http_status: ClassVar[int | None] = 500


# --- HTTP 403: Privacy Scope, Consent & Signature Gates ---


class PrivacyScopeSealedError(MailOrganizerError):
    """Raised when accessing sealed PERSONAL DEK or Mode A forbidden handover."""

    error_code: ClassVar[ErrorCode] = ErrorCode.PRIVACY_SCOPE_SEALED
    http_status: ClassVar[int | None] = 403


class ConsentRequiredError(MailOrganizerError):
    """Raised when DPDP audio/channel consent verification is missing or denied."""

    error_code: ClassVar[ErrorCode] = ErrorCode.CONSENT_REQUIRED
    http_status: ClassVar[int | None] = 403


class MissingApprovalSignatureError(MailOrganizerError):
    """Raised when an APPROVE-tier action lacks a valid owner approval signature."""

    error_code: ClassVar[ErrorCode] = ErrorCode.MISSING_APPROVAL_SIGNATURE
    http_status: ClassVar[int | None] = 403


# --- HTTP 422: Domain Safety & Validation Guards ---


class InvalidHandoverPayloadError(MailOrganizerError):
    """Raised when a Mode B continuity handover payload fails validation."""

    error_code: ClassVar[ErrorCode] = ErrorCode.INVALID_HANDOVER_PAYLOAD
    http_status: ClassVar[int | None] = 422


class BccReplyLeakBlockedError(MailOrganizerError):
    """Raised when Reply-All or recipient expansion would leak BCC status."""

    error_code: ClassVar[ErrorCode] = ErrorCode.BCC_REPLY_LEAK_BLOCKED
    http_status: ClassVar[int | None] = 422


class MissingPromisedAttachmentError(MailOrganizerError):
    """Raised when draft prose promises an attachment that is not attached."""

    error_code: ClassVar[ErrorCode] = ErrorCode.MISSING_PROMISED_ATTACHMENT
    http_status: ClassVar[int | None] = 422


class UnsharedExternalLinkBlockedError(MailOrganizerError):
    """Raised when an external cloud link lacks recipient read ACL clearance."""

    error_code: ClassVar[ErrorCode] = ErrorCode.UNSHARED_EXTERNAL_LINK_BLOCKED
    http_status: ClassVar[int | None] = 422


class CrmExportPrivacyBlockedError(MailOrganizerError):
    """Raised when attempting to export PERSONAL-scoped data to shared CRM."""

    error_code: ClassVar[ErrorCode] = ErrorCode.CRM_EXPORT_PRIVACY_BLOCKED
    http_status: ClassVar[int | None] = 422


# --- HTTP 409: Optimistic Concurrency Conflict ---


class StaleDraftVersionConflictError(MailOrganizerError):
    """Raised when mutating or approving a superseded draft_version."""

    error_code: ClassVar[ErrorCode] = ErrorCode.STALE_DRAFT_VERSION_CONFLICT
    http_status: ClassVar[int | None] = 409


# --- Non-Blocking Degraded Fallback ---


class ConnectorCircuitOpenError(MailOrganizerError):
    """Raised when an external provider circuit breaker is open (non-blocking fallback)."""

    error_code: ClassVar[ErrorCode] = ErrorCode.CONNECTOR_CIRCUIT_OPEN
    http_status: ClassVar[int | None] = None
    is_degraded_fallback: ClassVar[bool] = True


ERROR_HTTP_STATUS_MAP: Final[dict[type[MailOrganizerError], int | None]] = {
    VaultIntegrityOrTamperError: 500,
    PrivacyScopeSealedError: 403,
    ConsentRequiredError: 403,
    MissingApprovalSignatureError: 403,
    InvalidHandoverPayloadError: 422,
    BccReplyLeakBlockedError: 422,
    MissingPromisedAttachmentError: 422,
    UnsharedExternalLinkBlockedError: 422,
    CrmExportPrivacyBlockedError: 422,
    StaleDraftVersionConflictError: 409,
    ConnectorCircuitOpenError: None,
}

ERROR_CODE_HTTP_STATUS_MAP: Final[dict[ErrorCode, int | None]] = {
    exc_cls.error_code: status for exc_cls, status in ERROR_HTTP_STATUS_MAP.items()
}

__all__ = [
    "ErrorCode",
    "MailOrganizerError",
    "VaultIntegrityOrTamperError",
    "PrivacyScopeSealedError",
    "ConsentRequiredError",
    "MissingApprovalSignatureError",
    "InvalidHandoverPayloadError",
    "BccReplyLeakBlockedError",
    "MissingPromisedAttachmentError",
    "UnsharedExternalLinkBlockedError",
    "CrmExportPrivacyBlockedError",
    "StaleDraftVersionConflictError",
    "ConnectorCircuitOpenError",
    "ERROR_HTTP_STATUS_MAP",
    "ERROR_CODE_HTTP_STATUS_MAP",
    # Re-exported deterministic constants from SHARED_01 § 5
    "AadVersionPrefix",
    "BlobMagicPrefix",
    "TenantCipherPrefix",
    "TenantBlobMagicPrefix",
    "BreakGlassAuditEventType",
    "MaxRamFtsChunks",
    "MaxRamIndexBytes",
    "MaxActiveVaultHandles",
    "VaultIdleEvictSeconds",
    "QueueLeaseSeconds",
    "QueueMaxAttempts",
    "UndoHoldSeconds",
    "ChatBurstQuietSeconds",
    "TwoLaneMaxLowConcurrency",
    "TwoLanePreemptMs",
    "StaffChaseCutoffBufferMinutes",
    "MaxCommitmentTitleWords",
    "DefaultVolatileTtlHours",
    "CrisisSuppressionDays",
    "WikiStaleDays",
    "DefaultBusinessCutoffHour",
    "BayesianPriorStrengthK",
    "StyleLengthMinRatio",
    "StyleLengthMaxRatio",
    "RrfConstantK",
    "DecayLambdaPerDay",
    "DecayRefBoost",
    "JevEscalateConfMin",
    "JevShortCircuitConfMin",
    "JevMarginMin",
    "OcrMinConfidence",
    "InvoiceAlignMinConfidence",
    "PublicWebmailDomains",
    "BlockedArchiveExtensions",
]
