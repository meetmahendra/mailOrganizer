# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Privacy envelopes, zero-knowledge AAD coordinates, and Mode A/B policy helpers."""

from __future__ import annotations

from datetime import datetime
from pathlib import PurePath

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from mail_organizer_v1.contracts.enums import (
    BlockedArchiveExtensions,
    ChannelKind,
    DekScope,
    DpdpConsentMode,
    PrivacyMode,
    PublicWebmailDomains,
    TenantKeyScope,
)
from mail_organizer_v1.contracts.errors import (
    ConsentRequiredError,
    InvalidHandoverPayloadError,
    PrivacyScopeSealedError,
)


def _validate_aad_segment(value: str, field_name: str, *, forbid_pipe: bool = True) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must not be empty.")
    if forbid_pipe and "|" in cleaned:
        raise ValueError(f"{field_name} must not contain the '|' AAD delimiter.")
    return cleaned


class AadCoordinates(BaseModel):
    """Per-user vault cell AAD coordinates (`SHARED_02` § 2 & `STEP_01` § 2.2)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    tenant_id: str
    user_id: int
    table_name: str
    row_pk: str
    column_name: str
    dek_scope: DekScope

    @field_validator("tenant_id")
    @classmethod
    def _check_tenant_id(cls, v: str) -> str:
        return _validate_aad_segment(v, "tenant_id")

    @field_validator("table_name")
    @classmethod
    def _check_table_name(cls, v: str) -> str:
        return _validate_aad_segment(v, "table_name")

    @field_validator("row_pk")
    @classmethod
    def _check_row_pk(cls, v: str) -> str:
        return _validate_aad_segment(v, "row_pk")

    @field_validator("column_name")
    @classmethod
    def _check_column_name(cls, v: str) -> str:
        return _validate_aad_segment(v, "column_name")

    def to_aad_bytes(self) -> bytes:
        """Encode canonical per-user AAD bytes per `STEP_01` § 2.2."""
        return (
            f"{self.tenant_id}|{self.user_id}|{self.table_name}|"
            f"{self.row_pk}|{self.column_name}|{self.dek_scope.value}"
        ).encode("utf-8")


class TenantAadCoordinates(BaseModel):
    """Shared tenant Plane B1 cell AAD coordinates (`SHARED_02` § 2 & `STEP_01` § 2.3)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    tenant_id: str
    table_name: str
    row_pk: str
    column_name: str
    key_scope: TenantKeyScope

    @field_validator("tenant_id")
    @classmethod
    def _check_tenant_id(cls, v: str) -> str:
        return _validate_aad_segment(v, "tenant_id")

    @field_validator("table_name")
    @classmethod
    def _check_table_name(cls, v: str) -> str:
        return _validate_aad_segment(v, "table_name")

    @field_validator("row_pk")
    @classmethod
    def _check_row_pk(cls, v: str) -> str:
        return _validate_aad_segment(v, "row_pk")

    @field_validator("column_name")
    @classmethod
    def _check_column_name(cls, v: str) -> str:
        return _validate_aad_segment(v, "column_name")

    def to_aad_bytes(self) -> bytes:
        """Encode canonical shared-tenant AAD bytes per `STEP_01` § 2.3."""
        return (
            f"{self.tenant_id}|{self.table_name}|{self.row_pk}|"
            f"{self.column_name}|{self.key_scope.value}"
        ).encode("utf-8")


class UnlockedVaultKeys(BaseModel):
    """In-RAM unlocked DEKs and blind-index HMAC key (`SHARED_02` § 2)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    tenant_id: str
    user_id: int
    privacy_mode: PrivacyMode
    dek_work: bytes = Field(repr=False)
    dek_personal: bytes | None = Field(default=None, repr=False)
    k_hmac: bytes = Field(repr=False)
    is_break_glass_handover: bool = False
    lease_expires_utc: datetime | None = None

    @field_validator("dek_work", "k_hmac")
    @classmethod
    def _check_32_byte_key(cls, v: bytes) -> bytes:
        if len(v) != 32:
            raise ValueError("Vault symmetric keys must be exactly 32 bytes (256 bits).")
        return v

    @field_validator("dek_personal")
    @classmethod
    def _check_optional_32_byte_key(cls, v: bytes | None) -> bytes | None:
        if v is not None and len(v) != 32:
            raise ValueError("dek_personal must be None or exactly 32 bytes (256 bits).")
        return v

    @model_validator(mode="after")
    def _validate_mode_invariants(self) -> UnlockedVaultKeys:
        if (
            self.privacy_mode == PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE
            and self.is_break_glass_handover
        ):
            raise ValueError("MODE_A_STRICT_ZERO_KNOWLEDGE forbids break-glass handover keys.")
        if self.is_break_glass_handover and self.dek_personal is not None:
            raise ValueError("Break-glass continuity handover must never expose dek_personal.")
        return self

    def resolve_dek(self, scope: DekScope, *, now_utc: datetime | None = None) -> bytes:
        """Resolve the 256-bit DEK for `scope`, enforcing PERSONAL seal and handover lease."""
        if (
            self.lease_expires_utc is not None
            and now_utc is not None
            and now_utc >= self.lease_expires_utc
        ):
            raise PrivacyScopeSealedError("Continuity handover lease has expired.")
        if scope == DekScope.WORK:
            return self.dek_work
        if self.dek_personal is None:
            raise PrivacyScopeSealedError("PERSONAL DEK scope is sealed.")
        return self.dek_personal


class ContinuityHandoverRequest(BaseModel):
    """Audited Mode B continuity handover request (`SHARED_02` § 2)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    tenant_id: str
    admin_user_id: int
    target_user_id: int
    backup_assignee_email: str
    reason_code: str
    ticket_reference: str


class ConsentProofEnvelope(BaseModel):
    """DPDP consent verification envelope for audio/channel processing (`SHARED_02` § 2)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    channel: ChannelKind
    external_ref_id: str
    policy_mode: DpdpConsentMode
    all_parties_consented: bool
    proof_payload_sha256: str
    recorded_at_utc: datetime


# ============================================================================
# Privacy & Zero-Knowledge Policy Helpers
# ============================================================================


def build_user_aad_bytes(aad: AadCoordinates) -> bytes:
    """Return canonical UTF-8 AAD byte sequence for a per-user vault column."""
    return aad.to_aad_bytes()


def build_tenant_aad_bytes(aad: TenantAadCoordinates) -> bytes:
    """Return canonical UTF-8 AAD byte sequence for a shared-tenant Plane B1 column."""
    return aad.to_aad_bytes()


def validate_handover_allowed(
    privacy_mode: PrivacyMode,
    req: ContinuityHandoverRequest,
) -> None:
    """Enforce Mode A vs Mode B handover invariants and payload completeness."""
    if privacy_mode == PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE:
        raise PrivacyScopeSealedError(
            "MODE_A_STRICT_ZERO_KNOWLEDGE mathematically forbids continuity escrow unwrap."
        )
    if (
        not req.tenant_id.strip()
        or req.admin_user_id <= 0
        or req.target_user_id <= 0
        or req.admin_user_id == req.target_user_id
        or "@" not in req.backup_assignee_email
        or not req.reason_code.strip()
        or not req.ticket_reference.strip()
    ):
        raise InvalidHandoverPayloadError(
            "ContinuityHandoverRequest failed completeness or separation-of-duties checks."
        )


def enforce_dpdp_consent(consent: ConsentProofEnvelope) -> None:
    """Raise `ConsentRequiredError` when DPDP consent requirements are not satisfied."""
    sha = consent.proof_payload_sha256.strip().lower()
    is_valid_hex64 = len(sha) == 64 and all(c in "0123456789abcdef" for c in sha)
    if not is_valid_hex64 or not consent.external_ref_id.strip():
        raise ConsentRequiredError("Missing or malformed cryptographic consent proof SHA-256.")
    if (
        consent.policy_mode == DpdpConsentMode.ALL_PARTY_CONSENT
        and not consent.all_parties_consented
    ):
        raise ConsentRequiredError("ALL_PARTY_CONSENT requires all_parties_consented=True.")


def is_public_webmail_domain(domain_or_email: str) -> bool:
    """Return True if `domain_or_email` resolves to a public consumer webmail domain."""
    cleaned = domain_or_email.strip().lower()
    if "@" in cleaned:
        cleaned = cleaned.rsplit("@", 1)[1]
    return cleaned in PublicWebmailDomains


def is_blocked_archive_filename(filename: str) -> bool:
    """Return True if `filename` has an executable/script extension blocked by safety policy."""
    suffixes = [s.lower() for s in PurePath(filename.strip()).suffixes]
    return any(ext in BlockedArchiveExtensions for ext in suffixes)


__all__ = [
    "AadCoordinates",
    "TenantAadCoordinates",
    "UnlockedVaultKeys",
    "ContinuityHandoverRequest",
    "ConsentProofEnvelope",
    "build_user_aad_bytes",
    "build_tenant_aad_bytes",
    "validate_handover_allowed",
    "enforce_dpdp_consent",
    "is_public_webmail_domain",
    "is_blocked_archive_filename",
]
