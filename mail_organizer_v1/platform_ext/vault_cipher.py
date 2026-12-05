# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Zero-knowledge per-user & shared-tenant AES-256-GCM AAD envelope cipher (`STEP_01` § 2).

Implements:
- `MO2:v1:` per-user `WORK` / `PERSONAL` DEK envelope encryption & `MO2B\\x01` blob encryption
- `Mode A` (`MODE_A_STRICT_ZERO_KNOWLEDGE`) vs `Mode B` (`MODE_B_AUDITED_CONTINUITY_ESCROW` RSA-4096 OAEP)
- `MO2T:v1:` / `MO2TB\\x01` shared Plane B1 `TenantVault` (`TENANT_SECRET`) & `TenantKnowledgeDEK` (`TENANT_KNOWLEDGE`)
- Key rotation (`rotate_user_kek`) & canonical blind-index HMAC-SHA256
"""

from __future__ import annotations

import base64
import binascii
from datetime import datetime
import hashlib
import hmac
import os
from typing import Final

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from pydantic import BaseModel, ConfigDict

from mail_organizer_v1.contracts.clock import ClockPort
from mail_organizer_v1.contracts.enums import (
    AadVersionPrefix,
    BlobMagicPrefix,
    DekScope,
    PrivacyMode,
    TenantBlobMagicPrefix,
    TenantCipherPrefix,
    TenantKeyScope,
)
from mail_organizer_v1.contracts.errors import (
    InvalidHandoverPayloadError,
    PrivacyScopeSealedError,
    VaultIntegrityOrTamperError,
)
from mail_organizer_v1.contracts.privacy import (
    AadCoordinates,
    ContinuityHandoverRequest,
    TenantAadCoordinates,
    UnlockedVaultKeys,
    validate_handover_allowed,
)

NONCE_BYTES_LEN: Final[int] = 12
GCM_TAG_BYTES_LEN: Final[int] = 16
DEK_BYTES_LEN: Final[int] = 32
MIN_WRAPPED_DEK_LEN: Final[int] = NONCE_BYTES_LEN + DEK_BYTES_LEN + GCM_TAG_BYTES_LEN

KEK_USER_INFO: Final[bytes] = b"mo2-kek-v1"
WRAP_WORK_AAD_PREFIX: Final[bytes] = b"mo2-wrap-work|"
WRAP_PERSONAL_AAD_PREFIX: Final[bytes] = b"mo2-wrap-personal|"
ESCROW_OAEP_LABEL: Final[bytes] = b"mo2-escrow-work-v1"
BLIND_INDEX_INFO: Final[bytes] = b"mo2-blind-index-v1"

TENANT_SECRET_INFO: Final[bytes] = b"mo2-tenant-secret-v1"
TENANT_KNOWLEDGE_INFO: Final[bytes] = b"mo2-tenant-k1-v1"
TENANT_HMAC_INFO: Final[bytes] = b"mo2-tenant-hmac-v1"


class VaultHeaderBundle(BaseModel):
    """Sealed header material plus active in-RAM keys produced on vault init/rotation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: int = 1
    privacy_mode: PrivacyMode
    wrapped_dek_work: bytes
    wrapped_dek_personal: bytes
    wrapped_dek_work_escrow: bytes | None = None
    hmac_salt: bytes
    created_at_utc: datetime
    rotated_at_utc: datetime | None = None
    unlocked_keys: UnlockedVaultKeys


def _validate_master_key(master_key: bytes) -> bytes:
    if len(master_key) < 32:
        raise ValueError("platform_master_key_bytes must be at least 32 bytes (256 bits).")
    return master_key


def _strict_urlsafe_b64encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii")


def _strict_urlsafe_b64decode(encoded: str) -> bytes:
    try:
        raw_ascii = encoded.encode("ascii")
        if len(raw_ascii) % 4 != 0:
            raise VaultIntegrityOrTamperError("Malformed base64 ciphertext padding.")
        return base64.b64decode(raw_ascii, altchars=b"-_", validate=True)
    except (UnicodeEncodeError, binascii.Error, ValueError) as exc:
        raise VaultIntegrityOrTamperError("Invalid base64 encoding in ciphertext.") from exc


def _uid_wrap_bytes(tenant_id: str, user_id: int) -> bytes:
    cleaned = tenant_id.strip()
    if not cleaned:
        raise ValueError("tenant_id must not be empty.")
    return f"{cleaned}|{user_id}".encode("utf-8")


def _load_rsa_public_key(
    pub_key: rsa.RSAPublicKey | bytes | str,
) -> rsa.RSAPublicKey:
    if isinstance(pub_key, rsa.RSAPublicKey):
        loaded = pub_key
    else:
        pem_bytes = pub_key.encode("utf-8") if isinstance(pub_key, str) else pub_key
        try:
            key_obj = serialization.load_pem_public_key(pem_bytes)
        except (ValueError, TypeError) as exc:
            raise InvalidHandoverPayloadError("Invalid RSA public key PEM.") from exc
        if not isinstance(key_obj, rsa.RSAPublicKey):
            raise InvalidHandoverPayloadError("Escrow public key must be an RSA key.")
        loaded = key_obj
    if loaded.key_size < 2048:
        raise InvalidHandoverPayloadError("Escrow RSA key size must be at least 2048 bits.")
    return loaded


def _load_rsa_private_key(
    priv_key: rsa.RSAPrivateKey | bytes | str,
    password: bytes | None = None,
) -> rsa.RSAPrivateKey:
    if isinstance(priv_key, rsa.RSAPrivateKey):
        return priv_key
    pem_bytes = priv_key.encode("utf-8") if isinstance(priv_key, str) else priv_key
    try:
        key_obj = serialization.load_pem_private_key(pem_bytes, password=password)
    except (ValueError, TypeError) as exc:
        raise InvalidHandoverPayloadError("Invalid RSA private key PEM.") from exc
    if not isinstance(key_obj, rsa.RSAPrivateKey):
        raise InvalidHandoverPayloadError("Escrow private key must be an RSA key.")
    return key_obj


def generate_escrow_rsa4096_keypair() -> tuple[str, str]:
    """Generate a PEM-encoded `(private_key_pem, public_key_pem)` RSA-4096 escrow keypair."""
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=4096)
    priv_pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("ascii")
    pub_pem = (
        private_key.public_key()
        .public_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PublicFormat.SubjectPublicKeyInfo,
        )
        .decode("ascii")
    )
    return priv_pem, pub_pem


def derive_user_kek(
    platform_master_key_bytes: bytes,
    user_secret_salt_bytes: bytes,
) -> bytes:
    """Derive 256-bit Master User KEK via HKDF-SHA256 (`STEP_01` § 2.1.1)."""
    _validate_master_key(platform_master_key_bytes)
    if len(user_secret_salt_bytes) < 16:
        raise ValueError("user_secret_salt_bytes must be at least 16 bytes.")
    return HKDF(
        algorithm=hashes.SHA256(),
        length=DEK_BYTES_LEN,
        salt=user_secret_salt_bytes,
        info=KEK_USER_INFO,
    ).derive(platform_master_key_bytes)


def derive_blind_index_key(dek_work: bytes, hmac_salt: bytes) -> bytes:
    """Derive `k_hmac` from `dek_work` and `hmac_salt` (`STEP_01` § 2.1.2)."""
    if len(dek_work) != DEK_BYTES_LEN:
        raise ValueError("dek_work must be exactly 32 bytes.")
    if len(hmac_salt) < 16:
        raise ValueError("hmac_salt must be at least 16 bytes.")
    return HKDF(
        algorithm=hashes.SHA256(),
        length=DEK_BYTES_LEN,
        salt=hmac_salt,
        info=BLIND_INDEX_INFO,
    ).derive(dek_work)


def compute_blind_hmac(canonical_value: str, k_hmac: bytes) -> str:
    """Compute 64-char hex HMAC-SHA256 blind index (`STEP_01` § 2.2)."""
    if len(k_hmac) != DEK_BYTES_LEN:
        raise ValueError("k_hmac must be exactly 32 bytes.")
    normalized = canonical_value.strip().lower().encode("utf-8")
    return hmac.new(k_hmac, normalized, hashlib.sha256).hexdigest()


def initialize_vault_keys(
    *,
    tenant_id: str,
    user_id: int,
    privacy_mode: PrivacyMode,
    platform_master_key_bytes: bytes,
    user_secret_salt_bytes: bytes,
    created_at_utc: datetime,
    escrow_rsa4096_pub: rsa.RSAPublicKey | bytes | str | None = None,
) -> VaultHeaderBundle:
    """Generate DEKs, wrap under `kek_user` (and optional Mode B RSA-4096 OAEP), and return bundle."""
    kek_user = derive_user_kek(platform_master_key_bytes, user_secret_salt_bytes)
    dek_work = os.urandom(DEK_BYTES_LEN)
    dek_personal = os.urandom(DEK_BYTES_LEN)
    hmac_salt = os.urandom(DEK_BYTES_LEN)
    uid_bytes = _uid_wrap_bytes(tenant_id, user_id)

    aes_kek = AESGCM(kek_user)
    nonce_w = os.urandom(NONCE_BYTES_LEN)
    wrapped_dek_work = nonce_w + aes_kek.encrypt(
        nonce_w, dek_work, WRAP_WORK_AAD_PREFIX + uid_bytes
    )
    nonce_p = os.urandom(NONCE_BYTES_LEN)
    wrapped_dek_personal = nonce_p + aes_kek.encrypt(
        nonce_p, dek_personal, WRAP_PERSONAL_AAD_PREFIX + uid_bytes
    )

    wrapped_dek_work_escrow: bytes | None = None
    if privacy_mode == PrivacyMode.MODE_B_AUDITED_CONTINUITY_ESCROW:
        if escrow_rsa4096_pub is None:
            raise InvalidHandoverPayloadError(
                "MODE_B_AUDITED_CONTINUITY_ESCROW requires escrow_rsa4096_pub."
            )
        pub = _load_rsa_public_key(escrow_rsa4096_pub)
        # Strictly wrap ONLY dek_work — NEVER wrap dek_personal!
        wrapped_dek_work_escrow = pub.encrypt(
            dek_work,
            padding.OAEP(
                mgf=padding.MGF1(algorithm=hashes.SHA256()),
                algorithm=hashes.SHA256(),
                label=ESCROW_OAEP_LABEL,
            ),
        )

    k_hmac = derive_blind_index_key(dek_work, hmac_salt)
    unlocked = UnlockedVaultKeys(
        tenant_id=tenant_id,
        user_id=user_id,
        privacy_mode=privacy_mode,
        dek_work=dek_work,
        dek_personal=dek_personal,
        k_hmac=k_hmac,
        is_break_glass_handover=False,
        lease_expires_utc=None,
    )
    return VaultHeaderBundle(
        schema_version=1,
        privacy_mode=privacy_mode,
        wrapped_dek_work=wrapped_dek_work,
        wrapped_dek_personal=wrapped_dek_personal,
        wrapped_dek_work_escrow=wrapped_dek_work_escrow,
        hmac_salt=hmac_salt,
        created_at_utc=created_at_utc,
        rotated_at_utc=None,
        unlocked_keys=unlocked,
    )


def unlock_vault_keys(
    *,
    tenant_id: str,
    user_id: int,
    privacy_mode: PrivacyMode,
    wrapped_dek_work: bytes,
    wrapped_dek_personal: bytes,
    hmac_salt: bytes,
    platform_master_key_bytes: bytes,
    user_secret_salt_bytes: bytes,
) -> UnlockedVaultKeys:
    """Unwrap `dek_work` and `dek_personal` using the user's derived `kek_user`."""
    if (
        len(wrapped_dek_work) < MIN_WRAPPED_DEK_LEN
        or len(wrapped_dek_personal) < MIN_WRAPPED_DEK_LEN
    ):
        raise VaultIntegrityOrTamperError("Wrapped DEK blob is truncated or malformed.")
    kek_user = derive_user_kek(platform_master_key_bytes, user_secret_salt_bytes)
    uid_bytes = _uid_wrap_bytes(tenant_id, user_id)
    aes_kek = AESGCM(kek_user)
    try:
        dek_work = aes_kek.decrypt(
            wrapped_dek_work[:NONCE_BYTES_LEN],
            wrapped_dek_work[NONCE_BYTES_LEN:],
            WRAP_WORK_AAD_PREFIX + uid_bytes,
        )
        dek_personal = aes_kek.decrypt(
            wrapped_dek_personal[:NONCE_BYTES_LEN],
            wrapped_dek_personal[NONCE_BYTES_LEN:],
            WRAP_PERSONAL_AAD_PREFIX + uid_bytes,
        )
    except InvalidTag as exc:
        raise VaultIntegrityOrTamperError("Failed to unwrap user vault DEKs.") from exc

    k_hmac = derive_blind_index_key(dek_work, hmac_salt)
    return UnlockedVaultKeys(
        tenant_id=tenant_id,
        user_id=user_id,
        privacy_mode=privacy_mode,
        dek_work=dek_work,
        dek_personal=dek_personal,
        k_hmac=k_hmac,
        is_break_glass_handover=False,
        lease_expires_utc=None,
    )


def unwrap_mode_b_escrow(
    *,
    privacy_mode: PrivacyMode,
    wrapped_dek_work_escrow: bytes | None,
    hmac_salt: bytes,
    escrow_rsa4096_priv: rsa.RSAPrivateKey | bytes | str,
    request: ContinuityHandoverRequest,
    now_utc: datetime,
    lease_expires_utc: datetime,
) -> UnlockedVaultKeys:
    """Break-glass Mode B unwrap returning `WORK`-only keys (`dek_personal=None`)."""
    validate_handover_allowed(privacy_mode, request)
    if wrapped_dek_work_escrow is None:
        raise PrivacyScopeSealedError("Vault header has no continuity escrow blob.")
    if lease_expires_utc <= now_utc:
        raise InvalidHandoverPayloadError("lease_expires_utc must be strictly in the future.")

    priv = _load_rsa_private_key(escrow_rsa4096_priv)
    try:
        dek_work = priv.decrypt(
            wrapped_dek_work_escrow,
            padding.OAEP(
                mgf=padding.MGF1(algorithm=hashes.SHA256()),
                algorithm=hashes.SHA256(),
                label=ESCROW_OAEP_LABEL,
            ),
        )
    except ValueError as exc:
        raise VaultIntegrityOrTamperError("RSA-OAEP continuity escrow unwrap failed.") from exc

    if len(dek_work) != DEK_BYTES_LEN:
        raise VaultIntegrityOrTamperError("Unwrapped escrow DEK has unexpected byte length.")

    k_hmac = derive_blind_index_key(dek_work, hmac_salt)
    return UnlockedVaultKeys(
        tenant_id=request.tenant_id,
        user_id=request.target_user_id,
        privacy_mode=privacy_mode,
        dek_work=dek_work,
        dek_personal=None,
        k_hmac=k_hmac,
        is_break_glass_handover=True,
        lease_expires_utc=lease_expires_utc,
    )


def rotate_user_kek(
    *,
    existing_bundle: VaultHeaderBundle,
    old_master_key_bytes: bytes,
    old_user_salt_bytes: bytes,
    new_master_key_bytes: bytes,
    new_user_salt_bytes: bytes,
    rotated_at_utc: datetime,
    new_privacy_mode: PrivacyMode | None = None,
    escrow_rsa4096_pub: rsa.RSAPublicKey | bytes | str | None = None,
) -> VaultHeaderBundle:
    """Re-wrap `dek_work` and `dek_personal` under a rotated `kek_user` without re-encrypting rows."""
    unlocked = unlock_vault_keys(
        tenant_id=existing_bundle.unlocked_keys.tenant_id,
        user_id=existing_bundle.unlocked_keys.user_id,
        privacy_mode=existing_bundle.privacy_mode,
        wrapped_dek_work=existing_bundle.wrapped_dek_work,
        wrapped_dek_personal=existing_bundle.wrapped_dek_personal,
        hmac_salt=existing_bundle.hmac_salt,
        platform_master_key_bytes=old_master_key_bytes,
        user_secret_salt_bytes=old_user_salt_bytes,
    )
    assert unlocked.dek_personal is not None

    target_mode = new_privacy_mode if new_privacy_mode is not None else existing_bundle.privacy_mode
    new_kek = derive_user_kek(new_master_key_bytes, new_user_salt_bytes)
    uid_bytes = _uid_wrap_bytes(unlocked.tenant_id, unlocked.user_id)
    aes_new = AESGCM(new_kek)

    nonce_w = os.urandom(NONCE_BYTES_LEN)
    wrapped_w = nonce_w + aes_new.encrypt(
        nonce_w, unlocked.dek_work, WRAP_WORK_AAD_PREFIX + uid_bytes
    )
    nonce_p = os.urandom(NONCE_BYTES_LEN)
    wrapped_p = nonce_p + aes_new.encrypt(
        nonce_p, unlocked.dek_personal, WRAP_PERSONAL_AAD_PREFIX + uid_bytes
    )

    wrapped_escrow: bytes | None = None
    if target_mode == PrivacyMode.MODE_B_AUDITED_CONTINUITY_ESCROW:
        if escrow_rsa4096_pub is not None:
            pub = _load_rsa_public_key(escrow_rsa4096_pub)
            wrapped_escrow = pub.encrypt(
                unlocked.dek_work,
                padding.OAEP(
                    mgf=padding.MGF1(algorithm=hashes.SHA256()),
                    algorithm=hashes.SHA256(),
                    label=ESCROW_OAEP_LABEL,
                ),
            )
        elif existing_bundle.wrapped_dek_work_escrow is not None:
            wrapped_escrow = existing_bundle.wrapped_dek_work_escrow
        else:
            raise InvalidHandoverPayloadError(
                "Transitioning to MODE_B_AUDITED_CONTINUITY_ESCROW requires escrow_rsa4096_pub."
            )

    refreshed_unlocked = UnlockedVaultKeys(
        tenant_id=unlocked.tenant_id,
        user_id=unlocked.user_id,
        privacy_mode=target_mode,
        dek_work=unlocked.dek_work,
        dek_personal=unlocked.dek_personal,
        k_hmac=unlocked.k_hmac,
        is_break_glass_handover=False,
        lease_expires_utc=None,
    )
    return VaultHeaderBundle(
        schema_version=existing_bundle.schema_version,
        privacy_mode=target_mode,
        wrapped_dek_work=wrapped_w,
        wrapped_dek_personal=wrapped_p,
        wrapped_dek_work_escrow=wrapped_escrow,
        hmac_salt=existing_bundle.hmac_salt,
        created_at_utc=existing_bundle.created_at_utc,
        rotated_at_utc=rotated_at_utc,
        unlocked_keys=refreshed_unlocked,
    )


# ============================================================================
# Shared Plane B1: TenantVault & TenantKnowledgeDEK (`STEP_01` § 2.3)
# ============================================================================


class TenantVault:
    """Plane B1 `TENANT_SECRET` envelope cipher (`client_id_enc`, `client_secret_enc`, `webhook_secret_enc`)."""

    def __init__(self, platform_master_key_bytes: bytes) -> None:
        self._master_key: bytes = _validate_master_key(platform_master_key_bytes)

    def derive_dek(self, tenant_id: str) -> bytes:
        cleaned = tenant_id.strip()
        if not cleaned:
            raise ValueError("tenant_id must not be empty.")
        return HKDF(
            algorithm=hashes.SHA256(),
            length=DEK_BYTES_LEN,
            salt=cleaned.encode("utf-8"),
            info=TENANT_SECRET_INFO,
        ).derive(self._master_key)

    def encrypt_text(self, plaintext: str, aad: TenantAadCoordinates) -> str:
        if aad.key_scope != TenantKeyScope.TENANT_SECRET:
            raise VaultIntegrityOrTamperError(
                "TenantVault only accepts TenantKeyScope.TENANT_SECRET."
            )
        dek = self.derive_dek(aad.tenant_id)
        nonce = os.urandom(NONCE_BYTES_LEN)
        ct = AESGCM(dek).encrypt(nonce, plaintext.encode("utf-8"), aad.to_aad_bytes())
        return f"{TenantCipherPrefix}S:{_strict_urlsafe_b64encode(nonce + ct)}"

    def decrypt_text(self, ciphertext: str, aad: TenantAadCoordinates) -> str:
        if aad.key_scope != TenantKeyScope.TENANT_SECRET:
            raise VaultIntegrityOrTamperError(
                "TenantVault only accepts TenantKeyScope.TENANT_SECRET."
            )
        expected_prefix = f"{TenantCipherPrefix}S:"
        if not ciphertext.startswith(expected_prefix):
            raise VaultIntegrityOrTamperError("Missing or mismatched MO2T:v1:S: prefix.")
        payload = _strict_urlsafe_b64decode(ciphertext[len(expected_prefix) :])
        if len(payload) < NONCE_BYTES_LEN + GCM_TAG_BYTES_LEN:
            raise VaultIntegrityOrTamperError("Truncated tenant secret ciphertext.")
        dek = self.derive_dek(aad.tenant_id)
        try:
            pt_bytes = AESGCM(dek).decrypt(
                payload[:NONCE_BYTES_LEN],
                payload[NONCE_BYTES_LEN:],
                aad.to_aad_bytes(),
            )
            return pt_bytes.decode("utf-8")
        except (InvalidTag, UnicodeDecodeError) as exc:
            raise VaultIntegrityOrTamperError("Tenant secret AAD or GCM tag verification failed.") from exc

    def encrypt_blob(self, raw: bytes, aad: TenantAadCoordinates) -> bytes:
        if aad.key_scope != TenantKeyScope.TENANT_SECRET:
            raise VaultIntegrityOrTamperError(
                "TenantVault only accepts TenantKeyScope.TENANT_SECRET."
            )
        dek = self.derive_dek(aad.tenant_id)
        nonce = os.urandom(NONCE_BYTES_LEN)
        ct = AESGCM(dek).encrypt(nonce, raw, aad.to_aad_bytes())
        return TenantBlobMagicPrefix + b"S" + nonce + ct

    def decrypt_blob(self, cipher: bytes, aad: TenantAadCoordinates) -> bytes:
        if aad.key_scope != TenantKeyScope.TENANT_SECRET:
            raise VaultIntegrityOrTamperError(
                "TenantVault only accepts TenantKeyScope.TENANT_SECRET."
            )
        header = TenantBlobMagicPrefix + b"S"
        if len(cipher) < len(header) + NONCE_BYTES_LEN + GCM_TAG_BYTES_LEN or not cipher.startswith(header):
            raise VaultIntegrityOrTamperError("Malformed or truncated MO2TB\\x01S blob.")
        offset = len(header)
        nonce = cipher[offset : offset + NONCE_BYTES_LEN]
        body = cipher[offset + NONCE_BYTES_LEN :]
        dek = self.derive_dek(aad.tenant_id)
        try:
            return AESGCM(dek).decrypt(nonce, body, aad.to_aad_bytes())
        except InvalidTag as exc:
            raise VaultIntegrityOrTamperError("Tenant secret blob AAD or tag verification failed.") from exc


class TenantKnowledgeDEK:
    """Plane B1 `TENANT_KNOWLEDGE` (`K1` approved wiki chunks & embeddings) cipher + blind HMAC."""

    def __init__(self, platform_master_key_bytes: bytes) -> None:
        self._master_key: bytes = _validate_master_key(platform_master_key_bytes)

    def derive_dek(self, tenant_id: str) -> bytes:
        cleaned = tenant_id.strip()
        if not cleaned:
            raise ValueError("tenant_id must not be empty.")
        return HKDF(
            algorithm=hashes.SHA256(),
            length=DEK_BYTES_LEN,
            salt=cleaned.encode("utf-8"),
            info=TENANT_KNOWLEDGE_INFO,
        ).derive(self._master_key)

    def derive_hmac_key(self, tenant_id: str) -> bytes:
        dek_k1 = self.derive_dek(tenant_id)
        return HKDF(
            algorithm=hashes.SHA256(),
            length=DEK_BYTES_LEN,
            salt=tenant_id.strip().encode("utf-8"),
            info=TENANT_HMAC_INFO,
        ).derive(dek_k1)

    def blind_hmac(self, tenant_id: str, canonical_value: str) -> str:
        return compute_blind_hmac(canonical_value, self.derive_hmac_key(tenant_id))

    def encrypt_text(self, plaintext: str, aad: TenantAadCoordinates) -> str:
        if aad.key_scope != TenantKeyScope.TENANT_KNOWLEDGE:
            raise VaultIntegrityOrTamperError(
                "TenantKnowledgeDEK only accepts TenantKeyScope.TENANT_KNOWLEDGE."
            )
        dek = self.derive_dek(aad.tenant_id)
        nonce = os.urandom(NONCE_BYTES_LEN)
        ct = AESGCM(dek).encrypt(nonce, plaintext.encode("utf-8"), aad.to_aad_bytes())
        return f"{TenantCipherPrefix}K:{_strict_urlsafe_b64encode(nonce + ct)}"

    def decrypt_text(self, ciphertext: str, aad: TenantAadCoordinates) -> str:
        if aad.key_scope != TenantKeyScope.TENANT_KNOWLEDGE:
            raise VaultIntegrityOrTamperError(
                "TenantKnowledgeDEK only accepts TenantKeyScope.TENANT_KNOWLEDGE."
            )
        expected_prefix = f"{TenantCipherPrefix}K:"
        if not ciphertext.startswith(expected_prefix):
            raise VaultIntegrityOrTamperError("Missing or mismatched MO2T:v1:K: prefix.")
        payload = _strict_urlsafe_b64decode(ciphertext[len(expected_prefix) :])
        if len(payload) < NONCE_BYTES_LEN + GCM_TAG_BYTES_LEN:
            raise VaultIntegrityOrTamperError("Truncated tenant knowledge ciphertext.")
        dek = self.derive_dek(aad.tenant_id)
        try:
            pt_bytes = AESGCM(dek).decrypt(
                payload[:NONCE_BYTES_LEN],
                payload[NONCE_BYTES_LEN:],
                aad.to_aad_bytes(),
            )
            return pt_bytes.decode("utf-8")
        except (InvalidTag, UnicodeDecodeError) as exc:
            raise VaultIntegrityOrTamperError("Tenant knowledge AAD or GCM tag verification failed.") from exc

    def encrypt_blob(self, raw: bytes, aad: TenantAadCoordinates) -> bytes:
        if aad.key_scope != TenantKeyScope.TENANT_KNOWLEDGE:
            raise VaultIntegrityOrTamperError(
                "TenantKnowledgeDEK only accepts TenantKeyScope.TENANT_KNOWLEDGE."
            )
        dek = self.derive_dek(aad.tenant_id)
        nonce = os.urandom(NONCE_BYTES_LEN)
        ct = AESGCM(dek).encrypt(nonce, raw, aad.to_aad_bytes())
        return TenantBlobMagicPrefix + b"K" + nonce + ct

    def decrypt_blob(self, cipher: bytes, aad: TenantAadCoordinates) -> bytes:
        if aad.key_scope != TenantKeyScope.TENANT_KNOWLEDGE:
            raise VaultIntegrityOrTamperError(
                "TenantKnowledgeDEK only accepts TenantKeyScope.TENANT_KNOWLEDGE."
            )
        header = TenantBlobMagicPrefix + b"K"
        if len(cipher) < len(header) + NONCE_BYTES_LEN + GCM_TAG_BYTES_LEN or not cipher.startswith(header):
            raise VaultIntegrityOrTamperError("Malformed or truncated MO2TB\\x01K blob.")
        offset = len(header)
        nonce = cipher[offset : offset + NONCE_BYTES_LEN]
        body = cipher[offset + NONCE_BYTES_LEN :]
        dek = self.derive_dek(aad.tenant_id)
        try:
            return AESGCM(dek).decrypt(nonce, body, aad.to_aad_bytes())
        except InvalidTag as exc:
            raise VaultIntegrityOrTamperError(
                "Tenant knowledge blob AAD or tag verification failed."
            ) from exc


# ============================================================================
# Unified VaultCipher Implementing VaultCipherPort (`SHARED_03` § 2)
# ============================================================================


class VaultCipher:
    """Unified per-user (`MO2:v1:`) and shared-tenant (`MO2T:v1:`) AES-256-GCM AAD cipher."""

    def __init__(
        self,
        platform_master_key_bytes: bytes,
        *,
        clock: ClockPort | None = None,
    ) -> None:
        self._master_key: bytes = _validate_master_key(platform_master_key_bytes)
        self._clock: ClockPort | None = clock
        self.tenant_vault: TenantVault = TenantVault(self._master_key)
        self.tenant_knowledge: TenantKnowledgeDEK = TenantKnowledgeDEK(self._master_key)

    def _resolve_user_key_and_check_aad(
        self,
        aad: AadCoordinates,
        keys: UnlockedVaultKeys,
        *,
        now_utc: datetime | None = None,
    ) -> bytes:
        # Check PERSONAL seal and lease expiry first per STEP_01 § 2.2
        eff_now = (
            now_utc
            if now_utc is not None
            else (self._clock.now_utc() if self._clock is not None else None)
        )
        dek = keys.resolve_dek(aad.dek_scope, now_utc=eff_now)
        if aad.tenant_id != keys.tenant_id or aad.user_id != keys.user_id:
            raise VaultIntegrityOrTamperError(
                "AAD tenant_id or user_id does not match unlocked vault key coordinates."
            )
        return dek

    def encrypt_text(
        self,
        plaintext: str,
        aad: AadCoordinates,
        keys: UnlockedVaultKeys,
        *,
        now_utc: datetime | None = None,
    ) -> str:
        dek = self._resolve_user_key_and_check_aad(aad, keys, now_utc=now_utc)
        scope_tag = "W:" if aad.dek_scope == DekScope.WORK else "P:"
        nonce = os.urandom(NONCE_BYTES_LEN)
        ct = AESGCM(dek).encrypt(nonce, plaintext.encode("utf-8"), aad.to_aad_bytes())
        return f"{AadVersionPrefix}{scope_tag}{_strict_urlsafe_b64encode(nonce + ct)}"

    def decrypt_text(
        self,
        ciphertext: str,
        aad: AadCoordinates,
        keys: UnlockedVaultKeys,
        *,
        now_utc: datetime | None = None,
    ) -> str:
        dek = self._resolve_user_key_and_check_aad(aad, keys, now_utc=now_utc)
        scope_tag = "W:" if aad.dek_scope == DekScope.WORK else "P:"
        expected_prefix = f"{AadVersionPrefix}{scope_tag}"
        if not ciphertext.startswith(expected_prefix):
            raise VaultIntegrityOrTamperError("Missing or mismatched MO2:v1: ciphertext prefix.")
        payload = _strict_urlsafe_b64decode(ciphertext[len(expected_prefix) :])
        if len(payload) < NONCE_BYTES_LEN + GCM_TAG_BYTES_LEN:
            raise VaultIntegrityOrTamperError("Truncated user vault ciphertext.")
        try:
            pt_bytes = AESGCM(dek).decrypt(
                payload[:NONCE_BYTES_LEN],
                payload[NONCE_BYTES_LEN:],
                aad.to_aad_bytes(),
            )
            return pt_bytes.decode("utf-8")
        except (InvalidTag, UnicodeDecodeError) as exc:
            raise VaultIntegrityOrTamperError("Per-user AAD or AES-GCM tag verification failed.") from exc

    def encrypt_blob(
        self,
        raw: bytes,
        aad: AadCoordinates,
        keys: UnlockedVaultKeys,
        *,
        now_utc: datetime | None = None,
    ) -> bytes:
        dek = self._resolve_user_key_and_check_aad(aad, keys, now_utc=now_utc)
        scope_byte = b"W" if aad.dek_scope == DekScope.WORK else b"P"
        nonce = os.urandom(NONCE_BYTES_LEN)
        ct = AESGCM(dek).encrypt(nonce, raw, aad.to_aad_bytes())
        return BlobMagicPrefix + scope_byte + nonce + ct

    def decrypt_blob(
        self,
        cipher: bytes,
        aad: AadCoordinates,
        keys: UnlockedVaultKeys,
        *,
        now_utc: datetime | None = None,
    ) -> bytes:
        dek = self._resolve_user_key_and_check_aad(aad, keys, now_utc=now_utc)
        scope_byte = b"W" if aad.dek_scope == DekScope.WORK else b"P"
        header = BlobMagicPrefix + scope_byte
        if len(cipher) < len(header) + NONCE_BYTES_LEN + GCM_TAG_BYTES_LEN or not cipher.startswith(header):
            raise VaultIntegrityOrTamperError("Missing or mismatched MO2B\\x01 blob header.")
        offset = len(header)
        nonce = cipher[offset : offset + NONCE_BYTES_LEN]
        body = cipher[offset + NONCE_BYTES_LEN :]
        try:
            return AESGCM(dek).decrypt(nonce, body, aad.to_aad_bytes())
        except InvalidTag as exc:
            raise VaultIntegrityOrTamperError("Per-user blob AAD or AES-GCM tag verification failed.") from exc

    def encrypt_tenant_text(self, plaintext: str, aad: TenantAadCoordinates) -> str:
        if aad.key_scope == TenantKeyScope.TENANT_SECRET:
            return self.tenant_vault.encrypt_text(plaintext, aad)
        return self.tenant_knowledge.encrypt_text(plaintext, aad)

    def decrypt_tenant_text(self, ciphertext: str, aad: TenantAadCoordinates) -> str:
        if aad.key_scope == TenantKeyScope.TENANT_SECRET:
            return self.tenant_vault.decrypt_text(ciphertext, aad)
        return self.tenant_knowledge.decrypt_text(ciphertext, aad)

    def encrypt_tenant_blob(self, raw: bytes, aad: TenantAadCoordinates) -> bytes:
        if aad.key_scope == TenantKeyScope.TENANT_SECRET:
            return self.tenant_vault.encrypt_blob(raw, aad)
        return self.tenant_knowledge.encrypt_blob(raw, aad)

    def decrypt_tenant_blob(self, cipher: bytes, aad: TenantAadCoordinates) -> bytes:
        if aad.key_scope == TenantKeyScope.TENANT_SECRET:
            return self.tenant_vault.decrypt_blob(cipher, aad)
        return self.tenant_knowledge.decrypt_blob(cipher, aad)

    def blind_hmac(self, canonical_value: str, k_hmac: bytes) -> str:
        return compute_blind_hmac(canonical_value, k_hmac)

    def tenant_blind_hmac(self, tenant_id: str, canonical_value: str) -> str:
        return self.tenant_knowledge.blind_hmac(tenant_id, canonical_value)

    def initialize_user_vault(
        self,
        *,
        tenant_id: str,
        user_id: int,
        privacy_mode: PrivacyMode,
        user_secret_salt_bytes: bytes,
        created_at_utc: datetime,
        escrow_rsa4096_pub: rsa.RSAPublicKey | bytes | str | None = None,
    ) -> VaultHeaderBundle:
        return initialize_vault_keys(
            tenant_id=tenant_id,
            user_id=user_id,
            privacy_mode=privacy_mode,
            platform_master_key_bytes=self._master_key,
            user_secret_salt_bytes=user_secret_salt_bytes,
            created_at_utc=created_at_utc,
            escrow_rsa4096_pub=escrow_rsa4096_pub,
        )

    def unlock_user_vault(
        self,
        *,
        tenant_id: str,
        user_id: int,
        privacy_mode: PrivacyMode,
        wrapped_dek_work: bytes,
        wrapped_dek_personal: bytes,
        hmac_salt: bytes,
        user_secret_salt_bytes: bytes,
    ) -> UnlockedVaultKeys:
        return unlock_vault_keys(
            tenant_id=tenant_id,
            user_id=user_id,
            privacy_mode=privacy_mode,
            wrapped_dek_work=wrapped_dek_work,
            wrapped_dek_personal=wrapped_dek_personal,
            hmac_salt=hmac_salt,
            platform_master_key_bytes=self._master_key,
            user_secret_salt_bytes=user_secret_salt_bytes,
        )


__all__ = [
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
]
