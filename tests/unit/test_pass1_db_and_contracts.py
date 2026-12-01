# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Pass 1 Verification Suite — DB DDL, Zero-Knowledge AAD Crypto, Contracts & AST Purity."""

from __future__ import annotations

import ast
from datetime import date, datetime, timedelta, timezone
import hashlib
import os
from pathlib import Path
import sqlite3

from pydantic import ValidationError
import pytest
from sqlalchemy import create_engine, inspect
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from mail_organizer_v1.contracts import (
    AadCoordinates,
    AadVersionPrefix,
    AdminOpsAction,
    AliasKind,
    AliasLinkStatus,
    AtomKind,
    AtomRelationKind,
    AttachmentMetaDto,
    AttachmentSourceKind,
    BallInCourt,
    BccReplyLeakBlockedError,
    BlobMagicPrefix,
    BlockedArchiveExtensions,
    BreakGlassAuditEventType,
    CanonicalDateSpan,
    CanonicalQuantitySpan,
    ChannelKind,
    ClockPort,
    CntRevDiffRow,
    ColdSubkind,
    CommitmentDirection,
    CommitmentDto,
    CommitmentStatus,
    ComplexityMode,
    ConnectorAuthMode,
    ConnectorCircuitOpenError,
    ConsentProofEnvelope,
    ConsentRequiredError,
    ContinuityHandoverRequest,
    CrmExportPrivacyBlockedError,
    DeadlineType,
    DecisionCardViewModel,
    DekScope,
    DpdpConsentMode,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EpistemicMode,
    EpistemicStatus,
    ErrorCode,
    EventDirection,
    EvidenceTier,
    ExclusionReason,
    ExternalCategory,
    ExternalProviderKey,
    FactVolatility,
    FrozenTestClock,
    GapClass,
    HistoricalQuoteSegment,
    HybridSearchHit,
    InvalidHandoverPayloadError,
    JevTriageResult,
    LineageRelationType,
    MailOrganizerError,
    ManagerialMode,
    ManualSteppingClock,
    MaxCommitmentTitleWords,
    MaxRamFtsChunks,
    MaxRamIndexBytes,
    McpCqrsTier,
    MemoryTier,
    MissingApprovalSignatureError,
    MissingPromisedAttachmentError,
    OAuthHealthStatus,
    OccasionKind,
    PastDisposition,
    Polarity,
    PreT0Bucket,
    PriorityLane,
    PrivacyMode,
    PrivacyScopeSealedError,
    ProjectStatus,
    PublicWebmailDomains,
    QueueJobKind,
    QueueJobStatus,
    QuoteStripResult,
    RawIngressEnvelope,
    RecipientAction,
    RecipientRole,
    RedactedStaffAskSpec,
    RelationshipTier,
    ResolutionChannelTag,
    RevocationChecklistItem,
    SemanticAtomDto,
    SenderAmbiguityReason,
    SituationMutationType,
    SituationStatus,
    SovereigntyMode,
    StaffChaseChannel,
    StaffChaseStatus,
    StagedDraftDto,
    StaleDraftVersionConflictError,
    StanceProvenance,
    SystemUtcClock,
    TeamRelationKind,
    TenantAadCoordinates,
    TenantBlobMagicPrefix,
    TenantCipherPrefix,
    TenantKeyScope,
    ThreadWorkflowState,
    UiZone,
    UnlockedVaultKeys,
    UnsharedExternalLinkBlockedError,
    UnsharedLinkAction,
    UrgencyTier,
    VaultCipherPort,
    VaultIntegrityOrTamperError,
    VocalEpisodeKind,
    VoiceGistPill,
    WeighInTrigger,
    enforce_dpdp_consent,
    is_blocked_archive_filename,
    is_public_webmail_domain,
)
from mail_organizer_v1.platform_ext.vault_cipher import (
    TenantKnowledgeDEK,
    TenantVault,
    VaultCipher,
    generate_escrow_rsa4096_keypair,
    initialize_vault_keys,
    rotate_user_kek,
    unlock_vault_keys,
    unwrap_mode_b_escrow,
)
from mail_organizer_v1.storage import (
    EXPECTED_TENANT_SHARED_TABLES,
    EXPECTED_USER_VAULT_TABLES,
    RAM_FTS5_TABLE_NAME,
    ContactAliasModel,
    ContactModel,
    TenantCalendarModel,
    TenantOrgDirectoryModel,
    TenantUserTelemetryModel,
    VaultHeaderModel,
    VaultMigrationRunner,
    bootstrap_ram_fts_index,
    close_and_wipe_ram_fts,
    create_ram_fts_connection,
    create_vault_sqlite_engine,
    crypto_shred_and_delete_vault,
    ensure_tenant_shared_schema,
    ensure_vault_schema,
    get_vault_schema_version,
    inspect_sqlite_pragmas,
    inspect_vault_tables,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGE_ROOT = REPO_ROOT / "mail_organizer_v1"


# ============================================================================
# 1. Database Schema, PRAGMAs, FTS5 & Crypto-Shredding Tests
# ============================================================================


def test_shared_tenant_tables_exact_6_and_tenant_id_indexed(tmp_path: Path) -> None:
    db_file = tmp_path / "shared_platform.db"
    engine = create_engine(f"sqlite:///{db_file.as_posix()}", future=True)
    try:
        created_first = ensure_tenant_shared_schema(engine)
        created_second = ensure_tenant_shared_schema(engine)  # Idempotent
        assert created_first == EXPECTED_TENANT_SHARED_TABLES
        assert created_second == EXPECTED_TENANT_SHARED_TABLES
        assert len(created_first) == 6

        inspector = inspect(engine)
        for table_name in EXPECTED_TENANT_SHARED_TABLES:
            cols = {c["name"] for c in inspector.get_columns(table_name)}
            assert "tenant_id" in cols, f"{table_name} missing tenant_id"
            indexed_cols: set[str] = set()
            for idx in inspector.get_indexes(table_name):
                indexed_cols.update(col for col in idx["column_names"] if col is not None)
            pk_cols = set(inspector.get_pk_constraint(table_name).get("constrained_columns", []))
            assert "tenant_id" in indexed_cols or "tenant_id" in pk_cols

        now = datetime(2026, 5, 1, 9, 30, tzinfo=timezone.utc)
        with Session(engine) as session:
            session.add(
                TenantOrgDirectoryModel(
                    entry_id="dir-1",
                    tenant_id="acme",
                    email_norm="ceo@acme.in",
                    phone_e164="+919876543210",
                    full_name="Aarav Mehta",
                    role_title="Managing Director",
                    department="Executive",
                    authority_cap_inr=10_000_000,
                    can_sign_external=True,
                    updated_at_utc=now,
                )
            )
            session.add(
                TenantCalendarModel(
                    cal_id="cal-1",
                    tenant_id="acme",
                    cal_date=date(2026, 11, 8),
                    region_code="IN-MH",
                    occasion_name="Diwali",
                    is_company_holiday=True,
                    enable_festival_wish=True,
                )
            )
            session.add(
                TenantUserTelemetryModel(
                    tenant_id="acme",
                    user_id=101,
                    oauth_status=OAuthHealthStatus.LINKED.value,
                    wa_coex_status=OAuthHealthStatus.UNLINKED.value,
                )
            )
            session.commit()

            # Duplicate (tenant_id, email_norm) must fail UQ constraint
            session.add(
                TenantOrgDirectoryModel(
                    entry_id="dir-2",
                    tenant_id="acme",
                    email_norm="ceo@acme.in",
                    full_name="Duplicate",
                    role_title="Staff",
                    department="Ops",
                    updated_at_utc=now,
                )
            )
            with pytest.raises(IntegrityError):
                session.commit()
    finally:
        engine.dispose()


def test_user_vault_tables_exact_26_pragmas_checks_and_fk(tmp_path: Path) -> None:
    vault_path = tmp_path / "vaults" / "acme" / "u_101" / "vault.db"
    engine = create_vault_sqlite_engine(vault_path)
    runner = VaultMigrationRunner(target_version=1)
    try:
        v1 = runner.ensure_schema(engine)
        v2 = runner.ensure_schema(engine)  # Idempotent re-run
        assert v1 == 1
        assert v2 == 1
        assert get_vault_schema_version(engine) == 1
        assert runner.verify_vault_tables(engine) is True

        tables = inspect_vault_tables(engine)
        assert len(tables) == 26
        assert tables == EXPECTED_USER_VAULT_TABLES
        assert RAM_FTS5_TABLE_NAME not in tables

        with engine.connect() as conn:
            pragmas = inspect_sqlite_pragmas(conn)
            assert str(pragmas["journal_mode"]).lower() == "wal"
            assert int(pragmas["synchronous"]) == 1  # NORMAL
            assert int(pragmas["foreign_keys"]) == 1  # ON
            assert int(pragmas["busy_timeout"]) == 5000
            assert int(pragmas["temp_store"]) == 2  # MEMORY

        # Test singleton_id = 1 CHECK constraint
        with Session(engine) as session:
            session.add(
                VaultHeaderModel(
                    singleton_id=2,
                    schema_version=1,
                    privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE.value,
                    wrapped_dek_work=b"x" * 60,
                    wrapped_dek_personal=b"y" * 60,
                    wrapped_dek_work_escrow=None,
                    hmac_salt=b"s" * 32,
                    created_at_utc="2026-05-01T00:00:00Z",
                )
            )
            with pytest.raises(IntegrityError):
                session.commit()

        # Test Mode A non-null escrow CHECK constraint
        with Session(engine) as session:
            session.add(
                VaultHeaderModel(
                    singleton_id=1,
                    schema_version=1,
                    privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE.value,
                    wrapped_dek_work=b"x" * 60,
                    wrapped_dek_personal=b"y" * 60,
                    wrapped_dek_work_escrow=b"forbidden_escrow_bytes",
                    hmac_salt=b"s" * 32,
                    created_at_utc="2026-05-01T00:00:00Z",
                )
            )
            with pytest.raises(IntegrityError):
                session.commit()

        # Test foreign_keys = ON enforcement
        with Session(engine) as session:
            session.add(
                ContactAliasModel(
                    alias_id="alias-orphan",
                    contact_id="missing-contact",
                    alias_kind=AliasKind.EMAIL.value,
                    alias_hmac="a" * 64,
                    alias_value_enc="MO2:v1:W:dummy",
                    link_status=AliasLinkStatus.VERIFIED_EXACT.value,
                    created_at_utc="2026-05-01T00:00:00Z",
                )
            )
            with pytest.raises(IntegrityError):
                session.commit()

        # Valid parent contact + alias insert succeeds
        with Session(engine) as session:
            session.add(
                ContactModel(
                    contact_id="contact-1",
                    primary_handle_hmac="b" * 64,
                    display_name_enc="MO2:v1:W:name",
                    relationship_tier=RelationshipTier.CLIENT.value,
                )
            )
            session.flush()
            session.add(
                ContactAliasModel(
                    alias_id="alias-1",
                    contact_id="contact-1",
                    alias_kind=AliasKind.EMAIL.value,
                    alias_hmac="b" * 64,
                    alias_value_enc="MO2:v1:W:email",
                    link_status=AliasLinkStatus.VERIFIED_EXACT.value,
                    created_at_utc="2026-05-01T00:00:00Z",
                )
            )
            session.commit()
    finally:
        engine.dispose()

    # Verify crypto-shredding unlinks vault.db, -wal, and -shm
    assert vault_path.exists()
    assert crypto_shred_and_delete_vault(vault_path) is True
    assert not vault_path.exists()
    assert not Path(f"{vault_path}-wal").exists()
    assert not Path(f"{vault_path}-shm").exists()
    assert crypto_shred_and_delete_vault(vault_path) is False


def test_raw_sqlite3_vault_migration_and_ram_fts5_isolation(tmp_path: Path) -> None:
    raw_vault_file = tmp_path / "raw_conn_vault.db"
    raw_conn = sqlite3.connect(str(raw_vault_file))
    try:
        ver = ensure_vault_schema(raw_conn)
        assert ver == 1
        assert inspect_vault_tables(raw_conn) == EXPECTED_USER_VAULT_TABLES

        # Attempting to bootstrap RAM FTS5 on a disk-backed connection MUST fail
        with pytest.raises(ValueError, match=":memory:"):
            bootstrap_ram_fts_index(raw_conn)
    finally:
        raw_conn.close()

    # Volatile :memory: FTS5 works with unicode61 remove_diacritics 2
    ram_conn = create_ram_fts_connection()
    try:
        ram_conn.execute(
            "INSERT INTO ram_fts_index "
            "(item_id, item_kind, evidence_tier, situation_id, project_id, title_text, body_text, sparse_terms) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "evt-1",
                "EVENT",
                EvidenceTier.G1_WRITTEN_THREAD.value,
                "sit-1",
                "proj-1",
                "Café Supply Contract",
                "Revised quotation for 250 units delivered to Zürich.",
                "INV-9021 zurich",
            ),
        )
        hits = ram_conn.execute(
            "SELECT item_id, evidence_tier FROM ram_fts_index WHERE ram_fts_index MATCH ?",
            ("cafe AND zurich",),
        ).fetchall()
        assert hits == [("evt-1", "G1_WRITTEN_THREAD")]
    finally:
        close_and_wipe_ram_fts(ram_conn)


# ============================================================================
# 2. Zero-Knowledge VaultCipher, TenantVault, TenantKnowledgeDEK & Mode A/B
# ============================================================================


def test_vault_cipher_roundtrip_aad_swap_and_tamper_rejection() -> None:
    master_key = os.urandom(32)
    user_salt = os.urandom(32)
    clock = FrozenTestClock(datetime(2026, 6, 1, 10, 0, tzinfo=timezone.utc))

    cipher = VaultCipher(master_key)
    assert isinstance(cipher, VaultCipherPort)

    bundle = cipher.initialize_user_vault(
        tenant_id="acme",
        user_id=42,
        privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
        user_secret_salt_bytes=user_salt,
        created_at_utc=clock.now_utc(),
    )
    keys = bundle.unlocked_keys

    aad_work = AadCoordinates(
        tenant_id="acme",
        user_id=42,
        table_name="mo2_threads",
        row_pk="thr-100",
        column_name="subject_enc",
        dek_scope=DekScope.WORK,
    )
    aad_personal = AadCoordinates(
        tenant_id="acme",
        user_id=42,
        table_name="mo2_occasion_events",
        row_pk="occ-1",
        column_name="context_note_enc",
        dek_scope=DekScope.PERSONAL,
    )

    ct_work = cipher.encrypt_text("Q3 Board Deck Sign-off ₹12,50,000", aad_work, keys)
    assert ct_work.startswith(f"{AadVersionPrefix}W:")
    assert cipher.decrypt_text(ct_work, aad_work, keys) == "Q3 Board Deck Sign-off ₹12,50,000"

    ct_pers = cipher.encrypt_text("Hospital visit follow-up", aad_personal, keys)
    assert ct_pers.startswith(f"{AadVersionPrefix}P:")
    assert cipher.decrypt_text(ct_pers, aad_personal, keys) == "Hospital visit follow-up"

    blob_aad = AadCoordinates(
        tenant_id="acme",
        user_id=42,
        table_name="mo2_attachment_vault",
        row_pk="att-1",
        column_name="blob_enc",
        dek_scope=DekScope.WORK,
    )
    raw_pdf = b"%PDF-1.7\x00\xffinvoice_payload_bytes"
    enc_blob = cipher.encrypt_blob(raw_pdf, blob_aad, keys)
    assert enc_blob.startswith(BlobMagicPrefix + b"W")
    assert cipher.decrypt_blob(enc_blob, blob_aad, keys) == raw_pdf

    # Every AAD coordinate swap MUST raise VaultIntegrityOrTamperError
    swapped_aads = [
        aad_work.model_copy(update={"tenant_id": "other_tenant"}),
        aad_work.model_copy(update={"user_id": 99}),
        aad_work.model_copy(update={"table_name": "mo2_contacts"}),
        aad_work.model_copy(update={"row_pk": "thr-101"}),
        aad_work.model_copy(update={"column_name": "card_summary_enc"}),
        aad_work.model_copy(update={"dek_scope": DekScope.PERSONAL}),
    ]
    for bad_aad in swapped_aads:
        with pytest.raises(VaultIntegrityOrTamperError):
            cipher.decrypt_text(ct_work, bad_aad, keys)

    # Ciphertext tampering, invalid base64 char injection, truncation & prefix mismatch
    flipped_char = "A" if ct_work[-2] != "A" else "B"
    tampered_ct = ct_work[:-2] + flipped_char + ct_work[-1]
    with pytest.raises(VaultIntegrityOrTamperError):
        cipher.decrypt_text(tampered_ct, aad_work, keys)

    with pytest.raises(VaultIntegrityOrTamperError):
        cipher.decrypt_text(ct_work + "!", aad_work, keys)

    with pytest.raises(VaultIntegrityOrTamperError):
        cipher.decrypt_text("MO2:v0:W:AAAA", aad_work, keys)

    tampered_blob = bytearray(enc_blob)
    tampered_blob[-1] ^= 0xFF
    with pytest.raises(VaultIntegrityOrTamperError):
        cipher.decrypt_blob(bytes(tampered_blob), blob_aad, keys)

    # Canonical blind-HMAC normalization
    h1 = cipher.blind_hmac("  Rohan.Sharma@Acme.IN ", keys.k_hmac)
    h2 = cipher.blind_hmac("rohan.sharma@acme.in", keys.k_hmac)
    assert h1 == h2
    assert len(h1) == 64


def test_tenant_vault_and_tenant_knowledge_dek_isolation() -> None:
    master_key = os.urandom(32)
    cipher = VaultCipher(master_key)
    tv = TenantVault(master_key)
    tk = TenantKnowledgeDEK(master_key)

    secret_aad = TenantAadCoordinates(
        tenant_id="acme",
        table_name="mo2_tenant_connector_configs",
        row_pk="cfg-jira",
        column_name="client_secret_enc",
        key_scope=TenantKeyScope.TENANT_SECRET,
    )
    ct_secret = cipher.encrypt_tenant_text("super-secret-oauth-client", secret_aad)
    assert ct_secret.startswith(f"{TenantCipherPrefix}S:")
    assert tv.decrypt_text(ct_secret, secret_aad) == "super-secret-oauth-client"

    # Cross-tenant or cross-column swap fails
    with pytest.raises(VaultIntegrityOrTamperError):
        cipher.decrypt_tenant_text(
            ct_secret, secret_aad.model_copy(update={"tenant_id": "globex"})
        )
    with pytest.raises(VaultIntegrityOrTamperError):
        cipher.decrypt_tenant_text(
            ct_secret, secret_aad.model_copy(update={"column_name": "webhook_secret_enc"})
        )
    with pytest.raises(VaultIntegrityOrTamperError):
        tk.decrypt_text(ct_secret, secret_aad)

    k1_text_aad = TenantAadCoordinates(
        tenant_id="acme",
        table_name="mo2_tenant_knowledge_chunks",
        row_pk="chk-1",
        column_name="chunk_text_enc",
        key_scope=TenantKeyScope.TENANT_KNOWLEDGE,
    )
    k1_blob_aad = TenantAadCoordinates(
        tenant_id="acme",
        table_name="mo2_tenant_knowledge_chunks",
        row_pk="chk-1",
        column_name="embedding_enc",
        key_scope=TenantKeyScope.TENANT_KNOWLEDGE,
    )
    ct_k1 = cipher.encrypt_tenant_text("Approved travel reimbursement cap is ₹5,000.", k1_text_aad)
    assert ct_k1.startswith(f"{TenantCipherPrefix}K:")
    assert cipher.decrypt_tenant_text(ct_k1, k1_text_aad) == "Approved travel reimbursement cap is ₹5,000."

    vec_bytes = b"\x00\x00\x80?\x00\x00\x00@"
    ct_vec = cipher.encrypt_tenant_blob(vec_bytes, k1_blob_aad)
    assert ct_vec.startswith(TenantBlobMagicPrefix + b"K")
    assert cipher.decrypt_tenant_blob(ct_vec, k1_blob_aad) == vec_bytes

    assert cipher.tenant_blind_hmac("acme", "DOC-101") == tk.blind_hmac("acme", "  doc-101 ")
    assert cipher.tenant_blind_hmac("acme", "DOC-101") != cipher.tenant_blind_hmac("globex", "DOC-101")


def test_mode_a_vs_mode_b_escrow_unwrap_and_key_rotation() -> None:
    master_key = os.urandom(32)
    salt_v1 = os.urandom(32)
    salt_v2 = os.urandom(32)
    clock = FrozenTestClock(datetime(2026, 7, 1, 8, 0, tzinfo=timezone.utc))
    priv_pem, pub_pem = generate_escrow_rsa4096_keypair()
    wrong_priv_pem, _ = generate_escrow_rsa4096_keypair()

    handover_req = ContinuityHandoverRequest(
        tenant_id="acme",
        admin_user_id=1,
        target_user_id=77,
        backup_assignee_email="deputy@acme.in",
        reason_code="MEDICAL_EMERGENCY_LEAVE",
        ticket_reference="INC-2026-8841",
    )

    # 1. Mode A strictly forbids escrow wrapping & break-glass unwrap
    bundle_a = initialize_vault_keys(
        tenant_id="acme",
        user_id=77,
        privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
        platform_master_key_bytes=master_key,
        user_secret_salt_bytes=salt_v1,
        created_at_utc=clock.now_utc(),
    )
    assert bundle_a.wrapped_dek_work_escrow is None
    with pytest.raises(PrivacyScopeSealedError) as exc_info:
        unwrap_mode_b_escrow(
            privacy_mode=bundle_a.privacy_mode,
            wrapped_dek_work_escrow=bundle_a.wrapped_dek_work_escrow,
            hmac_salt=bundle_a.hmac_salt,
            escrow_rsa4096_priv=priv_pem,
            request=handover_req,
            now_utc=clock.now_utc(),
            lease_expires_utc=clock.now_utc() + timedelta(hours=24),
        )
    assert exc_info.value.http_status == 403

    # 2. Mode B wraps ONLY dek_work; PERSONAL remains mathematically sealed during handover
    bundle_b = initialize_vault_keys(
        tenant_id="acme",
        user_id=77,
        privacy_mode=PrivacyMode.MODE_B_AUDITED_CONTINUITY_ESCROW,
        platform_master_key_bytes=master_key,
        user_secret_salt_bytes=salt_v1,
        created_at_utc=clock.now_utc(),
        escrow_rsa4096_pub=pub_pem,
    )
    assert bundle_b.wrapped_dek_work_escrow is not None

    cipher = VaultCipher(master_key)
    work_aad = AadCoordinates(
        tenant_id="acme",
        user_id=77,
        table_name="mo2_commitments",
        row_pk="cmt-1",
        column_name="title_short_enc",
        dek_scope=DekScope.WORK,
    )
    pers_aad = AadCoordinates(
        tenant_id="acme",
        user_id=77,
        table_name="mo2_commitments",
        row_pk="cmt-2",
        column_name="title_short_enc",
        dek_scope=DekScope.PERSONAL,
    )
    ct_work = cipher.encrypt_text("Deliver signed MSA by Friday", work_aad, bundle_b.unlocked_keys)
    ct_pers = cipher.encrypt_text("Renew personal passport", pers_aad, bundle_b.unlocked_keys)

    lease_end = clock.now_utc() + timedelta(hours=4)
    break_glass_keys = unwrap_mode_b_escrow(
        privacy_mode=bundle_b.privacy_mode,
        wrapped_dek_work_escrow=bundle_b.wrapped_dek_work_escrow,
        hmac_salt=bundle_b.hmac_salt,
        escrow_rsa4096_priv=priv_pem,
        request=handover_req,
        now_utc=clock.now_utc(),
        lease_expires_utc=lease_end,
    )
    assert break_glass_keys.is_break_glass_handover is True
    assert break_glass_keys.dek_personal is None
    assert (
        cipher.decrypt_text(ct_work, work_aad, break_glass_keys, now_utc=clock.now_utc())
        == "Deliver signed MSA by Friday"
    )

    # PERSONAL ciphertext fails with PrivacyScopeSealedError (HTTP 403)
    with pytest.raises(PrivacyScopeSealedError):
        cipher.decrypt_text(ct_pers, pers_aad, break_glass_keys, now_utc=clock.now_utc())

    # Once lease expires, even WORK decryption is blocked with PrivacyScopeSealedError
    clock.advance(4 * 3600 + 1)
    with pytest.raises(PrivacyScopeSealedError):
        cipher.decrypt_text(ct_work, work_aad, break_glass_keys, now_utc=clock.now_utc())

    # Wrong RSA private key fails with VaultIntegrityOrTamperError (HTTP 500)
    with pytest.raises(VaultIntegrityOrTamperError):
        unwrap_mode_b_escrow(
            privacy_mode=bundle_b.privacy_mode,
            wrapped_dek_work_escrow=bundle_b.wrapped_dek_work_escrow,
            hmac_salt=bundle_b.hmac_salt,
            escrow_rsa4096_priv=wrong_priv_pem,
            request=handover_req,
            now_utc=clock.now_utc(),
            lease_expires_utc=clock.now_utc() + timedelta(hours=2),
        )

    # Self-handover fails separation-of-duties (HTTP 422)
    bad_req = handover_req.model_copy(update={"admin_user_id": 77})
    with pytest.raises(InvalidHandoverPayloadError) as bad_exc:
        unwrap_mode_b_escrow(
            privacy_mode=bundle_b.privacy_mode,
            wrapped_dek_work_escrow=bundle_b.wrapped_dek_work_escrow,
            hmac_salt=bundle_b.hmac_salt,
            escrow_rsa4096_priv=priv_pem,
            request=bad_req,
            now_utc=clock.now_utc(),
            lease_expires_utc=clock.now_utc() + timedelta(hours=2),
        )
    assert bad_exc.value.http_status == 422

    # 3. User KEK rotation preserves DEKs so existing ciphertexts decrypt without row rewrite
    new_master_key = os.urandom(32)
    rotated_bundle = rotate_user_kek(
        existing_bundle=bundle_b,
        old_master_key_bytes=master_key,
        old_user_salt_bytes=salt_v1,
        new_master_key_bytes=new_master_key,
        new_user_salt_bytes=salt_v2,
        rotated_at_utc=clock.now_utc(),
    )
    assert rotated_bundle.rotated_at_utc == clock.now_utc()
    with pytest.raises(VaultIntegrityOrTamperError):
        unlock_vault_keys(
            tenant_id="acme",
            user_id=77,
            privacy_mode=rotated_bundle.privacy_mode,
            wrapped_dek_work=rotated_bundle.wrapped_dek_work,
            wrapped_dek_personal=rotated_bundle.wrapped_dek_personal,
            hmac_salt=rotated_bundle.hmac_salt,
            platform_master_key_bytes=master_key,
            user_secret_salt_bytes=salt_v1,
        )
    reunlocked = unlock_vault_keys(
        tenant_id="acme",
        user_id=77,
        privacy_mode=rotated_bundle.privacy_mode,
        wrapped_dek_work=rotated_bundle.wrapped_dek_work,
        wrapped_dek_personal=rotated_bundle.wrapped_dek_personal,
        hmac_salt=rotated_bundle.hmac_salt,
        platform_master_key_bytes=new_master_key,
        user_secret_salt_bytes=salt_v2,
    )
    rotated_cipher = VaultCipher(new_master_key)
    assert rotated_cipher.decrypt_text(ct_work, work_aad, reunlocked) == "Deliver signed MSA by Friday"
    assert rotated_cipher.decrypt_text(ct_pers, pers_aad, reunlocked) == "Renew personal passport"


# ============================================================================
# 3. Enums, Error Hierarchy, ClockPort & Frozen DTO Envelopes
# ============================================================================


def test_enums_constants_and_epistemic_aliases() -> None:
    all_enum_classes = [
        PrivacyMode,
        DekScope,
        TenantKeyScope,
        ConnectorAuthMode,
        OAuthHealthStatus,
        DpdpConsentMode,
        ChannelKind,
        EventDirection,
        QueueJobKind,
        QueueJobStatus,
        PriorityLane,
        SovereigntyMode,
        RelationshipTier,
        PastDisposition,
        AliasKind,
        AliasLinkStatus,
        ExclusionReason,
        TeamRelationKind,
        UiZone,
        ThreadWorkflowState,
        ColdSubkind,
        RecipientRole,
        RecipientAction,
        UrgencyTier,
        BallInCourt,
        PreT0Bucket,
        AtomKind,
        Polarity,
        EpistemicStatus,
        AtomRelationKind,
        FactVolatility,
        MemoryTier,
        ProjectStatus,
        SituationStatus,
        SituationMutationType,
        LineageRelationType,
        EpistemicMode,
        StanceProvenance,
        WeighInTrigger,
        ManagerialMode,
        CommitmentDirection,
        CommitmentStatus,
        ResolutionChannelTag,
        DeadlineType,
        EvidenceTier,
        GapClass,
        SenderAmbiguityReason,
        StaffChaseChannel,
        StaffChaseStatus,
        DraftStatus,
        DraftMode,
        DraftDispatchMode,
        UnsharedLinkAction,
        ComplexityMode,
        AttachmentSourceKind,
        ExternalCategory,
        ExternalProviderKey,
        OccasionKind,
        VocalEpisodeKind,
        AdminOpsAction,
        McpCqrsTier,
    ]
    assert len(all_enum_classes) == 61

    assert (
        RelationshipTier.OFFICIAL.formality_rank
        > RelationshipTier.VIP.formality_rank
        > RelationshipTier.CLIENT.formality_rank
        > RelationshipTier.VENDOR.formality_rank
        > RelationshipTier.STAFF.formality_rank
    )
    assert [m.value for m in EpistemicStatus] == [
        "AUTHORITATIVE",
        "PROPOSED",
        "DISPUTED",
        "UNAUTHORIZED_PENDING_RATIFICATION",
    ]
    assert EpistemicStatus("AUTHORITATIVE_DECISION") is EpistemicStatus.AUTHORITATIVE
    assert EpistemicStatus("PROPOSED_UNDECIDED") is EpistemicStatus.PROPOSED
    assert EpistemicStatus("DISPUTED_CLAIM") is EpistemicStatus.DISPUTED

    assert EvidenceTier.G1_WRITTEN_THREAD.precedence_rank > EvidenceTier.K1_APPROVED_WIKI_SOP.precedence_rank
    assert EvidenceTier.K1_APPROVED_WIKI_SOP.precedence_rank > EvidenceTier.QUOTED_UNVERIFIED.precedence_rank

    assert BreakGlassAuditEventType == "BREAK_GLASS_CONTINUITY_UNWRAP"
    assert MaxRamFtsChunks == 15_000
    assert MaxRamIndexBytes == 67_108_864
    assert "gmail.com" in PublicWebmailDomains
    assert ".exe" in BlockedArchiveExtensions
    assert is_public_webmail_domain("User@Yahoo.co.in") is True
    assert is_public_webmail_domain("founder@acme.in") is False
    assert is_blocked_archive_filename("invoice.pdf.exe") is True
    assert is_blocked_archive_filename("invoice.pdf") is False


def test_typed_exceptions_and_http_status_codes() -> None:
    cases: list[tuple[type[MailOrganizerError], ErrorCode, int | None, bool]] = [
        (VaultIntegrityOrTamperError, ErrorCode.VAULT_INTEGRITY_OR_TAMPER, 500, False),
        (PrivacyScopeSealedError, ErrorCode.PRIVACY_SCOPE_SEALED, 403, False),
        (ConsentRequiredError, ErrorCode.CONSENT_REQUIRED, 403, False),
        (MissingApprovalSignatureError, ErrorCode.MISSING_APPROVAL_SIGNATURE, 403, False),
        (InvalidHandoverPayloadError, ErrorCode.INVALID_HANDOVER_PAYLOAD, 422, False),
        (BccReplyLeakBlockedError, ErrorCode.BCC_REPLY_LEAK_BLOCKED, 422, False),
        (MissingPromisedAttachmentError, ErrorCode.MISSING_PROMISED_ATTACHMENT, 422, False),
        (UnsharedExternalLinkBlockedError, ErrorCode.UNSHARED_EXTERNAL_LINK_BLOCKED, 422, False),
        (CrmExportPrivacyBlockedError, ErrorCode.CRM_EXPORT_PRIVACY_BLOCKED, 422, False),
        (StaleDraftVersionConflictError, ErrorCode.STALE_DRAFT_VERSION_CONFLICT, 409, False),
        (ConnectorCircuitOpenError, ErrorCode.CONNECTOR_CIRCUIT_OPEN, None, True),
    ]
    for exc_cls, expected_code, expected_status, expected_degraded in cases:
        err = exc_cls("test failure", details={"k": "v"})
        assert err.error_code is expected_code
        assert err.http_status == expected_status
        assert err.is_degraded_fallback is expected_degraded
        payload = err.to_error_payload()
        assert payload["error_code"] == expected_code.value
        assert payload["http_status"] == expected_status
        assert payload["details"] == {"k": "v"}


def test_clock_port_implementations_and_dto_envelopes() -> None:
    sys_clock = SystemUtcClock()
    step_clock = ManualSteppingClock(datetime(2026, 3, 15, 12, 0, tzinfo=timezone.utc))
    frozen_clock = FrozenTestClock(datetime(2026, 3, 15, 12, 0, tzinfo=timezone.utc))
    assert isinstance(sys_clock, ClockPort)
    assert isinstance(step_clock, ClockPort)
    assert isinstance(frozen_clock, ClockPort)

    live_now = sys_clock.now_utc()
    assert live_now.tzinfo == timezone.utc

    advanced = step_clock.advance(45.0)
    assert advanced == datetime(2026, 3, 15, 12, 0, 45, tzinfo=timezone.utc)
    step_clock.set_utc(datetime(2026, 4, 1, 0, 0, tzinfo=timezone.utc))
    assert step_clock.now_utc() == datetime(2026, 4, 1, 0, 0, tzinfo=timezone.utc)

    with pytest.raises(ValueError):
        FrozenTestClock(datetime(2026, 1, 1, 0, 0))  # Naive datetime rejected

    now = frozen_clock.now_utc()
    att = AttachmentMetaDto(
        vault_file_id="vf-1",
        sha256_hash=hashlib.sha256(b"abc").hexdigest(),
        source_kind=AttachmentSourceKind.MIME,
        filename="quote.pdf",
        mime_type="application/pdf",
        byte_size=1024,
        ocr_confidence=0.98,
        alignment_confidence=0.95,
        arithmetic_verified=True,
        is_password_protected=False,
        is_blocked_extension=False,
        table_row_count=4,
        extracted_summary="Total INR 50,000",
    )
    ingress = RawIngressEnvelope(
        tenant_id="acme",
        user_id=10,
        channel=ChannelKind.EMAIL,
        external_msg_id="msg-1",
        external_thread_id="thr-1",
        direction=EventDirection.INBOUND,
        sender_handle="client@partner.com",
        sender_display_name="Priya Nair",
        to_handles=("owner@acme.in",),
        cc_handles=(),
        bcc_detected=False,
        headers_map={"Message-ID": "<msg-1@partner.com>"},
        spf_dkim_status="PASS",
        subject="Revised Quote",
        body_text="Please see attached revised quote.",
        occurred_at_utc=now,
        attachments=(att,),
    )
    # Frozen immutability enforced
    with pytest.raises(ValidationError):
        setattr(ingress, "subject", "Mutated")

    # Extra fields forbidden
    with pytest.raises(ValidationError):
        VoiceGistPill.model_validate(
            {
                "pill_id": "p1",
                "label_short": "Approve",
                "clause_directive": "Confirm approval",
                "unexpected_extra": "nope",
            }
        )

    # CommitmentDto <= 9 word title enforcement
    valid_cmt = CommitmentDto(
        commitment_id="c-1",
        atom_id="a-1",
        dek_scope=DekScope.WORK,
        direction=CommitmentDirection.OWED_BY_ME,
        status=CommitmentStatus.COMMITTED,
        polarity=Polarity.AFFIRMED,
        deadline_type=DeadlineType.HARD_SLA,
        counterparty_tz="Asia/Kolkata",
        title_short=f"Send revised contract within {MaxCommitmentTitleWords} word limit",
        evidence_quote="I will send the revised contract by 5 PM.",
    )
    assert len(valid_cmt.title_short.split()) <= 9

    with pytest.raises(ValidationError):
        CommitmentDto(
            commitment_id="c-2",
            atom_id="a-1",
            dek_scope=DekScope.WORK,
            direction=CommitmentDirection.OWED_BY_ME,
            status=CommitmentStatus.COMMITTED,
            polarity=Polarity.AFFIRMED,
            deadline_type=DeadlineType.HARD_SLA,
            counterparty_tz="Asia/Kolkata",
            title_short="one two three four five six seven eight nine ten",
            evidence_quote="Too many words in short title.",
        )

    # Instantiate remaining SHARED_02 DTOs to confirm 100% schema & field parity
    seg = HistoricalQuoteSegment(turn_index=1, body_clean="Prior message")
    qs = QuoteStripResult(
        authored_body_clean="Agreed.",
        boilerplate_weight=0.1,
        recovered_prior_segments=(seg,),
        root_claim_hash="f" * 64,
        is_pure_forward=False,
    )
    assert qs.recovered_prior_segments[0].provenance is StanceProvenance.QUOTED_UNVERIFIED

    _ = CanonicalQuantitySpan(raw_span="₹50,000", numeric_value=50000.0, currency_or_unit="INR", char_start=0, char_end=7)
    _ = CanonicalDateSpan(raw_span="Friday 5pm", resolved_utc=now, local_tz="Asia/Kolkata", is_time_defaulted_17h=True)
    atom = SemanticAtomDto(
        atom_id="a-1",
        source_event_id="e-1",
        dek_scope=DekScope.WORK,
        atom_kind=AtomKind.FACT,
        polarity=Polarity.AFFIRMED,
        epistemic_status=EpistemicStatus("AUTHORITATIVE_DECISION"),
        volatility_class=FactVolatility.DURABLE_CONTRACT,
        memory_tier=MemoryTier.HOT_ACTIVE,
        activation_score=1.0,
        entity_slot_key="unit_price",
        rev_current_value="INR 500",
        citation_prose_atom="Unit price set to INR 500",
        evidence_quote_span="Unit price is INR 500",
        believed_by_contact_ids=("cnt-1",),
        valid_from_utc=now,
    )
    assert atom.epistemic_status is EpistemicStatus.AUTHORITATIVE

    diff_row = CntRevDiffRow(
        slot_label="Price",
        cnt_baseline="INR 450",
        rev_current="INR 500",
        delta_summary="+INR 50",
        source_citation="msg-1",
    )
    _ = HybridSearchHit(
        item_id="e-1",
        item_kind="EVENT",
        evidence_tier=EvidenceTier.G1_WRITTEN_THREAD,
        rrf_score=0.032,
        title_text="Quote",
        snippet_text="INR 500",
        valid_from_utc=now,
        is_stale_volatile=False,
        is_stale_wiki=False,
    )
    rev_item = RevocationChecklistItem(
        commitment_id="c-1",
        title_short="Send contract",
        recommended_action="CANCEL",
    )
    with pytest.raises(ValidationError):
        RevocationChecklistItem.model_validate(
            {
                "commitment_id": "c-1",
                "title_short": "Send contract",
                "recommended_action": "INVALID_ACTION",
            }
        )

    _ = JevTriageResult(
        recipient_role=RecipientRole.PRIMARY,
        recipient_action=RecipientAction.DECIDE_APPROVE,
        urgency_tier=UrgencyTier.HIGH,
        dek_scope=DekScope.WORK,
        cold_subkind=ColdSubkind.KNOWN,
        tone_flag="NEUTRAL",
        min_confidence=0.92,
        min_top2_margin=0.40,
        escalate_to_sys2=False,
        short_circuit_sys2=True,
    )
    ask = RedactedStaffAskSpec(
        chase_id="ch-1",
        delegate_contact_id="staff-1",
        delivery_channel=StaffChaseChannel.WHATSAPP,
        redacted_question_1line="Confirm warehouse stock count for SKU-9",
        forbidden_terms_stripped=("margin",),
        sla_cutoff_utc=now + timedelta(hours=2),
    )
    pill = VoiceGistPill(pill_id="p-1", label_short="Confirm", clause_directive="Confirm stock")
    draft = StagedDraftDto(
        draft_id="d-1",
        thread_id="thr-1",
        draft_version=1,
        status=DraftStatus.STAGED,
        draft_mode=DraftMode.FULL_PROSE_DRAFT,
        dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
        to_handles=("client@partner.com",),
        cc_handles=(),
        subject="Re: Revised Quote",
        body_text="Approved, thank you.",
        voice_gist_pills=(pill,),
        track_changes_html_tokens=(),
        readback_chips=(),
        attached_vault_ids=(),
        mixed_domain_warning=False,
        unshared_cloud_link_warning=False,
        unshared_drive_urls=(),
    )
    card = DecisionCardViewModel(
        thread_id="thr-1",
        ui_zone=UiZone.ACTION_QUEUE,
        workflow_state=ThreadWorkflowState.READY_TO_SEND,
        urgency_tier=UrgencyTier.HIGH,
        complexity_mode=ComplexityMode.MOBILE_1TAP_SAFE,
        is_bcc_recipient=False,
        allow_reply_all=True,
        allow_one_tap_approve=True,
        ball_in_court=BallInCourt.USER,
        cnt_rev_rows=(diff_row,),
        gap_items=(),
        one_tap_staff_asks=(ask,),
        revocation_checklist=(rev_item,),
        staged_draft=draft,
    )
    assert card.staged_draft is not None and card.staged_draft.draft_id == "d-1"

    consent_ok = ConsentProofEnvelope(
        channel=ChannelKind.VOICE_CALL,
        external_ref_id="call-99",
        policy_mode=DpdpConsentMode.ALL_PARTY_CONSENT,
        all_parties_consented=True,
        proof_payload_sha256="a" * 64,
        recorded_at_utc=now,
    )
    enforce_dpdp_consent(consent_ok)
    with pytest.raises(ConsentRequiredError):
        enforce_dpdp_consent(consent_ok.model_copy(update={"all_parties_consented": False}))


# ============================================================================
# 4. AST Verification: Zero Direct datetime.now() & Strict Import Hierarchy
# ============================================================================


def test_ast_zero_datetime_now_outside_clock_and_strict_import_dag() -> None:
    layer_levels: dict[str, int] = {
        "contracts": 0,
        "platform_ext": 1,
        "storage": 2,
        "normalizers": 2,
        "domain": 2,
        "cognition": 3,
        "drafting": 3,
        "adapters": 4,
        "orchestrator": 5,
        "surfaces": 5,
    }
    forbidden_vendor_sdks = {"google.genai", "google", "anthropic", "openai", "ollama"}
    clock_file = (PACKAGE_ROOT / "contracts" / "clock.py").resolve()

    py_files = sorted(PACKAGE_ROOT.rglob("*.py"))
    assert len(py_files) >= 13

    for py_file in py_files:
        resolved = py_file.resolve()
        rel_parts = resolved.relative_to(PACKAGE_ROOT.resolve()).parts
        subpkg = rel_parts[0] if len(rel_parts) > 1 else ""
        src_level = layer_levels.get(subpkg)

        tree = ast.parse(resolved.read_text(encoding="utf-8"), filename=str(resolved))

        for node in ast.walk(tree):
            # 1. Check zero datetime.now() / utcnow() calls outside contracts/clock.py
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                if node.func.attr in {"now", "utcnow"} and resolved != clock_file:
                    raise AssertionError(
                        f"Forbidden .{node.func.attr}() call in {resolved}:{node.lineno}"
                    )

            # 2. Check imports for DAG hierarchy & forbidden vendor SDKs
            imported_modules: list[str] = []
            if isinstance(node, ast.Import):
                imported_modules.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                imported_modules.append(node.module)

            for mod in imported_modules:
                top_mod = mod.split(".")[0]
                assert top_mod not in forbidden_vendor_sdks, (
                    f"Forbidden vendor SDK import '{mod}' in {resolved}"
                )

                if subpkg == "contracts":
                    assert not mod.startswith("core_platform"), (
                        f"Level 0 contracts must not import core_platform ({mod} in {resolved})"
                    )

                if src_level is not None and mod.startswith("mail_organizer_v1."):
                    parts = mod.split(".")
                    if len(parts) >= 2 and parts[1] in layer_levels:
                        target_pkg = parts[1]
                        target_level = layer_levels[target_pkg]
                        if target_pkg != subpkg:
                            assert target_level < src_level, (
                                f"DAG violation in {resolved}: {subpkg} (L{src_level}) "
                                f"cannot import {target_pkg} (L{target_level})"
                            )
