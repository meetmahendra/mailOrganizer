# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""End-to-End Zero-Plaintext Vault, AAD Tamper & Mode A/B Escrow Contract Suite (`STEP_06` § 3.1).

Verifies:
1. Full orchestrator ingestion (`AsyncEnrichmentWorker` + `SovereignVaultPool` + Plane B1
   `TenantOrgAndKnowledgeService`) creates all `26` user `vault.db` tables and `6` Plane B1
   shared tables, and raw byte scanning (`UTF-8`, `UTF-16LE`, `UTF-16BE`, case-insensitive ASCII)
   across `vault.db`, `vault.db-wal`, `vault.db-shm`, and `plane_b1_shared.db` finds **`0`**
   matches for every canary string!
2. `AAD` cell-swap tampering between columns/rows raises `VaultIntegrityOrTamperError` (`HTTP 500`).
3. `TenantVault` (`TENANT_SECRET`) & `TenantKnowledgeDEK` (`TENANT_KNOWLEDGE`) round-trip and
   reject cross-scope decryption.
4. `Mode A` strictly rejects continuity handover (`HTTP 403` `PrivacyScopeSealedError`);
   `Mode B` rejects missing ticket/reason (`HTTP 422` `InvalidHandoverPayloadError`), unwraps
   `WORK` with `AuditEngine` event, and seals `DEK_personal` (`HTTP 403` `PrivacyScopeSealedError`).
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import sqlite3

import pytest
from sqlalchemy import text

from core_platform.app.telemetry.audit_engine import AuditEngine

from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    BreakGlassAuditEventType,
    ChannelKind,
    ConnectorAuthMode,
    DekScope,
    EventDirection,
    ExternalCategory,
    ExternalProviderKey,
    PrivacyMode,
    QueueJobKind,
    RecipientAction,
    SovereigntyMode,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import (
    KnowledgeChunkDto,
    RawIngressEnvelope,
    TenantConnectorConfigDto,
)
from mail_organizer_v1.contracts.errors import (
    InvalidHandoverPayloadError,
    PrivacyScopeSealedError,
    VaultIntegrityOrTamperError,
)
from mail_organizer_v1.contracts.privacy import TenantAadCoordinates
from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
from mail_organizer_v1.storage.repositories import (
    AttachmentAndExtLinkRepo,
    CommitmentAndOccasionRepo,
    ThreadAndEventRepo,
)
from mail_organizer_v1.storage.tenant_models import EXPECTED_TENANT_SHARED_TABLES
from mail_organizer_v1.storage.vault_models import EXPECTED_USER_VAULT_TABLES


def _assert_zero_canary_bytes_on_disk(files: list[Path], canaries: list[str]) -> None:
    existing = [f for f in files if f.is_file()]
    assert existing, "Expected at least one persisted SQLite database file on disk."

    for db_file in existing:
        raw_bytes = db_file.read_bytes()
        raw_lower = raw_bytes.lower()
        for canary in canaries:
            assert canary.encode("utf-8") not in raw_bytes, (
                f"UTF-8 canary {canary!r} leaked in {db_file.name}"
            )
            assert canary.lower().encode("ascii", errors="ignore") not in raw_lower, (
                f"Case-insensitive ASCII canary {canary!r} leaked in {db_file.name}"
            )
            assert canary.encode("utf-16-le") not in raw_bytes, (
                f"UTF-16LE canary {canary!r} leaked in {db_file.name}"
            )
            assert canary.encode("utf-16-be") not in raw_bytes, (
                f"UTF-16BE canary {canary!r} leaked in {db_file.name}"
            )


@pytest.mark.asyncio
async def test_orchestrator_end_to_end_vault_and_plane_b1_zero_plaintext_on_disk(
    tmp_path: Path,
) -> None:
    """Ingest WORK + PERSONAL omnichannel threads + K1/PAT secrets and verify 0 plaintext bytes on disk."""
    clock = ManualSteppingClock(datetime(2026, 6, 15, 9, 30, tzinfo=timezone.utc))
    container = MailOrganizerContainer.create_sqlite_test_container(tmp_path, clock=clock)
    tenant_id = "tenant_zero_pt"
    user_id = 42

    container.ensure_user_vault(
        tenant_id,
        user_id,
        privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
    )

    # 1. Bootstrap watermark so live queue jobs drain immediately
    await container.inbound_queue.enqueue_idempotent(
        tenant_id,
        user_id,
        QueueJobKind.BOOTSTRAP,
        "boot_zero_pt",
        '{"email":"owner.secret42@enterprise-canary.io","owner_title":"Chief Counsel Canary"}',
    )

    work_canary_subj = "CANARY_WORK_SUBJECT_99481_PROJECT_HYPERION"
    work_canary_body = (
        "Please approve CANARY_WORK_CLAUSE_88217 for USD 145000 by Friday; "
        "contact priya.canary@client-vault.org regarding PO-7741."
    )
    personal_canary_subj = "CANARY_PERSONAL_MEDICAL_33109_PRIVATE"
    personal_canary_body = (
        "Personal family medical appointment CANARY_PERSONAL_NOTE_55902 at clinic."
    )
    pat_canary = "CANARY_JIRA_SERVICE_PAT_SECRET_TOKEN_77123"
    k1_canary = "CANARY_K1_WIKI_SOP_CLAUSE_66541_CONFIDENTIAL"

    work_env = RawIngressEnvelope(
        tenant_id=tenant_id,
        user_id=user_id,
        channel=ChannelKind.EMAIL,
        external_msg_id="msg_work_canary_1",
        external_thread_id="thr_work_canary_1",
        direction=EventDirection.INBOUND,
        sender_handle="priya.canary@client-vault.org",
        sender_display_name="Priya Canary",
        to_handles=("owner.secret42@enterprise-canary.io",),
        cc_handles=(),
        bcc_detected=False,
        headers_map={},
        spf_dkim_status="PASS",
        subject=work_canary_subj,
        body_text=work_canary_body,
        occurred_at_utc=clock.now_utc(),
    )
    personal_env = RawIngressEnvelope(
        tenant_id=tenant_id,
        user_id=user_id,
        channel=ChannelKind.EMAIL,
        external_msg_id="msg_pers_canary_2",
        external_thread_id="thr_pers_canary_2",
        direction=EventDirection.INBOUND,
        sender_handle="family.doctor.canary@gmail.com",
        sender_display_name="Dr Canary",
        to_handles=("owner.secret42@gmail.com",),
        cc_handles=(),
        bcc_detected=False,
        headers_map={},
        spf_dkim_status="PASS",
        subject=personal_canary_subj,
        body_text=personal_canary_body,
        occurred_at_utc=clock.now_utc(),
    )

    await container.inbound_queue.enqueue_idempotent(
        tenant_id,
        user_id,
        QueueJobKind.GMAIL_DELTA,
        "delta_canary_batch",
        f'{{"envelopes":[{work_env.model_dump_json()},{personal_env.model_dump_json()}]}}',
    )
    outcomes = await container.enrichment_worker.drain_user_queue(tenant_id, user_id)
    assert len(outcomes) == 2
    assert all(o["status"] == "DONE" for o in outcomes)

    # Store Plane B1 TenantVault SERVICE_PAT & TenantKnowledgeDEK K1 chunk
    await container.tenant_service.upsert_connector_config(
        tenant_id,
        TenantConnectorConfigDto(
            config_id="cfg_jira_canary_1",
            tenant_id=tenant_id,
            provider_key=ExternalProviderKey.JIRA,
            category=ExternalCategory.PM_TRACKER,
            auth_mode=ConnectorAuthMode.SERVICE_PAT,
            client_secret=pat_canary,
            sovereignty_mode=SovereigntyMode.PLATFORM_MANAGED,
            is_enabled=True,
        ),
    )
    await container.tenant_service.upsert_shared_k1_chunks(
        tenant_id,
        [
            KnowledgeChunkDto(
                chunk_id="k1_canary_1",
                tenant_id=tenant_id,
                provider_key=ExternalProviderKey.CONFLUENCE,
                external_doc_id="DOC-CANARY-99",
                doc_title="CANARY_K1_DOC_TITLE_4421",
                doc_url="https://wiki.internal/canary-4421",
                chunk_text=k1_canary,
                embedding_bytes=b"\x00\x00\x80?" * 64,
                doc_updated_at_utc=clock.now_utc(),
                synced_at_utc=clock.now_utc(),
            )
        ],
    )

    # Verify exact 26 vault tables and 6 Plane B1 tables exist
    vault_path = container.vault_pool.resolve_vault_path(tenant_id, user_id)
    conn_v = sqlite3.connect(str(vault_path))
    try:
        v_tables = {
            str(r[0])
            for r in conn_v.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'mo2_%'"
            ).fetchall()
        }
    finally:
        conn_v.close()
    assert v_tables == set(EXPECTED_USER_VAULT_TABLES)
    assert len(v_tables) == 26

    b1_path = tmp_path / "plane_b1_shared.db"
    conn_b1 = sqlite3.connect(str(b1_path))
    try:
        b1_tables = {
            str(r[0])
            for r in conn_b1.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'mo2_tenant_%'"
            ).fetchall()
        }
    finally:
        conn_b1.close()
    assert b1_tables == set(EXPECTED_TENANT_SHARED_TABLES)
    assert len(b1_tables) == 6

    # Scan raw bytes of vault.db, -wal, -shm, and plane_b1_shared.db (+ -wal/-shm)
    all_db_files = [
        vault_path,
        Path(f"{vault_path}-wal"),
        Path(f"{vault_path}-shm"),
        b1_path,
        Path(f"{b1_path}-wal"),
        Path(f"{b1_path}-shm"),
    ]
    canaries = [
        work_canary_subj,
        "CANARY_WORK_CLAUSE_88217",
        "priya.canary@client-vault.org",
        "owner.secret42@enterprise-canary.io",
        "Chief Counsel Canary",
        personal_canary_subj,
        "CANARY_PERSONAL_NOTE_55902",
        "family.doctor.canary@gmail.com",
        pat_canary,
        k1_canary,
        "CANARY_K1_DOC_TITLE_4421",
    ]
    _assert_zero_canary_bytes_on_disk(all_db_files, canaries)

    await container.vault_pool.close_all_and_zero_ram()


@pytest.mark.asyncio
async def test_aad_cell_swap_raises_vault_integrity_or_tamper_error_and_tenant_scopes_isolated(
    tmp_path: Path,
) -> None:
    """Verify AAD cell-swap raises VaultIntegrityOrTamperError (500) & TenantVault/K1 scope isolation."""
    clock = ManualSteppingClock(datetime(2026, 6, 15, 10, 0, tzinfo=timezone.utc))
    container = MailOrganizerContainer.create_sqlite_test_container(tmp_path, clock=clock)
    tenant_id = "tenant_aad"
    user_id = 7
    container.ensure_user_vault(tenant_id, user_id)

    async with container.vault_pool.acquire_user_session(
        tenant_id, user_id, write=True
    ) as handle:
        thr_repo = ThreadAndEventRepo(
            handle.session, container.cipher, handle.keys, clock=clock
        )
        t1 = thr_repo.upsert_thread(
            external_thread_id="ext_t1",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Subject Row One",
            card_summary="Summary Row One",
        )
        t2 = thr_repo.upsert_thread(
            external_thread_id="ext_t2",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Subject Row Two",
            card_summary="Summary Row Two",
        )

        # Swap subject_enc from row t2 into row t1 (AAD row_pk mismatch!)
        t2_subj_enc = handle.session.execute(
            text("SELECT subject_enc FROM mo2_threads WHERE thread_id = :tid"),
            {"tid": t2.thread_id},
        ).scalar_one()
        handle.session.execute(
            text("UPDATE mo2_threads SET subject_enc = :enc WHERE thread_id = :tid"),
            {"enc": t2_subj_enc, "tid": t1.thread_id},
        )

        with pytest.raises(VaultIntegrityOrTamperError) as exc_info:
            thr_repo.get_thread_by_id(t1.thread_id)
        assert exc_info.value.http_status == 500

    # Verify TenantVault (TENANT_SECRET) vs TenantKnowledgeDEK (TENANT_KNOWLEDGE) round-trip & cross-scope block
    from mail_organizer_v1.contracts.enums import TenantKeyScope

    secret_aad = TenantAadCoordinates(
        tenant_id=tenant_id,
        table_name="mo2_tenant_connector_configs",
        row_pk="jira",
        column_name="encrypted_pat_or_oauth_client",
        key_scope=TenantKeyScope.TENANT_SECRET,
    )
    k1_aad = TenantAadCoordinates(
        tenant_id=tenant_id,
        table_name="mo2_tenant_connector_configs",
        row_pk="jira",
        column_name="encrypted_pat_or_oauth_client",
        key_scope=TenantKeyScope.TENANT_KNOWLEDGE,
    )
    ct_secret = container.cipher.encrypt_tenant_text("super-secret-pat", secret_aad)
    assert ct_secret.startswith("MO2T:v1:S:")
    assert container.cipher.decrypt_tenant_text(ct_secret, secret_aad) == "super-secret-pat"

    with pytest.raises(VaultIntegrityOrTamperError):
        container.cipher.decrypt_tenant_text(ct_secret, k1_aad)

    await container.vault_pool.close_all_and_zero_ram()


@pytest.mark.asyncio
async def test_mode_a_rejects_escrow_403_and_mode_b_enforces_422_audit_and_personal_seal_403(
    tmp_path: Path,
) -> None:
    """Verify Mode A -> 403, Mode B missing ticket -> 422, Mode B WORK unwrap + AuditEngine & PERSONAL -> 403."""
    clock = ManualSteppingClock(datetime(2026, 6, 15, 11, 0, tzinfo=timezone.utc))
    audit = AuditEngine(audit_dir=tmp_path / "audit")
    container = MailOrganizerContainer.create_sqlite_test_container(
        tmp_path, clock=clock, audit_engine=audit
    )

    # 1. Mode A user: valid ticket/reason MUST still be rejected with HTTP 403 PrivacyScopeSealedError
    container.ensure_user_vault(
        "tenant_mode_a",
        101,
        privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
    )
    with pytest.raises(PrivacyScopeSealedError) as mode_a_err:
        await container.decision_orchestrator.execute_mode_b_handover(
            tenant_id="tenant_mode_a",
            admin_user_id=900,
            target_user_id=101,
            backup_assignee_email="backup@acme.com",
            reason_code="EXTENDED_MEDICAL_LEAVE",
            ticket_reference="HR-INC-2026-001",
        )
    assert mode_a_err.value.http_status == 403

    # 2. Mode B user: seed both WORK and PERSONAL threads
    container.ensure_user_vault(
        "tenant_mode_b",
        202,
        privacy_mode=PrivacyMode.MODE_B_AUDITED_CONTINUITY_ESCROW,
    )
    async with container.vault_pool.acquire_user_session(
        "tenant_mode_b", 202, write=True
    ) as w_handle:
        thr_repo = ThreadAndEventRepo(
            w_handle.session, container.cipher, w_handle.keys, clock=clock
        )
        work_thr = thr_repo.upsert_thread(
            external_thread_id="ext_work_b",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Work Renewal Contract",
        )
        pers_thr = thr_repo.upsert_thread(
            external_thread_id="ext_pers_b",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.PERSONAL,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.NORMAL,
            subject="Private Family Matter",
        )
        att_repo = AttachmentAndExtLinkRepo(
            w_handle.session, container.cipher, w_handle.keys, clock=clock
        )
        _ = att_repo

    # 2a. Missing ticket_reference -> HTTP 422 InvalidHandoverPayloadError
    with pytest.raises(InvalidHandoverPayloadError) as missing_ticket_err:
        await container.decision_orchestrator.execute_mode_b_handover(
            tenant_id="tenant_mode_b",
            admin_user_id=900,
            target_user_id=202,
            backup_assignee_email="backup@acme.com",
            reason_code="DEPARTURE_HANDOVER",
            ticket_reference="",
        )
    assert missing_ticket_err.value.http_status == 422

    # 2b. Requesting PERSONAL scope -> HTTP 403 PrivacyScopeSealedError
    with pytest.raises(PrivacyScopeSealedError) as pers_req_err:
        await container.decision_orchestrator.execute_mode_b_handover(
            tenant_id="tenant_mode_b",
            admin_user_id=900,
            target_user_id=202,
            backup_assignee_email="backup@acme.com",
            reason_code="DEPARTURE_HANDOVER",
            ticket_reference="SEC-TICKET-889",
            requested_scope="PERSONAL",
        )
    assert pers_req_err.value.http_status == 403

    # 2c. Valid Mode B WORK handover -> unwraps DEK_work, records AuditEngine event, seals DEK_personal
    res = await container.decision_orchestrator.execute_mode_b_handover(
        tenant_id="tenant_mode_b",
        admin_user_id=900,
        target_user_id=202,
        backup_assignee_email="backup@acme.com",
        reason_code="DEPARTURE_HANDOVER",
        ticket_reference="SEC-TICKET-890",
        requested_scope="WORK",
    )
    assert res["unwrapped_scope"] == "WORK"
    assert res["personal_scope_sealed"] is True

    assert any(r.action_type == BreakGlassAuditEventType for r in audit._active_records)
    assert AuditEngine.verify_chain_integrity(audit._active_records) == (True, None)

    async with container.vault_pool.acquire_user_session(
        "tenant_mode_b", 202, write=False
    ) as bg_handle:
        assert bg_handle.keys.is_break_glass_handover is True
        assert bg_handle.keys.dek_personal is None
        bg_thr_repo = ThreadAndEventRepo(
            bg_handle.session, container.cipher, bg_handle.keys, clock=clock
        )
        loaded_work = bg_thr_repo.get_thread_by_id(work_thr.thread_id)
        assert loaded_work is not None
        assert loaded_work.subject == "Work Renewal Contract"

        with pytest.raises(PrivacyScopeSealedError) as sealed_err:
            bg_thr_repo.get_thread_by_id(pers_thr.thread_id)
        assert sealed_err.value.http_status == 403

        bg_cmt_repo = CommitmentAndOccasionRepo(
            bg_handle.session, container.cipher, bg_handle.keys, clock=clock
        )
        with pytest.raises(PrivacyScopeSealedError):
            bg_cmt_repo.list_commitments_by_filter(dek_scope=DekScope.PERSONAL)

    await container.vault_pool.close_all_and_zero_ram()
