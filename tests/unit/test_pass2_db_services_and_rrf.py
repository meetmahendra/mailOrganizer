# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Pass 2 Verification Suite — SovereignVaultPool, DurableInboundQueue, Plane B1, 4-Way RRF & Encrypted Repos."""

from __future__ import annotations

import ast
import asyncio
from collections.abc import Generator
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
import hashlib
import os
from pathlib import Path
import sqlite3
import statistics
import time

import numpy as np
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session, sessionmaker

from core_platform.app.telemetry.audit_engine import AuditEngine

from mail_organizer_v1.contracts import (
    AliasKind,
    AliasLinkStatus,
    AtomKind,
    AtomRelationKind,
    AttachmentMetaDto,
    AttachmentSourceKind,
    BallInCourt,
    BreakGlassAuditEventType,
    ChannelKind,
    CntRevDiffRow,
    CommitmentDirection,
    CommitmentDto,
    CommitmentStatus,
    ConnectorAuthMode,
    ConsentProofEnvelope,
    ContinuityHandoverRequest,
    DeadlineType,
    DekScope,
    DpdpConsentMode,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    DurableInboundQueuePort,
    EpistemicMode,
    EpistemicStatus,
    EventDirection,
    EvidenceTier,
    ExclusionReason,
    ExternalCategory,
    ExternalProviderKey,
    FactVolatility,
    FestivalRecord,
    InvalidHandoverPayloadError,
    KnowledgeChunkDto,
    LineageRelationType,
    ManualSteppingClock,
    MemoryTier,
    OAuthHealthStatus,
    OccasionKind,
    OrgMemberRecord,
    PastDisposition,
    Polarity,
    PrivacyMode,
    PrivacyScopeSealedError,
    ProjectStatus,
    QueueJobKind,
    QueueJobStatus,
    RecipientAction,
    RecipientRole,
    RedactedStaffAskSpec,
    RelationshipTier,
    SemanticAtomDto,
    SituationStatus,
    SovereignVaultPort,
    StaffChaseChannel,
    StaffChaseStatus,
    StagedDraftDto,
    StaleDraftVersionConflictError,
    StanceProvenance,
    TeamRelationKind,
    TelemetryCountersDto,
    TenantConnectorConfigDto,
    TenantOrgAndKnowledgePort,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
    VaultIdleEvictSeconds,
    VoiceGistPill,
)
from mail_organizer_v1.platform_ext import (
    DurableInboundQueue,
    SovereignVaultPool,
    TenantOrgAndKnowledgeService,
    VaultCipher,
    VaultHandlePool,
    generate_escrow_rsa4096_keypair,
)
from mail_organizer_v1.storage import (
    AttachmentAndExtLinkRepo,
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    ProjectAndSituationRepo,
    RamHybridSearchIndex,
    RamIndexDocument,
    SemanticAtomAndFactRepo,
    StaleCardVersionError,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
    ensure_tenant_shared_schema,
    ensure_vault_schema,
    inspect_vault_tables,
)

PACKAGE_ROOT = Path(__file__).resolve().parents[2] / "mail_organizer_v1"


# ============================================================================
# 1. Raw Disk Byte Scan: ZERO Plaintext Sensitive Strings in `vault.db`
# ============================================================================


@pytest.mark.asyncio
async def test_zero_plaintext_on_disk_across_all_repositories_and_queue(
    tmp_path: Path,
) -> None:
    master_key = os.urandom(32)
    user_salt = os.urandom(32)
    clock = ManualSteppingClock(datetime(2026, 8, 10, 9, 30, 0, tzinfo=timezone.utc))

    pool = SovereignVaultPool(
        tmp_path / "vaults",
        master_key,
        clock=clock,
        schema_initializer=ensure_vault_schema,
    )
    assert isinstance(pool, SovereignVaultPort)
    assert VaultHandlePool is SovereignVaultPool

    keys = pool.provision_user_vault(
        tenant_id="acme_in",
        user_id=101,
        privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
        user_secret_salt_bytes=user_salt,
        created_at_utc=clock.now_utc(),
    )

    queue = DurableInboundQueue(pool, clock=clock)
    await queue.enqueue_idempotent(
        "acme_in",
        101,
        QueueJobKind.GMAIL_DELTA,
        "hist-9912",
        '{"secret_subject":"ULTRA_SECRET_QUEUE_SUBJECT_8841"}',
    )

    sensitive_markers = [
        "FOUNDER_SECRET_TITLE_VP",
        "owner.secret@acme-india.in",
        "Rohan Kulkarni Secret Counterparty",
        "rohan.secret@partner-corp.in",
        "+919820998877",
        "PROJECT_TITAN_CONFIDENTIAL_NAME",
        "SITUATION_MERGER_ALPHA_TITLE",
        "CARRYOVER_SECRET_LINEAGE_NOTE",
        "ACTOR_STANCE_SECRET_OBJECTION",
        "THREAD_SUBJECT_ZERO_KNOWLEDGE_991",
        "PERSONAL_HEALTH_REPORT_SUBJECT_777",
        "RAW_EMAIL_BODY_SECRET_CLAUSE_4412",
        "NORMALIZED_BODY_SECRET_CLAUSE_4412",
        "SPARSE_SECRET_TOKEN_INV_7788",
        "BASELINE_PRICE_INR_42_LAKH_SECRET",
        "REVISED_PRICE_INR_49_LAKH_SECRET",
        "CITATION_PROSE_SECRET_ATOM_TEXT",
        "EVIDENCE_QUOTE_SECRET_SPAN_TEXT",
        "entity_slot_secret_cap_key",
        "TEMPORAL_FACT_SECRET_SUBJECT",
        "TEMPORAL_FACT_SECRET_VALUE_99",
        "Send confidential term sheet today",
        "COMMITMENT_EVIDENCE_QUOTE_SECRET_11",
        "OCCASION_BEREAVEMENT_PRIVATE_NOTE",
        "SECRET_INVOICE_ATTACHMENT_Q3.pdf",
        "EXTRACTED_OCR_SECRET_SUMMARY_552",
        "RAW_PDF_BINARY_SECRET_PAYLOAD_BYTES",
        "JIRA-SECRET-KEY-909",
        "https://jira.internal.acme/browse/JIRA-SECRET-KEY-909",
        "PRIVATE_NOTION_PAGE_TITLE_SECRET",
        "PRIVATE_NOTION_BODY_CHUNK_SECRET",
        "DRAFT_REPLY_SECRET_BODY_PROSE_331",
        "REDACTED_STAFF_QUESTION_SECRET_99",
        "STAFF_CHASE_ANSWER_SECRET_77",
        "ULTRA_SECRET_QUEUE_SUBJECT_8841",
        "oauth_refresh_secret_token_xyz_999",
    ]

    async with pool.acquire_user_session("acme_in", 101, write=True) as handle:
        session = handle.session

        prof_repo = VaultProfileAndConsentRepo(session, pool, keys, clock=clock)
        prof_repo.upsert_user_profile(
            current_title="FOUNDER_SECRET_TITLE_VP",
            self_aliases=("owner.secret@acme-india.in",),
            owned_domains=("acme-india.in",),
            cohort_style_priors={"greeting": "Hi"},
            bootstrap_completed_utc=clock.now_utc(),
        )
        prof_repo.upsert_user_connector_account(
            provider_key=ExternalProviderKey.JIRA,
            account_label="rohan.secret@partner-corp.in",
            oauth_tokens={"refresh_token": "oauth_refresh_secret_token_xyz_999"},
            granted_scopes=("read:jira-work",),
            status=OAuthHealthStatus.LINKED,
        )
        prof_repo.upsert_contrastive_profile(
            profile_id="prof-1",
            positive_exemplars=("Keep concise",),
            negative_exemplars=("Avoid fluff",),
            action_priors={"DECIDE_APPROVE": 0.8},
        )
        prof_repo.record_consent_audit(
            ConsentProofEnvelope(
                channel=ChannelKind.VOICE_CALL,
                external_ref_id="call-secret-ref-1",
                policy_mode=DpdpConsentMode.ALL_PARTY_CONSENT,
                all_parties_consented=True,
                proof_payload_sha256=hashlib.sha256(b"proof").hexdigest(),
                recorded_at_utc=clock.now_utc(),
            )
        )

        contact_repo = ContactAndIdentityRepo(session, pool, keys, clock=clock)
        contact = contact_repo.upsert_contact(
            handle="rohan.secret@partner-corp.in",
            display_name="Rohan Kulkarni Secret Counterparty",
            relationship_tier=RelationshipTier.CLIENT,
            org_name="Partner Corp",
            role_title="Procurement Head",
        )
        assert contact is not None
        contact_repo.add_or_quarantine_alias(
            contact_id=contact.contact_id,
            alias_kind=AliasKind.PHONE_E164,
            alias_value="+919820998877",
        )

        proj_repo = ProjectAndSituationRepo(session, pool, keys, clock=clock)
        proj = proj_repo.upsert_project(
            project_id="proj-1",
            project_name="PROJECT_TITAN_CONFIDENTIAL_NAME",
            dek_scope=DekScope.WORK,
        )
        sit1 = proj_repo.create_or_update_situation(
            situation_id="sit-1",
            project_id=proj.project_id,
            canonical_title="SITUATION_MERGER_ALPHA_TITLE",
            anchor_entities=("Partner Corp",),
            sources_badge=("EMAIL",),
        )
        sit2 = proj_repo.create_or_update_situation(
            situation_id="sit-2",
            project_id=proj.project_id,
            canonical_title="Successor Situation",
        )
        proj_repo.link_lineage_edge(
            parent_situation_id=sit1.situation_id,
            child_situation_id=sit2.situation_id,
            relation_type=LineageRelationType.EXTENDS,
            carryover_summary="CARRYOVER_SECRET_LINEAGE_NOTE",
        )
        proj_repo.append_actor_stance(
            situation_id=sit1.situation_id,
            actor_contact_id=contact.contact_id,
            epistemic_mode=EpistemicMode.OBJECTION,
            provenance=StanceProvenance.DIRECT,
            stance_summary="ACTOR_STANCE_SECRET_OBJECTION",
        )

        thr_repo = ThreadAndEventRepo(session, pool, keys, clock=clock)
        thr_work = thr_repo.upsert_thread(
            thread_id="thr-work-1",
            external_thread_id="gmail-thr-1001",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.HIGH,
            subject="THREAD_SUBJECT_ZERO_KNOWLEDGE_991",
            project_id=proj.project_id,
            situation_id=sit1.situation_id,
            cnt_rev_rows=(
                CntRevDiffRow(
                    slot_label="Cap",
                    cnt_baseline="42L",
                    rev_current="49L",
                    delta_summary="+7L",
                    source_citation="evt-1",
                ),
            ),
        )
        _ = thr_repo.upsert_thread(
            thread_id="thr-pers-1",
            external_thread_id="gmail-thr-pers-99",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.PERSONAL,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.RESOLVED,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.LOW,
            subject="PERSONAL_HEALTH_REPORT_SUBJECT_777",
        )
        evt = thr_repo.append_event(
            event_id="evt-1",
            thread_id=thr_work.thread_id,
            project_id=proj.project_id,
            situation_id=sit1.situation_id,
            external_msg_id="gmail-msg-5001",
            root_claim_hash="a" * 64,
            sender_contact_id=contact.contact_id,
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=clock.now_utc(),
            raw_body="RAW_EMAIL_BODY_SECRET_CLAUSE_4412",
            normalized_text="NORMALIZED_BODY_SECRET_CLAUSE_4412",
            sparse_terms=("SPARSE_SECRET_TOKEN_INV_7788",),
            dense_embedding=(0.25, 0.5, 0.75, 0.1),
        )

        atom_repo = SemanticAtomAndFactRepo(session, pool, keys, clock=clock)
        atom = atom_repo.insert_atom(
            SemanticAtomDto(
                atom_id="atom-1",
                project_id=proj.project_id,
                situation_id=sit1.situation_id,
                source_event_id=evt.event_id,
                speaker_contact_id=contact.contact_id,
                dek_scope=DekScope.WORK,
                atom_kind=AtomKind.COMMITMENT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="entity_slot_secret_cap_key",
                cnt_baseline_value="BASELINE_PRICE_INR_42_LAKH_SECRET",
                rev_current_value="REVISED_PRICE_INR_49_LAKH_SECRET",
                citation_prose_atom="CITATION_PROSE_SECRET_ATOM_TEXT",
                evidence_quote_span="EVIDENCE_QUOTE_SECRET_SPAN_TEXT",
                believed_by_contact_ids=(contact.contact_id,),
                valid_from_utc=clock.now_utc(),
            )
        )
        atom_repo.upsert_temporal_fact(
            source_event_id=evt.event_id,
            situation_id=sit1.situation_id,
            contact_id=contact.contact_id,
            subject="TEMPORAL_FACT_SECRET_SUBJECT",
            predicate="credit_limit",
            value="TEMPORAL_FACT_SECRET_VALUE_99",
            epistemic_status="AUTHORITATIVE_DECISION",
        )

        cmt_repo = CommitmentAndOccasionRepo(session, pool, keys, clock=clock)
        cmt_repo.upsert_commitment(
            CommitmentDto(
                commitment_id="cmt-1",
                atom_id=atom.atom_id,
                situation_id=sit1.situation_id,
                project_id=proj.project_id,
                thread_id=thr_work.thread_id,
                dek_scope=DekScope.WORK,
                direction=CommitmentDirection.OWED_BY_ME,
                counterparty_contact_id=contact.contact_id,
                status=CommitmentStatus.COMMITTED,
                polarity=Polarity.AFFIRMED,
                deadline_type=DeadlineType.HARD_SLA,
                counterparty_tz="Asia/Kolkata",
                due_at_utc=clock.now_utc() + timedelta(days=2),
                title_short="Send confidential term sheet today",
                evidence_quote="COMMITMENT_EVIDENCE_QUOTE_SECRET_11",
            )
        )
        cmt_repo.upsert_occasion_event(
            contact_id=contact.contact_id,
            occasion_kind=OccasionKind.BEREAVEMENT,
            occurred_at_utc=clock.now_utc() - timedelta(days=5),
            context_note="OCCASION_BEREAVEMENT_PRIVATE_NOTE",
        )

        att_repo = AttachmentAndExtLinkRepo(session, pool, keys, clock=clock)
        att_repo.upsert_attachment(
            evt.event_id,
            AttachmentMetaDto(
                vault_file_id="att-1",
                sha256_hash=hashlib.sha256(b"pdf").hexdigest(),
                source_kind=AttachmentSourceKind.MIME,
                filename="SECRET_INVOICE_ATTACHMENT_Q3.pdf",
                mime_type="application/pdf",
                byte_size=33,
                cloud_url="https://drive.google.com/file/d/secret-doc-id",
                ocr_confidence=0.98,
                alignment_confidence=0.96,
                arithmetic_verified=True,
                is_password_protected=False,
                is_blocked_extension=False,
                table_row_count=4,
                extracted_summary="EXTRACTED_OCR_SECRET_SUMMARY_552",
                visual_crop_png_bytes=b"\x89PNG_SECRET_CROP_BYTES",
            ),
            raw_blob=b"RAW_PDF_BINARY_SECRET_PAYLOAD_BYTES",
        )
        att_repo.upsert_external_link(
            local_entity_type="THREAD",
            local_entity_id=thr_work.thread_id,
            provider_key=ExternalProviderKey.JIRA,
            external_key="JIRA-SECRET-KEY-909",
            external_url="https://jira.internal.acme/browse/JIRA-SECRET-KEY-909",
            external_status="IN_PROGRESS",
        )
        att_repo.upsert_personal_k1_chunks(
            [
                KnowledgeChunkDto(
                    chunk_id="pchk-1",
                    tenant_id="acme_in",
                    provider_key=ExternalProviderKey.NOTION,
                    external_doc_id="notion-priv-77",
                    doc_title="PRIVATE_NOTION_PAGE_TITLE_SECRET",
                    doc_url="https://notion.so/private-77",
                    chunk_text="PRIVATE_NOTION_BODY_CHUNK_SECRET",
                    embedding_bytes=np.asarray([0.1, 0.2, 0.3, 0.4], dtype=np.float32).tobytes(),
                    doc_updated_at_utc=clock.now_utc(),
                    synced_at_utc=clock.now_utc(),
                )
            ]
        )

        draft_repo = DraftAndChaseRepo(session, pool, keys, clock=clock)
        draft_repo.stage_or_bump_draft(
            StagedDraftDto(
                draft_id="drf-1",
                thread_id=thr_work.thread_id,
                draft_version=1,
                status=DraftStatus.STAGED,
                draft_mode=DraftMode.FULL_PROSE_DRAFT,
                dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
                to_handles=("rohan.secret@partner-corp.in",),
                cc_handles=(),
                subject="Re: THREAD_SUBJECT_ZERO_KNOWLEDGE_991",
                body_text="DRAFT_REPLY_SECRET_BODY_PROSE_331",
                voice_gist_pills=(
                    VoiceGistPill(
                        pill_id="p1",
                        label_short="Approve",
                        clause_directive="Approve revised cap",
                    ),
                ),
                track_changes_html_tokens=(),
                readback_chips=(),
                attached_vault_ids=("att-1",),
                mixed_domain_warning=False,
                unshared_cloud_link_warning=True,
                unshared_drive_urls=("https://drive.google.com/file/d/secret-doc-id",),
            )
        )
        staff_contact = contact_repo.upsert_contact(
            handle="staff.ops@acme-india.in",
            display_name="Anita Ops",
            relationship_tier=RelationshipTier.STAFF,
        )
        assert staff_contact is not None
        draft_repo.create_staff_chases(
            thr_work.thread_id,
            [
                RedactedStaffAskSpec(
                    chase_id="chase-1",
                    barrier_group_id="bg-1",
                    delegate_contact_id=staff_contact.contact_id,
                    delivery_channel=StaffChaseChannel.WHATSAPP,
                    redacted_question_1line="REDACTED_STAFF_QUESTION_SECRET_99",
                    forbidden_terms_stripped=("margin",),
                    sla_cutoff_utc=clock.now_utc() + timedelta(hours=2),
                )
            ],
        )
        draft_repo.record_chase_reply_and_check_barrier(
            "chase-1", "STAFF_CHASE_ANSWER_SECRET_77"
        )

    # Close & checkpoint WAL so all pages are flushed onto vault.db on disk
    await pool.close_all_and_zero_ram()
    vault_path = pool.resolve_vault_path("acme_in", 101)
    assert vault_path.is_file()

    # Confirm `ram_fts_index` virtual table was NEVER created on disk
    with sqlite3.connect(str(vault_path)) as raw_check_conn:
        on_disk_tables = inspect_vault_tables(raw_check_conn)
    assert "ram_fts_index" not in on_disk_tables

    raw_bytes = vault_path.read_bytes()
    wal_path = Path(f"{vault_path}-wal")
    if wal_path.is_file():
        raw_bytes += wal_path.read_bytes()
    assert len(raw_bytes) > 4096

    for secret in sensitive_markers:
        assert secret.encode("utf-8") not in raw_bytes, f"Plaintext UTF-8 leak for: {secret}"
        assert secret.encode("utf-16-le") not in raw_bytes, (
            f"Plaintext UTF-16LE leak for: {secret}"
        )

    # Re-unlock and verify lossless round-trip decryption
    reunlocked = pool.unlock_user_vault(
        tenant_id="acme_in", user_id=101, user_secret_salt_bytes=user_salt
    )
    async with pool.acquire_user_session("acme_in", 101, write=False) as r_handle:
        s2 = r_handle.session
        thr_loaded = ThreadAndEventRepo(s2, pool, reunlocked, clock=clock).get_thread_by_id(
            "thr-work-1"
        )
        assert thr_loaded is not None
        assert thr_loaded.subject == "THREAD_SUBJECT_ZERO_KNOWLEDGE_991"

        atoms_loaded = SemanticAtomAndFactRepo(
            s2, pool, reunlocked, clock=clock
        ).get_active_atoms_for_slot("entity_slot_secret_cap_key")
        assert len(atoms_loaded) == 1
        assert atoms_loaded[0].entity_slot_key == "entity_slot_secret_cap_key"
        assert atoms_loaded[0].rev_current_value == "REVISED_PRICE_INR_49_LAKH_SECRET"
        assert atoms_loaded[0].believed_by_contact_ids == (contact.contact_id,)

        att_repo_r = AttachmentAndExtLinkRepo(s2, pool, reunlocked, clock=clock)
        att_meta = att_repo_r.get_attachment("att-1")
        assert att_meta is not None and att_meta.filename == "SECRET_INVOICE_ATTACHMENT_Q3.pdf"
        assert att_repo_r.get_attachment_blob("att-1") == b"RAW_PDF_BINARY_SECRET_PAYLOAD_BYTES"

    await pool.close_all_and_zero_ram()


# ============================================================================
# 2. `self_aliases` Exclusion Guard & Identity / Homonym / Team Overlay Rules
# ============================================================================


@pytest.mark.asyncio
async def test_self_aliases_exclusion_and_identity_resolution_guards(
    tmp_path: Path,
) -> None:
    master_key = os.urandom(32)
    user_salt = os.urandom(32)
    clock = ManualSteppingClock(datetime(2026, 8, 12, 10, 0, tzinfo=timezone.utc))

    pool = SovereignVaultPool(
        tmp_path / "vaults",
        master_key,
        clock=clock,
        schema_initializer=ensure_vault_schema,
    )
    keys = pool.provision_user_vault(
        tenant_id="acme_in",
        user_id=7,
        privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
        user_secret_salt_bytes=user_salt,
    )

    async with pool.acquire_user_session("acme_in", 7, write=True) as handle:
        session = handle.session
        prof_repo = VaultProfileAndConsentRepo(session, pool, keys, clock=clock)
        prof_repo.upsert_user_profile(
            current_title="Managing Director",
            self_aliases=(
                "md@acme.in",
                "founder.personal@gmail.com",
                "+91 98100-11223",
            ),
            owned_domains=("acme.in",),
        )

        contact_repo = ContactAndIdentityRepo(session, pool, keys, clock=clock)

        # Every case/format variant of owner's self_aliases MUST be rejected (`None`)
        assert (
            contact_repo.upsert_contact(handle="MD@Acme.in", display_name="Self MD")
            is None
        )
        assert (
            contact_repo.upsert_contact(
                handle="Founder <founder.personal@gmail.com>",
                display_name="Self Gmail",
            )
            is None
        )
        assert (
            contact_repo.upsert_contact(handle="9810011223", display_name="Self Mobile 10d")
            is None
        )
        assert (
            contact_repo.upsert_contact(
                handle="09810011223", display_name="Self Mobile Trunk0"
            )
            is None
        )

        # Verify zero rows inserted into mo2_contacts & mo2_contact_aliases
        total_contacts = session.execute(text("SELECT COUNT(*) FROM mo2_contacts")).scalar_one()
        total_aliases = session.execute(
            text("SELECT COUNT(*) FROM mo2_contact_aliases")
        ).scalar_one()
        assert total_contacts == 0
        assert total_aliases == 0

        # Real counterparties succeed; corporate domain vs public webmail domain behavior
        vikram_a = contact_repo.upsert_contact(
            handle="vikram@clientcorp.in",
            display_name="Vikram Mehta",
            relationship_tier=RelationshipTier.VIP,
        )
        vikram_b = contact_repo.upsert_contact(
            handle="vikram.other@gmail.com",
            display_name="Vikram Sharma",
            relationship_tier=RelationshipTier.VENDOR,
        )
        assert vikram_a is not None and vikram_b is not None

        # Adding owner self-alias onto a counterparty is also blocked
        assert (
            contact_repo.add_or_quarantine_alias(
                contact_id=vikram_a.contact_id,
                alias_kind=AliasKind.EMAIL,
                alias_value="md@acme.in",
            )
            is None
        )

        # Handle collision quarantines duplicate handle onto second contact as HANDLE_COLLISION
        shared_phone = "+919900112233"
        a1 = contact_repo.add_or_quarantine_alias(
            contact_id=vikram_a.contact_id,
            alias_kind=AliasKind.PHONE_E164,
            alias_value=shared_phone,
        )
        assert a1 is not None and a1.link_status == AliasLinkStatus.VERIFIED_EXACT

        a2 = contact_repo.add_or_quarantine_alias(
            contact_id=vikram_b.contact_id,
            alias_kind=AliasKind.PHONE_E164,
            alias_value="9900112233",
        )
        assert a2 is not None and a2.link_status == AliasLinkStatus.HANDLE_COLLISION

        # Corporate domain lookup finds clientcorp.in; public webmail gmail.com returns []
        corp_matches = contact_repo.find_by_domain("clientcorp.in")
        assert [c.contact_id for c in corp_matches] == [vikram_a.contact_id]
        assert contact_repo.find_by_domain("gmail.com") == []

        # Homonym candidate search & permanent negative exclusion
        homonyms_before = contact_repo.find_homonym_candidates(
            "Vikram Mehta", exclude_contact_id=vikram_a.contact_id
        )
        assert [c.contact_id for c in homonyms_before] == [vikram_b.contact_id]

        contact_repo.record_permanent_exclusion(
            vikram_a.contact_id, vikram_b.contact_id, ExclusionReason.HOMONYM
        )
        assert contact_repo.is_pair_excluded(vikram_b.contact_id, vikram_a.contact_id) is True
        assert (
            contact_repo.find_homonym_candidates(
                "Vikram Mehta", exclude_contact_id=vikram_a.contact_id
            )
            == []
        )

        # Team overlay effective member resolution
        overlay = contact_repo.upsert_team_overlay(
            contact_id=vikram_a.contact_id,
            relation_kind=TeamRelationKind.SUBORDINATE,
            owned_scopes=("logistics", "customs"),
            authority_cap_inr=250_000,
            escalation_sla_hours=12,
        )
        assert overlay.authority_cap_inr == 250_000
        assert overlay.owned_scopes == ("logistics", "customs")

    await pool.close_all_and_zero_ram()


# ============================================================================
# 3. Mode A vs Mode B Continuity Handover (422 vs 403 + AuditEngine + Seal)
# ============================================================================


@pytest.mark.asyncio
async def test_mode_a_vs_mode_b_handover_422_403_audit_and_personal_seal(
    tmp_path: Path,
) -> None:
    master_key = os.urandom(32)
    salt_a = os.urandom(32)
    salt_b = os.urandom(32)
    clock = ManualSteppingClock(datetime(2026, 9, 1, 8, 0, tzinfo=timezone.utc))
    priv_pem, pub_pem = generate_escrow_rsa4096_keypair()

    # Dedicated Plane B1 SQLite DB + isolated AuditEngine directory
    tenant_engine = create_engine(
        f"sqlite:///{(tmp_path / 'plane_b1.db').as_posix()}", future=True
    )
    ensure_tenant_shared_schema(tenant_engine)
    tenant_sm = sessionmaker(bind=tenant_engine, expire_on_commit=False)

    @contextmanager
    def _tenant_session_factory(_tid: str) -> Generator[Session, None, None]:
        sess = tenant_sm()
        try:
            yield sess
            sess.commit()
        except BaseException:
            sess.rollback()
            raise
        finally:
            sess.close()

    audit_engine = AuditEngine(audit_dir=tmp_path / "audit_logs")
    pool = SovereignVaultPool(
        tmp_path / "vaults",
        master_key,
        clock=clock,
        schema_initializer=ensure_vault_schema,
        escrow_private_key_pem=priv_pem,
    )

    authorized_admins = {900}
    tenant_svc = TenantOrgAndKnowledgeService(
        cipher=pool.cipher,
        clock=clock,
        session_factory=_tenant_session_factory,
        vault_pool=pool,
        escrow_private_key_resolver=lambda tid: priv_pem if tid == "mode_b_co" else None,
        audit_engine=audit_engine,
        admin_authorizer=lambda req: req.admin_user_id in authorized_admins,
    )
    assert isinstance(tenant_svc, TenantOrgAndKnowledgePort)

    # Provision Mode A user (user 11 in tenant mode_a_co) & Mode B user (user 22 in tenant mode_b_co)
    _ = pool.provision_user_vault(
        tenant_id="mode_a_co",
        user_id=11,
        privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
        user_secret_salt_bytes=salt_a,
    )
    await tenant_svc.configure_tenant_privacy_policy(
        "mode_a_co",
        PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
        clock.now_utc(),
        admin_user_id=900,
    )

    owner_keys_b = pool.provision_user_vault(
        tenant_id="mode_b_co",
        user_id=22,
        privacy_mode=PrivacyMode.MODE_B_AUDITED_CONTINUITY_ESCROW,
        user_secret_salt_bytes=salt_b,
        escrow_rsa4096_pub=pub_pem,
    )
    await tenant_svc.configure_tenant_privacy_policy(
        "mode_b_co",
        PrivacyMode.MODE_B_AUDITED_CONTINUITY_ESCROW,
        clock.now_utc(),
        escrow_pub_key_pem=pub_pem,
        admin_user_id=900,
    )

    # Seed both WORK and PERSONAL threads, atoms & commitments into Mode B user 22's vault
    async with pool.acquire_user_session("mode_b_co", 22, write=True) as handle:
        s = handle.session
        thr_repo = ThreadAndEventRepo(s, pool, owner_keys_b, clock=clock)
        thr_w = thr_repo.upsert_thread(
            thread_id="thr-w",
            external_thread_id="ext-w",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.COMMIT_DELIVERABLE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Q3 Enterprise Renewal",
        )
        thr_p = thr_repo.upsert_thread(
            thread_id="thr-p",
            external_thread_id="ext-p",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.PERSONAL,
            ui_zone=UiZone.BRIEFING_WAITING,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.READ_KEEP_REF,
            urgency_tier=UrgencyTier.LOW,
            subject="Personal Tax Filing",
        )
        evt_w = thr_repo.append_event(
            event_id="ev-w",
            thread_id=thr_w.thread_id,
            external_msg_id="m-w",
            root_claim_hash="1" * 64,
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=clock.now_utc(),
            raw_body="Please sign enterprise MSA",
            normalized_text="Please sign enterprise MSA",
        )
        evt_p = thr_repo.append_event(
            event_id="ev-p",
            thread_id=thr_p.thread_id,
            external_msg_id="m-p",
            root_claim_hash="2" * 64,
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.PERSONAL,
            occurred_at_utc=clock.now_utc(),
            raw_body="Personal bank statement",
            normalized_text="Personal bank statement",
        )
        atom_repo = SemanticAtomAndFactRepo(s, pool, owner_keys_b, clock=clock)
        atom_w = atom_repo.insert_atom(
            SemanticAtomDto(
                atom_id="at-w",
                source_event_id=evt_w.event_id,
                dek_scope=DekScope.WORK,
                atom_kind=AtomKind.COMMITMENT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="msa_delivery",
                rev_current_value="Friday",
                citation_prose_atom="Sign enterprise MSA by Friday",
                evidence_quote_span="Please sign enterprise MSA",
                valid_from_utc=clock.now_utc(),
            )
        )
        atom_p = atom_repo.insert_atom(
            SemanticAtomDto(
                atom_id="at-p",
                source_event_id=evt_p.event_id,
                dek_scope=DekScope.PERSONAL,
                atom_kind=AtomKind.COMMITMENT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="tax_filing",
                rev_current_value="Sunday",
                citation_prose_atom="File personal ITR",
                evidence_quote_span="Personal bank statement",
                valid_from_utc=clock.now_utc(),
            )
        )
        cmt_repo = CommitmentAndOccasionRepo(s, pool, owner_keys_b, clock=clock)
        cmt_repo.upsert_commitment(
            CommitmentDto(
                commitment_id="cmt-work",
                atom_id=atom_w.atom_id,
                thread_id=thr_w.thread_id,
                dek_scope=DekScope.WORK,
                direction=CommitmentDirection.OWED_BY_ME,
                sponsor_user_id=22,
                status=CommitmentStatus.COMMITTED,
                polarity=Polarity.AFFIRMED,
                deadline_type=DeadlineType.HARD_SLA,
                counterparty_tz="Asia/Kolkata",
                title_short="Sign enterprise MSA by Friday",
                evidence_quote="Please sign enterprise MSA",
            )
        )
        cmt_repo.upsert_commitment(
            CommitmentDto(
                commitment_id="cmt-pers",
                atom_id=atom_p.atom_id,
                thread_id=thr_p.thread_id,
                dek_scope=DekScope.PERSONAL,
                direction=CommitmentDirection.OWED_BY_ME,
                sponsor_user_id=22,
                status=CommitmentStatus.COMMITTED,
                polarity=Polarity.AFFIRMED,
                deadline_type=DeadlineType.SOFT_ESTIMATE,
                counterparty_tz="Asia/Kolkata",
                title_short="Submit personal tax return",
                evidence_quote="Personal bank statement",
            )
        )

    await pool.lock_user_vault("mode_b_co", 22)

    # --- Case 1: Step A Invalid Payload -> HTTP 422 (`InvalidHandoverPayloadError`) ---
    for invalid_req in (
        ContinuityHandoverRequest(
            tenant_id="mode_b_co",
            admin_user_id=900,
            target_user_id=22,
            backup_assignee_email="deputy@modeb.in",
            reason_code="   ",
            ticket_reference="INC-101",
        ),
        ContinuityHandoverRequest(
            tenant_id="mode_b_co",
            admin_user_id=900,
            target_user_id=22,
            backup_assignee_email="deputy@modeb.in",
            reason_code="MEDICAL_LEAVE",
            ticket_reference="",
        ),
        ContinuityHandoverRequest(
            tenant_id="mode_b_co",
            admin_user_id=22,
            target_user_id=22,
            backup_assignee_email="deputy@modeb.in",
            reason_code="MEDICAL_LEAVE",
            ticket_reference="INC-101",
        ),
    ):
        with pytest.raises(InvalidHandoverPayloadError) as exc_422:
            await tenant_svc.open_mode_b_handover_lease(invalid_req, clock.now_utc())
        assert exc_422.value.http_status == 422

    # --- Case 2: Mode A Tenant/Vault -> HTTP 403 (`PrivacyScopeSealedError`) ---
    mode_a_req = ContinuityHandoverRequest(
        tenant_id="mode_a_co",
        admin_user_id=900,
        target_user_id=11,
        backup_assignee_email="deputy@modea.in",
        reason_code="EMERGENCY_CONTINUITY",
        ticket_reference="INC-202",
    )
    with pytest.raises(PrivacyScopeSealedError) as exc_mode_a:
        await tenant_svc.open_mode_b_handover_lease(mode_a_req, clock.now_utc())
    assert exc_mode_a.value.http_status == 403

    # --- Case 3: Unauthorized Admin on Mode B -> HTTP 403 (`PrivacyScopeSealedError`) ---
    unauth_req = ContinuityHandoverRequest(
        tenant_id="mode_b_co",
        admin_user_id=404,
        target_user_id=22,
        backup_assignee_email="deputy@modeb.in",
        reason_code="EMERGENCY_CONTINUITY",
        ticket_reference="INC-303",
    )
    with pytest.raises(PrivacyScopeSealedError) as exc_unauth:
        await tenant_svc.open_mode_b_handover_lease(unauth_req, clock.now_utc())
    assert exc_unauth.value.http_status == 403

    # --- Case 4: Valid Dual-Control Mode B Unwrap -> AuditEngine + WORK-Only Access ---
    valid_req = ContinuityHandoverRequest(
        tenant_id="mode_b_co",
        admin_user_id=900,
        target_user_id=22,
        backup_assignee_email="deputy@modeb.in",
        reason_code="MEDICAL_LEAVE_HANDOVER",
        ticket_reference="INC-2026-9901",
    )
    bg_keys = await tenant_svc.open_mode_b_handover_lease(valid_req, clock.now_utc())
    assert bg_keys.is_break_glass_handover is True
    assert bg_keys.dek_personal is None
    assert bg_keys.lease_expires_utc == clock.now_utc() + timedelta(hours=24)

    # Verify AuditEngine SHA-256 chain & `BREAK_GLASS_CONTINUITY_UNWRAP` event
    is_chain_valid, bad_seq = AuditEngine.verify_chain_integrity(
        audit_engine._active_records
    )
    assert is_chain_valid is True and bad_seq is None
    bg_audit_events = [
        r
        for r in audit_engine._active_records
        if r.action_type == BreakGlassAuditEventType
    ]
    assert len(bg_audit_events) == 1
    assert bg_audit_events[0].operator_id == "900"

    escrow_rows = await tenant_svc.list_escrow_audit_records(
        "mode_b_co", target_user_id=22
    )
    assert len(escrow_rows) == 1
    assert escrow_rows[0]["audit_chain_sha256"] == bg_audit_events[0].record_hash

    # Verify Mode B session reads WORK items & hard-blocks PERSONAL items
    async with pool.acquire_user_session("mode_b_co", 22, write=True) as bg_handle:
        s_bg = bg_handle.session
        cmt_repo_bg = CommitmentAndOccasionRepo(s_bg, pool, bg_keys, clock=clock)

        visible_cmts = cmt_repo_bg.list_commitments_by_filter()
        assert [c.commitment_id for c in visible_cmts] == ["cmt-work"]

        with pytest.raises(PrivacyScopeSealedError) as seal_err:
            cmt_repo_bg.list_commitments_by_filter(dek_scope=DekScope.PERSONAL)
        assert seal_err.value.http_status == 403

        reassigned = cmt_repo_bg.reassign_work_commitments(new_sponsor_user_id=55)
        assert reassigned == 1

        # Direct access to PERSONAL thread fails with PrivacyScopeSealedError (403)
        with pytest.raises(PrivacyScopeSealedError):
            ThreadAndEventRepo(s_bg, pool, bg_keys, clock=clock).get_thread_by_id(
                "thr-p"
            )

        # RAM RRF rebuild under break-glass loads ONLY WORK items (`at-w`, `ev-w`)
        ram_idx = RamHybridSearchIndex(clock=clock)
        loaded_n = ram_idx.rebuild_from_vault(s_bg, pool, bg_keys, now_utc=clock.now_utc())
        assert loaded_n == 2
        assert ram_idx.search("Personal tax bank", keys=bg_keys, now_utc=clock.now_utc()) == []
        work_hits = ram_idx.search("enterprise MSA", keys=bg_keys, now_utc=clock.now_utc())
        assert len(work_hits) >= 1
        ram_idx.zero_and_close()

    # Advance past 24h lease -> lease expires & blocks session acquisition with 403
    clock.advance(24 * 3600 + 1)
    with pytest.raises(PrivacyScopeSealedError):
        async with pool.acquire_user_session("mode_b_co", 22, write=False):
            pass

    await pool.close_all_and_zero_ram()
    tenant_engine.dispose()


# ============================================================================
# 4. 4-Way RRF Hybrid Search Accuracy, Staleness Flags & `< 5ms` Benchmark
# ============================================================================


def test_ram_4way_rrf_accuracy_staleness_compartment_filter_and_sub_5ms_latency() -> None:
    clock = ManualSteppingClock(datetime(2026, 10, 15, 12, 0, 0, tzinfo=timezone.utc))
    rng = np.random.default_rng(42)
    dim = 64

    idx = RamHybridSearchIndex(clock=clock)

    target_vec = np.zeros(dim, dtype=np.float32)
    target_vec[0] = 1.0

    # Populate 800 background items + targeted 4-way RRF test items
    batch: list[RamIndexDocument] = []
    for i in range(800):
        vec = rng.normal(0.0, 1.0, size=dim).astype(np.float32)
        vec[0] = -0.2  # orthogonal/away from target_vec[0]
        batch.append(
            RamIndexDocument(
                item_id=f"bg-{i}",
                item_kind="EVENT",
                dek_scope=DekScope.WORK,
                evidence_tier=EvidenceTier.G1_WRITTEN_THREAD,
                title_text=f"Routine logistics update {i}",
                body_text=f"Shipment container batch {i} cleared port warehouse.",
                valid_from_utc=clock.now_utc() - timedelta(days=(i % 40) + 2),
                situation_id=f"sit-bg-{i % 25}",
                project_id=f"proj-bg-{i % 10}",
                contact_ids=(f"cnt-{i % 30}",),
                sparse_terms=(f"container-{i}",),
                embedding=vec,
            )
        )

    # Doc A: Hits ALL 4 modalities (BM25 + exact sparse invoice ID + cosine + anchor situation/contact)
    batch.append(
        RamIndexDocument(
            item_id="hit-all-4",
            item_kind="ATOM",
            dek_scope=DekScope.WORK,
            evidence_tier=EvidenceTier.G1_WRITTEN_THREAD,
            title_text="Revised customs duty indemnity cap INV-2026-7788",
            body_text="Counterparty agreed to customs duty indemnity cap for INV-2026-7788.",
            valid_from_utc=clock.now_utc() - timedelta(hours=1),
            situation_id="sit-customs-1",
            project_id="proj-import-1",
            contact_ids=("cnt-customs-broker",),
            sparse_terms=("inv-2026-7788", "broker@customs.in"),
            embedding=target_vec.copy(),
            volatility_class=FactVolatility.VOLATILE_LIVE_STATE,
            freshness_ttl_hours=8,
        )
    )

    # Doc B: Stale volatile live state (> 8h old) in same situation (tests 1-hop graph + is_stale_volatile)
    stale_vec = target_vec.copy()
    stale_vec[1] = 0.5
    batch.append(
        RamIndexDocument(
            item_id="hit-stale-volatile",
            item_kind="ATOM",
            dek_scope=DekScope.WORK,
            evidence_tier=EvidenceTier.G3_WHATSAPP_OR_ZIP,
            title_text="Live truck GPS gate queue status",
            body_text="Customs gate queue waiting time is 45 minutes.",
            valid_from_utc=clock.now_utc() - timedelta(hours=12),
            situation_id="sit-customs-1",
            project_id="proj-import-1",
            contact_ids=("cnt-customs-broker",),
            volatility_class=FactVolatility.VOLATILE_LIVE_STATE,
            freshness_ttl_hours=8,
            embedding=stale_vec,
        )
    )

    # Doc C: Stale K1 wiki SOP (> 365 days old -> is_stale_wiki=True)
    wiki_vec = target_vec.copy()
    wiki_vec[2] = 0.3
    batch.append(
        RamIndexDocument(
            item_id="hit-stale-wiki",
            item_kind="SHARED_K1",
            dek_scope=DekScope.WORK,
            evidence_tier=EvidenceTier.K1_APPROVED_WIKI_SOP,
            title_text="Customs duty indemnity SOP policy",
            body_text="Legacy customs duty indemnity approval matrix.",
            valid_from_utc=clock.now_utc() - timedelta(days=400),
            embedding=wiki_vec,
        )
    )

    # Doc D: PERSONAL item with exact lexical/vector match (MUST be excluded in WORK-only scope!)
    batch.append(
        RamIndexDocument(
            item_id="hit-personal-secret",
            item_kind="EVENT",
            dek_scope=DekScope.PERSONAL,
            evidence_tier=EvidenceTier.G1_WRITTEN_THREAD,
            title_text="Personal customs duty souvenir receipt INV-2026-7788",
            body_text="Personal customs duty souvenir receipt INV-2026-7788.",
            valid_from_utc=clock.now_utc(),
            sparse_terms=("inv-2026-7788",),
            embedding=target_vec.copy(),
        )
    )

    # Doc E: CONDENSED_ARCHIVE item (MUST never enter RAM index!)
    batch.append(
        RamIndexDocument(
            item_id="archived-never-indexed",
            item_kind="ATOM",
            dek_scope=DekScope.WORK,
            evidence_tier=EvidenceTier.G1_WRITTEN_THREAD,
            title_text="Customs duty indemnity archived",
            body_text="INV-2026-7788 archived.",
            valid_from_utc=clock.now_utc(),
            memory_tier=MemoryTier.CONDENSED_ARCHIVE,
        )
    )

    inserted = idx.upsert_batch(batch)
    assert inserted == 804
    assert idx.document_count == 804

    # 1. WORK-only search excludes PERSONAL item and ranks `hit-all-4` #1
    hits_work = idx.search(
        "customs duty indemnity INV-2026-7788",
        query_embedding=target_vec,
        query_sparse_terms=("inv-2026-7788", "broker@customs.in"),
        anchor_situation_id="sit-customs-1",
        anchor_contact_ids=("cnt-customs-broker",),
        allowed_scopes=frozenset({DekScope.WORK}),
        top_k=10,
        now_utc=clock.now_utc(),
    )
    hit_ids = [h.item_id for h in hits_work]
    assert "hit-personal-secret" not in hit_ids
    assert "archived-never-indexed" not in hit_ids
    assert hits_work[0].item_id == "hit-all-4"
    # Theoretical max 4-way RRF when ranked #1 in all 4 modalities = 4 / (60 + 1)
    assert hits_work[0].rrf_score == pytest.approx(4.0 / 61.0, rel=1e-4)
    assert hits_work[0].is_stale_volatile is False
    assert hits_work[0].is_stale_wiki is False

    by_id = {h.item_id: h for h in hits_work}
    assert by_id["hit-stale-volatile"].is_stale_volatile is True
    assert by_id["hit-stale-wiki"].is_stale_wiki is True

    # 2. Latency benchmark: 25 full 4-way RRF queries over 804 docs MUST average < 5ms
    timings_ms: list[float] = []
    for _ in range(25):
        t0 = time.perf_counter()
        res = idx.search(
            "customs duty indemnity INV-2026-7788",
            query_embedding=target_vec,
            query_sparse_terms=("inv-2026-7788",),
            anchor_situation_id="sit-customs-1",
            allowed_scopes=frozenset({DekScope.WORK}),
            top_k=10,
            now_utc=clock.now_utc(),
        )
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        assert res[0].item_id == "hit-all-4"
        timings_ms.append(elapsed_ms)

    median_ms = statistics.median(timings_ms)
    assert median_ms < 5.0, f"Expected < 5ms RRF latency, got median {median_ms:.3f}ms"

    # 3. Zeroing & close wipes RAM buffers completely
    mat_ref = idx._unit_matrix
    idx.zero_and_close()
    assert idx.is_closed is True
    assert idx.document_count == 0
    assert float(np.sum(np.abs(mat_ref))) == 0.0


# ============================================================================
# 5. Atomic ETag Optimistic Concurrency (`409`), Staff Barrier & Atom Supersede
# ============================================================================


@pytest.mark.asyncio
async def test_atomic_etag_409_conflict_staff_barrier_and_bitemporal_supersede(
    tmp_path: Path,
) -> None:
    master_key = os.urandom(32)
    user_salt = os.urandom(32)
    clock = ManualSteppingClock(datetime(2026, 8, 20, 14, 0, tzinfo=timezone.utc))

    pool = SovereignVaultPool(
        tmp_path / "vaults",
        master_key,
        clock=clock,
        schema_initializer=ensure_vault_schema,
    )
    keys = pool.provision_user_vault(
        tenant_id="acme_in",
        user_id=50,
        privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
        user_secret_salt_bytes=user_salt,
    )

    async with pool.acquire_user_session("acme_in", 50, write=True) as handle:
        s = handle.session
        thr_repo = ThreadAndEventRepo(s, pool, keys, clock=clock)
        thr = thr_repo.upsert_thread(
            thread_id="thr-cas",
            external_thread_id="ext-cas-1",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.READY_TO_SEND,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Contract Approval",
        )
        evt = thr_repo.append_event(
            event_id="evt-cas-1",
            thread_id=thr.thread_id,
            external_msg_id="msg-cas-1",
            root_claim_hash="c" * 64,
            direction=EventDirection.INBOUND,
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            occurred_at_utc=clock.now_utc(),
            raw_body="Initial quote 10L",
            normalized_text="Initial quote 10L",
        )

        # 1. Draft staging, version bump & atomic ETag CAS -> HTTP 409 on stale ETag
        draft_repo = DraftAndChaseRepo(s, pool, keys, clock=clock)
        d_v1 = draft_repo.stage_or_bump_draft(
            StagedDraftDto(
                draft_id="drf-cas",
                thread_id=thr.thread_id,
                draft_version=1,
                status=DraftStatus.STAGED,
                draft_mode=DraftMode.FULL_PROSE_DRAFT,
                dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
                to_handles=("vendor@partner.in",),
                cc_handles=(),
                subject="Re: Contract Approval",
                body_text="Version 1 draft",
                voice_gist_pills=(),
                track_changes_html_tokens=(),
                readback_chips=(),
                attached_vault_ids=(),
                mixed_domain_warning=False,
                unshared_cloud_link_warning=False,
                unshared_drive_urls=(),
            )
        )
        assert d_v1.draft_version == 1

        d_v2 = draft_repo.stage_or_bump_draft(
            d_v1.model_copy(update={"body_text": "Version 2 updated prose"})
        )
        assert d_v2.draft_version == 2
        assert d_v2.body_text == "Version 2 updated prose"

        # Valid CAS from v2 -> v3 (`UNDO_HOLD`)
        d_v3 = draft_repo.compare_and_swap_draft_status(
            "drf-cas",
            expected_version=2,
            new_status=DraftStatus.UNDO_HOLD,
            send_after_utc=clock.now_utc() + timedelta(seconds=30),
        )
        assert d_v3.draft_version == 3
        assert d_v3.status == DraftStatus.UNDO_HOLD

        # Stale CAS using superseded version 2 MUST raise 409 StaleDraftVersionConflictError
        with pytest.raises(StaleDraftVersionConflictError) as conflict_exc:
            draft_repo.compare_and_swap_draft_status(
                "drf-cas",
                expected_version=2,
                new_status=DraftStatus.QUEUED_OUTBOX,
            )
        assert isinstance(conflict_exc.value, StaleCardVersionError)
        assert conflict_exc.value.http_status == 409
        assert conflict_exc.value.details["actual_version"] == 3

        # External send invalidation transitions active draft to SUPERSEDED_BY_EXTERNAL_SEND
        invalidated_n = draft_repo.invalidate_if_external_sent(thr.thread_id)
        assert invalidated_n == 1
        d_inv = draft_repo.get_draft("drf-cas")
        assert d_inv is not None
        assert d_inv.status == DraftStatus.SUPERSEDED_BY_EXTERNAL_SEND
        assert d_inv.draft_version == 4

        # 2. Multi-delegate barrier group chase completion
        contact_repo = ContactAndIdentityRepo(s, pool, keys, clock=clock)
        s1 = contact_repo.upsert_contact(
            handle="warehouse@acme.in",
            display_name="Warehouse Lead",
            relationship_tier=RelationshipTier.STAFF,
        )
        s2 = contact_repo.upsert_contact(
            handle="+919833445566",
            display_name="Finance Lead",
            relationship_tier=RelationshipTier.STAFF,
        )
        assert s1 is not None and s2 is not None

        draft_repo.create_staff_chases(
            thr.thread_id,
            [
                RedactedStaffAskSpec(
                    chase_id="ch-a",
                    barrier_group_id="bg-dual",
                    delegate_contact_id=s1.contact_id,
                    delivery_channel=StaffChaseChannel.INTERNAL_EMAIL,
                    redacted_question_1line="Confirm stock availability",
                    forbidden_terms_stripped=(),
                    sla_cutoff_utc=clock.now_utc() + timedelta(hours=1),
                ),
                RedactedStaffAskSpec(
                    chase_id="ch-b",
                    barrier_group_id="bg-dual",
                    delegate_contact_id=s2.contact_id,
                    delivery_channel=StaffChaseChannel.WHATSAPP,
                    redacted_question_1line="Confirm credit clearance",
                    forbidden_terms_stripped=(),
                    sla_cutoff_utc=clock.now_utc() + timedelta(hours=1),
                ),
            ],
            status=StaffChaseStatus.PENDING_REPLY,
        )
        open_by_phone = draft_repo.find_open_chase_by_thread_or_handle(
            staff_handle="9833445566"
        )
        assert [c.chase_id for c in open_by_phone] == ["ch-b"]

        _, done_1 = draft_repo.record_chase_reply_and_check_barrier("ch-a", "In stock")
        assert done_1 is False
        _, done_2 = draft_repo.record_chase_reply_and_check_barrier("ch-b", "Cleared")
        assert done_2 is True

        # 3. SemanticAtom SUPERSEDES closes prior `valid_until_utc` + decay batch
        atom_repo = SemanticAtomAndFactRepo(s, pool, keys, clock=clock)
        a_old = atom_repo.insert_atom(
            SemanticAtomDto(
                atom_id="atom-old",
                source_event_id=evt.event_id,
                dek_scope=DekScope.WORK,
                atom_kind=AtomKind.FACT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=0.20,
                entity_slot_key="unit_rate",
                rev_current_value="10L",
                citation_prose_atom="Rate is 10L",
                evidence_quote_span="Initial quote 10L",
                valid_from_utc=clock.now_utc(),
            )
        )
        t_next = clock.advance(3600)
        a_new = atom_repo.insert_atom(
            SemanticAtomDto(
                atom_id="atom-new",
                source_event_id=evt.event_id,
                dek_scope=DekScope.WORK,
                atom_kind=AtomKind.FACT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key="unit_rate",
                cnt_baseline_value="10L",
                rev_current_value="9.5L",
                citation_prose_atom="Rate revised to 9.5L",
                evidence_quote_span="Revised quote 9.5L",
                valid_from_utc=t_next,
            )
        )
        atom_repo.link_atom_relation(
            a_new.atom_id, a_old.atom_id, AtomRelationKind.SUPERSEDES
        )
        active_slot_atoms = atom_repo.get_active_atoms_for_slot("unit_rate")
        assert [a.atom_id for a in active_slot_atoms] == ["atom-new"]

        # Crisis suppression check (`CrisisSuppressionDays = 30`)
        cmt_repo = CommitmentAndOccasionRepo(s, pool, keys, clock=clock)
        cmt_repo.upsert_occasion_event(
            contact_id=s1.contact_id,
            occasion_kind=OccasionKind.CRITICAL_HEALTH,
            occurred_at_utc=clock.now_utc() - timedelta(days=10),
            context_note="Hospitalized",
        )
        assert cmt_repo.has_recent_crisis_event(s1.contact_id, clock.now_utc()) is True
        assert (
            cmt_repo.has_recent_crisis_event(
                s1.contact_id, clock.now_utc() + timedelta(days=25)
            )
            is False
        )

        # Decay batch archives unreferenced low-score atom after 30 days
        future_30d = clock.advance(30 * 86_400)
        decayed_count = atom_repo.apply_decay_batch(
            future_30d, referenced_atom_ids=(a_new.atom_id,)
        )
        assert decayed_count == 2

    await pool.close_all_and_zero_ram()


# ============================================================================
# 6. Pool LRU Eviction, Zeroing, Crypto-Shred, Inbound Queue & Plane B1 Service
# ============================================================================


@pytest.mark.asyncio
async def test_pool_lru_zeroing_inbound_queue_lifecycle_and_plane_b1_service(
    tmp_path: Path,
) -> None:
    master_key = os.urandom(32)
    clock = ManualSteppingClock(datetime(2026, 11, 2, 9, 0, tzinfo=timezone.utc))

    # 1. LRU pool cap (3 handles), idle eviction & RAM zeroing
    pool = SovereignVaultPool(
        tmp_path / "vaults",
        master_key,
        clock=clock,
        max_active_handles=3,
        schema_initializer=ensure_vault_schema,
    )
    salts = {uid: os.urandom(32) for uid in (1, 2, 3, 4)}
    for uid, salt in salts.items():
        pool.provision_user_vault(
            tenant_id="t1",
            user_id=uid,
            privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
            user_secret_salt_bytes=salt,
        )

    for uid in (1, 2, 3):
        async with pool.acquire_user_session("t1", uid, write=False):
            pass
    assert pool.active_handle_keys == (("t1", 1), ("t1", 2), ("t1", 3))
    entry_u1 = pool.get_active_entry("t1", 1)
    assert entry_u1 is not None

    # Acquiring user 4 evicts LRU user 1 and zeroes user 1's active entry key buffers
    async with pool.acquire_user_session("t1", 4, write=False):
        pass
    assert pool.active_handle_keys == (("t1", 2), ("t1", 3), ("t1", 4))
    assert entry_u1.is_closed is True
    assert all(b == 0 for b in entry_u1.dek_work_buf)
    assert entry_u1.dek_personal_buf is not None and all(
        b == 0 for b in entry_u1.dek_personal_buf
    )

    # Concurrent readers + serialized writers on user 2
    async def _writer_task(idx_num: int) -> None:
        async with pool.acquire_user_session("t1", 2, write=True) as h:
            h.stage_ram_mutation(
                lambda: h.ram_fts_conn.execute(
                    "INSERT INTO ram_fts_index "
                    "(item_id, item_kind, evidence_tier, situation_id, project_id, title_text, body_text, sparse_terms) "
                    "VALUES (?, 'EVENT', 'G1_WRITTEN_THREAD', '', '', ?, ?, '')",
                    (f"w-{idx_num}", f"Title {idx_num}", f"Body {idx_num}"),
                )
            )

    await asyncio.gather(_writer_task(1), _writer_task(2), _writer_task(3))
    async with pool.acquire_user_session("t1", 2, write=False) as rh:
        fts_cnt = rh.ram_fts_conn.execute(
            "SELECT COUNT(*) FROM ram_fts_index"
        ).fetchone()
        assert fts_cnt is not None and int(fts_cnt[0]) == 3

    # Idle eviction after >= 1800s (`VaultIdleEvictSeconds`)
    clock.advance(VaultIdleEvictSeconds + 5)
    evicted_n = await pool.evict_idle_handles(clock.now_utc())
    assert evicted_n == 3
    assert pool.active_handle_count == 0

    # Crypto-shred user 4 removes vault.db completely
    u4_path = pool.resolve_vault_path("t1", 4)
    assert u4_path.is_file()
    assert await pool.crypto_shred_user_vault("t1", 4) is True
    assert not u4_path.exists()

    # 2. DurableInboundQueue watermark gate, dedup, lease reaper, backoff & DLQ
    queue = DurableInboundQueue(pool, clock=clock)
    assert isinstance(queue, DurableInboundQueuePort)

    await queue.set_bootstrap_watermark(
        "t1", 1, initial_history_id="5000", bootstrap_completed_utc=None
    )

    t0_enq = time.perf_counter()
    delta_job_1 = await queue.enqueue_idempotent(
        "t1", 1, QueueJobKind.GMAIL_DELTA, "msg-delta-1", '{"msg":"live1"}', priority=3
    )
    enq_ms = (time.perf_counter() - t0_enq) * 1000.0
    assert enq_ms < 100.0
    # Duplicate idempotency key returns identical job_id
    delta_job_dup = await queue.enqueue_idempotent(
        "t1", 1, QueueJobKind.GMAIL_DELTA, "msg-delta-1", '{"msg":"live1"}', priority=3
    )
    assert delta_job_dup == delta_job_1

    # While bootstrap_completed_utc IS NULL, GMAIL_DELTA is held behind watermark
    assert await queue.claim_next_batch("t1", 1, 10, clock.now_utc()) == []

    boot_job_id = await queue.enqueue_idempotent(
        "t1", 1, QueueJobKind.BOOTSTRAP, "day0-boot", '{"window":"90d"}', priority=1
    )
    boot_claimed = await queue.claim_next_batch("t1", 1, 10, clock.now_utc())
    assert [j.job_id for j in boot_claimed] == [boot_job_id]
    assert boot_claimed[0].lease_expires_utc == clock.now_utc() + timedelta(seconds=90)
    await queue.mark_done(boot_job_id)

    # Complete bootstrap -> GMAIL_DELTA immediately unblocked!
    await queue.set_bootstrap_watermark(
        "t1", 1, bootstrap_completed_utc=clock.now_utc(), last_history_id="5010"
    )
    claimed_d1 = await queue.claim_next_batch("t1", 1, 10, clock.now_utc())
    assert [j.job_id for j in claimed_d1] == [delta_job_1]
    assert claimed_d1[0].attempt_count == 1
    assert claimed_d1[0].payload_json == '{"msg":"live1"}'

    # Let attempt 1 lease expire (> 90s) and reap via reap_expired_leases
    clock.advance(95)
    reaped = await queue.reap_expired_leases(clock.now_utc())
    assert reaped == 1
    st_after_reap = await queue.get_job_status("t1", 1, delta_job_1)
    assert st_after_reap is not None and st_after_reap[0] == QueueJobStatus.RETRY_BACKOFF

    # Exhaust remaining attempts 2, 3, 4 (`RETRY_BACKOFF`) -> attempt 5 transitions to `DEAD_LETTER`
    for expected_attempt in (2, 3, 4):
        clock.advance(400)
        batch_retry = await queue.claim_next_batch("t1", 1, 5, clock.now_utc())
        assert len(batch_retry) == 1 and batch_retry[0].attempt_count == expected_attempt
        new_st = await queue.mark_failed_or_retry(
            delta_job_1, "UPSTREAM_503", clock.now_utc()
        )
        assert new_st == QueueJobStatus.RETRY_BACKOFF

    clock.advance(400)
    batch_fifth = await queue.claim_next_batch("t1", 1, 5, clock.now_utc())
    assert len(batch_fifth) == 1 and batch_fifth[0].attempt_count == 5
    final_st = await queue.mark_failed_or_retry(
        delta_job_1, "PERMANENT_PARSE_ERR", clock.now_utc()
    )
    assert final_st == QueueJobStatus.DEAD_LETTER

    # 3. TenantOrgAndKnowledgeService Plane B1 operations & strict pre-ranking ACL
    b1_engine = create_engine(
        f"sqlite:///{(tmp_path / 'tenant_shared.db').as_posix()}", future=True
    )
    ensure_tenant_shared_schema(b1_engine)
    b1_sm = sessionmaker(bind=b1_engine, expire_on_commit=False)

    @contextmanager
    def _b1_session(_tid: str) -> Generator[Session, None, None]:
        s = b1_sm()
        try:
            yield s
            s.commit()
        except BaseException:
            s.rollback()
            raise
        finally:
            s.close()

    cipher = VaultCipher(master_key)
    ref_svc = TenantOrgAndKnowledgeService(
        cipher=cipher, clock=clock, session_factory=_b1_session
    )

    await ref_svc.upsert_org_member(
        "acme_in",
        OrgMemberRecord(
            entry_id="emp-1",
            tenant_id="acme_in",
            email_norm="priya@acme.in",
            phone_e164="9820112233",
            full_name="Priya Nair",
            role_title="Finance Controller",
            department="Finance",
            authority_cap_inr=1_000_000,
            can_sign_external=True,
            leave_windows_json='[{"start": "2026-11-04", "end": "2026-11-06"}]',
        ),
    )
    found_by_phone = await ref_svc.lookup_org_member("acme_in", "09820112233")
    assert found_by_phone is not None and found_by_phone.email_norm == "priya@acme.in"
    assert found_by_phone.phone_e164 == "+919820112233"

    await ref_svc.upsert_calendar_entry(
        "acme_in",
        FestivalRecord(
            cal_id="cal-diwali",
            tenant_id="acme_in",
            cal_date=date(2026, 11, 9),
            region_code="MH",
            occasion_name="Diwali Laxmi Pujan",
            is_company_holiday=True,
            enable_festival_wish=True,
        ),
    )
    # Monday working date vs holiday vs weekend vs member leave window
    assert await ref_svc.is_non_working_date("acme_in", date(2026, 11, 2), "MH") is False
    assert await ref_svc.is_non_working_date("acme_in", date(2026, 11, 7), "MH") is True
    assert await ref_svc.is_non_working_date("acme_in", date(2026, 11, 9), "MH") is True
    assert await ref_svc.is_non_working_date("acme_in", date(2026, 11, 9), "KA") is False
    assert (
        await ref_svc.is_non_working_date(
            "acme_in",
            date(2026, 11, 5),
            "MH",
            member_email_or_phone="priya@acme.in",
        )
        is True
    )
    fests = await ref_svc.list_active_festivals("acme_in", date(2026, 11, 9), "MH")
    assert len(fests) == 1 and fests[0].occasion_name == "Diwali Laxmi Pujan"

    # Connector config encryption under TenantVault (`MO2T:v1:S:`)
    await ref_svc.upsert_connector_config(
        "acme_in",
        TenantConnectorConfigDto(
            config_id="cfg-sf",
            tenant_id="acme_in",
            provider_key=ExternalProviderKey.SALESFORCE,
            category=ExternalCategory.CRM_SYSTEM,
            base_url="https://acme.my.salesforce.com",
            auth_mode=ConnectorAuthMode.USER_OAUTH,
            client_id="sf-client-id-123",
            client_secret="sf-top-secret-key-999",
            webhook_secret="sf-wh-hmac-secret-888",
        ),
    )
    with _b1_session("acme_in") as raw_s:
        raw_ct = raw_s.execute(
            text(
                "SELECT client_secret_enc FROM mo2_tenant_connector_configs "
                "WHERE tenant_id='acme_in'"
            )
        ).scalar_one()
        assert str(raw_ct).startswith("MO2T:v1:S:")
        assert "sf-top-secret-key-999" not in str(raw_ct)

    loaded_cfg = await ref_svc.get_connector_config(
        "acme_in", ExternalProviderKey.SALESFORCE
    )
    assert loaded_cfg is not None
    assert loaded_cfg.client_secret == "sf-top-secret-key-999"
    assert loaded_cfg.webhook_secret == "sf-wh-hmac-secret-888"

    # Shared K1 wiki chunks pre-ranking ACL isolation (`0` cross-dept leakage)
    vec_fin = np.asarray([1.0, 0.0, 0.0, 0.0], dtype=np.float32).tobytes()
    vec_eng = np.asarray([0.8, 0.6, 0.0, 0.0], dtype=np.float32).tobytes()
    await ref_svc.upsert_shared_k1_chunks(
        "acme_in",
        [
            KnowledgeChunkDto(
                chunk_id="k1-fin-only",
                tenant_id="acme_in",
                provider_key=ExternalProviderKey.CONFLUENCE,
                external_doc_id="SOP-FIN-01",
                allowed_depts=("Finance",),
                allowed_roles=("Finance Controller", "CFO"),
                doc_title="Executive Payroll Margin Policy",
                doc_url="https://wiki.acme.in/fin-01",
                chunk_text="Confidential CFO margin approval threshold.",
                embedding_bytes=vec_fin,
                doc_updated_at_utc=clock.now_utc(),
                synced_at_utc=clock.now_utc(),
            ),
            KnowledgeChunkDto(
                chunk_id="k1-all-staff",
                tenant_id="acme_in",
                provider_key=ExternalProviderKey.CONFLUENCE,
                external_doc_id="SOP-GEN-01",
                allowed_depts=("*",),
                allowed_roles=("*",),
                doc_title="Standard Travel Policy",
                doc_url="https://wiki.acme.in/gen-01",
                chunk_text="Hotel cap is INR 6,000 per night.",
                embedding_bytes=vec_eng,
                doc_updated_at_utc=clock.now_utc(),
                synced_at_utc=clock.now_utc(),
            ),
        ],
    )
    eng_chunks = await ref_svc.query_permitted_k1_chunks(
        "acme_in", "Engineering", "SDE", vec_fin, top_k=5
    )
    assert [c.chunk_id for c in eng_chunks] == ["k1-all-staff"]

    fin_chunks = await ref_svc.query_permitted_k1_chunks(
        "acme_in", "Finance", "Finance Controller", vec_fin, top_k=5
    )
    assert [c.chunk_id for c in fin_chunks] == ["k1-fin-only", "k1-all-staff"]

    # Zero-plaintext telemetry counters
    await ref_svc.record_zero_plaintext_telemetry(
        "acme_in",
        1,
        TelemetryCountersDto(
            oauth_status=OAuthHealthStatus.LINKED,
            bootstrap_state="COMPLETED",
            triaged_7d_count=142,
            action_queue_count=6,
            llm_cost_7d_usd=0.48,
        ),
    )
    telem = await ref_svc.get_user_telemetry("acme_in", 1)
    assert telem is not None and telem.triaged_7d_count == 142

    await pool.close_all_and_zero_ram()
    b1_engine.dispose()


# ============================================================================
# 7. AST Boundary Check: `platform_ext` Has ZERO `storage` Imports & Clock Law
# ============================================================================


def test_pass2_ast_platform_ext_zero_storage_imports_and_zero_datetime_now() -> None:
    clock_file = (PACKAGE_ROOT / "contracts" / "clock.py").resolve()
    platform_ext_files = sorted((PACKAGE_ROOT / "platform_ext").rglob("*.py"))
    storage_files = sorted((PACKAGE_ROOT / "storage").rglob("*.py"))

    assert len(platform_ext_files) >= 5
    assert len(storage_files) >= 6

    for py_file in platform_ext_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            mods: list[str] = []
            if isinstance(node, ast.Import):
                mods.extend(a.name for a in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                mods.append(node.module)
            for mod in mods:
                assert not mod.startswith("mail_organizer_v1.storage"), (
                    f"Level-1 platform_ext file {py_file} illegally imports storage module '{mod}'"
                )

    for py_file in sorted(PACKAGE_ROOT.rglob("*.py")):
        resolved = py_file.resolve()
        tree = ast.parse(resolved.read_text(encoding="utf-8"), filename=str(resolved))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                if node.func.attr in {"now", "utcnow"} and resolved != clock_file:
                    raise AssertionError(
                        f"Forbidden .{node.func.attr}() call in {resolved}:{node.lineno}"
                    )
