# Step 01 Developer Spec — Unified Database DDL, `AAD` Envelope Crypto & `:memory:` Search Schema (`v1.2`)

```text
Document ID : DEV-STEP-01-DB-DDL-AND-CRYPTO-V1
Version     : 1.2.0 (Unified DDL & crypto spec; syncs header references & OAuthHealthStatus telemetry enum)
Coding Pass : Pass 1 (Load alongside active 00_shared/SHARED_01, SHARED_02, SHARED_03 per Manifest)
Target Code : mail_organizer_v1/platform_ext/vault_cipher.py
              mail_organizer_v1/storage/{tenant_models.py, vault_models.py, migrations.py}
Scope Note  : Unifies SPEC_01 + SPEC_05 + v2.0.5 schema deltas inline so all 6 Shared Tables + 27 Per-User Vault
              SQLite Tables are created cleanly with additive idempotent provisioning (`mo2_owner_action_events`).
```

---

## 1. Dual `DeclarativeBase` Architecture & SQLite Connection Pragmas

1. **`TenantSharedBase` (`storage/tenant_models.py`):**
   - Separate SQLAlchemy 2.0 `DeclarativeBase` returned by `MailOrganizerApplication.get_metadata()`.
   - Every table includes `tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)`.
2. **`UserVaultBase` (`storage/vault_models.py`):**
   - Separate `DeclarativeBase` **never** registered on the shared platform engine; bound per user to `data/vaults/{tenant_id}/u_{user_id}/vault.db`.
   - Every connection executes on open:
     ```sql
     PRAGMA journal_mode = WAL;
     PRAGMA synchronous = NORMAL;
     PRAGMA foreign_keys = ON;
     PRAGMA busy_timeout = 5000;
     PRAGMA temp_store = MEMORY;
     ```

---

## 2. `MO2:v1:` Per-User & `MO2T:v1:` Shared-Tenant `AAD` `AES-256-GCM` (`platform_ext/vault_cipher.py`)

### 2.1 Per-User Key Derivation & Dual-Mode Wrapping (`Mode A` vs. `Mode B`)
1. **Master User KEK (`HKDF-SHA256`):**
   - `kek_user = HKDF(algorithm=SHA256(), length=32, salt=user_secret_salt_bytes, info=b"mo2-kek-v1").derive(platform_master_key_bytes)`
2. **Vault Creation (`initialize_vault_keys`):**
   - Generate `dek_work = os.urandom(32)`, `dek_personal = os.urandom(32)`, `hmac_salt = os.urandom(32)`.
   - `wrapped_dek_work = nonce_w (12B) + AESGCM(kek_user).encrypt(nonce_w, dek_work, b"mo2-wrap-work|" + uid_bytes)`
   - `wrapped_dek_personal = nonce_p (12B) + AESGCM(kek_user).encrypt(nonce_p, dek_personal, b"mo2-wrap-personal|" + uid_bytes)`
   - `MODE_A_STRICT_ZERO_KNOWLEDGE`: `wrapped_dek_work_escrow = None`.
   - `MODE_B_AUDITED_CONTINUITY_ESCROW`: `wrapped_dek_work_escrow = escrow_rsa4096_pub.encrypt(dek_work, OAEP(mgf=MGF1(SHA256()), algorithm=SHA256(), label=b"mo2-escrow-work-v1"))` (**never** wrap `dek_personal`!).
   - `k_hmac = HKDF(algorithm=SHA256(), length=32, salt=hmac_salt, info=b"mo2-blind-index-v1").derive(dek_work)`

### 2.2 Per-User Cell `AAD` Encryption, Decryption & Blind-HMAC
- `aad_bytes = f"{aad.tenant_id}|{aad.user_id}|{aad.table_name}|{aad.row_pk}|{aad.column_name}|{aad.dek_scope.value}".encode("utf-8")`.
- If `aad.dek_scope == DekScope.PERSONAL` and `keys.dek_personal is None`: raise `PrivacyScopeSealedError`.
- `TEXT`: `"MO2:v1:" + ("W:" if scope=="WORK" else "P:") + urlsafe_b64encode(nonce_12B + AESGCM(key).encrypt(nonce_12B, plaintext_utf8, aad_bytes))` (`VaultIntegrityOrTamperError` on `InvalidTag` or prefix mismatch).
- `BLOB`: `b"MO2B\x01" + (b"W" if scope=="WORK" else b"P") + nonce_12B + AESGCM(key).encrypt(nonce_12B, raw, aad_bytes)`.
- `blind_hmac(val, k_hmac)`: `hmac.new(k_hmac, val.strip().lower().encode("utf-8"), hashlib.sha256).hexdigest()` (`64`-char hex).

### 2.3 Shared `Plane B1` `TenantVault` & `TenantKnowledgeDEK` Encryption (`SPEC_01 §3.2`)
1. **`TenantVault` (`TenantKeyScope.TENANT_SECRET`):** `dek_tenant_secret = HKDF(SHA256(), 32, salt=tenant_id.encode("utf-8"), info=b"mo2-tenant-secret-v1").derive(platform_master_key_bytes)` for `client_id_enc`, `client_secret_enc`, `webhook_secret_enc`.
2. **`TenantKnowledgeDEK` (`TenantKeyScope.TENANT_KNOWLEDGE`):** `dek_tenant_k1 = HKDF(SHA256(), 32, salt=tenant_id.encode("utf-8"), info=b"mo2-tenant-k1-v1").derive(platform_master_key_bytes)` and `k_tenant_hmac = HKDF(SHA256(), 32, salt=tenant_id.encode("utf-8"), info=b"mo2-tenant-hmac-v1").derive(dek_tenant_k1)` (`"MO2T:v1:"` / `b"MO2TB\x01"` with `TenantAadCoordinates`).

---

## 3. Plane B1 Unified DDL — `6` Shared Tenant Tables (`storage/tenant_models.py`)

| Table Name & Primary Key | Columns (`Name : Type & Constraints`) | Indexes & Uniqueness |
| :--- | :--- | :--- |
| **1. `mo2_tenant_org_directory`**<br>PK: `entry_id VARCHAR(36)` | `tenant_id VARCHAR(64) NOT NULL`, `email_norm VARCHAR(255) NOT NULL`, `phone_e164 VARCHAR(24) NULL`, `full_name VARCHAR(160) NOT NULL`, `role_title VARCHAR(120) NOT NULL`, `department VARCHAR(80) NOT NULL`, `reports_to_email VARCHAR(255) NULL`, `authority_cap_inr BIGINT NOT NULL DEFAULT 0`, `can_sign_external BOOLEAN NOT NULL DEFAULT 0`, `backup_email VARCHAR(255) NULL`, `default_tz VARCHAR(48) NOT NULL DEFAULT 'Asia/Kolkata'`, `leave_windows_json TEXT NOT NULL DEFAULT '[]'`, `source_system VARCHAR(32) NOT NULL DEFAULT 'CSV'`, `updated_at_utc TIMESTAMP NOT NULL` | `UQ(tenant_id, email_norm)`, `IDX(tenant_id, phone_e164)`, `IDX(tenant_id, department)`, `IDX(tenant_id, reports_to_email)` |
| **2. `mo2_tenant_calendars`**<br>PK: `cal_id VARCHAR(36)` | `tenant_id VARCHAR(64) NOT NULL`, `cal_date DATE NOT NULL`, `region_code VARCHAR(32) NOT NULL DEFAULT 'ALL'`, `occasion_name VARCHAR(120) NOT NULL`, `is_company_holiday BOOLEAN NOT NULL DEFAULT 1`, `enable_festival_wish BOOLEAN NOT NULL DEFAULT 0` | `UQ(tenant_id, cal_date, region_code)`, `IDX(tenant_id, cal_date)` |
| **3. `mo2_tenant_connector_configs`**<br>PK: `config_id VARCHAR(36)` | `tenant_id VARCHAR(64) NOT NULL`, `provider_key VARCHAR(32) NOT NULL`, `category VARCHAR(24) NOT NULL`, `base_url VARCHAR(512) NULL`, `auth_mode VARCHAR(24) NOT NULL` (`ConnectorAuthMode`), `client_id_enc TEXT NULL` (`TenantVault`), `client_secret_enc TEXT NULL` (`TenantVault`), `webhook_secret_enc TEXT NULL` (`TenantVault`), `allow_shared_system1 BOOLEAN NOT NULL DEFAULT 1`, `sovereignty_mode VARCHAR(32) NOT NULL DEFAULT 'PLATFORM_MANAGED'`, `sync_policy_json TEXT NOT NULL DEFAULT '{}'`, `is_enabled BOOLEAN NOT NULL DEFAULT 1` | `UQ(tenant_id, provider_key)` |
| **4. `mo2_tenant_knowledge_chunks`**<br>PK: `chunk_id VARCHAR(36)` | `tenant_id VARCHAR(64) NOT NULL`, `provider_key VARCHAR(32) NOT NULL`, `external_doc_id_hmac CHAR(64) NOT NULL`, `allowed_depts_json TEXT NOT NULL DEFAULT '["*"]'`, `allowed_roles_json TEXT NOT NULL DEFAULT '["*"]'`, `is_archived_or_draft BOOLEAN NOT NULL DEFAULT 0`, `doc_title_enc TEXT NOT NULL` (`TenantKnowledgeDEK`), `doc_url_enc TEXT NOT NULL`, `chunk_text_enc TEXT NOT NULL`, `embedding_enc BLOB NOT NULL`, `doc_updated_at_utc TIMESTAMP NOT NULL`, `synced_at_utc TIMESTAMP NOT NULL` | `IDX(tenant_id, provider_key)`, `IDX(tenant_id, external_doc_id_hmac)` |
| **5. `mo2_tenant_user_telemetry`**<br>PK: `(tenant_id, user_id)` | `tenant_id VARCHAR(64) NOT NULL`, `user_id INTEGER NOT NULL`, `oauth_status VARCHAR(24) NOT NULL DEFAULT 'UNLINKED'` (`OAuthHealthStatus`), `wa_coex_status VARCHAR(24) NOT NULL DEFAULT 'UNLINKED'` (`OAuthHealthStatus`), `connector_health_json TEXT NOT NULL DEFAULT '{}'`, `bootstrap_state VARCHAR(24) NOT NULL DEFAULT 'PENDING'`, `last_poll_utc TIMESTAMP NULL`, `triaged_7d_count INTEGER NOT NULL DEFAULT 0`, `action_queue_count INTEGER NOT NULL DEFAULT 0`, `overdue_count INTEGER NOT NULL DEFAULT 0`, `llm_cost_7d_usd FLOAT NOT NULL DEFAULT 0.0`, `median_dq1 FLOAT NULL`, `dpdp_consent_mode VARCHAR(32) NOT NULL DEFAULT 'ALL_PARTY_CONSENT'` | Composite PK `(tenant_id, user_id)` |
| **6. `mo2_tenant_escrow_audit`**<br>PK: `record_id VARCHAR(36)` | `tenant_id VARCHAR(64) NOT NULL`, `privacy_mode VARCHAR(40) NOT NULL`, `escrow_pub_key_pem TEXT NULL`, `admin_user_id INTEGER NULL`, `target_user_id INTEGER NULL`, `handover_reason VARCHAR(64) NULL`, `ticket_reference VARCHAR(80) NULL`, `lease_expires_utc TIMESTAMP NULL`, `employee_notified_utc TIMESTAMP NULL`, `audit_chain_sha256 CHAR(64) NOT NULL`, `created_at_utc TIMESTAMP NOT NULL` | `IDX(tenant_id, target_user_id)` |

---

## 4. Plane B2 Unified DDL — All `26` SQLite Tables Across Logical Groups `1–24` (`storage/vault_models.py`)

### 4.1 Core Runtime, Contacts, Projects & Situations (`Tables 1–12` + `Table 22`)

| Table & PK | Unified Columns (`SPEC_01` + `SPEC_05` Merged) | Constraints & Indexes |
| :--- | :--- | :--- |
| **1. `mo2_vault_header`**<br>PK: `singleton_id INT` | `schema_version INT NOT NULL`, `privacy_mode TEXT NOT NULL`, `wrapped_dek_work BLOB NOT NULL`, `wrapped_dek_personal BLOB NOT NULL`, `wrapped_dek_work_escrow BLOB NULL`, `hmac_salt BLOB NOT NULL`, `created_at_utc TEXT NOT NULL`, `rotated_at_utc TEXT NULL` | `CHECK(singleton_id = 1)`, `CHECK(privacy_mode != 'MODE_A_STRICT_ZERO_KNOWLEDGE' OR wrapped_dek_work_escrow IS NULL)` |
| **2. `mo2_enrichment_queue`**<br>PK: `job_id TEXT` | `idempotency_hmac TEXT NOT NULL`, `job_kind TEXT NOT NULL`, `status TEXT NOT NULL`, `priority INT NOT NULL DEFAULT 5`, `attempt_count INT NOT NULL DEFAULT 0`, `next_run_utc TEXT NOT NULL`, `lease_expires_utc TEXT NULL`, `payload_enc TEXT NOT NULL`, `error_code TEXT NULL`, `created_at_utc TEXT NOT NULL` | `UQ(idempotency_hmac)`, `IDX(status, priority, next_run_utc)` |
| **3. `mo2_user_profiles`**<br>PK: `user_id INT` | `current_title_enc TEXT NOT NULL`, `self_aliases_enc TEXT NOT NULL`, `owned_domains_enc TEXT NOT NULL`, `cohort_style_priors_enc TEXT NOT NULL`, `is_solo_operator INT NOT NULL DEFAULT 0`, `initial_history_id TEXT NULL`, `last_history_id TEXT NULL`, `last_wa_inbound_utc TEXT NULL`, `bootstrap_completed_utc TEXT NULL`, `day0_confirmed_utc TEXT NULL` | Singleton per user vault |
| **4. `mo2_user_connector_accounts`**<br>PK: `account_id TEXT` | `provider_key TEXT NOT NULL`, `account_label_enc TEXT NOT NULL`, `oauth_tokens_enc TEXT NOT NULL`, `granted_scopes_enc TEXT NOT NULL`, `token_expires_utc TEXT NULL`, `sync_cursor_enc TEXT NULL`, `status TEXT NOT NULL`, `updated_at_utc TEXT NOT NULL` | `UQ(provider_key)` |
| **5. `mo2_contrastive_profiles`**<br>PK: `profile_id TEXT` | `positive_exemplars_enc TEXT NOT NULL`, `negative_exemplars_enc TEXT NOT NULL`, `action_priors_enc TEXT NOT NULL`, `updated_at_utc TEXT NOT NULL` | Singleton / per-cohort |
| **6. `mo2_contacts`**<br>PK: `contact_id TEXT` | `primary_handle_hmac TEXT NOT NULL`, `org_domain_hmac TEXT NULL`, `display_name_enc TEXT NOT NULL`, `org_name_enc TEXT NULL`, `role_title_enc TEXT NULL`, `relationship_tier TEXT NOT NULL`, `is_domain_sweep_rule INT NOT NULL DEFAULT 0`, `past_disposition TEXT NOT NULL DEFAULT 'UNKNOWN'`, `email_style_enc TEXT NULL`, `wa_style_enc TEXT NULL`, `learned_nicknames_for_user_enc TEXT NULL`, `prev_orgs_enc TEXT NULL`, `crm_summary_enc TEXT NULL`, `crm_cached_at_utc TEXT NULL`, `counterparty_tz TEXT NOT NULL DEFAULT 'Asia/Kolkata'`, `deep_history_checked_utc TEXT NULL` | `UQ(primary_handle_hmac)`, `IDX(org_domain_hmac)`, `IDX(relationship_tier)` |
| **7. `mo2_contact_aliases`**<br>PK: `alias_id TEXT` | `contact_id TEXT NOT NULL REFERENCES mo2_contacts(contact_id)`, `alias_kind TEXT NOT NULL`, `alias_hmac TEXT NOT NULL`, `alias_value_enc TEXT NOT NULL`, `link_status TEXT NOT NULL`, `candidate_meta_enc TEXT NULL`, `created_at_utc TEXT NOT NULL` | `UQ(alias_hmac, link_status)`, `IDX(contact_id)` |
| **8. `mo2_identity_exclusions`**<br>PK: `excl_id TEXT` | `pair_hmac TEXT NOT NULL`, `reason TEXT NOT NULL`, `created_at_utc TEXT NOT NULL` | `UQ(pair_hmac)` |
| **9. `mo2_team_overlay`**<br>PK: `contact_id TEXT` | `contact_id TEXT PRIMARY KEY REFERENCES mo2_contacts(contact_id)`, `relation_kind TEXT NOT NULL`, `owned_scopes_enc TEXT NOT NULL`, `authority_cap_inr INT NULL`, `escalation_sla_hours INT NOT NULL DEFAULT 24`, `backup_contact_id TEXT NULL`, `custom_leave_enc TEXT NULL` | FK to `mo2_contacts` |
| **22. `mo2_projects`**<br>PK: `project_id TEXT` | `dek_scope TEXT NOT NULL`, `status TEXT NOT NULL`, `memory_tier TEXT NOT NULL DEFAULT 'HOT_ACTIVE'`, `activation_score REAL NOT NULL DEFAULT 1.0`, `project_name_enc TEXT NOT NULL`, `condensed_digest_enc TEXT NULL`, `closed_at_utc TEXT NULL`, `updated_at_utc TEXT NOT NULL` | `IDX(status, memory_tier, activation_score)` |
| **10. `mo2_situations`**<br>PK: `situation_id TEXT` | `project_id TEXT NULL REFERENCES mo2_projects(project_id)`, `dek_scope TEXT NOT NULL`, `status TEXT NOT NULL`, `canonical_title_enc TEXT NOT NULL`, `anchor_entities_enc TEXT NOT NULL`, `indep_corroboration_count INT NOT NULL DEFAULT 1`, `sources_badge_enc TEXT NOT NULL`, `last_activity_utc TEXT NOT NULL` | `IDX(status, last_activity_utc)`, `IDX(project_id)` |
| **11. `mo2_situation_lineage`**<br>PK: `edge_id TEXT` | `parent_situation_id TEXT NOT NULL REFERENCES mo2_situations(situation_id)`, `child_situation_id TEXT NOT NULL REFERENCES mo2_situations(situation_id)`, `relation_type TEXT NOT NULL`, `carryover_summary_enc TEXT NOT NULL`, `created_at_utc TEXT NOT NULL` | `UQ(parent_situation_id, child_situation_id)`, `IDX(child_situation_id)` |
| **12. `mo2_actor_stances`**<br>PK: `stance_id TEXT` | `situation_id TEXT NOT NULL REFERENCES mo2_situations(situation_id)`, `actor_contact_id TEXT NULL REFERENCES mo2_contacts(contact_id)`, `epistemic_mode TEXT NOT NULL`, `provenance TEXT NOT NULL`, `authority_verified INT NOT NULL DEFAULT 0`, `contradicts_stance_id TEXT NULL`, `stance_summary_enc TEXT NOT NULL`, `asserted_at_utc TEXT NOT NULL` | `IDX(situation_id, asserted_at_utc)` |

### 4.2 Threads, Events, Semantic Atoms, Commitments, Facts, Attachments & Drafts (`Tables 13–21c`, `23–24`)

| Table & PK | Unified Columns (`SPEC_01` + `SPEC_05` Merged) | Constraints & Indexes |
| :--- | :--- | :--- |
| **13. `mo2_threads`**<br>PK: `thread_id TEXT` | `external_thread_hmac TEXT NOT NULL`, `external_thread_id_enc TEXT NULL`, `channel TEXT NOT NULL`, `project_id TEXT NULL REFERENCES mo2_projects(project_id)`, `situation_id TEXT NULL REFERENCES mo2_situations(situation_id)`, `dek_scope TEXT NOT NULL`, `ui_zone TEXT NOT NULL`, `workflow_state TEXT NOT NULL`, `recipient_action TEXT NOT NULL`, `urgency_tier TEXT NOT NULL`, `managerial_mode TEXT NOT NULL DEFAULT 'NONE'`, `ball_in_court TEXT NOT NULL DEFAULT 'USER'`, `pre_t0_bucket TEXT NULL`, `is_bcc_recipient INT NOT NULL DEFAULT 0`, `allow_one_tap_approve INT NOT NULL DEFAULT 1`, `sla_due_utc TEXT NULL`, `resurface_at_utc TEXT NULL`, `desktop_staged_slot_utc TEXT NULL`, `subject_enc TEXT NOT NULL`, `card_summary_enc TEXT NULL`, `precomputed_diff_enc TEXT NULL`, `cnt_rev_table_enc TEXT NULL`, `loss_aversion_banner_enc TEXT NULL`, `overlay_meta_enc TEXT NULL`, `updated_at_utc TEXT NOT NULL` | `UQ(external_thread_hmac)`, `IDX(ui_zone, urgency_tier, sla_due_utc)`, `IDX(situation_id)` |
| **14. `mo2_interaction_events`**<br>PK: `event_id TEXT` | `thread_id TEXT NOT NULL REFERENCES mo2_threads(thread_id)`, `project_id TEXT NULL`, `situation_id TEXT NULL`, `external_msg_hmac TEXT NOT NULL`, `root_claim_hash TEXT NOT NULL`, `subthread_bundle_id TEXT NULL`, `issue_resolution_pair_id TEXT NULL`, `sender_contact_id TEXT NULL REFERENCES mo2_contacts(contact_id)`, `direction TEXT NOT NULL`, `channel TEXT NOT NULL`, `dek_scope TEXT NOT NULL`, `recipient_role_prior TEXT NOT NULL DEFAULT 'PRIMARY'`, `tier1_overridden_by_tier2 INT NOT NULL DEFAULT 0`, `is_forwarded_copy INT NOT NULL DEFAULT 0`, `spf_dkim_status TEXT NOT NULL DEFAULT 'PASS'`, `occurred_at_utc TEXT NOT NULL`, `raw_body_enc TEXT NOT NULL`, `normalized_text_enc TEXT NOT NULL`, `sparse_terms_enc TEXT NOT NULL`, `recap_highlights_enc TEXT NULL`, `recap_topic_minutes_enc TEXT NULL`, `dense_embedding_enc BLOB NULL` | `UQ(external_msg_hmac)`, `IDX(root_claim_hash)`, `IDX(thread_id, occurred_at_utc)`, `IDX(subthread_bundle_id)` |
| **23. `mo2_semantic_atoms`**<br>PK: `atom_id TEXT` | `project_id TEXT NULL REFERENCES mo2_projects(project_id)`, `situation_id TEXT NULL REFERENCES mo2_situations(situation_id)`, `source_event_id TEXT NOT NULL REFERENCES mo2_interaction_events(event_id)`, `speaker_contact_id TEXT NULL REFERENCES mo2_contacts(contact_id)`, `dek_scope TEXT NOT NULL`, `atom_kind TEXT NOT NULL`, `polarity TEXT NOT NULL`, `epistemic_status TEXT NOT NULL`, `volatility_class TEXT NOT NULL DEFAULT 'DURABLE_CONTRACT'`, `freshness_ttl_hours INT NULL`, `memory_tier TEXT NOT NULL DEFAULT 'HOT_ACTIVE'`, `activation_score REAL NOT NULL DEFAULT 1.0`, `entity_slot_hmac TEXT NOT NULL`, `cnt_baseline_value_enc TEXT NULL`, `rev_current_value_enc TEXT NOT NULL`, `citation_prose_atom_enc TEXT NOT NULL`, `evidence_quote_span_enc TEXT NOT NULL`, `believed_by_enc TEXT NULL`, `valid_from_utc TEXT NOT NULL`, `valid_until_utc TEXT NULL`, `recorded_at_utc TEXT NOT NULL`, `expired_at_utc TEXT NULL` | `IDX(entity_slot_hmac, valid_until_utc)`, `IDX(memory_tier, activation_score)`, `IDX(situation_id)` |
| **24. `mo2_atom_relations`**<br>PK: `rel_id TEXT` | `from_atom_id TEXT NOT NULL REFERENCES mo2_semantic_atoms(atom_id)`, `to_atom_id TEXT NOT NULL REFERENCES mo2_semantic_atoms(atom_id)`, `relation_kind TEXT NOT NULL`, `created_at_utc TEXT NOT NULL` | `UQ(from_atom_id, to_atom_id, relation_kind)`, `IDX(to_atom_id)` |
| **15. `mo2_commitments`**<br>PK: `commitment_id TEXT` | `atom_id TEXT NOT NULL REFERENCES mo2_semantic_atoms(atom_id)`, `project_id TEXT NULL`, `situation_id TEXT NULL REFERENCES mo2_situations(situation_id)`, `thread_id TEXT NULL REFERENCES mo2_threads(thread_id)`, `supersedes_commitment_id TEXT NULL`, `dek_scope TEXT NOT NULL`, `direction TEXT NOT NULL`, `counterparty_contact_id TEXT NULL`, `delegate_contact_id TEXT NULL`, `creditor_contact_id TEXT NULL`, `sponsor_user_id INT NULL`, `status TEXT NOT NULL`, `polarity TEXT NOT NULL`, `deadline_type TEXT NOT NULL DEFAULT 'SOFT_ESTIMATE'`, `prerequisite_commitment_id TEXT NULL`, `due_offset_workdays INT NULL`, `counterparty_tz TEXT NOT NULL DEFAULT 'Asia/Kolkata'`, `due_at_utc TEXT NULL`, `last_nudged_utc TEXT NULL`, `title_short_enc TEXT NOT NULL`, `blocker_or_partial_note_enc TEXT NULL`, `evidence_quote_enc TEXT NOT NULL`, `resolved_by_channel TEXT NULL` | `IDX(status, direction, due_at_utc)`, `IDX(dek_scope, status)`, `IDX(prerequisite_commitment_id)` |
| **16. `mo2_temporal_facts`**<br>PK: `fact_id TEXT` | `situation_id TEXT NULL REFERENCES mo2_situations(situation_id)`, `contact_id TEXT NULL REFERENCES mo2_contacts(contact_id)`, `source_event_id TEXT NOT NULL REFERENCES mo2_interaction_events(event_id)`, `dek_scope TEXT NOT NULL`, `entity_predicate_hmac TEXT NOT NULL`, `epistemic_status TEXT NOT NULL`, `volatility_class TEXT NOT NULL`, `freshness_ttl_hours INT NULL`, `subject_enc TEXT NOT NULL`, `predicate_enc TEXT NOT NULL`, `value_enc TEXT NOT NULL`, `valid_from_utc TEXT NOT NULL`, `valid_until_utc TEXT NULL`, `recorded_at_utc TEXT NOT NULL`, `superseded_by_fact_id TEXT NULL` | `IDX(entity_predicate_hmac, valid_until_utc)`, `IDX(situation_id, epistemic_status)` |
| **17. `mo2_attachment_vault`**<br>PK: `vault_file_id TEXT` | `sha256_hash TEXT NOT NULL`, `source_event_id TEXT NOT NULL REFERENCES mo2_interaction_events(event_id)`, `source_kind TEXT NOT NULL`, `dek_scope TEXT NOT NULL`, `mime_type TEXT NOT NULL`, `byte_size INT NOT NULL`, `table_row_count INT NOT NULL DEFAULT 0`, `ocr_confidence REAL NOT NULL DEFAULT 1.0`, `alignment_confidence REAL NOT NULL DEFAULT 1.0`, `arithmetic_verified INT NOT NULL DEFAULT 1`, `is_password_protected INT NOT NULL DEFAULT 0`, `is_blocked_extension INT NOT NULL DEFAULT 0`, `filename_enc TEXT NOT NULL`, `cloud_url_enc TEXT NULL`, `extracted_summary_enc TEXT NULL`, `visual_crop_png_enc BLOB NULL`, `blob_enc BLOB NULL` | `IDX(sha256_hash)`, `IDX(source_event_id)` |
| **18. `mo2_external_links`**<br>PK: `link_id TEXT` | `local_entity_type TEXT NOT NULL`, `local_entity_id TEXT NOT NULL`, `provider_key TEXT NOT NULL`, `external_id_hmac TEXT NOT NULL`, `external_key_enc TEXT NOT NULL`, `external_url_enc TEXT NOT NULL`, `external_status TEXT NULL`, `sync_etag TEXT NULL`, `last_synced_utc TEXT NOT NULL` | `UQ(provider_key, external_id_hmac, local_entity_type)`, `IDX(local_entity_type, local_entity_id)` |
| **19. `mo2_personal_knowledge_chunks`**<br>PK: `pchunk_id TEXT` | `provider_key TEXT NOT NULL`, `external_doc_hmac TEXT NOT NULL`, `is_archived_or_draft INT NOT NULL DEFAULT 0`, `doc_title_enc TEXT NOT NULL`, `doc_url_enc TEXT NOT NULL`, `chunk_text_enc TEXT NOT NULL`, `embedding_enc BLOB NOT NULL`, `doc_updated_at_utc TEXT NOT NULL`, `synced_at_utc TEXT NOT NULL` | `IDX(provider_key, external_doc_hmac)` |
| **20. `mo2_occasion_events`**<br>PK: `occasion_id TEXT` | `contact_id TEXT NOT NULL REFERENCES mo2_contacts(contact_id)`, `dek_scope TEXT NOT NULL`, `occasion_kind TEXT NOT NULL`, `consent_confirmed INT NOT NULL DEFAULT 1`, `private_1to1_only INT NOT NULL DEFAULT 0`, `occasion_month_day TEXT NULL`, `follow_up_at_utc TEXT NULL`, `occurred_at_utc TEXT NOT NULL`, `last_wished_year INT NULL`, `context_note_enc TEXT NOT NULL` | `IDX(follow_up_at_utc, occasion_month_day)`, `IDX(contact_id, occasion_kind)` |
| **21a. `mo2_staged_drafts`**<br>PK: `draft_id TEXT` | `thread_id TEXT NOT NULL REFERENCES mo2_threads(thread_id)`, `draft_version INT NOT NULL DEFAULT 1`, `status TEXT NOT NULL`, `dispatch_mode TEXT NOT NULL DEFAULT 'SEND_30S_UNDO'`, `draft_mode TEXT NOT NULL`, `mixed_domain_warning INT NOT NULL DEFAULT 0`, `recipients_enc TEXT NOT NULL`, `subject_enc TEXT NOT NULL`, `body_enc TEXT NOT NULL`, `ai_baseline_body_enc TEXT NULL`, `voice_gist_pills_enc TEXT NULL`, `track_changes_spans_enc TEXT NULL`, `attached_vault_ids_enc TEXT NOT NULL DEFAULT ''`, `native_draft_id_enc TEXT NULL`, `send_after_utc TEXT NULL`, `dq1_edit_distance REAL NULL`, `updated_at_utc TEXT NOT NULL` | `IDX(thread_id, status)`, `IDX(status, send_after_utc)` |
| **21b. `mo2_staff_chases`**<br>PK: `chase_id TEXT` | `thread_id TEXT NOT NULL REFERENCES mo2_threads(thread_id)`, `barrier_group_id TEXT NULL`, `staff_contact_id TEXT NOT NULL REFERENCES mo2_contacts(contact_id)`, `delivery_channel TEXT NOT NULL DEFAULT 'WHATSAPP'`, `status TEXT NOT NULL`, `redacted_question_enc TEXT NOT NULL`, `answer_enc TEXT NULL`, `outbound_msg_id_enc TEXT NULL`, `sla_cutoff_utc TEXT NOT NULL`, `created_at_utc TEXT NOT NULL` | `IDX(staff_contact_id, status)`, `IDX(barrier_group_id)` |
| **21c. `mo2_consent_audit`**<br>PK: `audit_id TEXT` | `channel TEXT NOT NULL`, `external_ref_hmac TEXT NOT NULL`, `policy_mode TEXT NOT NULL`, `consent_granted INT NOT NULL`, `proof_sha256 TEXT NOT NULL`, `recorded_at_utc TEXT NOT NULL` | `IDX(external_ref_hmac)` |
| **22. `mo2_owner_action_events`**<br>PK: `event_id TEXT` | `thread_id TEXT NOT NULL REFERENCES mo2_threads(thread_id)`, `action_kind TEXT NOT NULL`, `card_kind TEXT NOT NULL`, `surface TEXT NOT NULL`, `sender_hmac TEXT NOT NULL`, `domain_hmac TEXT NOT NULL`, `series_key_hmac TEXT NULL`, `snooze_preset TEXT NULL`, `time_to_action_ms INT NULL`, `feature_snapshot_enc TEXT NOT NULL`, `occurred_at_utc TEXT NOT NULL` | `IDX(occurred_at_utc)`, `IDX(sender_hmac)`, `IDX(action_kind)` |

---

## 5. Volatile `:memory:` `FTS5` Schema & `VaultMigrationRunner` (`storage/migrations.py`)

1. **Volatile `:memory:` `FTS5` DDL (Never Created on Disk):**
   ```sql
   CREATE VIRTUAL TABLE ram_fts_index USING fts5(
       item_id UNINDEXED,
       item_kind UNINDEXED,
       evidence_tier UNINDEXED,
       situation_id UNINDEXED,
       project_id UNINDEXED,
       title_text,
       body_text,
       sparse_terms,
       tokenize = 'unicode61 remove_diacritics 2'
   );
   ```
2. `ensure_vault_schema(conn, target_version=1)` & `crypto_shred_and_delete_vault(vault_path)` (`fsync` random overwrite of `mo2_vault_header` + unlink `vault.db`, `vault.db-wal`, `vault.db-shm`).
