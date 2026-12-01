# Step 02 Developer Spec — Database Services, `VaultHandlePool`, Durable Queue & `:memory:` 4-Way RRF (`v1.3`)

```text
Document ID : DEV-STEP-02-DB-SERVICES-AND-RRF-V1
Version     : 1.3.1 (Pins BreakGlassAuditEventType, sync_tenant_scope + get_tenant_session, & AuditEngine.record_event v3.0.32 signature)
Coding Pass : Pass 2 (Load alongside active 00_shared/SHARED_01, SHARED_02, SHARED_03 per Manifest)
Assumes     : Pass 1 models & cipher (vault_cipher.py, tenant_models.py, vault_models.py) exist
Target Code : mail_organizer_v1/platform_ext/{vault_pool.py, inbound_queue.py, tenant_ref_service.py}
              mail_organizer_v1/storage/{ram_search_index.py, repositories.py}
```

---

## 1. Per-User Single-Writer `VaultHandlePool` (`platform_ext/vault_pool.py`)

- `_handles: OrderedDict[tuple[str, int], ActiveVaultEntry]` capped at `MaxActiveVaultHandles = 25` (LRU).
- `acquire_user_session(tenant_id, user_id, write=False)`: opens `vault.db` (`WAL`), hydrates `:memory:` index from rows where `memory_tier != 'CONDENSED_ARCHIVE'` (`<= 15,000` items), serializes writers per user via `asyncio.Lock` while allowing concurrent readers, and syncs `:memory:` mutations inside the write lock.
- `evict_idle_handles(now_utc)` (`>= 1800s` idle) & `close_all_and_zero_ram()` (`< 1.0s` shutdown): zeroes `NumPy` arrays (`arr.fill(0.0)`) and key bytearrays (`memoryview`), drops `:memory:` SQLite, and closes `vault.db`.

---

## 2. Durable `<100ms` Inbound Queue & Watermark Service (`platform_ext/inbound_queue.py`)

- `enqueue_idempotent`: `idempotency_hmac = blind_hmac(f"{job_kind}:{idempotency_key}", k_hmac)`, `INSERT OR IGNORE` (`< 100ms`).
- `claim_next_batch`: while `mo2_user_profiles.bootstrap_completed_utc IS NULL`, claims **only** `job_kind == 'BOOTSTRAP'`, holding live delta jobs safely queued behind `initial_history_id` watermark; stamps `lease_expires_utc = now_utc + 90s`.
- `mark_failed_or_retry` & `reap_expired_leases`: exponential backoff up to `5` attempts before `DEAD_LETTER`; reclaims stale `RUNNING` jobs on startup and every `60s`.

---

## 3. Shared Tenant Reference, `TenantVault` / `TenantKnowledgeDEK` & Escrow Service (`platform_ext/tenant_ref_service.py`)

Executed strictly inside `with sync_tenant_scope(tenant_id), get_tenant_session(tenant_id) as session:` (or `async with tenant_scope(tenant_id):` in async paths) against `TenantSharedBase`:
1. `lookup_org_member` & `is_non_working_date`: normalizes email/phone (`normalize_phone_number`) and checks leave windows, weekends (`weekday >= 5`), and `mo2_tenant_calendars` holidays.
2. `upsert_connector_config` & `get_connector_config`: encrypts/decrypts `client_id_enc`, `client_secret_enc`, `webhook_secret_enc` under `TenantKeyScope.TENANT_SECRET` (`MO2T:v1:` `AAD`).
3. `upsert_shared_k1_chunks` & `query_permitted_k1_chunks`: encrypts/decrypts under `TenantKeyScope.TENANT_KNOWLEDGE` and enforces **pre-ranking** `allowed_depts_json` / `allowed_roles_json` ACL filtering (`0` cross-dept leakage).
4. **`open_mode_b_handover_lease(req, now_utc)` (`Exact 422 vs. 403 Split + Audit Event Constant`):**
   - **Step A (`HTTP 422`):** If `not req.reason_code.strip()` **or** `not req.ticket_reference.strip()` **or** `not req.backup_assignee_email.strip()`: raise **`InvalidHandoverPayloadError`** (`HTTP 422`).
   - **Step B (`HTTP 403`):** If tenant `privacy_mode != PrivacyMode.MODE_B_AUDITED_CONTINUITY_ESCROW`: raise **`PrivacyScopeSealedError`** (`HTTP 403`).
   - **Step C:** Append SHA-256 `AuditEngine.record_event(action_type=BreakGlassAuditEventType, payload_summary={...}, operator_id=str(req.admin_user_id))` record (**`"BREAK_GLASS_CONTINUITY_UNWRAP"`**), insert `mo2_tenant_escrow_audit(lease_expires_utc = now_utc + 24h, audit_chain_sha256 = audit_rec.record_hash)`, unwrap `wrapped_dek_work_escrow` via `RSA-OAEP-4096`, and return `UnlockedVaultKeys(dek_work=..., dek_personal=None, is_break_glass_handover=True)`.

---

## 4. Volatile `:memory:` 4-Way Hybrid RRF Service (`storage/ram_search_index.py`)

- Fuses `FTS5` `BM25` + sparse token/ID match + `NumPy` L2 cosine + 1-hop situation/project/contact graph via $\text{RRF}(d) = \sum_m \frac{1}{60 + \text{rank}_m(d)}$ (`<= 64 MB`), annotating `is_stale_volatile` (`> 8h`) and `is_stale_wiki` (`archived/draft` or `> 365d`).

---

## 5. Typed Encrypted Vault Repositories (`storage/repositories.py`)

| Repository Class | Required Transactional Methods & Hard Guards |
| :--- | :--- |
| `ContactAndIdentityRepo` | **`self_aliases` Exclusion Guard:** `upsert_contact` checks `mo2_user_profiles.self_aliases_enc`; if `canonical_handle in self_aliases`, **never** inserts the account owner as a counterparty row in `mo2_contacts`. Includes `get_by_handle`, `find_by_domain`, `add_or_quarantine_alias`, `is_pair_excluded`, `record_permanent_exclusion`, `get_effective_team_member`, and `find_homonym_candidates`. |
| `ProjectAndSituationRepo` | `upsert_project`, `create_or_update_situation`, `link_lineage_edge`, `append_actor_stance`, `list_chronological_stances`. |
| `ThreadAndEventRepo` | `get_thread_by_external_id`, `upsert_thread`, `exists_event_by_external_id`, `find_by_root_claim_hash`, `append_event`, `list_thread_events`. |
| `SemanticAtomAndFactRepo` | `insert_atom` (persists `believed_by_enc`), `link_atom_relation` (`SUPERSEDES` closes `valid_until_utc`), `get_active_atoms_for_slot`, `list_situation_hot_atoms`, `upsert_temporal_fact`, `apply_decay_batch`. |
| `CommitmentAndOccasionRepo` | `upsert_commitment` (enforces `<= 9` words on `title_short`), `list_commitments_by_filter` (`Mode B` hard-enforces `dek_scope == WORK`), `reassign_work_commitments`, `upsert_occasion_event`, `has_recent_crisis_event`. |
| `AttachmentAndExtLinkRepo` | `upsert_attachment`, `get_attachment`, `upsert_external_link`, `resolve_local_entities_for_external`, `upsert_personal_k1_chunks`. |
| `DraftAndChaseRepo` | `stage_or_bump_draft`, `compare_and_swap_draft_status` (`StaleDraftVersionConflictError` `HTTP 409`), `invalidate_if_external_sent`, `create_staff_chases`, `list_open_chases_for_staff`, `find_open_chase_by_thread_or_handle`, `record_chase_reply_and_check_barrier`. |
