# Step 03B Developer Spec — External Enterprise App Broker & PM / CRM / Cloud-Drive / Wiki Adapters (`v1.2`)

```text
Document ID : DEV-STEP-03B-EXTERNAL-APP-ADAPTERS-V1
Version     : 1.2.1 (Pins ConnectorAuthMode USER_OAUTH vs SERVICE_PAT & get_platform_outbox().enqueue retry contract)
Coding Pass : Pass 3B (Load alongside 00_shared/SHARED_01, SHARED_02 v1.2, SHARED_03 v1.1 ONLY)
Target Code : mail_organizer_v1/platform_ext/oauth_webhook_broker.py
              mail_organizer_v1/adapters/{pm_tracker_adapter.py, crm_context_adapter.py,
                                          cloud_drive_resolver.py, knowledge_wiki_sync.py}
```

---

## 1. Reusable `OAuth2/PKCE`, `SERVICE_PAT`, Webhook (`HMAC` + `Atlassian JWT`) & Circuit-Breaker Broker (`platform_ext/oauth_webhook_broker.py`)

1. **Dual Credential Resolution (`get_valid_access_token` — `USER_OAUTH` vs. `SERVICE_PAT`):**
   - Reads `cfg = TenantOrgAndKnowledgePort.get_connector_config(tenant_id, provider)`.
   - **If `provider in {google_drive, onedrive, sharepoint, dropbox}`:** **Always** requires `ConnectorAuthMode.USER_OAUTH` from `mo2_user_connector_accounts` (`DEK_work`) so personal/user-level file ACLs are strictly respected.
   - **If `cfg.auth_mode == ConnectorAuthMode.USER_OAUTH`:** Reads/refreshes per-user OAuth2 token from `mo2_user_connector_accounts` under user `write_lock`.
   - **If `cfg.auth_mode == ConnectorAuthMode.SERVICE_PAT`** *(supported for workspace-wide `KnowledgeWiki` / `PM_TRACKER` connectors)*: Returns decrypted workspace PAT from `TenantVault` (`cfg.client_secret_enc`), while downstream queries still enforce `user.department` / `user.role` ACL filters!
2. **Dual-Mode Webhook Signature Verifier (`verify_webhook_signature`):**
   - **Mode 1 (`HMAC-SHA256` Headers):** Constant-time `hmac.compare_digest` over `raw_body` (`X-Hub-Signature-256`, `Linear-Signature`, `X-Hook-Signature`).
   - **Mode 2 (`Atlassian Connect JWT`):** Verifies HS256 JWT signature, `exp`, and canonical Query String Hash `qsh == sha256(f"{method.upper()}&{canonical_path}&{canonical_query}")`.
3. **Per-Provider Circuit Breaker (`call_with_circuit_breaker`):**
   - Hard timeout **`3.5s`**; trips `OPEN` for **`60s`** after **`5`** consecutive `429/5xx/Timeout` errors (`< 4s` bounded failure latency, raising `ConnectorCircuitOpenError` for immediate `0ms` degraded fallback on subsequent calls).

---

## 2. Project Management Adapter (`adapters/pm_tracker_adapter.py` — `Jira`, `Linear`, `Asana`, `ClickUp`)

1. **Outbound `1-Tap` Redacted Export (`create_or_comment_issue`):** Enqueues sanitized `(title_short <= 9w, sanitized_context_snippet, assignee_email, due_date_iso)` via `get_platform_outbox().enqueue(app_id="mail_organizer", target=provider.value, payload=..., item_id=f"mo2_pm_{provider}_{commitment_id}")` (drained by `OutboxSynchronizer`) and links `mo2_external_links`.
2. **Inbound Webhook Mapping (`parse_inbound_issue_webhook`):**
   - `Done | Closed | Completed | Resolved` $\to$ `ISSUE_COMPLETED` (`FULFILLED`, `resolved_by_channel = provider.upper()`).
   - `Blocked | Flagged` **or** `external_due_utc > linked_commitment.due_at_utc` $\to$ `SLA_SLIP_OR_BLOCKED` (immediately promotes parent thread to `ACTION_QUEUE` without waiting for deadline breach).

---

## 3. CRM Context & Leak-Proof Activity Adapter (`adapters/crm_context_adapter.py` — `Salesforce`, `HubSpot`, `Zoho`, `Pipedrive`)

1. **Inbound 360° Deal Enrichment:** Caches `crm_summary_enc` for `4h`; sets `vip_deal_boost = True` when `open_deal_amount > 0` and `(close_date_utc - now_utc).days <= 14`.
2. **Hard Privacy Guard (`append_approved_deal_note`):** Raises `CrmExportPrivacyBlockedError` (`HTTP 422`) whenever `dek_scope != WORK` **or** `is_bcc_recipient == True` **or** `relationship_tier not in {CLIENT, VIP}`.

---

## 4. Cloud File Resolver & 3-Way Outbound ACL Support (`adapters/cloud_drive_resolver.py`)

1. **Inbound Link Resolution:** Uses user's own OAuth token; returns `access_denied = True` on `HTTP 403/404` (`SENDER_AMBIGUITY`).
2. **Outbound Pre-Send Link-Sharing ACL Check:** Checks `permissions.list` / Graph `/permissions`; if external recipients lack read access, sets `unshared_cloud_link_warning = True` without mutating sharing settings.
3. **PDF Snapshot Export (`export_link_as_pdf_bytes`):** Exports PDF bytes into `mo2_attachment_vault` when user selects `ATTACH_EXPORTED_PDF_COPY`.

---

## 5. Knowledge Wiki Sync Adapter (`adapters/knowledge_wiki_sync.py` — `Confluence`, `Notion`, `SharePoint Pages`)

- Syncs modified pages, preserves `allowed_depts_json` / `allowed_roles_json`, flags `[DRAFT]/[ARCHIVED]` (`is_archived_or_draft = True`), chunks (`<= 450t`), and embeds via `GatewayEmbeddingAdapter`.
