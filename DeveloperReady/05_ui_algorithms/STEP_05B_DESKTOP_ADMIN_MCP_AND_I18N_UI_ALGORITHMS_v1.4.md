# Step 05B Developer Spec — Formal Desktop 4-Pane, Admin `Mode A/B`, `11` CQRS MCP & `UI-GUARD` Algorithms (`v1.4`)

```text
Document ID : DEV-STEP-05B-DESKTOP-ADMIN-MCP-UI-ALGOS-V1
Version     : 1.4.0 (v2.0.11: strict Pane 2 vs Pane 3 zero-duplication split; prev 1.3.0: v2.0.9: Desktop congruence — 3-layer progressive digest, all-lane Nx expansion, Resolved-for-You callout & in-deck-only Relook; prev 1.2.1: Aligns /admin/apps/mail-organizer/* URL prefix, sync_tenant_scope + get_tenant_session, AuditEngine.record_event, & 422/403 split)
Coding Pass : Pass 5B (Load alongside 00_shared/SHARED_01, SHARED_02 v1.2, SHARED_03 v1.1 ONLY)
Target Code : mail_organizer_v1/{entitlements.json, locales/en_US.json}
              mail_organizer_v1/surfaces/{desktop_and_admin_routes.py, connector_routes.py, cqrs_mcp_tools.py}
              mail_organizer_v1/surfaces/templates/{desktop_workspace.html, admin_console.html, connectors.html}
Purity Law  : Formal UI/API/MCP algorithms, RBAC & i18n rules (ZERO domain story prose, ZERO raw HTML text).
```

---

## 1. `PROC-U05`: Desktop 4-Pane Workspace, Thread JSON APIs, Clue Injection & Connectors

Mounted under `/admin/apps/mail-organizer/*` (`get_ui_router()`, `app_id = "mail_organizer"`, protected by `require_action(...)` / `EntitlementGate`):

| UI / JSON Route | Required Entitlement | Formal Controller Contract |
| :--- | :--- | :--- |
| `GET /workspace` | `mail:inbox:read` | Renders 4-Pane Workspace (`Zones + Rescued Forgotten`, `Stance Strip + Revocation Boxes`, `360° Atoms/CRM/K1 + Page-1 PDF Thumbnail / Visual Crop`, `Gist-Pill & <ins>/<del> Composer` with `allow_reply_all == (not is_bcc_recipient)`). |
| `POST /api/threads/{id}/stage` | `mail:draft:stage` | Re-synthesizes Pane-4 draft (`PROC-C06` + `PROC-C07`); raises `BccReplyLeakBlockedError` (`HTTP 422`) if `is_bcc_recipient` and external reply requested. |
| `POST /api/threads/{id}/approve` | `mail:draft:send` | Enforces `MissingPromisedAttachmentError` (`HTTP 422`), `UnsharedExternalLinkBlockedError` (`HTTP 422` when `unshared_cloud_link_warning` unacknowledged), and atomic `draft_version` ETag CAS (`HTTP 409`) for `SEND_30S_UNDO` or `STAGE_NATIVE_DRAFT`. |
| `POST /api/threads/{id}/undo` | `mail:draft:send` | Atomic `UNDO_HOLD -> STAGED` revert if `now_utc < send_after_utc` (`HTTP 409` if expired). |
| `POST /api/threads/{id}/export` | `mail:connectors:write` | `1-Tap` sanitized export to `PmTrackerPort`, `CalendarProviderPort`, or `CrmProviderPort` (raises `CrmExportPrivacyBlockedError` `HTTP 422` on `PERSONAL` or `Bcc:` threads). |
| `POST /api/threads/{id}/relook-or-inject` | `mail:draft:stage` | Dual-path Clue Injection: `ARCHIVE_RELOOK` (4-Way RRF + `>90d` mail archive) **or** `AUTHORITATIVE_MANUAL_NOTE` (`MANUAL_NOTE` `SemanticAtom` via `PROC-D01` & re-stage). |
| `GET /api/attachments/{vault_file_id}/preview` | `mail:inbox:read` | Streams decrypted Page-1 PDF thumbnail or `visual_crop_png` bytes from user's own `vault.db`. |
| `GET /connectors` & `POST /connectors/{provider}` | `mail:connectors:manage` | Manages `mo2_user_connector_accounts`, `/integrations/mail-organizer/oauth/{provider}/{start,callback}`, and `/webhooks/integrations/{provider}` (`< 100ms` ACK). |

---

## 2. `PROC-U06`: 3-Tier Admin Console, Ops Actions & `Mode B` Continuity Handover

| Admin Route & Entitlement | Enforced Cryptographic, Privacy & HTTP Status Contract |
| :--- | :--- |
| `GET /admin-console`<br>(`mail:admin:telemetry_read`) | **Tier 1 (`Mode A` & `Mode B`):** Queries **only** `mo2_tenant_user_telemetry` inside `with sync_tenant_scope(tid), get_tenant_session(tid) as session:` (`0` vault file opens; integer queue/overdue counts, cost, scalar `median_dq1`). |
| `POST /admin-console/ops-action`<br>(`mail:admin:telemetry_read`) | **Tier-1 Zero-Plaintext Ops:** `SEND_REAUTH_LINK` (sends signed `identity.magic_link`) and `RESTART_USER_POLLER` (resets backoff & enqueues `GMAIL_DELTA`, `0` vault plaintext read). |
| `POST /admin-console/org-sync`<br>(`mail:admin:org_provision`) | **Tier 2 (`Mode A` & `Mode B`):** Upserts `mo2_tenant_org_directory`, `mo2_tenant_calendars`, `TenantVault` connector configs, `TenantKnowledgeDEK` `K1` chunks, and `PrivacyMode` / `DpdpConsentMode`. |
| `POST /admin-console/continuity-handover`<br>(`mail:admin:continuity_handover`) | **Tier 3 (`Mode B` Only — Audited Break-Glass Workflow):**<br>1. Missing `mail:admin:continuity_handover` entitlement $\to$ **`HTTP 403`**.<br>2. Empty `reason_code`, `ticket_reference`, or `backup_assignee_email` $\to$ raises `InvalidHandoverPayloadError` (**`HTTP 422`**).<br>3. Tenant in `MODE_A_STRICT_ZERO_KNOWLEDGE` $\to$ raises `PrivacyScopeSealedError` (**`HTTP 403`**).<br>4. Appends SHA-256 `AuditEngine.record_event(action_type=BreakGlassAuditEventType, ...)` record, dispatches immediate Email + WhatsApp transparency notice to `target_user` (`employee_notified_utc`), unwraps `dek_work` (`dek_personal = None`), and reassigns open `WORK` commitments (`DEK_personal` raises `PrivacyScopeSealedError` `HTTP 403`). |

---

## 3. `PROC-U07`: Scoped CQRS MCP Server Tool Algorithms (`11` Tools in `surfaces/cqrs_mcp_tools.py`)

Resolves `(tenant_id, authenticated_user_id)` strictly from MCP session `SecurityContext` via `authorize_mcp_tool(ctx, tool_name)` (`0` cross-user IDOR):
- **`READ` Tier (`01`–`04`):** `mail_get_action_queue`, `mail_get_contact_360_dossier`, `mail_search_hybrid_context`, `mail_list_commitments`.
- **`STAGE` Tier (`05`–`10`):** `mail_stage_guided_reply`, `mail_stage_staff_one_tap_ask`, `mail_link_external_work_item`, `mail_confirm_revocation_checklist`, `mail_update_screener_rule` (rejects `PublicWebmailDomains`), `mail_provide_context_or_relook`.
- **`APPROVE` Tier (`11`):** `mail_dispatch_approved_reply` — requires valid `HMAC-SHA256` `human_approval_signature` (`MissingApprovalSignatureError` `HTTP 403`), atomic `draft_version` CAS (`HTTP 409`), `AuditEngine.record_event(...)` proof, and `get_platform_outbox().enqueue(app_id="mail_organizer", ...)` dispatch.

---

## 4. `PROC-U08`: `entitlements.json` & `UI-GUARD` (`test_ui_guards.py`) Compliance Contract

1. **`entitlements.json` (`4` Bundles, `namespace: "mail"`):** `inbox_user`, `team_manager`, `tenant_admin` (**`0` `mail:inbox:read`**), `continuity_auditor`.
2. **`UI-GUARD` Invariants:** Instantiate all templates via `build_templates()`, localize `100%` of strings via `{{ t('apps.mail_organizer....') }}` with `100%` key coverage in `locales/en_US.json` (zero raw visible HTML text), and use **`0` `| safe` filters**.

---

## 5. `PROC-U10` (v2.0.9 Amendment): Desktop 4-Pane ↔ Mobile ResQ Deck Congruence

1. **In-Deck-Only `↻ Relook` (`POST /api/threads/{id}/relook` & `POST /admin/apps/mail-organizer/api/threads/{id}/relook`, `mail:draft:stage`):**
   - Placed strictly inside **Pane 4 Decision Deck** for the active selected thread — **`0` `Relook` buttons in Column 1 zone lists**.
   - Logs `OwnerActionKind.RELOOK_TRIAGE`, executes `relook_and_sync_thread`, and returns partial-pane HTML or PRG redirect with synced-message delta flash.
2. **Column 1 All-Lane `(Nx)` Expansion & Resolved-for-You Callout:**
   - Grouped `(Nx)` rows across all 4 Column 1 lanes (`Action Queue`, `Waiting`, `Resolved`, `Auto-Swept`) render expandable `<details>` member sub-lists.
   - Pending auto-resolved series (`brief_pending == True`) render a top **Resolved for you (N)** callout matching Mobile (`PROC-U08`).
3. **Strict Pane 2 vs. Pane 3 Zero-Duplication Boundary (`v1.4` Correction):**
   - **Pane 2 (`Multi-Actor Stance Strip & Timeline` — Evidence & Omnichannel Stream ONLY):** Preserves `Linked Channels:` badges, `Actor Stances (Deduplicated)`, `Linked Omnichannel & Sibling Thread Evidence`, and `Revocation Boxes`; renders `This Thread Conversation` using the `PROC-C13` 3-layer progressive conversation digest (`Story so far` chips + `1`-line turn milestones with `⚠ N bounced` chips & collapsed middle turns + per-turn `[Reference ▾]` / `Open in Gmail ↗`) instead of dumping uncollapsed raw email bodies.
   - **Pane 3 (`Executive Decision Synthesis` — Structured Decision State ONLY):** Contains **`0`** single-thread conversation turns or `Story so far` chips; renders Counterparty/Ball/CRM strips, `What They Are Asking`, `Verified Omnichannel Facts` (`SemanticAtoms` + `CNT vs REV` diff table), `1-Tap Staff Asks`, `Open Commitments`, `Verified Attachments`, `K1 SOP Grounding`, and multi-thread `Similar emails (N → M)` series rollups only.
   - **Pane 4 (`Guided Draft & Approval`):** Distinguishes automated `ALERT` cards (`reply_disabled_note`) from human `Waiting` / `Handled` / `Closed` cards (status note + in-deck `This needed me`, `↻ Relook`, and `Open source ↗`).
