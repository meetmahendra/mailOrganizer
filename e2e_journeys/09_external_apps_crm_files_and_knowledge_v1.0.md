# End-to-End Journeys — Module 09 (Addendum): External Applications — Jira/PM, CRM, Cloud Files & Knowledge Sites (`JRN-61` – `JRN-68`)

```text
Document ID          : E2E-JOURNEYS-MOD09-MAIL-ORGANIZER-V1
Version              : 1.0.1 (Aligned to d:\MailOrganizer_V2, PlatformOutboxQueue & SHARED_01 v1.3 UiZone)
Date                 : 2026-12-01
Developer Specs      : d:\MailOrganizer_V2\DeveloperReady\
Workspace            : d:\MailOrganizer_V2
```

## Document Control & Revision History

| Version | Date | Summary of Changes |
| :--- | :--- | :--- |
| **`1.0.0`** | 2026-11-30 | Added **8 End-to-End Lifecycle Journeys (`JRN-61`–`JRN-68`)** covering bidirectional Jira/Linear/Asana sync, CRM Deal-Stage VIP elevation & `DEK_personal`/`Bcc:` logging blocks, Google Drive/OneDrive inbound `403` & outbound ACL-mismatch guards, Confluence/Notion `K1` SOP grounding (`G2 > K1` override + dept ACLs), and connector outage circuit breakers. |

```mermaid
%%{init: {'theme': 'neutral', 'themeVariables': {'fontSize': '13px'}, 'flowchart': {'curve': 'linear', 'nodeSpacing': 26, 'rankSpacing': 30}}}%%
flowchart TB
    Mail["Inbound / Outbound Thread"] --> Enr["Enrich via Connected Apps:\nCRM Deal + Drive Link + K1 Wiki"]
    Enr --> Prec{"G1..G3 Call/Mail Fact\nConflicts with K1 SOP?"}
    Prec -->|"Yes"| Bespoke["Bespoke G1..G3 Fact Wins!\n(Show K1 SOP as Reference)"]
    Prec -->|"No"| Ground["Cite ACL-Verified K1 SOP\n+ Check Outbound Drive ACL"]
    Bespoke & Ground --> Sync["1-Tap Export Redacted Issue to Jira\nWebhook Done -> Auto-Close Loop"]
```

---

## `JRN-61`: Bidirectional `Jira / Linear` Loop Closure (`1-Tap` Redacted Issue Export $\rightarrow$ Webhook `Done` Unblocks Client Reply)

- **Actors & Pre-State:**
  - Owner has linked `Jira Cloud` (`mo2_user_connector_accounts`, `provider_key="jira"`). IT Lead `Karan` maps to Jira account `karan@apexindustrial.in`.
- **Chronological Event Timeline:**
  1. **$T_0$ (`10:00`):** Enterprise client `claire@rosstech.de` emails Owner: *"Under our €180k annual contract, your EDI webhook is timing out on batch >500 rows—can you confirm when the fix goes live?"*
  2. **$T_0 + 2\text{s}$:** Card surfaces `[Send Holding Reply]` + **`[1-Tap Create Redacted Jira Issue in ENG Project (Assignee: Karan)]`**.
     - **Need-to-Know Redaction:** Pre-filled Jira description includes technical repro (`"EDI webhook timeout on batch >500 rows"`) while **stripping** `"€180k annual contract"`!
  3. **$T_0 + 3\text{m}$:** Owner taps `[Create Jira Issue + Send Holding Reply]` $\rightarrow$ `PlatformOutboxQueue` (`OutboxSynchronizer`) creates `ENG-442` (`item_id = "mo2_pm_jira_loop_801"`), writes `mo2_external_links(COMMITMENT, loop_801 <-> jira, ENG-442)`, and parks `loop_801` in `DELEGATED_WATCHING`.
  4. **$T_0 + 5\text{h}$ (`15:10` — Inbound Jira Webhook):** Karan merges the fix and moves `ENG-442` to **`Done`** in Jira (with resolution comment *"Deployed v2.4.8 batch chunking to prod"*).
  5. `/webhooks/integrations/jira` verifies HMAC in `<50ms` $\rightarrow$ `AsyncEnrichmentWorker` transitions `loop_801 -> FULFILLED (resolved_by_channel = "JIRA")` and surfaces a ready `1-Tap` Client Closure Card: *"✅ Karan closed ENG-442 in Jira (v2.4.8 deployed) — [Approve & Send Fix Confirmation to Claire]"*!
- **Automated Test Contract (`test_jrn_61_jira_redacted_export_and_webhook_done_closure`):**
  - Assert `"180k"` is absent from Jira issue payload; assert duplicate clicks produce `1` Jira issue; assert Jira `Done` webhook transitions `loop_801 -> FULFILLED` and stages Claire's closure email.

---

## `JRN-62`: `Jira / Asana` Blocker & Due-Date Slip Webhook Propagating Back to Executive SLA Risk Alert

- **Chronological Event Timeline:**
  1. Continuing from an exported commitment `loop_802` (`"Deliver custom SAP connector"`, promised to Client for **`Friday 05 Dec`**, linked to `ENG-450` in Jira).
  2. On Wednesday afternoon, Engineering changes `ENG-450` in Jira: `Status -> Flagged/Blocked` and `Due Date -> Wednesday 10 Dec` (`5 days AFTER` promised client deadline!).
  3. Inbound Jira webhook compares `jira.due_date (10 Dec) > commitment.due_at_utc (05 Dec)` $\rightarrow$ immediately promotes parent `SituationNode` to Owner's `ACTION_QUEUE` (`⚠️ External Ticket Slip: ENG-450 moved to 10 Dec vs. Client 05 Dec promise`) with `[1-Tap Ping Karan on WA]` | `[Stage Proactive Revised-ETA Email to Client]`.
- **Automated Test Contract (`test_jrn_62_pm_due_date_slip_triggers_proactive_sla_risk_card`):**
  - Assert Jira `due_date > loop.due_at_utc` promotes parent thread to `ACTION_QUEUE` without waiting for Friday's breach.

---

## `JRN-63`: `CRM` (`Salesforce / HubSpot / Zoho`) Deal-Stage VIP Elevation & Leak-Proof Activity Logging

- **Actors & Pre-State:**
  - `HubSpot / Zoho CRM` holds Account `Zentech Ltd` with open Deal `"Q4 Plant Automation — ₹55,00,000"` (`Stage = Contracting`, `Close Date = In 4 Days`).
- **Chronological Event Timeline:**
  1. A first-time legal contact `counsel@zentech.in` (`0` prior emails in `vault.db`) emails redlines on clause 9.
  2. During async enrichment, `CrmContextAdapter` matches `@zentech.in` to the closing `₹55L` CRM deal $\rightarrow$ **elevates priority immediately to `VIP / URGENT`** and renders the **CRM Context Strip** (`🏢 Zentech | ₹55L Deal Closing in 4d | Stage: Contracting`) on top of the Decision Card!
  3. After Owner approves & sends the reply, card offers optional **`[1-Tap Log Commitment Summary ("Agreed 2x indemnity cap") to CRM Deal]`**.
  4. **Hard Privacy Guard Branch:** On a `DEK_personal` (`HR/Health`) thread or a `Bcc:` thread (`is_bcc_recipient == 1`), CRM logging is **hard-disabled (`HTTP 422`)** so confidential personal or blind-copied emails can **never** leak into shared company CRM!
- **Automated Test Contract (`test_jrn_63_crm_deal_vip_elevation_and_personal_bcc_crm_block`):**
  - Assert new `@zentech.in` sender inherits CRM deal strip & high priority; assert `0` automatic CRM writes occur without Owner's tap; assert `DEK_personal` and `Bcc:` threads reject CRM activity export with `422`.

---

## `JRN-64`: Inbound Email with Shared `Google Drive / SharePoint` Link (`Live Extraction` vs. `403 Access Clarification`)

- **Chronological Event Timeline:**
  1. **Branch A (Permitted Cloud Link):** Client emails *"Hi Mahendra, updated our Q1 forecast quantities in this Google Sheet: `https://docs.google.com/spreadsheets/d/1AbC...`"*(zero MIME attachments!). `CloudLinkResolver` fetches sheet metadata & cell delta using Owner's `drive.readonly` OAuth token, stores encrypted summary in `mo2_attachment_vault(source_kind="GDRIVE")`, and grounds the Decision Card just like a physical `.xlsx` attachment!
  2. **Branch B (`HTTP 403` Sender Forgot to Share Link):** Client pastes a restricted SharePoint/Drive URL that returns `HTTP 403` for Owner's token. `ALG-06` **never attempts any bypass**—it classifies `CLOUD_LINK_NO_ACCESS` and stages a `1-Tap` polite reply: *"Hi <Name>, I don't have view access to the linked sheet yet—could you share access with `mahendra@apexindustrial.in` (or attach a PDF export)?"*
- **Automated Test Contract (`test_jrn_64_inbound_cloud_drive_link_extraction_and_403_access_request`):**
  - Assert permitted Drive link populates `mo2_attachment_vault` and grounds card; assert `403` Drive link stages access-request reply with `0` hallucinated numbers.

---

## `JRN-65`: Outbound Email Containing Unshared `Google Drive / OneDrive` URL — Pre-Send ACL Mismatch Guard

- **Chronological Event Timeline:**
  1. Owner dictates/pastes a Google Drive link (`https://drive.google.com/file/d/9XyZ...` — `"Apex_PumpZ_Datasheet.pdf"`, currently set to `Restricted: Internal Apex Industrial Only`) in a reply addressed to external client `claire@rosstech.de`.
  2. **`DraftSafetyVerifier` Gate 5 (`Link-ACL Check`):** Calls `Drive.permissions.list(fileId="9XyZ")` $\rightarrow$ detects `claire@rosstech.de` / `rosstech.de` has **no read access**!
  3. **Blocks Embarrassing Broken-Link Send:** Highlights warning banner before `[Approve & Send]`:
     - **`"⚠️ claire@rosstech.de cannot open 'Apex_PumpZ_Datasheet.pdf' (Internal-Only Link) — [Attach Exported PDF Copy Instead] | [Open Drive Sharing Settings] | [Send Link Anyway]"`** *(never silently opening company Drive permissions without explicit user action!)*.
- **Automated Test Contract (`test_jrn_65_outbound_unshared_drive_link_acl_warning`):**
  - Assert external draft containing an internal-only Drive URL sets `unshared_cloud_link_warning == True` and offers PDF-attachment alternative without mutating Drive ACLs automatically.

---

## `JRN-66`: `Confluence / Notion` SOP Grounding (`K1`), Bespoke Call Override Precedence (`G2 > K1`) & Stale-Wiki Guard

- **Actors & Pre-State:**
  - **Synced `Confluence` SOP (`K1`):** `"Standard Commercial Terms v4"` states: `(a)` *Standard Warranty = 18 months from dispatch*, `(b)` *Standard Payment Credit = 30 days net*.
  - **Bespoke Client Call (`G2` in `u_101/vault.db`):** On `24 Nov` call with `RossTech`, Owner explicitly agreed *`Payment Credit = 45 days net` for RossTech*.
- **Chronological Event Timeline:**
  1. RossTech Procurement emails: *"Please confirm warranty duration and payment credit days for our vendor master."*
  2. **Precedence Law Execution (`G1..G3 > K1`):**
     - `Warranty`: No bespoke override exists $\rightarrow$ grounds **`18 months from dispatch`** from `Confluence SOP v4` (`K1` badge).
     - `Payment Credit`: `G2` (`45 days net` call) overrides `K1` (`30 days net` SOP) $\rightarrow$ grounds **`45 days net`**, showing side-note `(Bespoke 24 Nov Call overrides 30d standard SOP)`.
  3. **Stale / Archived Wiki Branch:** If a Confluence page is marked `[ARCHIVED]` or `doc_updated_at_utc > 365 days ago`, card badges `[⚠️ SOP Page Unreviewed >12m — Confirm Before Citing]` instead of silently asserting stale policy.
- **Automated Test Contract (`test_jrn_66_k1_sop_grounding_bespoke_g2_override_and_staleness_guard`):**
  - Assert draft states `"18 months"` (`K1`) and `"45 days"` (`G2`, **not** `"30 days"`); assert `>365d` wiki chunk triggers staleness confirmation chip.

---

## `JRN-67`: Shared Knowledge-Base Departmental ACL Isolation (`Zero Cross-Department Policy Leak`)

- **Actors & Pre-State:**
  - `mo2_tenant_knowledge_chunks` holds two Confluence spaces: `(1)` `Engineering_Product_Specs` (`allowed_depts = ["*"]`) and `(2)` `HR_Executive_Comp_Bands` (`allowed_depts = ["HR", "BOARD"]`).
  - Sales Manager `Suresh` (`department = "SALES"` in `mo2_tenant_org_directory`) uses MailOrganizer and searches `"executive compensation band"` via Desktop Pane 3 and MCP `mail_search_hybrid_context`.
- **Chronological Event Timeline:**
  1. Pre-ranking SQL filter enforces `user.department ("SALES") IN allowed_depts_json` **before** decrypting or ranking any `mo2_tenant_knowledge_chunks` rows!
  2. `Suresh` receives **`0` hits** from `HR_Executive_Comp_Bands` (`100%` departmental ACL enforcement).
- **Automated Test Contract (`test_jrn_67_shared_knowledge_departmental_acl_isolation`):**
  - Assert `SALES` user receives `0` chunks from `HR/BOARD`-restricted knowledge spaces across both Tier-2 drafting and MCP search.

---

## `JRN-68`: External Connector `HTTP 503 / 429` Circuit-Breaker & Graceful Degraded Triage

- **Chronological Event Timeline:**
  1. Atlassian (`Jira` + `Confluence`) and `HubSpot` experience a regional cloud outage (`HTTP 503` / `429 Retry-After: 120`).
  2. After `5` consecutive timeouts (`3.5s` cap), per-provider circuit breakers trip `OPEN` for `60s`.
  3. **Zero Core Inbox Blockage:** Inbound Gmail, WhatsApp, and Call triage continues at full speed using `u_101/vault.db` (`G1–G3`) memory, displaying a subtle chip `[⚡ Jira/Confluence Temporarily Offline — Using Vault Memory]`, while any `1-Tap` Jira issue exports wait durably in `OutboxSynchronizer` and flush automatically once Atlassian recovers!
- **Automated Test Contract (`test_jrn_68_connector_circuit_breaker_never_blocks_core_inbox_triage`):**
  - Assert simulated `503` on Jira + CRM + Confluence adds `< 4s` bounded latency before tripping breaker `OPEN`, processes subsequent emails in `< 500ms` local vault time, and drains queued Jira outbox items upon recovery.
