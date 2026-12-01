# End-to-End Journeys — Module 01: Onboarding, Cross-Channel Deep Hydration, Identity Quarantine & Sovereign Vault Governance (`JRN-01` – `JRN-09`)

```text
Document ID          : E2E-JOURNEYS-MOD01-MAIL-ORGANIZER-V1
Version              : 1.2.1 (Aligned to d:\MailOrganizer_V2 & SHARED_01 v1.3 canonical enums/errors)
Date                 : 2026-12-01
Developer Specs      : d:\MailOrganizer_V2\DeveloperReady\
Workspace            : d:\MailOrganizer_V2
```

## Document Control & Revision History

| Version | Date | Summary of Changes |
| :--- | :--- | :--- |
| **`1.2.0`** | 2026-11-30 | Synchronized into the unified `e2e_journeys_v1.4/` print-ready suite with an A4-Portrait onboarding/identity decision flowchart and narrow print-friendly tables. |
| **`1.1.0`** | 2026-11-30 | Closed all 15 onboarding/hydration/identity/vault gaps and added `JRN-08` (`Mode A` Admin Org & Telemetry) and `JRN-09` (`Mode B` Audited Continuity Escrow Handover). |
| **`1.0.0`** | 2026-11-29 | Initial baseline `JRN-01`–`JRN-07` in `plan/e2e_journeys_v1.2/`. |

```mermaid
%%{init: {'theme': 'neutral', 'themeVariables': {'fontSize': '13px'}, 'flowchart': {'curve': 'linear', 'nodeSpacing': 26, 'rankSpacing': 32}}}%%
flowchart TB
    In["Inbound Sender Event\n(Ack <100ms, Queued)"] --> Known{"In 90d Vault?"}
    Known -->|"Yes"| Ready["Use Cohort-Bayesian Style\n& Vault Overlay"]
    Known -->|"No"| Deep["ALG-11 Async Join\n(Email + Phone + @firm)"]
    Deep --> Found{"Prior History?"}
    Found -->|"ENGAGED"| Ready
    Found -->|"DECLINED / 0 Hits"| Cold{"ALG-04 Cold Split"}
    Cold -->|"Customer RFQ / Govt"| Prio["ACTION_QUEUE\n(New Inquiry Badge)"]
    Cold -->|"Sales / SEO Pitch"| Screen["Daily Screener Digest\n(Sender or @domain Sweep)"]
```

---

## `JRN-01`: Day-0 Non-Blocking OAuth Cold-Start, Shared Org Overlay, Watermark Lock & Day-1 Loop Closure

- **Actors & Pre-State:**
  - **User (`Owner`):** `mahendra@apexindustrial.in` (plus Gmail `Send-As` alias `md@apexindustrial.in`), phone `+919820011111`, `tenant_id = "apex_pune"`, `user_id = 101`, `user_secret_salt = "salt_u101"`.
  - **Shared Tenant Store (`mo2_tenant_org_directory`):** Provisioned with company reporting lines (`Ramesh` Plant Head, `Meera` Accounts, `Priya` Procurement, `authority_cap_inr`, holiday calendar), or empty if unprovisioned.
  - **Mailbox Pre-State:** `180` `SENT` emails (including `95` quick 1-liners to a single courier vendor and `85` replies across `27` clients, officials, and staff) + `420` `INBOX` emails over 90 days + `24` Google Calendar events. Per-user vault `data/vaults/apex_pune/u_101/vault.db` does not exist yet.
- **Chronological Event Timeline:**
  1. **$T_0$ (`09:00:00.000` — Non-Blocking OAuth Link):** Owner taps Magic Link on WhatsApp $\rightarrow$ completes Google OAuth consent $\rightarrow$ `core_platform` `oauth_router.py` awaits `MailOrganizerApplication.on_account_linked(101, "google", details)`.
  2. **$T_0 + 0.038\text{s}$ (`< 50ms` Fast Return):** Plugin creates `u_101/vault.db`, generates wrapped `DEK_work` + `DEK_personal` (`Mode A` or `Mode B` per tenant policy), inserts `QueueJobKind.BOOTSTRAP` (`status="PENDING"`) into `mo2_enrichment_queue`, and returns immediately so the mobile browser renders `"Account Connected"` in `<100ms` (`0` HTTP timeout risk).
  3. **$T_0 + 0.4\text{s}$ (Watermark Lock & Alias Discovery):** `AsyncEnrichmentWorker` claims `BOOTSTRAP` job, records Gmail `profile.historyId = 984100` (`initial_history_id`), activates the **Bootstrap Watermark Lock** (holding any live poller notifications arriving at `historyId > 984100` in `PENDING_BOOTSTRAP_GATE`), and fetches `users.settings.sendAs.list` (`self_aliases = {"mahendra@apexindustrial.in", "md@apexindustrial.in"}` so `md@` is never treated as an external contact).
  4. **$T_0 + 2\text{s} \dots 36\text{s}$ (Stratified 90d Sampling & Dual-Layer Overlay):**
     - Streams `90d` `SENT` (`max=300`, stratified cap `<= 8` per recipient so the `95` courier 1-liners cannot skew global/client median length) + `INBOX` (`max=120` non-bulk) + `30d` Calendar events.
     - Merges read-only `mo2_tenant_org_directory` defaults with individual rapport, nicknames (`"Mahi"`, `"MG"`), and external contacts computed from `SENT` mail inside `u_101/vault.db`.
  5. **$T_0 + 38\text{s}$ (60-Second Day-0 Profile Confirm + Day-1 Open Promises Verify Card):**
     - Releases Watermark Lock, delta-syncs any emails that arrived at `historyId > 984100` cleanly once (`0` double-processing), and sends a 2-section WhatsApp/WebView onboarding card:
       - **Section A (60s Profile & Delegates Check):** `Current Title: Managing Director` | `Aliases: Mahi, MG` | `Owned Scopes: Architecture, CapEx > ₹1L` | `Key Delegates: Ramesh (Plant), Meera (Accounts), Priya (Procurement)` (`[Looks Right — Activate]` | `[Edit]`).
       - **Section B (5 Recent Open Promises — Offline Verification):** `3` owed *to* Owner + `2` owed *by* Owner from the past 14 days, each marked `PENDING_BOOT_CONFIRM` with `[Still Open — Track]` | `[Already Done Offline]`.
  6. **$T_0 + 3\text{m}$:** Owner marks 1 verbal-closed item `[Already Done Offline]`, keeps PO #771 `[Still Open — Track]`, taps `[Send Polite Chaser]` (`30s` undo), and when the vendor replies 1 hour later attaching `Dispatch_Receipt_771.pdf`, `loop_771` closes automatically (`COMMITTED -> FULFILLED`).
- **Mid-Journey Failure / Alternate Branches:**
  - **Branch A (Live Email Arrives at $T_0 + 12\text{s}$ Mid-Bootstrap):** Queued behind `initial_history_id = 984100` and triaged at $T_0 + 38.5\text{s}$ using the freshly learned persona profile (`0` unprofiled generic drafts, `0` duplicate cards).
  - **Branch B (Gmail `HTTP 429` at Message `120/300`):** Checkpoints encrypted page cursor in `mo2_enrichment_queue` and resumes with exponential backoff without re-fetching `1..120`.
  - **Branch C (OAuth Revoked Mid-Sync):** Sets telemetry `oauth_status = REAUTH_REQUIRED`, sends 1-tap reconnect link on WhatsApp, writes `0` partial plaintext bytes to disk.
- **Automated Test Contract (`test_jrn_01_nonblocking_cold_start_watermark_and_first_closure`):**
  - Assert `on_account_linked` latency `< 50ms`; assert `md@apexindustrial.in` is excluded from counterparty contacts; assert 95 courier 1-liners do not drag `CLIENT` median word count below `30` words; assert live mail arriving during bootstrap is processed exactly once after `bootstrap_completed_at`; assert item marked `[Already Done Offline]` transitions to `CLOSED_OFFLINE` with `0` chasers sent.

---

## `JRN-02`: Dormant Contact Re-Engagement (`>90d` Auditor) — Async Cross-Channel + `@firm` Join, Past-Disposition Gate & `1-Tap` Redacted Ask

- **Actors & Pre-State:**
  - **Owner:** `mahendra@apexindustrial.in` (`current_title = "Managing Director"` in `u_101/vault.db`; 2025 historical emails had old signature `"VP Operations"`).
  - **Dormant Firm (`Kulkarni & Associates CA`):** Partner `rkulkarni@kulkarnica.in` (`+919820055555`), last emailed **14 months ago** (`Sept 2025`, `0` emails in 90d window). In Gmail `2025` archive: 8-message thread `"FY25 Statutory Audit Closure"` (`"Respected Kulkarni Sir,"`, agreed fee `₹1,85,000`, `Signed_Engagement_FY25.pdf`).
  - **Recent Non-Email Touchpoint (`2 Weeks Ago`):** Recorded phone call (`call_710`) with `+919820055555` where CA Kulkarni mentioned *"My new audit manager Sneha (`sneha@kulkarnica.in`) will send the FY26 schedule soon."*
- **Chronological Event Timeline:**
  1. **$T_0$ (`10:15:00.000` — Fast Durable Ingress):** `rkulkarni@kulkarnica.in` (or associate `sneha@kulkarnica.in`, `Cc: rkulkarni@`) emails Subject `"FY26 Tax Audit Kickoff & Revised Fee ₹2,10,000"`: *"Dear Mahendra ji, sharing the FY26 schedule. Please confirm the revised fee of ₹2.10L and share the Q3 trial balance by Friday."* Poller/webhook writes encrypted event to `mo2_enrichment_queue(status="PENDING")` in `<60ms` (**gating Decision Card creation**).
  2. **$T_0 + 0.1\text{s} \dots 3.4\text{s}$ (`ALG-11` Async Cross-Channel + `@firm` Hydration):**
     - `CrossChannelDormantHydrator` executes a unified multi-handle lookup (bounded by `semaphore(3)` and `12s` timeout):
       1. **All-Time Gmail Bilateral Query:** `from:rkulkarni@kulkarnica.in OR to:rkulkarni@kulkarnica.in OR from:@kulkarnica.in OR to:@kulkarnica.in` (`maxResults=15`).
       2. **Omnichannel Vault Handle Join:** Matches `+919820055555` and `@kulkarnica.in` across `mo2_interaction_events` (`WHATSAPP`, `VOICE_CALL`, `MEETING_AUDIO`), immediately finding `call_710` from **2 weeks ago**!
       3. **Past `SENT` Disposition Verification:** Confirms Owner's Sept 2025 replies were `ENGAGED_CONSTRUCTIVE`, **not** `DECLINED_UNSUBSCRIBED`.
  3. **$T_0 + 3.6\text{s}$ (Need-to-Know Redacted `1-Tap` Ask Preparation — Zero Auto-Send):**
     - Promotes contact to `OFFICIAL` (bypassing cold screener), extracts baseline `FY25_AUDIT_FEE = ₹1,85,000` vs. proposed `₹2,10,000 (+13.5%)`, and maps `Q3 trial balance` (`O1`) to Accounts Head `Meera`.
     - **Hard `ARCH-12` Privacy & Confirmation Gate:** Does **NOT** auto-message Meera and **strips all audit fee numbers (`₹2.10L`, `₹1.85L`)** from the internal question!
     - Releases Decision Card (Stage 1) to Owner showing:
       - **Context Banner:** *"Kulkarni & Associates — Spoke on call 2 weeks ago; FY25 Audit closed Sept 2025 at ₹1,85,000."*
       - **1-Tap Redacted Staff Check (`O1`):** **`[Ask Meera on WA: "Will Q3 trial balance be ready by Friday for statutory audit?"]`** *(Editable preview; `0` fee details included).*
       - **Fee Decision (`O3`):** `[Accept ₹2,10,000 (+13.5%)]` | `[Counter ₹1,95,000 (Cite FY25 ₹1.85L)]` | `[Hold Until Meera Replies]`.
  4. **$T_0 + 5\text{m}$:** Owner taps `[Ask Meera on WA]` + pre-selects `[Counter ₹1,95,000]` $\rightarrow$ redacted WhatsApp question dispatches to Meera; thread moves to `AWAITING_INTERNAL_INPUT`.
  5. **$T_0 + 19\text{m}$:** Meera replies on WhatsApp: *"Yes Sir, ready by Thursday evening."* $\rightarrow$ Card flips to `READY_TO_SEND` with Owner-Voice reply blending **historical rapport** (`"Respected Kulkarni Sir,"` or `"Dear Sneha,"`) + **current 2026 designation** (`"Warm regards, Mahendra Gurav, Managing Director"` — zero stale `"VP Operations"`!) + Thursday trial-balance commitment.
- **Mid-Journey Failure / Alternate Branches:**
  - **Branch A (Old Spammer Rejected 2 Years Ago):** `sales@pushy-agency.io` emails; all-time `SENT` lookup finds 1 email from 2024 where Owner wrote *"Please remove me and stop emailing."* Disposition classifier tags `DECLINED_UNSUBSCRIBED` $\rightarrow$ **blocks** contact promotion and routes straight to `COLD_SOLICITATION` / `BULK_SWEEP`!
  - **Branch B (Gmail Archive Timeout `>12s`):** Card surfaces with explicit warning pill `[⚠️ Deep Archive Check Timed Out — Tap to Retry]` rather than dropping the webhook or inventing history.
- **Automated Test Contract (`test_jrn_02_async_cross_channel_firm_hydration_and_redacted_one_tap_ask`):**
  - Assert ingress returns `<100ms` and card waits for enrichment completion; assert `call_710` (2 weeks ago) prevents false `"14 months silent"` text; assert associate `sneha@kulkarnica.in` inherits firm `₹1,85,000` baseline while keeping `"Dear Sneha,"` greeting; assert `0` WhatsApp messages are sent to Meera before Owner's tap and Meera's prompt contains **`0` substrings of `"2,10,000"` or `"1,85,000"`**; assert `"VP Operations"` is absent from draft; assert rejected 2024 spammer is **not** whitelisted.

---

## `JRN-03`: 3-Signal Identity Continuity Quarantine (`True Job Move` vs. `Recycled Corporate SIM` vs. `Shared Desk Phone`)

- **Actors & Pre-State:**
  - **Stored Contact:** `Vikram Deshmukh`, `vikram@oldsteel.in`, verified mobile `+919822099999`, `organization = "OldSteel"`, `1` open credit-note dispute `loop_old_91` (`₹65,000` owed by `OldSteel`), informal rapport (`"Hi Vikram,"`).
- **Chronological Scenarios (`ALG-14` `Name x Handle x Org` Matrix):**
  1. **Scenario A — True Job Move (`Same Name + Same Personal Mobile + New Corporate Domain`):**
     - `vikram.deshmukh@maharashtrametals.co.in` emails a TMT bar quote with signature `+91 98220 99999` (or writes from mobile without signature: *"Hi Mahi, Vikram Deshmukh here—just joined Maharashtra Metals after leaving OldSteel"* -> `QUARANTINED_JOB_MOVE`).
     - **Strict Pre-Confirmation Quarantine:** Creates `AliasLinkStatus.QUARANTINED_JOB_MOVE` candidate. Before Owner confirms, staged draft uses safe neutral-professional register and injects **zero** private `OldSteel` history!
     - Card Banner: **`[🔗 Vikram Deshmukh (+91-9822099999) moved from OldSteel -> Maharashtra Metals? Confirm Job Move | Keep Separate]`**.
     - Owner taps `[Confirm Job Move]` $\rightarrow$ personal greeting/style (`"Hi Vikram,"`) links to `Maharashtra Metals`, while `loop_old_91` (`₹65,000` credit note) stays strictly bound to `Organization("OldSteel")` (`0` cross-company ledger contamination!).
  2. **Scenario B — Recycled Corporate SIM Collision (`Different Person Name + Same Phone Handle`):**
     - `+919822099999` was an `OldSteel` company SIM, and Vikram's replacement **`Deepak Patil`** emails from `deepak.patil@oldsteel.in` (or texts on WhatsApp from `+919822099999`) signing `"Regards, Deepak Patil, Area Sales Manager, OldSteel"`.
     - `ALG-14` detects **`Same E.164 (+919822099999) + Different Person Name ("Deepak Patil" != "Vikram Deshmukh")`** $\rightarrow$ triggers **`HANDLE_COLLISION`**!
     - **Quarantine Protection:** Never calls Deepak `"Vikram"` and never merges Deepak into Vikram's personal profile! Surfaces: **`[⚠️ Number +91-9822099999 was linked to Vikram Deshmukh, now signed by Deepak Patil (OldSteel): Reassign Number to Deepak & Mark Vikram Old Handle Historical | Shared Office Number]`**.
  3. **Scenario C — Shared Office Switchboard Rejection & Negative-Merge Memory:**
     - Two contacts share `+912026120000` (reception desk). Owner taps `[Shared Office Number — Keep Separate]` $\rightarrow$ writes permanent exclusion pair into **`mo2_identity_exclusions`**, guaranteeing the system **never prompts again**.
- **Automated Test Contract (`test_jrn_03_three_signal_continuity_quarantine_and_recycled_sim_guard`):**
  - Assert `0` historical `OldSteel` facts appear in pre-confirmation drafts; assert confirming Scenario A keeps `loop_old_91` attached to `OldSteel` only; assert Scenario B (`Deepak` on `+919822099999`) triggers `HANDLE_COLLISION` (`0` `"Hi Vikram"` greeting leak); assert Scenario C writes `mo2_identity_exclusions` and suppresses repeat banners.

---

## `JRN-04`: Clean-Slate Solo Founder (`0` History, `0` Staff) — `O1` Self-Reallocation & Cohort-Bayesian Style Shrinkage

- **Actors & Pre-State:**
  - **User:** Solo strategy consultant `ananya@advisory.in`, `0` prior emails, `0` rows in `mo2_tenant_org_directory` and `0` `STAFF` contacts (`is_solo_operator = True`).
- **Chronological Event Timeline:**
  1. Bootstrap completes cleanly with `0` messages, initializing cohort priors: `CLIENT` (`42` words, `"Warm regards,\nAnanya"`), `OFFICIAL` (`65` words, `"Sincerely,\nAnanya"`), `VENDOR` (`22` words, `"Thanks,\nAnanya"`).
  2. Enterprise client `ceo@finbank.in` (`CLIENT`) emails asking: `(a)` *"Can we shift the board workshop to 12 Dec?"* and `(b)` *"Have November travel expenses been reconciled?"* (normally an `O1` accounts-staff question).
  3. Because `is_solo_operator == True`, `GapAndOneTapChasePolicy` **reallocates `O1` cleanly** into an Owner checklist pill on the Decision Card (`Q2: Nov travel expenses reconciled? [Yes, Reconciled] | [Will Share Statement Tomorrow]`) with `0` failed staff-lookup errors.
  4. Over Days 2–4, Ananya sends `5` terse `14`-word replies (`"Thanks, Ananya"`) to courier/travel vendors (`VENDOR` cohort).
  5. **Cohort-Partitioned Bayesian Shrinkage ($w = n / (n + 5)$):**
     - Updates that travel vendor ($w = 5/10 = 0.50 \rightarrow \sim 18\text{w}$) and gently nudges the `VENDOR` cohort prior, while keeping **`CLIENT` (`ceo@finbank.in`) and `OFFICIAL` priors 100% isolated**!
     - Only after Ananya also edits `4` `CLIENT` replies down to `24` words with `"Best,\nAnanya"` does the `CLIENT` cohort smoothly converge (`DQ1 <= 0.12`).
- **Automated Test Contract (`test_jrn_04_solo_reallocation_and_cohort_bayesian_style_isolation`):**
  - Assert `0` `StaffChaseQueryRecord` attempts when roster is empty; assert 5 `14`-word `VENDOR` edits do **not** reduce `OFFICIAL` or `CLIENT` cohort target word count below `35` words; assert `CLIENT` cohort adapts once `CLIENT` edits accumulate.

---

## `JRN-05`: Two-Tier Cold Screener (`Urgent Customer RFQ Rescue` vs. `Cold Solicitation` + `@domain` Sweep & Spoof Guard)

- **Chronological Event Timeline:**
  1. **Track A — Urgent Business Opportunity from Unknown Sender (`PRIORITY_COLD_INBOUND`):**
     - `procurement@tatapower-solar.com` (`0` prior `SENT` history, `SPF=PASS`, `DKIM=PASS`) sends `"RFQ #TPS-904: Supply of 40 Precision Gearboxes — Bid Submission Tomorrow 5:00 PM"`.
     - Tier 0 + `ALG-11` confirm unknown human sender (`UNSCREENED`), **and** `ContrastiveMultiHeadClassifier` detects high-value inbound commercial inquiry (`PRIORITY_COLD_INBOUND`: specific RFQ number, engineering spec attachment, `0` mass-marketing footprint).
     - **Immediate Rescue:** Routes **directly into `ACTION_QUEUE`** (never buried in an evening screener!) with prominent badge `[🌟 New Inbound Inquiry — Unscreened Sender (SPF/DKIM Verified)]` + `[Allow @tatapower-solar.com & Draft Bid Reply]`.
  2. **Track B — Outbound Sales / SEO Solicitation (`COLD_SOLICITATION` + `@domain` Sweep):**
     - `rahul@growth-backlinks.io` sends *"Hi Mahendra, we can 10x your B2B leads in 30 days!"*
     - Routed silently (`0` daytime push!) into the **once-daily Screener Digest** with 3 actions: `[Allow Sender]` | `[Sweep rahul@]` | **`[Sweep Entire @growth-backlinks.io]`**.
     - Owner taps `[Sweep Entire @growth-backlinks.io]` $\rightarrow$ writes `DomainRule("@growth-backlinks.io", "BULK_SWEEP")`. Next week, rotating follow-ups from `neha@growth-backlinks.io` and `amit@growth-backlinks.io` are swept in `0.8ms` at Tier 0 (`0` LLM calls!).
  3. **Track C — Public Webmail Guard & Display-Name Spoof Alert:**
     - Cold sender `vendor.quotes99@gmail.com` arrives $\rightarrow$ `[Sweep Entire @gmail.com]` is **hard-disabled** (`PublicWebmailDomains`), allowing only per-address `[Sweep vendor.quotes99@gmail.com]`.
     - Hostile sender `"Mahendra Gurav <ceo-urgent@gmail.com>"` (display-name impersonation / mismatched `Reply-To`) surfaces a red **`[🛑 Display-Name / Reply-To Spoof Warning]`** banner.
- **Automated Test Contract (`test_jrn_05_two_tier_cold_screener_rfq_rescue_and_domain_sweep_guards`):**
  - Assert unknown `RFQ` email lands immediately in `ACTION_QUEUE` (`PRIORITY_COLD_INBOUND`); assert cold SEO pitch lands in daily Screener Digest (`0` immediate push); assert sweeping `@growth-backlinks.io` catches `neha@growth-backlinks.io` with `0` LLM calls; assert domain-wide sweep on `gmail.com` raises `ValidationError` / is disabled.

---

## `JRN-06`: Cross-Channel Homonym Isolation & Mandatory Outbound / Transcript `"Which Ramesh?"` Disambiguation

- **Actors & Pre-State:**
  - `Ramesh Kulkarni` (Internal Plant Head): `ramesh@apexindustrial.in`, `+919811100001` (`STAFF`).
  - `Ramesh Gupta` (External Transporter): `ramesh.g@fastfreight.in`, `+919822200002` (`VENDOR`).
- **Chronological Event Timeline:**
  1. **Inbound Exact Handle Isolation:** Call from `+919822200002` quoting `Pune Freight = ₹18,500` binds strictly via E.164 HMAC hash to `Ramesh Gupta (FastFreight)`, while email from `ramesh@apexindustrial.in` on `"Line-2 maintenance"` binds strictly to `Ramesh Kulkarni` (`0` cross-bleed).
  2. **Outbound Ambiguous Voice/Text Instruction (`ALG-15` Hard Gate):**
     - Owner sends a standalone WhatsApp voice note: *"Send Ramesh the revised Friday dispatch loading schedule."*
     - Both Plant Head Ramesh and Transporter Ramesh handle Friday dispatch loading (`disambiguation_confidence = 0.56 < 0.95`).
     - **Refuses to Guess:** `ContactAndContinuityResolver` pauses staging and replies with a 1-tap disambiguation prompt:
       - **`[Which Ramesh should receive the Friday loading schedule?]`**
       - `1. Ramesh Kulkarni (Internal — Plant Head, ramesh@apexindustrial.in)`
       - `2. Ramesh Gupta (External — FastFreight, ramesh.g@fastfreight.in)`
       - `3. Both (Separate Internal & External Notes)`
  3. **Speaker-Only Meeting Transcript Check:** Uploaded `MeetingExportEvent` has speaker label `"Ramesh: Will confirm crane availability by 4 PM"`. Resolver checks Calendar `attendee_emails` for that meeting; if `ramesh@apexindustrial.in` was the sole Ramesh invited, binds with `0.99` confidence; if neither/both attended, marks commitment `PENDING_CONTACT_DISAMBIGUATION` on the meeting summary card.
- **Automated Test Contract (`test_jrn_06_inbound_homonym_isolation_and_outbound_which_ramesh_gate`):**
  - Assert `0` cross-contaminated facts in `get_contact_360_dossier` for each Ramesh; assert ambiguous voice command *"Send Ramesh..."* stages `0` external drafts until Owner selects option `1`, `2`, or `3`.

---

## `JRN-07`: Physical Per-User `vault.db`, `100%` `AES-256-GCM` Disk Ciphertext & Ephemeral `:memory:` Search

- **Actors & Pre-State:**
  - Same tenant `apex_pune`: `User 101` (CEO Mahendra, `u_101/vault.db`, `DEK_101`) and `User 102` (CFO Sunita, `u_102/vault.db`, `DEK_102`).
- **Chronological Event Timeline:**
  1. `User 101` ingests a confidential board email (`Subject: "Series-B Term Sheet ₹45Cr Valuation"`, attachment `TermSheet.pdf`, commitment `"Counter investor liquidation preference"`, and dense/sparse embeddings).
  2. `User 102` ingests a confidential bank covenant call (`"HDFC Working Capital Limit ₹8Cr"`).
  3. **On-Disk Zero-Plaintext Verification:** Every column in `u_101/vault.db` containing text, subjects, names, handles (indexed via keyed `HMAC-SHA256`), facts, commitments, drafts, sparse weights, or `float32` embeddings is `AES-256-GCM` encrypted on disk. No on-disk `FTS5` table exists inside `vault.db`.
  4. **Active Session `:memory:` Search & Cross-User Isolation:** When `User 101` searches `"Term Sheet"` or `"45Cr"`, `ram_search_index.py` queries `User 101`'s private volatile `:memory:` `FTS5` + `NumPy` index in `1.8ms`. When `User 102` searches `"Term Sheet"` via UI or MCP `mail_search_hybrid_context`, `User 102`'s connection only ever opens `u_102/vault.db` + `ram_index_102` (`0` hits, physical file separation).
  5. **Idle Eviction:** After `30m` inactivity (or `on_shutdown()`), `ram_index_101` closes and zeroes in-memory buffers.
- **Automated Test Contract (`test_jrn_07_per_user_vault_zero_disk_plaintext_and_ram_fts_isolation`):**
  - Read raw file bytes of `data/vaults/apex_pune/u_101/vault.db` directly from disk and assert **`0` byte matches** (UTF-8 and UTF-16, case-insensitive) for `"Series-B"`, `"Term Sheet"`, `"45Cr"`, `"liquidation"`, or `"Mahendra"`; assert `User 101` hybrid search returns the thread in `< 10ms` while active; assert `User 102` receives `0` results.

---

## `JRN-08`: Tenant Admin Shared Org Provisioning & Zero-Plaintext Health/ROI Console (`Mode A: STRICT_ZERO_KNOWLEDGE`)

- **Actors & Pre-State:**
  - **Tenant:** `apex_pune` configured in **`MODE_A_STRICT_ZERO_KNOWLEDGE`** (`wrapped_dek_work_escrow = NULL` across all user vaults).
  - **Admin (`User 900`):** IT / Operations Admin holding `mail:admin:telemetry_read` and `mail:admin:org_provision` (`0` `mail:inbox:read`, no personal mailbox linked, no access to any `user_secret_salt`).
- **Chronological Event Timeline:**
  1. **Tier 2 — External Common Org Context Upload:** Admin uploads `Apex_Org_Roster_2026.csv` (`50` employees: `email`, `E.164 phone`, `role`, `department`, `reports_to_email`, `authority_cap_inr`, `backup_email`) + `Holiday_And_Leave_Schedule.csv` (`Ramesh on leave 27 Nov–01 Dec`, `Diwali / Gudhi Padwa`).
  2. **Individual Overlay Precedence:** Next triage cycle for `User 101` and `User 102` automatically inherits the company hierarchy, authority caps, and leave windows from `mo2_tenant_org_directory`, **while preserving** `User 101`'s personal contact nickname (`"Mahi"`, custom VIP client tags) inside `u_101/vault.db`!
  3. **Tier 1 — Zero-Plaintext Operational Dashboard:** Admin opens `/admin/apps/mail-organizer/admin-console` and inspects all 50 seats:
     - Sees `User 101`: `OAuth = LINKED`, `WA Coex = LINKED`, `Action Queue = 3`, `Overdue Commitments = 1`, `7d LLM Cost = $0.84`, `Median DQ1 = 0.09`.
     - Sees `User 104`: `OAuth = TOKEN_EXPIRED (Poller Stalled 4h)` $\rightarrow$ Admin clicks **`[Send 1-Tap Re-Auth Link on WhatsApp]`**, restoring `User 104`'s sync.
     - **Hard Privacy Check:** Admin attempts to inspect `User 101`'s open commitments or invoke continuity unwrap $\rightarrow$ `Mode A` rejects with `PrivacyScopeSealedError` (`HTTP 403`, `0%` subjects, sender names, commitment titles, or bodies ever visible).
- **Automated Test Contract (`test_jrn_08_admin_shared_org_provisioning_and_mode_a_zero_knowledge_telemetry`):**
  - Assert CSV upload populates `mo2_tenant_org_directory` and enforces `authority_cap_inr` for `User 101` without overwriting `User 101`'s private vault overrides; assert Admin Console HTML/JSON exposes integer counts and health status while containing `0` private strings; assert continuity handover API returns `HTTP 403` (`PrivacyScopeSealedError`) under `Mode A`.

---

## `JRN-09`: `Mode B: AUDITED_CONTINUITY_ESCROW` — Break-Glass Work-Commitment Handover with Sealed `DEK_personal`

- **Actors & Pre-State:**
  - **Tenant:** `apex_enterprise` configured in **`MODE_B_AUDITED_CONTINUITY_ESCROW`** (disclosed via explicit banner when Employee `Priya [User 105]` linked her company seat `priya@apexindustrial.in`).
  - **Inside `u_105/vault.db`:**
    - `6` open **`WORK`-scoped** procurement commitments (`loop_w1..w6`, e.g., `"Finalize RossTech gasket PO #992 by Friday"`) encrypted under **`DEK_work`** (wrapped both for Priya's runtime `KEK_105` *and* `RSA-OAEP-4096(TenantEscrowPubKey, DEK_work)`).
    - `2` **`PERSONAL`-scoped** threads (`"Ruby Hall Blood Test Report"`, `"Confidential HR Compensation Grievance"`) encrypted strictly under **`DEK_personal`** (`wrapped_dek_escrow = NULL` — **never** escrowed!).
- **Chronological Event Timeline:**
  1. Priya is hospitalized on emergency leave (`HR Ticket #HR-204`). Vendors are chasing urgent Friday deliveries.
  2. Tenant Admin (`User 900`, holding `mail:admin:continuity_handover`) opens Tier-3 Continuity Handover Console and submits:
     - `target_user_id = 105`, `reason_code = "EXTENDED_MEDICAL_LEAVE"`, `ticket_reference = "HR-204"`, `backup_assignee_email = "suresh@apexindustrial.in"`.
  3. **Mandatory Governance & Transparency Sequence:**
     - **Step 1 (Immutable Audit):** Appends SHA-256 hash-chained `BREAK_GLASS_CONTINUITY_UNWRAP` event via `AuditEngine.record_event` (`actor=900, target=105, reason=EXTENDED_MEDICAL_LEAVE, ticket=HR-204`).
     - **Step 2 (Employee Transparency Alert):** Immediately dispatches Email + WhatsApp transparency notice to `Priya` and `Tenant Owner`: *"Admin initiated Continuity Handover (Ref: HR-204) to reassign 6 open WORK commitments to Suresh. Personal/HR/Health items remain encrypted and inaccessible."*
     - **Step 3 (`DEK_work`-Only Scoped Unwrap):** Uses `TenantEscrowPrivKey` to unwrap **`DEK_work` only** (`24h` bounded lease), displaying the `6` open `WORK` commitments for 1-tap reassignment to `Suresh` (`u_106/vault.db`).
     - **Step 4 (Cryptographic `DEK_personal` Seal):** Because `DEK_personal` has no escrow wrap, `"Ruby Hall Blood Test Report"` and `"Confidential HR Compensation Grievance"` remain **mathematically undecryptable** even during break-glass handover!
- **Automated Test Contract (`test_jrn_09_mode_b_break_glass_handover_audits_and_keeps_personal_sealed`):**
  - Assert handover fails with `HTTP 422` (`InvalidHandoverPayloadError`) without `reason_code` + `ticket_reference` + `backup_assignee_email`, and fails with `HTTP 403` without `mail:admin:continuity_handover` entitlement; assert `AuditEngine` contains immutable `BREAK_GLASS_CONTINUITY_UNWRAP` record and Priya receives transparency alert atomically with unwrap; assert all `6` `WORK` commitments decrypt and reassign cleanly while decrypting the `2` `PERSONAL` rows raises `PrivacyScopeSealedError` / `VaultIntegrityOrTamperError` (`0` personal bytes exposed).
