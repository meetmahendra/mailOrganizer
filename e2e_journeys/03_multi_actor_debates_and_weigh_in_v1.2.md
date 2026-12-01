# End-to-End Journeys — Module 03: Multi-Actor Debates, `Bcc:` Safety, Mid-Thread Loop-In & `To`/`Cc` Weigh-In (`JRN-17` – `JRN-24`)

```text
Document ID          : E2E-JOURNEYS-MOD03-MAIL-ORGANIZER-V1
Version              : 1.2.1 (Aligned to d:\MailOrganizer_V2 & SHARED_01 v1.3 canonical enums/errors)
Date                 : 2026-12-01
Developer Specs      : d:\MailOrganizer_V2\DeveloperReady\
Workspace            : d:\MailOrganizer_V2
```

## Document Control & Revision History

| Version | Date | Summary of Changes |
| :--- | :--- | :--- |
| **`1.2.0`** | 2026-11-30 | Closed all Module 03 hidden assumptions, added `JRN-21` (`Bcc:` Leak Lock), and formatted for A4 printing:<br>• **`JRN-17` Late Loop-In Quoted-Chain Recovery (`QUOTED_UNVERIFIED`):** When user is looped into `Cc:` on Turn 8, `QuoteChainSegmenter` recovers Turns 1–7 from nested `On ... wrote:` blocks as `QUOTED_UNVERIFIED` stances while `ALG-01` still strips quotes for style/intent purity.<br>• **`JRN-18` Live Card-Open Call Resolution Check:** Re-evaluates `SituationNode` on `GET /mail/triage/{token}` so an email deadlock settled on a later phone call shows `"✅ Resolved on Call"` instead of stale tie-breaker buttons.<br>• **`JRN-20` External Technical vs. Commercial Authority Split:** Prevents a client's junior engineer email from mutating commercial PO/liability facts.<br>• **`JRN-21` (NEW) Secret `Bcc:` Blind-Copy Protection:** Hard-disables `[Reply-All]` and external `[Reply]` whenever `user_aliases ∉ (To ∪ Cc)`. |
| **`1.1.0`** | 2026-11-30 | Aligned with Shared Org Directory $\oplus$ Vault authority caps, `:memory:` `FTS5`, and `1-Tap` colleague alerts. |
| **`1.0.0`** | 2026-11-29 | Initial baseline `JRN-15`–`JRN-21` in `plan/e2e_journeys_v1.2/`. |

```mermaid
%%{init: {'theme': 'neutral', 'themeVariables': {'fontSize': '13px'}, 'flowchart': {'curve': 'linear', 'nodeSpacing': 26, 'rankSpacing': 32}}}%%
flowchart TB
    Grp["Multi-Actor Inbound Mail"] --> Bcc{"User in To or Cc?"}
    Bcc -->|"No (Secret Bcc)"| Lock["Hard-Disable Reply-All!\nAllow Private Sender Note Only"]
    Bcc -->|"Yes (To or Cc)"| Hist{"First Time Seeing\nNested Thread?"}
    Hist -->|"Yes (Looped In Late)"| ParseQ["Recover Prior Turns\nas QUOTED_UNVERIFIED"]
    Hist -->|"No"| Direct["Append DIRECT Stance"]
    ParseQ & Direct --> Eval["ALG-10 Check W1..W5 +\nLive Call-Resolution Check"]
```

---

## `JRN-17`: `Cc:` Thread Encroaching on User's Owned Domain (`W1` Weigh-In — From Turn 1 OR Looped In on Turn 8)

- **Actors & Pre-State:**
  - **User (`Mahendra`):** VP Engineering & Architecture; `owned_domains = ["Production Architecture", "CapEx > 1L", "Vendor Exclusivity"]`.
  - **Peers/Team:** `Karan` (DevOps Lead), `Priya` (Product Manager), `Amit` (QA Lead).
- **Chronological Event Timeline:**
  1. **$T_0$ (`11:00`):** `Karan` sends `To: priya@, amit@`, `Cc: mahendra@` (zero `"@Mahendra"` or `"@Mahi"` in text): *"Latency spiked on billing DB — I suggest switching primary failover to single-zone RDS tonight."* (`OPINION_PROPOSAL` -> stays in `BRIEFING_WAITING`).
  2. **$T_0 + 45\text{m}$ (`11:45`):** `Amit` replies-all: *"Attached is yesterday's p99 latency CSV."* (`MERE_INFORMATION` -> zero false task).
  3. **$T_0 + 90\text{m}$ (`12:30`):** `Priya` replies-all: *"Sounds good Karan. Unless anyone has objections by 4:00 PM today, let's execute the single-zone switch at 6:00 PM."*
  4. **Alternate Real-World Branch — Added to `Cc:` Late on Turn 8:** Suppose Karan, Amit, and Priya debated Turns 1–7 *without* `mahendra@` on `Cc:`, and Priya only **added `Cc: mahendra@` on Turn 8**! Because `thread_id` is new to `u_101/vault.db`, `ALG-01` Path B (`QuoteChainSegmenter`) parses the nested `On ... wrote:` blocks into chronological `HistoricalStanceSegment`s (`provenance = QUOTED_UNVERIFIED`) so Mahendra still gets the complete debate arc rather than a context-stripped top reply!
- **Internal Pipeline & UX:**
  - Fires **`W1` Owned-Domain Lock-In Trigger** (`"Production Architecture"` + `16:00` silence-is-consent deadline) $\rightarrow$ promotes to **`ACTION_QUEUE`** (`WEIGH_IN_TIEBREAK`), displaying the Chronological Stance Strip (marking any recovered prior quotes with `[Quoted History]`) + `[Approve with Guardrails]` | `[Hold / Veto Single-Zone Switch]` | `[Speak Custom View]`.
- **Automated Test Contract (`test_jrn_17_cc_domain_weigh_in_and_late_loop_in_quote_recovery`):**
  - Assert Turn-1/2 stay in `BRIEFING_WAITING` and Turn-3 promotes to `ACTION_QUEUE`; assert in the Turn-8 late-`Cc:` branch, nested `On ... wrote:` stances are recovered with `provenance == "QUOTED_UNVERIFIED"` while `0` quoted sentences pollute style exemplars.

---

## `JRN-18`: Multi-Actor Peer Deadlock (`W2` Tie-Breaker) & Offline Call Resolution Re-Check

- **Actors & Pre-State:**
  - **User (`Mahendra`):** Business Unit Head (`Cc:`). **Peers:** `Suresh` (Sales Head) and `Nandini` (Legal Counsel).
- **Chronological Event Timeline:**
  1. **$10:10$:** `Suresh` emails `To: Nandini, Cc: Mahendra`: *"Client Zentech wants unlimited indemnity on the ₹40L deal — we should accept to close Q3."* (`OPINION_PROPOSAL`).
  2. **$11:20$:** `Nandini` replies-all: *"Rejecting unlimited indemnity—policy caps liability at 1x (`₹40L`)."* (`OBJECTION`).
  3. **$14:05$:** `Suresh` replies-all: *"Zentech will walk away at 1x — we must offer 3x (`₹1.2Cr`) today."* (`Round 2` unresolved deadlock -> `sit_zentech_indemnity.status = CONTESTED`, `0` `AUTHORITATIVE_DECISION` facts written, fires **`W2` Tie-Breaker Card**).
  4. **Offline Call Resolution Branch (`14:35` Call Before `15:15` Card Open):** At `14:35`, Mahendra, Suresh, and Nandini jump on a quick 5-minute call (`call_915`) agreeing `2x Cap (₹80L)`. When Mahendra opens the `14:05` email card at `15:15`, live `SituationNode` re-evaluation detects `call_915` (`14:35 > 14:05`) and renders: **`"✅ Deadlock Resolved on 2:35 PM Call (Agreed 2x Cap ₹80L) — [Stage Confirmation Reply-All] | [Archive]"`** instead of asking him to decide twice!
- **Automated Test Contract (`test_jrn_18_peer_deadlock_and_live_offline_call_resolution`):**
  - Assert `0` `AUTHORITATIVE_DECISION` facts exist at `14:05`; assert ingesting `call_915` (`14:35`) updates live card state at `15:15` to resolved without duplicate tie-breaker prompts.

---

## `JRN-19`: Group Thread Statement Contradicting User's Private Call/WhatsApp Memory (`W4` Rescue)

- **Actors & Pre-State:**
  - Yesterday at `17:30`, Owner had a recorded 1:1 phone call (`call_902`) with Vendor Director `Vikram` locking `TMT Steel = ₹4,200/ton` (`AUTHORITATIVE_DECISION`). Internal buyer `Priya` was **not** on that call.
- **Chronological Event Timeline:**
  1. Today at `10:30`, `Priya` emails `To: accounts@steelcorp.com, Cc: mahendra@`: *"Hi Team, preparing PO #884 at your earlier emailed rate of ₹4,500/ton for 100 tons (`₹4.50L`)."*
  2. `ALG-10` detects **`₹30,000` overpayment leak (`W4` Private Memory Contradiction)** and promotes immediately to `ACTION_QUEUE` (`IMMEDIATE`) with `1-Tap` confirmed options:
     - **`[1-Tap Alert Priya Privately on WA: "Hold PO #884 — Vikram locked ₹4,200/ton on yesterday's call"]`**
     - **`[Stage Reply-All Correcting Rate to ₹4,200/ton]`**
- **Automated Test Contract (`test_jrn_19_group_claim_contradicting_private_call_memory`):**
  - Assert `W4` fires immediately even though Owner was only in `Cc:`; assert `0` automatic WhatsApp messages fire before Owner's tap.

---

## `JRN-20`: Internal Junior (`W3`) & External Non-Commercial Counterparty Authority Guard

- **Actors & Pre-State:**
  - **Internal Junior:** `Rohit` (`authority_cap_inr = 0`, `can_commit_external_deadlines = False` via Shared Org Directory $\oplus$ Vault).
  - **External Counterparty Split (`RossTech`):** `lukas@rosstech.de` (`CAD Engineer — Technical Role`) vs. `procurement@rosstech.de` (`Commercial Buyer`).
- **Chronological Event Timeline:**
  1. **Internal Guard (`W3`):** Client asks *"Can you absorb ₹1.4L air-freight?"*; `Rohit` replies-all *"Sure, we will cover it."* $\rightarrow$ `ALG-10` blocks `AUTHORITATIVE_DECISION`, marks `UNAUTHORIZED_PENDING_RATIFICATION`, and escalates `W3` card to Owner.
  2. **External Role Guard:** On an active `₹18L` custom tooling quote, external engineer `lukas@rosstech.de` emails *"CAD dimensions look good, go ahead and start cutting steel today (we'll revise payment to 90 days net)."* `ALG-10` recognizes `"TECHNICAL_ONLY"` external role $\rightarrow$ records CAD technical sign-off, **blocks** mutating payment terms to `90 days` or starting un-PO'd manufacture (`UNAUTHORIZED_PENDING_RATIFICATION`), and badges: **`"⚠️ Technical approval from Lukas (Engineer) — Formal PO & 90-day payment shift not yet confirmed by RossTech Procurement"`**.
- **Automated Test Contract (`test_jrn_20_internal_and_external_non_commercial_authority_guards`):**
  - Assert neither Rohit's `₹1.4L` promise nor Lukas's `90-day` commercial term becomes `AUTHORITATIVE` (`AUTHORITATIVE_DECISION`) without commercial sign-off / Owner ratification.

---

## `JRN-21`: Secret `Bcc:` Blind-Copy Protection (`Catastrophic Reply-All Leak Lock`)

- **Actors & Pre-State:**
  - Co-founder / CFO `sunita@apexindustrial.in` sends a firm warning email `To: legal@disputedvendor.com`, `Cc: accounts@apexindustrial.in`, and secretly puts **`Bcc: mahendra@apexindustrial.in`** (`Delivered-To: mahendra@apexindustrial.in`, while neither `mahendra@` nor `md@` appears in `To:` or `Cc:`).
- **Chronological Event Timeline:**
  1. Tier 0 (`ALG-04`) inspects `To` and `Cc` headers against `self_aliases` $\rightarrow$ sets **`mo2_threads.is_bcc_recipient = True`**!
  2. Even though the email touches Mahendra's executive scope, **all surfaces (Mobile Card, Desktop Pane 4, WhatsApp, and MCP `mail_stage_guided_reply`) hard-lock external reply paths**:
     - Prominent Banner: **`🕵️ SECRET BCC COPY — You are blind-copied on this thread. Reply-All is disabled to protect confidentiality.`**
     - `[Reply-All]` and `[Reply to DisputedVendor]` buttons are **completely removed / rejected with `HTTP 422 BccReplyLeakBlockedError`** at the API layer!
     - Only safe internal actions appear: **`[Reply Privately to Sender Only (Sunita)]`** | **`[Discuss with Sunita on WA]`** | **`[Keep as Briefing]`**.
- **Automated Test Contract (`test_jrn_21_secret_bcc_hard_disables_reply_all_across_ui_and_api`):**
  - Assert `is_bcc_recipient == True`; assert UI payload exposes `allow_reply_all == False`; assert POSTing a draft addressed to `legal@disputedvendor.com` on that `thread_id` fails closed with `HTTP 422` (`BccReplyLeakBlockedError`).

---

## `JRN-22`: Buried `@Nickname` Tasking Followed by 10-Person `"Thank You"` Storm

- **Chronological Event Timeline:**
  1. Operations Director sends 12-recipient email (`To: all-leads@`, `Cc: mahendra@`); Paragraph 3 says: *"Also @Mahi, please sign off the DR drill window by 3 PM."*
  2. Tier 1 (`ALG-04`) injects `known_aliases = ["Mahi", "MG"]`, promoting to `PRIMARY` (`ACTION_QUEUE`).
  3. Owner approves the DR window at `11:15` (`workflow_state -> RESOLVED`).
  4. Between `11:20` and `15:00`, 9 recipients reply-all `"Thanks!"`, `"Noted"`, `"Great job team"` $\rightarrow$ kept muted in `BRIEFING_WAITING` (`0` queue re-entries).
  5. **Exception (`15:30`):** Recipient #10 writes *"Wait @Mahi, Sunday 2 AM clashes with SAP patching—can we shift to 4 AM?"* $\rightarrow$ immediately re-opens `ACTION_QUEUE`!
- **Automated Test Contract (`test_jrn_22_buried_alias_and_reply_all_storm_muting`):**
  - Assert Message #1 enters `ACTION_QUEUE`; assert Messages #2–#10 generate `0` `ACTION_QUEUE` re-entries; assert Message #11 re-opens `ACTION_QUEUE`.

---

## `JRN-23`: Pure Information Sharing vs. Actionable Proposal Discrimination (`MERE_INFORMATION`)

- **Chronological Event Timeline:**
  1. Industry analyst / internal BI bot shares `"Monthly Steel Index Report — Nov 2026 (TMT avg ₹4,380/ton)"` (`To: team@`).
  2. `ALG-10` classifies `epistemic_mode = MERE_INFORMATION` $\rightarrow$ encrypts in `u_101/vault.db`, indexes in volatile `:memory:` `FTS5`/Vector store for future retrieval, places in `BRIEFING_WAITING`, and modifies **0** `mo2_temporal_facts` contract rates and **0** `mo2_commitments`.
- **Automated Test Contract (`test_jrn_23_mere_information_never_mutates_contract_facts`):**
  - Assert active vendor `TemporalFact` (`₹4,200/ton`) is unchanged after market report ingestion; assert `0` commitments created.

---

## `JRN-24`: Late Out-of-Order Call Upload vs. Newer Written Amendment (`Strict Valid-Time Ordering`)

- **Chronological Event Timeline:**
  1. **`10:00 AM` (Real World):** Owner & Client discuss `Delivery = 10 Dec` on a cellular call (phone offline on factory floor).
  2. **`02:00 PM` (Real World & System):** Client sends formal email amendment: *"Per board request, pushing delivery to 18 Dec — confirmed."* (`valid_from_utc = 14:00`, `DELIVERY = 18 Dec`).
  3. **`05:30 PM` (System Sync):** Phone reconnects and uploads the `10:00 AM` call (`RecordedCallEvent.timestamp_iso = 10:00 AM`).
  4. `BiTemporalFactEngine` (`ALG-05`) sees `10:00 < 14:00` $\rightarrow$ inserts `10 Dec` as an already-superseded historical edge (`valid_until = 14:00`), keeping `18 Dec` intact as active truth!
- **Automated Test Contract (`test_jrn_24_late_call_upload_respects_valid_time_over_arrival_time`):**
  - Assert active `TemporalFact` remains `"18 Dec"`; assert `10 Dec` exists in historical audit timeline with `valid_until_utc == 14:00`.
