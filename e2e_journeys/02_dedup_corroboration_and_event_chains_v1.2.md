# End-to-End Journeys — Module 02: Multi-Sender Corroboration, Repeat-Order Guards & Confirmed Event-Chain Lineage (`JRN-10` – `JRN-16`)

```text
Document ID          : E2E-JOURNEYS-MOD02-MAIL-ORGANIZER-V1
Version              : 1.2.1 (Aligned to d:\MailOrganizer_V2 & SHARED_01 v1.3 canonical enums)
Date                 : 2026-12-01
Developer Specs      : d:\MailOrganizer_V2\DeveloperReady\
Workspace            : d:\MailOrganizer_V2
```

## Document Control & Revision History

| Version | Date | Summary of Changes |
| :--- | :--- | :--- |
| **`1.2.0`** | 2026-11-30 | Closed all Module 02 hidden assumptions and formatted for A4 printing:<br>• **`JRN-10` Repeat-Order & `Fwd:` Guards:** Requires exact Hard ID (`PO/Batch/Vehicle`) **or** matching qty + `±24h` window before merging as `CORROBORATES_EXISTING` (preventing a 2nd weekly order from being silently swallowed!), and fingerprints root messages so forwarded copies (`Fwd:`) link as `FORWARDED_COPY` (`+0` false independent corroboration).<br>• **`JRN-12` & `JRN-13` Revocation Authority & Partial Keep/Cancel (`PENDING_REVOCATION_CONFIRM`):** Verifies actor authority to cancel an event and puts child commitments into `PENDING_REVOCATION_CONFIRM` with **1-tap per-task keep/cancel checkboxes** (e.g., cancel hotel pickup while keeping calibration PDF open) rather than silently auto-cancelling tasks in the vault. |
| **`1.1.0`** | 2026-11-30 | Aligned with `<100ms` async enrichment queue, `1-Tap` redacted QA ask, and encrypted `vault.db`. |
| **`1.0.0`** | 2026-11-29 | Initial baseline `JRN-08`–`JRN-14` in `plan/e2e_journeys_v1.2/`. |

```mermaid
%%{init: {'theme': 'neutral', 'themeVariables': {'fontSize': '13px'}, 'flowchart': {'curve': 'linear', 'nodeSpacing': 26, 'rankSpacing': 32}}}%%
flowchart TB
    Ev["Incoming Event\n(Email / WA / Call)"] --> Root{"Pure Fwd: Copy?"}
    Root -->|"Yes (Same Root Hash)"| Fwd["Link as FORWARDED_COPY\n(+0 Corroboration Count)"]
    Root -->|"No (Independent)"| Match{"Matches Active Situation?"}
    Match -->|"Exact PO/Batch/Truck ID\nor Same Qty ±24h"| Corr["CORROBORATES_EXISTING\n(+1 Verified Source)"]
    Match -->|"Same Item, Different Day\n& No Shared Hard ID"| AskDup["Prompt 1-Tap Pill:\nSame Shipment vs Separate Order"]
    Match -->|"Revocation Claim"| Rev["Check Actor Authority +\nSet Tasks PENDING_REVOCATION_CONFIRM\n(Per-Task Keep/Cancel Boxes)"]
```

---

## `JRN-10`: Multi-Sender & WhatsApp Corroboration (`Zero Shared Thread ID`) + Repeat-Order & `Fwd:` Guards

- **Actors & Pre-State:**
  - **Active Commitment (`loop_401` in `u_101/vault.db`):** `Vendor BharatForge` owes delivery of `500 units Batch #B-92 Die Castings` by `28 Nov 18:00` (`COMMITTED`, `OWED_TO_ME`, `DEK_work`).
- **Chronological Event Timeline:**
  1. **$T_0$ (`14:05` — Email #1):** `dispatch@bharatforge.in` sends `thread_A` (`Subject: "Gate Pass GP-8812"`): *"Consignment for Batch B-92 (500 pcs) left Chakan plant via truck MH14-HG-4410."*
  2. **$T_0 + 7\text{m}$ (`14:12` — WhatsApp 1:1):** Transporter `Santosh (+919823055555)` texts Owner: *"B92 maal nikal gaya MH14HG4410 se, sham 6 baje pahunchega."*
  3. **$T_0 + 15\text{m}$ (`14:20` — Colleague `Fwd:` Copy):** Internal buyer `Priya` forwards Email #1 (`"Fwd: Gate Pass GP-8812 — FYI Mahi"`).
  4. **$T_0 + 22\text{m}$ (`14:27` — Email #2):** Account Manager `neha@bharatforge.in` sends a separate `thread_B` (`Subject: "Update on your die-casting order"`): *"Hi Mahendra, pleased to inform you Batch #B-92 has been dispatched today and will reach by 6 PM."*
- **Internal Pipeline & Vault Transitions:**
  - Email #1 creates encrypted `SituationNode(sit_b92_delivery)` (`independent_corroboration_count = 1`), transitions `loop_401` to `IN_TRANSIT`, and queues **1** briefing update.
  - Santosh's WhatsApp shares hard IDs `B-92` + `MH14-HG-4410` $\rightarrow$ `CORROBORATES_EXISTING` (`independent_corroboration_count = 2`, `ETA = 18:00`, `0` duplicate cards).
  - **Forwarded-Copy Root-Hash Guard:** `ClaimFingerprintBuilder` hashes the innermost forwarded root (`GP-8812`) on Priya's `Fwd:`, links it as `FORWARDED_COPY`, suppresses a duplicate card, and **does NOT inflate** `independent_corroboration_count` (`stays 2`).
  - Neha's independent Email #2 (`thread_B`) matches `B-92` $\rightarrow$ `CORROBORATES_EXISTING` (`independent_corroboration_count = 3`).
- **Mid-Journey Alternate Branch — Repeat Weekly Shipment Without Hard ID (`Anti-Swallow Guard`):**
  - Two days later (`30 Nov`), `Santosh` texts *"500 die castings nikal gaya Pune ke liye"* with **no Batch/PO/Truck ID** (`>24h` outside `28 Nov` window). Instead of silently swallowing Shipment #2 into `sit_b92_delivery`, `ALG-09` flags `AMBIGUOUS_DUPLICATE_OR_NEW` and surfaces a 1-tap pill: **`[Separate New Shipment (30 Nov) | Late Update on 28 Nov Batch #B-92]`**!
- **Automated Test Contract (`test_jrn_10_corroboration_fwd_root_hash_and_repeat_shipment_guard`):**
  - Assert `sit_b92_delivery.independent_corroboration_count == 3` (Priya's `Fwd:` counted as `FORWARDED_COPY`, `+0`); assert `1` consolidated card is shown for `28 Nov`; assert `30 Nov` ID-less repeat shipment is **never** silently merged.

---

## `JRN-11`: Additive Scope Extension Across Separate Emails (`ADDITIVE_EXTENSION` + `1-Tap` Redacted Check)

- **Actors & Pre-State:**
  - **Active `SituationNode` (`sit_dec4_audit`):** `"Client RossTech Plant-1 Quality Audit on 4 Dec"`, with 2 open commitments: `loop_1` (`"Prepare welding calibration logs"`, assigned to `Ramesh`) and `loop_2` (`"Book RossTech hotel pickup"`, assigned to `Admin`).
- **Chronological Event Timeline:**
  1. **$T_0 + 2\text{d}$:** RossTech's Packaging Lead `kiran@rosstech.de` sends a **brand-new** email (`thread_new`, Subject: `"Packaging Drop-Test Check during Pune Visit"`): *"Hi Mahendra, while our team is at your facility on 4 Dec (under our €180k annual supply review), we also need to witness a 1.2m drop-test on SKU-90 cartons."*
  2. `ALG-09` links `thread_new` to `sit_dec4_audit` (`@rosstech.de` + `4 Dec` + `Pune facility`), classifying mutation as **`ADDITIVE_EXTENSION`**.
  3. **State Transition & `ARCH-12` `1-Tap` Redacted Ask:**
     - `sit_dec4_audit` stays `ACTIVE`; `loop_1` and `loop_2` remain untouched; spawns `loop_3` (`"Arrange 1.2m drop-test on SKU-90 cartons"`).
     - Stages a **need-to-know redacted `1-Tap` pill** on the `4 Dec Audit` card: **`[Ask QA Lead (Amit) on WA: "Can we arrange a 1.2m drop-test on SKU-90 cartons during the 4 Dec audit?"]`** *(stripping `"€180k annual supply review"`!)*.
     - Owner taps `[Ask QA Lead (Amit) on WA]`; Amit confirms readiness; unified `4 Dec Audit` dossier displays all 3 deliverables together.
- **Automated Test Contract (`test_jrn_11_additive_scope_extension_preserves_prior_loops_and_gates_ask`):**
  - Assert `loop_1` and `loop_2` remain `COMMITTED`; assert `loop_3` shares `situation_id == "sit_dec4_audit"`; assert `0` WhatsApp messages go to Amit before Owner's tap and `"180k"` is absent from the redacted question.

---

## `JRN-12`: Event Revocation Authority Check & Confirmed Task Cleanup (`REVOKES_TERMINATES`)

- **Actors & Pre-State:**
  - Active vendor evaluation (`sit_erp_demo`, `6 Dec`) sponsored by Vendor Sales Director `ankit@erpvendor.in`, with 2 open commitments (`loop_nda`: `"Complete legal NDA review"`, `loop_env`: `"Prepare sandbox CSV dataset"`) + an active `StaffChaseQueryRecord` (`ch_44`) with IT Lead `Karan`.
- **Chronological Event Timeline:**
  1. **Case A (Authorized Counterparty Sponsor Cancels):** `ankit@erpvendor.in` emails: *"We are discontinuing our on-prem edition in India, so we are withdrawing from the 6 Dec demo and closing this evaluation."*
     - `ALG-09` classifies as `REVOKES_TERMINATES`, pauses reminder timers immediately, transitions `sit_erp_demo` + child tasks into **`PENDING_REVOCATION_CONFIRM`**, and presents a **1-Tap Revocation Confirmation Card**:
       - `[x] Cancel "Complete legal NDA review"`
       - `[x] Cancel "Prepare sandbox CSV dataset" & notify Karan on WA`
       - Primary CTA: **`[Confirm Cancellation & Close AllChecked]`** | `[Keep Selected Tasks Open]`.
     - Owner taps `[Confirm Cancellation]` $\rightarrow$ tasks move to `CANCELLED` and Karan receives the 1-line stop-work notice.
  2. **Case B (Unauthorized / Third-Party Cancellation Claim Blocked):** Suppose an external IT recruitment broker (`broker@consulting.in`, **not** the vendor sponsor) emails *"Heard the 6 Dec ERP demo is off."* `ALG-09` flags **`UNVERIFIED_THIRD_PARTY_REVOCATION`** (`"⚠️ Cancellation claimed by non-sponsor — Verify with Ankit before cancelling prep"`), leaving `loop_nda` and `loop_env` safe!
- **Automated Test Contract (`test_jrn_12_revocation_requires_confirmation_and_checks_sponsor_authority`):**
  - Assert child commitments enter `PENDING_REVOCATION_CONFIRM` (never silently deleted before Owner's tap) while pausing nag timers immediately; assert third-party non-sponsor email cannot mark `sit_erp_demo` `REVOKED`.

---

## `JRN-13`: Revoke-and-Spawn Successor Event Chain with Partial Deliverable Survival (`REVOKES_AND_SPAWNS_SUCCESSOR`)

- **Actors & Pre-State:**
  - **Active `SituationNode` (`S1 = sit_dec4_audit`):** `"4 Dec Plant-1 On-Site Audit"` (`Agreed Scope: Line-1 & Line-2`, `Inspector: Herr Weber`), with `2` open commitments:
    - `loop_pickup`: `"Book Herr Weber Pune airport hotel pickup for 4 Dec"` (strictly visit-bound).
    - `loop_certs`: `"Send Line-1 welding calibration PDFs"` (document deliverable).
- **Chronological Event Timeline:**
  1. **$T_0$:** Client VP Thomas emails (`thread_C`, Subject: `"Change of Plans — Audit Postponed to January"`): *"Due to travel freeze, we are cancelling the 4 Dec factory visit completely and scheduling our Q1 Supplier Certification Audit for 19–20 Jan instead. However, please still email the welding calibration PDFs this week for desk review."*
  2. **`ALG-09` Chain & Partial-Revocation Execution:**
     - Classifies as **`REVOKES_AND_SPAWNS_SUCCESSOR`**.
     - Spawns `S2` (`sit_jan19_cert`) with `mo2_situation_lineage(parent="sit_dec4_audit", child="sit_jan19_cert", relation_type="REVOKES_AND_SUCCEEDS", carryover_enc="Replaces cancelled 4 Dec visit — Line-1 & Line-2 scope with Herr Weber")`.
     - Pre-populates the **Per-Task Keep/Cancel Checklist** on `S2`'s Decision Card:
       - `[x] Cancel: "Book Herr Weber Pune airport hotel pickup for 4 Dec"` *(Visit-bound)*
       - `[ ] Keep Open: "Send Line-1 welding calibration PDFs"` *(Explicitly retained for desk review!)*
       - **Successor `S2` Decisions:** `[Confirm 19–20 Jan Dates]` + `[Carry Forward Line-1 & Line-2 Scope]`.
  3. **Owner Action & Grounded Reply:**
     - Owner taps `[Confirm Checklist & Stage Reply]` $\rightarrow$ `S1` transitions to `SUPERSEDED_BY_CHAIN`, `loop_pickup -> CANCELLED`, `loop_certs` re-parents cleanly onto `S2` (`ACTIVE`), and staged draft references the full chain: *"Hi Thomas, understood on cancelling the 4 December visit—we will send the Line-1 welding calibration PDFs this week for desk review, and confirm 19–20 January for the Q1 Supplier Certification Audit covering Line-1 and Line-2."*
- **Automated Test Contract (`test_jrn_13_revoke_and_spawn_chain_with_partial_task_survival`):**
  - Assert `loop_pickup` transitions to `CANCELLED` (`0` Dec-4 pickup alerts) while `loop_certs` remains `COMMITTED` and re-linked; assert `mo2_situation_lineage` links `S1 -> S2` and draft cites both the cancelled `4 Dec` visit and `19–20 Jan` successor.

---

## `JRN-14`: Multi-Hop 3-Stage Event Chain (`S1 -> S2 -> S3`) Across 6 Weeks

- **Chronological Event Timeline:**
  1. **Week 1 (`S1`):** RFQ for `100 units Pump-X` (`₹12L`).
  2. **Week 3 (`S2` — `REVOKES_AND_SPAWNS_SUCCESSOR`):** Client cancels `Pump-X` RFQ due to spec change and issues `RFQ for 60 units High-Pressure Pump-Z` (`₹15L`).
  3. **Week 6 (`S3` — `REVOKES_AND_SPAWNS_SUCCESSOR`):** Client cancels formal tender `S2` on a recorded phone call and issues an immediate **Emergency Breakdown PO for 15 units Pump-Z** at `₹3.9L`.
- **Pipeline & UX Behavior:**
  - Traverses `S1 -> S2 -> S3` breadcrumb in Pane 3 (Desktop 360° Timeline) so the owner sees the full 6-week commercial arc, while **only `S3`** (`15 units @ ₹3.9L`) is active in `mo2_commitments` and `mo2_temporal_facts` (`DQ5` verifier blocks any accidental leakage of `100 units` or `₹12L` into `S3`'s confirmation email!).
- **Automated Test Contract (`test_jrn_14_three_hop_lineage_blocks_grandparent_fact_leak`):**
  - Assert lineage traversal returns `[S1, S2, S3]`; assert `DraftSafetyVerifier` rejects any candidate draft quoting `S1`'s `100 units` or `₹12L` unless explicitly marked historical.

---

## `JRN-15`: Parameter Revision on Active Event Without Revocation (`PARAMETER_REVISION`)

- **Chronological Event Timeline:**
  1. Active PO #910 has `DELIVERY_DATE = 2026-12-05` and `QTY = 500` (`S1` active).
  2. Buyer sends WhatsApp message: *"Make PO #910 quantity 650 units instead of 500 — delivery date stays 5 Dec."*
  3. `ALG-09` classifies as `PARAMETER_REVISION`: `S1` stays `ACTIVE`, `TemporalFact(PO_910, QTY, 500)` gets `valid_until_utc` stamped, `TemporalFact(PO_910, QTY, 650)` becomes active, `DELIVERY_DATE = 2026-12-05` remains untouched, and encrypted commitment title updates to `"Deliver 650 units on PO #910"`.
- **Automated Test Contract (`test_jrn_15_parameter_revision_keeps_sibling_facts_intact`):**
  - Assert `QTY == "650"`, `DELIVERY_DATE == "2026-12-05"`, and `S1.status == "ACTIVE"`.

---

## `JRN-16`: Single Thread Forking into Two Independent Situations (`SPLIT_FROM`)

- **Chronological Event Timeline:**
  1. Thread starts covering `"Supply of CNC Lathe + 3-Year AMC Contract"` (`S1`).
  2. Counterparty's Logistics team replies on `"CNC Lathe Delivery Tomorrow"`, while Counterparty's Legal Counsel forks a new subject `"Re: AMC Liability Cap — Legal Redlines"`.
  3. `ALG-09` spawns `S2` (`AMC Legal Redlines`) with `SituationLineage(parent=S1, child=S2, relation_type="SPLIT_FROM")`. Closing `S1` when the CNC Lathe is delivered **does not** close `S2`'s open legal redline commitment!
- **Automated Test Contract (`test_jrn_16_split_situation_independent_closure`):**
  - Assert fulfilling `S1` transitions `S1 -> RESOLVED` while `S2` remains `ACTIVE` in `ACTION_QUEUE`.
