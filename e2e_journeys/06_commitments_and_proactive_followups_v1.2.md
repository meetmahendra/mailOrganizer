# End-to-End Journeys — Module 06: Bidirectional Commitment Ledger, Conditional Timers & Holiday-Safe Chasers (`JRN-41` – `JRN-46`)

```text
Document ID          : E2E-JOURNEYS-MOD06-MAIL-ORGANIZER-V1
Version              : 1.2.1 (Aligned to d:\MailOrganizer_V2 & PlatformOutboxQueue / SHARED_01 v1.3 contracts)
Date                 : 2026-12-01
Developer Specs      : d:\MailOrganizer_V2\DeveloperReady\
Workspace            : d:\MailOrganizer_V2
```

## Document Control & Revision History

| Version | Date | Summary of Changes |
| :--- | :--- | :--- |
| **`1.2.0`** | 2026-11-30 | Closed all Module 06 hidden assumptions and formatted for A4 printing:<br>• **`JRN-41` QA Defect Re-Open (`DEFECT_REJECTED_REOPENED`):** Allows delivered items rejected during QA inspection to re-open cleanly without losing history.<br>• **`JRN-43` Conditional Contingent Promises (`TRIGGER_CONDITION_PENDING`):** Keeps `"Ship within 3 days AFTER 30% advance lands"` paused until the prerequisite `OWED_TO_ME` advance fulfills.<br>• **`JRN-45` Counterparty Timezone (`17:00` Local) & Weekend/Holiday Chaser Suppression:** Anchors relative deadlines to counterparty local business hours and holds non-emergency `SLA_OVERDUE` prompts until the next working morning. |
| **`1.1.0`** | 2026-11-30 | Added `DEK_work` vs. `DEK_personal` scope split and integer-only overdue telemetry export. |
| **`1.0.0`** | 2026-11-29 | Initial baseline `JRN-37`–`JRN-42` in `plan/e2e_journeys_v1.2/`. |

```mermaid
%%{init: {'theme': 'neutral', 'themeVariables': {'fontSize': '13px'}, 'flowchart': {'curve': 'linear', 'nodeSpacing': 26, 'rankSpacing': 30}}}%%
flowchart TB
    Req["REQUESTED / Conditional"] -->|"If Contingent on Advance/PO"| Cond["TRIGGER_CONDITION_PENDING\n(Clock Paused)"]
    Cond -->|"Prerequisite Fulfilled"| Com["COMMITTED\n(Active SLA Timer)"]
    Req -->|"Unconditional Confirm"| Com
    Com -->|"Prerequisite Needed"| Blk["BLOCKED_BY_ME\n(Vendor Chaser Paused)"]
    Blk -->|"Owner Sends File"| Com
    Com -->|"3 of 5 Shipped"| Part["PARTIAL_OPEN"]
    Com & Part -->|"All Shipped"| Ful["FULFILLED"]
    Ful -->|"QA Rejects 2 Units"| Reop["DEFECT_REJECTED_REOPENED"]
    Reop -->|"Replacement Delivered"| Ful
```

---

## `JRN-41`: Partial Delivery & QA Rejection Re-Open Lifecycle (`PARTIAL_OPEN` & `DEFECT_REJECTED_REOPENED`)

- **Chronological Event Timeline:**
  1. **Day 1:** Owner orders `5 Hydraulic Fixtures` due `05 Dec` (`loop_601`: `REQUESTED -> COMMITTED`, `DEK_work`, title `"Deliver 5 hydraulic fixtures"` [`<= 9` words]).
  2. **Day 4:** Vendor ships `3` fixtures, `2` in coating until `07 Dec` $\rightarrow$ transitions to **`PARTIAL_OPEN`** (never falsely `FULFILLED`).
  3. **Day 6:** Vendor ships remaining `2` fixtures $\rightarrow$ transitions to `FULFILLED`.
  4. **Day 7 (QA Defect Re-Open Branch):** Plant Head `Ramesh` emails vendor (`Cc: Owner`): *"1 of the 5 fixtures failed pressure test (`hairline seal leak`)—returning for replacement."* `CommitmentStateMachine` transitions `loop_601` `FULFILLED -> DEFECT_REJECTED_REOPENED` (`"Replace 1 rejected hydraulic fixture"`), closing back to `FULFILLED` only when the replacement passes QA!
- **Automated Test Contract (`test_jrn_41_partial_delivery_and_qa_defect_reopen_lifecycle`):**
  - Assert Day-4 is `PARTIAL_OPEN`, Day-6 is `FULFILLED`, Day-7 QA rejection transitions to `DEFECT_REJECTED_REOPENED`, and `len(title_short.split()) <= 9`.

---

## `JRN-42`: Prerequisite Blocker Flip (`COMMITTED -> BLOCKED_BY_ME -> COMMITTED`)

- **Chronological Event Timeline:**
  1. Vendor `loop_602` (`"Submit customs clearance BoE"`, `OWED_TO_ME`, `COMMITTED`).
  2. Vendor emails: *"Ready to file BoE, but customs portal requires your signed IEC authorization letter first."*
  3. Flips `loop_602` to **`BLOCKED_BY_ME`** (pausing vendor SLA chasers!) and matches `IEC_Authorization_Signed.pdf` (`0.96`) in `mo2_attachment_vault` for Owner's `1-Tap` send; once sent, `loop_602` resumes `COMMITTED`.
- **Automated Test Contract (`test_jrn_42_prerequisite_blocker_pauses_vendor_sla_and_matches_vault`):**
  - Assert vendor chasers pause while `BLOCKED_BY_ME` and resume upon sending `IEC_Authorization_Signed.pdf`.

---

## `JRN-43`: Outbound Promises (`DEK_work` / `DEK_personal`) & Conditional Promises (`TRIGGER_CONDITION_PENDING`)

- **Chronological Event Timeline:**
  1. **Unconditional Call Promise (`DEK_work`):** Owner says *"I'll email the revised plant layout PDF tomorrow 4 PM"* $\rightarrow$ `COMMITTED` (`due = Tomorrow 16:00`), surfacing `T - 2h` assist pre-attaching Karan's `Plant_Layout_v4.pdf`.
  2. **Personal WhatsApp Echo (`DEK_personal`):** Owner texts family doctor *"Will email father's lipid report tonight"* (`is_smb_message_echo = True`) $\rightarrow$ encrypted strictly under **`DEK_personal`**.
  3. **Conditional Outbound Promise (`TRIGGER_CONDITION_PENDING`):** Owner emails buyer: *"We will dispatch the 6 gearboxes within **5 working days of receiving your 30% advance**."*
     - Creates `loop_adv` (`OWED_TO_ME`: `"Send 30% order advance"`) **and** `loop_ship` (`OWED_BY_ME`: `"Dispatch 6 gearboxes"`, `status = TRIGGER_CONDITION_PENDING`, `offset = +5 working days`, `due_at_utc = NULL`).
     - **Zero False Nagging:** Even 10 days later while the buyer hasn't paid, `loop_ship` **never** fires `"Overdue"`! Only when `Meera` / bank confirms `loop_adv -> FULFILLED` does `loop_ship` flip to `COMMITTED` with `due_at_utc = now + 5 working days`!
- **Automated Test Contract (`test_jrn_43_scoped_promises_and_conditional_trigger_pause`):**
  - Assert `loop_ship` stays `TRIGGER_CONDITION_PENDING` (`0` overdue alerts) until `loop_adv` fulfills, then computes `+5 working days`; assert doctor echo uses `DEK_personal`.

---

## `JRN-44`: Negative Constraint Persistence (`AFFIRMED` vs. `NEGATED` Polarity Guard)

- **Chronological Event Timeline:**
  1. Owner texts Accounts: *"Do NOT release final 20% retention (`₹3.2L`) on PO #612 until noise test passes < 72 dB."* (`polarity = NEGATED`).
  2. Day 5: Vendor sends `"Final Retention Invoice ₹3.2L"` $\rightarrow$ Card shows red **Active Hold Constraint Banner** (`[Hold Payment & Request <72 dB Report]`), unblocking only on Day 8 when `Noise_Test_68dB_Pass.pdf` arrives.
- **Automated Test Contract (`test_jrn_44_negative_polarity_constraint_blocks_premature_payment`):**
  - Assert `polarity == "NEGATED"` blocks payment-approval draft staging while noise-test proof is absent.

---

## `JRN-45`: Counterparty Timezone (`17:00` Local) & Weekend / Shared-Holiday Suppressed Overdue Chasers

- **Actors & Pre-State:**
  - German client `thomas@rosstech.de` (`counterparty_tz = "Europe/Berlin"`) promised `"Send signed NDA by Friday"` (`Friday 27 Nov`). Shared Tenant Calendar marks `Monday 30 Nov` as a regional holiday (or Saturday–Sunday weekend).
- **Chronological Event Timeline:**
  1. **Timezone Cutoff Guard:** `"by Friday"` anchors to **`Friday 17:00 Europe/Berlin` (`21:30 IST`)** — so the system **never** marks Thomas overdue at `17:05 IST` (`12:35 PM` Berlin)!
  2. **Weekend & Holiday Suppression (`v1.4` Policy):** `36h` after `Friday 21:30 IST` lands on **Sunday morning (`09:30 IST`)**. Instead of prompting a robotic Sunday-morning chaser (or firing on a Monday holiday), `PollerDaemon` holds non-emergency `SLA_OVERDUE` chaser staging until the **next working business morning (`09:00` counterparty/user overlap)**, while incrementing integer `overdue_count` silently in telemetry (`<= 1` prompt per SLA window).
- **Automated Test Contract (`test_jrn_45_counterparty_timezone_and_weekend_holiday_chaser_suppression`):**
  - Assert `due_at_utc` equals `17:00 Europe/Berlin`; assert `0` non-urgent chaser pushes fire on Saturday, Sunday, or `mo2_tenant_calendars` holidays.

---

## `JRN-46`: Idempotent Outbox Export to Jira, Linear & Calendar

- **Chronological Event Timeline:**
  1. Owner taps `[Export to Jira]` on `loop_701` (`item_id = "mo2_pm_jira_loop_701"` enqueued to `PlatformOutboxQueue`).
  2. First attempt hits HTTP `502` $\rightarrow$ `OutboxSynchronizer` retries cleanly via `get_outbox_transmitter()` $\rightarrow$ receives `JIRA-442` URL (`1` ticket created, `0` duplicates on repeat clicks).
- **Automated Test Contract (`test_jrn_46_outbox_pm_export_retry_and_idempotency`):**
  - Assert transient `502` produces exactly `1` Jira issue and `get_pending_outbox_count() == 0`.
