# End-to-End Journeys — Module 05: Omnichannel Gap Resolution, Fact Volatility TTL & `1-Tap` Redacted Staff Chasing (`JRN-34` – `JRN-40`)

```text
Document ID          : E2E-JOURNEYS-MOD05-MAIL-ORGANIZER-V1
Version              : 1.2.1 (Aligned to d:\MailOrganizer_V2 & SHARED_01 v1.3 canonical enums)
Date                 : 2026-12-01
Developer Specs      : d:\MailOrganizer_V2\DeveloperReady\
Workspace            : d:\MailOrganizer_V2
```

## Document Control & Revision History

| Version | Date | Summary of Changes |
| :--- | :--- | :--- |
| **`1.2.0`** | 2026-11-30 | Closed all Module 05 hidden assumptions and formatted for A4 printing:<br>• **`JRN-34` Fact Volatility Split (`DURABLE_CONTRACT` vs. `VOLATILE_LIVE_STATE`):** Durable commercial agreements auto-resolve (`DQ6 = 0`), while volatile operational facts (`ready stock`, `bank balance`, `line status`, default `8h` TTL) **never** auto-quote expired 4-day-old counts as current truth—badging `"Last known (4d ago): 38 units — [1-Tap Re-Verify]"` instead.<br>• **`JRN-35` Concurrent Multi-Chase Button Disambiguation & `N-of-M` Multi-Department Barrier:** Disambiguates un-threaded `"38 ready"` replies when a delegate has `>= 2` open questions, and tracks multi-department asks (`Meera + Ramesh`) via an `N-of-M` (`1/2 Answered`) barrier pill. |
| **`1.1.0`** | 2026-11-30 | Replaced silent auto-chases with universal `1_TAP_CONFIRM_BEFORE_SEND` + need-to-know redaction (`ENH_001` parked). |
| **`1.0.0`** | 2026-11-29 | Initial baseline `JRN-30`–`JRN-36` in `plan/e2e_journeys_v1.2/`. |

```mermaid
%%{init: {'theme': 'neutral', 'themeVariables': {'fontSize': '13px'}, 'flowchart': {'curve': 'linear', 'nodeSpacing': 26, 'rankSpacing': 32}}}%%
flowchart TB
    Gap["Inbound Email Ask\n(e.g. Price + Stock)"] --> Mem{"In Vault Memory?"}
    Mem -->|"Yes: DURABLE_CONTRACT\nor Fresh VOLATILE (<8h)"| Auto["Ground Automatically\n(DQ6 = 0 Redundant Asks)"]
    Mem -->|"Expired VOLATILE (>8h)\ne.g. 4d-old Stock"| ReVer["Show Last Known + Stage\n1-Tap Re-Verify Pill"]
    Mem -->|"Missing (O1 Staff Knows)"| Redact["Stage Redacted 1-Tap Ask(s)\n(Single or N-of-M Barrier)"]
    ReVer & Redact --> Disamb{"Staff Has >=2 Open Asks\n& Ambiguous Reply?"}
    Disamb -->|"Yes"| Btn["Send 1-Tap WA Button:\nWhich Item?"]
    Disamb -->|"No"| Bind["Write Fact + Ready Card"]
```

---

## `JRN-34`: Capturable 3-Channel Synthesis (`DURABLE_CONTRACT` Zero-Ask vs. `VOLATILE_LIVE_STATE` `8h` TTL Guard)

- **Actors & Pre-State (`u_101/vault.db`):**
  - **Durable Facts:** `24 Nov Call` (`UNIT_PRICE = ₹4,40,000`, `ADVANCE = 30%`, `DURABLE_CONTRACT`), `26 Nov WA Echo` (`LEAD_TIME = 18 working days`, `DURABLE_CONTRACT`), `27 Nov Meeting` (`ENCLOSURE = IP65 included`, `DURABLE_CONTRACT`).
  - **Expired Volatile Fact Branch:** `24 Nov WA` (`4` days ago > `8h` TTL) mentioned `SPARE_GASKETS_STOCK = 38 units` (`VOLATILE_LIVE_STATE`, `freshness_ttl_hours = 8`).
- **Chronological Event Timeline:**
  1. **28 Nov (`10:30`):** InfraBuild Procurement `po-desk@infrabuild.in` emails asking to confirm `(1)` unit rate, `(2)` advance % & lead time, and `(3)` IP65 inclusion.
  2. **Pipeline Execution (`DURABLE_CONTRACT` Path):**
     - All 3 durable facts resolve from `:memory:` `4-Way RRF` with **0 clarifying questions (`DQ6 = 0`)**, showing tap-to-inspect badges (`📞 24 Nov Call`, `💬 26 Nov WA`, `📝 27 Nov Meeting`).
  3. **Expired `VOLATILE_LIVE_STATE` Guard Branch:**
     - If `po-desk@infrabuild.in` also asks *"Do you still have those 38 spare gaskets in ready stock today?"*, `ALG-05` sees `age (96h) > ttl (8h)`!
     - **Blocks False Over-Promise:** Refuses to auto-draft `"Yes, 38 gaskets are in stock"` and instead renders: **`"🕒 Stock Fact Expired (38 units reported 4d ago) — [1-Tap Re-Verify Current Stock with Ramesh on WA]"`**!
- **Automated Test Contract (`test_jrn_34_durable_zero_ask_vs_volatile_ttl_reverify_guard`):**
  - Assert durable 3-channel facts produce `questions_count == 0` (`DQ6 == 0`); assert `VOLATILE_LIVE_STATE` fact older than `freshness_ttl_hours` is **not** asserted as current stock without re-verification.

---

## `JRN-35`: `1-Tap` Redacted Staff Ask (`O1`), Concurrent Multi-Chase Disambiguation & `N-of-M` Barrier

- **Actors & Pre-State:**
  - `Ramesh` (`+919811100001`, `STAFF`, Inventory/Dispatch) and `Meera` (`+919811100009`, `STAFF`, Accounts).
- **Chronological Event Timeline:**
  1. **$T_0$ (`11:10` — Compound `N-of-M` Client Email):** `vikram@maharashtrametals.co.in` emails: *"Under our confidential ₹1,450/unit rate, please confirm: (1) did our ₹3.2L advance NEFT reflect, and (2) how many finished Gear-Shafts (GS-19) can we pick up tomorrow morning?"*
  2. **$T_0 + 1.8\text{s}$ (`N-of-M` Need-to-Know Redacted Staging):**
     - Stages a **`2`-Delegate Barrier (`barrier_group_id = "bg_91"`)** stripping `"₹1,450/unit"` completely:
       - **`[1-Tap Ask Both — Meera ("Did ₹3.2L NEFT from Maharashtra Metals reflect?") + Ramesh ("How many GS-19 shafts ready for morning pickup?")]`**.
  3. **$T_0 + 2\text{m}$:** Owner taps `[1-Tap Ask Both]`. Meera replies in `4m`: *"Yes Sir, ₹3.2L credited at 10:45 AM"* $\rightarrow$ Card updates live to **`1/2 Answered (Meera ✅ | Waiting on Ramesh ⏳)`** with `[Send Partial Update Now]` | `[Wait for Ramesh]`.
  4. **$T_0 + 14\text{m}$ (Concurrent Multi-Chase Disambiguation):** Suppose Ramesh *also* had a second open question (`ch_80` for `Pump-Z castings`) and texts back **`"Sir 38 packed ready hai, baki 12 kal 2 baje"`** *without* swipe-replying or naming `GS-19`!
     - `ALG-03` sees `active_pending_chases(Ramesh) == 2` and `entity_match_confidence < 0.90` $\rightarrow$ sends **1-tap WhatsApp quick-reply buttons** to Ramesh: **`"Thanks Ramesh — is '38 ready + 12 by 2 PM' for: [1. GS-19 Gear-Shafts] or [2. Pump-Z Castings]?"`**
     - Ramesh taps `[1. GS-19 Gear-Shafts]` $\rightarrow$ barrier hits **`2/2 Answered ✅`** and pushes Owner's complete ready draft!
- **Automated Test Contract (`test_jrn_35_redacted_barrier_ask_and_concurrent_chase_disambiguation`):**
  - Assert `"1,450"` is `100%` absent from both WA prompts; assert `1/2 -> 2/2` barrier state transitions cleanly; assert un-threaded reply with `2` open chases triggers button disambiguation before writing `TemporalFact`.

---

## `JRN-36`: Confirmed Staff Ask Silent Timeout, `1-Tap` Backup Escalation & Client Cutoff Protection

- **Chronological Event Timeline:**
  1. Owner tapped `[1-Tap Ask Ramesh on WA]` at `11:12` on an email with a `15:00` client cutoff (`sla_due_utc = 15:00`).
  2. **`14:00` (`T - 60m` before cutoff, `0` reply from Ramesh):** `PollerDaemon` promotes thread to Owner's `ACTION_QUEUE` (`ESCALATED_TIMEOUT`, `0` unapproved background nagging) with 4 `1-Tap` recovery pills:
     - `[1-Tap Send Polite Reminder to Ramesh on WA]` | `[1-Tap Ask Backup (Sunil) on WA]` | `[Send 1-Tap Holding Reply to Client]` | `[Enter Count Manually]`.
- **Automated Test Contract (`test_jrn_36_confirmed_staff_ask_timeout_and_cutoff_escalation`):**
  - Assert `0` unapproved reminders fire; assert escalation fires `60m` before `sla_due_utc`.

---

## `JRN-37`: Staff Replies with Vague or Contradictory Fact (`Validation Sub-Turn`)

- **Chronological Event Timeline:**
  1. Owner asks `Meera` on WA: *"Has Zentech's ₹8.4L NEFT landed?"*
  2. **Case A (Vague):** Meera texts *"Checking bank portal, will tell soon"* $\rightarrow$ `PARTIAL_ACK` keeps `ch_id = PENDING` (`0` false `"Answered"` card).
  3. **Case B (Digit Transposition Discrepancy):** Meera texts *"Received ₹4.8L"* vs. invoice `₹8.4L` $\rightarrow$ flags `"⚠️ Invoice is ₹8.4L, Meera reported ₹4.8L — Partial payment or typo? [1-Tap Ask Meera to Re-Verify]"`.
- **Automated Test Contract (`test_jrn_37_staff_non_answer_and_discrepancy_handling`):**
  - Assert `"Checking bank portal"` stays in `AWAITING_INTERNAL_INPUT`; assert `₹4.8L vs ₹8.4L` blocks auto-confirming full payment.

---

## `JRN-38`: Owner-Undecided Proposal (`O3`) + Uncapturable Group Reference (`O2`) — Zero Hallucination

- **Chronological Event Timeline:**
  1. Partner emails referencing an external unlinked WhatsApp group (`O2`) and asking whether to join a `₹3.5L` joint Hannover booth (`O3`).
  2. Card displays `"References external unlinked WhatsApp group"` + explicit `O3` pills (`[Join Pavilion (₹3.5L)]` | `[Decline]` | `[Counter]`). Until Owner selects, **zero** yes/no/budget draft text is generated.
- **Automated Test Contract (`test_jrn_38_o2_o3_never_invents_undecided_answer`):**
  - Assert `o3_invented_answer_count == 0`.

---

## `JRN-39`: Sender Ambiguity & Missing Promised Attachment (`SENDER_AMBIGUITY`)

- **Chronological Event Timeline:**
  1. Client emails *"Please review and sign attached Drawings Rev-4"* with `0` attachments (`mo2_attachment_vault` holds only `Rev-3`).
  2. `ALG-06` stages a `1-Tap` polite reply requesting `Rev-4` without ever substituting stale `Rev-3`.
- **Automated Test Contract (`test_jrn_39_missing_sender_attachment_clarification_draft`):**
  - Assert `Rev-3` is never attached; assert staged draft requests `Rev-4`.

---

## `JRN-40`: Owner Uploads Exported WhatsApp Group `.zip` via Async Queue to Bridge an `O2` Gap

- **Chronological Event Timeline:**
  1. Owner exports `WhatsApp Chat with Plant2 Civil Group.zip` (`240` messages + `Soil_Report.pdf`) and uploads to `/webhooks/omnichannel/whatsapp-export` (`HTTP 202` in `<100ms`).
  2. `AsyncEnrichmentWorker` deduplicates lines, encrypts `Soil_Report.pdf` in `u_101/vault.db`, updates `:memory:` `FTS5`/Vectors, and refreshes the open email Decision Card automatically!
- **Automated Test Contract (`test_jrn_40_whatsapp_zip_export_bridges_group_gap_idempotently`):**
  - Assert `<100ms` upload ACK, `0` duplicates on re-upload, and `0` plaintext bytes in raw `vault.db`.
