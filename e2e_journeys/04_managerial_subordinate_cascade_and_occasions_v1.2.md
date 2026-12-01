# End-to-End Journeys — Module 04: Managerial Subordinate Oversight (`M1–M7`), Team Cascades & Consented Relationship Occasions (`JRN-25` – `JRN-33`)

```text
Document ID          : E2E-JOURNEYS-MOD04-MAIL-ORGANIZER-V1
Version              : 1.2.1 (Aligned to d:\MailOrganizer_V2 & SHARED_01 v1.3 ManagerialMode M1..M7 literals)
Date                 : 2026-12-01
Developer Specs      : d:\MailOrganizer_V2\DeveloperReady\
Workspace            : d:\MailOrganizer_V2
```

## Document Control & Revision History

| Version | Date | Summary of Changes |
| :--- | :--- | :--- |
| **`1.2.0`** | 2026-11-30 | Closed all Module 04 hidden assumptions, added `JRN-30` (`M6` VIP/Hostile + `M7` Multi-Subordinate `To:`), and formatted for A4 printing:<br>• **`JRN-26` Off-Thread-Safe `M2` Check:** Badges `"No CC'd reply seen in 24h"` (never falsely accusing a subordinate who replied off-thread) and stages a neutral check-in question.<br>• **`JRN-30` (NEW) `M6` VIP/Hostile Skip-Level Immediate Hold & `M7` Multi-Subordinate `To:` Single-Owner Prompt:** Intercepts hostile/skip-level escalations at `0h` (`[Hold Subordinate Reply — Align First]`) and prevents diffusion of responsibility when `>= 2` subordinates share `To:`.<br>• **`JRN-32` & `JRN-33` Consented `1:1`-Only Health Notes & `30d` Bereavement Festival Guard:** Prompts `[Save Private Check-In Reminder?]` before storing `HEALTH/BEREAVEMENT` notes (`DEK_personal`), disables `[Cc: Team]`, and suppresses cheerful festival wishes within `30d` of a bereavement/critical-health event. |
| **`1.1.0`** | 2026-11-30 | Aligned with Shared Org Directory leave/caps, `DEK_personal` scope, and `1-Tap` confirmed nudges. |
| **`1.0.0`** | 2026-11-29 | Initial baseline `JRN-22`–`JRN-29` in `plan/e2e_journeys_v1.2/`. |

```mermaid
%%{init: {'theme': 'neutral', 'themeVariables': {'fontSize': '13px'}, 'flowchart': {'curve': 'linear', 'nodeSpacing': 26, 'rankSpacing': 32}}}%%
flowchart TB
    SubMail["Email To: Subordinate(s)\n(Manager in Cc:)"] --> Check{"Immediate Risk Check\n(M3, M4, M6, M7)"}
    Check -->|"Subordinate on Leave (M3)"| M3["0h Promote: Reassign Backup"]
    Check -->|"Exceeds Cap / Waiver (M4)"| M4["0h Promote: Manager Decision"]
    Check -->|"VIP Hostile / Skip-Level (M6)"| M6["0h Promote: Hold & Coach"]
    Check -->|">=2 Subordinates, No @Owner (M7)"| M7["0h Prompt: Assign 1 Owner"]
    Check -->|"Routine Scope (M1)"| Watch["Quiet Watch in Briefing\n(Check M2 at 24h, M5 on Reply)"]
```

---

## `JRN-25`: Routine Client Email Dedicated to Subordinate (`M1` Quiet Watching & Auto-Closure)

- **Actors & Pre-State:**
  - **Manager (`User`):** `mahendra@apexindustrial.in`. **Subordinate (`Ramesh`):** `ramesh@apexindustrial.in`, `+919811100001` (`reports_to = User`, `scope = ["Warehouse", "Dispatch", "Test Certificates"]`, `authority_cap_inr = 50000`, `escalation_sla_hours = 24`, `on_leave = False`).
- **Chronological Event Timeline:**
  1. **$T_0$ (`10:00`):** Client `qa@rosstech.de` emails `To: ramesh@apexindustrial.in`, `Cc: mahendra@apexindustrial.in`: *"Hi Ramesh, please send the batch #44 hardness test certificate."*
  2. `ALG-12` matches `M1_QUIET_WATCH` $\rightarrow$ routes to `BRIEFING_WAITING` (`recipient_role_prior = SUBORDINATE_OWNED`, `managerial_mode = M1_QUIET_WATCH`), creating `loop_501` (`debtor = Ramesh`, `due = +24h`). **Manager's `ACTION_QUEUE` is NOT interrupted.**
  3. **$T_0 + 3\text{h}$ (`13:00`):** Ramesh replies-all attaching `Hardness_Cert_B44.pdf` $\rightarrow$ `loop_501 -> FULFILLED` and thread `-> RESOLVED` with `0` Manager taps.
- **Automated Test Contract (`test_jrn_25_subordinate_routine_mail_quiet_watch_and_autoclose`):**
  - Assert Manager receives `0` `ACTION_QUEUE` interruptions; assert `loop_501` transitions `DELEGATED_WATCHING -> FULFILLED` upon Ramesh's reply.

---

## `JRN-26`: Off-Thread-Safe `M2` No-CC-Reply Check (`24h` SLA or Client Chaser)

- **Chronological Event Timeline:**
  1. Same setup as `JRN-25`, except no `Cc:` reply from Ramesh arrives within `24h` (either Ramesh hasn't sent it yet, **or** Ramesh emailed it in a fresh thread / portal dropping Manager from `Cc:`).
  2. `PollerDaemon` promotes thread (`M2_NO_REPLY_SLA`) to Manager's `ACTION_QUEUE` with non-accusatory badge **`⏰ No CC'd reply seen from Ramesh (24h)`** and 3 `1-Tap` options:
     - **`[1-Tap Neutral WA Check to Ramesh: "Hi Ramesh, did RossTech's Batch #44 cert go out separately or need anything?"]`**
     - **`[1-Tap Reassign to QA Backup (Amit)]`**
     - **`[Step In & Reply to Client Directly]`**
  3. **Branch A:** Ramesh replies *"Already uploaded on RossTech portal yesterday Sir"* $\rightarrow$ `loop_501` transitions cleanly to `FULFILLED` (`resolved_by_channel = "CONFIRMED_OFF_THREAD"`, `0` awkward blame!).
  4. **Branch B:** Ramesh replies *"Sending in 15 mins Sir"* and emails client $\rightarrow$ card auto-clears!
- **Automated Test Contract (`test_jrn_26_subordinate_m2_neutral_off_thread_safe_escalation`):**
  - Assert badge and `1-Tap` WA text use neutral off-thread-safe phrasing; assert Branch A ("sent on portal") marks `loop_501` `FULFILLED` (`CONFIRMED_OFF_THREAD`) without forcing a redundant email.

---

## `JRN-27`: Subordinate Out-of-Office / Leave Interception (`M3` Shared HRMS/Org Leave $\oplus$ Calendar)

- **Chronological Event Timeline:**
  1. `mo2_tenant_org_directory` HRMS sync (or Calendar OOO) marks `Ramesh` on leave `27 Nov – 01 Dec` (`backup_email = priya@apexindustrial.in`).
  2. On `28 Nov 11:00`, client emails `To: ramesh@`, `Cc: mahendra@`: *"Urgent: Need dispatch gate-pass clearance before 2 PM."*
  3. `ALG-12` triggers **`M3_OOO_INTERCEPT`** at `0h` wait $\rightarrow$ promotes straight to Manager's `ACTION_QUEUE` (`"⚠️ Addressed to Ramesh, on leave until 01 Dec"`) with **`[1-Tap Delegate to Backup (Priya) on WA + Stage Courtesy Note to Client]`** | `[Handle Myself]`.
- **Automated Test Contract (`test_jrn_27_subordinate_ooo_immediate_interception`):**
  - Assert `0h` delay before promotion when `on_leave == True`; assert `debtor_contact_id` switches cleanly to `Priya` on approval.

---

## `JRN-28`: Subordinate Commercial / Policy Authority Cap Exceeded (`M4`)

- **Chronological Event Timeline:**
  1. Vendor emails `To: ramesh@apexindustrial.in`, `Cc: mahendra@`: *"Ramesh, please approve the ₹2,40,000 air-freight surcharge and waive the late-delivery LD clause."*
  2. `ALG-12` detects `₹2,40,000 > ramesh.authority_cap_inr (₹50,000)` + legal waiver $\rightarrow$ triggers **`M4_CAP_EXCEEDED`** (`0h` wait) into Manager's `ACTION_QUEUE` (`[Step In & Reject Waiver]` | `[Approve Exception & Instruct Ramesh]`).
- **Automated Test Contract (`test_jrn_28_subordinate_authority_cap_promotion`):**
  - Assert `To: subordinate` mail exceeding `authority_cap_inr` enters Manager's `ACTION_QUEUE` immediately (`M4_CAP_EXCEEDED`).

---

## `JRN-29`: Subordinate Wrong Commitment / Fact Contradiction Rescue (`M5`)

- **Chronological Event Timeline:**
  1. Morning production meeting (`mtg_304`) recorded `CNC_LINE_3_STATUS = "Spindle down until Thursday 03 Dec"`.
  2. Sales Exec `Suresh` (`reports_to = Manager`) replies to client (`Cc: Manager`): *"Confirmed—Line-3 parts will ship Tuesday 01 Dec."*
  3. `ALG-12` fires **`M5_FACT_RESCUE`** immediately (`[1-Tap Ping Suresh Privately on WA to Send Revised ETA]` | `[Step In on Thread with Fri 04 Dec Schedule]`).
- **Automated Test Contract (`test_jrn_29_subordinate_contradictory_promise_rescue`):**
  - Assert `M5_FACT_RESCUE` fires on subordinate's CC reply and prevents `01 Dec` from overwriting the `03 Dec` breakdown fact.

---

## `JRN-30`: VIP / Hostile Skip-Level Immediate Hold (`M6`) & Multi-Subordinate `To:` Single-Owner Assignment (`M7`)

- **Chronological Scenarios:**
  1. **Scenario A — `M6` Hostile VIP / Skip-Level Escalation (`0h` Protective Intercept):**
     - Key account Managing Director (`VIP`, `tone_flag = HOSTILE`) or Group Chairman (`Skip-Level`) emails Junior Engineer `Karan` (`Cc: Mahendra`): *"Unacceptable recurring API outage—explain within 1 hour why we shouldn't invoke penalty clause!"*
     - Waiting `24h` (`M1`) risks Karan sending a panicked, legally damaging reply! `ALG-12` fires **`M6_VIP_HOSTILE_HOLD`** at **`0h` wait**, surfacing an `ACTION_QUEUE` (`CRITICAL_CUTOFF` / `HIGH`) card to Mahendra:
       - **`[1-Tap Hold Karan on WA: "Hold reply on VIP outage mail — let's review together in 5m"]`**
       - **`[Take Over & Reply as VP Engineering]`** | **`[Draft Coaching Points for Karan]`**.
  2. **Scenario B — `M7` Multi-Subordinate `To:` Diffusion Guard:**
     - Client emails `To: ramesh@apexindustrial.in, priya@apexindustrial.in, karan@apexindustrial.in`, `Cc: mahendra@`: *"Team, please share the consolidated dispatch & IT readiness sheet by tomorrow noon"* (zero single `@name` in body).
     - Instead of letting all 3 assume someone else owns it, `ALG-12` flags **`M7_MULTI_OWNER_ASSIGN`** and surfaces a lightweight `1-Tap` pill: **`[Assign Single Owner on WA: 1. Ramesh | 2. Priya | 3. Karan]`**.
- **Automated Test Contract (`test_jrn_30_m6_vip_hostile_hold_and_m7_multi_subordinate_owner_assign`):**
  - Assert hostile/VIP mail to a subordinate enters Manager's `ACTION_QUEUE` at `0h` (`M6_VIP_HOSTILE_HOLD`, not `M1_QUIET_WATCH`); assert `>= 2` subordinates in `To:` with no single `@owner` triggers `M7_MULTI_OWNER_ASSIGN` owner-selection pill.

---

## `JRN-31`: Top-Management Confidential Directive Cascaded & Re-Worded to Team (`CASCADE_TO_TEAM`)

- **Chronological Event Timeline:**
  1. Group CEO emails Department Heads: Paragraph 1 has confidential board metrics (*"EBITDA slipped to 11.2%, ₹4.8Cr Chennai write-off, executive bonuses frozen"*); Paragraph 2 lists 3 operational rules due **Friday 5 PM**.
  2. `CascadeAndRewordComposer` (`ALG-12B`) **hard-strips** Paragraph 1 (`0%` leak of `11.2%`, `4.8Cr`, `bonus`), drafts an authentic leader-voice email to `Ramesh, Priya, Karan, Meera` buffering team inputs to **Thursday 4 PM** (`-24h` ahead of CEO deadline), and pre-stages 3 `DELEGATED_WATCHING` sub-tasks rolling up into the Friday CEO reply card (`3/3 Team Inputs Collected`).
- **Automated Test Contract (`test_jrn_31_management_directive_redacted_cascade_and_rollup`):**
  - Assert `"11.2%"`, `"4.8Cr"`, and `"bonus"` are `100%` absent from team draft; assert sub-tasks buffer `-24h` and roll up into parent readiness.

---

## `JRN-32`: Consented Employee Life-Event Note (`DEK_personal` Sealed) & `1:1 Private Only` Check-In Guard

- **Chronological Event Timeline:**
  1. **Wednesday (`16:20`):** Direct report `Karan` emails `To: mahendra@, hr@`: *"Applying for 2 days leave (Thu–Fri) as my father is undergoing cardiac angioplasty tomorrow morning at Ruby Hall Clinic."*
  2. **Explicit Save-Consent Gate (`v1.4` Policy):** Alongside the 1-tap leave approval (`"Approved Karan — wishing your father a smooth procedure"`), the card asks:
     - **`[💙 Set Private 1:1 Check-In Reminder for Monday 9 AM? Yes (Save Privately) | No (Don't Store Health Note)]`**.
  3. Owner taps `[Yes (Save Privately)]` $\rightarrow$ writes `mo2_occasion_events(contact=Karan, kind="HEALTH_FAMILY", consent_confirmed=True, private_1to1_only=True)` encrypted strictly under **`DEK_personal`**.
  4. **Monday (`09:00` — `1:1 Private Only` Lock):** Surfaces quiet prompt *"💙 Private Check-In with Karan"*. **`[Cc: Team]` and group channels are hard-disabled (`private_1to1_only == True`)** so sensitive family health details can **never** be accidentally broadcast to the team!
- **Automated Test Contract (`test_jrn_32_life_event_explicit_save_consent_dek_personal_and_1to1_lock`):**
  - Assert `0` `HEALTH_FAMILY` rows persist if Owner taps `[No]`; assert when saved, row uses `DEK_personal` and `private_1to1_only == True` rejects any multi-recipient/`Cc:` draft staging (`HTTP 422`).

---

## `JRN-33`: Work Anniversaries, Festivals & `30-Day` Bereavement / Crisis Celebration Suppression

- **Actors & Pre-State:**
  - `mo2_occasion_events` + `mo2_tenant_calendars`: `(Priya, WORK_ANNIVERSARY, 5 Years, 29 Nov)` + `DIWALI` company/client festival list.
  - **Sensitive Pre-State:** Direct report `Karan` (or VIP Client `Stefan` from `JRN-50`) had a `BEREAVEMENT` / `CRITICAL_HEALTH` event recorded `11 days ago`.
- **Chronological Event Timeline:**
  1. On `29 Nov`, Priya's 5-Year Anniversary surfaces grounded with her recent `SteelCorp ₹30k/mo` win; sending stamps `last_wished_year = 2026` (`0` duplicate reminders).
  2. **Bereavement Suppression Guard (`v1.4` Policy):** On `DIWALI` morning, `RelationshipAndOccasionEngine` builds the personalized wish queue—and **automatically excludes `Stefan` and `Karan`** from cheerful `"Happy Diwali! Wishing joy and celebration"` batch staging, flagging quietly: **`"🕊️ Skipped festive greeting for Stefan (Bereavement 11d ago — [Send Quiet Thoughtful Note Instead] | [Skip])"`**!
- **Automated Test Contract (`test_jrn_33_anniversary_grounding_and_30d_bereavement_festival_suppression`):**
  - Assert `last_wished_year == 2026` prevents repeat prompts; assert any contact with `BEREAVEMENT / CRITICAL_HEALTH` within `30` days is excluded from celebratory festival broadcast staging.
