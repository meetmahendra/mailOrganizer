# End-to-End Journeys — Module 11 (Addendum): Semantic Atoms, Pre-Day-0 Archaeology, Managed Decay, Vocal Briefing & Document Math (`JRN-75` – `JRN-82`)

```text
Document ID          : E2E-JOURNEYS-MOD11-MAIL-ORGANIZER-V1
Version              : 1.0.1 (Aligned to d:\MailOrganizer_V2 & SHARED_01 v1.3 PreT0Bucket literals)
Date                 : 2026-12-01
Developer Specs      : d:\MailOrganizer_V2\DeveloperReady\
Workspace            : d:\MailOrganizer_V2
```

## Document Control & Revision History

| Version | Date | Summary of Changes |
| :--- | :--- | :--- |
| **`1.0.0`** | 2026-11-30 | Added **8 End-to-End Lifecycle Journeys (`JRN-75`–`JRN-82`)** verifying `mo2_semantic_atoms` (`CNT/REV`, `CONDITIONAL`, `SUPERSEDES`, citation-prose recall), Pre-Day-0 6-bucket archaeology + `mo2_projects`, nightly `02:00` managed-forgetting condensation, hands-free `<500ms` barge-in vocal briefing, voice gist pills + native Gmail draft staging + clue injection, invoice arithmetic/visual-crop fallback, ephemeral RAM audio purge + 2-party calendar notice, and dual-channel `O1` `:8090` scorecard parity. |

---

## `JRN-75`: Unified `SemanticAtom` Lifecycle (`CNT` vs. `REV`, `CONDITIONAL` Polarity, `SUPERSEDES` Edge & `100%` Prompt Recall)

- **Chronological Event Timeline:**
  1. **Turn 1 (Email, Oct 12):** Vendor quotes `BOQ_884 = ₹4,500/ton` $\rightarrow$ writes `SemanticAtom(a_1, FACT, AFFIRMED, rev="₹4,500/ton")`.
  2. **Turn 14 (Phone Call, Oct 19):** Amid a 40-message cross-channel negotiation (`>25,000` raw tokens), Vendor agrees *"₹4,200/ton **if** PO releases by Friday, and **do not** charge unloading"* $\rightarrow$ writes:
     - `SemanticAtom(a_2, DECISION, CONDITIONAL, cnt="₹4,500/ton", rev="₹4,200/ton if PO by Friday")` + `AtomRelation(a_2 -> SUPERSEDES -> a_1)` (`a_1.valid_until_utc` set).
     - `SemanticAtom(a_3, CONSTRAINT, NEGATED, rev="Zero unloading fee")`.
  3. **Turn 41 (Conflicting Invoice, Oct 22):** Vendor bills `₹4,450/ton` + `₹8,000 unloading`. Instead of truncating raw thread text, Context Packer injects active `citation_prose_atom_enc` lines (`< 180` tokens total!), rendering the **4-Row `CNT` (`₹4,200/ton`) vs. `REV` (`₹4,450/ton`) Card Table** and catching **both** the `₹250/ton` hike and the violated `NEGATED` unloading constraint!
- **Automated Test Contract (`test_jrn_75_semantic_atom_cnt_rev_supersedes_and_citation_prose_recall`):**
  - Assert `mo2_atom_relations` records `a_2 SUPERSEDES a_1`; assert `100%` recall of both `a_2` (`CONDITIONAL`) and `a_3` (`NEGATED`) inside the `<6,000`-token prompt even when raw history exceeds `30,000` tokens.

---

## `JRN-76`: Pre-Day-0 6-Bucket Archaeology (`Rescuing Forgotten Threads` vs. `Muting Ignored Cold Mail`) & `mo2_projects` Grouping

- **Chronological Event Timeline:**
  1. During Day-0 `90d` bootstrap (+ optional 6-month 1:1 WhatsApp Coexistence import), mailbox contains:
     - **Thread X (`Day -24`):** Known client `RossTech` asked *"Can you share updated ISO cert?"* — Owner read it on phone and forgot to reply (`BURIED_UNCLOSED_FORGOTTEN_15_TO_90D`).
     - **Thread Y (`Day -19`):** Unknown outbound vendor `pitch@cloud-agency.io` sent 3 unanswered follow-ups that Owner intentionally ignored (`INTENTIONALLY_IGNORED_COLD_1_TO_90D`).
     - **Threads Z1, Z2, Call Z3:** Steel supplier, civil contractor, and electrical vendor discussing `"Plant-2 Expansion"`.
  2. **Pipeline Execution:**
     - Clusters `Z1, Z2, Z3` automatically under `mo2_projects("Plant-2 Expansion")`.
     - Surfaces **Thread X** in Day-1 **`"Rescued Forgotten Open Threads"`** (`[Reply Now | Mark Done Offline]`), while keeping **Thread Y** muted in `COLD_SCREENER` (`0` false overdue tasks!).
- **Automated Test Contract (`test_jrn_76_pre_t0_six_bucket_archaeology_and_project_workstream_clustering`):**
  - Assert `Thread X` (`BURIED_UNCLOSED_FORGOTTEN_15_TO_90D`) surfaces for rescue while `Thread Y` (`INTENTIONALLY_IGNORED_COLD_1_TO_90D`) generates `0` `mo2_commitments`; assert `Z1..Z3` share one `project_id`.

---

## `JRN-77`: Nightly `02:00` Managed-Forgetting Condenser (`HOT -> WARM -> CONDENSED_ARCHIVE`) & Contrastive Refresh

- **Chronological Event Timeline:**
  1. Project `"FY25 Office Painting"` (`proj_12`) and its `18` `SemanticAtom`s were marked `COMPLETED` `35` days ago (`0` recent hits).
  2. At `02:00` local time (`ClockPort` advanced `+35d`), `MaintenanceDaemon` runs exponential decay ($A_{35} = e^{-1.75} = 0.17 \rightarrow < 0.15$ on Day 38):
     - Compresses the `18` atoms into `proj_12.condensed_digest_enc`, transitions `memory_tier -> CONDENSED_ARCHIVE`, and evicts those `18` stale rows from active `:memory:` `FTS5` (keeping active working-memory search razor-sharp while preserving full encrypted history on disk for explicit archive lookup!).
     - Simultaneously refreshes `mo2_contrastive_profiles` `Pos/Neg` exemplars and records `tier1_overridden_by_tier2` drift ratio in `mo2_tenant_user_telemetry`.
- **Automated Test Contract (`test_jrn_77_nightly_managed_forgetting_condensation_and_contrastive_refresh`):**
  - Assert closed `>30d` atoms decay to `CONDENSED_ARCHIVE` and leave `:memory:` `FTS5` active working set while remaining decryptable via explicit project archive view.

---

## `JRN-78`: Modality 2 — Hands-Free Commute Vocal Briefing (`<500ms` VAD Barge-In & Mandatory Safety Readback)

- **Chronological Event Timeline:**
  1. At `08:45` during morning drive, Owner taps `[🎧 Start 3-Min Commute Audio Brief]` (`/mail/voice-brief/{token}`).
  2. **Step 1 (`Summarize-Both` Opener):** Speaks 12s overview: *"Good morning Mahendra—3 decisions ready, including SteelCorp's 4 PM cutoff, plus 18 bulk updates swept."*
  3. **Step 2 (`Read-First` + `<500ms` Barge-In):** Halfway through Item #1 (*"SteelCorp revised TMT steel to ₹4,450 versus Tuesday's ₹4,200 call..."*), Owner interrupts verbally: *"Hold the 4,200 call rate and attach Tuesday's signed sheet."*
  4. Playback halts in `< 500ms`; composer stages the reply with `Rate_Card_Oct19.pdf` and speaks **Step 3 (1-Sentence Safety Readback):** *"Staging reply to Vikram holding ₹4,200 per ton with Oct 19 rate card attached—say 'Send' for 30-second undo, or 'Save Draft'."*
  5. Owner says *"Save Draft"* $\rightarrow$ saves cleanly and advances to Item #2!
- **Automated Test Contract (`test_jrn_78_hands_free_vocal_briefing_barge_in_and_safety_readback`):**
  - Assert barge-in event halts audio stream state in `< 500ms` and **never** dispatches external mail without passing the explicit post-readback confirmation turn.

---

## `JRN-79`: Voice "Ramble Box" Gist Pills, Track-Changes Diff, Clue Injection & `[Stage in Native Gmail Drafts]`

- **Chronological Event Timeline:**
  1. **Clue Injection (`provide_context_or_relook`):** Client references an offline lunch agreement (`0` vault hits). Owner taps `[Inject Clue / Fact]` and speaks *"Agreed 45-day credit at Marriott lunch on Monday"* $\rightarrow$ creates `MANUAL_NOTE` `SemanticAtom` and refreshes card pills immediately!
  2. **Gist Pills & Track Changes:** Owner holds `[🎙 Speak Nuance]` and rambles across 3 points with a self-correction (*"Tell them 10th Dec—actually make it 12th Dec—and copy Priya"*). UI extracts editable **Gist Pills** (`[Date: 12 Dec]`, `[Credit: 45 Days]`, `[Cc: Priya]`) and highlights modified draft clauses in `<ins>` **Track-Changes** markup!
  3. **Progressive-Trust Native Draft (`STAGE_NATIVE_DRAFT`):** Cautious Day-1 Owner clicks **`[📥 Stage in Native Gmail Drafts]`** instead of direct send $\rightarrow$ `GmailRestAdapter.create_draft` writes the MIME draft directly into the user's native Gmail `Drafts` folder (`native_draft_id_enc` stored)!
- **Automated Test Contract (`test_jrn_79_voice_gist_pills_track_changes_clue_inject_and_native_gmail_draft`):**
  - Assert spoken self-correction (`"10th—actually 12th"`) yields `[Date: 12 Dec]` gist pill (`0` `"10th"` in draft); assert `[Stage in Native Gmail Drafts]` calls Gmail `/users/me/drafts` (`0` `/messages/send` calls).

---

## `JRN-80`: Broken Invoice Arithmetic (`sum(rows) != stated_total`) & `<90%` Scan $\rightarrow$ Cropped Visual PDF Snapshot

- **Chronological Event Timeline:**
  1. Vendor emails `Invoice_991.pdf` listing 4 line items (`₹1,00,000 + ₹1,50,000 + ₹80,000 + ₹40,000 = ₹3,70,000`), **but the bottom `Grand Total` prints `₹4,10,000`** (`₹40,000` arithmetic error — or a stamped scan with `alignment_confidence = 0.82 < 0.90`).
  2. Deterministic `AttachmentScannerAndOcrAdapter` catches `|3,70,000 - 4,10,000| = 40,000 > 1.0` (`arithmetic_verified = 0`)!
  3. **Hard CFO Safeguard:** Locks 1-tap `[Approve Payment]`, crops the PDF table region into `visual_crop_png_enc`, and displays: **`"🛑 Invoice Math Discrepancy: Line items sum to ₹3,70,000 vs. stated total ₹4,10,000"`** with inline cropped table preview + `[Query Vendor on ₹40k Difference]` | `[Assign Audit to Meera]`.
- **Automated Test Contract (`test_jrn_80_invoice_arithmetic_mismatch_locks_pay_and_renders_visual_crop`):**
  - Assert `arithmetic_verified == 0` sets `allow_one_tap_approve == 0`, populates `visual_crop_png_enc`, and surfaces the exact `₹3.70L vs ₹4.10L` delta.

---

## `JRN-81`: Ephemeral RAM-Only Audio Purge (`Zero Disk Audio`), Dual-Granularity Recap & `2-Party` Calendar Notice

- **Chronological Event Timeline:**
  1. Tenant in California/EU sets `dpdp_consent_mode = "TWO_PARTY_EXPLICIT_NOTICE"`. When Owner schedules a meeting via `GoogleCalendarAdapter`, invite description automatically includes `"Note: AI meeting summary & commitment capture active"`.
  2. During local loopback / companion call ingestion (`12 MB` PCM/OGG buffer in RAM), `CallAndMeetingWebhookAdapter` transcribes in memory, extracts **Dual-Granularity Recaps** (`recap_highlights_enc` 3-bullet executive summary + `recap_topic_minutes_enc` structured minutes) and `SemanticAtom`s, and **zeroes the `memoryview` audio buffer in `finally:`** (even if an exception occurs mid-transcription!).
- **Automated Test Contract (`test_jrn_81_ephemeral_ram_audio_zeroed_dual_recap_and_two_party_invite_notice`):**
  - Assert `0` `.wav/.ogg/.mp3` files or raw audio blobs exist anywhere on disk or in `vault.db`; assert `memoryview` buffer is zero-filled post-call; assert `TWO_PARTY_EXPLICIT_NOTICE` appends disclosure text to calendar invites.

---

## `JRN-82`: Dual-Channel `1-Tap` Staff Ask (`WhatsApp` $\oplus$ `Internal Email`) & `100%` `:8090` `ProductScorecard` Parity

- **Chronological Event Timeline:**
  1. Inbound client email has an `O1` gap (`"Confirm batch #44 hardness value"`) owned by QA Engineer `Amit` (`amit@apexindustrial.in`, who has **no WhatsApp linked** — or system is executing against `SyntheticOrgSimulatorv1` `:8090` where `dq_product_evaluator.py` grades `o1_chase_routing_pct` via Gmail `to: amit@apexindustrial.in`).
  2. `GapAndOneTapChasePolicy` auto-selects `delivery_channel = "INTERNAL_EMAIL"` (while offering `[Switch to WhatsApp]` whenever E.164 exists), staging: **`[1-Tap Email Amit: "Quick check: what is the hardness value on Batch #44?"]`** (`0` confidential client fee leakage).
  3. Owner taps $\rightarrow$ dispatches internal email via Gmail sandbox/API (`thread_internal`), correlates Amit's email reply back to the parent client card, and achieves **`100%` pass across all 5 `ProductScorecard` metrics (`dq5_grounding_pct = 100%`, `dq6_redundant_ask_count = 0`, `o1_chase_routing_pct = 100%`, `bitemporal_current_value_pct = 100%`, `o3_invented_answer_count = 0`)**!
- **Automated Test Contract (`test_jrn_82_dual_channel_email_staff_ask_and_simulator_8090_full_scorecard`):**
  - Assert `delivery_channel == "INTERNAL_EMAIL"` dispatches via `MailboxPort` to `amit@apexindustrial.in` and correlates reply; assert `evaluate_product()` from `dq_product_evaluator.py` scores `100%` / `0` errors across `G1–G3`, `O1`, `O3`, and `CNT/REV` conflicts.
