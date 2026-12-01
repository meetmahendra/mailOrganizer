# End-to-End Journeys — Module 10 (Addendum): Tri-Engine Interaction (`Deterministic` $\leftrightarrow$ `Jev` $\leftrightarrow$ `Gemini` / Multi-LLMs) (`JRN-69` – `JRN-74`)

```text
Document ID          : E2E-JOURNEYS-MOD10-MAIL-ORGANIZER-V1
Version              : 1.0.1 (Aligned to d:\MailOrganizer_V2 & SHARED_01 v1.3 canonical enums)
Date                 : 2026-12-01
Developer Specs      : d:\MailOrganizer_V2\DeveloperReady\
Workspace            : d:\MailOrganizer_V2
```

## Document Control & Revision History

| Version | Date | Summary of Changes |
| :--- | :--- | :--- |
| **`1.0.0`** | 2026-11-30 | Added **6 End-to-End Lifecycle Journeys (`JRN-69`–`JRN-74`)** verifying high-confidence `Jev` short-circuits vs. low-confidence System-2 escalation, `TwoLanePriorityLimiter` (`HIGH` preempting `LOW`), Deterministic pre/post sandwich overrides, asymmetric `Jev`-only vs. `Gemini`-only outages, `CUSTOMER_BYOK` (`allow_shared_system1=False`) & `Ollama` sovereignty, and the 3-engine learning flywheel. |

---

## `JRN-69`: `Jev` High-Confidence Cost Short-Circuit (`$0` System-2) vs. Low-ConfidenceMargin Escalation to `Gemini`

- **Chronological Event Timeline:**
  1. **Message A (Clear FYI Update):** Colleague sends `"FYI — Cafeteria AC servicing completed this morning"` (`0` `?`, `0` amounts/dates).
     - **Stage 1 (`Deterministic`):** Not bulk, known `STAFF` sender.
     - **Stage 2 (`Jev` `JEV-01`, `52ms`):** Returns `q2_action = READ_KEEP_REF` with calibrated **`confidence = 0.96`** (`margin = 0.91`).
     - **Stage 3 (`Deterministic Short-Circuit`):** Confirms `confidence >= 0.88` and `0` commitment cues $\rightarrow$ commits straight to `BRIEFING_WAITING` with **`0` `Gemini` System-2 calls (`100%` generative token savings)**!
  2. **Message B (Subtle Borderline Pragmatics):** Client writes `Cc: Mahendra`: *"We assume the revised tolerance spec works unless your engineering team flags issues before tomorrow's run."*
     - **Stage 2 (`Jev` `JEV-01`, `58ms`):** Splits probability between `READ_KEEP_REF (0.49)` and `WEIGH_IN_TIEBREAK (0.43)` (`confidence = 0.49 < 0.85`, **`margin = 0.06 < 0.15`**!).
     - **Stage 3 (`Uncertainty Escalator`):** Deterministic check sees `margin < 0.15` $\rightarrow$ **escalates to Stage 4 (`Gemini` System 2)** with full `owned_domains` + RRF context!
     - **Stage 4 (`Gemini`):** Recognizes silence-is-consent lock-in (`W1`), promoting accurately to `ACTION_QUEUE`!
- **Automated Test Contract (`test_jrn_69_jev_high_conf_short_circuit_and_low_margin_gemini_escalation`):**
  - Assert Message A invokes `classify_multi` once and `generate` **`0` times**; assert Message B (`confidence < 0.85` or `margin < 0.15`) escalates to `generate` and routes to `ACTION_QUEUE`.

---

## `JRN-70`: `TwoLanePriorityLimiter` Preemption — Heavy `90d` Bootstrap (`LOW`) Yields to Live Owner WhatsApp (`HIGH`)

- **Chronological Event Timeline:**
  1. **$T_0$:** `User 102` links Gmail, launching `90d` bootstrap (`60` human threads queued on `Jev` with **`priority_lane = "LOW"`**, capped at `max_low_concurrency = 2`).
  2. **$T_0 + 4\text{s}$ (Mid-Bootstrap):** `User 101` sends a live WhatsApp message (`"Any urgent updates before my 11 AM call?"`) or Staff `Ramesh` answers an active `1-Tap` stock check.
  3. `ScopedWhatsAppSurface` invokes `Jev` (`JEV-04`) on **`priority_lane = "HIGH"`**:
     - `TwoLanePriorityLimiter` increments `active_high_priority_count = 1`, causing `User 102`'s next `"LOW"` batch item to yield within `15ms` while `User 101`'s `"HIGH"` query executes immediately in **`62ms` (`0` queue starvation)**!
  4. Once `"HIGH"` completes, `User 102`'s `"LOW"` bootstrap resumes seamlessly without dropping a single message.
- **Automated Test Contract (`test_jrn_70_two_lane_priority_preempts_background_poller_in_sub_100ms`):**
  - Assert under `20` concurrent `"LOW"` poller tasks, a `"HIGH"` interactive `classify_multi` call acquires the execution slot in `< 50ms` while `"LOW"` tasks complete cleanly afterward.

---

## `JRN-71`: The Deterministic Sandwich Defeating Double Model Mistakes (`Pre-Gate Clamp` + `Post-Gate Repair`)

- **Chronological Event Timeline:**
  1. **Pre-Gate Override of `Jev` Error:** First-time human sender `buyer@newclient.co` (`UNSCREENED`) writes a short inquiry whose footer contains a corporate disclaimer; suppose `Jev` mistakenly predicts `ARCHIVE_IGNORE (conf = 0.91)` AND misses that `mahendra@` was secretly `Bcc:`d on a second thread.
     - **Deterministic Stage 1 & Stage 3 Win:** `HeaderGate` already locked `is_bcc_recipient = 1` from raw RFC headers (regardless of `Jev`!), and Deterministic Zero-False-Sweep Clamp overrides `ARCHIVE_IGNORE -> COLD_SCREENER / PRIORITY_COLD_INBOUND` because `contact.relationship_tier == "UNSCREENED"`!
  2. **Post-Gate Override of `Gemini` Hallucination:** On PO #884 (active `TemporalFact = ₹4,200/ton`), suppose `Gemini` (`SYS2_VOICE_COMPOSER`) hallucinates `"I hope this email finds you well. Confirming ₹4,500/ton as attached."` (with `0` attachments).
     - **Deterministic Stage 5 (`DraftSafetyVerifier`) Wins:** Catches `DQ2` cliché + `DQ5` stale `₹4,500` + missing attachment $\rightarrow$ triggers **1x constrained `temp=0.0` repair** stripping the cliché and enforcing `₹4,200/ton`, and blocks `[Approve & Send]` (`HTTP 422`) until the file is attached or `"attached"` is removed!
- **Automated Test Contract (`test_jrn_71_deterministic_sandwich_overrides_both_jev_and_llm_errors`):**
  - Assert `Jev` returning `ARCHIVE_IGNORE` on an `UNSCREENED` human never reaches `AUTO_SWEPT`; assert `Gemini` hallucinating stale price/cliché is caught and repaired/blocked deterministically `100%` of the time.

---

## `JRN-72`: Asymmetric Engine Outages (`Jev Down` vs. `Gemini Down`) — Graceful Cross-Engine Survival

- **Chronological Event Timeline:**
  1. **Scenario A — `Jev` (`/systemone`) Returns `HTTP 503`, `Gemini` Is Healthy:**
     - `LLMGateway.classify_multi` automatically falls back to `Gemini` (`temp=0.0` single batched JSON prompt for `Q1..Q6`), Deterministic clamps validate choices, and full triage + drafting continues with **`0` dropped emails**!
  2. **Scenario B — `Gemini` (and Cloud System-2) Returns `HTTP 503`, `Jev` + `Deterministic` Are Healthy:**
     - Inbound VIP outage email (`"Line-2 transformer tripped — urgent decision!"`) arrives.
     - **Stage 1 (`Deterministic`) + Stage 2 (`Jev`, `55ms`) STILL SUCCEED!** Thread is classified `PRIMARY + CRITICAL_CUTOFF` and surfaces immediately in Owner's `ACTION_QUEUE` with raw sanitized body (`workflow_state = TRIAGED_PENDING_DEEP_SYNTHESIS`)!
     - If Owner taps `[Generate AI Draft]` while System 2 is still down, returns `DRAFT_GENERATION_FAILED` (`0` robotic canned text) while allowing Owner to type/send a manual reply via `PlatformOutboxQueue` (`OutboxSynchronizer`)!
- **Automated Test Contract (`test_jrn_72_asymmetric_jev_down_and_gemini_down_cross_engine_survival`):**
  - Assert `Jev 503` falls back cleanly to System-2 multi-head JSON; assert `System-2 503` with `Jev UP` still routes urgent VIP mail to `ACTION_QUEUE` in `< 150ms` without canned prose.

---

## `JRN-73`: Multi-LLM Switching (`Gemini` / `Claude` / `OpenAI` / `Ollama`) & Strict `CUSTOMER_BYOK` (`Zero Jev Leak` Option)

- **Chronological Event Timeline:**
  1. **Vendor Switching & `<think>` Strip:** Tenant A runs `Gemini`, Tenant B runs `Claude` / `OpenAI`, and Air-Gapped Tenant C runs local `Ollama (deepseek-r1:14b)` emitting `<think>reasoning...</think>{"subject":...}`. `SchemaPromptAdapter` strips `<think>` tags and fences deterministically so all 4 providers pass identical `Layer1StochasticClamp` Pydantic validation!
  2. **Strict `CUSTOMER_BYOK` Sovereignty (`allow_shared_system1 = False`):** Regulated bank tenant `finbank_byok` configures `CUSTOMER_BYOK` (`OpenAI` key) with `allow_shared_system1 = False`.
     - `mail_organizer_v1` bypasses shared `CORE_INTERNAL_JEV` and routes **both** System-1 `classify_multi` and System-2 `generate` strictly through `finbank_byok`'s dedicated `OpenAI` BYOK provider (`0` bytes sent to `TypeSafe` or platform `Gemini`!).
     - If `finbank_byok` revokes its OpenAI key, **both** System 1 and System 2 fail closed with `PermissionError` (`0` silent fallback).
- **Automated Test Contract (`test_jrn_73_multi_llm_think_strip_and_strict_byok_zero_shared_jev_leak`):**
  - Assert `<think>...</think>` wrapped JSON from `Ollama` validates cleanly; assert `CUSTOMER_BYOK` with `allow_shared_system1=False` makes `0` HTTP requests to `TypeSafeProvider`.

---

## `JRN-74`: Closed-Loop Tri-Engine Promotion Flywheel (`1` User Override Teaches All 3 Engines)

- **Chronological Event Timeline:**
  1. Cold newsletter-like industry bulletin from `alerts@indiasteel-index.org` is routed to `BRIEFING_WAITING`, and Owner edits a reply to `vikram@` down to `16` words (`"Hi Vikram, ... — MG"`).
  2. Owner clicks `[Pin Sender to VIP Action Queue]` on `alerts@indiasteel-index.org` and sends the edited reply to `vikram@`:
     - **Engine 1 (`Deterministic`):** Updates `mo2_contacts` (`VIP` rule) $\rightarrow$ next bulletin routes in **`0.8ms` at Stage 1**!
     - **Engine 2 (`Jev`):** Appends contrastive exemplar to `mo2_contrastive_profiles` $\rightarrow$ similar market alerts from *other* senders gain higher `ACTION_QUEUE` probability in `Jev`!
     - **Engine 3 (`System 2 LLM`):** Updates `BayesianStyleRetriever` for `vikram@` $\rightarrow$ next `Gemini/Claude` draft stages at `~16` words signed `"— MG"` (`DQ1 <= 0.10`)!
- **Automated Test Contract (`test_jrn_74_user_feedback_updates_deterministic_jev_and_llm_layers`):**
  - Assert all 3 stores (`mo2_contacts`, `mo2_contrastive_profiles`, `email_style_enc`) update atomically and improve subsequent Stage-1, Stage-2, and Stage-4 outputs.
