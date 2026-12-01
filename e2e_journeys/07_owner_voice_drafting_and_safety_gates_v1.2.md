# End-to-End Journeys — Module 07: Owner-Voice Drafting, Formality Dominance, Safety Gates & External-Send Sync (`JRN-47` – `JRN-53`)

```text
Document ID          : E2E-JOURNEYS-MOD07-MAIL-ORGANIZER-V1
Version              : 1.2.1 (Aligned to d:\MailOrganizer_V2 & SHARED_02 v1.2 StagedDraftDto fields)
Date                 : 2026-12-01
Developer Specs      : d:\MailOrganizer_V2\DeveloperReady\
Workspace            : d:\MailOrganizer_V2
```

## Document Control & Revision History

| Version | Date | Summary of Changes |
| :--- | :--- | :--- |
| **`1.2.0`** | 2026-11-30 | Closed all Module 07 hidden assumptions and formatted for A4 printing:<br>• **`JRN-47` Highest-Formality Dominance on Mixed `Reply-All` & `(Contact, Channel)` Register:** When `OFFICIAL` + `VENDOR` share a thread, register locks to `OFFICIAL` (`OFFICIAL > VIP > CLIENT > VENDOR > STAFF`), and `EMAIL` vs. `WHATSAPP` styles stay separate per contact.<br>• **`JRN-53` Native Gmail Direct-Send Auto-Invalidation (`SUPERSEDED_BY_EXTERNAL_SEND`):** If Owner replies directly inside native Gmail/Outlook while a draft is staged, poller atomically invalidates the staged draft (`0` duplicate replies) and still learns `DQ1` from the actual Gmail-sent reply. |
| **`1.1.0`** | 2026-11-30 | Added Cohort-Bayesian shrinkage ($n/(n+5)$), `1-Tap` confirm on split staff tasks, and blinded `DQ1` telemetry. |
| **`1.0.0`** | 2026-11-29 | Initial baseline `JRN-43`–`JRN-49` in `plan/e2e_journeys_v1.2/`. |

```mermaid
%%{init: {'theme': 'neutral', 'themeVariables': {'fontSize': '13px'}, 'flowchart': {'curve': 'linear', 'nodeSpacing': 26, 'rankSpacing': 30}}}%%
flowchart TB
    Intent["Owner Intent\n(Pill / Hinglish Voice)"] --> Style["Select Style Profile:\n(Contact, Channel) +\nHighest-Formality on Reply-All"]
    Style --> Gen["Compose Draft +\nSplit Internal Sub-Tasks"]
    Gen --> Gate["Layer-2 Deterministic Verifier:\nDQ2 Cliche | DQ4 Asks | DQ5 Numbers\nAttachment Check | Mixed-Domain Split"]
    Gate --> Stage["Staged Draft (ETag v1)\nAuto-Cancel if Sent in Native Gmail"]
```

---

## `JRN-47`: `(Contact, Channel)` Style Fidelity & Highest-Formality Dominance on Mixed `Reply-All`

- **Actors & Pre-State (`u_101/vault.db`):**
  - **Contact A (`dy-director@midc.gov.in` — `OFFICIAL`):** `EMAIL` median `78`w, `"Respected Sir,"`, `"Yours faithfully,\nMahendra Gurav\nManaging Director"`.
  - **Contact B (`vikram@maharashtrametals.co.in` — `VENDOR`):** `EMAIL` median `19`w (`"Hi Vikram, ... Thanks, MG"`), `WHATSAPP` style Romanized Hinglish (`"Vikram bhai, subah bhej dena"`).
  - **Contact C (`claire@rosstech.de` — `CLIENT`, $n=2$):** Bayesian blend $w=2/7$ $\rightarrow$ `48`w, `"Dear Claire,"`, `"Warm regards,\nMahendra"`.
- **Chronological Event Timeline:**
  1. **1:1 Replies:** Confirming `Thu 04 Dec 11:00 AM` separately produces `~75w` formal English for MIDC, `~18w` crisp English email for Vikram (never leaking WhatsApp `"Vikram bhai"` into Email!), and `~46w` executive English for Claire.
  2. **Mixed-Cohort `Reply-All` Branch (`Highest-Formality Dominance`):** `vikram@` emails `To: mahendra@`, **`Cc: dy-director@midc.gov.in`** regarding industrial plot steel unloading. Because `OFFICIAL` (`dy-director@midc.gov.in`) is on `Cc:`, `BayesianStyleRetriever` enforces `OFFICIAL > VENDOR` dominance—addressing Vikram professionally (`"Dear Mr. Deshmukh, ... Yours sincerely, Mahendra Gurav, Managing Director"`) instead of casual `"Thanks, MG"`!
- **Automated Test Contract (`test_jrn_47_channel_style_isolation_and_highest_formality_reply_all`):**
  - Assert `1:1` drafts satisfy `0.7 <= words / L_r <= 1.3` and WhatsApp Hinglish never leaks into `EMAIL`; assert mixed `VENDOR + OFFICIAL` `Reply-All` uses `OFFICIAL` formality envelope.

---

## `JRN-48`: Hinglish Voice-Note Dictation with Multi-Action Split, `1-Tap` Delegate Confirm & Readback

- **Chronological Event Timeline:**
  1. Owner records 9s Hinglish voice note on Vikram's PO #884 email: *"Arrey Vikram ko bol do PO 884 four point two lakh pe approved hai Friday delivery ke saath, aur Meera ko message daal do ki aaj sham tak unka 30 percent advance NEFT kar de."*
  2. Splits cleanly into `(1)` clean English email draft to Vikram (`0` verbatim `"bol do"` leak) + `(2)` `DELEGATED_WATCHING` task & WhatsApp preview to Meera, showing readback chips `[PO: #884]`, `[₹4,20,000]`, `[30% Today]`, `[Friday]` — executing only when Owner taps **`[Approve Email + Send WA Task to Meera]`**.
- **Automated Test Contract (`test_jrn_48_hinglish_voice_multi_action_split_and_zero_verbatim_leak`):**
  - Assert `"bol do"` is absent from email; assert `0` sends occur before Owner's tap.

---

## `JRN-49`: Multi-Ask Completeness Guard (`DQ4 = 100%` Ask Coverage)

- **Chronological Event Timeline:**
  1. Claire asks 3 questions (`±0.02mm` tolerance, `12 Dec` PPAP ship date, holiday QA contact). Owner's quick dictation answers only #1 & #2.
  2. `DraftSafetyVerifier` highlights **Unanswered Question #3** with `1-Tap` `[Name Amit (QA Lead)]` | `[Defer ("Will confirm Monday")]` so final draft achieves `DQ4 = 100%`.
- **Automated Test Contract (`test_jrn_49_incomplete_ask_coverage_caught_and_resolved`):**
  - Assert missing Ask #3 is flagged prior to send and resolved to `DQ4 == 100%`.

---

## `JRN-50`: Emotional / Bereavement / Heated Conflict Thread — Automatic Step-Back Mode

- **Chronological Event Timeline:**
  1. Client partner `Stefan` writes that his elder brother passed away (or co-founder sends heated conflict mail).
  2. `EmotionalSensitivityDetector` suppresses AI-ghostwritten paragraphs (`draft_mode = OWNER_WORDS_TALKING_POINTS`), offering 3 quiet talking-point bullets + natural greeting so the user speaks/types genuine words.
- **Automated Test Contract (`test_jrn_50_emotional_thread_suppresses_ghostwriting`):**
  - Assert `draft_mode == "OWNER_WORDS_TALKING_POINTS"` and `0` AI condolence paragraphs are staged.

---

## `JRN-51`: Layer-2 Deterministic Safety Post-Gates (`Clichés + Stale Numbers + Missing Attachments`)

- **Chronological Event Timeline:**
  1. Candidate draft containing `"I hope this email finds you well / delve"`, stale `₹4,500/ton` (vs active `₹4,200/ton`), and `"attached"` with `attached_vault_ids == []` is intercepted by Layer-2 gates (`DQ2 = 0`, `DQ5 = 0`, `HTTP 422` if `"attached"` remains without a file).
- **Automated Test Contract (`test_jrn_51_layer2_cliche_stale_number_and_attachment_gates`):**
  - Assert `dq2_cliche_count == 0`, `dq5_ungrounded_number_count == 0`, and missing-attachment send returns `422`.

---

## `JRN-52`: Mixed External + Internal `Reply-All` Blast-Radius Guard

- **Chronological Event Timeline:**
  1. Thread has external `vikram@steelcorp.com` + internal CFO `sunita@apexindustrial.in`; Owner dictates internal margin note (`"keeps 24% gross margin"`).
  2. Verifier displays **`⚠️ MIXED EXTERNAL + INTERNAL RECIPIENTS`** banner with `1-Tap` **`[Split: External Reply to Vikram (0% Margin Info) + Internal Note to Sunita]`**.
- **Automated Test Contract (`test_jrn_52_mixed_domain_blast_radius_and_split_guard`):**
  - Assert `mixed_domain_warning == True` fires and `[Split]` strips `"24%"` from external draft.

---

## `JRN-53`: Manual Edit `DQ1` Learning & Native Gmail Direct-Send Auto-Invalidation (`SUPERSEDED_BY_EXTERNAL_SEND`)

- **Chronological Event Timeline:**
  1. **Sub-Flow A (`DQ1` Bayesian Learning):** Owner trims `arjun@nova.in` draft from `42w ("Dear Arjun,")` to `20w ("Arjun,")` $\rightarrow$ `DQ1 = 0.48` recorded, scalar `median_dq1` updated in `mo2_tenant_user_telemetry`, next draft stages at `~22w ("Arjun,")` with `DQ1 <= 0.10`.
  2. **Sub-Flow B (User Replies Directly in Native Gmail App — Anti-Double-Send Guard):**
     - `StagedDraftRecord(draft_99, status="STAGED")` is waiting on Owner's Mobile Card for `thread_505`.
     - Owner opens native Gmail on laptop and sends a reply directly on `thread_505` at `14:20`.
     - At `14:21`, `PollerDaemon` ingests the new `SENT` message on `thread_505` $\rightarrow$ **atomically transitions `draft_99` to `SUPERSEDED_BY_EXTERNAL_SEND`**, marks card `"✅ Already Replied in Gmail at 2:20 PM"` (blocking any accidental second send if Owner taps an old mobile tab!), and still computes style learning from the actual Gmail-sent reply!
- **Automated Test Contract (`test_jrn_53_dq1_evolution_and_native_gmail_send_autoinvalidation`):**
  - Assert subsequent `arjun@nova.in` draft achieves `DQ1 <= 0.15`; assert ingesting an external `SENT` message on `thread_505` flips `draft_99.status == "SUPERSEDED_BY_EXTERNAL_SEND"` and rejects late `[Approve & Send]` taps with `HTTP 409`.
