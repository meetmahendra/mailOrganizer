# Step 05A Developer Spec — Formal Pacing, Mobile Card, Vocal Briefing, Omnichannel Webhooks & WA UI (`v1.6`)

```text
Document ID : DEV-STEP-05A-MOBILE-VOCAL-WA-UI-ALGOS-V1
Version     : 1.6.0 (v2.0.12: PROC-U11 Calm Decision-First Mobile/Tablet/Foldable UX per STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC_v1.6.md; prev 1.5.0: v2.0.9: PROC-U09 3-layer progressive disclosure & in-deck-only Relook; prev 1.4.0: v2.0.8: PROC-U08 desktop badge; prev 1.3.0: v2.0.7: PROC-U08 resolved-for-you briefing; prev 1.2.0: HIGH_DELTA_ROLLUP, allow_reply_all, unshared_cloud_link_warning, MissingPromisedAttachmentError 422, & AMOUNT_MISMATCH_HOLD)
Coding Pass : Pass 5A (Load alongside 00_shared/SHARED_01 v1.4, SHARED_02 v1.2, SHARED_03 v1.1, & STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC_v1.6.md ONLY)
Target Code : mail_organizer_v1/domain/pacing_and_breaker.py
              mail_organizer_v1/surfaces/{mobile_card_routes.py, vocal_brief_surface.py, whatsapp_surface.py}
              mail_organizer_v1/surfaces/templates/{mobile_card.html, vocal_brief.html}
Purity Law  : Formal view-state machines, HTTP/WS protocols & concurrency guards (ZERO domain story prose).
```

---

## 1. `PROC-U01`: Calendar-Aware Notification Pacing, Marathon Preemption & Complexity Breaker (`pacing_and_breaker.py`)

1. **Notification Pacing (`compute_delivery_disposition`):**
   - $0 < (T_{\text{next\_mtg}} - T_{\text{now}}) \le 10\text{m}$ with participant overlap $\to$ `PRE_MEETING_DOSSIER` (`90s`).
   - `in_active_meeting == True` $\to$ if `sla_due_utc` satisfies $(T_{\text{sla}} - T_{\text{now}}) \le 45\text{m}$ and `continuous_busy_until_utc >= T_sla - 15m`, return `IMMEDIATE_MASKED_PREEMPT` *(masks all sender names, subjects, and numeric amounts in push payload)*; else `HOLD_FOR_GAP_DIGEST`.
   - `in_active_meeting == False` $\to$ release top **`k <= 3`** queued `ACTION_QUEUE` cards (`IMMEDIATE_FULL`).
2. **Complexity Circuit-Breaker (`evaluate_complexity_mode`):**
   - Password PDF, `ocr_confidence < 0.85`, `(not arithmetic_verified)`, or `alignment_confidence < 0.90` $\to$ `(ComplexityMode.VISUAL_CROP_REVIEW_REQUIRED, allow_one_tap_approve = False)`.
   - `table_row_count > 15` or `contradiction_count >= 4` $\to$ `(ComplexityMode.HIGH_DELTA_ROLLUP, allow_one_tap_approve = False)` *(also exposes `LAPTOP_HANDOFF_REQUIRED` booking `desktop_staged_slot_utc` via `find_next_free_desktop_slot`)*.
   - Otherwise $\to$ `(ComplexityMode.MOBILE_1TAP_SAFE, allow_one_tap_approve = True)`.

---

## 2. `PROC-U02`: Mobile Card Controller, `allow_reply_all`, Drive-Link & Attachment `422` Guards (`mobile_card_routes.py`)

| Convenience Route | Deterministic Controller Algorithm |
| :--- | :--- |
| `GET /mail/triage/{card_token}` | Verifies signed JWT (`HTTP 403` if expired), runs live `PROC-D03.reverify_on_open` + `has_external_sent_reply_since` (`SUPERSEDED_BY_EXTERNAL_SEND`), sets **`allow_reply_all = (not thread.is_bcc_recipient)`**, and renders `mobile_card.html` via `build_templates()`. |
| `POST /mail/triage/{card_token}/stage` | Verifies JWT + CSRF; raises `BccReplyLeakBlockedError` (`HTTP 422`) if `is_bcc_recipient` and external reply requested; runs `PROC-C06` + `PROC-C07`; bumps `draft_version`. |
| `POST /mail/triage/{card_token}/approve` | Validates `{draft_id, expected_draft_version, dispatch_mode, unshared_link_action}`:<br>1. If attachment cue present with `attached_vault_ids == ()`: raise **`MissingPromisedAttachmentError` (`HTTP 422`)**.<br>2. If `unshared_cloud_link_warning == True` and `unshared_link_action == BLOCK_AWAITING_CHOICE`: raise **`UnsharedExternalLinkBlockedError` (`HTTP 422`)** offering `OPEN_DRIVE_SHARING_SETTINGS \| ATTACH_EXPORTED_PDF_COPY \| SEND_LINK_ANYWAY`.<br>3. Atomic `compare_and_swap_draft_status` (`HTTP 409` on stale `draft_version` or native `SENT` drift) for `STAGE_NATIVE_DRAFT` or `SEND_30S_UNDO` (`now_utc + 30s`). |
| `POST /mail/triage/{card_token}/undo` | Atomically reverts `UNDO_HOLD -> STAGED` (`draft_version += 1`) if `now_utc < send_after_utc`, else `HTTP 409`. |
| `POST /mail/triage/{card_token}/one-tap-ask` | Dispatches confirmed redacted ask(s) via `WHATSAPP` or `INTERNAL_EMAIL` (`STAGED_AWAITING_TAP -> PENDING_REPLY`, `workflow_state = AWAITING_INTERNAL_INPUT`, `ball_in_court = DELEGATEE`). |

---

## 3. `PROC-U03`: Modality-2 Hands-Free Vocal Briefing FSM (`vocal_brief_surface.py`)

Routes: `GET /mail/voice-brief/{token}` & `WS /mail/voice-brief/{token}/stream`.
1. **Four Episode Builders:** `MORNING_COMMUTE_3M`, `WEEKLY_COMMITMENT_RADAR`, `PRE_MEETING_90S`, `ADHOC_CATCHUP`.
2. **5-State Streaming Automaton:** `OPENER_12S` $\to$ `ITEM_READ_FIRST` $\xrightarrow{\text{VAD } < 500\text{ms stop}}$ `BARGE_IN_CAPTURE` (RAM-zeroed audio + `PROC-N02` spoken self-correction retraction) $\to$ **`MANDATORY_READBACK`** (`0` direct bypass to `COMMIT_DISPATCH`) $\xrightarrow{\text{explicit confirm}}$ `COMMIT_DISPATCH` (`STAGE_NATIVE_DRAFT` or `SEND_30S_UNDO`).

---

## 4. `PROC-U04`: Omnichannel Webhook Ingress & Scoped WhatsApp Surface (`whatsapp_surface.py`)

| Convenience Webhook Route | Auth & `< 100ms` Ingress Contract |
| :--- | :--- |
| `POST /webhooks/omnichannel/whatsapp-coex` | Meta `X-Hub-Signature-256` (`HTTP 403` on fail) $\to$ enqueues `WA_INBOUND` in **`< 100ms` (`HTTP 200`)**. |
| `POST /webhooks/omnichannel/whatsapp-export` | Signed token/session + `.zip` header/size check $\to$ enqueues `WA_ZIP_IMPORT` in **`< 100ms` (`HTTP 202`)**. |
| `POST /webhooks/omnichannel/calls` | HMAC + DPDP `ConsentProofEnvelope` (`HTTP 403` `ConsentRequiredError` if unconsented, `0` interaction rows written, `mo2_consent_audit` logged) $\to$ RAM-zeroed transcribe + enqueue `CALL_TRANSCRIPT` (`HTTP 202`). |
| `POST /webhooks/omnichannel/meetings` | Identical HMAC + DPDP consent gate + RAM-zeroed buffer $\to$ enqueue `MEETING_TRANSCRIPT` (`HTTP 202` \| `HTTP 403`). |

- **Async Staff-Chase Validation (`JEV-04` `HIGH` lane):**
  - `PARTIAL_ACK` $\to$ keeps `StaffChaseStatus.PENDING_REPLY` and `ThreadWorkflowState.AWAITING_INTERNAL_INPUT`.
  - `AMOUNT_MISMATCH` $\to$ sets `StaffChaseStatus.AMOUNT_MISMATCH_HOLD`, keeps `AWAITING_INTERNAL_INPUT`, blocks auto-confirming full fulfillment, and sends 1-line clarification prompt.
  - `COMPLETE_ANSWER` $\to$ writes `SemanticAtom`, advances `barrier_group_id`, and transitions thread to `READY_TO_SEND` when barrier completes.

---

## 5. `PROC-U05` (v2.0.4 Amendment): ResQ Deck Daily Summary & WhatsApp Count-Only Indication

1. **Draft-Eligibility Gate in Card Controller (`mobile_card_routes.py` & `decision_orchestrator.py`):** Auto-staging or manual `POST .../stage` MUST refuse draft creation/promotion to `READY_TO_SEND` when `ui_zone != ACTION_QUEUE`, `recipient_action in {READ_KEEP_REF, ARCHIVE_IGNORE}`, or the reply target is an automated/`noreply`-pattern mailbox; non-reply Tier 1 cards render decision controls only.
2. **ResQ Deck Daily Summary & Cleared Drawer (`mobile_card.html`):** Render Tier 2 (`BRIEFING_WAITING`) consolidated into a crisp **Handled For You** summary section (grouped by alert/topic series with latest state and expandable members) plus a collapsible **Cleared** (`AUTO_SWEPT`) count drawer, both offering a 1-tap **"This needed me"** promote action (`POST .../reopen`).
3. **WhatsApp Indication Only (`wa_coex_ingress.py` / `whatsapp_surface.py`):** WhatsApp pushes short actionable counts + top indicator + `cta_url` **"Open ResQ Deck"** button only (`0` full Tier 2 daily-summary prose inside WhatsApp); nonexistent Meta utility templates MUST NOT loop infinitely in `platform_outbox.db` (`404 #132001`).

---

## 6. `PROC-U06` (v2.0.5 Amendment): Type-Aware Mobile ResQ Cards & Alert Actions

1. **Three Card Kinds (`CardKind`):**
   - `REPLY` (`draft_eligible == True`): shows who/what/why, asks & decision option pills, on-demand voice dictation studio (`Remove last line`, `Clear all`, spoken edits), compact draft preview, and bottom decision ribbon (`Send reply`, `🎤`, `Later`, `Done`, `⇄ Tools`).
   - `ALERT` (`draft_eligible == False` and automated/critical/alert series): omits the voice dictation studio and all reply/stage-desktop controls; shows **What changed** (series timeline + current state), **Why it needs you**, latest-first updates feed, folded raw email, and bottom decision ribbon (`Open source ↗`, `✓ Done`, `💤 Later`, `✕ Not needed`, `⇄ Tools`).
   - `INFO` (`BRIEFING_WAITING` / `AUTO_SWEPT`): surfaced in compact grouped rows inside the **Queue, Handled & Cleared** sheet with `This needed me` (`POST .../reopen`), never consuming deck slots as a reply card.
2. **Snooze Presets & Safe Source Links:** Snooze sets `resurface_at_utc` using `ClockPort` in the owner's timezone (`18:00` today, `09:00` tomorrow, `09:00` next Monday); `PollerDaemon` promotes expired snoozes back to `ACTION_QUEUE`. `Open source` extracts the primary `https://` action URL only when its host matches the sender's domain or an allowlisted console host, falling back to the Gmail thread URL (`0` open redirects).

---

## 7. `PROC-U07` (v2.0.5 Amendment): Desktop 4-Pane Similar-Email Panel & Grouped Lanes

1. **Lead Row & Detail Pane (`desktop_workspace.html`):** Folded lead threads display a `×N similar` badge in Lane 2 and a **Similar emails (N)** table in Lane 3 listing folded series/fingerprint members (newest first) with per-row `Open` and `Reopen` (`This needed me`) controls.
2. **Grouped Handled / Cleared Lanes:** Lane 2 groups repeated alerts/notices by `series_key` or `triage_fingerprint` (`title ×N`) with inline expand toggle and group `This needed me`, while Lane 4 renders `Open source`, `Mark done`, `Snooze`, `Not needed`, and a `Reply is off` notice when `draft_eligible == False`.

---

## 8. `PROC-U08` (v2.0.7 Amendment): "Resolved For You" Briefing & Close-After-Brief

Pairs with STEP_04C `PROC-C11`.

1. **Briefing group.** ResQ Deck context exposes `resolved_briefs`: every thread with `overlay_meta.brief_pending == True` (`BRIEFING_WAITING` / `RESOLVED`), newest first, max `10`, each with `subject`, `resolution_summary`, `resolved_series_member_count`, `card_url`, `reopen_url`. Rendered **above** the *Handled For You* drawer as **Resolved for you** (open by default).
2. **Close-after-brief.** After the deck context is built for an authenticated owner render, each listed thread is patched `brief_pending = False`, `briefed_at_utc = clock.now_utc()` (idempotent; briefing happens exactly once). Closed threads move to the regular *Handled For You* drawer; `This needed me` reopens.
3. **Desktop (v1.4).** Resolved lane rows with `brief_pending` show a `Resolved — new` badge; rendering the workspace snapshot then performs the same close-after-brief patch (`brief_pending = False`, `briefed_at_utc`).
4. **WhatsApp.** Count-only indication (STEP_05A §5) includes `N resolved` without bodies; summaries live only in the ResQ Deck.

---

## 9. `PROC-U09` (v2.0.9 Amendment): 3-Layer Progressive Disclosure & In-Deck `↻ Relook` Congruence

1. **In-Deck-Only `↻ Relook` (`POST /mail/triage/{card_token}/relook`):**
   - Rendered strictly **inside the active opened card** (Bottom Decision Ribbon `Tools` set) — **NEVER** on Handled, Resolved, or Cleared drawer list rows.
   - Logs `OwnerActionKind.RELOOK_TRIAGE`, invokes `relook_and_sync_thread`, and re-renders the updated card with a delta banner (`Synced +K messages · Zone`).
2. **3-Layer Progressive Disclosure Across `REPLY`, `ALERT` & `INFO` Cards:**
   - **Layer 1:** Story-so-far progression chips + net latest delta + `⚠ N bounced` chip.
   - **Layer 2:** Latest-first milestone digest (`×N` identical alert reminders collapsed with `[Show N ▾]`; long conversations distilled to key turns with `[Show K earlier ▾]`).
   - **Layer 3:** Per-milestone `[Raw ↗]` / `[Reference ▾]` compact scrollable raw reference viewer (`max-height: 150px`) + `Open in Gmail ↗`.

---

## 10. `PROC-U11` (v2.0.12 Amendment): Calm Decision-First Mobile, Tablet & Foldable UX

Normative companion specification: `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC_v1.6.md`.

1. **Zero Exposed Enum Clutter & Passive Top Bar:** Suppress internal workflow/ball/complexity enums on the decision canvas; render a passive `< 12%` viewport progress header (`1 / N` dots) with zero required top-corner reaches.
2. **Boxless Editorial Main Message:** Render a bold 1-line decision verdict (`verdict_headline`) + clean canvas prose (`editorial_summary`) with automatic 3-line clamp and inline `Read more ▾ / Show less ▴` toggle when prose exceeds 3 lines (`is_long_summary`).
3. **Unfolded Middle Cognitive Zone (Zero Flood):**
   - **Single-Row Horizontal-Scroll Key Changes Rail:** Impact-ordered (`Money/Deadlines -> SLA/Dates -> Terms`), neutral outline chips preserving faint strikethrough (`cnt_clean -> rev_clean`), soft right-edge peek fade, tap-to-cite Story highlight, and `All N ▾` modal `<dialog closedby="any">` sheet.
   - **Soft Borderless Latest-First Story Thread:** Height-bounded newest-first scroll feed with per-turn folded `mobile-reference-drawer` (`Raw ↗`) and header `Original ↗` modal `<dialog closedby="any">`.
4. **Auto-Adaptive Bottom Decision Ribbon (`0px` Same-Spot Toggle):**
   - Passive 3-gesture anti-jitter thumb-side detector (`x < 0.42` left / `x > 0.58` right, `220ms` settle-only commit, silent horizontal ribbon-swipe override, persisted in `localStorage`) docks `🎤` and the fixed-width `⇄ Tools / ⇄ Decide` toggle to the active thumb with zero visible hand-switch clutter.
   - Native `<dialog closedby="any">` sheets (with pre-`closedby` pointer outside-bounds fallback and `overscroll-behavior: contain` scroll chaining prevention) house Voice Studio, Edit Reply, Snooze, Queue & Briefs, All Changes, Clue, and Original Reference.
5. **4-Class Responsive Layout:** Handset Portrait (`< 640px`), Handset Landscape (`640–899px` 2-column zero-scroll), Tablet Split-View (`>= 900px` Left Queue Rail + Calm Canvas), and Foldable Dual-Screen (`@media (horizontal-viewport-segments: 2)` hinge-safe split).
