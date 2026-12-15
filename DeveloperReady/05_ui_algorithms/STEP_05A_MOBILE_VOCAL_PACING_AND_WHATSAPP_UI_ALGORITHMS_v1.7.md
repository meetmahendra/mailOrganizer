# Step 05A Developer Spec — Formal Pacing, Mobile Card, Vocal Briefing, Omnichannel Webhooks & WA UI (`v1.7`)

```text
Document ID : DEV-STEP-05A-MOBILE-VOCAL-WA-UI-ALGOS-V1
Version     : 1.7.0 (v2.0.13: PROC-U11 v1.8 Unified Single-Row Reply Card + Readable In-Place Draft, 100dvh locked shell + /mail/manifest.webmanifest standalone PWA, action-attached signals + bottom floating toast, & full-card Swipe Left/Right + quiet ‹ › chevrons per STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC_v1.8.md; prev 1.6.0: v2.0.12; prev 1.5.0: v2.0.9; prev 1.4.0: v2.0.8; prev 1.3.0: v2.0.7; prev 1.2.0)
Coding Pass : Pass 5A (Load alongside 00_shared/SHARED_01 v1.4, SHARED_02 v1.2, SHARED_03 v1.1, & STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC_v1.8.md ONLY)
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
| `GET /mail/manifest.webmanifest` | Serves standalone PWA Web App Manifest (`"display": "standalone"`, `"start_url": "/mail/triage/__queue__"`) + vector app icon so installing ResQ eliminates mobile browser bottom chrome bars. |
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
2. **ResQ Deck Daily Summary & Cleared Drawer (`mobile_card.html`):** Render Tier 2 (`BRIEFING_WAITING`) consolidated into a crisp **Handled For You** summary section plus a collapsible **Cleared** (`AUTO_SWEPT`) count drawer, both offering a 1-tap **"This needed me"** promote action (`POST .../reopen`).
3. **WhatsApp Indication Only (`wa_coex_ingress.py` / `whatsapp_surface.py`):** WhatsApp pushes short actionable counts + top indicator + `cta_url` **"Open ResQ Deck"** button only (`0` full Tier 2 daily-summary prose inside WhatsApp); nonexistent Meta utility templates MUST NOT loop infinitely in `platform_outbox.db` (`404 #132001`).

---

## 6. `PROC-U06` (v2.0.5 Amendment): Type-Aware Mobile ResQ Cards & Alert Actions

1. **Three Card Kinds (`CardKind`):** `REPLY`, `ALERT`, and `INFO`.
2. **Snooze Presets & Safe Source Links:** Snooze sets `resurface_at_utc` using `ClockPort` in the owner's timezone (`18:00` today, `09:00` tomorrow, `09:00` next Monday); `PollerDaemon` promotes expired snoozes back to `ACTION_QUEUE`. `Open source` extracts the primary `https://` action URL only when its host matches the sender's domain or an allowlisted console host, falling back to the Gmail thread URL (`0` open redirects).

---

## 7. `PROC-U07` (v2.0.5 Amendment): Desktop 4-Pane Similar-Email Panel & Grouped Lanes

1. **Lead Row & Detail Pane (`desktop_workspace.html`):** Folded lead threads display a `×N similar` badge in Lane 2 and a **Similar emails (N)** table in Lane 3 listing folded series/fingerprint members (newest first) with per-row `Open` and `Reopen` (`This needed me`) controls.
2. **Grouped Handled / Cleared Lanes:** Lane 2 groups repeated alerts/notices by `series_key` or `triage_fingerprint` (`title ×N`) with inline expand toggle and group `This needed me`, while Lane 4 renders `Open source`, `Mark done`, `Snooze`, `Not needed`, and a `Reply is off` notice when `draft_eligible == False`.

---

## 8. `PROC-U08` (v2.0.7 Amendment): "Resolved For You" Briefing & Close-After-Brief

Pairs with STEP_04C `PROC-C11`.

1. **Briefing group:** ResQ Deck context exposes `resolved_briefs` (`overlay_meta.brief_pending == True`), rendered **above** *Handled For You* as **Resolved for you** (open by default).
2. **Close-after-brief:** After authenticated owner render, each listed thread is patched `brief_pending = False`, `briefed_at_utc = clock.now_utc()`.
3. **Desktop (v1.4) & WhatsApp:** Resolved lane rows with `brief_pending` show `Resolved — new`; WhatsApp includes `N resolved` count-only indication.

---

## 9. `PROC-U09` (v2.0.9 Amendment): 3-Layer Progressive Disclosure & In-Deck `↻ Relook` Congruence

1. **In-Deck-Only `↻ Relook` (`POST /mail/triage/{card_token}/relook`):** Rendered strictly inside the active opened card (Bottom Decision Ribbon `Tools` set), logging `OwnerActionKind.RELOOK_TRIAGE` and invoking `relook_and_sync_thread`.
2. **3-Layer Progressive Disclosure:** Layer 1 story progression + bounce warning chip; Layer 2 latest-first milestone digest; Layer 3 per-milestone folded raw reference (`mobile-reference-drawer`) + `Open in Gmail ↗`.

---

## 10. `PROC-U11` (v2.0.12–v2.0.13 Amendment): Calm Decision-First Mobile, Tablet & Foldable UX (`v1.8`)

Normative companion specification: `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC_v1.8.md`.

1. **Locked `100dvh` App Shell & Standalone PWA (`/mail/manifest.webmanifest`):** Lock `.resq-shell` to `height: 100dvh; overflow: hidden;` with scrolling contained inside `.decision-scroll` (`overscroll-behavior-y: contain`) and link `manifest.webmanifest` (`"display": "standalone"`) so mobile browser bottom chrome bars do not bounce in during reading.
2. **Top Navigation Strip (`‹  • — •  2 of 3  ›`) & Full-Card Horizontal Swipe:** Flanking `‹` / `›` links in the `36px` top strip + full-card horizontal swipe (`|dx| > 56px`, isolated from `.changes-rail`, `.unified-chips-rail`, `.draft-readable-body`, and `#resq-decision-ribbon`).
3. **Boxless Editorial Main Message & Unfolded Middle Zone:** Bold `verdict_headline` + `editorial_summary` (3-line clamp + inline `Read more ▾` when `is_long_summary`), impact-ordered single-row horizontal Key Changes rail (subtle strikethrough preserved + `All N ▾` sheet), and soft borderless latest-first Story (`1 turn` singular / `N turns` plural + folded `Raw ↗` & `Original ↗`).
4. **Option 1 Unified Reply Card + Readable In-Place Scrollable Draft:** Single-row `36px` decision chips rail fused into the top of `Ready reply`, followed by an in-place scrollable formatted draft preview (`white-space: pre-line; max-height: 8.25rem; overflow-y: auto`, zero 2-line `...` truncation) and a dedicated `Edit ✎` button.
5. **Action-Attached Signals & Bottom Floating Toast (`Zero Top Banners`):**
   - Mutually exclusive `Synthesizing` shimmer vs `Draft paused` (`draft-generation-failed`) rendered directly inside the Unified Reply Card (never both at once; primary CTA becomes `Retry AI draft` when paused).
   - Safety holds (`amount-mismatch-hold`, `bcc-reply-all-lock`, `unshared-cloud-link-warning`, `mixed-domain-warning`, `missing-promised-attachment`, `owner-words-lock`) rendered inline inside the Decision/Reply section right next to the guarded CTA.
   - Live status/error feedback rendered as a non-modal floating pill toast hovering above the Bottom Decision Ribbon (`auto-dismiss`, zero layout shift).
6. **Auto-Adaptive Bottom Decision Ribbon:** Passive 3-gesture thumb-side detector + silent ribbon-swipe override + `0px` same-spot `⇄ Tools / ⇄ Decide` toggle across Phone, Landscape, Tablet Left Rail, and Foldable Dual-Screen.
