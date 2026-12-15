# Step 05A UX Design Spec — Calm Decision-First Mobile, Tablet & Foldable Experience (`v1.11`)

```text
Document ID   : DEV-STEP-05A-MOBILE-TABLET-DECISION-UX-V1
Version       : 1.11.0 (v2.0.16 delta over v1.10.0: Reversible Mixed-Domain confirmation override across Mobile & Desktop Pane 4 + pre-existing multi-domain self-heal; Default Reply-All preserved on Retry AI draft + sticky overlay_meta["excluded_reply_handles"] across Reply Only/All toggles; clean alphanumeric handle humanization stripping trailing digits & uppercasing acronyms; hardened single-click fsRequestInFlight fullscreen + dialog-safe mo2_fs_user_exited + WhatsApp Custom Tab Android Chrome intent:// breakout; retains all v1.10..v1.0 invariants; prev 1.10.0..1.0.0 in _superseded/)
Status        : Approved Architecture — Ready for v2.0.16 Implementation
Date          : 2026-12-15
Author        : Mahendra GURAV / Antigravity UX Architecture
Companion To  : STEP_05A_MOBILE_VOCAL_PACING_AND_WHATSAPP_UI_ALGORITHMS_v1.7.md
                STEP_04C_TRI_ENGINE_SANDWICH_BOOT_AND_SAFETY_ALGORITHMS_v1.7.md (PROC-C14, PROC-C15)
Target Files  : mail_organizer_v1/surfaces/mobile_card_routes.py
                mail_organizer_v1/surfaces/templates/mobile_card.html
                mail_organizer_v1/surfaces/desktop_and_admin_routes.py
                mail_organizer_v1/surfaces/templates/desktop_workspace.html
Purity Law    : Zero backend contract regressions; 100% UI-GUARD, WCAG AA, and i18n compliance.
```

## Revision History

| Version | Date | Target Release | Summary of Changes |
| :--- | :--- | :--- | :--- |
| **`1.11.0`** | `2026-12-15` | `v2.0.16` | Reversible `Mixed-Domain` checkbox override (`#inline-ack-mixed-domain`, `syncHoldOverrideState()`, `acknowledge_mixed_domain`) across Mobile & Desktop Pane 4 + card-load self-heal for pre-existing multi-domain thread participants; Default Reply-All (`reply_all=None`) on `Retry AI draft` + sticky chip exclusions in `overlay_meta["excluded_reply_handles"]`; clean alphanumeric handle humanization (`dnyaneshwari143` → `Dnyaneshwari`, `harshitha.n1` → `Harshitha N`, `crm` → `CRM`); hardened single-`click` `fsRequestInFlight` fullscreen lock, `<dialog class="resq-sheet">` Back-gesture protection on `mo2_fs_user_exited`, and WhatsApp Android Custom Tab / WebView `intent://...package=com.android.chrome;end` breakout (with HTTPS fallback). |
| **`1.10.0`** | `2026-12-15` | `v2.0.15` | Zero-Install First-Tap Fullscreen + top-bar `⛶` toggle + `mo2_fs_user_exited` session flag + outer-scroll sticky dock fallback + AJAX `<main>` card-swap navigation; Default Reply-All with compact single-line recipient header, segmented `[ Reply All (N) \| Reply Only (1) ]` toggle, and removable member name chips across Mobile & Desktop Pane 4. |
| **`1.9.0..1.0.0`** | Archived | `v2.0.0..v2.0.14` | Calm Decision-First Mobile, Tablet & Foldable baseline architecture, Key Changes rail, Inline Story, Unified Reply Card, and Auto-Adaptive Bottom Decision Ribbon (`_superseded/`). |

---

## 1. Revision Summary (`v1.10 → v1.11`, Target Release `v2.0.16`)

1. **Reversible `Mixed-Domain` Confirmation Override (Mobile & Desktop Pane 4):**
   - **1-Tap Inline Override Checkbox:** When `draft.mixed_domain_warning == True` (raised only when a newly introduced third-party domain is present across `>= 2` external domains), `[data-ui-guard="mixed-domain-warning"]` renders a native `<input type="checkbox" id="inline-ack-mixed-domain">` + `<label for="inline-ack-mixed-domain">` wired directly into `syncHoldOverrideState()` and submitted via `acknowledge_mixed_domain`, unlocking `Send reply` (Mobile) / `Approve & Send` (Desktop Pane 4) in 1 tap instead of permanently disabling send.
   - **Pre-Existing Multi-Domain Self-Heal:** Pre-existing multi-domain thread participants self-heal automatically on card load (`mixed_domain_warning = False`), leaving `Send reply` / `Approve & Send` enabled immediately without false-positive hold friction.

2. **Default Reply-All on `Retry AI draft` & Sticky Chip Exclusions:**
   - **Reply-All Preserved on Retry:** The fallback `Retry AI draft` button omits hardcoded `reply_all="false"` so draft retries pass `reply_all=None` and preserve Default Reply-All (`PROC-C15`).
   - **Sticky Recipient Exclusions (`excluded_reply_handles`):** Removing a recipient chip (`×`) persists the removed handle in `overlay_meta["excluded_reply_handles"]` so secondary or unwanted handles stay excluded across `Reply Only` → `Reply All` toggles and subsequent draft refreshes.

3. **Clean Alphanumeric Handle Humanization:**
   - Fallback local-part handle humanization (when no `ContactRepo` `display_name` is available) strips trailing digits attached to alphabetic tokens (`len(alpha) >= 2` or single-letter+digit initial — e.g., `dnyaneshwari143@gmail.com` → `Dnyaneshwari`, `harshitha.n1@nobroker.in` → `Harshitha N`) and uppercases common acronyms (`crm` → `CRM`).

4. **Hardened Mobile Fullscreen & WhatsApp Custom Tab Chrome Breakout:**
   - **Single `click` Listener + `fsRequestInFlight` Lock:** First-tap and toggle fullscreen entry uses a single `click` listener guarded by an `fsRequestInFlight` lock (eliminating double `pointerup` + `click` `requestFullscreen()` invocations).
   - **Dialog-Safe `mo2_fs_user_exited` Opt-Out:** An Android Back-gesture closing an open `<dialog class="resq-sheet">` does **not** set `sessionStorage["mo2_fs_user_exited"] = "1"`; only an explicit user exit via `#resq-fullscreen-btn` sets `sessionStorage["mo2_fs_user_exited"] = "1"`.
   - **WhatsApp Android Custom Tab / WebView Chrome Breakout:** When opened inside WhatsApp's Android in-app Custom Tab / WebView where `requestFullscreen()` is blocked, unavailable, or rejected, `#resq-fullscreen-btn` launches external Android Chrome via `intent://<host><path>#Intent;scheme=https;package=com.android.chrome;end` (with safe HTTPS fallback).

---

## 2. Retained `v1.9 → v1.10` Baseline (`v2.0.15`, Preserved & Refined by `v1.11`)

1. **Zero-Install Full-Screen Mobile Deck (No PWA Installation Required):**
   - **Outer-Scroll Sticky Dock Fallback (`< 900px`):** Replaces the locked `block-size: 100dvh; max-block-size: 100dvh; overflow: hidden` scroll trap on `.resq-shell` / `.main-pane` with natural outer-document flow (`min-block-size: 100dvh`, `scroll-padding-bottom` matching dock height + `env(safe-area-inset-bottom)`) and a `position: sticky; inset-block-end: 0` bottom decision dock so Android Chrome and iOS Safari can collapse their browser chrome naturally on scroll even before fullscreen activation. Tablet/desktop (`>= 900px`) preserves its split side-by-side rail layout.
   - **First-Tap Automatic Fullscreen (`requestFullscreen`):** Attaches a capture-phase `click` gesture listener (hardened in `v1.11` with `fsRequestInFlight` lock; no double `pointerup` + `click` invocation) on `document` that invokes `document.documentElement.requestFullscreen({ navigationUI: "hide" })` on the user's very first tap anywhere on the deck unless `sessionStorage.getItem("mo2_fs_user_exited") === "1"`.
   - **Quiet Top-Bar `⛶` Toggle (`#resq-fullscreen-btn`):** Icon-only button in `.top-bar-passive` (`aria-pressed="true|false"`, stable `aria-label`, auto-hidden when `!document.fullscreenEnabled` unless WhatsApp Android Custom Tab / WebView breakout applies, or when already in standalone display mode). Explicit manual exit via `#resq-fullscreen-btn` sets `sessionStorage.setItem("mo2_fs_user_exited", "1")` for the remainder of the tab session (closing `<dialog class="resq-sheet">` via Android Back-gesture does NOT set opt-out); tapping `⛶` again clears the flag and re-enters fullscreen (or breaks out to external Chrome via `intent://<host><path>#Intent;scheme=https;package=com.android.chrome;end` with HTTPS fallback inside WhatsApp Android in-app WebView / Custom Tab).
   - **AJAX `<main>` Card-Swap Navigation (`navigateCardAjax`):** Replaces full-page reloads (`window.location.assign`) across `‹`/`›` chevrons, full-card horizontal swipe left/right, queue drawer card links, and post-action `next_card_url` auto-advance (`Done`, `Later`, `Not needed`, `Send`) with `fetch` + `DOMParser` `<main id="resq-card-main">` replacement + `history.replaceState` + `bindInteractiveHandlers()`, keeping `document.documentElement` intact so browser fullscreen never drops between cards.

2. **Default Reply-All & Clean Compact Member Name Chips (Mobile + Desktop Congruence):**
   - **Default Reply-All (`PROC-C15`):** Newly staged, updated, and retried (`Retry AI draft` with `reply_all=None`) drafts default to **Reply-All** across eligible thread `To` and `Cc` participants while strictly enforcing **BCC confidentiality lock** (`is_bcc_recipient`) and **Private 1:1 Occasion lock** (`private_1to1_only`) as Reply-Only, pruning `self_aliases`, `bounced_recipients`, automated `noreply@`/`mailer-daemon@` handles, and honoring sticky user chip removals stored in `overlay_meta["excluded_reply_handles"]`.
   - **Clean Human Display Names:** Every `To` and `Cc` handle resolves via `ContactRepo` (`display_name`), falling back to clean humanized local-part names (`rahul.sharma@nobroker.in` → `Rahul Sharma`, `dnyaneshwari143@gmail.com` → `Dnyaneshwari`, `harshitha.n1@nobroker.in` → `Harshitha N`, `crm@nobroker.in` → `CRM`) — never raw `<...>` brackets or duplicate `email (email)`.
   - **Single-Line Tappable Recipient Header (Mobile Ready Reply):** Displays `Reply All · Rahul, Priya +2 ▾` (when Reply-All is active) or `Reply · Rahul Sharma ▾` (when Reply-Only), opening the Edit Draft sheet (`#edit-draft-dialog`) in 1 tap.
   - **Segmented Toggle & Removable Member Chips (Mobile Edit Draft & Desktop Pane 4):** Renders `[ Reply All (N) | Reply Only (1) ]` (`aria-pressed="true|false"`, styled via `[aria-pressed="true"]`; shows `BCC Lock` badge when `not allow_reply_all`) plus compact `To` and `Cc` member name chips with 1-tap `×` removal persisted in `overlay_meta["excluded_reply_handles"]` across `Reply Only` → `Reply All` toggles (disabled on the sole remaining `To` chip so a draft never becomes recipient-less).

---

## 3. Complete `v1.11` Architecture Summary (Zero Features Removed)

| Area | `v1.11` Specification |
| :--- | :--- |
| **Viewport & Full-Screen** | Zero-install First-Tap `document.documentElement.requestFullscreen({ navigationUI: "hide" })` via single `click` listener + `fsRequestInFlight` lock + quiet top-bar `⛶` toggle (explicit `#resq-fullscreen-btn` exit sets `mo2_fs_user_exited="1"`; `<dialog class="resq-sheet">` Back-gesture close does NOT set opt-out; WhatsApp Android Custom Tab / WebView breaks out via `intent://<host><path>#Intent;scheme=https;package=com.android.chrome;end` with HTTPS fallback) + AJAX `<main>` card swap across cards + mobile outer-document scroll with `position: sticky` bottom dock (`< 900px`). |
| **Top Strip (`36px`)** | Quiet `‹` and `›` chevrons flanking progress dots (`‹  • — •  2 of 3  ›`) + quiet `⛶` fullscreen / Chrome-breakout toggle, paired with full-card horizontal **Swipe Left (Next) / Swipe Right (Prev)** via `navigateCardAjax` (zero page reload). |
| **Main Message (Eye-Lock)** | Boxless editorial `19px` bold verdict + **complete adaptive AI `editorial_summary`** (`15.2px` prose, zero greetings/HTML noise, zero mid-word cuts) with automatic 3-line clamp + inline `Read more ▾` for lengthy summaries (`> 185` chars). |
| **Key Changes Rail** | Single-row impact-ordered horizontal rail (`Money/Deadlines → SLA/Dates → Terms`), neutral outline chips preserving subtle strikethrough, tap-to-cite Story highlight, and `All N ▾` `<dialog closedby="any">` sheet. |
| **Inline Story** | **Multi-turn (`2+` turns):** Soft borderless latest-first feed showing AI 1-line `milestone_summaries` + folded per-turn `Raw ↗` (`mobile-reference-drawer`) and header `Original ↗` `<dialog closedby="any">`.<br>**Single-turn (`1` turn with AI summary):** Redundant raw-body Story row suppressed; compact `Original ↗` button remains 1 tap away. |
| **Unified Reply Card** | Top `36px` single-row decision chips rail → hairline divider → tappable **`Reply All · Rahul, Priya +N ▾`** (or `Reply · Rahul Sharma ▾`) header with clean alphanumeric humanization (`dnyaneshwari143` → `Dnyaneshwari`, `harshitha.n1` → `Harshitha N`, `crm` → `CRM`) + `Edit ✎` button → **Readable In-Place Scrollable Draft (`max-height: 132px`, `white-space: pre-line`)**; Edit sheet & Desktop Pane 4 expose `[ Reply All (N) \| Reply Only (1) ]` segmented toggle and removable `×` member name chips persisted in `overlay_meta["excluded_reply_handles"]`. |
| **Signals, Holds & Toasts** | **Zero top-of-screen banners.** Safety holds attach inline inside the Decision section directly above the Unified Reply Card; `[data-ui-guard="mixed-domain-warning"]` (newly introduced third-party domain across `>= 2` external domains; pre-existing thread domains self-heal to `mixed_domain_warning = False` on card load) exposes reversible 1-tap `<input type="checkbox" id="inline-ack-mixed-domain">` + `<label for="inline-ack-mixed-domain">` wired to `syncHoldOverrideState()` and `acknowledge_mixed_domain` across Mobile & Desktop Pane 4. Action confirmations/errors float as a 1-line pill toast right above the Bottom Decision Ribbon (`auto-dismiss 3s`, zero layout shift). |
| **Bottom Decision Ribbon** | Auto-Adaptive 2-tier sticky thumb ribbon (`Send reply · 30s undo` + `🎤`, or `Retry AI draft` omitting hardcoded `reply_all="false"` so Default Reply-All `reply_all=None` is preserved when paused) + **0px same-spot `⇄ Tools / ⇄ Decide`** toggle with passive 3-gesture thumb-side detection + silent ribbon-swipe override. |

---

## 4. Zero-Regression Contract

All `v2.0.14`–`v2.0.15` backend routes, `data-ui-guard` anchors, `100%` `t()` i18n keys, `0` `| safe` filters, `0` inline `on*=` attributes, native `<dialog closedby="any">` overlays, one-shot auto-heal guard, and 4-class responsive layouts (Phone Portrait, Phone Landscape, Tablet Split-View, Foldable Dual-Screen) remain 100% preserved.
