# Step 05A UX Design Spec — Calm Decision-First Mobile, Tablet & Foldable Experience (`v1.10`)

```text
Document ID   : DEV-STEP-05A-MOBILE-TABLET-DECISION-UX-V1
Version       : 1.10.0 (v2.0.15: Zero-Install First-Tap Fullscreen + top-bar ⛶ toggle + mo2_fs_user_exited session flag + outer-scroll sticky dock fallback + AJAX <main> card-swap navigation across chevrons/swipe/drawer/auto-advance; Default Reply-All with compact single-line recipient header, segmented [ Reply All (N) | Reply Only (1) ] toggle, and removable member name chips congruent across Mobile & Desktop Pane 4; retains all v1.9..v1.0 invariants; prev 1.9.0..1.0.0 in _superseded/)
Status        : Approved Architecture — Ready for v2.0.15 Implementation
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

---

## 1. Revision Summary (`v1.9 → v1.10`, Target Release `v2.0.15`)

1. **Zero-Install Full-Screen Mobile Deck (No PWA Installation Required):**
   - **Outer-Scroll Sticky Dock Fallback (`< 900px`):** Replaces the locked `block-size: 100dvh; max-block-size: 100dvh; overflow: hidden` scroll trap on `.resq-shell` / `.main-pane` with natural outer-document flow (`min-block-size: 100dvh`, `scroll-padding-bottom` matching dock height + `env(safe-area-inset-bottom)`) and a `position: sticky; inset-block-end: 0` bottom decision dock so Android Chrome and iOS Safari can collapse their browser chrome naturally on scroll even before fullscreen activation. Tablet/desktop (`>= 900px`) preserves its split side-by-side rail layout.
   - **First-Tap Automatic Fullscreen (`requestFullscreen`):** Attaches a capture-phase gesture listener on `document` that invokes `document.documentElement.requestFullscreen({ navigationUI: "hide" })` on the user's very first tap anywhere on the deck unless `sessionStorage.getItem("mo2_fs_user_exited") === "1"`.
   - **Quiet Top-Bar `⛶` Toggle (`#resq-fullscreen-btn`):** Icon-only button in `.top-bar-passive` (`aria-pressed="true|false"`, stable `aria-label`, auto-hidden when `!document.fullscreenEnabled` or already in standalone display mode). Manual exit sets `sessionStorage.setItem("mo2_fs_user_exited", "1")` for the remainder of the tab session; tapping `⛶` again clears the flag and re-enters fullscreen.
   - **AJAX `<main>` Card-Swap Navigation (`navigateCardAjax`):** Replaces full-page reloads (`window.location.assign`) across `‹`/`›` chevrons, full-card horizontal swipe left/right, queue drawer card links, and post-action `next_card_url` auto-advance (`Done`, `Later`, `Not needed`, `Send`) with `fetch` + `DOMParser` `<main id="resq-card-main">` replacement + `history.replaceState` + `bindInteractiveHandlers()`, keeping `document.documentElement` intact so browser fullscreen never drops between cards.

2. **Default Reply-All & Clean Compact Member Name Chips (Mobile + Desktop Congruence):**
   - **Default Reply-All (`PROC-C15`):** Newly staged and updated drafts default to **Reply-All** across eligible thread `To` and `Cc` participants while strictly enforcing **BCC confidentiality lock** (`is_bcc_recipient`) and **Private 1:1 Occasion lock** (`private_1to1_only`) as Reply-Only, and pruning `self_aliases`, `bounced_recipients`, and automated `noreply@`/`mailer-daemon@` handles.
   - **Clean Human Display Names:** Every `To` and `Cc` handle resolves via `ContactRepo` (`display_name`), falling back to clean humanized local-part names (`rahul.sharma@nobroker.in` → `Rahul Sharma`) — never raw `<...>` brackets or duplicate `email (email)`.
   - **Single-Line Tappable Recipient Header (Mobile Ready Reply):** Displays `Reply All · Rahul, Priya +2 ▾` (when Reply-All is active) or `Reply · Rahul Sharma ▾` (when Reply-Only), opening the Edit Draft sheet (`#edit-draft-dialog`) in 1 tap.
   - **Segmented Toggle & Removable Member Chips (Mobile Edit Draft & Desktop Pane 4):** Renders `[ Reply All (N) | Reply Only (1) ]` (`aria-pressed="true|false"`, styled via `[aria-pressed="true"]`; shows `BCC Lock` badge when `not allow_reply_all`) plus compact `To` and `Cc` member name chips with 1-tap `×` removal (disabled on the sole remaining `To` chip so a draft never becomes recipient-less).

---

## 2. Complete `v1.10` Architecture Summary (Zero Features Removed)

| Area | `v1.10` Specification |
| :--- | :--- |
| **Viewport & Full-Screen** | Zero-install First-Tap `document.documentElement.requestFullscreen({ navigationUI: "hide" })` + quiet top-bar `⛶` toggle (`mo2_fs_user_exited` session memory) + AJAX `<main>` card swap across cards + mobile outer-document scroll with `position: sticky` bottom dock (`< 900px`) for natural browser-bar collapse fallback. |
| **Top Strip (`36px`)** | Quiet `‹` and `›` chevrons flanking progress dots (`‹  • — •  2 of 3  ›`) + quiet `⛶` fullscreen toggle, paired with full-card horizontal **Swipe Left (Next) / Swipe Right (Prev)** via `navigateCardAjax` (zero page reload). |
| **Main Message (Eye-Lock)** | Boxless editorial `19px` bold verdict + **complete adaptive AI `editorial_summary`** (`15.2px` prose, zero greetings/HTML noise, zero mid-word cuts) with automatic 3-line clamp + inline `Read more ▾` for lengthy summaries (`> 185` chars). |
| **Key Changes Rail** | Single-row impact-ordered horizontal rail (`Money/Deadlines → SLA/Dates → Terms`), neutral outline chips preserving subtle strikethrough, tap-to-cite Story highlight, and `All N ▾` `<dialog closedby="any">` sheet. |
| **Inline Story** | **Multi-turn (`2+` turns):** Soft borderless latest-first feed showing AI 1-line `milestone_summaries` + folded per-turn `Raw ↗` (`mobile-reference-drawer`) and header `Original ↗` `<dialog closedby="any">`.<br>**Single-turn (`1` turn with AI summary):** Redundant raw-body Story row suppressed; compact `Original ↗` button remains 1 tap away. |
| **Unified Reply Card** | Top `36px` single-row decision chips rail → hairline divider → tappable **`Reply All · Rahul, Priya +N ▾`** (or `Reply · Rahul Sharma ▾`) header + `Edit ✎` button → **Readable In-Place Scrollable Draft (`max-height: 132px`, `white-space: pre-line`)**; Edit sheet & Desktop Pane 4 expose `[ Reply All (N) | Reply Only (1) ]` segmented toggle and removable `×` member name chips. |
| **Signals & Toasts** | **Zero top-of-screen banners.** Safety holds attach inline inside the Decision section directly above the Unified Reply Card; action confirmations/errors float as a 1-line pill toast right above the Bottom Decision Ribbon (`auto-dismiss 3s`, zero layout shift). |
| **Bottom Decision Ribbon** | Auto-Adaptive 2-tier sticky thumb ribbon (`Send reply · 30s undo` + `🎤`, or `Retry AI draft` when paused) + **0px same-spot `⇄ Tools / ⇄ Decide`** toggle with passive 3-gesture thumb-side detection + silent ribbon-swipe override. |

---

## 3. Zero-Regression Contract

All `v2.0.14` backend routes, `data-ui-guard` anchors, `100%` `t()` i18n keys, `0` `| safe` filters, `0` inline `on*=` attributes, native `<dialog closedby="any">` overlays, one-shot auto-heal guard, and 4-class responsive layouts (Phone Portrait, Phone Landscape, Tablet Split-View, Foldable Dual-Screen) remain 100% preserved.
