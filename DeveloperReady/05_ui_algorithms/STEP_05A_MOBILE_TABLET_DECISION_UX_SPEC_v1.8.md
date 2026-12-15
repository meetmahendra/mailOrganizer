# Step 05A UX Design Spec — Calm Decision-First Mobile, Tablet & Foldable Experience (`v1.8`)

```text
Document ID   : DEV-STEP-05A-MOBILE-TABLET-DECISION-UX-V1
Version       : 1.8.0 (Adds Option 1 Unified Single-Row Quick-Decision Strip fused into Ready Reply + Readable In-Place Scrollable Draft replacing 2-line truncation; retains all v1.7 fixes: 100dvh locked shell + PWA standalone manifest, zero top banners / action-attached signals + bottom floating pill toast, and full-card Swipe Left/Right + quiet ‹ › chevrons; prev 1.7.0..1.0.0 in _superseded/)
Status        : Proposed for Owner Review — Pre-Implementation (target release v2.0.13)
Date          : 2026-12-15
Author        : Mahendra GURAV / Antigravity UX Architecture
Companion To  : STEP_05A_MOBILE_VOCAL_PACING_AND_WHATSAPP_UI_ALGORITHMS_v1.6.md
Target Files  : mail_organizer_v1/surfaces/templates/mobile_card.html (future implementation)
                mail_organizer_v1/surfaces/mobile_card_routes.py (future PWA manifest route)
                mail_organizer_v1/locales/en_US.json (future i18n keys)
Interactive   : v2012_mobile_tablet_ux_previews_v1_8.html (Unified Readable Reply Card + Short/Long Draft toggle + Swipe + Action-Attached Signals)
Purity Law    : Zero backend contract regressions; 100% UI-GUARD, WCAG AA, and i18n compliance.
```

---

## 1. Revision Summary (`v1.7 → v1.8`)

1. **Unified Single-Row Quick-Decision Strip Fused Into `Ready reply` (Cuts ~110px Vertical Height):**
   - Removes the `"QUICK DECISION"` uppercase kicker and multi-row wrapped chip stack.
   - Places decision chips in a single `36px` horizontally scrollable rail (`flex-wrap: nowrap`, soft right-edge peek fade) directly inside the top header of the **Unified Reply Card** — making cause-and-effect unmistakable (*tap a chip → the reply right below updates immediately*).
2. **Readable In-Place Scrollable Draft (Zero Blind 2-Line `...` Truncation):**
   - Replaces `-webkit-line-clamp: 2` with a clean, formatted in-place reader (`white-space: pre-line; max-height: 132px; overflow-y: auto; overscroll-behavior-y: contain`) with a subtle bottom fade only when overflowing.
   - Standard 3–5 line mobile replies display **100% word-for-word** without opening the editor; longer 6+ line replies scroll smoothly in-place.
   - **`Edit ✎`** is a dedicated button strictly for editing/typing (`Save Gmail Draft`, `Reply / Reply-All`), so reading or scrolling the draft body never accidentally opens a modal.

---

## 2. Complete `v1.8` Architecture Summary (Zero Features Removed)

| Area | `v1.8` Specification |
| :--- | :--- |
| **Viewport & Full-Screen** | Locked `100dvh` app shell (`overflow: hidden` on `.resq-shell`, scrolling strictly inside `.decision-scroll`) + installable `/mail/manifest.webmanifest` (`"display": "standalone"`) to eliminate Android/iOS bottom browser bar bounce. |
| **Top Strip (`36px`)** | Quiet `‹` and `›` chevrons flanking progress dots (`‹  • — •  2 of 3  ›`) paired with full-card horizontal **Swipe Left (Next) / Swipe Right (Prev)** (strictly isolated from `.changes-rail`, `.unified-chips-rail`, and `#resq-decision-ribbon`). |
| **Main Message (Eye-Lock)** | Boxless editorial `19px` bold verdict + clean `15.2px` prose with automatic 3-line clamp + inline `Read more ▾` for lengthy summaries. |
| **Key Changes Rail** | Single-row impact-ordered horizontal rail (`Money/Deadlines → SLA/Dates → Terms`), neutral outline chips preserving subtle strikethrough, tap-to-cite Story highlight, and `All N ▾` `<dialog closedby="any">` sheet. |
| **Inline Story** | Soft borderless latest-first feed (`1 turn` singular / `N turns` plural) with folded per-turn `Raw ↗` (`mobile-reference-drawer`) and header `Original ↗` `<dialog closedby="any">`. |
| **Unified Reply Card** | Top `36px` single-row decision chips rail → hairline divider → `Ready reply · To: <recipient>` + `Edit ✎` button → **Readable In-Place Scrollable Draft (`max-height: 132px`, `white-space: pre-line`)** (or mutually exclusive action-attached `Preparing reply…` shimmer / `⚠ Draft paused · Tap to type or retry`). |
| **Signals & Toasts** | **Zero top-of-screen banners.** Safety holds attach inline inside the Decision section directly above the Unified Reply Card; action confirmations/errors float as a 1-line pill toast right above the Bottom Decision Ribbon (`auto-dismiss 3s`, zero layout shift). |
| **Bottom Decision Ribbon** | Auto-Adaptive 2-tier thumb ribbon (`Send reply · 30s undo` + `🎤`, or `Retry AI draft` when paused) + **0px same-spot `⇄ Tools / ⇄ Decide`** toggle with passive 3-gesture thumb-side detection + silent ribbon-swipe override. |

---

## 3. Unified Reply Card Blueprint

```text
┌─────────────────────────────────────────────┐
│ [✓ Approve ₹4.2L] [Breakdown] [Defer ░░     │  Single-row 36px chips
│ ─────────────────────────────────────────── │
│ Ready reply · To: Arjun              Edit ✎ │  Dedicated Edit button
│ Hi Arjun,                                   │  Readable in-place
│                                             │  (white-space: pre-line;
│ Approved at ₹4.2L (GST incl.) with 14-day   │   max-height: 132px;
│ SLA and 30% advance. Please share the PO.   │   scrolls smoothly if
│                                             │   6+ lines — zero "..."!)
│ Regards, Mahendra                           │
└─────────────────────────────────────────────┘
```

---

## 4. Zero-Regression Contract

All `v2.0.12` backend routes, `data-ui-guard` anchors, `100%` `t()` i18n keys, `0` `| safe` filters, native `<dialog closedby="any">` overlays, and 4-class responsive layouts (Phone Portrait, Phone Landscape, Tablet Split-View, Foldable Dual-Screen) remain 100% preserved.
