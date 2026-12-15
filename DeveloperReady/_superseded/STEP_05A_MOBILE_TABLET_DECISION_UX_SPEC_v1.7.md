# Step 05A UX Design Spec — Calm Decision-First Mobile, Tablet & Foldable Experience (`v1.7`)

```text
Document ID   : DEV-STEP-05A-MOBILE-TABLET-DECISION-UX-V1
Version       : 1.7.0 (Addresses live handset testing: (1) 100dvh locked app-shell + installable PWA standalone manifest to prevent bottom browser bars from bouncing in; (2) eliminates all top-of-screen alert/status banners by attaching every signal directly to its corresponding action + bottom-dock floating toast; (3) adds full-card Swipe Left/Right navigation + quiet ‹ › chevrons flanking the top progress dots; fixes singular/plural '1 turn' grammar & mutually exclusive Synthesizing vs Draft Paused states; prev 1.6.0..1.0.0 in _superseded/)
Status        : Proposed for Owner Review — Pre-Implementation (target release v2.0.13)
Date          : 2026-12-15
Author        : Mahendra GURAV / Antigravity UX Architecture
Companion To  : STEP_05A_MOBILE_VOCAL_PACING_AND_WHATSAPP_UI_ALGORITHMS_v1.6.md
Target Files  : mail_organizer_v1/surfaces/templates/mobile_card.html (future implementation)
                mail_organizer_v1/surfaces/mobile_card_routes.py (future PWA manifest route)
                mail_organizer_v1/locales/en_US.json (future i18n keys)
Interactive   : v2012_mobile_tablet_ux_previews_v1_7.html (live card swipe + action-attached signals + 4 devices)
Purity Law    : Zero backend contract regressions; 100% UI-GUARD, WCAG AA, and i18n compliance.
```

---

## 1. Live Handset Field Observations (`v2.0.12` Real-Device Review)

1. **Bottom Browser Chrome Bounce (2 Extra Rows):** On Android Chrome / Samsung Internet with bottom address bar, scrolling `<body>` causes the browser's 2-row URL + tab toolbar (~110px) to slide up and squish the Bottom Decision Ribbon.
2. **Top-of-Screen Banner Wall:** Stacking `Synthesizing 360 omnichannel context...` and `AI Draft Synthesis Paused...` above the email card consumes ~40% of the screen, pushes the email down, and can show contradictory states simultaneously.
3. **Missing Main-Window Card Navigation:** Moving `Prev` / `Next` inside the Queue sheet left no direct way to flip between cards from the main screen even though the top progress dots (`• — • 2 of 3`) imply a swipeable deck.

---

## 2. `v1.7` Three-Part Architectural Upgrade

### 2.1 Viewport Lock & True Full-Screen PWA (`Zero Bottom Chrome Bounce`)
1. **Locked App-Shell Viewport (`100dvh`):** Lock `.resq-shell` to `height: 100dvh; overflow: hidden;` and scroll strictly inside `.decision-scroll` (`overscroll-behavior-y: contain`). Because `window` itself never scrolls, mobile browsers stop toggling their bottom URL/tab bars up and down during card reading.
2. **Installable Standalone PWA (`manifest.webmanifest`):**
   - Serve `/mail/manifest.webmanifest` (`"display": "standalone"`, `"start_url": "/mail/triage/__queue__"`, `"theme_color"`, `"background_color"`) + `<meta name="mobile-web-app-capable" content="yes">` and `<meta name="apple-mobile-web-app-capable" content="yes">`.
   - Once added to the Home Screen (1 tap), ResQ launches in **true full-screen standalone mode** with **zero browser URL bar and zero bottom browser rows**.

### 2.2 Action-Attached Signals (`Zero Top Banners`)

Every status, warning, and error moves off the top of the screen and attaches directly to the action or area it governs:

| Signal | Old `v2.0.12` Location | New `v1.7` Action-Attached Location |
| :--- | :--- | :--- |
| **Background Synthesis (`Synthesizing…`)** | Giant yellow banner at top of screen | **Inside `Ready reply` preview card:** subtle pulsing 1-line shimmer (`Preparing reply…`). *Mutually exclusive with Draft Paused — never shows both!* |
| **Draft Paused / Failed (`DRAFT_GENERATION_FAILED`)** | Giant red banner at top of screen | **Inside `Ready reply` preview card** (crisp 1-line inline notice: `Draft paused · Tap to type or retry`) + primary ribbon CTA becomes **`Retry draft`** |
| **Safety Holds (`Amount Mismatch`, `BCC Lock`, `Unshared Link`, `Missing Attachment`, `Owner Words`)** | Stacked red/yellow banners above the email | **Inside the Decision / Reply section** (directly above `Ready reply` / right next to the blocked `Send reply` CTA) as a compact inline guard strip |
| **Action Toast / Errors (`Saved`, `Synced +2`, `Action blocked`)** | Green/red banner pushing the email down at top | **Floating 1-line pill toast** (`position: fixed`, auto-dismiss 3s) hovering cleanly **just above the Bottom Decision Ribbon** — right beside the thumb, zero layout shift |
| **Already Handled / Superseded** | Full-width top banner | Compact 1-line inline status pill inside the card header metadata row |

### 2.3 Swipe Left/Right Navigation + Quiet `‹  • — •  2 of 3  ›` Top Strip
- **Full-Card Horizontal Swipe:** Swiping horizontally (`|dx| > 56px`, `|dx| > 1.4 * |dy|`) on the main card body smoothly tracks finger drag (`translateX` with subtle opacity fade) and navigates:
  - **Swipe Left (`dx < 0`)** → Next card (`next_card_url?nav=skip&from_tid=...`)
  - **Swipe Right (`dx > 0`)** → Previous card (`prev_card_url`)
- **Strict Gesture Zone Isolation (3 Non-Overlapping Horizontal Zones):**
  1. **Card Body:** Swipe Left/Right = Next / Previous card.
  2. **Key Changes Rail (`.changes-rail`):** Swipe Left/Right = Scroll delta pills (stops propagation).
  3. **Bottom Decision Ribbon (`#resq-decision-ribbon`):** Swipe Left/Right = Silent thumb-side override (Left / Right thumb).
- **Quiet Flanking Chevrons in Top Strip:** `‹   • — •  2 of 3   ›` — adds **0px** of extra vertical height, gives 1-tap accessibility on desktop/tablet/phone, and visually anchors the swipe direction.
- **Singular/Plural Polish:** Render `STORY · 1 TURN` (singular) vs `STORY · N TURNS` (plural).

---

## 3. Complete Screen Blueprint (`v1.7` Handset Portrait)

```text
┌─────────────────────────────────────┐
│  ‹       • — •   2 of 3          ›  │  34px top strip (swipe + tap nav)
├─────────────────────────────────────┤
│ ● High priority                     │  ZERO TOP BANNERS!
│ [IN] Info · Verify contact details… │  Email starts immediately at top
│                                     │
│ Action Required. Verify your        │  19px Bold Verdict
│ contact details on Bima Central     │
│                                     │
│ STORY · 1 TURN           Original ↗ │  Singular grammar fixed!
│  ● Today · Info               Raw ↗ │
│    Dear Customer, Your email id…    │
│ ─────────────────────────────────── │
│ ┌─────────────────────────────────┐ │  ACTION-ATTACHED SIGNAL!
│ │ ⚠ Draft paused · Tap to type  ✎ │ │  (Lives right inside Ready reply,
│ │ Grounded synthesis timed out.   │ │   NEVER as a giant top banner!)
│ └─────────────────────────────────┘ │
│                                     │  Clean bottom breathing room
│        [ ✓ Synced +2 messages ]     │  Floating pill toast above dock
├─────────────────────────────────────┤
│ [🎤] [     Retry AI draft         ] │  100dvh locked Bottom Ribbon
│ [⇄ Tools] [💤Later] [✓Done] [☰ 3]   │  (Zero browser bar bounce!)
└─────────────────────────────────────┘
```

---

## 4. Zero-Regression Contract

All `v2.0.12` `data-ui-guard` anchors (`draft-generation-failed`, `amount-mismatch-hold`, `bcc-reply-all-lock`, `unshared-cloud-link-warning`, `missing-promised-attachment`, `owner-words-lock`, `superseded-external-send`, `alert-action-bar`, `reply-action-bar`, `html5-voice-dictation-studio`), backend routes, `100%` `t()` i18n keys, `0` `| safe` filters, and 4-class responsive layouts remain 100% preserved.
