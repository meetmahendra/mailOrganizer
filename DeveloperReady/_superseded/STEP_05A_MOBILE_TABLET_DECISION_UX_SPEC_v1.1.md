# Step 05A UX Design Spec — Calm Decision-First Mobile, Tablet & Foldable Experience (`v1.1`)

```text
Document ID   : DEV-STEP-05A-MOBILE-TABLET-DECISION-UX-V1
Version       : 1.1.0 (Replaces top-right ⋯ overflow with thumb-zone Bottom Decision Ribbon & 1-tap Decide ⇄ Tools switcher; prev 1.0.0 in _superseded/)
Status        : Proposed for Owner Review — Pre-Implementation (target release v2.0.12+)
Date          : 2026-12-15
Author        : Mahendra GURAV / Antigravity UX Architecture
Companion To  : STEP_05A_MOBILE_VOCAL_PACING_AND_WHATSAPP_UI_ALGORITHMS_v1.5.md
Target Files  : mail_organizer_v1/surfaces/templates/mobile_card.html (future implementation)
                mail_organizer_v1/locales/en_US.json (future i18n keys)
Interactive   : v2012_mobile_tablet_ux_previews_v1_1.html (clickable Phone / Landscape / Tablet / Foldable preview)
Purity Law    : Zero backend contract regressions; 100% UI-GUARD, WCAG AA, and i18n compliance.
```

---

## 1. Revision Summary (`v1.0 → v1.1`)

- **Zero Top-Corner Reach (`⋯` Removed):** Removed the top-right `⋯` overflow menu and top-left `☰ Queue` reach requirement on handsets. The top bar is now a calm, passive **38px progress header** (`● 1 of 8` + subtle progress dots), freeing vertical reading space and eliminating thumb-stretch.
- **Thumb-Zone Bottom Decision Ribbon:** All decision actions, queue access, and power thread tools now live in a **2-tier Bottom Decision Ribbon** anchored directly under the user's thumb:
  - **Tier A (Primary Decision Row):** Always 1-tap (`Send reply · 30s undo` + `🎤` on Reply; `Open in Console ↗` on Alert).
  - **Tier B (Switchable Thumb Ribbon):** A crisp, thumb-level action ribbon with an in-place **`⇄ Tools` / `‹ Decide`** switcher (also supports horizontal swipe) so switching between **Quick Decisions** and **Thread Tools** (`↻ Relook`, `💻 Laptop`, `⏳ Holding`, `📝 Clue`, `✓ Resolve`) takes **zero** reach to the top of the screen and **zero** popup modal friction.
- **Cross-Device Muscle Memory:** The exact same Bottom Decision Ribbon (`Decide ⇄ Tools`) anchors below the active card on **Handset Portrait**, **Handset Landscape**, **Tablet Split-View**, and **Foldable Dual-Screen**.

---

## 2. Core Design Principle: **"3-Second Scan, 1-Thumb Decision, Zero Top Reach"**

1. **Hide All Technical Complexity:** Never render internal enums (`READY_TO_SEND`, `MOBILE_1TAP_SAFE`, `BALL_IN_COURT`, `DRAFT_VERSION`, `RAM-ONLY AUDIO`) on the main decision canvas. Safety holds appear **only** when triggered.
2. **One Focal Question Above the Fold:** On a `390×800` handset, the user sees **Who**, **What they need (1–2 lines)**, **Quick Decision Chips**, and a **Compact 2-line Reply Preview** immediately without scrolling.
3. **100% Thumb-Zone Accessibility:** Every interactive control — Send, Voice, Later, Done, Queue/Briefs, and `↻ Relook` / Laptop / Holding / Clue — sits inside the bottom **116px thumb zone** (padded for `env(safe-area-inset-bottom)`), with the set-switcher (`⇄ Tools` / `‹ Decide`) pinned to the thumb edge.
4. **Progressive Disclosure via Sheets:** Tapping `🎤`, `Edit ✎`, `Story · N`, `Changes · N`, `Original`, `💤 Later`, or `☰ Queue` opens a lightweight bottom sheet (phone) or right slide-over (tablet/foldable) with zero page jumps.

---

## 3. Bottom Decision Ribbon Architecture (Thumb-Zone Ergonomics)

```text
┌───────────────────────────────────────────────────────────┐
│  TIER A — Primary Action (always visible, 50px height)    │
│  [       Send reply (30s undo)       ]  [  🎤  ]          │
├───────────────────────────────────────────────────────────┤
│  TIER B — Switchable Thumb Ribbon (44px height)           │
│                                                           │
│  SET 1: DECIDE (Default — REPLY card)                     │
│  [ 💤 Later ]  [ ✓ Done ]  [ ☰ Queue (8) ]  [ ⇄ Tools › ] │
│                                                           │
│  SET 1: DECIDE (Default — ALERT card)                     │
│  [ ✓ Done ]  [ 💤 Later ]  [ ✕ Not needed ] [ ⇄ Tools › ] │
│                                                           │
│  ── Tap [ ⇄ Tools › ] (in-place smooth slide, 180ms) ──   │
│                                                           │
│  SET 2: TOOLS (REPLY card)                                │
│  [ ‹ Decide ]  [ ↻ Relook ] [ 💻 Laptop ] [ ⏳ Hold ] [ 📝 Clue ] │
│                                                           │
│  SET 2: TOOLS (ALERT card — zero reply clutter)           │
│  [ ‹ Decide ]  [ ↻ Relook ] [ 📝 Clue ]  [ ☰ Queue (8) ]  │
└───────────────────────────────────────────────────────────┘
```

### Ergonomic Rules for the Ribbon
- **Thumb-Edge Switcher Placement:** `[ ⇄ Tools › ]` sits on the right edge (natural right-thumb resting zone; mirrors automatically in RTL locales), and `[ ‹ Decide ]` returns immediately to Set 1. Users can also swipe left/right on Tier B to flip sets.
- **Auto-Reset on Card Advance:** Advancing to the next card automatically resets Tier B to **Set 1 (Decide)** so the user never lands on a new card in Tools mode.
- **Undo Grace Takeover:** When `Send reply` is tapped, the entire Bottom Decision Ribbon smoothly morphs into the **30s Undo Grace Bar** (`Sending in 29s… [ Undo ] [ Next → ]`) right under the thumb.
- **Touch Targets:** Every ribbon pill maintains `min-block-size: 44px` (`48px` on `@media (pointer: coarse)`) and `>= 6px` gap to prevent mis-taps.

---

## 4. Responsive Device Layouts (4 Viewport Classes)

### 4.1 Handset Portrait (`< 640px` — iPhone, Pixel, Galaxy)
```text
┌─────────────────────────────────────┐
│        • • ● • •   1 / 8            │  38px passive status bar (zero top buttons!)
├─────────────────────────────────────┤
│ ┃ ● Urgent · Due 5 PM        18m    │  Calm Decision Card
│ ┃ [AK] Arjun Kulkarni               │
│ ┃ Finalize Q4 Vendor Quote (₹4.2L)  │
│ ┃                                   │
│ ┃ Wants your sign-off on ₹4.2L to   │
│ ┃ lock the 14-day slot before 5 PM. │
│ ┃                                   │
│ ┃ [ ✓ Approve ₹4.2L ] [ Breakdown ] │  One-tap Decision Chips
│ ┃ [ Defer to Friday ]               │
│ ┃                                   │
│ ┃ ┌───────────────────────────────┐ │
│ ┃ │ Ready reply · To: Arjun  Edit │ │  Compact 2-line preview
│ ┃ │ "Approved at ₹4.2L. Please…"  │ │
│ ┃ └───────────────────────────────┘ │
│ ┃                                   │
│ ┃ [ Story · 4 ] [ Changes · 2 ] [↗] │  Evidence Strip
├─────────────────────────────────────┤
│ [   Send reply (30s undo)   ] [🎤]  │  BOTTOM DECISION RIBBON
│ [💤Later] [✓Done] [☰8] [⇄Tools ›]  │  (100% Thumb Zone)
└─────────────────────────────────────┘
```

### 4.2 Handset Landscape (`640px – 899px` & short-height viewports)
- **32px ultra-slim passive top strip** (`1 / 8 · Urgent`).
- **2-Column Card (`52% / 48%`):** Left = Who + Ask + Evidence; Right = Decision Chips + Compact Draft Preview.
- **Single-Row Compact Bottom Decision Ribbon:** Tier A (`Send reply` + `🎤`) sits on the left half and Tier B (`Later · Done · Queue · ⇄ Tools ›`) sits on the right half in one unified `56px` bottom bar — **zero vertical scrolling**.

### 4.3 Tablet Portrait & Landscape (`900px – 1199px` — iPad, Galaxy Tab, Surface)
- **Left Queue Rail (`320px`):** Segmented tabs (`Needs (8)`, `Resolved (3)`, `Handled (14)`), scannable 3-line cards, bottom `✦ 3 resolved for you →` pill, and `🎙 Brief` button.
- **Right Decision Canvas (`1fr`, centered max `620px`):** Calm passive header (`1 of 8 · Urgent`) + spacious Decision Card + **Bottom Decision Ribbon** (`Send reply` + `🎤` + switchable `Decide ⇄ Tools` ribbon; `☰ Queue` omitted from Tier B since the Left Rail is already visible).
- **Slide-Over Sheets (`390px` right edge):** Voice, Edit Draft, Evidence (`Story` / `Changes` / `Original`), and Snooze presets open from the right without blocking the Queue Rail.

### 4.4 Foldable & Dual-Screen Devices (`@media (horizontal-viewport-segments: 2)`)
- **Left Segment (`env(viewport-segment-width 0 0)`):** Queue Rail (`Needs / Resolved / Handled`).
- **Hinge Safe Zone:** `0px` interactive overlap across the fold crease.
- **Right Segment (`env(viewport-segment-left 1 0)`):** Active Decision Card + **Bottom Decision Ribbon** anchored at thumb height on the right half.

---

## 5. Complexity-Hiding Matrix & Zero-Regression Contract

| Technical Feature | Where It Lives in `v1.1` UX | Backend Route Preserved |
| :--- | :--- | :--- |
| **Approve & Send (30s Undo)** | Ribbon Tier A Primary (`Send reply`) → morphs to Undo Bar | `POST .../approve`, `POST .../undo` |
| **Voice Dictation (`RAM-only`)** | Ribbon Tier A (`🎤`) → Voice Bottom Sheet | `POST .../voice-dictate` |
| **Snooze / Skip** | Ribbon Tier B Set 1 (`💤 Later`) → Snooze Sheet | `POST .../snooze` |
| **Mark Done / Not Needed** | Ribbon Tier B Set 1 (`✓ Done` / `✕ Not needed`) | `POST .../done`, `POST .../not-needed` |
| **Queue, Resolved Briefs, Handled, Cleared, Audio Brief, WA** | Ribbon Tier B Set 1 (`☰ Queue`) on Phone / Left Rail on Tablet | Existing deck context + `POST .../reopen` |
| **In-Deck `↻ Relook`** | Ribbon Tier B Set 2 (`↻ Relook`) — in-deck only (`PROC-U09`) | `POST .../relook` |
| **Stage for Laptop / Holding Reply / Mark Resolved** | Ribbon Tier B Set 2 (`💻 Laptop`, `⏳ Hold`, `✓ Resolve`) | `POST .../stage-desktop`, `.../holding-reply`, `.../resolve` |
| **Add Private Clue / Archive Relook** | Ribbon Tier B Set 2 (`📝 Clue`) → Clue Sheet | `POST .../relook-or-inject` |
| **3-Layer Progressive Disclosure** | Inline Evidence Strip (`Story · N`, `Changes · N`, `Original`) → Evidence Sheet | Existing `series_milestones_view` & `conversation_milestones_view` |
| **Safety Holds (`Amount Mismatch`, `BCC`, `Unshared Link`, `Missing Attachment`)** | Inline verification card above Ribbon (hidden when safe) | Existing `422` & `409` guards |

All `data-ui-guard` anchors, `100%` `t()` i18n keys, `0` `| safe` filters, and `prefers-reduced-motion` / `prefers-color-scheme: dark` rules remain strictly enforced.
