# Step 05A UX Design Spec — Calm Decision-First Mobile, Tablet & Foldable Experience (`v1.0`)

```text
Document ID   : DEV-STEP-05A-MOBILE-TABLET-DECISION-UX-V1
Version       : 1.0.0 (Proposed for Owner Review — Pre-Implementation; target release v2.0.12+)
Date          : 2026-12-15
Author        : Mahendra GURAV / Antigravity UX Architecture
Companion To  : STEP_05A_MOBILE_VOCAL_PACING_AND_WHATSAPP_UI_ALGORITHMS_v1.5.md
Target Files  : mail_organizer_v1/surfaces/templates/mobile_card.html (future implementation)
                mail_organizer_v1/locales/en_US.json (future i18n keys)
Interactive   : v2012_mobile_tablet_ux_previews.html (clickable Phone / Landscape / Tablet / Foldable preview)
Purity Law    : Zero backend contract regressions; 100% UI-GUARD, WCAG AA, and i18n compliance.
```

---

## 1. Problem Statement & Clutter Audit (Why `v2.0.11` Feels Crowded)

The `v2.0.11` mobile card is functionally complete, but it exposes internal system architecture directly to the owner:

| Screen Area | Current `v2.0.11` (`mobile_card.html`) | Friction for the User | New `v1.0` Decision-First UX |
| :--- | :--- | :--- | :--- |
| **Top Bar** | Sticky 120–140px box with `Card 1 of N`, two full-width `Prev`/`Next` pills, and an inline `More & Queue ▾` drawer | Eats ~20% of phone height before the email starts | **Slim 48px bar**: `☰ Queue (8)` · compact progress dots (`1 / 8`) · `⋯` overflow |
| **Header Metadata** | 5–7 technical pills (`Reply`, `High`, `Ready to send`, `Ball: You`, `1-tap safe`, `Desktop slot`) + `↻ Relook` above the subject | Looks like a Jira ticket; forces reading system enums | **1 human urgency line** (e.g. `● Urgent · Due 5 PM`) + colored left edge. Safety chips appear **only** when a hold is active (silence = safe) |
| **Voice Dictation** | Always-expanded full-screen purple card with RAM badge, instructions, Record, Undo, Clear, line list, and text drawer | Dominates scroll even on simple 1-tap approvals | **Docked `🎤` pill** in the Reply Preview / Bottom Dock → opens a clean **Voice Bottom Sheet** on tap |
| **Staged Draft** | Raw `To:`, `Cc:`, `Subject:`, 6-row `<textarea>`, plus 4 stacked buttons (`Send`, `Save Draft`, `Reply`, `Reply All`) | Feels like a desktop email composer crammed onto a phone | **Compact 2-line Reply Preview card**; tap to edit or toggle Reply / Reply-All in a clean sheet |
| **History & Context** | 5 stacked `<details>` drawers (`Story`, `Related`, `Milestones`, `360° Timeline`, `Add Clue`, `Escape Actions`) | Visual wall of accordions at the bottom of every card | **1 clean 3-tab Evidence Strip** (`Story · 4` · `Changes · 2` · `Original`) opening a single **3-Layer Evidence Sheet** |
| **Tablet & Foldable** | Hard-capped `max-inline-size: 33rem` single column centered in gray space | Wastes 60% of iPad / Android Tab / Fold screen | **Adaptive 2-Pane Split View** (Queue rail + Calm Decision Canvas; hinge-aware on foldables) |

---

## 2. Core Design Principle: **"3-Second Scan, 1-Thumb Decision"**

Every screen is governed by four strict rules:
1. **Hide All Technical Complexity:** Never render internal enums (`READY_TO_SEND`, `MOBILE_1TAP_SAFE`, `BALL_IN_COURT`, `DRAFT_VERSION`, `RAM-ONLY AUDIO`) on the main decision canvas. Technical invariants remain enforced in the backend and surfaced only when they require human intervention.
2. **One Focal Question Per Card:** Above the fold on a `390×844` handset, the user must immediately see:
   - **Who** is asking (avatar monogram + human name + subtle time/urgency)
   - **What they need** (1–2 crisp sentences, max ~28 words)
   - **What to do** (2–3 one-tap decision chips or primary action)
3. **Thumb-Zone Ergonomics:** Primary decisions live exclusively in the bottom **88px floating dock** (with `env(safe-area-inset-bottom)`), reachable with one thumb. Secondary/power actions (`↻ Relook`, `Add clue`, `Stage for laptop`, `Holding reply`, `Mark resolved`, `Open in Gmail`) live in the `⋯` overflow sheet.
4. **Progressive Disclosure via Sheets (Zero Page Jumps):** Tapping `🎤 Speak`, `Edit draft`, `Story · 4`, `☰ Queue`, or `⋯` opens a lightweight native `<dialog>` / bottom sheet (or right slide-over on tablets) so the user never loses scroll position or mental context.

---

## 3. Complexity-Hiding Matrix (Backend vs. Surface)

| Technical Capability | Where Complexity Lives (Backend) | What the User Sees on Mobile/Tablet |
| :--- | :--- | :--- |
| **Tri-Engine Triage & `JEV-01..04`** | `cognition/tri_engine_router.py` | Only the result: 1–2 line plain-English ask + 2–3 decision chips |
| **Safety Verifier (`BCC`, `Amount Mismatch`, `Unshared Drive`, `Missing Attachment`)** | `drafting/safety_verifier.py` + `422` HTTP guards | **Silent when passing.** When triggered: 1 compact inline alert card with the exact fix (e.g., visual crop + 1 checkbox) |
| **30s Undo Window + Atomic `ETag` CAS** | `mobile_card_routes.py` (`UNDO_HOLD` + `409`) | Smooth bottom **30s Undo Toast** with countdown bar and bold `Undo` button |
| **Uncapped Thread Hydration + DSN Bounce Shielding** | `PROC-C13` + `relook_and_sync_thread` | Only a subtle `⚠ 1 recipient bounced` pill if active; `↻ Relook` neatly tucked in `⋯` menu |
| **3-Layer Progressive Disclosure** | `extract_clean_delta_and_reference` | Clean `Story · N` pill → Sheet with key milestones → tap `[Show repeats]` → tap `[Original]` |
| **Owner Preference Learning (`v2.0.5`)** | `OwnerActionKind` telemetry | Invisible; naturally makes `Not needed`, `Snooze`, and `This needed me` smarter over time |
| **Resolved-For-You Briefing (`v2.0.7`)** | `brief_pending` → close-after-brief | Calm top pill `3 resolved for you →` inside the `☰ Queue` sheet (and on the All Clear screen) |

---

## 4. Responsive Device Architecture (4 Viewport Classes)

### 4.1 Handset Portrait (`< 640px` — iPhone, Pixel, Galaxy)
```text
┌─────────────────────────────────────┐
│ ☰ Queue (8)     • • ● • •     ⋯     │  48px slim bar (sticky)
├─────────────────────────────────────┤
│ ┃ ● Urgent · Today 5 PM             │  2px left urgency accent
│ ┃                                   │
│ ┃ [AK] Arjun Kulkarni · 18m ago     │  Sender + monogram
│ ┃ Finalize Q4 Vendor Quote (₹4.2L)  │  Subject (2 lines max)
│ ┃                                   │
│ ┃ Wants your sign-off on the revised│  THE ASK (1–2 crisp lines)
│ ┃ ₹4.2L quote before 5 PM today.    │
│ ┃                                   │
│ ┃ [ ✓ Approve ₹4.2L ]               │  One-tap Decision Chips
│ ┃ [ Ask for breakdown ] [ Defer ]   │  (tapping updates draft)
│ ┃                                   │
│ ┃ ┌───────────────────────────────┐ │
│ ┃ │ Ready reply · To: Arjun    ✎  │ │  Compact Draft Preview
│ ┃ │ "Approved at ₹4.2L. Please…"  │ │  (tap to edit / Reply-All)
│ ┃ └───────────────────────────────┘ │
│ ┃                                   │
│ ┃ [ Story · 4 ] [ Changes · 2 ] [↗] │  1-row Evidence Strip
├─────────────────────────────────────┤
│ [   Send reply (30s undo)   ] [🎤]  │  Floating Thumb Dock
│       [ 💤 Later ]   [ ✓ Done ]     │  (safe-area padded)
└─────────────────────────────────────┘
```

### 4.2 Handset Landscape (`640px – 899px` & `max-height: 500px`)
- **40px compact top bar** (single line, no wrapping).
- **2-Column Split Grid (`52% / 48%`):**
  - **Left Column (Context):** Urgency line, Sender, Subject, The Ask, Evidence Strip.
  - **Right Column (Decision):** Decision Chips, Compact Draft Preview, and inline Send / `🎤` / Later buttons — keeping the entire decision visible **with zero vertical scrolling**.

### 4.3 Tablet Portrait & Landscape (`900px – 1199px` — iPad, Galaxy Tab, Surface)
```text
┌───────────────────────┬──────────────────────────────────────────────┐
│ ResQ Deck         [🎙]│  1 of 8 · Urgent                  [↻] [⋯]    │
│ [Needs(8)] [Done(14)] │                                              │
├───────────────────────┤      ┌────────────────────────────────┐      │
│ ▌● Arjun Kulkarni 18m │      │ [AK] Arjun Kulkarni            │      │
│   Q4 Vendor Quote     │      │ Finalize Q4 Vendor Quote       │      │
│   Approve ₹4.2L?      │      │                                │      │
│ ───────────────────── │      │ Wants your sign-off on ₹4.2L…  │      │
│  ● Google Cloud   1h  │      │                                │      │
│   Spend limit alert   │      │ [✓ Approve] [Breakdown] [Defer]│      │
│   4 updates · Breached│      │                                │      │
│ ───────────────────── │      │ ┌────────────────────────────┐ │      │
│  ○ NoBroker       3h  │      │ │ Ready reply · Edit / Mic   │ │      │
│   Buyer Benefit Prog  │      │ └────────────────────────────┘ │      │
│   24 msgs · Follow-up │      │                                │      │
│ ───────────────────── │      │ [Story · 4] [Changes · 2] [↗]  │      │
│ ✦ 3 resolved for you  │      └────────────────────────────────┘      │
│                       │      [ Send reply (30s) ] [🎤] [Later]       │
└───────────────────────┴──────────────────────────────────────────────┘
```
- **Left Rail (`320px`, scrollable):** Segmented tabs (`Needs You`, `Resolved`, `Handled`), ultra-scannable 3-line cards, 1-tap switching without full-page reload.
- **Right Canvas (`1fr`, centered reading measure `max-width: 640px`):** Same calm decision card with generous whitespace.
- **Evidence / Voice / Overflow:** Opens as a sleek **right-edge slide-over panel (`380px`)** instead of covering the whole screen.

### 4.4 Foldable & Dual-Screen Devices (Unfolded — CSS `horizontal-viewport-segments: 2`)
- Uses `@media (horizontal-viewport-segments: 2)` with `env(viewport-segment-width 0 0)` and `env(viewport-segment-left 1 0)`:
  - **Left Pane (Segment 0):** Queue Rail (or Context + Evidence Timeline when inspecting a deep thread).
  - **Right Pane (Segment 1):** Active Decision Card + Draft & Action Dock.
  - **Hinge Safe Zone:** Guaranteed `0px` overlap across the physical fold crease.

---

## 5. Card Archetypes & Interactive Sheets

### 5.1 `REPLY` Card (Draft-Eligible)
- **Above the Fold:** Urgency line → Sender + Subject → The Ask (1–2 lines) → 2–3 Decision Option Chips → Compact 2-line Reply Preview (`Tap to edit`).
- **Thumb Dock:** Primary **`Send reply`** (subtitle `30s undo`) + **`🎤`** (Voice Studio Sheet) + **`Later`** (Snooze Sheet: *Tonight 6 PM / Tomorrow 9 AM / Next Mon / Skip*) + **`✓ Done`**.
- **Staff Chase (conditional):** If `one_tap_staff_asks` is present, renders as a single crisp action banner right above the Reply Preview: `Need info from Priya? [ Ask Priya on WhatsApp → ]`.

### 5.2 `ALERT` Card (Automated / `no-reply` / Alert Series)
- **Zero reply clutter:** No decision chips, no draft preview, no voice mic, no Reply/Reply-All.
- **Above the Fold:** `● Alert · 4 updates` → Sender + Subject → **Latest state** (clean 3-step progression pill, e.g., `Warning → 90% → Breached`) → **Why it needs you** (1 line).
- **Evidence Strip:** `[ 4 updates ]  [ Original email ]`.
- **Thumb Dock:** Primary **`Open in Console ↗`** (domain-verified `source_url`, Gmail fallback) + 3 equal calm buttons: **`✓ Done`** · **`💤 Later`** · **`✕ Not needed`**.

### 5.3 Safety Hold Card (`AMOUNT_MISMATCH_HOLD`, `VISUAL_CROP_REVIEW_REQUIRED`, `UNSHARED_LINK`, `BCC_LOCK`)
- Appears **only** when triggered, rendered as a high-contrast inline verification card right above the Decision Dock:
  - Visual crop thumbnail (tap to zoom) + 1-line discrepancy summary + single clear confirmation checkbox (`I verified the ₹4,20,000 total`).
  - Primary `Send reply` button stays softly disabled until the single check is satisfied.

### 5.4 Four Lightweight Bottom Sheets (Phone) / Slide-Overs (Tablet)
1. **Voice Studio Sheet (`🎤`):** Large pulsing mic button, live dictated bullet list, `Undo last`, `Clear`, `Type instead`, and `Apply to reply`. Preserves `data-ram-only-audio="true"` and all spoken self-correction commands (`PROC-N02`).
2. **Evidence Sheet (`Story · N` / `Changes · N` / `Original`):** Clean 3-tab sheet implementing `PROC-U09` 3-layer progressive disclosure:
   - *Story tab:* Chronological milestones (with `[Show K earlier ▾]` / `[×N repeats ▾]` and per-item `[Reference ▾]` + `Open in Gmail ↗`).
   - *Changes tab:* Clean key-value delta cards (replaces cramped horizontal CNT/REV tables on narrow phones).
   - *Original tab:* Clean scrollable full message + attachments preview + `Open in Gmail ↗`.
3. **Queue & Briefs Sheet (`☰`):** Segmented list of `Needs You`, `Resolved for you` (with once-only briefing note + `This needed me`), `Handled`, and `Cleared`, plus quick links to **Audio Brief (`🎙`)** and **WhatsApp**.
4. **Overflow Sheet (`⋯`):** Power actions kept neatly out of sight until needed:
   - `↻ Relook & sync thread` (in-deck only, per `PROC-U09`)
   - `Save as Gmail draft`
   - `Switch Reply / Reply All`
   - `Stage for laptop` / `Send holding reply`
   - `Add a private clue / note`
   - `Open original in Gmail ↗`

### 5.5 "All Clear" Zen State
- Calm illustration/icon + `"You're all caught up"` + 1-line summary (`14 handled · 3 resolved for you`).
- Direct tap pills to peek at **Resolved for you (3)**, **Audio Brief (3m)**, or **Return to WhatsApp**.

---

## 6. Visual Design System & Accessibility Tokens

| Token | Light Mode | Dark Mode | Purpose |
| :--- | :--- | :--- | :--- |
| `--bg` | `#F6F7F9` (Warm Mist) | `#0B0F17` (Deep Slate) | Calm, low-glare canvas |
| `--surface` | `#FFFFFF` | `#151B26` | Primary decision card |
| `--surface-2` | `#F1F4F8` | `#1E2736` | Draft preview & subtle pills |
| `--text` | `#0F172A` | `#F8FAFC` | Primary copy (WCAG AAA contrast) |
| `--muted` | `#526071` | `#94A3B8` | Metadata & timestamps (WCAG AA) |
| `--primary` | `#2563EB` (Calm Cobalt) | `#3B82F6` | Primary decision CTA |
| `--accent-voice` | `#6D28D9` | `#A78BFA` | Voice mic pill & waveform |
| `--urgent` | `#DC2626` | `#F87171` | Critical left-edge bar & dot |
| `--warn` | `#D97706` | `#FBBF24` | Attention / Hold border |
| `--ok` | `#15803D` | `#4ADE80` | Undo toast & Resolved badge |

- **Typography:** System UI stack, generous line-height (`1.5`), `17px` body on mobile (`16px` on tablet), `clamp(1.25rem, 1.1rem + 0.8vw, 1.5rem)` subject heading.
- **Touch Targets:** Every interactive control strictly `>= 48×48px` on `@media (pointer: coarse)` with `>= 8px` spacing between adjacent targets.
- **Motion:** Subtle `180ms cubic-bezier(0.2, 0.8, 0.2, 1)` sheet transitions; completely disabled under `@media (prefers-reduced-motion: reduce)`.

---

## 7. Zero-Regression Contract & `UI-GUARD` Parity Checklist

When approved for implementation (future `v2.0.12`), `mobile_card.html` MUST preserve:
1. **100% Backend Route Parity:** All existing `POST /mail/triage/{card_token}/{approve,stage,undo,done,snooze,not-needed,reopen,relook,relook-or-inject,voice-dictate,one-tap-ask,revocations,open-source,stage-desktop,holding-reply,resolve}` endpoints unchanged.
2. **All `data-ui-guard` & `data-action` Hooks:** Preserved on their corresponding cards/sheets so every existing contract & unit test (`test_ui_guards.py`, `test_v205_*`, `test_v209_*`) passes without weakening assertions.
3. **100% i18n (`t()`):** Zero hardcoded visible text strings; zero `| safe` filters in Jinja templates.
4. **Desktop Congruence (`PROC-U10`):** Shares identical terminology (`Needs You`, `Resolved for you`, `Handled`, `Cleared`, `Story`, `Changes`, `↻ Relook`) with `desktop_workspace.html`.
