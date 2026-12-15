# Step 05A UX Design Spec — Calm Decision-First Mobile, Tablet & Foldable Experience (`v1.3`)

```text
Document ID   : DEV-STEP-05A-MOBILE-TABLET-DECISION-UX-V1
Version       : 1.3.0 (Adds Automatic Passive Thumb Detection Engine with 3-gesture anti-jitter hysteresis; removes visible hand-switch clutter from the Bottom Decision Ribbon; prev 1.2.0 / 1.1.0 / 1.0.0 in _superseded/)
Status        : Proposed for Owner Review — Pre-Implementation (target release v2.0.12+)
Date          : 2026-12-15
Author        : Mahendra GURAV / Antigravity UX Architecture
Companion To  : STEP_05A_MOBILE_VOCAL_PACING_AND_WHATSAPP_UI_ALGORITHMS_v1.5.md
Target Files  : mail_organizer_v1/surfaces/templates/mobile_card.html (future implementation)
                mail_organizer_v1/locales/en_US.json (future i18n keys)
Interactive   : v2012_mobile_tablet_ux_previews_v1_3.html (live automatic thumb detection + 4 device previews)
Purity Law    : Zero backend contract regressions; 100% UI-GUARD, WCAG AA, and i18n compliance.
```

---

## 1. Revision Summary (`v1.2 → v1.3`)

- **Automatic Passive Thumb Detection (Zero Manual Clutter):** Removed the visible `⇆ Switch` button/label from the Bottom Decision Ribbon. The UI now silently detects whether the user is operating with their **left thumb** or **right thumb** using standard browser touch/pointer geometry and glides `⇄ Tools / ⇄ Decide` and `🎤` to the active thumb edge automatically.
- **Anti-Jitter Hysteresis Guarantee:** Buttons **never** jump mid-tap. A 3-gesture rolling confidence window ensures the ribbon only glides to the new side **after** a scroll/interaction settles (or on card advance).
- **Silent Instant Override:** Swiping horizontally left or right directly on the Bottom Decision Ribbon immediately snaps the anchor to that side (and persists in `localStorage`) for two-handed, desk, or stylus use.

---

## 2. Visual Hierarchy: 3 Cognitive Zones

```text
┌───────────────────────────────────────────────────────────┐
│  ZONE 1 — PASSIVE CONTEXT (Top 34px)                      │
│  Progress dots (• • ● • •  1 / 8) · Zero top-corner reach │
├───────────────────────────────────────────────────────────┤
│  ZONE 2 — MIDDLE COGNITIVE ATTENTION ZONE (Decision Core) │
│  1. Urgency + Who + Subject + 1–2 line Ask                │
│  2. INLINE KEY CHANGES (unfolded scannable delta pills)   │
│  3. INLINE STORY (unfolded latest-first compact scroll)   │
│     └─ Quiet [Original ↗] per turn & header (folded)      │
│  4. Quick Decision Chips + Compact 2-line Reply Preview   │
├───────────────────────────────────────────────────────────┤
│  ZONE 3 — AUTO-ADAPTIVE BOTTOM DECISION RIBBON            │
│  • Zero hand-switch UI clutter                            │
│  • Same-spot [⇄ Tools] ↔ [⇄ Decide] toggle (0px travel)   │
│  • Auto-docks to active thumb (Left or Right)             │
└───────────────────────────────────────────────────────────┘
```

---

## 3. Automatic Passive Thumb Detection Engine (Client-Side Spec)

Implemented as a zero-dependency, `< 60`-line passive listener in `mobile_card.html` (zero network calls, zero telemetry leakage, persisted only in `localStorage['mo2_thumb_side']`):

| Signal | Browser API | Left-Thumb Evidence | Right-Thumb Evidence | Neutral (Ignored) |
| :--- | :--- | :--- | :--- | :--- |
| **1. Touch / Pointer X-Zone** | `touchstart` / `pointerdown` (`clientX / innerWidth`) | `x < 0.42` (`-1`) | `x > 0.58` (`+1`) | `0.42 ≤ x ≤ 0.58` (`0`) |
| **2. Scroll Arc Slope** | `touchmove` (`dx / dy` during vertical scroll) | Positive diagonal arc (`↘`/`↖`, `-0.5`) | Negative diagonal arc (`↙`/`↗`, `+0.5`) | Vertical / small `|dx|` (`0`) |
| **3. Contact Ellipse Angle** | `Touch.rotationAngle` *(Android Chrome; `0` on iOS)* | Counter-clockwise tilt (`-0.5`) | Clockwise tilt (`+0.5`) | `0°` or unsupported (`0`) |

### Anti-Jitter State Machine
1. **Window:** Rolling queue of the last `3` non-neutral gestures on the card body (`decision-scroll`).
2. **Threshold:** Switch active side only when `|sum(last_3_scores)| >= 2.5` (i.e., 3 consecutive gestures clearly on the opposite side).
3. **Settle-Only Commit:** Never mutate layout during `touchstart`/`pointerdown`. Commit the side glide only on `touchend` + `220ms` idle settle (or immediately on card navigation), with a subtle `180ms` transition (disabled under `prefers-reduced-motion: reduce`).
4. **Silent Override:** A horizontal swipe (`|dx| > 40px`, `|dx| > |dy|`) directly on the Bottom Decision Ribbon immediately commits `dx < 0 → left` or `dx > 0 → right` and resets the rolling window.

---

## 4. Middle Cognitive Zone (Unfolded Decision Makers, Zero Flood)

- **Inline Key Changes (`REPLY` & `HOLD`):** Compact horizontal delta pills (`Quote: ₹4.55L → ₹4.20L (-₹35k)` · `SLA: 21d → 14d`) directly under the Ask. Tapping a delta highlights its citing turn in the Story below.
- **Inline Latest-First Story (`REPLY` & `ALERT`):** Always visible, newest-first, height-bounded (`128px` phone / `168px` tablet / `92px` landscape) with a soft bottom fade. Shows latest 2 turns immediately without clicking.
- **Contextual Folded `Original`:** Raw email content stays folded to prevent visual flooding, accessible via quiet **`Original ↗`** on the Story header and **`Raw ↗`** on each individual turn (opening the folded Reference sheet + `Open in Gmail ↗`).

---

## 5. Bottom Decision Ribbon (`0px` Same-Spot Toggle)

### Right-Thumb Auto-Docked
```text
TIER A:         [       Send reply (30s undo)       ] [ 🎤 ]
TIER B (Decide):[ 💤 Later ] [ ✓ Done ] [ ☰ 8 ] [ ⇄ Tools  ] ◀─ Right thumb
                                                  ▼ 0px travel
TIER B (Tools): [ ↻ Relook ] [ 💻 Lap ] [ ⏳ ] [ 📝 ] [ ⇄ Decide ] ◀─ SAME SPOT
```

### Left-Thumb Auto-Docked
```text
TIER A:         [ 🎤 ] [       Send reply (30s undo)       ]
TIER B (Decide):[ ⇄ Tools  ] [ ☰ 8 ] [ ✓ Done ] [ 💤 Later ]
                  ▲ Left thumb (0px travel)
TIER B (Tools): [ ⇄ Decide ] [ ↻ Relook ] [ 💻 Lap ] [ ⏳ ] [ 📝 ]
                  ▲ SAME SPOT
```

- **Alert Cards:** Omit `🎤`, `💻 Laptop`, and `⏳ Hold`; Tier A = `Open in Console ↗`; Tier B Set 1 = `✓ Done · 💤 Later · ✕ Dismiss · [⇄ Tools]`; Set 2 = `↻ Relook · 📝 Clue · ☰ Queue · [⇄ Decide]`.
- **Undo Grace Takeover:** Tapping `Send reply` morphs the ribbon in-place into the 30s Undo Bar (`Sending in 29s… [ Undo ] [ Next → ]`).

---

## 6. Responsive Matrix & Zero-Regression Contract

- **Handset Portrait (`< 640px`):** Passive 34px top dots → Inline Changes + Latest-First Story → 2-tier Auto-Adaptive Bottom Ribbon.
- **Handset Landscape (`640–899px`):** 2-column card + single-row compact Auto-Adaptive Bottom Ribbon (zero vertical scroll).
- **Tablet (`900–1199px`) & Foldable (`horizontal-viewport-segments: 2`):** Left Queue Rail + Right Decision Canvas (hinge-safe on foldables) + Auto-Adaptive Bottom Ribbon (`☰ Queue` omitted from Tier B since rail is visible).
- **Strict Parity:** Preserves 100% of `v2.0.11` backend routes, `data-ui-guard` anchors, `t()` i18n keys, `0` `| safe` filters, `48px` coarse touch targets, and dark/light tokens.
