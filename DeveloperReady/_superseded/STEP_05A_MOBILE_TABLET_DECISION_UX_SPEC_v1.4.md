# Step 05A UX Design Spec — Calm Decision-First Mobile, Tablet & Foldable Experience (`v1.4`)

```text
Document ID   : DEV-STEP-05A-MOBILE-TABLET-DECISION-UX-V1
Version       : 1.4.0 (Specifies single-row horizontal-scroll Key Changes rail with impact-priority ordering, right-edge peek fade, and All N ▾ safety-valve sheet for multi-change negotiations; prev 1.3.0 / 1.2.0 / 1.1.0 / 1.0.0 in _superseded/)
Status        : Proposed for Owner Review — Pre-Implementation (target release v2.0.12+)
Date          : 2026-12-15
Author        : Mahendra GURAV / Antigravity UX Architecture
Companion To  : STEP_05A_MOBILE_VOCAL_PACING_AND_WHATSAPP_UI_ALGORITHMS_v1.5.md
Target Files  : mail_organizer_v1/surfaces/templates/mobile_card.html (future implementation)
                mail_organizer_v1/locales/en_US.json (future i18n keys)
Interactive   : v2012_mobile_tablet_ux_previews_v1_4.html (6-change horizontal rail + auto thumb detection + 4 devices)
Purity Law    : Zero backend contract regressions; 100% UI-GUARD, WCAG AA, and i18n compliance.
```

---

## 1. Revision Summary (`v1.3 → v1.4`)

- **Single-Row Horizontal-Scroll Key Changes Rail (Zero Vertical Flooding):** When a negotiation thread has many changed terms (3–15+), Key Changes NEVER wrap vertically onto multiple lines (which would push the Story and Decision Chips off screen). Instead, they render as a **single fixed-height (`36px`) horizontally scrollable rail** with:
  1. **Impact-Priority Ordering:** Money / Amounts & Deadlines first → SLA / Dates second → Commercial Terms / Locations third, ensuring the top 2 decision-making deltas are always visible without scrolling.
  2. **Visual Peek Affordance:** `flex-wrap: nowrap`, `overflow-x: auto`, `scroll-snap-type: x proximity`, and a **soft right-edge gradient fade** with the next pill visibly peeking out.
  3. **`All N ▾` Safety Valve (`N >= 3` or `HIGH_DELTA_ROLLUP`):** Quiet header above the rail (`CHANGES · 6` on left, **`All 6 ▾`** on right) opening a clean vertical **All Changes Sheet** for effortless side-by-side review of dense contracts.
  4. **Adaptive Width:** Automatically reveals 3–5 pills side-by-side on Landscape, Tablet, and Foldable viewports before scrolling kicks in.

---

## 2. Visual Hierarchy: 3 Cognitive Zones

```text
┌───────────────────────────────────────────────────────────┐
│  ZONE 1 — PASSIVE CONTEXT (Top 34px)                      │
│  Progress dots (• • ● • •  1 / 8) · Zero top-corner reach │
├───────────────────────────────────────────────────────────┤
│  ZONE 2 — MIDDLE COGNITIVE ATTENTION ZONE (Decision Core) │
│  1. Urgency + Who + Subject + 1–2 line Ask                │
│  2. INLINE KEY CHANGES RAIL (Single-row horizontal swipe) │
│     CHANGES · 6                                 All 6 ▾   │
│     [Quote: ₹4.55L→₹4.20L] [SLA: 21d→14d] [Paym░░]        │
│  3. INLINE STORY (unfolded latest-first compact scroll)   │
│     └─ Quiet [Original ↗] per turn & header (folded)      │
│  4. Quick Decision Chips + Compact 2-line Reply Preview   │
├───────────────────────────────────────────────────────────┤
│  ZONE 3 — AUTO-ADAPTIVE BOTTOM DECISION RIBBON            │
│  • Zero manual hand-switch UI clutter                     │
│  • Same-spot [⇄ Tools] ↔ [⇄ Decide] toggle (0px travel)   │
│  • Auto-docks to active thumb (3-gesture hysteresis)      │
└───────────────────────────────────────────────────────────┘
```

---

## 3. Single-Row Key Changes Rail Spec (`REPLY` & `HOLD` Cards)

- **When `count == 0`:** Omitted completely (`0px` height).
- **When `1 <= count <= 2`:** Renders cleanly on one row without fade or `All N ▾` header.
- **When `count >= 3`:**
  - Header strip: `CHANGES · {count}` (left) + **`All {count} ▾`** button (right, opens vertical All Changes Sheet showing `Slot · Was → Now · Delta · Citation`).
  - Scroll rail: `display: flex; flex-wrap: nowrap; gap: 6px; overflow-x: auto; scroll-snap-type: x proximity; padding-right: 28px;` with a `28px` right-edge gradient fade overlay (`pointer-events: none`).
  - **Tap-to-Cite:** Tapping any delta pill highlights its citing turn inside the inline **Story** feed immediately below.
  - **Gesture Isolation:** Horizontal scrolling inside the Changes rail stops propagation to any card-level swipe detector so swiping changes never triggers thumb-side detection or card navigation.

---

## 4. Inline Latest-First Story & Folded `Original`

- Always visible inline, ordered **newest → oldest**, height-bounded (`128px` phone / `168px` tablet / `92px` landscape) with a soft bottom fade.
- Raw email content stays folded to prevent visual flooding, accessible via quiet **`Original ↗`** on the Story header and **`Raw ↗`** on each individual turn (opening the folded Reference sheet + `Open in Gmail ↗`).

---

## 5. Automatic Passive Thumb Detection & Bottom Decision Ribbon

- **3 Passive Signals:** Touch/Pointer X-Zone (`< 42%` left / `> 58%` right), vertical scroll arc slope, and `Touch.rotationAngle` (where supported).
- **Anti-Jitter Hysteresis:** 3 consecutive non-neutral gestures on the card body + `220ms` settle-only commit (never flips mid-tap). Persists in `localStorage['mo2_thumb_side']`.
- **Silent Override:** Horizontal swipe (`|dx| > 40px`) directly on the Bottom Decision Ribbon snaps Left/Right immediately.
- **Same-Spot Toggle Guarantee (`0px` thumb travel):** `⇄ Tools` and `⇄ Decide` share the exact same fixed-width slot (`flex: 0 0 94px`) anchored to the active thumb edge.
- **Alert Cards:** Omit `🎤`, `💻 Laptop`, and `⏳ Hold`; Tier A = `Open in Console ↗`; Tier B Set 1 = `✓ Done · 💤 Later · ✕ Dismiss · [⇄ Tools]`; Set 2 = `↻ Relook · 📝 Clue · ☰ Queue · [⇄ Decide]`.

---

## 6. Responsive Matrix & Zero-Regression Contract

- **Handset Portrait (`< 640px`), Handset Landscape (`640–899px`), Tablet (`900–1199px`), and Foldable (`horizontal-viewport-segments: 2`)** all share identical mental models and zero-regression parity with `v2.0.11` backend routes, `data-ui-guard` anchors, `100%` `t()` i18n keys, `0` `| safe` filters, `48px` coarse touch targets, and dark/light tokens.
