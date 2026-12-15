# Step 05A UX Design Spec — Calm Decision-First Mobile, Tablet & Foldable Experience (`v1.2`)

```text
Document ID   : DEV-STEP-05A-MOBILE-TABLET-DECISION-UX-V1
Version       : 1.2.0 (Encashes middle cognitive zone with always-visible inline Key Changes + compact latest-first Story feed; makes Bottom Decision Ribbon ambidextrous with same-spot Tools ⇄ Decide toggle; prev 1.1.0 & 1.0.0 in _superseded/)
Status        : Proposed for Owner Review — Pre-Implementation (target release v2.0.12+)
Date          : 2026-12-15
Author        : Mahendra GURAV / Antigravity UX Architecture
Companion To  : STEP_05A_MOBILE_VOCAL_PACING_AND_WHATSAPP_UI_ALGORITHMS_v1.5.md
Target Files  : mail_organizer_v1/surfaces/templates/mobile_card.html (future implementation)
                mail_organizer_v1/locales/en_US.json (future i18n keys)
Interactive   : v2012_mobile_tablet_ux_previews_v1_2.html (clickable Phone / Landscape / Tablet / Foldable preview)
Purity Law    : Zero backend contract regressions; 100% UI-GUARD, WCAG AA, and i18n compliance.
```

---

## 1. Revision Summary (`v1.1 → v1.2`)

1. **Encash the Middle Cognitive Attention Zone (Unfolded Decision Makers):**
   - **Never fold `Changes` or `Story`:** Both are primary decision makers and now render **inline** in the middle of the screen — where the user's eye naturally rests — without requiring a tap to discover.
   - **Zero Flooding:**
     - **Key Changes Strip:** Compact horizontal delta pills (`Quote: ₹4.55L → ₹4.20L (-₹35k)` · `SLA: 21d → 14d`) directly under the Ask — scannable in under 1 second.
     - **Latest-First Compact Story Feed:** Always-visible, height-bounded (`max-height: 132px` on phone, `180px` on tablet) vertical micro-timeline ordered **newest first**, with a subtle bottom scroll fade so the latest 2 turns are immediately readable while older turns scroll smoothly in place.
   - **Contextual Folded `Original`:** Raw email text remains folded so it never floods the screen, but is now accessible **in context** via a quiet `Original ↗` micro-link right on the Story header and on each individual Story turn (opening the compact folded Reference sheet + `Open in Gmail ↗`).
2. **Ambidextrous Thumb-Anchored Bottom Decision Ribbon (`Zero Thumb Travel`):**
   - **Same-Spot Toggle Guarantee:** Tapping **`⇄ Tools`** flips the action pills in Tier B while keeping **`⇄ Decide`** pinned to the **exact same physical screen coordinates** — your thumb never travels across the screen to switch back.
   - **Active-Thumb Docking (Not Static Left or Right):** Both the `⇄ Tools / ⇄ Decide` toggle and the `🎤` Mic button dynamically dock to whichever thumb the user is currently using (**Right-Thumb Mode** or **Left-Thumb Mode**):
     - **Automatic Handedness Adaptation:** Touch-position heuristic (detecting dominant thumb side on ribbon/scroll interactions) + **1-tap thumb-flip** (`⇆` micro-control in ribbon header or horizontal swipe on the ribbon) snaps the toggle & mic to Left or Right instantly and persists in `localStorage`.

---

## 2. Visual Hierarchy: 3 Cognitive Zones

```text
┌───────────────────────────────────────────────────────────┐
│  ZONE 1 — PASSIVE CONTEXT (Top 38px)                      │
│  Progress dots (• • ● • •  1 / 8) · Zero top-corner reach │
├───────────────────────────────────────────────────────────┤
│  ZONE 2 — MIDDLE COGNITIVE ATTENTION ZONE (Decision Core) │
│  1. Urgency + Who + Subject + 1–2 line Ask                │
│  2. INLINE KEY CHANGES (scannable delta pills, unfolded)  │
│  3. INLINE STORY (latest-first compact scroll feed)       │
│     └─ Quiet [Original ↗] per turn & header (folded)      │
│  4. Quick Decision Chips + Compact 2-line Reply Preview   │
├───────────────────────────────────────────────────────────┤
│  ZONE 3 — AMBIDEXTROUS BOTTOM DECISION RIBBON (Thumb)     │
│  • Same-spot [⇄ Tools] ↔ [⇄ Decide] toggle (0px travel)   │
│  • Docks to active thumb (Left-Thumb or Right-Thumb)      │
└───────────────────────────────────────────────────────────┘
```

---

## 3. Middle Cognitive Zone Specification (Unfolded, Never Flooded)

### 3.1 Inline Key Changes (`REPLY` & `HOLD` Cards)
- Replaces hidden tables/drawers with a compact, single-row (wrapping if needed) **Delta Pill Strip** directly beneath the Ask:
  - Example: `Quote: ₹4.55L → ₹4.20L (-₹35k)` · `Delivery: 21d → 14d`
  - Only renders when `cnt_rev_rows_view` has deltas (zero empty space when no numeric/term changes exist).
  - Tapping a delta pill highlights its citing turn in the Story feed below.

### 3.2 Compact Latest-First Story Feed (`REPLY` & `ALERT` Cards)
- Always visible inline, ordered **newest → oldest**, bounded with `max-height: 132px` (phone) / `180px` (tablet) and a soft gradient fade at the bottom when scrollable.
- **Header strip:** `STORY · 4 TURNS (LATEST FIRST)` on the left, quiet **`Original ↗`** link on the right (opens folded full original email + Gmail link).
- **Turn rows (2-line max each):**
  - **Row 1 (Latest — highlighted left dot):** `Today 11:42 · Arjun` + `[Raw ↗]` → *"Revised quote to ₹4.2L, 14-day SLA. Needs sign-off by 5 PM."*
  - **Row 2:** `Yesterday 4:15 · You` + `[Raw ↗]` → *"Asked for ₹35k reduction and written 14-day SLA."*
  - **Row 3+ (Scrollable in-place):** `Dec 12 · 2 earlier messages` *(collapsed `×2` chip expandable inline)*.
- **On `ALERT` Cards:** Shows the **Progression Chips** (`50% → 90% → Cap breached`), 1-line **Why it needs you**, and the same **Latest-First Compact Updates Feed** (latest alert + collapsed `×N repeated notices`, with folded `Raw ↗` per update).

---

## 4. Ambidextrous Bottom Decision Ribbon (`Same-Spot Toggle`)

### Right-Thumb Mode (Docked Right — Default for Right-Handed Grip)
```text
TIER A: [       Send reply (30s undo)       ]  [ 🎤 ]
TIER B (Set 1): [ 💤 Later ] [ ✓ Done ] [ ☰ 8 ] [ ⇄ Tools  ]  ◀─ Right thumb
                        ▼ tap [ ⇄ Tools ] (0px thumb travel!)
TIER B (Set 2): [ ↻ Relook ] [ 💻 Lap ] [ ⏳ Hold ] [ 📝 ] [ ⇄ Decide ] ◀─ SAME SPOT!
```

### Left-Thumb Mode (Docked Left — Mirrors Seamlessly for Left-Handed Grip)
```text
TIER A: [ 🎤 ]  [       Send reply (30s undo)       ]
TIER B (Set 1): [ ⇄ Tools  ] [ ☰ 8 ] [ ✓ Done ] [ 💤 Later ]
         ▲ Left thumb   ▼ tap [ ⇄ Tools ] (0px thumb travel!)
TIER B (Set 2): [ ⇄ Decide ] [ ↻ Relook ] [ 💻 Lap ] [ ⏳ Hold ] [ 📝 ]
         ▲ SAME SPOT!
```

### How Active-Thumb Handedness Works (Zero Friction)
1. **Passive Thumb-Side Detection:** When the user taps or swipes on the left or right third of the card/ribbon consistently across 2 interactions (or drags horizontally on the ribbon toward a side), the ribbon offers/snaps to that thumb edge.
2. **Instant Manual Flip:** A subtle, low-glare `⇆ Left / Right thumb` indicator in the thin ribbon header (plus swipe left/right on Tier B) lets the user flip sides immediately whenever they switch hands (e.g., holding coffee or commuting).
3. **Strict Same-Spot Invariant:** Regardless of whether the user is in Left-Thumb or Right-Thumb mode, `⇄ Tools` and `⇄ Decide` occupy the **exact same CSS flex/grid slot and pixel width** (`flex: 0 0 96px`).
4. **Auto-Reset:** Advancing to the next card automatically returns Tier B to **Set 1 (Decide)** while preserving the user's active thumb side.

---

## 5. Responsive Behavior Across All 4 Device Classes

| Device Class | Top Bar | Middle Cognitive Zone | Bottom Decision Ribbon |
| :--- | :--- | :--- | :--- |
| **Handset Portrait (`< 640px`)** | 38px passive dots | Single column: Ask → Inline Delta Chips → Compact Latest-First Story (132px scroll) → Chips + 2-line Draft | 2-tier ambidextrous ribbon (`Same-spot Tools ⇄ Decide`) |
| **Handset Landscape (`640–899px`)** | 30px passive strip | 2-column split: Left = Ask + Delta Chips + Latest-First Story; Right = Decision Chips + Draft Preview | Single-row compact ribbon (Tier A + Tier B side-by-side, ambidextrous) |
| **Tablet (`900–1199px`)** | Passive header | Left Queue Rail (`320px`) + Right Card with spacious Inline Delta Chips & Latest-First Story (`180px` scroll) | Ambidextrous ribbon anchored below card (`☰ Queue` omitted since rail is visible) |
| **Foldable (`viewport-segments: 2`)** | Passive header | Left segment = Queue Rail; Hinge safe zone (`0px` overlap); Right segment = Decision Card + Inline Story/Changes | Ambidextrous ribbon anchored on right segment |

---

## 6. Zero-Regression Contract

All `v2.0.11` backend routes, `data-ui-guard` anchors, `100%` `t()` i18n keys, `0` `| safe` filters, `48px` coarse touch targets, dark mode tokens, and `PROC-U09` 3-layer progressive disclosure guarantees remain 100% intact.
