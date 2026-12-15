# Step 05A UX Design Spec — Calm Decision-First Mobile, Tablet & Foldable Experience (`v1.5`)

```text
Document ID   : DEV-STEP-05A-MOBILE-TABLET-DECISION-UX-V1
Version       : 1.5.0 (Hero-First Eye-Lock Hierarchy: elevates Main Message Summary to undisputed #1 visual focal point; de-emphasizes Changes into quiet neutral outline pills keeping subtle strikethrough; de-boxes Story into a soft borderless supporting thread; prev 1.4.0..1.0.0 in _superseded/)
Status        : Proposed for Owner Review — Pre-Implementation (target release v2.0.12+)
Date          : 2026-12-15
Author        : Mahendra GURAV / Antigravity UX Architecture
Companion To  : STEP_05A_MOBILE_VOCAL_PACING_AND_WHATSAPP_UI_ALGORITHMS_v1.5.md
Target Files  : mail_organizer_v1/surfaces/templates/mobile_card.html (future implementation)
                mail_organizer_v1/locales/en_US.json (future i18n keys)
Interactive   : v2012_mobile_tablet_ux_previews_v1_5.html (Hero-First eye-lock + quiet strikethrough Changes + borderless Story + Auto Thumb Ribbon)
Purity Law    : Zero backend contract regressions; 100% UI-GUARD, WCAG AA, and i18n compliance.
```

---

## 1. Revision Summary (`v1.4 → v1.5`)

Fixes **visual-weight inversion** so the user's eye locks onto the **Main Message Summary** first on every card:

1. **Main Message Hero Spotlight (#1 Eye-Lock):**
   - Rendered in a clean, calm, high-contrast **Hero Summary Spotlight** (`16.5px` crisp typography, generous `12px–14px` padding, subtle tinted wash + left accent rail) directly below compact Sender + Subject.
   - Creates unmistakable visual separation between *"What is this email actually telling/asking me?"* and supporting evidence.
2. **Quiet Neutral `Changes` Rail (Strikethrough Preserved!):**
   - Drops loud green/blue background fills so delta chips never compete with the Main Message Hero.
   - Uses **whisper-quiet neutral outline chips** (`--surface` + thin `--border`) while **preserving faint muted strikethrough** (`₹4.55L` → **`₹4.20L`**) for instant before→after clarity.
   - Remains a single-row horizontal-scroll rail (`impact-ordered`, soft right-edge peek fade, **`All N ▾`** sheet, tap-to-cite Story highlight).
3. **Soft Borderless `Story` Thread:**
   - Removes the heavy gray box container around Story.
   - Renders as a **borderless, softer-ink vertical thread** separated by a subtle hairline divider (`~96px` latest-first scrollable height on phone, `150px` on tablet) with contextual **`Original ↗`** / **`Raw ↗`** folded links.

---

## 2. Visual Contrast Ladder (Strict 3-Tier Attention Hierarchy)

| Visual Tier | Element | Ink & Surface Treatment | Eye-Lock Order |
| :--- | :--- | :--- | :--- |
| **Tier 1 — Hero (100% Contrast)** | **Main Message Summary** | Elevated Hero Spotlight (`16.5px` crisp ink, soft primary tint, generous breathing room) | **1st (< 1 sec)** |
| **Tier 2 — Supporting Context (60% Contrast)** | **Changes Rail** + **Borderless Story** | Quiet neutral outline chips (faint strikethrough + crisp new value) + borderless muted timeline (`12.5px`) | **2nd (Glance to verify)** |
| **Tier 3 — Action (Thumb Anchor)** | **Quick Decision Chips**, **Compact Reply Preview**, & **Bottom Decision Ribbon** | Tactile pills + primary thumb CTA + auto-adaptive `⇄ Tools / ⇄ Decide` toggle | **3rd (1-thumb commit)** |

---

## 3. Complete Screen Blueprint (Handset Portrait `< 640px`)

```text
┌─────────────────────────────────────┐
│        • • ● • •   1 / 8            │  34px passive top bar
├─────────────────────────────────────┤
│ ● Urgent · Due 5 PM          18m    │
│ [AK] Arjun Kulkarni · Finalize Q4…  │  Compact Sender + Subject
│                                     │
│ ┏━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓ │
│ ┃ Wants your sign-off on the      ┃ │  HERO SPOTLIGHT (#1 EYE LOCK)
│ ┃ revised ₹4.2L quote before 5 PM ┃ │  High contrast · 16.5px
│ ┃ to lock the 14-day slot.        ┃ │  Generous breathing room
│ ┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛ │
│                                     │
│ CHANGES · 6                 All 6 ▾ │  Quiet neutral outline pills
│ [Quote ₹4.55L→₹4.20L] [SLA 21d→14d░░│  (faint strikethrough kept!)
│ ─────────────────────────────────── │  Hairline divider (no box!)
│ STORY · 4 (LATEST FIRST) Original ↗ │
│  ● Today 11:42 · Arjun        Raw ↗ │  Soft borderless thread
│    Reduced to ₹4.2L, 14d SLA…       │  (~96px latest-first scroll)
│  ○ Yesterday · You            Raw ↗ │
│ ─────────────────────────────────── │
│ [✓ Approve ₹4.2L] [Breakdown] [Def] │  Quick Decision Chips
│ Ready reply · To: Arjun      Edit ✎ │  2-line Draft Preview
├─────────────────────────────────────┤
│ [   Send reply (30s undo)   ] [🎤]  │  AUTO-ADAPTIVE RIBBON
│ [💤Later] [✓Done] [☰8] [ ⇄ Tools ] │  (0px same-spot toggle)
└─────────────────────────────────────┘
```

---

## 4. Carried-Forward Guarantees (`v1.0 – v1.4`)

- **Automatic Passive Thumb Detection Engine:** 3 passive signals (X-zone, scroll arc, `Touch.rotationAngle`), 3-gesture anti-jitter hysteresis, `220ms` settle-only glide, zero visible hand-switch clutter, silent horizontal ribbon-swipe override.
- **Same-Spot Toggle (`0px` thumb travel):** `⇄ Tools` and `⇄ Decide` occupy the exact same fixed-width slot anchored to the active thumb edge.
- **All 4 Device Classes:** Handset Portrait (`< 640px`), Handset Landscape (`640–899px`), Tablet Split-View (`900–1199px`), Foldable Dual-Screen (`horizontal-viewport-segments: 2`).
- **Zero-Regression Contract:** 100% parity with `v2.0.11` backend routes, `data-ui-guard` anchors, `t()` i18n keys, `0` `| safe` filters, `48px` coarse touch targets, and Light/Dark WCAG AA contrast.
