# Step 05A UX Design Spec — Calm Decision-First Mobile, Tablet & Foldable Experience (`v1.6`)

```text
Document ID   : DEV-STEP-05A-MOBILE-TABLET-DECISION-UX-V1
Version       : 1.6.0 (Replaces bulky tinted summary box with boxless editorial typography + automatic 3-line clamp & inline Read more ▾ for lengthy messages; adds clean bottom breathing room so Ready Reply never touches the Bottom Decision Ribbon; prev 1.5.0..1.0.0 in _superseded/)
Status        : Proposed for Owner Review — Pre-Implementation (target release v2.0.12+)
Date          : 2026-12-15
Author        : Mahendra GURAV / Antigravity UX Architecture
Companion To  : STEP_05A_MOBILE_VOCAL_PACING_AND_WHATSAPP_UI_ALGORITHMS_v1.5.md
Target Files  : mail_organizer_v1/surfaces/templates/mobile_card.html (future implementation)
                mail_organizer_v1/locales/en_US.json (future i18n keys)
Interactive   : v2012_mobile_tablet_ux_previews_v1_6.html (includes Short vs. Long Summary test toggle + 4 devices)
Purity Law    : Zero backend contract regressions; 100% UI-GUARD, WCAG AA, and i18n compliance.
```

---

## 1. Revision Summary (`v1.5 → v1.6`)

1. **Boxless Editorial Main Message (Eliminates "Banner Blindness"):**
   - Removed the tinted, bordered `hero-spotlight` box from `v1.5` (tinted callout boxes feel bulky and trigger banner-skipping).
   - Replaced with **clean, inviting editorial typography** directly on the card canvas:
     - **Compact Sender + Subject** (`12.5px` muted metadata line — never steals focus).
     - **Crisp 1-Line Bold Decision Verdict** (`19px`, `-0.02em` tracking, `#0F172A` / `#F8FAFC`) — the immediate, unmistakable eye-lock.
     - **Clean Body Summary** (`15.5px` regular, `1.55` line-height, comfortable ink) directly underneath with generous whitespace (`0` boxes, `0` heavy borders).
2. **Graceful Length Handling (Short vs. Long Messages):**
   - Short summaries (`<= 3` lines) render in full with zero extra controls.
   - Lengthy summaries (`> 3` lines) automatically clamp cleanly at **3 lines** with a quiet inline **`Read more ▾` / `Show less ▴`** toggle — keeping **Changes**, **Story**, and **Decision Chips** visible above the fold while letting the user read every word in-place with 1 tap (zero popup modal).
3. **Clean Bottom Breathing Room (Fixes `Ready Reply` Touching Border):**
   - Increased `.decision-section` bottom padding (`20px`) and `.decision-scroll` bottom clearance (`28px`) so the `Ready reply` preview floats with comfortable whitespace and **never** looks jammed against the Bottom Decision Ribbon.

---

## 2. Visual Hierarchy (Editorial Calm)

```text
┌─────────────────────────────────────┐
│        • • ● • •   1 / 8            │  32px passive progress bar
├─────────────────────────────────────┤
│ ● Urgent · Due 5 PM          18m    │
│ [AK] Arjun Kulkarni · Q4 Quote      │  Quiet metadata line
│                                     │
│ Approve revised ₹4.2L quote by 5 PM │  19px BOLD VERDICT (Eye-Lock!)
│                                     │
│ Arjun cut ₹35k (GST incl.) and      │  Boxless 15.5px editorial prose
│ locked a 14-day SLA. Confirm today  │  (clamps cleanly at 3 lines if
│ to hold the production slot…        │   long → inline "Read more ▾")
│ Read more ▾                         │
│                                     │
│ CHANGES · 6                 All 6 ▾ │  Quiet neutral outline rail
│ [Quote ₹4.55L→₹4.20L] [SLA 21d→14d░░│  (subtle strikethrough kept!)
│ ─────────────────────────────────── │
│ STORY · 4 (LATEST FIRST) Original ↗ │  Soft borderless thread
│  ● Today 11:42 · Arjun        Raw ↗ │  (~96px latest-first scroll)
│    Reduced to ₹4.2L, 14d SLA…       │
│ ─────────────────────────────────── │
│ [✓ Approve ₹4.2L] [Breakdown] [Def] │  Quick Decision Chips
│ ┌─────────────────────────────────┐ │
│ │ Ready reply · To: Arjun  Edit ✎ │ │  Floats with generous bottom
│ │ "Hi Arjun, approved at ₹4.2L…"  │ │  breathing room (never flush!)
│ └─────────────────────────────────┘ │
│                                     │  20px card + 28px scroll gap
├─────────────────────────────────────┤
│ [   Send reply (30s undo)   ] [🎤]  │  AUTO-ADAPTIVE RIBBON
│ [💤Later] [✓Done] [☰8] [ ⇄ Tools ] │  (0px same-spot toggle)
└─────────────────────────────────────┘
```

---

## 3. Carried-Forward Guarantees (`v1.0 – v1.5`)

- **Quiet Horizontal `Changes` Rail:** Single-row `flex-wrap: nowrap`, impact-ordered, soft right-edge peek fade, faint strikethrough preserved (`₹4.55L → ₹4.20L`), tap-to-cite Story highlight, **`All N ▾`** safety-valve sheet.
- **Soft Borderless `Story` Thread:** Latest-first bounded scroll with contextual folded **`Original ↗`** / **`Raw ↗`** links.
- **Automatic Passive Thumb Detection Engine:** 3 passive signals (X-zone, scroll arc, `Touch.rotationAngle`), 3-gesture anti-jitter hysteresis, `220ms` settle-only glide, zero visible hand-switch clutter, silent horizontal ribbon-swipe override, and **0px same-spot `⇄ Tools / ⇄ Decide`**.
- **All 4 Device Classes:** Handset Portrait (`< 640px`), Handset Landscape (`640–899px`), Tablet Split-View (`900–1199px`), Foldable Dual-Screen (`horizontal-viewport-segments: 2`).
- **Zero-Regression Contract:** 100% parity with `v2.0.11` backend routes, `data-ui-guard` anchors, `t()` i18n keys, `0` `| safe` filters, `48px` coarse touch targets, and Light/Dark WCAG AA contrast.
