# Step 05A UX Design Spec — Calm Decision-First Mobile, Tablet & Foldable Experience (`v1.9`)

```text
Document ID   : DEV-STEP-05A-MOBILE-TABLET-DECISION-UX-V1
Version       : 1.9.0 (v2.0.14: Consumes complete adaptive AI card_summary across Main Editorial Message, Desktop Pane 3 & Vocal Brief; consumes AI milestone_summaries for multi-turn Story/Desktop Pane 2 rows; deduplicates single-turn Story raw-body echo while keeping Original ↗ 1 tap away; retains all v1.8..v1.0 invariants; prev 1.8.0..1.0.0 in _superseded/)
Status        : Approved Architecture — Ready for v2.0.14 Implementation
Date          : 2026-12-15
Author        : Mahendra GURAV / Antigravity UX Architecture
Companion To  : STEP_05A_MOBILE_VOCAL_PACING_AND_WHATSAPP_UI_ALGORITHMS_v1.7.md
                STEP_04C_TRI_ENGINE_SANDWICH_BOOT_AND_SAFETY_ALGORITHMS_v1.6.md (PROC-C14)
Target Files  : mail_organizer_v1/surfaces/mobile_card_routes.py
                mail_organizer_v1/surfaces/templates/mobile_card.html
                mail_organizer_v1/surfaces/desktop_and_admin_routes.py
                mail_organizer_v1/surfaces/vocal_brief_surface.py
Interactive   : v2012_mobile_tablet_ux_previews_v1_8.html (Unified Readable Reply Card + Short/Long Draft + Swipe + Action-Attached Signals)
Purity Law    : Zero backend contract regressions; 100% UI-GUARD, WCAG AA, and i18n compliance.
```

---

## 1. Revision Summary (`v1.8 → v1.9`, Target Release `v2.0.14`)

1. **Complete AI Executive Summary in Eye-Lock Position (Replaces Raw `180`-Char Body Slice):**
   - `editorial_summary` (Mobile Main Message), Desktop Pane 3 Executive Brief fallback, and Vocal Brief narration all render the complete, adaptive AI `thread.card_summary` produced by `PROC-C14` (`STEP_04C v1.6`).
   - Simple notices stay crisp (1–2 sentences); complex multi-point emails preserve every decision-critical amount, date, account ID, and blocker without mid-word truncation, using the existing 3-line clamp + inline `Read more ▾` / `Show less ▴` toggle when `len(editorial_summary) > 185`.
2. **AI 1-Line Milestone Summaries for Multi-Turn Threads & Grouped Alerts:**
   - For multi-turn conversations (`2+` turns) and grouped alert series, Mobile Story rows (`ms.delta_line`) and Desktop Pane 2/3 milestone rows prefer AI-synthesized `milestone_summaries` (or event `recap_highlights`) over deterministic `extract_clean_delta_and_reference` raw-body truncation.
   - Deterministic `extract_clean_delta_and_reference` remains as the zero-LLM fallback only when no AI milestone summary is stored.
3. **Single-Turn Story Deduplication (Zero Redundant Raw-Body Echo):**
   - When a conversation thread has **only 1 turn** (`total_conversation_events <= 1`) AND `editorial_summary` is already populated, the Mobile ResQ card suppresses the redundant truncated raw-body Story row so the user never reads raw HTML/greeting text (`"Image e-Insurance..."`, `"Dear Mr. Mahendra..."`) right underneath the clean executive summary.
   - The `Original ↗` trigger (`#original-ref-dialog`) remains directly accessible in 1 tap so verbatim email text, links, and account numbers are always verifiable on demand.
   - All 3 folded reference drawers (`Raw ↗`, `Original ↗`, and Desktop `Reference`) intentionally retain full cleaned original email text.

---

## 2. Complete `v1.9` Architecture Summary (Zero Features Removed)

| Area | `v1.9` Specification |
| :--- | :--- |
| **Viewport & Full-Screen** | Locked `100dvh` app shell (`overflow: hidden` on `.resq-shell`, scrolling strictly inside `.decision-scroll`) + installable `/mail/manifest.webmanifest` (`"display": "standalone"`) to eliminate Android/iOS bottom browser bar bounce. |
| **Top Strip (`36px`)** | Quiet `‹` and `›` chevrons flanking progress dots (`‹  • — •  2 of 3  ›`) paired with full-card horizontal **Swipe Left (Next) / Swipe Right (Prev)** (strictly isolated from `.changes-rail`, `.unified-chips-rail`, and `#resq-decision-ribbon`). |
| **Main Message (Eye-Lock)** | Boxless editorial `19px` bold verdict + **complete adaptive AI `editorial_summary`** (`15.2px` prose, zero greetings/HTML noise, zero mid-word cuts) with automatic 3-line clamp + inline `Read more ▾` for lengthy summaries (`> 185` chars). |
| **Key Changes Rail** | Single-row impact-ordered horizontal rail (`Money/Deadlines → SLA/Dates → Terms`), neutral outline chips preserving subtle strikethrough, tap-to-cite Story highlight, and `All N ▾` `<dialog closedby="any">` sheet. |
| **Inline Story** | **Multi-turn (`2+` turns):** Soft borderless latest-first feed showing AI 1-line `milestone_summaries` + folded per-turn `Raw ↗` (`mobile-reference-drawer`) and header `Original ↗` `<dialog closedby="any">`.<br>**Single-turn (`1` turn with AI summary):** Redundant raw-body Story row suppressed; compact `Original ↗` button remains 1 tap away. |
| **Unified Reply Card** | Top `36px` single-row decision chips rail → hairline divider → `Ready reply · To: <recipient>` + `Edit ✎` button → **Readable In-Place Scrollable Draft (`max-height: 132px`, `white-space: pre-line`)** (or mutually exclusive action-attached `Preparing reply…` shimmer / `⚠ Draft paused · Tap to type or retry`). |
| **Signals & Toasts** | **Zero top-of-screen banners.** Safety holds attach inline inside the Decision section directly above the Unified Reply Card; action confirmations/errors float as a 1-line pill toast right above the Bottom Decision Ribbon (`auto-dismiss 3s`, zero layout shift). |
| **Bottom Decision Ribbon** | Auto-Adaptive 2-tier thumb ribbon (`Send reply · 30s undo` + `🎤`, or `Retry AI draft` when paused) + **0px same-spot `⇄ Tools / ⇄ Decide`** toggle with passive 3-gesture thumb-side detection + silent ribbon-swipe override. |

---

## 3. Summary vs. Raw Text Surface Contract (`v2.0.14`)

| Surface | Summary (AI-Synthesized via `PROC-C14`) | Raw / Verbatim Text (On-Demand Only) |
| :--- | :--- | :--- |
| **Mobile ResQ Deck** | Main Editorial Summary (`card_summary`) + Multi-turn Story 1-liners (`milestone_summaries`) | Per-turn `Raw ↗` drawer (`ms.reference_text`) + `Original ↗` sheet (`#original-ref-dialog`) |
| **Desktop 4-Pane** | Pane 3 Executive Brief (`card_summary`) + Pane 2/3 Milestone 1-liners (`milestone_summaries`) | Collapsed `Reference` drawers (`dcm.reference_text`, `sim.reference_text`) |
| **Vocal Brief** | Spoken narration (`card_summary`) | N/A |
| **WhatsApp Digest** | Sender + Subject + Queue counts (unchanged — zero raw body) | N/A |

---

## 4. Zero-Regression Contract

All `v2.0.13` backend routes, `data-ui-guard` anchors, `100%` `t()` i18n keys, `0` `| safe` filters, native `<dialog closedby="any">` overlays, one-shot auto-heal guard, and 4-class responsive layouts (Phone Portrait, Phone Landscape, Tablet Split-View, Foldable Dual-Screen) remain 100% preserved.
