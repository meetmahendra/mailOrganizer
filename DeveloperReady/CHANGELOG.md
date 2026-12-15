# DeveloperReady Document Set — Changelog

| Doc-set / Release | Document | Version | Change |
| :--- | :--- | :--- | :--- |
| v2.0.17 | `00_DEVELOPER_EXECUTION_MANIFEST` | 1.12.0 → **1.13.0** | Updates Pass 4C pointer to `STEP_04C v1.9` |
| v2.0.17 | `STEP_04C_..._ALGORITHMS` | 1.8.0 → **1.9.0** | Adds `PROC-C17`: pure `is_critical_actionable_alert`, separates non-reply portal `CardKind.ALERT` eligibility (`draft_eligible=False`) from passive `AUTO_SWEPT` classification (`_ALLOWLISTED_SOURCE_CONSOLE_HOSTS` removed from `is_automated_notification_subject`), guards boot reconciliation against sweeping critical alerts, and self-heals wrongly swept actionable portal alerts back to `ACTION_QUEUE` (`NEEDS_DECISION`) |
| v2.0.16 | `00_DEVELOPER_EXECUTION_MANIFEST` | 1.11.0 → **1.12.0** | Updates Pass 4C pointer to `STEP_04C v1.8` & Pass 5A pointer to `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC v1.11` |
| v2.0.16 | `STEP_04C_..._ALGORITHMS` | 1.7.0 → **1.8.0** | Adds `PROC-C16`: `GATE-7` pre-existing inbound thread participant exemption (`JRN-52` preserved for newly added multi-domain recipients) + allowlisted portal console sender `CardKind.ALERT` eligibility (`info@bimacentral.camsrepository.com`, etc.) |
| v2.0.16 | `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC` | 1.10.0 → **1.11.0** | Reversible `mixed-domain` confirmation override checkbox (Mobile & Desktop Pane 4), `Retry AI draft` default Reply-All + sticky `excluded_reply_handles`, alphanumeric trailing-digit handle humanization, and single-click Fullscreen + Android Back-gesture sheet guard + WhatsApp Custom Tab Chrome breakout |
| v2.0.15 | `00_DEVELOPER_EXECUTION_MANIFEST` | 1.10.0 → **1.11.0** | Updates Pass 4C pointer to `STEP_04C v1.7` & Pass 5A pointer to `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC v1.10` |
| v2.0.15 | `STEP_04C_..._ALGORITHMS` | 1.6.0 → **1.7.0** | Adds `PROC-C15`: pure `compute_default_reply_all_recipients` (default Reply-All across thread `To`/`Cc`, preserving BCC & Private-1:1 Reply-Only locks and pruning `self_aliases`, `bounced_recipients`, and automated `noreply@`) |
| v2.0.15 | `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC` | 1.9.0 → **1.10.0** | Zero-install First-Tap `requestFullscreen` + top-bar `⛶` toggle + `mo2_fs_user_exited` session memory + `navigateCardAjax` `<main>` swap + mobile outer-scroll sticky dock fallback; compact single-line recipient header, `[ Reply All (N) | Reply Only (1) ]` toggle, and removable member name chips across Mobile & Desktop Pane 4 |
| v2.0.14 | `00_DEVELOPER_EXECUTION_MANIFEST` | 1.9.0 → **1.10.0** | Updates Pass 4C pointer to `STEP_04C v1.6` & Pass 5A pointer to `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC v1.9` |
| v2.0.14 | `STEP_04C_..._ALGORITHMS` | 1.5.0 → **1.6.0** | Adds `PROC-C14`: single-call `Sys2CombinedAnalysisSchema` (merging `Sys2SituationStance` + `Sys2GapAndRedactor`), adaptive complete `executive_summary` + multi-turn `milestone_summaries`, 6 numbered anti-dilution prompt rules, `Sys1` `executive_summary`, & split-call fallback |
| v2.0.14 | `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC` | 1.8.0 → **1.9.0** | Consumes complete AI `card_summary` & multi-turn `milestone_summaries` across Mobile, Desktop & Vocal Brief; deduplicates single-turn raw Story rows while keeping `Original ↗` 1 tap away |
| v2.0.13 | `00_DEVELOPER_EXECUTION_MANIFEST` | 1.8.0 → **1.9.0** | Updates Pass 5A pointers to `STEP_05A v1.7` & `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC v1.8` |
| v2.0.13 | `STEP_05A_..._UI_ALGORITHMS` | 1.6.0 → **1.7.0** | Updates `PROC-U11` to `v1.8`: Unified Single-Row Reply Card + Readable In-Place Scrollable Draft, `100dvh` locked shell + `/mail/manifest.webmanifest` PWA, action-attached signals + bottom floating toast, & Swipe Left/Right + `‹ ›` chevrons |
| v2.0.13 | `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC` | 1.7.0 → **1.8.0** | Option 1 Unified Single-Row Quick-Decision Strip fused into `Ready reply` + Readable In-Place Scrollable Draft alongside all `v1.7` live-handset fixes |
| v2.0.13 (proposed) | `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC` | 1.6.0 → **1.7.0** | Live handset fixes: `100dvh` locked app-shell + PWA standalone manifest, action-attached signals & bottom floating pill toast, and Swipe Left/Right + quiet `‹ ›` chevrons (superseded by 1.8.0; archived in `_superseded/`) |
| v2.0.12 | `00_DEVELOPER_EXECUTION_MANIFEST` | 1.7.0 → **1.8.0** | Updates Pass 5A pointers to `STEP_05A v1.6` & `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC v1.6` |
| v2.0.12 | `STEP_05A_..._UI_ALGORITHMS` | 1.5.0 → **1.6.0** | Adds `PROC-U11` Calm Decision-First Mobile, Tablet & Foldable UX (`STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC_v1.6.md`) |
| v2.0.12 | `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC` | 1.5.0 → **1.6.0** | Boxless editorial Main Message + 3-line clamp (`Read more ▾`), horizontal Key Changes rail, unfolded latest-first Story, and Auto-Adaptive Bottom Decision Ribbon |
| v2.0.12 (proposed) | `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC` | 1.4.0 → **1.5.0** | Hero-First Eye-Lock Hierarchy with quiet neutral Changes pills & borderless Story (superseded by 1.6.0; archived in `_superseded/`) |
| v2.0.12 (proposed) | `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC` | 1.3.0 → **1.4.0** | Specifies single-row horizontal-scroll Key Changes rail with impact-priority ordering, right-edge peek fade, and `All N ▾` safety-valve sheet (superseded by 1.5.0; archived in `_superseded/`) |
| v2.0.12 (proposed) | `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC` | 1.2.0 → **1.3.0** | Adds Automatic Passive Thumb Detection Engine and removes visible hand-switch clutter from the Bottom Decision Ribbon (superseded by 1.4.0; archived in `_superseded/`) |
| v2.0.12 (proposed) | `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC` | 1.1.0 → **1.2.0** | Encashes middle cognitive zone with unfolded inline Key Changes + compact latest-first Story feed and ambidextrous Left/Right thumb ribbon (superseded by 1.3.0; archived in `_superseded/`) |
| v2.0.12 (proposed) | `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC` | 1.0.0 → **1.1.0** | Replaces top-right `⋯` overflow with thumb-zone Bottom Decision Ribbon & in-place `Decide ⇄ Tools` switcher (superseded by 1.2.0; archived in `_superseded/`) |
| v2.0.12 (proposed) | `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC` | **1.0.0** | New decision-first calm UX spec for Handset Portrait/Landscape, Tablet Split-View, and Foldable Dual-Screen (superseded by 1.1.0; archived in `_superseded/`) |
| v2.0.11 | `00_DEVELOPER_EXECUTION_MANIFEST` | 1.6.0 → **1.7.0** | Updates Pass 5B pointer to STEP_05B v1.4 |
| v2.0.11 | `STEP_05B_..._UI_ALGORITHMS` | 1.3.0 → **1.4.0** | Enforces strict Pane 2 (omnichannel timeline) vs Pane 3 (executive synthesis) zero-duplication split |
| v2.0.9 | `00_DEVELOPER_EXECUTION_MANIFEST` | 1.5.0 → **1.6.0** | Updates pass matrix to SHARED_01 v1.4, STEP_03A v1.3, STEP_04C v1.5, STEP_05A v1.5, STEP_05B v1.3 |
| v2.0.9 | `SHARED_01_..._ERROR_CODES` | 1.3.0 → **1.4.0** | Syncs `CardKind`, `SnoozePreset`, `LearningMode`, `OwnerActionKind` (`RELOOK_TRIAGE`) |
| v2.0.9 | `STEP_03A_..._ADAPTERS` | 1.2.1 → **1.3.0** | Uncapped `fetch_full_thread_envelopes` while keeping 500-msg seed list cap |
| v2.0.9 | `STEP_04C_..._ALGORITHMS` | 1.4.0 → **1.5.0** | `PROC-C13` DSN bounce shielding, 3-layer progressive digest & `relook_and_sync_thread` |
| v2.0.9 | `STEP_05A_..._UI_ALGORITHMS` | 1.4.0 → **1.5.0** | `PROC-U09` Mobile 3-layer progressive disclosure & in-deck-only `↻ Relook` |
| v2.0.9 | `STEP_05B_..._UI_ALGORITHMS` | 1.2.1 → **1.3.0** | `PROC-U10` Desktop 4-Pane ↔ Mobile ResQ congruence |
| v2.0.8 | `00_DEVELOPER_EXECUTION_MANIFEST` | 1.4.0 → **1.5.0** | Points to STEP_04C v1.4 / STEP_05A v1.4 |
| v2.0.8 | `STEP_04C_..._ALGORITHMS` | 1.3.0 → **1.4.0** | `PROC-C12` outbound recipient retention |
| v2.0.8 | `STEP_05A_..._UI_ALGORITHMS` | 1.3.0 → **1.4.0** | `PROC-U08` desktop badge + close-after-brief |
| v2.0.7 | `00_DEVELOPER_EXECUTION_MANIFEST` | 1.3.1 → **1.4.0** | Points to STEP_04C v1.3 / STEP_05A v1.3 |
| v2.0.7 | `STEP_04C_..._ALGORITHMS` | 1.2.1 → **1.3.0** | `PROC-C11` alert-series lifecycle (latest-state, terminal resolution, brief-before-close) |
| v2.0.7 | `STEP_05A_..._UI_ALGORITHMS` | 1.2.0 → **1.3.0** | `PROC-U08` Resolved-for-you briefing + close-after-brief |

Superseded files are kept verbatim in `_superseded/` (also in git history). Naming rule: `<DOC>_v<MAJOR>.<MINOR>.md`; any spec change creates the next minor file, never an in-place edit.
