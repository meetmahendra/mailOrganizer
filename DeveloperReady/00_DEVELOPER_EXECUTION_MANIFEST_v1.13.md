# MailOrganizer (`mail_organizer_v1`) — Developer-Ready Context-Sliced Execution Manifest (`v1.13`)

```text
Document ID          : DEV-READY-MANIFEST-MAIL-ORGANIZER-V1
Version              : 1.13.0 (v2.0.17 doc-set: STEP_04C v1.9 PROC-C17 separating non-reply portal ALERT draft-eligibility from passive boot auto-sweep via pure is_critical_actionable_alert & boot self-heal of wrongly swept critical alerts; prev 1.12.0: v2.0.16; prev 1.11.0: v2.0.15; prev 1.10.0: v2.0.14; prev 1.9.0: v2.0.13; prev 1.8.0: v2.0.12; prev 1.7.0: v2.0.11; prev 1.6.0: v2.0.9; prev 1.5.0: v2.0.8; prev 1.4.0: v2.0.7; prev 1.3.1: release100-core v3.0.32 Alignment)
Date                 : 2026-12-16
Author               : Mahendra GURAV
Directory            : d:\MailOrganizer_V2\DeveloperReady\
E2E Journey Suite    : d:\MailOrganizer_V2\e2e_journeys\ (11 Modules, 82 Journeys)
Target Host          : release100-core (v3.0.32 — Unmodified; Option B platform_ext Isolation)
Execution Rule       : Load ONLY the listed active files for each Coding Pass (Strict Context Isolation)
```

---

## Document Control & Revision History

| Version | Date | Summary |
| :--- | :--- | :--- |
| **`1.13.0`** | 2026-12-16 | v2.0.17: `STEP_04C v1.9` (`PROC-C17`) strictly separating non-reply portal `CardKind.ALERT` eligibility (`draft_eligible=False`) from passive `AUTO_SWEPT` classification via pure `is_critical_actionable_alert`, removing `_ALLOWLISTED_SOURCE_CONSOLE_HOSTS` from `is_automated_notification_subject`, guarding boot reconciliation against sweeping critical/access/legal alerts, and restoring wrongly swept actionable portal alerts back to `ACTION_QUEUE` (`NEEDS_DECISION`). |
| **`1.12.0`** | 2026-12-15 | v2.0.16: `STEP_04C v1.8` (`PROC-C16`) refining `GATE-7` `mixed_domain_warning` to exempt pre-existing inbound thread participants while warning on newly introduced multi-domain recipients (`JRN-52` preserved) and classifying `_ALLOWLISTED_SOURCE_CONSOLE_HOSTS` portal action notices as `CardKind.ALERT`; `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC v1.11` adding reversible `mixed-domain` confirmation override checkbox, `Retry AI draft` default Reply-All + sticky `excluded_reply_handles`, trailing-digit handle humanization, and single-click Fullscreen + Back-gesture sheet guard + WhatsApp Custom Tab Chrome breakout. |
| **`1.11.0`** | 2026-12-15 | v2.0.15: `STEP_04C v1.7` (`PROC-C15`) adding pure `compute_default_reply_all_recipients` (default Reply-All across thread `To`/`Cc`, preserving BCC & Private-1:1 Reply-Only locks and pruning self-aliases, bounces, and `noreply@`); `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC v1.10` adding Zero-Install First-Tap Fullscreen + top-bar `⛶` toggle + `navigateCardAjax` card swap + outer-scroll sticky dock fallback + compact member name chips & `[ Reply All | Reply Only ]` toggle congruent across Mobile & Desktop Pane 4. |
| **`1.10.0`** | 2026-12-15 | v2.0.14: `STEP_04C v1.6` (`PROC-C14`) unifying `Sys2SituationStanceSchema` + `Sys2GapAndRedactorSchema` into 1-call `Sys2CombinedAnalysisSchema` with adaptive complete `executive_summary`, multi-turn `milestone_summaries`, and 6 numbered anti-dilution prompt rules; `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC v1.9` consuming AI summaries across Mobile, Desktop & Vocal Brief and deduplicating single-turn raw Story rows. |
| **`1.9.0`** | 2026-12-15 | v2.0.13: `STEP_05A v1.7` + `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC v1.8` delivering Option 1 Unified Single-Row Reply Card + Readable In-Place Scrollable Draft, locked `100dvh` app-shell + `/mail/manifest.webmanifest` standalone PWA, zero top banners (action-attached signals + bottom floating toast), and full-card Swipe Left/Right + quiet `‹ ›` chevrons. |
| **`1.8.0`** | 2026-12-15 | v2.0.12: `STEP_05A v1.6` (`PROC-U11`) + `STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC v1.6` delivering boxless editorial Main Message, single-row horizontal Key Changes rail, unfolded latest-first Story, Automatic Passive Thumb Detection Bottom Decision Ribbon (`0px` same-spot `Tools ⇄ Decide`), and responsive Phone / Landscape / Tablet / Foldable layouts. |
| **`1.7.0`** | 2026-12-13 | v2.0.11: `STEP_05B v1.4` enforcing strict zero-duplication split between Pane 2 (omnichannel stream & 3-layer thread timeline) and Pane 3 (structured 360° synthesis & verified facts). |
| **`1.6.0`** | 2026-12-13 | v2.0.9: `SHARED_01 v1.4` (`RELOOK_TRIAGE` + v2.0.5/9 UI enums), `STEP_03A v1.3` (uncapped `fetch_full_thread_envelopes` + 500-msg seed cap), `STEP_04C v1.5` (`PROC-C13` DSN bounce shielding, 3-layer progressive digest & `relook_and_sync_thread`), `STEP_05A v1.5` (`PROC-U09`), and `STEP_05B v1.3` (`PROC-U10` Mobile/Desktop congruence). |
| **`1.5.0`** | 2026-12-13 | v2.0.8: STEP_04C `v1.4` (`PROC-C12` outbound recipient retention), STEP_05A `v1.4` (desktop `Resolved — new` badge). |
| **`1.4.0`** | 2026-12-13 | v2.0.7: STEP_04C `v1.3` (`PROC-C11` alert-series latest-state, terminal resolution, brief-before-close) and STEP_05A `v1.3` (`PROC-U08` Resolved-for-you briefing). Superseded docs archived under `_superseded/`. |
| **`1.3.1`** | 2026-12-01 | Aligned to `d:\MailOrganizer_V2\` paths & `release100-core v3.0.32` exact APIs. |
| **`1.3.0`** | 2026-12-01 | Final literal & header polish. |
| **`1.2.0`** | 2026-12-01 | Froze `ThreadWorkflowState` (`PROC-D09`), `DraftMode`, `ConnectorAuthMode`, & `82`-journey enums. |
| **`1.1.0`** | 2026-12-01 | Added `TenantVault`/`TenantKnowledgeDEK`, `JEV-01..04`, `6` `SYS1/SYS2` schemas, routes, Atlassian JWT, & `run_sent_mail_replay.py`. |
| **`1.0.0`** | 2026-12-01 | Initial context-sliced 14-document DeveloperReady suite. |

---

## 1. Exact Context-Loading Matrix Per Coding Pass (`Strict Context Isolation`)

| Pass & User Step | Exact Active `DeveloperReady/` Docs to Load | Target Python Modules Written | Verification Gate Before Next Pass |
| :--- | :--- | :--- | :--- |
| **Pass 1**<br>*(Step 1: DB Creation & Contracts)* | • `00_shared/SHARED_01_ENUMS_IDENTIFIERS_AND_ERROR_CODES_v1.4.md`<br>• `00_shared/SHARED_02_CORE_DTO_ENVELOPES_AND_CLOCK_v1.2.md`<br>• `00_shared/SHARED_03_PLATFORM_EXT_PORTS_AND_CORE_REUSE_v1.1.md`<br>• `01_db_creation/STEP_01_DATABASE_DDL_AND_CRYPTO_SPEC_v1.2.md` | `contracts/{enums,errors,envelopes,privacy,clock,ports}.py`, `platform_ext/vault_cipher.py`, `storage/{tenant_models,vault_models,migrations}.py` | DDL creates `6` shared + `26` vault SQLite tables + `:memory:` `FTS5`; `TenantVault`/`TenantKnowledgeDEK` + `AAD` swap tests; `Mode A/B` key checks. |
| **Pass 2**<br>*(Step 2: DB Services & RAM RRF)* | • `00_shared/SHARED_01_*_v1.4` & `SHARED_02_*_v1.2` & `SHARED_03_*_v1.1`<br>• `02_db_services/STEP_02_DATABASE_SERVICES_POOL_AND_RRF_SPEC_v1.3.md` | `platform_ext/{vault_pool,inbound_queue,tenant_ref_service}.py`, `storage/{ram_search_index,repositories}.py` | `vault.db` `0` plaintext; `self_aliases` excluded; `BREAK_GLASS_CONTINUITY_UNWRAP` + `422` vs `403` handover; 4-Way RRF `< 5ms`; atomic `ETag` `409`. |
| **Pass 3A**<br>*(Step 3: Omnichannel & Doc Adapters)* | • `00_shared/SHARED_01_*_v1.4` & `SHARED_02_*_v1.2` & `SHARED_03_*_v1.1`<br>• `03_adapters/STEP_03A_OMNICHANNEL_AND_DOCUMENT_ADAPTERS_v1.3.md` | `platform_ext/{wa_coex_ingress,media_and_embedding_bridge}.py`, `adapters/{gmail_adapter,calendar_adapter,whatsapp_adapter,whatsapp_zip_parser,transcript_ram_webhooks,attachment_math_ocr,org_directory_sync,embedding_adapter}.py` | Gmail (`Send-As`, `Drafts`, `TOKEN_EXPIRED`/`REAUTH_REQUIRED`), WA `v21` + `6m` Coex/zip, RAM audio zeroing (`0` disk bytes), `sum==total` visual crop, `0` SDK embedding fallback. |
| **Pass 3B**<br>*(Step 3: External App Adapters)* | • `00_shared/SHARED_01_*_v1.4` & `SHARED_02_*_v1.2` & `SHARED_03_*_v1.1`<br>• `03_adapters/STEP_03B_EXTERNAL_ENTERPRISE_APP_ADAPTERS_v1.2.md` | `platform_ext/oauth_webhook_broker.py`, `adapters/{pm_tracker_adapter,crm_context_adapter,cloud_drive_resolver,knowledge_wiki_sync}.py` | `USER_OAUTH` + `SERVICE_PAT`, HMAC + Atlassian JWT, `Jira/Linear` sync, `CRM` `Bcc:/PERSONAL` `422` block, `Drive` `403` + PDF export + ACL, `3.5s` breaker. |
| **Pass 4A**<br>*(Step 4: Pure Normalizer & Identity Algos)* | • `00_shared/SHARED_01_*_v1.4` & `SHARED_02_*_v1.2`<br>• `04_core_algorithms/STEP_04A_NORMALIZATION_AND_IDENTITY_ALGORITHMS_v1.1.md` | `normalizers/{quote_stripper,quote_chain_segmenter,spoken_normalizer,chat_bundler,claim_fingerprint,contact_continuity}.py` | `100%` pure tests (`0` I/O): Path A/B quotes, spoken self-correction retraction & dates, burst disentangler, 3-signal quarantine, `PENDING_CONTACT_DISAMBIGUATION`. |
| **Pass 4B**<br>*(Step 4: Pure Graph, FSM & Policy Algos)* | • `00_shared/SHARED_01_*_v1.4` & `SHARED_02_*_v1.2`<br>• `04_core_algorithms/STEP_04B_GRAPH_STATE_MACHINE_AND_POLICY_ALGORITHMS_v1.3.md` | `domain/{semantic_atom_graph,situation_lineage,multi_actor_stance,managerial_oversight,occasion_engine,bitemporal_facts,commitment_machine,gap_one_tap_chase,decay_condenser,thread_state_machine}.py` | `100%` pure FSM tests: `CNT/REV`, `AMBIGUOUS_DUPLICATE_OR_NEW`, `UNVERIFIED_THIRD_PARTY_REVOCATION`, `UNAUTHORIZED_PENDING_RATIFICATION`, `INTERNAL_EMAIL` ref-ID subject, `ThreadWorkflowState`. |
| **Pass 4C**<br>*(Step 4: Tri-Engine, Boot & Safety Algos)* | • `00_shared/SHARED_01_*_v1.4` & `SHARED_02_*_v1.2` & `SHARED_03_*_v1.1`<br>• `04_core_algorithms/STEP_04C_TRI_ENGINE_SANDWICH_BOOT_AND_SAFETY_ALGORITHMS_v1.9.md` | `domain/triage_decision_policy.py`, `cognition/{header_gate,jev_question_specs,context_packer,llm_schema_adapter,tri_engine_router,cold_start_profiler,dormant_hydrator,context_synthesizer}.py`, `drafting/{bayesian_style,voice_gist_composer,cascade_composer,occasion_composer,action_splitter,safety_verifier}.py` | `Bcc:` lock, `JEV-01..04`, `PROC-C14` single-call `Sys2CombinedAnalysisSchema` + 6 anti-dilution rules + complete `executive_summary` & `milestone_summaries`, `PROC-C15` default Reply-All `compute_default_reply_all_recipients`, `PROC-C16` `GATE-7` pre-existing participant exemption & portal console `ALERT` rule, `PROC-C17` `is_critical_actionable_alert` non-sweep protection, `TRIAGED_PENDING_DEEP_SYNTHESIS`, cross-channel dormancy, cohort isolation, `OWNER_WORDS_TALKING_POINTS`, `DQ2/4/5`. |
| **Pass 5A**<br>*(Step 5: Mobile, Vocal, Webhooks & WA UI)* | • `00_shared/SHARED_01_*_v1.4` & `SHARED_02_*_v1.2` & `SHARED_03_*_v1.1`<br>• `05_ui_algorithms/STEP_05A_MOBILE_VOCAL_PACING_AND_WHATSAPP_UI_ALGORITHMS_v1.7.md`<br>• `05_ui_algorithms/STEP_05A_MOBILE_TABLET_DECISION_UX_SPEC_v1.11.md` | `domain/pacing_and_breaker.py`, `surfaces/{mobile_card_routes,vocal_brief_surface,whatsapp_surface}.py`, `surfaces/templates/{mobile_card,vocal_brief}.html` | `<500ms` VAD barge-in & readback, `HIGH_DELTA_ROLLUP`, `allow_reply_all`, `unshared_cloud_link_warning`, `AMOUNT_MISMATCH_HOLD`, `ETag 409`, `422` attachment gate, `PROC-U11 v1.11` reversible `mixed-domain` override, trailing-digit handle humanization, sticky chip exclusions, single-click Fullscreen + Back-gesture sheet guard + WhatsApp Custom Tab Chrome breakout. |
| **Pass 5B**<br>*(Step 5: Desktop, Admin, MCP & i18n Algos)* | • `00_shared/SHARED_01_*_v1.4` & `SHARED_02_*_v1.2` & `SHARED_03_*_v1.1`<br>• `05_ui_algorithms/STEP_05B_DESKTOP_ADMIN_MCP_AND_I18N_UI_ALGORITHMS_v1.4.md` | `entitlements.json`, `locales/en_US.json`, `surfaces/{desktop_and_admin_routes,connector_routes,cqrs_mcp_tools}.py`, `surfaces/templates/{desktop_workspace,admin_console,connectors}.html` | `/api/threads/{id}/{stage,approve,undo,export,relook-or-inject}`, Tier-1 ops, Tier-3 `Mode B` (`422` vs `403`), `UI-GUARD`, `11` MCP tools. |
| **Pass 6**<br>*(Step 6: Thin Wiring, Replay CLI & 82-JRN QA)* | • `00_shared/SHARED_03_*_v1.1`<br>• `06_wiring_and_qa_manifest/STEP_06_ORCHESTRATOR_PACKAGING_AND_QA_GATE_v1.2.md`<br>• *(For QA tests only)* `e2e_journeys/01..11` | `pyproject.toml`, `MANIFEST.in`, `config.py`, `plugin.py`, `orchestrator/*`, `tests/{unit,contract,journeys}/*`, `tests/simulator/{test_sos_scorecard_8090,run_sent_mail_replay}.py` | AST DAG check, `mypy --strict`, `get_workflow()`/`get_outbox_transmitter()`, `INTERNAL_EMAIL` `O1` reply correlation, `run_sent_mail_replay.py`, **`82 / 82` E2E Journeys PASS**, `:8090` `ProductScorecard` PASS. |

---

## 2. Strict 6-Level Dependency DAG (`Enforced via test_ast_boundaries.py`)

```text
Level 0 : contracts/
Level 1 : platform_ext/  (Option-B Core-Candidate Primitives; zero mail domain logic)
Level 2 : storage/ , normalizers/ , domain/  (normalizers/ & domain/ have ZERO I/O!)
Level 3 : cognition/ , drafting/
Level 4 : adapters/
Level 5 : orchestrator/ , surfaces/ , plugin.py
```
