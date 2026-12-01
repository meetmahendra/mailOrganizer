# Step 06 Developer Spec — Thin Orchestrator Wiring, Replay CLI, Packaging & `82`-Journey QA Gate (`v1.2`)

```text
Document ID : DEV-STEP-06-ORCHESTRATOR-PACKAGING-QA-V1
Version     : 1.2.1 (Aligns BaseApplication.get_workflow/get_outbox_transmitter v3.0.32 hooks & d:\MailOrganizer_V2\e2e_journeys paths)
Coding Pass : Pass 6 (Load alongside 00_shared/SHARED_03 v1.1 ONLY for code wiring;
              load e2e_journeys/01..11 ONLY when writing QA tests)
Target Code : pyproject.toml , MANIFEST.in
              mail_organizer_v1/{__init__.py, config.py, plugin.py}
              mail_organizer_v1/orchestrator/{async_enrichment_worker.py, poller_daemon.py,
              maintenance_daemon.py, undo_hold_coordinator.py, learning_flywheel.py, decision_orchestrator.py}
              tests/{unit/*, contract/*, journeys/*, simulator/*}
```

---

## 1. Cartridge Packaging & `BaseApplication` Registration (`pyproject.toml`, `plugin.py`)

1. **`pyproject.toml`:** `mail-organizer-v1`, Python `>=3.12`, dependencies `pydantic>=2.7`, `sqlalchemy>=2.0`, `httpx>=0.27`, `cryptography>=42.0`, `numpy>=1.26`, `openpyxl>=3.1`, `pypdf>=4.2`; entry-point `[project.entry-points."release100.cartridges"] mail_organizer = "mail_organizer_v1.plugin:MailOrganizerApplication"`.
2. **`MailOrganizerApplication` (`plugin.py`, `app_id = "mail_organizer"`, `dashboard_url = "/admin/apps/mail-organizer/workspace"`, `has_poller = True`):**
   - Implements required `@abstractmethod` hooks `get_ui_router()` (mounting `/admin/apps/mail-organizer/*`) and `get_workflow()` (returning workflow adapter with `async execute(...)` delegating to `UserDecisionOrchestrator` / `AsyncEnrichmentWorker`).
   - Implements `get_metadata()` (`TenantSharedBase.metadata`, `6` shared tables), `on_bind_engine(engine)`, `get_convenience_routes()`, `get_mcp_tools()` (`11` tools), `get_outbox_transmitter()` (draining `gmail_api` / PM / CRM items from `PlatformOutboxQueue` for `OutboxSynchronizer`), and `get_pending_outbox_count()`; inherits `BaseApplication.get_entitlement_manifest()` & `get_locale_dir()` auto-loading `mail_organizer_v1/entitlements.json` & `mail_organizer_v1/locales/en_US.json`.
   - `async def on_account_linked(user_id, provider, details=None)` initializes `u_{uid}/vault.db`, enqueues `BOOTSTRAP`, and returns in **`< 50ms`**.
   - Synchronous `def on_startup()` schedules `reap_expired_leases` + background daemons; synchronous `def on_shutdown()` stops tasks and executes `vault_pool.close_all_and_zero_ram()` in **`< 1.0s`**.

---

## 2. Thin Background Daemons & `UserDecisionOrchestrator` (`orchestrator/`)

| Component | Pure Wiring Responsibility |
| :--- | :--- |
| `AsyncEnrichmentWorker` | Drains `DurableInboundQueuePort` per user under `write_lock`:<br>• `BOOTSTRAP -> PROC-C05`<br>• **`INTERNAL_EMAIL` `O1` Staff-Chase Reply Correlation:** On `GMAIL_DELTA`, checks `DraftAndChaseRepo.find_open_chase_by_thread_or_handle` (`In-Reply-To == chase.outbound_msg_id` or open `INTERNAL_EMAIL` chase from staff sender) — correlates answer into `mo2_staff_chases` (`JEV-04` validation + `barrier_group_id` advance + parent thread `READY_TO_SEND`) identically to WhatsApp `O1` replies!<br>• Standard omnichannel events `-> PROC-N01..N06 -> PROC-C01..C04 -> PROC-D01..D09 -> PROC-C06..C07 -> PROC-U01`<br>• `EXT_WEBHOOK -> PmTrackerPort / CrmProviderPort`. |
| `PollerDaemon` | Incremental `fetch_history_delta` (`PriorityLane.LOW`), native `SENT` drift invalidation (`SUPERSEDED_BY_EXTERNAL_SEND`), `M2` SLA checks, `PROC-D06` counterparty-TZ `17:00` chaser staging, `60m` `O1` cutoff escalation (`ESCALATED_TIMEOUT`), and `30m` idle `:memory:` eviction. |
| `UndoHoldCoordinator` | Sweeps expired `UNDO_HOLD` drafts (`send_after_utc <= now_utc`), re-checks native `SENT` drift, enqueues to `get_platform_outbox().enqueue(app_id="mail_organizer", ...)` (drained by `OutboxSynchronizer`), and runs `LearningFlywheel` (`PROC-C08`). |
| `MaintenanceDecayDaemon` | Runs nightly at `02:00` local time: executes `PROC-D08` decay (`HOT -> WARM -> CONDENSED_ARCHIVE`), evicts archived IDs from `:memory:` `FTS5`, and refreshes `mo2_contrastive_profiles`. |
| `UserDecisionOrchestrator` | Coordinates stage, approve, undo, 1-tap ask (`WHATSAPP \| INTERNAL_EMAIL`), revocation checklist, clue injection, connector exports, and `Mode B` continuity handover inside `acquire_user_session(..., write=True)`. |

---

## 3. Automated Verification, Replay CLI & `82`-Journey Black-Box QA Gate (`tests/`)

### 3.1 Unit, Boundary, Crypto & `UI-GUARD` Suite (`tests/unit/`)
- `test_ast_boundaries.py`: Verifies 6-level DAG (`contracts <- platform_ext <- storage|normalizers|domain <- cognition|drafting <- adapters <- orchestrator|surfaces`), `0` I/O in `normalizers/domain`, `0` mail imports in `platform_ext/`, and `0` disk writes in `transcript_ram_webhooks.py`.
- `test_vault_zero_plaintext.py`: Raw byte scan of `vault.db` (`26` tables) = `0` UTF-8/UTF-16 matches; `AAD` cell swap raises `VaultIntegrityOrTamperError`; `TenantVault`/`TenantKnowledgeDEK` round-trip; `Mode A` rejects escrow (`HTTP 403`); `Mode B` rejects missing ticket/reason (`HTTP 422`) and seals `DEK_personal` (`HTTP 403`).
- `test_ui_guards.py`: `100%` `t('apps.mail_organizer....')` key coverage in `locales/en_US.json`, zero raw visible HTML text, and `0` `| safe` filters across all templates.

### 3.2 Complete `82`-Journey Black-Box Acceptance Suite (`tests/journeys/`)
- `test_mod01_jrn01_09.py` through `test_mod11_jrn75_82.py`: Executes all **`82 / 82`** end-to-end lifecycle journeys (`JRN-01`–`JRN-82` from `e2e_journeys/01..11`) using `ManualSteppingClock` (`0` `asyncio.sleep`).

### 3.3 `:8090` Simulator Scorecard & Offline Sent-Mail Replay CLI (`tests/simulator/`)
1. `test_sos_scorecard_8090.py`: Full `:8090` `SyntheticOrgSimulatorv1` `ProductScorecard` verification (`CNT/REV`, `0` `?` on `G1–G3`, `WHATSAPP | INTERNAL_EMAIL` `o1_chase_routing_pct`, `0` `O3` invention, 6-bucket bootstrap).
2. `run_sent_mail_replay.py`: Read-only offline `.mbox`/JSON `INBOX + SENT` replay harness reporting 6-bucket distribution, Stage-1/`Jev` short-circuit rate, Bayesian style convergence, and rolling `DQ1` edit-similarity.
