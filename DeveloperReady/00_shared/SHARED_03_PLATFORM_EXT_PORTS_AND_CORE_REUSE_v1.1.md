# Reusable Shared Spec 03 — `release100-core` Reuse Rules & Option-B `platform_ext/` Port Interfaces (`v1.1`)

```text
Document ID : DEV-SHARED-03-PORTS-AND-CORE-REUSE-V1
Version     : 1.1.1 (Aligned to release100-core v3.0.32 exact import paths, Outbox/Audit signatures & Option-B media/embedding bridge)
Reused In   : Passes 1, 2, 3A, 3B, 4C, 5A, 5B, 6
Target Code : mail_organizer_v1/contracts/ports.py , mail_organizer_v1/platform_ext/*
Policy      : Option B — Zero edits to D:\IntentRouter_Release100; zero duplication of existing Core helpers;
              isolate all Core-candidate horizontal capabilities cleanly inside mail_organizer_v1/platform_ext/.
```

---

## 1. Mandatory `release100-core` (`v3.0.32`) Direct Imports (`Zero Re-Implementation`)

| Capability | Exact `core_platform` Import Path to Call | Forbidden Duplication Inside `mail_organizer_v1` |
| :--- | :--- | :--- |
| **Plugin Lifecycle** | `core_platform.app.plugin_engine.base_plugin.BaseApplication` *(implements `@abstractmethod` `get_ui_router` & `get_workflow`, plus `get_outbox_transmitter`)* | Custom plugin loader or custom FastAPI app mount. |
| **Tenant DB Scope** | `core_platform.app.middleware.tenant_context.{tenant_scope, sync_tenant_scope}` & `core_platform.app.db.tenant_provisioner.get_tenant_session` | Raw unscoped SQL against shared platform DB tables (`tenant_scope` is `async with`; `sync_tenant_scope` is `with`). |
| **E.164 Phone Math** | `core_platform.app.common.phone_validator.{normalize_phone_number, is_valid_phone_number}` | Writing custom `+91`/trunk-`0` regex normalizers. |
| **Timezone Helpers** | `core_platform.app.common.timezone` | Re-writing generic UTC/IANA conversion utilities. |
| **Signed JWT Tokens** | `core_platform.app.identity.magic_link` & `core_platform.app.auth.{jwt_utils, csrf}` | Custom unsigned URL tokens or ad-hoc CSRF cookies. |
| **WhatsApp Graph HTTP** | `core_platform.app.ingress.whatsapp_outbound.{send_whatsapp_message, send_whatsapp_interactive_buttons, send_whatsapp_template, resolve_whatsapp_credentials}` | Duplicate `httpx` Meta `v21.0` bearer/credential resolver. |
| **Tri-Engine LLMs** | `core_platform.app.llm.gateway.{get_platform_llm_gateway, get_llm_cost_tracker, QuestionSpec}` & `core_platform.app.llm.typesafe_provider.TwoLanePriorityLimiter` *(text embeddings & `audio/*` RAM transcription cross `platform_ext/media_and_embedding_bridge.py` with `0` vendor SDK imports)* | Calling `google-genai`, `anthropic`, `openai`, or `ollama` SDKs directly. |
| **Safety Clamps** | `core_platform.app.safety.{layer0_pre_gate, layer1_stochastic_clamp, layer2_post_gate}` | Bypassing `Layer1StochasticClamp.validate_schema` validation. |
| **Outbound Retry Queue** | `core_platform.app.outbox.queue.{PlatformOutboxQueue, get_platform_outbox}` *(drained by `core_platform.app.outbox.synchronizer.OutboxSynchronizer` via `get_outbox_transmitter()`)* | Inventing a second outbound retry table for Gmail/Jira/CRM writes. |
| **Immutable Audit** | `core_platform.app.telemetry.audit_engine.AuditEngine` *(`record_event(action_type=..., payload_summary=..., operator_id=...)`)* | Unchained plaintext log files for `Mode B` handovers or MCP sends. |
| **RBAC & Jinja2 UI** | `core_platform.app.entitlements.dependencies.{require_action, authorize_action, authorize_mcp_tool, get_web_security_context}` & `core_platform.app.ui.templating.build_templates` | Raw `Jinja2Templates` lacking `t(...)` i18n helper or bypassing RBAC gates. |

---

## 2. Option-B `platform_ext/` Horizontal Core-Candidate Ports (`contracts/ports.py`)

| Port `Protocol` | Required Async / Sync Methods | Implemented In |
| :--- | :--- | :--- |
| **1. `SovereignVaultPort`** | • `encrypt_text(plaintext: str, aad: AadCoordinates, keys: UnlockedVaultKeys) -> str`<br>• `decrypt_text(ciphertext: str, aad: AadCoordinates, keys: UnlockedVaultKeys) -> str`<br>• `encrypt_blob(raw: bytes, aad: AadCoordinates, keys: UnlockedVaultKeys) -> bytes`<br>• `decrypt_blob(cipher: bytes, aad: AadCoordinates, keys: UnlockedVaultKeys) -> bytes`<br>• `encrypt_tenant_text(plaintext: str, aad: TenantAadCoordinates) -> str` *(`TenantVault` / `TenantKnowledgeDEK`)*<br>• `decrypt_tenant_text(ciphertext: str, aad: TenantAadCoordinates) -> str`<br>• `encrypt_tenant_blob(raw: bytes, aad: TenantAadCoordinates) -> bytes`<br>• `decrypt_tenant_blob(cipher: bytes, aad: TenantAadCoordinates) -> bytes`<br>• `blind_hmac(canonical_value: str, k_hmac: bytes) -> str`<br>• `acquire_user_session(tenant_id: str, user_id: int, write: bool = False) -> AsyncContextManager[VaultSessionHandle]`<br>• `evict_idle_handles(now_utc: datetime) -> int`<br>• `close_all_and_zero_ram() -> None` | `platform_ext/vault_cipher.py`<br>`platform_ext/vault_pool.py` |
| **2. `DurableInboundQueuePort`** | • `enqueue_idempotent(tenant_id: str, user_id: int, job_kind: QueueJobKind, idempotency_key: str, payload_json: str, priority: int = 5) -> str` *(`<100ms`)*<br>• `claim_next_batch(tenant_id: str, user_id: int, limit: int, now_utc: datetime) -> list[ClaimedQueueJob]`<br>• `mark_done(job_id: str) -> None`<br>• `mark_failed_or_retry(job_id: str, error_code: str, now_utc: datetime) -> QueueJobStatus`<br>• `reap_expired_leases(now_utc: datetime) -> int` | `platform_ext/inbound_queue.py` |
| **3. `TenantOrgAndKnowledgePort`** | • `lookup_org_member(tenant_id: str, email_or_phone: str) -> OrgMemberRecord \| None`<br>• `is_non_working_date(tenant_id: str, target_date: date, region_code: str) -> bool`<br>• `list_active_festivals(tenant_id: str, target_date: date, region_code: str) -> list[FestivalRecord]`<br>• `upsert_connector_config(tenant_id: str, cfg: TenantConnectorConfigDto) -> None`<br>• `get_connector_config(tenant_id: str, provider: ExternalProviderKey) -> TenantConnectorConfigDto \| None`<br>• `upsert_shared_k1_chunks(tenant_id: str, chunks: list[KnowledgeChunkDto]) -> None`<br>• `query_permitted_k1_chunks(tenant_id: str, user_dept: str, user_role: str, query_vec: bytes \| None, top_k: int) -> list[KnowledgeChunkDto]`<br>• `record_zero_plaintext_telemetry(tenant_id: str, user_id: int, counts: TelemetryCountersDto) -> None`<br>• `open_mode_b_handover_lease(req: ContinuityHandoverRequest, now_utc: datetime) -> UnlockedVaultKeys` | `platform_ext/tenant_ref_service.py` |
| **4. `ExternalOAuthAndWebhookPort`** | • `build_pkce_authorize_url(tenant_id: str, user_id: int, provider: ExternalProviderKey, scopes: list[str]) -> str`<br>• `exchange_callback_and_store(state_jwt: str, code: str, now_utc: datetime) -> str`<br>• `get_valid_access_token(tenant_id: str, user_id: int, provider: ExternalProviderKey, now_utc: datetime) -> str`<br>• `verify_webhook_signature(provider: ExternalProviderKey, headers: dict[str, str], raw_body: bytes, method: str, url_path_query: str, secret: str) -> bool` *(`HMAC-SHA256` + `Atlassian JWT QSH`)*<br>• `call_with_circuit_breaker(provider: ExternalProviderKey, coro_factory: Callable[[], Awaitable[T]]) -> T` | `platform_ext/oauth_webhook_broker.py` |

---

## 3. Domain-Facing Omnichannel & Ecosystem Adapter Ports (`contracts/ports.py`)

| Port `Protocol` | Key Methods Consumed by Orchestrator & Surfaces | Implemented In (`adapters/`) |
| :--- | :--- | :--- |
| `MailProviderPort` | `fetch_send_as_aliases(...)`, `fetch_stratified_90d(...)`, `fetch_history_delta(...)`, `search_archive_messages(...)`, `has_external_sent_reply_since(...)`, `create_native_draft(...)`, `send_mime_message(...)` | `gmail_adapter.py` |
| `CalendarProviderPort` | `get_busy_and_upcoming_windows(...)`, `find_next_free_desktop_slot(...)`, `inject_two_party_notice_if_enabled(...)` | `calendar_adapter.py` |
| `WhatsAppChannelPort` | `send_session_or_template_msg(...)`, `send_disambiguation_buttons(...)`, `fetch_coex_1to1_history_6m(...)`, `parse_coex_webhook_payload(...)`, `parse_exported_zip_bytes(...)` | `whatsapp_adapter.py`, `whatsapp_zip_parser.py`, `platform_ext/wa_coex_ingress.py` |
| `EphemeralAudioPort` | `transcribe_and_zero_ram_buffer(audio_bytes: bytearray, mime_type: str, consent: ConsentProofEnvelope) -> TranscriptResultDto` | `transcript_ram_webhooks.py`, `platform_ext/media_and_embedding_bridge.py` |
| `DocumentScannerPort` | `inspect_and_verify_attachment(filename: str, mime_type: str, raw_bytes: bytes) -> AttachmentMetaDto`, `render_pdf_page1_thumbnail(raw_bytes: bytes) -> bytes \| None` | `attachment_math_ocr.py` |
| `PmTrackerPort` | `create_or_comment_issue(...)`, `parse_inbound_issue_webhook(...)` | `pm_tracker_adapter.py` |
| `CrmProviderPort` | `lookup_account_and_open_deals(...)`, `append_approved_deal_note(...)` | `crm_context_adapter.py` |
| `CloudDrivePort` | `resolve_link_metadata_and_delta(...)`, `check_external_recipient_read_acl(...)`, `export_link_as_pdf_bytes(...)` | `cloud_drive_resolver.py` |
| `KnowledgeWikiPort` | `sync_incremental_pages(...)` | `knowledge_wiki_sync.py` |
| `TriEngineInferencePort` | `classify_jev_heads(call_id: str, lane: PriorityLane, text: str, context: str, specs: list[QuestionSpec]) -> dict`, `run_structured_sys2(call_id: str, schema_cls: type[T], temp: float, max_in_tokens: int, trusted_ctx: str, untrusted_data: str) -> T`, `embed_texts(texts: list[str]) -> list[list[float]]` | `cognition/llm_schema_adapter.py`, `adapters/embedding_adapter.py`, `platform_ext/media_and_embedding_bridge.py` |
