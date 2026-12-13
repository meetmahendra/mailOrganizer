# Step 03A Developer Spec — Omnichannel, Ephemeral RAM Audio & Document Math/OCR Adapters (`v1.3`)

```text
Document ID : DEV-STEP-03A-OMNICHANNEL-ADAPTERS-V1
Version     : 1.3.0 (v2.0.9: uncapped fetch_full_thread_envelopes while keeping 500-msg seed list cap; prev 1.2.1: Aligned to release100-core v3.0.32: get_platform_outbox, sync_tenant_scope + get_tenant_session, & Option-B media_and_embedding_bridge)
Coding Pass : Pass 3A (Load alongside active 00_shared/SHARED_01, SHARED_02, SHARED_03 per Manifest)
Target Code : mail_organizer_v1/platform_ext/{wa_coex_ingress.py, media_and_embedding_bridge.py}
              mail_organizer_v1/adapters/{gmail_adapter.py, calendar_adapter.py, whatsapp_adapter.py,
                                          whatsapp_zip_parser.py, transcript_ram_webhooks.py,
                                          attachment_math_ocr.py, org_directory_sync.py, embedding_adapter.py}
Core Reuse  : MUST call core_platform.app.middleware.tenant_context, db.tenant_provisioner,
              common.{phone_validator,timezone}, ingress.whatsapp_outbound, outbox.queue.get_platform_outbox,
              and llm.gateway.{get_platform_llm_gateway, get_llm_cost_tracker} directly (zero duplicate HTTP/phone helpers).
```

---

## 1. `GmailRestAdapter` (`adapters/gmail_adapter.py` — Implements `MailProviderPort`)

- Uses shared `httpx.AsyncClient(timeout=10.0)` against configurable base URL (`https://gmail.googleapis.com/gmail/v1/users/me` or `http://127.0.0.1:8090/gmail/v1/users/me`); enqueues outbound retries via `get_platform_outbox().enqueue(app_id="mail_organizer", target="gmail_api", ...)` on `HTTP 429 / 5xx` (drained by `OutboxSynchronizer` via `get_outbox_transmitter()`).
- **OAuth Health State Mapping (`OAuthHealthStatus`):**
  - On `HTTP 401` with refreshable expiry $\to$ sets `oauth_status = OAuthHealthStatus.TOKEN_EXPIRED` while refreshing; on `invalid_grant` / revoked token $\to$ sets `oauth_status = OAuthHealthStatus.REAUTH_REQUIRED` and triggers `1-Tap` reconnect link notification.
- **Methods:**
  1. `fetch_send_as_aliases(access_token)` $\to$ `GET /settings/sendAs`.
  2. `fetch_stratified_90d(access_token)` $\to$ records `initial_history_id` from `/profile` **first**, paginates seed lists `in:sent newer_than:90d` (`max_total=500`) + `in:inbox newer_than:90d` (`max_total=500`), collects unique `threadId` values from seed list items, and hydrates every qualifying `90d` thread in full via `fetch_full_thread_envelopes` (**`0` per-thread message cap**; retains all messages of any thread having $\ge 1$ message $\ge$ `since_utc`, falling back to `_fetch_messages_by_ids` only when `/threads/{id}` is unstubbed).
  8. `fetch_full_thread_envelopes(access_token, external_thread_id)` $\to$ `GET /threads/{id}?format=full` returning all `RawIngressEnvelope` messages in chronological order with **`0` message cap**.
  3. `fetch_history_delta(access_token, start_history_id)` $\to$ `GET /history?startHistoryId=...` (falls back to `newer_than:2d` with `external_msg_hmac` dedup on `HTTP 404`).
  4. `search_archive_messages(access_token, query, max_results=25)` $\to$ `GET /messages?q=...`.
  5. `has_external_sent_reply_since(access_token, external_thread_id, since_utc)` $\to$ checks thread metadata for native `SENT` messages after `since_utc` (`SUPERSEDED_BY_EXTERNAL_SEND`).
  6. `create_native_draft(access_token, mime_rfc2822_bytes, thread_id)` $\to$ `POST /drafts` (`/Users/me/drafts`).
  7. `send_mime_message(access_token, mime_rfc2822_bytes, thread_id)` $\to$ `POST /messages/send`.

---

## 2. `GoogleCalendarAdapter` (`adapters/calendar_adapter.py` — Implements `CalendarProviderPort`)

1. `get_busy_and_upcoming_windows(access_token, now_utc, horizon_hours=12)` $\to$ returns `(active_meeting, next_meeting_in_10m, continuous_busy_until_utc)`.
2. `find_next_free_desktop_slot(access_token, now_utc, min_duration_minutes=30)` $\to$ finds earliest `>= 30m` work-hour gap via `core_platform.app.common.timezone`.
3. `inject_two_party_notice_if_enabled(description, dpdp_mode)` $\to$ appends `"Note: AI meeting summary & commitment capture active"` when `dpdp_mode == TWO_PARTY_EXPLICIT_NOTICE`.

---

## 3. Meta WhatsApp Coexistence, `6m` History Sync & `.zip` Backfill (`wa_coex_ingress.py`, `whatsapp_adapter.py`, `whatsapp_zip_parser.py`)

1. **`wa_coex_ingress.py`:** Verifies `X-Hub-Signature-256` (`hmac.compare_digest`) and normalizes `messages`, `smb_message_echoes` (`EventDirection.SMB_ECHO`), and `wamid` edits/revokes (`<= 15m` revoke cancels unconfirmed extractions).
2. **`whatsapp_adapter.py`:** Normalizes phones via `normalize_phone_number`; sends free-form text via `whatsapp_outbound.send_whatsapp_message` or `<= 3` disambiguation buttons via `whatsapp_outbound.send_whatsapp_interactive_buttons` when `now_utc - last_wa_inbound_utc < 24h`, else dispatches Meta **Utility Template** via `whatsapp_outbound.send_whatsapp_template`; implements `fetch_coex_1to1_history_6m(since_days=180)` (`PriorityLane.LOW`).
3. **`whatsapp_zip_parser.py`:** Enforces zip-bomb limits (`<= 2,500` entries, `<= 50 MB`, ratio `<= 50:1`), blocks `BlockedArchiveExtensions` (including double extensions), and parses `_chat.txt` (`180d` window) idempotently.

---

## 4. Ephemeral RAM-Only Audio Adapter & Option-B Bridge (`transcript_ram_webhooks.py`, `platform_ext/media_and_embedding_bridge.py`)

- Because `release100-core v3.0.32` `LLMGateway.generate_multimodal` accepts `image_bytes` (`image/jpeg`/`image/png`) only and exposes no text-embedding endpoint, `platform_ext/media_and_embedding_bridge.py` isolates `audio/*` REST multimodal transcription and text-embedding HTTP calls over `httpx.AsyncClient` (`0` vendor SDK imports, honoring `CUSTOMER_BYOK` / `LOCAL_AIRGAPPED` and logging usage via `get_llm_cost_tracker()`).
- `transcript_ram_webhooks.py` enforces `ALL_PARTY_CONSENT` (`ConsentRequiredError` if false), transcribes in-memory `bytearray` via `media_and_embedding_bridge` producing `recap_highlights` + `recap_topic_minutes`, and unconditionally zeroes buffer bytes via `memoryview` in `finally:` (`0` disk audio bytes).

---

## 5. Attachment Hygiene, Deterministic Math (`sum == total`), Visual Crop & Page-1 Thumbnail (`adapters/attachment_math_ocr.py`)

1. Blocks `BlockedArchiveExtensions` (`0` parser execution) and detects encrypted PDFs via `pypdf.PdfReader.is_encrypted` (`is_password_protected = True`).
2. Counts `table_row_count` and extracts `{ocr_confidence, alignment_confidence, line_item_amounts, stated_total, table_bbox}` via `LLMGateway.generate_multimodal(task="vision_processing", prompt=..., image_bytes=...)` on rendered scan images.
3. **Arithmetic Invariant:** `arithmetic_verified = abs(sum(line_item_amounts) - stated_total) <= 1.0` when both exist.
4. Crops `visual_crop_png_bytes` whenever `(not arithmetic_verified)` **or** `min(ocr_confidence, alignment_confidence) < 0.90`; `render_pdf_page1_thumbnail(raw_bytes)` produces bounded Page-1 preview bytes (`<= 128 KB`).

---

## 6. Org CSV Importer & Gateway Embeddings (`org_directory_sync.py`, `embedding_adapter.py`)

- `OrgDirectoryImportAdapter` validates & upserts `mo2_tenant_org_directory` inside `with sync_tenant_scope(tid), get_tenant_session(tid) as session:`; `GatewayEmbeddingAdapter` delegates to `platform_ext/media_and_embedding_bridge.py` to compute L2-normalized `np.float32` vectors via configured provider REST embeddings (`httpx.AsyncClient` + `get_llm_cost_tracker()`), falling back deterministically to L2-normalized `256`-dim feature-hashed token/5-gram vectors when offline or `LOCAL_AIRGAPPED` (`0` vendor SDK imports).
