# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Knowledge Wiki / SOP Incremental Sync Adapter (`STEP_03B` § 5 — Implements `KnowledgeWikiPort`).

Supports `Confluence`, `Notion`, `SharePoint Pages`, and `Google Docs Wiki`:
- Incremental page delta sync (`cursor`) under `3.5s` circuit breaker (`ExternalOAuthAndWebhookPort`)
  supporting both workspace `SERVICE_PAT` (`TenantVault` `TENANT_SECRET`) and per-user `USER_OAUTH`.
- Chunks normalized page text to `<= 450` tokens (`MAX_WIKI_CHUNK_TOKENS = 450`) with deterministic
  36-char UUIDv5 `chunk_id`s.
- Embeds chunks via `EmbeddingPort` (`GatewayEmbeddingAdapter`, `256d` L2-normalized `np.float32` bytes).
- Preserves page-level `(allowed_depts, allowed_roles)` ACL tags for hard pre-ranking isolation in Plane B1
  `TenantOrgAndKnowledgePort` (`mo2_tenant_knowledge_chunks` encrypted under `TenantKnowledgeDEK` /
  `TenantKeyScope.TENANT_KNOWLEDGE`).
- Flags `[DRAFT]` / `[ARCHIVED]` / `draft` / `archived` status OR pages older than `WikiStaleDays = 365` days
  with `is_archived_or_draft = True`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
import html
import math
import re
from typing import Any, Final
import uuid

import httpx
import numpy as np
from pydantic import BaseModel, ConfigDict
from sqlalchemy.orm import Session

from mail_organizer_v1.adapters.embedding_adapter import GatewayEmbeddingAdapter
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    DekScope,
    ExternalProviderKey,
    WikiStaleDays,
)
from mail_organizer_v1.contracts.envelopes import KnowledgeChunkDto
from mail_organizer_v1.contracts.errors import ConnectorCircuitOpenError
from mail_organizer_v1.contracts.ports import (
    EmbeddingPort,
    ExternalOAuthAndWebhookPort,
    KnowledgeWikiPort,
    SovereignVaultPort,
    TenantOrgAndKnowledgePort,
)
from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys
from mail_organizer_v1.platform_ext.vault_pool import parse_utc_iso
from mail_organizer_v1.storage.repositories import AttachmentAndExtLinkRepo

MAX_WIKI_CHUNK_TOKENS: Final[int] = 450
_MAX_CHUNK_WORDS: Final[int] = 320
_MAX_CHUNK_CHARS: Final[int] = 1750

DEFAULT_WIKI_BASE_URLS: Final[dict[ExternalProviderKey, str]] = {
    ExternalProviderKey.CONFLUENCE: "https://api.atlassian.com/wiki",
    ExternalProviderKey.NOTION: "https://api.notion.com/v1",
    ExternalProviderKey.SHAREPOINT: "https://graph.microsoft.com/v1.0",
    ExternalProviderKey.GOOGLE_DRIVE: "https://www.googleapis.com/drive/v3",
}

_HTML_TAG_RE: Final[re.Pattern[str]] = re.compile(r"<[^>]+>")
_NON_AUTHORITATIVE_STATUSES: Final[frozenset[str]] = frozenset(
    {"draft", "archived", "trashed", "deprecated", "obsolete", "historical"}
)
_TITLE_DRAFT_OR_ARCHIVED_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)(\[\s*(?:draft|archived|deprecated|wip|obsolete)\s*\]|\b(?:archived|deprecated)\b)"
)


class NormalizedWikiPage(BaseModel):
    """Intermediate normalized wiki/SOP page prior to chunking and embedding."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    external_doc_id: str
    title: str
    url: str
    body_text: str
    status: str = "current"
    labels: tuple[str, ...] = ()
    allowed_depts: tuple[str, ...] = ("*",)
    allowed_roles: tuple[str, ...] = ("*",)
    updated_at_utc: datetime


def _strip_wiki_markup_to_text(raw_markup: str) -> str:
    no_scripts = re.sub(
        r"<(script|style)[^>]*>.*?</\1>",
        " ",
        raw_markup,
        flags=re.IGNORECASE | re.DOTALL,
    )
    with_breaks = re.sub(
        r"<br\s*/?>|</p>|</div>|</li>|</h[1-6]>|</tr>",
        "\n",
        no_scripts,
        flags=re.IGNORECASE,
    )
    plain = html.unescape(_HTML_TAG_RE.sub(" ", with_breaks))
    paragraphs = [" ".join(line.split()) for line in plain.splitlines()]
    return "\n".join(p for p in paragraphs if p).strip()


def estimate_token_count(text: str) -> int:
    """Deterministic upper-bound token estimate ensuring `<= 450` token budget compliance."""
    cleaned = text.strip()
    if not cleaned:
        return 0
    words = len(cleaned.split())
    char_tokens = math.ceil(len(cleaned) / 4.0)
    return max(words, char_tokens)


def chunk_wiki_text(
    text: str,
    *,
    max_tokens: int = MAX_WIKI_CHUNK_TOKENS,
) -> list[str]:
    """Split normalized wiki/SOP text into `<= max_tokens` chunks preserving paragraph/word boundaries."""
    cleaned = text.strip()
    if not cleaned:
        return []

    max_words = min(_MAX_CHUNK_WORDS, max(20, int(max_tokens * 0.72)))
    max_chars = min(_MAX_CHUNK_CHARS, max(80, max_tokens * 4 - 20))

    paragraphs = [p.strip() for p in cleaned.splitlines() if p.strip()]
    chunks: list[str] = []
    current_words: list[str] = []
    current_chars = 0

    def _flush() -> None:
        nonlocal current_chars
        if current_words:
            chunks.append(" ".join(current_words).strip())
            current_words.clear()
            current_chars = 0

    for para in paragraphs:
        words = para.split()
        for word in words:
            if len(word) > max_chars:
                # Hard-slice pathological unbroken token
                _flush()
                for idx in range(0, len(word), max_chars):
                    chunks.append(word[idx : idx + max_chars])
                continue

            next_len = current_chars + (1 if current_words else 0) + len(word)
            if current_words and (len(current_words) + 1 > max_words or next_len > max_chars):
                _flush()
            current_words.append(word)
            current_chars += (1 if len(current_words) > 1 else 0) + len(word)

    _flush()
    return chunks


def is_wiki_page_stale_or_non_authoritative(
    *,
    title: str,
    status: str,
    labels: Sequence[str],
    doc_updated_at_utc: datetime,
    now_utc: datetime,
    stale_days: int = WikiStaleDays,
) -> bool:
    """Return True if page is `draft`, `archived`, `[DRAFT]`/`[ARCHIVED]`, or `> 365` days old."""
    if status.strip().lower() in _NON_AUTHORITATIVE_STATUSES:
        return True
    if _TITLE_DRAFT_OR_ARCHIVED_RE.search(title):
        return True
    lowered_labels = {lbl.strip().lower() for lbl in labels if lbl.strip()}
    if lowered_labels & _NON_AUTHORITATIVE_STATUSES:
        return True
    age_seconds = (now_utc - doc_updated_at_utc.astimezone(timezone.utc)).total_seconds()
    return age_seconds > float(stale_days) * 86_400.0


def _normalize_acl_tuple(raw_val: Any) -> tuple[str, ...]:
    if isinstance(raw_val, (list, tuple, set)):
        cleaned = [str(x).strip().lower() for x in raw_val if str(x).strip()]
        if cleaned:
            return tuple(dict.fromkeys(cleaned))
    elif isinstance(raw_val, str) and raw_val.strip():
        parts = [p.strip().lower() for p in raw_val.split(",") if p.strip()]
        if parts:
            return tuple(dict.fromkeys(parts))
    return ("*",)


def _as_mapping(val: object) -> Mapping[str, Any]:
    return val if isinstance(val, Mapping) else {}


def _as_list(val: object) -> list[Any]:
    return val if isinstance(val, list) else []


def _parse_page_updated_utc(raw_val: Any, fallback_utc: datetime) -> datetime:
    if isinstance(raw_val, str) and raw_val.strip():
        try:
            return parse_utc_iso(raw_val.strip())
        except ValueError:
            return fallback_utc
    return fallback_utc


class KnowledgeWikiSyncAdapter:
    """Confluence, Notion, SharePoint & Google Docs Wiki incremental K1 sync adapter (`KnowledgeWikiPort`)."""

    def __init__(
        self,
        *,
        oauth_broker: ExternalOAuthAndWebhookPort | None = None,
        tenant_service: TenantOrgAndKnowledgePort | None = None,
        vault_pool: SovereignVaultPort | None = None,
        embedding_adapter: EmbeddingPort | None = None,
        http_client: httpx.AsyncClient | None = None,
        clock: ClockPort | None = None,
        max_chunk_tokens: int = MAX_WIKI_CHUNK_TOKENS,
        stale_days: int = WikiStaleDays,
        persist_personal_for_user_sync: bool = False,
        base_urls: Mapping[ExternalProviderKey, str] | None = None,
    ) -> None:
        self._oauth_broker = oauth_broker
        self._tenant_service = tenant_service
        self._vault_pool = vault_pool
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._embedding_adapter: EmbeddingPort = (
            embedding_adapter
            if embedding_adapter is not None
            else GatewayEmbeddingAdapter(clock=self._clock)
        )
        self._external_client = http_client
        self._shared_client: httpx.AsyncClient | None = None
        self._max_chunk_tokens = max(32, min(MAX_WIKI_CHUNK_TOKENS, int(max_chunk_tokens)))
        self._stale_days = max(1, int(stale_days))
        self._persist_personal_for_user_sync = persist_personal_for_user_sync
        self._base_urls: dict[ExternalProviderKey, str] = {
            **DEFAULT_WIKI_BASE_URLS,
            **(dict(base_urls) if base_urls is not None else {}),
        }

    def _client(self) -> httpx.AsyncClient:
        if self._external_client is not None:
            return self._external_client
        if self._shared_client is None:
            self._shared_client = httpx.AsyncClient(timeout=3.5)
        return self._shared_client

    async def aclose(self) -> None:
        """Close adapter-owned `httpx.AsyncClient` if allocated."""
        if self._shared_client is not None:
            await self._shared_client.aclose()
            self._shared_client = None

    async def _resolve_base_url(self, tenant_id: str, provider: ExternalProviderKey) -> str:
        if self._tenant_service is not None:
            cfg = await self._tenant_service.get_connector_config(tenant_id, provider)
            if cfg is not None and cfg.base_url and cfg.base_url.strip():
                return cfg.base_url.strip().rstrip("/")
        return self._base_urls.get(provider, f"https://api.{provider.value}.local").rstrip("/")

    async def _resolve_token(
        self,
        tenant_id: str,
        user_id: int | None,
        provider: ExternalProviderKey,
    ) -> str:
        if self._oauth_broker is None:
            raise PermissionError(f"No ExternalOAuthAndWebhookPort configured for '{provider.value}'.")
        return await self._oauth_broker.get_valid_access_token(
            tenant_id,
            user_id if user_id is not None else 0,
            provider,
            self._clock.now_utc(),
        )

    async def _run_guarded(
        self,
        provider: ExternalProviderKey,
        coro_factory: Any,
    ) -> Any:
        if self._oauth_broker is not None:
            return await self._oauth_broker.call_with_circuit_breaker(provider, coro_factory)
        return await coro_factory()

    # ========================================================================
    # 1. Incremental Page Sync, Chunking (`<= 450t`), Vectorization & K1 Storage
    # ========================================================================

    async def sync_incremental_pages(
        self,
        tenant_id: str,
        user_id: int | None,
        provider: ExternalProviderKey,
        cursor: str | None,
    ) -> tuple[list[KnowledgeChunkDto], str | None]:
        """Fetch modified wiki pages, chunk (`<= 450t`), embed (`256d`), flag staleness & persist K1."""
        clean_tid = tenant_id.strip()
        if not clean_tid:
            raise ValueError("tenant_id must not be empty.")

        now_utc = self._clock.now_utc()
        try:
            token = await self._resolve_token(clean_tid, user_id, provider)
            base_url = await self._resolve_base_url(clean_tid, provider)

            if provider == ExternalProviderKey.NOTION:
                pages, next_cursor = await self._fetch_notion_pages(
                    base_url, token, cursor, now_utc
                )
            elif provider == ExternalProviderKey.SHAREPOINT:
                pages, next_cursor = await self._fetch_sharepoint_pages(
                    base_url, token, cursor, now_utc
                )
            elif provider == ExternalProviderKey.GOOGLE_DRIVE:
                pages, next_cursor = await self._fetch_gdocs_wiki_pages(
                    base_url, token, cursor, now_utc
                )
            else:
                pages, next_cursor = await self._fetch_confluence_pages(
                    base_url, token, cursor, now_utc
                )
        except (ConnectorCircuitOpenError, httpx.TimeoutException, httpx.TransportError, TimeoutError):
            # Non-blocking degraded fallback when external wiki connector is tripped
            return [], cursor

        chunks = await self._chunk_and_embed_pages(
            tenant_id=clean_tid,
            provider=provider,
            pages=pages,
            now_utc=now_utc,
        )
        if not chunks:
            return [], next_cursor

        if self._persist_personal_for_user_sync and user_id is not None and self._vault_pool is not None:
            async with self._vault_pool.acquire_user_session(
                clean_tid, user_id, write=True
            ) as handle:
                session: Session = handle.session
                keys: UnlockedVaultKeys = getattr(handle, "keys")
                ext_repo = AttachmentAndExtLinkRepo(
                    session, self._vault_pool, keys, clock=self._clock
                )
                ext_repo.upsert_personal_k1_chunks(chunks, dek_scope=DekScope.WORK)
        elif self._tenant_service is not None:
            await self._tenant_service.upsert_shared_k1_chunks(clean_tid, chunks)

        return chunks, next_cursor

    async def query_permitted_wiki_chunks(
        self,
        tenant_id: str,
        *,
        user_dept: str,
        user_role: str,
        query_text: str,
        top_k: int = 5,
    ) -> list[KnowledgeChunkDto]:
        """Embed `query_text` and query Plane B1 K1 chunks with hard pre-ranking dept/role ACL isolation."""
        if self._tenant_service is None:
            raise RuntimeError("TenantOrgAndKnowledgePort is required to query shared K1 chunks.")
        clean_query = query_text.strip()
        query_vec_bytes: bytes | None = None
        if clean_query:
            vecs = await self._embedding_adapter.embed_texts([clean_query])
            if vecs:
                query_vec_bytes = np.asarray(vecs[0], dtype=np.float32).tobytes()
        return await self._tenant_service.query_permitted_k1_chunks(
            tenant_id.strip(),
            user_dept,
            user_role,
            query_vec_bytes,
            top_k,
        )

    async def _chunk_and_embed_pages(
        self,
        *,
        tenant_id: str,
        provider: ExternalProviderKey,
        pages: Sequence[NormalizedWikiPage],
        now_utc: datetime,
    ) -> list[KnowledgeChunkDto]:
        staged_specs: list[tuple[NormalizedWikiPage, int, str, bool]] = []
        for page in pages:
            page_chunks = chunk_wiki_text(page.body_text, max_tokens=self._max_chunk_tokens)
            if not page_chunks:
                continue
            is_stale_or_draft = is_wiki_page_stale_or_non_authoritative(
                title=page.title,
                status=page.status,
                labels=page.labels,
                doc_updated_at_utc=page.updated_at_utc,
                now_utc=now_utc,
                stale_days=self._stale_days,
            )
            for idx, c_text in enumerate(page_chunks):
                staged_specs.append((page, idx, c_text, is_stale_or_draft))

        if not staged_specs:
            return []

        texts_to_embed = [item[2] for item in staged_specs]
        vectors = await self._embedding_adapter.embed_texts(texts_to_embed)

        dtos: list[KnowledgeChunkDto] = []
        for (page, idx, c_text, is_stale_or_draft), vec_floats in zip(
            staged_specs, vectors, strict=True
        ):
            chunk_uuid = str(
                uuid.uuid5(
                    uuid.NAMESPACE_URL,
                    f"mo2-k1:{tenant_id}:{provider.value}:{page.external_doc_id}:{idx}",
                )
            )
            emb_bytes = np.asarray(vec_floats, dtype=np.float32).tobytes()
            dtos.append(
                KnowledgeChunkDto(
                    chunk_id=chunk_uuid,
                    tenant_id=tenant_id,
                    provider_key=provider,
                    external_doc_id=page.external_doc_id,
                    allowed_depts=page.allowed_depts,
                    allowed_roles=page.allowed_roles,
                    is_archived_or_draft=is_stale_or_draft,
                    doc_title=page.title,
                    doc_url=page.url,
                    chunk_text=c_text,
                    embedding_bytes=emb_bytes,
                    doc_updated_at_utc=page.updated_at_utc,
                    synced_at_utc=now_utc,
                )
            )
        return dtos

    # ========================================================================
    # 2. Provider-Specific Incremental Page Fetchers
    # ========================================================================

    async def _fetch_confluence_pages(
        self,
        base_url: str,
        token: str,
        cursor: str | None,
        now_utc: datetime,
    ) -> tuple[list[NormalizedWikiPage], str | None]:
        params: dict[str, str] = {"body-format": "storage"}
        if cursor and cursor.strip():
            params["cursor"] = cursor.strip()

        async def _call() -> httpx.Response:
            return await self._client().get(
                f"{base_url}/api/v2/pages",
                params=params,
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            )

        resp = await self._run_guarded(ExternalProviderKey.CONFLUENCE, _call)
        resp.raise_for_status()
        payload = resp.json()
        if not isinstance(payload, dict):
            return [], None

        raw_pages = payload.get("results", [])
        if not isinstance(raw_pages, list):
            return [], None

        pages: list[NormalizedWikiPage] = []
        for item in raw_pages:
            if not isinstance(item, Mapping):
                continue
            doc_id = str(item.get("id") or "").strip()
            if not doc_id:
                continue
            title = str(item.get("title") or f"Confluence Page {doc_id}").strip()
            status = str(item.get("status") or "current").strip()

            body_obj = _as_mapping(item.get("body"))
            storage_obj = _as_mapping(body_obj.get("storage"))
            raw_html = str(
                storage_obj.get("value") or item.get("body_html") or item.get("content") or ""
            )
            clean_text = _strip_wiki_markup_to_text(raw_html)

            labels_raw = item.get("labels")
            labels: list[str] = []
            if isinstance(labels_raw, Mapping) and isinstance(labels_raw.get("results"), list):
                labels = [
                    str(l_it.get("name", "")).strip()
                    for l_it in labels_raw["results"]
                    if isinstance(l_it, Mapping) and l_it.get("name")
                ]
            elif isinstance(labels_raw, list):
                labels = [
                    str(l_it.get("name") if isinstance(l_it, Mapping) else l_it).strip()
                    for l_it in labels_raw
                    if str(l_it.get("name") if isinstance(l_it, Mapping) else l_it).strip()
                ]

            restrictions = _as_mapping(item.get("restrictions"))
            depts = _normalize_acl_tuple(
                item.get("allowed_depts") or restrictions.get("allowed_depts")
            )
            roles = _normalize_acl_tuple(
                item.get("allowed_roles") or restrictions.get("allowed_roles")
            )

            ver_obj = _as_mapping(item.get("version"))
            updated_utc = _parse_page_updated_utc(
                ver_obj.get("createdAt")
                or ver_obj.get("when")
                or item.get("updated_at_utc")
                or item.get("lastModified"),
                now_utc,
            )
            links_obj = _as_mapping(item.get("_links"))
            webui = str(links_obj.get("webui") or f"/pages/{doc_id}")
            doc_url = (
                webui
                if webui.startswith(("http://", "https://"))
                else f"{base_url}{webui if webui.startswith('/') else '/' + webui}"
            )

            pages.append(
                NormalizedWikiPage(
                    external_doc_id=doc_id,
                    title=title,
                    url=doc_url,
                    body_text=clean_text,
                    status=status,
                    labels=tuple(labels),
                    allowed_depts=depts,
                    allowed_roles=roles,
                    updated_at_utc=updated_utc,
                )
            )

        next_cursor: str | None = None
        if isinstance(payload.get("next_cursor"), str) and payload["next_cursor"].strip():
            next_cursor = payload["next_cursor"].strip()
        elif isinstance(payload.get("_links"), Mapping) and payload["_links"].get("next"):
            next_link = str(payload["_links"]["next"])
            m_cur = re.search(r"[?&]cursor=([^&]+)", next_link)
            next_cursor = m_cur.group(1) if m_cur else next_link
        return pages, next_cursor

    async def _fetch_notion_pages(
        self,
        base_url: str,
        token: str,
        cursor: str | None,
        now_utc: datetime,
    ) -> tuple[list[NormalizedWikiPage], str | None]:
        req_body: dict[str, Any] = {
            "filter": {"property": "object", "value": "page"},
            "page_size": 50,
        }
        if cursor and cursor.strip():
            req_body["start_cursor"] = cursor.strip()

        async def _call() -> httpx.Response:
            return await self._client().post(
                f"{base_url}/search",
                headers={
                    "Authorization": f"Bearer {token}",
                    "Notion-Version": "2022-06-28",
                    "Content-Type": "application/json",
                },
                json=req_body,
            )

        resp = await self._run_guarded(ExternalProviderKey.NOTION, _call)
        resp.raise_for_status()
        payload = resp.json()
        if not isinstance(payload, dict):
            return [], None

        results = payload.get("results", [])
        if not isinstance(results, list):
            return [], None

        pages: list[NormalizedWikiPage] = []
        for item in results:
            if not isinstance(item, Mapping):
                continue
            doc_id = str(item.get("id") or "").strip()
            if not doc_id:
                continue

            props = _as_mapping(item.get("properties"))
            title = self._extract_notion_title(item, props) or f"Notion Page {doc_id}"
            status = "archived" if (bool(item.get("archived")) or bool(item.get("in_trash"))) else "current"
            status_prop = _as_mapping(props.get("Status") or props.get("status"))
            if status_prop:
                st_inner = _as_mapping(status_prop.get("status") or status_prop.get("select"))
                if st_inner.get("name"):
                    status = str(st_inner["name"]).strip()

            labels: list[str] = []
            tags_prop = _as_mapping(props.get("Tags") or props.get("tags"))
            tags_ms = _as_list(tags_prop.get("multi_select"))
            if tags_ms:
                labels = [
                    str(opt.get("name", "")).strip()
                    for opt in tags_ms
                    if isinstance(opt, Mapping) and opt.get("name")
                ]

            depts = _normalize_acl_tuple(
                item.get("allowed_depts") or self._extract_notion_multiselect(props, "Department")
            )
            roles = _normalize_acl_tuple(
                item.get("allowed_roles") or self._extract_notion_multiselect(props, "Role")
            )

            raw_text = str(item.get("plain_text") or item.get("content") or "").strip()
            if not raw_text and isinstance(item.get("blocks"), list):
                raw_text = self._extract_notion_blocks_text(item["blocks"])

            updated_utc = _parse_page_updated_utc(
                item.get("last_edited_time") or item.get("updated_at_utc"),
                now_utc,
            )
            doc_url = str(item.get("url") or f"https://www.notion.so/{doc_id.replace('-', '')}")

            pages.append(
                NormalizedWikiPage(
                    external_doc_id=doc_id,
                    title=title,
                    url=doc_url,
                    body_text=raw_text,
                    status=status,
                    labels=tuple(labels),
                    allowed_depts=depts,
                    allowed_roles=roles,
                    updated_at_utc=updated_utc,
                )
            )

        next_cur = (
            str(payload["next_cursor"]).strip()
            if bool(payload.get("has_more")) and isinstance(payload.get("next_cursor"), str)
            else None
        )
        return pages, next_cur

    async def _fetch_sharepoint_pages(
        self,
        base_url: str,
        token: str,
        cursor: str | None,
        now_utc: datetime,
    ) -> tuple[list[NormalizedWikiPage], str | None]:
        url = cursor.strip() if cursor and cursor.strip().startswith("http") else f"{base_url}/sites/root/pages"

        async def _call() -> httpx.Response:
            return await self._client().get(
                url,
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            )

        resp = await self._run_guarded(ExternalProviderKey.SHAREPOINT, _call)
        resp.raise_for_status()
        payload = resp.json()
        items = payload.get("value", []) if isinstance(payload, dict) else []
        pages: list[NormalizedWikiPage] = []
        for item in items:
            if not isinstance(item, Mapping):
                continue
            doc_id = str(item.get("id") or "").strip()
            if not doc_id:
                continue
            pub_state = item.get("publishingState")
            level = (
                str(pub_state.get("level", "published"))
                if isinstance(pub_state, Mapping)
                else str(item.get("status") or "published")
            )
            status = "draft" if level.lower() in {"draft", "checkedout"} else level
            raw_html = str(item.get("body_html") or item.get("description") or item.get("content") or "")
            pages.append(
                NormalizedWikiPage(
                    external_doc_id=doc_id,
                    title=str(item.get("title") or f"SharePoint Page {doc_id}"),
                    url=str(item.get("webUrl") or f"{base_url}/pages/{doc_id}"),
                    body_text=_strip_wiki_markup_to_text(raw_html),
                    status=status,
                    allowed_depts=_normalize_acl_tuple(item.get("allowed_depts")),
                    allowed_roles=_normalize_acl_tuple(item.get("allowed_roles")),
                    updated_at_utc=_parse_page_updated_utc(
                        item.get("lastModifiedDateTime"), now_utc
                    ),
                )
            )
        next_link = (
            str(payload["@odata.nextLink"])
            if isinstance(payload, dict) and payload.get("@odata.nextLink")
            else None
        )
        return pages, next_link

    async def _fetch_gdocs_wiki_pages(
        self,
        base_url: str,
        token: str,
        cursor: str | None,
        now_utc: datetime,
    ) -> tuple[list[NormalizedWikiPage], str | None]:
        params: dict[str, str] = {
            "q": "mimeType='application/vnd.google-apps.document' and trashed=false",
            "fields": "nextPageToken,files(id,name,modifiedTime,webViewLink,description)",
        }
        if cursor and cursor.strip():
            params["pageToken"] = cursor.strip()

        async def _call() -> httpx.Response:
            return await self._client().get(
                f"{base_url}/files",
                params=params,
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            )

        resp = await self._run_guarded(ExternalProviderKey.GOOGLE_DRIVE, _call)
        resp.raise_for_status()
        payload = resp.json()
        files = payload.get("files", []) if isinstance(payload, dict) else []
        pages: list[NormalizedWikiPage] = []
        for f_item in files:
            if not isinstance(f_item, Mapping):
                continue
            fid = str(f_item.get("id") or "").strip()
            if not fid:
                continue
            body_text = str(f_item.get("content") or f_item.get("description") or "").strip()
            if not body_text:

                async def _exp(target_fid: str = fid) -> httpx.Response:
                    return await self._client().get(
                        f"{base_url}/files/{target_fid}/export",
                        params={"mimeType": "text/plain"},
                        headers={"Authorization": f"Bearer {token}"},
                    )

                exp_resp = await self._run_guarded(ExternalProviderKey.GOOGLE_DRIVE, _exp)
                if exp_resp.status_code == 200:
                    body_text = exp_resp.content.decode("utf-8", errors="replace").strip()

            pages.append(
                NormalizedWikiPage(
                    external_doc_id=fid,
                    title=str(f_item.get("name") or f"Google Doc {fid}"),
                    url=str(
                        f_item.get("webViewLink") or f"https://docs.google.com/document/d/{fid}"
                    ),
                    body_text=body_text,
                    status=str(f_item.get("status") or "current"),
                    allowed_depts=_normalize_acl_tuple(f_item.get("allowed_depts")),
                    allowed_roles=_normalize_acl_tuple(f_item.get("allowed_roles")),
                    updated_at_utc=_parse_page_updated_utc(f_item.get("modifiedTime"), now_utc),
                )
            )
        next_tok = (
            str(payload["nextPageToken"]).strip()
            if isinstance(payload, dict) and isinstance(payload.get("nextPageToken"), str)
            else None
        )
        return pages, next_tok

    @staticmethod
    def _extract_notion_title(item: Mapping[str, Any], props: Mapping[str, Any]) -> str:
        if isinstance(item.get("title"), str) and str(item["title"]).strip():
            return str(item["title"]).strip()
        for prop_val in props.values():
            if isinstance(prop_val, Mapping) and isinstance(prop_val.get("title"), list):
                parts = [
                    str(rt.get("plain_text") or rt.get("text", {}).get("content", ""))
                    for rt in prop_val["title"]
                    if isinstance(rt, Mapping)
                ]
                joined = "".join(parts).strip()
                if joined:
                    return joined
        return ""

    @staticmethod
    def _extract_notion_multiselect(props: Mapping[str, Any], key: str) -> list[str] | None:
        prop = props.get(key) or props.get(key.lower())
        if isinstance(prop, Mapping) and isinstance(prop.get("multi_select"), list):
            vals = [
                str(opt.get("name", "")).strip()
                for opt in prop["multi_select"]
                if isinstance(opt, Mapping) and opt.get("name")
            ]
            return vals if vals else None
        return None

    @staticmethod
    def _extract_notion_blocks_text(blocks: Sequence[Any]) -> str:
        lines: list[str] = []
        for blk in blocks:
            if not isinstance(blk, Mapping):
                continue
            b_type = str(blk.get("type", ""))
            inner = blk.get(b_type)
            if isinstance(inner, Mapping) and isinstance(inner.get("rich_text"), list):
                txt = "".join(
                    str(rt.get("plain_text") or rt.get("text", {}).get("content", ""))
                    for rt in inner["rich_text"]
                    if isinstance(rt, Mapping)
                ).strip()
                if txt:
                    lines.append(txt)
            elif isinstance(blk.get("plain_text"), str) and blk["plain_text"].strip():
                lines.append(str(blk["plain_text"]).strip())
        return "\n".join(lines).strip()


KnowledgeWikiAdapter = KnowledgeWikiSyncAdapter

__all__ = [
    "MAX_WIKI_CHUNK_TOKENS",
    "DEFAULT_WIKI_BASE_URLS",
    "NormalizedWikiPage",
    "KnowledgeWikiPort",
    "KnowledgeWikiSyncAdapter",
    "KnowledgeWikiAdapter",
    "estimate_token_count",
    "chunk_wiki_text",
    "is_wiki_page_stale_or_non_authoritative",
]
