# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Project Management Tracker Adapter (`STEP_03B` § 2 — Implements `PmTrackerPort`).

Supports `Jira`, `Linear`, `Asana`, `ClickUp` (plus GitHub Issues webhook/REST payloads):
- Issue/ticket lookup & resolution under `3.5s` circuit breaker (`ExternalOAuthAndWebhookPort`)
  with graceful non-blocking fallback on `ConnectorCircuitOpenError`.
- Outbound `1-Tap` redacted ticket creation, comment append, and status transitions via
  `get_platform_outbox().enqueue(app_id="mail_organizer", target=provider.value, ...)`
  (`title_short <= 9` words, sanitized snippet, deterministic `mo2_pm_{provider}_{commitment_id}` idempotency)
  and encrypted `mo2_external_links` persistence.
- Bidirectional webhook delta sync (`parse_inbound_issue_webhook` & `apply_inbound_webhook_to_vault`):
  - `Done | Closed | Completed | Resolved` -> `ISSUE_COMPLETED` (`FULFILLED`, `resolved_by_channel = provider.upper()`)
  - `Blocked | Flagged` or `external_due_utc > linked_commitment.due_at_utc` -> `SLA_SLIP_OR_BLOCKED`
    (immediately promotes parent thread to `ACTION_QUEUE`).
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
from enum import StrEnum
import hashlib
import re
from typing import Any, Final

import httpx
from pydantic import BaseModel, ConfigDict
from sqlalchemy.orm import Session

from core_platform.app.outbox.queue import PlatformOutboxQueue, get_platform_outbox

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    CommitmentStatus,
    EventDirection,
    ExternalProviderKey,
    MaxCommitmentTitleWords,
    UiZone,
)
from mail_organizer_v1.contracts.envelopes import RawIngressEnvelope
from mail_organizer_v1.contracts.errors import ConnectorCircuitOpenError
from mail_organizer_v1.contracts.ports import (
    ExternalOAuthAndWebhookPort,
    PmTrackerPort,
    SovereignVaultPort,
    TenantOrgAndKnowledgePort,
)
from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys
from mail_organizer_v1.platform_ext.vault_pool import format_utc_iso, parse_utc_iso
from mail_organizer_v1.storage.repositories import AttachmentAndExtLinkRepo
from mail_organizer_v1.storage.vault_models import CommitmentModel, ThreadModel

DEFAULT_PM_BASE_URLS: Final[dict[ExternalProviderKey, str]] = {
    ExternalProviderKey.JIRA: "https://api.atlassian.com",
    ExternalProviderKey.LINEAR: "https://api.linear.app",
    ExternalProviderKey.ASANA: "https://app.asana.com/api/1.0",
    ExternalProviderKey.CLICKUP: "https://api.clickup.com/api/v2",
}

_COMPLETED_STATUS_TOKENS: Final[frozenset[str]] = frozenset(
    {"done", "closed", "completed", "resolved", "complete", "shipped"}
)
_BLOCKED_STATUS_TOKENS: Final[frozenset[str]] = frozenset(
    {"blocked", "flagged", "impediment", "on hold", "stalled", "stuck"}
)
_ISSUE_KEY_LIKE_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z][A-Za-z0-9_]*-\d+$|^\w+/\w+#\d+$")
_SECRET_REDACT_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)(bearer\s+[a-z0-9._\-~+/]+=*|api[_-]?key\s*[:=]\s*\S+|bcc\s*:.*$)",
    re.MULTILINE,
)


class PmDeltaClassification(StrEnum):
    """Canonical inbound PM webhook delta categories (`STEP_03B` § 2.2)."""

    ISSUE_COMPLETED = "ISSUE_COMPLETED"
    SLA_SLIP_OR_BLOCKED = "SLA_SLIP_OR_BLOCKED"
    STATUS_OR_ASSIGNEE_DELTA = "STATUS_OR_ASSIGNEE_DELTA"


class PmIssueSnapshot(BaseModel):
    """Normalized external PM tracker issue/ticket record."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    provider: ExternalProviderKey
    external_key: str
    external_url: str
    title: str
    status: str
    assignee_email: str | None = None
    assignee_name: str | None = None
    is_blocked_or_flagged: bool = False
    due_at_utc: datetime | None = None
    degraded_fallback: bool = False


class PmWebhookSyncResult(BaseModel):
    """Result of applying an inbound PM webhook delta to the encrypted user vault."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    envelope: RawIngressEnvelope
    classification: PmDeltaClassification
    updated_commitment_ids: tuple[str, ...] = ()
    promoted_thread_ids: tuple[str, ...] = ()


def sanitize_title_short(raw_title: str, max_words: int = MaxCommitmentTitleWords) -> str:
    """Clamp and sanitize exported commitment/issue title to `<= 9` words (`STEP_03B` § 2.1)."""
    cleaned = _SECRET_REDACT_RE.sub("", raw_title)
    words = [w for w in cleaned.strip().split() if w]
    if not words:
        return "Action item follow up"
    return " ".join(words[:max_words])


def sanitize_pm_context_snippet(raw_body: str, max_chars: int = 1200) -> str:
    """Strip quoted email history (`>`), `Bcc:` lines, and bearer secrets from exported context."""
    kept_lines: list[str] = []
    for line in raw_body.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith(">"):
            continue
        if stripped.lower().startswith("bcc:"):
            continue
        redacted = _SECRET_REDACT_RE.sub("[REDACTED]", stripped).strip()
        if redacted:
            kept_lines.append(redacted)
    joined = "\n".join(kept_lines).strip()
    return joined[:max_chars]


def _as_dict(val: object) -> dict[str, Any]:
    return dict(val) if isinstance(val, Mapping) else {}


def _as_list(val: object) -> list[Any]:
    return val if isinstance(val, list) else []


def _parse_optional_due_utc(raw_due: Any) -> datetime | None:
    if raw_due is None:
        return None
    if isinstance(raw_due, (int, float)):
        val = float(raw_due)
        # ClickUp uses millisecond timestamps
        if val > 1e11:
            val /= 1000.0
        return datetime.fromtimestamp(val, tz=timezone.utc)
    if isinstance(raw_due, str):
        cleaned = raw_due.strip()
        if not cleaned:
            return None
        if cleaned.isdigit():
            val_i = float(cleaned)
            if val_i > 1e11:
                val_i /= 1000.0
            return datetime.fromtimestamp(val_i, tz=timezone.utc)
        if len(cleaned) == 10 and cleaned[4] == "-" and cleaned[7] == "-":
            # Date-only string YYYY-MM-DD -> end-of-business 17:00 UTC
            try:
                dt_day = datetime.fromisoformat(f"{cleaned}T17:00:00+00:00")
                return dt_day.astimezone(timezone.utc)
            except ValueError:
                return None
        try:
            return parse_utc_iso(cleaned)
        except ValueError:
            return None
    return None


def _classify_pm_status_and_due(
    *,
    raw_status: str,
    is_blocked_or_flagged: bool,
    external_due_utc: datetime | None,
    linked_commitment_due_utc: datetime | None,
) -> PmDeltaClassification:
    norm_status = raw_status.strip().lower()
    if norm_status in _COMPLETED_STATUS_TOKENS:
        return PmDeltaClassification.ISSUE_COMPLETED

    due_slipped = (
        external_due_utc is not None
        and linked_commitment_due_utc is not None
        and external_due_utc > linked_commitment_due_utc
    )
    if (
        is_blocked_or_flagged
        or norm_status in _BLOCKED_STATUS_TOKENS
        or any(tok in norm_status for tok in ("blocked", "flagged", "impediment"))
        or due_slipped
    ):
        return PmDeltaClassification.SLA_SLIP_OR_BLOCKED

    return PmDeltaClassification.STATUS_OR_ASSIGNEE_DELTA


class PmTrackerAdapter:
    """Jira, Linear, Asana & ClickUp adapter implementing `PmTrackerPort` (`STEP_03B` § 2)."""

    def __init__(
        self,
        *,
        oauth_broker: ExternalOAuthAndWebhookPort | None = None,
        tenant_service: TenantOrgAndKnowledgePort | None = None,
        vault_pool: SovereignVaultPort | None = None,
        http_client: httpx.AsyncClient | None = None,
        outbox: PlatformOutboxQueue | None = None,
        clock: ClockPort | None = None,
        base_urls: Mapping[ExternalProviderKey, str] | None = None,
    ) -> None:
        self._oauth_broker = oauth_broker
        self._tenant_service = tenant_service
        self._vault_pool = vault_pool
        self._external_client = http_client
        self._shared_client: httpx.AsyncClient | None = None
        self._outbox = outbox
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._base_urls: dict[ExternalProviderKey, str] = {
            **DEFAULT_PM_BASE_URLS,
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

    def _outbox_queue(self) -> PlatformOutboxQueue:
        return self._outbox if self._outbox is not None else get_platform_outbox()

    async def _resolve_base_url(self, tenant_id: str, provider: ExternalProviderKey) -> str:
        if self._tenant_service is not None:
            cfg = await self._tenant_service.get_connector_config(tenant_id, provider)
            if cfg is not None and cfg.base_url and cfg.base_url.strip():
                return cfg.base_url.strip().rstrip("/")
        return self._base_urls.get(provider, f"https://api.{provider.value}.local").rstrip("/")

    async def _resolve_token(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
    ) -> str:
        if self._oauth_broker is None:
            raise PermissionError(f"No ExternalOAuthAndWebhookPort configured for '{provider.value}'.")
        return await self._oauth_broker.get_valid_access_token(
            tenant_id,
            user_id,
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
    # 1. Issue / Ticket Lookup (`Jira`, `Linear`, `Asana`, `ClickUp`, GitHub)
    # ========================================================================

    async def lookup_issue(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        issue_key: str,
    ) -> PmIssueSnapshot | None:
        """Resolve live ticket status/assignee/SLA with `3.5s` circuit breaker & vault fallback."""
        clean_tid = tenant_id.strip()
        clean_key = issue_key.strip()
        if not clean_key:
            raise ValueError("issue_key must not be empty.")

        try:
            token = await self._resolve_token(clean_tid, user_id, provider)
            base_url = await self._resolve_base_url(clean_tid, provider)

            if provider == ExternalProviderKey.LINEAR:
                snapshot = await self._lookup_linear_issue(base_url, token, clean_key)
            elif provider == ExternalProviderKey.ASANA:
                snapshot = await self._lookup_asana_task(base_url, token, clean_key)
            elif provider == ExternalProviderKey.CLICKUP:
                snapshot = await self._lookup_clickup_task(base_url, token, clean_key)
            elif "github" in base_url.lower() or "#" in clean_key:
                snapshot = await self._lookup_github_issue(base_url, token, provider, clean_key)
            else:
                snapshot = await self._lookup_jira_issue(base_url, token, clean_key)

            if snapshot is not None and self._vault_pool is not None:
                await self._sync_external_link_status(clean_tid, user_id, snapshot)
            return snapshot
        except (ConnectorCircuitOpenError, httpx.TimeoutException, httpx.TransportError, TimeoutError):
            return await self._fallback_cached_issue(clean_tid, user_id, provider, clean_key)

    async def _lookup_jira_issue(
        self,
        base_url: str,
        token: str,
        issue_key: str,
    ) -> PmIssueSnapshot | None:
        url = f"{base_url}/rest/api/3/issue/{issue_key}"

        async def _call() -> httpx.Response:
            return await self._client().get(
                url,
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            )

        resp = await self._run_guarded(ExternalProviderKey.JIRA, _call)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        body = resp.json()
        if not isinstance(body, dict):
            return None
        fields = _as_dict(body.get("fields"))
        status_obj = _as_dict(fields.get("status"))
        status_name = str(status_obj.get("name", "Open")).strip()
        assignee_obj = _as_dict(fields.get("assignee"))
        labels = _as_list(fields.get("labels"))
        flagged = bool(fields.get("flagged")) or any(
            str(lbl).strip().lower() in _BLOCKED_STATUS_TOKENS for lbl in labels
        )
        web_url = str(body.get("self") or f"{base_url}/browse/{issue_key}")
        return PmIssueSnapshot(
            provider=ExternalProviderKey.JIRA,
            external_key=str(body.get("key") or issue_key),
            external_url=web_url,
            title=str(fields.get("summary") or issue_key),
            status=status_name,
            assignee_email=(
                str(assignee_obj["emailAddress"]).strip().lower()
                if assignee_obj.get("emailAddress")
                else None
            ),
            assignee_name=(
                str(assignee_obj["displayName"]).strip()
                if assignee_obj.get("displayName")
                else None
            ),
            is_blocked_or_flagged=flagged,
            due_at_utc=_parse_optional_due_utc(fields.get("duedate")),
        )

    async def _lookup_linear_issue(
        self,
        base_url: str,
        token: str,
        issue_key: str,
    ) -> PmIssueSnapshot | None:
        url = f"{base_url}/graphql"
        gql = (
            "query IssueById($id: String!) { "
            "issue(id: $id) { identifier title url dueDate "
            "state { name type } assignee { email name } labels { nodes { name } } } }"
        )

        async def _call() -> httpx.Response:
            return await self._client().post(
                url,
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                json={"query": gql, "variables": {"id": issue_key}},
            )

        resp = await self._run_guarded(ExternalProviderKey.LINEAR, _call)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        body = resp.json()
        data_container = _as_dict(body.get("data")) if isinstance(body, dict) else {}
        issue = data_container.get("issue")
        if not isinstance(issue, dict):
            return None
        state_obj = _as_dict(issue.get("state"))
        assignee_obj = _as_dict(issue.get("assignee"))
        labels_container = _as_dict(issue.get("labels"))
        lbl_nodes = _as_list(labels_container.get("nodes"))
        flagged = any(
            isinstance(n, dict) and str(n.get("name", "")).strip().lower() in _BLOCKED_STATUS_TOKENS
            for n in lbl_nodes
        )
        ext_key = str(issue.get("identifier") or issue_key)
        return PmIssueSnapshot(
            provider=ExternalProviderKey.LINEAR,
            external_key=ext_key,
            external_url=str(issue.get("url") or f"https://linear.app/issue/{ext_key}"),
            title=str(issue.get("title") or ext_key),
            status=str(state_obj.get("name") or state_obj.get("type") or "Todo"),
            assignee_email=(
                str(assignee_obj["email"]).strip().lower() if assignee_obj.get("email") else None
            ),
            assignee_name=str(assignee_obj["name"]).strip() if assignee_obj.get("name") else None,
            is_blocked_or_flagged=flagged,
            due_at_utc=_parse_optional_due_utc(issue.get("dueDate")),
        )

    async def _lookup_asana_task(
        self,
        base_url: str,
        token: str,
        task_gid: str,
    ) -> PmIssueSnapshot | None:
        url = f"{base_url}/tasks/{task_gid}"

        async def _call() -> httpx.Response:
            return await self._client().get(
                url,
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            )

        resp = await self._run_guarded(ExternalProviderKey.ASANA, _call)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        raw = resp.json()
        raw_inner = raw.get("data") if isinstance(raw, dict) else None
        data = raw_inner if isinstance(raw_inner, dict) else raw
        if not isinstance(data, dict):
            return None
        completed = bool(data.get("completed"))
        status_str = "Completed" if completed else str(data.get("approval_status") or "In Progress")
        assignee = _as_dict(data.get("assignee"))
        return PmIssueSnapshot(
            provider=ExternalProviderKey.ASANA,
            external_key=str(data.get("gid") or task_gid),
            external_url=str(data.get("permalink_url") or f"https://app.asana.com/0/0/{task_gid}"),
            title=str(data.get("name") or task_gid),
            status=status_str,
            assignee_email=(
                str(assignee["email"]).strip().lower() if assignee.get("email") else None
            ),
            assignee_name=str(assignee["name"]).strip() if assignee.get("name") else None,
            is_blocked_or_flagged=status_str.strip().lower() in _BLOCKED_STATUS_TOKENS,
            due_at_utc=_parse_optional_due_utc(data.get("due_at") or data.get("due_on")),
        )

    async def _lookup_clickup_task(
        self,
        base_url: str,
        token: str,
        task_id: str,
    ) -> PmIssueSnapshot | None:
        url = f"{base_url}/task/{task_id}"

        async def _call() -> httpx.Response:
            return await self._client().get(
                url,
                headers={"Authorization": token, "Accept": "application/json"},
            )

        resp = await self._run_guarded(ExternalProviderKey.CLICKUP, _call)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        data = resp.json()
        if not isinstance(data, dict):
            return None
        status_obj = _as_dict(data.get("status"))
        assignees = _as_list(data.get("assignees"))
        first_assignee = _as_dict(assignees[0]) if assignees else {}
        status_str = str(status_obj.get("status") or "open")
        return PmIssueSnapshot(
            provider=ExternalProviderKey.CLICKUP,
            external_key=str(data.get("id") or task_id),
            external_url=str(data.get("url") or f"https://app.clickup.com/t/{task_id}"),
            title=str(data.get("name") or task_id),
            status=status_str,
            assignee_email=(
                str(first_assignee["email"]).strip().lower()
                if first_assignee.get("email")
                else None
            ),
            assignee_name=(
                str(first_assignee["username"]).strip()
                if first_assignee.get("username")
                else None
            ),
            is_blocked_or_flagged=status_str.strip().lower() in _BLOCKED_STATUS_TOKENS,
            due_at_utc=_parse_optional_due_utc(data.get("due_date")),
        )

    async def _lookup_github_issue(
        self,
        base_url: str,
        token: str,
        provider: ExternalProviderKey,
        issue_ref: str,
    ) -> PmIssueSnapshot | None:
        # Format: owner/repo#123 or 123 when base_url already points to /repos/owner/repo
        if "#" in issue_ref:
            repo_part, num_part = issue_ref.split("#", 1)
            url = f"{base_url}/repos/{repo_part.strip('/')}/issues/{num_part.strip()}"
        else:
            url = f"{base_url}/issues/{issue_ref.strip()}"

        async def _call() -> httpx.Response:
            return await self._client().get(
                url,
                headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"},
            )

        resp = await self._run_guarded(provider, _call)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        data = resp.json()
        if not isinstance(data, dict):
            return None
        labels = _as_list(data.get("labels"))
        flagged = any(
            (isinstance(lbl, dict) and str(lbl.get("name", "")).lower() in _BLOCKED_STATUS_TOKENS)
            or (isinstance(lbl, str) and lbl.lower() in _BLOCKED_STATUS_TOKENS)
            for lbl in labels
        )
        assignee = _as_dict(data.get("assignee"))
        return PmIssueSnapshot(
            provider=provider,
            external_key=issue_ref,
            external_url=str(data.get("html_url") or url),
            title=str(data.get("title") or issue_ref),
            status=str(data.get("state") or "open"),
            assignee_name=str(assignee["login"]) if assignee.get("login") else None,
            is_blocked_or_flagged=flagged,
        )

    async def _sync_external_link_status(
        self,
        tenant_id: str,
        user_id: int,
        snapshot: PmIssueSnapshot,
    ) -> None:
        if self._vault_pool is None:
            return
        async with self._vault_pool.acquire_user_session(tenant_id, user_id, write=True) as handle:
            session: Session = handle.session
            keys: UnlockedVaultKeys = getattr(handle, "keys")
            ext_repo = AttachmentAndExtLinkRepo(
                session, self._vault_pool, keys, clock=self._clock
            )
            existing_links = ext_repo.resolve_local_entities_for_external(
                snapshot.provider, snapshot.external_key
            )
            for link in existing_links:
                ext_repo.upsert_external_link(
                    local_entity_type=link.local_entity_type,
                    local_entity_id=link.local_entity_id,
                    provider_key=snapshot.provider,
                    external_key=snapshot.external_key,
                    external_url=snapshot.external_url,
                    external_status=snapshot.status,
                    last_synced_utc=self._clock.now_utc(),
                    link_id=link.link_id,
                )

    async def _fallback_cached_issue(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        issue_key: str,
    ) -> PmIssueSnapshot | None:
        if self._vault_pool is None:
            return None
        async with self._vault_pool.acquire_user_session(tenant_id, user_id, write=False) as handle:
            session: Session = handle.session
            keys: UnlockedVaultKeys = getattr(handle, "keys")
            ext_repo = AttachmentAndExtLinkRepo(
                session, self._vault_pool, keys, clock=self._clock
            )
            matches = ext_repo.resolve_local_entities_for_external(provider, issue_key)
            if not matches:
                return None
            first = matches[0]
            return PmIssueSnapshot(
                provider=provider,
                external_key=first.external_key,
                external_url=first.external_url,
                title=first.external_key,
                status=first.external_status or "UNKNOWN",
                degraded_fallback=True,
            )

    # ========================================================================
    # 2. Outbound `1-Tap` Redacted Export & Idempotent Outbox Queueing
    # ========================================================================

    async def create_or_comment_issue(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        project_or_issue_key: str,
        title: str,
        body: str,
        *,
        commitment_id: str | None = None,
        assignee_email: str | None = None,
        due_date_utc: datetime | None = None,
        target_status: str | None = None,
    ) -> dict[str, str]:
        """Sanitize & enqueue idempotent PM issue creation/comment/transition via `PlatformOutboxQueue`."""
        clean_tid = tenant_id.strip()
        clean_target_key = project_or_issue_key.strip()
        if not clean_tid or not clean_target_key:
            raise ValueError("tenant_id and project_or_issue_key must not be empty.")

        title_short = sanitize_title_short(title, max_words=MaxCommitmentTitleWords)
        sanitized_snippet = sanitize_pm_context_snippet(body)
        due_iso = format_utc_iso(due_date_utc) if due_date_utc is not None else None
        now_utc = self._clock.now_utc()

        is_existing_issue = bool(_ISSUE_KEY_LIKE_RE.match(clean_target_key))
        operation = (
            "TRANSITION_OR_COMMENT"
            if is_existing_issue or target_status is not None
            else "CREATE_ISSUE"
        )

        if commitment_id and commitment_id.strip():
            clean_cid = commitment_id.strip()
            if target_status and target_status.strip():
                norm_st = re.sub(r"[^a-z0-9]+", "_", target_status.strip().lower()).strip("_")
                item_id = f"mo2_pm_{provider.value}_{clean_cid}_{norm_st}"
            else:
                item_id = f"mo2_pm_{provider.value}_{clean_cid}"
        else:
            digest = hashlib.sha256(
                f"{clean_tid}|{user_id}|{provider.value}|{clean_target_key}|"
                f"{operation}|{title_short}|{sanitized_snippet}|{target_status or ''}".encode(
                    "utf-8"
                )
            ).hexdigest()[:20]
            item_id = f"mo2_pm_{provider.value}_{digest}"

        base_url = await self._resolve_base_url(clean_tid, provider)
        provisional_ext_key = (
            clean_target_key
            if is_existing_issue
            else f"{clean_target_key.upper()}-PENDING-{(commitment_id or item_id)[-6:]}"
        )
        provisional_url = f"{base_url}/browse/{provisional_ext_key}"

        outbox_payload: dict[str, Any] = {
            "tenant_id": clean_tid,
            "user_id": user_id,
            "provider": provider.value,
            "operation": operation,
            "project_or_issue_key": clean_target_key,
            "commitment_id": commitment_id,
            "title_short": title_short,
            "sanitized_context_snippet": sanitized_snippet,
            "assignee_email": assignee_email.strip().lower() if assignee_email else None,
            "due_date_iso": due_iso,
            "target_status": target_status.strip() if target_status else None,
            "queued_at_utc": format_utc_iso(now_utc),
        }

        enqueued_id = self._outbox_queue().enqueue(
            app_id="mail_organizer",
            target=provider.value,
            payload=outbox_payload,
            item_id=item_id,
        )

        if self._vault_pool is not None:
            async with self._vault_pool.acquire_user_session(
                clean_tid, user_id, write=True
            ) as handle:
                session: Session = handle.session
                keys: UnlockedVaultKeys = getattr(handle, "keys")
                ext_repo = AttachmentAndExtLinkRepo(
                    session, self._vault_pool, keys, clock=self._clock
                )
                ext_repo.upsert_external_link(
                    local_entity_type="COMMITMENT",
                    local_entity_id=(commitment_id.strip() if commitment_id else clean_target_key),
                    provider_key=provider,
                    external_key=provisional_ext_key,
                    external_url=provisional_url,
                    external_status=target_status.strip() if target_status else "QUEUED_OUTBOX",
                    last_synced_utc=now_utc,
                )

        return {
            "outbox_item_id": enqueued_id,
            "provider": provider.value,
            "operation": operation,
            "external_key": provisional_ext_key,
            "external_url": provisional_url,
            "title_short": title_short,
            "status": target_status.strip() if target_status else "QUEUED_OUTBOX",
        }

    async def transition_issue_status(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        issue_key: str,
        target_status: str,
        *,
        commitment_id: str | None = None,
        comment_body: str = "",
    ) -> dict[str, str]:
        """Idempotently enqueue an outbound issue status transition via `PlatformOutboxQueue`."""
        return await self.create_or_comment_issue(
            tenant_id=tenant_id,
            user_id=user_id,
            provider=provider,
            project_or_issue_key=issue_key,
            title=f"Transition {issue_key} to {target_status}",
            body=comment_body,
            commitment_id=commitment_id,
            target_status=target_status,
        )

    async def transmit_outbox_payload(self, payload: Mapping[str, Any]) -> dict[str, str]:
        """Execute deferred REST/GraphQL mutation when `OutboxSynchronizer` drains `PlatformOutboxQueue`."""
        tenant_id = str(payload["tenant_id"]).strip()
        user_id = int(payload["user_id"])
        provider = ExternalProviderKey(str(payload["provider"]))
        operation = str(payload.get("operation", "CREATE_ISSUE"))
        target_key = str(payload["project_or_issue_key"]).strip()
        title_short = sanitize_title_short(str(payload.get("title_short", "Action item")))
        snippet = str(payload.get("sanitized_context_snippet", ""))
        target_status = payload.get("target_status")
        due_iso = payload.get("due_date_iso")
        commitment_id = payload.get("commitment_id")

        token = await self._resolve_token(tenant_id, user_id, provider)
        base_url = await self._resolve_base_url(tenant_id, provider)

        if provider == ExternalProviderKey.LINEAR:
            ext_key, ext_url = await self._transmit_linear(
                base_url, token, operation, target_key, title_short, snippet, target_status
            )
        elif provider == ExternalProviderKey.ASANA:
            ext_key, ext_url = await self._transmit_asana(
                base_url, token, operation, target_key, title_short, snippet, due_iso
            )
        elif provider == ExternalProviderKey.CLICKUP:
            ext_key, ext_url = await self._transmit_clickup(
                base_url, token, operation, target_key, title_short, snippet, target_status
            )
        else:
            ext_key, ext_url = await self._transmit_jira(
                base_url, token, operation, target_key, title_short, snippet, target_status, due_iso
            )

        if self._vault_pool is not None:
            async with self._vault_pool.acquire_user_session(
                tenant_id, user_id, write=True
            ) as handle:
                session: Session = handle.session
                keys: UnlockedVaultKeys = getattr(handle, "keys")
                ext_repo = AttachmentAndExtLinkRepo(
                    session, self._vault_pool, keys, clock=self._clock
                )
                ext_repo.upsert_external_link(
                    local_entity_type="COMMITMENT",
                    local_entity_id=str(commitment_id or target_key),
                    provider_key=provider,
                    external_key=ext_key,
                    external_url=ext_url,
                    external_status=str(target_status or "OPEN"),
                    last_synced_utc=self._clock.now_utc(),
                )

        return {"external_key": ext_key, "external_url": ext_url, "provider": provider.value}

    async def _transmit_jira(
        self,
        base_url: str,
        token: str,
        operation: str,
        target_key: str,
        title_short: str,
        snippet: str,
        target_status: Any,
        due_iso: Any,
    ) -> tuple[str, str]:
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        if operation == "CREATE_ISSUE":
            fields: dict[str, Any] = {
                "project": {"key": target_key},
                "summary": title_short,
                "description": snippet,
                "issuetype": {"name": "Task"},
            }
            if isinstance(due_iso, str) and len(due_iso) >= 10:
                fields["duedate"] = due_iso[:10]

            async def _create() -> httpx.Response:
                return await self._client().post(
                    f"{base_url}/rest/api/3/issue",
                    headers=headers,
                    json={"fields": fields},
                )

            resp = await self._run_guarded(ExternalProviderKey.JIRA, _create)
            resp.raise_for_status()
            data = resp.json()
            created_key = str(data.get("key") or f"{target_key}-1")
            return created_key, f"{base_url}/browse/{created_key}"

        if snippet:

            async def _comment() -> httpx.Response:
                return await self._client().post(
                    f"{base_url}/rest/api/3/issue/{target_key}/comment",
                    headers=headers,
                    json={"body": snippet},
                )

            c_resp = await self._run_guarded(ExternalProviderKey.JIRA, _comment)
            c_resp.raise_for_status()

        if isinstance(target_status, str) and target_status.strip():

            async def _transition() -> httpx.Response:
                return await self._client().post(
                    f"{base_url}/rest/api/3/issue/{target_key}/transitions",
                    headers=headers,
                    json={"transition": {"name": target_status.strip()}},
                )

            t_resp = await self._run_guarded(ExternalProviderKey.JIRA, _transition)
            t_resp.raise_for_status()

        return target_key, f"{base_url}/browse/{target_key}"

    async def _transmit_linear(
        self,
        base_url: str,
        token: str,
        operation: str,
        target_key: str,
        title_short: str,
        snippet: str,
        target_status: Any,
    ) -> tuple[str, str]:
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        url = f"{base_url}/graphql"
        if operation == "CREATE_ISSUE":
            mutation = (
                "mutation CreateIssue($teamId: String!, $title: String!, $description: String) { "
                "issueCreate(input: { teamId: $teamId, title: $title, description: $description }) { "
                "success issue { identifier url } } }"
            )

            async def _create_lin() -> httpx.Response:
                return await self._client().post(
                    url,
                    headers=headers,
                    json={
                        "query": mutation,
                        "variables": {
                            "teamId": target_key,
                            "title": title_short,
                            "description": snippet,
                        },
                    },
                )

            resp = await self._run_guarded(ExternalProviderKey.LINEAR, _create_lin)
            resp.raise_for_status()
            body = resp.json()
            issue = (
                body.get("data", {}).get("issueCreate", {}).get("issue", {})
                if isinstance(body, dict)
                else {}
            )
            ident = str(issue.get("identifier") or f"{target_key}-1")
            i_url = str(issue.get("url") or f"https://linear.app/issue/{ident}")
            return ident, i_url

        mutation_upd = (
            "mutation CommentOrUpdate($issueId: String!, $body: String!, $state: String) { "
            "commentCreate(input: { issueId: $issueId, body: $body }) { success } }"
        )

        async def _upd_lin() -> httpx.Response:
            return await self._client().post(
                url,
                headers=headers,
                json={
                    "query": mutation_upd,
                    "variables": {
                        "issueId": target_key,
                        "body": snippet or f"Status -> {target_status}",
                        "state": target_status,
                    },
                },
            )

        resp_u = await self._run_guarded(ExternalProviderKey.LINEAR, _upd_lin)
        resp_u.raise_for_status()
        return target_key, f"https://linear.app/issue/{target_key}"

    async def _transmit_asana(
        self,
        base_url: str,
        token: str,
        operation: str,
        target_key: str,
        title_short: str,
        snippet: str,
        due_iso: Any,
    ) -> tuple[str, str]:
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        if operation == "CREATE_ISSUE":
            data_body: dict[str, Any] = {
                "projects": [target_key],
                "name": title_short,
                "notes": snippet,
            }
            if isinstance(due_iso, str) and len(due_iso) >= 10:
                data_body["due_on"] = due_iso[:10]

            async def _create_asana() -> httpx.Response:
                return await self._client().post(
                    f"{base_url}/tasks",
                    headers=headers,
                    json={"data": data_body},
                )

            resp = await self._run_guarded(ExternalProviderKey.ASANA, _create_asana)
            resp.raise_for_status()
            res_data = resp.json().get("data", {})
            gid = str(res_data.get("gid") or "asana-1")
            permalink = str(res_data.get("permalink_url") or f"https://app.asana.com/0/0/{gid}")
            return gid, permalink

        async def _story_asana() -> httpx.Response:
            return await self._client().post(
                f"{base_url}/tasks/{target_key}/stories",
                headers=headers,
                json={"data": {"text": snippet or title_short}},
            )

        s_resp = await self._run_guarded(ExternalProviderKey.ASANA, _story_asana)
        s_resp.raise_for_status()
        return target_key, f"https://app.asana.com/0/0/{target_key}"

    async def _transmit_clickup(
        self,
        base_url: str,
        token: str,
        operation: str,
        target_key: str,
        title_short: str,
        snippet: str,
        target_status: Any,
    ) -> tuple[str, str]:
        headers = {"Authorization": token, "Content-Type": "application/json"}
        if operation == "CREATE_ISSUE":

            async def _create_cu() -> httpx.Response:
                return await self._client().post(
                    f"{base_url}/list/{target_key}/task",
                    headers=headers,
                    json={"name": title_short, "description": snippet},
                )

            resp = await self._run_guarded(ExternalProviderKey.CLICKUP, _create_cu)
            resp.raise_for_status()
            data = resp.json()
            tid = str(data.get("id") or "cu-1")
            return tid, str(data.get("url") or f"https://app.clickup.com/t/{tid}")

        async def _upd_cu() -> httpx.Response:
            body: dict[str, Any] = {}
            if isinstance(target_status, str) and target_status.strip():
                body["status"] = target_status.strip()
            if snippet:
                body["description"] = snippet
            return await self._client().put(
                f"{base_url}/task/{target_key}",
                headers=headers,
                json=body,
            )

        u_resp = await self._run_guarded(ExternalProviderKey.CLICKUP, _upd_cu)
        u_resp.raise_for_status()
        return target_key, f"https://app.clickup.com/t/{target_key}"

    # ========================================================================
    # 3. Inbound Webhook Mapping & Bidirectional Vault Delta Sync
    # ========================================================================

    def parse_inbound_issue_webhook(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        payload: Mapping[str, Any],
        *,
        linked_commitment_due_utc: datetime | None = None,
    ) -> RawIngressEnvelope | None:
        """Map Jira/Linear/Asana/ClickUp/GitHub webhook payload into canonical `RawIngressEnvelope`."""
        extracted = self._extract_webhook_fields(provider, payload)
        if extracted is None:
            return None

        issue_key = extracted["issue_key"]
        title = extracted["title"]
        raw_status = extracted["status"]
        assignee_handle = extracted["assignee_handle"]
        actor_name = extracted["actor_name"]
        is_flagged = extracted["is_flagged"]
        external_due_utc = extracted["external_due_utc"]
        event_id = extracted["event_id"]

        effective_linked_due = (
            linked_commitment_due_utc
            if linked_commitment_due_utc is not None
            else _parse_optional_due_utc(payload.get("linked_commitment_due_utc"))
        )

        classification = _classify_pm_status_and_due(
            raw_status=raw_status,
            is_blocked_or_flagged=is_flagged,
            external_due_utc=external_due_utc,
            linked_commitment_due_utc=effective_linked_due,
        )

        headers_map: dict[str, str] = {
            "X-PM-Provider": provider.value,
            "X-PM-Issue-Key": issue_key,
            "X-PM-Status": raw_status,
            "X-PM-Delta-Classification": classification.value,
        }
        if assignee_handle:
            headers_map["X-PM-Assignee"] = assignee_handle
        if external_due_utc is not None:
            headers_map["X-PM-External-Due-Utc"] = format_utc_iso(external_due_utc)

        if classification == PmDeltaClassification.ISSUE_COMPLETED:
            headers_map["X-PM-Target-Commitment-Status"] = CommitmentStatus.FULFILLED.value
            headers_map["X-PM-Resolved-By-Channel"] = provider.value.upper()
        elif classification == PmDeltaClassification.SLA_SLIP_OR_BLOCKED:
            headers_map["X-PM-Target-Commitment-Status"] = CommitmentStatus.BLOCKED_BY_THEM.value
            headers_map["X-PM-Promote-Ui-Zone"] = UiZone.ACTION_QUEUE.value

        now_utc = self._clock.now_utc()
        occurred_utc = _parse_optional_due_utc(payload.get("timestamp") or payload.get("createdAt"))
        resolved_ts = occurred_utc if occurred_utc is not None else now_utc

        body_summary = (
            f"[{provider.value.upper()} {issue_key}] {title} -> status={raw_status} "
            f"({classification.value})"
        )
        return RawIngressEnvelope(
            tenant_id=tenant_id.strip(),
            user_id=user_id,
            channel=ChannelKind.EXTERNAL_APP,
            external_msg_id=event_id,
            external_thread_id=f"pm:{provider.value}:{issue_key}",
            direction=EventDirection.INBOUND,
            sender_handle=assignee_handle or f"webhook@{provider.value}.external",
            sender_display_name=actor_name or f"{provider.value.title()} Webhook",
            to_handles=(),
            cc_handles=(),
            bcc_detected=False,
            reply_to_handle=None,
            in_reply_to_msg_id=None,
            headers_map=headers_map,
            spf_dkim_status="WEBHOOK_VERIFIED",
            subject=f"[{issue_key}] {title}",
            body_text=body_summary,
            occurred_at_utc=resolved_ts,
        )

    async def apply_inbound_webhook_to_vault(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        payload: Mapping[str, Any],
    ) -> PmWebhookSyncResult | None:
        """Apply PM webhook delta directly to linked commitments and parent threads in `vault.db`."""
        extracted = self._extract_webhook_fields(provider, payload)
        if extracted is None:
            return None
        issue_key = str(extracted["issue_key"])

        if self._vault_pool is None:
            env = self.parse_inbound_issue_webhook(tenant_id, user_id, provider, payload)
            if env is None:
                return None
            cls_tag = PmDeltaClassification(env.headers_map["X-PM-Delta-Classification"])
            return PmWebhookSyncResult(envelope=env, classification=cls_tag)

        clean_tid = tenant_id.strip()
        now_utc = self._clock.now_utc()
        updated_cids: list[str] = []
        promoted_tids: list[str] = []
        earliest_linked_due: datetime | None = None

        async with self._vault_pool.acquire_user_session(clean_tid, user_id, write=True) as handle:
            session: Session = handle.session
            keys: UnlockedVaultKeys = getattr(handle, "keys")
            ext_repo = AttachmentAndExtLinkRepo(
                session, self._vault_pool, keys, clock=self._clock
            )
            links = ext_repo.resolve_local_entities_for_external(provider, issue_key)
            linked_commitments: list[CommitmentModel] = []
            for lnk in links:
                if lnk.local_entity_type == "COMMITMENT":
                    c_row = session.get(CommitmentModel, lnk.local_entity_id)
                    if c_row is not None:
                        linked_commitments.append(c_row)
                        if c_row.due_at_utc is not None:
                            c_due = parse_utc_iso(c_row.due_at_utc)
                            if earliest_linked_due is None or c_due < earliest_linked_due:
                                earliest_linked_due = c_due

            env = self.parse_inbound_issue_webhook(
                clean_tid,
                user_id,
                provider,
                payload,
                linked_commitment_due_utc=earliest_linked_due,
            )
            if env is None:
                return None

            cls_tag = PmDeltaClassification(env.headers_map["X-PM-Delta-Classification"])
            raw_status = env.headers_map["X-PM-Status"]

            for lnk in links:
                ext_repo.upsert_external_link(
                    local_entity_type=lnk.local_entity_type,
                    local_entity_id=lnk.local_entity_id,
                    provider_key=provider,
                    external_key=lnk.external_key,
                    external_url=lnk.external_url,
                    external_status=raw_status,
                    last_synced_utc=now_utc,
                    link_id=lnk.link_id,
                )

            for c_row in linked_commitments:
                if cls_tag == PmDeltaClassification.ISSUE_COMPLETED:
                    c_row.status = CommitmentStatus.FULFILLED.value
                    c_row.resolved_by_channel = provider.value.upper()
                    updated_cids.append(c_row.commitment_id)
                elif cls_tag == PmDeltaClassification.SLA_SLIP_OR_BLOCKED:
                    c_row.status = CommitmentStatus.BLOCKED_BY_THEM.value
                    updated_cids.append(c_row.commitment_id)
                    if c_row.thread_id:
                        thr = session.get(ThreadModel, c_row.thread_id)
                        if thr is not None and thr.ui_zone != UiZone.ACTION_QUEUE.value:
                            thr.ui_zone = UiZone.ACTION_QUEUE.value
                            thr.updated_at_utc = format_utc_iso(now_utc)
                            promoted_tids.append(thr.thread_id)
                        elif thr is not None:
                            promoted_tids.append(thr.thread_id)

            session.flush()

        return PmWebhookSyncResult(
            envelope=env,
            classification=cls_tag,
            updated_commitment_ids=tuple(dict.fromkeys(updated_cids)),
            promoted_thread_ids=tuple(dict.fromkeys(promoted_tids)),
        )

    def _extract_webhook_fields(
        self,
        provider: ExternalProviderKey,
        payload: Mapping[str, Any],
    ) -> dict[str, Any] | None:
        # 1. Jira / GitHub Issues `issue` object
        raw_issue = payload.get("issue")
        if isinstance(raw_issue, Mapping):
            issue = raw_issue
            fields = _as_dict(issue.get("fields"))
            if fields:
                issue_key = str(issue.get("key") or issue.get("id") or "").strip()
                if not issue_key:
                    return None
                status_obj = _as_dict(fields.get("status"))
                status_cat = _as_dict(status_obj.get("statusCategory"))
                raw_status = str(
                    status_obj.get("name") or status_cat.get("name") or "Open"
                ).strip()
                assignee_obj = _as_dict(fields.get("assignee"))
                labels = _as_list(fields.get("labels"))
                flagged = bool(fields.get("flagged")) or any(
                    str(lbl).strip().lower() in _BLOCKED_STATUS_TOKENS for lbl in labels
                )
                due_utc = _parse_optional_due_utc(fields.get("duedate"))
                ev_id = str(
                    payload.get("webhookEventId")
                    or f"jira:{issue_key}:{raw_status}:{payload.get('timestamp', '0')}"
                )
                return {
                    "issue_key": issue_key,
                    "title": str(fields.get("summary") or issue_key),
                    "status": raw_status,
                    "assignee_handle": str(assignee_obj.get("emailAddress") or "").strip().lower(),
                    "actor_name": str(assignee_obj.get("displayName") or ""),
                    "is_flagged": flagged,
                    "external_due_utc": due_utc,
                    "event_id": ev_id,
                }

            # GitHub Issues style payload["issue"] without Jira "fields"
            gh_num = issue.get("number") or issue.get("id")
            if gh_num is None:
                return None
            repo_obj = _as_dict(payload.get("repository"))
            repo_full = str(repo_obj.get("full_name", "")).strip()
            gh_key = f"{repo_full}#{gh_num}" if repo_full else f"GH-{gh_num}"
            gh_labels = _as_list(issue.get("labels"))
            gh_flagged = any(
                (isinstance(l_it, Mapping) and str(l_it.get("name", "")).lower() in _BLOCKED_STATUS_TOKENS)
                or (isinstance(l_it, str) and l_it.lower() in _BLOCKED_STATUS_TOKENS)
                for l_it in gh_labels
            )
            gh_state = str(issue.get("state") or "open").strip()
            gh_assignee = _as_dict(issue.get("assignee"))
            return {
                "issue_key": gh_key,
                "title": str(issue.get("title") or gh_key),
                "status": gh_state,
                "assignee_handle": str(gh_assignee.get("email") or gh_assignee.get("login") or ""),
                "actor_name": str(gh_assignee.get("login") or ""),
                "is_flagged": gh_flagged,
                "external_due_utc": _parse_optional_due_utc(issue.get("due_on")),
                "event_id": f"gh:{gh_key}:{gh_state}:{payload.get('action', 'updated')}",
            }

        # 2. Linear `data` object
        if provider == ExternalProviderKey.LINEAR or isinstance(payload.get("data"), Mapping):
            data = payload.get("data")
            if isinstance(data, Mapping):
                lin_key = str(data.get("identifier") or data.get("id") or "").strip()
                if not lin_key:
                    return None
                state_obj = _as_dict(data.get("state"))
                raw_status = str(
                    state_obj.get("name") or state_obj.get("type") or data.get("status") or "Todo"
                ).strip()
                assignee_obj = _as_dict(data.get("assignee"))
                labels = _as_list(data.get("labels"))
                flagged = bool(data.get("flagged")) or any(
                    (isinstance(x, Mapping) and str(x.get("name", "")).lower() in _BLOCKED_STATUS_TOKENS)
                    or (isinstance(x, str) and x.lower() in _BLOCKED_STATUS_TOKENS)
                    for x in labels
                )
                return {
                    "issue_key": lin_key,
                    "title": str(data.get("title") or data.get("name") or lin_key),
                    "status": raw_status,
                    "assignee_handle": str(assignee_obj.get("email") or "").strip().lower(),
                    "actor_name": str(assignee_obj.get("name") or ""),
                    "is_flagged": flagged,
                    "external_due_utc": _parse_optional_due_utc(
                        data.get("dueDate") or data.get("due_at") or data.get("due_on")
                    ),
                    "event_id": str(
                        payload.get("webhookId") or f"{provider.value}:{lin_key}:{raw_status}"
                    ),
                }

        # 3. Asana `task` or `events`
        if provider == ExternalProviderKey.ASANA:
            raw_task = payload.get("task")
            task: Mapping[str, Any] = raw_task if isinstance(raw_task, Mapping) else payload
            gid = str(task.get("gid") or task.get("id") or "").strip()
            if not gid:
                return None
            completed = bool(task.get("completed"))
            raw_status = "Completed" if completed else str(task.get("status") or "In Progress")
            return {
                "issue_key": gid,
                "title": str(task.get("name") or gid),
                "status": raw_status,
                "assignee_handle": str(task.get("assignee_email") or "").strip().lower(),
                "actor_name": str(task.get("assignee_name") or ""),
                "is_flagged": bool(task.get("blocked"))
                or raw_status.strip().lower() in _BLOCKED_STATUS_TOKENS,
                "external_due_utc": _parse_optional_due_utc(
                    task.get("due_at") or task.get("due_on")
                ),
                "event_id": f"asana:{gid}:{raw_status}",
            }

        # 4. ClickUp `task_id` + `history_items`
        if provider == ExternalProviderKey.CLICKUP or payload.get("task_id"):
            tid = str(payload.get("task_id") or "").strip()
            if not tid:
                return None
            raw_status = str(payload.get("status") or "open")
            due_raw: Any = payload.get("due_date")
            hist = payload.get("history_items")
            if isinstance(hist, list):
                for item in hist:
                    if isinstance(item, Mapping):
                        after = item.get("after")
                        if isinstance(after, Mapping) and after.get("status"):
                            raw_status = str(after["status"])
                        elif item.get("field") == "due_date" and after is not None:
                            due_raw = after
            return {
                "issue_key": tid,
                "title": str(payload.get("title") or payload.get("name") or tid),
                "status": raw_status,
                "assignee_handle": str(payload.get("assignee_email") or "").strip().lower(),
                "actor_name": "",
                "is_flagged": bool(payload.get("flagged"))
                or raw_status.strip().lower() in _BLOCKED_STATUS_TOKENS,
                "external_due_utc": _parse_optional_due_utc(due_raw),
                "event_id": str(payload.get("webhook_id") or f"clickup:{tid}:{raw_status}"),
            }

        return None


__all__ = [
    "DEFAULT_PM_BASE_URLS",
    "PmDeltaClassification",
    "PmIssueSnapshot",
    "PmWebhookSyncResult",
    "PmTrackerPort",
    "PmTrackerAdapter",
    "sanitize_title_short",
    "sanitize_pm_context_snippet",
]
