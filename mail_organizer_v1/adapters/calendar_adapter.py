# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Google Calendar Availability, Desktop Slot & Two-Party Notice Adapter (`STEP_03A` § 2).

Implements `CalendarProviderPort`:
- `get_busy_and_upcoming_windows(...)` + `evaluate_busy_state(...)` ->
  `(active_meeting, next_meeting_in_10m, continuous_busy_until_utc)`.
- `find_next_free_desktop_slot(...)` -> earliest `>= 30m` work-hour gap using
  `core_platform.app.common.timezone`.
- `inject_two_party_notice_if_enabled(...)` + `format_two_party_notice(...)` -> appends
  `"Note: AI meeting summary & commitment capture active"` under `TWO_PARTY_EXPLICIT_NOTICE`.
- `create_tentative_hold_slot(...)` -> creates tentative hold event with `get_platform_outbox()`
  resilience and OAuth health status tracking.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime, time as dt_time, timedelta, timezone
import hashlib
from typing import Any, Final
from zoneinfo import ZoneInfo

import httpx

from core_platform.app.common.timezone import IST_TZ, to_local_ist
from core_platform.app.outbox.queue import PlatformOutboxQueue, get_platform_outbox

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    DpdpConsentMode,
    ExternalProviderKey,
    OAuthHealthStatus,
)
from mail_organizer_v1.contracts.ports import CalendarProviderPort, ExternalOAuthAndWebhookPort

DEFAULT_CALENDAR_BASE_URL: Final[str] = "https://www.googleapis.com/calendar/v3"
DEFAULT_TWO_PARTY_NOTICE: Final[str] = "Note: AI meeting summary & commitment capture active"


def _parse_gcal_dt_utc(raw_dt_obj: Any, fallback_utc: datetime) -> datetime:
    if isinstance(raw_dt_obj, str):
        raw_str = raw_dt_obj.strip()
    elif isinstance(raw_dt_obj, Mapping):
        raw_str = str(raw_dt_obj.get("dateTime") or raw_dt_obj.get("date") or "").strip()
    else:
        return fallback_utc

    if not raw_str:
        return fallback_utc
    if len(raw_str) == 10 and raw_str[4] == "-" and raw_str[7] == "-":
        raw_str = f"{raw_str}T00:00:00+00:00"
    try:
        dt_val = datetime.fromisoformat(raw_str.replace("Z", "+00:00"))
        if dt_val.tzinfo is None or dt_val.utcoffset() is None:
            return dt_val.replace(tzinfo=timezone.utc)
        return dt_val.astimezone(timezone.utc)
    except ValueError:
        return fallback_utc


def _resolve_local_tz(tz_name: str) -> timezone | ZoneInfo:
    ist_fallback: timezone = IST_TZ
    cleaned = tz_name.strip()
    if not cleaned or cleaned in {"Asia/Kolkata", "Asia/Calcutta", "IST"}:
        return ist_fallback
    try:
        return ZoneInfo(cleaned)
    except Exception:
        return ist_fallback


def format_two_party_notice(
    description: str,
    dpdp_mode: DpdpConsentMode,
    notice_text: str = DEFAULT_TWO_PARTY_NOTICE,
) -> str:
    """Append explicit two-party capture notice idempotently (`STEP_03A` § 2.3)."""
    base = description.strip()
    if dpdp_mode != DpdpConsentMode.TWO_PARTY_EXPLICIT_NOTICE:
        return base
    clean_notice = notice_text.strip() or DEFAULT_TWO_PARTY_NOTICE
    if clean_notice in base:
        return base
    if not base:
        return clean_notice
    return f"{base}\n\n{clean_notice}"


def _merge_busy_intervals(
    intervals: Sequence[tuple[datetime, datetime]],
) -> list[tuple[datetime, datetime]]:
    valid = sorted(
        ((s.astimezone(timezone.utc), e.astimezone(timezone.utc)) for s, e in intervals if e > s),
        key=lambda pair: pair[0],
    )
    merged: list[tuple[datetime, datetime]] = []
    for start_u, end_u in valid:
        if not merged or start_u > merged[-1][1]:
            merged.append((start_u, end_u))
        else:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end_u))
    return merged


class GoogleCalendarAdapter:
    """Google Calendar availability, free-slot & DPDP notice adapter (`STEP_03A` § 2)."""

    def __init__(
        self,
        *,
        base_url: str = DEFAULT_CALENDAR_BASE_URL,
        http_client: httpx.AsyncClient | None = None,
        oauth_broker: ExternalOAuthAndWebhookPort | None = None,
        token_refresher: Callable[[str, int], Awaitable[str]] | None = None,
        core_token_provider: Callable[[str, int, bool], Awaitable[str | None]] | None = None,
        outbox: PlatformOutboxQueue | None = None,
        clock: ClockPort | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._external_client = http_client
        self._shared_client: httpx.AsyncClient | None = None
        self._oauth_broker = oauth_broker
        self._token_refresher = token_refresher
        self._core_token_provider = core_token_provider
        self._outbox = outbox
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._tokens: dict[tuple[str, int], str] = {}
        self._oauth_status: dict[tuple[str, int], OAuthHealthStatus] = {}

    def _client(self) -> httpx.AsyncClient:
        if self._external_client is not None:
            return self._external_client
        if self._shared_client is None:
            self._shared_client = httpx.AsyncClient(timeout=10.0)
        return self._shared_client

    async def aclose(self) -> None:
        if self._shared_client is not None:
            await self._shared_client.aclose()
            self._shared_client = None

    def _outbox_queue(self) -> PlatformOutboxQueue:
        return self._outbox if self._outbox is not None else get_platform_outbox()

    def register_user_oauth(self, tenant_id: str, user_id: int, access_token: str) -> None:
        key = (tenant_id.strip(), user_id)
        self._tokens[key] = access_token.strip()
        self._oauth_status[key] = (
            OAuthHealthStatus.LINKED if access_token.strip() else OAuthHealthStatus.UNLINKED
        )

    def get_oauth_status(self, tenant_id: str, user_id: int) -> OAuthHealthStatus:
        return self._oauth_status.get((tenant_id.strip(), user_id), OAuthHealthStatus.UNLINKED)

    async def _resolve_token(
        self,
        tenant_id: str,
        user_id: int,
        explicit_token: str | None = None,
    ) -> str:
        if explicit_token is not None and explicit_token.strip():
            return explicit_token.strip()
        key = (tenant_id.strip(), user_id)
        if key in self._tokens and self._tokens[key]:
            return self._tokens[key]
        if self._core_token_provider is not None:
            core_tok = await self._core_token_provider(tenant_id.strip(), user_id, False)
            if core_tok and core_tok.strip():
                self._oauth_status[key] = OAuthHealthStatus.LINKED
                return core_tok.strip()
        if self._oauth_broker is not None:
            tok = await self._oauth_broker.get_valid_access_token(
                tenant_id,
                user_id,
                ExternalProviderKey.GOOGLE_CALENDAR,
                self._clock.now_utc(),
            )
            self.register_user_oauth(tenant_id, user_id, tok)
            return tok
        self._oauth_status[key] = OAuthHealthStatus.UNLINKED
        raise PermissionError(f"No Calendar OAuth token linked for ({tenant_id}, {user_id}).")

    async def _request_calendar(
        self,
        method: str,
        path: str,
        *,
        tenant_id: str,
        user_id: int,
        access_token: str | None = None,
        params: Mapping[str, Any] | None = None,
        json_body: Mapping[str, Any] | None = None,
    ) -> httpx.Response:
        token = await self._resolve_token(tenant_id, user_id, access_token)
        url = f"{self._base_url}/{path.lstrip('/')}"
        resp = await self._client().request(
            method,
            url,
            headers={"Authorization": f"Bearer {token}"},
            params=params,
            json=json_body,
        )
        key = (tenant_id.strip(), user_id)
        if resp.status_code == 401:
            self._oauth_status[key] = OAuthHealthStatus.TOKEN_EXPIRED
            if self._core_token_provider is not None and key not in self._tokens:
                try:
                    fresh_core = await self._core_token_provider(tenant_id.strip(), user_id, True)
                    if fresh_core and fresh_core.strip():
                        self._oauth_status[key] = OAuthHealthStatus.LINKED
                        return await self._client().request(
                            method,
                            url,
                            headers={"Authorization": f"Bearer {fresh_core.strip()}"},
                            params=params,
                            json=json_body,
                        )
                except Exception as exc:
                    self._oauth_status[key] = OAuthHealthStatus.REAUTH_REQUIRED
                    raise PermissionError("Calendar OAuth refresh failed (`REAUTH_REQUIRED`).") from exc
            if self._token_refresher is not None:
                try:
                    fresh = (await self._token_refresher(tenant_id.strip(), user_id)).strip()
                    if fresh:
                        self._tokens[key] = fresh
                        self._oauth_status[key] = OAuthHealthStatus.LINKED
                        return await self._client().request(
                            method,
                            url,
                            headers={"Authorization": f"Bearer {fresh}"},
                            params=params,
                            json=json_body,
                        )
                except Exception as exc:
                    self._oauth_status[key] = OAuthHealthStatus.REAUTH_REQUIRED
                    raise PermissionError("Calendar OAuth refresh failed (`REAUTH_REQUIRED`).") from exc
            self._oauth_status[key] = OAuthHealthStatus.REAUTH_REQUIRED
            raise PermissionError("Calendar OAuth token expired or revoked (`REAUTH_REQUIRED`).")
        if resp.is_success:
            self._oauth_status[key] = OAuthHealthStatus.LINKED
        return resp

    async def get_busy_and_upcoming_windows(
        self,
        tenant_id: str,
        user_id: int,
        start_utc: datetime,
        end_utc: datetime,
        *,
        access_token: str | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch busy & upcoming calendar events with organizer/attendee metadata."""
        s_utc = start_utc.astimezone(timezone.utc)
        e_utc = end_utc.astimezone(timezone.utc)
        resp = await self._request_calendar(
            "GET",
            "/calendars/primary/events",
            tenant_id=tenant_id,
            user_id=user_id,
            access_token=access_token,
            params={
                "timeMin": s_utc.isoformat().replace("+00:00", "Z"),
                "timeMax": e_utc.isoformat().replace("+00:00", "Z"),
                "singleEvents": "true",
                "orderBy": "startTime",
            },
        )
        resp.raise_for_status()
        body = resp.json()
        items = body.get("items", []) if isinstance(body, dict) else []

        windows: list[dict[str, Any]] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            status = str(item.get("status", "confirmed")).strip().lower()
            if status == "cancelled":
                continue
            transparency = str(item.get("transparency", "opaque")).strip().lower()
            if transparency == "transparent":
                continue

            ev_start = _parse_gcal_dt_utc(item.get("start"), s_utc)
            ev_end = _parse_gcal_dt_utc(item.get("end"), e_utc)
            if ev_end <= ev_start:
                continue

            raw_org = item.get("organizer")
            organizer_obj: dict[str, Any] = raw_org if isinstance(raw_org, dict) else {}
            organizer_email = str(organizer_obj.get("email", "")).strip().lower()

            attendees: list[dict[str, str]] = []
            raw_attendees = item.get("attendees")
            declined_self = False
            if isinstance(raw_attendees, list):
                for att in raw_attendees:
                    if isinstance(att, dict):
                        att_email = str(att.get("email", "")).strip().lower()
                        resp_status = str(att.get("responseStatus", "needsAction")).strip()
                        if bool(att.get("self")) and resp_status == "declined":
                            declined_self = True
                        if att_email:
                            attendees.append(
                                {
                                    "email": att_email,
                                    "display_name": str(att.get("displayName", "")).strip(),
                                    "response_status": resp_status,
                                }
                            )
            if declined_self:
                continue

            windows.append(
                {
                    "event_id": str(item.get("id", "")).strip(),
                    "summary": str(item.get("summary", "")).strip(),
                    "description": str(item.get("description", "")).strip(),
                    "status": status,
                    "organizer_email": organizer_email,
                    "attendees": attendees,
                    "start_utc": ev_start,
                    "end_utc": ev_end,
                    "local_ist_label": to_local_ist(ev_start),
                }
            )
        return windows

    async def evaluate_busy_state(
        self,
        tenant_id: str,
        user_id: int,
        now_utc: datetime,
        horizon_hours: int = 12,
        *,
        access_token: str | None = None,
    ) -> tuple[bool, bool, datetime | None]:
        """Return `(active_meeting, next_meeting_in_10m, continuous_busy_until_utc)` (`STEP_03A` § 2.1)."""
        ref = now_utc.astimezone(timezone.utc)
        horizon_end = ref + timedelta(hours=max(1, horizon_hours))
        windows = await self.get_busy_and_upcoming_windows(
            tenant_id, user_id, ref, horizon_end, access_token=access_token
        )
        intervals = [(w["start_utc"], w["end_utc"]) for w in windows]
        merged = _merge_busy_intervals(intervals)

        active_meeting = any(s <= ref < e for s, e in merged)
        next_in_10m = any(ref < s <= ref + timedelta(minutes=10) for s, _ in merged)

        continuous_until: datetime | None = None
        cursor = ref
        for s, e in merged:
            if s <= cursor + timedelta(minutes=5) and e > cursor:
                cursor = e
                continuous_until = e
            elif s > cursor + timedelta(minutes=5):
                break

        return active_meeting, next_in_10m, continuous_until

    async def find_next_free_desktop_slot(
        self,
        tenant_id: str,
        user_id: int,
        after_utc: datetime,
        duration_minutes: int = 30,
        *,
        local_tz_name: str = "Asia/Kolkata",
        work_start_hour: int = 9,
        work_end_hour: int = 18,
        access_token: str | None = None,
    ) -> datetime:
        """Find earliest `>= duration_minutes` work-hour desktop slot (`STEP_03A` § 2.2)."""
        req_dur = timedelta(minutes=max(5, duration_minutes))
        start_search = after_utc.astimezone(timezone.utc)
        horizon_end = start_search + timedelta(days=7)
        windows = await self.get_busy_and_upcoming_windows(
            tenant_id, user_id, start_search, horizon_end, access_token=access_token
        )
        merged_busy = _merge_busy_intervals([(w["start_utc"], w["end_utc"]) for w in windows])
        tz_obj = _resolve_local_tz(local_tz_name)

        candidate_local = start_search.astimezone(tz_obj)
        # Round up to clean minute boundary
        if candidate_local.second > 0 or candidate_local.microsecond > 0:
            candidate_local = candidate_local.replace(second=0, microsecond=0) + timedelta(minutes=1)

        for _ in range(14):
            while candidate_local.weekday() >= 5:
                next_day = candidate_local.date() + timedelta(days=1)
                candidate_local = datetime.combine(
                    next_day, dt_time(work_start_hour, 0), tzinfo=tz_obj
                )

            day_start = datetime.combine(
                candidate_local.date(), dt_time(work_start_hour, 0), tzinfo=tz_obj
            )
            day_end = datetime.combine(
                candidate_local.date(), dt_time(work_end_hour, 0), tzinfo=tz_obj
            )

            if candidate_local < day_start:
                candidate_local = day_start
            if candidate_local + req_dur > day_end:
                next_day = candidate_local.date() + timedelta(days=1)
                candidate_local = datetime.combine(
                    next_day, dt_time(work_start_hour, 0), tzinfo=tz_obj
                )
                continue

            cand_start_u = candidate_local.astimezone(timezone.utc)
            cand_end_u = cand_start_u + req_dur

            collision_end: datetime | None = None
            for b_start, b_end in merged_busy:
                if b_start < cand_end_u and b_end > cand_start_u:
                    collision_end = b_end
                    break

            if collision_end is None:
                return cand_start_u

            candidate_local = collision_end.astimezone(tz_obj)

        return candidate_local.astimezone(timezone.utc)

    async def inject_two_party_notice_if_enabled(
        self,
        tenant_id: str,
        user_id: int,
        event_id: str,
        notice_text: str = DEFAULT_TWO_PARTY_NOTICE,
        *,
        dpdp_mode: DpdpConsentMode = DpdpConsentMode.TWO_PARTY_EXPLICIT_NOTICE,
        access_token: str | None = None,
    ) -> bool:
        """Append two-party notice onto calendar event when `TWO_PARTY_EXPLICIT_NOTICE`."""
        if dpdp_mode != DpdpConsentMode.TWO_PARTY_EXPLICIT_NOTICE:
            return False

        clean_eid = event_id.strip()
        get_resp = await self._request_calendar(
            "GET",
            f"/calendars/primary/events/{clean_eid}",
            tenant_id=tenant_id,
            user_id=user_id,
            access_token=access_token,
        )
        if get_resp.status_code == 404:
            return False
        get_resp.raise_for_status()
        ev_json = get_resp.json()
        existing_desc = (
            str(ev_json.get("description", "")) if isinstance(ev_json, dict) else ""
        )
        updated_desc = format_two_party_notice(existing_desc, dpdp_mode, notice_text)
        if updated_desc == existing_desc.strip() and (notice_text.strip() in existing_desc):
            return True

        patch_body = {"description": updated_desc}
        try:
            patch_resp = await self._request_calendar(
                "PATCH",
                f"/calendars/primary/events/{clean_eid}",
                tenant_id=tenant_id,
                user_id=user_id,
                access_token=access_token,
                json_body=patch_body,
            )
            if patch_resp.status_code == 429 or patch_resp.status_code >= 500:
                self._outbox_queue().enqueue(
                    app_id="mail_organizer",
                    target="google_calendar",
                    payload={
                        "operation": "patch_event_notice",
                        "tenant_id": tenant_id,
                        "user_id": user_id,
                        "event_id": clean_eid,
                        "body": patch_body,
                    },
                )
                return True
            patch_resp.raise_for_status()
            return True
        except httpx.TransportError:
            self._outbox_queue().enqueue(
                app_id="mail_organizer",
                target="google_calendar",
                payload={
                    "operation": "patch_event_notice",
                    "tenant_id": tenant_id,
                    "user_id": user_id,
                    "event_id": clean_eid,
                    "body": patch_body,
                },
            )
            return True

    async def create_tentative_hold_slot(
        self,
        tenant_id: str,
        user_id: int,
        start_utc: datetime,
        end_utc: datetime,
        summary: str,
        *,
        attendees: Sequence[str] = (),
        description: str = "",
        dpdp_mode: DpdpConsentMode = DpdpConsentMode.ALL_PARTY_CONSENT,
        access_token: str | None = None,
    ) -> str:
        """Create a tentative/hold calendar slot via API or stage into `PlatformOutboxQueue`."""
        s_utc = start_utc.astimezone(timezone.utc)
        e_utc = end_utc.astimezone(timezone.utc)
        final_desc = format_two_party_notice(description, dpdp_mode)
        event_payload: dict[str, Any] = {
            "summary": summary.strip(),
            "description": final_desc,
            "status": "tentative",
            "transparency": "opaque",
            "start": {"dateTime": s_utc.isoformat().replace("+00:00", "Z")},
            "end": {"dateTime": e_utc.isoformat().replace("+00:00", "Z")},
        }
        if attendees:
            event_payload["attendees"] = [
                {"email": a.strip().lower()} for a in attendees if a.strip()
            ]

        item_seed = hashlib.sha256(
            f"gcal|{tenant_id}|{user_id}|{s_utc.isoformat()}|{summary}".encode("utf-8")
        ).hexdigest()[:32]

        try:
            resp = await self._request_calendar(
                "POST",
                "/calendars/primary/events",
                tenant_id=tenant_id,
                user_id=user_id,
                access_token=access_token,
                json_body=event_payload,
            )
            if resp.status_code == 429 or resp.status_code >= 500:
                queued = self._outbox_queue().enqueue(
                    app_id="mail_organizer",
                    target="google_calendar",
                    payload={
                        "operation": "create_tentative_hold",
                        "tenant_id": tenant_id,
                        "user_id": user_id,
                        "body": event_payload,
                    },
                    item_id=item_seed,
                )
                return f"OUTBOX:{queued}"
            resp.raise_for_status()
            data = resp.json()
            return str(data.get("id", "cal-hold-created")) if isinstance(data, dict) else "cal-hold-created"
        except httpx.TransportError:
            queued = self._outbox_queue().enqueue(
                app_id="mail_organizer",
                target="google_calendar",
                payload={
                    "operation": "create_tentative_hold",
                    "tenant_id": tenant_id,
                    "user_id": user_id,
                    "body": event_payload,
                },
                item_id=item_seed,
            )
            return f"OUTBOX:{queued}"


CalendarAdapter = GoogleCalendarAdapter

__all__ = [
    "DEFAULT_CALENDAR_BASE_URL",
    "DEFAULT_TWO_PARTY_NOTICE",
    "GoogleCalendarAdapter",
    "CalendarAdapter",
    "CalendarProviderPort",
    "format_two_party_notice",
]
