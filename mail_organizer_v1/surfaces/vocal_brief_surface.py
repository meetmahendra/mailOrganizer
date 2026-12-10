# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Modality-2 Hands-Free Elvis Vocal Briefing FSM & WebSocket Streaming Surface (`STEP_05A` § 3 `PROC-U03`).

Routes:
- `GET /mail/voice-brief/{token}` — Verifies signed JWT (`HTTP 403` on expired/tampered), builds one of the
  four canonical episode types (`MORNING_COMMUTE_3M`, `WEEKLY_COMMITMENT_RADAR`, `PRE_MEETING_90S`,
  `ADHOC_CATCHUP`), and renders `vocal_brief.html` via `build_templates()`.
- `WS  /mail/voice-brief/{token}/stream` — 5-state streaming automaton:
  `OPENER_12S -> ITEM_READ_FIRST --(VAD < 500ms stop)--> BARGE_IN_CAPTURE -> MANDATORY_READBACK -> COMMIT_DISPATCH`.

Hard Safety Invariants:
- `< 500ms` VAD barge-in halt (`barge_in_ack_ms < 500.0`, halts TTS chunk emission immediately).
- Zero-disk RAM-only audio buffering (`bytearray` unconditionally zero-wiped via `zero_ram_audio_buffer` in `finally:`).
- `PROC-N02` spoken self-correction retraction (`strip_self_corrections`) before staging any draft/chips.
- **ZERO direct bypass from `BARGE_IN_CAPTURE` (or `ITEM_READ_FIRST` / `OPENER_12S`) to `COMMIT_DISPATCH`**:
  every spoken reply MUST pass through `MANDATORY_READBACK` and receive explicit confirmation with matching
  `readback_nonce` before `STAGE_NATIVE_DRAFT` or `SEND_30S_UNDO` executes.
"""

from __future__ import annotations

import base64
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import StrEnum
import hashlib
import json
from pathlib import Path
import re
import secrets
import time
from typing import Any, Final
import uuid

from fastapi import APIRouter, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
import jwt
from pydantic import BaseModel, ConfigDict

from core_platform.app.auth.jwt_utils import get_token_blacklist
from core_platform.app.config import settings

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    CommitmentDirection,
    CommitmentStatus,
    ComplexityMode,
    DpdpConsentMode,
    DraftDispatchMode,
    DraftMode,
    UiZone,
    UrgencyTier,
    VocalEpisodeKind,
)
from mail_organizer_v1.contracts.envelopes import CommitmentDto, StagedDraftDto
from mail_organizer_v1.contracts.errors import (
    MailOrganizerError,
    MissingApprovalSignatureError,
)
from mail_organizer_v1.contracts.ports import EphemeralAudioPort
from mail_organizer_v1.contracts.privacy import ConsentProofEnvelope
from mail_organizer_v1.normalizers.spoken_normalizer import (
    normalize_spoken_transcript,
    strip_self_corrections,
)
from mail_organizer_v1.platform_ext.media_and_embedding_bridge import (
    override_gemini_thinking_level,
    zero_ram_audio_buffer,
)
from mail_organizer_v1.storage.repositories import (
    CommitmentAndOccasionRepo,
    ThreadAndEventRepo,
    canonicalize_handle,
)
from mail_organizer_v1.surfaces.mobile_card_routes import (
    LIVE_QUEUE_HEAD_SENTINEL,
    MobileCardSurfaceService,
    VerifiedCardTokenClaims,
    _derive_clean_sender_display,
    _truncate_word_safe,
    build_mail_organizer_templates,
    build_whatsapp_chat_deep_link,
    build_whatsapp_refresh_deep_link,
    has_promised_attachment_cue,
    lookup_durable_short_ticket,
    persist_durable_short_ticket,
    sanitize_executive_prose,
)

TEMPLATES_DIR: Final[Path] = Path(__file__).resolve().parent / "templates"
VOCAL_JWT_PURPOSE: Final[str] = "mo2_vocal_brief"
DEFAULT_VOCAL_TOKEN_TTL_SECONDS: Final[int] = 86_400
MAX_VAD_BARGE_IN_ACK_MS: Final[float] = 500.0
MAX_RAM_AUDIO_BUFFER_BYTES: Final[int] = 10 * 1024 * 1024
MAX_CACHED_VOCAL_SESSIONS: Final[int] = 128
MAX_SHORT_VOCAL_TICKETS: Final[int] = 2_048
_SHORT_VOCAL_TICKET_REGISTRY: dict[str, tuple[str, int]] = {}


def register_short_vocal_ticket(
    jwt_token: str,
    *,
    now_utc: datetime,
    ttl_seconds: int = DEFAULT_VOCAL_TOKEN_TTL_SECONDS,
) -> str:
    """Register a mobile-WhatsApp-safe short ticket `v_<12hex>` backed by a signed vocal-brief JWT."""
    now_ts = int(now_utc.astimezone(timezone.utc).timestamp())
    exp_ts = now_ts + max(1, int(ttl_seconds))
    for code in [k for k, (_, exp) in list(_SHORT_VOCAL_TICKET_REGISTRY.items()) if exp <= now_ts]:
        _SHORT_VOCAL_TICKET_REGISTRY.pop(code, None)
    while len(_SHORT_VOCAL_TICKET_REGISTRY) >= MAX_SHORT_VOCAL_TICKETS:
        _SHORT_VOCAL_TICKET_REGISTRY.pop(next(iter(_SHORT_VOCAL_TICKET_REGISTRY)), None)
    short_code = f"v_{uuid.uuid4().hex[:12]}"
    while short_code in _SHORT_VOCAL_TICKET_REGISTRY:
        short_code = f"v_{uuid.uuid4().hex[:12]}"
    _SHORT_VOCAL_TICKET_REGISTRY[short_code] = (jwt_token, exp_ts)
    persist_durable_short_ticket(short_code, jwt_token, exp_ts=exp_ts, now_ts=now_ts)
    return short_code


def resolve_vocal_token_or_short_ticket(token: str) -> str:
    """Resolve `v_<12hex>` short vocal ticket to its signed HS256 JWT (RAM first, then SQLite across restarts)."""
    cleaned = (token or "").strip()
    if not cleaned:
        raise MissingApprovalSignatureError("Missing vocal briefing token.")
    if cleaned.startswith("v_") and "." not in cleaned:
        entry = _SHORT_VOCAL_TICKET_REGISTRY.get(cleaned)
        if entry is None:
            entry = lookup_durable_short_ticket(cleaned)
            if entry is not None:
                _SHORT_VOCAL_TICKET_REGISTRY[cleaned] = entry
        if entry is None:
            raise MissingApprovalSignatureError("Vocal briefing short ticket is invalid or expired.")
        return entry[0]
    return cleaned


class VocalFsmState(StrEnum):
    """Canonical 5-state Elvis Vocal Briefing Streaming Automaton (`STEP_05A` § 3.2)."""

    OPENER_12S = "OPENER_12S"
    ITEM_READ_FIRST = "ITEM_READ_FIRST"
    BARGE_IN_CAPTURE = "BARGE_IN_CAPTURE"
    MANDATORY_READBACK = "MANDATORY_READBACK"
    COMMIT_DISPATCH = "COMMIT_DISPATCH"


# Hard state-transition table: notice BARGE_IN_CAPTURE -> COMMIT_DISPATCH is FORBIDDEN!
ALLOWED_VOCAL_FSM_TRANSITIONS: Final[dict[VocalFsmState, frozenset[VocalFsmState]]] = {
    VocalFsmState.OPENER_12S: frozenset(
        {VocalFsmState.ITEM_READ_FIRST, VocalFsmState.BARGE_IN_CAPTURE}
    ),
    VocalFsmState.ITEM_READ_FIRST: frozenset(
        {VocalFsmState.ITEM_READ_FIRST, VocalFsmState.BARGE_IN_CAPTURE}
    ),
    VocalFsmState.BARGE_IN_CAPTURE: frozenset(
        {VocalFsmState.MANDATORY_READBACK, VocalFsmState.ITEM_READ_FIRST}
    ),
    VocalFsmState.MANDATORY_READBACK: frozenset(
        {
            VocalFsmState.COMMIT_DISPATCH,
            VocalFsmState.BARGE_IN_CAPTURE,
            VocalFsmState.ITEM_READ_FIRST,
        }
    ),
    VocalFsmState.COMMIT_DISPATCH: frozenset({VocalFsmState.ITEM_READ_FIRST}),
}


class VocalReadbackBypassBlockedError(MissingApprovalSignatureError):
    """Raised (`HTTP 403`) on any attempt to jump to `COMMIT_DISPATCH` without `MANDATORY_READBACK`."""


_SPOKEN_NAV_SKIP_RE: Final[re.Pattern[str]] = re.compile(
    r"^\s*(?:skip(?:\s+this|\s+card|\s+item)?|next(?:\s+card|\s+item|\s+one)?)\s*[.!]?\s*$",
    re.IGNORECASE,
)
_SPOKEN_NAV_SNOOZE_RE: Final[re.Pattern[str]] = re.compile(
    r"^\s*snooze(?:\s+(?:this|card|for\s+(?P<mins>\d+)\s*min(?:ute)?s?|for\s+(?P<hrs>\d+)\s*hours?))?\s*[.!]?\s*$",
    re.IGNORECASE,
)


def _jwt_secret(override: str | None = None) -> str:
    if override and override.strip():
        return override.strip()
    return (settings.JWT_SECRET_KEY or "release100_dev_secret_change_in_prod_32bytes").strip()


def _jwt_signing_key(override: str | None = None) -> bytes:
    raw = _jwt_secret(override).encode("utf-8")
    return raw if len(raw) >= 32 else hashlib.sha256(raw).digest()


# ============================================================================
# Signed Vocal Brief Token Helpers
# ============================================================================


class VerifiedVocalBriefClaims(BaseModel):
    """Decoded and `ClockPort`-verified claims of a vocal-brief JWT."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    tenant_id: str
    user_id: int
    episode_kind: VocalEpisodeKind
    meeting_participants: tuple[str, ...] = ()
    jti: str
    issued_at_utc: datetime
    expires_at_utc: datetime


def generate_vocal_brief_token(
    *,
    tenant_id: str,
    user_id: int,
    episode_kind: VocalEpisodeKind = VocalEpisodeKind.MORNING_COMMUTE_3M,
    meeting_participants: Sequence[str] = (),
    now_utc: datetime,
    ttl_seconds: int = DEFAULT_VOCAL_TOKEN_TTL_SECONDS,
    secret_key: str | None = None,
    jti: str | None = None,
) -> str:
    """Create a short-lived HS256 signed JWT for `/mail/voice-brief/{token}`."""
    t_now = now_utc.astimezone(timezone.utc)
    exp_utc = t_now + timedelta(seconds=max(1, ttl_seconds))
    token_jti = jti or uuid.uuid4().hex
    payload: dict[str, Any] = {
        "sub": str(user_id),
        "tenant_id": tenant_id,
        "user_id": int(user_id),
        "episode_kind": episode_kind.value,
        "meeting_participants": [canonicalize_handle(p) for p in meeting_participants if p.strip()],
        "purpose": VOCAL_JWT_PURPOSE,
        "jti": token_jti,
        "iat": int(t_now.timestamp()),
        "nbf": int(t_now.timestamp()),
        "exp": int(exp_utc.timestamp()),
    }
    return str(jwt.encode(payload, _jwt_signing_key(secret_key), algorithm="HS256"))


def verify_vocal_brief_token(
    token: str,
    *,
    now_utc: datetime,
    secret_key: str | None = None,
) -> VerifiedVocalBriefClaims:
    """Verify vocal-brief JWT signature, blacklist & `ClockPort` expiry (`HTTP 403` on fail)."""
    resolved_jwt = resolve_vocal_token_or_short_ticket(token)
    try:
        payload: dict[str, Any] = jwt.decode(
            resolved_jwt,
            _jwt_signing_key(secret_key),
            algorithms=["HS256"],
            options={
                "verify_exp": False,
                "verify_nbf": False,
                "verify_iat": False,
                "require": ["sub", "tenant_id", "user_id", "episode_kind", "purpose", "exp", "jti"],
            },
        )
    except jwt.InvalidTokenError as exc:
        raise MissingApprovalSignatureError(f"Invalid vocal briefing token: {exc}") from exc

    if payload.get("purpose") != VOCAL_JWT_PURPOSE:
        raise MissingApprovalSignatureError("Invalid token purpose for vocal briefing.")

    jti = str(payload.get("jti", ""))
    if jti and get_token_blacklist().is_revoked(jti):
        raise MissingApprovalSignatureError("Vocal briefing token has been revoked.")

    now_ts = int(now_utc.astimezone(timezone.utc).timestamp())
    if now_ts < int(payload.get("nbf", 0)):
        raise MissingApprovalSignatureError("Vocal briefing token is not yet valid (nbf).")
    if now_ts >= int(payload.get("exp", 0)):
        raise MissingApprovalSignatureError("Vocal briefing token has expired.")

    raw_parts = payload.get("meeting_participants")
    parts = (
        tuple(str(p) for p in raw_parts if str(p).strip())
        if isinstance(raw_parts, list)
        else ()
    )
    return VerifiedVocalBriefClaims(
        tenant_id=str(payload["tenant_id"]),
        user_id=int(payload["user_id"]),
        episode_kind=VocalEpisodeKind(str(payload["episode_kind"])),
        meeting_participants=parts,
        jti=jti,
        issued_at_utc=datetime.fromtimestamp(int(payload.get("iat", now_ts)), tz=timezone.utc),
        expires_at_utc=datetime.fromtimestamp(int(payload["exp"]), tz=timezone.utc),
    )


def build_vocal_brief_url(
    *,
    tenant_id: str,
    user_id: int,
    episode_kind: VocalEpisodeKind = VocalEpisodeKind.MORNING_COMMUTE_3M,
    meeting_participants: Sequence[str] = (),
    now_utc: datetime,
    base_url: str | None = None,
    ttl_seconds: int = DEFAULT_VOCAL_TOKEN_TTL_SECONDS,
    secret_key: str | None = None,
    short_ticket: bool = True,
) -> str:
    tok = generate_vocal_brief_token(
        tenant_id=tenant_id,
        user_id=user_id,
        episode_kind=episode_kind,
        meeting_participants=meeting_participants,
        now_utc=now_utc,
        ttl_seconds=ttl_seconds,
        secret_key=secret_key,
    )
    url_tok = (
        register_short_vocal_ticket(tok, now_utc=now_utc, ttl_seconds=ttl_seconds)
        if short_ticket
        else tok
    )
    eff_base = (
        base_url
        or getattr(settings, "ORCHESTRATOR_BASE_URL", "")
        or "http://localhost:8000"
    ).rstrip("/")
    return f"{eff_base}/mail/voice-brief/{url_tok}"


# ============================================================================
# Episode DTOs & Four Canonical Episode Builders (`STEP_05A` § 3.1)
# ============================================================================


class VocalBriefItem(BaseModel):
    """Single concise eyes-free briefing item in an Elvis Vocal Brief episode."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    item_id: str
    thread_id: str | None = None
    commitment_id: str | None = None
    urgency_tier: UrgencyTier = UrgencyTier.NORMAL
    headline: str
    spoken_summary: str
    tts_chunks: tuple[str, ...]
    sender_handle: str = ""


class VocalBriefEpisode(BaseModel):
    """Built episode for one of the four `VocalEpisodeKind`s (`STEP_05A` § 3.1)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    episode_kind: VocalEpisodeKind
    title: str
    opener_text: str
    target_duration_seconds: int
    items: tuple[VocalBriefItem, ...]


def _split_tts_chunks(text: str) -> tuple[str, ...]:
    sentences = [s.strip() for s in re.split(r"(?<=[.!?])\s+", text.strip()) if s.strip()]
    if not sentences:
        return ("Ready for next item.",)
    return tuple(sentences)


@dataclass
class VocalSessionState:
    """In-RAM session state for an active `WS /mail/voice-brief/{token}/stream` connection."""

    claims: VerifiedVocalBriefClaims
    episode: VocalBriefEpisode
    fsm_state: VocalFsmState = VocalFsmState.OPENER_12S
    current_index: int = 0
    tts_halted: bool = False
    ram_audio_buffer: bytearray = field(default_factory=bytearray)
    last_ram_buffer_zeroed: bool = True
    last_barge_in_ack_ms: float | None = None
    staged_draft: StagedDraftDto | None = None
    readback_nonce: str | None = None
    allow_voice_direct_send: bool = False
    skipped_item_ids: list[str] = field(default_factory=list)
    snoozed_item_ids: list[str] = field(default_factory=list)
    dispatched_draft_ids: list[str] = field(default_factory=list)

    @property
    def current_item(self) -> VocalBriefItem | None:
        if 0 <= self.current_index < len(self.episode.items):
            return self.episode.items[self.current_index]
        return None

    def transition_to(self, target: VocalFsmState) -> None:
        allowed = ALLOWED_VOCAL_FSM_TRANSITIONS[self.fsm_state]
        if target not in allowed:
            if target == VocalFsmState.COMMIT_DISPATCH:
                raise VocalReadbackBypassBlockedError(
                    f"Illegal vocal FSM jump {self.fsm_state.value} -> COMMIT_DISPATCH: "
                    "MANDATORY_READBACK confirmation is strictly required before dispatch."
                )
            raise ValueError(
                f"Invalid VocalFsmState transition: {self.fsm_state.value} -> {target.value}."
            )
        self.fsm_state = target


# ============================================================================
# Elvis Vocal Brief Surface Service
# ============================================================================


class VocalBriefSurfaceService:
    """Implements the 4 episode builders and 5-state streaming FSM (`STEP_05A` § 3 `PROC-U03`)."""

    def __init__(
        self,
        *,
        card_service: MobileCardSurfaceService | None = None,
        audio_port: EphemeralAudioPort | None = None,
        clock: ClockPort | None = None,
        jwt_secret: str | None = None,
    ) -> None:
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._card_service = (
            card_service
            if card_service is not None
            else MobileCardSurfaceService(clock=self._clock, jwt_secret=jwt_secret)
        )
        self._audio_port = audio_port
        self._jwt_secret = jwt_secret
        self._sessions: dict[str, VocalSessionState] = {}

    @property
    def card_service(self) -> MobileCardSurfaceService:
        return self._card_service

    @property
    def clock(self) -> ClockPort:
        return self._clock

    def issue_vocal_token(
        self,
        *,
        tenant_id: str,
        user_id: int,
        episode_kind: VocalEpisodeKind = VocalEpisodeKind.MORNING_COMMUTE_3M,
        meeting_participants: Sequence[str] = (),
        ttl_seconds: int = DEFAULT_VOCAL_TOKEN_TTL_SECONDS,
    ) -> str:
        return generate_vocal_brief_token(
            tenant_id=tenant_id,
            user_id=user_id,
            episode_kind=episode_kind,
            meeting_participants=meeting_participants,
            now_utc=self._clock.now_utc(),
            ttl_seconds=ttl_seconds,
            secret_key=self._jwt_secret,
        )

    def issue_short_vocal_ticket(
        self,
        *,
        tenant_id: str,
        user_id: int,
        episode_kind: VocalEpisodeKind = VocalEpisodeKind.MORNING_COMMUTE_3M,
        meeting_participants: Sequence[str] = (),
        ttl_seconds: int = DEFAULT_VOCAL_TOKEN_TTL_SECONDS,
    ) -> str:
        now_utc = self._clock.now_utc()
        jwt_tok = generate_vocal_brief_token(
            tenant_id=tenant_id,
            user_id=user_id,
            episode_kind=episode_kind,
            meeting_participants=meeting_participants,
            now_utc=now_utc,
            ttl_seconds=ttl_seconds,
            secret_key=self._jwt_secret,
        )
        return register_short_vocal_ticket(jwt_tok, now_utc=now_utc, ttl_seconds=ttl_seconds)

    def build_vocal_url(
        self,
        *,
        tenant_id: str,
        user_id: int,
        episode_kind: VocalEpisodeKind = VocalEpisodeKind.MORNING_COMMUTE_3M,
        meeting_participants: Sequence[str] = (),
        base_url: str | None = None,
        ttl_seconds: int = DEFAULT_VOCAL_TOKEN_TTL_SECONDS,
        short_ticket: bool = True,
    ) -> str:
        return build_vocal_brief_url(
            tenant_id=tenant_id,
            user_id=user_id,
            episode_kind=episode_kind,
            meeting_participants=meeting_participants,
            now_utc=self._clock.now_utc(),
            base_url=base_url,
            ttl_seconds=ttl_seconds,
            secret_key=self._jwt_secret,
            short_ticket=short_ticket,
        )

    def verify_token(self, token: str) -> VerifiedVocalBriefClaims:
        return verify_vocal_brief_token(
            token,
            now_utc=self._clock.now_utc(),
            secret_key=self._jwt_secret,
        )

    def get_session_state(self, jti: str) -> VocalSessionState | None:
        return self._sessions.get(jti)

    async def build_episode(self, claims: VerifiedVocalBriefClaims) -> VocalBriefEpisode:
        """Build one of `MORNING_COMMUTE_3M`, `WEEKLY_COMMITMENT_RADAR`, `PRE_MEETING_90S`, or `ADHOC_CATCHUP`."""
        now_utc = self._clock.now_utc()
        keys = self._card_service.resolve_keys(claims.tenant_id, claims.user_id)

        async with self._card_service.open_vault_session(
            claims.tenant_id, claims.user_id, write=False
        ) as session:
            thr_repo = ThreadAndEventRepo(
                session, self._card_service._cipher, keys, clock=self._clock
            )
            cmt_repo = CommitmentAndOccasionRepo(
                session, self._card_service._cipher, keys, clock=self._clock
            )
            action_threads = [
                thr
                for thr in thr_repo.list_threads_by_zone(None)
                if self._card_service._is_thread_active_in_resq_deck(session, thr, now_utc)
            ]
            open_commitments = cmt_repo.list_commitments_by_filter(
                status=(
                    CommitmentStatus.COMMITTED,
                    CommitmentStatus.REQUESTED,
                    CommitmentStatus.PARTIAL_OPEN,
                    CommitmentStatus.BLOCKED_BY_ME,
                    CommitmentStatus.BLOCKED_BY_THEM,
                )
            )

        urgency_order = {
            UrgencyTier.CRITICAL_CUTOFF: 4,
            UrgencyTier.HIGH: 3,
            UrgencyTier.NORMAL: 2,
            UrgencyTier.LOW: 1,
        }
        action_threads.sort(
            key=lambda t: (-urgency_order[t.urgency_tier], t.sla_due_utc or now_utc)
        )

        kind = claims.episode_kind
        items: list[VocalBriefItem] = []

        if kind == VocalEpisodeKind.WEEKLY_COMMITMENT_RADAR:
            for cmt in open_commitments[:6]:
                items.append(self._commitment_to_item(cmt))
            if not items:
                for thr in action_threads[:3]:
                    items.append(self._thread_to_item(claims.tenant_id, claims.user_id, thr))
            opener = (
                f"Weekly Commitment Radar: {len(items)} open commitments require tracking. "
                "Interrupt anytime to update or chase."
            )
            return VocalBriefEpisode(
                episode_kind=kind,
                title="Weekly Commitment Radar",
                opener_text=opener,
                target_duration_seconds=180,
                items=tuple(items),
            )

        if kind == VocalEpisodeKind.PRE_MEETING_90S:
            mtg_set = {canonicalize_handle(p) for p in claims.meeting_participants if p.strip()}
            for thr in action_threads:
                ov = self._card_service.get_thread_overlay(
                    claims.tenant_id, claims.user_id, thr.thread_id
                )
                if not mtg_set or canonicalize_handle(ov.sender_handle) in mtg_set:
                    items.append(self._thread_to_item(claims.tenant_id, claims.user_id, thr))
                if len(items) >= 3:
                    break
            opener = (
                f"Pre-Meeting 90-Second Dossier: {len(items)} live items with your meeting participants."
            )
            return VocalBriefEpisode(
                episode_kind=kind,
                title="Pre-Meeting 90s Dossier",
                opener_text=opener,
                target_duration_seconds=90,
                items=tuple(items),
            )

        if kind == VocalEpisodeKind.ADHOC_CATCHUP:
            for thr in action_threads[:4]:
                items.append(self._thread_to_item(claims.tenant_id, claims.user_id, thr))
            opener = (
                f"Ad-Hoc Catchup: {len(items)} priority items in your action queue. "
                "Say skip, snooze, or speak a reply."
            )
            return VocalBriefEpisode(
                episode_kind=kind,
                title="Ad-Hoc Priority Catchup",
                opener_text=opener,
                target_duration_seconds=120,
                items=tuple(items),
            )

        # Default: MORNING_COMMUTE_3M
        for thr in action_threads[:5]:
            items.append(self._thread_to_item(claims.tenant_id, claims.user_id, thr))
        crit_count = sum(1 for it in items if it.urgency_tier == UrgencyTier.CRITICAL_CUTOFF)
        opener = (
            f"Good morning. You have {len(items)} action items ({crit_count} critical cutoff). "
            "Speak anytime to interrupt."
        )
        return VocalBriefEpisode(
            episode_kind=VocalEpisodeKind.MORNING_COMMUTE_3M,
            title="Morning Commute 3-Minute Briefing",
            opener_text=opener,
            target_duration_seconds=180,
            items=tuple(items),
        )

    def _thread_to_item(self, tenant_id: str, user_id: int, thr: Any) -> VocalBriefItem:
        ov = self._card_service.get_thread_overlay(tenant_id, user_id, thr.thread_id)
        clean_sender, _ = _derive_clean_sender_display(ov.sender_display_name, ov.sender_handle)
        raw_summary = sanitize_executive_prose(thr.card_summary)
        body_lines = [
            ln.strip()
            for ln in re.split(r"[\r\n]+", raw_summary)
            if ln.strip()
            and not re.match(
                r"^(?:dear|hi|hello|good\s+(?:morning|afternoon|evening)|regards|best(?:\s+regards)?|warm\s+regards|sincerely|thanks|thank\s+you|--)\b",
                ln.strip(),
                re.IGNORECASE,
            )
        ]
        concise_summary = _truncate_word_safe(" ".join(body_lines), max_chars=240)
        if not concise_summary and ov.sender_asks:
            concise_summary = _truncate_word_safe(
                sanitize_executive_prose(ov.sender_asks[0]), max_chars=240
            )
        summary = concise_summary or f"Decision needed on {thr.subject}."
        spoken = f"From {clean_sender}: {thr.subject}. {summary}"
        return VocalBriefItem(
            item_id=f"vitem_{thr.thread_id}",
            thread_id=thr.thread_id,
            urgency_tier=thr.urgency_tier,
            headline=f"{clean_sender} — {thr.subject}",
            spoken_summary=spoken,
            tts_chunks=_split_tts_chunks(spoken),
            sender_handle=ov.sender_handle,
        )

    def _commitment_to_item(self, cmt: CommitmentDto) -> VocalBriefItem:
        dir_label = (
            "You owe"
            if cmt.direction == CommitmentDirection.OWED_BY_ME
            else "Owed to you"
            if cmt.direction == CommitmentDirection.OWED_TO_ME
            else "Delegated watch"
        )
        due_part = f" Due {cmt.due_at_utc.date().isoformat()}." if cmt.due_at_utc else ""
        spoken = f"{dir_label}: {cmt.title_short}.{due_part}"
        return VocalBriefItem(
            item_id=f"vitem_{cmt.commitment_id}",
            thread_id=cmt.thread_id,
            commitment_id=cmt.commitment_id,
            urgency_tier=UrgencyTier.HIGH,
            headline=f"{dir_label}: {cmt.title_short}",
            spoken_summary=spoken,
            tts_chunks=_split_tts_chunks(spoken),
        )

    async def get_or_create_session(
        self,
        claims: VerifiedVocalBriefClaims,
    ) -> VocalSessionState:
        now_utc = self._clock.now_utc()
        expired_jtis = [
            jti_k
            for jti_k, s_val in list(self._sessions.items())
            if s_val.claims.expires_at_utc <= now_utc and jti_k != claims.jti
        ]
        for jti_k in expired_jtis:
            popped = self._sessions.pop(jti_k, None)
            if popped is not None:
                zero_ram_audio_buffer(popped.ram_audio_buffer)
                popped.ram_audio_buffer.clear()

        existing = self._sessions.get(claims.jti)
        if existing is not None:
            if existing.fsm_state == VocalFsmState.OPENER_12S and existing.current_index == 0:
                existing.episode = await self.build_episode(claims)
            return existing
        if len(self._sessions) >= MAX_CACHED_VOCAL_SESSIONS:
            oldest_jti = next(iter(self._sessions))
            evicted = self._sessions.pop(oldest_jti, None)
            if evicted is not None:
                zero_ram_audio_buffer(evicted.ram_audio_buffer)
                evicted.ram_audio_buffer.clear()
        episode = await self.build_episode(claims)
        sess = VocalSessionState(claims=claims, episode=episode)
        self._sessions[claims.jti] = sess
        return sess

    def handle_vad_barge_in(
        self,
        sess: VocalSessionState,
        *,
        started_perf: float | None = None,
    ) -> dict[str, Any]:
        """Immediately halt TTS (`< 500ms`) and transition to `BARGE_IN_CAPTURE`."""
        t0 = started_perf if started_perf is not None else time.perf_counter()
        sess.tts_halted = True
        zero_ram_audio_buffer(sess.ram_audio_buffer)
        sess.ram_audio_buffer.clear()
        if sess.fsm_state != VocalFsmState.BARGE_IN_CAPTURE:
            if sess.fsm_state == VocalFsmState.COMMIT_DISPATCH:
                sess.transition_to(VocalFsmState.ITEM_READ_FIRST)
            sess.transition_to(VocalFsmState.BARGE_IN_CAPTURE)

        ack_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        sess.last_barge_in_ack_ms = ack_ms
        return {
            "type": "barge_in_ack",
            "state": sess.fsm_state.value,
            "tts_halted": True,
            "barge_in_ack_ms": ack_ms,
            "within_500ms_slo": ack_ms < MAX_VAD_BARGE_IN_ACK_MS,
        }

    def append_ram_audio_chunk(self, sess: VocalSessionState, raw_chunk: bytes) -> int:
        """Append PCM/OGG/WebM bytes strictly to volatile in-RAM `bytearray` (`0` disk writes)."""
        if sess.fsm_state != VocalFsmState.BARGE_IN_CAPTURE:
            self.handle_vad_barge_in(sess)
        if len(sess.ram_audio_buffer) + len(raw_chunk) > MAX_RAM_AUDIO_BUFFER_BYTES:
            zero_ram_audio_buffer(sess.ram_audio_buffer)
            sess.ram_audio_buffer.clear()
            sess.last_ram_buffer_zeroed = True
            raise ValueError("RAM audio buffer exceeded 10 MB safety limit.")
        sess.ram_audio_buffer.extend(raw_chunk)
        sess.last_ram_buffer_zeroed = False
        return len(sess.ram_audio_buffer)

    async def handle_navigation_command(
        self,
        sess: VocalSessionState,
        *,
        action: str,
        snooze_minutes: int = 120,
    ) -> dict[str, Any]:
        """Execute `skip`, `next`, or `snooze` card navigation (`0` outbound email dispatches)."""
        now_utc = self._clock.now_utc()
        item = sess.current_item
        clean_act = action.strip().lower()

        if sess.fsm_state == VocalFsmState.OPENER_12S:
            sess.transition_to(VocalFsmState.ITEM_READ_FIRST)

        if item is not None:
            if clean_act == "snooze":
                sess.snoozed_item_ids.append(item.item_id)
                if item.thread_id is not None:
                    keys = self._card_service.resolve_keys(
                        sess.claims.tenant_id, sess.claims.user_id
                    )
                    ov = self._card_service.get_thread_overlay(
                        sess.claims.tenant_id, sess.claims.user_id, item.thread_id
                    )
                    async with self._card_service.open_vault_session(
                        sess.claims.tenant_id, sess.claims.user_id, write=True
                    ) as db_sess:
                        thr_repo = ThreadAndEventRepo(
                            db_sess, self._card_service._cipher, keys, clock=self._clock
                        )
                        thr = thr_repo.get_thread_by_id(item.thread_id)
                        if thr is not None:
                            thr_repo.upsert_thread(
                                external_thread_id=ov.external_thread_id,
                                channel=thr.channel,
                                dek_scope=thr.dek_scope,
                                ui_zone=thr.ui_zone,
                                workflow_state=thr.workflow_state,
                                recipient_action=thr.recipient_action,
                                urgency_tier=thr.urgency_tier,
                                subject=thr.subject,
                                project_id=thr.project_id,
                                situation_id=thr.situation_id,
                                managerial_mode=thr.managerial_mode,
                                ball_in_court=thr.ball_in_court,
                                pre_t0_bucket=thr.pre_t0_bucket,
                                is_bcc_recipient=thr.is_bcc_recipient,
                                allow_one_tap_approve=thr.allow_one_tap_approve,
                                sla_due_utc=thr.sla_due_utc,
                                resurface_at_utc=now_utc + timedelta(minutes=max(5, snooze_minutes)),
                                desktop_staged_slot_utc=thr.desktop_staged_slot_utc,
                                card_summary=thr.card_summary,
                                precomputed_diff=thr.precomputed_diff,
                                cnt_rev_rows=thr.cnt_rev_rows,
                                loss_aversion_banner=thr.loss_aversion_banner,
                                thread_id=thr.thread_id,
                                now_utc=now_utc,
                            )
            else:
                sess.skipped_item_ids.append(item.item_id)

        sess.staged_draft = None
        sess.readback_nonce = None
        sess.tts_halted = False
        sess.current_index += 1
        if sess.fsm_state != VocalFsmState.ITEM_READ_FIRST:
            sess.transition_to(VocalFsmState.ITEM_READ_FIRST)

        nxt = sess.current_item
        if nxt is None:
            return {
                "type": "episode_complete",
                "state": sess.fsm_state.value,
                "action": clean_act,
            }
        return {
            "type": "item_advanced",
            "state": sess.fsm_state.value,
            "action": clean_act,
            "current_index": sess.current_index,
            "item": nxt.model_dump(mode="json"),
        }

    async def finalize_barge_in_utterance(
        self,
        sess: VocalSessionState,
        *,
        mime_type: str = "audio/webm",
        spoken_text_override: str | None = None,
        speaker_tz: str = "Asia/Kolkata",
    ) -> dict[str, Any]:
        """Transcribe RAM audio (`0` disk bytes, unconditionally zeroed), retract self-corrections & enter `MANDATORY_READBACK`."""
        if sess.fsm_state != VocalFsmState.BARGE_IN_CAPTURE:
            self.handle_vad_barge_in(sess)

        now_utc = self._clock.now_utc()
        raw_transcript = ""
        try:
            if len(sess.ram_audio_buffer) > 0 and self._audio_port is not None:
                proof_hash = hashlib.sha256(
                    f"vocal_self|{sess.claims.tenant_id}|{sess.claims.user_id}|{sess.claims.jti}".encode(
                        "utf-8"
                    )
                ).hexdigest()
                consent = ConsentProofEnvelope(
                    channel=ChannelKind.VOICE_CALL,
                    external_ref_id=f"vocal:{sess.claims.jti}",
                    policy_mode=DpdpConsentMode.ALL_PARTY_CONSENT,
                    all_parties_consented=True,
                    proof_payload_sha256=proof_hash,
                    recorded_at_utc=now_utc,
                )
                tr_dto = await self._audio_port.transcribe_and_zero_ram_buffer(
                    sess.ram_audio_buffer,
                    mime_type,
                    consent,
                )
                raw_transcript = tr_dto.transcript_text
            if spoken_text_override is not None and spoken_text_override.strip():
                raw_transcript = spoken_text_override.strip()
        finally:
            is_zeroed = zero_ram_audio_buffer(sess.ram_audio_buffer)
            sess.last_ram_buffer_zeroed = is_zeroed
            sess.ram_audio_buffer.clear()

        # Check spoken navigation commands ("skip", "next card", "snooze")
        if _SPOKEN_NAV_SKIP_RE.match(raw_transcript):
            return await self.handle_navigation_command(sess, action="skip")
        snooze_m = _SPOKEN_NAV_SNOOZE_RE.match(raw_transcript)
        if snooze_m is not None:
            mins = (
                int(snooze_m.group("mins"))
                if snooze_m.group("mins")
                else int(snooze_m.group("hrs")) * 60
                if snooze_m.group("hrs")
                else 120
            )
            return await self.handle_navigation_command(
                sess, action="snooze", snooze_minutes=mins
            )

        # PROC-N02 spoken self-correction retraction BEFORE staging
        retracted = strip_self_corrections(raw_transcript)
        norm = normalize_spoken_transcript(
            [retracted],
            anchor_utc=now_utc,
            actor_tz=speaker_tz,
        )
        cleaned_gist = "\n".join(norm.retracted_clean_utterances).strip() or retracted

        active_item = sess.current_item
        if active_item is None or active_item.thread_id is None:
            sess.transition_to(VocalFsmState.ITEM_READ_FIRST)
            return {
                "type": "no_active_thread",
                "state": sess.fsm_state.value,
                "ram_buffer_zeroed": sess.last_ram_buffer_zeroed,
            }

        card_claims = VerifiedCardTokenClaims(
            tenant_id=sess.claims.tenant_id,
            user_id=sess.claims.user_id,
            thread_id=active_item.thread_id,
            jti=sess.claims.jti,
            issued_at_utc=sess.claims.issued_at_utc,
            expires_at_utc=sess.claims.expires_at_utc,
        )
        with override_gemini_thinking_level("LOW"):
            staged, _ = await self._card_service.stage_draft_update(
                card_claims,
                raw_voice_gist=cleaned_gist,
            )
        card_state = await self._card_service.render_card_state(card_claims)
        card_vm = card_state["card"]

        can_voice_send = bool(
            card_vm.allow_one_tap_approve
            and card_vm.complexity_mode == ComplexityMode.MOBILE_1TAP_SAFE
            and not card_state["has_amount_mismatch_hold"]
            and not card_state["missing_promised_attachment"]
            and staged.draft_mode != DraftMode.OWNER_WORDS_TALKING_POINTS
            and not staged.unshared_cloud_link_warning
            and not has_promised_attachment_cue(staged.body_text)
        )

        # MANDATORY_READBACK gate: 0 direct bypass to COMMIT_DISPATCH!
        sess.transition_to(VocalFsmState.MANDATORY_READBACK)
        sess.staged_draft = staged
        sess.readback_nonce = secrets.token_hex(16)
        sess.allow_voice_direct_send = can_voice_send

        chips_summary = ", ".join(
            f"{c.get('canonical', '')}" for c in staged.readback_chips if c.get("canonical")
        )
        rcpt_summary = ", ".join(staged.to_handles)
        readback_spoken = (
            f"Readback for {rcpt_summary}"
            + (f" ({chips_summary})" if chips_summary else "")
            + f": {staged.body_text} — Say confirm to dispatch, or cancel to re-record."
        )

        allowed_modes = (
            [DraftDispatchMode.SEND_30S_UNDO.value, DraftDispatchMode.STAGE_NATIVE_DRAFT.value]
            if can_voice_send
            else [DraftDispatchMode.STAGE_NATIVE_DRAFT.value]
        )

        return {
            "type": "mandatory_readback",
            "state": sess.fsm_state.value,
            "requires_explicit_confirm": True,
            "ram_buffer_zeroed": sess.last_ram_buffer_zeroed,
            "retracted_clean_gist": cleaned_gist,
            "readback_nonce": sess.readback_nonce,
            "readback_text": readback_spoken,
            "draft_id": staged.draft_id,
            "draft_version": staged.draft_version,
            "to_handles": list(staged.to_handles),
            "cc_handles": list(staged.cc_handles),
            "readback_chips": [dict(c) for c in staged.readback_chips],
            "allowed_dispatch_modes": allowed_modes,
        }

    async def confirm_readback_and_commit(
        self,
        sess: VocalSessionState,
        *,
        confirmed: bool,
        readback_nonce: str = "",
        dispatch_mode: DraftDispatchMode = DraftDispatchMode.SEND_30S_UNDO,
    ) -> dict[str, Any]:
        """Enter `COMMIT_DISPATCH` ONLY from `MANDATORY_READBACK` with explicit confirmation & nonce."""
        if sess.fsm_state != VocalFsmState.MANDATORY_READBACK:
            raise VocalReadbackBypassBlockedError(
                f"Cannot commit dispatch from state '{sess.fsm_state.value}'; "
                "MANDATORY_READBACK is strictly required."
            )

        if not confirmed:
            sess.staged_draft = None
            sess.readback_nonce = None
            sess.transition_to(VocalFsmState.BARGE_IN_CAPTURE)
            return {
                "type": "readback_cancelled",
                "state": sess.fsm_state.value,
                "dispatched": False,
            }

        if not sess.readback_nonce or readback_nonce != sess.readback_nonce:
            raise VocalReadbackBypassBlockedError(
                "Missing or mismatched readback_nonce on vocal commit confirmation."
            )

        if sess.staged_draft is None or sess.current_item is None or sess.current_item.thread_id is None:
            raise VocalReadbackBypassBlockedError("No staged draft awaiting readback confirmation.")

        effective_mode = (
            dispatch_mode
            if (dispatch_mode == DraftDispatchMode.STAGE_NATIVE_DRAFT or sess.allow_voice_direct_send)
            else DraftDispatchMode.STAGE_NATIVE_DRAFT
        )

        sess.transition_to(VocalFsmState.COMMIT_DISPATCH)
        card_claims = VerifiedCardTokenClaims(
            tenant_id=sess.claims.tenant_id,
            user_id=sess.claims.user_id,
            thread_id=sess.current_item.thread_id,
            jti=sess.claims.jti,
            issued_at_utc=sess.claims.issued_at_utc,
            expires_at_utc=sess.claims.expires_at_utc,
        )
        approve_res, etag = await self._card_service.approve_draft(
            card_claims,
            draft_id=sess.staged_draft.draft_id,
            expected_draft_version=sess.staged_draft.draft_version,
            dispatch_mode=effective_mode,
        )
        sess.dispatched_draft_ids.append(sess.staged_draft.draft_id)
        committed_state = sess.fsm_state.value

        # Advance cursor to next briefing item
        sess.staged_draft = None
        sess.readback_nonce = None
        sess.tts_halted = False
        sess.current_index += 1
        sess.transition_to(VocalFsmState.ITEM_READ_FIRST)

        return {
            "type": "commit_dispatched",
            "state": committed_state,
            "next_state": sess.fsm_state.value,
            "dispatch_mode": effective_mode.value,
            "approval": approve_res,
            "etag": etag,
        }


# ============================================================================
# FastAPI HTTP + WebSocket Router Factory (`PROC-U03`)
# ============================================================================


def create_vocal_brief_router(
    service: VocalBriefSurfaceService | None = None,
) -> APIRouter:
    """Create the `PROC-U03` FastAPI `APIRouter` for `/mail/voice-brief/{token}` & `/stream`."""
    svc = service if service is not None else VocalBriefSurfaceService()
    templates = build_mail_organizer_templates()
    router = APIRouter(tags=["mail_vocal_brief"])
    router.state_service = svc  # type: ignore[attr-defined]

    @router.get("/mail/voice-brief/{token}", response_class=HTMLResponse)
    async def get_vocal_brief_player(token: str, request: Request) -> Response:
        accept_low = (request.headers.get("accept") or "").lower()
        browser_html_open = ("text/html" in accept_low) and ("application/json" not in accept_low)
        try:
            claims = svc.verify_token(token)
            sess = await svc.get_or_create_session(claims)
        except MailOrganizerError as exc:
            if browser_html_open and (exc.http_status or 403) == 403:
                return templates.TemplateResponse(
                    request,
                    "mobile_card.html",
                    context={
                        "expired_link_view": True,
                        "subject": "Session Expired",
                        "whatsapp_refresh_url": build_whatsapp_refresh_deep_link(),
                    },
                    status_code=403,
                )
            return JSONResponse(
                status_code=exc.http_status or 403,
                content=exc.to_error_payload(),
            )

        if "application/json" in (request.headers.get("accept") or "").lower():
            return JSONResponse(
                status_code=200,
                content={
                    "episode": sess.episode.model_dump(mode="json"),
                    "fsm_state": sess.fsm_state.value,
                    "current_index": sess.current_index,
                },
            )

        episode_switcher_urls: dict[str, str] = {}
        for ep_k in VocalEpisodeKind:
            ep_short = svc.issue_short_vocal_ticket(
                tenant_id=claims.tenant_id,
                user_id=claims.user_id,
                episode_kind=ep_k,
                meeting_participants=claims.meeting_participants,
            )
            episode_switcher_urls[ep_k.value] = f"/mail/voice-brief/{ep_short}"

        visual_resq_url = ""
        lead_tid = (
            sess.current_item.thread_id
            if sess.current_item is not None and sess.current_item.thread_id
            else next((it.thread_id for it in sess.episode.items if it.thread_id), None)
        )
        short_card = svc.card_service.issue_short_card_ticket(
            tenant_id=claims.tenant_id,
            user_id=claims.user_id,
            thread_id=lead_tid or LIVE_QUEUE_HEAD_SENTINEL,
        )
        visual_resq_url = f"/mail/triage/{short_card}"

        html_resp: Response = templates.TemplateResponse(
            request,
            "vocal_brief.html",
            context={
                "token": token,
                "episode": sess.episode,
                "fsm_state": sess.fsm_state.value,
                "current_item": sess.current_item,
                "episode_switcher_urls": episode_switcher_urls,
                "visual_resq_url": visual_resq_url,
                "whatsapp_chat_url": build_whatsapp_chat_deep_link(),
            },
            headers={
                "Permissions-Policy": "camera=(self), geolocation=(self), microphone=(self)"
            },
        )
        return html_resp

    @router.websocket("/mail/voice-brief/{token}/stream")
    async def ws_vocal_brief_stream(websocket: WebSocket, token: str) -> None:
        try:
            claims = svc.verify_token(token)
        except MailOrganizerError:
            await websocket.close(code=4403)
            return

        await websocket.accept()
        sess = await svc.get_or_create_session(claims)

        try:
            # State 1: OPENER_12S
            await websocket.send_json(
                {
                    "type": "episode_opener",
                    "state": sess.fsm_state.value,
                    "episode_kind": sess.episode.episode_kind.value,
                    "opener_text": sess.episode.opener_text,
                    "total_items": len(sess.episode.items),
                }
            )
            if sess.fsm_state == VocalFsmState.OPENER_12S:
                sess.transition_to(VocalFsmState.ITEM_READ_FIRST)

            # Stream initial item TTS chunks if available
            first_item = sess.current_item
            if first_item is not None and not sess.tts_halted:
                await websocket.send_json(
                    {
                        "type": "tts_chunk",
                        "state": sess.fsm_state.value,
                        "chunk_index": 0,
                        "thread_id": first_item.thread_id,
                        "text": first_item.tts_chunks[0],
                    }
                )

            while True:
                ws_msg = await websocket.receive()
                if ws_msg.get("type") == "websocket.disconnect":
                    break

                # Raw binary audio frames trigger immediate <500ms VAD barge-in if still reading
                if ws_msg.get("bytes") is not None:
                    raw_bytes: bytes = ws_msg["bytes"]
                    if sess.fsm_state != VocalFsmState.BARGE_IN_CAPTURE:
                        ack = svc.handle_vad_barge_in(sess, started_perf=time.perf_counter())
                        await websocket.send_json(ack)
                    buf_len = svc.append_ram_audio_chunk(sess, raw_bytes)
                    await websocket.send_json(
                        {
                            "type": "audio_buffered",
                            "state": sess.fsm_state.value,
                            "buffered_ram_bytes": buf_len,
                        }
                    )
                    continue

                raw_text = ws_msg.get("text")
                if not raw_text:
                    continue

                try:
                    frame_obj = json.loads(raw_text)
                except json.JSONDecodeError:
                    continue
                if not isinstance(frame_obj, Mapping):
                    continue
                msg_type = str(frame_obj.get("type") or "").strip().lower()

                if msg_type == "vad_barge_in":
                    ack = svc.handle_vad_barge_in(sess, started_perf=time.perf_counter())
                    await websocket.send_json(ack)

                elif msg_type == "request_next_tts_chunk":
                    item = sess.current_item
                    chunk_idx = int(frame_obj.get("chunk_index", 1))
                    if sess.tts_halted or item is None or chunk_idx >= len(item.tts_chunks):
                        await websocket.send_json(
                            {
                                "type": "tts_stream_status",
                                "state": sess.fsm_state.value,
                                "tts_halted": sess.tts_halted,
                                "has_more_chunks": False,
                            }
                        )
                    else:
                        await websocket.send_json(
                            {
                                "type": "tts_chunk",
                                "state": sess.fsm_state.value,
                                "chunk_index": chunk_idx,
                                "thread_id": item.thread_id,
                                "text": item.tts_chunks[chunk_idx],
                            }
                        )

                elif msg_type == "audio_chunk":
                    b64_str = str(frame_obj.get("audio_b64") or "").strip()
                    if b64_str:
                        chunk_bytes = base64.b64decode(b64_str.encode("ascii"))
                        if sess.fsm_state != VocalFsmState.BARGE_IN_CAPTURE:
                            ack = svc.handle_vad_barge_in(sess, started_perf=time.perf_counter())
                            await websocket.send_json(ack)
                        buf_len = svc.append_ram_audio_chunk(sess, chunk_bytes)
                        await websocket.send_json(
                            {
                                "type": "audio_buffered",
                                "state": sess.fsm_state.value,
                                "buffered_ram_bytes": buf_len,
                            }
                        )

                elif msg_type in {"utterance_end", "finalize_utterance"}:
                    readback_frame = await svc.finalize_barge_in_utterance(
                        sess,
                        mime_type=str(frame_obj.get("mime_type") or "audio/webm"),
                        spoken_text_override=(
                            str(frame_obj["spoken_text"])
                            if "spoken_text" in frame_obj and frame_obj["spoken_text"] is not None
                            else None
                        ),
                        speaker_tz=str(frame_obj.get("speaker_tz") or "Asia/Kolkata"),
                    )
                    await websocket.send_json(readback_frame)

                elif msg_type == "command":
                    nav_frame = await svc.handle_navigation_command(
                        sess,
                        action=str(frame_obj.get("action") or "skip"),
                        snooze_minutes=int(frame_obj.get("snooze_minutes", 120)),
                    )
                    await websocket.send_json(nav_frame)

                elif msg_type == "reject_readback":
                    rej_frame = await svc.confirm_readback_and_commit(
                        sess,
                        confirmed=False,
                    )
                    await websocket.send_json(rej_frame)

                elif msg_type in {"confirm_readback", "commit_dispatch"}:
                    try:
                        disp_raw = str(
                            frame_obj.get("dispatch_mode")
                            or DraftDispatchMode.SEND_30S_UNDO.value
                        )
                        raw_conf = frame_obj.get("confirmed", False)
                        strict_confirmed = (
                            raw_conf is True
                            or (
                                isinstance(raw_conf, str)
                                and raw_conf.strip().lower() in {"true", "1", "yes"}
                            )
                        )
                        commit_frame = await svc.confirm_readback_and_commit(
                            sess,
                            confirmed=strict_confirmed,
                            readback_nonce=str(frame_obj.get("readback_nonce") or ""),
                            dispatch_mode=DraftDispatchMode(disp_raw),
                        )
                        await websocket.send_json(commit_frame)
                    except MailOrganizerError as exc:
                        await websocket.send_json(
                            {
                                "type": "error",
                                "state": sess.fsm_state.value,
                                **exc.to_error_payload(),
                            }
                        )

        except WebSocketDisconnect:
            pass
        finally:
            zero_ram_audio_buffer(sess.ram_audio_buffer)
            sess.ram_audio_buffer.clear()
            sess.last_ram_buffer_zeroed = True

    return router


__all__ = [
    "TEMPLATES_DIR",
    "VOCAL_JWT_PURPOSE",
    "DEFAULT_VOCAL_TOKEN_TTL_SECONDS",
    "MAX_VAD_BARGE_IN_ACK_MS",
    "VocalFsmState",
    "ALLOWED_VOCAL_FSM_TRANSITIONS",
    "VocalReadbackBypassBlockedError",
    "VerifiedVocalBriefClaims",
    "VocalBriefItem",
    "VocalBriefEpisode",
    "VocalSessionState",
    "VocalBriefSurfaceService",
    "generate_vocal_brief_token",
    "verify_vocal_brief_token",
    "build_vocal_brief_url",
    "create_vocal_brief_router",
]
