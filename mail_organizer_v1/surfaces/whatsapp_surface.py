# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Omnichannel `< 100ms` Webhook Ingress, Scoped WhatsApp ResQ Cards & `JEV-04` Chase Validator (`STEP_05A` § 4 `PROC-U04`).

Webhook Routes:
- `GET  /webhooks/omnichannel/whatsapp-coex`  — Meta `hub.challenge` verification (`HTTP 200` | `HTTP 403`).
- `POST /webhooks/omnichannel/whatsapp-coex`  — Meta `X-Hub-Signature-256` (`HTTP 403` on fail) -> enqueues
  `WA_INBOUND` in `< 100ms` (`HTTP 200`) + handles interactive ResQ button taps.
- `POST /webhooks/omnichannel/whatsapp-export` — Signed token/session + `.zip` header/size/bomb check -> enqueues
  `WA_ZIP_IMPORT` in `< 100ms` (`HTTP 202`).
- `POST /webhooks/omnichannel/calls`           — HMAC + DPDP `ConsentProofEnvelope` (`HTTP 403` `ConsentRequiredError`
  if unconsented, `0` interaction rows written, `mo2_consent_audit` logged) -> RAM-zeroed transcribe + enqueue
  `CALL_TRANSCRIPT` (`HTTP 202`).
- `POST /webhooks/omnichannel/meetings`        — Identical HMAC + DPDP consent gate + RAM-zeroed buffer -> enqueue
  `MEETING_TRANSCRIPT` (`HTTP 202` | `HTTP 403`).

Scoped WhatsApp Interactive ResQ Surface & `JEV-04` Staff Chase Validation:
- Single Critical 3-Button Card (`Approve`, `Edit / Voice`, `Defer / ResQ Link`) vs `HIGH_DELTA_ROLLUP` digest card.
- `< 24h` session window (`send_disambiguation_buttons` / `send_session_or_template_msg`) vs Utility Template fallback.
- Optimistic concurrency `ETag` (`v{draft_version}`) check on button tap: stale tap refreshes card instead of sending!
- Safety hold redirect: `AMOUNT_MISMATCH_HOLD`, `MissingPromisedAttachmentError`, `unshared_cloud_link_warning`,
  `Bcc:`, or `OWNER_WORDS_TALKING_POINTS` redirects owner to signed HTML5 ResQ link (`/mail/triage/{card_token}`).
- Owner voice-note reply -> RAM-zeroed transcribe + `PROC-N02` retraction -> Readback Preview Card (`0` blind sends).
- Async `JEV-04` (`PriorityLane.HIGH`) staff-chase validation (`PARTIAL_ACK`, `AMOUNT_MISMATCH` -> `AMOUNT_MISMATCH_HOLD`
  + 1-line clarification prompt, `COMPLETE_ANSWER` -> `SemanticAtom` + barrier fan-in -> `READY_TO_SEND`).
"""

from __future__ import annotations

import base64
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
import hashlib
import hmac
import io
import json
import re
import time
from typing import Any, Final
import uuid
import zipfile

from fastapi import APIRouter, Query, Request, Response
from fastapi.responses import JSONResponse, PlainTextResponse
import jwt
from sqlalchemy import select

from core_platform.app.auth.jwt_utils import verify_jwt_token
from core_platform.app.common.phone_validator import normalize_phone_number
from core_platform.app.config import settings

from mail_organizer_v1.adapters.transcript_ram_webhooks import (
    EphemeralRamAudioAdapter,
    verify_transcript_webhook_signature,
)
from mail_organizer_v1.adapters.whatsapp_adapter import (
    DEFAULT_WA_UTILITY_TEMPLATE,
    WhatsAppAdapter,
    is_within_24h_service_window,
)
from mail_organizer_v1.adapters.whatsapp_zip_parser import (
    MAX_ZIP_COMPRESSION_RATIO,
    MAX_ZIP_ENTRIES,
    MAX_ZIP_UNCOMPRESSED_BYTES,
    WhatsAppZipSafetyError,
    _validate_safe_member_path,
)
from mail_organizer_v1.cognition.jev_question_specs import (
    Jev04WaChaseDecision,
    build_jev04_wa_and_chase_guard_specs,
    parse_jev04_wa_chase_result,
)
from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    AtomKind,
    BallInCourt,
    ChannelKind,
    ComplexityMode,
    DekScope,
    DpdpConsentMode,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EpistemicStatus,
    EventDirection,
    FactVolatility,
    MemoryTier,
    Polarity,
    PriorityLane,
    QueueJobKind,
    QueueJobStatus,
    RelationshipTier,
    StaffChaseStatus,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
    VocalEpisodeKind,
)
from mail_organizer_v1.contracts.envelopes import (
    ClaimedQueueJob,
    SemanticAtomDto,
)
from mail_organizer_v1.contracts.errors import (
    ConsentRequiredError,
    MailOrganizerError,
    MissingApprovalSignatureError,
)
from mail_organizer_v1.contracts.ports import (
    DurableInboundQueuePort,
    EphemeralAudioPort,
    TriEngineInferencePort,
)
from mail_organizer_v1.contracts.privacy import (
    ConsentProofEnvelope,
    enforce_dpdp_consent,
)
from mail_organizer_v1.domain.pacing_and_breaker import (
    DeliveryDisposition,
    QueuedNotificationCandidate,
    evaluate_notification_pacing,
    rank_action_queue_candidates,
)
from mail_organizer_v1.normalizers.spoken_normalizer import strip_self_corrections
from mail_organizer_v1.platform_ext.media_and_embedding_bridge import zero_ram_audio_buffer
from mail_organizer_v1.platform_ext.meeting_ingress import (
    normalize_meeting_webhook_payload,
)
from mail_organizer_v1.platform_ext.vault_pool import format_utc_iso, parse_utc_iso
from mail_organizer_v1.platform_ext.wa_coex_ingress import (
    parse_wa_coex_events,
    upgrade_whatsapp_outbound_with_cta_url,
    verify_meta_hub_signature,
)
from mail_organizer_v1.storage.repositories import (
    DraftAndChaseRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
    canonicalize_handle,
)
from mail_organizer_v1.storage.vault_models import (
    ConsentAuditModel,
    InteractionEventModel,
    StagedDraftModel,
    UserProfileModel,
)
from mail_organizer_v1.surfaces.mobile_card_routes import (
    LIVE_QUEUE_HEAD_SENTINEL,
    MobileCardSurfaceService,
    StaleCardVersionError,
    VerifiedCardTokenClaims,
    has_promised_attachment_cue,
    resolve_card_token_or_short_ticket,
)
from mail_organizer_v1.surfaces.vocal_brief_surface import (
    VocalBriefSurfaceService,
    build_vocal_brief_url,
    resolve_vocal_token_or_short_ticket,
)

WA_EXPORT_JWT_PURPOSE: Final[str] = "mo2_wa_export"
MAX_WEBHOOK_INGRESS_MS: Final[float] = 100.0

_WA_BUTTON_ID_RE: Final[re.Pattern[str]] = re.compile(
    r"^mo2_btn:(?P<action>approve|edit|defer|undo|vocal|desktop|queue):(?P<thread_id>[^:]+):(?P<draft_id>[^:]+):v(?P<version>\d+)$"
)
_IN_SCOPE_OWNER_WA_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:mail|emails?|inbox|triage|digest|queue|resq|brief(?:ing)?|vocal|voice|"
    r"approve|drafts?|reply|chase|commitments?|swept|sweep|urgent|status|hi|hello|"
    r"hey|start|help|menu|undo|defer|desktop|cards?|deck|pending|actions?|decisions?)\b",
    re.IGNORECASE,
)
_OFF_TOPIC_OWNER_WA_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:write\s+(?:me\s+)?a?\s*(?:poem|haiku|story|song|essay)|"
    r"tell\s+(?:me\s+)?a?\s*joke|recipe\s+for|how\s+to\s+(?:cook|bake)|"
    r"weather\s+in|forecast\s+(?:in|for)|who\s+won\s+the|horoscope|astrology|"
    r"solve\s+this\s+math|write\s+(?:python|javascript|java|c\+\+)\s+code|"
    r"play\s+a\s+game|trivia\s+question|capital\s+of|explain\s+quantum)\b",
    re.IGNORECASE,
)


def _is_off_topic_owner_prompt(text_body: str) -> bool:
    """Layer-0 Meta 2026 General-Purpose Chatbot ban guard (`0` generative LLM calls)."""
    cleaned = (text_body or "").strip()
    if not cleaned:
        return False
    if _IN_SCOPE_OWNER_WA_RE.search(cleaned) is not None:
        return False
    return _OFF_TOPIC_OWNER_WA_RE.search(cleaned) is not None


def _format_wa_urgency_badge(tier: UrgencyTier) -> str:
    """Return executive human-readable urgency tag (never raw internal enum strings)."""
    if tier == UrgencyTier.CRITICAL_CUTOFF:
        return "🔴 Urgent Cutoff"
    if tier == UrgencyTier.HIGH:
        return "🟠 High"
    if tier == UrgencyTier.NORMAL:
        return "🔵 Normal"
    return "⚪ Low"


def _evaluate_wa_draft_hold_reasons(
    state: Mapping[str, Any],
    card_vm: Any,
    draft: Any,
) -> list[str]:
    """Return non-empty hold reasons whenever 1-tap WhatsApp `[Approve]` must be blocked."""
    reasons: list[str] = []
    if state.get("has_amount_mismatch_hold"):
        reasons.append("AMOUNT_MISMATCH_HOLD")
    if state.get("missing_promised_attachment") or (
        draft is not None
        and has_promised_attachment_cue(draft.body_text)
        and len(draft.attached_vault_ids) == 0
    ):
        if "MISSING_PROMISED_ATTACHMENT" not in reasons:
            reasons.append("MISSING_PROMISED_ATTACHMENT")
    if card_vm.is_bcc_recipient:
        reasons.append("BCC_LOCK")
    if card_vm.workflow_state == ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS:
        reasons.append("DEEP_SYNTHESIS_PENDING")
    if draft is None:
        reasons.append("SYNTHESIS_OR_DECISION_NEEDED")
    else:
        if draft.status == DraftStatus.DRAFT_GENERATION_FAILED:
            reasons.append("DRAFT_GENERATION_FAILED")
        elif draft.status != DraftStatus.STAGED:
            reasons.append(f"DRAFT_STATUS_{draft.status.value}")
        if not draft.body_text.strip():
            reasons.append("EMPTY_DRAFT_BODY")
        if draft.unshared_cloud_link_warning:
            reasons.append("UNSHARED_CLOUD_LINK")
        if draft.mixed_domain_warning:
            reasons.append("MIXED_DOMAIN_HOLD")
        if draft.draft_mode == DraftMode.OWNER_WORDS_TALKING_POINTS:
            reasons.append("OWNER_WORDS_REQUIRED")
    if card_vm.complexity_mode != ComplexityMode.MOBILE_1TAP_SAFE:
        reasons.append(card_vm.complexity_mode.value)
    if not reasons and not getattr(card_vm, "allow_one_tap_approve", True):
        reasons.append("INTERACTIVE_REVIEW_REQUIRED")
    return reasons
def _humanize_wa_hold_reasons(reasons: Sequence[str]) -> str:
    """Translate internal safety-hold tags into executive plain-English explanations."""
    labels: dict[str, str] = {
        "AMOUNT_MISMATCH_HOLD": "Amount mismatch needs visual verification",
        "MISSING_PROMISED_ATTACHMENT": "Attachment mentioned in draft needs selection",
        "BCC_LOCK": "Confidential BCC lock active",
        "DEEP_SYNTHESIS_PENDING": "Cross-channel synthesis ready on open",
        "SYNTHESIS_OR_DECISION_NEEDED": "Owner decision needed",
        "DRAFT_GENERATION_FAILED": "Interactive draft selection needed",
        "EMPTY_DRAFT_BODY": "Reply direction needed",
        "UNSHARED_CLOUD_LINK": "Cloud link permission review needed",
        "MIXED_DOMAIN_HOLD": "External recipient domain check needed",
        "OWNER_WORDS_REQUIRED": "Personal note in your own words recommended",
        "INTERACTIVE_REVIEW_REQUIRED": "Review options in ResQ Deck",
        "VISUAL_CROP_REVIEW_REQUIRED": "Document visual review required",
        "HIGH_DELTA_ROLLUP": "Multiple baseline vs. revised changes",
        "LAPTOP_HANDOFF_REQUIRED": "Complex table handoff recommended",
    }
    mapped: list[str] = []
    for r in reasons:
        human = labels.get(r)
        if human is None:
            if r.startswith("DRAFT_STATUS_"):
                human = "Draft status updated"
            else:
                human = r.replace("_", " ").capitalize()
        if human not in mapped:
            mapped.append(human)
    return "; ".join(mapped[:2]) if mapped else "Review in ResQ Deck"


def _build_cta_button_spec(display_text: str, url: str) -> list[dict[str, str]]:
    clean_title = (display_text or "Open ResQ Deck").strip()[:20] or "Open ResQ Deck"
    return [
        {
            "type": "cta_url",
            "title": clean_title,
            "display_text": clean_title,
            "url": url.strip(),
        }
    ]


_AMOUNT_TOKEN_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:₹|INR|Rs\.?|USD|\$)?\s*(?P<num>\d[\d,]*(?:\.\d+)?)",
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
# Fast In-Memory Fallback `DurableInboundQueuePort` (`< 1ms` Idempotent Enqueue)
# ============================================================================


class InMemoryDurableInboundQueue(DurableInboundQueuePort):
    """Deterministic in-memory `DurableInboundQueuePort` used when no external queue is injected."""

    def __init__(self) -> None:
        self._jobs_by_idem: dict[tuple[str, int, str], ClaimedQueueJob] = {}
        self._jobs_by_id: dict[str, ClaimedQueueJob] = {}

    @property
    def jobs(self) -> list[ClaimedQueueJob]:
        return list(self._jobs_by_id.values())

    async def enqueue_idempotent(
        self,
        tenant_id: str,
        user_id: int,
        job_kind: QueueJobKind,
        idempotency_key: str,
        payload_json: str,
        priority: int = 5,
    ) -> str:
        idem_hmac = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
        dedup_key = (tenant_id, user_id, idem_hmac)
        existing = self._jobs_by_idem.get(dedup_key)
        if existing is not None:
            return existing.job_id

        jid = f"job_{uuid.uuid4().hex[:12]}"
        job = ClaimedQueueJob(
            job_id=jid,
            tenant_id=tenant_id,
            user_id=user_id,
            job_kind=job_kind,
            status=QueueJobStatus.PENDING,
            priority=priority,
            attempt_count=0,
            idempotency_hmac=idem_hmac,
            payload_json=payload_json,
        )
        self._jobs_by_idem[dedup_key] = job
        self._jobs_by_id[jid] = job
        return jid

    async def claim_next_batch(
        self,
        tenant_id: str,
        user_id: int,
        limit: int,
        now_utc: datetime,
    ) -> list[ClaimedQueueJob]:
        _ = now_utc
        pending = [
            j
            for j in self._jobs_by_id.values()
            if j.tenant_id == tenant_id
            and j.user_id == user_id
            and j.status == QueueJobStatus.PENDING
        ]
        pending.sort(key=lambda j: (j.priority, j.job_id))
        claimed: list[ClaimedQueueJob] = []
        for item in pending[: max(0, limit)]:
            upd = item.model_copy(
                update={
                    "status": QueueJobStatus.RUNNING,
                    "attempt_count": item.attempt_count + 1,
                }
            )
            self._jobs_by_id[item.job_id] = upd
            claimed.append(upd)
        return claimed

    async def mark_done(self, job_id: str) -> None:
        if job_id in self._jobs_by_id:
            self._jobs_by_id[job_id] = self._jobs_by_id[job_id].model_copy(
                update={"status": QueueJobStatus.DONE}
            )

    async def mark_failed_or_retry(
        self,
        job_id: str,
        error_code: str,
        now_utc: datetime,
    ) -> QueueJobStatus:
        _ = (error_code, now_utc)
        if job_id not in self._jobs_by_id:
            return QueueJobStatus.DEAD_LETTER
        curr = self._jobs_by_id[job_id]
        nxt = (
            QueueJobStatus.DEAD_LETTER
            if curr.attempt_count >= 5
            else QueueJobStatus.RETRY_BACKOFF
        )
        self._jobs_by_id[job_id] = curr.model_copy(update={"status": nxt})
        return nxt

    async def reap_expired_leases(self, now_utc: datetime) -> int:
        _ = now_utc
        return 0


# ============================================================================
# Fast `< 100ms` `.zip` Header & Central-Directory Safety Validator
# ============================================================================


def validate_whatsapp_zip_header_fast(raw_zip_bytes: bytes) -> dict[str, int]:
    """Validate `.zip` magic signature, central directory entry count, size & member extensions in RAM."""
    if not raw_zip_bytes:
        raise WhatsAppZipSafetyError("Uploaded WhatsApp export payload is empty.")
    if len(raw_zip_bytes) > MAX_ZIP_UNCOMPRESSED_BYTES:
        raise WhatsAppZipSafetyError(
            f"Uploaded archive size ({len(raw_zip_bytes)} bytes) exceeds 50 MB cap."
        )
    if not raw_zip_bytes.startswith((b"PK\x03\x04", b"PK\x05\x06")):
        raise WhatsAppZipSafetyError("Invalid archive header: expected PKZIP magic bytes.")

    try:
        with zipfile.ZipFile(io.BytesIO(raw_zip_bytes), mode="r") as zf:
            infos = zf.infolist()
            if len(infos) == 0:
                raise WhatsAppZipSafetyError("ZIP archive contains 0 entries.")
            if len(infos) > MAX_ZIP_ENTRIES:
                raise WhatsAppZipSafetyError(
                    f"ZIP entry count {len(infos)} exceeds safety limit {MAX_ZIP_ENTRIES}."
                )
            total_uncompressed = 0
            for info in infos:
                if info.is_dir():
                    continue
                _validate_safe_member_path(info.filename)
                total_uncompressed += max(0, int(info.file_size))
                if total_uncompressed > MAX_ZIP_UNCOMPRESSED_BYTES:
                    raise WhatsAppZipSafetyError(
                        "Total uncompressed size in ZIP central directory exceeds 50 MB cap."
                    )
                comp_size = max(1, int(info.compress_size))
                if (float(info.file_size) / float(comp_size)) > MAX_ZIP_COMPRESSION_RATIO:
                    raise WhatsAppZipSafetyError(
                        f"Zip-bomb compression ratio exceeded on member '{info.filename}'."
                    )
    except zipfile.BadZipFile as exc:
        raise WhatsAppZipSafetyError(f"Corrupted ZIP archive: {exc}") from exc

    return {"entry_count": len(infos), "uncompressed_bytes": total_uncompressed}


def generate_wa_export_upload_token(
    *,
    tenant_id: str,
    user_id: int,
    now_utc: datetime,
    ttl_seconds: int = 900,
    secret_key: str | None = None,
) -> str:
    """Create a short-lived HS256 token authorizing `POST /webhooks/omnichannel/whatsapp-export`."""
    t_now = now_utc.astimezone(timezone.utc)
    payload: dict[str, Any] = {
        "sub": str(user_id),
        "tenant_id": tenant_id,
        "user_id": int(user_id),
        "purpose": WA_EXPORT_JWT_PURPOSE,
        "iat": int(t_now.timestamp()),
        "exp": int(t_now.timestamp()) + max(1, ttl_seconds),
        "jti": uuid.uuid4().hex,
    }
    return str(jwt.encode(payload, _jwt_signing_key(secret_key), algorithm="HS256"))


# ============================================================================
# WhatsApp ResQ Surface & Omnichannel Webhook Service (`PROC-U04`)
# ============================================================================


class WhatsAppSurfaceService:
    """Implements `STEP_05A` § 4 (`PROC-U04`): webhooks, WA interactive cards, rollups & `JEV-04`."""

    def __init__(
        self,
        *,
        card_service: MobileCardSurfaceService | None = None,
        vocal_service: VocalBriefSurfaceService | None = None,
        inbound_queue: DurableInboundQueuePort | None = None,
        whatsapp_adapter: WhatsAppAdapter | None = None,
        audio_port: EphemeralAudioPort | None = None,
        inference_port: TriEngineInferencePort | None = None,
        meta_verify_token: str | None = None,
        meta_app_secret: str | None = None,
        transcript_webhook_secret: str = "mo2_transcript_hmac_secret",
        jwt_secret: str | None = None,
        base_url: str = "https://resq.mailorganizer.local",
        cta_url_webview_mode: bool = False,
        clock: ClockPort | None = None,
    ) -> None:
        upgrade_whatsapp_outbound_with_cta_url()
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._card_service = (
            card_service
            if card_service is not None
            else MobileCardSurfaceService(clock=self._clock, jwt_secret=jwt_secret)
        )
        self._vocal_service = vocal_service
        self._inbound_queue: DurableInboundQueuePort = (
            inbound_queue if inbound_queue is not None else InMemoryDurableInboundQueue()
        )
        self._wa_adapter = (
            whatsapp_adapter
            if whatsapp_adapter is not None
            else WhatsAppAdapter(clock=self._clock)
        )
        self._audio_port: EphemeralAudioPort = (
            audio_port
            if audio_port is not None
            else EphemeralRamAudioAdapter(
                webhook_secret=transcript_webhook_secret, clock=self._clock
            )
        )
        self._inference_port = inference_port
        self._meta_verify_token = (
            meta_verify_token
            or getattr(settings, "WHATSAPP_VERIFY_TOKEN", "")
            or "mo2_meta_verify_token"
        )
        self._meta_app_secret = (
            meta_app_secret
            or getattr(settings, "WHATSAPP_APP_SECRET", "")
            or "mo2_meta_app_secret"
        )
        self._transcript_webhook_secret = transcript_webhook_secret
        self._jwt_secret = jwt_secret
        self._base_url = base_url.rstrip("/")
        self._cta_url_webview_mode = bool(cta_url_webview_mode)
        self.outbound_wa_log: list[dict[str, Any]] = []
        self._notified_watermarks: dict[tuple[str, int, str], str] = {}

    @staticmethod
    def _is_loopback_base_url(url: str) -> bool:
        low = (url or "").strip().lower()
        return any(host in low for host in ("localhost", "127.0.0.1", "0.0.0.0", "testserver"))

    def resolve_effective_base_url(self, base_url_override: str | None = None) -> str:
        """Resolve externally reachable HTTPS base URL (`ngrok` / reverse-proxy / explicit config)."""
        if base_url_override and base_url_override.strip():
            clean_override = base_url_override.strip().rstrip("/")
            if not self._is_loopback_base_url(clean_override):
                return clean_override

        if (
            self._base_url
            and not self._is_loopback_base_url(self._base_url)
            and self._base_url != "https://resq.mailorganizer.local"
        ):
            return self._base_url

        try:
            from core_platform.app.ingress.whatsapp_router import resolve_public_base_url

            discovered = str(resolve_public_base_url(base_url_override) or "")
            if discovered and not self._is_loopback_base_url(discovered):
                return discovered.strip().rstrip("/")
        except Exception:
            pass

        if base_url_override and base_url_override.strip():
            return base_url_override.strip().rstrip("/")
        return self._base_url

    @property
    def card_service(self) -> MobileCardSurfaceService:
        return self._card_service

    @property
    def inbound_queue(self) -> DurableInboundQueuePort:
        return self._inbound_queue

    @property
    def clock(self) -> ClockPort:
        return self._clock

    def _build_vocal_url(
        self,
        *,
        tenant_id: str,
        user_id: int,
        eff_base_url: str,
        episode_kind: VocalEpisodeKind = VocalEpisodeKind.MORNING_COMMUTE_3M,
    ) -> str:
        if self._vocal_service is not None:
            return self._vocal_service.build_vocal_url(
                tenant_id=tenant_id,
                user_id=user_id,
                episode_kind=episode_kind,
                base_url=eff_base_url,
                short_ticket=True,
            )
        return build_vocal_brief_url(
            tenant_id=tenant_id,
            user_id=user_id,
            episode_kind=episode_kind,
            now_utc=self._clock.now_utc(),
            base_url=eff_base_url,
            secret_key=self._jwt_secret,
            short_ticket=True,
        )

    async def _count_auto_swept_threads(self, *, tenant_id: str, user_id: int) -> int:
        keys = self._card_service.resolve_keys(tenant_id, user_id)
        async with self._card_service.open_vault_session(
            tenant_id, user_id, write=False
        ) as session:
            thr_repo = ThreadAndEventRepo(
                session, self._card_service._cipher, keys, clock=self._clock
            )
            return len(thr_repo.list_threads_by_zone(UiZone.AUTO_SWEPT))

    async def _count_handled_summary_threads(self, *, tenant_id: str, user_id: int) -> int:
        keys = self._card_service.resolve_keys(tenant_id, user_id)
        async with self._card_service.open_vault_session(
            tenant_id, user_id, write=False
        ) as session:
            thr_repo = ThreadAndEventRepo(
                session, self._card_service._cipher, keys, clock=self._clock
            )
            return sum(
                1
                for t in thr_repo.list_threads_by_zone(UiZone.BRIEFING_WAITING)
                if not t.overlay_meta.get("series_superseded_by")
            )

    @staticmethod
    def _format_top3_digest_body(
        *,
        top_items: Sequence[QueuedNotificationCandidate],
        total_count: int,
        swept_count: int,
        resq_url: str,
        include_inline_url: bool = True,
        handled_count: int = 0,
    ) -> str:
        bullets: list[str] = []
        for idx, item in enumerate(top_items[:3]):
            badge = _format_wa_urgency_badge(item.urgency_tier)
            sender = (item.sender_display_name or "").strip()
            subj = (item.subject or item.thread_id).strip()
            if sender and sender.lower() not in {"counterparty", "counterparty@example.com"}:
                bullets.append(f"{idx + 1}. {badge} — {sender}: {subj}")
            else:
                bullets.append(f"{idx + 1}. {badge} — {subj}")

        lines: list[str] = [
            f"📋 Priority Triage (Top {len(bullets)} of {total_count}):",
            *bullets,
        ]
        remaining = max(0, total_count - len(bullets))
        if remaining > 0:
            lines.append(f"➕ +{remaining} more in ResQ Deck")
        indication_parts: list[str] = []
        if handled_count > 0:
            indication_parts.append(f"📥 {handled_count} handled in ResQ summary")
        if swept_count > 0:
            indication_parts.append(f"🧹 {swept_count} cleared")
        if indication_parts:
            lines.append(" • ".join(indication_parts))
        if include_inline_url:
            lines.append(f"Launch ResQ Deck: {resq_url}")
        return "\n".join(lines)

    # ------------------------------------------------------------------------
    # 1. Outbound WhatsApp Critical Card & `HIGH_DELTA_ROLLUP` Digest Builders
    # ------------------------------------------------------------------------

    async def send_wa_critical_card(
        self,
        *,
        tenant_id: str,
        user_id: int,
        owner_phone_e164: str,
        thread_id: str,
        last_inbound_utc: datetime | None,
        template_name: str = DEFAULT_WA_UTILITY_TEMPLATE,
        base_url_override: str | None = None,
    ) -> dict[str, Any]:
        """Send a single critical 3-button interactive WA card (or redirect/template when required)."""
        now_utc = self._clock.now_utc()
        norm_phone = normalize_phone_number(owner_phone_e164)
        eff_base_url = self.resolve_effective_base_url(base_url_override)
        claims = VerifiedCardTokenClaims(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=thread_id,
            jti=uuid.uuid4().hex,
            issued_at_utc=now_utc,
            expires_at_utc=now_utc,
        )
        state = await self._card_service.render_card_state(claims)
        card_vm = state["card"]
        draft = card_vm.staged_draft
        resq_url = self._card_service.build_card_url(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=thread_id,
            base_url=eff_base_url,
        )

        hold_reasons = _evaluate_wa_draft_hold_reasons(state, card_vm, draft)
        has_safety_hold = bool(hold_reasons)

        within_24h = is_within_24h_service_window(last_inbound_utc, now_utc)
        draft_id = draft.draft_id if draft is not None else "none"
        draft_ver = draft.draft_version if draft is not None else 0
        urg_badge = _format_wa_urgency_badge(card_vm.urgency_tier)

        if has_safety_hold:
            human_hold = _humanize_wa_hold_reasons(hold_reasons)
            summary_snip = str(state.get("clean_card_summary") or "").strip()[:260]
            if self._cta_url_webview_mode:
                cta_hold_body = (
                    f"{urg_badge} • {state['subject']}\n"
                    f"{summary_snip + chr(10) if summary_snip else ''}"
                    f"Decision needed: {human_hold}."
                )
                msg_id = await self._wa_adapter.send_cta_url_card(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    recipient_phone_e164=norm_phone,
                    prompt_text=cta_hold_body,
                    display_text="Open ResQ Deck",
                    url=resq_url,
                    header_text="ResQ Decision Needed",
                    footer_text="Opens inside WhatsApp",
                    last_inbound_utc=last_inbound_utc,
                    now_utc=now_utc,
                    template_name=template_name,
                )
            else:
                body_text = (
                    f"{urg_badge} • {state['subject']}\n"
                    f"Review Required ({', '.join(hold_reasons)}).\n"
                    f"Launch ResQ Deck: {resq_url}"
                )
                msg_id = await self._wa_adapter.send_session_or_template_msg(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    recipient_phone_e164=norm_phone,
                    body_text=body_text,
                    last_inbound_utc=last_inbound_utc,
                    now_utc=now_utc,
                    template_name=template_name,
                )
            entry = {
                "kind": "SAFETY_HOLD_RESQ_REDIRECT",
                "thread_id": thread_id,
                "recipient_phone_e164": norm_phone,
                "within_24h_session": within_24h,
                "hold_reasons": hold_reasons,
                "resq_url": resq_url,
                "cta_url_webview": self._cta_url_webview_mode,
                "wa_msg_id": msg_id,
                "etag": state["etag"],
            }
            self.outbound_wa_log.append(entry)
            return entry

        assert draft is not None
        if self._cta_url_webview_mode:
            cta_clean_body = (
                f"{urg_badge} • {state['subject']} (v{draft_ver})\n"
                f"To: {', '.join(draft.to_handles)}\n"
                f"Draft: {draft.body_text[:420]}"
            )
            msg_id = await self._wa_adapter.send_cta_url_card(
                tenant_id=tenant_id,
                user_id=user_id,
                recipient_phone_e164=norm_phone,
                prompt_text=cta_clean_body,
                display_text="Review & Send",
                url=resq_url,
                header_text="ResQ Priority Decision",
                footer_text=f"Opens inside WhatsApp • v{draft_ver}",
                last_inbound_utc=last_inbound_utc,
                now_utc=now_utc,
                template_name=template_name,
            )
            entry = {
                "kind": "INTERACTIVE_3BTN_CARD" if within_24h else "UTILITY_TEMPLATE_CARD",
                "modality": "CTA_URL_WEBVIEW_CARD" if within_24h else "UTILITY_TEMPLATE_CARD",
                "thread_id": thread_id,
                "draft_id": draft_id,
                "draft_version": draft_ver,
                "recipient_phone_e164": norm_phone,
                "within_24h_session": within_24h,
                "cta_url_webview": True,
                "buttons": _build_cta_button_spec("Review & Send", resq_url),
                "resq_url": resq_url,
                "wa_msg_id": msg_id,
                "etag": state["etag"],
            }
            self.outbound_wa_log.append(entry)
            return entry

        buttons = [
            (f"mo2_btn:approve:{thread_id}:{draft_id}:v{draft_ver}", "Approve"),
            (f"mo2_btn:edit:{thread_id}:{draft_id}:v{draft_ver}", "Edit / Voice"),
            (f"mo2_btn:desktop:{thread_id}:{draft_id}:v{draft_ver}", "Stage for Desktop"),
        ]
        prompt_text = (
            f"{urg_badge} • {state['subject']} (v{draft_ver})\n"
            f"To: {', '.join(draft.to_handles)}\n"
            f"Draft: {draft.body_text[:400]}\n"
            f"ResQ Deck: {resq_url}"
        )
        msg_id = await self._wa_adapter.send_disambiguation_buttons(
            tenant_id=tenant_id,
            user_id=user_id,
            recipient_phone_e164=norm_phone,
            prompt_text=prompt_text,
            options=buttons,
            header_text="ResQ Priority Decision",
            footer_text=f"ETag v{draft_ver} • 30s Undo",
            last_inbound_utc=last_inbound_utc,
            now_utc=now_utc,
            template_name=template_name,
        )
        entry = {
            "kind": "INTERACTIVE_3BTN_CARD" if within_24h else "UTILITY_TEMPLATE_CARD",
            "thread_id": thread_id,
            "draft_id": draft_id,
            "draft_version": draft_ver,
            "recipient_phone_e164": norm_phone,
            "within_24h_session": within_24h,
            "buttons": buttons,
            "resq_url": resq_url,
            "wa_msg_id": msg_id,
            "etag": state["etag"],
        }
        self.outbound_wa_log.append(entry)
        return entry

    async def send_wa_high_delta_rollup_card(
        self,
        *,
        tenant_id: str,
        user_id: int,
        owner_phone_e164: str,
        candidates: Sequence[QueuedNotificationCandidate],
        last_inbound_utc: datetime | None,
        template_name: str = DEFAULT_WA_UTILITY_TEMPLATE,
        base_url_override: str | None = None,
    ) -> dict[str, Any]:
        """Send a consolidated `HIGH_DELTA_ROLLUP` digest card instead of N individual WA bursts."""
        now_utc = self._clock.now_utc()
        norm_phone = normalize_phone_number(owner_phone_e164)
        within_24h = is_within_24h_service_window(last_inbound_utc, now_utc)
        eff_base_url = self.resolve_effective_base_url(base_url_override)

        top_items = list(candidates[:3])
        lead_thread_id = (
            LIVE_QUEUE_HEAD_SENTINEL
            if self._cta_url_webview_mode
            else (top_items[0].thread_id if top_items else "digest")
        )
        resq_url = self._card_service.build_card_url(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=lead_thread_id,
            base_url=eff_base_url,
        )
        swept_count = await self._count_auto_swept_threads(
            tenant_id=tenant_id, user_id=user_id
        )
        handled_count = await self._count_handled_summary_threads(
            tenant_id=tenant_id, user_id=user_id
        )
        summary_body = self._format_top3_digest_body(
            top_items=top_items,
            total_count=len(candidates),
            swept_count=swept_count,
            resq_url=resq_url,
            include_inline_url=not self._cta_url_webview_mode,
        )
        if self._cta_url_webview_mode:
            msg_id = await self._wa_adapter.send_cta_url_card(
                tenant_id=tenant_id,
                user_id=user_id,
                recipient_phone_e164=norm_phone,
                prompt_text=summary_body,
                display_text="Open ResQ Deck",
                url=resq_url,
                header_text=f"Top {len(top_items)} of {len(candidates)} Decisions",
                footer_text="Opens inside WhatsApp",
                last_inbound_utc=last_inbound_utc,
                now_utc=now_utc,
                template_name=template_name,
            )
        else:
            buttons = [
                (f"mo2_btn:queue:{lead_thread_id}:rollup:v0", "Launch ResQ Deck"),
                (f"mo2_btn:vocal:{lead_thread_id}:rollup:v0", "Vocal Brief"),
            ]
            msg_id = await self._wa_adapter.send_disambiguation_buttons(
                tenant_id=tenant_id,
                user_id=user_id,
                recipient_phone_e164=norm_phone,
                prompt_text=summary_body,
                options=buttons,
                header_text=f"Top {len(top_items)} of {len(candidates)} Decisions",
                last_inbound_utc=last_inbound_utc,
                now_utc=now_utc,
                template_name=template_name,
            )
        entry = {
            "kind": "HIGH_DELTA_ROLLUP_DIGEST",
            "coalesced_count": len(candidates),
            "preview_thread_ids": [c.thread_id for c in top_items],
            "within_24h_session": within_24h,
            "cta_url_webview": self._cta_url_webview_mode,
            "resq_url": resq_url,
            "wa_msg_id": msg_id,
        }
        self.outbound_wa_log.append(entry)
        return entry

    # ------------------------------------------------------------------------
    # 2. Inbound WA Interactive Button Tap & Owner Voice-Note Gist Handler
    # ------------------------------------------------------------------------

    async def handle_wa_interactive_button_tap(
        self,
        *,
        tenant_id: str,
        user_id: int,
        owner_phone_e164: str,
        button_id: str,
        last_inbound_utc: datetime | None = None,
        base_url_override: str | None = None,
    ) -> dict[str, Any]:
        """Handle inbound WA button tap (`approve`, `edit`, `defer`, `undo`) with `ETag` & safety checks."""
        match = _WA_BUTTON_ID_RE.match(button_id.strip())
        if match is None:
            return {"outcome": "IGNORED_UNRECOGNIZED_BUTTON", "button_id": button_id}

        action = match.group("action")
        thread_id = match.group("thread_id")
        draft_id = match.group("draft_id")
        tapped_version = int(match.group("version"))
        now_utc = self._clock.now_utc()
        eff_inbound_utc = last_inbound_utc or now_utc
        eff_base_url = self.resolve_effective_base_url(base_url_override)

        claims = VerifiedCardTokenClaims(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=thread_id,
            jti=uuid.uuid4().hex,
            issued_at_utc=now_utc,
            expires_at_utc=now_utc,
        )
        resq_url = self._card_service.build_card_url(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=thread_id,
            base_url=eff_base_url,
        )

        if action == "vocal" or (action == "edit" and draft_id == "rollup"):
            vocal_url = self._build_vocal_url(
                tenant_id=tenant_id,
                user_id=user_id,
                eff_base_url=eff_base_url,
            )
            msg_id = await self._wa_adapter.send_session_or_template_msg(
                tenant_id=tenant_id,
                user_id=user_id,
                recipient_phone_e164=owner_phone_e164,
                body_text=f"🎧 Launch Hands-Free Elvis Vocal Briefing:\n{vocal_url}",
                last_inbound_utc=eff_inbound_utc,
                now_utc=now_utc,
            )
            out = {
                "outcome": "VOCAL_BRIEF_LINK_SENT",
                "action": "vocal",
                "thread_id": thread_id,
                "vocal_url": vocal_url,
                "resq_url": resq_url,
                "wa_msg_id": msg_id,
            }
            self.outbound_wa_log.append(out)
            return out

        if action == "desktop":
            staged_slot = await self._card_service.stage_thread_for_desktop(claims)
            slot_iso = staged_slot["desktop_staged_slot_utc"]
            msg_id = await self._wa_adapter.send_session_or_template_msg(
                tenant_id=tenant_id,
                user_id=user_id,
                recipient_phone_e164=owner_phone_e164,
                body_text=(
                    f"🖥 Staged for Desktop Workspace ({slot_iso}).\n"
                    f"Open anytime in ResQ Deck: {resq_url}"
                ),
                last_inbound_utc=eff_inbound_utc,
                now_utc=now_utc,
            )
            out = {
                "outcome": "DESKTOP_SLOT_STAGED",
                "action": action,
                "thread_id": thread_id,
                "desktop_staged_slot_utc": slot_iso,
                "resq_url": resq_url,
                "wa_msg_id": msg_id,
            }
            self.outbound_wa_log.append(out)
            return out

        if action in {"edit", "defer", "queue"}:
            body_msg = (
                f"🗂 Launch ResQ Decision Deck (multi-card queue + live HTML5 voice dictation):\n{resq_url}"
                if action == "queue" or draft_id == "rollup"
                else f"🎙 Open ResQ Card to dictate or edit by voice directly on the page:\n{resq_url}"
            )
            msg_id = await self._wa_adapter.send_session_or_template_msg(
                tenant_id=tenant_id,
                user_id=user_id,
                recipient_phone_e164=owner_phone_e164,
                body_text=body_msg,
                last_inbound_utc=eff_inbound_utc,
                now_utc=now_utc,
            )
            out = {
                "outcome": "RESQ_LINK_SENT",
                "action": action,
                "thread_id": thread_id,
                "resq_url": resq_url,
                "wa_msg_id": msg_id,
            }
            self.outbound_wa_log.append(out)
            return out

        if action == "undo":
            try:
                reverted, etag = await self._card_service.undo_draft_send(
                    claims,
                    draft_id=draft_id,
                    expected_draft_version=tapped_version,
                )
                return {
                    "outcome": "UNDO_SUCCEEDED",
                    "thread_id": thread_id,
                    "draft_version": reverted.draft_version,
                    "etag": etag,
                }
            except StaleCardVersionError:
                return {"outcome": "UNDO_WINDOW_EXPIRED", "thread_id": thread_id}

        # action == "approve": inspect live card state, safety holds & ETag version!
        state = await self._card_service.render_card_state(claims)
        card_vm = state["card"]
        current_draft = card_vm.staged_draft

        if state["superseded_by_external_send"] or current_draft is None:
            refreshed = await self.send_wa_critical_card(
                tenant_id=tenant_id,
                user_id=user_id,
                owner_phone_e164=owner_phone_e164,
                thread_id=thread_id,
                last_inbound_utc=eff_inbound_utc,
            )
            return {
                "outcome": "STALE_CARD_REFRESHED",
                "reason": "SUPERSEDED_OR_MISSING_DRAFT",
                "thread_id": thread_id,
                "refreshed_card": refreshed,
            }

        # Stale ETag / draft_version check: refresh card instead of sending outdated draft!
        if current_draft.draft_version != tapped_version or current_draft.draft_id != draft_id:
            refreshed = await self.send_wa_critical_card(
                tenant_id=tenant_id,
                user_id=user_id,
                owner_phone_e164=owner_phone_e164,
                thread_id=thread_id,
                last_inbound_utc=eff_inbound_utc,
            )
            return {
                "outcome": "STALE_CARD_REFRESHED",
                "tapped_version": tapped_version,
                "actual_version": current_draft.draft_version,
                "thread_id": thread_id,
                "refreshed_card": refreshed,
            }

        # Safety hold check: redirect to HTML5 ResQ card if interactive confirmation required!
        has_hold = bool(_evaluate_wa_draft_hold_reasons(state, card_vm, current_draft))
        if has_hold:
            redirect_card = await self.send_wa_critical_card(
                tenant_id=tenant_id,
                user_id=user_id,
                owner_phone_e164=owner_phone_e164,
                thread_id=thread_id,
                last_inbound_utc=eff_inbound_utc,
            )
            return {
                "outcome": "REDIRECTED_TO_RESQ_LINK",
                "thread_id": thread_id,
                "resq_url": resq_url,
                "redirect_card": redirect_card,
            }

        try:
            approval, etag = await self._card_service.approve_draft(
                claims,
                draft_id=current_draft.draft_id,
                expected_draft_version=current_draft.draft_version,
                dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
            )
        except StaleCardVersionError:
            refreshed = await self.send_wa_critical_card(
                tenant_id=tenant_id,
                user_id=user_id,
                owner_phone_e164=owner_phone_e164,
                thread_id=thread_id,
                last_inbound_utc=eff_inbound_utc,
                base_url_override=eff_base_url,
            )
            return {
                "outcome": "STALE_CARD_REFRESHED",
                "reason": "CONCURRENT_VERSION_CONFLICT",
                "thread_id": thread_id,
                "refreshed_card": refreshed,
            }
        except MailOrganizerError as hold_err:
            await self._wa_adapter.send_session_or_template_msg(
                tenant_id=tenant_id,
                user_id=user_id,
                recipient_phone_e164=owner_phone_e164,
                body_text=(
                    f"Safety Hold ({type(hold_err).__name__}): Review required before sending.\n"
                    f"Open ResQ Card: {resq_url}"
                ),
                last_inbound_utc=eff_inbound_utc,
                now_utc=now_utc,
            )
            return {
                "outcome": "REDIRECTED_TO_RESQ_LINK",
                "hold_error": type(hold_err).__name__,
                "thread_id": thread_id,
                "resq_url": resq_url,
            }

        new_ver = int(approval["draft"]["draft_version"])
        undo_buttons = [
            (f"mo2_btn:undo:{thread_id}:{current_draft.draft_id}:v{new_ver}", "Undo Send"),
        ]
        await self._wa_adapter.send_disambiguation_buttons(
            tenant_id=tenant_id,
            user_id=user_id,
            recipient_phone_e164=owner_phone_e164,
            prompt_text=f"Approved v{tapped_version}. Sending in 30s unless you tap Undo.",
            options=undo_buttons,
            last_inbound_utc=eff_inbound_utc,
            now_utc=now_utc,
        )
        return {
            "outcome": "APPROVED_UNDO_HOLD",
            "thread_id": thread_id,
            "draft_id": current_draft.draft_id,
            "new_draft_version": new_ver,
            "etag": etag,
            "approval": approval,
        }

    # ------------------------------------------------------------------------
    # 2b. Hybrid Real-Phone Owner Relay Bridge & Proactive `PROC-U01` Digest Push
    # ------------------------------------------------------------------------

    async def record_owner_wa_activity(
        self,
        *,
        tenant_id: str,
        user_id: int,
        owner_phone_e164: str,
    ) -> datetime:
        """Anchor `owner_phone_e164` in `self_aliases` and record `last_wa_inbound_utc`."""
        now_utc = self._clock.now_utc()
        norm_phone = normalize_phone_number(owner_phone_e164)
        canon_phone = canonicalize_handle(norm_phone)
        keys = self._card_service.resolve_keys(tenant_id, user_id)
        async with self._card_service.open_vault_session(
            tenant_id, user_id, write=True
        ) as session:
            prof_repo = VaultProfileAndConsentRepo(
                session, self._card_service._cipher, keys, clock=self._clock
            )
            prof = prof_repo.get_user_profile(user_id)
            if prof is None:
                prof_repo.upsert_user_profile(
                    current_title="Account Owner",
                    self_aliases=(canon_phone,),
                    owned_domains=(),
                    user_id=user_id,
                )
            elif canon_phone not in {canonicalize_handle(a) for a in prof.self_aliases}:
                prof_repo.upsert_user_profile(
                    current_title=prof.current_title,
                    self_aliases=(*prof.self_aliases, canon_phone),
                    owned_domains=prof.owned_domains,
                    cohort_style_priors=prof.cohort_style_priors,
                    is_solo_operator=prof.is_solo_operator,
                    initial_history_id=prof.initial_history_id,
                    last_history_id=prof.last_history_id,
                    bootstrap_completed_utc=prof.bootstrap_completed_utc,
                    day0_confirmed_utc=prof.day0_confirmed_utc,
                    user_id=user_id,
                )
            row = session.get(UserProfileModel, user_id)
            if row is not None:
                row.last_wa_inbound_utc = format_utc_iso(now_utc)
        return now_utc

    async def _collect_action_queue_candidates(
        self,
        *,
        tenant_id: str,
        user_id: int,
    ) -> tuple[list[tuple[QueuedNotificationCandidate, str]], datetime | None]:
        """Return `([(candidate, watermark), ...], last_wa_inbound_utc)` for active `ACTION_QUEUE` threads."""
        now_utc = self._clock.now_utc()
        keys = self._card_service.resolve_keys(tenant_id, user_id)
        items: list[tuple[QueuedNotificationCandidate, str]] = []
        last_wa_dt: datetime | None = None
        excluded_states = {
            ThreadWorkflowState.RESOLVED,
            ThreadWorkflowState.SWEPT,
            ThreadWorkflowState.SENT_WAITING_THEM,
            ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
        }
        excluded_draft_statuses = {
            DraftStatus.UNDO_HOLD.value,
            DraftStatus.QUEUED_OUTBOX.value,
            DraftStatus.SENT.value,
            DraftStatus.NATIVE_DRAFT_STAGED.value,
        }
        async with self._card_service.open_vault_session(
            tenant_id, user_id, write=False
        ) as session:
            prof_repo = VaultProfileAndConsentRepo(
                session, self._card_service._cipher, keys, clock=self._clock
            )
            prof_row = session.get(UserProfileModel, user_id)
            if prof_row is not None and prof_row.last_wa_inbound_utc:
                try:
                    last_wa_dt = parse_utc_iso(prof_row.last_wa_inbound_utc)
                except Exception:
                    last_wa_dt = None
            prof = prof_repo.get_user_profile(user_id)
            aliases = prof.self_aliases if prof is not None else ()

            thr_repo = ThreadAndEventRepo(
                session, self._card_service._cipher, keys, clock=self._clock
            )
            for thr in thr_repo.list_threads_by_zone(UiZone.ACTION_QUEUE):
                if thr.workflow_state in excluded_states:
                    continue
                if thr.ball_in_court == BallInCourt.DELEGATEE:
                    continue
                if (
                    thr.desktop_staged_slot_utc is not None
                    and thr.desktop_staged_slot_utc > now_utc
                ):
                    continue
                if thr.resurface_at_utc is not None and thr.resurface_at_utc > now_utc:
                    continue
                draft_row = session.scalars(
                    select(StagedDraftModel)
                    .where(StagedDraftModel.thread_id == thr.thread_id)
                    .order_by(StagedDraftModel.draft_version.desc())
                ).first()
                if draft_row is not None and draft_row.status in excluded_draft_statuses:
                    continue
                ov = self._card_service.get_thread_overlay(tenant_id, user_id, thr.thread_id)
                cp = thr_repo.resolve_thread_counterparty(thr.thread_id, aliases)
                rel_tier = (
                    cp.relationship_tier
                    if cp is not None
                    else (ov.recipient_tier if isinstance(ov.recipient_tier, RelationshipTier) else RelationshipTier.CLIENT)
                )
                sender_name = (
                    cp.display_name
                    if cp is not None and cp.display_name
                    else (ov.sender_display_name or ov.sender_handle or "")
                )
                part_handles: tuple[str, ...] = (
                    (cp.primary_handle,)
                    if cp is not None and cp.primary_handle
                    else ((ov.sender_handle,) if ov.sender_handle else ())
                )
                latest_inbound_ev = session.scalars(
                    select(InteractionEventModel)
                    .where(
                        InteractionEventModel.thread_id == thr.thread_id,
                        InteractionEventModel.direction == EventDirection.INBOUND.value,
                    )
                    .order_by(InteractionEventModel.occurred_at_utc.desc())
                ).first()
                inbound_marker = (
                    f"{latest_inbound_ev.event_id}:{latest_inbound_ev.occurred_at_utc}"
                    if latest_inbound_ev is not None
                    else str(thr.overlay_meta.get("event_occurred_at_utc") or "seeded")
                )
                watermark = f"{thr.thread_id}:in:{inbound_marker}"
                cand = QueuedNotificationCandidate(
                    thread_id=thr.thread_id,
                    ui_zone=UiZone.ACTION_QUEUE,
                    urgency_tier=thr.urgency_tier,
                    relationship_tier=rel_tier,
                    sla_due_utc=thr.sla_due_utc,
                    participant_handles=part_handles,
                    sender_display_name=sender_name,
                    subject=thr.subject or thr.thread_id,
                    snippet_text=thr.card_summary or "",
                )
                items.append((cand, watermark))
        return items, last_wa_dt

    async def _build_single_card_router_payload(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        eff_base_url: str,
        outcome_prefix: str = "SINGLE_CARD",
    ) -> dict[str, Any]:
        now_utc = self._clock.now_utc()
        claims = VerifiedCardTokenClaims(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=thread_id,
            jti=uuid.uuid4().hex,
            issued_at_utc=now_utc,
            expires_at_utc=now_utc,
        )
        state = await self._card_service.render_card_state(claims)
        card_vm = state["card"]
        draft = card_vm.staged_draft
        resq_url = self._card_service.build_card_url(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=thread_id,
            base_url=eff_base_url,
        )
        hold_reasons = _evaluate_wa_draft_hold_reasons(state, card_vm, draft)
        urg_badge = _format_wa_urgency_badge(card_vm.urgency_tier)
        if hold_reasons or draft is None:
            if self._cta_url_webview_mode:
                human_hold = _humanize_wa_hold_reasons(hold_reasons)
                summary_snip = str(state.get("clean_card_summary") or "").strip()[:260]
                return {
                    "outcome": f"{outcome_prefix}_SAFETY_HOLD",
                    "thread_id": thread_id,
                    "hold_reasons": hold_reasons,
                    "resq_url": resq_url,
                    "cta_url_webview": True,
                    "header_text": "ResQ Decision Needed",
                    "footer_text": "Opens inside WhatsApp",
                    "reply_message": (
                        f"{urg_badge} • {state['subject']}\n"
                        f"{summary_snip + chr(10) if summary_snip else ''}"
                        f"Decision needed: {human_hold}."
                    ),
                    "interactive_buttons": _build_cta_button_spec("Open ResQ Deck", resq_url),
                }
            return {
                "outcome": f"{outcome_prefix}_SAFETY_HOLD",
                "thread_id": thread_id,
                "hold_reasons": hold_reasons,
                "resq_url": resq_url,
                "reply_message": (
                    f"{urg_badge} • {state['subject']}\n"
                    f"Review Required ({', '.join(hold_reasons)}).\n"
                    f"Launch ResQ Deck: {resq_url}"
                ),
            }

        draft_ver = draft.draft_version
        if self._cta_url_webview_mode:
            return {
                "outcome": f"{outcome_prefix}_CTA_WEBVIEW",
                "thread_id": thread_id,
                "resq_url": resq_url,
                "cta_url_webview": True,
                "header_text": "ResQ Priority Decision",
                "footer_text": f"Opens inside WhatsApp • v{draft_ver}",
                "reply_message": (
                    f"{urg_badge} • {state['subject']} (v{draft_ver})\n"
                    f"To: {', '.join(draft.to_handles)}\n"
                    f"Draft: {draft.body_text[:420]}"
                ),
                "interactive_buttons": _build_cta_button_spec("Review & Send", resq_url),
            }
        return {
            "outcome": f"{outcome_prefix}_INTERACTIVE",
            "thread_id": thread_id,
            "resq_url": resq_url,
            "header_text": "ResQ Priority Decision",
            "footer_text": f"ETag v{draft_ver} • 30s Undo",
            "reply_message": (
                f"{urg_badge} • {state['subject']} (v{draft_ver})\n"
                f"To: {', '.join(draft.to_handles)}\n"
                f"Draft: {draft.body_text[:400]}\n"
                f"ResQ Deck: {resq_url}"
            ),
            "interactive_buttons": [
                {
                    "id": f"mo2_btn:approve:{thread_id}:{draft.draft_id}:v{draft_ver}",
                    "title": "Approve",
                },
                {
                    "id": f"mo2_btn:edit:{thread_id}:{draft.draft_id}:v{draft_ver}",
                    "title": "Edit / Voice",
                },
                {
                    "id": f"mo2_btn:desktop:{thread_id}:{draft.draft_id}:v{draft_ver}",
                    "title": "Stage for Desktop",
                },
            ],
        }

    async def build_owner_router_reply(
        self,
        *,
        tenant_id: str,
        user_id: int,
        owner_phone_e164: str,
        text_body: str,
        interactive_reply_id: str | None = None,
        base_url_override: str | None = None,
    ) -> dict[str, Any]:
        """Handle an inbound owner message/button tap from `core_platform` `whatsapp_router` without double-sending."""
        now_utc = await self.record_owner_wa_activity(
            tenant_id=tenant_id,
            user_id=user_id,
            owner_phone_e164=owner_phone_e164,
        )
        eff_base_url = self.resolve_effective_base_url(base_url_override)
        btn_candidate = (interactive_reply_id or text_body or "").strip()
        match = _WA_BUTTON_ID_RE.match(btn_candidate)

        if match is not None:
            action = match.group("action")
            thread_id = match.group("thread_id")
            draft_id = match.group("draft_id")
            tapped_version = int(match.group("version"))
            resq_url = self._card_service.build_card_url(
                tenant_id=tenant_id,
                user_id=user_id,
                thread_id=thread_id,
                base_url=eff_base_url,
            )
            claims = VerifiedCardTokenClaims(
                tenant_id=tenant_id,
                user_id=user_id,
                thread_id=thread_id,
                jti=uuid.uuid4().hex,
                issued_at_utc=now_utc,
                expires_at_utc=now_utc,
            )

            if action == "vocal" or (action == "edit" and draft_id == "rollup"):
                vocal_url = self._build_vocal_url(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    eff_base_url=eff_base_url,
                )
                if self._cta_url_webview_mode:
                    return {
                        "outcome": "VOCAL_BRIEF_LINK_SENT",
                        "action": "vocal",
                        "thread_id": thread_id,
                        "vocal_url": vocal_url,
                        "resq_url": resq_url,
                        "cta_url_webview": True,
                        "header_text": "Elvis Audio Briefing",
                        "footer_text": "Opens inside WhatsApp",
                        "reply_message": "🎧 Tap below to start your hands-free Elvis Audio Briefing inside WhatsApp.",
                        "interactive_buttons": _build_cta_button_spec("Open Audio Brief", vocal_url),
                    }
                return {
                    "outcome": "VOCAL_BRIEF_LINK_SENT",
                    "action": "vocal",
                    "thread_id": thread_id,
                    "vocal_url": vocal_url,
                    "resq_url": resq_url,
                    "reply_message": f"🎧 Launch Hands-Free Elvis Vocal Briefing:\n{vocal_url}",
                }

            if action == "desktop":
                staged_slot = await self._card_service.stage_thread_for_desktop(claims)
                slot_iso = staged_slot["desktop_staged_slot_utc"]
                if self._cta_url_webview_mode:
                    return {
                        "outcome": "DESKTOP_SLOT_STAGED",
                        "action": action,
                        "thread_id": thread_id,
                        "desktop_staged_slot_utc": slot_iso,
                        "resq_url": resq_url,
                        "cta_url_webview": True,
                        "footer_text": "Opens inside WhatsApp",
                        "reply_message": f"🖥 Staged for Desktop Workspace ({slot_iso}).",
                        "interactive_buttons": _build_cta_button_spec("Open ResQ Deck", resq_url),
                    }
                return {
                    "outcome": "DESKTOP_SLOT_STAGED",
                    "action": action,
                    "thread_id": thread_id,
                    "desktop_staged_slot_utc": slot_iso,
                    "resq_url": resq_url,
                    "reply_message": (
                        f"🖥 Staged for Desktop Workspace ({slot_iso}).\n"
                        f"Open anytime in ResQ Deck: {resq_url}"
                    ),
                }

            if action in {"edit", "defer", "queue"}:
                if self._cta_url_webview_mode:
                    return {
                        "outcome": "RESQ_LINK_SENT",
                        "action": action,
                        "thread_id": thread_id,
                        "resq_url": resq_url,
                        "cta_url_webview": True,
                        "header_text": "ResQ Decision Deck",
                        "footer_text": "Opens inside WhatsApp",
                        "reply_message": "🗂 Tap below to review, dictate by voice, or approve directly inside WhatsApp.",
                        "interactive_buttons": _build_cta_button_spec("Open ResQ Deck", resq_url),
                    }
                msg = (
                    f"🗂 Launch ResQ Decision Deck (multi-card queue + live HTML5 voice dictation):\n{resq_url}"
                    if action == "queue" or draft_id == "rollup"
                    else f"🎙 Open ResQ Card to dictate or edit by voice directly on the page:\n{resq_url}"
                )
                return {
                    "outcome": "RESQ_LINK_SENT",
                    "action": action,
                    "thread_id": thread_id,
                    "resq_url": resq_url,
                    "reply_message": msg,
                }

            if action == "undo":
                try:
                    reverted, etag = await self._card_service.undo_draft_send(
                        claims,
                        draft_id=draft_id,
                        expected_draft_version=tapped_version,
                    )
                    return {
                        "outcome": "UNDO_SUCCEEDED",
                        "thread_id": thread_id,
                        "draft_version": reverted.draft_version,
                        "etag": etag,
                        "resq_url": resq_url,
                        "reply_message": (
                            f"↩️ Send cancelled (reverted to staged draft v{reverted.draft_version}).\n"
                            f"Edit in ResQ Card: {resq_url}"
                        ),
                    }
                except StaleCardVersionError:
                    return {
                        "outcome": "UNDO_WINDOW_EXPIRED",
                        "thread_id": thread_id,
                        "reply_message": "⚠️ Undo window (30s) has already elapsed.",
                    }

            # action == "approve"
            state = await self._card_service.render_card_state(claims)
            card_vm = state["card"]
            current_draft = card_vm.staged_draft
            if (
                state["superseded_by_external_send"]
                or current_draft is None
                or current_draft.draft_version != tapped_version
                or current_draft.draft_id != draft_id
            ):
                return await self._build_single_card_router_payload(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    thread_id=thread_id,
                    eff_base_url=eff_base_url,
                    outcome_prefix="STALE_CARD_REFRESHED",
                )

            has_hold = bool(_evaluate_wa_draft_hold_reasons(state, card_vm, current_draft))
            if has_hold:
                return await self._build_single_card_router_payload(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    thread_id=thread_id,
                    eff_base_url=eff_base_url,
                    outcome_prefix="REDIRECTED_TO_RESQ_LINK",
                )

            try:
                approval, etag = await self._card_service.approve_draft(
                    claims,
                    draft_id=current_draft.draft_id,
                    expected_draft_version=current_draft.draft_version,
                    dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
                )
            except StaleCardVersionError:
                return await self._build_single_card_router_payload(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    thread_id=thread_id,
                    eff_base_url=eff_base_url,
                    outcome_prefix="STALE_CARD_REFRESHED",
                )
            except MailOrganizerError as hold_err:
                return {
                    "outcome": "REDIRECTED_TO_RESQ_LINK",
                    "hold_error": type(hold_err).__name__,
                    "thread_id": thread_id,
                    "resq_url": resq_url,
                    "reply_message": (
                        f"Safety Hold ({type(hold_err).__name__}): Visual confirmation required.\n"
                        f"Open ResQ Card: {resq_url}"
                    ),
                }

            new_ver = int(approval["draft"]["draft_version"])
            return {
                "outcome": "APPROVED_UNDO_HOLD",
                "thread_id": thread_id,
                "draft_id": current_draft.draft_id,
                "new_draft_version": new_ver,
                "etag": etag,
                "reply_message": f"✅ Approved v{tapped_version}. Sending email in 30s unless you tap Undo.",
                "interactive_buttons": [
                    {
                        "id": f"mo2_btn:undo:{thread_id}:{current_draft.draft_id}:v{new_ver}",
                        "title": "Undo Send",
                    }
                ],
            }

        # Meta 2026 Layer-0 General-Purpose Chatbot policy refusal (0 LLM calls)
        if _is_off_topic_owner_prompt(text_body):
            return {
                "outcome": "OFF_TOPIC_REFUSE",
                "policy_verdict": "OFF_TOPIC_REFUSE",
                "reply_message": (
                    "Mail Organizer handles only your inbox triage, commitments, staff chases, "
                    "and reply approvals. Send 'triage' to view your top priority decisions."
                ),
            }

        # Direct "vocal brief" text shortcut
        low_text = (text_body or "").strip().lower()
        if low_text in {"vocal", "vocal brief", "voice brief", "audio brief", "commute"}:
            vocal_url = self._build_vocal_url(
                tenant_id=tenant_id,
                user_id=user_id,
                eff_base_url=eff_base_url,
            )
            if self._cta_url_webview_mode:
                return {
                    "outcome": "VOCAL_BRIEF_LINK_SENT",
                    "vocal_url": vocal_url,
                    "cta_url_webview": True,
                    "header_text": "Elvis Audio Briefing",
                    "footer_text": "Opens inside WhatsApp",
                    "reply_message": "🎧 Tap below to start your hands-free Elvis Audio Briefing inside WhatsApp.",
                    "interactive_buttons": _build_cta_button_spec("Open Audio Brief", vocal_url),
                }
            return {
                "outcome": "VOCAL_BRIEF_LINK_SENT",
                "vocal_url": vocal_url,
                "reply_message": f"🎧 Launch Hands-Free Elvis Vocal Briefing:\n{vocal_url}",
            }

        # Owner text query ("Hi", "triage", "digest", "queue", etc.): build live Action Queue digest
        cand_pairs, _ = await self._collect_action_queue_candidates(
            tenant_id=tenant_id,
            user_id=user_id,
        )
        ranked = rank_action_queue_candidates([c for c, _ in cand_pairs])
        watermark_by_tid = {c.thread_id: wm for c, wm in cand_pairs}
        swept_count = await self._count_auto_swept_threads(
            tenant_id=tenant_id, user_id=user_id
        )
        handled_count = await self._count_handled_summary_threads(
            tenant_id=tenant_id, user_id=user_id
        )

        if not ranked:
            q_summary = await self._card_service.resolve_queue_head_or_staged_summary(
                tenant_id=tenant_id,
                user_id=user_id,
            )
            desk_n = len(q_summary["desktop_staged_items"])
            nat_n = len(q_summary["native_draft_items"])
            staff_n = len(q_summary["awaiting_staff_items"])
            staged_parts: list[str] = []
            if desk_n > 0:
                staged_parts.append(f"🖥 Staged for Desktop: {desk_n}")
            if nat_n > 0:
                staged_parts.append(f"📝 Native Drafts: {nat_n}")
            if staff_n > 0:
                staged_parts.append(f"⏳ Awaiting Staff Reply: {staff_n}")
            staged_suffix = f"\n{' • '.join(staged_parts)}" if staged_parts else ""
            sweep_parts: list[str] = []
            if handled_count > 0:
                sweep_parts.append(f"📥 {handled_count} handled in ResQ summary")
            if swept_count > 0:
                sweep_parts.append(f"🧹 {swept_count} cleared")
            sweep_suffix = f"\n{' • '.join(sweep_parts)}" if sweep_parts else ""
            empty_msg = (
                f"✅ Mail Organizer Action Queue is clear (0 pending decisions)."
                f"{staged_suffix}{sweep_suffix}"
            )
            if self._cta_url_webview_mode and (desk_n + nat_n + staff_n) > 0:
                summary_url = self._card_service.build_card_url(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    thread_id=LIVE_QUEUE_HEAD_SENTINEL,
                    base_url=eff_base_url,
                )
                return {
                    "outcome": "QUEUE_EMPTY",
                    "swept_count": swept_count,
                    "resq_url": summary_url,
                    "cta_url_webview": True,
                    "header_text": "All Decisions Complete",
                    "footer_text": "Review deferred or staged items",
                    "reply_message": empty_msg,
                    "interactive_buttons": _build_cta_button_spec("View Staged Items", summary_url),
                }
            return {
                "outcome": "QUEUE_EMPTY",
                "swept_count": swept_count,
                "reply_message": empty_msg,
            }

        for item in ranked[:3]:
            wm = watermark_by_tid.get(item.thread_id)
            if wm:
                self._notified_watermarks[(tenant_id, user_id, item.thread_id)] = wm

        if len(ranked) == 1:
            return await self._build_single_card_router_payload(
                tenant_id=tenant_id,
                user_id=user_id,
                thread_id=ranked[0].thread_id,
                eff_base_url=eff_base_url,
                outcome_prefix="DIGEST_SINGLE",
            )

        top_items = list(ranked[:3])
        lead_tid = top_items[0].thread_id
        resq_url = self._card_service.build_card_url(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=(
                LIVE_QUEUE_HEAD_SENTINEL if self._cta_url_webview_mode else lead_tid
            ),
            base_url=eff_base_url,
        )
        digest_body = self._format_top3_digest_body(
            top_items=top_items,
            total_count=len(ranked),
            swept_count=swept_count,
            resq_url=resq_url,
            include_inline_url=not self._cta_url_webview_mode,
            handled_count=handled_count,
        )
        if self._cta_url_webview_mode:
            return {
                "outcome": "DIGEST_ROLLUP",
                "coalesced_count": len(ranked),
                "swept_count": swept_count,
                "preview_thread_ids": [c.thread_id for c in top_items],
                "resq_url": resq_url,
                "cta_url_webview": True,
                "header_text": f"Top {len(top_items)} of {len(ranked)} Decisions",
                "footer_text": "Opens inside WhatsApp",
                "reply_message": digest_body,
                "interactive_buttons": _build_cta_button_spec("Open ResQ Deck", resq_url),
            }
        return {
            "outcome": "DIGEST_ROLLUP",
            "coalesced_count": len(ranked),
            "swept_count": swept_count,
            "preview_thread_ids": [c.thread_id for c in top_items],
            "resq_url": resq_url,
            "header_text": f"Top {len(top_items)} of {len(ranked)} Decisions",
            "reply_message": digest_body,
            "interactive_buttons": [
                {
                    "id": f"mo2_btn:queue:{lead_tid}:rollup:v0",
                    "title": "Launch ResQ Deck",
                },
                {
                    "id": f"mo2_btn:vocal:{lead_tid}:rollup:v0",
                    "title": "Vocal Brief",
                },
            ],
        }

    async def dispatch_paced_owner_digest_if_due(
        self,
        *,
        tenant_id: str,
        user_id: int,
        owner_phone_e164: str,
        in_active_meeting: bool = False,
        continuous_busy_until_utc: datetime | None = None,
        next_meeting_start_utc: datetime | None = None,
        next_meeting_participants: Sequence[str] = (),
        in_quiet_hours: bool = False,
        base_url_override: str | None = None,
    ) -> dict[str, Any]:
        """Proactively push `PROC-U01` paced `k <= 3` digest or masked SLA preempt to the owner's WhatsApp (`GAP-06`)."""
        now_utc = self._clock.now_utc()
        norm_phone = normalize_phone_number(owner_phone_e164)
        cand_pairs, last_wa_dt = await self._collect_action_queue_candidates(
            tenant_id=tenant_id,
            user_id=user_id,
        )
        if (
            self._wa_adapter._is_custom_sandbox_graph()
            and not self._wa_adapter._should_use_sandbox_for_recipient(norm_phone)
            and not is_within_24h_service_window(last_wa_dt, now_utc)
        ):
            return {
                "dispatched": 0,
                "reason": "AWAITING_OWNER_24H_WA_SESSION",
            }
        unnotified: list[QueuedNotificationCandidate] = []
        watermark_by_tid: dict[str, str] = {}
        for cand, wm in cand_pairs:
            watermark_by_tid[cand.thread_id] = wm
            if self._notified_watermarks.get((tenant_id, user_id, cand.thread_id)) != wm:
                unnotified.append(cand)

        if not unnotified:
            return {"dispatched": 0, "reason": "NO_UNNOTIFIED_ACTION_CARDS"}

        pacing = evaluate_notification_pacing(
            now_utc,
            queued_cards=unnotified,
            in_active_meeting=in_active_meeting,
            continuous_busy_until_utc=continuous_busy_until_utc,
            next_meeting_start_utc=next_meeting_start_utc,
            next_meeting_participants=next_meeting_participants,
            in_quiet_hours=in_quiet_hours,
        )
        if pacing.disposition == DeliveryDisposition.HOLD_FOR_GAP_DIGEST or pacing.suppressed_by_dnd:
            return {
                "dispatched": 0,
                "disposition": pacing.disposition,
                "reason": pacing.reason,
            }

        target_ids = (
            pacing.coalesced_rollup_card_ids
            if pacing.coalesced_rollup_card_ids
            else pacing.released_card_ids
        )
        if not target_ids:
            return {
                "dispatched": 0,
                "disposition": pacing.disposition,
                "reason": pacing.reason or "NO_CARDS_RELEASED",
            }

        eff_base_url = self.resolve_effective_base_url(base_url_override)

        if (
            pacing.disposition == DeliveryDisposition.IMMEDIATE_MASKED_PREEMPT
            and pacing.masked_push_payload is not None
        ):
            lead_tid = target_ids[0]
            resq_url = self._card_service.build_card_url(
                tenant_id=tenant_id,
                user_id=user_id,
                thread_id=lead_tid,
                base_url=eff_base_url,
            )
            if self._cta_url_webview_mode:
                masked_cta_body = (
                    f"{pacing.masked_push_payload.title}\n"
                    f"{pacing.masked_push_payload.body}"
                )
                wa_msg_id = await self._wa_adapter.send_cta_url_card(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    recipient_phone_e164=norm_phone,
                    prompt_text=masked_cta_body,
                    display_text="Unlock ResQ Card",
                    url=resq_url,
                    footer_text="Opens inside WhatsApp",
                    last_inbound_utc=last_wa_dt,
                    now_utc=now_utc,
                )
            else:
                masked_body = (
                    f"{pacing.masked_push_payload.title}\n"
                    f"{pacing.masked_push_payload.body}\n"
                    f"Unlock Card: {resq_url}"
                )
                wa_msg_id = await self._wa_adapter.send_session_or_template_msg(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    recipient_phone_e164=norm_phone,
                    body_text=masked_body,
                    last_inbound_utc=last_wa_dt,
                    now_utc=now_utc,
                )
            lead_wm = watermark_by_tid.get(lead_tid)
            if lead_wm:
                self._notified_watermarks[(tenant_id, user_id, lead_tid)] = lead_wm
            entry = {
                "kind": "IMMEDIATE_MASKED_PREEMPT",
                "thread_id": lead_tid,
                "recipient_phone_e164": norm_phone,
                "resq_url": resq_url,
                "wa_msg_id": wa_msg_id,
            }
            self.outbound_wa_log.append(entry)
            return {
                "dispatched": 1,
                "disposition": pacing.disposition,
                "wa_msg_id": wa_msg_id,
                "resq_url": resq_url,
            }

        ranked_unnotified = rank_action_queue_candidates(unnotified)
        selected_cands = [c for c in ranked_unnotified if c.thread_id in set(target_ids)]
        if not selected_cands:
            selected_cands = list(ranked_unnotified[:3])

        if (
            pacing.disposition == DeliveryDisposition.HIGH_DELTA_ROLLUP
            or len(selected_cands) >= 2
        ):
            rollup_res = await self.send_wa_high_delta_rollup_card(
                tenant_id=tenant_id,
                user_id=user_id,
                owner_phone_e164=norm_phone,
                candidates=selected_cands,
                last_inbound_utc=last_wa_dt,
                base_url_override=eff_base_url,
            )
            wa_id = str(rollup_res.get("wa_msg_id", ""))
            for cand in selected_cands[:3]:
                cand_wm = watermark_by_tid.get(cand.thread_id)
                if cand_wm:
                    self._notified_watermarks[(tenant_id, user_id, cand.thread_id)] = cand_wm
            return {
                "dispatched": 1,
                "disposition": pacing.disposition,
                "wa_msg_id": wa_id,
                "resq_url": rollup_res.get("resq_url"),
            }

        lead_cand = selected_cands[0]
        crit_res = await self.send_wa_critical_card(
            tenant_id=tenant_id,
            user_id=user_id,
            owner_phone_e164=norm_phone,
            thread_id=lead_cand.thread_id,
            last_inbound_utc=last_wa_dt,
            base_url_override=eff_base_url,
        )
        wa_id = str(crit_res.get("wa_msg_id", ""))
        single_wm = watermark_by_tid.get(lead_cand.thread_id)
        if single_wm:
            self._notified_watermarks[(tenant_id, user_id, lead_cand.thread_id)] = single_wm
        return {
            "dispatched": 1,
            "disposition": pacing.disposition,
            "wa_msg_id": wa_id,
            "resq_url": crit_res.get("resq_url"),
        }

    async def handle_wa_owner_voice_note(
        self,
        *,
        tenant_id: str,
        user_id: int,
        owner_phone_e164: str,
        thread_id: str,
        audio_bytes: bytearray,
        mime_type: str = "audio/ogg",
    ) -> dict[str, Any]:
        """Transcribe owner WA voice note in RAM (`0` disk bytes) & send Readback Preview Card."""
        now_utc = self._clock.now_utc()
        try:
            proof_sha = hashlib.sha256(
                f"wa_owner_voice|{tenant_id}|{user_id}|{thread_id}".encode("utf-8")
            ).hexdigest()
            consent = ConsentProofEnvelope(
                channel=ChannelKind.WHATSAPP,
                external_ref_id=f"wa_voice:{thread_id}",
                policy_mode=DpdpConsentMode.ALL_PARTY_CONSENT,
                all_parties_consented=True,
                proof_payload_sha256=proof_sha,
                recorded_at_utc=now_utc,
            )
            tr = await self._audio_port.transcribe_and_zero_ram_buffer(
                audio_bytes, mime_type, consent
            )
            retracted_gist = strip_self_corrections(tr.transcript_text)
        finally:
            ram_zeroed = zero_ram_audio_buffer(audio_bytes)

        claims = VerifiedCardTokenClaims(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=thread_id,
            jti=uuid.uuid4().hex,
            issued_at_utc=now_utc,
            expires_at_utc=now_utc,
        )
        staged, etag = await self._card_service.stage_draft_update(
            claims,
            raw_voice_gist=retracted_gist,
        )
        preview_card = await self.send_wa_critical_card(
            tenant_id=tenant_id,
            user_id=user_id,
            owner_phone_e164=owner_phone_e164,
            thread_id=thread_id,
            last_inbound_utc=now_utc,
        )
        return {
            "outcome": "VOICE_GIST_PREVIEW_STAGED",
            "ram_buffer_zeroed": ram_zeroed,
            "draft": staged.model_dump(mode="json"),
            "etag": etag,
            "preview_card": preview_card,
        }

    # ------------------------------------------------------------------------
    # 3. Async Staff-Chase Validation (`JEV-04` `PriorityLane.HIGH`, `STEP_05A` § 4)
    # ------------------------------------------------------------------------

    async def process_staff_chase_reply_jev04(
        self,
        *,
        tenant_id: str,
        user_id: int,
        chase_id: str,
        staff_phone_or_email: str,
        reply_text: str,
        expected_amount: float | None = None,
        entity_slot_key: str = "staff_verified_answer",
    ) -> dict[str, Any]:
        """Classify staff reply via `JEV-04` (`HIGH` lane) and update chase, atoms & thread barrier."""
        now_utc = self._clock.now_utc()
        specs = build_jev04_wa_and_chase_guard_specs()

        decision: Jev04WaChaseDecision
        if self._inference_port is not None:
            raw_jev = await self._inference_port.classify_jev_heads(
                call_id=f"jev04_{chase_id}",
                lane=PriorityLane.HIGH,
                text=reply_text,
                context=f"expected_amount={expected_amount}",
                specs=specs,
            )
            decision = parse_jev04_wa_chase_result(raw_jev)
        else:
            # Deterministic fallback classifier when TriEngineInferencePort is not wired
            low = reply_text.strip().lower()
            detected_nums = [
                float(m.group("num").replace(",", ""))
                for m in _AMOUNT_TOKEN_RE.finditer(reply_text)
            ]
            if any(
                phrase in low
                for phrase in ("checking", "will get back", "looking into", "give me 10")
            ):
                fallback_ans = "PARTIAL_ACK"
            elif (
                expected_amount is not None
                and detected_nums
                and all(abs(n - expected_amount) > 1e-3 for n in detected_nums)
            ):
                fallback_ans = "AMOUNT_MISMATCH"
            else:
                fallback_ans = "COMPLETE_ANSWER"
            decision = parse_jev04_wa_chase_result(
                {"q1_policy": "BUSINESS_IN_SCOPE", "q2_chase_ans": fallback_ans}
            )

        if decision.policy_verdict == "OFF_TOPIC_REFUSE":
            return {
                "policy_verdict": "OFF_TOPIC_REFUSE",
                "chase_id": chase_id,
                "mutated": False,
            }

        keys = self._card_service.resolve_keys(tenant_id, user_id)
        async with self._card_service.open_vault_session(
            tenant_id, user_id, write=True
        ) as session:
            draft_repo = DraftAndChaseRepo(
                session, self._card_service._cipher, keys, clock=self._clock
            )
            thr_repo = ThreadAndEventRepo(
                session, self._card_service._cipher, keys, clock=self._clock
            )
            atom_repo = SemanticAtomAndFactRepo(
                session, self._card_service._cipher, keys, clock=self._clock
            )

            if decision.chase_answer_kind == "PARTIAL_ACK":
                updated_chase, _ = draft_repo.record_chase_reply_and_check_barrier(
                    chase_id,
                    reply_text,
                    new_status=StaffChaseStatus.PENDING_REPLY,
                    now_utc=now_utc,
                )
                thr = thr_repo.get_thread_by_id(updated_chase.thread_id)
                return {
                    "chase_answer_kind": "PARTIAL_ACK",
                    "chase_status": updated_chase.status.value,
                    "workflow_state": (
                        thr.workflow_state.value
                        if thr is not None
                        else ThreadWorkflowState.AWAITING_INTERNAL_INPUT.value
                    ),
                    "barrier_complete": False,
                }

            if decision.chase_answer_kind == "AMOUNT_MISMATCH":
                updated_chase, _ = draft_repo.record_chase_reply_and_check_barrier(
                    chase_id,
                    reply_text,
                    new_status=StaffChaseStatus.AMOUNT_MISMATCH_HOLD,
                    now_utc=now_utc,
                )
                thr = thr_repo.get_thread_by_id(updated_chase.thread_id)
                ov = self._card_service.get_thread_overlay(
                    tenant_id, user_id, updated_chase.thread_id
                )
                ov.explicit_amount_mismatch_hold = True
                ov.amount_mismatch_summary = (
                    f"Staff reply '{reply_text}' disagrees with expected baseline {expected_amount}."
                )
                if thr is not None:
                    thr = thr_repo.upsert_thread(
                        external_thread_id=ov.external_thread_id,
                        channel=thr.channel,
                        dek_scope=thr.dek_scope,
                        ui_zone=thr.ui_zone,
                        workflow_state=ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
                        recipient_action=thr.recipient_action,
                        urgency_tier=thr.urgency_tier,
                        subject=thr.subject,
                        project_id=thr.project_id,
                        situation_id=thr.situation_id,
                        managerial_mode=thr.managerial_mode,
                        ball_in_court=BallInCourt.USER,
                        pre_t0_bucket=thr.pre_t0_bucket,
                        is_bcc_recipient=thr.is_bcc_recipient,
                        allow_one_tap_approve=False,
                        sla_due_utc=thr.sla_due_utc,
                        resurface_at_utc=thr.resurface_at_utc,
                        desktop_staged_slot_utc=thr.desktop_staged_slot_utc,
                        card_summary=thr.card_summary,
                        precomputed_diff=thr.precomputed_diff,
                        cnt_rev_rows=thr.cnt_rev_rows,
                        loss_aversion_banner=thr.loss_aversion_banner,
                        thread_id=thr.thread_id,
                        now_utc=now_utc,
                    )

                clarification = (
                    "Quick check: the figure you shared differs from our thread baseline — "
                    "please confirm which exact amount is authoritative."
                )
                if staff_phone_or_email.startswith("+"):
                    await self._wa_adapter.send_session_or_template_msg(
                        tenant_id=tenant_id,
                        user_id=user_id,
                        recipient_phone_e164=staff_phone_or_email,
                        body_text=clarification,
                        last_inbound_utc=now_utc,
                        now_utc=now_utc,
                    )
                return {
                    "chase_answer_kind": "AMOUNT_MISMATCH",
                    "chase_status": StaffChaseStatus.AMOUNT_MISMATCH_HOLD.value,
                    "workflow_state": ThreadWorkflowState.AWAITING_INTERNAL_INPUT.value,
                    "clarification_sent": clarification,
                    "barrier_complete": False,
                }

            # COMPLETE_ANSWER (or AMBIGUOUS_TARGET)
            if decision.chase_answer_kind == "AMBIGUOUS_TARGET":
                updated_chase, _ = draft_repo.record_chase_reply_and_check_barrier(
                    chase_id,
                    reply_text,
                    new_status=StaffChaseStatus.AMBIGUOUS_DISAMBIG,
                    now_utc=now_utc,
                )
                return {
                    "chase_answer_kind": "AMBIGUOUS_TARGET",
                    "chase_status": updated_chase.status.value,
                    "workflow_state": ThreadWorkflowState.AWAITING_INTERNAL_INPUT.value,
                    "barrier_complete": False,
                }

            updated_chase, barrier_complete = draft_repo.record_chase_reply_and_check_barrier(
                chase_id,
                reply_text,
                new_status=StaffChaseStatus.ANSWERED,
                now_utc=now_utc,
            )
            thr = thr_repo.get_thread_by_id(updated_chase.thread_id)
            ov = self._card_service.get_thread_overlay(
                tenant_id, user_id, updated_chase.thread_id
            )
            scope = thr.dek_scope if thr is not None else DekScope.WORK
            atom = SemanticAtomDto(
                atom_id=f"atom_o1_{chase_id}",
                project_id=thr.project_id if thr else None,
                situation_id=thr.situation_id if thr else None,
                source_event_id=f"ev_chase_{chase_id}",
                speaker_contact_id=updated_chase.staff_contact_id,
                dek_scope=scope,
                atom_kind=AtomKind.FACT,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                freshness_ttl_hours=None,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                entity_slot_key=entity_slot_key,
                cnt_baseline_value=str(expected_amount) if expected_amount is not None else None,
                rev_current_value=reply_text.strip(),
                citation_prose_atom=f"Staff verified ({entity_slot_key}): {reply_text.strip()}",
                evidence_quote_span=reply_text.strip()[:200],
                believed_by_contact_ids=(updated_chase.staff_contact_id,),
                valid_from_utc=now_utc,
                valid_until_utc=None,
            )
            # Ensure referential source event exists if foreign-key pragma is active
            if session.get(InteractionEventModel, atom.source_event_id) is None and thr is not None:
                thr_repo.append_event(
                    thread_id=thr.thread_id,
                    external_msg_id=f"wamid_{chase_id}",
                    root_claim_hash=hashlib.sha256(reply_text.encode("utf-8")).hexdigest(),
                    direction=EventDirection.INBOUND,
                    channel=ChannelKind.WHATSAPP,
                    dek_scope=scope,
                    occurred_at_utc=now_utc,
                    raw_body=reply_text,
                    normalized_text=reply_text.strip(),
                    situation_id=thr.situation_id,
                    project_id=thr.project_id,
                    sender_contact_id=updated_chase.staff_contact_id,
                    event_id=atom.source_event_id,
                )
            atom_repo.insert_atom(atom, recorded_at_utc=now_utc)

            new_wf = (
                ThreadWorkflowState.READY_TO_SEND
                if barrier_complete
                else ThreadWorkflowState.AWAITING_INTERNAL_INPUT
            )
            if thr is not None:
                thr = thr_repo.upsert_thread(
                    external_thread_id=ov.external_thread_id,
                    channel=thr.channel,
                    dek_scope=thr.dek_scope,
                    ui_zone=thr.ui_zone,
                    workflow_state=new_wf,
                    recipient_action=thr.recipient_action,
                    urgency_tier=thr.urgency_tier,
                    subject=thr.subject,
                    project_id=thr.project_id,
                    situation_id=thr.situation_id,
                    managerial_mode=thr.managerial_mode,
                    ball_in_court=BallInCourt.USER if barrier_complete else BallInCourt.DELEGATEE,
                    pre_t0_bucket=thr.pre_t0_bucket,
                    is_bcc_recipient=thr.is_bcc_recipient,
                    allow_one_tap_approve=barrier_complete,
                    sla_due_utc=thr.sla_due_utc,
                    resurface_at_utc=thr.resurface_at_utc,
                    desktop_staged_slot_utc=thr.desktop_staged_slot_utc,
                    card_summary=thr.card_summary,
                    precomputed_diff=thr.precomputed_diff,
                    cnt_rev_rows=thr.cnt_rev_rows,
                    loss_aversion_banner=thr.loss_aversion_banner,
                    thread_id=thr.thread_id,
                    now_utc=now_utc,
                )

            return {
                "chase_answer_kind": "COMPLETE_ANSWER",
                "chase_status": StaffChaseStatus.ANSWERED.value,
                "atom_id": atom.atom_id,
                "barrier_complete": barrier_complete,
                "workflow_state": new_wf.value,
            }

    # ------------------------------------------------------------------------
    # 4. DPDP Consent-Gated Call & Meeting Webhook Helper
    # ------------------------------------------------------------------------

    async def ingest_audio_transcript_webhook(
        self,
        *,
        channel: ChannelKind,
        job_kind: QueueJobKind,
        headers: Mapping[str, str],
        raw_body: bytes,
    ) -> dict[str, Any]:
        """Verify HMAC + DPDP `ConsentProofEnvelope`, log `mo2_consent_audit`, zero RAM & enqueue."""
        if not verify_transcript_webhook_signature(
            headers, raw_body, self._transcript_webhook_secret
        ):
            raise MissingApprovalSignatureError(
                "Invalid or missing HMAC-SHA256 signature on audio webhook."
            )

        payload_obj = json.loads(raw_body.decode("utf-8")) if raw_body else {}
        if not isinstance(payload_obj, Mapping):
            raise ValueError("Audio webhook body must be a JSON object.")

        now_utc = self._clock.now_utc()
        normalized = normalize_meeting_webhook_payload(
            payload_obj,
            channel=channel,
            now_utc=now_utc,
        )
        tenant_id = normalized.tenant_id
        user_id = normalized.user_id

        inline_audio: bytearray | None = (
            bytearray(normalized.inline_audio_bytes)
            if normalized.inline_audio_bytes
            else None
        )

        try:
            consent_env = normalized.consent
            if consent_env is None:
                await self._record_denied_consent_audit(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    channel=channel,
                    external_ref_id=normalized.consent_denial_external_ref_id,
                    policy_mode=normalized.consent_denial_policy_mode,
                    proof_sha256=normalized.consent_denial_proof_sha256,
                    recorded_at_utc=now_utc,
                )
                raise ConsentRequiredError("Missing DPDP ConsentProofEnvelope on audio webhook.")

            try:
                enforce_dpdp_consent(consent_env)
                if not consent_env.all_parties_consented:
                    raise ConsentRequiredError(
                        "DPDP consent denied: all_parties_consented is False."
                    )
            except ConsentRequiredError:
                await self._record_denied_consent_audit(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    channel=channel,
                    external_ref_id=consent_env.external_ref_id,
                    policy_mode=consent_env.policy_mode,
                    proof_sha256=(
                        consent_env.proof_payload_sha256
                        if len(consent_env.proof_payload_sha256) == 64
                        else hashlib.sha256(
                            consent_env.proof_payload_sha256.encode("utf-8")
                        ).hexdigest()
                    ),
                    recorded_at_utc=now_utc,
                )
                raise

            # Record granted DPDP consent in mo2_consent_audit
            keys = self._card_service.resolve_keys(tenant_id, user_id)
            async with self._card_service.open_vault_session(
                tenant_id, user_id, write=True
            ) as session:
                prof_repo = VaultProfileAndConsentRepo(
                    session, self._card_service._cipher, keys, clock=self._clock
                )
                prof_repo.record_consent_audit(consent_env)

            # Transcribe in RAM (if inline audio provided) and zero-wipe bytearray
            transcript_text = normalized.transcript_text
            if inline_audio is not None:
                tr_res = await self._audio_port.transcribe_and_zero_ram_buffer(
                    inline_audio,
                    normalized.mime_type,
                    consent_env,
                )
                transcript_text = tr_res.transcript_text

            job_payload_dict: dict[str, Any] = {
                "tenant_id": tenant_id,
                "user_id": user_id,
                "provider": normalized.provider,
                "channel": channel.value,
                "external_ref_id": consent_env.external_ref_id,
                "transcript_text": transcript_text,
                "consent_proof_sha256": consent_env.proof_payload_sha256,
            }
            if normalized.subject:
                job_payload_dict["subject"] = normalized.subject
            if normalized.speaker_name:
                job_payload_dict["speaker_name"] = normalized.speaker_name
            if normalized.counterparty_handle:
                job_payload_dict["counterparty_handle"] = normalized.counterparty_handle
            if normalized.occurred_at_utc:
                job_payload_dict["occurred_at_utc"] = normalized.occurred_at_utc
            if normalized.recap_highlights:
                job_payload_dict["recap_highlights"] = list(normalized.recap_highlights)
            if normalized.recap_topic_minutes:
                job_payload_dict["recap_topic_minutes"] = dict(normalized.recap_topic_minutes)
            if normalized.action_items:
                job_payload_dict["action_items"] = [dict(x) for x in normalized.action_items]

            job_payload = json.dumps(job_payload_dict, separators=(",", ":"))
            job_id = await self._inbound_queue.enqueue_idempotent(
                tenant_id=tenant_id,
                user_id=user_id,
                job_kind=job_kind,
                idempotency_key=f"{job_kind.value}|{tenant_id}|{consent_env.external_ref_id}",
                payload_json=job_payload,
                priority=3,
            )
            return {
                "status": "ACCEPTED",
                "provider": normalized.provider,
                "job_id": job_id,
                "job_kind": job_kind.value,
                "ram_buffer_zeroed": True,
            }
        finally:
            if inline_audio is not None:
                zero_ram_audio_buffer(inline_audio)

    async def _record_denied_consent_audit(
        self,
        *,
        tenant_id: str,
        user_id: int,
        channel: ChannelKind,
        external_ref_id: str,
        policy_mode: DpdpConsentMode,
        proof_sha256: str,
        recorded_at_utc: datetime,
    ) -> None:
        keys = self._card_service.resolve_keys(tenant_id, user_id)
        async with self._card_service.open_vault_session(
            tenant_id, user_id, write=True
        ) as session:
            ext_hmac = self._card_service._cipher.blind_hmac(external_ref_id, keys.k_hmac)
            session.add(
                ConsentAuditModel(
                    audit_id=str(uuid.uuid4()),
                    channel=channel.value,
                    external_ref_hmac=ext_hmac,
                    policy_mode=policy_mode.value,
                    consent_granted=0,
                    proof_sha256=proof_sha256[:64].ljust(64, "0"),
                    recorded_at_utc=format_utc_iso(recorded_at_utc),
                )
            )
            session.flush()

    def verify_export_upload_auth(self, request: Request) -> tuple[str, int]:
        """Verify signed bearer JWT or export upload token for `/webhooks/omnichannel/whatsapp-export`."""
        auth_hdr = (request.headers.get("Authorization") or "").strip()
        raw_tok = ""
        if auth_hdr.lower().startswith("bearer "):
            raw_tok = auth_hdr[7:].strip()
        elif request.headers.get("X-Export-Token"):
            raw_tok = str(request.headers["X-Export-Token"]).strip()
        elif request.query_params.get("token"):
            raw_tok = str(request.query_params["token"]).strip()

        if not raw_tok:
            raise MissingApprovalSignatureError(
                "Missing signed token on WhatsApp export upload."
            )

        # 1. Check dedicated mo2_wa_export HS256 JWT (or short ticket) against ClockPort
        resolved_tok = raw_tok
        if raw_tok.startswith("r_") and "." not in raw_tok:
            try:
                resolved_tok = resolve_card_token_or_short_ticket(raw_tok)
            except MissingApprovalSignatureError:
                resolved_tok = raw_tok
        elif raw_tok.startswith("v_") and "." not in raw_tok:
            try:
                resolved_tok = resolve_vocal_token_or_short_ticket(raw_tok)
            except MissingApprovalSignatureError:
                resolved_tok = raw_tok
        try:
            decoded: dict[str, Any] = jwt.decode(
                resolved_tok,
                _jwt_signing_key(self._jwt_secret),
                algorithms=["HS256"],
                options={"verify_exp": False, "verify_nbf": False, "verify_iat": False},
            )
            now_ts = int(self._clock.now_utc().timestamp())
            exp_ts = int(decoded.get("exp", 0))
            if exp_ts > now_ts and decoded.get("purpose") in {
                WA_EXPORT_JWT_PURPOSE,
                "mo2_mobile_card",
                "mo2_vocal_brief",
            }:
                return (
                    str(decoded.get("tenant_id", "default_tenant")),
                    int(decoded.get("user_id", decoded.get("sub", 1))),
                )
        except jwt.InvalidTokenError:
            pass

        # 2. Fallback to platform web JWT verification
        sec_ctx = verify_jwt_token(raw_tok, secret_key=_jwt_secret(self._jwt_secret))
        if sec_ctx is not None and sec_ctx.is_authenticated:
            uid = int(sec_ctx.principal_id) if sec_ctx.principal_id.isdigit() else 1
            return (sec_ctx.tenant_id, uid)

        raise MissingApprovalSignatureError("Invalid or expired WhatsApp export upload token.")


# ============================================================================
# FastAPI Omnichannel Webhook Router Factory (`PROC-U04`)
# ============================================================================


def create_whatsapp_and_webhook_router(
    service: WhatsAppSurfaceService | None = None,
) -> APIRouter:
    """Create the `PROC-U04` FastAPI `APIRouter` for `/webhooks/omnichannel/*`."""
    svc = service if service is not None else WhatsAppSurfaceService()
    router = APIRouter(tags=["omnichannel_webhooks"])
    router.state_service = svc  # type: ignore[attr-defined]

    @router.get("/webhooks/omnichannel/whatsapp-coex")
    async def get_whatsapp_hub_challenge(
        hub_mode: str = Query(default="", alias="hub.mode"),
        hub_verify_token: str = Query(default="", alias="hub.verify_token"),
        hub_challenge: str = Query(default="", alias="hub.challenge"),
    ) -> Response:
        expected = svc._meta_verify_token
        if (
            hub_mode == "subscribe"
            and hub_verify_token
            and expected
            and hmac.compare_digest(
                hub_verify_token.encode("utf-8"), expected.encode("utf-8")
            )
        ):
            return PlainTextResponse(content=hub_challenge, status_code=200)
        return JSONResponse(
            status_code=403,
            content={"error_code": "INVALID_HUB_VERIFY_TOKEN", "http_status": 403},
        )

    @router.post("/webhooks/omnichannel/whatsapp-coex")
    async def post_whatsapp_coex_webhook(request: Request) -> Response:
        t0 = time.perf_counter()
        raw_body = await request.body()
        headers_dict = {k: v for k, v in request.headers.items()}

        if not verify_meta_hub_signature(
            headers_dict, raw_body, app_secret=svc._meta_app_secret
        ):
            return JSONResponse(
                status_code=403,
                content={
                    "error_code": "INVALID_META_HUB_SIGNATURE",
                    "http_status": 403,
                    "message": "Meta X-Hub-Signature-256 verification failed.",
                },
            )

        payload_obj = json.loads(raw_body.decode("utf-8")) if raw_body else {}
        if not isinstance(payload_obj, Mapping):
            return JSONResponse(status_code=400, content={"error_code": "INVALID_JSON"})

        tenant_id = str(
            request.headers.get("X-Tenant-Id")
            or payload_obj.get("tenant_id")
            or "default_tenant"
        )
        user_id = int(request.headers.get("X-User-Id") or payload_obj.get("user_id") or 1)
        now_utc = svc.clock.now_utc()

        events = parse_wa_coex_events(
            tenant_id, user_id, payload_obj, reference_utc=now_utc
        )
        queued_job_ids: list[str] = []
        interactive_outcomes: list[dict[str, Any]] = []

        for ev in events:
            job_id = await svc.inbound_queue.enqueue_idempotent(
                tenant_id=tenant_id,
                user_id=user_id,
                job_kind=QueueJobKind.WA_INBOUND,
                idempotency_key=ev.idempotency_key,
                payload_json=ev.model_dump_json(),
                priority=2,
            )
            queued_job_ids.append(job_id)

            btn_id = (
                ev.envelope.headers_map.get("X-WA-Interactive-Id")
                or ev.envelope.headers_map.get("X-WA-Button-Payload")
                or ""
            )
            if btn_id.startswith("mo2_btn:"):
                try:
                    tap_res = await svc.handle_wa_interactive_button_tap(
                        tenant_id=tenant_id,
                        user_id=user_id,
                        owner_phone_e164=ev.envelope.sender_handle,
                        button_id=btn_id,
                        last_inbound_utc=ev.envelope.occurred_at_utc,
                    )
                except MailOrganizerError as tap_exc:
                    tap_res = {
                        "outcome": "TAP_REJECTED",
                        **tap_exc.to_error_payload(),
                    }
                interactive_outcomes.append(tap_res)

        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        return JSONResponse(
            status_code=200,
            content={
                "status": "OK",
                "queued_count": len(queued_job_ids),
                "queued_job_ids": queued_job_ids,
                "interactive_outcomes": interactive_outcomes,
                "ingress_ms": elapsed_ms,
            },
        )

    @router.post("/webhooks/omnichannel/whatsapp-export")
    async def post_whatsapp_export_zip(request: Request) -> Response:
        t0 = time.perf_counter()
        try:
            tenant_id, user_id = svc.verify_export_upload_auth(request)
            raw_bytes = await request.body()
            zip_meta = validate_whatsapp_zip_header_fast(raw_bytes)

            zip_sha = hashlib.sha256(raw_bytes).hexdigest()
            payload_json = json.dumps(
                {
                    "tenant_id": tenant_id,
                    "user_id": user_id,
                    "zip_sha256": zip_sha,
                    "zip_b64": base64.b64encode(raw_bytes).decode("ascii"),
                    **zip_meta,
                },
                separators=(",", ":"),
            )
            job_id = await svc.inbound_queue.enqueue_idempotent(
                tenant_id=tenant_id,
                user_id=user_id,
                job_kind=QueueJobKind.WA_ZIP_IMPORT,
                idempotency_key=f"wa_zip|{tenant_id}|{user_id}|{zip_sha}",
                payload_json=payload_json,
                priority=7,
            )
            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
            return JSONResponse(
                status_code=202,
                content={
                    "status": "ACCEPTED",
                    "job_id": job_id,
                    "job_kind": QueueJobKind.WA_ZIP_IMPORT.value,
                    "ingress_ms": elapsed_ms,
                    **zip_meta,
                },
            )
        except MailOrganizerError as exc:
            return JSONResponse(
                status_code=exc.http_status or 403,
                content=exc.to_error_payload(),
            )
        except WhatsAppZipSafetyError as exc:
            return JSONResponse(
                status_code=422,
                content={
                    "error_code": "INVALID_WHATSAPP_EXPORT_ZIP",
                    "http_status": 422,
                    "message": str(exc),
                },
            )

    @router.post("/webhooks/omnichannel/calls")
    async def post_calls_transcript_webhook(request: Request) -> Response:
        raw_body = await request.body()
        headers_dict = {k: v for k, v in request.headers.items()}
        try:
            res = await svc.ingest_audio_transcript_webhook(
                channel=ChannelKind.VOICE_CALL,
                job_kind=QueueJobKind.CALL_TRANSCRIPT,
                headers=headers_dict,
                raw_body=raw_body,
            )
            return JSONResponse(status_code=202, content=res)
        except MailOrganizerError as exc:
            return JSONResponse(
                status_code=exc.http_status or 403,
                content=exc.to_error_payload(),
            )

    @router.post("/webhooks/omnichannel/meetings")
    async def post_meetings_transcript_webhook(request: Request) -> Response:
        raw_body = await request.body()
        headers_dict = {k: v for k, v in request.headers.items()}
        try:
            res = await svc.ingest_audio_transcript_webhook(
                channel=ChannelKind.MEETING_AUDIO,
                job_kind=QueueJobKind.MEETING_TRANSCRIPT,
                headers=headers_dict,
                raw_body=raw_body,
            )
            return JSONResponse(status_code=202, content=res)
        except MailOrganizerError as exc:
            return JSONResponse(
                status_code=exc.http_status or 403,
                content=exc.to_error_payload(),
            )

    return router


__all__ = [
    "WA_EXPORT_JWT_PURPOSE",
    "MAX_WEBHOOK_INGRESS_MS",
    "InMemoryDurableInboundQueue",
    "WhatsAppSurfaceService",
    "validate_whatsapp_zip_header_fast",
    "generate_wa_export_upload_token",
    "create_whatsapp_and_webhook_router",
]
