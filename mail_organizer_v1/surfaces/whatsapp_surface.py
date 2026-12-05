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
    EpistemicStatus,
    EventDirection,
    FactVolatility,
    MemoryTier,
    Polarity,
    PriorityLane,
    QueueJobKind,
    QueueJobStatus,
    StaffChaseStatus,
    ThreadWorkflowState,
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
from mail_organizer_v1.domain.pacing_and_breaker import QueuedNotificationCandidate
from mail_organizer_v1.normalizers.spoken_normalizer import strip_self_corrections
from mail_organizer_v1.platform_ext.media_and_embedding_bridge import zero_ram_audio_buffer
from mail_organizer_v1.platform_ext.vault_pool import format_utc_iso
from mail_organizer_v1.platform_ext.wa_coex_ingress import (
    parse_wa_coex_events,
    verify_meta_hub_signature,
)
from mail_organizer_v1.storage.repositories import (
    DraftAndChaseRepo,
    SemanticAtomAndFactRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
)
from mail_organizer_v1.storage.vault_models import (
    ConsentAuditModel,
    InteractionEventModel,
)
from mail_organizer_v1.surfaces.mobile_card_routes import (
    MobileCardSurfaceService,
    StaleCardVersionError,
    VerifiedCardTokenClaims,
    has_promised_attachment_cue,
)

WA_EXPORT_JWT_PURPOSE: Final[str] = "mo2_wa_export"
MAX_WEBHOOK_INGRESS_MS: Final[float] = 100.0

_WA_BUTTON_ID_RE: Final[re.Pattern[str]] = re.compile(
    r"^mo2_btn:(?P<action>approve|edit|defer|undo):(?P<thread_id>[^:]+):(?P<draft_id>[^:]+):v(?P<version>\d+)$"
)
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
        inbound_queue: DurableInboundQueuePort | None = None,
        whatsapp_adapter: WhatsAppAdapter | None = None,
        audio_port: EphemeralAudioPort | None = None,
        inference_port: TriEngineInferencePort | None = None,
        meta_verify_token: str | None = None,
        meta_app_secret: str | None = None,
        transcript_webhook_secret: str = "mo2_transcript_hmac_secret",
        jwt_secret: str | None = None,
        base_url: str = "https://resq.mailorganizer.local",
        clock: ClockPort | None = None,
    ) -> None:
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._card_service = (
            card_service
            if card_service is not None
            else MobileCardSurfaceService(clock=self._clock, jwt_secret=jwt_secret)
        )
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
        self.outbound_wa_log: list[dict[str, Any]] = []

    @property
    def card_service(self) -> MobileCardSurfaceService:
        return self._card_service

    @property
    def inbound_queue(self) -> DurableInboundQueuePort:
        return self._inbound_queue

    @property
    def clock(self) -> ClockPort:
        return self._clock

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
    ) -> dict[str, Any]:
        """Send a single critical 3-button interactive WA card (or redirect/template when required)."""
        now_utc = self._clock.now_utc()
        norm_phone = normalize_phone_number(owner_phone_e164)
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
            base_url=self._base_url,
        )

        has_safety_hold = bool(
            state["has_amount_mismatch_hold"]
            or state["missing_promised_attachment"]
            or card_vm.is_bcc_recipient
            or card_vm.complexity_mode != ComplexityMode.MOBILE_1TAP_SAFE
            or draft is None
            or draft.unshared_cloud_link_warning
            or draft.draft_mode == DraftMode.OWNER_WORDS_TALKING_POINTS
        )

        within_24h = is_within_24h_service_window(last_inbound_utc, now_utc)
        draft_id = draft.draft_id if draft is not None else "none"
        draft_ver = draft.draft_version if draft is not None else 0

        if has_safety_hold:
            hold_reasons: list[str] = []
            if state["has_amount_mismatch_hold"]:
                hold_reasons.append("AMOUNT_MISMATCH_HOLD")
            if state["missing_promised_attachment"]:
                hold_reasons.append("MISSING_PROMISED_ATTACHMENT")
            if card_vm.is_bcc_recipient:
                hold_reasons.append("BCC_LOCK")
            if draft is not None and draft.unshared_cloud_link_warning:
                hold_reasons.append("UNSHARED_CLOUD_LINK")
            if draft is not None and draft.draft_mode == DraftMode.OWNER_WORDS_TALKING_POINTS:
                hold_reasons.append("OWNER_WORDS_REQUIRED")
            if card_vm.complexity_mode != ComplexityMode.MOBILE_1TAP_SAFE:
                hold_reasons.append(card_vm.complexity_mode.value)

            body_text = (
                f"[{card_vm.urgency_tier.value}] {state['subject']}\n"
                f"Safety Hold ({', '.join(hold_reasons)}): Interactive visual review required.\n"
                f"Open ResQ Card: {resq_url}"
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
                "wa_msg_id": msg_id,
                "etag": state["etag"],
            }
            self.outbound_wa_log.append(entry)
            return entry

        assert draft is not None
        buttons = [
            (f"mo2_btn:approve:{thread_id}:{draft_id}:v{draft_ver}", "Approve"),
            (f"mo2_btn:edit:{thread_id}:{draft_id}:v{draft_ver}", "Edit / Voice"),
            (f"mo2_btn:defer:{thread_id}:{draft_id}:v{draft_ver}", "Defer / ResQ Link"),
        ]
        prompt_text = (
            f"[{card_vm.urgency_tier.value}] {state['subject']} (v{draft_ver})\n"
            f"To: {', '.join(draft.to_handles)}\n"
            f"Draft: {draft.body_text[:400]}\n"
            f"ResQ: {resq_url}"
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
    ) -> dict[str, Any]:
        """Send a consolidated `HIGH_DELTA_ROLLUP` digest card instead of N individual WA bursts."""
        now_utc = self._clock.now_utc()
        norm_phone = normalize_phone_number(owner_phone_e164)
        within_24h = is_within_24h_service_window(last_inbound_utc, now_utc)

        top_items = list(candidates[:3])
        lead_thread_id = top_items[0].thread_id if top_items else "digest"
        resq_url = self._card_service.build_card_url(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=lead_thread_id,
            base_url=self._base_url,
        )

        bullet_lines = [
            f"• [{item.urgency_tier.value}] {item.subject or item.thread_id}"
            for item in top_items
        ]
        summary_body = (
            f"HIGH_DELTA_ROLLUP Digest: {len(candidates)} priority items coalesced.\n"
            + "\n".join(bullet_lines)
            + f"\nReview Queue: {resq_url}"
        )
        buttons = [
            (f"mo2_btn:defer:{lead_thread_id}:rollup:v0", "Open ResQ Queue"),
            (f"mo2_btn:edit:{lead_thread_id}:rollup:v0", "Vocal Brief"),
        ]
        msg_id = await self._wa_adapter.send_disambiguation_buttons(
            tenant_id=tenant_id,
            user_id=user_id,
            recipient_phone_e164=norm_phone,
            prompt_text=summary_body,
            options=buttons,
            header_text=f"{len(candidates)} Action Items Coalesced",
            last_inbound_utc=last_inbound_utc,
            now_utc=now_utc,
            template_name=template_name,
        )
        entry = {
            "kind": "HIGH_DELTA_ROLLUP_DIGEST",
            "coalesced_count": len(candidates),
            "preview_thread_ids": [c.thread_id for c in top_items],
            "within_24h_session": within_24h,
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
            base_url=self._base_url,
        )

        if action in {"edit", "defer"}:
            msg_id = await self._wa_adapter.send_session_or_template_msg(
                tenant_id=tenant_id,
                user_id=user_id,
                recipient_phone_e164=owner_phone_e164,
                body_text=(
                    "Reply with a voice note to dictate an updated draft, or open the ResQ card: "
                    f"{resq_url}"
                ),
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
        has_hold = bool(
            state["has_amount_mismatch_hold"]
            or state["missing_promised_attachment"]
            or card_vm.is_bcc_recipient
            or card_vm.complexity_mode != ComplexityMode.MOBILE_1TAP_SAFE
            or current_draft.unshared_cloud_link_warning
            or current_draft.draft_mode == DraftMode.OWNER_WORDS_TALKING_POINTS
            or has_promised_attachment_cue(current_draft.body_text)
            and len(current_draft.attached_vault_ids) == 0
        )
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

        approval, etag = await self._card_service.approve_draft(
            claims,
            draft_id=current_draft.draft_id,
            expected_draft_version=current_draft.draft_version,
            dispatch_mode=DraftDispatchMode.SEND_30S_UNDO,
        )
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

        tenant_id = str(payload_obj.get("tenant_id") or "default_tenant")
        user_id = int(payload_obj.get("user_id", 1))
        now_utc = self._clock.now_utc()

        inline_audio: bytearray | None = None
        if isinstance(payload_obj.get("audio_base64"), str) and payload_obj["audio_base64"].strip():
            inline_audio = bytearray(
                base64.b64decode(payload_obj["audio_base64"].strip().encode("ascii"))
            )

        try:
            raw_consent = payload_obj.get("consent")
            if not isinstance(raw_consent, Mapping):
                await self._record_denied_consent_audit(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    channel=channel,
                    external_ref_id=str(payload_obj.get("external_msg_id") or "unconsented_ref"),
                    policy_mode=DpdpConsentMode.ALL_PARTY_CONSENT,
                    proof_sha256="0" * 64,
                    recorded_at_utc=now_utc,
                )
                raise ConsentRequiredError("Missing DPDP ConsentProofEnvelope on audio webhook.")

            consent_env = ConsentProofEnvelope(
                channel=channel,
                external_ref_id=str(
                    raw_consent.get("external_ref_id")
                    or payload_obj.get("external_msg_id")
                    or "audio_ref"
                ),
                policy_mode=DpdpConsentMode(
                    str(raw_consent.get("policy_mode") or DpdpConsentMode.ALL_PARTY_CONSENT.value)
                ),
                all_parties_consented=bool(raw_consent.get("all_parties_consented", False)),
                proof_payload_sha256=str(raw_consent.get("proof_payload_sha256") or ""),
                recorded_at_utc=now_utc,
            )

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
            transcript_text = str(payload_obj.get("transcript_text") or "").strip()
            if inline_audio is not None:
                tr_res = await self._audio_port.transcribe_and_zero_ram_buffer(
                    inline_audio,
                    str(payload_obj.get("mime_type") or "audio/ogg"),
                    consent_env,
                )
                transcript_text = tr_res.transcript_text

            job_payload = json.dumps(
                {
                    "tenant_id": tenant_id,
                    "user_id": user_id,
                    "channel": channel.value,
                    "external_ref_id": consent_env.external_ref_id,
                    "transcript_text": transcript_text,
                    "consent_proof_sha256": consent_env.proof_payload_sha256,
                },
                separators=(",", ":"),
            )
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

        # 1. Check dedicated mo2_wa_export HS256 JWT against ClockPort
        try:
            decoded: dict[str, Any] = jwt.decode(
                raw_tok,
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
