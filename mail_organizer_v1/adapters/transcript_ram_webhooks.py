# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Ephemeral RAM-Only Audio & Meeting Transcript Webhook Processor (`STEP_03A` § 4).

Implements `EphemeralAudioPort`:
- Enforces `ALL_PARTY_CONSENT` (`ConsentRequiredError` HTTP 403 if false or invalid SHA-256).
- Buffers audio strictly in volatile `bytearray` (`0` disk audio bytes).
- Delegates multimodal `audio/*` REST transcription to `platform_ext.media_and_embedding_bridge`.
- Produces speaker diarization (`speaker_segments`), `recap_highlights`, and `recap_topic_minutes`.
- Unconditionally zeroes `bytearray` via `memoryview` in `finally:` even when consent fails or
  transcription raises an exception.
"""

from __future__ import annotations

import base64
from collections.abc import Mapping
from datetime import datetime, timezone
import hashlib
import hmac
import json
import re
from typing import Any, Final

from pydantic import BaseModel, ConfigDict

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    DpdpConsentMode,
    EventDirection,
    SovereigntyMode,
)
from mail_organizer_v1.contracts.envelopes import RawIngressEnvelope, TranscriptResultDto
from mail_organizer_v1.contracts.errors import ConsentRequiredError
from mail_organizer_v1.contracts.ports import EphemeralAudioPort
from mail_organizer_v1.contracts.privacy import ConsentProofEnvelope, enforce_dpdp_consent
from mail_organizer_v1.platform_ext.media_and_embedding_bridge import (
    MediaAndEmbeddingBridge,
    zero_ram_audio_buffer,
)

_SPEAKER_LINE_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:\[(?P<br_spk>[^\]\n]{1,60}?)(?:\s+(?P<br_ts>\d{1,2}:\d{2}(?::\d{2})?))?\]|"
    r"(?P<plain_spk>[A-Z][A-Za-z0-9 ._\-]{1,40}))\s*:\s*(?P<utterance>.+)$"
)
_ACTION_KEYWORDS: Final[tuple[str, ...]] = (
    "will ",
    "commit",
    "by friday",
    "by monday",
    "by tomorrow",
    "deadline",
    "approve",
    "agreed",
    "send ",
    "deliver",
    "action item",
    "follow up",
)


class EphemeralTranscriptRecapDto(BaseModel):
    """Extended transcript recap bundle carrying `recap_highlights` & `recap_topic_minutes`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    result: TranscriptResultDto
    recap_highlights: tuple[str, ...] = ()
    recap_topic_minutes: tuple[dict[str, str], ...] = ()


def verify_transcript_webhook_signature(
    headers: Mapping[str, str],
    raw_body: bytes,
    webhook_secret: str,
) -> bool:
    """Verify HMAC-SHA256 webhook signature (`X-Transcript-Signature-256` or `X-Hub-Signature-256`)."""
    secret_clean = webhook_secret.strip()
    if not secret_clean:
        return False

    sig_raw: str | None = None
    for k, v in headers.items():
        lk = k.strip().lower()
        if lk in {"x-transcript-signature-256", "x-hub-signature-256", "x-webhook-signature"}:
            sig_raw = v.strip()
            break

    if not sig_raw:
        return False
    provided_hex = sig_raw[7:].strip().lower() if sig_raw.lower().startswith("sha256=") else sig_raw.lower()
    if len(provided_hex) != 64 or any(c not in "0123456789abcdef" for c in provided_hex):
        return False

    expected_hex = hmac.new(
        secret_clean.encode("utf-8"),
        raw_body,
        hashlib.sha256,
    ).hexdigest()
    return hmac.compare_digest(provided_hex, expected_hex)


def normalize_diarized_transcript(
    raw_transcript: str,
    existing_segments: tuple[dict[str, str], ...] = (),
    existing_highlights: tuple[str, ...] = (),
    existing_topics: tuple[dict[str, str], ...] = (),
) -> tuple[str, tuple[dict[str, str], ...], tuple[str, ...], tuple[dict[str, str], ...]]:
    """Extract deterministic speaker diarization, recap highlights, and topic minutes."""
    segments: list[dict[str, str]] = list(existing_segments)
    cleaned_lines: list[str] = []

    for idx, raw_line in enumerate(raw_transcript.splitlines()):
        line = raw_line.strip()
        if not line:
            continue
        cleaned_lines.append(line)
        if not existing_segments:
            m = _SPEAKER_LINE_RE.match(line)
            if m is not None:
                speaker = (m.group("br_spk") or m.group("plain_spk") or "Speaker").strip()
                ts_label = (m.group("br_ts") or f"turn_{idx + 1}").strip()
                utterance = m.group("utterance").strip()
                segments.append(
                    {
                        "speaker": speaker,
                        "timestamp": ts_label,
                        "text": utterance,
                    }
                )

    normalized_text = "\n".join(cleaned_lines).strip()
    if not segments and normalized_text:
        segments.append(
            {
                "speaker": "Speaker 1",
                "timestamp": "00:00",
                "text": normalized_text,
            }
        )

    if existing_highlights:
        highlights = existing_highlights
    else:
        picked: list[str] = []
        for seg in segments:
            utt = seg.get("text", "").strip()
            low = utt.lower()
            if utt and any(kw in low for kw in _ACTION_KEYWORDS):
                spk = seg.get("speaker", "Speaker")
                picked.append(f"{spk}: {utt[:180]}")
            if len(picked) >= 5:
                break
        if not picked and segments:
            first_seg = segments[0]
            picked.append(f"{first_seg.get('speaker', 'Speaker')}: {first_seg.get('text', '')[:180]}")
        highlights = tuple(picked)

    if existing_topics:
        topics = existing_topics
    elif segments:
        by_speaker: dict[str, list[str]] = {}
        for seg in segments:
            spk = seg.get("speaker", "General")
            by_speaker.setdefault(spk, []).append(seg.get("text", ""))
        topics = tuple(
            {
                "topic": f"{spk} discussion",
                "summary": " ".join(utts)[:240].strip(),
            }
            for spk, utts in list(by_speaker.items())[:5]
        )
    else:
        topics = ()

    return normalized_text, tuple(segments), highlights, topics


class EphemeralRamAudioAdapter:
    """Zero-disk RAM-only audio transcription & transcript webhook processor (`STEP_03A` § 4)."""

    def __init__(
        self,
        bridge: MediaAndEmbeddingBridge | None = None,
        *,
        tenant_id: str = "default_tenant",
        sovereignty_mode: SovereigntyMode = SovereigntyMode.PLATFORM_MANAGED,
        webhook_secret: str | None = None,
        clock: ClockPort | None = None,
    ) -> None:
        self._bridge = bridge if bridge is not None else MediaAndEmbeddingBridge(sovereignty_mode=sovereignty_mode)
        self._default_tenant_id = tenant_id
        self._sovereignty_mode = sovereignty_mode
        self._webhook_secret = webhook_secret
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._last_recaps: dict[str, EphemeralTranscriptRecapDto] = {}

    def get_last_recap(self, external_ref_id: str) -> EphemeralTranscriptRecapDto | None:
        """Retrieve the structured recap (`recap_highlights` + `recap_topic_minutes`) for `external_ref_id`."""
        return self._last_recaps.get(external_ref_id.strip())

    async def transcribe_with_recap_and_zero_ram(
        self,
        audio_bytes: bytearray,
        mime_type: str,
        consent: ConsentProofEnvelope,
        *,
        tenant_id: str | None = None,
        sovereignty_mode: SovereigntyMode | None = None,
    ) -> EphemeralTranscriptRecapDto:
        """Validate `ALL_PARTY_CONSENT`, transcribe in RAM, extract recap, and zero-wipe `audio_bytes`."""
        if not isinstance(audio_bytes, bytearray):
            raise TypeError("audio_bytes must be a mutable bytearray so RAM can be zero-wiped.")

        try:
            # Enforce cryptographic consent SHA-256 + strict ALL_PARTY_CONSENT per STEP_03A § 4
            enforce_dpdp_consent(consent)
            if not consent.all_parties_consented:
                raise ConsentRequiredError(
                    "Ephemeral audio transcription requires all_parties_consented=True."
                )

            bridge_out = await self._bridge.transcribe_audio_ram(
                audio_bytes,
                mime_type,
                tenant_id=tenant_id or self._default_tenant_id,
                sovereignty_mode=sovereignty_mode or self._sovereignty_mode,
                wipe_buffer=True,
            )
        finally:
            zero_ram_audio_buffer(audio_bytes)

        is_zeroed = len(audio_bytes) == 0 or all(b == 0 for b in audio_bytes)
        norm_text, segments, highlights, topic_minutes = normalize_diarized_transcript(
            bridge_out.transcript_text,
            existing_segments=bridge_out.speaker_segments,
            existing_highlights=bridge_out.recap_highlights,
            existing_topics=bridge_out.recap_topic_minutes,
        )

        dto = TranscriptResultDto(
            transcript_text=norm_text,
            language_code=bridge_out.language_code,
            duration_seconds=bridge_out.duration_seconds,
            confidence=bridge_out.confidence,
            speaker_segments=segments,
            ram_buffer_zeroed=is_zeroed,
        )
        recap = EphemeralTranscriptRecapDto(
            result=dto,
            recap_highlights=highlights,
            recap_topic_minutes=topic_minutes,
        )
        self._last_recaps[consent.external_ref_id.strip()] = recap
        return recap

    async def transcribe_and_zero_ram_buffer(
        self,
        audio_bytes: bytearray,
        mime_type: str,
        consent: ConsentProofEnvelope,
    ) -> TranscriptResultDto:
        """`EphemeralAudioPort` implementation: transcribe in RAM and unconditionally zero buffer."""
        recap = await self.transcribe_with_recap_and_zero_ram(
            audio_bytes=audio_bytes,
            mime_type=mime_type,
            consent=consent,
        )
        return recap.result

    async def process_voice_or_meeting_webhook(
        self,
        *,
        tenant_id: str,
        user_id: int,
        headers: Mapping[str, str],
        raw_body: bytes,
        consent: ConsentProofEnvelope,
        audio_buffer: bytearray | None = None,
        audio_mime_type: str = "audio/ogg",
        webhook_secret: str | None = None,
    ) -> tuple[RawIngressEnvelope, EphemeralTranscriptRecapDto]:
        """Process signed voice-note or meeting-transcript webhook with `0` disk audio persistence."""
        decoded_inline_buf: bytearray | None = None
        try:
            eff_secret = webhook_secret if webhook_secret is not None else self._webhook_secret
            if eff_secret is not None:
                if not verify_transcript_webhook_signature(headers, raw_body, eff_secret):
                    raise PermissionError("Invalid transcript webhook HMAC-SHA256 signature.")

            enforce_dpdp_consent(consent)
            if not consent.all_parties_consented:
                raise ConsentRequiredError(
                    "DPDP audio consent check failed: all_parties_consented must be True."
                )

            payload_obj = json.loads(raw_body.decode("utf-8")) if raw_body else {}
            payload = payload_obj if isinstance(payload_obj, dict) else {}

            if audio_buffer is not None:
                recap = await self.transcribe_with_recap_and_zero_ram(
                    audio_buffer,
                    audio_mime_type,
                    consent,
                    tenant_id=tenant_id,
                )
            elif isinstance(payload.get("audio_base64"), str) and payload["audio_base64"].strip():
                decoded_inline_buf = bytearray(
                    base64.b64decode(payload["audio_base64"].strip().encode("ascii"))
                )
                inline_mime = str(payload.get("mime_type") or audio_mime_type)
                recap = await self.transcribe_with_recap_and_zero_ram(
                    decoded_inline_buf,
                    inline_mime,
                    consent,
                    tenant_id=tenant_id,
                )
            else:
                raw_txt = str(payload.get("transcript_text") or payload.get("text") or "").strip()
                raw_segs = payload.get("speaker_segments")
                init_segs = (
                    tuple(
                        {str(k): str(v) for k, v in item.items()}
                        for item in raw_segs
                        if isinstance(item, dict)
                    )
                    if isinstance(raw_segs, list)
                    else ()
                )
                norm_txt, segs, high, topics = normalize_diarized_transcript(
                    raw_txt, existing_segments=init_segs
                )
                dto = TranscriptResultDto(
                    transcript_text=norm_txt,
                    language_code=str(payload.get("language_code") or "en"),
                    duration_seconds=float(payload.get("duration_seconds") or 0.0),
                    confidence=float(payload.get("confidence") or 1.0),
                    speaker_segments=segs,
                    ram_buffer_zeroed=True,
                )
                recap = EphemeralTranscriptRecapDto(
                    result=dto,
                    recap_highlights=high,
                    recap_topic_minutes=topics,
                )
                self._last_recaps[consent.external_ref_id.strip()] = recap

            channel = (
                consent.channel
                if consent.channel in {ChannelKind.VOICE_CALL, ChannelKind.MEETING_AUDIO}
                else ChannelKind.MEETING_AUDIO
            )
            ext_id = str(payload.get("external_msg_id") or consent.external_ref_id).strip()
            ext_thr = str(payload.get("external_thread_id") or f"audio:{ext_id}").strip()
            sender_handle = str(payload.get("organizer_handle") or payload.get("sender_handle") or "audio:participant").strip().lower()
            sender_name = str(payload.get("sender_display_name") or sender_handle).strip()
            participants_raw = payload.get("participant_handles")
            to_handles = (
                tuple(str(p).strip().lower() for p in participants_raw if str(p).strip())
                if isinstance(participants_raw, list)
                else ()
            )
            occurred_raw = payload.get("occurred_at_utc")
            if isinstance(occurred_raw, str) and occurred_raw.strip():
                try:
                    dt_val = datetime.fromisoformat(occurred_raw.strip().replace("Z", "+00:00"))
                    occurred_utc = (
                        dt_val.replace(tzinfo=timezone.utc)
                        if dt_val.tzinfo is None
                        else dt_val.astimezone(timezone.utc)
                    )
                except ValueError:
                    occurred_utc = self._clock.now_utc()
            else:
                occurred_utc = self._clock.now_utc()

            envelope = RawIngressEnvelope(
                tenant_id=tenant_id,
                user_id=user_id,
                channel=channel,
                external_msg_id=ext_id,
                external_thread_id=ext_thr,
                direction=EventDirection.INBOUND,
                sender_handle=sender_handle,
                sender_display_name=sender_name,
                to_handles=to_handles,
                cc_handles=(),
                bcc_detected=False,
                reply_to_handle=None,
                in_reply_to_msg_id=None,
                headers_map={
                    "X-Audio-Consent-Mode": consent.policy_mode.value,
                    "X-Audio-Consent-Sha256": consent.proof_payload_sha256,
                    "X-Audio-Ram-Zeroed": "true",
                    "X-Recap-Highlights-Json": json.dumps(list(recap.recap_highlights)),
                    "X-Recap-Topic-Minutes-Json": json.dumps(list(recap.recap_topic_minutes)),
                },
                spf_dkim_status="DPDP_CONSENT_VERIFIED",
                subject=str(payload.get("subject") or "Meeting / Call Transcript"),
                body_text=recap.result.transcript_text,
                occurred_at_utc=occurred_utc,
            )
            return envelope, recap
        finally:
            if audio_buffer is not None:
                zero_ram_audio_buffer(audio_buffer)
            if decoded_inline_buf is not None:
                zero_ram_audio_buffer(decoded_inline_buf)


TranscriptRamWebhookProcessor = EphemeralRamAudioAdapter
# Preserve DpdpConsentMode export convenience
__all__ = [
    "DpdpConsentMode",
    "EphemeralAudioPort",
    "EphemeralTranscriptRecapDto",
    "EphemeralRamAudioAdapter",
    "TranscriptRamWebhookProcessor",
    "verify_transcript_webhook_signature",
    "normalize_diarized_transcript",
]
