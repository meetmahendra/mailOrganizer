"""Horizontal Meeting & Call Webhook Payload Normalizer (`platform_ext/`, Level 1).

Architecture Note:
    Normalizes external recorder/transcript webhook payloads (`generic`,
    `recall_ai`, `fireflies`, `zoom_transcript`, `google_meet`) into a canonical
    envelope before `surfaces/` passes them to RAM-only transcription, DPDP
    consent auditing, and `DurableInboundQueue` ingestion.

    No disk I/O is permitted here (`inline_audio` payloads are immediately copied
    into caller-owned `bytearray` buffers and zeroed in `finally:` blocks).
"""

from __future__ import annotations

import base64
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
from typing import Any

from mail_organizer_v1.contracts.enums import ChannelKind, DpdpConsentMode
from mail_organizer_v1.contracts.privacy import ConsentProofEnvelope


@dataclass(frozen=True, slots=True)
class NormalizedMeetingIngress:
    """Canonical meeting/call ingress projection independent of upstream vendor."""

    tenant_id: str
    user_id: int
    provider: str
    channel: ChannelKind
    external_ref_id: str
    subject: str
    speaker_name: str
    counterparty_handle: str
    occurred_at_utc: str
    transcript_text: str
    inline_audio_bytes: bytes | None
    mime_type: str
    recap_highlights: tuple[str, ...]
    recap_topic_minutes: dict[str, int]
    action_items: tuple[dict[str, Any], ...]
    consent: ConsentProofEnvelope | None
    consent_denial_external_ref_id: str
    consent_denial_policy_mode: DpdpConsentMode
    consent_denial_proof_sha256: str


def detect_meeting_webhook_provider(payload: Mapping[str, Any]) -> str:
    """Identify the upstream meeting/call webhook vendor from explicit or structural hints."""
    explicit = str(payload.get("provider") or payload.get("source_provider") or "").strip().lower()
    if explicit:
        return explicit

    event_name = str(payload.get("event") or "").strip().lower()
    data_obj = payload.get("data")
    if isinstance(data_obj, Mapping):
        if "bot_id" in data_obj or "recording_config" in data_obj or event_name.startswith("bot."):
            return "recall_ai"
        if isinstance(data_obj.get("transcript"), Mapping) or "sentences" in data_obj:
            return "fireflies"

    if "meetingId" in payload or ("sentences" in payload and "title" in payload):
        return "fireflies"

    nested_payload = payload.get("payload")
    if isinstance(nested_payload, Mapping) and isinstance(nested_payload.get("object"), Mapping):
        return "zoom_transcript"
    if event_name.startswith("recording.") or event_name.startswith("meeting."):
        return "zoom_transcript"

    if "conferenceRecord" in payload or "conference_record" in payload or "meeting_code" in payload:
        return "google_meet"

    return "generic"


def _as_mapping(raw: Any) -> Mapping[str, Any]:
    return raw if isinstance(raw, Mapping) else {}


def _coerce_utc_iso(raw: Any, fallback_utc: datetime) -> str:
    text = str(raw or "").strip()
    if text:
        return text
    if fallback_utc.tzinfo is None:
        return fallback_utc.replace(tzinfo=timezone.utc).isoformat()
    return fallback_utc.astimezone(timezone.utc).isoformat()


def _normalize_recap_highlights(raw: Any) -> tuple[str, ...]:
    if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes, bytearray)):
        return tuple(str(item).strip() for item in raw if str(item).strip())
    if isinstance(raw, str) and raw.strip():
        return tuple(line.strip("-* \t") for line in raw.splitlines() if line.strip())
    return ()


def _normalize_topic_minutes(raw: Any) -> dict[str, int]:
    if not isinstance(raw, Mapping):
        return {}
    out: dict[str, int] = {}
    for k, v in raw.items():
        key_clean = str(k).strip()
        if not key_clean:
            continue
        try:
            out[key_clean] = max(0, int(v))
        except (TypeError, ValueError):
            continue
    return out


def _normalize_action_items(raw: Any) -> tuple[dict[str, Any], ...]:
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes, bytearray)):
        return ()
    items: list[dict[str, Any]] = []
    for entry in raw:
        if isinstance(entry, Mapping):
            items.append({str(k): v for k, v in entry.items()})
        elif isinstance(entry, str) and entry.strip():
            items.append({"description": entry.strip()})
    return tuple(items)


def _format_utterance_lines(sentences: Sequence[Any]) -> str:
    lines: list[str] = []
    for item in sentences:
        if isinstance(item, Mapping):
            speaker = str(
                item.get("speaker_name")
                or item.get("speaker")
                or item.get("participant_name")
                or "Speaker"
            ).strip()
            text = str(item.get("text") or item.get("raw_text") or "").strip()
            if text:
                lines.append(f"[{speaker}]: {text}")
        elif isinstance(item, str) and item.strip():
            lines.append(item.strip())
    return "\n".join(lines).strip()


def _extract_participant_identity(participants: Any) -> tuple[str, str]:
    """Return `(speaker_name, counterparty_handle)` from diverse participant lists."""
    if not isinstance(participants, Sequence) or isinstance(participants, (str, bytes, bytearray)):
        return ("", "")
    for item in participants:
        if isinstance(item, Mapping):
            name = str(item.get("name") or item.get("displayName") or "").strip()
            email = str(item.get("email") or item.get("user_email") or "").strip()
            if email or name:
                return (name, email)
        elif isinstance(item, str) and item.strip():
            val = item.strip()
            if "@" in val:
                return ("", val)
            return (val, "")
    return ("", "")


def _build_consent_envelope(
    payload: Mapping[str, Any],
    *,
    channel: ChannelKind,
    default_ext_ref: str,
    now_utc: datetime,
) -> tuple[ConsentProofEnvelope | None, str, DpdpConsentMode, str]:
    raw_consent = payload.get("consent")
    if isinstance(raw_consent, Mapping):
        ext_ref = str(
            raw_consent.get("external_ref_id")
            or payload.get("external_msg_id")
            or default_ext_ref
        ).strip() or "audio_ref"
        raw_mode = str(raw_consent.get("policy_mode") or DpdpConsentMode.ALL_PARTY_CONSENT.value)
        policy_mode = DpdpConsentMode(raw_mode)
        proof_raw = str(raw_consent.get("proof_payload_sha256") or "").strip()
        consented = bool(raw_consent.get("all_parties_consented", False))
        return (
            ConsentProofEnvelope(
                channel=channel,
                external_ref_id=ext_ref,
                policy_mode=policy_mode,
                all_parties_consented=consented,
                proof_payload_sha256=proof_raw,
                recorded_at_utc=now_utc,
            ),
            ext_ref,
            policy_mode,
            proof_raw if len(proof_raw) == 64 else hashlib.sha256(proof_raw.encode("utf-8")).hexdigest(),
        )

    # Support explicit vendor-level consent attestation objects ONLY when explicitly present.
    recording_consent = payload.get("recording_consent") or payload.get("compliance")
    if isinstance(recording_consent, Mapping) and "all_parties_consented" in recording_consent:
        ext_ref = str(
            recording_consent.get("external_ref_id")
            or payload.get("external_msg_id")
            or default_ext_ref
        ).strip() or "audio_ref"
        policy_mode = DpdpConsentMode.ALL_PARTY_CONSENT
        proof_raw = str(recording_consent.get("proof_payload_sha256") or "").strip()
        return (
            ConsentProofEnvelope(
                channel=channel,
                external_ref_id=ext_ref,
                policy_mode=policy_mode,
                all_parties_consented=bool(recording_consent.get("all_parties_consented", False)),
                proof_payload_sha256=proof_raw,
                recorded_at_utc=now_utc,
            ),
            ext_ref,
            policy_mode,
            proof_raw if len(proof_raw) == 64 else hashlib.sha256(proof_raw.encode("utf-8")).hexdigest(),
        )

    ext_fallback = str(payload.get("external_msg_id") or default_ext_ref or "unconsented_ref")
    return (None, ext_fallback, DpdpConsentMode.ALL_PARTY_CONSENT, "0" * 64)


def normalize_meeting_webhook_payload(
    payload: Mapping[str, Any],
    *,
    channel: ChannelKind,
    now_utc: datetime,
) -> NormalizedMeetingIngress:
    """Normalize generic or vendor-specific call/meeting webhooks cleanly."""
    provider = detect_meeting_webhook_provider(payload)
    tenant_id = str(payload.get("tenant_id") or "default_tenant").strip() or "default_tenant"
    user_id = int(payload.get("user_id", 1))

    inline_audio_bytes: bytes | None = None
    raw_b64 = payload.get("audio_base64")
    if isinstance(raw_b64, str) and raw_b64.strip():
        inline_audio_bytes = base64.b64decode(raw_b64.strip().encode("ascii"))
    mime_type = str(payload.get("mime_type") or "audio/ogg").strip() or "audio/ogg"

    subject = str(payload.get("subject") or "").strip()
    speaker_name = str(payload.get("speaker_name") or "").strip()
    counterparty_handle = str(payload.get("counterparty_handle") or "").strip()
    occurred_at_utc = _coerce_utc_iso(payload.get("occurred_at_utc"), now_utc)
    transcript_text = str(payload.get("transcript_text") or "").strip()
    external_ref_id = str(payload.get("external_msg_id") or payload.get("external_ref_id") or "").strip()
    recap_highlights = _normalize_recap_highlights(payload.get("recap_highlights"))
    recap_topic_minutes = _normalize_topic_minutes(payload.get("recap_topic_minutes"))
    action_items = _normalize_action_items(payload.get("action_items"))

    if provider == "recall_ai":
        data_obj = _as_mapping(payload.get("data")) or payload
        meta = _as_mapping(data_obj.get("meeting_metadata"))
        subject = subject or str(meta.get("title") or data_obj.get("title") or "Recorded Meeting").strip()
        external_ref_id = external_ref_id or str(data_obj.get("bot_id") or data_obj.get("recording_id") or "recall_meeting")
        occurred_at_utc = _coerce_utc_iso(data_obj.get("created_at") or meta.get("start_time"), now_utc)
        if not transcript_text:
            raw_utterances = data_obj.get("transcript") or data_obj.get("utterances") or ()
            if isinstance(raw_utterances, Sequence) and not isinstance(raw_utterances, (str, bytes)):
                transcript_text = _format_utterance_lines(raw_utterances)
        p_name, p_handle = _extract_participant_identity(data_obj.get("participants"))
        speaker_name = speaker_name or p_name
        counterparty_handle = counterparty_handle or p_handle

    elif provider == "fireflies":
        data_obj = _as_mapping(payload.get("data")) or payload
        tr_obj = _as_mapping(data_obj.get("transcript")) or data_obj
        subject = subject or str(tr_obj.get("title") or payload.get("title") or "Fireflies Meeting").strip()
        external_ref_id = external_ref_id or str(
            tr_obj.get("id") or payload.get("meetingId") or "fireflies_meeting"
        )
        occurred_at_utc = _coerce_utc_iso(tr_obj.get("dateString") or tr_obj.get("date"), now_utc)
        sentences_obj = tr_obj.get("sentences")
        if not transcript_text and isinstance(sentences_obj, Sequence) and not isinstance(sentences_obj, (str, bytes)):
            transcript_text = _format_utterance_lines(sentences_obj)
        summary_obj = tr_obj.get("summary")
        if isinstance(summary_obj, Mapping):
            if not recap_highlights:
                recap_highlights = _normalize_recap_highlights(
                    summary_obj.get("shorthand_bullet") or summary_obj.get("overview")
                )
            if not action_items:
                action_items = _normalize_action_items(summary_obj.get("action_items"))
        p_name, p_handle = _extract_participant_identity(tr_obj.get("participants"))
        speaker_name = speaker_name or p_name
        counterparty_handle = counterparty_handle or p_handle or str(tr_obj.get("host_email") or "").strip()

    elif provider == "zoom_transcript":
        nested = _as_mapping(payload.get("payload"))
        obj = _as_mapping(nested.get("object")) or payload
        subject = subject or str(obj.get("topic") or "Zoom Meeting").strip()
        external_ref_id = external_ref_id or str(obj.get("uuid") or obj.get("id") or "zoom_meeting")
        occurred_at_utc = _coerce_utc_iso(obj.get("start_time"), now_utc)
        zoom_segs = obj.get("transcript_segments")
        if not transcript_text and isinstance(zoom_segs, Sequence) and not isinstance(zoom_segs, (str, bytes)):
            transcript_text = _format_utterance_lines(zoom_segs)
        speaker_name = speaker_name or str(obj.get("host_name") or "").strip()
        counterparty_handle = counterparty_handle or str(obj.get("host_email") or "").strip()

    elif provider == "google_meet":
        conf = (
            _as_mapping(payload.get("conferenceRecord"))
            or _as_mapping(payload.get("conference_record"))
            or payload
        )
        subject = subject or str(
            conf.get("space_name") or conf.get("meeting_title") or payload.get("meeting_code") or "Google Meet"
        ).strip()
        external_ref_id = external_ref_id or str(
            conf.get("name") or payload.get("meeting_code") or "gmeet_meeting"
        )
        occurred_at_utc = _coerce_utc_iso(conf.get("startTime") or conf.get("start_time"), now_utc)
        entries = payload.get("entries") or conf.get("entries")
        if not transcript_text and isinstance(entries, Sequence):
            transcript_text = _format_utterance_lines(entries)
        p_name, p_handle = _extract_participant_identity(conf.get("participants") or payload.get("participants"))
        speaker_name = speaker_name or p_name
        counterparty_handle = counterparty_handle or p_handle

    default_ext = external_ref_id or f"{channel.value.lower()}_ref"
    consent_env, denial_ref, denial_mode, denial_sha = _build_consent_envelope(
        payload,
        channel=channel,
        default_ext_ref=default_ext,
        now_utc=now_utc,
    )

    resolved_ext_ref = consent_env.external_ref_id if consent_env is not None else default_ext

    return NormalizedMeetingIngress(
        tenant_id=tenant_id,
        user_id=user_id,
        provider=provider,
        channel=channel,
        external_ref_id=resolved_ext_ref,
        subject=subject,
        speaker_name=speaker_name,
        counterparty_handle=counterparty_handle,
        occurred_at_utc=occurred_at_utc,
        transcript_text=transcript_text,
        inline_audio_bytes=inline_audio_bytes,
        mime_type=mime_type,
        recap_highlights=recap_highlights,
        recap_topic_minutes=recap_topic_minutes,
        action_items=action_items,
        consent=consent_env,
        consent_denial_external_ref_id=denial_ref,
        consent_denial_policy_mode=denial_mode,
        consent_denial_proof_sha256=denial_sha,
    )


__all__ = [
    "NormalizedMeetingIngress",
    "detect_meeting_webhook_provider",
    "normalize_meeting_webhook_payload",
]
