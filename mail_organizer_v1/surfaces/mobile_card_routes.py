# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Mobile ResQ Decision Card Controller, Signed Magic-Link Tokens & Safety/ETag Guards (`STEP_05A` § 2 `PROC-U02`).

Implements all 5 deterministic `PROC-U02` endpoints:
- `GET  /mail/triage/{card_token}`
- `POST /mail/triage/{card_token}/stage`
- `POST /mail/triage/{card_token}/approve`
- `POST /mail/triage/{card_token}/undo`
- `POST /mail/triage/{card_token}/one-tap-ask`

Safety & Concurrency Invariants:
- Signed short-lived HS256 JWT magic-link tokens (`HTTP 403` when expired, tampered, or revoked).
- Anti-CSRF double-submit verification via `core_platform.app.auth.csrf`.
- `ETag` / `If-Match` + `expected_draft_version` optimistic concurrency (`HTTP 409` `StaleCardVersionError` /
  `StaleDraftVersionConflictError` on version drift or concurrent external `SENT` reply).
- `allow_reply_all = (not thread.is_bcc_recipient)` (`HTTP 422` `BccReplyLeakBlockedError` on BCC Reply-All/CC).
- `unshared_cloud_link_warning` & `HTTP 422` `UnsharedExternalLinkBlockedError` unless explicitly chosen/excluded.
- `AMOUNT_MISMATCH_HOLD` & `VISUAL_CROP_REVIEW_REQUIRED` confirmation gate blocking blind 1-tap approve (`HTTP 422`).
- `HTTP 422` `MissingPromisedAttachmentError` gate when prose promises an attachment with `0` attached files.
- `DraftMode.OWNER_WORDS_TALKING_POINTS` one-tap-approve lock (`allow_one_tap_approve = False`).
- `UndoSendWindowSeconds` (`30s`) grace window holding dispatch before `PlatformOutboxQueue` release.
"""

from __future__ import annotations

import base64
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
from typing import Any, Final, cast
from urllib.parse import parse_qs, quote
import uuid

from fastapi import APIRouter, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
import jinja2
import jwt
from pydantic import BaseModel, ConfigDict
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from core_platform.app.auth.csrf import generate_csrf_token, verify_csrf_token
from core_platform.app.auth.jwt_utils import get_token_blacklist
from core_platform.app.config import settings
from core_platform.app.i18n.catalog import get_catalog
from core_platform.app.outbox.queue import PlatformOutboxQueue, get_platform_outbox
from core_platform.app.telemetry.audit_engine import AuditEngine
from core_platform.app.ui.templating import build_templates, translate as core_translate

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.domain.triage_decision_policy import (
    ProgressiveMilestoneItem,
    build_progressive_conversation_milestones,
    build_progressive_series_milestones,
    classify_card_kind,
    compute_default_reply_all_recipients,
    compute_snooze_resurface_utc,
    evaluate_monotonic_reopen_promotion,
    evaluate_triage_policy,
    extract_alert_timeline_steps,
    extract_bounced_recipient_handles,
    extract_safe_source_url,
    group_similar_threads,
    is_allowlisted_portal_console_sender,
    is_delivery_bounce_notice,
    is_draft_eligible_for_thread,
    series_group_key_for_thread,
)
from mail_organizer_v1.contracts.enums import (
    AtomKind,
    AtomRelationKind,
    AttachmentSourceKind,
    BallInCourt,
    CardKind,
    ChannelKind,
    CommitmentDirection,
    CommitmentStatus,
    ComplexityMode,
    DekScope,
    DpdpConsentMode,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EpistemicStatus,
    EventDirection,
    FactVolatility,
    ManagerialMode,
    MemoryTier,
    OwnerActionKind,
    Polarity,
    PreT0Bucket,
    PrivacyMode,
    RecipientAction,
    RelationshipTier,
    ResolutionChannelTag,
    SnoozePreset,
    StaffChaseChannel,
    StaffChaseStatus,
    ThreadWorkflowState,
    UiZone,
    UndoHoldSeconds,
    UnsharedLinkAction,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import (
    AttachmentMetaDto,
    CntRevDiffRow,
    DecisionCardViewModel,
    RedactedStaffAskSpec,
    RevocationChecklistItem,
    SemanticAtomDto,
    StagedDraftDto,
    VoiceGistPill,
    canonicalize_slot_family_within_situation,
    dedup_repeated_text_block,
    extract_decimal_safe_questions,
    extract_topic_slot_facets,
    format_trusted_atoms_xml,
    has_explicit_parameter_token,
    humanize_slot_label,
    parse_atom_citation_meta,
    select_winning_active_atoms,
    slot_matches_facets,
    transcript_has_facet_parameter,
)
from mail_organizer_v1.contracts.errors import (
    BccReplyLeakBlockedError,
    InvalidHandoverPayloadError,
    MailOrganizerError,
    MissingApprovalSignatureError,
    MissingPromisedAttachmentError,
    StaleDraftVersionConflictError,
    UnsharedExternalLinkBlockedError,
    VaultIntegrityOrTamperError,
)
from mail_organizer_v1.contracts.ports import (
    CalendarProviderPort,
    CloudDrivePort,
    EphemeralAudioPort,
    MailProviderPort,
    SovereignVaultPort,
    TriEngineInferencePort,
    VaultCipherPort,
    WhatsAppChannelPort,
)
from mail_organizer_v1.contracts.privacy import ConsentProofEnvelope, UnlockedVaultKeys
from mail_organizer_v1.domain.commitment_machine import fulfill_commitment_cross_channel
from mail_organizer_v1.domain.gap_one_tap_chase import format_internal_email_o1_subject
from mail_organizer_v1.domain.multi_actor_stance import reverify_on_open
from mail_organizer_v1.domain.pacing_and_breaker import evaluate_complexity_circuit_breaker
from mail_organizer_v1.domain.semantic_atom_graph import (
    CandidateAtomInput,
    SemanticAtomGraph,
    extract_cnt_rev_diff_rows,
    mutate_slot_atoms,
)
from mail_organizer_v1.domain.thread_state_machine import (
    ThreadFsmSignal,
    advance_thread_workflow_state,
)
from mail_organizer_v1.drafting.bayesian_style import resolve_owner_display_name
from mail_organizer_v1.drafting.safety_verifier import (
    are_all_external_recipients_preexisting,
    extract_cloud_drive_urls,
    verify_bcc_and_hard_send_gates_on_text,
    verify_outbound_draft_safety,
)
from mail_organizer_v1.drafting.voice_gist_composer import (
    compose_voice_gist_draft,
    is_meta_critique_or_recheck_directive,
)
from mail_organizer_v1.normalizers.spoken_normalizer import apply_spoken_dictation_edit
from mail_organizer_v1.platform_ext.media_and_embedding_bridge import (
    override_gemini_thinking_level,
    zero_ram_audio_buffer,
)
from mail_organizer_v1.platform_ext.vault_cipher import VaultCipher
from mail_organizer_v1.platform_ext.vault_pool import (
    SovereignVaultPool,
    format_utc_iso,
    parse_utc_iso,
)
from mail_organizer_v1.storage.ram_search_index import RamHybridSearchIndex
from mail_organizer_v1.storage.repositories import (
    AttachmentAndExtLinkRepo,
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    OwnerActionEventRepo,
    ProjectAndSituationRepo,
    SemanticAtomAndFactRepo,
    StaleCardVersionError,
    ThreadAndEventRepo,
    ThreadRecord,
    VaultProfileAndConsentRepo,
    assemble_four_leg_thread_evidence,
    canonicalize_handle,
    load_four_leg_drafting_bundle,
)
from mail_organizer_v1.storage.vault_models import (
    AttachmentVaultModel,
    InteractionEventModel,
    OwnerActionEventModel,
    SemanticAtomModel,
    StaffChaseModel,
    StagedDraftModel,
    ThreadModel,
    UserVaultBase,
)

TEMPLATES_DIR: Final[Path] = Path(__file__).resolve().parent / "templates"
LOCALES_DIR: Final[Path] = Path(__file__).resolve().parents[1] / "locales"
ENTITLEMENTS_MANIFEST_PATH: Final[Path] = Path(__file__).resolve().parents[1] / "entitlements.json"
CARD_JWT_PURPOSE: Final[str] = "mo2_mobile_card"
DEFAULT_CARD_TOKEN_TTL_SECONDS: Final[int] = 86_400
LIVE_QUEUE_HEAD_SENTINEL: Final[str] = "__queue__"
UndoSendWindowSeconds: Final[int] = UndoHoldSeconds  # 30s per SHARED_01 § 5

_CALL_WITH_NAME_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:Call|Meeting|Discussion|Sync|Conversation)\s+with\s+([A-Z][A-Za-z]+(?:\s+[A-Z][A-Za-z]+){0,3})",
)


class InvalidDraftRecipientError(InvalidHandoverPayloadError):
    """Raised (`HTTP 422`) when an email draft targets a non-RFC-email speaker handle (e.g. `actor:act-12`)."""


def _is_valid_rfc_email_handle(handle: str | None) -> bool:
    cleaned = (handle or "").strip()
    if not cleaned or "@" not in cleaned or cleaned.lower().startswith("actor:"):
        return False
    local, _, domain = cleaned.partition("@")
    return bool(local.strip() and "." in domain and not any(ch.isspace() for ch in cleaned))


def _resolve_email_handle_for_participant(
    contact_repo: ContactAndIdentityRepo,
    raw_handle: str | None,
    *,
    display_name: str | None = None,
    subject: str | None = None,
) -> str:
    """Upgrade synthetic call/speaker handles (e.g. `actor:act-12`) to a known vault email contact when unambiguous."""
    cleaned = (raw_handle or "").strip()
    if _is_valid_rfc_email_handle(cleaned):
        return cleaned

    candidate_names: list[str] = []
    if display_name and display_name.strip():
        dn = display_name.strip()
        if not dn.lower().startswith(("actor:", "+", "counterparty", "recorded call")):
            candidate_names.append(dn)
    if subject:
        m_subj = _CALL_WITH_NAME_RE.search(subject)
        if m_subj is not None:
            subj_name = m_subj.group(1).strip()
            if subj_name and subj_name not in candidate_names:
                candidate_names.append(subj_name)

    for cand_name in candidate_names:
        cands = contact_repo.find_homonym_candidates(cand_name, exclude_contact_id=None)
        email_cands = [c for c in cands if _is_valid_rfc_email_handle(c.primary_handle)]
        exact_email_cands = [
            c
            for c in email_cands
            if c.display_name.strip().casefold() == cand_name.casefold()
        ]
        if len(exact_email_cands) == 1:
            return exact_email_cands[0].primary_handle
        if len(email_cands) == 1:
            return email_cands[0].primary_handle
    return cleaned


def _resolve_waba_phone_digits() -> str:
    """Resolve digits-only WhatsApp Business phone number for direct `https://wa.me/<digits>` return links."""
    candidates: list[str] = [
        os.environ.get("MO2_WHATSAPP_BUSINESS_PHONE", ""),
        os.environ.get("WHATSAPP_BUSINESS_PHONE", ""),
        str(getattr(settings, "WHATSAPP_BUSINESS_PHONE", "") or ""),
    ]
    dotenv_path = Path(".env")
    if dotenv_path.is_file():
        try:
            for raw_ln in dotenv_path.read_text(encoding="utf-8").splitlines():
                ln = raw_ln.strip()
                if not ln or ln.startswith("#") or "=" not in ln:
                    continue
                k, v = ln.split("=", 1)
                if k.strip() in {"MO2_WHATSAPP_BUSINESS_PHONE", "WHATSAPP_BUSINESS_PHONE"}:
                    candidates.append(v.strip().strip('"').strip("'"))
        except Exception:
            pass
    for candidate in candidates:
        digits = "".join(ch for ch in candidate.strip() if ch.isdigit())
        if len(digits) >= 10:
            return digits
    return ""


def build_whatsapp_chat_deep_link() -> str:
    """Build a 1-tap `https://wa.me/<waba_digits>` deep-link returning straight to the Mail Organizer chat."""
    digits = _resolve_waba_phone_digits()
    if digits:
        return f"https://wa.me/{digits}"
    return "whatsapp://"


def build_whatsapp_refresh_deep_link() -> str:
    """Build a 1-tap `https://wa.me/<waba_digits>?text=triage` deep-link."""
    digits = _resolve_waba_phone_digits()
    if digits:
        return f"https://wa.me/{digits}?text=triage"
    return "whatsapp://send?text=triage"


def _truncate_word_safe(text: str, max_chars: int = 68) -> str:
    """Truncate `text` cleanly at a word boundary without cutting words mid-token."""
    cleaned = re.sub(r"\s+", " ", (text or "").strip())
    if len(cleaned) <= max_chars:
        return cleaned
    window = cleaned[: max(12, max_chars - 1)].rstrip()
    if " " in window:
        word_cut = window.rsplit(" ", 1)[0].rstrip(" ,;:-—·")
        if len(word_cut) >= max(10, int(max_chars * 0.55)):
            return f"{word_cut}…"
    return f"{window.rstrip(' ,;:-—·')}…"


_HUMANIZE_ALPHA_DIGITS_RE: Final[re.Pattern[str]] = re.compile(r"^([A-Za-z]+)\d+$")
_HUMANIZE_ACRONYMS: Final[frozenset[str]] = frozenset(
    {"crm", "hr", "it", "qa", "pr", "ops", "vip", "ai", "erp", "gst", "kyc"}
)


def _is_raw_handle_or_alnum_token(name_val: str, canonical_addr: str) -> bool:
    """Return True when `name_val` is empty, equals the email handle, or is a single alphanumeric+digits token."""
    cleaned = (name_val or "").strip()
    if not cleaned or "<" in cleaned:
        return True
    if cleaned.casefold() in {"counterparty", (canonical_addr or "").strip().casefold()}:
        return True
    if " " not in cleaned and _HUMANIZE_ALPHA_DIGITS_RE.match(cleaned) is not None:
        return True
    return False


def _derive_clean_sender_display(
    raw_name: str | None,
    raw_handle: str | None,
) -> tuple[str, str]:
    """Return `(clean_display_name, distinct_handle)` so `From:` never prints `email (email)`."""
    name_clean = (raw_name or "").strip()
    handle_clean = (raw_handle or "").strip()
    if _is_raw_handle_or_alnum_token(name_clean, handle_clean) and "@" in handle_clean:
        local_part = handle_clean.partition("@")[0]
        tokens: list[str] = []
        for raw_tok in re.split(r"[._+\-]+", local_part):
            if not raw_tok or raw_tok.isdigit():
                continue
            m_alnum = _HUMANIZE_ALPHA_DIGITS_RE.match(raw_tok)
            alpha_tok = m_alnum.group(1) if m_alnum is not None else raw_tok
            if not alpha_tok:
                continue
            if alpha_tok.lower() in _HUMANIZE_ACRONYMS:
                tokens.append(alpha_tok.upper())
            else:
                tokens.append(alpha_tok.capitalize())
        if tokens:
            name_clean = " ".join(tokens)
    if not name_clean:
        name_clean = handle_clean or "Counterparty"
    distinct_handle = (
        ""
        if not handle_clean or handle_clean.casefold() == name_clean.casefold()
        else handle_clean
    )
    return name_clean, distinct_handle


def _split_inline_rfc_name_and_handle(raw_value: str | None) -> tuple[str, str]:
    """Split optional RFC display name and canonical email address (never keeping `<...>` brackets)."""
    txt = (raw_value or "").strip()
    if "<" in txt and ">" in txt:
        inline_name = txt.split("<", 1)[0].strip().strip('"').strip("'")
        addr_raw = txt.split("<", 1)[1].split(">", 1)[0].strip()
        return inline_name, canonicalize_handle(addr_raw)
    return "", canonicalize_handle(txt)


def _collect_self_aliases_with_overlay(
    base_aliases: Iterable[str],
    overlay_meta: Mapping[str, Any],
) -> tuple[str, ...]:
    """Combine profile `self_aliases` with any `delivered_to` / `x_original_to` owner handles in `overlay_meta`."""
    out: list[str] = []
    for raw_a in base_aliases:
        if str(raw_a).strip():
            _, ca = _split_inline_rfc_name_and_handle(str(raw_a))
            if ca and ca not in out:
                out.append(ca)
    for hdr_key in ("delivered_to", "x_original_to"):
        raw_hdr = overlay_meta.get(hdr_key)
        if isinstance(raw_hdr, str) and raw_hdr.strip():
            _, ch = _split_inline_rfc_name_and_handle(raw_hdr)
            if ch and ch not in out:
                out.append(ch)
        elif isinstance(raw_hdr, (list, tuple)):
            for item in raw_hdr:
                if str(item).strip():
                    _, ch = _split_inline_rfc_name_and_handle(str(item))
                    if ch and ch not in out:
                        out.append(ch)
    return tuple(out)


def _resolve_recipient_chips(
    contact_repo: ContactAndIdentityRepo,
    *,
    to_handles: Sequence[str],
    cc_handles: Sequence[str],
    primary_sender_handle: str = "",
    fallback_sender_name: str = "",
) -> dict[str, Any]:
    """Resolve `To` and `Cc` handles into clean human member chips & 1-line compact header (`v2.0.16`)."""
    primary_canon = canonicalize_handle(primary_sender_handle) if primary_sender_handle else ""

    def _build_raw_chip(raw_h: str, field_kind: str) -> dict[str, Any] | None:
        inline_name, canon_h = _split_inline_rfc_name_and_handle(raw_h)
        if not canon_h:
            return None
        c_rec = contact_repo.get_by_handle(canon_h)
        cand_name = ""
        if (
            c_rec is not None
            and c_rec.display_name
            and not _is_raw_handle_or_alnum_token(c_rec.display_name, canon_h)
        ):
            cand_name = c_rec.display_name.strip()
        elif inline_name and not _is_raw_handle_or_alnum_token(inline_name, canon_h):
            cand_name = inline_name
        elif (
            primary_canon
            and canon_h == primary_canon
            and fallback_sender_name.strip()
            and not _is_raw_handle_or_alnum_token(fallback_sender_name, canon_h)
        ):
            cand_name = fallback_sender_name.strip()

        clean_name, distinct_email = _derive_clean_sender_display(cand_name, canon_h)
        clean_name = clean_name.replace("<", "").replace(">", "").strip() or canon_h
        if distinct_email.casefold() == clean_name.casefold():
            distinct_email = ""
        return {
            "handle": canon_h,
            "display_name": clean_name,
            "short_name": clean_name,
            "distinct_email": distinct_email,
            "field": field_kind,
            "can_remove": True,
        }

    to_chips: list[dict[str, Any]] = []
    seen_handles: set[str] = set()
    for raw_to in to_handles:
        ch = _build_raw_chip(raw_to, "to")
        if ch is not None and ch["handle"] not in seen_handles:
            seen_handles.add(str(ch["handle"]))
            to_chips.append(ch)

    cc_chips: list[dict[str, Any]] = []
    for raw_cc in cc_handles:
        ch = _build_raw_chip(raw_cc, "cc")
        if ch is not None and ch["handle"] not in seen_handles:
            seen_handles.add(str(ch["handle"]))
            cc_chips.append(ch)

    if len(to_chips) <= 1:
        for tc in to_chips:
            tc["can_remove"] = False

    all_chips = [*to_chips, *cc_chips]
    first_counts: dict[str, int] = {}
    for ch in all_chips:
        words = str(ch["display_name"]).split()
        first_key = (words[0] if words else str(ch["display_name"])).casefold()
        first_counts[first_key] = first_counts.get(first_key, 0) + 1

    for ch in all_chips:
        disp = str(ch["display_name"])
        words = disp.split()
        if len(all_chips) <= 1 or not words:
            ch["short_name"] = disp
        else:
            first_tok = words[0]
            if first_counts.get(first_tok.casefold(), 0) > 1 and len(words) > 1 and words[-1]:
                ch["short_name"] = f"{first_tok} {words[-1][0].upper()}."
            else:
                ch["short_name"] = first_tok

    total_rcpts = len(all_chips)
    if total_rcpts == 0:
        compact_str = (fallback_sender_name or "Counterparty").strip()
    elif total_rcpts == 1:
        compact_str = str(all_chips[0]["display_name"])
    elif total_rcpts == 2:
        compact_str = f"{all_chips[0]['short_name']}, {all_chips[1]['short_name']}"
    else:
        compact_str = (
            f"{all_chips[0]['short_name']}, {all_chips[1]['short_name']} +{total_rcpts - 2}"
        )

    primary_disp = (
        str(to_chips[0]["display_name"])
        if to_chips
        else ((fallback_sender_name or "Counterparty").strip())
    )
    return {
        "to_chips": to_chips,
        "cc_chips": cc_chips,
        "recipients_compact": compact_str,
        "total_recipients": total_rcpts,
        "is_reply_all": total_rcpts > 1 or len(cc_chips) > 0,
        "primary_display_name": primary_disp,
    }
MAX_SHORT_CARD_TICKETS: Final[int] = 4_096
_SHORT_CARD_TICKET_REGISTRY: dict[str, tuple[str, int]] = {}
_JWT_TO_SHORT_CARD_TICKET: dict[str, tuple[str, int]] = {}


def _short_ticket_db_path() -> Path:
    env_override = os.environ.get("MO2_SHORT_TICKETS_DB_PATH", "").strip()
    if env_override:
        return Path(env_override)
    return Path("logs") / "mo2_short_tickets.db"


def persist_durable_short_ticket(
    short_code: str,
    jwt_token: str,
    *,
    exp_ts: int,
    now_ts: int,
) -> None:
    """Persist `r_<12hex>` / `v_<12hex>` short ticket in SQLite so WhatsApp CTA links survive restarts."""
    try:
        db_path = _short_ticket_db_path()
        db_path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(str(db_path), timeout=2.0) as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS mo2_short_tickets ("
                "short_code TEXT PRIMARY KEY, "
                "jwt_token TEXT NOT NULL, "
                "exp_ts INTEGER NOT NULL)"
            )
            conn.execute("DELETE FROM mo2_short_tickets WHERE exp_ts <= ?", (int(now_ts),))
            conn.execute(
                "INSERT OR REPLACE INTO mo2_short_tickets (short_code, jwt_token, exp_ts) "
                "VALUES (?, ?, ?)",
                (short_code, jwt_token, int(exp_ts)),
            )
            conn.commit()
    except Exception:
        pass


def lookup_durable_short_ticket(short_code: str) -> tuple[str, int] | None:
    """Look up a persisted short ticket from SQLite after a process restart."""
    try:
        db_path = _short_ticket_db_path()
        if not db_path.is_file():
            return None
        with sqlite3.connect(str(db_path), timeout=2.0) as conn:
            row = conn.execute(
                "SELECT jwt_token, exp_ts FROM mo2_short_tickets WHERE short_code = ?",
                (short_code,),
            ).fetchone()
            if row is not None and isinstance(row[0], str):
                return str(row[0]), int(row[1])
    except Exception:
        return None
    return None


def register_short_card_ticket(
    jwt_token: str,
    *,
    now_utc: datetime,
    ttl_seconds: int = DEFAULT_CARD_TOKEN_TTL_SECONDS,
) -> str:
    """Register or reuse a mobile-WhatsApp-safe short ticket `r_<12hex>` backed by `jwt_token` (RAM + SQLite)."""
    now_ts = int(now_utc.astimezone(timezone.utc).timestamp())
    exp_ts = now_ts + max(1, int(ttl_seconds))
    existing = _JWT_TO_SHORT_CARD_TICKET.get(jwt_token)
    if existing is not None and existing[1] > now_ts:
        return existing[0]

    expired_codes = [k for k, (_, exp) in list(_SHORT_CARD_TICKET_REGISTRY.items()) if exp <= now_ts]
    for code in expired_codes:
        old_pair = _SHORT_CARD_TICKET_REGISTRY.pop(code, None)
        if old_pair is not None:
            _JWT_TO_SHORT_CARD_TICKET.pop(old_pair[0], None)

    while len(_SHORT_CARD_TICKET_REGISTRY) >= MAX_SHORT_CARD_TICKETS:
        oldest_code = next(iter(_SHORT_CARD_TICKET_REGISTRY))
        old_pair = _SHORT_CARD_TICKET_REGISTRY.pop(oldest_code, None)
        if old_pair is not None:
            _JWT_TO_SHORT_CARD_TICKET.pop(old_pair[0], None)

    short_code = f"r_{uuid.uuid4().hex[:12]}"
    while short_code in _SHORT_CARD_TICKET_REGISTRY:
        short_code = f"r_{uuid.uuid4().hex[:12]}"
    _SHORT_CARD_TICKET_REGISTRY[short_code] = (jwt_token, exp_ts)
    _JWT_TO_SHORT_CARD_TICKET[jwt_token] = (short_code, exp_ts)
    persist_durable_short_ticket(short_code, jwt_token, exp_ts=exp_ts, now_ts=now_ts)
    return short_code


def resolve_card_token_or_short_ticket(card_token: str) -> str:
    """Resolve `r_<12hex>` short ticket to its signed HS256 JWT (RAM first, then durable SQLite across restarts)."""
    cleaned = (card_token or "").strip()
    if not cleaned:
        raise MissingApprovalSignatureError("Missing mobile card magic-link token.")
    if cleaned.startswith("r_") and "." not in cleaned:
        entry = _SHORT_CARD_TICKET_REGISTRY.get(cleaned)
        if entry is None:
            entry = lookup_durable_short_ticket(cleaned)
            if entry is not None:
                _SHORT_CARD_TICKET_REGISTRY[cleaned] = entry
        if entry is None:
            raise MissingApprovalSignatureError("Mobile card short ticket is invalid or expired.")
        return entry[0]
    return cleaned


def ensure_mail_organizer_locales_loaded() -> None:
    """Idempotently register `mail_organizer_v1/locales/*.json` into `core_platform` `I18nCatalog`."""
    cat = get_catalog()
    existing_keys = cat.keys("en_US")
    if (
        "apps.mail_organizer.app.title" not in existing_keys
        or "apps.mail_organizer.mobile_card.deck_progress" not in existing_keys
    ) and LOCALES_DIR.is_dir():
        cat.load_app("mail_organizer", LOCALES_DIR)


@jinja2.pass_context
def _translate_mail_organizer(
    context: jinja2.runtime.Context,
    key: str,
    count: int | None = None,
    **variables: object,
) -> str:
    ensure_mail_organizer_locales_loaded()
    return str(core_translate(context, key, count=count, **variables))


def build_mail_organizer_templates(
    extra_dirs: Sequence[Path] = (),
) -> Jinja2Templates:
    """Build `Jinja2Templates` via `core_platform.app.ui.templating.build_templates` with i18n loaded."""
    ensure_mail_organizer_locales_loaded()
    return cast(
        Jinja2Templates,
        build_templates(
            [TEMPLATES_DIR, *extra_dirs],
            extra_globals={"t": _translate_mail_organizer},
        ),
    )

_NEGATED_ATTACHMENT_CUE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:not\s+attached|nothing\s+attached|no\s+(?:\w+\s+)?attached|unattached|"
    r"wasn['’]?t\s+attached|isn['’]?t\s+attached|aren['’]?t\s+attached|without\s+attachment)\b",
    re.IGNORECASE,
)

_POSITIVE_ATTACHMENT_CUE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:"
    r"please\s+find\s+attached"
    r"|see\s+(?:the\s+)?attached"
    r"|attached\s+herewith"
    r"|enclosed\s+herewith"
    r"|i\s+have\s+attached"
    r"|i['’]ve\s+attached"
    r"|we\s+have\s+attached"
    r"|attaching\b"
    r"|attached\b"
    r")\b",
    re.IGNORECASE,
)
_RAW_PROVENANCE_TAG_RE: Final[re.Pattern[str]] = re.compile(
    r"\s*\[(?:ATOM|K1|SOP|EVENT|REF)[:\s_][^\]]*\]",
    re.IGNORECASE,
)
_COUNTERPARTY_DELIVERABLE_PROMISE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:I(?:'ll|’ll|\s+will)|we(?:'ll|’ll|\s+will))\s+"
    r"(?:send|share|email|forward|submit|deliver|upload|get\s+that(?:\s+over)?)\b",
    re.IGNORECASE,
)
VOICE_SURFACE_PERMISSIONS_POLICY_STR: Final[str] = (
    "camera=(self), geolocation=(self), microphone=(self)"
)


def _format_clean_event_display_text(ev: Any) -> str:
    """Format event body/recap cleanly, unwrapping JSON-list transcripts & preferring full call dialogue."""
    norm_txt = (getattr(ev, "normalized_text", None) or "").strip()
    recap_txt = (getattr(ev, "recap_highlights", None) or "").strip()
    raw_txt = (getattr(ev, "raw_body", None) or "").strip()
    ch_val = getattr(getattr(ev, "channel", None), "value", str(getattr(ev, "channel", "")))

    candidate = (
        norm_txt
        if ch_val in {"VOICE_CALL", "MEETING_AUDIO"} and norm_txt
        else (recap_txt or norm_txt or raw_txt)
    )
    if candidate.startswith("[") and candidate.endswith("]"):
        try:
            parsed_arr = json.loads(candidate)
            if isinstance(parsed_arr, list) and all(isinstance(x, str) for x in parsed_arr):
                candidate = "\n".join(x.strip() for x in parsed_arr if x.strip())
        except Exception:
            pass
    return sanitize_executive_prose(dedup_repeated_text_block(candidate))


def detect_newer_counterparty_deliverable_promise(
    *,
    thread_id: str,
    scoped_events: Sequence[Any],
    counterparty_name: str,
    counterparty_handle: str,
    self_aliases: Iterable[str] = (),
) -> dict[str, Any] | None:
    """Detect if a newer cross-channel call/meeting/chat with the counterparty left the deliverable in THEIR court."""
    thread_ev_times = [
        ev.occurred_at_utc
        for ev in scoped_events
        if getattr(ev, "thread_id", None) == thread_id
        and getattr(ev, "occurred_at_utc", None) is not None
    ]
    if not thread_ev_times:
        return None
    latest_thread_utc = max(thread_ev_times)

    cp_name_clean = (counterparty_name or "").strip()
    cp_first = cp_name_clean.split()[0].casefold() if cp_name_clean else ""
    cp_handle_low = (counterparty_handle or "").strip().casefold()
    cp_local = cp_handle_low.partition("@")[0].replace(".", " ") if "@" in cp_handle_low else ""
    alias_tokens = {
        canonicalize_handle(a).partition("@")[0].replace(".", " ").casefold()
        for a in self_aliases
        if a and a.strip()
    }

    newer_cross = [
        ev
        for ev in scoped_events
        if getattr(ev, "occurred_at_utc", None) is not None
        and ev.occurred_at_utc > latest_thread_utc
        and getattr(getattr(ev, "channel", None), "value", "")
        in {"VOICE_CALL", "MEETING_AUDIO", "WHATSAPP", "WHATSAPP_ZIP"}
    ]
    if not newer_cross:
        return None
    newer_cross.sort(key=lambda e: e.occurred_at_utc)

    for cross_ev in reversed(newer_cross):
        # If counterparty already sent an inbound email AFTER this call/chat, promise may be fulfilled
        has_subsequent_inbound_email = any(
            getattr(getattr(e, "channel", None), "value", "") == "EMAIL"
            and getattr(getattr(e, "direction", None), "value", "") == "INBOUND"
            and e.occurred_at_utc > cross_ev.occurred_at_utc
            for e in scoped_events
        )
        if has_subsequent_inbound_email:
            continue

        dialogue = _format_clean_event_display_text(cross_ev)
        if not dialogue:
            continue

        lines = [ln.strip() for ln in dialogue.splitlines() if ln.strip()]
        matched_promise = ""
        counterparty_participated = False
        for ln in lines:
            if ":" in ln:
                spk_raw, _, utterance = ln.partition(":")
                spk_low = spk_raw.strip().casefold()
                utt_clean = utterance.strip().lstrip("-— ")
                is_owner_spk = spk_low in {"you", "owner"} or any(
                    at and at in spk_low for at in alias_tokens if len(at) >= 3
                )
                is_cp_spk = not is_owner_spk and (
                    (cp_first and len(cp_first) >= 3 and cp_first in spk_low)
                    or (cp_local and len(cp_local) >= 3 and cp_local in spk_low)
                )
                if is_cp_spk:
                    counterparty_participated = True
                    if _COUNTERPARTY_DELIVERABLE_PROMISE_RE.search(utt_clean):
                        matched_promise = utt_clean
            elif (
                getattr(getattr(cross_ev, "direction", None), "value", "") == "INBOUND"
                and _COUNTERPARTY_DELIVERABLE_PROMISE_RE.search(ln)
            ):
                counterparty_participated = True
                matched_promise = ln

        if counterparty_participated and matched_promise:
            ch_raw = getattr(getattr(cross_ev, "channel", None), "value", "VOICE_CALL")
            ch_human = {
                "VOICE_CALL": "Voice Call",
                "MEETING_AUDIO": "Meeting",
                "WHATSAPP": "WhatsApp",
                "WHATSAPP_ZIP": "WhatsApp",
            }.get(ch_raw, "Call")
            return {
                "channel": ch_raw,
                "channel_human": ch_human,
                "occurred_at_utc": cross_ev.occurred_at_utc,
                "date_short": cross_ev.occurred_at_utc.strftime("%b %d"),
                "promise_quote": _truncate_word_safe(matched_promise, max_chars=140),
                "dialogue_excerpt": dialogue[:1200],
            }
    return None


def sanitize_executive_prose(text: str | None) -> str:
    """Strip internal `[ATOM atom_...]` / `[K1 ...]` provenance tokens for executive display."""
    if not text:
        return ""
    cleaned = _RAW_PROVENANCE_TAG_RE.sub("", text)
    return re.sub(r"\s{2,}", " ", cleaned).strip()


def humanize_citation_badge(raw_citation: str | None) -> str:
    """Convert raw `[ATOM atom_xxx | AFFIRMED | VOICE_CALL 2026-08-14 | Speaker]` into clean executive provenance."""
    cleaned = (raw_citation or "").strip()
    if not cleaned:
        return "Verified Vault Record"
    if "[ATOM " in cleaned or cleaned.startswith("ATOM "):
        meta = parse_atom_citation_meta(cleaned)
        ch_raw = (meta.get("channel") or "").strip().upper()
        ch_map = {
            "VOICE_CALL": "Voice Call",
            "MEETING_AUDIO": "Meeting",
            "WHATSAPP": "WhatsApp",
            "EMAIL": "Email",
        }
        ch_lbl = ch_map.get(ch_raw, ch_raw.replace("_", " ").title() if ch_raw else "Verified")
        parts = [p for p in (ch_lbl, meta.get("date", ""), meta.get("speaker", "")) if p]
        if parts:
            return " · ".join(parts)
    return sanitize_executive_prose(cleaned) or "Verified Vault Record"


def _jwt_secret(override: str | None = None) -> str:
    if override and override.strip():
        return override.strip()
    return (settings.JWT_SECRET_KEY or "release100_dev_secret_change_in_prod_32bytes").strip()


def _jwt_signing_key(override: str | None = None) -> bytes:
    raw = _jwt_secret(override).encode("utf-8")
    return raw if len(raw) >= 32 else hashlib.sha256(raw).digest()


def has_promised_attachment_cue(body_text: str) -> bool:
    """Return True if `body_text` contains a non-negated promise of an attachment."""
    scrubbed = _NEGATED_ATTACHMENT_CUE_RE.sub(" ", body_text or "")
    return _POSITIVE_ATTACHMENT_CUE_RE.search(scrubbed) is not None


def format_card_etag(thread_id: str, draft_version: int) -> str:
    """Build deterministic strong HTTP `ETag` header value for a decision card."""
    return f'"{thread_id}:v{draft_version}"'


def parse_if_match_version(if_match: str | None, thread_id: str | None = None) -> int | None:
    """Extract integer `draft_version` from an HTTP `If-Match` header, or `-1` on malformed mismatch."""
    if if_match is None or not if_match.strip():
        return None
    cleaned = if_match.strip()
    if cleaned == "*":
        return None
    if cleaned.startswith("W/"):
        cleaned = cleaned[2:].strip()
    cleaned = cleaned.strip('"').strip("'")
    if thread_id and cleaned.startswith(f"{thread_id}:"):
        cleaned = cleaned[len(thread_id) + 1 :]
    elif ":" in cleaned:
        prefix, suffix = cleaned.rsplit(":", 1)
        if thread_id is not None and prefix != thread_id:
            return -1
        cleaned = suffix
    if cleaned.lower().startswith("v"):
        cleaned = cleaned[1:]
    if cleaned.isdigit():
        return int(cleaned)
    return -1


# ============================================================================
# Signed Short-Lived Magic-Link Token Helpers (`SHARED_03` § 1)
# ============================================================================


class VerifiedCardTokenClaims(BaseModel):
    """Decoded and `ClockPort`-verified claims of a mobile ResQ card JWT."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    tenant_id: str
    user_id: int
    thread_id: str
    jti: str
    issued_at_utc: datetime
    expires_at_utc: datetime


def generate_card_magic_token(
    *,
    tenant_id: str,
    user_id: int,
    thread_id: str,
    now_utc: datetime,
    ttl_seconds: int = DEFAULT_CARD_TOKEN_TTL_SECONDS,
    secret_key: str | None = None,
    jti: str | None = None,
) -> str:
    """Create a short-lived HS256 signed JWT magic-link token for `/mail/triage/{card_token}`."""
    t_now = now_utc.astimezone(timezone.utc)
    exp_utc = t_now + timedelta(seconds=max(1, ttl_seconds))
    token_jti = jti or uuid.uuid4().hex
    payload: dict[str, Any] = {
        "sub": str(user_id),
        "tenant_id": tenant_id,
        "user_id": int(user_id),
        "thread_id": thread_id,
        "purpose": CARD_JWT_PURPOSE,
        "jti": token_jti,
        "iat": int(t_now.timestamp()),
        "nbf": int(t_now.timestamp()),
        "exp": int(exp_utc.timestamp()),
    }
    return str(jwt.encode(payload, _jwt_signing_key(secret_key), algorithm="HS256"))


def verify_card_magic_token(
    card_token: str,
    *,
    now_utc: datetime,
    secret_key: str | None = None,
) -> VerifiedCardTokenClaims:
    """Verify HS256 signature, purpose, blacklist & `ClockPort` expiry (`HTTP 403` on failure)."""
    resolved_jwt = resolve_card_token_or_short_ticket(card_token)
    try:
        payload: dict[str, Any] = jwt.decode(
            resolved_jwt,
            _jwt_signing_key(secret_key),
            algorithms=["HS256"],
            options={
                "verify_exp": False,
                "verify_nbf": False,
                "verify_iat": False,
                "require": ["sub", "tenant_id", "user_id", "thread_id", "purpose", "exp", "jti"],
            },
        )
    except jwt.InvalidTokenError as exc:
        raise MissingApprovalSignatureError(f"Invalid mobile card signature: {exc}") from exc

    if payload.get("purpose") != CARD_JWT_PURPOSE:
        raise MissingApprovalSignatureError("Invalid token purpose for mobile triage card.")

    jti = str(payload.get("jti", ""))
    if jti and get_token_blacklist().is_revoked(jti):
        raise MissingApprovalSignatureError("Mobile card token has been revoked.")

    now_ts = int(now_utc.astimezone(timezone.utc).timestamp())
    nbf_ts = int(payload.get("nbf", 0))
    exp_ts = int(payload.get("exp", 0))
    if now_ts < nbf_ts:
        raise MissingApprovalSignatureError("Mobile card token is not yet valid (nbf).")
    if now_ts >= exp_ts:
        raise MissingApprovalSignatureError("Mobile card magic-link token has expired.")

    return VerifiedCardTokenClaims(
        tenant_id=str(payload["tenant_id"]),
        user_id=int(payload["user_id"]),
        thread_id=str(payload["thread_id"]),
        jti=jti,
        issued_at_utc=datetime.fromtimestamp(int(payload.get("iat", now_ts)), tz=timezone.utc),
        expires_at_utc=datetime.fromtimestamp(exp_ts, tz=timezone.utc),
    )


def build_mobile_card_url(
    *,
    tenant_id: str,
    user_id: int,
    thread_id: str,
    now_utc: datetime,
    base_url: str | None = None,
    ttl_seconds: int = DEFAULT_CARD_TOKEN_TTL_SECONDS,
    secret_key: str | None = None,
    short_ticket: bool = True,
) -> str:
    """Construct clean `/mail/triage/{r_short_or_jwt}` ResQ link URL."""
    token = generate_card_magic_token(
        tenant_id=tenant_id,
        user_id=user_id,
        thread_id=thread_id,
        now_utc=now_utc,
        ttl_seconds=ttl_seconds,
        secret_key=secret_key,
    )
    url_token = (
        register_short_card_ticket(token, now_utc=now_utc, ttl_seconds=ttl_seconds)
        if short_ticket
        else token
    )
    eff_base = (
        base_url
        or getattr(settings, "ORCHESTRATOR_BASE_URL", "")
        or "http://localhost:8000"
    ).rstrip("/")
    return f"{eff_base}/mail/triage/{url_token}"


# ============================================================================
# Thread Supplementary UI Metadata & Controller Service
# ============================================================================


@dataclass
class ThreadCardOverlayMeta:
    """Supplemental per-thread context used by `PROC-U02` card rendering & guards."""

    external_thread_id: str
    sender_handle: str = "counterparty@example.com"
    sender_display_name: str = "Counterparty"
    recipient_tier: RelationshipTier = RelationshipTier.CLIENT
    contested_slot_keys: tuple[str, ...] = ()
    contradiction_count: int = 0
    gap_items: tuple[dict[str, str], ...] = ()
    revocation_checklist: tuple[RevocationChecklistItem, ...] = ()
    crm_context_strip: str | None = None
    attachment_vault_ids: tuple[str, ...] = ()
    explicit_amount_mismatch_hold: bool = False
    amount_mismatch_summary: str | None = None
    sender_asks: tuple[str, ...] = ()
    tone_flag: str = "NEUTRAL"
    bcc_handles: tuple[str, ...] = ()
    event_occurred_at_utc: datetime | None = None
    prechecked_cloud_url_acls: dict[str, bool] = field(default_factory=dict)


class MobileCardSurfaceService:
    """Encrypted SQLite vault-backed controller implementing `STEP_05A` § 2 (`PROC-U02`)."""

    def __init__(
        self,
        *,
        vault_port: SovereignVaultPort | None = None,
        cipher: VaultCipherPort | None = None,
        keys_resolver: Callable[[str, int], UnlockedVaultKeys] | None = None,
        mail_port: MailProviderPort | None = None,
        cloud_drive_port: CloudDrivePort | None = None,
        whatsapp_port: WhatsAppChannelPort | None = None,
        calendar_port: CalendarProviderPort | None = None,
        audio_port: EphemeralAudioPort | None = None,
        inference_port: TriEngineInferencePort | None = None,
        on_demand_synthesizer: Callable[[str, int, str], Awaitable[bool]] | None = None,
        corroboration_backfiller: Callable[[str, int, str], Awaitable[bool]] | None = None,
        thread_relooker: Callable[[str, int, str], Awaitable[dict[str, Any]]] | None = None,
        outbox: PlatformOutboxQueue | None = None,
        audit_engine: AuditEngine | None = None,
        clock: ClockPort | None = None,
        jwt_secret: str | None = None,
        undo_window_seconds: int = UndoHoldSeconds,
    ) -> None:
        self._vault_port = vault_port
        default_mk = hashlib.sha256(_jwt_secret(jwt_secret).encode("utf-8")).digest()
        self._cipher: VaultCipherPort = cipher if cipher is not None else VaultCipher(default_mk)
        self._keys_resolver = keys_resolver
        self._mail_port = mail_port
        self._cloud_drive_port = cloud_drive_port
        self._whatsapp_port = whatsapp_port
        self._calendar_port = calendar_port
        self._audio_port = audio_port
        self._inference_port = inference_port
        self._on_demand_synthesizer = on_demand_synthesizer
        self._corroboration_backfiller = corroboration_backfiller
        self._thread_relooker = thread_relooker
        self._outbox = outbox
        self._audit_engine = audit_engine
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._jwt_secret = jwt_secret
        self._undo_window_seconds = max(1, int(undo_window_seconds))

        # Standalone encrypted in-memory SQLite fallback when vault_port is not injected
        self._mem_engines: dict[tuple[str, int], sessionmaker[Session]] = {}
        self._default_keys: dict[tuple[str, int], UnlockedVaultKeys] = {}
        self._overlays: dict[tuple[str, int, str], ThreadCardOverlayMeta] = {}
        self._pooled_ram_indices: dict[tuple[str, int], Any] = {}

    @property
    def clock(self) -> ClockPort:
        return self._clock

    @property
    def on_demand_synthesizer(self) -> Callable[[str, int, str], Awaitable[bool]] | None:
        return self._on_demand_synthesizer

    def get_pooled_ram_index(self, tenant_id: str, user_id: int) -> Any:
        return self._pooled_ram_indices.get((tenant_id.strip(), int(user_id)))

    def issue_card_token(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        ttl_seconds: int = DEFAULT_CARD_TOKEN_TTL_SECONDS,
    ) -> str:
        return generate_card_magic_token(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=thread_id,
            now_utc=self._clock.now_utc(),
            ttl_seconds=ttl_seconds,
            secret_key=self._jwt_secret,
        )

    def issue_short_card_ticket(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        ttl_seconds: int = DEFAULT_CARD_TOKEN_TTL_SECONDS,
    ) -> str:
        now_utc = self._clock.now_utc()
        jwt_tok = generate_card_magic_token(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=thread_id,
            now_utc=now_utc,
            ttl_seconds=ttl_seconds,
            secret_key=self._jwt_secret,
        )
        return register_short_card_ticket(jwt_tok, now_utc=now_utc, ttl_seconds=ttl_seconds)

    def build_card_url(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        base_url: str | None = None,
        ttl_seconds: int = DEFAULT_CARD_TOKEN_TTL_SECONDS,
        short_ticket: bool = True,
    ) -> str:
        return build_mobile_card_url(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=thread_id,
            now_utc=self._clock.now_utc(),
            base_url=base_url,
            ttl_seconds=ttl_seconds,
            secret_key=self._jwt_secret,
            short_ticket=short_ticket,
        )

    def verify_token(self, card_token: str) -> VerifiedCardTokenClaims:
        return verify_card_magic_token(
            card_token,
            now_utc=self._clock.now_utc(),
            secret_key=self._jwt_secret,
        )

    def resolve_keys(self, tenant_id: str, user_id: int) -> UnlockedVaultKeys:
        if self._keys_resolver is not None:
            return self._keys_resolver(tenant_id, user_id)
        key_pair = (tenant_id, user_id)
        if key_pair not in self._default_keys:
            seed = hashlib.sha256(f"mo2_keys|{tenant_id}|{user_id}".encode("utf-8")).digest()
            dek_pers = hashlib.sha256(f"mo2_pers|{tenant_id}|{user_id}".encode("utf-8")).digest()
            k_hmac = hashlib.sha256(f"mo2_hmac|{tenant_id}|{user_id}".encode("utf-8")).digest()
            self._default_keys[key_pair] = UnlockedVaultKeys(
                tenant_id=tenant_id,
                user_id=user_id,
                privacy_mode=PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
                dek_work=seed,
                dek_personal=dek_pers,
                k_hmac=k_hmac,
            )
        return self._default_keys[key_pair]

    @asynccontextmanager
    async def open_vault_session(
        self,
        tenant_id: str,
        user_id: int,
        *,
        write: bool = False,
    ) -> AsyncIterator[Session]:
        if self._vault_port is not None:
            async with self._vault_port.acquire_user_session(
                tenant_id, user_id, write=write
            ) as handle:
                self._pooled_ram_indices[(tenant_id.strip(), int(user_id))] = getattr(
                    handle, "ram_index", None
                )
                sess: Session = handle.session
                yield sess
                if write:
                    sess.commit()
            return

        key_pair = (tenant_id, user_id)
        if key_pair not in self._mem_engines:
            engine = create_engine(
                "sqlite:///:memory:",
                connect_args={"check_same_thread": False},
                poolclass=StaticPool,
            )
            UserVaultBase.metadata.create_all(engine)
            self._mem_engines[key_pair] = sessionmaker(bind=engine, expire_on_commit=False)

        sess = self._mem_engines[key_pair]()
        try:
            yield sess
            if write:
                sess.commit()
        except Exception:
            sess.rollback()
            raise
        finally:
            sess.close()

    @staticmethod
    def _overlay_to_meta_dict(overlay: ThreadCardOverlayMeta) -> dict[str, Any]:
        return {
            "external_thread_id": overlay.external_thread_id,
            "sender_handle": overlay.sender_handle,
            "sender_display_name": overlay.sender_display_name,
            "recipient_tier": overlay.recipient_tier.value,
            "contested_slot_keys": list(overlay.contested_slot_keys),
            "contradiction_count": overlay.contradiction_count,
            "gap_items": [dict(g) for g in overlay.gap_items],
            "revocation_checklist": [
                r.model_dump(mode="json") for r in overlay.revocation_checklist
            ],
            "crm_context_strip": overlay.crm_context_strip,
            "attachment_vault_ids": list(overlay.attachment_vault_ids),
            "explicit_amount_mismatch_hold": overlay.explicit_amount_mismatch_hold,
            "amount_mismatch_summary": overlay.amount_mismatch_summary,
            "sender_asks": list(overlay.sender_asks),
            "tone_flag": overlay.tone_flag,
            "bcc_handles": list(overlay.bcc_handles),
            "event_occurred_at_utc": (
                format_utc_iso(overlay.event_occurred_at_utc)
                if overlay.event_occurred_at_utc is not None
                else None
            ),
            "prechecked_cloud_url_acls": dict(overlay.prechecked_cloud_url_acls),
        }

    def _hydrate_overlay_from_thread_record(
        self,
        session: Session,
        keys: UnlockedVaultKeys,
        user_id: int,
        thread: ThreadRecord,
        mem_overlay: ThreadCardOverlayMeta | None = None,
    ) -> ThreadCardOverlayMeta:
        meta = thread.overlay_meta
        ext_tid = (
            thread.external_thread_id
            or (
                mem_overlay.external_thread_id
                if mem_overlay is not None
                and not mem_overlay.external_thread_id.startswith("ext:")
                else None
            )
            or str(meta.get("external_thread_id") or "")
            or (mem_overlay.external_thread_id if mem_overlay is not None else "")
            or f"ext:{thread.thread_id}"
        )

        sender_handle = (
            mem_overlay.sender_handle
            if mem_overlay is not None
            and mem_overlay.sender_handle not in ("", "counterparty@example.com")
            else str(meta.get("sender_handle") or "")
        )
        sender_display_name = (
            mem_overlay.sender_display_name
            if mem_overlay is not None
            and mem_overlay.sender_display_name not in ("", "Counterparty")
            else str(meta.get("sender_display_name") or "")
        )
        rcpt_tier: RelationshipTier | None = (
            mem_overlay.recipient_tier
            if mem_overlay is not None
            and mem_overlay.sender_handle not in ("", "counterparty@example.com")
            else None
        )
        if rcpt_tier is None:
            raw_tier = meta.get("recipient_tier")
            if isinstance(raw_tier, RelationshipTier):
                rcpt_tier = raw_tier
            elif isinstance(raw_tier, str) and raw_tier in {m.value for m in RelationshipTier}:
                rcpt_tier = RelationshipTier(raw_tier)

        if sender_handle in ("", "counterparty@example.com"):
            prof_repo = VaultProfileAndConsentRepo(
                session, self._cipher, keys, clock=self._clock
            )
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            prof = prof_repo.get_user_profile(user_id)
            aliases = prof.self_aliases if prof is not None else ()
            cp = thr_repo.resolve_thread_counterparty(thread.thread_id, aliases)
            if cp is not None:
                sender_handle = cp.primary_handle
                sender_display_name = cp.display_name
                rcpt_tier = cp.relationship_tier

        raw_rev = meta.get("revocation_checklist")
        rev_items: tuple[RevocationChecklistItem, ...] = (
            mem_overlay.revocation_checklist
            if mem_overlay is not None and mem_overlay.revocation_checklist
            else (
                tuple(
                    r
                    if isinstance(r, RevocationChecklistItem)
                    else RevocationChecklistItem.model_validate(r)
                    for r in raw_rev
                )
                if isinstance(raw_rev, (list, tuple))
                else ()
            )
        )
        raw_evt_dt = meta.get("event_occurred_at_utc")
        evt_dt: datetime | None = (
            mem_overlay.event_occurred_at_utc
            if mem_overlay is not None and mem_overlay.event_occurred_at_utc is not None
            else (
                raw_evt_dt
                if isinstance(raw_evt_dt, datetime)
                else (
                    parse_utc_iso(raw_evt_dt)
                    if isinstance(raw_evt_dt, str) and raw_evt_dt.strip()
                    else None
                )
            )
        )
        raw_acls = meta.get("prechecked_cloud_url_acls")
        acls_dict: dict[str, bool] = (
            dict(mem_overlay.prechecked_cloud_url_acls)
            if mem_overlay is not None and mem_overlay.prechecked_cloud_url_acls
            else (
                {str(k): bool(v) for k, v in raw_acls.items()}
                if isinstance(raw_acls, Mapping)
                else {}
            )
        )

        return ThreadCardOverlayMeta(
            external_thread_id=ext_tid,
            sender_handle=sender_handle or "counterparty@example.com",
            sender_display_name=sender_display_name or sender_handle or "Counterparty",
            recipient_tier=rcpt_tier or RelationshipTier.CLIENT,
            contested_slot_keys=(
                mem_overlay.contested_slot_keys
                if mem_overlay is not None and mem_overlay.contested_slot_keys
                else tuple(str(k) for k in meta.get("contested_slot_keys", ()))
            ),
            contradiction_count=(
                mem_overlay.contradiction_count
                if mem_overlay is not None and mem_overlay.contradiction_count > 0
                else int(meta.get("contradiction_count") or 0)
            ),
            gap_items=(
                mem_overlay.gap_items
                if mem_overlay is not None and mem_overlay.gap_items
                else tuple(
                    {str(k): str(v) for k, v in item.items()}
                    for item in meta.get("gap_items", ())
                    if isinstance(item, Mapping)
                )
            ),
            revocation_checklist=rev_items,
            crm_context_strip=(
                mem_overlay.crm_context_strip
                if mem_overlay is not None and mem_overlay.crm_context_strip is not None
                else (
                    str(meta["crm_context_strip"])
                    if meta.get("crm_context_strip") is not None
                    else None
                )
            ),
            attachment_vault_ids=(
                mem_overlay.attachment_vault_ids
                if mem_overlay is not None and mem_overlay.attachment_vault_ids
                else tuple(str(v) for v in meta.get("attachment_vault_ids", ()))
            ),
            explicit_amount_mismatch_hold=bool(
                (mem_overlay is not None and mem_overlay.explicit_amount_mismatch_hold)
                or meta.get("explicit_amount_mismatch_hold", False)
            ),
            amount_mismatch_summary=(
                mem_overlay.amount_mismatch_summary
                if mem_overlay is not None and mem_overlay.amount_mismatch_summary is not None
                else (
                    str(meta["amount_mismatch_summary"])
                    if meta.get("amount_mismatch_summary") is not None
                    else None
                )
            ),
            sender_asks=(
                mem_overlay.sender_asks
                if mem_overlay is not None and mem_overlay.sender_asks
                else tuple(str(s) for s in meta.get("sender_asks", ()))
            ),
            tone_flag=(
                mem_overlay.tone_flag
                if mem_overlay is not None and mem_overlay.tone_flag != "NEUTRAL"
                else str(meta.get("tone_flag") or "NEUTRAL")
            ),
            bcc_handles=(
                mem_overlay.bcc_handles
                if mem_overlay is not None and mem_overlay.bcc_handles
                else tuple(str(h) for h in meta.get("bcc_handles", ()))
            ),
            event_occurred_at_utc=evt_dt,
            prechecked_cloud_url_acls=acls_dict,
        )

    def set_thread_overlay(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        overlay: ThreadCardOverlayMeta,
    ) -> None:
        self._overlays[(tenant_id, user_id, thread_id)] = overlay

    def get_thread_overlay(
        self,
        tenant_id: str,
        user_id: int,
        thread_id: str,
    ) -> ThreadCardOverlayMeta:
        key = (tenant_id, user_id, thread_id)
        cached = self._overlays.get(key)
        if (
            cached is not None
            and not cached.external_thread_id.startswith("ext:")
            and cached.sender_handle not in ("", "counterparty@example.com")
        ):
            return cached

        # Hydrate directly from `vault.db` (or standalone in-memory engine) on cold miss
        try:
            keys = self.resolve_keys(tenant_id, user_id)
            if isinstance(self._vault_port, SovereignVaultPool):
                vault_path = self._vault_port.resolve_vault_path(tenant_id, user_id)
                if vault_path.is_file():
                    eng = create_engine(f"sqlite:///{vault_path.as_posix()}", future=True)
                    try:
                        with Session(eng) as sess:
                            thr_repo = ThreadAndEventRepo(
                                sess, self._cipher, keys, clock=self._clock
                            )
                            thr = thr_repo.get_thread_by_id(thread_id)
                            if thr is not None:
                                hydrated = self._hydrate_overlay_from_thread_record(
                                    sess, keys, user_id, thr, cached
                                )
                                self._overlays[key] = hydrated
                                return hydrated
                    finally:
                        eng.dispose()
            elif (tenant_id, user_id) in self._mem_engines:
                with self._mem_engines[(tenant_id, user_id)]() as mem_sess:
                    thr_repo = ThreadAndEventRepo(
                        mem_sess, self._cipher, keys, clock=self._clock
                    )
                    thr = thr_repo.get_thread_by_id(thread_id)
                    if thr is not None:
                        hydrated = self._hydrate_overlay_from_thread_record(
                            mem_sess, keys, user_id, thr, cached
                        )
                        self._overlays[key] = hydrated
                        return hydrated
        except Exception:
            pass

        if cached is not None:
            return cached
        return ThreadCardOverlayMeta(external_thread_id=f"ext:{thread_id}")

    @staticmethod
    def _is_thread_active_in_resq_deck(
        session: Session,
        candidate_thr: Any,
        now_utc: datetime,
    ) -> bool:
        """Return True iff `candidate_thr` is genuinely pending an owner decision in the mobile ResQ Deck."""
        excluded_wf = {
            ThreadWorkflowState.RESOLVED,
            ThreadWorkflowState.SWEPT,
            ThreadWorkflowState.SENT_WAITING_THEM,
            ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
        }
        if candidate_thr.workflow_state in excluded_wf:
            return False
        if candidate_thr.ball_in_court == BallInCourt.DELEGATEE:
            return False
        if (
            candidate_thr.desktop_staged_slot_utc is not None
            and candidate_thr.desktop_staged_slot_utc > now_utc
        ):
            return False
        if (
            candidate_thr.resurface_at_utc is not None
            and candidate_thr.resurface_at_utc > now_utc
        ):
            return False
        if not (
            candidate_thr.ui_zone in {UiZone.ACTION_QUEUE, UiZone.COLD_SCREENER}
            or candidate_thr.pre_t0_bucket
            == PreT0Bucket.BURIED_UNCLOSED_FORGOTTEN_15_TO_90D
        ):
            return False
        latest_draft_row = session.scalars(
            select(StagedDraftModel)
            .where(StagedDraftModel.thread_id == candidate_thr.thread_id)
            .order_by(StagedDraftModel.draft_version.desc())
        ).first()
        if latest_draft_row is not None and latest_draft_row.status in {
            DraftStatus.UNDO_HOLD.value,
            DraftStatus.QUEUED_OUTBOX.value,
            DraftStatus.SENT.value,
            DraftStatus.NATIVE_DRAFT_STAGED.value,
        }:
            return False
        return True

    @staticmethod
    def _list_threads_by_zone_resilient(
        session: Session,
        thr_repo: ThreadAndEventRepo,
        keys: UnlockedVaultKeys,
        ui_zone: UiZone | None = None,
    ) -> list[ThreadRecord]:
        try:
            return thr_repo.list_threads_by_zone(ui_zone)
        except VaultIntegrityOrTamperError:
            stmt = select(ThreadModel)
            if ui_zone is not None:
                stmt = stmt.where(ThreadModel.ui_zone == ui_zone.value)
            if not (keys.dek_personal is not None and not keys.is_break_glass_handover):
                stmt = stmt.where(ThreadModel.dek_scope == DekScope.WORK.value)
            stmt = stmt.order_by(ThreadModel.updated_at_utc.desc())
            out: list[ThreadRecord] = []
            for row in session.scalars(stmt).all():
                try:
                    out.append(thr_repo._decode_thread(row))
                except VaultIntegrityOrTamperError:
                    continue
            return out

    def _resolve_next_unhandled_deck_url(
        self,
        session: Session,
        thr_repo: ThreadAndEventRepo,
        *,
        tenant_id: str,
        user_id: int,
        exclude_thread_id: str,
        now_utc: datetime,
    ) -> tuple[str | None, int]:
        """Return `(next_short_card_url, remaining_count)` across remaining unhandled deck threads."""
        urgency_rank = {
            UrgencyTier.CRITICAL_CUTOFF: 4,
            UrgencyTier.HIGH: 3,
            UrgencyTier.NORMAL: 2,
            UrgencyTier.LOW: 1,
        }
        keys = self.resolve_keys(tenant_id, user_id)
        remaining = [
            t
            for t in self._list_threads_by_zone_resilient(session, thr_repo, keys, None)
            if t.thread_id != exclude_thread_id
            and self._is_thread_active_in_resq_deck(session, t, now_utc)
        ]
        remaining.sort(
            key=lambda t: (
                -urgency_rank.get(t.urgency_tier, 0),
                t.sla_due_utc or (now_utc + timedelta(days=365)),
                t.thread_id,
            )
        )
        if not remaining:
            return None, 0
        next_ticket = self.issue_short_card_ticket(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=remaining[0].thread_id,
        )
        return f"/mail/triage/{next_ticket}", len(remaining)

    async def resolve_queue_head_or_staged_summary(
        self,
        *,
        tenant_id: str,
        user_id: int,
    ) -> dict[str, Any]:
        """Resolve dynamic `__queue__` head plus Desktop-staged, Native-Draft, and Awaiting-Staff counts."""
        now_utc = self._clock.now_utc()
        keys = self.resolve_keys(tenant_id, user_id)
        urgency_rank = {
            UrgencyTier.CRITICAL_CUTOFF: 4,
            UrgencyTier.HIGH: 3,
            UrgencyTier.NORMAL: 2,
            UrgencyTier.LOW: 1,
        }
        desktop_staged_items: list[dict[str, str]] = []
        native_draft_items: list[dict[str, str]] = []
        awaiting_staff_items: list[dict[str, str]] = []
        active_threads: list[Any] = []
        swept_count = 0

        async with self.open_vault_session(tenant_id, user_id, write=False) as session:
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            for thr in self._list_threads_by_zone_resilient(session, thr_repo, keys, None):
                if thr.ui_zone == UiZone.AUTO_SWEPT:
                    swept_count += 1
                    continue
                if thr.workflow_state in {
                    ThreadWorkflowState.RESOLVED,
                    ThreadWorkflowState.SWEPT,
                    ThreadWorkflowState.SENT_WAITING_THEM,
                }:
                    continue
                if self._is_thread_active_in_resq_deck(session, thr, now_utc):
                    active_threads.append(thr)
                    continue
                short_tok = self.issue_short_card_ticket(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    thread_id=thr.thread_id,
                )
                item_url = f"/mail/triage/{short_tok}"
                if (
                    thr.desktop_staged_slot_utc is not None
                    and thr.desktop_staged_slot_utc > now_utc
                ):
                    desktop_staged_items.append(
                        {
                            "thread_id": thr.thread_id,
                            "subject": thr.subject or thr.thread_id,
                            "slot_short": thr.desktop_staged_slot_utc.strftime("%b %d, %H:%M UTC"),
                            "url": item_url,
                        }
                    )
                    continue
                if (
                    thr.workflow_state == ThreadWorkflowState.AWAITING_INTERNAL_INPUT
                    or thr.ball_in_court == BallInCourt.DELEGATEE
                ):
                    awaiting_staff_items.append(
                        {
                            "thread_id": thr.thread_id,
                            "subject": thr.subject or thr.thread_id,
                            "url": item_url,
                        }
                    )
                    continue
                latest_d = session.scalars(
                    select(StagedDraftModel)
                    .where(StagedDraftModel.thread_id == thr.thread_id)
                    .order_by(StagedDraftModel.draft_version.desc())
                ).first()
                if latest_d is not None and latest_d.status == DraftStatus.NATIVE_DRAFT_STAGED.value:
                    native_draft_items.append(
                        {
                            "thread_id": thr.thread_id,
                            "subject": thr.subject or thr.thread_id,
                            "url": item_url,
                        }
                    )

        active_threads.sort(
            key=lambda t: (
                -urgency_rank.get(t.urgency_tier, 0),
                t.sla_due_utc or (now_utc + timedelta(days=365)),
                t.thread_id,
            )
        )
        lead_active_url: str | None = None
        lead_active_thread_id: str | None = None
        if active_threads:
            lead_active_thread_id = str(active_threads[0].thread_id)
            lead_tok = self.issue_short_card_ticket(
                tenant_id=tenant_id,
                user_id=user_id,
                thread_id=lead_active_thread_id,
            )
            lead_active_url = f"/mail/triage/{lead_tok}"

        queue_tok = self.issue_short_card_ticket(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=LIVE_QUEUE_HEAD_SENTINEL,
        )
        return {
            "active_count": len(active_threads),
            "lead_active_thread_id": lead_active_thread_id,
            "lead_active_url": lead_active_url,
            "queue_launcher_url": f"/mail/triage/{queue_tok}",
            "desktop_staged_items": desktop_staged_items,
            "native_draft_items": native_draft_items,
            "awaiting_staff_items": awaiting_staff_items,
            "swept_count": swept_count,
        }

    async def seed_card_fixture(
        self,
        *,
        tenant_id: str = "default_tenant",
        user_id: int = 1,
        thread_id: str = "thr_1",
        external_thread_id: str | None = None,
        subject: str = "Quarterly Renewal & Pricing Schedule",
        card_summary: str = "Client asked to confirm renewal pricing and delivery schedule.",
        situation_id: str | None = None,
        channel: ChannelKind = ChannelKind.EMAIL,
        dek_scope: DekScope = DekScope.WORK,
        ui_zone: UiZone = UiZone.ACTION_QUEUE,
        workflow_state: ThreadWorkflowState = ThreadWorkflowState.READY_TO_SEND,
        recipient_action: RecipientAction = RecipientAction.DECIDE_APPROVE,
        urgency_tier: UrgencyTier = UrgencyTier.HIGH,
        ball_in_court: BallInCourt = BallInCourt.USER,
        is_bcc_recipient: bool = False,
        allow_one_tap_approve: bool = True,
        sla_due_utc: datetime | None = None,
        cnt_rev_rows: Sequence[CntRevDiffRow] = (),
        loss_aversion_banner: str | None = None,
        staged_draft: StagedDraftDto | None = None,
        staff_asks: Sequence[RedactedStaffAskSpec] = (),
        staff_ask_status: StaffChaseStatus = StaffChaseStatus.STAGED_AWAITING_TAP,
        attachments: Sequence[AttachmentMetaDto] = (),
        atoms: Sequence[SemanticAtomDto] = (),
        owned_domains: Sequence[str] = ("acme.com",),
        self_aliases: Sequence[str] = ("owner@acme.com",),
        overlay: ThreadCardOverlayMeta | None = None,
    ) -> str:
        """Seed encrypted vault rows for a decision card and return its signed `card_token`."""
        now_utc = self._clock.now_utc()
        keys = self.resolve_keys(tenant_id, user_id)
        ext_tid = external_thread_id or (overlay.external_thread_id if overlay else f"ext:{thread_id}")

        eff_overlay = overlay or ThreadCardOverlayMeta(
            external_thread_id=ext_tid,
            attachment_vault_ids=tuple(a.vault_file_id for a in attachments),
        )
        if not eff_overlay.attachment_vault_ids and attachments:
            eff_overlay.attachment_vault_ids = tuple(a.vault_file_id for a in attachments)
        seed_overlay_meta = self._overlay_to_meta_dict(eff_overlay)

        async with self.open_vault_session(tenant_id, user_id, write=True) as session:
            prof_repo = VaultProfileAndConsentRepo(
                session, self._cipher, keys, clock=self._clock
            )
            prof_repo.upsert_user_profile(
                current_title="VP Operations",
                self_aliases=self_aliases,
                owned_domains=owned_domains,
            )

            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            thr_repo.upsert_thread(
                external_thread_id=ext_tid,
                channel=channel,
                dek_scope=dek_scope,
                ui_zone=ui_zone,
                workflow_state=workflow_state,
                recipient_action=recipient_action,
                urgency_tier=urgency_tier,
                subject=subject,
                situation_id=situation_id,
                ball_in_court=ball_in_court,
                is_bcc_recipient=is_bcc_recipient,
                allow_one_tap_approve=allow_one_tap_approve,
                sla_due_utc=sla_due_utc,
                card_summary=card_summary,
                cnt_rev_rows=cnt_rev_rows,
                loss_aversion_banner=loss_aversion_banner,
                overlay_meta=seed_overlay_meta,
                thread_id=thread_id,
                now_utc=now_utc,
            )

            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            if staged_draft is not None:
                draft_repo.stage_or_bump_draft(staged_draft, now_utc=now_utc)
            if staff_asks:
                contact_repo = ContactAndIdentityRepo(
                    session, self._cipher, keys, clock=self._clock
                )
                for spec in staff_asks:
                    if contact_repo.get_by_id(spec.delegate_contact_id) is None:
                        contact_repo.upsert_contact(
                            handle=f"{spec.delegate_contact_id}@acme.com",
                            display_name=spec.delegate_contact_id,
                            relationship_tier=RelationshipTier.STAFF,
                            contact_id=spec.delegate_contact_id,
                            now_utc=now_utc,
                        )
                draft_repo.create_staff_chases(
                    thread_id,
                    staff_asks,
                    status=staff_ask_status,
                    now_utc=now_utc,
                )

            if attachments:
                att_repo = AttachmentAndExtLinkRepo(
                    session, self._cipher, keys, clock=self._clock
                )
                for att in attachments:
                    att_repo.upsert_attachment(
                        source_event_id=f"ev_{thread_id}",
                        meta=att,
                        dek_scope=dek_scope,
                    )

            if atoms:
                atom_repo = SemanticAtomAndFactRepo(
                    session, self._cipher, keys, clock=self._clock
                )
                for atom in atoms:
                    atom_repo.insert_atom(atom, recorded_at_utc=now_utc)

        self.set_thread_overlay(tenant_id, user_id, thread_id, eff_overlay)

        return self.issue_card_token(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=thread_id,
        )

    def _get_latest_thread_draft(
        self,
        session: Session,
        draft_repo: DraftAndChaseRepo,
        thread_id: str,
    ) -> StagedDraftDto | None:
        row = session.scalar(
            select(StagedDraftModel)
            .where(StagedDraftModel.thread_id == thread_id)
            .order_by(StagedDraftModel.draft_version.desc())
        )
        if row is None:
            return None
        return draft_repo.get_draft(row.draft_id)

    def _list_thread_chases(
        self,
        session: Session,
        draft_repo: DraftAndChaseRepo,
        thread_id: str,
    ) -> list[Any]:
        rows = session.scalars(
            select(StaffChaseModel)
            .where(StaffChaseModel.thread_id == thread_id)
            .order_by(StaffChaseModel.created_at_utc.asc())
        ).all()
        scope = draft_repo._resolve_thread_scope(thread_id)
        return [draft_repo._decode_chase(r, scope) for r in rows]

    def _load_thread_attachments(
        self,
        session: Session,
        att_repo: AttachmentAndExtLinkRepo,
        thread_id: str,
        overlay: ThreadCardOverlayMeta,
        draft: StagedDraftDto | None,
    ) -> list[AttachmentMetaDto]:
        ids: list[str] = list(overlay.attachment_vault_ids)
        if draft is not None:
            for vid in draft.attached_vault_ids:
                if vid not in ids:
                    ids.append(vid)
        ev_rows = session.scalars(
            select(AttachmentVaultModel.vault_file_id).where(
                AttachmentVaultModel.source_event_id == f"ev_{thread_id}"
            )
        ).all()
        for vid in ev_rows:
            if vid not in ids:
                ids.append(vid)
        linked_ev_rows = session.scalars(
            select(AttachmentVaultModel.vault_file_id)
            .join(
                InteractionEventModel,
                InteractionEventModel.event_id == AttachmentVaultModel.source_event_id,
            )
            .where(InteractionEventModel.thread_id == thread_id)
        ).all()
        for vid in linked_ev_rows:
            if vid not in ids:
                ids.append(vid)

        loaded: list[AttachmentMetaDto] = []
        for vid in ids:
            meta = att_repo.get_attachment(vid)
            if meta is not None:
                loaded.append(meta)
        return loaded

    @staticmethod
    def _compute_sender_monogram(display_name: str, handle: str) -> str:
        """Derive a clean 1-2 character uppercase monogram for avatar badges."""
        source = (display_name or handle or "?").strip()
        if "@" in source and not display_name:
            source = source.split("@", 1)[0]
        tokens = [tok for tok in re.split(r"[^A-Za-z0-9]+", source) if tok]
        if len(tokens) >= 2:
            return (tokens[0][0] + tokens[1][0]).upper()
        if len(tokens) == 1:
            return tokens[0][:2].upper()
        return "?"

    @staticmethod
    def _cnt_rev_impact_priority(row: Mapping[str, Any], index: int) -> tuple[int, int]:
        """Sort key changes by decision weight: Money/Amounts -> Deadlines/SLA -> Terms (`PROC-U11` § 3)."""
        blob = " ".join(
            str(row.get(k) or "")
            for k in ("human_label", "slot_label", "cnt_clean", "rev_clean", "delta_clean")
        ).casefold()
        if any(sym in blob for sym in ("₹", "$", "€", "£")) or re.search(
            r"\b(?:rs|inr|usd|quote|amount|price|cost|total|fee|cap|budget|invoice|advance|payment|lakh|lakhs|crore|crores)\b",
            blob,
        ):
            return (0, index)
        if re.search(
            r"\b(?:sla|due|deadline|date|day|days|delivery|schedule|cutoff|time|eta|window)\b",
            blob,
        ):
            return (1, index)
        return (2, index)

    @staticmethod
    def _build_editorial_verdict_and_body(
        *,
        subject: str | None,
        clean_summary: str,
        sender_asks: Sequence[str],
        card_kind_val: str,
        why_needs_you: str,
    ) -> tuple[str, str, bool]:
        """Produce boxless 1-line `verdict_headline`, non-duplicative `editorial_summary`, and `is_long_summary`."""
        subj_clean = (subject or "").strip() or "Decision Required"
        summary_clean = clean_summary.strip()
        if card_kind_val == CardKind.ALERT.value:
            verdict = subj_clean
            body = summary_clean or why_needs_you.strip()
        elif sender_asks:
            lead_ask = sender_asks[0].strip()
            if len(lead_ask) <= 96 and lead_ask.casefold() != summary_clean.casefold():
                verdict = lead_ask
                body = summary_clean
            else:
                verdict = subj_clean
                body = summary_clean or lead_ask
        else:
            verdict = subj_clean
            body = summary_clean
        if body.casefold() == verdict.casefold():
            body = ""
        is_long = len(body) > 185
        return (verdict, body, is_long)

    async def render_card_state(
        self,
        claims: VerifiedCardTokenClaims,
        *,
        skip_blocking_synthesis: bool = False,
        skip_external_drift_rpc: bool = False,
        include_deck_context: bool = False,
    ) -> dict[str, Any]:
        """Execute `GET /mail/triage/{card_token}` live re-verification and assemble `DecisionCardViewModel`."""
        if not skip_blocking_synthesis and self._on_demand_synthesizer is not None:
            try:
                await self._on_demand_synthesizer(
                    claims.tenant_id, claims.user_id, claims.thread_id
                )
            except Exception:
                pass
        now_utc = self._clock.now_utc()
        keys = self.resolve_keys(claims.tenant_id, claims.user_id)
        overlay = self.get_thread_overlay(claims.tenant_id, claims.user_id, claims.thread_id)

        async with self.open_vault_session(claims.tenant_id, claims.user_id, write=True) as session:
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            att_repo = AttachmentAndExtLinkRepo(session, self._cipher, keys, clock=self._clock)
            atom_repo = SemanticAtomAndFactRepo(session, self._cipher, keys, clock=self._clock)

            thread = thr_repo.get_thread_by_id(claims.thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {claims.thread_id}")
            overlay = self._hydrate_overlay_from_thread_record(
                session, keys, claims.user_id, thread, self._overlays.get((claims.tenant_id, claims.user_id, claims.thread_id))
            )
            self._overlays[(claims.tenant_id, claims.user_id, claims.thread_id)] = overlay

            # 1. Check external sent reply drift (`has_external_sent_reply_since` — EMAIL threads only)
            superseded_external = False
            if (
                not skip_external_drift_rpc
                and self._mail_port is not None
                and thread.channel == ChannelKind.EMAIL
                and not overlay.external_thread_id.startswith(
                    ("wa:", "call:", "mtg:", "meeting:", "tr_thr:")
                )
            ):
                ext_sent = await self._mail_port.has_external_sent_reply_since(
                    claims.tenant_id,
                    claims.user_id,
                    overlay.external_thread_id,
                    thread.updated_at_utc,
                )
                if ext_sent:
                    draft_repo.invalidate_if_external_sent(claims.thread_id, now_utc=now_utc)
                    thread = thr_repo.upsert_thread(
                        external_thread_id=overlay.external_thread_id,
                        channel=thread.channel,
                        dek_scope=thread.dek_scope,
                        ui_zone=UiZone.BRIEFING_WAITING,
                        workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
                        recipient_action=thread.recipient_action,
                        urgency_tier=thread.urgency_tier,
                        subject=thread.subject,
                        project_id=thread.project_id,
                        situation_id=thread.situation_id,
                        managerial_mode=thread.managerial_mode,
                        ball_in_court=BallInCourt.COUNTERPARTY,
                        pre_t0_bucket=thread.pre_t0_bucket,
                        is_bcc_recipient=thread.is_bcc_recipient,
                        allow_one_tap_approve=False,
                        sla_due_utc=thread.sla_due_utc,
                        resurface_at_utc=thread.resurface_at_utc,
                        desktop_staged_slot_utc=thread.desktop_staged_slot_utc,
                        card_summary=thread.card_summary,
                        precomputed_diff=thread.precomputed_diff,
                        cnt_rev_rows=thread.cnt_rev_rows,
                        loss_aversion_banner=thread.loss_aversion_banner,
                        thread_id=thread.thread_id,
                        now_utc=now_utc,
                    )
                    superseded_external = True

            # 2. Run live `PROC-D03.reverify_on_open` against active situation atoms
            active_atoms: list[SemanticAtomDto] = (
                atom_repo.list_situation_hot_atoms(thread.situation_id)
                if thread.situation_id is not None
                else []
            )
            reverify_resolved: tuple[str, ...] = ()
            if overlay.contested_slot_keys:
                anchor_dt = overlay.event_occurred_at_utc or thread.updated_at_utc
                rev_res = reverify_on_open(anchor_dt, overlay.contested_slot_keys, active_atoms)
                reverify_resolved = tuple(sorted(rev_res.resolved_slots.keys()))

            draft = self._get_latest_thread_draft(session, draft_repo, thread.thread_id)
            if draft is not None and draft.status == DraftStatus.SUPERSEDED_BY_EXTERNAL_SEND:
                superseded_external = True

            chases = self._list_thread_chases(session, draft_repo, thread.thread_id)
            has_chase_mismatch = any(
                c.status == StaffChaseStatus.AMOUNT_MISMATCH_HOLD for c in chases
            )
            has_amount_mismatch_hold = (
                overlay.explicit_amount_mismatch_hold or has_chase_mismatch
            )

            attachments = self._load_thread_attachments(
                session, att_repo, thread.thread_id, overlay, draft
            )
            comp_eval = evaluate_complexity_circuit_breaker(
                attachments=attachments,
                contradiction_count=overlay.contradiction_count,
                has_amount_mismatch_hold=has_amount_mismatch_hold,
            )
            if comp_eval.complexity_mode == ComplexityMode.VISUAL_CROP_REVIEW_REQUIRED:
                has_amount_mismatch_hold = True

            # Book desktop_staged_slot_utc via CalendarProviderPort on LAPTOP_HANDOFF_REQUIRED
            if (
                comp_eval.requires_laptop_handoff
                and self._calendar_port is not None
                and thread.desktop_staged_slot_utc is None
            ):
                slot_utc = await self._calendar_port.find_next_free_desktop_slot(
                    claims.tenant_id, claims.user_id, now_utc
                )
                thread = thr_repo.upsert_thread(
                    external_thread_id=overlay.external_thread_id,
                    channel=thread.channel,
                    dek_scope=thread.dek_scope,
                    ui_zone=thread.ui_zone,
                    workflow_state=thread.workflow_state,
                    recipient_action=thread.recipient_action,
                    urgency_tier=thread.urgency_tier,
                    subject=thread.subject,
                    project_id=thread.project_id,
                    situation_id=thread.situation_id,
                    managerial_mode=thread.managerial_mode,
                    ball_in_court=thread.ball_in_court,
                    pre_t0_bucket=thread.pre_t0_bucket,
                    is_bcc_recipient=thread.is_bcc_recipient,
                    allow_one_tap_approve=False,
                    sla_due_utc=thread.sla_due_utc,
                    resurface_at_utc=thread.resurface_at_utc,
                    desktop_staged_slot_utc=slot_utc,
                    card_summary=thread.card_summary,
                    precomputed_diff=thread.precomputed_diff,
                    cnt_rev_rows=thread.cnt_rev_rows,
                    loss_aversion_banner=thread.loss_aversion_banner,
                    thread_id=thread.thread_id,
                    now_utc=now_utc,
                )

            raw_synth_evs = thr_repo.list_thread_events(thread.thread_id)
            latest_body_text = "\n".join(
                f"{e.raw_body or ''}\n{e.normalized_text or ''}" for e in raw_synth_evs[-2:]
            ).strip()
            raw_risk_flags = tuple(str(r) for r in (thread.overlay_meta.get("risk_flags") or ()))
            portal_auto = is_allowlisted_portal_console_sender(
                overlay.sender_handle or "",
                thread.subject or "",
                latest_body_text,
            )
            sender_is_auto = bool(thread.overlay_meta.get("sender_is_automated")) or portal_auto
            draft_eligible_flag = (
                False
                if portal_auto
                else is_draft_eligible_for_thread(
                    ui_zone=thread.ui_zone,
                    recipient_action=thread.recipient_action,
                    to_handles=[overlay.sender_handle] if overlay.sender_handle else [],
                    sender_handle=overlay.sender_handle or "",
                    channel=thread.channel,
                    series_escalated_non_reply=bool(
                        sender_is_auto
                        and (
                            "critical_state_change" in raw_risk_flags
                            or int(thread.overlay_meta.get("series_severity") or 0) >= 90
                        )
                    ),
                    workflow_state=thread.workflow_state,
                    allow_sent_waiting_followup=True,
                )
            )
            card_kind = classify_card_kind(
                ui_zone=thread.ui_zone,
                draft_eligible=draft_eligible_flag,
                sender_is_automated=sender_is_auto,
                series_key=str(thread.overlay_meta.get("series_key") or "") or None,
                risk_flags=raw_risk_flags,
            )

            # Self-Heal B: Suppress failed-draft state on allowlisted portal / non-reply ALERT cards
            if (
                (card_kind == CardKind.ALERT or not draft_eligible_flag)
                and draft is not None
                and draft.status == DraftStatus.DRAFT_GENERATION_FAILED
            ):
                draft = None

            missing_att = bool(
                draft is not None
                and len(draft.attached_vault_ids) == 0
                and has_promised_attachment_cue(draft.body_text)
            )

            # Self-Heal A: Clear false-positive mixed_domain_warning when all external recipients were pre-existing on the thread
            heal_prof_repo = VaultProfileAndConsentRepo(
                session, self._cipher, keys, clock=self._clock
            )
            heal_user_prof = heal_prof_repo.get_user_profile(claims.user_id)
            heal_owned_domains = heal_user_prof.owned_domains if heal_user_prof is not None else ()
            heal_meta_to = tuple(
                str(h).strip()
                for h in (thread.overlay_meta.get("to_handles") or ())
                if str(h).strip()
            )
            heal_meta_cc = tuple(
                str(h).strip()
                for h in (thread.overlay_meta.get("cc_handles") or ())
                if str(h).strip()
            )
            heal_preexisting_handles = (overlay.sender_handle, *heal_meta_to, *heal_meta_cc)
            if (
                draft is not None
                and draft.mixed_domain_warning
                and are_all_external_recipients_preexisting(
                    (*draft.to_handles, *draft.cc_handles),
                    owned_domains=heal_owned_domains,
                    preexisting_thread_handles=heal_preexisting_handles,
                )
            ):
                draft_row_heal = session.get(StagedDraftModel, draft.draft_id)
                if draft_row_heal is not None:
                    draft_row_heal.mixed_domain_warning = 0
                    session.flush()
                draft = draft.model_copy(update={"mixed_domain_warning": False})
                can_restore_1tap = bool(
                    draft_eligible_flag
                    and comp_eval.allow_one_tap_approve
                    and not has_amount_mismatch_hold
                    and not superseded_external
                    and not thread.is_bcc_recipient
                    and draft.status == DraftStatus.STAGED
                    and draft.draft_mode != DraftMode.OWNER_WORDS_TALKING_POINTS
                    and not draft.unshared_cloud_link_warning
                    and not missing_att
                )
                if not thread.allow_one_tap_approve and can_restore_1tap:
                    ext_tid_heal = str(
                        thread.overlay_meta.get("external_thread_id")
                        or thread.external_thread_id
                        or overlay.external_thread_id
                        or f"ext:{thread.thread_id}"
                    )
                    thread = thr_repo.upsert_thread(
                        external_thread_id=ext_tid_heal,
                        channel=thread.channel,
                        dek_scope=thread.dek_scope,
                        ui_zone=thread.ui_zone,
                        workflow_state=thread.workflow_state,
                        recipient_action=thread.recipient_action,
                        urgency_tier=thread.urgency_tier,
                        subject=thread.subject,
                        project_id=thread.project_id,
                        situation_id=thread.situation_id,
                        managerial_mode=thread.managerial_mode,
                        ball_in_court=thread.ball_in_court,
                        pre_t0_bucket=thread.pre_t0_bucket,
                        is_bcc_recipient=thread.is_bcc_recipient,
                        allow_one_tap_approve=True,
                        sla_due_utc=thread.sla_due_utc,
                        resurface_at_utc=thread.resurface_at_utc,
                        desktop_staged_slot_utc=thread.desktop_staged_slot_utc,
                        card_summary=thread.card_summary,
                        precomputed_diff=thread.precomputed_diff,
                        cnt_rev_rows=thread.cnt_rev_rows,
                        loss_aversion_banner=thread.loss_aversion_banner,
                        overlay_meta=thread.overlay_meta,
                        thread_id=thread.thread_id,
                        now_utc=thread.updated_at_utc,
                    )

            allow_reply_all = not thread.is_bcc_recipient
            allow_1tap = bool(
                thread.allow_one_tap_approve
                and comp_eval.allow_one_tap_approve
                and not has_amount_mismatch_hold
                and not superseded_external
                and draft is not None
                and draft.status == DraftStatus.STAGED
                and draft.draft_mode != DraftMode.OWNER_WORDS_TALKING_POINTS
                and not draft.unshared_cloud_link_warning
                and not draft.mixed_domain_warning
                and not missing_att
            )

            staged_asks = tuple(
                RedactedStaffAskSpec(
                    chase_id=c.chase_id,
                    barrier_group_id=c.barrier_group_id,
                    delegate_contact_id=c.staff_contact_id,
                    delivery_channel=c.delivery_channel,
                    redacted_question_1line=c.redacted_question,
                    forbidden_terms_stripped=(),
                    sla_cutoff_utc=c.sla_cutoff_utc,
                )
                for c in chases
                if c.status == StaffChaseStatus.STAGED_AWAITING_TAP
            )

            visual_crops: list[dict[str, str]] = []
            for att in attachments:
                if att.visual_crop_png_bytes:
                    visual_crops.append(
                        {
                            "vault_file_id": att.vault_file_id,
                            "filename": att.filename,
                            "mime_type": "image/png",
                            "b64_data": base64.b64encode(att.visual_crop_png_bytes).decode("ascii"),
                            "extracted_summary": att.extracted_summary,
                        }
                    )

            view_model = DecisionCardViewModel(
                thread_id=thread.thread_id,
                situation_id=thread.situation_id,
                ui_zone=thread.ui_zone,
                workflow_state=thread.workflow_state,
                urgency_tier=thread.urgency_tier,
                complexity_mode=comp_eval.complexity_mode,
                is_bcc_recipient=thread.is_bcc_recipient,
                allow_reply_all=allow_reply_all,
                allow_one_tap_approve=allow_1tap,
                ball_in_court=thread.ball_in_court,
                loss_aversion_banner=thread.loss_aversion_banner,
                crm_context_strip=overlay.crm_context_strip,
                cnt_rev_rows=thread.cnt_rev_rows,
                gap_items=overlay.gap_items,
                one_tap_staff_asks=staged_asks,
                revocation_checklist=overlay.revocation_checklist,
                staged_draft=draft,
            )

            draft_ver = draft.draft_version if draft is not None else 0
            etag = format_card_etag(thread.thread_id, draft_ver)

            deck_items: list[dict[str, Any]] = []
            deck_position = 1
            deck_total = 1
            prev_card_url: str | None = None
            next_card_url: str | None = None
            swept_count = 0
            handled_summary_items: list[dict[str, Any]] = []
            resolved_briefs: list[dict[str, Any]] = []
            handled_groups: list[dict[str, Any]] = []
            handled_count = 0
            cleared_items: list[dict[str, Any]] = []
            cleared_groups: list[dict[str, Any]] = []
            series_members_view: list[dict[str, Any]] = []
            series_milestones_view: list[dict[str, Any]] = []
            alert_timeline_steps: tuple[str, ...] = ()
            conversation_story_steps: tuple[str, ...] = ()
            conversation_milestones_view: list[dict[str, Any]] = []
            bounced_recipients: list[str] = [
                str(b).strip()
                for b in (thread.overlay_meta.get("bounced_recipients") or ())
                if str(b).strip()
            ]
            sender_asks_view: list[str] = []
            decision_option_pills: list[dict[str, str]] = []
            timeline_events_view: list[dict[str, Any]] = []
            corroborating_atoms_view: list[dict[str, Any]] = []
            attachments_view: list[dict[str, Any]] = []
            cnt_rev_rows_view: list[dict[str, Any]] = []
            dictation_lines: list[str] = [
                str(ln).strip()
                for ln in thread.overlay_meta.get("dictation_lines", ())
                if str(ln).strip()
            ]
            inb_synth_evs = [e for e in raw_synth_evs if e.direction == EventDirection.INBOUND]
            latest_synth_ev_id = (
                (inb_synth_evs[-1] if inb_synth_evs else raw_synth_evs[-1]).event_id
                if raw_synth_evs
                else ""
            )
            synth_marker = str(thread.overlay_meta.get("sys2_synthesized_event_id") or "")
            raw_auto_heal_ver = thread.overlay_meta.get("auto_heal_attempted_draft_ver")
            auto_heal_attempted_ver = int(raw_auto_heal_ver or 0)
            needs_background_synthesis = bool(
                self._on_demand_synthesizer is not None
                and (
                    (
                        thread.workflow_state == ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS
                        and (not latest_synth_ev_id or synth_marker != latest_synth_ev_id)
                    )
                    or (
                        draft is not None
                        and draft.status == DraftStatus.DRAFT_GENERATION_FAILED
                        and not staged_asks
                        and not bool(thread.overlay_meta.get("bg_synthesized"))
                        and auto_heal_attempted_ver != draft.draft_version
                    )
                )
            )
            if (card_kind == CardKind.ALERT or not draft_eligible_flag) and (
                bool((thread.card_summary or "").strip()) or raw_auto_heal_ver is not None
            ):
                needs_background_synthesis = False

            for cr_row in thread.cnt_rev_rows:
                cr_dict = cr_row.model_dump(mode="json")
                cr_dict["human_label"] = humanize_slot_label(cr_row.slot_label)
                cr_dict["cnt_clean"] = sanitize_executive_prose(cr_row.cnt_baseline)
                cr_dict["rev_clean"] = sanitize_executive_prose(cr_row.rev_current)
                cr_dict["delta_clean"] = sanitize_executive_prose(cr_row.delta_summary)
                cr_dict["human_citation"] = humanize_citation_badge(cr_row.source_citation)
                cnt_rev_rows_view.append(cr_dict)
            cnt_rev_rows_view = [
                row
                for _, row in sorted(
                    enumerate(cnt_rev_rows_view),
                    key=lambda pair: self._cnt_rev_impact_priority(pair[1], pair[0]),
                )
            ]

            attached_set = set(draft.attached_vault_ids) if draft is not None else set()
            for att in attachments:
                attachments_view.append(
                    {
                        "vault_file_id": att.vault_file_id,
                        "filename": att.filename,
                        "mime_type": att.mime_type,
                        "byte_size_kb": max(1, round(att.byte_size / 1024)),
                        "extracted_summary": sanitize_executive_prose(att.extracted_summary),
                        "is_attached": att.vault_file_id in attached_set,
                    }
                )

            if include_deck_context:
                prof_repo = VaultProfileAndConsentRepo(
                    session, self._cipher, keys, clock=self._clock
                )
                contact_repo = ContactAndIdentityRepo(
                    session, self._cipher, keys, clock=self._clock
                )
                self_aliases = prof_repo.get_self_aliases()

                all_threads = self._list_threads_by_zone_resilient(
                    session, thr_repo, keys, None
                )
                swept_threads = [t for t in all_threads if t.ui_zone == UiZone.AUTO_SWEPT]
                swept_count = len(swept_threads)
                briefing_all = [t for t in all_threads if t.ui_zone == UiZone.BRIEFING_WAITING]
                handled_count = sum(
                    1
                    for t in briefing_all
                    if not t.overlay_meta.get("series_superseded_by")
                )
                briefing_groups = group_similar_threads(briefing_all)
                for grp in briefing_groups[:15]:
                    g_lead = grp.lead
                    h_ticket = self.issue_short_card_ticket(
                        tenant_id=claims.tenant_id,
                        user_id=claims.user_id,
                        thread_id=g_lead.thread_id,
                    )
                    grp_members_view: list[dict[str, Any]] = []
                    for gm in grp.members[:10]:
                        m_ticket = self.issue_short_card_ticket(
                            tenant_id=claims.tenant_id,
                            user_id=claims.user_id,
                            thread_id=gm.thread_id,
                        )
                        grp_members_view.append(
                            {
                                "thread_id": gm.thread_id,
                                "subject": gm.subject or gm.thread_id,
                                "occurred_short": gm.updated_at_utc.strftime("%b %d"),
                                "card_url": f"/mail/triage/{m_ticket}",
                                "reopen_url": f"/mail/triage/{m_ticket}/reopen",
                            }
                        )
                    g_entry = {
                        "group_key": grp.group_key,
                        "thread_id": g_lead.thread_id,
                        "subject": g_lead.subject or g_lead.thread_id,
                        "member_count": grp.member_count,
                        "latest_short": g_lead.updated_at_utc.strftime("%b %d"),
                        "card_url": f"/mail/triage/{h_ticket}",
                        "reopen_url": f"/mail/triage/{h_ticket}/reopen",
                        "members": grp_members_view,
                    }
                    handled_groups.append(g_entry)
                    handled_summary_items.append(g_entry)

                # Ensure every visible un-superseded thread beyond top 15 stays searchable if small backlog
                seen_h_ids = {it["thread_id"] for it in handled_summary_items}
                for b_thr in sorted(
                    [t for t in briefing_all if not t.overlay_meta.get("series_superseded_by")],
                    key=lambda t: t.updated_at_utc,
                    reverse=True,
                )[:15]:
                    if b_thr.thread_id in seen_h_ids:
                        continue
                    b_ticket = self.issue_short_card_ticket(
                        tenant_id=claims.tenant_id,
                        user_id=claims.user_id,
                        thread_id=b_thr.thread_id,
                    )
                    handled_summary_items.append(
                        {
                            "thread_id": b_thr.thread_id,
                            "subject": b_thr.subject or b_thr.thread_id,
                            "member_count": int(b_thr.overlay_meta.get("series_member_count") or 1),
                            "card_url": f"/mail/triage/{b_ticket}",
                            "reopen_url": f"/mail/triage/{b_ticket}/reopen",
                            "members": [],
                        }
                    )

                # `PROC-U08`: brief the owner once on resolved alert series, then close (`brief_pending -> False`).
                pending_briefs = sorted(
                    [t for t in briefing_all if t.overlay_meta.get("brief_pending")],
                    key=lambda t: t.updated_at_utc,
                    reverse=True,
                )[:10]
                for pb_thr in pending_briefs:
                    pb_ticket = self.issue_short_card_ticket(
                        tenant_id=claims.tenant_id,
                        user_id=claims.user_id,
                        thread_id=pb_thr.thread_id,
                    )
                    resolved_briefs.append(
                        {
                            "thread_id": pb_thr.thread_id,
                            "subject": pb_thr.subject or pb_thr.thread_id,
                            "resolution_summary": str(
                                pb_thr.overlay_meta.get("resolution_summary") or pb_thr.subject or ""
                            ),
                            "member_count": int(pb_thr.overlay_meta.get("resolved_series_member_count") or 1),
                            "resolved_short": pb_thr.updated_at_utc.strftime("%b %d"),
                            "card_url": f"/mail/triage/{pb_ticket}",
                            "reopen_url": f"/mail/triage/{pb_ticket}/reopen",
                        }
                    )
                    thr_repo.update_thread_overlay_meta(
                        pb_thr.thread_id,
                        {"brief_pending": False, "briefed_at_utc": now_utc.isoformat()},
                        now_utc=now_utc,
                    )

                swept_groups = group_similar_threads(swept_threads)
                for s_grp in swept_groups[:15]:
                    s_lead = s_grp.lead
                    c_ticket = self.issue_short_card_ticket(
                        tenant_id=claims.tenant_id,
                        user_id=claims.user_id,
                        thread_id=s_lead.thread_id,
                    )
                    c_members_view: list[dict[str, Any]] = []
                    for cm in s_grp.members[:10]:
                        cm_tok = self.issue_short_card_ticket(
                            tenant_id=claims.tenant_id,
                            user_id=claims.user_id,
                            thread_id=cm.thread_id,
                        )
                        c_members_view.append(
                            {
                                "thread_id": cm.thread_id,
                                "subject": cm.subject or cm.thread_id,
                                "occurred_short": cm.updated_at_utc.strftime("%b %d"),
                                "card_url": f"/mail/triage/{cm_tok}",
                                "reopen_url": f"/mail/triage/{cm_tok}/reopen",
                            }
                        )
                    c_entry = {
                        "group_key": s_grp.group_key,
                        "thread_id": s_lead.thread_id,
                        "subject": s_lead.subject or s_lead.thread_id,
                        "member_count": s_grp.member_count,
                        "latest_short": s_lead.updated_at_utc.strftime("%b %d"),
                        "card_url": f"/mail/triage/{c_ticket}",
                        "reopen_url": f"/mail/triage/{c_ticket}/reopen",
                        "members": c_members_view,
                    }
                    cleared_groups.append(c_entry)
                    cleared_items.append(c_entry)

                cur_gk = series_group_key_for_thread(
                    thread_id=thread.thread_id,
                    subject=thread.subject or "",
                    sender_handle=overlay.sender_handle or "",
                    overlay_meta=thread.overlay_meta,
                )
                same_group = [
                    t
                    for t in all_threads
                    if series_group_key_for_thread(
                        thread_id=t.thread_id,
                        subject=t.subject or "",
                        sender_handle=str(t.overlay_meta.get("sender_handle") or ""),
                        overlay_meta=t.overlay_meta,
                    )
                    == cur_gk
                ]
                same_group.sort(key=lambda t: t.updated_at_utc, reverse=True)
                alert_timeline_steps = extract_alert_timeline_steps(
                    [t.subject or "" for t in same_group]
                )
                if len(same_group) > 1 or int(thread.overlay_meta.get("series_member_count") or 1) > 1:
                    raw_series_inputs: list[dict[str, Any]] = []
                    for sm in same_group[:20]:
                        sm_tok = self.issue_short_card_ticket(
                            tenant_id=claims.tenant_id,
                            user_id=claims.user_id,
                            thread_id=sm.thread_id,
                        )
                        sm_evs = thr_repo.list_thread_events(sm.thread_id)
                        sm_body = (sm_evs[-1].raw_body or sm_evs[-1].normalized_text) if sm_evs else ""
                        sm_sender = str(
                            sm.overlay_meta.get("sender_display_name")
                            or sm.overlay_meta.get("sender_handle")
                            or ""
                        )
                        sm_src_url, _ = extract_safe_source_url(
                            sm_body,
                            sender_handle=str(sm.overlay_meta.get("sender_handle") or ""),
                            external_thread_id=sm.external_thread_id,
                        )
                        sm_state = (
                            "This card"
                            if sm.thread_id == thread.thread_id
                            else ("Cleared" if sm.ui_zone == UiZone.AUTO_SWEPT else "Folded")
                        )
                        series_members_view.append(
                            {
                                "thread_id": sm.thread_id,
                                "subject": sm.subject or sm.thread_id,
                                "occurred_short": sm.updated_at_utc.strftime("%b %d, %H:%M UTC"),
                                "is_current": sm.thread_id == thread.thread_id,
                                "state_label": sm_state,
                                "card_url": f"/mail/triage/{sm_tok}",
                                "reopen_url": f"/mail/triage/{sm_tok}/reopen",
                            }
                        )
                        raw_series_inputs.append(
                            {
                                "thread_id": sm.thread_id,
                                "subject": sm.subject or sm.thread_id,
                                "sender_label": sm_sender,
                                "occurred_at_utc": sm.updated_at_utc,
                                "occurred_short": sm.updated_at_utc.strftime("%b %d"),
                                "state_label": sm_state,
                                "raw_body": sm_body,
                                "source_url": sm_src_url,
                                "card_url": f"/mail/triage/{sm_tok}",
                                "reopen_url": f"/mail/triage/{sm_tok}/reopen",
                                "can_reopen": sm.thread_id != thread.thread_id,
                            }
                        )
                    ai_series_summary_by_tid: dict[str, str] = {
                        sm.thread_id: sanitize_executive_prose(sm.card_summary).strip()
                        for sm in same_group[:20]
                        if bool(sm.overlay_meta.get("card_summary_is_ai"))
                        and sm.card_summary
                        and sm.card_summary.strip()
                    }
                    for p_ms in build_progressive_series_milestones(
                        raw_series_inputs, active_thread_id=thread.thread_id
                    ):
                        eff_s_delta = (
                            ai_series_summary_by_tid.get(p_ms.thread_id)
                            or p_ms.delta_line
                        )
                        series_milestones_view.append(
                            {
                                "milestone_id": p_ms.milestone_id,
                                "thread_id": p_ms.thread_id,
                                "date_label": p_ms.date_label,
                                "badge_label": p_ms.badge_label,
                                "sender_label": p_ms.sender_label,
                                "delta_line": eff_s_delta,
                                "reference_text": p_ms.reference_text,
                                "source_url": p_ms.source_url,
                                "card_url": p_ms.card_url,
                                "reopen_url": p_ms.reopen_url,
                                "repeat_count": p_ms.repeat_count,
                                "collapsed_items": list(p_ms.collapsed_items),
                                "is_current": p_ms.is_current,
                                "can_reopen": p_ms.can_reopen,
                            }
                        )
                urgency_rank = {
                    UrgencyTier.CRITICAL_CUTOFF: 4,
                    UrgencyTier.HIGH: 3,
                    UrgencyTier.NORMAL: 2,
                    UrgencyTier.LOW: 1,
                }
                queue_candidates = [
                    t
                    for t in all_threads
                    if (
                        t.thread_id == thread.thread_id
                        or self._is_thread_active_in_resq_deck(session, t, now_utc)
                    )
                ]
                queue_candidates.sort(
                    key=lambda t: (
                        -urgency_rank.get(t.urgency_tier, 0),
                        t.sla_due_utc or (now_utc + timedelta(days=365)),
                        t.thread_id,
                    )
                )
                if not queue_candidates:
                    queue_candidates = [thread]

                for idx, q_thr in enumerate(queue_candidates):
                    q_ticket = self.issue_short_card_ticket(
                        tenant_id=claims.tenant_id,
                        user_id=claims.user_id,
                        thread_id=q_thr.thread_id,
                    )
                    q_url = f"/mail/triage/{q_ticket}"
                    is_curr = q_thr.thread_id == thread.thread_id
                    if is_curr:
                        deck_position = idx + 1
                    deck_items.append(
                        {
                            "position": idx + 1,
                            "thread_id": q_thr.thread_id,
                            "subject": q_thr.subject or q_thr.thread_id,
                            "summary_1line": _truncate_word_safe(
                                sanitize_executive_prose(q_thr.card_summary or ""), max_chars=74
                            ),
                            "urgency_tier": q_thr.urgency_tier.value,
                            "workflow_state": q_thr.workflow_state.value,
                            "url": q_url,
                            "is_current": is_curr,
                        }
                    )

                deck_total = len(deck_items)
                curr_idx = max(0, deck_position - 1)
                if curr_idx > 0:
                    prev_card_url = str(deck_items[curr_idx - 1]["url"])
                if curr_idx + 1 < deck_total:
                    next_card_url = str(deck_items[curr_idx + 1]["url"])
                elif deck_total > 1:
                    next_card_url = str(deck_items[0]["url"])

                four_leg = assemble_four_leg_thread_evidence(
                    session,
                    self._cipher,
                    keys,
                    thread_id=thread.thread_id,
                    ram_index=self.get_pooled_ram_index(claims.tenant_id, claims.user_id),
                    self_aliases=self_aliases,
                    clock=self._clock,
                )

                actor_cache: dict[str, str] = {}

                def _resolve_speaker(cid: str | None) -> str:
                    if not cid:
                        return overlay.sender_display_name or "Counterparty"
                    if cid in actor_cache:
                        return actor_cache[cid]
                    c_rec = contact_repo.get_by_id(cid)
                    if c_rec is None:
                        name = overlay.sender_display_name or "Participant"
                    elif canonicalize_handle(c_rec.primary_handle) in self_aliases:
                        name = "You"
                    else:
                        name = c_rec.display_name or c_rec.primary_handle or "Participant"
                    actor_cache[cid] = name
                    return name

                for ev in four_leg.all_scoped_events[-8:]:
                    disp_txt = _format_clean_event_display_text(ev)
                    if not disp_txt:
                        continue
                    spk = (
                        "You"
                        if ev.direction in {EventDirection.OUTBOUND, EventDirection.SMB_ECHO}
                        else _resolve_speaker(ev.sender_contact_id)
                    )
                    timeline_events_view.append(
                        {
                            "event_id": ev.event_id,
                            "channel": ev.channel.value,
                            "direction": ev.direction.value,
                            "speaker_name": spk,
                            "occurred_short": ev.occurred_at_utc.strftime("%b %d, %H:%M UTC"),
                            "display_text": disp_txt[:900],
                            "is_current_thread": ev.thread_id == thread.thread_id,
                        }
                    )

                cp_clean_for_promise, _ = _derive_clean_sender_display(
                    overlay.sender_display_name, overlay.sender_handle
                )
                pending_cp_promise = detect_newer_counterparty_deliverable_promise(
                    thread_id=thread.thread_id,
                    scoped_events=four_leg.all_scoped_events,
                    counterparty_name=cp_clean_for_promise,
                    counterparty_handle=overlay.sender_handle,
                    self_aliases=self_aliases,
                )
                if pending_cp_promise is not None:
                    promise_banner = (
                        f"Waiting on {cp_clean_for_promise} ({pending_cp_promise['date_short']} "
                        f"{pending_cp_promise['channel_human']}): \"{pending_cp_promise['promise_quote']}\""
                    )
                    view_model = view_model.model_copy(
                        update={
                            "ball_in_court": BallInCourt.COUNTERPARTY,
                            "loss_aversion_banner": view_model.loss_aversion_banner or promise_banner,
                        }
                    )
                    if thread.ball_in_court != BallInCourt.COUNTERPARTY:
                        thread = thr_repo.upsert_thread(
                            external_thread_id=overlay.external_thread_id,
                            channel=thread.channel,
                            dek_scope=thread.dek_scope,
                            ui_zone=thread.ui_zone,
                            workflow_state=thread.workflow_state,
                            recipient_action=thread.recipient_action,
                            urgency_tier=thread.urgency_tier,
                            subject=thread.subject,
                            project_id=thread.project_id,
                            situation_id=thread.situation_id,
                            managerial_mode=thread.managerial_mode,
                            ball_in_court=BallInCourt.COUNTERPARTY,
                            pre_t0_bucket=thread.pre_t0_bucket,
                            is_bcc_recipient=thread.is_bcc_recipient,
                            allow_one_tap_approve=thread.allow_one_tap_approve,
                            sla_due_utc=thread.sla_due_utc,
                            resurface_at_utc=thread.resurface_at_utc,
                            desktop_staged_slot_utc=thread.desktop_staged_slot_utc,
                            card_summary=thread.card_summary,
                            precomputed_diff=thread.precomputed_diff,
                            cnt_rev_rows=thread.cnt_rev_rows,
                            loss_aversion_banner=thread.loss_aversion_banner or promise_banner,
                            overlay_meta=thread.overlay_meta,
                            thread_id=thread.thread_id,
                            now_utc=now_utc,
                        )

                for p_at in (*four_leg.primary_atoms, *four_leg.related_project_atoms)[:6]:
                    if p_at.entity_slot_key.startswith("cmt_slot:"):
                        continue
                    c_meta = parse_atom_citation_meta(p_at.citation_prose_atom)
                    corroborating_atoms_view.append(
                        {
                            "human_label": humanize_slot_label(p_at.entity_slot_key),
                            "value": sanitize_executive_prose(p_at.rev_current_value),
                            "baseline": sanitize_executive_prose(p_at.cnt_baseline_value),
                            "channel": c_meta["channel"] or "VAULT",
                            "speaker": c_meta["speaker"] or "Verified",
                            "date": c_meta["date"] or p_at.valid_from_utc.date().isoformat(),
                        }
                    )

                sender_asks_view = [
                    sanitize_executive_prose(q)
                    for q in dict.fromkeys(
                        str(x).strip() for x in overlay.sender_asks if str(x).strip()
                    )
                    if len(q) >= 8
                ]
                sys2_evaluated_asks = bool(
                    thread.overlay_meta.get("sys2_asks_evaluated")
                    or thread.overlay_meta.get("sys2_synthesized_event_id")
                    or thread.overlay_meta.get("sender_is_automated")
                )
                if not sender_asks_view and not sys2_evaluated_asks:
                    for ev_v in reversed(timeline_events_view):
                        if ev_v["direction"] == "INBOUND" and ev_v["is_current_thread"]:
                            qs = [
                                q
                                for q in extract_decimal_safe_questions(
                                    str(ev_v["display_text"]), max_questions=3
                                )
                                if len(q) >= 8
                            ]
                            if qs:
                                sender_asks_view = qs
                                break

                seen_pill_gists: set[str] = set()

                def _push_option_pill(label: str, gist: str) -> None:
                    clean_lbl = _truncate_word_safe(label, max_chars=68)
                    clean_gst = gist.strip()
                    if not clean_lbl or not clean_gst or clean_gst.casefold() in seen_pill_gists:
                        return
                    seen_pill_gists.add(clean_gst.casefold())
                    decision_option_pills.append({"label": clean_lbl, "gist": clean_gst})

                if pending_cp_promise is not None:
                    _push_option_pill(
                        f"Follow Up: Request Promised Schedule & Deliverables",
                        (
                            f"Following up on our {pending_cp_promise['channel_human'].lower()} — "
                            f"please send over what you promised ({pending_cp_promise['promise_quote']}) "
                            "so I can review and approve."
                        ),
                    )

                raw_opts = thread.overlay_meta.get("decision_options")
                if isinstance(raw_opts, (list, tuple)):
                    for opt in raw_opts:
                        if isinstance(opt, Mapping):
                            _push_option_pill(
                                str(opt.get("label") or opt.get("gist") or ""),
                                str(opt.get("gist") or opt.get("label") or ""),
                            )
                        elif isinstance(opt, str) and opt.strip():
                            _push_option_pill(opt, opt)

                for gap in overlay.gap_items[:4]:
                    opt_txt = sanitize_executive_prose(str(gap.get("option") or "")).strip()
                    if opt_txt:
                        _push_option_pill(opt_txt, opt_txt)
                        continue
                    q_txt = str(gap.get("question") or gap.get("slot") or "").strip()
                    if q_txt:
                        _push_option_pill(
                            f"Clarify: {humanize_slot_label(q_txt)}",
                            f"Clarifying {humanize_slot_label(q_txt)}: confirmed per our verified records.",
                        )

                for cr in cnt_rev_rows_view[:2]:
                    h_lbl = str(cr["human_label"])
                    rev_v = str(cr["rev_clean"] or cr["rev_current"])
                    cnt_v = str(cr["cnt_clean"] or cr["cnt_baseline"])
                    if rev_v:
                        _push_option_pill(
                            f"Confirm {h_lbl}: {rev_v}",
                            f"We confirm {h_lbl} at {rev_v}.",
                        )
                    if cnt_v and cnt_v != rev_v:
                        _push_option_pill(
                            f"Keep Baseline {h_lbl}: {cnt_v}",
                            f"Please retain baseline {h_lbl} at {cnt_v}.",
                        )

                if len(decision_option_pills) < 3:
                    _push_option_pill(
                        "Confirm & Proceed",
                        "Confirmed from my side — please proceed as discussed.",
                    )
                    _push_option_pill(
                        "Request Revised Proposal",
                        "Please share a revised schedule and updated terms for review.",
                    )
                    _push_option_pill(
                        "Defer to Next Week",
                        "Let us review and finalize this early next week.",
                    )

            desktop_slot_active = (
                thread.desktop_staged_slot_utc is not None
                and thread.desktop_staged_slot_utc > now_utc
            )
            desktop_slot_short = (
                thread.desktop_staged_slot_utc.strftime("%b %d, %H:%M UTC")
                if desktop_slot_active and thread.desktop_staged_slot_utc is not None
                else None
            )
            clean_sender_name, sender_handle_distinct = _derive_clean_sender_display(
                overlay.sender_display_name,
                overlay.sender_handle,
            )
            already_handled_kind = ""
            if desktop_slot_active:
                already_handled_kind = "DESKTOP_STAGED"
            elif draft is not None and draft.status == DraftStatus.NATIVE_DRAFT_STAGED:
                already_handled_kind = "NATIVE_DRAFT"
            elif (
                thread.workflow_state == ThreadWorkflowState.AWAITING_INTERNAL_INPUT
                or thread.ball_in_court == BallInCourt.DELEGATEE
            ):
                already_handled_kind = "AWAITING_STAFF"

            ball_map = {
                BallInCourt.USER: "You",
                BallInCourt.COUNTERPARTY: "Counterparty",
                BallInCourt.DELEGATEE: "Team",
                BallInCourt.NONE: "Closed",
            }
            eff_vm_ball = view_model.ball_in_court
            ball_human = ball_map.get(
                eff_vm_ball,
                eff_vm_ball.value.replace("_", " ").title(),
            )
            tier_map = {
                "VIP": "VIP",
                "CLIENT": "Client",
                "STAFF": "Team",
                "VENDOR": "Vendor",
                "OFFICIAL": "Official",
                "PERSONAL": "Personal",
                "UNSCREENED": "Unscreened",
            }
            tier_human = tier_map.get(
                overlay.recipient_tier.value,
                overlay.recipient_tier.value.replace("_", " ").title(),
            )
            mode_map = {
                DraftMode.FULL_PROSE_DRAFT: "Grounded Reply",
                DraftMode.OWNER_WORDS_TALKING_POINTS: "Owner's Words",
                DraftMode.TEAM_CASCADE_REWORD: "Team Cascade",
                DraftMode.OCCASION_PERSONAL_NOTE: "Personal Note",
            }
            draft_mode_human = (
                mode_map.get(
                    draft.draft_mode,
                    draft.draft_mode.value.replace("_", " ").title(),
                )
                if draft is not None
                else ""
            )
            send_after_short = (
                draft.send_after_utc.strftime("%H:%M:%S UTC")
                if draft is not None and draft.send_after_utc is not None
                else ""
            )
            staff_contact_repo = ContactAndIdentityRepo(
                session, self._cipher, keys, clock=self._clock
            )
            staff_asks_view: list[dict[str, str]] = []
            for s_ask in staged_asks:
                del_rec = staff_contact_repo.get_by_id(s_ask.delegate_contact_id)
                del_name = (
                    (del_rec.display_name or del_rec.primary_handle)
                    if del_rec is not None
                    else s_ask.delegate_contact_id
                )
                ch_human = (
                    "WhatsApp"
                    if "WHATSAPP" in s_ask.delivery_channel.value
                    else "Email"
                )
                sla_s = (
                    s_ask.sla_cutoff_utc.strftime("%b %d, %H:%M UTC")
                    if s_ask.sla_cutoff_utc is not None
                    else "ASAP"
                )
                staff_asks_view.append(
                    {
                        "channel_human": ch_human,
                        "delegate_human": del_name,
                        "question": sanitize_executive_prose(s_ask.redacted_question_1line),
                        "sla_short": sla_s,
                    }
                )

            raw_url_parts: list[str] = [
                f"{e.raw_body or ''}\n{e.normalized_text or ''}" for e in raw_synth_evs[-3:]
            ]
            if timeline_events_view:
                raw_url_parts.extend(
                    str(ev.get("display_text") or "") for ev in timeline_events_view[-2:]
                )
            latest_body_for_url = "\n".join(p for p in raw_url_parts if p.strip())
            source_url, source_label = extract_safe_source_url(
                latest_body_for_url,
                sender_handle=overlay.sender_handle or "",
                external_thread_id=thread.external_thread_id,
            )
            if (
                portal_auto
                and source_label == "Open Gmail thread"
                and "@" in (overlay.sender_handle or "")
            ):
                _, portal_canon = _split_inline_rfc_name_and_handle(overlay.sender_handle)
                if "@" in portal_canon:
                    p_dom_parts = portal_canon.rsplit("@", 1)[1].split(".")
                    portal_fallbacks = [
                        f"https://{'.'.join(p_dom_parts[idx:])}"
                        for idx in range(len(p_dom_parts) - 1)
                        if is_allowlisted_portal_console_sender(
                            f"noreply@{'.'.join(p_dom_parts[idx:])}"
                        )
                    ]
                    if portal_fallbacks:
                        source_url, source_label = extract_safe_source_url(
                            "\n".join(reversed(portal_fallbacks)),
                            sender_handle=overlay.sender_handle or "",
                            external_thread_id=thread.external_thread_id,
                        )
            conv_raw_evs = raw_synth_evs
            if conv_raw_evs:
                conv_contact_repo = ContactAndIdentityRepo(session, self._cipher, keys, clock=self._clock)
                conv_prof_repo = VaultProfileAndConsentRepo(session, self._cipher, keys, clock=self._clock)
                conv_self_aliases = conv_prof_repo.get_self_aliases()
                conv_inputs: list[dict[str, Any]] = []
                for c_ev in conv_raw_evs:
                    c_spk = overlay.sender_display_name or overlay.sender_handle or "Counterparty"
                    c_hdl = overlay.sender_handle or ""
                    c_own = c_ev.direction in {EventDirection.OUTBOUND, EventDirection.SMB_ECHO}
                    if c_ev.sender_contact_id:
                        c_rec_ev = conv_contact_repo.get_by_id(c_ev.sender_contact_id)
                        if c_rec_ev is not None:
                            c_hdl = c_rec_ev.primary_handle
                            if canonicalize_handle(c_hdl) in conv_self_aliases:
                                c_own = True
                                c_spk = "You"
                            else:
                                c_spk = c_rec_ev.display_name or c_hdl
                    elif c_own:
                        c_spk = "You"
                    if is_delivery_bounce_notice("", thread.subject or "", c_ev.raw_body or c_ev.normalized_text):
                        c_hdl = "mailer-daemon@googlemail.com"
                        c_spk = "Mail Delivery Subsystem"
                        c_own = False
                    conv_inputs.append(
                        {
                            "event_id": c_ev.event_id,
                            "direction": c_ev.direction.value,
                            "is_owner": c_own,
                            "sender_label": c_spk,
                            "sender_handle": c_hdl,
                            "subject": thread.subject or "",
                            "body_text": c_ev.raw_body or c_ev.normalized_text,
                            "occurred_at_utc": c_ev.occurred_at_utc,
                            "occurred_short": c_ev.occurred_at_utc.strftime("%b %d"),
                        }
                    )
                conversation_story_steps, conv_ms_objs, inferred_bounces = (
                    build_progressive_conversation_milestones(
                        conv_inputs,
                        thread_id=thread.thread_id,
                        source_url=source_url,
                    )
                )
                for ib in inferred_bounces:
                    if ib not in bounced_recipients:
                        bounced_recipients.append(ib)
                ai_conv_milestones: list[str] = [
                    sanitize_executive_prose(str(m)).strip()
                    for m in (thread.overlay_meta.get("milestone_summaries") or ())
                    if str(m).strip()
                ]
                recap_by_ev_id: dict[str, str] = {}
                for c_ev in conv_raw_evs:
                    if c_ev.recap_highlights and c_ev.recap_highlights.strip():
                        rec_clean = sanitize_executive_prose(c_ev.recap_highlights).strip()
                        if rec_clean:
                            recap_by_ev_id[c_ev.event_id] = _truncate_word_safe(
                                rec_clean, max_chars=140
                            )
                ai_ms_cursor = 0
                for c_ms in conv_ms_objs:
                    eff_c_delta = c_ms.delta_line
                    if c_ms.badge_label != "Earlier turns":
                        if len(conv_raw_evs) >= 2 and ai_ms_cursor < len(ai_conv_milestones):
                            cand_ai_ms = ai_conv_milestones[ai_ms_cursor]
                            ai_ms_cursor += 1
                            if cand_ai_ms:
                                eff_c_delta = cand_ai_ms
                        else:
                            ev_suffix = (
                                c_ms.milestone_id[3:]
                                if c_ms.milestone_id.startswith("ms_")
                                else ""
                            )
                            if ev_suffix in recap_by_ev_id:
                                eff_c_delta = recap_by_ev_id[ev_suffix]
                    conversation_milestones_view.append(
                        {
                            "milestone_id": c_ms.milestone_id,
                            "thread_id": c_ms.thread_id,
                            "date_label": c_ms.date_label,
                            "badge_label": c_ms.badge_label,
                            "sender_label": c_ms.sender_label,
                            "delta_line": eff_c_delta,
                            "reference_text": c_ms.reference_text,
                            "source_url": c_ms.source_url,
                            "repeat_count": c_ms.repeat_count,
                            "collapsed_items": list(c_ms.collapsed_items),
                            "bounced_handles": list(c_ms.bounced_handles),
                            "is_current": c_ms.is_current,
                        }
                    )
            why_needs_you = (
                "Money and service state changed. Billing/console decision needed, not an email reply."
                if ("money" in raw_risk_flags and "critical_state_change" in raw_risk_flags)
                else (
                    "Account access or verification deadline requires action in source console."
                    if "account_access" in raw_risk_flags or "critical_state_change" in raw_risk_flags
                    else (
                        "Financial, deadline, or legal signal flagged for owner review."
                        if raw_risk_flags
                        else sanitize_executive_prose(thread.card_summary or "")
                    )
                )
            )
            if include_deck_context:
                self._record_owner_action_in_session(
                    session,
                    keys,
                    thread=thread,
                    overlay=overlay,
                    action_kind=OwnerActionKind.OPEN,
                    surface="mobile",
                    card_kind=card_kind,
                )

            queue_clear_ticket = self.issue_short_card_ticket(
                tenant_id=claims.tenant_id,
                user_id=claims.user_id,
                thread_id=LIVE_QUEUE_HEAD_SENTINEL,
            )

            clean_summary_str = sanitize_executive_prose(thread.card_summary)
            verdict_headline, editorial_summary, is_long_summary = (
                self._build_editorial_verdict_and_body(
                    subject=thread.subject,
                    clean_summary=clean_summary_str,
                    sender_asks=sender_asks_view,
                    card_kind_val=card_kind.value,
                    why_needs_you=why_needs_you,
                )
            )
            sender_monogram = self._compute_sender_monogram(
                clean_sender_name, overlay.sender_handle or ""
            )
            rcpt_contact_repo = ContactAndIdentityRepo(session, self._cipher, keys, clock=self._clock)
            rcpt_prof_repo = VaultProfileAndConsentRepo(session, self._cipher, keys, clock=self._clock)
            rcpt_cmt_repo = CommitmentAndOccasionRepo(session, self._cipher, keys, clock=self._clock)
            rcpt_self_aliases = _collect_self_aliases_with_overlay(
                rcpt_prof_repo.get_self_aliases(),
                thread.overlay_meta,
            )
            rcpt_excluded_handles = tuple(
                canonicalize_handle(str(x))
                for x in (thread.overlay_meta.get("excluded_reply_handles") or ())
                if str(x).strip()
            )
            rcpt_primary_c = (
                rcpt_contact_repo.get_by_handle(overlay.sender_handle)
                if overlay.sender_handle
                else None
            )
            rcpt_priv_1to1 = bool(
                rcpt_primary_c is not None
                and any(
                    o.private_1to1_only
                    for o in rcpt_cmt_repo.list_occasion_events(contact_id=rcpt_primary_c.contact_id)
                )
            )
            rcpt_meta_to = tuple(
                str(h) for h in (thread.overlay_meta.get("to_handles") or ()) if str(h).strip()
            )
            rcpt_meta_cc = tuple(
                str(h) for h in (thread.overlay_meta.get("cc_handles") or ()) if str(h).strip()
            )
            if not rcpt_meta_to and not rcpt_meta_cc and draft is not None and draft.to_handles:
                rcpt_seed_to: Sequence[str] = draft.to_handles
                rcpt_seed_cc: Sequence[str] = draft.cc_handles
            else:
                rcpt_seed_to = rcpt_meta_to
                rcpt_seed_cc = rcpt_meta_cc
            default_ra_preview = compute_default_reply_all_recipients(
                sender_handle=overlay.sender_handle or "",
                thread_to_handles=rcpt_seed_to,
                thread_cc_handles=rcpt_seed_cc,
                self_aliases=rcpt_self_aliases,
                bounced_recipients=tuple(bounced_recipients),
                excluded_handles=rcpt_excluded_handles,
                is_bcc_recipient=thread.is_bcc_recipient,
                is_private_1to1=rcpt_priv_1to1,
                reply_all_requested=True,
            )
            active_to_for_chips: Sequence[str] = (
                draft.to_handles
                if (draft is not None and (draft.to_handles or draft.cc_handles))
                else default_ra_preview.to_handles
            )
            active_cc_for_chips: Sequence[str] = (
                draft.cc_handles
                if (draft is not None and (draft.to_handles or draft.cc_handles))
                else default_ra_preview.cc_handles
            )
            rcpt_chip_bundle = _resolve_recipient_chips(
                rcpt_contact_repo,
                to_handles=active_to_for_chips,
                cc_handles=active_cc_for_chips,
                primary_sender_handle=overlay.sender_handle or "",
                fallback_sender_name=clean_sender_name,
            )
            allow_reply_all_eff = bool(view_model.allow_reply_all) and not rcpt_priv_1to1
            draft_primary_recipient = (
                str(rcpt_chip_bundle["primary_display_name"])
                or clean_sender_name
                or overlay.sender_handle
                or ""
            )

            return {
                "card": view_model,
                "card_kind": card_kind.value,
                "draft_eligible": draft_eligible_flag,
                "sender_is_automated": sender_is_auto,
                "series_member_count": max(
                    int(thread.overlay_meta.get("series_member_count") or 1),
                    len(series_members_view),
                ),
                "alert_timeline_steps": alert_timeline_steps,
                "series_members_view": series_members_view,
                "series_milestones_view": series_milestones_view,
                "series_milestones_latest_first": list(series_milestones_view),
                "conversation_story_steps": conversation_story_steps,
                "conversation_milestones_view": conversation_milestones_view,
                "conversation_milestones_latest_first": list(conversation_milestones_view),
                "bounced_recipients": bounced_recipients,
                "total_conversation_events": len(conv_raw_evs),
                "why_needs_you": why_needs_you,
                "source_url": source_url,
                "source_label": source_label,
                "snooze_presets": [
                    {"value": SnoozePreset.TODAY_1800.value, "label": "Later today · 6 pm"},
                    {"value": SnoozePreset.TOMORROW_0900.value, "label": "Tomorrow · 9 am"},
                    {"value": SnoozePreset.NEXT_MONDAY_0900.value, "label": "Next Monday · 9 am"},
                ],
                "subject": thread.subject,
                "card_summary": thread.card_summary,
                "clean_card_summary": clean_summary_str,
                "verdict_headline": verdict_headline,
                "editorial_summary": editorial_summary,
                "is_long_summary": is_long_summary,
                "sender_monogram": sender_monogram,
                "draft_primary_recipient": draft_primary_recipient,
                "draft_to_chips": rcpt_chip_bundle["to_chips"],
                "draft_cc_chips": rcpt_chip_bundle["cc_chips"],
                "draft_recipients_compact": rcpt_chip_bundle["recipients_compact"],
                "draft_total_recipients": rcpt_chip_bundle["total_recipients"],
                "draft_is_reply_all": bool(rcpt_chip_bundle["is_reply_all"]) and allow_reply_all_eff,
                "thread_reply_all_count": max(
                    int(rcpt_chip_bundle["total_recipients"]),
                    int(default_ra_preview.total_eligible_count),
                    1,
                ),
                "allow_reply_all_effective": allow_reply_all_eff,
                "sender_display_name": clean_sender_name,
                "sender_handle": overlay.sender_handle or "",
                "sender_handle_distinct": sender_handle_distinct,
                "recipient_tier_value": overlay.recipient_tier.value,
                "tier_human": tier_human,
                "ball_human": ball_human,
                "draft_mode_human": draft_mode_human,
                "send_after_short": send_after_short,
                "staff_asks_view": staff_asks_view,
                "desktop_staged_slot_short": desktop_slot_short,
                "already_handled_kind": already_handled_kind,
                "queue_clear_url": f"/mail/triage/{queue_clear_ticket}",
                "whatsapp_chat_url": build_whatsapp_chat_deep_link(),
                "etag": etag,
                "has_amount_mismatch_hold": has_amount_mismatch_hold,
                "amount_mismatch_summary": sanitize_executive_prose(overlay.amount_mismatch_summary)
                if overlay.amount_mismatch_summary
                else None,
                "visual_crops": visual_crops,
                "missing_promised_attachment": missing_att,
                "superseded_by_external_send": superseded_external,
                "reverify_resolved_slots": reverify_resolved,
                "undo_window_seconds": self._undo_window_seconds,
                "deck_items": deck_items,
                "deck_position": deck_position,
                "deck_total": deck_total,
                "prev_card_url": prev_card_url,
                "next_card_url": next_card_url,
                "swept_count": swept_count,
                "handled_summary_items": handled_summary_items,
                "resolved_briefs": resolved_briefs,
                "handled_groups": handled_groups,
                "handled_count": handled_count,
                "cleared_items": cleared_items,
                "cleared_groups": cleared_groups,
                "sender_asks_view": sender_asks_view,
                "decision_option_pills": decision_option_pills[:5],
                "timeline_events_view": timeline_events_view,
                "corroborating_atoms_view": corroborating_atoms_view,
                "attachments_view": attachments_view,
                "cnt_rev_rows_view": cnt_rev_rows_view,
                "dictation_lines": dictation_lines,
                "dictation_lines_json": json.dumps(dictation_lines),
                "needs_background_synthesis": needs_background_synthesis,
            }

    async def mark_auto_heal_attempted(
        self,
        claims: VerifiedCardTokenClaims,
        draft_version: int,
    ) -> None:
        """Stamp `auto_heal_attempted_draft_ver` so failed auto-heal pauses cleanly without infinite background retries."""
        keys = self.resolve_keys(claims.tenant_id, claims.user_id)
        async with self.open_vault_session(claims.tenant_id, claims.user_id, write=True) as session:
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            thread = thr_repo.get_thread_by_id(claims.thread_id)
            if thread is None:
                return
            upd_meta = dict(thread.overlay_meta)
            upd_meta["auto_heal_attempted_draft_ver"] = int(draft_version)
            ext_tid = str(
                thread.overlay_meta.get("external_thread_id")
                or thread.external_thread_id
                or f"ext:{thread.thread_id}"
            )
            thr_repo.upsert_thread(
                external_thread_id=ext_tid,
                channel=thread.channel,
                dek_scope=thread.dek_scope,
                ui_zone=thread.ui_zone,
                workflow_state=thread.workflow_state,
                recipient_action=thread.recipient_action,
                urgency_tier=thread.urgency_tier,
                subject=thread.subject,
                project_id=thread.project_id,
                situation_id=thread.situation_id,
                managerial_mode=thread.managerial_mode,
                ball_in_court=thread.ball_in_court,
                pre_t0_bucket=thread.pre_t0_bucket,
                is_bcc_recipient=thread.is_bcc_recipient,
                allow_one_tap_approve=thread.allow_one_tap_approve,
                sla_due_utc=thread.sla_due_utc,
                resurface_at_utc=thread.resurface_at_utc,
                desktop_staged_slot_utc=thread.desktop_staged_slot_utc,
                card_summary=thread.card_summary,
                precomputed_diff=thread.precomputed_diff,
                cnt_rev_rows=thread.cnt_rev_rows,
                loss_aversion_banner=thread.loss_aversion_banner,
                overlay_meta=upd_meta,
                thread_id=thread.thread_id,
                now_utc=thread.updated_at_utc,
            )

    async def stage_draft_update(
        self,
        claims: VerifiedCardTokenClaims,
        *,
        raw_voice_gist: str = "",
        pills: Sequence[VoiceGistPill] | None = None,
        to_handles: Sequence[str] | None = None,
        cc_handles: Sequence[str] | None = None,
        reply_all: bool | None = None,
        remove_recipient_handle: str | None = None,
        recipient_only_update: bool = False,
        attached_vault_ids: Sequence[str] | None = None,
        expected_draft_version: int | None = None,
        if_match: str | None = None,
        clear_prior_draft: bool = False,
        telemetry_action: OwnerActionKind = OwnerActionKind.REPLY_STAGED,
        surface: str = "mobile",
    ) -> tuple[StagedDraftDto, str]:
        """Execute `POST /mail/triage/{card_token}/stage` (`PROC-C06` + `PROC-C07` + bump `draft_version`)."""
        stage_backfiller = (
            self._corroboration_backfiller
            if self._corroboration_backfiller is not None
            else self._on_demand_synthesizer
        )
        if stage_backfiller is not None:
            try:
                await stage_backfiller(
                    claims.tenant_id, claims.user_id, claims.thread_id
                )
            except Exception:
                pass

        now_utc = self._clock.now_utc()
        keys = self.resolve_keys(claims.tenant_id, claims.user_id)
        overlay = self.get_thread_overlay(claims.tenant_id, claims.user_id, claims.thread_id)

        # 1. Read vault context (`write=False`) so LLM composition & Drive ACL checks never hold the SQLite write lock
        async with self.open_vault_session(claims.tenant_id, claims.user_id, write=False) as session:
            prof_repo = VaultProfileAndConsentRepo(
                session, self._cipher, keys, clock=self._clock
            )
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            contact_repo = ContactAndIdentityRepo(session, self._cipher, keys, clock=self._clock)
            cmt_repo = CommitmentAndOccasionRepo(session, self._cipher, keys, clock=self._clock)

            thread = thr_repo.get_thread_by_id(claims.thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {claims.thread_id}")
            overlay = self._hydrate_overlay_from_thread_record(
                session,
                keys,
                claims.user_id,
                thread,
                self._overlays.get((claims.tenant_id, claims.user_id, claims.thread_id)),
            )
            self._overlays[(claims.tenant_id, claims.user_id, claims.thread_id)] = overlay

            existing = self._get_latest_thread_draft(session, draft_repo, thread.thread_id)
            curr_ver = existing.draft_version if existing is not None else 0
            existing_draft_id = existing.draft_id if existing is not None else None
            prior_body_text = (
                ""
                if clear_prior_draft
                else (existing.body_text if existing is not None else "")
            )

            header_ver = parse_if_match_version(if_match, thread.thread_id)
            if header_ver is not None and header_ver != curr_ver:
                raise StaleCardVersionError(
                    f"If-Match version {header_ver} conflicts with current version {curr_ver}.",
                    details={"expected_version": header_ver, "actual_version": curr_ver},
                )
            if expected_draft_version is not None and expected_draft_version != curr_ver:
                raise StaleCardVersionError(
                    f"expected_draft_version {expected_draft_version} conflicts with current version {curr_ver}.",
                    details={
                        "expected_version": expected_draft_version,
                        "actual_version": curr_ver,
                    },
                )

            stage_self_aliases = _collect_self_aliases_with_overlay(
                prof_repo.get_self_aliases(),
                thread.overlay_meta,
            )
            explicit_cc_clean: tuple[str, ...] | None = (
                tuple(str(h).strip() for h in cc_handles if str(h).strip())
                if cc_handles is not None
                else None
            )
            explicit_to_clean: tuple[str, ...] | None = (
                tuple(str(h).strip() for h in to_handles if str(h).strip())
                if to_handles is not None
                else None
            )

            if thread.is_bcc_recipient and (
                reply_all is True
                or (explicit_cc_clean is not None and len(explicit_cc_clean) > 0)
                or (explicit_to_clean is not None and len(explicit_to_clean) > 1)
            ):
                raise BccReplyLeakBlockedError(
                    "BCC confidentiality lock: Reply-All and multi-recipient staging are blocked."
                )

            sender_contact_chk = (
                contact_repo.get_by_handle(overlay.sender_handle)
                if overlay.sender_handle
                else None
            )
            has_priv_1to1 = bool(
                sender_contact_chk is not None
                and any(
                    o.private_1to1_only
                    for o in cmt_repo.list_occasion_events(
                        contact_id=sender_contact_chk.contact_id
                    )
                )
            )
            if has_priv_1to1 and (
                reply_all is True
                or (explicit_cc_clean is not None and len(explicit_cc_clean) > 0)
                or (explicit_to_clean is not None and len(explicit_to_clean) > 1)
            ):
                raise InvalidHandoverPayloadError(
                    "Private 1:1 check-in lock: Cc and multi-recipient staging are blocked for sensitive life events."
                )

            meta_to = tuple(
                str(h).strip()
                for h in (thread.overlay_meta.get("to_handles") or ())
                if str(h).strip()
            )
            meta_cc = tuple(
                str(h).strip()
                for h in (thread.overlay_meta.get("cc_handles") or ())
                if str(h).strip()
            )
            bounced_set_stage: list[str] = [
                canonicalize_handle(str(b))
                for b in (thread.overlay_meta.get("bounced_recipients") or ())
                if str(b).strip()
            ]
            for ev_b in thr_repo.list_thread_events(thread.thread_id):
                ev_b_body = ev_b.raw_body or ev_b.normalized_text
                if is_delivery_bounce_notice("", thread.subject or "", ev_b_body):
                    for bh in extract_bounced_recipient_handles(ev_b_body):
                        if bh not in bounced_set_stage:
                            bounced_set_stage.append(bh)

            if not meta_to and not meta_cc and existing is not None and existing.to_handles:
                seed_to_stage: Sequence[str] = existing.to_handles
                seed_cc_stage: Sequence[str] = existing.cc_handles
            else:
                seed_to_stage = meta_to
                seed_cc_stage = meta_cc

            prior_reply_mode = str(thread.overlay_meta.get("reply_mode_explicit") or "")
            reply_mode_to_persist = prior_reply_mode
            prev_excluded = [
                canonicalize_handle(str(x))
                for x in (thread.overlay_meta.get("excluded_reply_handles") or ())
                if str(x).strip()
            ]
            excluded_dirty = False
            if explicit_to_clean is not None or explicit_cc_clean is not None:
                readded_handles = {
                    _split_inline_rfc_name_and_handle(h)[1]
                    for h in (*(explicit_to_clean or ()), *(explicit_cc_clean or ()))
                    if str(h).strip()
                }
                if any(ex_h in readded_handles for ex_h in prev_excluded):
                    prev_excluded = [ex_h for ex_h in prev_excluded if ex_h not in readded_handles]
                    excluded_dirty = True

            if remove_recipient_handle is not None and remove_recipient_handle.strip():
                _, rem_canon = _split_inline_rfc_name_and_handle(remove_recipient_handle)
                candidate_excluded = (
                    list(dict.fromkeys([*prev_excluded, rem_canon]))
                    if rem_canon
                    else list(prev_excluded)
                )
                if existing is not None and (existing.to_handles or existing.cc_handles):
                    base_to_rem: tuple[str, ...] = existing.to_handles
                    base_cc_rem: tuple[str, ...] = existing.cc_handles
                else:
                    def_for_rem = compute_default_reply_all_recipients(
                        sender_handle=overlay.sender_handle,
                        thread_to_handles=seed_to_stage,
                        thread_cc_handles=seed_cc_stage,
                        self_aliases=tuple(stage_self_aliases),
                        bounced_recipients=tuple(bounced_set_stage),
                        excluded_handles=tuple(candidate_excluded),
                        is_bcc_recipient=thread.is_bcc_recipient,
                        is_private_1to1=has_priv_1to1,
                        reply_all_requested=True,
                    )
                    base_to_rem = def_for_rem.to_handles
                    base_cc_rem = def_for_rem.cc_handles
                filt_to = tuple(
                    h for h in base_to_rem if canonicalize_handle(h) != rem_canon
                )
                filt_cc = tuple(
                    h for h in base_cc_rem if canonicalize_handle(h) != rem_canon
                )
                raw_resolved_to = filt_to if filt_to else base_to_rem[:1]
                raw_resolved_cc = filt_cc
                remaining_canon = {
                    canonicalize_handle(h) for h in (*raw_resolved_to, *raw_resolved_cc)
                }
                if rem_canon and rem_canon not in remaining_canon:
                    prev_excluded = candidate_excluded
                    excluded_dirty = True
                reply_mode_to_persist = "CUSTOM"
            elif explicit_to_clean is not None:
                raw_resolved_to = explicit_to_clean
                raw_resolved_cc = explicit_cc_clean if explicit_cc_clean is not None else ()
                reply_mode_to_persist = "CUSTOM"
            elif reply_all is False:
                def_only = compute_default_reply_all_recipients(
                    sender_handle=overlay.sender_handle,
                    thread_to_handles=seed_to_stage,
                    thread_cc_handles=seed_cc_stage,
                    self_aliases=tuple(stage_self_aliases),
                    bounced_recipients=tuple(bounced_set_stage),
                    excluded_handles=tuple(prev_excluded),
                    is_bcc_recipient=thread.is_bcc_recipient,
                    is_private_1to1=has_priv_1to1,
                    reply_all_requested=False,
                )
                raw_resolved_to = def_only.to_handles or (overlay.sender_handle,)
                raw_resolved_cc = explicit_cc_clean if explicit_cc_clean is not None else ()
                reply_mode_to_persist = "REPLY_ONLY"
            elif reply_all is True:
                def_ra_exp = compute_default_reply_all_recipients(
                    sender_handle=overlay.sender_handle,
                    thread_to_handles=seed_to_stage,
                    thread_cc_handles=seed_cc_stage,
                    self_aliases=tuple(stage_self_aliases),
                    bounced_recipients=tuple(bounced_set_stage),
                    excluded_handles=tuple(prev_excluded),
                    is_bcc_recipient=thread.is_bcc_recipient,
                    is_private_1to1=has_priv_1to1,
                    reply_all_requested=True,
                )
                raw_resolved_to = def_ra_exp.to_handles or (overlay.sender_handle,)
                raw_resolved_cc = (
                    explicit_cc_clean
                    if (explicit_cc_clean is not None and len(explicit_cc_clean) > 0)
                    else def_ra_exp.cc_handles
                )
                reply_mode_to_persist = "REPLY_ALL"
            elif (
                existing is not None
                and prior_reply_mode in {"REPLY_ONLY", "CUSTOM"}
                and existing.to_handles
            ):
                raw_resolved_to = existing.to_handles
                raw_resolved_cc = (
                    explicit_cc_clean
                    if explicit_cc_clean is not None
                    else existing.cc_handles
                )
            else:
                def_ra_auto = compute_default_reply_all_recipients(
                    sender_handle=overlay.sender_handle,
                    thread_to_handles=seed_to_stage,
                    thread_cc_handles=seed_cc_stage,
                    self_aliases=tuple(stage_self_aliases),
                    bounced_recipients=tuple(bounced_set_stage),
                    excluded_handles=tuple(prev_excluded),
                    is_bcc_recipient=thread.is_bcc_recipient,
                    is_private_1to1=has_priv_1to1,
                    reply_all_requested=True,
                )
                raw_resolved_to = def_ra_auto.to_handles or (overlay.sender_handle,)
                raw_resolved_cc = (
                    explicit_cc_clean
                    if (explicit_cc_clean is not None and len(explicit_cc_clean) > 0)
                    else def_ra_auto.cc_handles
                )

            resolved_to = tuple(
                _resolve_email_handle_for_participant(
                    contact_repo,
                    h,
                    display_name=overlay.sender_display_name,
                    subject=thread.subject,
                )
                for h in raw_resolved_to
                if (h or "").strip()
            ) or raw_resolved_to
            resolved_cc = tuple(
                canonicalize_handle(h) for h in raw_resolved_cc if (h or "").strip()
            )
            eff_reply_all_requested = bool(
                reply_all is True
                or len(resolved_cc) > 0
                or len(resolved_to) > 1
            )

            if thread.is_bcc_recipient:
                if eff_reply_all_requested or len(resolved_cc) > 0 or len(resolved_to) > 1:
                    raise BccReplyLeakBlockedError(
                        "BCC confidentiality lock: Reply-All and multi-recipient staging are blocked."
                    )
                if (
                    resolved_to
                    and overlay.sender_handle
                    and canonicalize_handle(resolved_to[0])
                    != canonicalize_handle(overlay.sender_handle)
                ):
                    raise BccReplyLeakBlockedError(
                        "BCC confidentiality lock: external reply to non-sender is blocked."
                    )

            primary_target = resolved_to[0] if resolved_to else overlay.sender_handle
            if not is_draft_eligible_for_thread(
                ui_zone=thread.ui_zone,
                recipient_action=thread.recipient_action,
                to_handles=resolved_to,
                sender_handle=overlay.sender_handle,
                channel=thread.channel,
                workflow_state=thread.workflow_state,
                allow_sent_waiting_followup=True,
            ):
                raise InvalidHandoverPayloadError(
                    "Reply drafts are disabled for informational, swept, or automated no-reply emails.",
                    details={
                        "ui_zone": thread.ui_zone.value,
                        "workflow_state": thread.workflow_state.value,
                        "recipient_action": thread.recipient_action.value,
                        "sender_handle": overlay.sender_handle,
                        "to_handles": list(resolved_to),
                    },
                )
            rcpt_contact = (
                contact_repo.get_by_handle(primary_target) if primary_target else None
            )
            if rcpt_contact is not None and (
                eff_reply_all_requested or len(resolved_cc) > 0 or len(resolved_to) > 1
            ):
                occ_rows = cmt_repo.list_occasion_events(contact_id=rcpt_contact.contact_id)
                if any(o.private_1to1_only for o in occ_rows):
                    raise InvalidHandoverPayloadError(
                        "Private 1:1 check-in lock: Cc and multi-recipient staging are blocked for sensitive life events."
                    )

            profile = prof_repo.get_user_profile(claims.user_id)
            owned_domains = profile.owned_domains if profile is not None else ()
            self_aliases = profile.self_aliases if profile is not None else ()
            current_owner_title = profile.current_title if profile is not None else ""
            resolved_att = (
                tuple(attached_vault_ids)
                if attached_vault_ids is not None
                else (existing.attached_vault_ids if existing is not None else ())
            )
            is_ext_rcpt = overlay.recipient_tier in {
                RelationshipTier.CLIENT,
                RelationshipTier.VIP,
                RelationshipTier.VENDOR,
                RelationshipTier.OFFICIAL,
                RelationshipTier.UNSCREENED,
            }
            four_leg_bundle = load_four_leg_drafting_bundle(
                session,
                self._cipher,
                keys,
                thread_id=thread.thread_id,
                self_aliases=self_aliases,
                owned_domains=owned_domains,
                external_recipient=is_ext_rcpt,
                ram_index=self.get_pooled_ram_index(claims.tenant_id, claims.user_id),
                clock=self._clock,
                now_utc=now_utc,
            )
            active_atoms = list(four_leg_bundle.active_atoms)
            atoms_ctx_xml = four_leg_bundle.trusted_context_xml
            corrob_grounding_texts = four_leg_bundle.corroborating_grounding_texts
            corrob_items = four_leg_bundle.corroborating_items

            thr_evs_for_draft = thr_repo.list_thread_events(thread.thread_id)
            inbound_evs_for_draft = [
                e for e in thr_evs_for_draft if e.direction == EventDirection.INBOUND
            ]
            latest_inbound_ev = (
                inbound_evs_for_draft[-1]
                if inbound_evs_for_draft
                else (thr_evs_for_draft[-1] if thr_evs_for_draft else None)
            )
            latest_inbound_txt = (
                latest_inbound_ev.normalized_text if latest_inbound_ev is not None else ""
            )
            fallback_src_eid = (
                latest_inbound_ev.event_id
                if latest_inbound_ev is not None
                else f"stage_override:{thread.thread_id}"
            )
            clean_asks = tuple(
                q
                for q in dict.fromkeys(str(x).strip() for x in overlay.sender_asks if str(x).strip())
                if len(q) >= 8 and not re.match(r"^\d+\s+", q)
            )
            if not clean_asks and latest_inbound_txt:
                clean_asks = extract_decimal_safe_questions(latest_inbound_txt, max_questions=5)

            four_leg_ev = assemble_four_leg_thread_evidence(
                session,
                self._cipher,
                keys,
                thread_id=thread.thread_id,
                ram_index=self.get_pooled_ram_index(claims.tenant_id, claims.user_id),
                self_aliases=self_aliases,
                clock=self._clock,
            )
            cp_stage_name, _ = _derive_clean_sender_display(
                overlay.sender_display_name, overlay.sender_handle
            )
            stage_cp_promise = detect_newer_counterparty_deliverable_promise(
                thread_id=thread.thread_id,
                scoped_events=four_leg_ev.all_scoped_events,
                counterparty_name=cp_stage_name,
                counterparty_handle=overlay.sender_handle,
                self_aliases=self_aliases,
            )
            if stage_cp_promise is not None:
                latest_inbound_txt = (
                    f"{latest_inbound_txt}\n\n"
                    f"[Subsequent {stage_cp_promise['channel_human']} on {stage_cp_promise['date_short']} "
                    f"with {cp_stage_name}]:\n{stage_cp_promise['dialogue_excerpt']}\n"
                    f"[CounterpartyPendingDeliverable — {cp_stage_name} promised]: "
                    f"{stage_cp_promise['promise_quote']}"
                ).strip()
                if not raw_voice_gist.strip():
                    clean_asks = (
                        f"Follow up with {cp_stage_name} on our {stage_cp_promise['channel_human'].lower()} "
                        f"and ask them to send over what they promised: {stage_cp_promise['promise_quote']}",
                    )

        explicit_owner_name = ""
        try:
            from core_platform.app.identity.service import get_user_identity_service

            p_user = get_user_identity_service().get_user_by_id(str(claims.user_id))
            if p_user is not None and getattr(p_user, "full_name", None):
                explicit_owner_name = str(p_user.full_name)
        except Exception:
            pass
        owner_display_name = resolve_owner_display_name(
            explicit_full_name=explicit_owner_name,
            self_aliases=self_aliases,
            current_title=current_owner_title,
        )

        # 2. Compose & verify OUTSIDE `write=True` lock
        if (
            recipient_only_update
            and existing is not None
            and existing.status != DraftStatus.DRAFT_GENERATION_FAILED
            and bool(existing.body_text.strip())
            and not raw_voice_gist.strip()
            and pills is None
        ):
            candidate_draft = existing.model_copy(
                update={
                    "to_handles": resolved_to,
                    "cc_handles": resolved_cc,
                    "attached_vault_ids": resolved_att,
                    "draft_version": curr_ver + 1,
                    "status": DraftStatus.STAGED,
                }
            )
            covered_indices_for_verify: tuple[int, ...] | None = tuple(
                range(len(clean_asks))
            )
        else:
            composed = await compose_voice_gist_draft(
                thread_id=thread.thread_id,
                parent_subject=thread.subject,
                to_handles=resolved_to,
                cc_handles=resolved_cc,
                recipient_tiers=(overlay.recipient_tier,),
                recipient_display_name=overlay.sender_display_name,
                owner_display_name=owner_display_name,
                raw_voice_gist=raw_voice_gist,
                pills=pills,
                sender_asks=clean_asks,
                tone_flag=overlay.tone_flag,
                is_bcc_recipient=thread.is_bcc_recipient,
                reply_all_requested=eff_reply_all_requested,
                channel=thread.channel,
                attached_vault_ids=resolved_att,
                inference_port=self._inference_port,
                trusted_context_xml=atoms_ctx_xml,
                inbound_body_context=latest_inbound_txt,
                previous_body_text=prior_body_text,
                require_sys2=(self._inference_port is not None),
                now_utc=now_utc,
                draft_id=existing_draft_id,
                draft_version=curr_ver + 1,
            )
            candidate_draft = composed.staged_draft
            covered_indices_for_verify = composed.covered_ask_indices or None

        safety_rep = await verify_outbound_draft_safety(
            candidate_draft,
            tenant_id=claims.tenant_id,
            user_id=claims.user_id,
            is_bcc_recipient=thread.is_bcc_recipient,
            allowed_bcc_reply_handle=overlay.sender_handle,
            bcc_handles=overlay.bcc_handles,
            reply_all_requested=eff_reply_all_requested,
            sender_asks=clean_asks,
            explicit_covered_ask_indices=covered_indices_for_verify,
            recipient_tier=overlay.recipient_tier,
            target_dek_scope=thread.dek_scope,
            active_atoms=active_atoms,
            source_grounding_texts=(
                latest_inbound_txt,
                raw_voice_gist,
                thread.subject,
                *corrob_grounding_texts,
            ),
            enforce_hallucination_clamp=False,
            owned_domains=owned_domains,
            cloud_drive_port=self._cloud_drive_port,
            prechecked_cloud_url_acls=overlay.prechecked_cloud_url_acls or None,
            is_dispatch_attempt=False,
            inference_port=self._inference_port,
            trusted_context_xml=atoms_ctx_xml,
            owner_override_text=raw_voice_gist,
            preexisting_thread_handles=(overlay.sender_handle, *meta_to, *meta_cc),
            now_utc=now_utc,
        )

        # 3. Persist verified draft & supersede stale Situation slot atom if owner critique confirmed a newer value
        async with self.open_vault_session(claims.tenant_id, claims.user_id, write=True) as w_sess:
            w_draft_repo = DraftAndChaseRepo(w_sess, self._cipher, keys, clock=self._clock)
            w_atom_repo = SemanticAtomAndFactRepo(w_sess, self._cipher, keys, clock=self._clock)
            w_thr_repo = ThreadAndEventRepo(w_sess, self._cipher, keys, clock=self._clock)

            saved = w_draft_repo.stage_or_bump_draft(safety_rep.verified_draft, now_utc=now_utc)
            active_chases = self._list_thread_chases(w_sess, w_draft_repo, thread.thread_id)
            has_blocking_chase = any(
                c.status
                in {
                    StaffChaseStatus.PENDING_REPLY,
                    StaffChaseStatus.AMOUNT_MISMATCH_HOLD,
                }
                for c in active_chases
            )
            missing_att_after_stage = bool(
                len(saved.attached_vault_ids) == 0
                and has_promised_attachment_cue(saved.body_text)
            )
            has_valid_email_recipients = bool(
                saved.to_handles
                and all(
                    _is_valid_rfc_email_handle(h)
                    for h in (*saved.to_handles, *saved.cc_handles)
                )
            )
            can_unlock_one_tap = bool(
                saved.status == DraftStatus.STAGED
                and bool(saved.body_text.strip())
                and has_valid_email_recipients
                and is_draft_eligible_for_thread(
                    ui_zone=thread.ui_zone,
                    recipient_action=thread.recipient_action,
                    to_handles=saved.to_handles,
                    sender_handle=overlay.sender_handle,
                    channel=thread.channel,
                    workflow_state=thread.workflow_state,
                    allow_sent_waiting_followup=True,
                )
                and safety_rep.allow_one_tap_approve
                and not thread.is_bcc_recipient
                and not overlay.explicit_amount_mismatch_hold
                and not has_blocking_chase
                and not missing_att_after_stage
            )
            stage_meta_updates: dict[str, Any] = {}
            if reply_mode_to_persist != prior_reply_mode:
                stage_meta_updates["reply_mode_explicit"] = reply_mode_to_persist
            if excluded_dirty:
                stage_meta_updates["excluded_reply_handles"] = list(
                    dict.fromkeys(prev_excluded)
                )
            if stage_meta_updates:
                w_thr_repo.update_thread_overlay_meta(
                    thread.thread_id,
                    stage_meta_updates,
                    now_utc=now_utc,
                )
            cur_thr_for_unlock = w_thr_repo.get_thread_by_id(thread.thread_id)
            if cur_thr_for_unlock is not None and (
                cur_thr_for_unlock.allow_one_tap_approve != can_unlock_one_tap
                or (
                    can_unlock_one_tap
                    and cur_thr_for_unlock.workflow_state
                    in {
                        ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
                        ThreadWorkflowState.NEEDS_DECISION,
                    }
                )
            ):
                next_wf_state = (
                    ThreadWorkflowState.READY_TO_SEND
                    if can_unlock_one_tap
                    and cur_thr_for_unlock.workflow_state
                    in {
                        ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
                        ThreadWorkflowState.NEEDS_DECISION,
                        ThreadWorkflowState.READY_TO_SEND,
                    }
                    else cur_thr_for_unlock.workflow_state
                )
                w_thr_repo.upsert_thread(
                    external_thread_id=cur_thr_for_unlock.external_thread_id or overlay.external_thread_id,
                    channel=cur_thr_for_unlock.channel,
                    dek_scope=cur_thr_for_unlock.dek_scope,
                    ui_zone=cur_thr_for_unlock.ui_zone,
                    workflow_state=next_wf_state,
                    recipient_action=cur_thr_for_unlock.recipient_action,
                    urgency_tier=cur_thr_for_unlock.urgency_tier,
                    subject=cur_thr_for_unlock.subject,
                    project_id=cur_thr_for_unlock.project_id,
                    situation_id=cur_thr_for_unlock.situation_id,
                    managerial_mode=cur_thr_for_unlock.managerial_mode,
                    ball_in_court=(
                        BallInCourt.COUNTERPARTY
                        if (
                            stage_cp_promise is not None
                            or cur_thr_for_unlock.ball_in_court == BallInCourt.COUNTERPARTY
                        )
                        else (
                            BallInCourt.USER
                            if can_unlock_one_tap
                            else cur_thr_for_unlock.ball_in_court
                        )
                    ),
                    pre_t0_bucket=cur_thr_for_unlock.pre_t0_bucket,
                    is_bcc_recipient=cur_thr_for_unlock.is_bcc_recipient,
                    allow_one_tap_approve=can_unlock_one_tap,
                    sla_due_utc=cur_thr_for_unlock.sla_due_utc,
                    resurface_at_utc=cur_thr_for_unlock.resurface_at_utc,
                    desktop_staged_slot_utc=cur_thr_for_unlock.desktop_staged_slot_utc,
                    card_summary=cur_thr_for_unlock.card_summary,
                    precomputed_diff=cur_thr_for_unlock.precomputed_diff,
                    cnt_rev_rows=cur_thr_for_unlock.cnt_rev_rows,
                    loss_aversion_banner=cur_thr_for_unlock.loss_aversion_banner,
                    overlay_meta=cur_thr_for_unlock.overlay_meta,
                    thread_id=cur_thr_for_unlock.thread_id,
                    now_utc=now_utc,
                )
            if (
                thread.situation_id is not None
                and raw_voice_gist.strip()
                and is_meta_critique_or_recheck_directive(raw_voice_gist)
                and has_explicit_parameter_token(saved.body_text)
            ):
                param_m = re.search(
                    r"\b(?:\d[\d,]*(?:\.\d+)?\s*(?:days?|weeks?|hours?|hrs?|usd|inr|eur|gbp|lakhs?|crores?)|v\d+(?:\.\d+)+)\b",
                    saved.body_text,
                    re.IGNORECASE,
                )
                if param_m is not None:
                    new_param_val = " ".join(param_m.group(0).split())
                    param_facet = extract_topic_slot_facets("", new_param_val)[0]
                    if param_facet == "general_alignment":
                        for cand_f in (
                            "sow_version",
                            "billable_hours",
                            "delivery_delay_days",
                            "milestone_fee",
                        ):
                            if transcript_has_facet_parameter(new_param_val, cand_f):
                                param_facet = cand_f
                                break
                    if param_facet != "general_alignment":
                        sit_hot = [
                            a
                            for a in w_atom_repo.list_situation_hot_atoms(thread.situation_id)
                            if not a.entity_slot_key.startswith("cmt_slot:")
                        ]
                        matching_stale = [
                            a
                            for a in sit_hot
                            if slot_matches_facets(
                                a.entity_slot_key,
                                (param_facet,),
                                evidence_quote=a.evidence_quote_span,
                            )
                            and a.rev_current_value.strip().casefold()
                            != new_param_val.casefold()
                        ]
                        if matching_stale:
                            target_slot = matching_stale[0].entity_slot_key
                            corrob_match_ev = next(
                                (
                                    ci
                                    for ci in reversed(corrob_items)
                                    if ci.is_internal_speaker
                                    and new_param_val.casefold() in ci.text_excerpt.casefold()
                                ),
                                None,
                            )
                            src_eid = (
                                corrob_match_ev.event_id
                                if corrob_match_ev is not None
                                else fallback_src_eid
                            )
                            mut_ov = mutate_slot_atoms(
                                matching_stale,
                                CandidateAtomInput(
                                    atom_id=f"atom_ov_{saved.draft_id[-8:]}_{saved.draft_version}",
                                    source_event_id=src_eid,
                                    entity_slot_key=target_slot,
                                    value=new_param_val,
                                    valid_from_utc=(
                                        corrob_match_ev.occurred_at_utc
                                        if corrob_match_ev is not None
                                        else now_utc
                                    ),
                                    channel=thread.channel,
                                    speaker_label="OWNER_VERIFIED_SYNTHESIS",
                                    project_id=thread.project_id,
                                    situation_id=thread.situation_id,
                                    dek_scope=thread.dek_scope,
                                    atom_kind=AtomKind.MANUAL_NOTE,
                                    polarity=Polarity.AFFIRMED,
                                    epistemic_status=EpistemicStatus.AUTHORITATIVE,
                                    volatility_class=FactVolatility.DURABLE_CONTRACT,
                                    memory_tier=MemoryTier.HOT_ACTIVE,
                                    activation_score=1.0,
                                    evidence_quote_span=raw_voice_gist.strip()[:240],
                                ),
                            )
                            w_atom_repo.insert_atom(mut_ov.inserted_atom, recorded_at_utc=now_utc)
                            for edge in mut_ov.emitted_edges:
                                w_atom_repo.link_atom_relation(
                                    edge.source_atom_id,
                                    edge.target_atom_id,
                                    edge.relation_kind,
                                    now_utc=now_utc,
                                )
                            all_sit_rows = w_sess.scalars(
                                select(SemanticAtomModel).where(
                                    SemanticAtomModel.situation_id == thread.situation_id
                                )
                            ).all()
                            dec_sit = [
                                w_atom_repo._decode_atom(r)
                                for r in all_sit_rows
                                if not (
                                    r.dek_scope == DekScope.PERSONAL.value
                                    and keys.dek_personal is None
                                )
                            ]
                            refreshed_diffs = extract_cnt_rev_diff_rows(
                                SemanticAtomGraph.from_atoms(dec_sit)
                            )
                            cur_t = w_thr_repo.get_thread_by_id(thread.thread_id)
                            if cur_t is not None:
                                w_thr_repo.upsert_thread(
                                    external_thread_id=cur_t.external_thread_id or "",
                                    channel=cur_t.channel,
                                    dek_scope=cur_t.dek_scope,
                                    ui_zone=cur_t.ui_zone,
                                    workflow_state=cur_t.workflow_state,
                                    recipient_action=cur_t.recipient_action,
                                    urgency_tier=cur_t.urgency_tier,
                                    subject=cur_t.subject,
                                    project_id=cur_t.project_id,
                                    situation_id=cur_t.situation_id,
                                    managerial_mode=cur_t.managerial_mode,
                                    ball_in_court=cur_t.ball_in_court,
                                    pre_t0_bucket=cur_t.pre_t0_bucket,
                                    is_bcc_recipient=cur_t.is_bcc_recipient,
                                    allow_one_tap_approve=cur_t.allow_one_tap_approve,
                                    sla_due_utc=cur_t.sla_due_utc,
                                    resurface_at_utc=cur_t.resurface_at_utc,
                                    desktop_staged_slot_utc=cur_t.desktop_staged_slot_utc,
                                    card_summary=cur_t.card_summary,
                                    precomputed_diff=cur_t.precomputed_diff,
                                    cnt_rev_rows=refreshed_diffs,
                                    loss_aversion_banner=cur_t.loss_aversion_banner,
                                    overlay_meta=cur_t.overlay_meta,
                                    thread_id=cur_t.thread_id,
                                    now_utc=cur_t.updated_at_utc,
                                )

            self._record_owner_action_in_session(
                w_sess,
                keys,
                thread=thread,
                overlay=overlay,
                action_kind=telemetry_action,
                surface=surface,
            )
            etag = format_card_etag(thread.thread_id, saved.draft_version)
            return saved, etag

    async def approve_draft(
        self,
        claims: VerifiedCardTokenClaims,
        *,
        draft_id: str,
        expected_draft_version: int,
        dispatch_mode: DraftDispatchMode = DraftDispatchMode.SEND_30S_UNDO,
        unshared_link_action: UnsharedLinkAction = UnsharedLinkAction.BLOCK_AWAITING_CHOICE,
        exclude_unshared_links: bool = False,
        reply_all: bool = False,
        acknowledge_amount_mismatch: bool = False,
        acknowledge_mixed_domain: bool = False,
        edited_owner_body: str | None = None,
        if_match: str | None = None,
        surface: str = "mobile",
    ) -> tuple[dict[str, Any], str]:
        """Execute `POST /mail/triage/{card_token}/approve` with 422 safety & 409 ETag CAS guards."""
        now_utc = self._clock.now_utc()
        keys = self.resolve_keys(claims.tenant_id, claims.user_id)
        overlay = self.get_thread_overlay(claims.tenant_id, claims.user_id, claims.thread_id)

        async with self.open_vault_session(claims.tenant_id, claims.user_id, write=True) as session:
            prof_repo = VaultProfileAndConsentRepo(
                session, self._cipher, keys, clock=self._clock
            )
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            att_repo = AttachmentAndExtLinkRepo(session, self._cipher, keys, clock=self._clock)
            contact_repo = ContactAndIdentityRepo(session, self._cipher, keys, clock=self._clock)

            thread = thr_repo.get_thread_by_id(claims.thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {claims.thread_id}")
            overlay = self._hydrate_overlay_from_thread_record(
                session, keys, claims.user_id, thread, self._overlays.get((claims.tenant_id, claims.user_id, claims.thread_id))
            )
            self._overlays[(claims.tenant_id, claims.user_id, claims.thread_id)] = overlay

            # 1. BCC Reply-All / CC leak guard (`HTTP 422`)
            if thread.is_bcc_recipient and reply_all:
                raise BccReplyLeakBlockedError(
                    "BCC confidentiality lock: Reply-All is forbidden on a BCC-received thread."
                )

            draft = draft_repo.get_draft(draft_id)
            if draft is None or draft.thread_id != thread.thread_id:
                raise StaleCardVersionError(
                    f"Draft '{draft_id}' not found on thread '{thread.thread_id}'.",
                    details={"draft_id": draft_id, "expected_version": expected_draft_version},
                )

            if thread.is_bcc_recipient and (len(draft.cc_handles) > 0 or len(draft.to_handles) > 1):
                raise BccReplyLeakBlockedError(
                    "BCC confidentiality lock: multi-recipient outbound draft blocked."
                )

            # 2. Check external sent reply drift + If-Match + expected_draft_version (`HTTP 409`)
            if (
                self._mail_port is not None
                and thread.channel == ChannelKind.EMAIL
                and not overlay.external_thread_id.startswith(
                    ("wa:", "call:", "mtg:", "meeting:", "tr_thr:")
                )
            ):
                ext_sent = await self._mail_port.has_external_sent_reply_since(
                    claims.tenant_id,
                    claims.user_id,
                    overlay.external_thread_id,
                    thread.updated_at_utc,
                )
                if ext_sent:
                    draft_repo.invalidate_if_external_sent(thread.thread_id, now_utc=now_utc)
                    raise StaleCardVersionError(
                        "Underlying thread already has an external sent reply.",
                        details={"thread_id": thread.thread_id, "reason": "EXTERNAL_SENT_DRIFT"},
                    )

            header_ver = parse_if_match_version(if_match, thread.thread_id)
            if header_ver is not None and header_ver != draft.draft_version:
                raise StaleCardVersionError(
                    f"If-Match header version {header_ver} conflicts with draft version {draft.draft_version}.",
                    details={
                        "draft_id": draft.draft_id,
                        "expected_version": header_ver,
                        "actual_version": draft.draft_version,
                    },
                )

            if draft.draft_version != expected_draft_version or draft.status in {
                DraftStatus.SENT,
                DraftStatus.SUPERSEDED_BY_EXTERNAL_SEND,
                DraftStatus.QUEUED_OUTBOX,
            }:
                raise StaleCardVersionError(
                    f"Expected draft_version {expected_draft_version}, found {draft.draft_version} (status={draft.status.value}).",
                    details={
                        "draft_id": draft.draft_id,
                        "expected_version": expected_draft_version,
                        "actual_version": draft.draft_version,
                        "status": draft.status.value,
                    },
                )

            # 3. AMOUNT_MISMATCH_HOLD & VISUAL_CROP_REVIEW_REQUIRED confirmation gate (`HTTP 422`)
            chases = self._list_thread_chases(session, draft_repo, thread.thread_id)
            has_chase_mismatch = any(
                c.status == StaffChaseStatus.AMOUNT_MISMATCH_HOLD for c in chases
            )
            attachments = self._load_thread_attachments(
                session, att_repo, thread.thread_id, overlay, draft
            )
            comp_eval = evaluate_complexity_circuit_breaker(
                attachments=attachments,
                contradiction_count=overlay.contradiction_count,
                has_amount_mismatch_hold=(
                    overlay.explicit_amount_mismatch_hold or has_chase_mismatch
                ),
            )
            requires_mismatch_ack = (
                overlay.explicit_amount_mismatch_hold
                or has_chase_mismatch
                or comp_eval.complexity_mode == ComplexityMode.VISUAL_CROP_REVIEW_REQUIRED
            )
            if requires_mismatch_ack and not acknowledge_amount_mismatch:
                return (
                    {
                        "error_code": "AMOUNT_MISMATCH_HOLD",
                        "http_status": 422,
                        "message": (
                            "AMOUNT_MISMATCH_HOLD: Visual crop / figure mismatch requires explicit "
                            "owner confirmation before approving."
                        ),
                        "details": {
                            "thread_id": thread.thread_id,
                            "complexity_mode": comp_eval.complexity_mode.value,
                            "reasons": list(comp_eval.reasons),
                        },
                    },
                    format_card_etag(thread.thread_id, draft.draft_version),
                )

            # 4. OWNER_WORDS_TALKING_POINTS & DRAFT_GENERATION_FAILED + GATE-1 BCC check
            effective_body = draft.body_text
            if edited_owner_body is not None and edited_owner_body.strip():
                effective_body = edited_owner_body.strip()

            verify_bcc_and_hard_send_gates_on_text(
                subject=draft.subject,
                body_text=effective_body,
                to_handles=draft.to_handles,
                cc_handles=draft.cc_handles,
                is_bcc_recipient=thread.is_bcc_recipient,
                allowed_bcc_reply_handle=overlay.sender_handle,
                bcc_handles=overlay.bcc_handles,
                reply_all_requested=reply_all,
            )

            if draft.status == DraftStatus.DRAFT_GENERATION_FAILED and not (
                edited_owner_body is not None and edited_owner_body.strip()
            ):
                return (
                    {
                        "error_code": "DRAFT_GENERATION_FAILED",
                        "http_status": 422,
                        "message": "Draft generation failed safety verification; edit in your own words or re-stage before approving.",
                        "details": {"draft_id": draft.draft_id},
                    },
                    format_card_etag(thread.thread_id, draft.draft_version),
                )

            if (
                draft.draft_mode == DraftMode.OWNER_WORDS_TALKING_POINTS
                and dispatch_mode == DraftDispatchMode.SEND_30S_UNDO
                and "[Owner-Words Prompt" in effective_body
            ):
                return (
                    {
                        "error_code": "OWNER_WORDS_TALKING_POINTS_LOCK",
                        "http_status": 422,
                        "message": (
                            "Sensitive topic requires authoring in your own words or staging to native drafts."
                        ),
                        "details": {"draft_mode": draft.draft_mode.value},
                    },
                    format_card_etag(thread.thread_id, draft.draft_version),
                )

            # 5. MissingPromisedAttachmentError gate (`HTTP 422`)
            effective_attached = list(draft.attached_vault_ids)
            if len(effective_attached) == 0 and has_promised_attachment_cue(effective_body):
                raise MissingPromisedAttachmentError(
                    "Draft prose promises an attachment, but 0 files are attached.",
                    details={"draft_id": draft.draft_id},
                )

            # 6. UnsharedExternalLinkBlockedError gate (`HTTP 422`)
            profile = prof_repo.get_user_profile(claims.user_id)
            owned_domains = set(profile.owned_domains) if profile is not None else set()
            detected_urls = extract_cloud_drive_urls(effective_body)
            unshared_urls = list(draft.unshared_drive_urls)
            if detected_urls and not unshared_urls and draft.unshared_cloud_link_warning:
                unshared_urls = list(detected_urls)
            elif detected_urls and self._cloud_drive_port is not None:
                visible = [
                    canonicalize_handle(h)
                    for h in (*draft.to_handles, *draft.cc_handles)
                    if h.strip()
                ]
                ext_rcpts = [
                    r
                    for r in visible
                    if "@" in r and r.rsplit("@", 1)[1] not in owned_domains
                ]
                if ext_rcpts:
                    for u in detected_urls:
                        ok, _ = await self._cloud_drive_port.check_external_recipient_read_acl(
                            claims.tenant_id, claims.user_id, u, ext_rcpts
                        )
                        if not ok and u not in unshared_urls:
                            unshared_urls.append(u)

            has_unshared = draft.unshared_cloud_link_warning or len(unshared_urls) > 0
            if has_unshared:
                if exclude_unshared_links:
                    for u in unshared_urls:
                        effective_body = effective_body.replace(u, "[Link Removed]").strip()
                    unshared_urls = []
                    has_unshared = False
                elif unshared_link_action == UnsharedLinkAction.BLOCK_AWAITING_CHOICE:
                    raise UnsharedExternalLinkBlockedError(
                        "External cloud link lacks recipient read ACL clearance; select an explicit action.",
                        details={
                            "unshared_urls": unshared_urls,
                            "allowed_actions": [
                                UnsharedLinkAction.OPEN_DRIVE_SHARING_SETTINGS.value,
                                UnsharedLinkAction.ATTACH_EXPORTED_PDF_COPY.value,
                                UnsharedLinkAction.SEND_LINK_ANYWAY.value,
                            ],
                        },
                    )
                elif unshared_link_action == UnsharedLinkAction.OPEN_DRIVE_SHARING_SETTINGS:
                    return (
                        {
                            "status": "SHARING_SETTINGS_REQUIRED",
                            "draft": draft.model_dump(mode="json"),
                            "sharing_urls": unshared_urls,
                        },
                        format_card_etag(thread.thread_id, draft.draft_version),
                    )
                elif unshared_link_action == UnsharedLinkAction.ATTACH_EXPORTED_PDF_COPY:
                    for u in unshared_urls:
                        pdf_bytes = (
                            await self._cloud_drive_port.export_link_as_pdf_bytes(
                                claims.tenant_id, claims.user_id, u
                            )
                            if self._cloud_drive_port is not None
                            else b"%PDF-1.4\n%ExportedCopy\n"
                        )
                        vid = f"vf_pdf_{uuid.uuid4().hex[:10]}"
                        att_repo.upsert_attachment(
                            source_event_id=f"ev_{thread.thread_id}",
                            meta=AttachmentMetaDto(
                                vault_file_id=vid,
                                sha256_hash=hashlib.sha256(pdf_bytes).hexdigest(),
                                source_kind=AttachmentSourceKind.GDRIVE,
                                filename="exported_cloud_document.pdf",
                                mime_type="application/pdf",
                                byte_size=len(pdf_bytes),
                                cloud_url=u,
                                ocr_confidence=1.0,
                                alignment_confidence=1.0,
                                arithmetic_verified=True,
                                is_password_protected=False,
                                is_blocked_extension=False,
                                table_row_count=0,
                                extracted_summary="Exported PDF snapshot",
                            ),
                            dek_scope=thread.dek_scope,
                            raw_blob=pdf_bytes,
                        )
                        effective_attached.append(vid)

            # Resolve synthetic call/speaker handles to email contacts, and hard-block non-email handles (`HTTP 422`)
            upgraded_to = tuple(
                _resolve_email_handle_for_participant(
                    contact_repo,
                    h,
                    display_name=overlay.sender_display_name,
                    subject=thread.subject,
                )
                for h in draft.to_handles
            )
            invalid_rcpts = [
                h
                for h in (*upgraded_to, *draft.cc_handles)
                if not _is_valid_rfc_email_handle(h)
            ]
            if not upgraded_to or invalid_rcpts:
                raise InvalidDraftRecipientError(
                    "Cannot send email to an unmapped non-email participant handle; verify recipient email address first.",
                    details={"invalid_recipients": invalid_rcpts or list(draft.to_handles)},
                )

            # 6b. GATE-7 Mixed External Domain verification (`HTTP 422` unless pre-existing or acknowledged)
            app_meta_to = tuple(
                str(h).strip()
                for h in (thread.overlay_meta.get("to_handles") or ())
                if str(h).strip()
            )
            app_meta_cc = tuple(
                str(h).strip()
                for h in (thread.overlay_meta.get("cc_handles") or ())
                if str(h).strip()
            )
            preexisting_handles = (overlay.sender_handle, *app_meta_to, *app_meta_cc)
            dispatch_candidate = draft.model_copy(
                update={
                    "to_handles": upgraded_to,
                    "body_text": effective_body,
                    "attached_vault_ids": tuple(effective_attached),
                    "unshared_cloud_link_warning": (
                        False if exclude_unshared_links else draft.unshared_cloud_link_warning
                    ),
                    "unshared_drive_urls": tuple(unshared_urls),
                    "status": (
                        DraftStatus.STAGED
                        if draft.status == DraftStatus.DRAFT_GENERATION_FAILED
                        and edited_owner_body is not None
                        and edited_owner_body.strip()
                        else draft.status
                    ),
                    "draft_mode": (
                        DraftMode.FULL_PROSE_DRAFT
                        if draft.draft_mode == DraftMode.OWNER_WORDS_TALKING_POINTS
                        and "[Owner-Words Prompt" not in effective_body
                        else draft.draft_mode
                    ),
                }
            )
            dispatch_prechecked_acls: dict[str, bool] = dict(overlay.prechecked_cloud_url_acls)
            if detected_urls and not has_unshared:
                for u in detected_urls:
                    dispatch_prechecked_acls.setdefault(u, True)
            verified_report = await verify_outbound_draft_safety(
                dispatch_candidate,
                tenant_id=claims.tenant_id,
                user_id=claims.user_id,
                is_bcc_recipient=thread.is_bcc_recipient,
                allowed_bcc_reply_handle=overlay.sender_handle,
                bcc_handles=overlay.bcc_handles,
                reply_all_requested=reply_all,
                recipient_tier=overlay.recipient_tier,
                target_dek_scope=thread.dek_scope,
                enforce_hallucination_clamp=False,
                owned_domains=owned_domains,
                cloud_drive_port=self._cloud_drive_port,
                prechecked_cloud_url_acls=dispatch_prechecked_acls or None,
                unshared_link_action=(
                    UnsharedLinkAction.SEND_LINK_ANYWAY
                    if exclude_unshared_links
                    else unshared_link_action
                ),
                is_dispatch_attempt=True,
                preexisting_thread_handles=preexisting_handles,
                acknowledge_mixed_domain=acknowledge_mixed_domain,
                now_utc=now_utc,
            )
            eff_mixed_domain = verified_report.verified_draft.mixed_domain_warning
            if eff_mixed_domain and not acknowledge_mixed_domain:
                raise InvalidHandoverPayloadError(
                    "Mixed external domains require explicit confirmation before sending."
                )

            # Persist body / recipient / attachment adjustments before final status CAS if modified
            active_expected_ver = expected_draft_version
            if (
                effective_body != draft.body_text
                or tuple(effective_attached) != draft.attached_vault_ids
                or upgraded_to != draft.to_handles
                or eff_mixed_domain != draft.mixed_domain_warning
            ):
                mutated = draft.model_copy(
                    update={
                        "to_handles": upgraded_to,
                        "body_text": effective_body,
                        "attached_vault_ids": tuple(effective_attached),
                        "mixed_domain_warning": eff_mixed_domain,
                        "unshared_cloud_link_warning": False if exclude_unshared_links else draft.unshared_cloud_link_warning,
                        "unshared_drive_urls": tuple(unshared_urls),
                        "draft_mode": (
                            DraftMode.FULL_PROSE_DRAFT
                            if draft.draft_mode == DraftMode.OWNER_WORDS_TALKING_POINTS
                            and "[Owner-Words Prompt" not in effective_body
                            else draft.draft_mode
                        ),
                    }
                )
                draft = draft_repo.stage_or_bump_draft(
                    mutated,
                    is_user_edit=True,
                    now_utc=now_utc,
                )
                active_expected_ver = draft.draft_version

            # Record explicit audit trail when manual mismatch, mixed-domain, or link override was confirmed
            if self._audit_engine is not None and (
                acknowledge_amount_mismatch
                or acknowledge_mixed_domain
                or unshared_link_action == UnsharedLinkAction.SEND_LINK_ANYWAY
            ):
                self._audit_engine.record_event(
                    action_type="MO2_MOBILE_SAFETY_OVERRIDE",
                    payload_summary={
                        "thread_id": thread.thread_id,
                        "draft_id": draft.draft_id,
                        "acknowledge_amount_mismatch": acknowledge_amount_mismatch,
                        "acknowledge_mixed_domain": acknowledge_mixed_domain,
                        "unshared_link_action": unshared_link_action.value,
                    },
                    operator_id=str(claims.user_id),
                )

            # 7. Atomic compare-and-swap transition (`STAGE_NATIVE_DRAFT` vs `SEND_30S_UNDO`)
            if dispatch_mode == DraftDispatchMode.STAGE_NATIVE_DRAFT:
                if self._mail_port is not None:
                    native_fn = self._mail_port.create_native_draft
                    native_kwargs: dict[str, Any] = {}
                    try:
                        import inspect as _insp

                        n_params = _insp.signature(native_fn).parameters
                        raw_irt = thread.overlay_meta.get("last_inbound_rfc_message_id")
                        if (
                            isinstance(raw_irt, str)
                            and raw_irt.strip()
                            and "in_reply_to_msg_id" in n_params
                        ):
                            native_kwargs["in_reply_to_msg_id"] = raw_irt.strip()
                        raw_refs = thread.overlay_meta.get("rfc_references_ids")
                        if (
                            isinstance(raw_refs, list)
                            and raw_refs
                            and "references_msg_ids" in n_params
                        ):
                            native_kwargs["references_msg_ids"] = tuple(
                                str(r).strip() for r in raw_refs if str(r).strip()
                            )
                    except (TypeError, ValueError):
                        pass
                    native_id = await native_fn(
                        claims.tenant_id,
                        claims.user_id,
                        overlay.external_thread_id,
                        draft.to_handles,
                        draft.cc_handles,
                        draft.subject,
                        draft.body_text,
                        **native_kwargs,
                    )
                else:
                    native_id = f"native_{draft.draft_id}"
                updated_draft = draft_repo.compare_and_swap_draft_status(
                    draft.draft_id,
                    expected_version=active_expected_ver,
                    new_status=DraftStatus.NATIVE_DRAFT_STAGED,
                    clear_send_after=True,
                    native_draft_id=native_id,
                    now_utc=now_utc,
                )
                self._record_owner_action_in_session(
                    session,
                    keys,
                    thread=thread,
                    overlay=overlay,
                    action_kind=OwnerActionKind.APPROVED,
                    surface=surface,
                )
                next_url_native, rem_native = self._resolve_next_unhandled_deck_url(
                    session,
                    thr_repo,
                    tenant_id=claims.tenant_id,
                    user_id=claims.user_id,
                    exclude_thread_id=thread.thread_id,
                    now_utc=now_utc,
                )
                etag = format_card_etag(thread.thread_id, updated_draft.draft_version)
                return (
                    {
                        "status": updated_draft.status.value,
                        "native_draft_id": native_id,
                        "draft": updated_draft.model_dump(mode="json"),
                        "next_card_url": next_url_native,
                        "remaining_deck_count": rem_native,
                    },
                    etag,
                )

            send_after = now_utc + timedelta(seconds=self._undo_window_seconds)
            updated_draft = draft_repo.compare_and_swap_draft_status(
                draft.draft_id,
                expected_version=active_expected_ver,
                new_status=DraftStatus.UNDO_HOLD,
                send_after_utc=send_after,
                now_utc=now_utc,
            )
            self._record_owner_action_in_session(
                session,
                keys,
                thread=thread,
                overlay=overlay,
                action_kind=OwnerActionKind.APPROVED,
                surface=surface,
            )
            next_url_undo, rem_undo = self._resolve_next_unhandled_deck_url(
                session,
                thr_repo,
                tenant_id=claims.tenant_id,
                user_id=claims.user_id,
                exclude_thread_id=thread.thread_id,
                now_utc=now_utc,
            )
            etag = format_card_etag(thread.thread_id, updated_draft.draft_version)
            return (
                {
                    "status": updated_draft.status.value,
                    "send_after_utc": send_after.isoformat(),
                    "undo_window_seconds": self._undo_window_seconds,
                    "draft": updated_draft.model_dump(mode="json"),
                    "next_card_url": next_url_undo,
                    "remaining_deck_count": rem_undo,
                },
                etag,
            )

    approve_and_dispatch_draft = approve_draft

    async def undo_draft_send(
        self,
        claims: VerifiedCardTokenClaims,
        *,
        draft_id: str | None = None,
        expected_draft_version: int | None = None,
    ) -> tuple[StagedDraftDto, str]:
        """Execute `POST /mail/triage/{card_token}/undo` reverting `UNDO_HOLD -> STAGED` if `now_utc < send_after_utc`."""
        now_utc = self._clock.now_utc()
        keys = self.resolve_keys(claims.tenant_id, claims.user_id)

        async with self.open_vault_session(claims.tenant_id, claims.user_id, write=True) as session:
            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            draft = (
                draft_repo.get_draft(draft_id)
                if draft_id is not None
                else self._get_latest_thread_draft(session, draft_repo, claims.thread_id)
            )
            if draft is None or draft.thread_id != claims.thread_id:
                raise StaleCardVersionError(
                    "No active draft found to undo.",
                    details={"thread_id": claims.thread_id},
                )

            if expected_draft_version is not None and draft.draft_version != expected_draft_version:
                raise StaleCardVersionError(
                    f"Stale draft version {expected_draft_version} on undo (current {draft.draft_version}).",
                    details={
                        "draft_id": draft.draft_id,
                        "expected_version": expected_draft_version,
                        "actual_version": draft.draft_version,
                    },
                )

            if (
                draft.status != DraftStatus.UNDO_HOLD
                or draft.send_after_utc is None
                or now_utc >= draft.send_after_utc
            ):
                raise StaleCardVersionError(
                    "Undo grace window has already elapsed or draft is not in UNDO_HOLD.",
                    details={
                        "draft_id": draft.draft_id,
                        "status": draft.status.value,
                        "send_after_utc": (
                            draft.send_after_utc.isoformat()
                            if draft.send_after_utc is not None
                            else None
                        ),
                    },
                )

            reverted = draft_repo.compare_and_swap_draft_status(
                draft.draft_id,
                expected_version=draft.draft_version,
                new_status=DraftStatus.STAGED,
                clear_send_after=True,
                now_utc=now_utc,
            )
            etag = format_card_etag(claims.thread_id, reverted.draft_version)
            return reverted, etag

    async def stage_thread_for_desktop(
        self,
        claims: VerifiedCardTokenClaims,
        *,
        duration_minutes: int = 30,
    ) -> dict[str, Any]:
        """Book a free calendar slot (`CalendarProviderPort` or +2h fallback) and stage thread for Desktop Lane 1."""
        now_utc = self._clock.now_utc()
        if self._calendar_port is not None:
            try:
                slot_utc = await self._calendar_port.find_next_free_desktop_slot(
                    claims.tenant_id,
                    claims.user_id,
                    now_utc,
                    duration_minutes=duration_minutes,
                )
            except Exception:
                slot_utc = (now_utc + timedelta(hours=2)).replace(second=0, microsecond=0)
        else:
            base_slot = (now_utc + timedelta(hours=2)).replace(second=0, microsecond=0)
            rem = base_slot.minute % 30
            slot_utc = base_slot if rem == 0 else base_slot + timedelta(minutes=(30 - rem))

        keys = self.resolve_keys(claims.tenant_id, claims.user_id)
        async with self.open_vault_session(claims.tenant_id, claims.user_id, write=True) as session:
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            thread = thr_repo.get_thread_by_id(claims.thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {claims.thread_id}")
            overlay = self._hydrate_overlay_from_thread_record(
                session,
                keys,
                claims.user_id,
                thread,
                self._overlays.get((claims.tenant_id, claims.user_id, claims.thread_id)),
            )
            updated = thr_repo.upsert_thread(
                external_thread_id=thread.external_thread_id or overlay.external_thread_id,
                channel=thread.channel,
                dek_scope=thread.dek_scope,
                ui_zone=thread.ui_zone,
                workflow_state=thread.workflow_state,
                recipient_action=thread.recipient_action,
                urgency_tier=thread.urgency_tier,
                subject=thread.subject,
                project_id=thread.project_id,
                situation_id=thread.situation_id,
                managerial_mode=thread.managerial_mode,
                ball_in_court=thread.ball_in_court,
                pre_t0_bucket=thread.pre_t0_bucket,
                is_bcc_recipient=thread.is_bcc_recipient,
                allow_one_tap_approve=thread.allow_one_tap_approve,
                sla_due_utc=thread.sla_due_utc,
                resurface_at_utc=slot_utc,
                desktop_staged_slot_utc=slot_utc,
                card_summary=thread.card_summary,
                precomputed_diff=thread.precomputed_diff,
                cnt_rev_rows=thread.cnt_rev_rows,
                loss_aversion_banner=thread.loss_aversion_banner,
                thread_id=thread.thread_id,
                now_utc=now_utc,
            )
            draft = self._get_latest_thread_draft(session, draft_repo, thread.thread_id)
            draft_ver = draft.draft_version if draft is not None else 0
            self._record_owner_action_in_session(
                session,
                keys,
                thread=thread,
                overlay=overlay,
                action_kind=OwnerActionKind.STAGE_DESKTOP,
                surface="mobile",
            )
            next_url_desk, rem_desk = self._resolve_next_unhandled_deck_url(
                session,
                thr_repo,
                tenant_id=claims.tenant_id,
                user_id=claims.user_id,
                exclude_thread_id=thread.thread_id,
                now_utc=now_utc,
            )

        return {
            "status": "DESKTOP_SLOT_STAGED",
            "thread_id": updated.thread_id,
            "subject": updated.subject,
            "desktop_staged_slot_utc": format_utc_iso(slot_utc),
            "etag": format_card_etag(updated.thread_id, draft_ver),
            "next_card_url": next_url_desk,
            "remaining_deck_count": rem_desk,
        }

    async def release_matured_undo_holds(
        self,
        tenant_id: str,
        user_id: int,
    ) -> list[str]:
        """Release matured `UNDO_HOLD` drafts (`now_utc >= send_after_utc`) into `PlatformOutboxQueue`."""
        now_utc = self._clock.now_utc()
        keys = self.resolve_keys(tenant_id, user_id)
        outbox = self._outbox if self._outbox is not None else get_platform_outbox()
        released_ids: list[str] = []

        async with self.open_vault_session(tenant_id, user_id, write=True) as session:
            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)

            rows = session.scalars(
                select(StagedDraftModel).where(
                    StagedDraftModel.status == DraftStatus.UNDO_HOLD.value
                )
            ).all()
            for row in rows:
                draft = draft_repo.get_draft(row.draft_id)
                if (
                    draft is None
                    or draft.send_after_utc is None
                    or now_utc < draft.send_after_utc
                ):
                    continue

                queued = draft_repo.compare_and_swap_draft_status(
                    draft.draft_id,
                    expected_version=draft.draft_version,
                    new_status=DraftStatus.QUEUED_OUTBOX,
                    now_utc=now_utc,
                )
                thread = thr_repo.get_thread_by_id(draft.thread_id)
                overlay = (
                    self._hydrate_overlay_from_thread_record(
                        session,
                        keys,
                        user_id,
                        thread,
                        self._overlays.get((tenant_id, user_id, draft.thread_id)),
                    )
                    if thread is not None
                    else self.get_thread_overlay(tenant_id, user_id, draft.thread_id)
                )
                outbox.enqueue(
                    app_id="mail_organizer",
                    target="gmail_send",
                    payload={
                        "tenant_id": tenant_id,
                        "user_id": user_id,
                        "thread_id": draft.thread_id,
                        "external_thread_id": overlay.external_thread_id,
                        "draft_id": queued.draft_id,
                        "draft_version": queued.draft_version,
                        "to_handles": list(queued.to_handles),
                        "cc_handles": list(queued.cc_handles),
                        "subject": queued.subject,
                        "body_text": queued.body_text,
                    },
                    item_id=f"mo2_send_{queued.draft_id}_v{queued.draft_version}",
                )
                if thread is not None:
                    thr_repo.upsert_thread(
                        external_thread_id=thread.external_thread_id or overlay.external_thread_id,
                        channel=thread.channel,
                        dek_scope=thread.dek_scope,
                        ui_zone=UiZone.BRIEFING_WAITING,
                        workflow_state=ThreadWorkflowState.SENT_WAITING_THEM,
                        recipient_action=thread.recipient_action,
                        urgency_tier=thread.urgency_tier,
                        subject=thread.subject,
                        project_id=thread.project_id,
                        situation_id=thread.situation_id,
                        managerial_mode=thread.managerial_mode,
                        ball_in_court=BallInCourt.COUNTERPARTY,
                        pre_t0_bucket=thread.pre_t0_bucket,
                        is_bcc_recipient=thread.is_bcc_recipient,
                        allow_one_tap_approve=False,
                        sla_due_utc=thread.sla_due_utc,
                        resurface_at_utc=thread.resurface_at_utc,
                        desktop_staged_slot_utc=thread.desktop_staged_slot_utc,
                        card_summary=thread.card_summary,
                        precomputed_diff=thread.precomputed_diff,
                        cnt_rev_rows=thread.cnt_rev_rows,
                        loss_aversion_banner=thread.loss_aversion_banner,
                        thread_id=thread.thread_id,
                        now_utc=now_utc,
                    )
                released_ids.append(queued.draft_id)

        return released_ids

    async def dispatch_one_tap_asks(
        self,
        claims: VerifiedCardTokenClaims,
        *,
        chase_ids: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """Execute `POST /mail/triage/{card_token}/one-tap-ask` (`STAGED_AWAITING_TAP -> PENDING_REPLY`)."""
        now_utc = self._clock.now_utc()
        keys = self.resolve_keys(claims.tenant_id, claims.user_id)
        overlay = self.get_thread_overlay(claims.tenant_id, claims.user_id, claims.thread_id)

        async with self.open_vault_session(claims.tenant_id, claims.user_id, write=True) as session:
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            contact_repo = ContactAndIdentityRepo(session, self._cipher, keys, clock=self._clock)
            prof_repo = VaultProfileAndConsentRepo(
                session, self._cipher, keys, clock=self._clock
            )

            thread = thr_repo.get_thread_by_id(claims.thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {claims.thread_id}")
            overlay = self._hydrate_overlay_from_thread_record(
                session, keys, claims.user_id, thread, self._overlays.get((claims.tenant_id, claims.user_id, claims.thread_id))
            )
            self._overlays[(claims.tenant_id, claims.user_id, claims.thread_id)] = overlay

            profile = prof_repo.get_user_profile(claims.user_id)
            last_wa_utc = profile.last_wa_inbound_utc if profile is not None else None

            stmt = select(StaffChaseModel).where(
                StaffChaseModel.thread_id == thread.thread_id,
                StaffChaseModel.status == StaffChaseStatus.STAGED_AWAITING_TAP.value,
            )
            if chase_ids:
                stmt = stmt.where(StaffChaseModel.chase_id.in_(list(chase_ids)))
            rows = session.scalars(stmt).all()
            scope = draft_repo._resolve_thread_scope(thread.thread_id)

            dispatched: list[dict[str, str]] = []
            for row in rows:
                decoded = draft_repo._decode_chase(row, scope)
                contact = contact_repo.get_by_id(decoded.staff_contact_id)
                target_handle = (
                    contact.primary_handle
                    if contact is not None and contact.primary_handle
                    else decoded.staff_contact_id
                )

                outbound_msg_id: str
                if (
                    decoded.delivery_channel == StaffChaseChannel.WHATSAPP
                    and self._whatsapp_port is not None
                    and target_handle.startswith("+")
                ):
                    outbound_msg_id = await self._whatsapp_port.send_session_or_template_msg(
                        claims.tenant_id,
                        claims.user_id,
                        target_handle,
                        decoded.redacted_question,
                        last_wa_utc,
                        now_utc,
                    )
                elif (
                    decoded.delivery_channel == StaffChaseChannel.INTERNAL_EMAIL
                    and self._mail_port is not None
                ):
                    o1_subj = format_internal_email_o1_subject(thread.subject)
                    outbound_msg_id = await self._mail_port.send_mime_message(
                        claims.tenant_id,
                        claims.user_id,
                        f"o1:{decoded.chase_id}",
                        (target_handle,),
                        (),
                        o1_subj,
                        decoded.redacted_question,
                    )
                else:
                    outbound_msg_id = f"o1_msg_{decoded.chase_id}"

                row.status = StaffChaseStatus.PENDING_REPLY.value
                row.outbound_msg_id_enc = draft_repo._enc(
                    outbound_msg_id,
                    "mo2_staff_chases",
                    row.chase_id,
                    "outbound_msg_id_enc",
                    scope,
                )
                dispatched.append(
                    {
                        "chase_id": decoded.chase_id,
                        "channel": decoded.delivery_channel.value,
                        "status": StaffChaseStatus.PENDING_REPLY.value,
                        "outbound_msg_id": outbound_msg_id,
                    }
                )

            updated_thread = thr_repo.upsert_thread(
                external_thread_id=overlay.external_thread_id,
                channel=thread.channel,
                dek_scope=thread.dek_scope,
                ui_zone=thread.ui_zone,
                workflow_state=ThreadWorkflowState.AWAITING_INTERNAL_INPUT,
                recipient_action=thread.recipient_action,
                urgency_tier=thread.urgency_tier,
                subject=thread.subject,
                project_id=thread.project_id,
                situation_id=thread.situation_id,
                managerial_mode=thread.managerial_mode,
                ball_in_court=BallInCourt.DELEGATEE,
                pre_t0_bucket=thread.pre_t0_bucket,
                is_bcc_recipient=thread.is_bcc_recipient,
                allow_one_tap_approve=False,
                sla_due_utc=thread.sla_due_utc,
                resurface_at_utc=thread.resurface_at_utc,
                desktop_staged_slot_utc=thread.desktop_staged_slot_utc,
                card_summary=thread.card_summary,
                precomputed_diff=thread.precomputed_diff,
                cnt_rev_rows=thread.cnt_rev_rows,
                loss_aversion_banner=thread.loss_aversion_banner,
                thread_id=thread.thread_id,
                now_utc=now_utc,
            )
            session.flush()
            next_url_ask, rem_ask = self._resolve_next_unhandled_deck_url(
                session,
                thr_repo,
                tenant_id=claims.tenant_id,
                user_id=claims.user_id,
                exclude_thread_id=thread.thread_id,
                now_utc=now_utc,
            )

            return {
                "thread_id": updated_thread.thread_id,
                "workflow_state": updated_thread.workflow_state.value,
                "ball_in_court": updated_thread.ball_in_court.value,
                "dispatched_chases": dispatched,
                "next_card_url": next_url_ask,
                "remaining_deck_count": rem_ask,
            }

    async def apply_live_voice_dictation(
        self,
        claims: VerifiedCardTokenClaims,
        *,
        audio_bytes: bytearray | None = None,
        mime_type: str = "audio/webm",
        spoken_text_override: str | None = None,
        existing_dictation: Sequence[str] | str | None = None,
        reply_all: bool | None = None,
        if_match: str | None = None,
    ) -> dict[str, Any]:
        """Transcribe HTML5 voice in RAM (`0` disk writes), apply on-the-go spoken edit commands & re-stage draft."""
        now_utc = self._clock.now_utc()
        raw_transcript = ""
        ram_zeroed = True
        is_live_audio_turn = bool(audio_bytes is not None and len(audio_bytes) > 0)
        try:
            if audio_bytes is not None and len(audio_bytes) > 0 and self._audio_port is not None:
                proof_sha = hashlib.sha256(
                    f"resq_html5_voice|{claims.tenant_id}|{claims.user_id}|{claims.thread_id}|{claims.jti}".encode(
                        "utf-8"
                    )
                ).hexdigest()
                consent = ConsentProofEnvelope(
                    channel=ChannelKind.VOICE_CALL,
                    external_ref_id=f"resq_voice:{claims.thread_id}:{claims.jti}",
                    policy_mode=DpdpConsentMode.ALL_PARTY_CONSENT,
                    all_parties_consented=True,
                    proof_payload_sha256=proof_sha,
                    recorded_at_utc=now_utc,
                )
                tr_dto = await self._audio_port.transcribe_and_zero_ram_buffer(
                    audio_bytes,
                    mime_type,
                    consent,
                )
                raw_transcript = tr_dto.transcript_text.strip()
            if spoken_text_override is not None and spoken_text_override.strip():
                raw_transcript = spoken_text_override.strip()
        finally:
            if audio_bytes is not None:
                ram_zeroed = zero_ram_audio_buffer(audio_bytes)
                audio_bytes.clear()

        keys = self.resolve_keys(claims.tenant_id, claims.user_id)
        prior_lines: Sequence[str] | str
        if existing_dictation is not None:
            prior_lines = existing_dictation
        else:
            async with self.open_vault_session(
                claims.tenant_id, claims.user_id, write=False
            ) as session:
                thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
                thr = thr_repo.get_thread_by_id(claims.thread_id)
                stored_lines = (
                    thr.overlay_meta.get("dictation_lines", ()) if thr is not None else ()
                )
                prior_lines = [str(x) for x in stored_lines if str(x).strip()]

        edit_res = apply_spoken_dictation_edit(prior_lines, raw_transcript)

        async with self.open_vault_session(
            claims.tenant_id, claims.user_id, write=True
        ) as session:
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            thr = thr_repo.get_thread_by_id(claims.thread_id)
            if thr is None:
                raise KeyError(f"Unknown thread_id: {claims.thread_id}")
            new_meta = dict(thr.overlay_meta)
            new_meta["dictation_lines"] = list(edit_res.lines)
            thr_repo.upsert_thread(
                external_thread_id=thr.external_thread_id or f"ext:{thr.thread_id}",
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
                resurface_at_utc=thr.resurface_at_utc,
                desktop_staged_slot_utc=thr.desktop_staged_slot_utc,
                card_summary=thr.card_summary,
                precomputed_diff=thr.precomputed_diff,
                cnt_rev_rows=thr.cnt_rev_rows,
                loss_aversion_banner=thr.loss_aversion_banner,
                overlay_meta=new_meta,
                thread_id=thr.thread_id,
                now_utc=now_utc,
            )

        is_cleared_dictation = not bool(edit_res.combined_text.strip())
        with override_gemini_thinking_level("LOW" if is_live_audio_turn else None):
            staged, etag = await self.stage_draft_update(
                claims,
                raw_voice_gist=edit_res.combined_text.strip(),
                reply_all=reply_all,
                if_match=if_match,
                clear_prior_draft=is_cleared_dictation,
            )
        primary_cmd = (
            edit_res.applied_commands[-1]
            if edit_res.applied_commands
            else "NOOP"
        )
        return {
            "status": "VOICE_DICTATION_APPLIED",
            "raw_transcript": raw_transcript,
            "applied_command": primary_cmd,
            "applied_commands": list(edit_res.applied_commands),
            "command_detail": ", ".join(edit_res.applied_commands),
            "dictation_lines": list(edit_res.lines),
            "merged_gist": edit_res.combined_text,
            "ram_buffer_zeroed": ram_zeroed,
            "draft": staged.model_dump(mode="json"),
            "etag": etag,
        }

    async def stage_holding_reply(
        self,
        claims: VerifiedCardTokenClaims,
    ) -> tuple[StagedDraftDto, str]:
        """Stage a polite 1-tap executive holding reply (`Tier B` escape valve)."""
        return await self.stage_draft_update(
            claims,
            raw_voice_gist=(
                "Thank you for your note — I am reviewing the details internally and will revert shortly."
            ),
            reply_all=False,
            telemetry_action=OwnerActionKind.HOLDING_REPLY,
            surface="mobile",
        )

    async def update_mobile_revocations(
        self,
        claims: VerifiedCardTokenClaims,
        *,
        keep_ids: frozenset[str],
    ) -> dict[str, Any]:
        """Persist revocation checklist keep-open toggles from the mobile ResQ card."""
        now_utc = self._clock.now_utc()
        keys = self.resolve_keys(claims.tenant_id, claims.user_id)
        overlay = self.get_thread_overlay(claims.tenant_id, claims.user_id, claims.thread_id)
        async with self.open_vault_session(claims.tenant_id, claims.user_id, write=True) as session:
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            thr_rec = thr_repo.get_thread_by_id(claims.thread_id)
            if thr_rec is None:
                raise KeyError(f"Unknown thread_id: {claims.thread_id}")
            hydrated = self._hydrate_overlay_from_thread_record(
                session, keys, claims.user_id, thr_rec, overlay
            )
            updated_items = tuple(
                RevocationChecklistItem(
                    commitment_id=item.commitment_id,
                    title_short=item.title_short,
                    recommended_action=item.recommended_action,
                    owner_selected_keep=(item.commitment_id in keep_ids),
                )
                for item in hydrated.revocation_checklist
            )
            hydrated.revocation_checklist = updated_items
            self.set_thread_overlay(claims.tenant_id, claims.user_id, claims.thread_id, hydrated)
            merged_meta = {
                **thr_rec.overlay_meta,
                **self._overlay_to_meta_dict(hydrated),
            }
            thr_repo.upsert_thread(
                external_thread_id=hydrated.external_thread_id,
                channel=thr_rec.channel,
                dek_scope=thr_rec.dek_scope,
                ui_zone=thr_rec.ui_zone,
                workflow_state=thr_rec.workflow_state,
                recipient_action=thr_rec.recipient_action,
                urgency_tier=thr_rec.urgency_tier,
                subject=thr_rec.subject,
                project_id=thr_rec.project_id,
                situation_id=thr_rec.situation_id,
                managerial_mode=thr_rec.managerial_mode,
                ball_in_court=thr_rec.ball_in_court,
                pre_t0_bucket=thr_rec.pre_t0_bucket,
                is_bcc_recipient=thr_rec.is_bcc_recipient,
                allow_one_tap_approve=thr_rec.allow_one_tap_approve,
                sla_due_utc=thr_rec.sla_due_utc,
                resurface_at_utc=thr_rec.resurface_at_utc,
                desktop_staged_slot_utc=thr_rec.desktop_staged_slot_utc,
                card_summary=thr_rec.card_summary,
                precomputed_diff=thr_rec.precomputed_diff,
                cnt_rev_rows=thr_rec.cnt_rev_rows,
                loss_aversion_banner=thr_rec.loss_aversion_banner,
                overlay_meta=merged_meta,
                thread_id=thr_rec.thread_id,
                now_utc=now_utc,
            )
        return {
            "status": "REVOCATIONS_UPDATED",
            "thread_id": claims.thread_id,
            "kept_commitment_ids": sorted(keep_ids),
        }

    async def relook_or_inject_mobile_clue(
        self,
        claims: VerifiedCardTokenClaims,
        *,
        mode: str = "AUTHORITATIVE_MANUAL_NOTE",
        query_or_note: str = "",
        entity_slot_key: str = "manual_context_note",
        if_match: str | None = None,
    ) -> tuple[dict[str, Any], str]:
        """Inject an authoritative fact note (`PROC-D01`) or run `ARCHIVE_RELOOK` from the mobile ResQ card."""
        now_utc = self._clock.now_utc()
        keys = self.resolve_keys(claims.tenant_id, claims.user_id)
        clean_mode = mode.strip().upper() or "AUTHORITATIVE_MANUAL_NOTE"
        clean_text = query_or_note.strip()
        if not clean_text:
            raise ValueError("query_or_note must not be empty.")

        if clean_mode == "ARCHIVE_RELOOK":
            async with self.open_vault_session(
                claims.tenant_id, claims.user_id, write=True
            ) as session:
                thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
                thread = thr_repo.get_thread_by_id(claims.thread_id)
                if thread is None:
                    raise KeyError(f"Unknown thread_id: {claims.thread_id}")
                ram_idx = RamHybridSearchIndex(clock=self._clock)
                try:
                    ram_idx.rebuild_from_vault(session, self._cipher, keys, now_utc=now_utc)
                    rrf_hits = ram_idx.search(
                        clean_text,
                        anchor_situation_id=thread.situation_id,
                        anchor_project_id=thread.project_id,
                        keys=keys,
                        top_k=4,
                        now_utc=now_utc,
                    )
                finally:
                    ram_idx.clear_and_zero_ram()

                archive_envelopes = (
                    await self._mail_port.search_archive_messages(
                        claims.tenant_id, claims.user_id, clean_text, max_results=6
                    )
                    if self._mail_port is not None
                    else []
                )
                for env in archive_envelopes:
                    if not thr_repo.exists_event_by_external_id(env.external_msg_id):
                        thr_repo.append_event(
                            thread_id=thread.thread_id,
                            external_msg_id=env.external_msg_id,
                            root_claim_hash=hashlib.sha256(
                                env.body_text.encode("utf-8")
                            ).hexdigest()[:32],
                            direction=env.direction,
                            channel=env.channel,
                            dek_scope=thread.dek_scope,
                            occurred_at_utc=env.occurred_at_utc,
                            raw_body=env.body_text,
                            normalized_text=env.body_text,
                            situation_id=thread.situation_id,
                            project_id=thread.project_id,
                        )
            clue_clauses = [h.snippet_text for h in rrf_hits[:1]] + [
                e.body_text[:200] for e in archive_envelopes[:1]
            ]
            staged, etag = await self.stage_draft_update(
                claims,
                raw_voice_gist="; ".join(clue_clauses) if clue_clauses else clean_text,
                if_match=if_match,
            )
            return (
                {
                    "mode": "ARCHIVE_RELOOK",
                    "rrf_hits_count": len(rrf_hits),
                    "archive_messages_found": len(archive_envelopes),
                    "draft": staged.model_dump(mode="json"),
                    "etag": etag,
                },
                etag,
            )

        clean_slot = entity_slot_key.strip() or "manual_context_note"
        async with self.open_vault_session(
            claims.tenant_id, claims.user_id, write=True
        ) as session:
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            atom_repo = SemanticAtomAndFactRepo(session, self._cipher, keys, clock=self._clock)
            proj_repo = ProjectAndSituationRepo(session, self._cipher, keys, clock=self._clock)
            thread = thr_repo.get_thread_by_id(claims.thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {claims.thread_id}")
            sit_id = thread.situation_id
            if sit_id is None:
                sit = proj_repo.create_or_update_situation(
                    canonical_title=thread.subject,
                    dek_scope=thread.dek_scope,
                    project_id=thread.project_id,
                    last_activity_utc=now_utc,
                )
                sit_id = sit.situation_id
            existing_active = atom_repo.get_active_atoms_for_slot(
                clean_slot, situation_id=sit_id
            )
            manual_evt = thr_repo.append_event(
                thread_id=thread.thread_id,
                external_msg_id=f"mobile_note:{thread.thread_id}:{uuid.uuid4().hex[:10]}",
                root_claim_hash=hashlib.sha256(clean_text.encode("utf-8")).hexdigest()[:32],
                direction=EventDirection.OUTBOUND,
                channel=thread.channel,
                dek_scope=thread.dek_scope,
                occurred_at_utc=now_utc,
                raw_body=clean_text,
                normalized_text=clean_text,
                situation_id=sit_id,
                project_id=thread.project_id,
            )
            cand = CandidateAtomInput(
                atom_id=f"atom_mob_{uuid.uuid4().hex[:10]}",
                source_event_id=manual_evt.event_id,
                entity_slot_key=clean_slot,
                value=clean_text,
                valid_from_utc=now_utc,
                channel=thread.channel,
                speaker_label="OWNER_MANUAL_NOTE",
                project_id=thread.project_id,
                situation_id=sit_id,
                dek_scope=thread.dek_scope,
                atom_kind=AtomKind.MANUAL_NOTE,
                polarity=Polarity.AFFIRMED,
                epistemic_status=EpistemicStatus.AUTHORITATIVE,
                volatility_class=FactVolatility.DURABLE_CONTRACT,
                memory_tier=MemoryTier.HOT_ACTIVE,
                activation_score=1.0,
                evidence_quote_span=clean_text,
            )
            mut_res = mutate_slot_atoms(existing_active, cand)
            atom_repo.insert_atom(mut_res.inserted_atom, recorded_at_utc=now_utc)
            for edge in mut_res.emitted_edges:
                atom_repo.link_atom_relation(
                    edge.source_atom_id,
                    edge.target_atom_id,
                    edge.relation_kind,
                    now_utc=now_utc,
                )
            updated_cnt_rev = list(thread.cnt_rev_rows)
            if mut_res.cnt_rev_diff is not None:
                updated_cnt_rev = [
                    r for r in updated_cnt_rev if r.slot_label != mut_res.cnt_rev_diff.slot_label
                ]
                updated_cnt_rev.append(mut_res.cnt_rev_diff)
            thr_repo.upsert_thread(
                external_thread_id=thread.external_thread_id or f"ext:{thread.thread_id}",
                channel=thread.channel,
                dek_scope=thread.dek_scope,
                ui_zone=thread.ui_zone,
                workflow_state=thread.workflow_state,
                recipient_action=thread.recipient_action,
                urgency_tier=thread.urgency_tier,
                subject=thread.subject,
                project_id=thread.project_id,
                situation_id=sit_id,
                managerial_mode=thread.managerial_mode,
                ball_in_court=thread.ball_in_court,
                pre_t0_bucket=thread.pre_t0_bucket,
                is_bcc_recipient=thread.is_bcc_recipient,
                allow_one_tap_approve=thread.allow_one_tap_approve,
                sla_due_utc=thread.sla_due_utc,
                resurface_at_utc=thread.resurface_at_utc,
                desktop_staged_slot_utc=thread.desktop_staged_slot_utc,
                card_summary=thread.card_summary,
                precomputed_diff=thread.precomputed_diff,
                cnt_rev_rows=tuple(updated_cnt_rev),
                loss_aversion_banner=thread.loss_aversion_banner,
                overlay_meta={**thread.overlay_meta, "manual_resolved": True},
                thread_id=thread.thread_id,
                now_utc=now_utc,
            )
        staged, etag = await self.stage_draft_update(
            claims,
            raw_voice_gist=clean_text,
            if_match=if_match,
        )
        return (
            {
                "mode": "AUTHORITATIVE_MANUAL_NOTE",
                "slot_key": clean_slot,
                "draft": staged.model_dump(mode="json"),
                "etag": etag,
            },
            etag,
        )

    def _record_owner_action_in_session(
        self,
        session: Session,
        keys: UnlockedVaultKeys,
        *,
        thread: ThreadRecord,
        overlay: ThreadCardOverlayMeta | None = None,
        action_kind: OwnerActionKind,
        surface: str,
        card_kind: CardKind | None = None,
        snooze_preset: SnoozePreset | None = None,
        time_to_action_ms: int | None = None,
    ) -> None:
        """Best-effort encrypted telemetry capture inside an open vault write session (`PROC-C10`)."""
        try:
            ov = thread.overlay_meta or {}
            sender_h = (
                (overlay.sender_handle if overlay is not None else "")
                or str(ov.get("sender_handle") or "")
            )
            eff_ck = card_kind or classify_card_kind(
                ui_zone=thread.ui_zone,
                draft_eligible=bool(ov.get("draft_eligible", False)),
                sender_is_automated=bool(ov.get("sender_is_automated", False)),
                series_key=str(ov.get("series_key") or "") or None,
                risk_flags=tuple(str(r) for r in (ov.get("risk_flags") or ())),
            )
            now_utc = self._clock.now_utc()
            snapshot = {
                "ui_zone": thread.ui_zone.value,
                "workflow_state": thread.workflow_state.value,
                "recipient_action": thread.recipient_action.value,
                "urgency_tier": thread.urgency_tier.value,
                "relationship_tier": (
                    overlay.recipient_tier.value
                    if overlay is not None
                    else str(ov.get("recipient_tier") or RelationshipTier.UNSCREENED.value)
                ),
                "risk_flags": list(ov.get("risk_flags") or ()),
                "triage_tier": str(ov.get("triage_tier") or ""),
                "triage_reason": str(ov.get("triage_reason") or ""),
                "needs_owner": str(ov.get("needs_owner") or ""),
                "draft_eligible": bool(ov.get("draft_eligible", False)),
                "sender_is_automated": bool(ov.get("sender_is_automated", False)),
                "series_severity": int(ov.get("series_severity") or 0),
                "hour_utc": now_utc.hour,
                "weekday_utc": now_utc.weekday(),
            }
            OwnerActionEventRepo(session, self._cipher, keys, clock=self._clock).record_action(
                thread_id=thread.thread_id,
                action_kind=action_kind,
                card_kind=eff_ck,
                surface=surface,
                sender_handle=sender_h,
                series_key=str(ov.get("series_key") or "") or None,
                snooze_preset=snooze_preset,
                time_to_action_ms=time_to_action_ms,
                feature_snapshot=snapshot,
                occurred_at_utc=now_utc,
            )
        except Exception:
            pass

    async def record_navigation_event(
        self,
        claims: VerifiedCardTokenClaims,
        *,
        action_kind: OwnerActionKind,
        surface: str = "mobile",
        thread_id_override: str | None = None,
    ) -> None:
        """Record an explicit skip/open navigation signal without failing the caller."""
        tid_target = thread_id_override or claims.thread_id
        if not tid_target or tid_target == LIVE_QUEUE_HEAD_SENTINEL:
            return
        try:
            keys = self.resolve_keys(claims.tenant_id, claims.user_id)
            async with self.open_vault_session(claims.tenant_id, claims.user_id, write=True) as session:
                thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
                thread = thr_repo.get_thread_by_id(tid_target)
                if thread is not None:
                    self._record_owner_action_in_session(
                        session,
                        keys,
                        thread=thread,
                        overlay=self._overlays.get((claims.tenant_id, claims.user_id, tid_target)),
                        action_kind=action_kind,
                        surface=surface,
                    )
        except Exception:
            pass

    async def perform_card_action(
        self,
        claims: VerifiedCardTokenClaims,
        *,
        action: OwnerActionKind,
        snooze_preset: SnoozePreset | None = None,
        surface: str = "mobile",
        time_to_action_ms: int | None = None,
        utc_offset_minutes: int = 330,
    ) -> dict[str, Any]:
        """Unified alert & card action handler (`DONE`, `SNOOZE`, `NOT_NEEDED`, `THIS_NEEDED_ME`, `OPEN_SOURCE`)."""
        now_utc = self._clock.now_utc()
        keys = self.resolve_keys(claims.tenant_id, claims.user_id)
        if action == OwnerActionKind.SNOOZE and snooze_preset is None:
            raise InvalidHandoverPayloadError("snooze_preset is required for Snooze.")

        async with self.open_vault_session(claims.tenant_id, claims.user_id, write=True) as session:
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            cmt_repo = CommitmentAndOccasionRepo(session, self._cipher, keys, clock=self._clock)
            draft_repo = DraftAndChaseRepo(session, self._cipher, keys, clock=self._clock)
            thread = thr_repo.get_thread_by_id(claims.thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {claims.thread_id}")
            overlay = self._hydrate_overlay_from_thread_record(
                session,
                keys,
                claims.user_id,
                thread,
                self._overlays.get((claims.tenant_id, claims.user_id, claims.thread_id)),
            )

            if action == OwnerActionKind.OPEN_SOURCE:
                raw_evs = thr_repo.list_thread_events(thread.thread_id)
                body_blob = "\n".join(e.raw_body or e.normalized_text for e in raw_evs[-2:])
                source_url, source_label = extract_safe_source_url(
                    body_blob,
                    sender_handle=overlay.sender_handle or "",
                    external_thread_id=thread.external_thread_id,
                )
                self._record_owner_action_in_session(
                    session,
                    keys,
                    thread=thread,
                    overlay=overlay,
                    action_kind=OwnerActionKind.OPEN_SOURCE,
                    surface=surface,
                    time_to_action_ms=time_to_action_ms,
                )
                return {
                    "status": "OPEN_SOURCE",
                    "thread_id": thread.thread_id,
                    "source_url": source_url,
                    "source_label": source_label,
                }

            if action == OwnerActionKind.THIS_NEEDED_ME:
                _, reopen_why = evaluate_monotonic_reopen_promotion(
                    current_ui_zone=thread.ui_zone,
                    manual_this_needed_me=True,
                )
                sender_h = overlay.sender_handle or str(thread.overlay_meta.get("sender_handle") or "")
                draft_ok = is_draft_eligible_for_thread(
                    ui_zone=UiZone.ACTION_QUEUE,
                    recipient_action=RecipientAction.DECIDE_APPROVE,
                    to_handles=[sender_h] if sender_h else [],
                    sender_handle=sender_h,
                    channel=thread.channel,
                )
                upd_meta = {
                    **thread.overlay_meta,
                    "manual_reopened": True,
                    "reopened_from_zone": thread.ui_zone.value,
                    "reopen_reason": reopen_why or "MANUAL_THIS_NEEDED_ME",
                    "needs_owner": "YES",
                    "triage_tier": "TIER_1_NEEDS_YOU",
                    "draft_eligible": draft_ok,
                }
                for k_drop in ("manual_resolved", "cleared_by_owner", "snooze_preset", "snoozed_until_utc", "series_superseded_by"):
                    upd_meta.pop(k_drop, None)
                updated = thr_repo.upsert_thread(
                    external_thread_id=thread.external_thread_id or f"ext:{thread.thread_id}",
                    channel=thread.channel,
                    dek_scope=thread.dek_scope,
                    ui_zone=UiZone.ACTION_QUEUE,
                    workflow_state=ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS,
                    recipient_action=RecipientAction.DECIDE_APPROVE,
                    urgency_tier=UrgencyTier.HIGH,
                    subject=thread.subject,
                    project_id=thread.project_id,
                    situation_id=thread.situation_id,
                    managerial_mode=thread.managerial_mode,
                    ball_in_court=BallInCourt.USER,
                    pre_t0_bucket=thread.pre_t0_bucket,
                    is_bcc_recipient=thread.is_bcc_recipient,
                    allow_one_tap_approve=False,
                    sla_due_utc=thread.sla_due_utc,
                    resurface_at_utc=None,
                    desktop_staged_slot_utc=thread.desktop_staged_slot_utc,
                    card_summary=thread.card_summary,
                    precomputed_diff=thread.precomputed_diff,
                    cnt_rev_rows=thread.cnt_rev_rows,
                    loss_aversion_banner=thread.loss_aversion_banner,
                    overlay_meta=upd_meta,
                    thread_id=thread.thread_id,
                    now_utc=now_utc,
                )
                self._record_owner_action_in_session(
                    session,
                    keys,
                    thread=thread,
                    overlay=overlay,
                    action_kind=OwnerActionKind.THIS_NEEDED_ME,
                    surface=surface,
                    time_to_action_ms=time_to_action_ms,
                )
                return {
                    "status": "REOPENED",
                    "thread_id": updated.thread_id,
                    "ui_zone": updated.ui_zone.value,
                    "workflow_state": updated.workflow_state.value,
                    "reopen_reason": upd_meta["reopen_reason"],
                }

            if action == OwnerActionKind.SNOOZE:
                assert snooze_preset is not None
                resurface_utc = compute_snooze_resurface_utc(
                    now_utc,
                    snooze_preset,
                    utc_offset_minutes=utc_offset_minutes,
                )
                upd_meta = {
                    **thread.overlay_meta,
                    "snooze_preset": snooze_preset.value,
                    "snoozed_until_utc": format_utc_iso(resurface_utc),
                    "manual_resolved": True,
                    "needs_owner": "NO",
                    "triage_tier": "TIER_2_HANDLED_FOR_YOU",
                }
                updated = thr_repo.upsert_thread(
                    external_thread_id=thread.external_thread_id or f"ext:{thread.thread_id}",
                    channel=thread.channel,
                    dek_scope=thread.dek_scope,
                    ui_zone=UiZone.BRIEFING_WAITING,
                    workflow_state=ThreadWorkflowState.RESOLVED,
                    recipient_action=(
                        thread.recipient_action
                        if thread.overlay_meta.get("draft_eligible")
                        else RecipientAction.READ_KEEP_REF
                    ),
                    urgency_tier=thread.urgency_tier,
                    subject=thread.subject,
                    project_id=thread.project_id,
                    situation_id=thread.situation_id,
                    managerial_mode=thread.managerial_mode,
                    ball_in_court=BallInCourt.NONE,
                    pre_t0_bucket=thread.pre_t0_bucket,
                    is_bcc_recipient=thread.is_bcc_recipient,
                    allow_one_tap_approve=False,
                    sla_due_utc=thread.sla_due_utc,
                    resurface_at_utc=resurface_utc,
                    desktop_staged_slot_utc=thread.desktop_staged_slot_utc,
                    card_summary=thread.card_summary,
                    precomputed_diff=thread.precomputed_diff,
                    cnt_rev_rows=thread.cnt_rev_rows,
                    loss_aversion_banner=thread.loss_aversion_banner,
                    overlay_meta=upd_meta,
                    thread_id=thread.thread_id,
                    now_utc=now_utc,
                )
                self._record_owner_action_in_session(
                    session,
                    keys,
                    thread=thread,
                    overlay=overlay,
                    action_kind=OwnerActionKind.SNOOZE,
                    surface=surface,
                    snooze_preset=snooze_preset,
                    time_to_action_ms=time_to_action_ms,
                )
                session.flush()
                next_url_snz, rem_snz = self._resolve_next_unhandled_deck_url(
                    session,
                    thr_repo,
                    tenant_id=claims.tenant_id,
                    user_id=claims.user_id,
                    exclude_thread_id=thread.thread_id,
                    now_utc=now_utc,
                )
                return {
                    "status": "SNOOZED",
                    "thread_id": updated.thread_id,
                    "ui_zone": updated.ui_zone.value,
                    "workflow_state": updated.workflow_state.value,
                    "snooze_preset": snooze_preset.value,
                    "resurface_at_utc": format_utc_iso(resurface_utc),
                    "next_card_url": next_url_snz,
                    "remaining_deck_count": rem_snz,
                }

            if action == OwnerActionKind.NOT_NEEDED:
                cur_sev = int(thread.overlay_meta.get("series_severity") or 0)
                cur_sk = str(thread.overlay_meta.get("series_key") or "").strip()
                draft_repo.invalidate_if_external_sent(thread.thread_id, now_utc=now_utc)
                upd_meta = {
                    **thread.overlay_meta,
                    "cleared_by_owner": True,
                    "cleared_at_severity": cur_sev,
                    "manual_resolved": True,
                    "needs_owner": "NO",
                    "triage_tier": "TIER_2_HANDLED_FOR_YOU",
                    "triage_reason": "OWNER_NOT_NEEDED_HANDLED",
                    "draft_eligible": False,
                }
                for k_drop in ("snooze_preset", "snoozed_until_utc"):
                    upd_meta.pop(k_drop, None)
                updated = thr_repo.upsert_thread(
                    external_thread_id=thread.external_thread_id or f"ext:{thread.thread_id}",
                    channel=thread.channel,
                    dek_scope=thread.dek_scope,
                    ui_zone=UiZone.BRIEFING_WAITING,
                    workflow_state=ThreadWorkflowState.RESOLVED,
                    recipient_action=RecipientAction.READ_KEEP_REF,
                    urgency_tier=UrgencyTier.LOW,
                    subject=thread.subject,
                    project_id=thread.project_id,
                    situation_id=thread.situation_id,
                    managerial_mode=thread.managerial_mode,
                    ball_in_court=BallInCourt.NONE,
                    pre_t0_bucket=thread.pre_t0_bucket,
                    is_bcc_recipient=thread.is_bcc_recipient,
                    allow_one_tap_approve=False,
                    sla_due_utc=thread.sla_due_utc,
                    resurface_at_utc=None,
                    desktop_staged_slot_utc=thread.desktop_staged_slot_utc,
                    card_summary=thread.card_summary,
                    precomputed_diff=thread.precomputed_diff,
                    cnt_rev_rows=thread.cnt_rev_rows,
                    loss_aversion_banner=thread.loss_aversion_banner,
                    overlay_meta=upd_meta,
                    thread_id=thread.thread_id,
                    now_utc=now_utc,
                )
                folded_cnt = 0
                if cur_sk:
                    for sib in self._list_threads_by_zone_resilient(
                        session, thr_repo, keys, UiZone.ACTION_QUEUE
                    ):
                        if sib.thread_id == thread.thread_id:
                            continue
                        if str(sib.overlay_meta.get("series_key") or "").strip() != cur_sk:
                            continue
                        if int(sib.overlay_meta.get("series_severity") or 0) > cur_sev:
                            continue
                        draft_repo.invalidate_if_external_sent(sib.thread_id, now_utc=now_utc)
                        thr_repo.upsert_thread(
                            external_thread_id=sib.external_thread_id or f"ext:{sib.thread_id}",
                            channel=sib.channel,
                            dek_scope=sib.dek_scope,
                            ui_zone=UiZone.BRIEFING_WAITING,
                            workflow_state=ThreadWorkflowState.RESOLVED,
                            recipient_action=RecipientAction.READ_KEEP_REF,
                            urgency_tier=UrgencyTier.LOW,
                            subject=sib.subject,
                            project_id=sib.project_id,
                            situation_id=sib.situation_id,
                            managerial_mode=sib.managerial_mode,
                            ball_in_court=BallInCourt.NONE,
                            pre_t0_bucket=sib.pre_t0_bucket,
                            is_bcc_recipient=sib.is_bcc_recipient,
                            allow_one_tap_approve=False,
                            sla_due_utc=sib.sla_due_utc,
                            resurface_at_utc=None,
                            desktop_staged_slot_utc=sib.desktop_staged_slot_utc,
                            card_summary=sib.card_summary,
                            precomputed_diff=sib.precomputed_diff,
                            cnt_rev_rows=sib.cnt_rev_rows,
                            loss_aversion_banner=sib.loss_aversion_banner,
                            overlay_meta={
                                **sib.overlay_meta,
                                "series_superseded_by": thread.thread_id,
                                "cleared_by_owner": True,
                                "draft_eligible": False,
                                "needs_owner": "NO",
                                "triage_tier": "TIER_2_HANDLED_FOR_YOU",
                                "triage_reason": "SERIES_SUPERSEDED",
                            },
                            thread_id=sib.thread_id,
                            now_utc=now_utc,
                        )
                        folded_cnt += 1
                self._record_owner_action_in_session(
                    session,
                    keys,
                    thread=thread,
                    overlay=overlay,
                    action_kind=OwnerActionKind.NOT_NEEDED,
                    surface=surface,
                    time_to_action_ms=time_to_action_ms,
                )
                session.flush()
                next_url_nn, rem_nn = self._resolve_next_unhandled_deck_url(
                    session,
                    thr_repo,
                    tenant_id=claims.tenant_id,
                    user_id=claims.user_id,
                    exclude_thread_id=thread.thread_id,
                    now_utc=now_utc,
                )
                return {
                    "status": "NOT_NEEDED",
                    "thread_id": updated.thread_id,
                    "ui_zone": updated.ui_zone.value,
                    "workflow_state": updated.workflow_state.value,
                    "folded_count": folded_cnt,
                    "next_card_url": next_url_nn,
                    "remaining_deck_count": rem_nn,
                }

            # Default: DONE / MANUAL_RESOLVE
            fsm_res = advance_thread_workflow_state(
                thread.workflow_state,
                ThreadFsmSignal(trigger="MANUAL_RESOLVE", channel=thread.channel),
            )
            draft_repo.invalidate_if_external_sent(thread.thread_id, now_utc=now_utc)
            done_meta = {
                **thread.overlay_meta,
                "manual_resolved": True,
                "done_at_severity": int(thread.overlay_meta.get("series_severity") or 0),
                "needs_owner": "NO",
                "triage_tier": "TIER_2_HANDLED_FOR_YOU",
            }
            done_meta.pop("snooze_preset", None)
            done_meta.pop("snoozed_until_utc", None)
            done_action = (
                thread.recipient_action
                if thread.overlay_meta.get("draft_eligible")
                else RecipientAction.READ_KEEP_REF
            )
            updated = thr_repo.upsert_thread(
                external_thread_id=thread.external_thread_id or f"ext:{thread.thread_id}",
                channel=thread.channel,
                dek_scope=thread.dek_scope,
                ui_zone=fsm_res.ui_zone,
                workflow_state=fsm_res.next_state,
                recipient_action=done_action,
                urgency_tier=thread.urgency_tier,
                subject=thread.subject,
                project_id=thread.project_id,
                situation_id=thread.situation_id,
                managerial_mode=thread.managerial_mode,
                ball_in_court=BallInCourt.NONE,
                pre_t0_bucket=thread.pre_t0_bucket,
                is_bcc_recipient=thread.is_bcc_recipient,
                allow_one_tap_approve=False,
                sla_due_utc=thread.sla_due_utc,
                resurface_at_utc=None,
                desktop_staged_slot_utc=thread.desktop_staged_slot_utc,
                card_summary=thread.card_summary,
                precomputed_diff=thread.precomputed_diff,
                cnt_rev_rows=thread.cnt_rev_rows,
                loss_aversion_banner=thread.loss_aversion_banner,
                overlay_meta=done_meta,
                thread_id=thread.thread_id,
                now_utc=now_utc,
            )
            for cmt in cmt_repo.list_commitments_by_filter(thread_id=thread.thread_id):
                if cmt.status in {
                    CommitmentStatus.COMMITTED,
                    CommitmentStatus.REQUESTED,
                    CommitmentStatus.PARTIAL_OPEN,
                    CommitmentStatus.PENDING_BOOT_CONFIRM,
                }:
                    if cmt.direction == CommitmentDirection.OWED_BY_ME:
                        cmt_repo.upsert_commitment(
                            fulfill_commitment_cross_channel(
                                cmt, channel=ResolutionChannelTag.EMAIL
                            )
                        )
                    else:
                        cmt_repo.upsert_commitment(
                            cmt.model_copy(update={"status": CommitmentStatus.FULFILLED})
                        )
            self._record_owner_action_in_session(
                session,
                keys,
                thread=thread,
                overlay=overlay,
                action_kind=action,
                surface=surface,
                time_to_action_ms=time_to_action_ms,
            )
            session.flush()
            next_url_res, rem_res = self._resolve_next_unhandled_deck_url(
                session,
                thr_repo,
                tenant_id=claims.tenant_id,
                user_id=claims.user_id,
                exclude_thread_id=thread.thread_id,
                now_utc=now_utc,
            )
            return {
                "status": "RESOLVED",
                "thread_id": updated.thread_id,
                "ui_zone": updated.ui_zone.value,
                "workflow_state": updated.workflow_state.value,
                "next_card_url": next_url_res,
                "remaining_deck_count": rem_res,
            }

    async def resolve_mobile_thread(self, claims: VerifiedCardTokenClaims) -> dict[str, Any]:
        """Transition thread to `RESOLVED` (`MANUAL_RESOLVE`) & fulfill open commitments."""
        return await self.perform_card_action(
            claims,
            action=OwnerActionKind.DONE,
            surface="mobile",
        )

    async def reopen_mobile_thread(self, claims: VerifiedCardTokenClaims) -> dict[str, Any]:
        """Promote a swept or digest thread to Tier 1 `ACTION_QUEUE` ('This needed me')."""
        return await self.perform_card_action(
            claims,
            action=OwnerActionKind.THIS_NEEDED_ME,
            surface="mobile",
        )

    async def relook_thread(
        self,
        claims: VerifiedCardTokenClaims,
        *,
        surface: str = "mobile",
    ) -> dict[str, Any]:
        """`PROC-C13` / `PROC-U09`: sync uncapped Gmail thread, re-evaluate triage & log `RELOOK_TRIAGE`."""
        from mail_organizer_v1.contracts.ports import FullThreadHydrationPort

        now_utc = self._clock.now_utc()
        keys = self.resolve_keys(claims.tenant_id, claims.user_id)
        async with self.open_vault_session(claims.tenant_id, claims.user_id, write=True) as session:
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            thread = thr_repo.get_thread_by_id(claims.thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {claims.thread_id}")
            overlay = self._hydrate_overlay_from_thread_record(
                session,
                keys,
                claims.user_id,
                thread,
                self._overlays.get((claims.tenant_id, claims.user_id, claims.thread_id)),
            )
            self._record_owner_action_in_session(
                session,
                keys,
                thread=thread,
                overlay=overlay,
                action_kind=OwnerActionKind.RELOOK_TRIAGE,
                surface=surface,
            )

        self._overlays.pop((claims.tenant_id, claims.user_id, claims.thread_id), None)

        if self._thread_relooker is not None:
            res = await self._thread_relooker(claims.tenant_id, claims.user_id, claims.thread_id)
            self._overlays.pop((claims.tenant_id, claims.user_id, claims.thread_id), None)
            return {"action": OwnerActionKind.RELOOK_TRIAGE.value, **res}

        # Standalone fallback when `MobileCardSurfaceService` runs without `MailOrganizerApplication`
        synced_added = 0
        async with self.open_vault_session(claims.tenant_id, claims.user_id, write=True) as session:
            thr_repo = ThreadAndEventRepo(session, self._cipher, keys, clock=self._clock)
            c_repo = ContactAndIdentityRepo(session, self._cipher, keys, clock=self._clock)
            p_repo = VaultProfileAndConsentRepo(session, self._cipher, keys, clock=self._clock)
            thread = thr_repo.get_thread_by_id(claims.thread_id)
            if thread is None:
                raise KeyError(f"Unknown thread_id: {claims.thread_id}")
            self_set = p_repo.get_self_aliases()
            ext_tid = thread.external_thread_id or str(thread.overlay_meta.get("external_thread_id") or "")
            bounced_addrs: list[str] = []
            if (
                thread.channel == ChannelKind.EMAIL
                and self._mail_port is not None
                and isinstance(self._mail_port, FullThreadHydrationPort)
                and ext_tid
                and not ext_tid.startswith("ext:")
            ):
                full_envs = await self._mail_port.fetch_full_thread_envelopes(
                    claims.tenant_id, claims.user_id, ext_tid
                )
                for env_i in sorted(full_envs, key=lambda e: e.occurred_at_utc):
                    if is_delivery_bounce_notice(env_i.sender_handle, env_i.subject, env_i.body_text, env_i.headers_map):
                        for ba in extract_bounced_recipient_handles(env_i.body_text, env_i.headers_map):
                            if ba not in bounced_addrs:
                                bounced_addrs.append(ba)
                    if not thr_repo.exists_event_by_external_id(env_i.external_msg_id):
                        s_can = canonicalize_handle(env_i.sender_handle)
                        is_own = env_i.direction in {EventDirection.OUTBOUND, EventDirection.SMB_ECHO} or (
                            bool(s_can) and s_can in self_set
                        )
                        c_id: str | None = None
                        if s_can and s_can not in self_set and not is_delivery_bounce_notice(
                            env_i.sender_handle, env_i.subject, env_i.body_text, env_i.headers_map
                        ):
                            c_obj = c_repo.get_by_handle(s_can) or c_repo.upsert_contact(
                                handle=s_can,
                                display_name=env_i.sender_display_name or s_can,
                                relationship_tier=RelationshipTier.CLIENT,
                            )
                            c_id = c_obj.contact_id if c_obj is not None else None
                        thr_repo.append_event(
                            thread_id=thread.thread_id,
                            external_msg_id=env_i.external_msg_id,
                            root_claim_hash=hashlib.sha256(env_i.body_text.encode("utf-8")).hexdigest()[:32],
                            direction=EventDirection.OUTBOUND if is_own else EventDirection.INBOUND,
                            channel=env_i.channel,
                            dek_scope=thread.dek_scope,
                            occurred_at_utc=env_i.occurred_at_utc,
                            raw_body=env_i.body_text,
                            normalized_text=env_i.body_text,
                            project_id=thread.project_id,
                            situation_id=thread.situation_id,
                            sender_contact_id=c_id,
                        )
                        synced_added += 1
            evs = thr_repo.list_thread_events(thread.thread_id)
            non_b = [e for e in evs if not is_delivery_bounce_notice("", thread.subject, e.raw_body or e.normalized_text)]
            last_ev = (non_b[-1] if non_b else evs[-1]) if evs else None
            owner_last = bool(last_ev and last_ev.direction in {EventDirection.OUTBOUND, EventDirection.SMB_ECHO})
            sender_h = str(thread.overlay_meta.get("sender_handle") or "")
            if last_ev and last_ev.sender_contact_id:
                c_last = c_repo.get_by_id(last_ev.sender_contact_id)
                if c_last and canonicalize_handle(c_last.primary_handle) not in self_set:
                    sender_h = c_last.primary_handle
            pol = evaluate_triage_policy(
                subject=thread.subject,
                body_text=(last_ev.raw_body or last_ev.normalized_text) if last_ev else "",
                sender_handle=sender_h,
                contact_tier=RelationshipTier.CLIENT,
                channel=thread.channel,
                jev_action=RecipientAction.READ_KEEP_REF if owner_last else RecipientAction.ANSWER_QUESTION,
                jev_zone=UiZone.BRIEFING_WAITING if owner_last else UiZone.ACTION_QUEUE,
                owner_sent_last=owner_last,
                to_handles=tuple(str(x) for x in (thread.overlay_meta.get("to_handles") or ())),
            )
            ov_new = {
                **thread.overlay_meta,
                "sender_handle": sender_h or thread.overlay_meta.get("sender_handle") or "",
                "needs_owner": pol.needs_owner,
                "triage_tier": pol.tier_label,
                "triage_reason": pol.reason,
                "draft_eligible": pol.draft_eligible,
            }
            if bounced_addrs:
                ov_new["bounced_recipients"] = bounced_addrs
            for k_rm in ("series_superseded_by", "manual_resolved", "cleared_by_owner"):
                ov_new.pop(k_rm, None)
            updated = thr_repo.upsert_thread(
                external_thread_id=thread.external_thread_id or f"ext:{thread.thread_id}",
                channel=thread.channel,
                dek_scope=thread.dek_scope,
                ui_zone=pol.ui_zone,
                workflow_state=pol.workflow_state,
                recipient_action=pol.recipient_action,
                urgency_tier=pol.urgency_tier,
                subject=thread.subject,
                project_id=thread.project_id,
                situation_id=thread.situation_id,
                managerial_mode=thread.managerial_mode,
                ball_in_court=pol.ball_in_court,
                overlay_meta=ov_new,
                thread_id=thread.thread_id,
                now_utc=now_utc,
            )
            return {
                "action": OwnerActionKind.RELOOK_TRIAGE.value,
                "thread_id": updated.thread_id,
                "synced_messages_added": synced_added,
                "total_events": len(evs),
                "bounced_recipients": bounced_addrs,
                "ui_zone": updated.ui_zone.value,
                "workflow_state": updated.workflow_state.value,
                "triage_reason": pol.reason,
                "draft_staged": False,
            }

    async def get_mobile_attachment_preview(
        self,
        claims: VerifiedCardTokenClaims,
        vault_file_id: str,
    ) -> tuple[bytes, str, str]:
        """Decrypt Page-1 PNG crop or raw attachment bytes for `/mail/triage/{card_token}/attachment/{vault_file_id}`."""
        keys = self.resolve_keys(claims.tenant_id, claims.user_id)
        async with self.open_vault_session(
            claims.tenant_id, claims.user_id, write=False
        ) as session:
            att_repo = AttachmentAndExtLinkRepo(session, self._cipher, keys, clock=self._clock)
            meta = att_repo.get_attachment(vault_file_id)
            if meta is None:
                raise KeyError(f"Unknown vault_file_id: {vault_file_id}")
            if meta.visual_crop_png_bytes:
                return meta.visual_crop_png_bytes, "image/png", meta.filename
            raw_blob = att_repo.get_attachment_blob(vault_file_id)
            if raw_blob is not None:
                return raw_blob, meta.mime_type or "application/octet-stream", meta.filename
            summary_bytes = (meta.extracted_summary or meta.filename).encode("utf-8")
            return summary_bytes, "text/plain; charset=utf-8", meta.filename


# ============================================================================
# Request Parsing, CSRF Validation & FastAPI Router Factory
# ============================================================================


async def _parse_json_or_form_body(request: Request) -> dict[str, Any]:
    content_type = (request.headers.get("content-type") or "").lower()
    raw_bytes = await request.body()
    if not raw_bytes:
        return {}
    if "application/json" in content_type or raw_bytes.lstrip().startswith(b"{"):
        parsed = json.loads(raw_bytes.decode("utf-8"))
        return dict(parsed) if isinstance(parsed, dict) else {}

    qs = parse_qs(raw_bytes.decode("utf-8"), keep_blank_values=True)
    flat: dict[str, Any] = {}
    for k, vals in qs.items():
        flat[k] = vals[0] if len(vals) == 1 else vals
    return flat


def _enforce_csrf_if_cookie_present(request: Request, body_data: Mapping[str, Any]) -> None:
    cookie_token = request.cookies.get("csrf_token")
    if not cookie_token:
        return
    submitted = request.headers.get("X-CSRF-Token") or str(body_data.get("csrf_token") or "")
    if not verify_csrf_token(request, submitted_token=submitted, cookie_token=cookie_token):
        raise MissingApprovalSignatureError("Invalid or missing CSRF double-submit token.")


def _error_json_response(exc: MailOrganizerError) -> JSONResponse:
    status_code = exc.http_status or 400
    return JSONResponse(status_code=status_code, content=exc.to_error_payload())


def _coerce_bool(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        return val.strip().lower() in {"1", "true", "yes", "on"}
    return bool(val)


def _prefers_browser_html_redirect(request: Request) -> bool:
    """Return True when a browser submits a native HTML `<form>` expecting HTML (`303`), never API/fetch JSON."""
    accept = (request.headers.get("accept") or "").lower()
    ctype = (request.headers.get("content-type") or "").lower()
    if "application/json" in accept or "application/json" in ctype:
        return False
    if (request.headers.get("x-requested-with") or "").lower() == "fetch":
        return False
    return "text/html" in accept


def _card_prg_redirect(
    card_token: str,
    *,
    flash: str | None = None,
    err_code: str | None = None,
    err_msg: str | None = None,
    target_url: str | None = None,
) -> RedirectResponse:
    dest = target_url or f"/mail/triage/{card_token}"
    sep = "&" if "?" in dest else "?"
    if flash:
        dest = f"{dest}{sep}flash={quote(flash)}"
    elif err_code:
        dest = f"{dest}{sep}err_code={quote(err_code)}&err_msg={quote(err_msg or err_code)}"
    return RedirectResponse(url=dest, status_code=303)


def _error_or_redirect_response(
    request: Request,
    card_token: str,
    exc: MailOrganizerError,
) -> Response:
    if _prefers_browser_html_redirect(request):
        return _card_prg_redirect(
            card_token,
            err_code=exc.error_code,
            err_msg=str(exc),
        )
    return _error_json_response(exc)


def create_mobile_card_router(
    service: MobileCardSurfaceService | None = None,
) -> APIRouter:
    """Create the `PROC-U02` FastAPI `APIRouter` for `/mail/triage/{card_token}*`."""
    svc = service if service is not None else MobileCardSurfaceService()
    templates = build_mail_organizer_templates()
    router = APIRouter(tags=["mail_mobile_card"])
    router.state_service = svc  # type: ignore[attr-defined]

    @router.get("/mail/manifest.webmanifest")
    async def get_resq_web_app_manifest() -> Response:
        """Serve standalone PWA manifest so Add-to-Home-Screen launches without mobile browser bottom bars."""
        manifest_payload = {
            "name": "Mail Organizer ResQ",
            "short_name": "ResQ",
            "display": "standalone",
            "orientation": "any",
            "start_url": "/mail/",
            "scope": "/mail/",
            "background_color": "#0b0f17",
            "theme_color": "#2563eb",
            "icons": [
                {
                    "src": "/mail/resq-icon.svg",
                    "sizes": "any",
                    "type": "image/svg+xml",
                    "purpose": "any maskable",
                }
            ],
        }
        return Response(
            content=json.dumps(manifest_payload),
            media_type="application/manifest+json",
            headers={"Cache-Control": "public, max-age=3600"},
        )

    @router.get("/mail/resq-icon.svg")
    async def get_resq_pwa_icon() -> Response:
        """Serve zero-dependency vector app icon for standalone PWA installation."""
        svg_xml = (
            '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 128 128">'
            '<rect width="128" height="128" rx="28" fill="#2563eb"/>'
            '<path d="M28 42h72v44H28z" fill="none" stroke="#fff" stroke-width="8" stroke-linejoin="round"/>'
            '<path d="M28 44l36 26 36-26" fill="none" stroke="#fff" stroke-width="8" stroke-linecap="round" stroke-linejoin="round"/>'
            "</svg>"
        )
        return Response(
            content=svg_xml,
            media_type="image/svg+xml",
            headers={"Cache-Control": "public, max-age=86400"},
        )

    @router.get("/mail/triage/{card_token}", response_class=HTMLResponse)
    async def get_mobile_triage_card(card_token: str, request: Request) -> Response:
        accept_low = (request.headers.get("accept") or "").lower()
        wants_json = "application/json" in accept_low
        browser_html_open = ("text/html" in accept_low) and not wants_json
        try:
            claims = svc.verify_token(card_token)
            if claims.thread_id == LIVE_QUEUE_HEAD_SENTINEL:
                q_summary = await svc.resolve_queue_head_or_staged_summary(
                    tenant_id=claims.tenant_id,
                    user_id=claims.user_id,
                )
                if q_summary["lead_active_url"] is not None:
                    return RedirectResponse(
                        url=str(q_summary["lead_active_url"]),
                        status_code=303,
                    )
                if wants_json:
                    return JSONResponse(status_code=200, content=q_summary)
                return templates.TemplateResponse(
                    request,
                    "mobile_card.html",
                    context={
                        "queue_clear_view": True,
                        "subject": "All Caught Up",
                        "whatsapp_chat_url": build_whatsapp_chat_deep_link(),
                        "whatsapp_refresh_url": build_whatsapp_refresh_deep_link(),
                        **q_summary,
                    },
                    status_code=200,
                    headers={"Permissions-Policy": VOICE_SURFACE_PERMISSIONS_POLICY_STR},
                )
            state = await svc.render_card_state(
                claims,
                skip_blocking_synthesis=browser_html_open,
                include_deck_context=not wants_json,
            )
            nav_action = (request.query_params.get("nav") or "").strip().lower()
            from_tid = (request.query_params.get("from_tid") or "").strip()
            if nav_action == "skip" and from_tid:
                await svc.record_navigation_event(
                    claims,
                    action_kind=OwnerActionKind.SKIPPED,
                    surface="mobile",
                    thread_id_override=from_tid,
                )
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
            return _error_json_response(exc)
        except KeyError as exc:
            return JSONResponse(
                status_code=404,
                content={"error_code": "THREAD_NOT_FOUND", "message": str(exc)},
            )

        csrf_tok = request.cookies.get("csrf_token") or generate_csrf_token()
        etag = str(state["etag"])

        if wants_json:
            resp = JSONResponse(
                status_code=200,
                content={
                    "card": state["card"].model_dump(mode="json"),
                    "etag": etag,
                    "has_amount_mismatch_hold": state["has_amount_mismatch_hold"],
                    "missing_promised_attachment": state["missing_promised_attachment"],
                    "superseded_by_external_send": state["superseded_by_external_send"],
                    "reverify_resolved_slots": list(state["reverify_resolved_slots"]),
                },
                headers={"ETag": etag},
            )
            resp.set_cookie("csrf_token", csrf_tok, httponly=False, samesite="lax")
            return resp

        vocal_brief_url = ""
        try:
            from mail_organizer_v1.surfaces.vocal_brief_surface import (
                generate_vocal_brief_token,
                register_short_vocal_ticket,
            )

            now_utc = svc.clock.now_utc()
            v_jwt = generate_vocal_brief_token(
                tenant_id=claims.tenant_id,
                user_id=claims.user_id,
                now_utc=now_utc,
                secret_key=svc._jwt_secret,
            )
            v_short = register_short_vocal_ticket(v_jwt, now_utc=now_utc)
            vocal_brief_url = f"/mail/voice-brief/{v_short}"
        except Exception:
            vocal_brief_url = ""

        html_resp: Response = templates.TemplateResponse(
            request,
            "mobile_card.html",
            context={
                **state,
                "card_token": card_token,
                "csrf_token": csrf_tok,
                "vocal_brief_url": vocal_brief_url,
                "flash_code": (request.query_params.get("flash") or "").strip(),
                "error_code": (request.query_params.get("err_code") or "").strip(),
                "error_message": (request.query_params.get("err_msg") or "").strip(),
            },
            headers={
                "ETag": etag,
                "Permissions-Policy": VOICE_SURFACE_PERMISSIONS_POLICY_STR,
            },
        )
        html_resp.set_cookie("csrf_token", csrf_tok, httponly=False, samesite="lax")
        return html_resp

    @router.post("/mail/triage/{card_token}/synthesize")
    async def post_synthesize_mobile_card(card_token: str, request: Request) -> Response:
        try:
            claims = svc.verify_token(card_token)
            payload = await _parse_json_or_form_body(request)
            _enforce_csrf_if_cookie_present(request, payload)
            synthesized = False
            if svc.on_demand_synthesizer is not None:
                try:
                    synthesized = bool(
                        await svc.on_demand_synthesizer(
                            claims.tenant_id, claims.user_id, claims.thread_id
                        )
                    )
                except Exception:
                    synthesized = False
            state = await svc.render_card_state(claims, skip_blocking_synthesis=True)
            cur_draft = state["card"].staged_draft
            if state.get("card_kind") == "REPLY" and (
                (
                    cur_draft is not None
                    and cur_draft.status == DraftStatus.DRAFT_GENERATION_FAILED
                )
                or (
                    cur_draft is None
                    and not state["card"].one_tap_staff_asks
                    and state["card"].workflow_state
                    != ThreadWorkflowState.AWAITING_INTERNAL_INPUT
                )
            ):
                try:
                    staged_dr, _ = await svc.stage_draft_update(claims, raw_voice_gist="")
                    synthesized = staged_dr.status != DraftStatus.DRAFT_GENERATION_FAILED
                    if not synthesized:
                        await svc.mark_auto_heal_attempted(claims, staged_dr.draft_version)
                except Exception:
                    await svc.mark_auto_heal_attempted(
                        claims,
                        cur_draft.draft_version if cur_draft is not None else 0,
                    )
                state = await svc.render_card_state(claims, skip_blocking_synthesis=True)
            elif state.get("card_kind") != "REPLY" and not synthesized:
                await svc.mark_auto_heal_attempted(
                    claims,
                    cur_draft.draft_version if cur_draft is not None else 0,
                )
                state = await svc.render_card_state(claims, skip_blocking_synthesis=True)
            etag = str(state["etag"])
            if _prefers_browser_html_redirect(request):
                return _card_prg_redirect(card_token, flash="SYNTHESIS_COMPLETE")
            return JSONResponse(
                status_code=200,
                content={
                    "status": "SYNTHESIZED" if synthesized else "NOOP",
                    "synthesized": synthesized,
                    "workflow_state": state["card"].workflow_state.value,
                    "etag": etag,
                },
                headers={"ETag": etag},
            )
        except MailOrganizerError as exc:
            return _error_or_redirect_response(request, card_token, exc)

    @router.post("/mail/triage/{card_token}/voice-dictate")
    async def post_voice_dictate_mobile_draft(card_token: str, request: Request) -> Response:
        try:
            claims = svc.verify_token(card_token)
            payload = await _parse_json_or_form_body(request)
            _enforce_csrf_if_cookie_present(request, payload)

            audio_buf: bytearray | None = None
            raw_b64 = payload.get("audio_base64")
            if isinstance(raw_b64, str) and raw_b64.strip():
                b64_clean = raw_b64.strip()
                if "," in b64_clean and b64_clean.lower().startswith("data:"):
                    b64_clean = b64_clean.split(",", 1)[1]
                audio_buf = bytearray(base64.b64decode(b64_clean.encode("ascii")))

            raw_existing = payload.get("existing_dictation")
            existing_lines: Sequence[str] | str | None
            if isinstance(raw_existing, list):
                existing_lines = [str(x) for x in raw_existing]
            elif isinstance(raw_existing, str):
                existing_lines = raw_existing
            else:
                existing_lines = None

            result = await svc.apply_live_voice_dictation(
                claims,
                audio_bytes=audio_buf,
                mime_type=str(payload.get("mime_type") or "audio/webm"),
                spoken_text_override=(
                    str(payload["spoken_text_override"])
                    if payload.get("spoken_text_override") is not None
                    else None
                ),
                existing_dictation=existing_lines,
                reply_all=(
                    _coerce_bool(payload["reply_all"])
                    if "reply_all" in payload
                    and payload["reply_all"] is not None
                    and str(payload["reply_all"]).strip() != ""
                    else None
                ),
                if_match=request.headers.get("If-Match"),
            )
            if _prefers_browser_html_redirect(request):
                return _card_prg_redirect(
                    card_token, flash=f"VOICE_{result['applied_command']}"
                )
            return JSONResponse(
                status_code=200,
                content=result,
                headers={"ETag": str(result["etag"])},
            )
        except MailOrganizerError as exc:
            return _error_or_redirect_response(request, card_token, exc)
        except ValueError as exc:
            if _prefers_browser_html_redirect(request):
                return _card_prg_redirect(
                    card_token, err_code="VALIDATION_ERROR", err_msg=str(exc)
                )
            return JSONResponse(
                status_code=422,
                content={"error_code": "VALIDATION_ERROR", "http_status": 422, "message": str(exc)},
            )

    @router.post("/mail/triage/{card_token}/stage")
    async def post_stage_mobile_draft(card_token: str, request: Request) -> Response:
        try:
            claims = svc.verify_token(card_token)
            payload = await _parse_json_or_form_body(request)
            _enforce_csrf_if_cookie_present(request, payload)

            raw_pills = payload.get("pills")
            parsed_pills = (
                tuple(VoiceGistPill.model_validate(p) for p in raw_pills)
                if isinstance(raw_pills, list)
                else None
            )
            raw_to = payload.get("to_handles")
            to_seq = (
                tuple(str(h) for h in raw_to)
                if isinstance(raw_to, list)
                else ((str(h).strip() for h in str(raw_to).split(",") if str(h).strip()) if isinstance(raw_to, str) and raw_to.strip() else None)
            )
            eff_to = tuple(to_seq) if to_seq is not None else None
            raw_cc = payload.get("cc_handles")
            cc_seq: tuple[str, ...] | None
            if isinstance(raw_cc, list):
                cc_seq = tuple(str(h) for h in raw_cc if str(h).strip())
            elif isinstance(raw_cc, str):
                cc_seq = tuple(str(h).strip() for h in raw_cc.split(",") if str(h).strip())
            else:
                cc_seq = None
            raw_att = payload.get("attached_vault_ids")
            att_seq: tuple[str, ...] | None
            if isinstance(raw_att, list):
                att_seq = tuple(str(a) for a in raw_att if str(a).strip())
            elif isinstance(raw_att, str):
                att_seq = tuple(a.strip() for a in raw_att.split(",") if a.strip())
            else:
                att_seq = None
            exp_ver_raw = payload.get("expected_draft_version")
            exp_ver = int(exp_ver_raw) if exp_ver_raw is not None and str(exp_ver_raw) != "" else None
            reply_all_opt: bool | None = (
                _coerce_bool(payload["reply_all"])
                if "reply_all" in payload
                and payload["reply_all"] is not None
                and str(payload["reply_all"]).strip() != ""
                else None
            )
            rem_rcpt = (
                str(payload["remove_recipient_handle"]).strip()
                if payload.get("remove_recipient_handle")
                and str(payload["remove_recipient_handle"]).strip()
                else None
            )
            rcpt_only = _coerce_bool(payload.get("recipient_only_update", False))

            staged, etag = await svc.stage_draft_update(
                claims,
                raw_voice_gist=str(payload.get("raw_voice_gist") or ""),
                pills=parsed_pills,
                to_handles=eff_to,
                cc_handles=cc_seq,
                reply_all=reply_all_opt,
                remove_recipient_handle=rem_rcpt,
                recipient_only_update=rcpt_only,
                attached_vault_ids=att_seq,
                expected_draft_version=exp_ver,
                if_match=request.headers.get("If-Match"),
            )
            if _prefers_browser_html_redirect(request):
                return _card_prg_redirect(card_token, flash="DRAFT_STAGED")
            return JSONResponse(
                status_code=200,
                content={"draft": staged.model_dump(mode="json"), "etag": etag},
                headers={"ETag": etag},
            )
        except MailOrganizerError as exc:
            return _error_or_redirect_response(request, card_token, exc)

    @router.post("/mail/triage/{card_token}/approve")
    async def post_approve_mobile_draft(card_token: str, request: Request) -> Response:
        try:
            claims = svc.verify_token(card_token)
            payload = await _parse_json_or_form_body(request)
            _enforce_csrf_if_cookie_present(request, payload)

            draft_id = str(payload.get("draft_id") or "").strip()
            exp_ver = int(payload.get("expected_draft_version", 0))
            disp_raw = str(
                payload.get("dispatch_mode") or DraftDispatchMode.SEND_30S_UNDO.value
            ).strip()
            dispatch_mode = DraftDispatchMode(disp_raw)

            link_act_raw = str(
                payload.get("unshared_link_action")
                or UnsharedLinkAction.BLOCK_AWAITING_CHOICE.value
            ).strip()
            link_action = UnsharedLinkAction(link_act_raw)

            if_match = request.headers.get("If-Match") or (
                str(payload["etag"]) if "etag" in payload and str(payload["etag"]).strip() else None
            )

            outcome, etag = await svc.approve_draft(
                claims,
                draft_id=draft_id,
                expected_draft_version=exp_ver,
                dispatch_mode=dispatch_mode,
                unshared_link_action=link_action,
                exclude_unshared_links=_coerce_bool(
                    payload.get("exclude_unshared_links", False)
                ),
                reply_all=_coerce_bool(payload.get("reply_all", False)),
                acknowledge_amount_mismatch=_coerce_bool(
                    payload.get("acknowledge_amount_mismatch", False)
                ),
                acknowledge_mixed_domain=_coerce_bool(
                    payload.get("acknowledge_mixed_domain", False)
                ),
                edited_owner_body=(
                    str(payload["edited_owner_body"])
                    if "edited_owner_body" in payload and payload["edited_owner_body"] is not None
                    else None
                ),
                if_match=if_match,
            )
            status_code = int(outcome.get("http_status", 200))
            if _prefers_browser_html_redirect(request):
                if status_code >= 400:
                    return _card_prg_redirect(
                        card_token,
                        err_code=str(outcome.get("error_code", "APPROVAL_BLOCKED")),
                        err_msg=str(outcome.get("message", "")),
                    )
                return _card_prg_redirect(
                    card_token,
                    flash=str(outcome.get("status", "APPROVED")),
                )
            return JSONResponse(
                status_code=status_code,
                content=outcome,
                headers={"ETag": etag},
            )
        except MailOrganizerError as exc:
            return _error_or_redirect_response(request, card_token, exc)
        except ValueError as exc:
            if _prefers_browser_html_redirect(request):
                return _card_prg_redirect(
                    card_token, err_code="VALIDATION_ERROR", err_msg=str(exc)
                )
            return JSONResponse(
                status_code=422,
                content={"error_code": "VALIDATION_ERROR", "http_status": 422, "message": str(exc)},
            )

    @router.post("/mail/triage/{card_token}/undo")
    async def post_undo_mobile_draft(card_token: str, request: Request) -> Response:
        try:
            claims = svc.verify_token(card_token)
            payload = await _parse_json_or_form_body(request)
            _enforce_csrf_if_cookie_present(request, payload)

            draft_id = (
                str(payload["draft_id"]).strip()
                if "draft_id" in payload and str(payload["draft_id"]).strip()
                else None
            )
            exp_ver_raw = payload.get("expected_draft_version")
            exp_ver = int(exp_ver_raw) if exp_ver_raw is not None and str(exp_ver_raw) != "" else None

            reverted, etag = await svc.undo_draft_send(
                claims,
                draft_id=draft_id,
                expected_draft_version=exp_ver,
            )
            if _prefers_browser_html_redirect(request):
                return _card_prg_redirect(card_token, flash="UNDO_SUCCEEDED")
            return JSONResponse(
                status_code=200,
                content={
                    "status": reverted.status.value,
                    "draft": reverted.model_dump(mode="json"),
                    "etag": etag,
                },
                headers={"ETag": etag},
            )
        except MailOrganizerError as exc:
            return _error_or_redirect_response(request, card_token, exc)

    @router.post("/mail/triage/{card_token}/one-tap-ask")
    async def post_one_tap_staff_ask(card_token: str, request: Request) -> Response:
        try:
            claims = svc.verify_token(card_token)
            payload = await _parse_json_or_form_body(request)
            _enforce_csrf_if_cookie_present(request, payload)

            raw_ids = payload.get("chase_ids")
            chase_ids = (
                tuple(str(cid) for cid in raw_ids)
                if isinstance(raw_ids, list)
                else None
            )
            result = await svc.dispatch_one_tap_asks(claims, chase_ids=chase_ids)
            if _prefers_browser_html_redirect(request):
                return _card_prg_redirect(card_token, flash="STAFF_ASK_DISPATCHED")
            return JSONResponse(status_code=200, content=result)
        except MailOrganizerError as exc:
            return _error_or_redirect_response(request, card_token, exc)

    @router.post("/mail/triage/{card_token}/stage-desktop")
    async def post_stage_mobile_for_desktop(card_token: str, request: Request) -> Response:
        try:
            claims = svc.verify_token(card_token)
            payload = await _parse_json_or_form_body(request)
            _enforce_csrf_if_cookie_present(request, payload)
            result = await svc.stage_thread_for_desktop(claims)
            if _prefers_browser_html_redirect(request):
                nxt = str(payload.get("next_card_url") or "").strip() or None
                return _card_prg_redirect(
                    card_token,
                    flash="DESKTOP_SLOT_STAGED",
                    target_url=nxt,
                )
            return JSONResponse(
                status_code=200,
                content=result,
                headers={"ETag": str(result["etag"])},
            )
        except MailOrganizerError as exc:
            return _error_or_redirect_response(request, card_token, exc)

    @router.post("/mail/triage/{card_token}/holding-reply")
    async def post_stage_holding_reply(card_token: str, request: Request) -> Response:
        try:
            claims = svc.verify_token(card_token)
            payload = await _parse_json_or_form_body(request)
            _enforce_csrf_if_cookie_present(request, payload)
            staged, etag = await svc.stage_holding_reply(claims)
            if _prefers_browser_html_redirect(request):
                return _card_prg_redirect(card_token, flash="HOLDING_REPLY_STAGED")
            return JSONResponse(
                status_code=200,
                content={
                    "status": "HOLDING_REPLY_STAGED",
                    "draft": staged.model_dump(mode="json"),
                    "etag": etag,
                },
                headers={"ETag": etag},
            )
        except MailOrganizerError as exc:
            return _error_or_redirect_response(request, card_token, exc)

    @router.post("/mail/triage/{card_token}/revocations")
    async def post_update_mobile_revocations(card_token: str, request: Request) -> Response:
        try:
            claims = svc.verify_token(card_token)
            payload = await _parse_json_or_form_body(request)
            _enforce_csrf_if_cookie_present(request, payload)
            raw_keep = payload.get("keep_commitment_ids")
            if isinstance(raw_keep, list):
                keep_set = frozenset(str(x) for x in raw_keep if str(x).strip())
            elif isinstance(raw_keep, str) and raw_keep.strip():
                keep_set = frozenset(x.strip() for x in raw_keep.split(",") if x.strip())
            else:
                keep_set = frozenset()
            result = await svc.update_mobile_revocations(claims, keep_ids=keep_set)
            if _prefers_browser_html_redirect(request):
                return _card_prg_redirect(card_token, flash="REVOCATIONS_UPDATED")
            return JSONResponse(status_code=200, content=result)
        except MailOrganizerError as exc:
            return _error_or_redirect_response(request, card_token, exc)

    @router.post("/mail/triage/{card_token}/relook-or-inject")
    async def post_relook_or_inject_mobile_clue(card_token: str, request: Request) -> Response:
        try:
            claims = svc.verify_token(card_token)
            payload = await _parse_json_or_form_body(request)
            _enforce_csrf_if_cookie_present(request, payload)
            result, etag = await svc.relook_or_inject_mobile_clue(
                claims,
                mode=str(payload.get("mode") or "AUTHORITATIVE_MANUAL_NOTE"),
                query_or_note=str(payload.get("query_or_note") or ""),
                entity_slot_key=str(payload.get("entity_slot_key") or "manual_context_note"),
                if_match=request.headers.get("If-Match"),
            )
            if _prefers_browser_html_redirect(request):
                return _card_prg_redirect(card_token, flash="CLUE_INJECTED")
            return JSONResponse(
                status_code=200,
                content=result,
                headers={"ETag": etag},
            )
        except MailOrganizerError as exc:
            return _error_or_redirect_response(request, card_token, exc)
        except ValueError as exc:
            if _prefers_browser_html_redirect(request):
                return _card_prg_redirect(
                    card_token, err_code="VALIDATION_ERROR", err_msg=str(exc)
                )
            return JSONResponse(
                status_code=422,
                content={"error_code": "VALIDATION_ERROR", "http_status": 422, "message": str(exc)},
            )

    @router.post("/mail/triage/{card_token}/resolve")
    @router.post("/mail/triage/{card_token}/done")
    async def post_resolve_mobile_thread(card_token: str, request: Request) -> Response:
        try:
            claims = svc.verify_token(card_token)
            payload = await _parse_json_or_form_body(request)
            _enforce_csrf_if_cookie_present(request, payload)
            result = await svc.perform_card_action(
                claims,
                action=OwnerActionKind.DONE,
                surface="mobile",
            )
            if _prefers_browser_html_redirect(request):
                nxt = str(payload.get("next_card_url") or result.get("next_card_url") or "").strip() or None
                return _card_prg_redirect(
                    card_token,
                    flash="THREAD_RESOLVED",
                    target_url=nxt,
                )
            return JSONResponse(status_code=200, content=result)
        except MailOrganizerError as exc:
            return _error_or_redirect_response(request, card_token, exc)

    @router.post("/mail/triage/{card_token}/snooze")
    async def post_snooze_mobile_thread(card_token: str, request: Request) -> Response:
        try:
            claims = svc.verify_token(card_token)
            payload = await _parse_json_or_form_body(request)
            _enforce_csrf_if_cookie_present(request, payload)
            raw_preset = str(payload.get("preset") or payload.get("snooze_preset") or SnoozePreset.TOMORROW_0900.value).strip().upper()
            preset = SnoozePreset(raw_preset)
            result = await svc.perform_card_action(
                claims,
                action=OwnerActionKind.SNOOZE,
                snooze_preset=preset,
                surface="mobile",
            )
            if _prefers_browser_html_redirect(request):
                nxt = str(payload.get("next_card_url") or result.get("next_card_url") or "").strip() or None
                return _card_prg_redirect(
                    card_token,
                    flash="THREAD_SNOOZED",
                    target_url=nxt,
                )
            return JSONResponse(status_code=200, content=result)
        except MailOrganizerError as exc:
            return _error_or_redirect_response(request, card_token, exc)
        except ValueError as exc:
            return JSONResponse(
                status_code=422,
                content={"error_code": "VALIDATION_ERROR", "http_status": 422, "message": str(exc)},
            )

    @router.post("/mail/triage/{card_token}/not-needed")
    async def post_not_needed_mobile_thread(card_token: str, request: Request) -> Response:
        try:
            claims = svc.verify_token(card_token)
            payload = await _parse_json_or_form_body(request)
            _enforce_csrf_if_cookie_present(request, payload)
            result = await svc.perform_card_action(
                claims,
                action=OwnerActionKind.NOT_NEEDED,
                surface="mobile",
            )
            if _prefers_browser_html_redirect(request):
                nxt = str(payload.get("next_card_url") or result.get("next_card_url") or "").strip() or None
                return _card_prg_redirect(
                    card_token,
                    flash="THREAD_CLEARED_HANDLED",
                    target_url=nxt,
                )
            return JSONResponse(status_code=200, content=result)
        except MailOrganizerError as exc:
            return _error_or_redirect_response(request, card_token, exc)

    @router.post("/mail/triage/{card_token}/open-source")
    async def post_open_source_mobile_thread(card_token: str, request: Request) -> Response:
        try:
            claims = svc.verify_token(card_token)
            payload = await _parse_json_or_form_body(request)
            _enforce_csrf_if_cookie_present(request, payload)
            result = await svc.perform_card_action(
                claims,
                action=OwnerActionKind.OPEN_SOURCE,
                surface="mobile",
            )
            if _prefers_browser_html_redirect(request):
                return RedirectResponse(url=str(result["source_url"]), status_code=303)
            return JSONResponse(status_code=200, content=result)
        except MailOrganizerError as exc:
            return _error_or_redirect_response(request, card_token, exc)

    @router.post("/mail/triage/{card_token}/reopen")
    async def post_reopen_mobile_thread(card_token: str, request: Request) -> Response:
        """Promote a swept or digest thread to Tier 1 `ACTION_QUEUE` ('This needed me')."""
        try:
            claims = svc.verify_token(card_token)
            payload = await _parse_json_or_form_body(request)
            _enforce_csrf_if_cookie_present(request, payload)
            result = await svc.reopen_mobile_thread(claims)
            if _prefers_browser_html_redirect(request):
                return _card_prg_redirect(
                    card_token,
                    flash="THREAD_REOPENED",
                )
            return JSONResponse(status_code=200, content=result)
        except MailOrganizerError as exc:
            return _error_or_redirect_response(request, card_token, exc)

    @router.post("/mail/triage/{card_token}/relook")
    async def post_relook_mobile_thread(card_token: str, request: Request) -> Response:
        """`PROC-U09`: sync uncapped Gmail thread & re-run unified triage + synthesis inside the card deck."""
        try:
            claims = svc.verify_token(card_token)
            payload = await _parse_json_or_form_body(request)
            _enforce_csrf_if_cookie_present(request, payload)
            result = await svc.relook_thread(claims, surface="mobile")
            if _prefers_browser_html_redirect(request):
                added = int(result.get("synced_messages_added") or 0)
                return _card_prg_redirect(
                    card_token,
                    flash=f"RELOOK_SYNCED_{added}",
                )
            return JSONResponse(status_code=200, content=result)
        except MailOrganizerError as exc:
            return _error_or_redirect_response(request, card_token, exc)

    @router.get("/mail/triage/{card_token}/attachment/{vault_file_id}")
    async def get_mobile_attachment_preview(
        card_token: str,
        vault_file_id: str,
    ) -> Response:
        try:
            claims = svc.verify_token(card_token)
            raw_bytes, media_type, _ = await svc.get_mobile_attachment_preview(
                claims, vault_file_id
            )
            return Response(
                content=raw_bytes,
                media_type=media_type,
                headers={"Cache-Control": "private, no-store"},
            )
        except MailOrganizerError as exc:
            return _error_json_response(exc)
        except KeyError as exc:
            return JSONResponse(
                status_code=404,
                content={"error_code": "ATTACHMENT_NOT_FOUND", "message": str(exc)},
            )

    return router


__all__ = [
    "TEMPLATES_DIR",
    "LOCALES_DIR",
    "ENTITLEMENTS_MANIFEST_PATH",
    "ensure_mail_organizer_locales_loaded",
    "build_mail_organizer_templates",
    "CARD_JWT_PURPOSE",
    "DEFAULT_CARD_TOKEN_TTL_SECONDS",
    "LIVE_QUEUE_HEAD_SENTINEL",
    "UndoSendWindowSeconds",
    "StaleCardVersionError",
    "VerifiedCardTokenClaims",
    "ThreadCardOverlayMeta",
    "MobileCardSurfaceService",
    "has_promised_attachment_cue",
    "format_card_etag",
    "parse_if_match_version",
    "generate_card_magic_token",
    "verify_card_magic_token",
    "build_mobile_card_url",
    "build_whatsapp_chat_deep_link",
    "build_whatsapp_refresh_deep_link",
    "create_mobile_card_router",
]
