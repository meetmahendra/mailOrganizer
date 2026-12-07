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
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
from typing import Any, Final, cast
from urllib.parse import parse_qs
import uuid

from fastapi import APIRouter, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse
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
from mail_organizer_v1.contracts.enums import (
    AtomKind,
    AtomRelationKind,
    AttachmentSourceKind,
    BallInCourt,
    ChannelKind,
    ComplexityMode,
    DekScope,
    DraftDispatchMode,
    DraftMode,
    DraftStatus,
    EpistemicStatus,
    EventDirection,
    FactVolatility,
    ManagerialMode,
    MemoryTier,
    Polarity,
    PrivacyMode,
    RecipientAction,
    RelationshipTier,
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
    extract_decimal_safe_questions,
    extract_topic_slot_facets,
    format_trusted_atoms_xml,
    has_explicit_parameter_token,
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
)
from mail_organizer_v1.contracts.ports import (
    CalendarProviderPort,
    CloudDrivePort,
    MailProviderPort,
    SovereignVaultPort,
    TriEngineInferencePort,
    VaultCipherPort,
    WhatsAppChannelPort,
)
from mail_organizer_v1.contracts.privacy import UnlockedVaultKeys
from mail_organizer_v1.domain.gap_one_tap_chase import format_internal_email_o1_subject
from mail_organizer_v1.domain.multi_actor_stance import reverify_on_open
from mail_organizer_v1.domain.pacing_and_breaker import evaluate_complexity_circuit_breaker
from mail_organizer_v1.domain.semantic_atom_graph import (
    CandidateAtomInput,
    SemanticAtomGraph,
    extract_cnt_rev_diff_rows,
    mutate_slot_atoms,
)
from mail_organizer_v1.drafting.bayesian_style import resolve_owner_display_name
from mail_organizer_v1.drafting.safety_verifier import (
    extract_cloud_drive_urls,
    verify_bcc_and_hard_send_gates_on_text,
    verify_outbound_draft_safety,
)
from mail_organizer_v1.drafting.voice_gist_composer import (
    compose_voice_gist_draft,
    is_meta_critique_or_recheck_directive,
)
from mail_organizer_v1.platform_ext.vault_cipher import VaultCipher
from mail_organizer_v1.platform_ext.vault_pool import (
    SovereignVaultPool,
    format_utc_iso,
    parse_utc_iso,
)
from mail_organizer_v1.storage.repositories import (
    AttachmentAndExtLinkRepo,
    CommitmentAndOccasionRepo,
    ContactAndIdentityRepo,
    DraftAndChaseRepo,
    SemanticAtomAndFactRepo,
    StaleCardVersionError,
    ThreadAndEventRepo,
    ThreadRecord,
    VaultProfileAndConsentRepo,
    canonicalize_handle,
    load_four_leg_drafting_bundle,
)
from mail_organizer_v1.storage.vault_models import (
    AttachmentVaultModel,
    InteractionEventModel,
    SemanticAtomModel,
    StaffChaseModel,
    StagedDraftModel,
    UserVaultBase,
)

TEMPLATES_DIR: Final[Path] = Path(__file__).resolve().parent / "templates"
LOCALES_DIR: Final[Path] = Path(__file__).resolve().parents[1] / "locales"
ENTITLEMENTS_MANIFEST_PATH: Final[Path] = Path(__file__).resolve().parents[1] / "entitlements.json"
CARD_JWT_PURPOSE: Final[str] = "mo2_mobile_card"
DEFAULT_CARD_TOKEN_TTL_SECONDS: Final[int] = 1_800
UndoSendWindowSeconds: Final[int] = UndoHoldSeconds  # 30s per SHARED_01 § 5


def ensure_mail_organizer_locales_loaded() -> None:
    """Idempotently register `mail_organizer_v1/locales/*.json` into `core_platform` `I18nCatalog`."""
    cat = get_catalog()
    if "apps.mail_organizer.app.title" not in cat.keys("en_US") and LOCALES_DIR.is_dir():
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
    if not card_token or not card_token.strip():
        raise MissingApprovalSignatureError("Missing mobile card magic-link token.")
    try:
        payload: dict[str, Any] = jwt.decode(
            card_token.strip(),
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
) -> str:
    """Construct full `/mail/triage/{card_token}` ResQ link URL."""
    token = generate_card_magic_token(
        tenant_id=tenant_id,
        user_id=user_id,
        thread_id=thread_id,
        now_utc=now_utc,
        ttl_seconds=ttl_seconds,
        secret_key=secret_key,
    )
    eff_base = (
        base_url
        or getattr(settings, "ORCHESTRATOR_BASE_URL", "")
        or "http://localhost:8000"
    ).rstrip("/")
    return f"{eff_base}/mail/triage/{token}"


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
        inference_port: TriEngineInferencePort | None = None,
        on_demand_synthesizer: Callable[[str, int, str], Awaitable[bool]] | None = None,
        corroboration_backfiller: Callable[[str, int, str], Awaitable[bool]] | None = None,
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
        self._inference_port = inference_port
        self._on_demand_synthesizer = on_demand_synthesizer
        self._corroboration_backfiller = corroboration_backfiller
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

    def build_card_url(
        self,
        *,
        tenant_id: str,
        user_id: int,
        thread_id: str,
        base_url: str | None = None,
        ttl_seconds: int = DEFAULT_CARD_TOKEN_TTL_SECONDS,
    ) -> str:
        return build_mobile_card_url(
            tenant_id=tenant_id,
            user_id=user_id,
            thread_id=thread_id,
            now_utc=self._clock.now_utc(),
            base_url=base_url,
            ttl_seconds=ttl_seconds,
            secret_key=self._jwt_secret,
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

    async def render_card_state(
        self,
        claims: VerifiedCardTokenClaims,
        *,
        skip_blocking_synthesis: bool = False,
        skip_external_drift_rpc: bool = False,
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

            missing_att = bool(
                draft is not None
                and len(draft.attached_vault_ids) == 0
                and has_promised_attachment_cue(draft.body_text)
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

            return {
                "card": view_model,
                "subject": thread.subject,
                "card_summary": thread.card_summary,
                "etag": etag,
                "has_amount_mismatch_hold": has_amount_mismatch_hold,
                "amount_mismatch_summary": overlay.amount_mismatch_summary,
                "visual_crops": visual_crops,
                "missing_promised_attachment": missing_att,
                "superseded_by_external_send": superseded_external,
                "reverify_resolved_slots": reverify_resolved,
                "undo_window_seconds": self._undo_window_seconds,
            }

    async def stage_draft_update(
        self,
        claims: VerifiedCardTokenClaims,
        *,
        raw_voice_gist: str = "",
        pills: Sequence[VoiceGistPill] | None = None,
        to_handles: Sequence[str] | None = None,
        cc_handles: Sequence[str] = (),
        reply_all: bool = False,
        attached_vault_ids: Sequence[str] | None = None,
        expected_draft_version: int | None = None,
        if_match: str | None = None,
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
            prior_body_text = existing.body_text if existing is not None else ""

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

            resolved_to = (
                tuple(to_handles)
                if to_handles is not None
                else (existing.to_handles if existing is not None else (overlay.sender_handle,))
            )
            resolved_cc = tuple(cc_handles)

            if thread.is_bcc_recipient:
                if reply_all or len(resolved_cc) > 0 or len(resolved_to) > 1:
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
            rcpt_contact = (
                contact_repo.get_by_handle(primary_target) if primary_target else None
            )
            if rcpt_contact is not None and (
                reply_all or len(resolved_cc) > 0 or len(resolved_to) > 1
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
            reply_all_requested=reply_all,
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

        safety_rep = await verify_outbound_draft_safety(
            composed.staged_draft,
            tenant_id=claims.tenant_id,
            user_id=claims.user_id,
            is_bcc_recipient=thread.is_bcc_recipient,
            allowed_bcc_reply_handle=overlay.sender_handle,
            bcc_handles=overlay.bcc_handles,
            reply_all_requested=reply_all,
            sender_asks=clean_asks,
            explicit_covered_ask_indices=composed.covered_ask_indices or None,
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
            now_utc=now_utc,
        )

        # 3. Persist verified draft & supersede stale Situation slot atom if owner critique confirmed a newer value
        async with self.open_vault_session(claims.tenant_id, claims.user_id, write=True) as w_sess:
            w_draft_repo = DraftAndChaseRepo(w_sess, self._cipher, keys, clock=self._clock)
            w_atom_repo = SemanticAtomAndFactRepo(w_sess, self._cipher, keys, clock=self._clock)
            w_thr_repo = ThreadAndEventRepo(w_sess, self._cipher, keys, clock=self._clock)

            saved = w_draft_repo.stage_or_bump_draft(safety_rep.verified_draft, now_utc=now_utc)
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
        edited_owner_body: str | None = None,
        if_match: str | None = None,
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
            if self._mail_port is not None:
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

            # Persist body / attachment adjustments before final status CAS if modified
            active_expected_ver = expected_draft_version
            if (
                effective_body != draft.body_text
                or tuple(effective_attached) != draft.attached_vault_ids
            ):
                mutated = draft.model_copy(
                    update={
                        "body_text": effective_body,
                        "attached_vault_ids": tuple(effective_attached),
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

            # Record explicit audit trail when manual mismatch or link override was confirmed
            if self._audit_engine is not None and (
                acknowledge_amount_mismatch
                or unshared_link_action == UnsharedLinkAction.SEND_LINK_ANYWAY
            ):
                self._audit_engine.record_event(
                    action_type="MO2_MOBILE_SAFETY_OVERRIDE",
                    payload_summary={
                        "thread_id": thread.thread_id,
                        "draft_id": draft.draft_id,
                        "acknowledge_amount_mismatch": acknowledge_amount_mismatch,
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
                etag = format_card_etag(thread.thread_id, updated_draft.draft_version)
                return (
                    {
                        "status": updated_draft.status.value,
                        "native_draft_id": native_id,
                        "draft": updated_draft.model_dump(mode="json"),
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
            etag = format_card_etag(thread.thread_id, updated_draft.draft_version)
            return (
                {
                    "status": updated_draft.status.value,
                    "send_after_utc": send_after.isoformat(),
                    "undo_window_seconds": self._undo_window_seconds,
                    "draft": updated_draft.model_dump(mode="json"),
                },
                etag,
            )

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

            return {
                "thread_id": updated_thread.thread_id,
                "workflow_state": updated_thread.workflow_state.value,
                "ball_in_court": updated_thread.ball_in_court.value,
                "dispatched_chases": dispatched,
            }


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


def create_mobile_card_router(
    service: MobileCardSurfaceService | None = None,
) -> APIRouter:
    """Create the `PROC-U02` FastAPI `APIRouter` for `/mail/triage/{card_token}*`."""
    svc = service if service is not None else MobileCardSurfaceService()
    templates = build_mail_organizer_templates()
    router = APIRouter(tags=["mail_mobile_card"])
    router.state_service = svc  # type: ignore[attr-defined]

    @router.get("/mail/triage/{card_token}", response_class=HTMLResponse)
    async def get_mobile_triage_card(card_token: str, request: Request) -> Response:
        try:
            claims = svc.verify_token(card_token)
            state = await svc.render_card_state(claims)
        except MailOrganizerError as exc:
            return _error_json_response(exc)
        except KeyError as exc:
            return JSONResponse(
                status_code=404,
                content={"error_code": "THREAD_NOT_FOUND", "message": str(exc)},
            )

        csrf_tok = request.cookies.get("csrf_token") or generate_csrf_token()
        etag = str(state["etag"])

        if "application/json" in (request.headers.get("accept") or "").lower():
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

        html_resp: Response = templates.TemplateResponse(
            request,
            "mobile_card.html",
            context={
                **state,
                "card_token": card_token,
                "csrf_token": csrf_tok,
            },
            headers={"ETag": etag},
        )
        html_resp.set_cookie("csrf_token", csrf_tok, httponly=False, samesite="lax")
        return html_resp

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
                else ((str(raw_to),) if isinstance(raw_to, str) and raw_to.strip() else None)
            )
            raw_cc = payload.get("cc_handles")
            cc_seq = (
                tuple(str(h) for h in raw_cc)
                if isinstance(raw_cc, list)
                else ((str(raw_cc),) if isinstance(raw_cc, str) and raw_cc.strip() else ())
            )
            raw_att = payload.get("attached_vault_ids")
            att_seq = (
                tuple(str(a) for a in raw_att)
                if isinstance(raw_att, list)
                else None
            )
            exp_ver_raw = payload.get("expected_draft_version")
            exp_ver = int(exp_ver_raw) if exp_ver_raw is not None and str(exp_ver_raw) != "" else None

            staged, etag = await svc.stage_draft_update(
                claims,
                raw_voice_gist=str(payload.get("raw_voice_gist") or ""),
                pills=parsed_pills,
                to_handles=to_seq,
                cc_handles=cc_seq,
                reply_all=_coerce_bool(payload.get("reply_all", False)),
                attached_vault_ids=att_seq,
                expected_draft_version=exp_ver,
                if_match=request.headers.get("If-Match"),
            )
            return JSONResponse(
                status_code=200,
                content={"draft": staged.model_dump(mode="json"), "etag": etag},
                headers={"ETag": etag},
            )
        except MailOrganizerError as exc:
            return _error_json_response(exc)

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
                edited_owner_body=(
                    str(payload["edited_owner_body"])
                    if "edited_owner_body" in payload and payload["edited_owner_body"] is not None
                    else None
                ),
                if_match=if_match,
            )
            status_code = int(outcome.get("http_status", 200))
            return JSONResponse(
                status_code=status_code,
                content=outcome,
                headers={"ETag": etag},
            )
        except MailOrganizerError as exc:
            return _error_json_response(exc)
        except ValueError as exc:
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
            return _error_json_response(exc)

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
            return JSONResponse(status_code=200, content=result)
        except MailOrganizerError as exc:
            return _error_json_response(exc)

    return router


__all__ = [
    "TEMPLATES_DIR",
    "LOCALES_DIR",
    "ENTITLEMENTS_MANIFEST_PATH",
    "ensure_mail_organizer_locales_loaded",
    "build_mail_organizer_templates",
    "CARD_JWT_PURPOSE",
    "DEFAULT_CARD_TOKEN_TTL_SECONDS",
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
    "create_mobile_card_router",
]
