# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Reusable End-to-End Journey Test Harness (`STEP_06` § 3.2).

Built around real `MailOrganizerApplication`, `MailOrganizerContainer.create_sqlite_test_container`,
`ManualSteppingClock`, FastAPI `TestClient`, AES-256-GCM SQLite `vault.db` + Plane B1 SQLite DB,
`PlatformOutboxQueue`, `AuditEngine`, and deterministic programmable provider/inference doubles.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import hmac
import json
from pathlib import Path
from typing import Any, TypeVar, cast

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from pydantic import BaseModel

from core_platform.app.auth.jwt_utils import create_jwt_token
from core_platform.app.outbox.queue import PlatformOutboxQueue
from core_platform.app.telemetry.audit_engine import AuditEngine

from mail_organizer_v1.adapters.whatsapp_zip_parser import parse_whatsapp_export_bytes
from mail_organizer_v1.cognition.llm_schema_adapter import (
    DeterministicOfflineInferenceAdapter,
    Sys1MultiheadTriageSchema,
    Sys2CascadeReworderSchema,
    Sys2GapAndRedactorSchema,
    Sys2SafetyRepairSchema,
    Sys2SituationStanceSchema,
    Sys2VoiceComposerSchema,
)
from mail_organizer_v1.config import MailOrganizerSettings
from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    EventDirection,
    ExternalProviderKey,
    PriorityLane,
    PrivacyMode,
    QueueJobKind,
    RecipientAction,
    RelationshipTier,
)
from mail_organizer_v1.contracts.envelopes import AttachmentMetaDto, RawIngressEnvelope
from mail_organizer_v1.contracts.ports import QuestionSpecPort
from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
from mail_organizer_v1.plugin import MailOrganizerApplication
from mail_organizer_v1.storage.repositories import (
    VaultProfileAndConsentRepo,
    canonicalize_handle,
)
from mail_organizer_v1.surfaces.mobile_card_routes import generate_card_magic_token

SchemaT = TypeVar("SchemaT", bound=BaseModel)

DEFAULT_INITIAL_UTC = datetime(2026, 11, 24, 4, 0, 0, tzinfo=timezone.utc)


class ProgrammableJourneyInferencePort(DeterministicOfflineInferenceAdapter):
    """Deterministic `TriEngineInferencePort` recording call counts and supporting rule hooks."""

    def __init__(self) -> None:
        super().__init__()
        self.sys1_calls: int = 0
        self.sys2_calls: int = 0
        self.sys2_calls_by_schema: dict[str, int] = {}
        self.captured_prompts: list[tuple[str, str, str]] = []
        self.sys1_rules: list[
            Callable[[str, str], Mapping[str, str | Mapping[str, Any]] | None]
        ] = []
        self.sys2_situation_rules: list[
            Callable[[str, str], Sys2SituationStanceSchema | None]
        ] = []
        self.sys2_gap_rules: list[
            Callable[[str, str], Sys2GapAndRedactorSchema | None]
        ] = []
        self.sys2_voice_rules: list[
            Callable[[str, str], Sys2VoiceComposerSchema | None]
        ] = []
        self.sys2_cascade_rules: list[
            Callable[[str, str], Sys2CascadeReworderSchema | None]
        ] = []
        self.sys2_safety_rules: list[
            Callable[[str, str], Sys2SafetyRepairSchema | None]
        ] = []
        self.sys1_triage_rules: list[
            Callable[[str, str], Sys1MultiheadTriageSchema | None]
        ] = []

    @property
    def total_llm_calls(self) -> int:
        return self.sys1_calls + self.sys2_calls

    def reset_counters(self) -> None:
        self.sys1_calls = 0
        self.sys2_calls = 0
        self.sys2_calls_by_schema.clear()
        self.captured_prompts.clear()

    @staticmethod
    def _extract_current_body_section(untrusted_data: str) -> str:
        text = untrusted_data or ""
        if "<untrusted_external_data>" in text:
            text = text.split("<untrusted_external_data>", 1)[1]
            text = text.split("</untrusted_external_data>", 1)[0]
        if "\n\nRetrievedEvidenceHits:\n" in text:
            text = text.split("\n\nRetrievedEvidenceHits:\n", 1)[0]
        return text.strip()

    async def classify_jev_heads(
        self,
        call_id: str,
        lane: PriorityLane,
        text: str,
        context: str,
        specs: Sequence[QuestionSpecPort],
    ) -> dict[str, Any]:
        self.sys1_calls += 1
        self.captured_prompts.append(("SYS1_JEV", context, text))
        base = await super().classify_jev_heads(call_id, lane, text, context, specs)
        spec_map = {s.question_id: s for s in specs}

        for rule in self.sys1_rules:
            overrides = rule(context, text)
            if overrides:
                answers = dict(base.get("answers", {}))
                for qid, choice_val in overrides.items():
                    if isinstance(choice_val, Mapping):
                        sel = str(choice_val.get("selected_choice", ""))
                        if qid in spec_map and sel in spec_map[qid].choices:
                            answers[qid] = dict(choice_val)
                    elif qid in spec_map and choice_val in spec_map[qid].choices:
                        valid = tuple(spec_map[qid].choices.keys())
                        answers[qid] = {
                            "selected_choice": choice_val,
                            "confidence": 0.96,
                            "raw_scores": {
                                k: (0.96 if k == choice_val else 0.01) for k in valid
                            },
                        }
                return {"answers": answers, "source": "JOURNEY_RULE_JEV"}

        # If a SYS2 situation or gap rule explicitly matches this message, ensure SYS1 escalates to SYS2
        has_matching_sys2_rule = any(
            r(context, text) is not None for r in self.sys2_situation_rules
        ) or any(r(context, text) is not None for r in self.sys2_gap_rules)
        if has_matching_sys2_rule:
            answers = dict(base.get("answers", {}))
            if (
                "q2_action_coarse" in spec_map
                and "DIRECT_EXECUTION" in spec_map["q2_action_coarse"].choices
            ):
                valid_c = tuple(spec_map["q2_action_coarse"].choices.keys())
                answers["q2_action_coarse"] = {
                    "selected_choice": "DIRECT_EXECUTION",
                    "confidence": 0.95,
                    "raw_scores": {
                        k: (0.95 if k == "DIRECT_EXECUTION" else 0.01) for k in valid_c
                    },
                }
            if (
                "q2_action" in spec_map
                and RecipientAction.DECIDE_APPROVE.value in spec_map["q2_action"].choices
            ):
                valid_f = tuple(spec_map["q2_action"].choices.keys())
                answers["q2_action"] = {
                    "selected_choice": RecipientAction.DECIDE_APPROVE.value,
                    "confidence": 0.95,
                    "raw_scores": {
                        k: (
                            0.95
                            if k == RecipientAction.DECIDE_APPROVE.value
                            else 0.01
                        )
                        for k in valid_f
                    },
                }
            return {"answers": answers, "source": "JOURNEY_SYS2_ESCALATION"}

        return base

    async def run_structured_sys2(
        self,
        call_id: str,
        schema_cls: type[SchemaT],
        temp: float,
        max_in_tokens: int,
        trusted_ctx: str,
        untrusted_data: str,
    ) -> SchemaT:
        self.sys2_calls += 1
        sname = schema_cls.__name__
        self.sys2_calls_by_schema[sname] = self.sys2_calls_by_schema.get(sname, 0) + 1
        self.captured_prompts.append((sname, trusted_ctx, untrusted_data))
        current_body = self._extract_current_body_section(untrusted_data)

        if schema_cls is Sys1MultiheadTriageSchema:
            for r1 in self.sys1_triage_rules:
                out1 = r1(trusted_ctx, current_body)
                if out1 is not None:
                    return cast(SchemaT, out1)
        elif schema_cls is Sys2SituationStanceSchema:
            for r2 in self.sys2_situation_rules:
                out2 = r2(trusted_ctx, current_body)
                if out2 is not None:
                    return cast(SchemaT, out2)
        elif schema_cls is Sys2GapAndRedactorSchema:
            for r3 in self.sys2_gap_rules:
                out3 = r3(trusted_ctx, current_body)
                if out3 is not None:
                    return cast(SchemaT, out3)
        elif sname in {"Sys2VoiceComposerSchema", "VoiceComposerLlmSchema"}:
            for r4 in self.sys2_voice_rules:
                out4 = r4(trusted_ctx, current_body)
                if out4 is not None:
                    return schema_cls.model_validate(out4.model_dump())
        elif sname in {"Sys2CascadeReworderSchema", "CascadeReworderLlmSchema"}:
            for r5 in self.sys2_cascade_rules:
                out5 = r5(trusted_ctx, current_body)
                if out5 is not None:
                    return schema_cls.model_validate(out5.model_dump())
        elif sname in {"Sys2SafetyRepairSchema", "SafetyRepairLlmSchema"}:
            for r6 in self.sys2_safety_rules:
                out6 = r6(trusted_ctx, current_body)
                if out6 is not None:
                    return schema_cls.model_validate(out6.model_dump())

        return await super().run_structured_sys2(
            call_id,
            schema_cls,
            temp,
            max_in_tokens,
            trusted_ctx,
            untrusted_data,
        )


class JourneyMailPort:
    """Deterministic `MailProviderPort` test double for E2E journeys."""

    def __init__(self, *, default_aliases: Sequence[str] = ("owner@apexindustrial.in",)) -> None:
        self.send_as_aliases: tuple[str, ...] = tuple(default_aliases)
        self.stratified_90d_corpus: list[RawIngressEnvelope] = []
        self.initial_history_id: str = "hid_boot_500"
        self.history_deltas: list[RawIngressEnvelope] = []
        self.next_history_id: str = "hid_boot_501"
        self.archive_messages: list[RawIngressEnvelope] = []
        self.archive_queries: list[str] = []
        self.sent_messages: list[dict[str, Any]] = []
        self.native_drafts: list[dict[str, Any]] = []
        self.external_sent_threads: set[str] = set()

    async def fetch_send_as_aliases(self, tenant_id: str, user_id: int) -> tuple[str, ...]:
        _ = (tenant_id, user_id)
        return self.send_as_aliases

    async def fetch_stratified_90d(
        self,
        tenant_id: str,
        user_id: int,
        since_utc: datetime,
    ) -> tuple[list[RawIngressEnvelope], str | None]:
        _ = (tenant_id, user_id, since_utc)
        return list(self.stratified_90d_corpus), self.initial_history_id

    async def fetch_history_delta(
        self,
        tenant_id: str,
        user_id: int,
        start_history_id: str,
    ) -> tuple[list[RawIngressEnvelope], str]:
        _ = (tenant_id, user_id, start_history_id)
        batch = list(self.history_deltas)
        self.history_deltas.clear()
        return batch, self.next_history_id

    async def search_archive_messages(
        self,
        tenant_id: str,
        user_id: int,
        query: str,
        max_results: int = 20,
    ) -> list[RawIngressEnvelope]:
        _ = (tenant_id, user_id)
        self.archive_queries.append(query)
        q_low = query.lower()
        tokens = [
            tok.removeprefix("from:").removeprefix("to:").strip()
            for tok in q_low.replace(" or ", " ").split()
            if tok.strip()
        ]
        if not tokens:
            return list(self.archive_messages[:max_results])
        matched: list[RawIngressEnvelope] = []
        for env in self.archive_messages:
            hay = " ".join(
                [
                    env.sender_handle.lower(),
                    " ".join(t.lower() for t in env.to_handles),
                    env.subject.lower(),
                    env.body_text.lower(),
                ]
            )
            if any(tok in hay for tok in tokens):
                matched.append(env)
        return matched[:max_results]

    async def create_native_draft(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        to_handles: Sequence[str],
        cc_handles: Sequence[str],
        subject: str,
        body_text: str,
    ) -> str:
        draft_id = f"g_native_{len(self.native_drafts) + 1}"
        self.native_drafts.append(
            {
                "draft_id": draft_id,
                "tenant_id": tenant_id,
                "user_id": user_id,
                "external_thread_id": external_thread_id,
                "to": tuple(to_handles),
                "cc": tuple(cc_handles),
                "subject": subject,
                "body": body_text,
            }
        )
        return draft_id

    async def send_mime_message(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        to_handles: Sequence[str],
        cc_handles: Sequence[str],
        subject: str,
        body_text: str,
        in_reply_to_msg_id: str | None = None,
        attachments: Sequence[tuple[str, str, bytes]] = (),
    ) -> str:
        msg_id = f"g_sent_{len(self.sent_messages) + 1}"
        self.sent_messages.append(
            {
                "msg_id": msg_id,
                "tenant_id": tenant_id,
                "user_id": user_id,
                "external_thread_id": external_thread_id,
                "to": tuple(to_handles),
                "cc": tuple(cc_handles),
                "subject": subject,
                "body": body_text,
                "in_reply_to": in_reply_to_msg_id,
                "attachments": tuple(attachments),
            }
        )
        return msg_id

    async def has_external_sent_reply_since(
        self,
        tenant_id: str,
        user_id: int,
        external_thread_id: str,
        since_utc: datetime,
    ) -> bool:
        _ = (tenant_id, user_id, since_utc)
        return external_thread_id in self.external_sent_threads


class JourneyWhatsAppPort:
    """Deterministic `WhatsAppChannelPort` test double recording outbound & button dispatches."""

    def __init__(self, *, app_secret: str = "meta_test_secret_32bytes_value_ok") -> None:
        self.app_secret = app_secret
        self.sent_messages: list[dict[str, Any]] = []
        self.disambiguation_prompts: list[dict[str, Any]] = []
        self.media_store: dict[str, tuple[bytes, str]] = {}

    def verify_webhook_hmac(self, raw_body: bytes, x_hub_sig_256: str) -> bool:
        expected = "sha256=" + hmac.new(
            self.app_secret.encode("utf-8"), raw_body, hashlib.sha256
        ).hexdigest()
        return hmac.compare_digest(expected, x_hub_sig_256.strip())

    def parse_webhook_envelopes(
        self,
        tenant_id: str,
        user_id: int,
        payload: Mapping[str, Any],
    ) -> list[RawIngressEnvelope]:
        out: list[RawIngressEnvelope] = []
        for entry in payload.get("entry", []):
            for change in entry.get("changes", []):
                val = change.get("value", {})
                for msg in val.get("messages", []):
                    from_ph = str(msg.get("from") or "+910000000000")
                    if not from_ph.startswith("+"):
                        from_ph = f"+{from_ph}"
                    txt = str((msg.get("text") or {}).get("body") or "")
                    out.append(
                        RawIngressEnvelope(
                            tenant_id=tenant_id,
                            user_id=user_id,
                            channel=ChannelKind.WHATSAPP,
                            external_msg_id=str(msg.get("id") or "wamid.1"),
                            external_thread_id=f"wa:{canonicalize_handle(from_ph)}",
                            direction=EventDirection.INBOUND,
                            sender_handle=from_ph,
                            sender_display_name=from_ph,
                            to_handles=(),
                            cc_handles=(),
                            bcc_detected=False,
                            headers_map={},
                            spf_dkim_status="META_WEBHOOK_VERIFIED",
                            subject="WhatsApp Message",
                            body_text=txt,
                            occurred_at_utc=DEFAULT_INITIAL_UTC,
                        )
                    )
        return out

    async def download_media_ephemeral(
        self,
        tenant_id: str,
        user_id: int,
        media_id: str,
    ) -> tuple[bytes, str]:
        _ = (tenant_id, user_id)
        return self.media_store.get(media_id, (b"", "audio/ogg"))

    async def send_session_or_template_msg(
        self,
        tenant_id: str,
        user_id: int,
        to_e164: str,
        text_or_template: str,
        last_inbound_utc: datetime | None,
        now_utc: datetime,
    ) -> str:
        msg_id = f"wamid.out.{len(self.sent_messages) + 1}"
        self.sent_messages.append(
            {
                "msg_id": msg_id,
                "tenant_id": tenant_id,
                "user_id": user_id,
                "to_e164": to_e164,
                "text": text_or_template,
                "last_inbound_utc": last_inbound_utc,
                "sent_at_utc": now_utc,
            }
        )
        return msg_id

    async def send_disambiguation_buttons(
        self,
        tenant_id: str,
        user_id: int,
        to_e164: str,
        prompt: str,
        options: Sequence[tuple[str, str]],
    ) -> str:
        msg_id = f"wamid.disambig.{len(self.disambiguation_prompts) + 1}"
        self.disambiguation_prompts.append(
            {
                "msg_id": msg_id,
                "tenant_id": tenant_id,
                "user_id": user_id,
                "to_e164": to_e164,
                "prompt": prompt,
                "options": tuple(options),
            }
        )
        return msg_id

    def parse_exported_zip_bytes(
        self,
        tenant_id: str,
        user_id: int,
        zip_bytes: bytes,
        owner_display_names: Sequence[str] = (),
    ) -> list[RawIngressEnvelope]:
        return parse_whatsapp_export_bytes(
            tenant_id,
            user_id,
            zip_bytes,
            owner_display_names=owner_display_names,
            reference_utc=DEFAULT_INITIAL_UTC,
        )


class JourneyPmPort:
    """Deterministic `PmTrackerPort` supporting transient `502` failures & idempotency."""

    def __init__(self) -> None:
        self.fail_next_count: int = 0
        self.created_issues: list[dict[str, Any]] = []
        self._by_idempotency_sig: dict[str, dict[str, str]] = {}

    def parse_inbound_issue_webhook(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        payload: Mapping[str, Any],
    ) -> RawIngressEnvelope | None:
        _ = (tenant_id, user_id, provider, payload)
        return None

    async def create_or_comment_issue(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        project_or_issue_key: str,
        title: str,
        body: str,
    ) -> dict[str, str]:
        if self.fail_next_count > 0:
            self.fail_next_count -= 1
            raise RuntimeError("502 Bad Gateway: upstream PM tracker unavailable")
        sig = f"{tenant_id}|{user_id}|{provider.value}|{project_or_issue_key}|{title}"
        if sig in self._by_idempotency_sig:
            return dict(self._by_idempotency_sig[sig])
        issue_num = 442 + len(self.created_issues)
        ext_key = f"{project_or_issue_key.upper()}-{issue_num}"
        rec = {
            "external_key": ext_key,
            "external_url": f"https://pm.{provider.value}.local/browse/{ext_key}",
            "outbox_item_id": f"mo2_pm_{provider.value}_{ext_key}",
        }
        self._by_idempotency_sig[sig] = rec
        self.created_issues.append(
            {
                "tenant_id": tenant_id,
                "user_id": user_id,
                "provider": provider.value,
                "external_key": ext_key,
                "title": title,
                "body": body,
            }
        )
        return dict(rec)


class JourneyCrmPort:
    """Deterministic `CrmProviderPort` test double."""

    def __init__(self) -> None:
        self.accounts: dict[str, dict[str, Any]] = {}
        self.notes: list[dict[str, Any]] = []

    async def lookup_account_and_open_deals(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        email_or_domain: str,
    ) -> dict[str, Any] | None:
        _ = (tenant_id, user_id, provider)
        canon = email_or_domain.strip().lower()
        if canon in self.accounts:
            return dict(self.accounts[canon])
        if "@" in canon:
            dom = canon.rsplit("@", 1)[1]
            if dom in self.accounts:
                return dict(self.accounts[dom])
        return None

    async def append_approved_deal_note(
        self,
        tenant_id: str,
        user_id: int,
        provider: ExternalProviderKey,
        deal_id: str,
        note_text: str,
        dek_scope: str,
    ) -> str:
        note_id = f"crm_note_{len(self.notes) + 1}"
        self.notes.append(
            {
                "note_id": note_id,
                "tenant_id": tenant_id,
                "user_id": user_id,
                "provider": provider.value,
                "deal_id": deal_id,
                "note_text": note_text,
                "dek_scope": dek_scope,
            }
        )
        return note_id


class JourneyCalendarPort:
    """Deterministic `CalendarProviderPort` test double."""

    def __init__(self) -> None:
        self.busy_windows: list[dict[str, Any]] = []
        self.next_free_slot_utc: datetime | None = None

    async def get_busy_and_upcoming_windows(
        self,
        tenant_id: str,
        user_id: int,
        from_utc: datetime,
        to_utc: datetime,
    ) -> list[dict[str, Any]]:
        _ = (tenant_id, user_id, from_utc, to_utc)
        return list(self.busy_windows)

    async def find_next_free_desktop_slot(
        self,
        tenant_id: str,
        user_id: int,
        after_utc: datetime,
    ) -> datetime:
        _ = (tenant_id, user_id)
        return self.next_free_slot_utc or after_utc


@dataclass
class JourneyHarness:
    """End-to-end journey test harness wrapping real `MailOrganizerApplication` & SQLite vaults."""

    tmp_dir: Path
    clock: ManualSteppingClock
    outbox: PlatformOutboxQueue
    audit_engine: AuditEngine
    inference: ProgrammableJourneyInferencePort
    mail_port: JourneyMailPort
    whatsapp_port: JourneyWhatsAppPort
    pm_port: JourneyPmPort
    crm_port: JourneyCrmPort
    calendar_port: JourneyCalendarPort
    container: MailOrganizerContainer
    app: MailOrganizerApplication
    fastapi_app: FastAPI
    client: TestClient
    default_tenant_id: str = "tenant_apex"
    _msg_seq: int = field(default=0, init=False)

    def next_msg_id(self, prefix: str = "msg") -> str:
        self._msg_seq += 1
        return f"{prefix}_{self._msg_seq:04d}"

    def advance_time(
        self,
        *,
        days: float = 0.0,
        hours: float = 0.0,
        minutes: float = 0.0,
        seconds: float = 0.0,
    ) -> datetime:
        total_secs = days * 86_400.0 + hours * 3_600.0 + minutes * 60.0 + seconds
        return self.clock.advance(total_secs)

    def auth_headers(
        self,
        *,
        user_id: int = 101,
        principal_id: str | None = None,
        roles: Sequence[str] = ("inbox_user",),
        tenant_id: str | None = None,
        csrf_token: str | None = None,
    ) -> dict[str, str]:
        eff_tid = tenant_id or self.default_tenant_id
        eff_pid = principal_id or f"user_{user_id}"
        tok = create_jwt_token(
            principal_id=eff_pid,
            roles=list(roles),
            permitted_apps=["mail_organizer"],
            tenant_id=eff_tid,
        )
        hdrs = {"Authorization": f"Bearer {tok}"}
        if csrf_token is not None:
            hdrs["X-CSRF-Token"] = csrf_token
        return hdrs

    def mint_card_token(
        self,
        *,
        tenant_id: str | None = None,
        user_id: int = 101,
        thread_id: str,
        ttl_seconds: int = 1_800,
    ) -> str:
        return generate_card_magic_token(
            tenant_id=tenant_id or self.default_tenant_id,
            user_id=user_id,
            thread_id=thread_id,
            now_utc=self.clock.now_utc(),
            ttl_seconds=ttl_seconds,
            secret_key=self.container._jwt_secret,
        )

    async def seed_owner_profile(
        self,
        *,
        tenant_id: str | None = None,
        user_id: int = 101,
        current_title: str = "Managing Director",
        self_aliases: Sequence[str] = ("mahendra@apexindustrial.in",),
        owned_domains: Sequence[str] = ("apexindustrial.in",),
        is_solo_operator: bool = False,
        privacy_mode: PrivacyMode | None = None,
        bootstrap_completed: bool = True,
    ) -> None:
        eff_tid = tenant_id or self.default_tenant_id
        self.container.ensure_user_vault(
            eff_tid,
            user_id,
            privacy_mode=privacy_mode,
            created_at_utc=self.clock.now_utc(),
        )
        async with self.container.vault_pool.acquire_user_session(
            eff_tid, user_id, write=True
        ) as handle:
            prof_repo = VaultProfileAndConsentRepo(
                handle.session,
                self.container.cipher,
                handle.keys,
                clock=self.clock,
            )
            prof_repo.upsert_user_profile(
                current_title=current_title,
                self_aliases=tuple(self_aliases),
                owned_domains=tuple(owned_domains),
                is_solo_operator=is_solo_operator,
                initial_history_id="hid_500",
                last_history_id="hid_500",
                bootstrap_completed_utc=(
                    self.clock.now_utc() if bootstrap_completed else None
                ),
                user_id=user_id,
            )

    def make_email_envelope(
        self,
        *,
        sender_handle: str,
        sender_display_name: str = "",
        to_handles: Sequence[str] = ("mahendra@apexindustrial.in",),
        cc_handles: Sequence[str] = (),
        bcc_detected: bool = False,
        reply_to_handle: str | None = None,
        subject: str = "Business Update",
        body_text: str = "Please confirm next steps.",
        external_msg_id: str | None = None,
        external_thread_id: str | None = None,
        direction: EventDirection = EventDirection.INBOUND,
        spf_dkim_status: str = "PASS",
        headers_map: Mapping[str, str] | None = None,
        attachments: Sequence[AttachmentMetaDto] = (),
        occurred_at_utc: datetime | None = None,
        tenant_id: str | None = None,
        user_id: int = 101,
    ) -> RawIngressEnvelope:
        mid = external_msg_id or self.next_msg_id("em")
        tid = external_thread_id or f"thr_ext_{mid}"
        return RawIngressEnvelope(
            tenant_id=tenant_id or self.default_tenant_id,
            user_id=user_id,
            channel=ChannelKind.EMAIL,
            external_msg_id=mid,
            external_thread_id=tid,
            direction=direction,
            sender_handle=sender_handle,
            sender_display_name=sender_display_name or sender_handle,
            to_handles=tuple(to_handles),
            cc_handles=tuple(cc_handles),
            bcc_detected=bcc_detected,
            reply_to_handle=reply_to_handle,
            headers_map=dict(headers_map) if headers_map else {},
            spf_dkim_status=spf_dkim_status,
            subject=subject,
            body_text=body_text,
            occurred_at_utc=occurred_at_utc or self.clock.now_utc(),
            attachments=tuple(attachments),
        )

    def make_whatsapp_envelope(
        self,
        *,
        sender_phone: str,
        sender_display_name: str = "",
        body_text: str,
        external_msg_id: str | None = None,
        external_thread_id: str | None = None,
        direction: EventDirection = EventDirection.INBOUND,
        to_handles: Sequence[str] = (),
        occurred_at_utc: datetime | None = None,
        tenant_id: str | None = None,
        user_id: int = 101,
    ) -> RawIngressEnvelope:
        mid = external_msg_id or self.next_msg_id("wa")
        tid = external_thread_id or f"wa:{canonicalize_handle(sender_phone)}"
        return RawIngressEnvelope(
            tenant_id=tenant_id or self.default_tenant_id,
            user_id=user_id,
            channel=ChannelKind.WHATSAPP,
            external_msg_id=mid,
            external_thread_id=tid,
            direction=direction,
            sender_handle=sender_phone,
            sender_display_name=sender_display_name or sender_phone,
            to_handles=tuple(to_handles),
            cc_handles=(),
            bcc_detected=False,
            headers_map={},
            spf_dkim_status="META_WEBHOOK_VERIFIED",
            subject="WhatsApp Message",
            body_text=body_text,
            occurred_at_utc=occurred_at_utc or self.clock.now_utc(),
        )

    def make_transcript_envelope(
        self,
        *,
        channel: ChannelKind = ChannelKind.VOICE_CALL,
        sender_handle: str,
        sender_display_name: str = "",
        subject: str = "Call Transcript",
        body_text: str,
        external_msg_id: str | None = None,
        external_thread_id: str | None = None,
        occurred_at_utc: datetime | None = None,
        tenant_id: str | None = None,
        user_id: int = 101,
    ) -> RawIngressEnvelope:
        mid = external_msg_id or self.next_msg_id("call")
        tid = external_thread_id or f"call_thr:{mid}"
        return RawIngressEnvelope(
            tenant_id=tenant_id or self.default_tenant_id,
            user_id=user_id,
            channel=channel,
            external_msg_id=mid,
            external_thread_id=tid,
            direction=EventDirection.INBOUND,
            sender_handle=sender_handle,
            sender_display_name=sender_display_name or sender_handle,
            to_handles=(),
            cc_handles=(),
            bcc_detected=False,
            headers_map={},
            spf_dkim_status="CALL_CONSENT_VERIFIED",
            subject=subject,
            body_text=body_text,
            occurred_at_utc=occurred_at_utc or self.clock.now_utc(),
        )

    async def enqueue_and_drain(
        self,
        env: RawIngressEnvelope,
        *,
        job_kind: QueueJobKind | None = None,
    ) -> list[dict[str, Any]]:
        eff_kind = job_kind or (
            QueueJobKind.WA_INBOUND
            if env.channel == ChannelKind.WHATSAPP
            else QueueJobKind.CALL_TRANSCRIPT
            if env.channel == ChannelKind.VOICE_CALL
            else QueueJobKind.MEETING_TRANSCRIPT
            if env.channel == ChannelKind.MEETING_AUDIO
            else QueueJobKind.GMAIL_DELTA
        )
        payload = (
            {"envelopes": [env.model_dump(mode="json")]}
            if eff_kind == QueueJobKind.GMAIL_DELTA
            else env.model_dump(mode="json")
        )
        await self.container.inbound_queue.enqueue_idempotent(
            env.tenant_id,
            env.user_id,
            eff_kind,
            f"jrn:{eff_kind.value}:{env.external_msg_id}",
            json.dumps(payload, separators=(",", ":")),
        )
        return await self.container.enrichment_worker.drain_user_queue(
            env.tenant_id, env.user_id
        )

    def assert_zero_plaintext_on_disk(
        self,
        forbidden_substrings: Sequence[str],
        *,
        tenant_id: str | None = None,
        user_id: int | None = None,
    ) -> None:
        """Scan raw SQLite `.db`, `-wal`, and `-shm` files for UTF-8 and UTF-16LE leaks."""
        files_to_scan: list[Path] = []
        if tenant_id is not None and user_id is not None:
            vpath = self.container.vault_pool.resolve_vault_path(tenant_id, user_id)
            for suffix in ("", "-wal", "-shm"):
                cand = Path(f"{vpath}{suffix}")
                if cand.is_file():
                    files_to_scan.append(cand)
        else:
            for p in self.tmp_dir.rglob("*"):
                if p.is_file() and (
                    p.name.endswith(".db")
                    or p.name.endswith("-wal")
                    or p.name.endswith("-shm")
                ):
                    files_to_scan.append(p)

        assert files_to_scan, "Expected at least one SQLite file on disk to scan."
        for db_file in files_to_scan:
            raw = db_file.read_bytes()
            raw_lower = raw.lower()
            for term in forbidden_substrings:
                if not term:
                    continue
                u8 = term.lower().encode("utf-8")
                u16 = term.lower().encode("utf-16-le")
                assert u8 not in raw_lower, (
                    f"UTF-8 plaintext leak of {term!r} found in {db_file}"
                )
                assert u16 not in raw_lower, (
                    f"UTF-16LE plaintext leak of {term!r} found in {db_file}"
                )


def build_journey_harness(
    tmp_path: Path,
    *,
    initial_utc: datetime = DEFAULT_INITIAL_UTC,
    default_tenant_id: str = "tenant_apex",
    default_privacy_mode: PrivacyMode = PrivacyMode.MODE_A_STRICT_ZERO_KNOWLEDGE,
) -> JourneyHarness:
    """Create a fresh isolated SQLite + FastAPI E2E `JourneyHarness` inside `tmp_path`."""
    clock = ManualSteppingClock(initial_utc=initial_utc)
    outbox = PlatformOutboxQueue(db_path=tmp_path / "outbox.sqlite3")
    audit_engine = AuditEngine(audit_dir=tmp_path / "audit_logs")
    inference = ProgrammableJourneyInferencePort()
    mail_port = JourneyMailPort()
    whatsapp_port = JourneyWhatsAppPort()
    pm_port = JourneyPmPort()
    crm_port = JourneyCrmPort()
    calendar_port = JourneyCalendarPort()

    container = MailOrganizerContainer.create_sqlite_test_container(
        tmp_path,
        clock=clock,
        outbox=outbox,
        audit_engine=audit_engine,
        inference_port=inference,
        mail_port=mail_port,
        whatsapp_port=whatsapp_port,
        pm_port=pm_port,
        crm_port=crm_port,
        calendar_port=calendar_port,
        jwt_secret="journey_test_jwt_secret_key_32bytes_min",
    )
    container.settings = MailOrganizerSettings(
        vaults_root_dir=container.settings.vaults_root_dir,
        default_tenant_id=default_tenant_id,
        default_privacy_mode=default_privacy_mode,
        enable_background_daemons=False,
        meta_app_secret=whatsapp_port.app_secret,
    )
    app = MailOrganizerApplication(container=container, outbox=outbox)
    fastapi_app = FastAPI()
    fastapi_app.include_router(app.get_ui_router())
    client = TestClient(fastapi_app)
    return JourneyHarness(
        tmp_dir=tmp_path,
        clock=clock,
        outbox=outbox,
        audit_engine=audit_engine,
        inference=inference,
        mail_port=mail_port,
        whatsapp_port=whatsapp_port,
        pm_port=pm_port,
        crm_port=crm_port,
        calendar_port=calendar_port,
        container=container,
        app=app,
        fastapi_app=fastapi_app,
        client=client,
        default_tenant_id=default_tenant_id,
    )


@pytest.fixture
def journey_harness(tmp_path: Path) -> JourneyHarness:
    """Provide a fresh isolated E2E `JourneyHarness` per test function."""
    return build_journey_harness(tmp_path)


__all__ = [
    "DEFAULT_INITIAL_UTC",
    "JourneyCalendarPort",
    "JourneyCrmPort",
    "JourneyHarness",
    "JourneyMailPort",
    "JourneyPmPort",
    "JourneyWhatsAppPort",
    "ProgrammableJourneyInferencePort",
    "build_journey_harness",
]
