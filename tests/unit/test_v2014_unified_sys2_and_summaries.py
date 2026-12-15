# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Offline unit tests for `v2.0.14` (`PROC-C14`, `STEP_04C v1.6` & `STEP_05A v1.9`):
1. Single-call `Sys2CombinedAnalysisSchema` (`1` call instead of `2`), unpacking, and split-call fallback on validation error (without extra retry on real `503` outage).
2. All 6 numbered orthogonal anti-dilution `STRICT RULES` in `SchemaPromptAdapter.build_structured_prompt`.
3. Complete adaptive `executive_summary` (>180 chars preserved intact without mid-word cut) persisted to `thread.card_summary` + marketing `?` CTA suppression when Sys2 returns `sender_asks=()`.
4. Multi-turn `milestone_summaries` overlaid onto Mobile Story & Desktop Pane 2, plus single-turn Story raw-body echo deduplication on Mobile ResQ Deck with `Original ↗` preserved.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
import html
from pathlib import Path
from typing import Any, TypeVar, cast

from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel
import pytest

from core_platform.app.auth.jwt_utils import create_jwt_token
from core_platform.app.errors import PlatformErrorCode, PlatformException

from mail_organizer_v1.cognition.llm_schema_adapter import (
    ALL_SIX_FROZEN_SCHEMAS,
    DeterministicOfflineInferenceAdapter,
    ExtractedFactAtom,
    SchemaPromptAdapter,
    StaffTaskSpec,
    Sys2CombinedAnalysisSchema,
    Sys2GapAndRedactorSchema,
    Sys2SituationStanceSchema,
    Sys2UnavailableError,
)
from mail_organizer_v1.cognition.tri_engine_router import TriEngineSandwichRouter
from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    ComplexityMode,
    DekScope,
    EpistemicMode,
    EventDirection,
    PriorityLane,
    RecipientAction,
    RelationshipTier,
    SituationMutationType,
    StaffChaseChannel,
    ThreadWorkflowState,
    UiZone,
    UrgencyTier,
)
from mail_organizer_v1.contracts.envelopes import RawIngressEnvelope
from mail_organizer_v1.contracts.ports import QuestionSpecPort
from mail_organizer_v1.orchestrator.container import MailOrganizerContainer
from mail_organizer_v1.plugin import MailOrganizerApplication
from mail_organizer_v1.storage.repositories import (
    ContactAndIdentityRepo,
    ThreadAndEventRepo,
    VaultProfileAndConsentRepo,
)
from mail_organizer_v1.surfaces.desktop_and_admin_routes import (
    ADMIN_APP_PREFIX,
    create_desktop_and_admin_router,
)
from mail_organizer_v1.surfaces.mobile_card_routes import create_mobile_card_router

SchemaT = TypeVar("SchemaT", bound=BaseModel)
FIXED_NOW = datetime(2026, 12, 15, 10, 0, tzinfo=timezone.utc)


def test_six_anti_dilution_rules_injected_for_combined_sys2_schema() -> None:
    assert len(ALL_SIX_FROZEN_SCHEMAS) == 6
    prompt = SchemaPromptAdapter.build_structured_prompt(
        Sys2CombinedAnalysisSchema,
        trusted_ctx="OwnerTitle: Founder",
        untrusted_data="Subject: Bima Central Verification\nAuthoredBody: Verify account 8100126500123",
        max_in_tokens=5_500,
    )
    assert "(1) FACTS VS. QUESTIONS:" in prompt
    assert "(2) SITUATION & EVIDENCE GROUNDING:" in prompt
    assert "(3) COMPLETE EXECUTIVE SUMMARY:" in prompt
    assert "(4) MULTI-TURN MILESTONES ONLY:" in prompt
    assert "(5) GENUINE ASKS ONLY:" in prompt
    assert "(6) BLIND-CHASE PRIVACY REDACTION:" in prompt


@pytest.mark.asyncio
async def test_single_call_sys2_combined_unpacks_and_split_fallback_vs_outage_behavior() -> None:
    long_complete_summary = (
        "Harshitha from NoBroker confirmed that the Buyer Benefit Program enrollment for "
        "Mahendra Gurav (Ref #NB-99241) is active, the INR 45,000 relationship-manager credit "
        "has been applied through 31 Jan 2027, and requested confirmation of Saturday's 11:00 AM "
        "site-visit slot in Wakad."
    )
    assert len(long_complete_summary) > 180

    class _SingleCallRecorder(DeterministicOfflineInferenceAdapter):
        def __init__(self) -> None:
            super().__init__()
            self.called_schemas: list[str] = []
            self.fail_combined_validation: bool = False
            self.fail_503_outage: bool = False

        async def classify_jev_heads(
            self,
            call_id: str,
            lane: PriorityLane,
            text: str,
            context: str,
            specs: Sequence[QuestionSpecPort],
        ) -> dict[str, Any]:
            return await super().classify_jev_heads(call_id, lane, text, context, specs)

        async def run_structured_sys2(
            self,
            call_id: str,
            schema_cls: type[SchemaT],
            temp: float,
            max_in_tokens: int,
            trusted_ctx: str,
            untrusted_data: str,
        ) -> SchemaT:
            self.called_schemas.append(schema_cls.__name__)
            if self.fail_503_outage:
                raise Sys2UnavailableError("System-2 provider returned None/5xx/timeout")
            if schema_cls is Sys2CombinedAnalysisSchema:
                if self.fail_combined_validation:
                    raise PlatformException(
                        message="Simulated combined JSON truncation",
                        code=PlatformErrorCode.LLM_SCHEMA_VALIDATION_FAILED,
                    )
                return cast(
                    SchemaT,
                    Sys2CombinedAnalysisSchema(
                        mutation_type=SituationMutationType.PARAMETER_REVISION,
                        epistemic_mode=EpistemicMode.QUESTION,
                        extracted_facts=(
                            ExtractedFactAtom(
                                entity_slot_key="rm_credit_inr",
                                cnt_baseline_value="INR 30,000",
                                rev_current_value="INR 45,000",
                                evidence_quote_span="INR 45,000 relationship-manager credit",
                            ),
                        ),
                        executive_summary=long_complete_summary,
                        milestone_summaries=(
                            "Harshitha applied INR 45,000 credit and proposed Saturday 11:00 AM Wakad visit.",
                            "You requested Buyer Benefit credit confirmation before scheduling visits.",
                        ),
                        sender_asks=("Confirm Saturday 11:00 AM Wakad site-visit slot?",),
                        staff_asks=(
                            StaffTaskSpec(
                                delegate_contact_id="staff_ops_1",
                                delivery_channel=StaffChaseChannel.WHATSAPP,
                                raw_question_1line="Check calendar availability on Saturday 11:00 AM for Acme Corp.",
                                forbidden_terms=("Acme Corp",),
                            ),
                        ),
                        complexity_mode=ComplexityMode.MOBILE_1TAP_SAFE,
                    ),
                )
            return await super().run_structured_sys2(
                call_id, schema_cls, temp, max_in_tokens, trusted_ctx, untrusted_data
            )

    recorder = _SingleCallRecorder()
    router = TriEngineSandwichRouter(recorder, clock=ManualSteppingClock(FIXED_NOW))
    env = RawIngressEnvelope(
        tenant_id="t_v2014",
        user_id=4,
        channel=ChannelKind.EMAIL,
        external_msg_id="msg_nb_1",
        external_thread_id="thr_nb_1",
        direction=EventDirection.INBOUND,
        sender_handle="harshitha@nobroker.in",
        sender_display_name="Harshitha",
        to_handles=("owner@gurav.in",),
        cc_handles=(),
        bcc_detected=False,
        headers_map={},
        spf_dkim_status="PASS",
        subject="Re: Welcome to NoBroker Buyer Benefit Program | Mahendra Gurav",
        body_text="Image Dear Mahendra, Could you confirm Saturday 11:00 AM Wakad site visit?",
        occurred_at_utc=FIXED_NOW,
    )

    # 1. Primary path: 1 single Sys2CombinedAnalysisSchema call, complete summary + redacted staff ask unpacked
    res = await router.route_envelope(env, self_handles=("owner@gurav.in",), now_utc=FIXED_NOW)
    assert recorder.called_schemas == ["Sys2CombinedAnalysisSchema"]
    assert res.sys2_executed is True
    assert res.executive_summary == long_complete_summary
    assert len(res.milestone_summaries) == 2
    assert res.sys2_gaps is not None
    assert res.sys2_gaps.sender_asks == ("Confirm Saturday 11:00 AM Wakad site-visit slot?",)
    assert len(res.redacted_staff_asks) == 1
    assert "Acme Corp" not in res.redacted_staff_asks[0].redacted_question_1line

    # 2. Schema validation failure on combined schema -> automatic fallback to split 2-call path
    recorder.called_schemas.clear()
    recorder.fail_combined_validation = True
    res_fb = await router.route_envelope(env, self_handles=("owner@gurav.in",), now_utc=FIXED_NOW)
    assert recorder.called_schemas == [
        "Sys2CombinedAnalysisSchema",
        "Sys2SituationStanceSchema",
        "Sys2GapAndRedactorSchema",
    ]
    assert res_fb.sys2_executed is True
    assert res_fb.sys2_degraded is False

    # 3. Real 503 outage -> degrades immediately in 1 call (zero wasted fallback calls!)
    recorder.called_schemas.clear()
    recorder.fail_combined_validation = False
    recorder.fail_503_outage = True
    res_deg = await router.route_envelope(env, self_handles=("owner@gurav.in",), now_utc=FIXED_NOW)
    assert recorder.called_schemas == ["Sys2CombinedAnalysisSchema"]
    assert res_deg.sys2_degraded is True
    assert res_deg.workflow_state == ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS


@pytest.mark.asyncio
async def test_persisted_ai_summaries_marketing_ask_exclusion_and_single_vs_multiturn_ui(
    tmp_path: Path,
) -> None:
    bima_summary = (
        "Bima Central requires email and mobile verification for e-Insurance Account "
        "8100126500XXX before policy servicing renewals can be processed in the portal."
    )
    nobroker_full_summary = (
        "Harshitha from NoBroker Buyer Benefit shared 3 shortlisted Wakad 3BHK options "
        "within the INR 1.35 Cr budget, noted that one prior CC recipient bounced, and "
        "needs confirmation on Saturday's 11:00 AM inspection schedule so owner visits "
        "can be locked before Sunday."
    )
    nobroker_milestones = (
        "Harshitha shared 3 Wakad 3BHK options under INR 1.35 Cr and proposed Saturday 11:00 AM.",
        "You confirmed Wakad & Baner preference with possession by March 2027.",
        "NoBroker activated Buyer Benefit RM support for Mahendra Gurav.",
    )

    class _RealisticCombinedAdapter(DeterministicOfflineInferenceAdapter):
        async def classify_jev_heads(
            self,
            call_id: str,
            lane: PriorityLane,
            text: str,
            context: str,
            specs: Sequence[QuestionSpecPort],
        ) -> dict[str, Any]:
            res = await super().classify_jev_heads(call_id, lane, text, context, specs)
            # Simulate JEV-01 classifying Bima Central as high-confidence READ_KEEP_REF (short_circuit_sys2=True)
            # while PROC-C09 promotes it to ACTION_QUEUE via `account_access` risk flag!
            if "Bima Central" in (text or "") and "q2_action" in res["answers"]:
                res["answers"]["q2_action"]["selected_choice"] = RecipientAction.READ_KEEP_REF.value
                res["answers"]["q2_action"]["confidence"] = 0.96
            return res

        async def run_structured_sys2(
            self,
            call_id: str,
            schema_cls: type[SchemaT],
            temp: float,
            max_in_tokens: int,
            trusted_ctx: str,
            untrusted_data: str,
        ) -> SchemaT:
            if schema_cls is Sys2CombinedAnalysisSchema:
                if "Subject: Action Required. Verify your contact details on Bima Central" in (
                    untrusted_data or ""
                ):
                    return cast(
                        SchemaT,
                        Sys2CombinedAnalysisSchema(
                            mutation_type=SituationMutationType.NEW_SITUATION,
                            epistemic_mode=EpistemicMode.MERE_INFORMATION,
                            executive_summary=bima_summary,
                            milestone_summaries=(),
                            sender_asks=(),  # Marketing/FAQ '?' in body must NOT resurrect via regex!
                        ),
                    )
                return cast(
                    SchemaT,
                    Sys2CombinedAnalysisSchema(
                        mutation_type=SituationMutationType.PARAMETER_REVISION,
                        epistemic_mode=EpistemicMode.QUESTION,
                        executive_summary=nobroker_full_summary,
                        milestone_summaries=nobroker_milestones,
                        sender_asks=("Confirm Saturday 11:00 AM Wakad property visits?",),
                    ),
                )
            return await super().run_structured_sys2(
                call_id, schema_cls, temp, max_in_tokens, trusted_ctx, untrusted_data
            )

    class _OfflineMailStub:
        async def has_external_sent_reply_since(
            self,
            tenant_id: str,
            user_id: int,
            external_thread_id: str,
            since_utc: datetime,
        ) -> bool:
            _ = (tenant_id, user_id, external_thread_id, since_utc)
            return False

    clock = ManualSteppingClock(FIXED_NOW)
    container = MailOrganizerContainer.create_sqlite_test_container(
        tmp_path / "vaults_v2014",
        clock=clock,
        inference_port=_RealisticCombinedAdapter(),
        mail_port=cast(Any, _OfflineMailStub()),
    )
    mo_app = MailOrganizerApplication(container=container)
    tid = "gurav_family_tenant"
    uid = 4
    container.ensure_user_vault(tid, uid)

    async with container.vault_pool.acquire_user_session(tid, uid, write=True) as h:
        p_repo = VaultProfileAndConsentRepo(h.session, container.cipher, h.keys, clock=clock)
        c_repo = ContactAndIdentityRepo(h.session, container.cipher, h.keys, clock=clock)
        p_repo.upsert_user_profile(
            current_title="Owner",
            self_aliases=("mahendra@gurav.in",),
            owned_domains=("gurav.in",),
            bootstrap_completed_utc=FIXED_NOW,
            user_id=uid,
        )
        c_repo.upsert_contact(
            handle="harshitha@nobroker.in",
            display_name="Harshitha",
            relationship_tier=RelationshipTier.CLIENT,
            now_utc=FIXED_NOW,
        )

    # A) Single-turn Bima Central email with raw HTML noise + marketing '?' prompts
    bima_env = RawIngressEnvelope(
        tenant_id=tid,
        user_id=uid,
        channel=ChannelKind.EMAIL,
        external_msg_id="m_bima_1",
        external_thread_id="ext_bima_1",
        direction=EventDirection.INBOUND,
        sender_handle="info@bimacentral.in",
        sender_display_name="Info",
        to_handles=("mahendra@gurav.in",),
        cc_handles=(),
        bcc_detected=False,
        headers_map={},
        spf_dkim_status="PASS",
        subject="Action Required. Verify your contact details on Bima Central",
        body_text=(
            "Image e-Insurance Account No.: 8100126500XXX Dear Customer, "
            "Your email id and mobile number need to be verified in your Bima Central portal. "
            "Want instant policy insights? Need help with claims?"
        ),
        occurred_at_utc=FIXED_NOW,
    )
    out_bima = await container.enrichment_worker.process_omnichannel_envelope(bima_env)
    bima_tid = str(out_bima["thread_id"])

    # B) Multi-turn NoBroker conversation (3 turns)
    async with container.vault_pool.acquire_user_session(tid, uid, write=True) as h_nb:
        t_repo = ThreadAndEventRepo(h_nb.session, container.cipher, h_nb.keys, clock=clock)
        nb_thr = t_repo.upsert_thread(
            external_thread_id="ext_nb_24",
            channel=ChannelKind.EMAIL,
            dek_scope=DekScope.WORK,
            ui_zone=UiZone.ACTION_QUEUE,
            workflow_state=ThreadWorkflowState.NEEDS_DECISION,
            recipient_action=RecipientAction.DECIDE_APPROVE,
            urgency_tier=UrgencyTier.HIGH,
            subject="Re: Welcome to NoBroker Buyer Benefit Program | Mahendra Gurav",
            card_summary="Dear Mr. Mahendra, raw truncated 180-char slice that used to cut mid-w",
            now_utc=FIXED_NOW - timedelta(days=2),
        )
        for idx_t, (dir_t, txt_t) in enumerate(
            (
                (EventDirection.INBOUND, "Dear Mahendra, Welcome to Buyer Benefit Program!"),
                (EventDirection.OUTBOUND, "Hi Harshitha, Looking for 3BHK in Wakad/Baner by Mar 2027."),
            ),
            start=1,
        ):
            t_repo.append_event(
                thread_id=nb_thr.thread_id,
                external_msg_id=f"m_nb_seed_{idx_t}",
                root_claim_hash=f"rch_nb_seed_{idx_t}",
                direction=dir_t,
                channel=ChannelKind.EMAIL,
                dek_scope=DekScope.WORK,
                occurred_at_utc=FIXED_NOW - timedelta(days=3 - idx_t),
                raw_body=txt_t,
                normalized_text=txt_t,
            )

    nb_latest_env = RawIngressEnvelope(
        tenant_id=tid,
        user_id=uid,
        channel=ChannelKind.EMAIL,
        external_msg_id="m_nb_seed_3",
        external_thread_id="ext_nb_24",
        direction=EventDirection.INBOUND,
        sender_handle="harshitha@nobroker.in",
        sender_display_name="Harshitha",
        to_handles=("mahendra@gurav.in",),
        cc_handles=(),
        bcc_detected=False,
        headers_map={},
        spf_dkim_status="PASS",
        subject="Re: Welcome to NoBroker Buyer Benefit Program | Mahendra Gurav",
        body_text="Dear Mr. Mahendra, Shared 3 Wakad options under 1.35 Cr. Confirm Saturday 11:00 AM?",
        occurred_at_utc=FIXED_NOW,
    )
    out_nb = await container.enrichment_worker.process_omnichannel_envelope(nb_latest_env)
    nb_tid = str(out_nb["thread_id"])

    # Verify vault persistence: full >180-char executive_summary stored, marketing asks excluded!
    async with container.vault_pool.acquire_user_session(tid, uid, write=False) as h_chk:
        t_chk = ThreadAndEventRepo(h_chk.session, container.cipher, h_chk.keys, clock=clock)
        bima_stored = t_chk.get_thread_by_id(bima_tid)
        nb_stored = t_chk.get_thread_by_id(nb_tid)
        assert bima_stored is not None and nb_stored is not None
        assert bima_stored.card_summary == bima_summary
        assert bima_stored.overlay_meta.get("card_summary_is_ai") is True
        assert bima_stored.overlay_meta.get("sender_asks") == []
        assert nb_stored.card_summary == nobroker_full_summary
        assert len(nb_stored.card_summary or "") > 180
        assert nb_stored.overlay_meta.get("milestone_summaries") == list(nobroker_milestones)

    # Verify Mobile ResQ Deck + Desktop 4-Pane rendering
    fast_app = FastAPI()
    fast_app.include_router(create_mobile_card_router(mo_app.card_service))
    fast_app.include_router(create_desktop_and_admin_router(mo_app.desktop_service))
    tok_bima = mo_app.card_service.issue_card_token(tenant_id=tid, user_id=uid, thread_id=bima_tid)
    tok_nb = mo_app.card_service.issue_card_token(tenant_id=tid, user_id=uid, thread_id=nb_tid)
    jwt_tok = create_jwt_token(
        principal_id=f"user_{uid}",
        roles=["inbox_user"],
        permitted_apps=["mail_organizer"],
        tenant_id=tid,
    )

    with TestClient(fast_app) as client:
        # 1. Single-turn Bima Central: clean AI summary shown, marketing '?' NOT in verdict,
        #    redundant #resq-story-feed raw-body echo suppressed, while Original ↗ dialog remains 1 tap away!
        r_bima = client.get(f"/mail/triage/{tok_bima}")
        assert r_bima.status_code == 200
        assert bima_summary in r_bima.text
        assert "Want instant policy insights?" not in r_bima.text.split('id="original-ref-dialog"', 1)[0]
        assert 'id="resq-story-feed"' not in r_bima.text
        assert 'data-open-dialog="original-ref-dialog"' in r_bima.text
        assert 'id="original-ref-dialog"' in r_bima.text

        # 2. Multi-turn NoBroker: complete >185-char AI summary clamped with Read more ▾ + AI milestone_summaries in Story!
        r_nb = client.get(f"/mail/triage/{tok_nb}")
        assert r_nb.status_code == 200
        nb_html = html.unescape(r_nb.text)
        assert nobroker_full_summary in nb_html
        assert 'id="editorial-read-more-btn"' in nb_html
        assert 'id="resq-story-feed"' in nb_html
        assert nobroker_milestones[0] in nb_html
        assert nobroker_milestones[1] in nb_html

        # 3. Desktop 4-Pane: Pane 2 milestones & Pane 3 Executive Brief render the AI summaries!
        r_desk = client.get(
            f"{ADMIN_APP_PREFIX}/workspace?zone=ACTION_QUEUE&thread_id={nb_tid}",
            headers={"Authorization": f"Bearer {jwt_tok}"},
        )
        assert r_desk.status_code == 200
        desk_html = html.unescape(r_desk.text)
        assert nobroker_milestones[0] in desk_html
        assert nobroker_full_summary in desk_html

    await container.vault_pool.close_all_and_zero_ram()
